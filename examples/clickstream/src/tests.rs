//! A late copy of a micro-batch, from a producer instance that stopped, counts
//! once in the rollups and in the archive.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use glassdb::Database;
use glassdb::memory::MemoryBackend;

use crate::model::{epoch_name, producer_name};
use crate::{Archiver, Batch, Click, Consumer, Lake, Pipeline, Producer, Stream, Timing, Unsent};

const TIMING: Timing = Timing {
    segment: Duration::from_millis(20),
    epoch_segments: 5,
};

async fn pipeline(memory: &Arc<MemoryBackend>) -> Pipeline {
    let db = Database::open("late", memory.clone()).await.unwrap();
    Pipeline::open_with_timing(db, TIMING).await.unwrap()
}

fn clicks(page: &str, n: u64) -> Vec<Click> {
    (0..n)
        .map(|i| Click {
            ts_ms: i,
            page: page.to_owned(),
        })
        .collect()
}

/// Sends one micro-batch of `stream` and returns it.
async fn send(stream: &mut Stream, clicks: Vec<Click>) -> Batch {
    for click in clicks {
        stream.push(click);
    }
    stream.flush().await.unwrap().unwrap()
}

/// Writes `batch` into the collection of its epoch, as a write of a stopped
/// instance that lands late would.
async fn land_late(pipeline: &Pipeline, batch: &Batch) {
    let dir = pipeline
        .log
        .open_collection(producer_name(0))
        .await
        .unwrap();
    let epoch = pipeline.timing.epoch_of(batch.segment);
    let epoch = dir
        .create_collection_if_absent(epoch_name(epoch))
        .await
        .unwrap();
    epoch
        .write(&batch.key(), &batch.encode_value())
        .await
        .unwrap();
}

/// Closes segments and polls until the consumers took `segment`. Returns the
/// first segment that they did not take.
async fn consume_past(
    producer: &Producer,
    consumer: &Consumer,
    pipeline: &Pipeline,
    segment: u64,
) -> u64 {
    for _ in 0..500 {
        producer.close_segments().await.unwrap();
        consumer.poll().await.unwrap();
        let next = pipeline
            .read(|tx| async move { crate::progress(&tx, &pipeline.progress, 0).await })
            .await
            .unwrap()
            .map_or(0, |p| p.next);
        if next > segment {
            return next;
        }
        tokio::time::sleep(TIMING.segment / 4).await;
    }
    panic!("the consumer did not take segment {segment}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_late_copy_counts_once() {
    let memory = Arc::new(MemoryBackend::new());
    let lake_dir = tempfile::tempdir().unwrap();
    let lake = Lake::new(lake_dir.path()).unwrap();
    let old = pipeline(&memory).await;
    let consumers = pipeline(&memory).await;
    let consumer = Consumer::new(consumers.clone(), 0, 1);
    let archiver = Archiver::new(pipeline(&memory).await, lake.clone());

    // The first instance of producer 0 sends one micro-batch of each stream,
    // and the consumer takes it.
    let producer = Producer::open(old.clone(), 0).await.unwrap();
    let mut one = Stream::new(producer.clone(), 1);
    let mut two = Stream::new(producer.clone(), 2);
    let first_one = send(&mut one, clicks("/one", 2)).await;
    let first_two = send(&mut two, clicks("/two", 3)).await;
    let untaken = consume_past(
        &producer,
        &consumer,
        &consumers,
        first_one.segment.max(first_two.segment),
    )
    .await;

    // Then the instance stops with a second micro-batch of each stream in
    // flight. The source keeps both, unacknowledged.
    let late_one = Batch {
        clicks: clicks("/one-late", 4),
        seq: first_one.seq + 1,
        ..first_one.clone()
    };
    let unsent_one = Unsent {
        batch: Some((late_one.seq, late_one.clicks.clone())),
        buffer: Vec::new(),
        last_seq: late_one.seq,
        last_segment: late_one.segment,
    };
    let late_two = Batch {
        clicks: clicks("/two-late", 5),
        seq: first_two.seq + 1,
        segment: untaken,
        ..first_two.clone()
    };
    // The source sends it again into a later segment, so that the two copies
    // have two keys.
    let unsent_two = Unsent {
        batch: Some((late_two.seq, late_two.clicks.clone())),
        buffer: Vec::new(),
        last_seq: late_two.seq,
        last_segment: late_two.segment + 1,
    };
    drop((one, two, producer));

    // The write of stream 1 lands in a segment that the consumer took
    // already. The write of stream 2 lands in a segment that the consumer did
    // not take yet, so the consumer sees it and its second copy.
    land_late(&old, &late_one).await;
    land_late(&old, &late_two).await;

    // A new instance of producer 0 sends both micro-batches again.
    let producer = Producer::open(pipeline(&memory).await, 0).await.unwrap();
    let mut one = Stream::resume(producer.clone(), 1, unsent_one);
    let mut two = Stream::resume(producer.clone(), 2, unsent_two);
    let resent_one = one.flush().await.unwrap().unwrap();
    let resent_two = two.flush().await.unwrap().unwrap();
    assert_eq!(resent_one.seq, late_one.seq);
    assert!(
        resent_one.segment > late_one.segment,
        "the copies are in two segments"
    );
    assert!(
        resent_two.segment > late_two.segment,
        "the copies are in two segments"
    );
    producer.finish().await.unwrap();

    for _ in 0..500 {
        consumer.poll().await.unwrap();
        archiver.run_once().await.unwrap();
        if consumers.is_drained().await.unwrap() {
            break;
        }
        tokio::time::sleep(TIMING.segment / 4).await;
    }
    assert!(
        consumers.is_drained().await.unwrap(),
        "the pipeline did not drain"
    );

    let snapshot = consumers.snapshot().await.unwrap();
    let expected = [&first_one, &first_two, &late_one, &late_two]
        .iter()
        .map(|b| b.clicks.len() as u64)
        .sum::<u64>();
    let rolled_up: u64 = snapshot.rollups.values().flat_map(|r| r.values()).sum();
    assert_eq!(rolled_up, expected, "the rollups count each click once");
    let archived = snapshot.clicks(&lake).unwrap();
    let ids: HashSet<_> = archived.iter().map(|(id, _)| *id).collect();
    assert_eq!(
        ids.len(),
        archived.len(),
        "the archive holds each click once"
    );
    assert_eq!(
        archived.len() as u64,
        expected,
        "the archive holds every click"
    );
}
