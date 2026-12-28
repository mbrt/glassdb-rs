//! Deterministic tests of the steps of the pipeline.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use glassdb::memory::MemoryBackend;
use glassdb::{Database, Error};

use crate::model::{ClickId, epoch_name, producer_name};
use crate::{
    ARCHIVE_BATCHES, Archiver, Batch, COMPACT_FILES, Click, Compactor, Consumer, Lake, Pipeline,
    Producer, Stream, Timing, Unsent, read_files,
};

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
            .next;
        if next > segment {
            return next;
        }
        tokio::time::sleep(TIMING.segment / 4).await;
    }
    panic!("the consumer did not take segment {segment}");
}

/// A late copy of a micro-batch, from a producer instance that stopped, counts
/// once in the rollups and in the archive.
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

    let snapshot = consumers.snapshot(&lake).await.unwrap();
    let expected = [&first_one, &first_two, &late_one, &late_two]
        .iter()
        .map(|b| b.clicks.len() as u64)
        .sum::<u64>();
    let rolled_up: u64 = snapshot.rollups.values().flat_map(|r| r.values()).sum();
    assert_eq!(rolled_up, expected, "the rollups count each click once");
    let archived = snapshot.archive;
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

/// The archiver writes a file for each full chunk, and waits with a partial
/// chunk until the epoch ends. Then it writes the rest and drops the epoch.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_archiver_writes_full_chunks() {
    // One epoch holds all the micro-batches of the test. Epochs follow the
    // clock, so an epoch of about 1.6 years makes a run that crosses the end
    // of an epoch very rare.
    const TIMING: Timing = Timing {
        segment: Duration::from_millis(50),
        epoch_segments: 1_000_000_000,
    };
    const SENT: usize = ARCHIVE_BATCHES + 10;
    let memory = Arc::new(MemoryBackend::new());
    let db = Database::open("chunks", memory.clone()).await.unwrap();
    let p = Pipeline::open_with_timing(db, TIMING).await.unwrap();
    let lake_dir = tempfile::tempdir().unwrap();
    let lake = Lake::new(lake_dir.path()).unwrap();
    let producer = Producer::open(p.clone(), 0).await.unwrap();
    let consumer = Consumer::new(p.clone(), 0, 1);
    let archiver = Archiver::new(p.clone(), lake.clone());

    const STREAMS: usize = 30;
    let sends = (0..STREAMS).map(|id| {
        let mut stream = Stream::new(producer.clone(), id as u32);
        async move {
            for _ in (id..SENT).step_by(STREAMS) {
                send(&mut stream, clicks("/", 1)).await;
            }
        }
    });
    futures::future::join_all(sends).await;
    let rolled_up = async || {
        let rollups = p.rollups(&p.db.stale(Duration::ZERO), 0).await.unwrap();
        rollups.values().flat_map(|r| r.values()).sum::<u64>() as usize
    };
    for _ in 0..500 {
        producer.close_segments().await.unwrap();
        consumer.poll().await.unwrap();
        if rolled_up().await == SENT {
            break;
        }
        tokio::time::sleep(TIMING.segment / 4).await;
    }
    assert_eq!(rolled_up().await, SENT, "the consumer took all");
    // The query reads these in more than one page.
    let consumed = p.snapshot(&lake).await.unwrap().consumed;
    let ids: HashSet<_> = consumed.iter().flat_map(Batch::ids).collect();
    assert_eq!((consumed.len(), ids.len()), (SENT, SENT));

    let file_rows = async || {
        let files = p.snapshot(&lake).await.unwrap().files;
        let mut rows: Vec<_> = files
            .iter()
            .map(|f| lake.read(f).unwrap().unwrap().len())
            .collect();
        rows.sort();
        rows
    };
    assert!(
        archiver.run_once().await.unwrap(),
        "a full chunk is archived"
    );
    assert_eq!(file_rows().await, [ARCHIVE_BATCHES]);
    assert!(
        !archiver.run_once().await.unwrap(),
        "a partial chunk waits for the end of the epoch"
    );

    producer.finish().await.unwrap();
    for _ in 0..500 {
        consumer.poll().await.unwrap();
        if archiver.run_once().await.unwrap() {
            break;
        }
        tokio::time::sleep(TIMING.segment / 4).await;
    }
    assert_eq!(file_rows().await, [SENT - ARCHIVE_BATCHES, ARCHIVE_BATCHES]);
    assert!(p.is_drained().await.unwrap(), "the epoch is dropped");
}

/// A query that read the position before the archiver dropped an epoch fails to
/// read the micro-batches of that epoch, and does not count them as gone. A new
/// snapshot finds them in the archive.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_old_position_finds_its_epoch_dropped() {
    let memory = Arc::new(MemoryBackend::new());
    // The query has its own instance, as a separate process would.
    let (p, queries) = (pipeline(&memory).await, pipeline(&memory).await);
    let lake_dir = tempfile::tempdir().unwrap();
    let lake = Lake::new(lake_dir.path()).unwrap();
    let producer = Producer::open(p.clone(), 0).await.unwrap();
    let consumer = Consumer::new(p.clone(), 0, 1);
    let archiver = Archiver::new(p.clone(), lake.clone());
    let batch = send(&mut Stream::new(producer.clone(), 1), clicks("/", 3)).await;
    producer.finish().await.unwrap();

    let position = queries.read_position().await.unwrap();
    let waiting = queries.read_waiting(&position).await.unwrap();
    assert_eq!(waiting.pending, std::slice::from_ref(&batch));

    for _ in 0..500 {
        consumer.poll().await.unwrap();
        archiver.run_once().await.unwrap();
        if p.is_drained().await.unwrap() {
            break;
        }
        tokio::time::sleep(TIMING.segment / 4).await;
    }
    assert!(p.is_drained().await.unwrap(), "the epoch is dropped");
    let read = queries.read_waiting(&position).await;
    assert!(matches!(read, Err(Error::StaleCollection)), "{read:?}");

    let snapshot = queries.snapshot(&lake).await.unwrap();
    let archived: Vec<_> = snapshot.archive.iter().map(|(id, _)| *id).collect();
    assert_eq!(archived, batch.ids().collect::<Vec<_>>());
}

/// A query that read the manifest before a compaction finds the small files
/// deleted, and does not count their clicks as gone. A new snapshot names the
/// merged file, which holds each click once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stale_manifest_finds_files_missing() {
    let memory = Arc::new(MemoryBackend::new());
    let p = pipeline(&memory).await;
    let lake_dir = tempfile::tempdir().unwrap();
    let lake = Lake::new(lake_dir.path()).unwrap();
    let click = Click {
        ts_ms: 0,
        page: "/".into(),
    };
    for seq in 0..COMPACT_FILES as u64 {
        let id = ClickId {
            stream: 1,
            seq,
            idx: 0,
        };
        let file = lake.write_rows(&[(id, &click)]).unwrap();
        p.manifest
            .write(file.as_bytes(), &1u64.to_be_bytes())
            .await
            .unwrap();
    }

    let before = p.read_state().await.unwrap();
    let compactor = Compactor::new(p.clone(), lake.clone());
    assert!(compactor.run_once().await.unwrap(), "the small files merge");
    assert!(
        read_files(&lake, &before.files).await.unwrap().is_err(),
        "the small files are deleted"
    );

    let snapshot = p.snapshot(&lake).await.unwrap();
    assert_eq!(snapshot.files.len(), 1);
    assert_eq!(snapshot.archive.len(), COMPACT_FILES);
}

/// A file that the manifest names, but that is not in the lake, makes the
/// query fail. The query does not wait for it.
#[tokio::test]
async fn a_lost_file_fails_the_query() {
    let p = pipeline(&Arc::new(MemoryBackend::new())).await;
    let lake_dir = tempfile::tempdir().unwrap();
    let lake = Lake::new(lake_dir.path()).unwrap();
    p.manifest
        .write(b"lost.parquet", &1u64.to_be_bytes())
        .await
        .unwrap();
    let err = p.snapshot(&lake).await.unwrap_err();
    assert!(err.to_string().contains("lost.parquet"), "{err}");
}
