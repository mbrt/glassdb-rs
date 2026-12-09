//! Real-time consumers: they keep the per-minute rollups up to date.

use std::collections::BTreeMap;

use futures::future::try_join_all;
use glassdb::{Collection, Error, ReadTransaction, Transaction};

use crate::model::{Batch, Progress, decode_u64, encode_u64, minute, producer_name, segment_key};
use crate::{Pipeline, Rollup, closed, epochs, producers, progress, read_batches};

/// The micro-batches that one take reads at most, in whole segments. A read
/// counts against the operation limit of a transaction (4,096 by default), so
/// one segment must hold fewer micro-batches than that limit.
pub const CONSUMER_BATCHES: usize = 2000;

/// The closed segments that wait for a consumer, at which another consumer
/// takes them.
pub const STEAL_AFTER: u64 = 2;

/// Consumes the closed segments of the producers.
///
/// Any number of consumers can run. Each consumer has home producers, and it
/// takes the segments of another producer only when that producer falls
/// [`STEAL_AFTER`] segments behind, for example because its consumer is slow
/// or stopped. Two consumers must not share an `id`, because each consumer
/// owns its rollup keys.
pub struct Consumer {
    pipeline: Pipeline,
    id: u32,
    consumers: u32,
}

impl Consumer {
    /// Returns the consumer `id` of `consumers`. Its home producers are the
    /// ones whose id modulo `consumers` is `id`.
    pub fn new(pipeline: Pipeline, id: u32, consumers: u32) -> Self {
        Self {
            pipeline,
            id,
            consumers: consumers.max(1),
        }
    }

    /// Takes the next closed segments of one producer, and returns their new
    /// micro-batches. Returns an empty list when there is nothing to take.
    pub async fn poll(&self) -> Result<Vec<Batch>, Error> {
        let p = &self.pipeline;
        let producers = p
            .read(|tx| async move { producers(&tx, &p.log).await })
            .await?;
        let (home, others): (Vec<_>, Vec<_>) = producers
            .iter()
            .partition(|(producer, _)| producer % self.consumers == self.id);
        let tries = home.iter().map(|p| (p, 1));
        let tries = tries.chain(others.iter().map(|p| (p, STEAL_AFTER)));
        for ((producer, dir), backlog) in tries {
            let batches = self.take(*producer, dir, backlog).await?;
            if !batches.is_empty() {
                return Ok(batches);
            }
        }
        Ok(Vec::new())
    }

    /// One take of `producer`, when at least `backlog` closed segments wait:
    ///
    /// 1. A small read-only transaction reads the progress and finds the closed
    ///    segments (rule 1).
    /// 2. A read-only transaction reads up to [`CONSUMER_BATCHES`] of their
    ///    micro-batches, in whole segments. It reads nothing
    ///    else: a closed segment changes only by a late copy, so this
    ///    transaction validates cheaply even when it is large. If it also read
    ///    the progress, which other consumers write, it would fail its
    ///    validation often, and a replay would read all the micro-batches again.
    /// 3. A small transaction checks that the progress did not move, adds the
    ///    new clicks to the rollups, and moves the progress. When another
    ///    consumer took the segments first, the progress moved, and nothing
    ///    changes.
    async fn take(
        &self,
        producer: u32,
        dir: &Collection,
        backlog: u64,
    ) -> Result<Vec<Batch>, Error> {
        let (p, id) = (&self.pipeline, self.id);
        let Some((seen, upto, range)) = p
            .read(|tx| async move { find_take(p, &tx, producer, dir, backlog).await })
            .await?
        else {
            return Ok(Vec::new());
        };
        let (upto, batches) = match &range {
            Some((epoch, from)) => read_whole_segments(p, epoch, *from, upto).await?,
            None => (upto, Vec::new()),
        };
        // Rule 2: the batches are in key order, so a copy comes after the
        // micro-batch that it copies. Skip the copies.
        let mut marks = seen.marks.clone();
        let batches: Vec<Batch> = batches.into_iter().filter(|b| marks.take(b)).collect();
        let next = Progress { next: upto, marks };
        let (seen, next, batches) = (&seen, &next, &batches);
        let committed =
            p.db.tx(|tx| async move {
                let key = producer_name(producer);
                if Progress::decode_value(tx.read(&p.progress, &key).await?.as_deref())? != *seen {
                    return Ok(false);
                }
                tx.write(&p.progress, &key, &next.encode())?;
                add_to_rollups(&tx, &p.rollups, id, batches).await?;
                Ok(true)
            })
            .await?;
        Ok(if committed {
            batches.clone()
        } else {
            Vec::new()
        })
    }
}

/// Reads up to [`CONSUMER_BATCHES`] micro-batches of the segments `from..upto`
/// of `epoch`, in whole segments, and returns them with the segment after the
/// last one read. When the first segment alone fills the limit, it reads that
/// segment in full.
async fn read_whole_segments(
    p: &Pipeline,
    epoch: &Collection,
    from: u64,
    upto: u64,
) -> Result<(u64, Vec<Batch>), Error> {
    let read = |upto: u64, limit: Option<usize>| async move {
        let (start, end) = (segment_key(from), segment_key(upto));
        p.read(|tx| async move { read_batches(&tx, epoch, (&start, &end), None, limit).await })
            .await
    };
    let mut batches = read(upto, Some(CONSUMER_BATCHES)).await?;
    if batches.len() < CONSUMER_BATCHES {
        return Ok((upto, batches));
    }
    // The limit cut the last segment. Leave it for the next take.
    let last = batches.last().expect("the limit is not zero").segment;
    if last == from {
        return Ok((from + 1, read(from + 1, None).await?));
    }
    batches.retain(|b| b.segment < last);
    Ok((last, batches))
}

/// Finds the closed segments that a take of `producer` consumes: the progress,
/// the segment after the take, and the epoch collection and first segment to
/// read, if any. Returns `None` when fewer than `backlog` closed segments wait.
async fn find_take(
    p: &Pipeline,
    tx: &ReadTransaction,
    producer: u32,
    dir: &Collection,
    backlog: u64,
) -> Result<Option<(Progress, u64, Option<(Collection, u64)>)>, Error> {
    let seen = progress(tx, &p.progress, producer).await?;
    let closed = closed(tx, dir).await?;
    if closed.saturating_sub(seen.next) < backlog {
        return Ok(None);
    }
    // Rule 1: only closed segments, of one epoch. An epoch without a
    // collection has no micro-batch.
    let t = p.timing;
    let epochs = epochs(tx, dir).await?;
    let found = epochs
        .into_iter()
        .find(|(e, _)| t.epoch_end(*e) > seen.next);
    Ok(Some(match found {
        Some((e, epoch)) if t.epoch_start(e) < closed => {
            let from = seen.next.max(t.epoch_start(e));
            let upto = closed.min(t.epoch_end(e));
            (seen, upto, Some((epoch, from)))
        }
        _ => (seen, closed, None),
    }))
}

/// Adds the clicks of `batches` to the rollup keys of consumer `id`. Only this
/// consumer writes them, so the read-modify-write does not conflict with other
/// consumers.
async fn add_to_rollups(
    tx: &Transaction,
    rollups: &Collection,
    id: u32,
    batches: &[Batch],
) -> Result<(), Error> {
    let mut deltas: BTreeMap<u64, Rollup> = BTreeMap::new();
    for click in batches.iter().flat_map(|b| &b.clicks) {
        let minute = deltas.entry(minute(click.ts_ms)).or_default();
        *minute.entry(click.page.clone()).or_default() += 1;
    }
    let keys: Vec<Vec<u8>> = deltas.keys().map(|m| rollup_key(*m, id)).collect();
    let values = try_join_all(keys.iter().map(|k| tx.read(rollups, k))).await?;
    for ((key, delta), value) in keys.iter().zip(deltas.into_values()).zip(values) {
        let mut rollup = value
            .map(|v| decode_rollup(&v))
            .transpose()?
            .unwrap_or_default();
        for (page, n) in delta {
            *rollup.entry(page).or_default() += n;
        }
        tx.write(rollups, key, &encode_rollup(&rollup))?;
    }
    Ok(())
}

/// The key of the counters of one consumer for one minute. It sorts by minute
/// first, so a scan from a minute returns the newer rollups.
pub(crate) fn rollup_key(minute: u64, consumer: u32) -> Vec<u8> {
    let mut key = Vec::with_capacity(12);
    key.extend_from_slice(&encode_u64(minute));
    key.extend_from_slice(&consumer.to_be_bytes());
    key
}

pub(crate) fn rollup_minute(key: &[u8]) -> Result<u64, Error> {
    decode_u64(
        key.get(..8)
            .ok_or_else(|| Error::internal("bad rollup key"))?,
    )
}

fn encode_rollup(rollup: &Rollup) -> Vec<u8> {
    serde_json::to_vec(rollup).expect("rollups always serialize")
}

pub(crate) fn decode_rollup(value: &[u8]) -> Result<Rollup, Error> {
    serde_json::from_slice(value).map_err(|e| Error::internal(format!("bad rollup: {e}")))
}
