//! Real-time consumers: they keep the per-minute rollups up to date.

use std::collections::BTreeMap;

use futures::future::try_join_all;
use glassdb::{Collection, Error};

use crate::model::{Batch, Progress, decode_u64, encode_u64, minute, producer_name};
use crate::{Pipeline, Rollup, closed, epochs, producers, progress};

/// The number of segments that one poll consumes at most. A poll that
/// catches up takes up to this many segments in one commit.
pub const CONSUMER_SEGMENTS: u64 = 10;

/// Consumes the closed segments of all producers.
///
/// It reads the micro-batches of closed segments in read-only transactions.
/// So it never writes the collections of a producer, and a producer never
/// waits for it. Then one transaction adds the clicks to the rollups of this
/// consumer and moves the `progress` key of the producer past the segments.
///
/// Any number of consumers can run. Each consumer has home producers, and it
/// takes the segments of another producer only when that producer falls
/// [`STEAL_AFTER`] segments behind, for example because its consumer is slow
/// or stopped. Two consumers that take the same segments conflict on the
/// `progress` key: one commits, and the other moves to another producer.
///
/// Two consumers must not share an `id`, because each consumer owns its rollup
/// keys.
pub struct Consumer {
    pipeline: Pipeline,
    id: u32,
    consumers: u32,
}

/// The closed segments that wait for a consumer, at which another consumer
/// takes them.
pub const STEAL_AFTER: u64 = 2;

/// The result of one attempt on one producer.
enum Take {
    /// Nothing to consume.
    Idle,
    /// The segments were consumed. The list is empty when they had no
    /// micro-batch.
    Consumed(Vec<Batch>),
    /// Another consumer took the segments first.
    Lost,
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

    /// Consumes the next closed segments of one producer, and returns their
    /// micro-batches. Returns an empty list when no producer has a closed
    /// segment for this consumer.
    pub async fn poll(&self) -> Result<Vec<Batch>, Error> {
        let log = &self.pipeline.log;
        let producers = self
            .pipeline
            .read(|tx| async move { producers(&tx, log).await })
            .await?;
        let (home, others): (Vec<_>, Vec<_>) = producers
            .iter()
            .partition(|(p, _)| p % self.consumers == self.id);
        let tries = home
            .iter()
            .map(|p| (p, 1))
            .chain(others.iter().map(|p| (p, STEAL_AFTER)));
        for ((producer, dir), backlog) in tries {
            match self.take(*producer, dir, backlog).await? {
                Take::Consumed(batches) if !batches.is_empty() => return Ok(batches),
                Take::Idle | Take::Consumed(_) | Take::Lost => {}
            }
        }
        Ok(Vec::new())
    }

    /// Consumes the next closed segments of `producer`, when at least
    /// `backlog` closed segments wait.
    async fn take(&self, producer: u32, dir: &Collection, backlog: u64) -> Result<Take, Error> {
        let p = &self.pipeline;
        let (seen, closed, epochs) = p
            .read(|tx| async move {
                Ok((
                    progress(&tx, &p.progress, producer).await?,
                    closed(&tx, dir).await?,
                    epochs(&tx, dir).await?,
                ))
            })
            .await?;

        // Segments of an epoch without a collection have no micro-batch: the
        // producer creates the collection before its first write, and the
        // archiver drops it only after the consumers took all of it.
        let start = seen.clone().unwrap_or_default();
        let from = start.next;
        if closed.saturating_sub(from) < backlog {
            return Ok(Take::Idle);
        }
        let t = p.timing;
        let next = epochs.iter().find(|(e, _)| t.epoch_end(*e) > from);
        let (from, upto, batches) = match next {
            Some((epoch, collection)) if t.epoch_start(*epoch).max(from) < closed => {
                let from = t.epoch_start(*epoch).max(from);
                let upto = closed
                    .min(t.epoch_end(*epoch))
                    .min(from + CONSUMER_SEGMENTS);
                (from, upto, p.read_segments(collection, from..upto).await?)
            }
            _ if from < closed => (from, closed, Vec::new()),
            _ => return Ok(Take::Idle),
        };
        debug_assert!(batches.iter().all(
            |b| (from..upto).contains(&b.segment) && t.epoch_of(b.segment) == t.epoch_of(from)
        ));

        // The batches are in key order, so the copies of one micro-batch come
        // after it. A copy of a micro-batch that an earlier take counted is at
        // or below the mark of its stream.
        let mut marks = start.marks;
        let batches: Vec<Batch> = batches.into_iter().filter(|b| marks.take(b)).collect();
        let progress = Progress { next: upto, marks };
        let mut deltas: BTreeMap<u64, Rollup> = BTreeMap::new();
        for batch in &batches {
            for click in &batch.clicks {
                *deltas
                    .entry(minute(click.ts_ms))
                    .or_default()
                    .entry(click.page.clone())
                    .or_default() += 1;
            }
        }
        let id = self.id;
        let committed =
            p.db.tx(|tx| {
                let (deltas, progress, seen) = (deltas.clone(), &progress, &seen);
                async move {
                    let key = producer_name(producer);
                    let current = tx
                        .read(&p.progress, &key)
                        .await?
                        .map(|v| Progress::decode(&v))
                        .transpose()?;
                    if current.as_ref() != seen.as_ref() {
                        // Another consumer took these segments, or an earlier
                        // attempt of this one whose result was in doubt.
                        return Ok(false);
                    }
                    tx.write(&p.progress, &key, &progress.encode())?;
                    // Only this consumer writes its rollup keys, so the
                    // read-modify-write of a counter does not conflict with
                    // other consumers.
                    let keys: Vec<Vec<u8>> = deltas.keys().map(|m| rollup_key(*m, id)).collect();
                    let values = try_join_all(keys.iter().map(|k| tx.read(&p.rollups, k))).await?;
                    for ((key, delta), value) in keys.iter().zip(deltas.into_values()).zip(values) {
                        let mut rollup = value
                            .map(|v| decode_rollup(&v))
                            .transpose()?
                            .unwrap_or_default();
                        for (page, n) in delta {
                            *rollup.entry(page).or_default() += n;
                        }
                        tx.write(&p.rollups, key, &encode_rollup(&rollup))?;
                    }
                    Ok(true)
                }
            })
            .await?;
        Ok(if committed {
            Take::Consumed(batches)
        } else {
            Take::Lost
        })
    }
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
