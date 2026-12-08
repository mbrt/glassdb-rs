//! A click-stream pipeline on GlassDB: many streams, exactly-once real-time
//! rollups, and a Parquet archive.
//!
//! The design keeps hot data small and gives each piece of data one writer:
//!
//! ```text
//!  producer instance p            consumers              archiver
//!  (streams of a range)           (any number)
//!        │                             │                     │
//!        ▼                             ▼                     ▼
//!  log/p/<epoch>  ── closed ──►  rollups, progress   manifest, Parquet files
//!  log/p "closed"   segments                         (drops archived epochs)
//! ```
//!
//! - A [`Producer`] instance owns the collection `log/<p>`. Its [`Stream`]s
//!   write micro-batches into one child collection for each epoch, under keys
//!   that sort by segment. No other instance writes these collections, so the
//!   leaves of a producer have one writer.
//! - When every micro-batch of a segment is acknowledged, the producer closes
//!   the segment: it moves the `closed` key of `log/<p>` past it. Then the
//!   consumers can take the segment.
//! - A [`Consumer`] reads closed segments in read-only transactions, so it
//!   never writes the collections of a producer. Then one transaction adds the
//!   clicks to the consumer's own rollup keys and moves the `progress` key of
//!   the producer past the segments. Two consumers that take the same segments
//!   conflict on that key, and the one that loses moves to another producer.
//! - The [`Archiver`] writes a consumed epoch to a Parquet file. One
//!   transaction adds the file to the `manifest` and drops the epoch
//!   collection.
//!
//! Each click counts once because of its ID, not because of the segments. A
//! micro-batch has the ID of its stream and its sequence number, and a stream
//! sends its micro-batches in order. When a producer instance stops, its source
//! sends the unacknowledged micro-batch again, with the same ID, through a new
//! instance ([`Stream::resume`]). A write of the old instance can still land
//! later, in a segment that the consumers took already. So the consumers and
//! the archiver both keep the highest sequence number that they took for each
//! stream ([`Marks`]), and skip a micro-batch at or below it. Then the rollups
//! and the archive each hold every ID once. A [`Snapshot`] reads all of them
//! at one point in time.

mod archive;
mod consumer;
mod model;
mod producer;
#[cfg(test)]
mod tests;

use std::collections::BTreeMap;
use std::time::Duration;

use futures::future::try_join_all;
use glassdb::{Collection, Database, Error, KeyScan, ReadTransaction, StaleDatabaseView};

pub use archive::{Archiver, Lake, Plan};
pub use consumer::{CONSUMER_SEGMENTS, Consumer, STEAL_AFTER};
pub use model::{Batch, Click, ClickId, Marks, Timing, minute};
pub use producer::{Producer, Stream, Unsent};

use consumer::{decode_rollup, rollup_key, rollup_minute};
use model::{Progress, decode_producer_name, decode_u64, producer_name, segment_key};

/// An error of the lake or of GlassDB.
pub type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// The click count of each page.
pub type Rollup = BTreeMap<String, u64>;

/// The click count of each page, for each minute.
pub type Rollups = BTreeMap<u64, Rollup>;

/// The key of a producer collection that holds the first segment that is not
/// closed. Only the producer writes it.
const CLOSED: &[u8] = b"closed";

/// The collections of the pipeline in one database.
#[derive(Clone)]
pub struct Pipeline {
    db: Database,
    timing: Timing,
    log: Collection,
    progress: Collection,
    rollups: Collection,
    manifest: Collection,
    archived: Collection,
}

impl Pipeline {
    /// Opens the collections of the pipeline with the default [`Timing`], and
    /// creates the ones that are missing.
    pub async fn open(db: Database) -> Result<Self, Error> {
        Self::open_with_timing(db, Timing::default()).await
    }

    /// Opens the collections of the pipeline with `timing`. Every instance of
    /// the pipeline must use the same timing.
    pub async fn open_with_timing(db: Database, timing: Timing) -> Result<Self, Error> {
        if timing.segment < Duration::from_millis(1) || timing.epoch_segments == 0 {
            return Err(Error::InvalidInput(format!("bad timing: {timing:?}")));
        }
        Ok(Self {
            log: db.create_collection_if_absent("log").await?,
            progress: db.create_collection_if_absent("progress").await?,
            rollups: db.create_collection_if_absent("rollups").await?,
            manifest: db.create_collection_if_absent("manifest").await?,
            archived: db.create_collection_if_absent("archived").await?,
            timing,
            db,
        })
    }

    pub fn db(&self) -> &Database {
        &self.db
    }

    pub fn timing(&self) -> Timing {
        self.timing
    }

    /// Reads the rollups from `from_minute` on through `view`. With a warm
    /// cache, this often needs no request to object storage.
    pub async fn rollups(
        &self,
        view: &StaleDatabaseView,
        from_minute: u64,
    ) -> Result<Rollups, Error> {
        let start = &rollup_key(from_minute, 0);
        view.read_tx(|tx| async move {
            read_rollups(&tx, &self.rollups, KeyScan::range(start, &[0xff; 13])).await
        })
        .await
    }

    /// Returns `true` when every producer has archived all of its closed
    /// segments: no epoch collection is left.
    pub async fn is_drained(&self) -> Result<bool, Error> {
        self.read(|tx| async move {
            for (_, dir) in producers(&tx, &self.log).await? {
                if tx.iter_collections(&dir).await?.next().is_some() {
                    return Ok(false);
                }
            }
            Ok(true)
        })
        .await
    }

    /// Reads the whole state of the pipeline at one point in time. It sees
    /// every transaction that committed before the call.
    ///
    /// All the micro-batches in GlassDB count against the operation limit of
    /// one transaction, so the consumers and the archiver must keep up.
    pub async fn snapshot(&self) -> Result<Snapshot, Error> {
        self.read(|tx| async move {
            let files = scan_all(&tx, &self.manifest, KeyScan::all()).await?;
            let files = files
                .into_iter()
                .map(|f| String::from_utf8(f).map_err(|_| Error::internal("bad file name")))
                .collect::<Result<_, _>>()?;
            let (mut consumed, mut pending) = (Vec::new(), Vec::new());
            let mut counted = Marks::default();
            for (producer, dir) in producers(&tx, &self.log).await? {
                let progress = progress(&tx, &self.progress, producer)
                    .await?
                    .unwrap_or_default();
                counted.extend(progress.marks);
                for (_, epoch) in epochs(&tx, &dir).await? {
                    for (key, value) in read_values(&tx, &epoch, KeyScan::all()).await? {
                        let batch = Batch::decode(&key, &value)?;
                        if batch.segment < progress.next {
                            consumed.push(batch);
                        } else {
                            pending.push(batch);
                        }
                    }
                }
            }
            Ok(Snapshot {
                files,
                consumed,
                pending,
                counted,
                rollups: read_rollups(&tx, &self.rollups, KeyScan::all()).await?,
            })
        })
        .await
    }

    /// Runs `f` in a read-only transaction that sees every transaction that
    /// committed before the call.
    async fn read<T, F, Fut>(&self, f: F) -> Result<T, Error>
    where
        F: FnMut(ReadTransaction) -> Fut + Send,
        Fut: std::future::Future<Output = Result<T, Error>> + Send,
        T: Send,
    {
        // A view with a zero bound gives the same result as a read-only
        // `Database::tx`.
        self.db.stale(Duration::ZERO).read_tx(f).await
    }

    /// Reads the micro-batches of `segments` from the collection of one
    /// epoch, in read-only transactions of at most `PAGE` keys each.
    ///
    /// The segments must be closed. Then only a late copy of a micro-batch can
    /// still land in them, and the source sends that micro-batch again. So the
    /// micro-batches need not be read in one transaction: a copy that a page
    /// misses comes later, under the same ID.
    async fn read_segments(
        &self,
        epoch: &Collection,
        segments: std::ops::Range<u64>,
    ) -> Result<Vec<Batch>, Error> {
        let (start, end) = (segment_key(segments.start), segment_key(segments.end));
        let mut batches = Vec::new();
        let mut after: Option<Vec<u8>> = None;
        loop {
            let after_key = after.clone();
            let (page, next) = self
                .read(|tx| {
                    let after_key = after_key.clone();
                    async move {
                        let scan = KeyScan::range(&start, &end);
                        let scan = match &after_key {
                            Some(after) => scan.after(after),
                            None => scan,
                        };
                        let page = tx.scan_keys(epoch, scan.limit(PAGE)).await?;
                        let next = page.next_after().map(<[u8]>::to_vec);
                        let keys = page.into_keys();
                        let values = try_join_all(keys.iter().map(|k| tx.read(epoch, k))).await?;
                        let batches = keys
                            .iter()
                            .zip(values)
                            .filter_map(|(k, v)| v.map(|v| Batch::decode(k, &v)))
                            .collect::<Result<Vec<_>, _>>()?;
                        Ok((batches, next))
                    }
                })
                .await?;
            batches.extend(page);
            if next.is_none() {
                return Ok(batches);
            }
            after = next;
        }
    }
}

/// The state of the pipeline at one point in time.
#[derive(Debug, Clone)]
pub struct Snapshot {
    /// The archived files, from the manifest.
    pub files: Vec<String>,
    /// Micro-batches of consumed segments that wait for the archiver. A copy
    /// of a micro-batch can be here and in `pending` or in a file too.
    pub consumed: Vec<Batch>,
    /// Micro-batches that wait for a consumer.
    pub pending: Vec<Batch>,
    /// The highest sequence number of each stream that the consumers took. The
    /// rollups count exactly the micro-batches at or below these marks.
    pub counted: Marks,
    /// The rollups of the consumed clicks.
    pub rollups: Rollups,
}

impl Snapshot {
    /// Returns every click of the pipeline: the archive and the micro-batches
    /// in GlassDB. A click that was sent twice can appear twice.
    pub fn clicks(&self, lake: &Lake) -> Result<Vec<(ClickId, Click)>, BoxError> {
        let mut clicks = Vec::new();
        for file in &self.files {
            clicks.extend(lake.read(file)?);
        }
        for batch in self.consumed.iter().chain(&self.pending) {
            clicks.extend(batch.ids().zip(batch.clicks.iter().cloned()));
        }
        Ok(clicks)
    }
}

const PAGE: usize = 1000;

/// Returns the producers and their collections.
async fn producers(
    tx: &ReadTransaction,
    log: &Collection,
) -> Result<Vec<(u32, Collection)>, Error> {
    tx.iter_collections(log)
        .await?
        .map(|entry| Ok((decode_producer_name(&entry.name)?, entry.collection)))
        .collect()
}

/// Returns the epochs of a producer that are not archived yet, oldest first.
async fn epochs(tx: &ReadTransaction, dir: &Collection) -> Result<Vec<(u64, Collection)>, Error> {
    tx.iter_collections(dir)
        .await?
        .map(|entry| Ok((decode_u64(&entry.name)?, entry.collection)))
        .collect()
}

/// Returns the first segment of a producer that is not closed.
async fn closed(tx: &ReadTransaction, dir: &Collection) -> Result<u64, Error> {
    tx.read(dir, CLOSED)
        .await?
        .map(|v| decode_u64(&v))
        .transpose()
        .map(|c| c.unwrap_or(0))
}

/// Returns the progress of the consumers on a producer.
async fn progress(
    tx: &ReadTransaction,
    progress: &Collection,
    producer: u32,
) -> Result<Option<Progress>, Error> {
    tx.read(progress, &producer_name(producer))
        .await?
        .map(|v| Progress::decode(&v))
        .transpose()
}

async fn scan_all(
    tx: &ReadTransaction,
    c: &Collection,
    scan: KeyScan<'_>,
) -> Result<Vec<Vec<u8>>, Error> {
    let mut keys = Vec::new();
    let mut after: Option<Vec<u8>> = None;
    loop {
        let page_scan = match &after {
            Some(after) => scan.after(after),
            None => scan,
        };
        let page = tx.scan_keys(c, page_scan.limit(PAGE)).await?;
        after = page.next_after().map(<[u8]>::to_vec);
        keys.extend(page.into_keys());
        if after.is_none() {
            return Ok(keys);
        }
    }
}

async fn read_values(
    tx: &ReadTransaction,
    c: &Collection,
    scan: KeyScan<'_>,
) -> Result<Vec<(Vec<u8>, Vec<u8>)>, Error> {
    let keys = scan_all(tx, c, scan).await?;
    let values = try_join_all(keys.iter().map(|k| tx.read(c, k))).await?;
    Ok(keys
        .into_iter()
        .zip(values)
        .filter_map(|(k, v)| v.map(|v| (k, v)))
        .collect())
}

async fn read_rollups(
    tx: &ReadTransaction,
    c: &Collection,
    scan: KeyScan<'_>,
) -> Result<Rollups, Error> {
    let mut rollups = Rollups::new();
    for (key, value) in read_values(tx, c, scan).await? {
        let minute = rollup_minute(&key)?;
        for (page, n) in decode_rollup(&value)? {
            *rollups.entry(minute).or_default().entry(page).or_default() += n;
        }
    }
    Ok(rollups)
}
