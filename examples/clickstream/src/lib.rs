//! A click-stream pipeline on GlassDB: many streams, exactly-once real-time
//! rollups, and a Parquet archive.
//!
//! Each stage reads in read-only transactions, and then writes in one small
//! transaction:
//!
//! ```text
//!  producer p                consumer                    archiver
//!  ──────────                ────────                    ────────
//!  write one micro-batch ──► read the closed        ──►  read consumed micro-batches,
//!  into log/p/<epoch>        segments of p; then add     upload a file; then add the
//!                            them to the rollups and     file to the manifest, move
//!                            move the progress of p      the position of p, and drop
//!                                                        a finished epoch
//! ```
//!
//! - A [`Producer`] instance owns the collection `log/<p>`. Its [`Stream`]s
//!   write micro-batches into one child collection for each epoch, under keys
//!   that sort by segment. No other instance writes these collections.
//! - When every micro-batch of a segment is acknowledged, the producer closes
//!   the segment: it moves the `closed` key of `log/<p>` past it.
//! - A [`Consumer`] reads closed segments of a producer. Then one transaction
//!   adds their clicks to the consumer's own rollup keys and moves the
//!   `progress` key of the producer. Two consumers that take the same segments
//!   conflict on that key, and the one that loses moves to another producer.
//! - The [`Archiver`] reads consumed micro-batches and writes them to a Parquet
//!   file. Then one transaction adds the file to the `manifest`. The upload is a
//!   side effect, so it is never inside a transaction body, which can run more
//!   than once.
//! - The [`Compactor`] merges small files of the manifest into larger ones.
//!   Then one transaction replaces the small files with the larger one.
//!
//! A large read of a stage reads only data that does not change, such as closed
//! segments. A key that other transactions write, such as `progress`, is read in
//! a small transaction. Then the large reads validate cheaply.
//!
//! Two rules make each click count exactly once:
//!
//! 1. **A consumer reads only closed segments.** A segment closes only after
//!    every write into it is acknowledged, so no acknowledged click comes too
//!    late for the consumers.
//! 2. **A click counts once by its ID.** A micro-batch keeps the ID of its
//!    stream and sequence number when the source sends it again, also through a
//!    new producer instance after a crash ([`Stream::resume`]). A write of the
//!    crashed instance can still land later. So the consumers and the archiver
//!    keep the highest sequence number that they took for each stream
//!    ([`Marks`]), and skip a micro-batch at or below it.
//!
//! A [`Snapshot`] is the whole pipeline at one point in time. One read-only
//! transaction of a stale view reads it while the producers write, so it does
//! not need to avoid the data that changes.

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

pub use archive::{ARCHIVE_BATCHES, Archiver, COMPACT_FILES, COMPACT_ROWS, Compactor, Lake, Plan};
pub use consumer::{CONSUMER_BATCHES, Consumer, STEAL_AFTER};
pub use model::{Batch, Click, ClickId, Marks, Timing, minute};
pub use producer::{Producer, Stream, Unsent};

use consumer::{decode_rollup, rollup_key, rollup_minute};
use model::{Archived, Progress, decode_producer_name, decode_u64, producer_name};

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
    /// `log/<producer>/<epoch>`: the micro-batches.
    log: Collection,
    /// `progress/<producer>`: the consumers' position and marks.
    progress: Collection,
    /// `rollups/<minute><consumer>`: the click counts of each consumer.
    rollups: Collection,
    /// `manifest/<file>`: the files of the archive.
    manifest: Collection,
    /// `archived/<producer>`: the archiver's position and marks.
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

    /// Runs `f` in a read-only transaction that sees every transaction that
    /// committed before the call. Every read of the pipeline uses it: a
    /// read-only transaction validates its reads cheaply.
    async fn read<T, F, Fut>(&self, f: F) -> Result<T, Error>
    where
        F: FnMut(ReadTransaction) -> Fut + Send,
        Fut: std::future::Future<Output = Result<T, Error>> + Send,
        T: Send,
    {
        // A view with a zero bound sees every committed transaction.
        self.db.stale(Duration::ZERO).read_tx(f).await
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
            let keys = tx
                .scan_keys(&self.rollups, KeyScan::range(start, &[0xff; 13]))
                .await?
                .into_keys();
            let values = try_join_all(keys.iter().map(|k| tx.read(&self.rollups, k))).await?;
            sum_rollups(keys.iter().zip(values))
        })
        .await
    }

    /// Returns `true` when every producer has archived all of its micro-batches:
    /// no epoch collection is left.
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

    /// Reads the whole state of the pipeline at one point in time through
    /// `view`, with the clicks of the archive.
    ///
    /// While producers write, use a view with a bound above zero. The
    /// micro-batches change faster than a large query can read them, and only
    /// such a view then falls back to a snapshot that GlassDB keeps in its
    /// cache, in place of read locks. The result does not depend on that.
    ///
    /// All the micro-batches in GlassDB count against the operation limit of
    /// one transaction. Raise [`TransactionLimits::max_operations`] of the
    /// database when more of them can wait for the archiver.
    ///
    /// [`TransactionLimits::max_operations`]: glassdb::TransactionLimits::max_operations
    pub async fn snapshot(
        &self,
        view: &StaleDatabaseView,
        lake: &Lake,
    ) -> Result<Snapshot, BoxError> {
        let mut view = view.clone();
        let mut missing: Option<String> = None;
        loop {
            let mut snapshot = self.read_state(&view).await?;
            // The compactor deletes a file only after the manifest stops
            // naming it. Thus a missing file that the manifest still names is
            // lost.
            if let Some(file) = missing.filter(|f| snapshot.files.contains(f)) {
                return Err(format!("the archive file {file} is missing").into());
            }
            match read_files(lake, &snapshot.files).await? {
                Ok(archive) => {
                    snapshot.archive = archive;
                    return Ok(snapshot);
                }
                // A compaction replaced the file after the state that this read
                // saw. A view with the bound of the sleep sees the compaction,
                // and so names the merged file.
                Err(file) => {
                    missing = Some(file);
                    tokio::time::sleep(FILE_RETRY).await;
                    view = self.db.stale(FILE_RETRY);
                }
            }
        }
    }

    /// Reads the state of the pipeline in GlassDB, without the clicks of the
    /// archive.
    async fn read_state(&self, view: &StaleDatabaseView) -> Result<Snapshot, Error> {
        view.read_tx(|tx| async move {
            let files = scan_all(&tx, &self.manifest, KeyScan::all()).await?;
            let files = files
                .into_iter()
                .map(|f| String::from_utf8(f).map_err(|_| Error::internal("bad file name")))
                .collect::<Result<_, _>>()?;
            let (mut consumed, mut pending) = (Vec::new(), Vec::new());
            let mut counted = Marks::default();
            for (producer, dir) in producers(&tx, &self.log).await? {
                let progress = progress(&tx, &self.progress, producer).await?;
                let archived = archived(&tx, &self.archived, producer).await?;
                counted.extend(progress.marks);
                for (_, epoch) in epochs(&tx, &dir).await? {
                    // Micro-batches up to the archiver's position are in
                    // the files already.
                    let after = archived.after.as_deref();
                    let all = read_batches(&tx, &epoch, (&[], &[0xff; 21]), after, None).await?;
                    for batch in all {
                        if batch.segment < progress.next {
                            consumed.push(batch);
                        } else {
                            pending.push(batch);
                        }
                    }
                }
            }
            let keys = scan_all(&tx, &self.rollups, KeyScan::all()).await?;
            let values = try_join_all(keys.iter().map(|k| tx.read(&self.rollups, k))).await?;
            Ok(Snapshot {
                files,
                archive: Vec::new(),
                consumed,
                pending,
                counted,
                rollups: sum_rollups(keys.iter().zip(values))?,
            })
        })
        .await
    }
}

/// The state of the pipeline at one point in time.
#[derive(Debug, Clone)]
pub struct Snapshot {
    /// The archived files, from the manifest.
    pub files: Vec<String>,
    /// The clicks of the archived files.
    pub archive: Vec<(ClickId, Click)>,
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
    pub fn clicks(&self) -> Vec<(ClickId, Click)> {
        let mut clicks = self.archive.clone();
        for batch in self.consumed.iter().chain(&self.pending) {
            clicks.extend(batch.ids().zip(batch.clicks.iter().cloned()));
        }
        clicks
    }
}

/// Reads the clicks of `files`. Returns `Err` with the name of the first file
/// that is missing.
async fn read_files(
    lake: &Lake,
    files: &[String],
) -> Result<Result<Vec<(ClickId, Click)>, String>, BoxError> {
    let (lake, files) = (lake.clone(), files.to_vec());
    tokio::task::spawn_blocking(move || {
        let mut clicks = Vec::new();
        for file in files {
            match lake.read(&file)? {
                Some(rows) => clicks.extend(rows),
                None => return Ok(Err(file)),
            }
        }
        Ok(Ok(clicks))
    })
    .await?
}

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
    let value = tx.read(dir, CLOSED).await?;
    value.map_or(Ok(0), |v| decode_u64(&v))
}

/// Returns the progress of the consumers on a producer.
async fn progress(tx: &ReadTransaction, c: &Collection, producer: u32) -> Result<Progress, Error> {
    let value = tx.read(c, &producer_name(producer)).await?;
    value.map_or(Ok(Progress::default()), |v| Progress::decode(&v))
}

/// Returns the position of the archiver on a producer.
async fn archived(tx: &ReadTransaction, c: &Collection, producer: u32) -> Result<Archived, Error> {
    let value = tx.read(c, &producer_name(producer)).await?;
    Archived::decode(value.as_deref())
}

/// Reads the micro-batches of `epoch` from the key `start` (or after the key
/// `after`) to the key `end`, in key order, at most `limit` of them.
async fn read_batches(
    tx: &ReadTransaction,
    epoch: &Collection,
    (start, end): (&[u8], &[u8]),
    after: Option<&[u8]>,
    limit: Option<usize>,
) -> Result<Vec<Batch>, Error> {
    let scan = KeyScan::range(start, end);
    let scan = match after {
        Some(after) => scan.after(after),
        None => scan,
    };
    let keys = match limit {
        Some(limit) => tx.scan_keys(epoch, scan.limit(limit)).await?.into_keys(),
        None => scan_all(tx, epoch, scan).await?,
    };
    read_values(tx, epoch, &keys).await
}

/// Reads the micro-batches of `keys`.
async fn read_values(
    tx: &ReadTransaction,
    epoch: &Collection,
    keys: &[Vec<u8>],
) -> Result<Vec<Batch>, Error> {
    let values = try_join_all(keys.iter().map(|k| tx.read(epoch, k))).await?;
    keys.iter()
        .zip(values)
        .filter_map(|(k, v)| v.map(|v| Batch::decode(k, &v)))
        .collect()
}

const PAGE: usize = 1000;

/// The wait before a query reads the manifest again after it found a file
/// missing.
const FILE_RETRY: Duration = Duration::from_millis(100);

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

/// Adds up the rollup keys of all consumers.
fn sum_rollups<'a>(
    entries: impl Iterator<Item = (&'a Vec<u8>, Option<Vec<u8>>)>,
) -> Result<Rollups, Error> {
    let mut rollups = Rollups::new();
    for (key, value) in entries {
        let Some(value) = value else { continue };
        let minute = rollup_minute(key)?;
        for (page, n) in decode_rollup(&value)? {
            *rollups.entry(minute).or_default().entry(page).or_default() += n;
        }
    }
    Ok(rollups)
}
