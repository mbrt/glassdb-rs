//! A small click-stream pipeline on GlassDB: exactly-once rollups and an
//! archive, in three write transactions.
//!
//! ```text
//!  producer               consumer                     archiver
//!  ────────               ────────                     ────────
//!  write one micro-batch  move micro-batches from      move micro-batches from
//!  into `hot`        ──►  `hot` to `staged`, and  ──►  `staged` to a file, and add
//!                         add them to `rollups`        the file to `manifest`
//! ```
//!
//! Each stage writes in one transaction, so each click that the consumer
//! counted is in exactly one place at any time: `staged`, or a file of the
//! manifest. And the rollups count exactly the clicks in `staged` and in the
//! files.
//!
//! A click counts once by its ID, its stream and the sequence number of its
//! micro-batch. A stream sends its micro-batches in order. When a send fails,
//! the stream sends the same micro-batch again, and an earlier send can still
//! land later. So the consumer keeps the highest sequence number of each
//! stream in `cursors`, and drops a micro-batch at or below it.
//!
//! This example is easy to follow, and it works at a low load. The
//! `clickstream` example does the same at a high load, and the README of the
//! repository compares the two.

use std::collections::BTreeMap;
use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use futures::future::try_join_all;
use glassdb::{Collection, Database, Error, KeyScan, Transaction};
use serde::{Deserialize, Serialize};

/// An error of the lake or of GlassDB.
pub type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// The click count of each page, for each minute.
pub type Rollups = BTreeMap<u64, BTreeMap<String, u64>>;

/// The micro-batches that one consume step takes at most.
pub const STEP: usize = 200;

/// The micro-batches of one archive file. The archiver writes a file only when
/// this many wait, so that the files are large. [`Archiver::flush`] writes the
/// rest. The commit of a file reads and deletes each micro-batch of `staged`,
/// and writes one manifest entry. Thus this value stays below half of the
/// operation limit of a transaction.
pub const ARCHIVE_BATCHES: usize = 2000;

/// One page view.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Click {
    /// The time of the click, in milliseconds since the Unix epoch.
    pub ts_ms: u64,
    pub page: String,
}

/// The identity of one click: its stream, the sequence number of its
/// micro-batch, and its position in the micro-batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct ClickId {
    pub stream: u32,
    pub seq: u64,
    pub idx: u32,
}

/// A micro-batch of clicks from one stream. One GlassDB key holds it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Batch {
    pub stream: u32,
    pub seq: u64,
    pub clicks: Vec<Click>,
}

impl Batch {
    pub fn ids(&self) -> impl Iterator<Item = ClickId> + '_ {
        (0..self.clicks.len() as u32).map(|idx| ClickId {
            stream: self.stream,
            seq: self.seq,
            idx,
        })
    }

    /// The key sorts by stream, then by sequence number.
    fn key(&self) -> Vec<u8> {
        [&self.stream.to_be_bytes()[..], &self.seq.to_be_bytes()].concat()
    }

    fn value(&self) -> Vec<u8> {
        serde_json::to_vec(&self.clicks).expect("clicks always serialize")
    }

    fn decode(key: &[u8], value: &[u8]) -> Result<Self, Error> {
        let bad = || Error::internal("bad micro-batch");
        Ok(Self {
            stream: u32::from_be_bytes(key.get(..4).ok_or_else(bad)?.try_into().unwrap()),
            seq: u64::from_be_bytes(key.get(4..12).ok_or_else(bad)?.try_into().unwrap()),
            clicks: serde_json::from_slice(value).map_err(|_| bad())?,
        })
    }
}

/// The collections of the pipeline.
#[derive(Clone)]
pub struct Pipeline {
    db: Database,
    hot: Collection,
    staged: Collection,
    cursors: Collection,
    rollups: Collection,
    manifest: Collection,
}

impl Pipeline {
    /// Opens the collections of the pipeline, and creates the missing ones.
    pub async fn open(db: Database) -> Result<Self, Error> {
        Ok(Self {
            hot: db.create_collection_if_absent("hot").await?,
            staged: db.create_collection_if_absent("staged").await?,
            cursors: db.create_collection_if_absent("cursors").await?,
            rollups: db.create_collection_if_absent("rollups").await?,
            manifest: db.create_collection_if_absent("manifest").await?,
            db,
        })
    }

    pub fn db(&self) -> &Database {
        &self.db
    }

    /// Returns `true` when no micro-batch waits for the consumer or the
    /// archiver.
    pub async fn is_drained(&self) -> Result<bool, Error> {
        self.db
            .tx(|tx| async move {
                for c in [&self.hot, &self.staged] {
                    if !tx
                        .scan_keys(c, KeyScan::all().limit(1))
                        .await?
                        .into_keys()
                        .is_empty()
                    {
                        return Ok(false);
                    }
                }
                Ok(true)
            })
            .await
    }

    /// Reads the whole pipeline at one point in time. Every key counts against
    /// the operation limit of one transaction, so call it when the pipeline is
    /// small.
    pub async fn snapshot(&self) -> Result<Snapshot, Error> {
        self.db
            .tx(|tx| async move {
                let manifest = read_all(&tx, &self.manifest, usize::MAX).await?;
                let files = manifest
                    .into_iter()
                    .map(|(name, _)| String::from_utf8_lossy(&name).into_owned());
                let decode = |(k, v): (Vec<u8>, Vec<u8>)| Batch::decode(&k, &v);
                let hot = read_all(&tx, &self.hot, usize::MAX).await?;
                let staged = read_all(&tx, &self.staged, usize::MAX).await?;
                let mut rollups = Rollups::new();
                for (key, value) in read_all(&tx, &self.rollups, usize::MAX).await? {
                    let minute = u64::from_be_bytes(
                        key.try_into().map_err(|_| Error::internal("bad rollup"))?,
                    );
                    let counts = serde_json::from_slice(&value)
                        .map_err(|_| Error::internal("bad rollup"))?;
                    rollups.insert(minute, counts);
                }
                Ok(Snapshot {
                    files: files.collect(),
                    hot: hot.into_iter().map(decode).collect::<Result<_, _>>()?,
                    staged: staged.into_iter().map(decode).collect::<Result<_, _>>()?,
                    rollups,
                })
            })
            .await
    }
}

/// The state of the pipeline at one point in time.
#[derive(Debug, Clone)]
pub struct Snapshot {
    pub files: Vec<String>,
    /// Micro-batches that wait for the consumer. A copy of a consumed
    /// micro-batch can also wait here, until the consumer drops it.
    pub hot: Vec<Batch>,
    /// Consumed micro-batches that wait for the archiver.
    pub staged: Vec<Batch>,
    pub rollups: Rollups,
}

/// The only writer of one stream: it sends clicks as micro-batches.
pub struct Stream {
    pipeline: Pipeline,
    id: u32,
    seq: u64,
    buffer: Vec<Click>,
    pending: Option<Batch>,
}

impl Stream {
    /// Starts the stream `id`. Its sequence numbers start from the clock, so a
    /// restarted stream does not reuse them. This needs a clock that does not
    /// go back across a restart: the consumer drops a micro-batch at or below
    /// the cursor of its stream.
    pub fn new(pipeline: Pipeline, id: u32) -> Self {
        let seq = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock is after the epoch")
            .as_micros() as u64;
        Self {
            pipeline,
            id,
            seq,
            buffer: Vec::new(),
            pending: None,
        }
    }

    pub fn push(&mut self, click: Click) {
        self.buffer.push(click);
    }

    pub fn has_unsent(&self) -> bool {
        self.pending.is_some() || !self.buffer.is_empty()
    }

    /// The transaction of the producer: one blind write of one micro-batch
    /// into `hot`. Returns the micro-batch when it is durable.
    ///
    /// After an error or a cancel, call it again: it sends the same
    /// micro-batch, with the same key, and the buffered clicks wait.
    pub async fn flush(&mut self) -> Result<Option<Batch>, Error> {
        if self.pending.is_none() {
            if self.buffer.is_empty() {
                return Ok(None);
            }
            self.seq += 1;
            let clicks = std::mem::take(&mut self.buffer);
            self.pending = Some(Batch {
                stream: self.id,
                seq: self.seq,
                clicks,
            });
        }
        let batch = self.pending.as_ref().expect("pending is set above");
        self.pipeline
            .hot
            .write(&batch.key(), &batch.value())
            .await?;
        Ok(self.pending.take())
    }
}

/// The transaction of the consumer: moves up to [`STEP`] micro-batches from
/// `hot` to `staged`, drops copies, adds the clicks to the rollups, and moves
/// the cursors. Returns the new micro-batches.
pub async fn consume(p: &Pipeline) -> Result<Vec<Batch>, Error> {
    p.db.tx(|tx| async move {
        let batches = read_all(&tx, &p.hot, STEP).await?;
        // The cursors of the streams of this step, all read at once.
        let mut streams: Vec<u32> = batches
            .iter()
            .map(|(k, _)| u32::from_be_bytes(k[..4].try_into().unwrap()))
            .collect();
        streams.dedup();
        let keys: Vec<[u8; 4]> = streams.iter().map(|s| s.to_be_bytes()).collect();
        let values = try_join_all(keys.iter().map(|k| read_u64(&tx, &p.cursors, k))).await?;
        let mut cursors: BTreeMap<u32, u64> = streams.into_iter().zip(values).collect();
        let mut moved = Vec::new();
        let mut counts: Rollups = BTreeMap::new();
        let mut taken = Vec::new();
        for (key, value) in batches {
            tx.delete(&p.hot, &key)?;
            let batch = Batch::decode(&key, &value)?;
            let cursor = cursors.get_mut(&batch.stream).expect("read above");
            if batch.seq <= *cursor {
                // A copy of a micro-batch that a step took already.
                continue;
            }
            *cursor = batch.seq;
            moved.push(batch.stream);
            tx.write(&p.staged, &key, &value)?;
            for click in &batch.clicks {
                let minute = counts.entry(click.ts_ms / 60_000).or_default();
                *minute.entry(click.page.clone()).or_default() += 1;
            }
            taken.push(batch);
        }
        moved.dedup();
        for stream in moved {
            tx.write(
                &p.cursors,
                &stream.to_be_bytes(),
                &cursors[&stream].to_be_bytes(),
            )?;
        }
        for (minute, delta) in counts {
            let key = minute.to_be_bytes();
            let mut current: BTreeMap<String, u64> = match tx.read(&p.rollups, &key).await? {
                Some(v) => serde_json::from_slice(&v).map_err(|_| Error::internal("bad rollup"))?,
                None => BTreeMap::new(),
            };
            for (page, n) in delta {
                *current.entry(page).or_default() += n;
            }
            tx.write(
                &p.rollups,
                &key,
                &serde_json::to_vec(&current).expect("rollups serialize"),
            )?;
        }
        Ok(taken)
    })
    .await
}

/// A directory of archive files, one JSON click per line. It stands in for a
/// bucket of object storage. A file is part of the archive only when the
/// manifest names it.
#[derive(Debug, Clone)]
pub struct Lake {
    dir: PathBuf,
}

impl Lake {
    pub fn new(dir: impl Into<PathBuf>) -> std::io::Result<Self> {
        let dir = dir.into();
        fs::create_dir_all(&dir)?;
        Ok(Self { dir })
    }

    pub fn read(&self, name: &str) -> Result<Vec<(ClickId, Click)>, BoxError> {
        let file = BufReader::new(fs::File::open(self.dir.join(name))?);
        file.lines()
            .map(|line| Ok(serde_json::from_str(&line?)?))
            .collect()
    }

    /// Writes a new file, which appears complete or not at all.
    fn write(&self, batches: &[Batch]) -> Result<String, BoxError> {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        // The time makes the name unique across restarts, and the counter
        // within one process.
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock is after the epoch")
            .as_nanos();
        let n = COUNTER.fetch_add(1, Ordering::Relaxed);
        let name = format!("part-{nanos:024}-{}-{n}.jsonl", std::process::id());
        let tmp = self.dir.join(format!(".{name}.tmp"));
        let mut file = fs::File::create(&tmp)?;
        for batch in batches {
            for row in batch.ids().zip(&batch.clicks) {
                writeln!(file, "{}", serde_json::to_string(&row)?)?;
            }
        }
        file.sync_all()?;
        fs::rename(&tmp, self.dir.join(&name))?;
        Ok(name)
    }
}

/// Moves micro-batches from `staged` to files of the lake. The upload is a
/// side effect, so it is not in a transaction body, which can run more than
/// once.
pub struct Archiver {
    pipeline: Pipeline,
    lake: Lake,
}

impl Archiver {
    pub fn new(pipeline: Pipeline, lake: Lake) -> Self {
        Self { pipeline, lake }
    }

    /// Archives [`ARCHIVE_BATCHES`] micro-batches, when that many wait.
    /// Returns how many it archived.
    pub async fn run_once(&self) -> Result<usize, BoxError> {
        self.archive(ARCHIVE_BATCHES).await
    }

    /// Archives the micro-batches that wait, also fewer than
    /// [`ARCHIVE_BATCHES`]. Returns how many it archived.
    pub async fn flush(&self) -> Result<usize, BoxError> {
        self.archive(1).await
    }

    /// Archives up to [`ARCHIVE_BATCHES`] micro-batches, when at least `min`
    /// wait.
    async fn archive(&self, min: usize) -> Result<usize, BoxError> {
        let p = &self.pipeline;
        // A read-only transaction picks the micro-batches.
        let staged =
            p.db.tx(|tx| async move { read_all(&tx, &p.staged, ARCHIVE_BATCHES).await })
                .await?;
        if staged.len() < min {
            return Ok(0);
        }
        let batches = staged
            .iter()
            .map(|(k, v)| Batch::decode(k, v))
            .collect::<Result<Vec<_>, _>>()?;
        let file = self.lake.write(&batches)?;
        Ok(if self.commit(&staged, &file).await? {
            batches.len()
        } else {
            0
        })
    }

    /// The transaction of the archiver: deletes the micro-batches from
    /// `staged`, and adds `file` to the manifest. Returns `false` when a
    /// micro-batch is gone already. Then `file` is an orphan, which queries
    /// ignore.
    pub async fn commit(&self, staged: &[(Vec<u8>, Vec<u8>)], file: &str) -> Result<bool, Error> {
        let p = &self.pipeline;
        p.db.tx(|tx| async move {
            let values = try_join_all(staged.iter().map(|(k, _)| tx.read(&p.staged, k))).await?;
            if values.iter().any(Option::is_none) {
                return Ok(false);
            }
            for (key, _) in staged {
                tx.delete(&p.staged, key)?;
            }
            tx.write(&p.manifest, file.as_bytes(), &[])?;
            Ok(true)
        })
        .await
    }
}

/// Reads up to `limit` keys and values of a collection, in key order.
async fn read_all(
    tx: &Transaction,
    c: &Collection,
    limit: usize,
) -> Result<Vec<(Vec<u8>, Vec<u8>)>, Error> {
    let mut keys = Vec::new();
    let mut after: Option<Vec<u8>> = None;
    while keys.len() < limit {
        let scan = match &after {
            Some(after) => KeyScan::all().after(after),
            None => KeyScan::all(),
        };
        let page = tx
            .scan_keys(c, scan.limit((limit - keys.len()).min(1000)))
            .await?;
        after = page.next_after().map(<[u8]>::to_vec);
        keys.extend(page.into_keys());
        if after.is_none() {
            break;
        }
    }
    let values = try_join_all(keys.iter().map(|k| tx.read(c, k))).await?;
    Ok(keys
        .into_iter()
        .zip(values)
        .filter_map(|(k, v)| v.map(|v| (k, v)))
        .collect())
}

async fn read_u64(tx: &Transaction, c: &Collection, key: &[u8]) -> Result<u64, Error> {
    let value = tx.read(c, key).await?;
    value.map_or(Ok(0), |v| {
        v.try_into()
            .map(u64::from_be_bytes)
            .map_err(|_| Error::internal("bad u64"))
    })
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use glassdb::memory::MemoryBackend;

    use super::*;

    /// A copy of a micro-batch that lands after the consumer took it counts
    /// once.
    #[tokio::test]
    async fn a_late_copy_counts_once() {
        let db = Database::open("late", Arc::new(MemoryBackend::new()))
            .await
            .unwrap();
        let p = Pipeline::open(db).await.unwrap();
        let mut stream = Stream::new(p.clone(), 7);
        stream.push(Click {
            ts_ms: 0,
            page: "/".into(),
        });
        let batch = stream.flush().await.unwrap().unwrap();
        assert_eq!(consume(&p).await.unwrap().len(), 1);

        // The copy of an earlier send lands again in `hot`.
        p.hot.write(&batch.key(), &batch.value()).await.unwrap();
        assert!(consume(&p).await.unwrap().is_empty(), "the copy is dropped");

        let snapshot = p.snapshot().await.unwrap();
        assert!(snapshot.hot.is_empty());
        let rolled_up: u64 = snapshot.rollups.values().flat_map(|r| r.values()).sum();
        assert_eq!(rolled_up, 1, "the rollups count the click once");
    }

    /// Sends `n` micro-batches of one click each, and consumes them all.
    async fn send_and_consume(p: &Pipeline, streams: &mut [Stream], n: usize) {
        let len = streams.len();
        let sends = streams
            .iter_mut()
            .enumerate()
            .map(|(i, stream)| async move {
                for _ in (i..n).step_by(len) {
                    stream.push(Click {
                        ts_ms: 0,
                        page: "/".into(),
                    });
                    stream.flush().await.unwrap().unwrap();
                }
            });
        futures::future::join_all(sends).await;
        while !consume(p).await.unwrap().is_empty() {}
    }

    /// The archiver writes a file only for a full chunk.
    #[tokio::test]
    async fn the_archiver_writes_full_chunks() {
        let db = Database::open("chunks", Arc::new(MemoryBackend::new()))
            .await
            .unwrap();
        let p = Pipeline::open(db).await.unwrap();
        let lake_dir = tempfile::tempdir().unwrap();
        let archiver = Archiver::new(p.clone(), Lake::new(lake_dir.path()).unwrap());
        let mut streams: Vec<_> = (0..20).map(|id| Stream::new(p.clone(), id)).collect();

        send_and_consume(&p, &mut streams, ARCHIVE_BATCHES - 1).await;
        assert_eq!(
            archiver.run_once().await.unwrap(),
            0,
            "a partial chunk waits"
        );
        send_and_consume(&p, &mut streams, 1).await;
        assert_eq!(archiver.run_once().await.unwrap(), ARCHIVE_BATCHES);
        let snapshot = p.snapshot().await.unwrap();
        assert_eq!(snapshot.files.len(), 1);
        assert!(snapshot.staged.is_empty());
    }
}
