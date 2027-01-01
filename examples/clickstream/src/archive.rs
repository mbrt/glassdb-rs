//! The archive: Parquet files in a lake, the archiver that writes them, and the
//! compactor that merges small files into larger ones.

use std::collections::VecDeque;
use std::fs::{self, File};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use arrow_array::{Array, ArrayRef, RecordBatch, StringArray, UInt32Array, UInt64Array};
use arrow_schema::{DataType, Field, Schema};
use futures::future::try_join_all;
use glassdb::{Collection, KeyScan};
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

use crate::model::Archived;
use crate::model::{Batch, Click, ClickId, producer_name, segment_key};
use crate::{BoxError, Pipeline, archived, epochs, producers, progress, read_values, scan_all};

/// A directory of Parquet files. It stands in for a bucket of object storage.
///
/// A file is only part of the archive when the manifest in GlassDB names it.
/// A file that the manifest does not name is an orphan, and queries ignore it.
/// An orphan is the file of an interrupted archive or compaction step, or a
/// small file that a compaction replaced and has not deleted.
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

    /// Lists every Parquet file in the lake, orphans included.
    pub fn files(&self) -> std::io::Result<Vec<String>> {
        let mut files = Vec::new();
        for entry in fs::read_dir(&self.dir)? {
            let name = entry?.file_name().to_string_lossy().into_owned();
            if name.ends_with(".parquet") {
                files.push(name);
            }
        }
        files.sort();
        Ok(files)
    }

    /// Reads the clicks of one file. Returns `None` when the file is not
    /// there, because the compactor deleted it.
    pub fn read(&self, name: &str) -> Result<Option<Vec<(ClickId, Click)>>, BoxError> {
        let file = match File::open(self.dir.join(name)) {
            Ok(file) => file,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        let reader = ParquetRecordBatchReaderBuilder::try_new(file)?.build()?;
        let mut clicks = Vec::new();
        for batch in reader {
            let batch = batch?;
            let stream = downcast::<UInt32Array>(batch.column(0))?;
            let seq = downcast::<UInt64Array>(batch.column(1))?;
            let idx = downcast::<UInt32Array>(batch.column(2))?;
            let ts_ms = downcast::<UInt64Array>(batch.column(3))?;
            let page = downcast::<StringArray>(batch.column(4))?;
            for row in 0..batch.num_rows() {
                let id = ClickId {
                    stream: stream.value(row),
                    seq: seq.value(row),
                    idx: idx.value(row),
                };
                let click = Click {
                    ts_ms: ts_ms.value(row),
                    page: page.value(row).to_owned(),
                };
                clicks.push((id, click));
            }
        }
        Ok(Some(clicks))
    }

    /// Writes the clicks of `files` to a new file, and returns its name and
    /// its number of clicks.
    pub fn merge(&self, files: &[String]) -> Result<(String, u64), BoxError> {
        let mut rows = Vec::new();
        for file in files {
            rows.extend(self.read(file)?.ok_or("a file to merge is missing")?);
        }
        let refs: Vec<(ClickId, &Click)> = rows.iter().map(|(id, c)| (*id, c)).collect();
        Ok((self.write_rows(&refs)?, rows.len() as u64))
    }

    /// Writes the clicks of `batches` to a new file and returns its name.
    fn write(&self, batches: &[Batch]) -> Result<String, BoxError> {
        let rows: Vec<(ClickId, &Click)> = batches
            .iter()
            .flat_map(|b| b.ids().zip(&b.clicks))
            .collect();
        self.write_rows(&rows)
    }

    /// Writes `rows` to a new file and returns its name. The file appears
    /// complete or not at all.
    pub(crate) fn write_rows(&self, rows: &[(ClickId, &Click)]) -> Result<String, BoxError> {
        let columns: Vec<ArrayRef> = vec![
            Arc::new(UInt32Array::from_iter_values(
                rows.iter().map(|(id, _)| id.stream),
            )),
            Arc::new(UInt64Array::from_iter_values(
                rows.iter().map(|(id, _)| id.seq),
            )),
            Arc::new(UInt32Array::from_iter_values(
                rows.iter().map(|(id, _)| id.idx),
            )),
            Arc::new(UInt64Array::from_iter_values(
                rows.iter().map(|(_, c)| c.ts_ms),
            )),
            Arc::new(StringArray::from_iter_values(
                rows.iter().map(|(_, c)| c.page.as_str()),
            )),
        ];
        let batch = RecordBatch::try_new(schema(), columns)?;

        let name = unique_file_name();
        let tmp = self.dir.join(format!(".{name}.tmp"));
        let mut writer = ArrowWriter::try_new(File::create(&tmp)?, batch.schema(), None)?;
        writer.write(&batch)?;
        writer.close()?;
        fs::rename(&tmp, self.dir.join(&name))?;
        Ok(name)
    }

    /// Deletes a file that the manifest does not name any more.
    pub fn remove(&self, name: &str) -> std::io::Result<()> {
        fs::remove_file(self.dir.join(name))
    }
}

fn schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("stream", DataType::UInt32, false),
        Field::new("seq", DataType::UInt64, false),
        Field::new("idx", DataType::UInt32, false),
        Field::new("ts_ms", DataType::UInt64, false),
        Field::new("page", DataType::Utf8, false),
    ]))
}

fn downcast<T: Array + 'static>(array: &ArrayRef) -> Result<&T, BoxError> {
    array
        .as_any()
        .downcast_ref::<T>()
        .ok_or_else(|| "unexpected Parquet column type".into())
}

/// Returns a name that no other upload uses, also across a restart.
fn unique_file_name() -> String {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock is after the epoch")
        .as_nanos();
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    format!("part-{nanos:024}-{:08x}-{n:06}.parquet", std::process::id())
}

/// The micro-batches of one archive file. The archiver writes a file only for
/// a full chunk, or for the last micro-batches of an epoch. One read-only
/// transaction reads the chunk, so this stays below the operation limit of a
/// transaction (4,096 by default).
pub const ARCHIVE_BATCHES: usize = 3000;

/// One archive step: consumed micro-batches of the oldest epoch of a producer,
/// after the archiver's position.
#[derive(Clone)]
pub struct Plan {
    producer: u32,
    epoch: Collection,
    /// The archiver's position and marks before and after this step.
    seen: Archived,
    next: Archived,
    /// The micro-batches to archive, without copies.
    batches: Vec<Batch>,
    /// Whether this step archives the last micro-batches of the epoch.
    last: bool,
}

impl Plan {
    /// Returns the number of micro-batches that the step archives.
    pub fn len(&self) -> usize {
        self.batches.len()
    }

    pub fn is_empty(&self) -> bool {
        self.batches.is_empty()
    }
}

/// Moves consumed micro-batches to Parquet files.
///
/// The upload of a file is a side effect outside GlassDB, so it is not in a
/// transaction body: a body can run more than once. An archive step has three
/// parts:
///
/// 1. [`plan`](Self::plan): read-only transactions read [`ARCHIVE_BATCHES`]
///    consumed micro-batches after the archiver's position, or the last ones
///    of an epoch, and skip the copies (rule 2).
/// 2. [`upload`](Self::upload): writes them to a new file.
/// 3. [`commit`](Self::commit): one transaction adds the file to the manifest
///    and moves the position. After the last micro-batches of an epoch, it
///    also drops the epoch collection.
///
/// When the archiver stops before the commit, or the commit finds that the
/// position moved, the file is an orphan. Queries do not see it.
///
/// A late copy that lands after the plan of the last step of its epoch is not
/// archived, because the commit drops the epoch. The archive gets the
/// micro-batch from the copy that the source sends again, under the same ID.
pub struct Archiver {
    pipeline: Pipeline,
    lake: Lake,
}

impl Archiver {
    pub fn new(pipeline: Pipeline, lake: Lake) -> Self {
        Self { pipeline, lake }
    }

    /// Runs one archive step. Returns `false` when there is nothing to archive.
    pub async fn run_once(&self) -> Result<bool, BoxError> {
        let Some(plan) = self.plan().await? else {
            return Ok(false);
        };
        // The upload encodes Parquet and writes a file. That blocks, so it runs
        // on the blocking pool, not on a thread that other tasks need.
        let (archiver, step) = (
            Archiver::new(self.pipeline.clone(), self.lake.clone()),
            plan.clone(),
        );
        let file = tokio::task::spawn_blocking(move || archiver.upload(&step)).await??;
        self.commit(&plan, file.as_deref()).await?;
        Ok(true)
    }

    /// Reads the next consumed micro-batches of the oldest epoch of a producer.
    ///
    /// A small read-only transaction finds the oldest epoch of each producer,
    /// the progress of the consumers, and the position of the archiver. Then a
    /// read-only transaction reads only the micro-batches, which do not change.
    /// If it also read the progress, which the consumers write, it would fail
    /// its validation often.
    pub async fn plan(&self) -> Result<Option<Plan>, glassdb::Error> {
        let p = &self.pipeline;
        let t = p.timing;
        let candidates = p
            .read(|tx| async move {
                let mut found = Vec::new();
                for (producer, dir) in producers(&tx, &p.log).await? {
                    let consumed = progress(&tx, &p.progress, producer).await?.next;
                    let Some((e, epoch)) = epochs(&tx, &dir).await?.into_iter().next() else {
                        continue;
                    };
                    if t.epoch_start(e) < consumed {
                        let seen = archived(&tx, &p.archived, producer).await?;
                        found.push((producer, e, epoch, consumed, seen));
                    }
                }
                Ok(found)
            })
            .await?;
        for (producer, e, epoch, consumed, seen) in candidates {
            let end = segment_key(consumed.min(t.epoch_end(e)));
            let (epoch_c, after) = (&epoch, seen.after.as_deref());
            // A file for a full chunk, or for the last micro-batches of an
            // epoch that the consumers took all of. The compactor merges the
            // small files later.
            let epoch_done = t.epoch_end(e) <= consumed;
            let all = p
                .read(|tx| async move {
                    // Count the keys first, with one scan, and read the values
                    // only when they make a file.
                    let scan = KeyScan::range(&[], &end);
                    let scan = after.map_or(scan, |after| scan.after(after));
                    let keys = tx.scan_keys(epoch_c, scan.limit(ARCHIVE_BATCHES)).await?;
                    let keys = keys.into_keys();
                    if keys.len() < ARCHIVE_BATCHES && !epoch_done {
                        return Ok(None);
                    }
                    Ok(Some(read_values(&tx, epoch_c, &keys).await?))
                })
                .await?;
            let Some(all) = all else {
                continue;
            };
            let last = epoch_done && all.len() < ARCHIVE_BATCHES;
            let mut next = seen.clone();
            if let Some(batch) = all.last() {
                next.after = Some(batch.key());
            }
            let batches = all.into_iter().filter(|b| next.marks.take(b)).collect();
            return Ok(Some(Plan {
                producer,
                epoch,
                seen,
                next,
                batches,
                last,
            }));
        }
        Ok(None)
    }

    /// Writes the micro-batches of `plan` to a new file in the lake. Returns
    /// `None` when the step has no micro-batch.
    pub fn upload(&self, plan: &Plan) -> Result<Option<String>, BoxError> {
        if plan.batches.is_empty() {
            return Ok(None);
        }
        Ok(Some(self.lake.write(&plan.batches)?))
    }

    /// The transaction of the archiver: adds `file` to the manifest, moves the
    /// position, and drops the epoch after its last micro-batches. Returns
    /// `false` when the position moved since the plan. Then nothing changes,
    /// and `file` is an orphan.
    pub async fn commit(&self, plan: &Plan, file: Option<&str>) -> Result<bool, glassdb::Error> {
        let p = &self.pipeline;
        let rows = plan
            .batches
            .iter()
            .map(|b| b.clicks.len() as u64)
            .sum::<u64>();
        p.db.tx(|tx| async move {
            let key = producer_name(plan.producer);
            if Archived::decode(tx.read(&p.archived, &key).await?.as_deref())? != plan.seen {
                return Ok(false);
            }
            if let Some(file) = file {
                tx.write(&p.manifest, file.as_bytes(), &rows.to_be_bytes())?;
            }
            tx.write(&p.archived, &key, &plan.next.encode())?;
            if plan.last {
                tx.drop_collection(&plan.epoch).await?;
            }
            Ok(true)
        })
        .await
    }
}

/// The clicks of a file that the compactor makes, at most.
pub const COMPACT_ROWS: u64 = 200_000;

/// The fewest small files that one compaction step merges.
pub const COMPACT_FILES: usize = 4;

/// A file is small when it holds fewer clicks than this. A merged file of
/// very small files can be small again, and a later step merges it again.
pub const SMALL_ROWS: u64 = COMPACT_ROWS / COMPACT_FILES as u64;

/// Merges small archive files into larger ones.
///
/// A compaction step has the same three parts as an archive step:
///
/// 1. [`plan`](Self::plan): one read-only transaction picks the oldest small
///    files of the manifest, up to [`COMPACT_ROWS`] clicks in all.
/// 2. [`Lake::merge`]: writes their clicks to one new file.
/// 3. [`commit`](Self::commit): one transaction replaces the small files with
///    the new one in the manifest. Queries see the small files or the new one,
///    never both.
///
/// A later step deletes the small files from the lake, after the time that
/// [`new`](Self::new) sets. When the compactor stops before, they stay as
/// orphans, which queries ignore.
pub struct Compactor {
    pipeline: Pipeline,
    lake: Lake,
    keep_replaced: Duration,
    /// The files that a compaction replaced, with the time, oldest first.
    replaced: VecDeque<(Instant, String)>,
}

impl Compactor {
    /// Returns a compactor that deletes each file `keep_replaced` after a
    /// merged file replaced it. A query whose view is older than the compaction
    /// still reads the small files, so make this longer than the staleness bound
    /// of the queries and the time that they take.
    pub fn new(pipeline: Pipeline, lake: Lake, keep_replaced: Duration) -> Self {
        Self {
            pipeline,
            lake,
            keep_replaced,
            replaced: VecDeque::new(),
        }
    }

    /// Runs one compaction step, and deletes the replaced files that are old
    /// enough. Returns `false` when it merged no files, for example because
    /// there are fewer than [`COMPACT_FILES`] small files.
    pub async fn run_once(&mut self) -> Result<bool, BoxError> {
        let merged = self.merge_small_files().await?;
        while let Some((_, file)) = self
            .replaced
            .pop_front_if(|(at, _)| at.elapsed() >= self.keep_replaced)
        {
            // A file left behind is an orphan, which queries ignore.
            let _ = self.lake.remove(&file);
        }
        Ok(merged)
    }

    async fn merge_small_files(&mut self) -> Result<bool, BoxError> {
        let Some(files) = self.plan().await? else {
            return Ok(false);
        };
        // The merge blocks, as the upload of the archiver does.
        let (lake, picked) = (self.lake.clone(), files.clone());
        let (merged, rows) = tokio::task::spawn_blocking(move || lake.merge(&picked)).await??;
        if !self.commit(&files, &merged, rows).await? {
            return Ok(false);
        }
        let now = Instant::now();
        self.replaced
            .extend(files.into_iter().map(|file| (now, file)));
        Ok(true)
    }

    /// Picks the oldest small files of the manifest.
    pub async fn plan(&self) -> Result<Option<Vec<String>>, glassdb::Error> {
        let p = &self.pipeline;
        p.read(|tx| async move {
            let names = scan_all(&tx, &p.manifest, KeyScan::all()).await?;
            let values = try_join_all(names.iter().map(|n| tx.read(&p.manifest, n))).await?;
            let mut picked = Vec::new();
            let mut total = 0;
            for (name, value) in names.into_iter().zip(values) {
                let rows = value.map_or(0, |v| v.try_into().map_or(0, u64::from_be_bytes));
                if rows >= SMALL_ROWS {
                    continue;
                }
                if total + rows > COMPACT_ROWS {
                    break;
                }
                total += rows;
                picked.push(String::from_utf8_lossy(&name).into_owned());
            }
            Ok((picked.len() >= COMPACT_FILES).then_some(picked))
        })
        .await
    }

    /// The transaction of the compactor: replaces `files` with `merged` in
    /// the manifest. Returns `false` when one of `files` is gone. Then nothing
    /// changes, and `merged` is an orphan.
    pub async fn commit(
        &self,
        files: &[String],
        merged: &str,
        rows: u64,
    ) -> Result<bool, glassdb::Error> {
        let p = &self.pipeline;
        p.db.tx(|tx| async move {
            let present =
                try_join_all(files.iter().map(|f| tx.read(&p.manifest, f.as_bytes()))).await?;
            if present.iter().any(Option::is_none) {
                return Ok(false);
            }
            for file in files {
                tx.delete(&p.manifest, file.as_bytes())?;
            }
            tx.write(&p.manifest, merged.as_bytes(), &rows.to_be_bytes())?;
            Ok(true)
        })
        .await
    }
}
