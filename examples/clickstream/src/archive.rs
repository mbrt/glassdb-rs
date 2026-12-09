//! The archive: Parquet files in a lake, and the archiver that writes them.

use std::fs::{self, File};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use arrow_array::{Array, ArrayRef, RecordBatch, StringArray, UInt32Array, UInt64Array};
use arrow_schema::{DataType, Field, Schema};
use glassdb::Collection;
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

use crate::model::Archived;
use crate::model::{Batch, Click, ClickId, producer_name, segment_key};
use crate::{BoxError, Pipeline, archived, epochs, producers, progress, read_batches};

/// A directory of Parquet files. It stands in for a bucket of object storage.
///
/// A file is only part of the archive when the manifest in GlassDB names it.
/// A file that the manifest does not name is an orphan of an interrupted
/// archiver, and queries ignore it.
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

    /// Reads the clicks of one file.
    pub fn read(&self, name: &str) -> Result<Vec<(ClickId, Click)>, BoxError> {
        let reader =
            ParquetRecordBatchReaderBuilder::try_new(File::open(self.dir.join(name))?)?.build()?;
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
        Ok(clicks)
    }

    /// Writes the clicks of `batches` to a new file and returns its name. The
    /// file appears complete or not at all.
    fn write(&self, batches: &[Batch]) -> Result<String, BoxError> {
        let rows: Vec<(ClickId, &Click)> = batches
            .iter()
            .flat_map(|b| b.ids().zip(&b.clicks))
            .collect();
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

/// The micro-batches that one archive step reads at most.
pub const ARCHIVE_BATCHES: usize = 1000;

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
/// 1. [`plan`](Self::plan): one read-only transaction reads up to
///    [`ARCHIVE_BATCHES`] consumed micro-batches after the archiver's position,
///    and skips the copies (rule 2).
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
        let file = self.upload(&plan)?;
        self.commit(&plan, file.as_deref()).await?;
        Ok(true)
    }

    /// Reads the next consumed micro-batches of the oldest epoch of a producer.
    pub async fn plan(&self) -> Result<Option<Plan>, glassdb::Error> {
        let p = &self.pipeline;
        p.read(|tx| async move {
            for (producer, dir) in producers(&tx, &p.log).await? {
                let consumed = progress(&tx, &p.progress, producer).await?.next;
                let Some((e, epoch)) = epochs(&tx, &dir).await?.into_iter().next() else {
                    continue;
                };
                let t = p.timing;
                if t.epoch_start(e) >= consumed {
                    continue;
                }
                let seen = archived(&tx, &p.archived, producer).await?;
                let end = segment_key(consumed.min(t.epoch_end(e)));
                let range = (&[][..], &end[..]);
                let all = read_batches(
                    &tx,
                    &epoch,
                    range,
                    seen.after.as_deref(),
                    Some(ARCHIVE_BATCHES),
                )
                .await?;
                let last = t.epoch_end(e) <= consumed && all.len() < ARCHIVE_BATCHES;
                if all.is_empty() && !last {
                    continue;
                }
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
        })
        .await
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
