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

use crate::model::{Batch, Click, ClickId, Marks, epoch_name, producer_name};
use crate::{BoxError, Pipeline, epochs, producers, progress};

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

/// One consumed epoch of one producer, which one archive step moves to one
/// file.
#[derive(Clone)]
pub struct Plan {
    producer: u32,
    dir: Collection,
    epoch: u64,
    collection: Collection,
    /// The micro-batches of the epoch, without the copies of micro-batches that
    /// the archive has already.
    batches: Vec<Batch>,
    /// The marks of the archiver before and after this step.
    seen: Marks,
    marks: Marks,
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

/// Moves consumed epochs to Parquet files.
///
/// The upload of a file is a side effect outside GlassDB, so it is not in a
/// transaction body: a body can run more than once. An archive step has three
/// parts:
///
/// 1. [`plan`](Self::plan): read-only transactions pick an epoch whose
///    segments are all consumed, and read its micro-batches.
/// 2. [`upload`](Self::upload): writes them to a new file.
/// 3. [`commit`](Self::commit): one transaction adds the file to the manifest,
///    moves the marks of the archiver, and drops the collection of the epoch.
///
/// The archiver keeps its own [`Marks`], and skips the copies of the
/// micro-batches that it archived. It archives the epochs of a producer oldest
/// first, so the archive holds the first copy of each micro-batch.
///
/// The archiver never deletes single keys of a producer. It drops a whole
/// epoch, after the consumers took all its segments. A late copy that comes
/// after the drop is not archived. The archive gets the micro-batch from the
/// copy that the source sends again, under the same ID.
///
/// When the archiver stops before the commit, or the commit finds that the
/// epoch is gone, the file is an orphan. Queries do not see it.
pub struct Archiver {
    pipeline: Pipeline,
    lake: Lake,
}

impl Archiver {
    pub fn new(pipeline: Pipeline, lake: Lake) -> Self {
        Self { pipeline, lake }
    }

    /// Archives the next consumed epoch. Returns `false` when there is none.
    pub async fn run_once(&self) -> Result<bool, BoxError> {
        let Some(plan) = self.plan().await? else {
            return Ok(false);
        };
        let file = self.upload(&plan)?;
        self.commit(&plan, file.as_deref()).await?;
        Ok(true)
    }

    /// Picks the oldest epoch whose segments are all consumed, and reads its
    /// micro-batches.
    pub async fn plan(&self) -> Result<Option<Plan>, glassdb::Error> {
        let p = &self.pipeline;
        let found = p
            .read(|tx| async move {
                for (producer, dir) in producers(&tx, &p.log).await? {
                    let next = progress(&tx, &p.progress, producer)
                        .await?
                        .map_or(0, |progress| progress.next);
                    if let Some((epoch, collection)) = epochs(&tx, &dir)
                        .await?
                        .into_iter()
                        .find(|(e, _)| p.timing.epoch_end(*e) <= next)
                    {
                        let seen = tx.read(&p.archived, &producer_name(producer)).await?;
                        let seen = Marks::decode_value(seen.as_deref())?;
                        return Ok(Some((producer, dir, epoch, collection, seen)));
                    }
                }
                Ok(None)
            })
            .await?;
        let Some((producer, dir, epoch, collection, seen)) = found else {
            return Ok(None);
        };
        let batches = p
            .read_segments(
                &collection,
                p.timing.epoch_start(epoch)..p.timing.epoch_end(epoch),
            )
            .await?;
        let mut marks = seen.clone();
        let batches = batches.into_iter().filter(|b| marks.take(b)).collect();
        Ok(Some(Plan {
            producer,
            dir,
            epoch,
            collection,
            batches,
            seen,
            marks,
        }))
    }

    /// Writes the micro-batches of `plan` to a new file in the lake. Returns
    /// `None` for an epoch without micro-batches.
    pub fn upload(&self, plan: &Plan) -> Result<Option<String>, BoxError> {
        if plan.batches.is_empty() {
            return Ok(None);
        }
        Ok(Some(self.lake.write(&plan.batches)?))
    }

    /// Adds `file` to the manifest, moves the marks of the archiver, and drops
    /// the collection of the epoch, in one transaction. Returns `false` when
    /// the epoch is gone already, or another step moved the marks. Then nothing
    /// changes, and `file` is an orphan.
    pub async fn commit(&self, plan: &Plan, file: Option<&str>) -> Result<bool, glassdb::Error> {
        let p = &self.pipeline;
        let rows = plan
            .batches
            .iter()
            .map(|b| b.clicks.len() as u64)
            .sum::<u64>();
        let key = producer_name(plan.producer);
        let key = &key;
        p.db.tx(|tx| async move {
            if !tx
                .collection_exists(&plan.dir, epoch_name(plan.epoch))
                .await?
            {
                return Ok(false);
            }
            let current = tx.read(&p.archived, key).await?;
            if Marks::decode_value(current.as_deref())? != plan.seen {
                return Ok(false);
            }
            tx.write(&p.archived, key, &plan.marks.encode())?;
            if let Some(file) = file {
                tx.write(&p.manifest, file.as_bytes(), &rows.to_be_bytes())?;
            }
            tx.drop_collection(&plan.collection).await?;
            Ok(true)
        })
        .await
    }
}
