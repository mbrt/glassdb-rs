//! Persistent-cache disk I/O and recovery mechanics.

use std::io;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use futures::future::BoxFuture;
use glassdb_concurr::rt;
use glassdb_data::DatabaseId;

use crate::cache_stats::CacheMetrics;
use crate::timeline::SequencePoint;

use super::admission::HitFilter;
use super::dirty::DirtyBuckets;
use super::format::{CacheFormat, CacheGeometry};
use super::media::{CacheFile, CacheMedia};
use super::{CACHE_FILE, EncodedBody, PersistentCacheConfig};

const INDEX_SCAN_BYTES: usize = 4 * 1024 * 1024;
const SYNC_BYTES: u64 = 64 * 1024 * 1024;
const LOCK_POLL_INTERVAL: Duration = Duration::from_millis(50);

pub(super) struct Disk {
    pub(super) file: Arc<dyn CacheFile>,
    pub(super) format: CacheFormat,
    pub(super) segment_generations: Box<[AtomicU64]>,
    pub(super) dirty_buckets: DirtyBuckets,
    metrics: Arc<CacheMetrics>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Slot {
    pub(super) fingerprint: u64,
    pub(super) generation: u64,
    pub(super) record_offset: u64,
    pub(super) record_bytes: u64,
    pub(super) current_after: SequencePoint,
    pub(super) start: Option<SequencePoint>,
    /// Tells the versions of one path apart without a read of their records.
    pub(super) revision_hash: u64,
    /// The truncated keyed digest that binds the fields above to the path and
    /// to the record digest. It does not cover the [`SUPERSEDED`] bit.
    pub(super) check: u64,
}

/// The length of a record is a multiple of the alignment, so this bit is free. A
/// slot that has it is not the current one of its path: only a lookup of an exact
/// revision uses it, and it is the first to go from its bucket.
const SUPERSEDED: u64 = 1;

impl Slot {
    fn superseded(self) -> Self {
        Self {
            record_bytes: self.record_bytes | SUPERSEDED,
            ..self
        }
    }

    fn current(self) -> Self {
        Self {
            record_bytes: self.record_bytes & !SUPERSEDED,
            ..self
        }
    }
}

pub(super) struct Record {
    /// The state of the record. Its watermark is the watermark of the slot
    /// that points to the record, which can be newer than the watermark in
    /// the record, after an advance.
    pub(super) encoded: EncodedBody,
    pub(super) digest: [u8; 32],
}

/// The header and revision of a record, read without its body.
pub(super) struct RecordPrefix<'a> {
    pub(super) record_bytes: u64,
    pub(super) current_after: SequencePoint,
    pub(super) start: Option<SequencePoint>,
    pub(super) digest: &'a [u8],
    pub(super) revision: &'a [u8],
}

/// The index slot of the current record of one path and one revision.
pub(super) struct SlotLocation {
    offset: u64,
    slot: Slot,
    record_digest: [u8; 32],
}

impl Disk {
    pub(super) async fn lookup(&self, path: &str) -> io::Result<Option<Record>> {
        let fingerprint = self.path_fingerprint(path);
        let mut slots = self.matching_slots(fingerprint).await?;
        slots.sort_unstable_by_key(|slot| std::cmp::Reverse(slot.generation));
        for slot in slots {
            match self.read_record(path, slot).await {
                Ok(Some(record)) => return Ok(Some(record)),
                Ok(None) => {}
                Err(error) if error.kind() == io::ErrorKind::InvalidData => {
                    self.metrics.l2_error();
                    tracing::warn!(path, %error, "discarding corrupt persistent-cache record");
                }
                Err(error) => return Err(error),
            }
        }
        Ok(None)
    }

    /// Returns the record of `path` with `revision`, also if a newer record
    /// superseded it.
    pub(super) async fn lookup_state(
        &self,
        path: &str,
        revision: &[u8],
    ) -> io::Result<Option<Record>> {
        let fingerprint = self.path_fingerprint(path);
        let revision_hash = self.format.revision_hash(revision);
        let bucket = self.bucket_of(fingerprint);
        if self.dirty_buckets.is_dirty(bucket) {
            return Ok(None);
        }
        let mut bytes = vec![0; self.format.block_bytes() as usize];
        self.read_exact_at(&mut bytes, self.bucket_offset(bucket))
            .await?;
        for raw in bytes.as_chunks::<{ CacheFormat::SLOT_BYTES as usize }>().0 {
            let slot = self.format.decode_slot(raw).current();
            if (slot.fingerprint, slot.revision_hash) != (fingerprint, revision_hash)
                || self.slot_range(slot).is_none()
            {
                continue;
            }
            match self.read_record(path, slot).await {
                Ok(Some(record)) if record.encoded.revision == revision => {
                    return Ok(Some(record));
                }
                Err(error) if error.kind() != io::ErrorKind::InvalidData => return Err(error),
                _ => {}
            }
        }
        Ok(None)
    }

    pub(super) fn path_fingerprint(&self, path: &str) -> u64 {
        self.format.path_fingerprint(path)
    }

    /// Marks the index bucket of `path` dirty, so that no read follows a
    /// pointer of the path until a write clears the bucket.
    pub(super) fn mark_path_dirty(&self, path: &str) {
        self.dirty_buckets
            .mark_dirty(self.bucket_of(self.path_fingerprint(path)));
    }

    fn bucket_of(&self, fingerprint: u64) -> u64 {
        fingerprint % self.format.bucket_count()
    }

    fn bucket_offset(&self, bucket: u64) -> u64 {
        self.format.metadata_bytes() + bucket * self.format.block_bytes()
    }

    pub(super) async fn current_slot(&self, path: &str) -> io::Result<Option<Slot>> {
        let fingerprint = self.path_fingerprint(path);
        let mut slots = self.matching_slots(fingerprint).await?;
        slots.sort_unstable_by_key(|slot| std::cmp::Reverse(slot.generation));
        for slot in slots {
            if self.read_record(path, slot).await?.is_some() {
                return Ok(Some(slot));
            }
        }
        Ok(None)
    }

    pub(super) async fn read_record(&self, path: &str, slot: Slot) -> io::Result<Option<Record>> {
        let Some(segment) = self.slot_range(slot) else {
            return Ok(None);
        };
        if self.segment_generations[segment].load(Ordering::Acquire) != slot.generation {
            return Ok(None);
        }
        let record_len =
            usize::try_from(slot.record_bytes).map_err(|_| CacheFormat::invalid_record())?;
        let mut bytes = vec![0; record_len];
        self.read_exact_at(&mut bytes, slot.record_offset).await?;
        if self.segment_generations[segment].load(Ordering::Acquire) != slot.generation {
            return Ok(None);
        }
        let mut record = self.format.decode_record(path, &bytes)?;
        // A slot is an untrusted hint: a torn or corrupt slot is a miss, and
        // only an intact slot can claim a watermark newer than its record.
        if !self.format.slot_is_sealed(path, slot, &record.digest) {
            return Ok(None);
        }
        let evidence = &mut record.encoded.evidence;
        if evidence.current_after > slot.current_after || evidence.start != slot.start {
            return Err(CacheFormat::invalid_record());
        }
        evidence.current_after = slot.current_after;
        Ok(Some(record))
    }

    /// Finds the index slot of the current record of `path` when that record
    /// holds `revision`. It reads only the record header and revision.
    pub(super) async fn locate(
        &self,
        path: &str,
        revision: &[u8],
    ) -> io::Result<Option<SlotLocation>> {
        let fingerprint = self.path_fingerprint(path);
        let mut slots = self.matching_slots_at(fingerprint).await?;
        slots.sort_unstable_by_key(|(_, slot)| std::cmp::Reverse(slot.generation));
        let prefix_len = CacheFormat::record_prefix_bytes(revision.len());
        let mut bytes = vec![0; prefix_len];
        for (offset, slot) in slots {
            let Some(segment) = self.slot_range(slot) else {
                continue;
            };
            if slot.record_bytes < prefix_len as u64 {
                continue;
            }
            self.read_exact_at(&mut bytes, slot.record_offset).await?;
            if self.segment_generations[segment].load(Ordering::Acquire) != slot.generation {
                continue;
            }
            let Some(prefix) = self.format.decode_record_prefix(&bytes) else {
                continue;
            };
            if prefix.record_bytes != slot.record_bytes
                || !self.format.slot_is_sealed(path, slot, prefix.digest)
                || prefix.current_after > slot.current_after
                || prefix.start != slot.start
            {
                continue;
            }
            // Publication keeps one slot per path, so the newest intact slot
            // is the current record. Another revision means a newer state.
            if prefix.revision != revision {
                return Ok(None);
            }
            return Ok(Some(SlotLocation {
                offset,
                slot,
                record_digest: prefix.digest.try_into().unwrap(),
            }));
        }
        Ok(None)
    }

    async fn matching_slots(&self, fingerprint: u64) -> io::Result<Vec<Slot>> {
        Ok(self
            .matching_slots_at(fingerprint)
            .await?
            .into_iter()
            .map(|(_, slot)| slot)
            .collect())
    }

    /// Returns the usable slots with `fingerprint` and their file offsets.
    async fn matching_slots_at(&self, fingerprint: u64) -> io::Result<Vec<(u64, Slot)>> {
        let bucket = self.bucket_of(fingerprint);
        if self.dirty_buckets.is_dirty(bucket) {
            return Ok(Vec::new());
        }
        let offset = self.bucket_offset(bucket);
        let mut bytes = vec![0; self.format.block_bytes() as usize];
        self.read_exact_at(&mut bytes, offset).await?;
        let mut slots = Vec::new();
        for (index, raw) in bytes
            .as_chunks::<{ CacheFormat::SLOT_BYTES as usize }>()
            .0
            .iter()
            .enumerate()
        {
            let slot = self.format.decode_slot(raw);
            if slot.fingerprint == fingerprint
                && slot.generation != 0
                && self.slot_range(slot).is_some()
            {
                slots.push((offset + index as u64 * CacheFormat::SLOT_BYTES, slot));
            }
        }
        Ok(slots)
    }

    async fn last_sequence_point(&self) -> io::Result<Option<SequencePoint>> {
        let block_bytes =
            usize::try_from(self.format.block_bytes()).map_err(|_| CacheFormat::overflow())?;
        let mut offset = self.format.metadata_bytes();
        let index_end = self.format.data_offset();
        // A small cache has an index much smaller than one scan, so the buffer
        // takes only the bytes that the scan reads.
        let index_bytes =
            usize::try_from(index_end - offset).map_err(|_| CacheFormat::overflow())?;
        let scan_bytes = (INDEX_SCAN_BYTES / block_bytes * block_bytes)
            .max(block_bytes)
            .min(index_bytes);
        let mut bytes = vec![0; scan_bytes];
        let mut maximum = None;
        while offset < index_end {
            let remaining =
                usize::try_from(index_end - offset).map_err(|_| CacheFormat::overflow())?;
            let read_bytes = remaining.min(bytes.len());
            self.read_exact_at(&mut bytes[..read_bytes], offset).await?;
            for bucket in bytes[..read_bytes].chunks_exact(block_bytes) {
                for raw in bucket.as_chunks::<{ CacheFormat::SLOT_BYTES as usize }>().0 {
                    // A lookup of a revision can recover a superseded record.
                    let slot = self.format.decode_slot(raw).current();
                    if slot.generation != 0 && self.slot_range(slot).is_some() {
                        // A state observed only once has its start after its
                        // watermark, so the maximum covers both points.
                        let latest = slot
                            .start
                            .map_or(slot.current_after, |start| start.max(slot.current_after));
                        maximum = Some(
                            maximum.map_or(latest, |current: SequencePoint| current.max(latest)),
                        );
                    }
                }
            }
            offset += read_bytes as u64;
        }
        Ok(maximum)
    }

    fn slot_range(&self, slot: Slot) -> Option<usize> {
        if slot.current_after.raw() == 0
            || !slot
                .record_offset
                .is_multiple_of(CacheFormat::RECORD_ALIGNMENT)
            || slot.record_bytes < self.format.minimum_record_bytes()
            || !slot
                .record_bytes
                .is_multiple_of(CacheFormat::RECORD_ALIGNMENT)
            || slot.record_bytes > self.format.maximum_record_bytes()
            || slot.record_offset < self.format.data_offset()
        {
            return None;
        }
        let relative = slot.record_offset.checked_sub(self.format.data_offset())?;
        let segment = usize::try_from(relative / self.format.segment_bytes()).ok()?;
        if segment >= self.format.segment_count() {
            return None;
        }
        let start = self.format.segment_start(segment);
        let content_start = start.checked_add(self.format.block_bytes())?;
        let end = slot.record_offset.checked_add(slot.record_bytes)?;
        let segment_end = start.checked_add(self.format.segment_bytes())?;
        if slot.record_offset < content_start || end > segment_end || end > self.format.ring_end() {
            return None;
        }
        let generation = self.segment_generations[segment].load(Ordering::Acquire);
        (generation == slot.generation && generation != 0).then_some(segment)
    }

    async fn read_exact_at(&self, bytes: &mut [u8], offset: u64) -> io::Result<()> {
        self.file.read_exact_at(bytes, offset).await?;
        self.metrics.l2_read(bytes.len());
        Ok(())
    }

    async fn write_all_at(&self, bytes: &[u8], offset: u64) -> io::Result<()> {
        self.file.write_all_at(bytes, offset).await?;
        self.metrics.l2_write(bytes.len());
        Ok(())
    }
}

pub(super) struct WriterState {
    pub(super) disk: Arc<Disk>,
    pub(super) filter: Arc<HitFilter>,
    pub(super) active_segment: Option<usize>,
    append_offset: u64,
    next_generation: u64,
    unsynced_bytes: u64,
    sync: Option<PendingSync>,
    pub(super) promotion_tokens: u64,
    /// The dirty-bucket epoch at the start of the current work.
    dirty_seen: u64,
}

/// A sync that runs, with the unsynced bytes that it covers.
struct PendingSync {
    covered_bytes: u64,
    sync: BoxFuture<'static, io::Result<()>>,
}

impl WriterState {
    /// Starts one work item. A clear of a dirty bucket in it marks the bucket
    /// clean only when no mark came after this call: such a mark can cover a
    /// pointer that the work writes after a check that predates the mark.
    pub(super) fn begin_work(&mut self) {
        self.dirty_seen = self.disk.dirty_buckets.epoch();
    }

    /// Appends `encoded` as a superseded record of `path`.
    pub(super) async fn append_earlier(
        &mut self,
        path: &str,
        encoded: &EncodedBody,
    ) -> io::Result<()> {
        self.append_as(path, encoded, false).await.map(|_| ())
    }

    pub(super) async fn append(&mut self, path: &str, encoded: &EncodedBody) -> io::Result<Slot> {
        self.append_as(path, encoded, true).await
    }

    async fn append_as(
        &mut self,
        path: &str,
        encoded: &EncodedBody,
        is_current: bool,
    ) -> io::Result<Slot> {
        let record_bytes = encoded
            .record_bytes(&self.disk.format)
            .ok_or_else(CacheFormat::invalid_record)?;
        self.ensure_space(record_bytes).await?;
        let segment = self.active_segment.expect("ensure_space selects a segment");
        let generation = self.disk.segment_generations[segment].load(Ordering::Acquire);
        let record = self.disk.format.encode_record(path, encoded)?;
        debug_assert_eq!(record.len() as u64, record_bytes);
        let slot = Slot {
            fingerprint: self.disk.path_fingerprint(path),
            generation,
            record_offset: self.append_offset,
            record_bytes,
            current_after: encoded.evidence.current_after,
            start: encoded.evidence.start,
            revision_hash: self.disk.format.revision_hash(&encoded.revision),
            check: 0,
        };
        let digest =
            CacheFormat::stored_record_digest(&record).ok_or_else(CacheFormat::invalid_record)?;
        let slot = self.disk.format.seal_slot(path, slot, digest);
        self.disk.write_all_at(&record, self.append_offset).await?;
        self.publish(slot, is_current).await?;
        self.append_offset += record_bytes;
        self.unsynced_bytes = self
            .unsynced_bytes
            .saturating_add(record_bytes + CacheFormat::SLOT_BYTES);
        Ok(slot)
    }

    /// Rewrites the located slot with a newer watermark for the same record.
    /// The record stays unchanged; the slot's check covers the new watermark.
    pub(super) async fn advance(
        &mut self,
        path: &str,
        location: SlotLocation,
        current_after: SequencePoint,
    ) -> io::Result<()> {
        if location.slot.current_after >= current_after {
            return Ok(());
        }
        let slot = self.disk.format.seal_slot(
            path,
            Slot {
                current_after,
                ..location.slot
            },
            &location.record_digest,
        );
        self.disk
            .write_all_at(&self.disk.format.encode_slot(slot), location.offset)
            .await?;
        self.unsynced_bytes = self.unsynced_bytes.saturating_add(CacheFormat::SLOT_BYTES);
        Ok(())
    }

    pub(super) async fn invalidate(&mut self, path: &str) -> io::Result<()> {
        let fingerprint = self.disk.path_fingerprint(path);
        let bucket = self.disk.bucket_of(fingerprint);
        let Some(bytes) = self.read_bucket(bucket).await? else {
            // Clearing the bucket also clears every pointer of the path.
            self.disk.dirty_buckets.mark_clean(bucket, self.dirty_seen);
            return Ok(());
        };
        let bucket_offset = self.disk.bucket_offset(bucket);
        for (index, raw) in bytes
            .as_chunks::<{ CacheFormat::SLOT_BYTES as usize }>()
            .0
            .iter()
            .enumerate()
        {
            let slot = self.disk.format.decode_slot(raw);
            if self.disk.slot_range(slot).is_some() && slot.fingerprint == fingerprint {
                self.disk
                    .write_all_at(
                        &self.disk.format.encode_slot(slot.superseded()),
                        bucket_offset + index as u64 * CacheFormat::SLOT_BYTES,
                    )
                    .await?;
                self.unsynced_bytes = self.unsynced_bytes.saturating_add(CacheFormat::SLOT_BYTES);
            }
        }
        Ok(())
    }

    /// Starts a sync of the writes so far, if no sync runs, and if `due` or
    /// the unsynced writes reach their limit.
    ///
    /// The sync runs while the worker does other work, so lookups do not wait
    /// for it (ADR-123).
    pub(super) fn start_sync(&mut self, due: bool) {
        let needed = self.unsynced_bytes >= SYNC_BYTES || (due && self.unsynced_bytes > 0);
        if self.sync.is_some() || !needed {
            return;
        }
        let file = self.disk.file.clone();
        self.sync = Some(PendingSync {
            covered_bytes: self.unsynced_bytes,
            sync: Box::pin(async move { file.sync_data().await }),
        });
    }

    pub(super) fn is_syncing(&self) -> bool {
        self.sync.is_some()
    }

    /// Waits for the running sync, if any. Writes that came after its start
    /// stay unsynced. The future is cancel safe.
    pub(super) async fn finish_sync(&mut self) -> io::Result<()> {
        let Some(pending) = self.sync.as_mut() else {
            return Ok(());
        };
        let result = pending.sync.as_mut().await;
        let covered_bytes = pending.covered_bytes;
        self.sync = None;
        result?;
        self.unsynced_bytes -= covered_bytes;
        Ok(())
    }

    pub(super) async fn clean_shutdown(&mut self) -> io::Result<()> {
        self.finish_sync().await?;
        self.disk.file.sync_data().await?;
        let tail = self.active_segment.map(|segment| {
            let generation = self.disk.segment_generations[segment].load(Ordering::Acquire);
            (generation, self.append_offset)
        });
        let marker = self.disk.format.encode_clean_tail(tail);
        self.disk
            .write_all_at(&marker, self.disk.format.block_bytes())
            .await?;
        self.disk.file.sync_data().await?;
        self.unsynced_bytes = 0;
        Ok(())
    }

    async fn ensure_space(&mut self, record_bytes: u64) -> io::Result<()> {
        if let Some(segment) = self.active_segment {
            let end = self.disk.format.segment_start(segment) + self.disk.format.segment_bytes();
            if self.append_offset + record_bytes <= end {
                return Ok(());
            }
        }
        self.initialize_segment().await
    }

    async fn initialize_segment(&mut self) -> io::Result<()> {
        let mut unused = None;
        let mut oldest = None;
        for (index, generation) in self.disk.segment_generations.iter().enumerate() {
            let generation = generation.load(Ordering::Acquire);
            if generation == 0 {
                unused.get_or_insert(index);
            } else if oldest.is_none_or(|(_, current)| generation < current) {
                oldest = Some((index, generation));
            }
        }
        let segment = match unused {
            Some(segment) => segment,
            None => oldest.expect("a valid layout has segments").0,
        };
        let generation = self.next_generation;
        self.next_generation = generation
            .checked_add(1)
            .ok_or_else(|| io::Error::other("persistent-cache segment generation exhausted"))?;
        let header = self.disk.format.encode_segment_header(generation);
        let start = self.disk.format.segment_start(segment);
        self.disk.write_all_at(&header, start).await?;
        self.disk.segment_generations[segment].store(generation, Ordering::Release);
        self.active_segment = Some(segment);
        self.append_offset = start + self.disk.format.block_bytes();
        self.unsynced_bytes = self
            .unsynced_bytes
            .saturating_add(self.disk.format.block_bytes());
        self.filter
            .note_segment_reinitialized(self.disk.format.segment_count());
        Ok(())
    }

    /// Reads the slots of `bucket`. A dirty bucket is cleared instead, and
    /// the result is `None`.
    async fn read_bucket(&mut self, bucket: u64) -> io::Result<Option<Vec<u8>>> {
        let offset = self.disk.bucket_offset(bucket);
        let mut bytes = vec![0; self.disk.format.block_bytes() as usize];
        if self.disk.dirty_buckets.is_dirty(bucket) {
            self.disk.write_all_at(&bytes, offset).await?;
            self.unsynced_bytes = self
                .unsynced_bytes
                .saturating_add(self.disk.format.block_bytes());
            return Ok(None);
        }
        self.disk.read_exact_at(&mut bytes, offset).await?;
        Ok(Some(bytes))
    }

    async fn publish(&mut self, slot: Slot, is_current: bool) -> io::Result<()> {
        let bucket = self.disk.bucket_of(slot.fingerprint);
        let bucket_offset = self.disk.bucket_offset(bucket);
        let (mut bytes, cleared) = match self.read_bucket(bucket).await? {
            Some(bytes) => (bytes, false),
            None => (vec![0; self.disk.format.block_bytes() as usize], true),
        };
        for (index, raw) in bytes
            .as_chunks_mut::<{ CacheFormat::SLOT_BYTES as usize }>()
            .0
            .iter_mut()
            .enumerate()
        {
            let previous = self.disk.format.decode_slot(raw);
            if is_current
                && self.disk.slot_range(previous).is_some()
                && previous.fingerprint == slot.fingerprint
            {
                let previous = self.disk.format.encode_slot(previous.superseded());
                self.disk
                    .write_all_at(
                        &previous,
                        bucket_offset + index as u64 * CacheFormat::SLOT_BYTES,
                    )
                    .await?;
                raw.copy_from_slice(&previous);
                self.unsynced_bytes = self.unsynced_bytes.saturating_add(CacheFormat::SLOT_BYTES);
            }
        }
        let mut empty = None;
        let mut stale: Option<(usize, (u64, u64))> = None;
        let mut oldest = None;
        for (index, raw) in bytes
            .as_chunks::<{ CacheFormat::SLOT_BYTES as usize }>()
            .0
            .iter()
            .enumerate()
        {
            let candidate = self.disk.format.decode_slot(raw);
            if candidate.generation == 0 {
                empty.get_or_insert(index);
                continue;
            }
            if self.disk.slot_range(candidate).is_none() {
                let age = match self.disk.slot_range(candidate.current()) {
                    Some(_) => (candidate.generation, candidate.record_offset),
                    None => (0, 0),
                };
                if stale.is_none_or(|(_, oldest)| age < oldest) {
                    stale = Some((index, age));
                }
                continue;
            }
            if oldest
                .is_none_or(|(_, current): (usize, Slot)| candidate.generation < current.generation)
            {
                oldest = Some((index, candidate));
            }
        }
        let index = empty
            .or(stale.map(|(index, _)| index))
            .unwrap_or_else(|| oldest.expect("a non-empty bucket has a replacement").0);
        self.disk
            .write_all_at(
                &self
                    .disk
                    .format
                    .encode_slot(if is_current { slot } else { slot.superseded() }),
                bucket_offset + index as u64 * CacheFormat::SLOT_BYTES,
            )
            .await?;
        if cleared {
            self.disk.dirty_buckets.mark_clean(bucket, self.dirty_seen);
        }
        Ok(())
    }
}

/// Opens the cache file, waiting while another owner holds the lock.
///
/// The previous owner in this process can be a worker that a timed-out
/// shutdown aborted. It releases the lock when its blocked I/O call returns.
/// A live owner in another process keeps the lock, so the wait ends after
/// `timeout` with `WouldBlock`.
async fn open_exclusive_waiting(
    media: &dyn CacheMedia,
    directory: &Path,
    timeout: Duration,
) -> io::Result<Arc<dyn CacheFile>> {
    let wait = async {
        loop {
            match media.open_exclusive(directory).await {
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                    rt::sleep(LOCK_POLL_INTERVAL).await;
                }
                result => return result,
            }
        }
    };
    match rt::timeout(timeout, wait).await {
        Ok(result) => result,
        Err(_) => Err(io::Error::new(
            io::ErrorKind::WouldBlock,
            format!("persistent-cache lock is still held after {timeout:?}"),
        )),
    }
}

pub(super) async fn open_disk(
    config: PersistentCacheConfig,
    database_name: &str,
    database_id: DatabaseId,
    geometry: CacheGeometry,
    metrics: Arc<CacheMetrics>,
    media: Arc<dyn CacheMedia>,
) -> io::Result<(Arc<Disk>, WriterState, Option<SequencePoint>)> {
    let format = CacheFormat::new(geometry, config.capacity_bytes, database_name, database_id)?;
    let file =
        open_exclusive_waiting(media.as_ref(), &config.directory, config.open_timeout).await?;
    let current_len = file.len().await?;
    let valid = current_len == format.capacity()
        && current_len != 0
        && header_valid(file.as_ref(), &format, &metrics).await?;
    if !valid {
        if current_len != 0 {
            tracing::info!(
                path = %config.directory.join(CACHE_FILE).display(),
                current_bytes = current_len,
                configured_bytes = format.capacity(),
                "reinitializing incompatible persistent-cache container"
            );
        }
        initialize_file(file.as_ref(), &format, &metrics).await?;
    }

    let mut generations = Vec::with_capacity(format.segment_count());
    let mut maximum = 0;
    for segment in 0..format.segment_count() {
        let mut header = [0u8; 16];
        file.read_exact_at(&mut header, format.segment_start(segment))
            .await?;
        metrics.l2_read(header.len());
        let generation = if let Some(generation) = format.decode_segment_generation(&header) {
            maximum = maximum.max(generation);
            generation
        } else {
            0
        };
        generations.push(AtomicU64::new(generation));
    }
    let dirty_buckets = DirtyBuckets::new(format.bucket_count());
    let mut disk = Disk {
        file,
        format,
        segment_generations: generations.into_boxed_slice(),
        dirty_buckets,
        metrics,
    };
    let mut last_sequence_point = if valid {
        disk.last_sequence_point().await?
    } else {
        None
    };
    // An exhausted point is corrupt or unusable: the next open would have no
    // point after it. The cache is disposable, so start it again.
    if last_sequence_point.is_some_and(|point| point.raw() == u64::MAX) {
        tracing::warn!("reinitializing persistent cache with an exhausted sequence point");
        initialize_file(disk.file.as_ref(), &disk.format, &disk.metrics).await?;
        for generation in &mut disk.segment_generations {
            *generation.get_mut() = 0;
        }
        maximum = 0;
        last_sequence_point = None;
    }
    let next_generation = maximum
        .checked_add(1)
        .ok_or_else(|| io::Error::other("persistent-cache segment generation exhausted"))?;
    let disk = Arc::new(disk);
    let clean_tail = read_clean_tail(&disk, maximum).await?;
    let (active_segment, append_offset) = clean_tail.unwrap_or((None, 0));
    let writer = WriterState {
        disk: disk.clone(),
        filter: Arc::new(HitFilter::new()),
        active_segment,
        append_offset,
        next_generation,
        unsynced_bytes: 0,
        sync: None,
        promotion_tokens: 0,
        dirty_seen: 0,
    };
    Ok((disk, writer, last_sequence_point))
}

async fn initialize_file(
    file: &dyn CacheFile,
    format: &CacheFormat,
    metrics: &CacheMetrics,
) -> io::Result<()> {
    file.set_len(0).await?;
    file.set_len(format.capacity()).await?;
    file.allocate(format.capacity()).await?;
    let header = format.encode_file_header();
    file.write_all_at(&header, 0).await?;
    metrics.l2_write(header.len());
    file.sync_all().await?;
    Ok(())
}

async fn header_valid(
    file: &dyn CacheFile,
    format: &CacheFormat,
    metrics: &CacheMetrics,
) -> io::Result<bool> {
    let mut header = vec![0; format.block_bytes() as usize];
    file.read_exact_at(&mut header, 0).await?;
    metrics.l2_read(header.len());
    Ok(format.file_header_valid(&header))
}

async fn read_clean_tail(disk: &Disk, maximum: u64) -> io::Result<Option<(Option<usize>, u64)>> {
    if maximum == 0 {
        return Ok(None);
    }
    let mut marker = vec![0; disk.format.block_bytes() as usize];
    disk.read_exact_at(&mut marker, disk.format.block_bytes())
        .await?;
    let Some((generation, append_offset)) = disk.format.decode_clean_tail(&marker) else {
        return Ok(None);
    };
    if generation != maximum {
        return Ok(None);
    }
    for segment in 0..disk.format.segment_count() {
        if disk.segment_generations[segment].load(Ordering::Acquire) != generation {
            continue;
        }
        let start = disk.format.segment_start(segment);
        if append_offset % CacheFormat::RECORD_ALIGNMENT == 0
            && append_offset >= start + disk.format.block_bytes()
            && append_offset <= start + disk.format.segment_bytes()
        {
            return Ok(Some((Some(segment), append_offset)));
        }
    }
    Ok(None)
}
