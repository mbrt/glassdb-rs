//! Clicks, micro-batches, segments, and their key encodings.

use std::time::Duration;

use serde::{Deserialize, Serialize};

/// How the producers divide time into segments and epochs. All the database
/// instances of one pipeline must use the same timing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Timing {
    /// The length of a segment, at least 1 ms. A consumer takes the
    /// micro-batches of a segment only after its producer closes the segment,
    /// so this is the main part of the lag from a click to the rollups.
    pub segment: Duration,
    /// The segments in one epoch, at least 1. One collection holds the
    /// micro-batches of one producer for one epoch, and the archiver drops the
    /// collection as a whole.
    pub epoch_segments: u64,
}

impl Default for Timing {
    /// Segments of 1 s, and epochs of one minute.
    fn default() -> Self {
        Self {
            segment: Duration::from_secs(1),
            epoch_segments: 60,
        }
    }
}

impl Timing {
    /// Returns the segment of a time, in milliseconds since the Unix epoch.
    pub(crate) fn segment_of(&self, ts_ms: u64) -> u64 {
        ts_ms / self.segment.as_millis() as u64
    }

    /// Returns the epoch of a segment.
    pub(crate) fn epoch_of(&self, segment: u64) -> u64 {
        segment / self.epoch_segments
    }

    /// Returns the first segment of the epoch.
    pub(crate) fn epoch_start(&self, epoch: u64) -> u64 {
        epoch * self.epoch_segments
    }

    /// Returns the segment after the epoch.
    pub(crate) fn epoch_end(&self, epoch: u64) -> u64 {
        self.epoch_start(epoch + 1)
    }
}

/// One page view.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Click {
    /// The time of the click, in milliseconds since the Unix epoch.
    pub ts_ms: u64,
    /// The page that the user viewed.
    pub page: String,
}

/// The identity of one click: its stream, the sequence number of its
/// micro-batch, and its position in the micro-batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct ClickId {
    pub stream: u32,
    pub seq: u64,
    pub idx: u32,
}

/// A micro-batch of clicks from one stream. It is the unit that a producer
/// writes, and one GlassDB key holds it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Batch {
    /// The segment that the producer wrote the micro-batch in.
    pub segment: u64,
    pub stream: u32,
    pub seq: u64,
    pub clicks: Vec<Click>,
}

impl Batch {
    /// Returns the identities of the clicks of this micro-batch.
    pub fn ids(&self) -> impl Iterator<Item = ClickId> + '_ {
        (0..self.clicks.len() as u32).map(|idx| ClickId {
            stream: self.stream,
            seq: self.seq,
            idx,
        })
    }

    /// The key sorts by segment first, so a segment is one key range of its
    /// epoch collection.
    pub(crate) fn key(&self) -> Vec<u8> {
        let mut key = segment_key(self.segment).to_vec();
        key.extend_from_slice(&self.stream.to_be_bytes());
        key.extend_from_slice(&self.seq.to_be_bytes());
        key
    }

    pub(crate) fn encode_value(&self) -> Vec<u8> {
        serde_json::to_vec(&self.clicks).expect("clicks always serialize")
    }

    pub(crate) fn decode(key: &[u8], value: &[u8]) -> Result<Self, glassdb::Error> {
        let bad = || glassdb::Error::internal("bad micro-batch key");
        let segment = u64::from_be_bytes(key.get(..8).ok_or_else(bad)?.try_into().unwrap());
        let stream = u32::from_be_bytes(key.get(8..12).ok_or_else(bad)?.try_into().unwrap());
        let seq = u64::from_be_bytes(key.get(12..20).ok_or_else(bad)?.try_into().unwrap());
        let clicks = serde_json::from_slice(value)
            .map_err(|e| glassdb::Error::internal(format!("bad micro-batch: {e}")))?;
        Ok(Self {
            segment,
            stream,
            seq,
            clicks,
        })
    }
}

/// The first key of the micro-batches of `segment` in its epoch collection.
pub(crate) fn segment_key(segment: u64) -> [u8; 8] {
    segment.to_be_bytes()
}

/// The name of the collection of a producer. The names of the producers, and
/// of the epochs of a producer, sort in numeric order.
pub(crate) fn producer_name(producer: u32) -> [u8; 4] {
    producer.to_be_bytes()
}

pub(crate) fn decode_producer_name(name: &[u8]) -> Result<u32, glassdb::Error> {
    name.try_into()
        .map(u32::from_be_bytes)
        .map_err(|_| glassdb::Error::internal("bad producer name"))
}

/// The name of the collection of an epoch, in the collection of its producer.
pub(crate) fn epoch_name(epoch: u64) -> [u8; 8] {
    epoch.to_be_bytes()
}

pub(crate) fn encode_u64(v: u64) -> [u8; 8] {
    v.to_be_bytes()
}

pub(crate) fn decode_u64(v: &[u8]) -> Result<u64, glassdb::Error> {
    v.try_into()
        .map(u64::from_be_bytes)
        .map_err(|_| glassdb::Error::internal("bad u64 value"))
}

/// Returns the minute of a timestamp, the unit of the rollups.
pub fn minute(ts_ms: u64) -> u64 {
    ts_ms / 60_000
}

/// Returns the current time, in milliseconds since the Unix epoch.
pub(crate) fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock is after the epoch")
        .as_millis() as u64
}
