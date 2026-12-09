//! Clicks, micro-batches, segments, and their key encodings.

use std::collections::BTreeMap;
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

/// The highest sequence number of each stream that a step took. A stream
/// sends its micro-batches in order, and a micro-batch that is sent again
/// keeps its sequence number. So a step skips a micro-batch at or below the
/// mark of its stream: it is a copy of one that the step took.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Marks(BTreeMap<u32, u64>);

impl Marks {
    /// Returns `true`, and moves the mark of the stream, when the step has not
    /// taken this micro-batch yet.
    pub(crate) fn take(&mut self, batch: &Batch) -> bool {
        let mark = self.0.entry(batch.stream).or_default();
        if batch.seq <= *mark {
            return false;
        }
        *mark = batch.seq;
        true
    }

    /// Returns the mark of `stream`, or 0.
    pub fn get(&self, stream: u32) -> u64 {
        self.0.get(&stream).copied().unwrap_or(0)
    }

    /// Adds the marks of `other`. Each stream belongs to one producer, so the
    /// marks of two producers have no stream in common.
    pub(crate) fn extend(&mut self, other: Marks) {
        self.0.extend(other.0);
    }

    fn encode_into(&self, out: &mut Vec<u8>) {
        for (stream, seq) in &self.0 {
            out.extend_from_slice(&stream.to_be_bytes());
            out.extend_from_slice(&seq.to_be_bytes());
        }
    }

    fn decode(bytes: &[u8]) -> Result<Self, glassdb::Error> {
        let (pairs, rest) = bytes.as_chunks::<12>();
        if !rest.is_empty() {
            return Err(glassdb::Error::internal("bad marks"));
        }
        Ok(Self(
            pairs
                .iter()
                .map(|c| {
                    let stream = u32::from_be_bytes(c[..4].try_into().unwrap());
                    let seq = u64::from_be_bytes(c[4..].try_into().unwrap());
                    (stream, seq)
                })
                .collect(),
        ))
    }
}

/// The value of the `progress` key of a producer: the first segment that no
/// consumer took, and the marks of the consumers.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Progress {
    pub(crate) next: u64,
    pub(crate) marks: Marks,
}

impl Progress {
    pub(crate) fn encode(&self) -> Vec<u8> {
        let mut out = self.next.to_be_bytes().to_vec();
        self.marks.encode_into(&mut out);
        out
    }

    pub(crate) fn decode_value(value: Option<&[u8]>) -> Result<Self, glassdb::Error> {
        value.map_or(Ok(Self::default()), Self::decode)
    }

    pub(crate) fn decode(value: &[u8]) -> Result<Self, glassdb::Error> {
        let next = value
            .get(..8)
            .ok_or_else(|| glassdb::Error::internal("bad progress"))?;
        Ok(Self {
            next: u64::from_be_bytes(next.try_into().unwrap()),
            marks: Marks::decode(&value[8..])?,
        })
    }
}

/// The value of the `archived` key of a producer: the key of the last archived
/// micro-batch, and the marks of the archiver. Keys sort by segment, so one key
/// is a position across all the epochs of a producer.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Archived {
    pub(crate) after: Option<Vec<u8>>,
    pub(crate) marks: Marks,
}

impl Archived {
    pub(crate) fn encode(&self) -> Vec<u8> {
        let after = self.after.as_deref().unwrap_or_default();
        let mut out = vec![after.len() as u8];
        out.extend_from_slice(after);
        self.marks.encode_into(&mut out);
        out
    }

    pub(crate) fn decode(value: Option<&[u8]>) -> Result<Self, glassdb::Error> {
        let Some(value) = value else {
            return Ok(Self::default());
        };
        let bad = || glassdb::Error::internal("bad archive position");
        let len = *value.first().ok_or_else(bad)? as usize;
        let after = value.get(1..1 + len).ok_or_else(bad)?;
        Ok(Self {
            after: (len > 0).then(|| after.to_vec()),
            marks: Marks::decode(&value[1 + len..])?,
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
