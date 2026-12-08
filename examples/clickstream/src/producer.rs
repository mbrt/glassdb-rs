//! Producers: one instance owns a range of streams and its own collections.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use glassdb::{Collection, Error};

use crate::model::{Batch, Click, Timing, encode_u64, epoch_name, now_ms, producer_name};
use crate::{CLOSED, Pipeline, closed};

/// The writer of the collection `log/<id>`, for the streams of one database
/// instance. Two producers must not share an `id`.
///
/// It closes the segments whose micro-batches are all acknowledged. Call
/// [`close_segments`](Self::close_segments) about ten times in each segment,
/// and [`finish`](Self::finish) after the last micro-batch.
#[derive(Clone)]
pub struct Producer {
    inner: Arc<Inner>,
}

struct Inner {
    id: u32,
    timing: Timing,
    dir: Collection,
    state: Mutex<State>,
    /// The collections of the recent epochs. The lock is held across the
    /// creation of an epoch, so that one transaction creates it.
    epochs: tokio::sync::Mutex<BTreeMap<u64, Collection>>,
    /// The last value of the `closed` key. The lock is held across the write,
    /// so that the key only moves forward.
    closed: tokio::sync::Mutex<u64>,
}

#[derive(Default)]
struct State {
    /// The micro-batches in flight, for each segment.
    open: BTreeMap<u64, usize>,
    /// No new micro-batch goes into a segment below this one.
    floor: u64,
    /// After [`Producer::finish`]: the segment after the last one.
    finished: Option<u64>,
}

impl Producer {
    /// Opens the producer `id`, and creates its collection when it is
    /// missing.
    ///
    /// A producer that opens again continues after the segments that it closed
    /// before. After [`finish`](Self::finish), those segments go to the end of
    /// the epoch, so a producer that opens again in the same epoch closes no
    /// segment until that epoch ends.
    pub async fn open(pipeline: Pipeline, id: u32) -> Result<Self, Error> {
        let dir = pipeline
            .log
            .create_collection_if_absent(producer_name(id))
            .await?;
        let last = {
            let dir = &dir;
            pipeline
                .read(|tx| async move { closed(&tx, dir).await })
                .await?
        };
        Ok(Self {
            inner: Arc::new(Inner {
                id,
                timing: pipeline.timing(),
                dir,
                state: Mutex::new(State {
                    floor: last,
                    ..State::default()
                }),
                epochs: tokio::sync::Mutex::new(BTreeMap::new()),
                closed: tokio::sync::Mutex::new(last),
            }),
        })
    }

    pub fn id(&self) -> u32 {
        self.inner.id
    }

    pub fn timing(&self) -> Timing {
        self.inner.timing
    }

    /// Moves the `closed` key past every segment that has no micro-batch in
    /// flight and is not the current one. From then on, the segments do not
    /// change.
    pub async fn close_segments(&self) -> Result<(), Error> {
        let mut written = self.inner.closed.lock().await;
        let target = {
            let mut state = self.inner.state.lock().unwrap();
            let limit = state
                .finished
                .unwrap_or_else(|| self.inner.timing.segment_of(now_ms()).max(state.floor));
            let target = state.open.keys().next().map_or(limit, |&s| s.min(limit));
            // A micro-batch that starts after this point cannot go below the
            // target, even when the clock goes back.
            state.floor = state.floor.max(target);
            target
        };
        if target <= *written {
            return Ok(());
        }
        self.inner.dir.write(CLOSED, &encode_u64(target)).await?;
        *written = target;
        let mut epochs = self.inner.epochs.lock().await;
        epochs.retain(|&e, _| e >= self.inner.timing.epoch_of(target));
        Ok(())
    }

    /// Closes the rest of the current epoch, after the last micro-batch of
    /// every stream. Then the archiver can archive it. The producer takes no
    /// new micro-batch.
    pub async fn finish(&self) -> Result<(), Error> {
        {
            let mut state = self.inner.state.lock().unwrap();
            if state.finished.is_none() {
                let last = self.inner.timing.segment_of(now_ms()).max(state.floor);
                state.finished = Some(
                    self.inner
                        .timing
                        .epoch_end(self.inner.timing.epoch_of(last)),
                );
            }
        }
        self.close_segments().await
    }

    /// Picks the segment of a new micro-batch, and keeps it open until
    /// [`end`](Self::end).
    fn begin(&self) -> Result<u64, Error> {
        let mut state = self.inner.state.lock().unwrap();
        if state.finished.is_some() {
            return Err(Error::InvalidInput("the producer is finished".into()));
        }
        let segment = self.inner.timing.segment_of(now_ms()).max(state.floor);
        *state.open.entry(segment).or_default() += 1;
        Ok(segment)
    }

    /// Ends a micro-batch of `segment`: its write is acknowledged.
    fn end(&self, segment: u64) {
        let mut state = self.inner.state.lock().unwrap();
        let n = state.open.get_mut(&segment).expect("the segment is open");
        *n -= 1;
        if *n == 0 {
            state.open.remove(&segment);
        }
    }

    /// Returns the collection of `epoch`, and creates it when it is missing.
    async fn epoch(&self, epoch: u64) -> Result<Collection, Error> {
        let mut epochs = self.inner.epochs.lock().await;
        if let Some(c) = epochs.get(&epoch) {
            return Ok(c.clone());
        }
        let c = self
            .inner
            .dir
            .create_collection_if_absent(epoch_name(epoch))
            .await?;
        epochs.insert(epoch, c.clone());
        Ok(c)
    }
}

/// The only writer of one stream. It buffers clicks and sends them as one
/// micro-batch, into the current segment of its producer.
///
/// A stream that sends nothing costs nothing.
pub struct Stream {
    producer: Producer,
    id: u32,
    last_seq: u64,
    buffer: Vec<Click>,
    pending: Option<Pending>,
}

/// A micro-batch that was sent, but not acknowledged. Its segment stays open.
struct Pending {
    batch: Batch,
    value: Vec<u8>,
}

impl Stream {
    pub fn new(producer: Producer, id: u32) -> Self {
        Self {
            producer,
            id,
            last_seq: 0,
            buffer: Vec::new(),
            pending: None,
        }
    }

    pub fn id(&self) -> u32 {
        self.id
    }

    /// Adds a click to the next micro-batch.
    pub fn push(&mut self, click: Click) {
        self.buffer.push(click);
    }

    /// Reports whether some clicks are not acknowledged yet.
    pub fn has_unsent(&self) -> bool {
        self.pending.is_some() || !self.buffer.is_empty()
    }

    /// Sends one micro-batch and returns it when it is durable.
    ///
    /// When an earlier call failed or was cancelled, this call sends that
    /// micro-batch again, with the same key and value, and the buffered clicks
    /// wait for the next call. So each click is sent in exactly one micro-batch.
    /// Call it again after an error: the segment of the micro-batch stays open
    /// until the micro-batch is acknowledged.
    ///
    /// A second write of the same key and value changes nothing, so a send
    /// that lands twice is harmless. No consumer reads the segment before it
    /// closes.
    pub async fn flush(&mut self) -> Result<Option<Batch>, Error> {
        if self.pending.is_none() {
            if self.buffer.is_empty() {
                return Ok(None);
            }
            let segment = self.producer.begin()?;
            let batch = Batch {
                segment,
                stream: self.id,
                seq: self.next_seq(),
                clicks: std::mem::take(&mut self.buffer),
            };
            let value = batch.encode_value();
            self.pending = Some(Pending { batch, value });
        }
        let pending = self.pending.as_ref().expect("pending is set above");
        let segment = pending.batch.segment;
        let epoch = self
            .producer
            .epoch(self.producer.inner.timing.epoch_of(segment))
            .await?;
        // A blind write of one key. With a warm cache, it is a single request
        // to object storage.
        epoch.write(&pending.batch.key(), &pending.value).await?;
        self.producer.end(segment);
        Ok(self.pending.take().map(|p| p.batch))
    }

    /// Returns a sequence number larger than the previous one. It starts from
    /// the clock, so a restarted producer does not need to store its last
    /// sequence number. This needs one producer for each stream, and a clock
    /// that does not go back across a restart.
    fn next_seq(&mut self) -> u64 {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock is after the epoch")
            .as_micros() as u64;
        self.last_seq = now.max(self.last_seq + 1);
        self.last_seq
    }
}
