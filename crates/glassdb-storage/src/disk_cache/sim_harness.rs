#![cfg(sim)]

//! Isolated deterministic fault harness for the persistent cache.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use glassdb_concurr::{Rng, exec, rt};
use glassdb_data::DatabaseId;
use sha2::{Digest, Sha256};

use super::sim_media::{MediaFaultProfile, SimMedia};
use super::{
    EncodedBody, PartStarts, PathChanges, PersistedEvidence, PersistentCache,
    PersistentCacheConfig, SequencePoint,
};

const CAPACITY_BYTES: u64 = 2 * 1024 * 1024;
const MAX_COMMANDS: usize = 48;
/// Paths of a generated program. Few paths make a lookup read the record that
/// a corruption or a crash damaged.
const PATH_COUNT: u64 = 2;
const MAX_BODY_BYTES: usize = 32 * 1024;

/// Observable trace emitted by the isolated persistent-cache simulation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DiskCacheEvent {
    /// Result of opening one database identity.
    Opened {
        identity: u8,
        enabled: bool,
        last_sequence_point: Option<u64>,
    },
    /// Result of looking up one modeled path.
    Lookup {
        identity: u8,
        path: u8,
        record_digest: Option<[u8; 32]>,
    },
    /// Cache state after an operation that does not return a record.
    State { operation: u8, enabled: bool },
}

#[derive(Clone)]
struct KnownRecord {
    revision: Vec<u8>,
    body: Vec<u8>,
    sequence_point: u64,
    start: Option<u64>,
    parts: Vec<u64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
enum CommandKind {
    Open = 0,
    Replace = 1,
    Lookup = 2,
    Invalidate = 3,
    Close = 4,
    Crash = 5,
    Detach = 6,
    Reattach = 7,
    Corrupt = 8,
    MakePermanentlyUnavailable = 9,
    LookupState = 10,
}

impl CommandKind {
    const fn operation_code(self) -> u8 {
        self as u8
    }
}

#[derive(Clone, Copy)]
struct Command {
    kind: CommandKind,
    path: u8,
    identity: u8,
    argument: u16,
    pattern: u8,
}

struct HarnessState {
    cache: Option<PersistentCache>,
    media: SimMedia,
    identity: u8,
    next_sequence_point: u64,
    known_records: HashMap<(u8, u8), Vec<KnownRecord>>,
    /// Whether a program command corrupted a durable byte. Recovery does not
    /// verify index slots, so after a corruption it can recover a point that
    /// was never admitted (ADR-045).
    corrupted: bool,
    /// The first sequence point admitted after the last open, and the point
    /// that the open recovered. A record admitted before the open must not be
    /// newer than the recovered point, or the reopened timeline could repeat
    /// its point.
    opened_at: Option<(u64, Option<u64>)>,
    /// The newest change of each path in the current open: the revision of a
    /// replace, or `None` for an invalidation. A lookup after the change
    /// returns that revision or nothing, even after a media failure
    /// (ADR-121).
    changed_in_open: HashMap<u8, Option<Vec<u8>>>,
    events: Vec<DiskCacheEvent>,
}

impl HarnessState {
    fn new(seed: u64, media_tape: Vec<u8>, event_capacity: usize) -> Self {
        Self {
            cache: None,
            media: SimMedia::new(MediaFaultProfile::Full, media_tape, seed ^ 0xD15C_CA4E),
            identity: 0,
            next_sequence_point: 1,
            known_records: HashMap::new(),
            corrupted: false,
            opened_at: None,
            changed_in_open: HashMap::new(),
            events: Vec::with_capacity(event_capacity),
        }
    }

    async fn dispatch(&mut self, command: Command) {
        match command.kind {
            CommandKind::Open => self.handle_open(command).await,
            CommandKind::Replace => self.handle_replace(command),
            CommandKind::Lookup => self.handle_lookup(command, None).await,
            CommandKind::LookupState => {
                let records = self.known_records.get(&(self.identity, command.path));
                let count = records.map_or(0, Vec::len);
                let index = usize::from(command.argument).checked_rem(count);
                let known = records.zip(index).map(|(records, index)| &records[index]);
                if let Some(revision) = known.map(|known| known.revision.clone()) {
                    self.handle_lookup(command, Some(revision)).await;
                }
            }
            CommandKind::Invalidate => self.handle_invalidate(command),
            CommandKind::Close => self.handle_close(command).await,
            CommandKind::Crash => self.handle_crash(command).await,
            CommandKind::Detach => self.handle_detach(command),
            CommandKind::Reattach => self.handle_reattach(command),
            CommandKind::Corrupt => self.handle_corrupt(command),
            CommandKind::MakePermanentlyUnavailable => {
                self.handle_make_permanently_unavailable(command);
            }
        }
    }

    async fn handle_open(&mut self, command: Command) {
        self.close_cache().await;
        self.identity = command.identity;
        let opened = PersistentCache::open(
            config(),
            "db",
            database_id(self.identity),
            Some(self.media.clone().into()),
        )
        .await;
        let recovered = opened.last_sequence_point.map(SequencePoint::raw);
        if let Some(point) = recovered
            && !self.corrupted
        {
            assert!(
                self.known_records
                    .iter()
                    .any(|((known_identity, _), records)| {
                        *known_identity == self.identity
                            && records.iter().any(|record| {
                                record.sequence_point == point || record.start == Some(point)
                            })
                    }),
                "cache recovered a sequence point that was never admitted"
            );
        }
        self.opened_at = Some((self.next_sequence_point, recovered));
        self.changed_in_open.clear();
        self.events.push(DiskCacheEvent::Opened {
            identity: self.identity,
            enabled: opened.cache.is_enabled(),
            last_sequence_point: recovered,
        });
        self.cache = Some(opened.cache);
    }

    fn handle_replace(&mut self, command: Command) {
        let path = path(command.path);
        if let Some(current) = self.cache.as_ref()
            && let Some(change) = current.begin_change(&path, Arc::new(PathChanges::default()))
        {
            let sequence_point = self.next_sequence_point;
            // An odd pattern models a state observed once: its start comes
            // after its watermark. An even pattern models an unknown start.
            let start = (command.pattern & 1 == 1).then(|| sequence_point.saturating_add(1));
            self.next_sequence_point = start.unwrap_or(sequence_point).saturating_add(1);
            // Bits 1 and 2 of the pattern give the number of carried starts.
            // A carried start comes from an earlier state, so it is not after
            // the watermark.
            let parts = PartStarts::from_fn(usize::from((command.pattern >> 1) & 3), |slot| {
                (slot % 2 == 0).then(|| SequencePoint::from_raw(sequence_point))
            });
            let revision = revision(sequence_point, command.pattern);
            self.changed_in_open
                .insert(command.path, Some(revision.clone()));
            let body = body(command.argument, command.pattern);
            self.known_records
                .entry((self.identity, command.path))
                .or_default()
                .push(KnownRecord {
                    revision: revision.clone(),
                    body: body.clone(),
                    sequence_point,
                    start,
                    parts: parts.raw().to_vec(),
                });
            current.replace(
                path,
                EncodedBody {
                    revision,
                    body,
                    evidence: PersistedEvidence {
                        current_after: SequencePoint::from_raw(sequence_point),
                        start: start.map(SequencePoint::from_raw),
                        parts,
                    },
                },
                change,
            );
        }
        self.push_state(command.kind);
    }

    /// Looks up the current record of the path, or the one with `revision`.
    async fn handle_lookup(&mut self, command: Command, revision: Option<Vec<u8>>) {
        let record = if let Some(current) = self.cache.as_ref() {
            let (path, revision) = (path(command.path), revision.clone());
            let lookup = async {
                match revision {
                    Some(revision) => current.lookup_state(path, revision).await,
                    None => current.lookup(path).await,
                }
            };
            match rt::timeout(Duration::from_secs(6), lookup).await {
                Ok(record) => record,
                Err(_) => {
                    current.note_slow_lookup();
                    None
                }
            }
        } else {
            None
        };
        let record_digest = record.map(|record| {
            let valid = self
                .known_records
                .get(&(self.identity, command.path))
                .is_some_and(|records| {
                    records.iter().any(|known| {
                        known.revision == record.revision
                            && known.body == record.body
                            && known.sequence_point == record.evidence.current_after.raw()
                            && known.start == record.evidence.start.map(SequencePoint::raw)
                            && known.parts == record.evidence.parts.raw()
                    })
                });
            assert!(valid, "cache returned a fabricated or mixed record");
            if let Some(revision) = &revision {
                assert_eq!(&record.revision, revision, "cache returned another state");
            } else if let Some(newest) = self.changed_in_open.get(&command.path) {
                assert!(
                    newest.as_ref() == Some(&record.revision),
                    "cache returned a record that a change in this open superseded"
                );
            }
            if let Some((first_after_open, recovered)) = self.opened_at
                && record.evidence.current_after.raw() < first_after_open
            {
                let latest = record
                    .evidence
                    .start
                    .map_or(record.evidence.current_after, |start| {
                        start.max(record.evidence.current_after)
                    })
                    .raw();
                assert!(
                    recovered.is_some_and(|point| latest <= point),
                    "cache served a record newer than the point that its open recovered"
                );
            }
            digest_record(
                &record.revision,
                &record.body,
                record.evidence.current_after.raw(),
                record.evidence.start.map_or(0, SequencePoint::raw),
                record.evidence.parts.raw(),
            )
        });
        self.events.push(DiskCacheEvent::Lookup {
            identity: self.identity,
            path: command.path,
            record_digest,
        });
    }

    fn handle_invalidate(&mut self, command: Command) {
        let path = path(command.path);
        if let Some(current) = self.cache.as_ref()
            && let Some(change) = current.begin_change(&path, Arc::new(PathChanges::default()))
        {
            self.changed_in_open.insert(command.path, None);
            current.invalidate(path, change);
        }
        self.push_state(command.kind);
    }

    async fn handle_close(&mut self, command: Command) {
        self.close_cache().await;
        self.push_state(command.kind);
    }

    async fn handle_crash(&mut self, command: Command) {
        self.cache = None;
        self.media.crash();
        rt::yield_now().await;
        self.push_state(command.kind);
    }

    fn handle_detach(&mut self, command: Command) {
        self.media.detach();
        self.push_state(command.kind);
    }

    fn handle_reattach(&mut self, command: Command) {
        self.media.reattach();
        self.push_state(command.kind);
    }

    fn handle_corrupt(&mut self, command: Command) {
        // Corrupt a byte below the end of the written data. Most of the
        // container is unused, and a corrupt unused byte changes nothing that
        // a lookup reads. A zero byte below the end can be the high byte of a
        // length, so it stays a candidate.
        let written = self
            .media
            .durable_bytes()
            .unwrap_or_default()
            .iter()
            .rposition(|byte| *byte != 0)
            .map_or(0, |last| last as u64 + 1);
        if written > 0 {
            let scaled = u64::from(command.argument)
                .wrapping_mul(257)
                .wrapping_add(u64::from(command.path));
            self.corrupted |= self.media.corrupt(scaled % written, command.pattern | 1);
        }
        self.push_state(command.kind);
    }

    fn handle_make_permanently_unavailable(&mut self, command: Command) {
        self.media.make_permanently_unavailable();
        self.push_state(command.kind);
    }

    async fn close_cache(&mut self) {
        if let Some(current) = self.cache.take() {
            current.shutdown().await;
            drop(current);
            rt::yield_now().await;
        }
    }

    fn push_state(&mut self, kind: CommandKind) {
        self.events.push(DiskCacheEvent::State {
            operation: kind.operation_code(),
            enabled: self.cache.as_ref().is_some_and(PersistentCache::is_enabled),
        });
    }
}

/// Media decisions that a run draws in its tape mode. A crash takes one
/// decision for each unsynced byte from the same tape, so a large crash can use
/// up the tape. Each decision after the tape falls back to the seed, as a
/// uniform random decision.
const MEDIA_DECISIONS: usize = 1024;

/// A media decision byte that delays the operation and then completes it.
const MEDIA_DELAY: u8 = 230;

/// Returns a media tape of [`MEDIA_DECISIONS`] bytes in a mode that `rng`
/// selects. A zero byte completes the operation, and keeps the new byte in a
/// crash. Uniform random bytes fail or stall one operation in sixteen, so
/// failed writes make index buckets dirty after a few operations and few programs
/// reach recovery. The other modes
/// let a program write, crash, and read records back: delays suspend a write,
/// so that a crash can land in the middle of it.
fn generate_media_tape(rng: &mut Rng) -> Vec<u8> {
    let mode = rng.below(4);
    (0..MEDIA_DECISIONS)
        .map(|_| match mode {
            0 => 0,
            1 if rng.below(4) == 0 => MEDIA_DELAY,
            1 => 0,
            2 if rng.below(64) == 0 => rng.next_u64() as u8,
            2 => 0,
            _ => rng.next_u64() as u8,
        })
        .collect()
}

/// Seed offset of the program and media streams of a run, so that they do not
/// repeat the scheduling stream of the same seed.
const PROGRAM_STREAM: u64 = 0xD15C_CAC4_E5EE_D048;

/// Runs one cache-only program, which `seed` generates, under `scheduler`, and
/// returns its deterministic observable trace. Panics on a safety-oracle
/// violation.
pub fn record_disk_cache_program<S: exec::Scheduler + 'static>(
    seed: u64,
    scheduler: S,
) -> Vec<DiskCacheEvent> {
    let mut rng = Rng::new(seed ^ PROGRAM_STREAM);
    let commands = generate_commands(&mut rng);
    let media_tape = generate_media_tape(&mut rng);
    exec::block_on_with(scheduler, seed, run(seed, commands, media_tape))
}

async fn run(seed: u64, commands: Vec<Command>, media_tape: Vec<u8>) -> Vec<DiskCacheEvent> {
    let mut state = HarnessState::new(seed, media_tape, commands.len());
    for command in commands {
        state.dispatch(command).await;
    }

    state.close_cache().await;
    assert_eq!(
        state.media.out_of_bounds_accesses(),
        0,
        "cache accessed outside its preallocated container"
    );
    state.events
}

/// Relative weights of the command kinds in a generated program. Uniform
/// kinds would make a third of the commands destroy the cache (crash, detach,
/// or permanent failure), and few programs would reach a lookup of a
/// recovered record.
const COMMAND_WEIGHTS: [(CommandKind, u64); 11] = [
    (CommandKind::Open, 3),
    (CommandKind::Replace, 6),
    (CommandKind::Lookup, 6),
    (CommandKind::Invalidate, 1),
    (CommandKind::Close, 2),
    (CommandKind::Crash, 1),
    (CommandKind::Detach, 1),
    (CommandKind::Reattach, 1),
    (CommandKind::Corrupt, 2),
    (CommandKind::MakePermanentlyUnavailable, 1),
    (CommandKind::LookupState, 4),
];

/// Database identities of a generated program. Few identities make a reopen
/// find the records of an earlier open.
const IDENTITY_COUNT: u64 = 2;

/// Generates a program of up to [`MAX_COMMANDS`] commands.
fn generate_commands(rng: &mut Rng) -> Vec<Command> {
    let total: u64 = COMMAND_WEIGHTS.iter().map(|(_, weight)| weight).sum();
    let count = rng.below(MAX_COMMANDS as u64 + 1);
    (0..count)
        .map(|_| {
            let mut draw = rng.below(total);
            let (kind, _) = COMMAND_WEIGHTS
                .iter()
                .find(|(_, weight)| {
                    let found = draw < *weight;
                    draw = draw.saturating_sub(*weight);
                    found
                })
                .expect("the draw is below the total weight");
            Command {
                kind: *kind,
                path: rng.below(PATH_COUNT) as u8,
                identity: rng.below(IDENTITY_COUNT) as u8,
                argument: rng.next_u64() as u16,
                pattern: rng.next_u64() as u8,
            }
        })
        .collect()
}

fn config() -> PersistentCacheConfig {
    PersistentCacheConfig {
        directory: PathBuf::from("simulated-cache"),
        capacity_bytes: CAPACITY_BYTES,
        open_timeout: PersistentCacheConfig::DEFAULT_OPEN_TIMEOUT,
        shutdown_timeout: PersistentCacheConfig::DEFAULT_SHUTDOWN_TIMEOUT,
    }
}

fn database_id(identity: u8) -> DatabaseId {
    DatabaseId::from_bytes([identity; 16])
}

fn path(index: u8) -> Arc<str> {
    Arc::from(format!("db/object-{index}"))
}

fn revision(sequence_point: u64, pattern: u8) -> Vec<u8> {
    let mut revision = sequence_point.to_le_bytes().to_vec();
    revision.push(pattern);
    revision
}

fn body(argument: u16, pattern: u8) -> Vec<u8> {
    let len = usize::from(argument) % (MAX_BODY_BYTES + 1);
    (0..len)
        .map(|index| pattern.wrapping_add(index as u8))
        .collect()
}

fn digest_record(
    revision: &[u8],
    body: &[u8],
    sequence_point: u64,
    start: u64,
    parts: &[u64],
) -> [u8; 32] {
    let mut digest = Sha256::new();
    digest.update((revision.len() as u64).to_le_bytes());
    digest.update(revision);
    digest.update((body.len() as u64).to_le_bytes());
    digest.update(body);
    digest.update(sequence_point.to_le_bytes());
    digest.update(start.to_le_bytes());
    digest.update((parts.len() as u64).to_le_bytes());
    for part in parts {
        digest.update(part.to_le_bytes());
    }
    digest.finalize().into()
}

#[cfg(test)]
mod sim_tests {
    use super::*;

    fn command(kind: CommandKind, argument: u16, pattern: u8) -> Command {
        Command {
            kind,
            path: 0,
            identity: 0,
            argument,
            pattern,
        }
    }

    fn healthy_state() -> HarnessState {
        let mut state = HarnessState::new(0, Vec::new(), 0);
        state.media = SimMedia::new(MediaFaultProfile::Healthy, Vec::new(), 0);
        state
    }

    /// Returns the offset of the `current_after` field of the only index slot
    /// that points to a record with `point`. A slot holds, in order, the path
    /// fingerprint, the segment generation, the record offset, the record
    /// length, `current_after`, and `start`, as little-endian `u64` values.
    fn slot_point_offset(bytes: &[u8], point: u64) -> usize {
        let field =
            |offset: usize| u64::from_le_bytes(bytes[offset..offset + 8].try_into().unwrap());
        let found: Vec<usize> = (32..bytes.len() - 16)
            .filter(|&offset| {
                field(offset) == point
                    && field(offset - 32) != 0
                    && field(offset - 24) != 0
                    && field(offset - 16) > offset as u64
                    && field(offset - 8) % 8 == 0
                    && field(offset - 8) >= 4096
            })
            .collect();
        assert_eq!(found.len(), 1, "expected one slot with point {point}");
        found[0]
    }

    #[test]
    fn a_corrupt_slot_point_can_advance_the_recovered_point() {
        exec::block_on(async {
            let mut state = healthy_state();
            for command in [
                command(CommandKind::Open, 0, 0),
                command(CommandKind::Replace, 0, 0),
                command(CommandKind::Close, 0, 0),
            ] {
                state.dispatch(command).await;
            }
            // Corrupt the high byte of the slot's `current_after`, which is
            // zero.
            let bytes = state.media.durable_bytes().unwrap();
            let target = slot_point_offset(&bytes, 1) as u64 + 7;
            state.corrupted |= state.media.corrupt(target, 0x10);
            assert!(state.corrupted);
            // ADR-045: recovery does not verify slots, so the corrupt point
            // advances the timeline, and the lookup rejects the slot.
            state.dispatch(command(CommandKind::Open, 0, 0)).await;
            assert!(matches!(
                state.events.last(),
                Some(DiskCacheEvent::Opened {
                    last_sequence_point: Some(point),
                    ..
                }) if *point > 1 << 56
            ));
            state.dispatch(command(CommandKind::Lookup, 0, 0)).await;
            assert!(matches!(
                state.events.last(),
                Some(DiskCacheEvent::Lookup {
                    record_digest: None,
                    ..
                })
            ));
        });
    }

    #[test]
    fn a_record_from_before_a_reopen_is_not_newer_than_the_recovered_point() {
        exec::block_on(async {
            let mut state = healthy_state();
            // An odd pattern gives the record a start after its watermark.
            for command in [
                command(CommandKind::Open, 0, 0),
                command(CommandKind::Replace, 0, 1),
                command(CommandKind::Close, 0, 0),
                command(CommandKind::Open, 0, 0),
                command(CommandKind::Lookup, 0, 0),
            ] {
                state.dispatch(command).await;
            }
            assert!(matches!(
                state.events[3],
                DiskCacheEvent::Opened {
                    last_sequence_point: Some(2),
                    ..
                }
            ));
            assert!(matches!(
                state.events[4],
                DiskCacheEvent::Lookup {
                    record_digest: Some(_),
                    ..
                }
            ));
        });
    }
}
