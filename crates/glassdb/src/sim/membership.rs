//! Concurrent membership, split traversal, and phantom-safe listing workload.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use arbitrary::{Arbitrary, Unstructured};
use glassdb_backend::Backend;
use glassdb_concurr::rt;

use crate::{CollectionPath, Database, Error, KeyScan};

use super::harness::{InstanceId, SimWorkload, open_det_db};
use super::{
    CLIENT_COUNT, MAX_OPS_PER_CLIENT, SimCaches, assert_valid_listing, key_name,
    merging_node_size_policy, small_bytes_node_size_policy, tiny_node_size_policy,
};
// ===========================================================================
// Membership workload (ADR-031 dynamic range sharding).
//
// Clients concurrently create (put) and delete keys and list the collection,
// with a tiny node size policy so a handful of keys grows the B-link tree —
// forcing leaf and root splits, right-link traversal, and cross-leaf sorted
// listing. The oracle is twofold: every committed listing must be strictly
// sorted and drawn from the key universe (a structural invariant that always
// holds, even under faults and mid-split), and the final key set must match the
// per-key membership accounting (exactly with faults off; within the in-doubt
// bound otherwise).
//
// To keep the per-key membership accounting sound under concurrency, each client
// owns a disjoint subset of the key universe (assigned by residue), so a key's
// operations are totally ordered by its single owning client. Keys owned by
// different clients still interleave and can share a leaf, so same-leaf
// create/delete races and phantom prevention are still exercised.
// ===========================================================================

/// Size of the membership key universe. With the tiny node size policy below a
/// couple of live keys already overflow a leaf, so this is comfortably enough to
/// drive multi-level splits.
const MEMBERSHIP_KEYS: usize = 8;
/// Collection the membership keys live in.
const MEMBERSHIP_COLLECTION: &[u8] = b"members";

/// A single membership operation on one key of the universe.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MembOp {
    /// Create or overwrite the key (making it live).
    Put(usize),
    /// Delete the key (making it not live).
    Delete(usize),
    /// List the collection's keys and assert the listing is well-formed.
    List,
    /// Scan one bounded range into a limited materialized page.
    RangePage {
        /// Inclusive key-universe index.
        start: usize,
        /// Exclusive key-universe index.
        end: usize,
        /// Maximum number of returned keys.
        limit: usize,
    },
    /// Scan the common `k` prefix into a limited materialized page.
    PrefixPage(usize),
    /// Wait without a transaction, so that background work can run without
    /// contention. The generator does not generate it.
    Pause,
}

/// Duration of a [`MembOp::Pause`]. It is longer than the interval after which
/// the restructurer retries a deferred candidate, so that a structural change
/// that a concurrent transaction deferred can still land.
const PAUSE: Duration = Duration::from_millis(1500);

/// A membership workload: one op sequence per client. Each client owns a
/// disjoint subset of `0..MEMBERSHIP_KEYS` (keys `k` with `k % nclients == i`),
/// so every key is mutated by a single client and its op history is totally
/// ordered. Clients run concurrently.
#[derive(Debug, Clone)]
pub struct MembershipWorkload {
    /// Per-client op sequences.
    pub clients: Vec<Vec<MembOp>>,
}

impl Default for MembershipWorkload {
    fn default() -> Self {
        Self {
            clients: vec![Vec::new(); CLIENT_COUNT],
        }
    }
}

impl<'a> Arbitrary<'a> for MembershipWorkload {
    fn arbitrary(u: &mut Unstructured<'a>) -> arbitrary::Result<Self> {
        let mut clients = Vec::with_capacity(CLIENT_COUNT);
        for i in 0..CLIENT_COUNT {
            // This client's disjoint slice of the key universe. Non-empty since
            // MEMBERSHIP_KEYS >= CLIENT_COUNT.
            let my_keys: Vec<usize> = (0..MEMBERSHIP_KEYS)
                .filter(|k| k % CLIENT_COUNT == i)
                .collect();
            let nops = u.arbitrary::<u8>()? as usize % (MAX_OPS_PER_CLIENT + 1);
            let mut ops = Vec::with_capacity(nops);
            for _ in 0..nops {
                let key = |u: &mut Unstructured<'a>| -> arbitrary::Result<usize> {
                    Ok(my_keys[u.arbitrary::<u8>()? as usize % my_keys.len()])
                };
                ops.push(match u.arbitrary::<u8>()? % 5 {
                    0 => MembOp::Put(key(u)?),
                    1 => MembOp::Delete(key(u)?),
                    2 => MembOp::List,
                    3 => {
                        let a = u.arbitrary::<u8>()? as usize % (MEMBERSHIP_KEYS + 1);
                        let b = u.arbitrary::<u8>()? as usize % (MEMBERSHIP_KEYS + 1);
                        MembOp::RangePage {
                            start: a.min(b),
                            end: a.max(b),
                            limit: u.arbitrary::<u8>()? as usize % (MEMBERSHIP_KEYS + 1),
                        }
                    }
                    _ => MembOp::PrefixPage(u.arbitrary::<u8>()? as usize % (MEMBERSHIP_KEYS + 1)),
                });
            }
            clients.push(ops);
        }
        Ok(MembershipWorkload { clients })
    }
}

/// The set of liveness outcomes an unacknowledged (in-doubt) op may have left in
/// the store since the last acknowledged op on a key. Empty means no op is
/// in-doubt. Because a key's ops are totally ordered by its single owning client
/// but a crashed/failed op may or may not have reached the backend, several
/// consecutive in-doubt ops can each independently be the last one that applied,
/// so every one of their outcomes stays possible until an ack makes the value
/// definite again.
#[derive(Clone, Copy, Default)]
struct PendingOutcomes {
    live: bool,
    dead: bool,
}

impl PendingOutcomes {
    fn is_empty(self) -> bool {
        !self.live && !self.dead
    }

    /// Whether the concrete outcome `observed` (live/not-live) is one of the
    /// possible in-doubt outcomes.
    fn allows(self, observed: bool) -> bool {
        if observed { self.live } else { self.dead }
    }
}

/// Per-key membership accounting. `committed[k]` is the definite liveness from
/// acknowledged ops; `pending[k]` is the set of possible outcomes left by
/// in-flight ops since the last ack (a possibility is added before each op runs,
/// and the whole set is cleared on the next ack), i.e. the in-doubt cases a fault
/// can leave behind.
pub struct MembershipAcct {
    committed: Vec<bool>,
    pending: Vec<PendingOutcomes>,
}

impl MembershipAcct {
    fn new() -> Self {
        MembershipAcct {
            committed: vec![false; MEMBERSHIP_KEYS],
            pending: vec![PendingOutcomes::default(); MEMBERSHIP_KEYS],
        }
    }

    /// Marks key `k`'s in-flight op (outcome `live`) as started but unconfirmed.
    /// If a crash or lost ack leaves it in-doubt, this outcome joins the set
    /// [`verify`](MembershipWorkload::verify) tolerates. It *accumulates* rather
    /// than replaces: a second in-doubt op on the same key keeps the earlier
    /// op's outcome possible, since either may have been the one that applied.
    fn begin(&mut self, k: usize, live: bool) {
        if live {
            self.pending[k].live = true;
        } else {
            self.pending[k].dead = true;
        }
    }

    /// Confirms key `k`'s op committed: its outcome is now definite, which
    /// resolves every earlier in-doubt op on the key, so the pending set clears.
    fn commit(&mut self, k: usize, live: bool) {
        self.committed[k] = live;
        self.pending[k] = PendingOutcomes::default();
    }
}

impl SimWorkload for MembershipWorkload {
    type Op = MembOp;
    type State = Mutex<MembershipAcct>;
    type Instance = ();

    fn clients(&self) -> &[Vec<MembOp>] {
        &self.clients
    }

    fn new_state(&self) -> Mutex<MembershipAcct> {
        Mutex::new(MembershipAcct::new())
    }

    async fn open_db(backend: &Arc<dyn Backend>, caches: SimCaches) -> Result<Database, Error> {
        // A tiny split soft cap so a handful of keys forces B-link splits.
        open_det_db(
            backend,
            tiny_node_size_policy(),
            glassdb_storage::InlinePolicy::default(),
            caches,
        )
        .await
    }

    async fn seed(&self, db: &Database) {
        // The collection starts empty; just create it.
        db.root_collection()
            .create_collection_if_absent(MEMBERSHIP_COLLECTION)
            .await
            .expect("create collection");
    }

    fn open_instance(_db: &Database, _id: InstanceId) {}

    async fn run_op(
        db: &Database,
        _instance: &(),
        op: &MembOp,
        state: &Mutex<MembershipAcct>,
    ) -> Result<(), Error> {
        let coll = db
            .open_collection(&CollectionPath::new(MEMBERSHIP_COLLECTION)?)
            .await?;
        let coll = &coll;
        match op {
            MembOp::Put(k) => {
                // Record the intended outcome before the op so a crash mid-commit
                // leaves it correctly in-doubt (the store may or may not reflect
                // it), mirroring the increment harness's started-before/acked-after.
                state.lock().unwrap().begin(*k, true);
                let kn = &key_name(*k);
                db.tx(|tx| async move { tx.write(coll, kn, b"1") }).await?;
                state.lock().unwrap().commit(*k, true);
                Ok(())
            }
            MembOp::Delete(k) => {
                state.lock().unwrap().begin(*k, false);
                let kn = &key_name(*k);
                db.tx(|tx| async move { tx.delete(coll, kn) }).await?;
                state.lock().unwrap().commit(*k, false);
                Ok(())
            }
            MembOp::List => {
                let keys = coll.scan_keys(KeyScan::all()).await?.into_keys();
                assert_valid_listing(&keys, MEMBERSHIP_KEYS);
                Ok(())
            }
            MembOp::RangePage { start, end, limit } => {
                let start_key = key_name(*start);
                let end_key = key_name(*end);
                let page = coll
                    .scan_keys(KeyScan::range(&start_key, &end_key).limit(*limit))
                    .await?;
                assert!(page.len() <= *limit);
                assert_valid_listing(page.keys(), MEMBERSHIP_KEYS);
                assert!(
                    page.keys()
                        .iter()
                        .all(|key| start_key.as_slice() <= key.as_slice()
                            && key.as_slice() < end_key.as_slice())
                );
                Ok(())
            }
            MembOp::PrefixPage(limit) => {
                let page = coll.scan_keys(KeyScan::prefix(b"k").limit(*limit)).await?;
                assert!(page.len() <= *limit);
                assert_valid_listing(page.keys(), MEMBERSHIP_KEYS);
                assert!(page.keys().iter().all(|key| key.starts_with(b"k")));
                Ok(())
            }
            MembOp::Pause => {
                rt::sleep(PAUSE).await;
                Ok(())
            }
        }
    }

    async fn verify(&self, db: &Database, state: &Mutex<MembershipAcct>, failures_enabled: bool) {
        let coll = db
            .open_collection(&CollectionPath::new(MEMBERSHIP_COLLECTION).unwrap())
            .await
            .expect("open membership collection");
        let keys = coll
            .scan_keys(KeyScan::all())
            .await
            .expect("final listing")
            .into_keys();
        assert_valid_listing(&keys, MEMBERSHIP_KEYS);

        let acct = state.lock().unwrap();
        for k in 0..MEMBERSHIP_KEYS {
            let observed = keys.contains(&key_name(k));
            let base = acct.committed[k];
            let pending = acct.pending[k];
            if pending.is_empty() {
                assert_eq!(
                    observed, base,
                    "key k{k}: listed={observed} but last committed op set live={base}"
                );
            } else {
                assert!(
                    failures_enabled,
                    "key k{k}: an op was left in-doubt with faults disabled"
                );
                assert!(
                    observed == base || pending.allows(observed),
                    "key k{k}: listed={observed} outside in-doubt bound \
                     (committed={base}, pending live={}, dead={})",
                    pending.live,
                    pending.dead,
                );
            }
        }
    }
}

/// The membership workload with a node size policy that admits more merges
/// (ADR-073): deletes that remove all live entries of a leaf make it merge
/// concurrently with puts, splits, and scans. The oracle is the same.
#[derive(Debug, Clone, Default)]
pub struct MergingMembershipWorkload(pub MembershipWorkload);

impl SimWorkload for MergingMembershipWorkload {
    type Op = MembOp;
    type State = Mutex<MembershipAcct>;
    type Instance = <MembershipWorkload as SimWorkload>::Instance;

    fn clients(&self) -> &[Vec<MembOp>] {
        self.0.clients()
    }

    fn new_state(&self) -> Mutex<MembershipAcct> {
        self.0.new_state()
    }

    async fn open_db(backend: &Arc<dyn Backend>, caches: SimCaches) -> Result<Database, Error> {
        open_det_db(
            backend,
            merging_node_size_policy(),
            glassdb_storage::InlinePolicy::default(),
            caches,
        )
        .await
    }

    async fn seed(&self, db: &Database) {
        self.0.seed(db).await;
    }

    fn open_instance(db: &Database, id: InstanceId) -> Self::Instance {
        MembershipWorkload::open_instance(db, id)
    }

    async fn run_op(
        db: &Database,
        instance: &Self::Instance,
        op: &MembOp,
        state: &Mutex<MembershipAcct>,
    ) -> Result<(), Error> {
        MembershipWorkload::run_op(db, instance, op, state).await
    }

    async fn verify(&self, db: &Database, state: &Mutex<MembershipAcct>, allow_in_doubt: bool) {
        self.0.verify(db, state, allow_in_doubt).await;
    }
}

/// The membership workload with a node size policy that splits leaves by bytes
/// (ADR-093): a put into a leaf over the byte soft cap waits for the split of
/// the leaf, concurrently with other puts, deletes, and scans. The oracle is
/// the same.
#[derive(Debug, Clone, Default)]
pub struct SmallBytesMembershipWorkload(pub MembershipWorkload);

impl SimWorkload for SmallBytesMembershipWorkload {
    type Op = MembOp;
    type State = Mutex<MembershipAcct>;
    type Instance = <MembershipWorkload as SimWorkload>::Instance;

    fn clients(&self) -> &[Vec<MembOp>] {
        self.0.clients()
    }

    fn new_state(&self) -> Mutex<MembershipAcct> {
        self.0.new_state()
    }

    async fn open_db(backend: &Arc<dyn Backend>, caches: SimCaches) -> Result<Database, Error> {
        open_det_db(
            backend,
            small_bytes_node_size_policy(),
            glassdb_storage::InlinePolicy::default(),
            caches,
        )
        .await
    }

    async fn seed(&self, db: &Database) {
        self.0.seed(db).await;
    }

    fn open_instance(db: &Database, id: InstanceId) -> Self::Instance {
        MembershipWorkload::open_instance(db, id)
    }

    async fn run_op(
        db: &Database,
        instance: &Self::Instance,
        op: &MembOp,
        state: &Mutex<MembershipAcct>,
    ) -> Result<(), Error> {
        MembershipWorkload::run_op(db, instance, op, state).await
    }

    async fn verify(&self, db: &Database, state: &Mutex<MembershipAcct>, allow_in_doubt: bool) {
        self.0.verify(db, state, allow_in_doubt).await;
    }
}
