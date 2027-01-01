//! Bank transfers with backups (ADR-122).
//!
//! The accounts start with the same balance, and each transfer moves money
//! between two accounts, so the total does not change. A backup is a client
//! operation: it runs on the instance of its client, with the faults of that
//! instance. Each backup that completes must restore to a state with the same
//! total. A backup that sees a transfer only in part breaks the total.
//!
//! An account with the balance 0 has no key. So a transfer of a whole balance
//! deletes a key, and the leaves of closed accounts merge among the backups.
//!
//! A backup that loses its lease fails, and no run checks it. The lease can
//! expire in a run without transport failures too, because the simulation
//! latency can delay a lease refresh past the pending timeout.
//!
//! A shared clock numbers the start and the end of each transfer. Each
//! transfer also writes its start into the mark of its client. A stamp writes
//! only the mark, and counts as a transfer of nothing. A restored
//! backup must hold each transfer that ended before the backup started or
//! before a restored transfer started, and no transfer that started after the
//! backup returned. So a backup that holds a transfer, but not a transfer that
//! ended before it started, fails.
//!
//! An audit is a read-only transaction that reads the mark of each client. A
//! backup is a read of the same marks, so all audits and backups must agree on
//! one order of the transfers: of each two of them, one has every transfer that
//! the other one has. A backup can hold a transfer that was in flight at its
//! instant and miss a later one that an audit saw first. Only this check finds
//! that, because no finished transfer is missing.
//!
//! A statement reads the marks and the accounts through the stale view of its
//! instance. It must show the starting total, and it has a place in the same
//! order. A later statement of the view must not miss a transfer that an earlier
//! one shows. While other clients transfer, a statement needs a snapshot
//! (ADR-133).

use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use arbitrary::{Arbitrary, Unstructured};
use glassdb_backend::Backend;
use glassdb_backend::memory::MemoryBackend;
use glassdb_concurr::rt;
use glassdb_data::DbPrefix;
use glassdb_storage::{BackupRegistryStore, CachedStore, NodeSizePolicy, Requirement, Timeline};
use glassdb_trans::LOCKED_READS_AFTER;

use crate::{CollectionPath, Database, Error, KeyScan, Parallelism, StaleDatabaseView};

use super::harness::{DB_NAME, InstanceId, SimCaches, SimWorkload, det_db_builder};
use super::{
    CLIENT_COUNT, MAX_OPS_PER_CLIENT, PAUSE, assert_valid_listing, key_name, read_int,
    try_read_int, write_int,
};

/// The accounts. With the node size policy of the bank, they fill several leaves.
pub const BANK_ACCOUNTS: usize = 8;
/// The starting balance of each account.
const START_BALANCE: i64 = 100;
/// The collection of the accounts. A child collection, so that a backup has
/// more than one collection.
const BANK_COLLECTION: &[u8] = b"bank";
/// The name of each backup in its own destination.
const BACKUP_NAME: &str = "backup";
/// The staleness bound of the statements. It is short, so that most statements
/// need a newer state.
const STATEMENT_STALENESS: Duration = Duration::from_millis(20);
/// The reads of one statement, one after the other.
const READS_PER_STATEMENT: usize = 2;
/// The collection of the transfer marks: for each client, the start of its
/// last transfer that committed. A backup marks its leaves before the leaves of
/// the bank, because of its name. So an instance that meets a mark there can join
/// the backup before the marks end (ADR-132).
const MARK_COLLECTION: &[u8] = b"a-marks";

/// One operation of a client.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BankOp {
    /// Moves `amount`, or the whole balance if it is less, from `from` to
    /// `to`, and sets the mark of `client`, the client that runs the transfer.
    Transfer {
        client: usize,
        from: usize,
        to: usize,
        amount: i64,
    },
    /// Sets the mark of `client`, the client that runs it, and moves no money.
    /// It writes one key, so it is a direct commit (ADR-132).
    Stamp { client: usize },
    /// Reads the marks of all clients in a read-only transaction.
    Audit,
    /// Reads the marks of all clients and the accounts through the stale view
    /// of the instance, [`READS_PER_STATEMENT`] times.
    Statement,
    /// Takes a backup.
    Backup,
    /// Waits, so that background structural changes can land. The generator
    /// does not make it.
    Pause,
}

/// Transfers and backups, one sequence for each client.
#[derive(Debug, Clone)]
pub struct BankWorkload {
    /// The operations of each client.
    pub clients: Vec<Vec<BankOp>>,
    /// The number of backups that the runs of this workload and its clones
    /// restored and checked.
    pub verified_backups: Arc<AtomicUsize>,
    /// The number of runs of this workload and its clones where a database
    /// instance joined the last backup as a participant (ADR-132).
    pub joined_runs: Arc<AtomicUsize>,
    /// The number of reads of statements in the runs of this workload and its
    /// clones whose body ran again after [`LOCKED_READS_AFTER`] failed
    /// validations, on a snapshot or with read locks.
    pub contended_statements: Arc<AtomicUsize>,
}

impl Default for BankWorkload {
    fn default() -> Self {
        Self {
            clients: vec![Vec::new(); CLIENT_COUNT],
            verified_backups: Arc::default(),
            joined_runs: Arc::default(),
            contended_statements: Arc::default(),
        }
    }
}

impl<'a> Arbitrary<'a> for BankWorkload {
    fn arbitrary(u: &mut Unstructured<'a>) -> arbitrary::Result<Self> {
        let mut clients = Vec::with_capacity(CLIENT_COUNT);
        for client in 0..CLIENT_COUNT {
            let count = u.arbitrary::<u8>()? as usize % (MAX_OPS_PER_CLIENT + 1);
            let mut ops = Vec::with_capacity(count);
            for _ in 0..count {
                ops.push(match u.arbitrary::<u8>()? % 7 {
                    0 => BankOp::Backup,
                    1 => BankOp::Stamp { client },
                    2 | 3 => BankOp::Audit,
                    4 => BankOp::Statement,
                    _ => BankOp::Transfer {
                        client,
                        from: u.arbitrary::<u8>()? as usize % BANK_ACCOUNTS,
                        to: u.arbitrary::<u8>()? as usize % BANK_ACCOUNTS,
                        amount: 1 + i64::from(u.arbitrary::<u8>()?),
                    },
                });
            }
            clients.push(ops);
        }
        Ok(Self {
            clients,
            verified_backups: Arc::default(),
            joined_runs: Arc::default(),
            contended_statements: Arc::default(),
        })
    }
}

/// A transfer that returned success, as times of the shared clock.
#[derive(Clone, Copy)]
struct Completed {
    start: i64,
    end: i64,
}

/// One read of a statement.
struct Statement {
    marks: Vec<i64>,
    total: i64,
    /// How many times the body ran.
    executions: usize,
}

/// The stale view of an instance.
pub struct BankInstance {
    view: StaleDatabaseView,
}

/// A backup that completed.
struct TakenBackup {
    dest: Arc<dyn Backend>,
    /// The clock when the backup started.
    start: i64,
    /// The clock when the backup returned.
    end: i64,
}

/// The shared clock, the transfers that completed for each client, and the
/// audits, the statements, and the backups that completed.
pub struct BankState {
    clock: AtomicI64,
    completed: Mutex<Vec<Vec<Completed>>>,
    audits: Mutex<Vec<Vec<i64>>>,
    statements: Mutex<Vec<Statement>>,
    backups: Mutex<Vec<TakenBackup>>,
    /// The store of the run, without the faults of the instances.
    backbone: OnceLock<Arc<dyn Backend>>,
}

impl BankState {
    /// Advances the shared clock and returns the new time. Times start at 1,
    /// so a client with no mark has the mark 0.
    fn tick(&self) -> i64 {
        self.clock.fetch_add(1, Ordering::SeqCst) + 1
    }
}

/// Splits a leaf above two entries, so that a backup marks several leaves. An
/// index node holds the leaves of all the accounts, because only leaves with
/// the same parent merge (ADR-073).
fn bank_node_size_policy() -> NodeSizePolicy {
    NodeSizePolicy::builder()
        .leaf_max_entries(2)
        .leaf_min_entries(2)
        .node_soft_max_bytes(1 << 20)
        .index_max_children(BANK_ACCOUNTS)
        .index_min_children(2)
        .build()
        .expect("the bank node size policy is valid")
}

/// Returns the balance of an account. A missing account has the balance 0.
fn balance(value: Option<Vec<u8>>) -> Result<i64, Error> {
    let Some(value) = value else {
        return Ok(0);
    };
    try_read_int(&value).ok_or_else(|| Error::internal("a balance has the wrong width"))
}

async fn transfer(
    db: &Database,
    client: usize,
    start: i64,
    from: usize,
    to: usize,
    amount: i64,
) -> Result<(), Error> {
    let bank = &db
        .open_collection(&CollectionPath::new(BANK_COLLECTION)?)
        .await?;
    let marks = &db
        .open_collection(&CollectionPath::new(MARK_COLLECTION)?)
        .await?;
    db.tx(|tx| async move {
        tx.write(marks, &key_name(client), &write_int(start))?;
        let from_balance = balance(tx.read(bank, &key_name(from)).await?)?;
        let to_balance = balance(tx.read(bank, &key_name(to)).await?)?;
        let amount = amount.min(from_balance);
        if from == to || amount == 0 {
            return Ok(());
        }
        if amount == from_balance {
            tx.delete(bank, &key_name(from))?;
        } else {
            tx.write(bank, &key_name(from), &write_int(from_balance - amount))?;
        }
        tx.write(bank, &key_name(to), &write_int(to_balance + amount))
    })
    .await
}

async fn stamp(db: &Database, client: usize, start: i64) -> Result<(), Error> {
    db.open_collection(&CollectionPath::new(MARK_COLLECTION)?)
        .await?
        .write(&key_name(client), &write_int(start))
        .await
}

/// Reads the mark of each of the `clients` in one read-only transaction. A
/// client with no mark has the mark 0.
async fn read_marks(db: &Database, clients: usize) -> Result<Vec<i64>, Error> {
    let marks = &db
        .open_collection(&CollectionPath::new(MARK_COLLECTION)?)
        .await?;
    db.tx(|tx| async move {
        let mut read = Vec::with_capacity(clients);
        for client in 0..clients {
            read.push(balance(tx.read(marks, &key_name(client)).await?)?);
        }
        Ok(read)
    })
    .await
}

/// Reads the marks of `clients` clients and the total balance through `view`.
async fn read_statement(view: &StaleDatabaseView, clients: usize) -> Result<Statement, Error> {
    let executions = &AtomicUsize::new(0);
    let (marks, total) = view
        .read_tx(|tx| async move {
            executions.fetch_add(1, Ordering::SeqCst);
            let root = tx.root_collection();
            let marks = &tx.open_collection(&root, MARK_COLLECTION).await?;
            let bank = &tx.open_collection(&root, BANK_COLLECTION).await?;
            let mut read = Vec::with_capacity(clients);
            for client in 0..clients {
                read.push(balance(tx.read(marks, &key_name(client)).await?)?);
            }
            let mut total = 0;
            for key in tx.scan_keys(bank, KeyScan::all()).await?.keys() {
                total += balance(tx.read(bank, key).await?)?;
            }
            Ok((read, total))
        })
        .await?;
    Ok(Statement {
        marks,
        total,
        executions: executions.load(Ordering::SeqCst),
    })
}

/// Reports whether `a` has each transfer of `b`.
fn covers(a: &[i64], b: &[i64]) -> bool {
    a.iter().zip(b).all(|(a, b)| a >= b)
}

/// Asserts that the marks that audits and backups read have one order: of each
/// two reads, one has no mark that is older than in the other one. The marks of
/// a client only grow.
fn assert_ordered(reads: &[(String, Vec<i64>)]) {
    for (i, (name, marks)) in reads.iter().enumerate() {
        for (other_name, other) in &reads[..i] {
            assert!(
                covers(marks, other) || covers(other, marks),
                "{other_name} and {name} have no order: {other:?} and {marks:?}"
            );
        }
    }
}

/// Returns whether the backup registry in `backend` lists a participant.
async fn has_participants(backend: &Arc<dyn Backend>) -> bool {
    let objects = CachedStore::new(backend.clone(), 1 << 20, Timeline::new(), None);
    let registry = BackupRegistryStore::new(objects)
        .read(&DbPrefix::try_from(DB_NAME).unwrap(), Requirement::ANY)
        .await
        .expect("read the backup registry");
    registry
        .copy_identities()
        .any(|copy| registry.participants(copy).next().is_some())
}

/// Asserts that the accounts of `db` hold the starting total.
async fn assert_total(db: &Database, context: &str) {
    let bank = db
        .open_collection(&CollectionPath::new(BANK_COLLECTION).unwrap())
        .await
        .unwrap_or_else(|error| panic!("{context}: open the bank: {error}"));
    let keys = bank
        .scan_keys(KeyScan::all())
        .await
        .unwrap_or_else(|error| panic!("{context}: list the accounts: {error}"))
        .into_keys();
    assert_valid_listing(&keys, BANK_ACCOUNTS);
    let mut total = 0;
    for key in &keys {
        let value = bank
            .read(key)
            .await
            .unwrap_or_else(|error| panic!("{context}: read an account: {error}"))
            .unwrap_or_else(|| panic!("{context}: a listed account is missing"));
        total += read_int(&value);
    }
    assert_eq!(
        total,
        START_BALANCE * BANK_ACCOUNTS as i64,
        "{context}: the total balance"
    );
}

/// Asserts that `db` holds a strict cut of the transfers of `completed` at
/// the time of `backup`. Returns the marks of the clients.
async fn assert_cut(
    db: &Database,
    backup: &TakenBackup,
    completed: &[Vec<Completed>],
    context: &str,
) -> Vec<i64> {
    let restored = read_marks(db, completed.len())
        .await
        .unwrap_or_else(|error| panic!("{context}: read the marks: {error}"));
    for (client, mark) in restored.iter().copied().enumerate() {
        assert!(
            mark < backup.end,
            "{context}: client {client} has a transfer that started at {mark}, after the \
             backup returned at {}",
            backup.end
        );
    }
    // The transfers of a client run one after the other, so a mark covers
    // each earlier transfer of the same client.
    let cut = restored.iter().copied().fold(backup.start, i64::max);
    for (client, transfers) in completed.iter().enumerate() {
        for transfer in transfers.iter().filter(|transfer| transfer.end < cut) {
            assert!(
                restored[client] >= transfer.start,
                "{context}: client {client} misses the transfer from {} to {}, which ended \
                 before {cut}",
                transfer.start,
                transfer.end
            );
        }
    }
    restored
}

impl SimWorkload for BankWorkload {
    type Op = BankOp;
    type State = BankState;
    type Instance = BankInstance;

    fn clients(&self) -> &[Vec<BankOp>] {
        &self.clients
    }

    fn new_state(&self) -> BankState {
        BankState {
            clock: AtomicI64::new(0),
            completed: Mutex::new(vec![Vec::new(); self.clients.len()]),
            audits: Mutex::new(Vec::new()),
            statements: Mutex::new(Vec::new()),
            backups: Mutex::new(Vec::new()),
            backbone: OnceLock::new(),
        }
    }

    async fn open_db(backend: &Arc<dyn Backend>, caches: SimCaches) -> Result<Database, Error> {
        // The marks of a backup take longer than an instance needs to join it.
        let parallelism = Parallelism {
            backup: NonZeroUsize::MIN,
            ..Parallelism::default()
        };
        det_db_builder(
            backend,
            bank_node_size_policy(),
            glassdb_storage::InlinePolicy::default(),
            caches,
        )
        .parallelism(parallelism)
        .open()
        .await
    }

    fn open_instance(db: &Database, _id: InstanceId) -> BankInstance {
        BankInstance {
            view: db.stale(STATEMENT_STALENESS),
        }
    }

    async fn seed(&self, db: &Database) {
        let bank = db
            .root_collection()
            .create_collection_if_absent(BANK_COLLECTION)
            .await
            .expect("create the bank");
        db.root_collection()
            .create_collection_if_absent(MARK_COLLECTION)
            .await
            .expect("create the marks");
        let bank = &bank;
        db.tx(|tx| async move {
            for account in 0..BANK_ACCOUNTS {
                tx.write(bank, &key_name(account), &write_int(START_BALANCE))?;
            }
            Ok(())
        })
        .await
        .expect("seed the accounts");
    }

    async fn run_op(
        db: &Database,
        instance: &BankInstance,
        op: &BankOp,
        state: &BankState,
    ) -> Result<(), Error> {
        match op {
            BankOp::Transfer {
                client,
                from,
                to,
                amount,
            } => {
                let start = state.tick();
                transfer(db, *client, start, *from, *to, *amount).await?;
                let end = state.tick();
                state.completed.lock().unwrap()[*client].push(Completed { start, end });
                Ok(())
            }
            BankOp::Stamp { client } => {
                let start = state.tick();
                stamp(db, *client, start).await?;
                let end = state.tick();
                state.completed.lock().unwrap()[*client].push(Completed { start, end });
                Ok(())
            }
            BankOp::Audit => {
                let clients = state.completed.lock().unwrap().len();
                let marks = read_marks(db, clients).await?;
                state.audits.lock().unwrap().push(marks);
                Ok(())
            }
            BankOp::Statement => {
                let clients = state.completed.lock().unwrap().len();
                let mut last = vec![0; clients];
                for _ in 0..READS_PER_STATEMENT {
                    let statement = read_statement(&instance.view, clients).await?;
                    assert!(
                        covers(&statement.marks, &last),
                        "a statement after {last:?} shows {:?}",
                        statement.marks
                    );
                    last.clone_from(&statement.marks);
                    state.statements.lock().unwrap().push(statement);
                }
                Ok(())
            }
            BankOp::Backup => {
                let dest: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
                let start = state.tick();
                match db.backup(dest.clone(), BACKUP_NAME).await {
                    Ok(_) => {}
                    // Another backup runs, or the backup lost its lease. A
                    // failed backup writes no manifest, so there is nothing to
                    // restore.
                    Err(Error::Unavailable(_)) => return Ok(()),
                    Err(error) => return Err(error),
                }
                let end = state.tick();
                state
                    .backups
                    .lock()
                    .unwrap()
                    .push(TakenBackup { dest, start, end });
                Ok(())
            }
            BankOp::Pause => {
                rt::sleep(PAUSE).await;
                Ok(())
            }
        }
    }

    async fn verify(&self, db: &Database, state: &BankState, _allow_in_doubt: bool) {
        assert_total(db, "the database").await;
        let backups = std::mem::take(&mut *state.backups.lock().unwrap());
        let completed = state.completed.lock().unwrap().clone();
        let mut reads = Vec::new();
        for (index, marks) in state.audits.lock().unwrap().drain(..).enumerate() {
            reads.push((format!("audit {index}"), marks));
        }
        for (index, read) in state.statements.lock().unwrap().drain(..).enumerate() {
            assert_eq!(
                read.total,
                START_BALANCE * BANK_ACCOUNTS as i64,
                "the total of statement {index}"
            );
            if read.executions > LOCKED_READS_AFTER {
                self.contended_statements.fetch_add(1, Ordering::SeqCst);
            }
            reads.push((format!("statement {index}"), read.marks));
        }
        for (index, backup) in backups.iter().enumerate() {
            let context = format!("backup {index}");
            let target: Arc<dyn Backend> = Arc::new(MemoryBackend::new());
            let restored = Self::open_db(&target, SimCaches::default())
                .await
                .unwrap_or_else(|error| panic!("{context}: open the target: {error}"));
            crate::restore(&restored, backup.dest.clone(), BACKUP_NAME)
                .await
                .unwrap_or_else(|error| panic!("{context}: restore: {error}"));
            assert_total(&restored, &context).await;
            let marks = assert_cut(&restored, backup, &completed, &context).await;
            reads.push((context, marks));
            restored.shutdown().await;
            self.verified_backups.fetch_add(1, Ordering::SeqCst);
        }
        assert_ordered(&reads);
        let backbone = state.backbone.get().expect("the run started");
        if has_participants(backbone).await {
            self.joined_runs.fetch_add(1, Ordering::SeqCst);
        }
    }

    /// Keeps the store for [`Self::verify`]. The bank has no observer.
    fn spawn_observer(
        &self,
        backbone: &Arc<dyn Backend>,
        state: &Arc<BankState>,
        _caches: SimCaches,
    ) -> Option<rt::JoinHandle<()>> {
        state.backbone.get_or_init(|| backbone.clone());
        None
    }
}
