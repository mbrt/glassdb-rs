//! The kind `ops`: one transaction of a list of operations over several
//! pools. The built-in kinds `read`, `read-modify-write`, `write`, `delete`,
//! `scan`, and `create-delete` are shorthands for a list of one operation on
//! the pool of the shape.

use std::error::Error;
use std::time::Duration;

use async_trait::async_trait;
use futures::future::{join_all, try_join_all};
use glassdb::{Collection, Error as GError, KeyPage, KeyScan, ReadTransaction, Transaction};
use serde::Deserialize;
use toml::Value;

use super::{
    Access, Input, Kind, View, WRITE_CPU_UNITS, check_view, consume, next_value, one,
    optional_duration, parse, read_stale, round_value,
};
use crate::runner::model::{AccessSpec, CollectionChoice, PoolSpec};
use crate::runner::rows;
use crate::runner::sources::SourceSpec;

/// Runs its operations in order, in one transaction.
pub(crate) struct Ops {
    ops: Vec<Operation>,
    accesses: Vec<AccessSpec>,
    /// Run a stale read-only transaction with this bound (ADR-097) and this
    /// view, in place of `Database::tx`.
    stale: Option<(Duration, View)>,
    /// Open each collection of the accesses by name in the transaction body,
    /// so that the transaction also reads the directory of the root
    /// collection.
    open_in_body: bool,
}

/// One operation. Its first access selects the keys of its pool. The
/// operations on rows have one more access for each pool of rows, which
/// selects no keys.
struct Operation {
    verb: Verb,
    /// The index of the first access of the operation.
    access: usize,
    /// The pools of rows of the operation, as indices of their accesses.
    rows: Vec<usize>,
    /// The keys that a scan gives from its selected key. None scans the whole
    /// collection.
    span: Option<usize>,
    /// Whether a scan also reads the value of each key that it gives.
    values: bool,
    /// The latest sequence numbers that a `read-latest` reads.
    seqs: u64,
    /// The size of each written value. The default is the value size of the
    /// pool.
    value_bytes: Option<usize>,
    /// Whether the CPU units of the transaction include the operation. An
    /// operation that is not charged adds work to the transaction, but not
    /// to its cost in model time.
    charged: bool,
}

#[derive(Deserialize, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
enum Verb {
    Read,
    ReadModifyWrite,
    /// Writes the keys without a read.
    Write,
    Delete,
    /// Writes the keys in the even rounds of the worker, and deletes them in
    /// the odd rounds.
    Toggle,
    /// Scans `span` keys from the selected key, or the whole collection.
    Scan,
    /// Takes the next sequence number of each selected counter key, and
    /// writes its rows in each pool of `into`.
    Append,
    /// Deletes the rows of the first sequence number of each selected counter
    /// key from the pool `queue`, then changes the rows of that sequence
    /// number in each pool of `update`.
    TakeFirst,
    /// Reads the rows of the latest `seqs` sequence numbers of each selected
    /// counter key in each pool of `from`.
    ReadLatest,
}

impl Verb {
    fn reads_only(self) -> bool {
        matches!(self, Verb::Read | Verb::Scan)
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "kebab-case")]
struct OpsTable {
    ops: Vec<OpTable>,
    #[serde(default, deserialize_with = "optional_duration")]
    staleness: Option<Duration>,
    #[serde(default)]
    view: Option<View>,
    #[serde(default)]
    open_in_body: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "kebab-case")]
struct OpTable {
    op: Verb,
    pool: String,
    #[serde(default = "one")]
    keys: usize,
    /// The default is `pool`: the operations of a transaction select their
    /// keys from all keys of their pools.
    #[serde(default)]
    source: Option<Value>,
    #[serde(default)]
    remote_pct: Option<u8>,
    #[serde(default)]
    collections: Option<usize>,
    #[serde(default)]
    value_bytes: Option<usize>,
    #[serde(default)]
    span: Option<usize>,
    #[serde(default)]
    values: bool,
    #[serde(default)]
    into: Vec<String>,
    #[serde(default)]
    queue: Option<String>,
    #[serde(default)]
    update: Vec<String>,
    #[serde(default)]
    from: Vec<String>,
    #[serde(default)]
    seqs: Option<u64>,
}

impl OpTable {
    /// Returns the pools of rows of the operation, and rejects the parameters
    /// that its verb does not have.
    fn rows(&mut self) -> Result<Vec<String>, String> {
        let given = [
            ("collections", self.collections.is_some()),
            ("value-bytes", self.value_bytes.is_some()),
            ("span", self.span.is_some()),
            ("values", self.values),
            ("into", !self.into.is_empty()),
            ("queue", self.queue.is_some()),
            ("update", !self.update.is_empty()),
            ("from", !self.from.is_empty()),
            ("seqs", self.seqs.is_some()),
        ];
        let allowed: &[&str] = match self.op {
            Verb::Read | Verb::Delete => &["collections"],
            Verb::ReadModifyWrite | Verb::Write | Verb::Toggle => &["collections", "value-bytes"],
            Verb::Scan => &["span", "values"],
            Verb::Append => &["into"],
            Verb::TakeFirst => &["queue", "update"],
            Verb::ReadLatest => &["from", "seqs"],
        };
        if let Some((name, _)) = given
            .iter()
            .find(|(name, given)| *given && !allowed.contains(name))
        {
            return Err(format!("the operation has no `{name}`"));
        }
        match self.op {
            Verb::Scan if self.keys != 1 => Err("a scan selects one key, its start".into()),
            Verb::Read
            | Verb::ReadModifyWrite
            | Verb::Write
            | Verb::Delete
            | Verb::Toggle
            | Verb::Scan => Ok(Vec::new()),
            Verb::Append if self.into.is_empty() => Err("an append needs `into`".into()),
            Verb::Append => Ok(std::mem::take(&mut self.into)),
            Verb::TakeFirst => {
                let queue = self.queue.take().ok_or("a take-first needs `queue`")?;
                Ok(std::iter::once(queue)
                    .chain(std::mem::take(&mut self.update))
                    .collect())
            }
            Verb::ReadLatest if self.from.is_empty() => Err("a read-latest needs `from`".into()),
            Verb::ReadLatest => Ok(std::mem::take(&mut self.from)),
        }
    }
}

/// The parameters of the shorthand kinds `read` and `scan`.
#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "kebab-case")]
struct ReadParams {
    /// Required for `read`. A scan selects one key.
    #[serde(default)]
    keys: Option<usize>,
    /// Only for `scan`.
    #[serde(default)]
    span: Option<usize>,
    #[serde(default, deserialize_with = "optional_duration")]
    staleness: Option<Duration>,
    #[serde(default)]
    view: Option<View>,
}

/// The parameters of the shorthand kinds that write.
#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "kebab-case")]
struct WriteParams {
    /// Required for `read-modify-write`. The other kinds write one key.
    #[serde(default)]
    keys: Option<usize>,
    #[serde(default)]
    value_bytes: Option<usize>,
    /// Only for `read-modify-write`.
    #[serde(default)]
    collections: Option<usize>,
    /// Only for `read-modify-write`.
    #[serde(default)]
    open_in_body: bool,
    /// Only for `create-delete`: scan the whole collection first, so that the
    /// transaction cannot commit direct and takes the membership lock of the
    /// leaf.
    #[serde(default)]
    locked: bool,
}

impl Operation {
    fn new(verb: Verb, access: usize) -> Self {
        Self {
            verb,
            access,
            rows: Vec::new(),
            span: None,
            values: false,
            seqs: 1,
            value_bytes: None,
            charged: true,
        }
    }
}

impl Ops {
    /// Returns the kind of a shape with the table `ops`.
    pub(crate) fn parse(params: &Value, name: &str) -> Result<Self, Box<dyn Error>> {
        let table: OpsTable = parse(params, name)?;
        if table.ops.is_empty() {
            return Err(format!("kind {name}: `ops` must not be empty").into());
        }
        check_view(name, table.staleness, table.view)?;
        let mut ops = Vec::with_capacity(table.ops.len());
        let mut accesses = Vec::with_capacity(table.ops.len());
        for (index, mut op) in table.ops.into_iter().enumerate() {
            let what = format!("kind {name}: op {index}");
            if op.keys == 0 {
                return Err(format!("{what}: an operation selects at least one key").into());
            }
            if table.staleness.is_some() && !op.op.reads_only() {
                return Err(format!("{what}: a stale transaction only reads and scans").into());
            }
            let pools = op.rows().map_err(|e| format!("{what}: {e}"))?;
            let collection = match op.remote_pct {
                Some(pct) if pct > 100 => {
                    return Err(format!("{what}: remote-pct must be a percentage").into());
                }
                Some(pct) => CollectionChoice::Remote(pct),
                None => CollectionChoice::Transaction,
            };
            let source = match &op.source {
                Some(source) => SourceSpec::from_value(Some(source)),
                None => Ok(SourceSpec::Pool),
            }
            .map_err(|e| format!("{what}: {e}"))?;
            let access = accesses.len();
            accesses.push(AccessSpec {
                pool: op.pool,
                source,
                keys: op.keys,
                collection,
                collections: op.collections.unwrap_or(1),
            });
            // The rows of a counter key are in the collection of the key.
            let rows = pools
                .into_iter()
                .map(|pool| {
                    accesses.push(AccessSpec {
                        pool,
                        source: SourceSpec::Pool,
                        keys: 0,
                        collection: CollectionChoice::Access(access),
                        collections: 1,
                    });
                    accesses.len() - 1
                })
                .collect();
            ops.push(Operation {
                verb: op.op,
                access,
                rows,
                span: op.span,
                values: op.values,
                seqs: op.seqs.unwrap_or(1),
                value_bytes: op.value_bytes,
                charged: true,
            });
        }
        Ok(Self {
            ops,
            accesses,
            stale: table
                .staleness
                .map(|s| (s, table.view.unwrap_or(View::Call))),
            open_in_body: table.open_in_body,
        })
    }

    /// Returns the kind of the shorthand kind `name` on `pool`, or none if
    /// `name` is not a shorthand kind.
    pub(crate) fn shorthand(
        name: &str,
        params: &Value,
        pool: String,
        source: SourceSpec,
    ) -> Result<Option<Self>, Box<dyn Error>> {
        let mut access = AccessSpec {
            pool,
            source,
            keys: 1,
            collection: CollectionChoice::Transaction,
            collections: 1,
        };
        let mut stale = None;
        let mut open_in_body = false;
        let ops = match name {
            "read" | "scan" => {
                let read: ReadParams = parse(params, name)?;
                check_view(name, read.staleness, read.view)?;
                stale = read.staleness.map(|s| (s, read.view.unwrap_or(View::Call)));
                if name == "read" {
                    access.keys = read
                        .keys
                        .ok_or(format!("kind {name}: missing field `keys`"))?;
                    if read.span.is_some() {
                        return Err(format!("kind {name}: unknown field `span`").into());
                    }
                    vec![Operation::new(Verb::Read, 0)]
                } else {
                    if read.keys.is_some() {
                        return Err(format!("kind {name}: unknown field `keys`").into());
                    }
                    vec![Operation {
                        span: read.span,
                        ..Operation::new(Verb::Scan, 0)
                    }]
                }
            }
            "read-modify-write" | "write" | "delete" | "create-delete" => {
                let write: WriteParams = parse(params, name)?;
                let only = |given: bool, field: &str, kind: &str| {
                    if given && name != kind {
                        Err(format!("kind {name}: unknown field `{field}`"))
                    } else {
                        Ok(())
                    }
                };
                only(write.keys.is_some(), "keys", "read-modify-write")?;
                only(
                    write.collections.is_some(),
                    "collections",
                    "read-modify-write",
                )?;
                only(write.open_in_body, "open-in-body", "read-modify-write")?;
                only(write.locked, "locked", "create-delete")?;
                if name == "delete" && write.value_bytes.is_some() {
                    return Err(format!("kind {name}: unknown field `value-bytes`").into());
                }
                if name == "read-modify-write" {
                    access.keys = write
                        .keys
                        .ok_or(format!("kind {name}: missing field `keys`"))?;
                }
                access.collections = write.collections.unwrap_or(1);
                open_in_body = write.open_in_body;
                let verb = match name {
                    "read-modify-write" => Verb::ReadModifyWrite,
                    "write" => Verb::Write,
                    "delete" => Verb::Delete,
                    _ => Verb::Toggle,
                };
                let op = Operation {
                    value_bytes: write.value_bytes,
                    ..Operation::new(verb, 0)
                };
                if write.locked {
                    // The scan uses the access of the toggle, so that the
                    // shape selects one key, as without the scan.
                    let scan = Operation {
                        charged: false,
                        ..Operation::new(Verb::Scan, 0)
                    };
                    vec![scan, op]
                } else {
                    vec![op]
                }
            }
            _ => return Ok(None),
        };
        Ok(Some(Self {
            ops,
            accesses: vec![access],
            stale,
            open_in_body,
        }))
    }

    /// Returns the pools of the transactions of the kind, with their sources.
    pub(crate) fn accesses(&self) -> Vec<AccessSpec> {
        self.accesses.clone()
    }
}

#[async_trait]
impl Kind for Ops {
    fn keys(&self) -> usize {
        self.accesses.iter().map(|access| access.keys).sum()
    }

    fn cpu_units(&self, pools: &[PoolSpec]) -> usize {
        self.ops
            .iter()
            .filter(|op| op.charged)
            .map(|op| {
                let access = &self.accesses[op.access];
                let keys = access.keys * access.collections;
                let rows: usize = op
                    .rows
                    .iter()
                    .map(|&index| usize::from(pools[index].rows))
                    .sum();
                match op.verb {
                    Verb::Read | Verb::Delete => keys,
                    Verb::ReadModifyWrite | Verb::Write | Verb::Toggle => WRITE_CPU_UNITS * keys,
                    Verb::Scan => {
                        let keys = op.span.or(pools[op.access].keys).unwrap_or(1);
                        if op.values { 2 * keys } else { keys }
                    }
                    Verb::Append | Verb::TakeFirst => WRITE_CPU_UNITS * keys * (1 + rows),
                    Verb::ReadLatest => keys * (1 + rows * op.seqs as usize),
                }
            })
            .sum()
    }

    fn repeats(&self) -> u64 {
        if self.ops.iter().any(|op| op.verb == Verb::Toggle) {
            2
        } else {
            1
        }
    }

    fn check(&self, pools: &[&PoolSpec]) -> Result<(), Box<dyn Error>> {
        for (index, op) in self.ops.iter().enumerate() {
            let counter = &self.accesses[op.access].pool;
            for &rows in &op.rows {
                if pools[rows].grows_from.as_ref() != Some(counter) {
                    return Err(format!(
                        "op {index}: pool {:?} must grow from {counter:?}",
                        self.accesses[rows].pool
                    )
                    .into());
                }
            }
        }
        Ok(())
    }

    async fn run(&self, input: &Input<'_>) -> Result<(), GError> {
        if let Some((staleness, view)) = self.stale {
            return read_stale(input, staleness, Some(view), |tx| async move {
                for op in &self.ops {
                    run_read(&Reader::Stale(&tx), input, op).await?;
                }
                Ok(())
            })
            .await;
        }
        let names: Vec<&[u8]> = if self.open_in_body {
            input
                .accesses
                .iter()
                .flat_map(|access| access.collections)
                .map(|collection| {
                    collection.name().ok_or_else(|| {
                        GError::InvalidInput("open-in-body needs named collections".into())
                    })
                })
                .collect::<Result<_, _>>()?
        } else {
            Vec::new()
        };
        let names = &names;
        input
            .db
            .tx(|tx| async move {
                let root = tx.root_collection();
                for name in names {
                    tx.open_collection(&root, name).await?;
                }
                for op in &self.ops {
                    run_op(&tx, input, op).await?;
                }
                Ok(())
            })
            .await
    }
}

/// The reads of a transaction or of a stale read-only transaction.
enum Reader<'a> {
    Tx(&'a Transaction),
    Stale(&'a ReadTransaction),
}

impl Reader<'_> {
    async fn read(&self, collection: &Collection, key: &[u8]) -> Result<Option<Vec<u8>>, GError> {
        match self {
            Reader::Tx(tx) => tx.read(collection, key).await,
            Reader::Stale(tx) => tx.read(collection, key).await,
        }
    }

    async fn scan_keys(
        &self,
        collection: &Collection,
        scan: KeyScan<'_>,
    ) -> Result<KeyPage, GError> {
        match self {
            Reader::Tx(tx) => tx.scan_keys(collection, scan).await,
            Reader::Stale(tx) => tx.scan_keys(collection, scan).await,
        }
    }
}

/// Returns each selected key of `access` in each of its collections.
fn members<'a>(access: &'a Access<'_>) -> Vec<(&'a Collection, &'a Vec<u8>)> {
    access
        .collections
        .iter()
        .flat_map(|collection| access.keys.iter().map(move |key| (collection, key)))
        .collect()
}

/// Runs an operation that only reads.
async fn run_read(reader: &Reader<'_>, input: &Input<'_>, op: &Operation) -> Result<(), GError> {
    let access = &input.accesses[op.access];
    match op.verb {
        Verb::Read => {
            let reads = members(access)
                .into_iter()
                .map(|(collection, key)| reader.read(collection, key));
            consume(join_all(reads).await)
        }
        Verb::Scan => {
            let collection = &access.collections[0];
            let scan = match op.span {
                Some(span) => KeyScan::range(&access.keys[0], &[0xff]).limit(span),
                None => KeyScan::all(),
            };
            let page = std::hint::black_box(reader.scan_keys(collection, scan).await?);
            if op.values {
                let reads = page.keys().iter().map(|key| reader.read(collection, key));
                consume(join_all(reads).await)?;
            }
            Ok(())
        }
        _ => unreachable!("a stale transaction only reads and scans"),
    }
}

async fn run_op(tx: &Transaction, input: &Input<'_>, op: &Operation) -> Result<(), GError> {
    let access = &input.accesses[op.access];
    let collection = &access.collections[0];
    let size = op.value_bytes.unwrap_or(access.pool.value_bytes);
    let rows: Vec<&Access<'_>> = op.rows.iter().map(|&i| &input.accesses[i]).collect();
    match op.verb {
        Verb::Read | Verb::Scan => run_read(&Reader::Tx(tx), input, op).await,
        Verb::ReadModifyWrite => {
            let members = members(access);
            let reads = members
                .iter()
                .map(|(collection, key)| tx.read(collection, key));
            let values = join_all(reads).await;
            for ((collection, key), value) in members.iter().zip(values) {
                tx.write(collection, key, &next_value(value?, size))?;
            }
            Ok(())
        }
        Verb::Write => {
            for (collection, key) in members(access) {
                tx.write(collection, key, &round_value(input.round, size))?;
            }
            Ok(())
        }
        Verb::Delete => {
            for (collection, key) in members(access) {
                tx.delete(collection, key)?;
            }
            Ok(())
        }
        Verb::Toggle => {
            let create = input.round.is_multiple_of(2);
            for (collection, key) in members(access) {
                if create {
                    tx.write(collection, key, &round_value(input.round, size))?;
                } else {
                    tx.delete(collection, key)?;
                }
            }
            Ok(())
        }
        Verb::Append => {
            let counters = access
                .keys
                .iter()
                .map(|key| read_counter(tx, collection, key));
            let counters = try_join_all(counters).await?;
            for (key, (value, seq)) in access.keys.iter().zip(counters) {
                tx.write(collection, key, &rows::with_counter(value, seq + 1))?;
                for target in &rows {
                    let value = round_value(input.round, target.pool.value_bytes);
                    for row in 0..target.pool.rows {
                        tx.write(
                            &target.collections[0],
                            &rows::row_key(key, seq, row),
                            &value,
                        )?;
                    }
                }
            }
            Ok(())
        }
        Verb::TakeFirst => {
            let (queue, updates) = rows.split_first().expect("a take-first has a queue");
            let takes = access
                .keys
                .iter()
                .map(|key| take_first(tx, queue, updates, key));
            try_join_all(takes).await.map(|_| ())
        }
        Verb::ReadLatest => {
            let reads = access
                .keys
                .iter()
                .map(|key| read_latest(tx, collection, &rows, key, op.seqs));
            try_join_all(reads).await.map(|_| ())
        }
    }
}

/// Reads the counter key `key`, and returns its value and its counter.
async fn read_counter(
    tx: &Transaction,
    collection: &Collection,
    key: &[u8],
) -> Result<(Vec<u8>, u64), GError> {
    let value = tx
        .read(collection, key)
        .await?
        .ok_or_else(|| GError::internal("a counter key is missing"))?;
    let seq = rows::counter(&value)?;
    Ok((value, seq))
}

/// Deletes the rows of the first sequence number of the counter key `key` in
/// `queue`, and changes the rows of that sequence number in `updates`. An
/// empty queue changes nothing.
async fn take_first(
    tx: &Transaction,
    queue: &Access<'_>,
    updates: &[&Access<'_>],
    key: &[u8],
) -> Result<(), GError> {
    let collection = &queue.collections[0];
    let prefix = rows::prefix(key);
    let page = tx
        .scan_keys(collection, KeyScan::prefix(&prefix).limit(1))
        .await?;
    let Some(first) = page.keys().first() else {
        return Ok(());
    };
    let seq = rows::seq(first, key)?;
    for row in 0..queue.pool.rows {
        tx.delete(collection, &rows::row_key(key, seq, row))?;
    }
    for update in updates {
        let collection = &update.collections[0];
        let keys: Vec<Vec<u8>> = (0..update.pool.rows)
            .map(|row| rows::row_key(key, seq, row))
            .collect();
        let values = join_all(keys.iter().map(|key| tx.read(collection, key))).await;
        for (key, value) in keys.iter().zip(values) {
            tx.write(
                collection,
                key,
                &next_value(value?, update.pool.value_bytes),
            )?;
        }
    }
    Ok(())
}

/// Reads the rows of the latest `seqs` sequence numbers of the counter key
/// `key` in each pool of `rows`.
async fn read_latest(
    tx: &Transaction,
    counters: &Collection,
    rows: &[&Access<'_>],
    key: &[u8],
    seqs: u64,
) -> Result<(), GError> {
    let (_, next) = read_counter(tx, counters, key).await?;
    let start = rows::row_key(key, next.saturating_sub(seqs), 0);
    let end = rows::row_key(key, next, 0);
    let scans = rows.iter().map(|access| async {
        let collection = &access.collections[0];
        let page = tx
            .scan_keys(collection, KeyScan::range(&start, &end))
            .await?;
        read_all(tx, collection, page.keys()).await
    });
    try_join_all(scans).await.map(|_| ())
}

/// Reads the value of each of `keys`.
async fn read_all(
    tx: &Transaction,
    collection: &Collection,
    keys: &[Vec<u8>],
) -> Result<(), GError> {
    consume(join_all(keys.iter().map(|key| tx.read(collection, key))).await)
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, OnceLock};

    use glassdb::memory::MemoryBackend;
    use glassdb::{Database, KeyPage};

    use super::*;

    fn pool(rows: u16) -> PoolSpec {
        PoolSpec {
            keys: None,
            seeded: true,
            value_bytes: 16,
            key_bytes: 0,
            grows_from: Some("counter".into()),
            seed_seqs: 0,
            rows,
        }
    }

    fn kind(op: &str) -> Ops {
        let table: toml::Table = toml::from_str(&format!("ops = [{op}]")).unwrap();
        Ops::parse(&Value::Table(table), "ops").unwrap()
    }

    /// Runs `kind` once on the counter key `key`, with the collection of each
    /// pool of `pools` in the order of the accesses of the kind.
    async fn run(
        db: &Database,
        kind: &Ops,
        key: &[u8],
        pools: &[(&Collection, &PoolSpec)],
    ) -> Result<(), GError> {
        let keys = [key.to_vec()];
        let collections: Vec<[Collection; 1]> = pools
            .iter()
            .map(|(collection, _)| [(*collection).clone()])
            .collect();
        let accesses: Vec<Access<'_>> = collections
            .iter()
            .zip(pools)
            .enumerate()
            .map(|(index, (collections, (_, pool)))| Access {
                collections,
                keys: if index == 0 { &keys } else { &[] },
                pool,
            })
            .collect();
        let view = OnceLock::new();
        let input = Input {
            db,
            accesses: &accesses,
            round: 0,
            view: &view,
        };
        kind.run(&input).await
    }

    async fn keys(collection: &Collection) -> Result<KeyPage, GError> {
        collection.scan_keys(KeyScan::all()).await
    }

    #[tokio::test(start_paused = true)]
    async fn appends_take_the_next_sequence_numbers_and_take_first_removes_the_oldest()
    -> Result<(), GError> {
        let db = Database::open("ops", Arc::new(MemoryBackend::new())).await?;
        let root = db.root_collection();
        let counters = root.create_collection("counter").await?;
        let orders = root.create_collection("order").await?;
        let queue = root.create_collection("queue").await?;
        let counter = PoolSpec {
            grows_from: None,
            keys: Some(1),
            ..pool(1)
        };
        let (order, queued) = (pool(3), pool(1));
        let key = b"0".as_slice();
        counters
            .write(key, &rows::with_counter(vec![0; counter.value_bytes], 5))
            .await?;

        let append = kind(r#"{ op = "append", pool = "counter", into = ["order", "queue"] }"#);
        let targets = [(&counters, &counter), (&orders, &order), (&queue, &queued)];
        for _ in 0..2 {
            run(&db, &append, key, &targets).await?;
        }
        let next = rows::counter(&counters.read(key).await?.unwrap())?;
        assert_eq!(next, 7);
        let appended: Vec<Vec<u8>> = (5..7)
            .flat_map(|seq| (0..order.rows).map(move |row| rows::row_key(key, seq, row)))
            .collect();
        assert_eq!(keys(&orders).await?.keys(), appended.as_slice());

        let take =
            kind(r#"{ op = "take-first", pool = "counter", queue = "queue", update = ["order"] }"#);
        let taken = [(&counters, &counter), (&queue, &queued), (&orders, &order)];
        run(&db, &take, key, &taken).await?;
        assert_eq!(keys(&queue).await?.keys(), [rows::row_key(key, 6, 0)]);
        // The take changed the rows of the taken sequence number only.
        let first = orders.read(&rows::row_key(key, 5, 0)).await?.unwrap();
        let second = orders.read(&rows::row_key(key, 6, 0)).await?.unwrap();
        assert_ne!(first, second);
        Ok(())
    }

    #[test]
    fn an_operation_rejects_the_parameters_of_other_verbs() {
        let table: toml::Table =
            toml::from_str(r#"ops = [{ op = "read", pool = "a", into = ["b"] }]"#).unwrap();
        assert!(Ops::parse(&Value::Table(table), "ops").is_err());
        let table: toml::Table =
            toml::from_str(r#"ops = [{ op = "append", pool = "a" }]"#).unwrap();
        assert!(Ops::parse(&Value::Table(table), "ops").is_err());
    }

    /// Runs `kind` once in round `round`, with the key `key` in `collections`
    /// for its one access.
    async fn run_on(
        db: &Database,
        kind: &Ops,
        key: &[u8],
        collections: &[Collection],
        round: u64,
    ) -> Result<(), GError> {
        let keys = [key.to_vec()];
        let pool = PoolSpec {
            grows_from: None,
            keys: Some(1),
            ..pool(1)
        };
        let accesses = [Access {
            collections,
            keys: &keys,
            pool: &pool,
        }];
        let view = OnceLock::new();
        let input = Input {
            db,
            accesses: &accesses,
            round,
            view: &view,
        };
        kind.run(&input).await
    }

    #[tokio::test(start_paused = true)]
    async fn a_toggle_creates_its_key_in_even_rounds_and_deletes_it_in_odd_rounds()
    -> Result<(), GError> {
        let db = Database::open("ops", Arc::new(MemoryBackend::new())).await?;
        let collection = db.root_collection().create_collection("pool").await?;
        let toggle = kind(r#"{ op = "toggle", pool = "pool" }"#);
        let key = b"0".as_slice();

        run_on(&db, &toggle, key, std::slice::from_ref(&collection), 0).await?;
        assert!(collection.read(key).await?.is_some());
        run_on(&db, &toggle, key, std::slice::from_ref(&collection), 1).await?;
        assert_eq!(collection.read(key).await?, None);
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn an_operation_on_several_collections_writes_its_keys_in_each() -> Result<(), GError> {
        let db = Database::open("ops", Arc::new(MemoryBackend::new())).await?;
        let root = db.root_collection();
        let collections = [
            root.create_collection("pool-0").await?,
            root.create_collection("pool-1").await?,
        ];
        let write = kind(r#"{ op = "write", pool = "pool", collections = 2 }"#);
        let key = b"0".as_slice();

        run_on(&db, &write, key, &collections, 0).await?;

        for collection in &collections {
            assert!(collection.read(key).await?.is_some());
        }
        Ok(())
    }

    #[test]
    fn a_locked_create_delete_costs_one_write() {
        let mut params = toml::Table::new();
        params.insert("locked".into(), Value::Boolean(true));
        let kind = Ops::shorthand(
            "create-delete",
            &Value::Table(params),
            "a".into(),
            SourceSpec::Pool,
        )
        .unwrap()
        .unwrap();
        let pool = PoolSpec {
            grows_from: None,
            keys: Some(24),
            ..pool(1)
        };
        assert_eq!(kind.cpu_units(&[pool]), WRITE_CPU_UNITS);
    }

    #[test]
    fn a_stale_shape_only_reads_and_scans() {
        let parse = |text: &str| {
            let table: toml::Table = toml::from_str(text).unwrap();
            Ops::parse(&Value::Table(table), "ops")
        };
        let reads = r#"{ op = "read", pool = "a" }, { op = "scan", pool = "a" }"#;
        assert!(parse(&format!("staleness = \"1s\"\nops = [{reads}]")).is_ok());
        let write = r#"{ op = "write", pool = "a" }"#;
        assert!(parse(&format!("staleness = \"1s\"\nops = [{write}]")).is_err());
    }

    #[test]
    fn a_kind_rejects_the_parameters_of_other_kinds() {
        let shorthand = |name: &str, extra: Option<(&str, Value)>| {
            let mut params = toml::Table::new();
            if matches!(name, "read" | "read-modify-write") {
                params.insert("keys".into(), Value::Integer(1));
            }
            if let Some((field, value)) = extra {
                params.insert(field.into(), value);
            }
            Ops::shorthand(name, &Value::Table(params), "a".into(), SourceSpec::Pool)
        };
        let kinds = [
            "read",
            "read-modify-write",
            "write",
            "delete",
            "scan",
            "create-delete",
        ];
        for name in kinds {
            assert!(matches!(shorthand(name, None), Ok(Some(_))), "{name}");
        }
        for (name, field, value) in [
            ("write", "keys", Value::Integer(2)),
            ("scan", "keys", Value::Integer(2)),
            ("read", "span", Value::Integer(4)),
            ("delete", "value-bytes", Value::Integer(4)),
            ("write", "collections", Value::Integer(2)),
            ("write", "open-in-body", Value::Boolean(true)),
            ("read-modify-write", "locked", Value::Boolean(true)),
        ] {
            assert!(
                shorthand(name, Some((field, value))).is_err(),
                "{name} with {field}"
            );
        }
    }
}
