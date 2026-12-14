//! The kind `steps`: one transaction over several pools.

use std::error::Error;

use async_trait::async_trait;
use futures::future::{join_all, try_join_all};
use glassdb::{Collection, Error as GError, KeyScan, Transaction};
use serde::Deserialize;
use toml::Value;

use super::{Access, Kind, Op, WRITE_CPU_UNITS, consume, next_value, parse, round_value};
use crate::runner::model::{AccessSpec, CollectionChoice, PoolSpec};
use crate::runner::rows;
use crate::runner::sources::SourceSpec;

/// Runs its steps in order, in one transaction.
pub(super) struct Steps {
    steps: Vec<Step>,
    accesses: Vec<AccessSpec>,
}

/// One step. Its first access selects the keys of its pool. The steps on
/// rows have one more access for each pool of rows, which selects no keys.
struct Step {
    op: StepOp,
    /// The index of the first access of the step.
    access: usize,
    /// The pools of rows of the step, as indices of their accesses.
    rows: Vec<usize>,
    /// The keys that a scan gives from its selected key. None scans to the end
    /// of the collection.
    span: Option<usize>,
    /// Whether a scan also reads the value of each key that it gives.
    values: bool,
    /// The latest sequence numbers that a `read-latest` reads.
    seqs: u64,
}

#[derive(Deserialize, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
enum StepOp {
    Read,
    ReadModifyWrite,
    /// Writes the keys without a read.
    Write,
    /// Scans from the selected key.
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

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct StepsTable {
    steps: Vec<StepTable>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "kebab-case")]
struct StepTable {
    op: StepOp,
    pool: String,
    #[serde(default = "super::one")]
    keys: usize,
    /// The default is `pool`: the steps of a transaction select their keys
    /// from all keys of their pools.
    #[serde(default)]
    source: Option<Value>,
    #[serde(default)]
    remote_pct: Option<u8>,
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

impl StepTable {
    /// Returns the pools of rows of the step, and rejects the parameters that
    /// its operation does not have.
    fn rows(&mut self) -> Result<Vec<String>, String> {
        let given = [
            ("span", self.span.is_some()),
            ("values", self.values),
            ("into", !self.into.is_empty()),
            ("queue", self.queue.is_some()),
            ("update", !self.update.is_empty()),
            ("from", !self.from.is_empty()),
            ("seqs", self.seqs.is_some()),
        ];
        let allowed: &[&str] = match self.op {
            StepOp::Read | StepOp::ReadModifyWrite | StepOp::Write => &[],
            StepOp::Scan => &["span", "values"],
            StepOp::Append => &["into"],
            StepOp::TakeFirst => &["queue", "update"],
            StepOp::ReadLatest => &["from", "seqs"],
        };
        if let Some((name, _)) = given
            .iter()
            .find(|(name, given)| *given && !allowed.contains(name))
        {
            return Err(format!("the operation of the step has no `{name}`"));
        }
        match self.op {
            StepOp::Read | StepOp::ReadModifyWrite | StepOp::Write => Ok(Vec::new()),
            StepOp::Scan if self.keys != 1 => Err("a scan selects one key, its start".into()),
            StepOp::Scan => Ok(Vec::new()),
            StepOp::Append if self.into.is_empty() => Err("an append needs `into`".into()),
            StepOp::Append => Ok(std::mem::take(&mut self.into)),
            StepOp::TakeFirst => {
                let queue = self.queue.take().ok_or("a take-first needs `queue`")?;
                Ok(std::iter::once(queue)
                    .chain(std::mem::take(&mut self.update))
                    .collect())
            }
            StepOp::ReadLatest if self.from.is_empty() => Err("a read-latest needs `from`".into()),
            StepOp::ReadLatest => Ok(std::mem::take(&mut self.from)),
        }
    }
}

impl Steps {
    pub(super) fn parse(params: &Value, name: &str) -> Result<Self, Box<dyn Error>> {
        let table: StepsTable = parse(params, name)?;
        if table.steps.is_empty() {
            return Err(format!("kind {name}: `steps` must not be empty").into());
        }
        let mut steps = Vec::with_capacity(table.steps.len());
        let mut accesses = Vec::with_capacity(table.steps.len());
        for (index, mut step) in table.steps.into_iter().enumerate() {
            let what = format!("kind {name}: step {index}");
            let pools = step.rows().map_err(|e| format!("{what}: {e}"))?;
            let collection = match step.remote_pct {
                Some(pct) if pct > 100 => {
                    return Err(format!("{what}: remote-pct must be a percentage").into());
                }
                Some(pct) => CollectionChoice::Remote(pct),
                None => CollectionChoice::Transaction,
            };
            let source = match &step.source {
                Some(source) => SourceSpec::from_value(Some(source)),
                None => Ok(SourceSpec::Pool),
            }
            .map_err(|e| format!("{what}: {e}"))?;
            let access = accesses.len();
            accesses.push(AccessSpec {
                pool: step.pool,
                source,
                keys: step.keys,
                collection,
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
                    });
                    accesses.len() - 1
                })
                .collect();
            steps.push(Step {
                op: step.op,
                access,
                rows,
                span: step.span,
                values: step.values,
                seqs: step.seqs.unwrap_or(1),
            });
        }
        Ok(Self { steps, accesses })
    }
}

#[async_trait]
impl Kind for Steps {
    fn keys(&self) -> usize {
        self.accesses.iter().map(|access| access.keys).sum()
    }

    fn cpu_units(&self, pools: &[PoolSpec]) -> usize {
        self.steps
            .iter()
            .map(|step| {
                let keys = self.accesses[step.access].keys;
                let rows: usize = step
                    .rows
                    .iter()
                    .map(|&index| usize::from(pools[index].rows))
                    .sum();
                match step.op {
                    StepOp::Read => keys,
                    StepOp::ReadModifyWrite | StepOp::Write => WRITE_CPU_UNITS * keys,
                    StepOp::Scan => {
                        let keys = step.span.or(pools[step.access].keys).unwrap_or(1);
                        if step.values { 2 * keys } else { keys }
                    }
                    StepOp::Append | StepOp::TakeFirst => WRITE_CPU_UNITS * keys * (1 + rows),
                    StepOp::ReadLatest => keys * (1 + rows * step.seqs as usize),
                }
            })
            .sum()
    }

    fn accesses(&self) -> Option<Vec<AccessSpec>> {
        Some(self.accesses.clone())
    }

    fn check(&self, pools: &[&PoolSpec]) -> Result<(), Box<dyn Error>> {
        for (index, step) in self.steps.iter().enumerate() {
            let counter = &self.accesses[step.access].pool;
            for &rows in &step.rows {
                if pools[rows].grows_from.as_ref() != Some(counter) {
                    return Err(format!(
                        "step {index}: pool {:?} must grow from {counter:?}",
                        self.accesses[rows].pool
                    )
                    .into());
                }
            }
        }
        Ok(())
    }

    async fn run(&self, op: &Op<'_>) -> Result<(), GError> {
        op.db
            .tx(|tx| async move {
                for step in &self.steps {
                    run_step(&tx, op, step).await?;
                }
                Ok(())
            })
            .await
    }
}

async fn run_step(tx: &Transaction, op: &Op<'_>, step: &Step) -> Result<(), GError> {
    let access = &op.accesses[step.access];
    let collection = &access.collections[0];
    let size = access.pool.value_bytes;
    let rows: Vec<&Access<'_>> = step.rows.iter().map(|&i| &op.accesses[i]).collect();
    match step.op {
        StepOp::Read => {
            let reads = access.keys.iter().map(|key| tx.read(collection, key));
            consume(join_all(reads).await)
        }
        StepOp::ReadModifyWrite => {
            let reads = access.keys.iter().map(|key| tx.read(collection, key));
            let values = join_all(reads).await;
            for (key, value) in access.keys.iter().zip(values) {
                tx.write(collection, key, &next_value(value?, size))?;
            }
            Ok(())
        }
        StepOp::Write => {
            for key in access.keys {
                tx.write(collection, key, &round_value(op.round, size))?;
            }
            Ok(())
        }
        StepOp::Scan => {
            let scan = KeyScan::range(&access.keys[0], &[0xff]);
            let scan = match step.span {
                Some(span) => scan.limit(span),
                None => scan,
            };
            let page = tx.scan_keys(collection, scan).await?;
            if step.values {
                read_all(tx, collection, page.keys()).await?;
            }
            Ok(())
        }
        StepOp::Append => {
            let counters = access
                .keys
                .iter()
                .map(|key| read_counter(tx, collection, key));
            let counters = try_join_all(counters).await?;
            for (key, (value, seq)) in access.keys.iter().zip(counters) {
                tx.write(collection, key, &rows::with_counter(value, seq + 1))?;
                for target in &rows {
                    let value = round_value(op.round, target.pool.value_bytes);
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
        StepOp::TakeFirst => {
            let (queue, updates) = rows.split_first().expect("a take-first has a queue");
            let takes = access
                .keys
                .iter()
                .map(|key| take_first(tx, queue, updates, key));
            try_join_all(takes).await.map(|_| ())
        }
        StepOp::ReadLatest => {
            let reads = access
                .keys
                .iter()
                .map(|key| read_latest(tx, collection, &rows, key, step.seqs));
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

    fn kind(step: &str) -> Steps {
        let table: toml::Table = toml::from_str(&format!("steps = [{step}]")).unwrap();
        Steps::parse(&Value::Table(table), "steps").unwrap()
    }

    /// Runs `kind` once on the counter key `key`, with the collection of each
    /// pool of `pools` in the order of the accesses of the kind.
    async fn run(
        db: &Database,
        kind: &Steps,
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
        let op = Op {
            db,
            accesses: &accesses,
            round: 0,
            view: &view,
        };
        kind.run(&op).await
    }

    async fn keys(collection: &Collection) -> Result<KeyPage, GError> {
        collection.scan_keys(KeyScan::all()).await
    }

    #[tokio::test(start_paused = true)]
    async fn appends_take_the_next_sequence_numbers_and_take_first_removes_the_oldest()
    -> Result<(), GError> {
        let db = Database::open("steps", Arc::new(MemoryBackend::new())).await?;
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

        let latest = kind(r#"{ op = "read-latest", pool = "counter", from = ["order"] }"#);
        run(&db, &latest, key, &targets[..2]).await?;
        Ok(())
    }

    #[test]
    fn a_step_rejects_the_parameters_of_other_operations() {
        let table: toml::Table =
            toml::from_str(r#"steps = [{ op = "read", pool = "a", into = ["b"] }]"#).unwrap();
        assert!(Steps::parse(&Value::Table(table), "steps").is_err());
        let table: toml::Table =
            toml::from_str(r#"steps = [{ op = "append", pool = "a" }]"#).unwrap();
        assert!(Steps::parse(&Value::Table(table), "steps").is_err());
    }
}
