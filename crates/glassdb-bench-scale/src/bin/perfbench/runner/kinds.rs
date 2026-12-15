//! Kinds: what one transaction of a shape does.

use std::error::Error;
use std::sync::{Arc, OnceLock};

use async_trait::async_trait;
use glassdb::{Collection, Database, Error as GError, StaleDatabaseView};
use serde::Deserialize;
use serde::de::DeserializeOwned;
use toml::Value;
use toml::value::Table;

use super::model::{AccessSpec, CollectionChoice, PoolSpec};
use super::sources::SourceSpec;

mod ops;

use ops::Ops;

/// The units of CPU work of each key that a transaction writes, its read
/// included. They keep a written key at 80 µs, the first-order value of its
/// CPU time.
const WRITE_CPU_UNITS: usize = 20;

/// The inputs of one transaction.
pub(crate) struct Input<'a> {
    pub(crate) db: &'a Database,
    /// One access for each access of the shape, in its order.
    pub(crate) accesses: &'a [Access<'a>],
    /// The transactions of the worker before this one in the cell.
    pub(crate) round: u64,
    /// The stale view of the worker on `db`, which a kind creates in its
    /// first transaction and uses in each later one on the same instance.
    pub(crate) view: &'a OnceLock<StaleDatabaseView>,
}

/// The selected collections and keys of one pool of a transaction.
pub(crate) struct Access<'a> {
    /// The collections of the pool, from the selected one on.
    pub(crate) collections: &'a [Collection],
    pub(crate) keys: &'a [Vec<u8>],
    pub(crate) pool: &'a PoolSpec,
}

impl<'a> Input<'a> {
    /// Returns the first access, the only one of a kind on one pool.
    pub(crate) fn first(&self) -> &Access<'a> {
        &self.accesses[0]
    }
}

/// What one transaction of a shape does, with the parameters of the kind.
#[async_trait]
pub(crate) trait Kind: Send + Sync {
    /// The keys of one transaction.
    fn keys(&self) -> usize;

    /// The units of CPU work of one transaction on `pools`, the pools of
    /// the accesses of its shape, which virtual time charges in model time
    /// (`TransactionCpu`). The default is one for each key, as a read of a key
    /// costs. A first-order approximation is enough.
    fn cpu_units(&self, _pools: &[PoolSpec]) -> usize {
        self.keys()
    }

    /// The consecutive transactions of a worker that use the same keys.
    fn repeats(&self) -> u64 {
        1
    }

    /// Checks the kind against `pools`, the pools of its accesses.
    fn check(&self, _pools: &[&PoolSpec]) -> Result<(), Box<dyn Error>> {
        Ok(())
    }

    /// Whether each transaction runs on a new database instance. The runner
    /// opens the instance before the transaction and shuts it down after, and
    /// neither is in the time of the transaction.
    fn fresh_instance(&self) -> bool {
        false
    }

    /// Runs one transaction.
    async fn run(&self, input: &Input<'_>) -> Result<(), GError>;
}

/// A kind, and the accesses of the transactions of its shape.
pub(crate) type Built = (Arc<dyn Kind>, Vec<AccessSpec>);

/// Returns the kind `name` with the parameters in `params` on `pool`, and the
/// accesses of its transactions: the kind `ops` gives its own, and the other
/// kinds have one access on `pool` with `source`.
pub(crate) fn build(
    name: &str,
    params: Table,
    pool: String,
    source: SourceSpec,
) -> Result<Built, Box<dyn Error>> {
    let params = Value::Table(params);
    if let Some(ops) = Ops::shorthand(name, &params, pool.clone(), source.clone())? {
        let accesses = ops.accesses();
        return Ok((Arc::new(ops), accesses));
    }
    let Some(kind) = crate::scenarios::kind(name, &params)? else {
        return Err(format!("unknown kind {name:?}").into());
    };
    let access = AccessSpec {
        pool,
        source,
        keys: kind.keys(),
        collection: CollectionChoice::Transaction,
        collections: 1,
    };
    Ok((kind, vec![access]))
}

/// Returns the kind of a shape with the table `ops` and the other parameters
/// in `params`, and the accesses of its transactions.
pub(crate) fn build_ops(name: &str, params: Table) -> Result<Built, Box<dyn Error>> {
    let ops = Ops::parse(&Value::Table(params), name)?;
    let accesses = ops.accesses();
    Ok((Arc::new(ops), accesses))
}

/// Parses the parameters of a kind, and rejects unknown ones.
pub(crate) fn parse<T: DeserializeOwned>(params: &Value, name: &str) -> Result<T, Box<dyn Error>> {
    params
        .clone()
        .try_into()
        .map_err(|e| format!("kind {name}: {e}").into())
}

/// The stale view of a stale read-only transaction.
#[derive(Deserialize, Clone, Copy)]
#[serde(rename_all = "kebab-case")]
enum View {
    /// A new view for each transaction.
    Call,
    /// One view for all transactions of a worker.
    Worker,
}

/// Rejects a view without a staleness bound.
fn check_view(
    name: &str,
    staleness: Option<std::time::Duration>,
    view: Option<View>,
) -> Result<(), Box<dyn Error>> {
    if view.is_some() && staleness.is_none() {
        return Err(format!("kind {name}: view needs staleness").into());
    }
    Ok(())
}

/// Runs `body` as a stale read-only transaction with the bound `staleness`,
/// through the view that `view` selects.
async fn read_stale<F, Fut>(
    input: &Input<'_>,
    staleness: std::time::Duration,
    view: Option<View>,
    body: F,
) -> Result<(), GError>
where
    F: FnMut(glassdb::ReadTransaction) -> Fut + Send,
    Fut: std::future::Future<Output = Result<(), GError>> + Send,
{
    match view.unwrap_or(View::Call) {
        View::Call => input.db.stale(staleness).read_tx(body).await,
        View::Worker => {
            let view = input.view.get_or_init(|| input.db.stale(staleness));
            view.read_tx(body).await
        }
    }
}

/// Keeps the values of a read from being optimized away.
fn consume(values: Vec<Result<Option<Vec<u8>>, GError>>) -> Result<(), GError> {
    for value in values {
        std::hint::black_box(value?);
    }
    Ok(())
}

fn optional_duration<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<std::time::Duration>, D::Error> {
    super::config::duration(deserializer).map(Some)
}

/// Returns the value that a read-modify-write stores: the read value with its
/// first byte changed, or a new value when the key has none of `size` bytes.
fn next_value(read: Option<Vec<u8>>, size: usize) -> Vec<u8> {
    match read {
        Some(mut value) if value.len() == size && size > 0 => {
            value[0] = value[0].wrapping_add(1);
            value
        }
        _ => vec![0x5a; size],
    }
}

/// Returns a value of `size` bytes that starts with the round number.
fn round_value(round: u64, size: usize) -> Vec<u8> {
    let mut value = vec![0x5a; size];
    let bytes = round.to_le_bytes();
    let n = bytes.len().min(size);
    value[..n].copy_from_slice(&bytes[..n]);
    value
}

fn one() -> usize {
    1
}

#[cfg(test)]
mod tests {
    use super::*;

    fn build(name: &str, params: Table) -> Result<Arc<dyn Kind>, Box<dyn Error>> {
        super::build(name, params, "pool".into(), SourceSpec::Pool).map(|(kind, _)| kind)
    }

    #[test]
    fn unknown_parameters_of_a_kind_are_rejected() {
        let mut params = Table::new();
        params.insert("keys".into(), Value::Integer(1));
        params.insert("span".into(), Value::Integer(4));
        let error = build("read-modify-write", params)
            .err()
            .unwrap()
            .to_string();
        assert!(error.contains("span"), "{error}");
        assert!(build("teleport", Table::new()).is_err());
    }

    #[test]
    fn a_view_of_a_read_needs_staleness() {
        let mut params = Table::new();
        params.insert("keys".into(), Value::Integer(1));
        for view in ["call", "worker"] {
            params.insert("view".into(), Value::String(view.into()));
            let error = build("read", params.clone()).err().unwrap().to_string();
            assert!(error.contains("view needs staleness"), "{view}: {error}");
        }
        params.insert("staleness".into(), Value::String("5s".into()));
        assert!(build("read", params).is_ok());
    }

    #[test]
    fn a_read_modify_write_changes_the_value_and_keeps_its_size() {
        for (read, size) in [
            (Some(vec![1, 2]), 2),
            (Some(vec![0x5a; 3]), 3),
            (Some(vec![1]), 3),
            (None, 2),
        ] {
            let next = next_value(read.clone(), size);
            assert_eq!(next.len(), size, "{read:?}");
            assert_ne!(Some(next), read);
        }
    }
}
