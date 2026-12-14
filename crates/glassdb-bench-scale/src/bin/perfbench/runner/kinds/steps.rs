//! The kind `steps`: one transaction over several pools.

use std::error::Error;

use async_trait::async_trait;
use futures::future::join_all;
use glassdb::{Error as GError, KeyScan};
use serde::Deserialize;
use toml::Value;

use super::{Kind, Op, WRITE_CPU_UNITS, consume, next_value, parse, round_value};
use crate::runner::model::{AccessSpec, PoolSpec};
use crate::runner::sources::SourceSpec;

/// Runs its steps in order, in one transaction. Each step uses one pool.
pub(super) struct Steps {
    steps: Vec<Step>,
    accesses: Vec<AccessSpec>,
}

/// One step, which uses the access at its own index.
struct Step {
    op: StepOp,
    /// The keys that a scan step gives, from its selected key. None scans to
    /// the end of the collection.
    span: Option<usize>,
    /// Whether a scan step also reads the value of each key that it gives.
    values: bool,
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
    #[serde(default = "one")]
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
}

impl Steps {
    pub(super) fn parse(params: &Value, name: &str) -> Result<Self, Box<dyn Error>> {
        let table: StepsTable = parse(params, name)?;
        if table.steps.is_empty() {
            return Err(format!("kind {name}: `steps` must not be empty").into());
        }
        let mut steps = Vec::with_capacity(table.steps.len());
        let mut accesses = Vec::with_capacity(table.steps.len());
        for (index, step) in table.steps.into_iter().enumerate() {
            let what = format!("kind {name}: step {index}");
            if step.remote_pct.is_some_and(|pct| pct > 100) {
                return Err(format!("{what}: remote-pct must be a percentage").into());
            }
            let scan = step.op == StepOp::Scan;
            if !scan && (step.span.is_some() || step.values) {
                return Err(format!("{what}: only a scan has `span` and `values`").into());
            }
            if scan && step.keys != 1 {
                return Err(format!("{what}: a scan selects one key, its start").into());
            }
            let source = match &step.source {
                Some(source) => SourceSpec::from_value(Some(source)),
                None => Ok(SourceSpec::Pool),
            }
            .map_err(|e| format!("{what}: {e}"))?;
            accesses.push(AccessSpec {
                pool: step.pool,
                source,
                keys: step.keys,
                remote_pct: step.remote_pct,
            });
            steps.push(Step {
                op: step.op,
                span: step.span,
                values: step.values,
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
            .zip(&self.accesses)
            .zip(pools)
            .map(|((step, access), pool)| match step.op {
                StepOp::Read => access.keys,
                StepOp::ReadModifyWrite | StepOp::Write => WRITE_CPU_UNITS * access.keys,
                StepOp::Scan => {
                    let keys = step.span.or(pool.keys).unwrap_or(1);
                    if step.values { 2 * keys } else { keys }
                }
            })
            .sum()
    }

    fn accesses(&self) -> Option<Vec<AccessSpec>> {
        Some(self.accesses.clone())
    }

    async fn run(&self, op: &Op<'_>) -> Result<(), GError> {
        op.db
            .tx(|tx| async move {
                for (step, access) in self.steps.iter().zip(op.accesses) {
                    let collection = &access.collections[0];
                    let size = access.pool.value_bytes;
                    match step.op {
                        StepOp::Read => {
                            let reads = access.keys.iter().map(|key| tx.read(collection, key));
                            consume(join_all(reads).await)?;
                        }
                        StepOp::ReadModifyWrite => {
                            let reads = access.keys.iter().map(|key| tx.read(collection, key));
                            let values = join_all(reads).await;
                            for (key, value) in access.keys.iter().zip(values) {
                                tx.write(collection, key, &next_value(value?, size))?;
                            }
                        }
                        StepOp::Write => {
                            for key in access.keys {
                                tx.write(collection, key, &round_value(op.round, size))?;
                            }
                        }
                        StepOp::Scan => {
                            let scan = KeyScan::range(&access.keys[0], &[0xff]);
                            let scan = match step.span {
                                Some(span) => scan.limit(span),
                                None => scan,
                            };
                            let page = tx.scan_keys(collection, scan).await?;
                            if step.values {
                                let reads = page.keys().iter().map(|key| tx.read(collection, key));
                                consume(join_all(reads).await)?;
                            }
                        }
                    }
                }
                Ok(())
            })
            .await
    }
}

fn one() -> usize {
    1
}
