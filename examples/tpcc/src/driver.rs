//! The terminals that run the mix of the transactions.

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use glassdb::{Database, Error};

use crate::input::{Kind, Terminal};
use crate::schema::Tables;
use crate::txn::{self, NewOrderOutcome};

/// What the transactions of one kind did.
#[derive(Debug, Default, Clone)]
pub struct KindTally {
    /// The transactions that completed, rollbacks included.
    pub completed: u64,
    /// The New-Orders that rolled back because of an unused item.
    pub rolled_back: u64,
    /// The transactions that returned an error, by the error.
    pub errors: BTreeMap<String, u64>,
    /// The latency of each completed transaction.
    pub latencies: Vec<Duration>,
}

/// What the transactions of one or more terminals did.
#[derive(Debug, Default, Clone)]
pub struct Tally {
    pub kinds: BTreeMap<Kind, KindTally>,
}

impl Tally {
    /// Adds the transactions of `other`.
    pub fn merge(&mut self, other: Tally) {
        for (kind, theirs) in other.kinds {
            let ours = self.kinds.entry(kind).or_default();
            ours.completed += theirs.completed;
            ours.rolled_back += theirs.rolled_back;
            for (error, count) in theirs.errors {
                *ours.errors.entry(error).or_default() += count;
            }
            ours.latencies.extend(theirs.latencies);
        }
    }

    /// Returns the transactions that returned an error.
    pub fn errors(&self) -> u64 {
        self.kinds
            .values()
            .flat_map(|kind| kind.errors.values())
            .sum()
    }
}

/// Runs transactions from `terminal` until `more` returns false, and returns
/// what they did. An error ends only its own transaction.
pub async fn run(
    db: &Database,
    tables: &Tables,
    mut terminal: Terminal,
    mut more: impl FnMut() -> bool,
) -> Tally {
    let mut tally = Tally::default();
    while more() {
        let kind = terminal.next_kind();
        let start = Instant::now();
        let result = once(db, tables, &mut terminal, kind).await;
        let entry = tally.kinds.entry(kind).or_default();
        match result {
            Ok(rolled_back) => {
                entry.completed += 1;
                entry.rolled_back += u64::from(rolled_back);
                entry.latencies.push(start.elapsed());
            }
            Err(error) => *entry.errors.entry(error_name(&error)).or_default() += 1,
        }
    }
    tally
}

/// Runs one transaction of `kind`, and returns whether it rolled back.
async fn once(
    db: &Database,
    tables: &Tables,
    terminal: &mut Terminal,
    kind: Kind,
) -> Result<bool, Error> {
    match kind {
        Kind::NewOrder => {
            let outcome = txn::new_order(db, tables, &terminal.new_order()).await?;
            Ok(outcome == NewOrderOutcome::RolledBack)
        }
        Kind::Payment => txn::payment(db, tables, &terminal.payment())
            .await
            .map(|()| false),
        Kind::OrderStatus => txn::order_status(db, tables, &terminal.order_status())
            .await
            .map(|_| false),
        Kind::Delivery => txn::delivery(db, tables, &terminal.delivery())
            .await
            .map(|_| false),
        Kind::StockLevel => txn::stock_level(db, tables, &terminal.stock_level())
            .await
            .map(|_| false),
    }
}

/// Returns the name of the variant of `error`, without its detail.
fn error_name(error: &Error) -> String {
    let text = format!("{error:?}");
    text.split(['(', ' ', '{']).next().unwrap_or("").to_owned()
}
