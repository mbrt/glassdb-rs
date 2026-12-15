//! Runs of the transactions on a small database, with the consistency checks
//! of the specification.

use std::sync::Arc;

use futures::future::join_all;
use glassdb::Database;
use glassdb::memory::MemoryBackend;
use glassdb_example_tpcc::input::{CustomerKey, LineInput, NuRand, OrderStatusInput, Terminal};
use glassdb_example_tpcc::schema::{self, DISTRICTS, Stock, Tables, key};
use glassdb_example_tpcc::txn::{self, NewOrderOutcome};
use glassdb_example_tpcc::{Config, check, driver, load};
use rand::SeedableRng;
use rand::rngs::StdRng;

const SEED: u64 = 7;

async fn loaded(config: &Config) -> (Database, Tables, NuRand) {
    let db = Database::open("tpcc", Arc::new(MemoryBackend::new()))
        .await
        .unwrap();
    let tables = Tables::open(&db).await.unwrap();
    let nurand = NuRand::new(&mut StdRng::seed_from_u64(SEED));
    load::load(&db, &tables, config, nurand, SEED)
        .await
        .unwrap();
    (db, tables, nurand)
}

fn terminal(config: &Config, nurand: NuRand, warehouse: u16, index: u64) -> Terminal {
    let rng = StdRng::seed_from_u64(SEED + index);
    Terminal::new(rng, nurand, *config, warehouse)
}

#[tokio::test(start_paused = true)]
async fn the_conditions_hold_after_the_load() {
    let config = Config::small(1);
    let (db, tables, _) = loaded(&config).await;
    let violations = check::check(&db, &tables, &config).await.unwrap();
    assert_eq!(violations, []);
}

#[tokio::test(start_paused = true)]
async fn the_conditions_hold_after_concurrent_transactions_of_the_mix() {
    let config = Config {
        ytd_shards: 4,
        ..Config::small(2)
    };
    let (db, tables, nurand) = loaded(&config).await;
    let terminals = (0..8).map(|index| {
        let warehouse = 1 + (index % 2) as u16;
        let mut left = 40;
        let terminal = terminal(&config, nurand, warehouse, index);
        driver::run(&db, &tables, terminal, move || {
            left -= 1;
            left >= 0
        })
    });
    let mut tally = driver::Tally::default();
    for terminal in join_all(terminals).await {
        tally.merge(terminal);
    }
    assert_eq!(tally.errors(), 0, "{tally:?}");
    // Every kind ran, so the conditions cover the writes of each.
    assert!(
        tally.kinds.values().all(|kind| kind.completed > 0),
        "{tally:?}"
    );
    assert_eq!(tally.kinds.len(), 5);
    let violations = check::check(&db, &tables, &config).await.unwrap();
    assert_eq!(violations, []);
}

#[tokio::test(start_paused = true)]
async fn order_status_finds_the_latest_order_of_the_customer() {
    let config = Config::small(1);
    let (db, tables, nurand) = loaded(&config).await;
    let mut terminal = terminal(&config, nurand, 1, 0);
    let input = loop {
        let input = terminal.new_order();
        if !input.rollback {
            break input;
        }
    };
    let NewOrderOutcome::Placed(placed) = txn::new_order(&db, &tables, &input).await.unwrap()
    else {
        panic!("the order rolled back");
    };
    let status = OrderStatusInput {
        warehouse: input.warehouse,
        district: input.district,
        customer: CustomerKey::Id(input.customer),
    };
    let status = txn::order_status(&db, &tables, &status).await.unwrap();
    let (latest, order, lines) = status.order.expect("the customer has orders");
    assert_eq!(latest, placed);
    assert_eq!(usize::from(order.lines), input.lines.len());
    assert_eq!(lines.len(), input.lines.len());
}

#[tokio::test(start_paused = true)]
async fn delivery_takes_the_oldest_new_order_of_each_district() {
    let config = Config::small(1);
    let (db, tables, nurand) = loaded(&config).await;
    let mut terminal = terminal(&config, nurand, 1, 0);
    let first = config.first_new_order();
    for round in 0..2 {
        let delivered = txn::delivery(&db, &tables, &terminal.delivery())
            .await
            .unwrap();
        assert_eq!(delivered, vec![first + round; usize::from(DISTRICTS)]);
    }
    let violations = check::check(&db, &tables, &config).await.unwrap();
    assert_eq!(violations, []);
}

#[tokio::test(start_paused = true)]
async fn each_line_of_a_repeated_item_takes_from_its_stock() {
    let config = Config::small(1);
    let (db, tables, nurand) = loaded(&config).await;
    let mut input = terminal(&config, nurand, 1, 0).new_order();
    let line = |quantity| LineInput {
        item: 1,
        supply_warehouse: 1,
        quantity,
    };
    input.lines = vec![line(2), line(3)];
    let read_stock = || {
        db.tx(|tx| {
            let tables = &tables;
            async move { schema::must_get::<Stock>(&tx, &tables.stock, key::stock(1, 1)).await }
        })
    };
    let before = read_stock().await.unwrap();

    let outcome = txn::new_order(&db, &tables, &input).await.unwrap();

    assert!(matches!(outcome, NewOrderOutcome::Placed(_)));
    let after = read_stock().await.unwrap();
    assert_eq!(after.ytd, before.ytd + 5);
    assert_eq!(after.order_count, before.order_count + 2);
}
