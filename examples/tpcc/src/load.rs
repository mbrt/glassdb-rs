//! The initial rows of the database, as the specification defines them.

use std::time::{SystemTime, UNIX_EPOCH};

use futures::{StreamExt, TryStreamExt, stream};
use glassdb::{Collection, Database, Error};
use rand::rngs::StdRng;
use rand::seq::SliceRandom;
use rand::{RngExt, SeedableRng};

use crate::Config;
use crate::input::{NuRand, data, digits, last_name, letters};
use crate::schema::{
    Address, Customer, DISTRICTS, District, DistrictNext, History, Item, Order, OrderLine, Stock,
    Tables, Warehouse, WarehouseId, Ytd, encode, key,
};

/// The rows of one load transaction. The keys of a batch are adjacent, so a
/// batch writes few leaves.
const BATCH: usize = 256;

/// The load transactions that run at the same time.
const PARALLELISM: usize = 32;

/// The year-to-date amount of a warehouse after the load, in cents.
const WAREHOUSE_YTD: i64 = 30_000_000;

/// The rows of one table.
struct Rows<'a> {
    collection: &'a Collection,
    rows: Vec<(Vec<u8>, Vec<u8>)>,
}

/// Writes the initial rows of all tables. `seed` decides the random values.
pub async fn load(
    db: &Database,
    tables: &Tables,
    config: &Config,
    nurand: NuRand,
    seed: u64,
) -> Result<(), Error> {
    let mut all = vec![items(tables, config, seed)];
    for w in 1..=config.warehouses {
        let mut rng = StdRng::seed_from_u64(seed ^ u64::from(w) << 32);
        all.extend(warehouse(tables, config, &nurand, &mut rng, w));
    }
    let batches = all.iter().flat_map(|table| {
        table
            .rows
            .chunks(BATCH)
            .map(move |batch| (table.collection, batch))
    });
    stream::iter(batches)
        .map(|(collection, batch)| write(db, collection, batch))
        .buffer_unordered(PARALLELISM)
        .try_collect()
        .await
}

async fn write(
    db: &Database,
    collection: &Collection,
    batch: &[(Vec<u8>, Vec<u8>)],
) -> Result<(), Error> {
    db.tx(|tx| async move {
        for (key, value) in batch {
            tx.write(collection, key, value)?;
        }
        Ok(())
    })
    .await
}

fn items<'a>(tables: &'a Tables, config: &Config, seed: u64) -> Rows<'a> {
    let mut rng = StdRng::seed_from_u64(seed);
    let rows = (1..=config.items)
        .map(|i| {
            let item = Item {
                image: rng.random_range(1..=10_000),
                name: letters(&mut rng, 14, 24),
                price: rng.random_range(100..=10_000),
                data: data(&mut rng, 26, 50),
            };
            (key::item(i), encode(&item))
        })
        .collect();
    Rows {
        collection: &tables.item,
        rows,
    }
}

/// Returns the rows of warehouse `w` and of its districts.
fn warehouse<'a>(
    tables: &'a Tables,
    config: &Config,
    nurand: &NuRand,
    rng: &mut StdRng,
    w: WarehouseId,
) -> Vec<Rows<'a>> {
    let now = now_ms();
    let mut rows = empty_rows(tables);
    let row = Warehouse {
        name: letters(rng, 6, 10),
        address: address(rng),
        tax: rng.random_range(0..=2000),
    };
    rows.warehouse.rows.push((key::warehouse(w), encode(&row)));
    for shard in 0..config.ytd_shards {
        let cents = if shard == 0 { WAREHOUSE_YTD } else { 0 };
        let ytd = Ytd { cents };
        rows.warehouse_ytd
            .rows
            .push((key::warehouse_ytd(w, shard), encode(&ytd)));
    }
    for i in 1..=config.items {
        let stock = Stock {
            quantity: rng.random_range(10..=100),
            dists: (0..DISTRICTS).map(|_| letters(rng, 24, 24)).collect(),
            ytd: 0,
            order_count: 0,
            remote_count: 0,
            data: data(rng, 26, 50),
        };
        rows.stock.rows.push((key::stock(w, i), encode(&stock)));
    }
    for d in 1..=DISTRICTS {
        let district = District {
            name: letters(rng, 6, 10),
            address: address(rng),
            tax: rng.random_range(0..=2000),
        };
        rows.district
            .rows
            .push((key::district(w, d), encode(&district)));
        let next = DistrictNext {
            order: config.customers + 1,
        };
        rows.district_next
            .rows
            .push((key::district(w, d), encode(&next)));
        let ytd = Ytd {
            cents: WAREHOUSE_YTD / i64::from(DISTRICTS),
        };
        rows.district_ytd
            .rows
            .push((key::district(w, d), encode(&ytd)));
        for c in 1..=config.customers {
            let last = if c <= 1000 {
                c - 1
            } else {
                nurand.last_name(rng, config)
            };
            let customer = Customer {
                first: letters(rng, 8, 16).to_uppercase(),
                middle: "OE".into(),
                last: last_name(last),
                address: address(rng),
                phone: digits(rng, 16),
                since_ms: now,
                credit: if rng.random_range(0..10) == 0 {
                    "BC"
                } else {
                    "GC"
                }
                .into(),
                credit_limit: 5_000_000,
                discount: rng.random_range(0..=5000),
                balance: -1000,
                ytd_payment: 1000,
                payment_count: 1,
                delivery_count: 0,
                data: letters(rng, 300, 500),
            };
            let name = key::customer_name(w, d, &customer.last, &customer.first, c);
            rows.customer_name.rows.push((name, Vec::new()));
            rows.customer
                .rows
                .push((key::customer(w, d, c), encode(&customer)));
            let history = History {
                customer: (w, d, c),
                date_ms: now,
                amount: 1000,
                data: letters(rng, 12, 24),
            };
            rows.history
                .rows
                .push((key::history(w, d, rng.random()), encode(&history)));
        }
        let mut customers: Vec<_> = (1..=config.customers).collect();
        customers.shuffle(rng);
        for (o, c) in (1..).zip(customers) {
            let delivered = o < config.first_new_order();
            let lines = rng.random_range(5..=15);
            let order = Order {
                customer: c,
                entry_ms: now,
                carrier: delivered.then(|| rng.random_range(1..=10)),
                lines,
                all_local: true,
            };
            rows.order.rows.push((key::order(w, d, o), encode(&order)));
            rows.order_by_customer
                .rows
                .push((key::order_by_customer(w, d, c, o), Vec::new()));
            if !delivered {
                rows.new_order.rows.push((key::order(w, d, o), Vec::new()));
            }
            for line in 1..=lines {
                let row = OrderLine {
                    item: rng.random_range(1..=config.items),
                    supply_warehouse: w,
                    delivery_ms: delivered.then_some(now),
                    quantity: 5,
                    amount: if delivered {
                        0
                    } else {
                        rng.random_range(1..=999_999)
                    },
                    dist_info: letters(rng, 24, 24),
                };
                rows.order_line
                    .rows
                    .push((key::order_line(w, d, o, line), encode(&row)));
            }
        }
    }
    rows.into_vec()
}

fn address(rng: &mut StdRng) -> Address {
    Address {
        street_1: letters(rng, 10, 20),
        street_2: letters(rng, 10, 20),
        city: letters(rng, 10, 20),
        state: letters(rng, 2, 2).to_uppercase(),
        zip: format!("{}11111", digits(rng, 4)),
    }
}

/// Returns the time since the Unix epoch, in milliseconds.
pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| since.as_millis() as u64)
}

/// The rows of each table of one warehouse.
struct WarehouseRows<'a> {
    warehouse: Rows<'a>,
    warehouse_ytd: Rows<'a>,
    district: Rows<'a>,
    district_next: Rows<'a>,
    district_ytd: Rows<'a>,
    customer: Rows<'a>,
    customer_name: Rows<'a>,
    history: Rows<'a>,
    order: Rows<'a>,
    order_by_customer: Rows<'a>,
    new_order: Rows<'a>,
    order_line: Rows<'a>,
    stock: Rows<'a>,
}

impl<'a> WarehouseRows<'a> {
    fn into_vec(self) -> Vec<Rows<'a>> {
        vec![
            self.warehouse,
            self.warehouse_ytd,
            self.district,
            self.district_next,
            self.district_ytd,
            self.customer,
            self.customer_name,
            self.history,
            self.order,
            self.order_by_customer,
            self.new_order,
            self.order_line,
            self.stock,
        ]
    }
}

fn empty_rows(tables: &Tables) -> WarehouseRows<'_> {
    let empty = |collection| Rows {
        collection,
        rows: Vec::new(),
    };
    WarehouseRows {
        warehouse: empty(&tables.warehouse),
        warehouse_ytd: empty(&tables.warehouse_ytd),
        district: empty(&tables.district),
        district_next: empty(&tables.district_next),
        district_ytd: empty(&tables.district_ytd),
        customer: empty(&tables.customer),
        customer_name: empty(&tables.customer_name),
        history: empty(&tables.history),
        order: empty(&tables.order),
        order_by_customer: empty(&tables.order_by_customer),
        new_order: empty(&tables.new_order),
        order_line: empty(&tables.order_line),
        stock: empty(&tables.stock),
    }
}
