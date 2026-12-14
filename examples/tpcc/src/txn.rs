//! The five transactions. Each runs in one GlassDB transaction, and reads the
//! rows that do not depend on each other at the same time.

use std::collections::BTreeMap;

use futures::future::{try_join, try_join_all, try_join5};
use glassdb::{Database, Error, KeyScan, Transaction};

use crate::input::{
    CustomerKey, DeliveryInput, NewOrderInput, OrderStatusInput, PaymentInput, StockLevelInput,
};
use crate::load::now_ms;
use crate::schema::{
    Customer, CustomerId, District, DistrictId, DistrictNext, History, Item, Order, OrderLine,
    Stock, Tables, Warehouse, WarehouseId, Ytd, get, key, must_get, put,
};
use crate::schema::{DISTRICTS, OrderId};

/// The lines of the latest orders that Stock-Level reads.
const STOCK_LEVEL_ORDERS: OrderId = 20;

/// How a New-Order ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NewOrderOutcome {
    /// The order and its lines are in the database.
    Placed(OrderId),
    /// An item does not exist, so the transaction rolled back.
    RolledBack,
}

/// Places an order: takes the next order ID of the district, and takes the
/// quantity of each line from the stock of its supply warehouse.
pub async fn new_order(
    db: &Database,
    tables: &Tables,
    input: &NewOrderInput,
) -> Result<NewOrderOutcome, Error> {
    let (w, d, c) = (input.warehouse, input.district, input.customer);
    let result = db
        .tx(|tx| async move {
            let (_warehouse, _district, next, _customer) = futures::future::try_join4(
                must_get::<Warehouse>(&tx, &tables.warehouse, key::warehouse(w)),
                must_get::<District>(&tx, &tables.district, key::district(w, d)),
                must_get::<DistrictNext>(&tx, &tables.district_next, key::district(w, d)),
                must_get::<Customer>(&tx, &tables.customer, key::customer(w, d, c)),
            )
            .await?;
            let items = input
                .lines
                .iter()
                .map(|line| get::<Item>(&tx, &tables.item, key::item(line.item)));
            // An order can have the same item twice, so each stock row is
            // read once, and each of its lines changes that one copy.
            let mut stock_keys: Vec<Vec<u8>> = input
                .lines
                .iter()
                .map(|line| key::stock(line.supply_warehouse, line.item))
                .collect();
            stock_keys.sort();
            stock_keys.dedup();
            let stocks = stock_keys
                .iter()
                .map(|stock| get::<Stock>(&tx, &tables.stock, stock));
            let (items, stocks) = try_join(try_join_all(items), try_join_all(stocks)).await?;
            if items.iter().any(Option::is_none) {
                tx.abort()?;
            }

            let o = next.order;
            let next = DistrictNext { order: o + 1 };
            put(&tx, &tables.district_next, &key::district(w, d), &next)?;
            let lines = input.lines.len() as u8;
            let all_local = input.lines.iter().all(|line| line.supply_warehouse == w);
            let order = Order {
                customer: c,
                entry_ms: now_ms(),
                carrier: None,
                lines,
                all_local,
            };
            put(&tx, &tables.order, &key::order(w, d, o), &order)?;
            tx.write(&tables.new_order, &key::order(w, d, o), &[])?;
            let by_customer = key::order_by_customer(w, d, c, o);
            tx.write(&tables.order_by_customer, &by_customer, &[])?;
            let mut stocks = stock_keys
                .into_iter()
                .zip(stocks)
                .map(|(stock_key, stock)| {
                    let stock = stock
                        .ok_or_else(|| Error::internal("an item has no stock in a warehouse"))?;
                    Ok((stock_key, stock))
                })
                .collect::<Result<BTreeMap<_, _>, Error>>()?;
            for ((number, line), item) in (1..).zip(&input.lines).zip(items) {
                let item = item.expect("checked above");
                let stock_key = key::stock(line.supply_warehouse, line.item);
                let stock = stocks.get_mut(&stock_key).expect("read above");
                stock.quantity = if stock.quantity >= line.quantity + 10 {
                    stock.quantity - line.quantity
                } else {
                    stock.quantity + 91 - line.quantity
                };
                stock.ytd += u64::from(line.quantity);
                stock.order_count += 1;
                if line.supply_warehouse != w {
                    stock.remote_count += 1;
                }
                let row = OrderLine {
                    item: line.item,
                    supply_warehouse: line.supply_warehouse,
                    delivery_ms: None,
                    quantity: line.quantity,
                    amount: i64::from(line.quantity) * item.price,
                    dist_info: stock.dists[usize::from(d) - 1].clone(),
                };
                put(
                    &tx,
                    &tables.order_line,
                    &key::order_line(w, d, o, number),
                    &row,
                )?;
            }
            for (stock_key, stock) in &stocks {
                put(&tx, &tables.stock, stock_key, stock)?;
            }
            Ok(o)
        })
        .await;
    match result {
        Ok(o) => Ok(NewOrderOutcome::Placed(o)),
        Err(Error::Aborted) => Ok(NewOrderOutcome::RolledBack),
        Err(e) => Err(e),
    }
}

/// Records a payment of a customer: adds it to the year-to-date amounts of the
/// warehouse and of the district, and takes it from the balance of the
/// customer.
pub async fn payment(db: &Database, tables: &Tables, input: &PaymentInput) -> Result<(), Error> {
    let (w, d) = (input.warehouse, input.district);
    let (cw, cd) = input.customer_district;
    db.tx(|tx| async move {
        let c = find_customer(&tx, tables, cw, cd, &input.customer).await?;
        let ytd_key = key::warehouse_ytd(w, input.ytd_shard);
        let customer_key = key::customer(cw, cd, c);
        let (warehouse_ytd, district_ytd, mut customer, _warehouse, _district) = try_join5(
            must_get::<Ytd>(&tx, &tables.warehouse_ytd, &ytd_key),
            must_get::<Ytd>(&tx, &tables.district_ytd, key::district(w, d)),
            must_get::<Customer>(&tx, &tables.customer, &customer_key),
            must_get::<Warehouse>(&tx, &tables.warehouse, key::warehouse(w)),
            must_get::<District>(&tx, &tables.district, key::district(w, d)),
        )
        .await?;
        let add = |ytd: Ytd| Ytd {
            cents: ytd.cents + input.amount,
        };
        put(&tx, &tables.warehouse_ytd, &ytd_key, &add(warehouse_ytd))?;
        put(
            &tx,
            &tables.district_ytd,
            &key::district(w, d),
            &add(district_ytd),
        )?;
        customer.balance -= input.amount;
        customer.ytd_payment += input.amount;
        customer.payment_count += 1;
        if customer.credit == "BC" {
            let mut data = format!("{c} {cd} {cw} {d} {w} {}|{}", input.amount, customer.data);
            data.truncate(500);
            customer.data = data;
        }
        put(&tx, &tables.customer, &customer_key, &customer)?;
        let history = History {
            customer: (cw, cd, c),
            date_ms: now_ms(),
            amount: input.amount,
            data: String::new(),
        };
        put(
            &tx,
            &tables.history,
            &key::history(w, d, input.history),
            &history,
        )
    })
    .await
}

/// The latest order of a customer, with its lines.
#[derive(Debug)]
pub struct OrderStatus {
    pub customer: CustomerId,
    pub balance: i64,
    pub order: Option<(OrderId, Order, Vec<OrderLine>)>,
}

/// Reads the balance of a customer, and the latest order of the customer with
/// its lines.
pub async fn order_status(
    db: &Database,
    tables: &Tables,
    input: &OrderStatusInput,
) -> Result<OrderStatus, Error> {
    let (w, d) = (input.warehouse, input.district);
    db.tx(|tx| async move {
        let c = find_customer(&tx, tables, w, d, &input.customer).await?;
        let customer = must_get::<Customer>(&tx, &tables.customer, key::customer(w, d, c));
        let prefix = key::customer(w, d, c);
        let latest = tx.scan_keys(&tables.order_by_customer, KeyScan::prefix(&prefix).limit(1));
        let (customer, latest) = try_join(customer, latest).await?;
        let Some(o) = latest.keys().first().map(|k| key::order_of_customer(k)) else {
            return Ok(OrderStatus {
                customer: c,
                balance: customer.balance,
                order: None,
            });
        };
        let order = must_get::<Order>(&tx, &tables.order, key::order(w, d, o)).await?;
        let lines = read_lines(&tx, tables, w, d, o, order.lines).await?;
        Ok(OrderStatus {
            customer: c,
            balance: customer.balance,
            order: Some((o, order, lines)),
        })
    })
    .await
}

/// Delivers the oldest new order of each district of a warehouse, and
/// returns the delivered orders.
pub async fn delivery(
    db: &Database,
    tables: &Tables,
    input: &DeliveryInput,
) -> Result<Vec<OrderId>, Error> {
    let w = input.warehouse;
    db.tx(|tx| async move {
        let districts = (1..=DISTRICTS).map(|d| deliver(&tx, tables, w, d, input.carrier));
        let delivered = try_join_all(districts).await?;
        Ok(delivered.into_iter().flatten().collect())
    })
    .await
}

async fn deliver(
    tx: &Transaction,
    tables: &Tables,
    w: WarehouseId,
    d: DistrictId,
    carrier: u8,
) -> Result<Option<OrderId>, Error> {
    // A scan of limit 1 covers only the leaves up to the first key. A
    // New-Order that creates a key in such a leaf conflicts with this scan:
    // an append to this district while its queue is in one leaf, or an
    // append to the district before it, whose last keys sort next to the
    // first key of this district.
    let prefix = key::district(w, d);
    let first = tx
        .scan_keys(&tables.new_order, KeyScan::prefix(&prefix).limit(1))
        .await?;
    let Some(o) = first.keys().first().map(|k| key::order_of(k)) else {
        return Ok(None);
    };
    tx.delete(&tables.new_order, &key::order(w, d, o))?;
    let mut order = must_get::<Order>(tx, &tables.order, key::order(w, d, o)).await?;
    order.carrier = Some(carrier);
    put(tx, &tables.order, &key::order(w, d, o), &order)?;
    let now = now_ms();
    let mut total = 0;
    let lines = read_lines(tx, tables, w, d, o, order.lines).await?;
    for (number, mut line) in (1..).zip(lines) {
        line.delivery_ms = Some(now);
        total += line.amount;
        put(
            tx,
            &tables.order_line,
            &key::order_line(w, d, o, number),
            &line,
        )?;
    }
    let customer_key = key::customer(w, d, order.customer);
    let mut customer = must_get::<Customer>(tx, &tables.customer, &customer_key).await?;
    customer.balance += total;
    customer.delivery_count += 1;
    put(tx, &tables.customer, &customer_key, &customer)?;
    Ok(Some(o))
}

/// Returns the items with a stock below `threshold` in the lines of the latest
/// orders of a district.
pub async fn stock_level(
    db: &Database,
    tables: &Tables,
    input: &StockLevelInput,
) -> Result<usize, Error> {
    let (w, d) = (input.warehouse, input.district);
    db.tx(|tx| async move {
        let next = must_get::<DistrictNext>(&tx, &tables.district_next, key::district(w, d))
            .await?
            .order;
        let start = key::order(w, d, next.saturating_sub(STOCK_LEVEL_ORDERS));
        let end = key::order(w, d, next);
        let page = tx
            .scan_keys(&tables.order_line, KeyScan::range(&start, &end))
            .await?;
        let lines = page
            .keys()
            .iter()
            .map(|k| must_get::<OrderLine>(&tx, &tables.order_line, k));
        let mut items: Vec<_> = try_join_all(lines)
            .await?
            .into_iter()
            .map(|line| line.item)
            .collect();
        items.sort_unstable();
        items.dedup();
        let stocks = items
            .iter()
            .map(|&i| must_get::<Stock>(&tx, &tables.stock, key::stock(w, i)));
        let stocks = try_join_all(stocks).await?;
        Ok(stocks
            .iter()
            .filter(|stock| stock.quantity < input.threshold)
            .count())
    })
    .await
}

/// Returns the ID of the customer that `customer` selects. By last name, it
/// is the middle one of the customers with that name, ordered by first name.
async fn find_customer(
    tx: &Transaction,
    tables: &Tables,
    w: WarehouseId,
    d: DistrictId,
    customer: &CustomerKey,
) -> Result<CustomerId, Error> {
    let last = match customer {
        CustomerKey::Id(c) => return Ok(*c),
        CustomerKey::LastName(last) => last,
    };
    let prefix = key::customer_name_prefix(w, d, last);
    let page = tx
        .scan_keys(&tables.customer_name, KeyScan::prefix(&prefix))
        .await?;
    let keys = page.keys();
    if keys.is_empty() {
        return Err(Error::internal("no customer has the last name"));
    }
    Ok(key::customer_of_name(&keys[(keys.len() - 1) / 2]))
}

/// Reads the `lines` lines of order `o`. The order gives their keys, so the
/// reads need no scan.
async fn read_lines(
    tx: &Transaction,
    tables: &Tables,
    w: WarehouseId,
    d: DistrictId,
    o: OrderId,
    lines: u8,
) -> Result<Vec<OrderLine>, Error> {
    let lines = (1..=lines)
        .map(|line| must_get::<OrderLine>(tx, &tables.order_line, key::order_line(w, d, o, line)));
    try_join_all(lines).await
}
