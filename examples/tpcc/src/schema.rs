//! The tables, their keys, and their rows.
//!
//! Each table is one collection. A key is the primary key of the row, with
//! each part in big-endian bytes of a fixed width, so that the byte order of
//! the keys is the order of the primary keys. A range scan over a key prefix
//! then gives, for example, the orders of one district in order-ID order.

use glassdb::{Collection, Database, Error, Transaction};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

/// A warehouse ID, from 1.
pub type WarehouseId = u16;
/// A district ID within its warehouse, from 1 to [`DISTRICTS`].
pub type DistrictId = u8;
/// A customer ID within its district, from 1.
pub type CustomerId = u32;
/// An order ID within its district, from 1.
pub type OrderId = u32;
/// An item ID, from 1.
pub type ItemId = u32;

/// The districts of each warehouse.
pub const DISTRICTS: DistrictId = 10;

/// The collections of the tables.
///
/// The columns that different transactions write are in different tables, so
/// that the transactions do not conflict on one row:
///
/// - New-Order reads the tax of the warehouse and of the district, and
///   increments the next order ID of the district.
/// - Payment adds to the year-to-date amount of the warehouse and of the
///   district.
///
/// In one row, each Payment would conflict with each New-Order of the same
/// district. Here they share no key.
#[derive(Clone)]
pub struct Tables {
    /// `(w)`: the warehouse without its year-to-date amount.
    pub warehouse: Collection,
    /// `(w, shard)`: the year-to-date amount of the warehouse, split into
    /// shards (see [`crate::Config::ytd_shards`]).
    pub warehouse_ytd: Collection,
    /// `(w, d)`: the district without its counters.
    pub district: Collection,
    /// `(w, d)`: the next order ID of the district.
    pub district_next: Collection,
    /// `(w, d)`: the year-to-date amount of the district.
    pub district_ytd: Collection,
    /// `(w, d, c)`.
    pub customer: Collection,
    /// `(w, d, last name, first name, c)`, with empty values: an index of the
    /// customers by last name.
    pub customer_name: Collection,
    /// `(w, d, h)`, with a random `h`: the table has no primary key, and no
    /// transaction reads it.
    pub history: Collection,
    /// `(w, d, o)`.
    pub order: Collection,
    /// `(w, d, c, !o)`, with empty values: an index of the orders of each
    /// customer, latest first.
    pub order_by_customer: Collection,
    /// `(w, d, o)`, with empty values: the orders that are not delivered.
    pub new_order: Collection,
    /// `(w, d, o, line)`.
    pub order_line: Collection,
    /// `(i)`.
    pub item: Collection,
    /// `(w, i)`.
    pub stock: Collection,
}

impl Tables {
    /// Opens the collections of the tables, and creates the ones that are
    /// missing.
    pub async fn open(db: &Database) -> Result<Self, Error> {
        let open = |name: &'static str| db.create_collection_if_absent(name);
        Ok(Self {
            warehouse: open("warehouse").await?,
            warehouse_ytd: open("warehouse-ytd").await?,
            district: open("district").await?,
            district_next: open("district-next").await?,
            district_ytd: open("district-ytd").await?,
            customer: open("customer").await?,
            customer_name: open("customer-name").await?,
            history: open("history").await?,
            order: open("order").await?,
            order_by_customer: open("order-by-customer").await?,
            new_order: open("new-order").await?,
            order_line: open("order-line").await?,
            item: open("item").await?,
            stock: open("stock").await?,
        })
    }
}

/// The key builders of the tables.
pub mod key {
    use super::{CustomerId, DistrictId, ItemId, OrderId, WarehouseId};

    /// The separator after a name in a key. Names are ASCII letters, so it
    /// sorts before every name byte, and a shorter name sorts first.
    const NAME_END: u8 = 0;

    pub fn warehouse(w: WarehouseId) -> Vec<u8> {
        w.to_be_bytes().to_vec()
    }

    pub fn warehouse_ytd(w: WarehouseId, shard: u16) -> Vec<u8> {
        let mut key = warehouse(w);
        key.extend_from_slice(&shard.to_be_bytes());
        key
    }

    pub fn district(w: WarehouseId, d: DistrictId) -> Vec<u8> {
        let mut key = warehouse(w);
        key.push(d);
        key
    }

    pub fn customer(w: WarehouseId, d: DistrictId, c: CustomerId) -> Vec<u8> {
        let mut key = district(w, d);
        key.extend_from_slice(&c.to_be_bytes());
        key
    }

    /// The prefix of the customers of one district with the last name `last`.
    pub fn customer_name_prefix(w: WarehouseId, d: DistrictId, last: &str) -> Vec<u8> {
        let mut key = district(w, d);
        key.extend_from_slice(last.as_bytes());
        key.push(NAME_END);
        key
    }

    pub fn customer_name(
        w: WarehouseId,
        d: DistrictId,
        last: &str,
        first: &str,
        c: CustomerId,
    ) -> Vec<u8> {
        let mut key = customer_name_prefix(w, d, last);
        key.extend_from_slice(first.as_bytes());
        key.push(NAME_END);
        key.extend_from_slice(&c.to_be_bytes());
        key
    }

    /// Returns the customer ID at the end of a key of the last-name index.
    pub fn customer_of_name(key: &[u8]) -> CustomerId {
        let bytes = &key[key.len() - 4..];
        CustomerId::from_be_bytes(bytes.try_into().expect("4 bytes"))
    }

    pub fn history(w: WarehouseId, d: DistrictId, h: u64) -> Vec<u8> {
        let mut key = district(w, d);
        key.extend_from_slice(&h.to_be_bytes());
        key
    }

    pub fn order(w: WarehouseId, d: DistrictId, o: OrderId) -> Vec<u8> {
        let mut key = district(w, d);
        key.extend_from_slice(&o.to_be_bytes());
        key
    }

    /// Returns the order ID at the end of a key of `order` or `new_order`.
    pub fn order_of(key: &[u8]) -> OrderId {
        let bytes = &key[key.len() - 4..];
        OrderId::from_be_bytes(bytes.try_into().expect("4 bytes"))
    }

    /// The order ID is inverted, so that a forward scan of the prefix of a
    /// customer gives the latest order first. Scans only go forward.
    pub fn order_by_customer(w: WarehouseId, d: DistrictId, c: CustomerId, o: OrderId) -> Vec<u8> {
        let mut key = customer(w, d, c);
        key.extend_from_slice(&(!o).to_be_bytes());
        key
    }

    /// Returns the order ID at the end of a key of `order_by_customer`.
    pub fn order_of_customer(key: &[u8]) -> OrderId {
        !order_of(key)
    }

    pub fn order_line(w: WarehouseId, d: DistrictId, o: OrderId, line: u8) -> Vec<u8> {
        let mut key = order(w, d, o);
        key.push(line);
        key
    }

    pub fn item(i: ItemId) -> Vec<u8> {
        i.to_be_bytes().to_vec()
    }

    pub fn stock(w: WarehouseId, i: ItemId) -> Vec<u8> {
        let mut key = warehouse(w);
        key.extend_from_slice(&i.to_be_bytes());
        key
    }
}

/// Money is in cents, and rates are in units of 0.0001, so that sums are
/// exact.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Warehouse {
    pub name: String,
    pub address: Address,
    pub tax: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Address {
    pub street_1: String,
    pub street_2: String,
    pub city: String,
    pub state: String,
    pub zip: String,
}

/// A year-to-date amount: of one shard of a warehouse, or of a district.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize)]
pub struct Ytd {
    pub cents: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct District {
    pub name: String,
    pub address: Address,
    pub tax: u32,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct DistrictNext {
    pub order: OrderId,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Customer {
    pub first: String,
    pub middle: String,
    pub last: String,
    pub address: Address,
    pub phone: String,
    pub since_ms: u64,
    /// `GC` (good credit) or `BC` (bad credit).
    pub credit: String,
    pub credit_limit: i64,
    pub discount: u32,
    pub balance: i64,
    pub ytd_payment: i64,
    pub payment_count: u32,
    pub delivery_count: u32,
    pub data: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct History {
    pub customer: (WarehouseId, DistrictId, CustomerId),
    pub date_ms: u64,
    pub amount: i64,
    pub data: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Order {
    pub customer: CustomerId,
    pub entry_ms: u64,
    pub carrier: Option<u8>,
    pub lines: u8,
    pub all_local: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrderLine {
    pub item: ItemId,
    pub supply_warehouse: WarehouseId,
    pub delivery_ms: Option<u64>,
    pub quantity: u32,
    pub amount: i64,
    pub dist_info: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Item {
    pub image: u32,
    pub name: String,
    pub price: i64,
    pub data: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Stock {
    pub quantity: u32,
    /// The district information of each district of the warehouse.
    pub dists: Vec<String>,
    pub ytd: u64,
    pub order_count: u32,
    pub remote_count: u32,
    pub data: String,
}

/// Reads the row at `key`, or none if it is absent.
pub async fn get<T: DeserializeOwned>(
    tx: &Transaction,
    collection: &Collection,
    key: impl AsRef<[u8]>,
) -> Result<Option<T>, Error> {
    tx.read(collection, key.as_ref())
        .await?
        .map(|value| decode(&value))
        .transpose()
}

/// Reads the row at `key`, which must exist.
pub async fn must_get<T: DeserializeOwned>(
    tx: &Transaction,
    collection: &Collection,
    key: impl AsRef<[u8]>,
) -> Result<T, Error> {
    get(tx, collection, key)
        .await?
        .ok_or_else(|| Error::internal("a row that the schema needs is missing"))
}

/// Stages a write of `row` at `key`.
pub fn put<T: Serialize>(
    tx: &Transaction,
    collection: &Collection,
    key: &[u8],
    row: &T,
) -> Result<(), Error> {
    tx.write(collection, key, &encode(row))
}

pub fn encode<T: Serialize>(row: &T) -> Vec<u8> {
    serde_json::to_vec(row).expect("rows serialize")
}

pub fn decode<T: DeserializeOwned>(value: &[u8]) -> Result<T, Error> {
    serde_json::from_slice(value).map_err(|e| Error::internal(format!("bad row: {e}")))
}

#[cfg(test)]
mod tests {
    use super::key;

    #[test]
    fn the_latest_order_of_a_customer_sorts_first() {
        let older = key::order_by_customer(1, 2, 3, 10);
        let newer = key::order_by_customer(1, 2, 3, 11);
        assert!(newer < older);
        assert_eq!(key::order_of_customer(&newer), 11);
        let prefix = key::customer(1, 2, 3);
        assert!(older.starts_with(&prefix) && newer.starts_with(&prefix));
        assert!(!key::order_by_customer(1, 2, 4, 1).starts_with(&prefix));
    }

    #[test]
    fn the_customers_of_one_last_name_sort_by_first_name() {
        let prefix = key::customer_name_prefix(1, 2, "BAR");
        let ann = key::customer_name(1, 2, "BAR", "ANN", 9);
        let bob = key::customer_name(1, 2, "BAR", "BOB", 1);
        let longer = key::customer_name(1, 2, "BARBAR", "ANN", 2);
        assert!(ann < bob);
        assert!(ann.starts_with(&prefix) && bob.starts_with(&prefix));
        assert!(!longer.starts_with(&prefix));
        assert_eq!(key::customer_of_name(&bob), 1);
    }

    #[test]
    fn order_keys_sort_by_district_then_order() {
        let keys = [
            key::order(1, 1, 300),
            key::order(1, 1, 3000),
            key::order(1, 2, 1),
            key::order(2, 1, 1),
        ];
        assert!(keys.windows(2).all(|pair| pair[0] < pair[1]));
        assert_eq!(key::order_of(&keys[1]), 3000);
    }
}
