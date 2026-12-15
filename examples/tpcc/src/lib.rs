//! The data model of an order-entry workload on GlassDB, with the schema and
//! the five transactions of the TPC-C benchmark.
//!
//! This is not a TPC-C implementation: it has no terminals with think times,
//! no deferred delivery, and no audit. It shows how to map the tables of an
//! order-entry application to GlassDB collections and keys, and checks the
//! consistency conditions of the specification after a run.
//!
//! The choices of the model, in [`schema`]:
//!
//! - **One collection for each table, and the primary key as the key.** Each
//!   part of the key has big-endian bytes of a fixed width, so that a prefix
//!   scan gives the rows of one district, or of one order, in key order.
//! - **The columns that different transactions write are in different
//!   tables.** New-Order increments the next order ID of a district, and
//!   Payment adds to the year-to-date amount of the same district. As columns
//!   of one row, the two transactions would conflict on each district.
//! - **A hot counter can be split into shards.** Every Payment of a warehouse
//!   adds to its year-to-date amount. [`Config::ytd_shards`] splits the
//!   amount into keys that a Payment picks at random, and a read sums them.
//! - **Indexes are tables that the transactions keep.** GlassDB has no
//!   secondary index, so the transactions that write a customer or an order
//!   also write the keys of the index in the same transaction:
//!   `customer_name` finds the customers by last name, and
//!   `order_by_customer` finds the latest order of a customer.
//! - **Scans go only forward, so a key that a transaction wants first must
//!   sort first.** `order_by_customer` inverts the order ID, so that the latest
//!   order of a customer is the first key of its prefix.
//! - **A queue is a table with an increasing key.** New-Order appends to
//!   `new_order`, and Delivery takes the first key of each district with a
//!   scan of limit 1. A scan conflicts with the creates and deletes of keys
//!   in the leaves that it covers, and the last keys of a district sort next
//!   to the first key of the next district. So most appends share a leaf
//!   with a key that Delivery scans, and conflict with it.

pub mod check;
pub mod driver;
pub mod input;
pub mod load;
pub mod schema;
pub mod txn;

use schema::{CustomerId, ItemId, OrderId, WarehouseId};

/// The size and the options of one database.
#[derive(Debug, Clone, Copy)]
pub struct Config {
    pub warehouses: WarehouseId,
    pub items: ItemId,
    /// The customers of each district, and the orders that the load writes for
    /// each district.
    pub customers: CustomerId,
    /// The keys of the year-to-date amount of each warehouse. One is the row
    /// of the specification.
    pub ytd_shards: u16,
}

impl Config {
    /// The sizes of the specification.
    pub fn spec(warehouses: WarehouseId) -> Self {
        Self {
            warehouses,
            items: 100_000,
            customers: 3_000,
            ytd_shards: 1,
        }
    }

    /// Small sizes, for tests and quick runs.
    pub fn small(warehouses: WarehouseId) -> Self {
        Self {
            warehouses,
            items: 1_000,
            customers: 60,
            ytd_shards: 1,
        }
    }

    /// Returns the first order of each district that the load does not
    /// deliver: the specification delivers 2,100 of 3,000.
    pub fn first_new_order(&self) -> OrderId {
        self.customers * 7 / 10 + 1
    }
}
