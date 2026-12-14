# TPC-C example

An order-entry workload on GlassDB, with the schema and the five transactions
of the TPC-C benchmark. The example shows how to map the tables of an
order-entry application to collections and keys. After a run, it checks the
consistency conditions 1 to 4 of the specification.

This is not a TPC-C implementation. It has no think times, no deferred
delivery, and no audit, so its numbers are not TPC-C results.

## Run it

```bash
cargo run --release -p glassdb-example-tpcc
```

The demo runs on an in-memory backend with the S3 latency model. It loads one
warehouse with small tables, then runs 10 terminals for 60 s. Each terminal
runs one transaction at a time, without think time, in the mix of the
specification: 45% New-Order, 43% Payment, and 4% each of Order-Status,
Delivery, and Stock-Level. Run it with `--help` for the options.

By default, the tables are small: 1,000 items, and 60 customers for each
district. `--spec` loads the sizes of the specification: 100,000 items, and
3,000 customers for each district. The load of these sizes fails today with
the error `leaf capacity remained unavailable for 30 seconds`.

## Data model

Each table is one collection. The key is the primary key of the table. Each
part of the key has big-endian bytes of a fixed width, so that a prefix scan
gives the rows of one district, or of one order, in key order. The rows are
JSON.

| Collection | Key | Written by |
|---|---|---|
| `warehouse` | warehouse | load |
| `warehouse-ytd` | warehouse, shard | Payment |
| `district` | warehouse, district | load |
| `district-next` | warehouse, district | New-Order |
| `district-ytd` | warehouse, district | Payment |
| `customer` | warehouse, district, customer | Payment, Delivery |
| `customer-name` | warehouse, district, last name, 0, first name, customer | load |
| `history` | warehouse, district, sequence | Payment |
| `order` | warehouse, district, order | New-Order, Delivery |
| `order-by-customer` | warehouse, district, customer, inverted order | New-Order |
| `new-order` | warehouse, district, order | New-Order, Delivery |
| `order-line` | warehouse, district, order, line | New-Order, Delivery |
| `item` | item | load |
| `stock` | warehouse, item | New-Order |

The model makes these choices:

- **The columns that different transactions write are in different tables.**
  New-Order increments the next order ID of a district, and Payment adds to
  the year-to-date amount of the same district. As columns of one `district`
  row, the two transactions would conflict on each district. As two tables,
  they do not.
- **A hot counter can be split into shards.** Every Payment of a warehouse
  adds to its year-to-date amount. `--ytd-shards N` splits the amount into N
  keys. A Payment adds to one key at random, and a read sums all of them.
- **An index is a table that the transactions keep.** GlassDB has no
  secondary index. The transactions that write a customer or an order also
  write the keys of the index in the same transaction. `customer-name` finds
  the customers by last name. `order-by-customer` finds the latest order of a
  customer.
- **A key that a transaction wants first must sort first.** Scans go only
  forward. `order-by-customer` inverts the order ID, so that the latest order
  of a customer is the first key of its prefix.
- **A queue is a table with an increasing key.** New-Order appends to
  `new-order`. Delivery takes the first key of each district with a scan of
  limit 1, and does not conflict with the appends at the end.

## Results

These numbers come from one 60 s run of each configuration, with the default
options.

| | `--ytd-shards 1` | `--ytd-shards 8` |
|---|---|---|
| Transactions | 237 | 338 |
| New orders per minute | 112 | 160 |
| New-Order latency, p50 and p99 | 2.6 s and 15.0 s | 1.3 s and 13.0 s |
| Payment latency, p50 and p99 | 0.14 s and 1.4 s | 0.14 s and 1.3 s |
| Delivery latency, p50 and p99 | 12.7 s and 18.6 s | 4.1 s and 12.9 s |
| Replays for each transaction | 1.64 | 1.23 |
| Backend reads for each transaction | 36.3 | 25.8 |
| Backend writes for each transaction | 70.4 | 60.5 |

Both runs pass the consistency conditions. With 8 shards, Payments conflict
less on the year-to-date amount of the warehouse. They replay less, and the
other transactions get more time on the storage. New-Order and Delivery stay
slow: each New-Order increments a counter of one of the 10 districts, and
each Delivery writes one order of each of the 10 districts.
