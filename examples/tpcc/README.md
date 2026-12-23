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
warehouse, which takes about 4 minutes, then runs 10 terminals for 60 s. Each
terminal runs one transaction at a time, without think time, in the mix of the
specification: 45% New-Order, 43% Payment, and 4% each of Order-Status,
Delivery, and Stock-Level. Run it with `--help` for the options.

The tables have the sizes of the specification: 100,000 items, and 3,000
customers for each district. For a quick run, `--small` loads small tables:
1,000 items, and 60 customers for each district.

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
| `customer-name` | warehouse, district, last name, 0, first name, 0, customer | load |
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
  limit 1. A scan conflicts with the creates and deletes of keys in the
  leaves that it covers. The last keys of a district sort next to the first
  key of the next district, so most appends share a leaf with a key that
  Delivery scans, and conflict with it. A longer queue does not remove this
  conflict. To remove it, the model must keep the head and the tail of the
  queues in different leaves.

## Results

These numbers come from three 60 s runs of each configuration, with the
default options. Each cell gives the lowest and the highest value of the three
runs.

| | `--ytd-shards 1` | `--ytd-shards 8` |
|---|---|---|
| New orders per minute | 81 to 105 | 84 to 274 |
| New-Order latency, p50 | 0.5 to 1.0 s | 0.6 to 1.2 s |
| Payment latency, p50 | 0.27 to 0.35 s | 0.19 to 0.38 s |
| Delivery latency, p50 | 2.3 to 8.4 s | 2.6 to 6.3 s |
| Replays for each transaction | 0.90 to 0.99 | 0.57 to 0.69 |
| Backend writes for each transaction | 73 to 81 | 40 to 77 |

All runs pass the consistency conditions. With 8 shards, transactions replay
less. The other ranges overlap, and one run with 8 shards is much faster than
the other five, so the table does not show that the shards increase the
throughput. New-Order and Delivery are the slow transactions. The runs do not
measure the cause. Possible causes are the counter of the district, which each
New-Order increments, the conflicts between the appends of New-Order and the
scans of Delivery, and the leaf splits that the load leaves behind, which
continue during the run.
