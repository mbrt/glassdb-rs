# Postgres under production load

This page records the load of two production Postgres instances, and compares
each one with what GlassDB can do on S3. The instances belong to another
system, not to GlassDB. The question is whether GlassDB databases can replace
the logical databases of an instance, and at what cost.

The comparison looks only at the data shapes, the load, and the cost. It
assumes that a SQL layer with secondary indexes runs on top of GlassDB, and it
ignores the client and the query model.

## Source

- Instance X is the instance with the most queries. Instance Y represents a
  median instance, by queries.
- The load is from monitoring metrics over 7 days in November 2026:
  `pg_stat_database`, `pg_stat_statements`, the relation statistics of each
  table, the oldest open transaction, and APM traces of the clients.
- The costs of the two instances are the on-demand list prices of the cloud
  provider for 30 days. The S3 prices are also list prices. The regions of the
  two instances differ by less than 2% in S3 prices, so this page uses one set
  of prices for both.
- Write transactions come from the use of transaction IDs. Postgres gives an ID
  only to a transaction that writes. The rate is the growth of
  `age(datfrozenxid)` over the 7 days, without the drops of a freeze. Savepoints
  also use IDs, so the rate is an upper bound.
- Table names are replaced by their role, for example "the log table". Counts
  are rounded to two significant figures.

## Instance X

### Size and load

| Metric | Value |
| --- | ---: |
| Hardware | a writer and a failover reader, 32 vCPU and 256 GiB each |
| Databases on the instance | about 110 |
| Storage in use | 4.3 TB |
| Average CPU of the writer | 38%, busiest minute 69% |
| Queries | 27k/s, busiest minute 100k/s |
| Read statements (`SELECT`) | 6,300/s |
| Locking reads (`SELECT ... FOR UPDATE`) | 370/s |
| Write statements (`INSERT`, `UPDATE`, `DELETE`) | 1,900/s |
| Write transactions | 1,100 to 1,300/s |
| Rows written | 4,000/s, busiest minute 380k/s |
| Rows read by the executor | 13M/s |

- `BEGIN` alone is 25% of the queries.
- A write transaction runs about 1.6 write statements and changes about 3.4
  rows.

### Workloads

| Workload | Queries/s | Read statements/s | Write statements/s | Rows inserted, updated, deleted per second |
| --- | ---: | ---: | ---: | --- |
| Job-execution database | 18,000 | 4,500 | 1,100 | 900, 370, 800 |
| Upload database | 2,200 | 490 | 180 | 97, 150, 25 |
| Queue-like database 1 | 1,000 | 190 | 140 | 230, 65, 230 |
| Queue-like database 2 | 120 | 16 | | 160, 3, 160 |
| Read-mostly database | 1,000 | 290 | | 8, 4, 8 |
| About 100 other databases, and statements with no database | 5,000 | | | each database under 50 rows/s |

The job-execution database runs scheduled jobs, and keeps their executions
and logs. It has these parts:

- A clustered job scheduler. Each trigger acquisition takes a lock row with
  `SELECT ... FOR UPDATE`, and then updates the trigger tables. Instance X has
  two schedulers, so two lock rows. They take 22 locks/s together on average,
  and 55/s in the busiest minute. Each acquisition already waits 78 ms on
  average.
- A log table: 250 inserts/s and 210 deletes/s, rows of 290 to 370 bytes, 2
  indexes, and 540 GB of data with 1.1 TB of indexes.
- An outbox table: about 48 inserts, 48 updates, and 48 deletes per second.
  Each row is written, changed once, and removed.
- An execution-item table: 36 inserts, 83 updates, and 29 deletes per second,
  with rows of 450 bytes.
- Write bursts from a cleanup job. A `DELETE` of old executions probably
  cascades through foreign keys into the child tables. The busiest minute
  writes 380k rows/s, against an average of 2,100.
- Writers on 19 or more hosts, from 5 services. The count comes from sampled
  APM spans, so the number of processes is higher.

The upload database tracks data uploads, which arrive in chunks. It has these
parts:

- An upload-job table of 570 GB: 14 inserts/s and 110 updates/s, rows of
  2,200 bytes, and 8 indexes.
- A polling query on the upload-job table that averages 690 ms, because no
  index matches it.
- A chunk table with 42 inserts/s, and an application lock table with 14
  inserts/s and 6 updates/s.
- Long transactions. The oldest open transaction is 26 min old on average, and
  at most 45 min.

The failover reader of instance X runs an extraction job for more than 1 h. The
job reads large sets of related records, so it probably needs one consistent
snapshot.

The keys of the large tables are probably `(tenant_id, id)`, both as text.
The format of `id` (random, time-ordered, or serial) is unknown.

### Cost

| Item | List price per 30 days |
| --- | ---: |
| Writer instance | $5,000 |
| Failover reader instance | $5,000 |
| Storage, with I/O included | $1,000 |
| Backup | $1,500 |
| **Total** | **$12,400** |

## Instance Y

| Metric | Value |
| --- | ---: |
| Hardware | a writer and a failover reader, 2 vCPU and 16 GiB each |
| Data | 3 MB in tables, 80 MB of storage in use |
| Queries | 3.1/s |
| Read statements | 2.6/s |
| Write statements | 0.13/s |
| Write transactions | at most 1.6/s |
| Rows written | 0.6/s |
| Rows inserted, busiest minute | 9/s |
| Commits | 7.5/s |
| List price per 30 days | $440, almost all of it for the two instances |

## GlassDB cost model

S3 charges for each request. This page uses these list prices:

| Item | Price |
| --- | ---: |
| Write | $5.5 per million |
| Read | $0.44 per million |
| 1 write/s for 30 days | $14.3 |
| 1 read/s for 30 days | $1.14 |
| Storage | $0.025 per GB-month |

The requests for each transaction depend on the commit path:

- A direct commit writes all its keys to one leaf with one CAS
  ([ADR-061](../adr/061-atomic-logless-single-leaf-commits.md)). Commits of
  one database instance to the same leaf can share that CAS
  ([ADR-087](../adr/087-coordinator-rounds-wait-for-a-batching-window.md)).
  A direct commit needs inline values: at most 1 KiB each, and 16 KiB for each
  leaf (`crates/glassdb-storage/src/inline.rs`).
- A locked commit takes a lock and does a write-back for each leaf, and it
  writes a transaction record. On S3, a 4-key transaction makes 8.5 writes
  (`hack/aws-bench/out/conflict-sweep.json`).
- A read-only transaction through `Database::tx` makes at least one read for
  each leaf that it checks, unless the cache already gives a cut point at zero
  staleness ([ADR-099](../adr/099-read-only-transactions-certify-at-a-zero-staleness-cut-point.md)).
  An index lookup checks about two leaves: the index entry and the row.
- A stale read-only transaction makes no request if the cached states cover
  its cut point. Otherwise it makes a conditional read for each state that
  doesn't.

The table below gives the GlassDB cost for three cases:

1. Best case: one direct commit for each write transaction, and only stale
   reads with no request.
2. One-row locked case: a locked commit of one row with 3 index entries in 4
   leaves, about 9 writes, measured with one database instance. Reads check
   two leaves.
3. Several-instance locked case: a locked commit of 4 keys from 5 database
   instances, which makes 17 writes on S3 (`conflict-sweep.json`). Reads check
   two leaves. A write transaction of instance X changes 3.4 rows, so it
   touches more leaves than 4, and this case is not an upper bound either.

| | Instance X | Instance Y |
| --- | ---: | ---: |
| Postgres list price | $12,400 | $440 |
| GlassDB storage | $110 | $0 |
| GlassDB reads, cases 2 and 3 | $15,000 | $6 |
| GlassDB total, case 1 | $17,000 | $22 |
| GlassDB total, case 2 | $170,000 | $210 |
| GlassDB total, case 3 | $310,000 | $380 |
| Ratio to Postgres | 1.4, 14, and 25 | 0.05, 0.5, and 0.9 |

### Break-even

The list price of instance X pays for about 870 writes/s, with no reads. That
gives these limits for instance X:

| Unit | Rate | Writes allowed for each unit |
| --- | ---: | ---: |
| Write transaction | 1,200/s | 0.72 |
| Write statement | 1,900/s | 0.46 |
| Row written | 4,000/s | 0.21 |

The backup is 12% of the Postgres cost. Without it on both sides, the limit is
0.64 writes for each write transaction.

Instance X breaks even only if commits share their CAS: on average, more than
one write transaction for each leaf CAS, with all reads stale. Two facts work
against that:

- A CAS is shared only by commits of one database instance that change the
  same leaf in the same batching window. The writers of instance X are on 19
  or more hosts. On S3, 5 database instances on one key pool commit 2.5 times
  fewer transactions than 1 instance, with 1.8 writes for each transaction
  instead of 1.0 (`hack/aws-bench/out/conflict-sweep.json`).
- With keys of `(tenant_id, id)` and a random `id`, a row and its index
  entries are in leaves with no relation to each other. Most writes then take
  the locked commit. Rows over 1 KiB, such as the rows of the upload-job
  table, can't use the direct commit.

The list price of instance Y pays for about 31 writes/s. That is 20 times its
write rate with one write for each transaction, 2 times its rate with 9
writes, and 1.2 times its rate with 17 writes. GlassDB also needs no failover
instance, and costs nothing when no requests arrive.

## Hard limits

These limits come from the architecture. A lower price doesn't change them.

### Hot items have a ceiling

On S3, the commits of one database instance on one shared key reach about
24 transactions/s, at a p50 of 200 ms. If the keys of the transaction are in
more than one leaf, the rate is about 12 transactions/s, at a p50 of 400 ms
(`hack/aws-bench/out/contention.json`). Each commit on the item waits for at
least one S3 CAS, so only a faster backend raises the ceiling.

The scheduler transaction takes the lock row and updates the trigger tables,
so its ceiling is the 12/s one. Instance X has two lock rows. If they share
the load evenly, each gets about 11/s on average, which is at the ceiling. In
the busiest minute, each gets about 27/s, more than 2 times the ceiling. With
the lock rows in the database, this workload is not achievable.

The application lock table of the upload database and the outbox table can
have the same problem. The data doesn't show the writes for each row.

### Long consistent reads are not available

GlassDB has no read that keeps one fixed state for minutes.
[ADR-066](../adr/066-reject-timestamp-versioned-snapshot-history.md) and
[ADR-067](../adr/067-reject-backend-versioned-snapshot-ingestion.md) reject it.
A long read of leaves that writers change fails its validation, or takes read
locks on many leaves, or its stale view moves its cut point.

The extraction job on the reader of instance X runs for more than 1 h. It can
run on GlassDB only if nothing writes to the records that it reads during the
run, or if it can read in chunks that are not consistent with each other.

### Bursts take hours, not one minute

A transaction has at most 4,096 operations (`crates/glassdb/src/limits.rs`),
so a cascade delete of millions of rows needs thousands of transactions and is
not atomic. The busiest minute of instance X changes 23M rows:

- If the child rows are scattered, the delete changes most leaves of the child
  tables. Inline rows of 330 bytes fill a 16 KiB leaf with about 50 rows, so
  the log table alone has about 30M leaves. At the limit of 3,500 writes/s of
  one S3 partition ([S3 under production load](s3-production-load.md)), the
  delete takes hours.
- If the child keys start with the parent ID, the rows of the delete are in
  about 23M / 50, so 460k leaves. The delete takes a few minutes at the limit
  of one partition only if the index keys also start with the parent ID.
  Otherwise the index entries are scattered, and the index writes keep the
  delete at hours.
- If the child tables are split into collections by parent or by time, the
  delete is a collection drop.

### Queues need many key ranges

The two queue-like databases of instance X insert and delete 160 to 230 rows/s
each. With ordered keys, the insert end and the delete end of a queue are two
hot leaves. One database instance gets about 25 CAS/s on one leaf, and
conflicts between database instances make the rate lower. A queue at
230 rows/s fits only if each CAS carries about 10 operations, or if the queue
is sharded over many key ranges.

## Summary

- Instance Y and the small instances like it cost 1.1 to 20 times less on
  GlassDB, in all three cases.
- Instance X costs at least 1.4 times more on GlassDB, unless commits share
  their CAS and all reads are stale. It costs 14 to 25 times more, or more, if
  its writes take the locked commit and its reads check the backend.
- Instance X also has workloads that GlassDB can't run: the scheduler lock
  rows, and the extraction job if it needs a snapshot.
