# Click-stream example

A click-stream pipeline on GlassDB, with real-time rollups and a Parquet
archive. It counts each click exactly once, at a high load. For a shorter
version for a low load, see [`clickstream-basic`](../clickstream-basic).

## Design

Each piece of data has one writer, and the data that changes stays small.
Each stage reads, then writes in one small transaction:

- Each producer instance writes micro-batches only into its own collections,
  one for each minute, in segments of 1 s. When a segment's second ends and
  all its micro-batches are acknowledged, the producer closes the segment, and
  the segment does not change again.
- A consumer reads closed segments in read-only transactions, so it never
  writes the data of a producer. Then one transaction adds the clicks to the
  rollups and moves the progress of the producer, so each click counts once.
  Consumers that race for the same segments conflict only on that progress key.
- The archiver writes 3,000 consumed micro-batches at a time to a Parquet
  file, outside any transaction. Then one transaction adds the file to the
  manifest. At the end of a minute, the archiver writes the micro-batches that
  remain to a smaller file, and drops the collection of that minute.
- The compactor merges small files of the manifest into one larger file. Then
  one transaction replaces the small files with the larger one in the
  manifest. It deletes a small file 30 s later, because a query on a stale view
  can still read it.
- A click that a producer sends again after a crash keeps its ID. The consumer
  and the archiver skip copies of an ID that they took already.

A query of the whole pipeline is one read-only transaction on a stale view. It
reads the manifest, the micro-batches that wait, and the rollups at one point in
time. The producers write faster than such a query can read, so the view falls
back to a snapshot. The query does not need to avoid the data that changes, or to
split its reads.

## Run it

```bash
cargo run --release -p glassdb-example-clickstream -- --seconds 90
```

The demo runs on an in-memory backend with the S3 latency model. It has 4
producer instances and 4 consumers, and sends clicks for 90 s. Each stream
sends a micro-batch every 10 s on average. Every second, a query reads the whole
pipeline on a view with a bound of 5 s, and checks that the rollups count each
click once.

## Compare with the basic example

These numbers come from 90 s runs of both demos. The `clickstream` numbers are
from three runs, with the queries of the whole pipeline.

| | Basic, 100 streams | Basic, 10,000 streams | `clickstream`, 10,000 streams |
|---|---|---|---|
| Micro-batches acknowledged | 863 | 86,629 | 86,936 to 86,966 |
| Click-to-rollup lag, p50 and p99 | 0.37 s and 1.7 s | Grows without bound | 1.7 to 1.8 s, and 2.9 to 3.4 s |
| Producer writes to object storage for each micro-batch | 1.74 | Not measured: the run did not finish | 1.22 to 1.24 |
| Archive files | 1, of 8,781 clicks | Not measured: the run did not finish | 8 to 13, of 70,000 to 114,000 clicks on average |

At 10,000 streams, the basic consumer took about 70 micro-batches per second,
against about 960 that the producer sent. When the streams stopped, it had
taken 5,200 of 86,629, and 120 s later it had taken 14,400. The `clickstream`
example changes these things:

- The basic consumer scans `hot` while the producer adds keys to it, so the
  validation of the scan fails often, and the transaction runs again. At 100
  streams, it ran again 318 times. A `clickstream` consumer reads only closed
  segments, which do not change.
- In the basic example, the producer and the consumer write the same leaves
  of `hot`. A `clickstream` producer instance is the only writer of its
  collections.
- The basic example has one consumer. `clickstream` consumers share the
  producers, and take over the segments of a consumer that falls behind.
- A large read of a stage in `clickstream` reads only data that does not change.
  A key that other transactions write is read in a small transaction.
