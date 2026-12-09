# Click-stream example (basic)

A short click-stream pipeline on GlassDB, with real-time rollups and an
archive. It counts each click exactly once, at a low load. For a version
that keeps up with a high load, see [`clickstream`](../clickstream).

The pipeline has three write transactions:

- A producer writes each micro-batch of clicks into the collection `hot`.
- The consumer moves micro-batches from `hot` to `staged`, and adds their
  clicks to the rollups, in one transaction.
- The archiver waits until 2,000 micro-batches are in `staged`, and writes
  them to one file, outside any transaction. Then one transaction deletes them
  from `staged`, and adds the file to the manifest. When the streams stop, the
  archiver writes the micro-batches that remain to one smaller file.

A cursor for each stream lets the consumer drop a copy of a micro-batch that
a producer sends again after a crash.

## Run it

```bash
cargo run --release -p glassdb-example-clickstream-basic -- --streams 100 --seconds 90
```

The demo runs on an in-memory backend with the S3 latency model. It has one
producer instance and one consumer. Each stream sends a micro-batch every
10 s on average. At 100 streams, the click-to-rollup lag is 0.37 s at p50 and
1.7 s at p99. At 10,000 streams, the consumer falls behind. The
[`clickstream` README](../clickstream/README.md#compare-with-the-basic-example)
compares the two examples.
