# S3 under production load

This page records the request rate, latency, and throttling of warmed S3
buckets under production load. The buckets belong to another system, not to
GlassDB. The data is a reference for the S3 model of the benchmarks
(`s3_delays` in `crates/glassdb-backend/src/middleware/delay.rs`), which comes
from measurements of one client on an unloaded bucket
(`hack/aws-bench/out/backendbench.md`). For contrast, the page also records
how S3 throttled the new key range of a real-S3 benchmark run.

## Source

- The numbers are CloudWatch S3 request metrics for whole buckets, over 7 days
  in November 2026.
- The metrics have a resolution of 1 minute. Bursts shorter than a minute are
  higher than the peaks shown here.
- The metrics count all callers of a bucket. They cannot be split by key
  prefix, by operation latency, or by caller.
- The buckets have served this load for a long time, so S3 has partitioned
  them for it.
- Buckets A to H are the 8 buckets with the most requests. Buckets P and Q are
  smaller buckets with the most `5xx` responses.

## Request rate

The peak is the busiest minute in the 7 days. Bytes per request is the bytes
read and written, divided by all requests, so it is an average over GET, PUT,
HEAD, LIST, and DELETE.

| Bucket | Average req/s | Peak req/s | Bytes per request |
| --- | ---: | ---: | ---: |
| A | 8,421 | 31,141 | 586 KB |
| B | 5,848 | 19,880 | 730 KB |
| C | 3,961 | 10,041 | 387 KB |
| D | 3,351 | 19,380 | 462 KB |
| E | 941 | 4,036 | 1.1 MB |
| F | 837 | 5,357 | 4.9 MB |
| G | 827 | 5,142 | 2.7 MB |
| H | 805 | 6,897 | 4.5 MB |
| P | 458 | 2,743 | 389 KB |
| Q | 452 | 9,612 | 955 KB |

Most requests of bucket P are PUT.

## Latency

CloudWatch reports two latencies for each request:

- First-byte latency: from the receipt of the request to the first byte of
  the response. It is the time in S3.
- Total latency: from the first byte received to the last byte sent. It
  includes the transfer, so it grows with the object size and with slow
  clients.

Both are measured inside S3, without the network between the client and S3.
The averages are over the 7 days. The p99 columns are the mean of the p99 of
each minute, not the p99 of the 7 days.

| Bucket | First byte, average | First byte, p99 | Total, average | Total, p99 | Total, p99 of the worst minute |
| --- | ---: | ---: | ---: | ---: | ---: |
| A | 25 ms | 94 ms | 30 ms | 194 ms | 2,535 ms |
| B | 28 ms | 113 ms | 35 ms | 233 ms | 3,745 ms |
| C | 26 ms | 88 ms | 31 ms | 212 ms | 7,814 ms |
| D | 22 ms | 74 ms | 26 ms | 161 ms | 893 ms |
| E | 29 ms | 118 ms | 38 ms | 317 ms | 5,401 ms |
| F | 50 ms | 245 ms | 112 ms | 683 ms | 3,615 ms |
| G | 50 ms | 139 ms | 81 ms | 481 ms | 12,272 ms |
| H | 60 ms | 244 ms | 125 ms | 829 ms | 7,457 ms |

The first-byte latency of the worst minute is below 1 s for all 8 buckets.

## Throttling

S3 throttles a request with `503 SlowDown`. CloudWatch counts it in `5xx`
together with other server errors, so a `5xx` count is an upper bound for the
throttled requests.

- Over all buckets of the system, 0.010% of the requests got a `5xx`.
- Buckets B, P, and Q have 98% of all `5xx` responses.
- Bucket A has at most 0.001% `5xx`, although it has the highest peak rate.

| Bucket | `5xx` in 7 days | `5xx` rate | `5xx` in the worst minute | Throttling confirmed |
| --- | ---: | ---: | ---: | --- |
| B | 209,865 | 0.006% | 61,397 | No |
| P | 1,493,000 | 0.54% | 5,225 | No |
| Q | 120,525 | 0.04% | 13,538 | Yes |

- Bucket B gets bursts of `5xx` at the same time of day, on 3 of the 7 days.
  In the largest burst, 169,507 of 22.5 million requests in one hour got a
  `5xx` (0.75%), at an average of 6,250 req/s in that hour.
- Bucket P gets `5xx` all the time: about 9,000 an hour on average, and up to
  26,600. Its average rate is 458 req/s, below the documented limit of one
  prefix (5,500 GET and 3,500 PUT per second).
- For bucket Q, the client logs `503` with "Please reduce your request rate"
  on PUT and DELETE, and retries after a delay.

## Throttling of a new key range in the benchmark

The `workers` experiment ran on real S3 in November 2026, from one EC2
instance in `us-east-1` (`hack/aws-bench`). Its setup:

- Each run writes its keys under new database names, so S3 sees a key range
  that it has not partitioned.
- The cells run 5 database instances with 5 collections each, and the
  `low-conflict` workload. Each worker count continues on the storage of the
  count before it.
- Reads use the standard retryer of the SDK, with 10 attempts and backoff from
  25 ms to 1 s. The engine retries an unavailable read 5 more times.
- A cell measures after its warm-up becomes quiet, or after 180 s. The warm-up
  counts the splits and merges of the tree and the throttled S3 attempts.

After the first cell, the warm-up never became quiet. From 20 workers, the
tree did not split, so all changes at the end of a warm-up were throttled
attempts:

| Workers per shape | Warm-up | Changes per second at the end |
| ---: | ---: | ---: |
| 1 | 29 s, quiet | 0.2 |
| 10 | 180 s | 232 |
| 20 | 180 s | 596 |
| 30 | 180 s | 757 |
| 40 | 180 s | 875 |
| 50 | 180 s | 1,030 |
| 60 | 180 s | 1,287 |
| 70 | 180 s | 1,256 |
| 80 | 180 s | 1,644 |
| 90 | 180 s | 1,616 |
| 100 | 180 s | 1,961 |
| 110 | 180 s | 1,868 |
| 120 | stopped after 149 s | 2,081 |

- S3 throttled the key range for about 40 minutes, from the cell with 10
  workers to the cell with 120, in every cell. The throttled attempts grew by
  about 20 per second for each worker per shape.
- 1,455 reads were unavailable after all retries, and the benchmark retried
  their transactions. The reads were `ReadIfModified` of 700 different node
  objects, spread evenly over the 5 collections.
- At 120 workers, one transaction was unavailable on 10 retries in a row, and
  the run stopped.

An earlier run of the same grid used the adaptive retryer of the SDK, which
slows the whole client after a throttle. It completed. The cells with 30 and
with 60 to 200 workers per shape served 3,300 to 4,070 writes and 2,200 to
5,700 reads per second, so 5,600 to 9,800 requests per second in all. The
cells with 20, 40, and 50 workers stalled, at fewer than 200 reads per
second. That is about the limit
of one prefix (5,500 GET and 3,500 PUT per second), although the keys were in
25 collections.

## Comparison with the benchmark data

The model and `backendbench` use objects of 1 KiB to 1 MiB, and measure at the
client.

| Source | Read average | Read p99 | p99 / average |
| --- | ---: | ---: | ---: |
| `backendbench`, read of 1 KiB, one client | 23.6 ms | 35.4 ms | 1.5 |
| `s3_delays` read (24 ms, standard deviation 5 ms) | 24 ms | 38 ms | 1.6 |
| Buckets A to E, first byte | 22 to 29 ms | 74 to 118 ms | 3.4 to 4.1 |

- The average first-byte latency of the production buckets is the average read
  latency of the model.
- The p99 of the production buckets is 3.4 to 4.1 times their average. The p99
  of the model is 1.6 times its average.
- The production buckets serve up to 31,141 req/s with at most 0.006% `5xx`.
  The heaviest real-S3 benchmark cell asks for about 10,000 req/s. On a new key
  range, S3 throttled from about 8,000 req/s (10 workers per shape) and did
  not partition the range within 40 minutes.
- A bucket can get a steady `5xx` rate of 0.54% at a load below the limit of
  one prefix (bucket P).

The production averages mix all operations and objects of hundreds of
kilobytes, so compare the ratios, not the milliseconds.
