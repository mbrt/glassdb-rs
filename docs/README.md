# GlassDB documentation

Current documentation has four owners:

| Area | Content | Lifecycle |
| --- | --- | --- |
| [`principles.md`](principles.md) | Design principles that every change must respect. | Changed only by an explicit decision. |
| [`architecture.md`](architecture.md) | High-level current architecture and responsibility ownership. | Updated with the implementation. |
| [`adr/`](adr/) | Significant decisions, their reasons, and trade-offs. | Frozen after acceptance, except for status and links to newer ADRs. |
| [`guides/`](guides/) | Maintainer procedures and focused technical guidance. | Updated with the related workflow. |

## Architecture

[`architecture.md`](architecture.md) describes the current system. Exact
interfaces and behavior remain owned by code and tests.

## Decision records

ADRs use three-digit sequential numbers and
[`adr/000-template.md`](adr/000-template.md). Add one only for a significant,
hard-to-reverse trade-off whose reason is not evident from the code.

ADRs are frozen once accepted, except for their `Status` and links to
superseding ADRs.

ADR identifiers are never reused after assignment. Gaps can remain when a
proposal is retired or work develops on another branch.

## Guides

- [`guides/caching.md`](guides/caching.md) describes reusable currentness
  evidence in `CachedStore`.
- [`guides/storage-consistency.md`](guides/storage-consistency.md) gives the
  correctness rules for timeline and observation types.
- [`guides/time.md`](guides/time.md) describes the types of time, what each one
  is for, and why they are separate.
- [`guides/releasing.md`](guides/releasing.md) describes the release process.
- [`guides/change-standards.md`](guides/change-standards.md) gives the standards
  that every change must meet, for authors and reviewers.
- [`guides/interface-design.md`](guides/interface-design.md) describes how to
  design deep modules and where to put seams.
- [`guides/perf.md`](guides/perf.md) records performance-affecting changes.
- [`guides/debugging.md`](guides/debugging.md) describes the event logs and
  the probes that show what the engine does.
- [`guides/s3-production-load.md`](guides/s3-production-load.md) records the
  request rate, latency, and throttling of warmed S3 buckets under production
  load, as a reference for the S3 model of the benchmarks.
- [`guides/postgres-production-load.md`](guides/postgres-production-load.md)
  records the load of two production Postgres instances, and compares their
  cost and limits with GlassDB on S3.
- [`guides/testing-dst.md`](guides/testing-dst.md) describes deterministic
  simulation testing and its trade-offs.
- [`guides/formal-model.md`](guides/formal-model.md) describes the TLA+ model of
  the record lifecycle, its bounds, and how to run it.
