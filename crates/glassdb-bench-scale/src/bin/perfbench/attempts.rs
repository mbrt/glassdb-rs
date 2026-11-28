//! Counts the HTTP attempts of the S3 client by their outcome. The SDK retries
//! reads, and the backend retries conditional writes, without a trace in the
//! backend operations, so these counts show the throttles and the retries of a
//! cell.

use std::ops::Sub;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use aws_sdk_s3::config::interceptors::FinalizerInterceptorContextRef;
use aws_sdk_s3::config::{ConfigBag, Intercept, RuntimeComponents};
use aws_sdk_s3::error::BoxError;
use aws_smithy_runtime_api::client::orchestrator::Metadata;
use serde::Serialize;

/// The attempts of reads (the operations `Get*`, `Head*`, and `List*`) and of
/// writes (all other operations).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub(crate) struct AttemptCounts {
    pub(crate) reads: Outcomes,
    pub(crate) writes: Outcomes,
}

/// The attempts of one kind of request, by outcome.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Outcomes {
    /// All attempts, the first attempt of each request included.
    pub(crate) attempts: u64,
    /// Responses `503` and `429`.
    pub(crate) throttled: u64,
    /// Responses `409` (`ConditionalRequestConflict`).
    pub(crate) conflicts: u64,
    /// Other `5xx` responses.
    pub(crate) server_errors: u64,
    /// Attempts without a response: timeouts and connection failures.
    pub(crate) no_response: u64,
}

impl Sub for Outcomes {
    type Output = Outcomes;

    fn sub(self, start: Outcomes) -> Outcomes {
        Outcomes {
            attempts: self.attempts - start.attempts,
            throttled: self.throttled - start.throttled,
            conflicts: self.conflicts - start.conflicts,
            server_errors: self.server_errors - start.server_errors,
            no_response: self.no_response - start.no_response,
        }
    }
}

impl Sub for AttemptCounts {
    type Output = AttemptCounts;

    fn sub(self, start: AttemptCounts) -> AttemptCounts {
        AttemptCounts {
            reads: self.reads - start.reads,
            writes: self.writes - start.writes,
        }
    }
}

/// The interceptor that counts the attempts of every request of the client
/// that it is installed on. The clones share the counts.
#[derive(Debug, Clone, Default)]
pub(crate) struct AttemptCounter {
    reads: Arc<Counters>,
    writes: Arc<Counters>,
}

#[derive(Debug, Default)]
struct Counters {
    attempts: AtomicU64,
    throttled: AtomicU64,
    conflicts: AtomicU64,
    server_errors: AtomicU64,
    no_response: AtomicU64,
}

impl Counters {
    fn record(&self, status: Option<u16>) {
        self.attempts.fetch_add(1, Ordering::Relaxed);
        let outcome = match status {
            None => &self.no_response,
            Some(429 | 503) => &self.throttled,
            Some(409) => &self.conflicts,
            Some(500..=599) => &self.server_errors,
            Some(_) => return,
        };
        outcome.fetch_add(1, Ordering::Relaxed);
    }

    fn snapshot(&self) -> Outcomes {
        Outcomes {
            attempts: self.attempts.load(Ordering::Relaxed),
            throttled: self.throttled.load(Ordering::Relaxed),
            conflicts: self.conflicts.load(Ordering::Relaxed),
            server_errors: self.server_errors.load(Ordering::Relaxed),
            no_response: self.no_response.load(Ordering::Relaxed),
        }
    }
}

impl AttemptCounter {
    /// Returns the counts since the client was built.
    pub(crate) fn snapshot(&self) -> AttemptCounts {
        AttemptCounts {
            reads: self.reads.snapshot(),
            writes: self.writes.snapshot(),
        }
    }

    fn record(&self, operation: &str, status: Option<u16>) {
        let read = ["Get", "Head", "List"]
            .iter()
            .any(|prefix| operation.starts_with(prefix));
        let counters = if read { &self.reads } else { &self.writes };
        counters.record(status);
    }
}

impl Intercept for AttemptCounter {
    fn name(&self) -> &'static str {
        "AttemptCounter"
    }

    fn read_after_attempt(
        &self,
        context: &FinalizerInterceptorContextRef<'_>,
        _runtime_components: &RuntimeComponents,
        cfg: &mut ConfigBag,
    ) -> Result<(), BoxError> {
        // The request has left the context when it was sent, so the operation
        // name tells reads from writes.
        let operation = cfg.load::<Metadata>().map_or("", Metadata::name);
        let status = context
            .response()
            .map(|response| response.status().as_u16());
        self.record(operation, status);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use aws_sdk_s3::config::retry::RetryConfig;
    use glassdb::s3::{FakeS3, S3Backend};
    use glassdb_backend::Backend;

    use super::*;

    // A throttled read through the client counts in `throttled`, and its retry
    // in `attempts`.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_client_counts_a_throttled_read() {
        let fake = FakeS3::start().await;
        let counter = AttemptCounter::default();
        let client = aws_sdk_s3::Client::from_conf(
            fake.client_config().interceptor(counter.clone()).build(),
        );
        let backend = S3Backend::builder(client, "test")
            .retry_config(RetryConfig::standard().with_max_attempts(3))
            .build();
        backend
            .write_if_not_exists("k", b"v".to_vec())
            .await
            .unwrap();
        let start = counter.snapshot();

        // The next request, of any method, is the read.
        fake.set_slowdown(1, None);
        backend.read("k").await.unwrap();

        let counts = counter.snapshot() - start;
        assert_eq!(
            counts.reads,
            Outcomes {
                attempts: 2,
                throttled: 1,
                ..Outcomes::default()
            }
        );
    }

    #[test]
    fn records_each_outcome_by_kind() {
        let counter = AttemptCounter::default();
        let start = counter.snapshot();
        for (operation, status) in [
            ("GetObject", Some(200)),
            ("ListObjectsV2", Some(503)),
            ("HeadObject", Some(304)),
            ("PutObject", Some(409)),
            ("PutObject", Some(429)),
            ("DeleteObject", Some(500)),
            ("PutObject", None),
        ] {
            counter.record(operation, status);
        }
        let counts = counter.snapshot() - start;
        assert_eq!(
            counts.reads,
            Outcomes {
                attempts: 3,
                throttled: 1,
                ..Outcomes::default()
            }
        );
        assert_eq!(
            counts.writes,
            Outcomes {
                attempts: 4,
                throttled: 1,
                conflicts: 1,
                server_errors: 1,
                no_response: 1,
            }
        );
    }
}
