use std::error::Error;
use std::sync::Arc;
use std::time::Duration;

use aws_smithy_runtime_api::client::http::SharedHttpClient;
use clap::Args;
use glassdb::backend::memory::MemoryBackend;
use glassdb::middleware::{DelayBackend, DelayOptions, RateLimit, gcs_delays, s3_delays};
use glassdb::s3::{FakeS3, FakeS3Options, tuned_http_client};
use glassdb_backend::Backend;

use crate::attempts::AttemptCounter;

#[derive(Clone, Args)]
pub(super) struct Options {
    /// Storage backend. The cloud backends use the bucket named by $BUCKET.
    #[arg(long, default_value = "memory", value_parser = ["memory", "gcs", "s3", "fakes3"])]
    backend: String,
    /// Cloud latency profile simulated by memory and fakes3.
    #[arg(long, default_value = "s3", value_parser = ["gcs", "s3"])]
    delays: String,
    /// Vary simulated provider latency around its mean. In virtual time, also
    /// vary the model time that stands for the CPU work of each transaction.
    #[arg(long, default_value_t = true, action = clap::ArgAction::Set)]
    pub(super) latency_jitter: bool,
    /// Enable simulated per-object and per-prefix throttling.
    #[arg(long, default_value_t = true, action = clap::ArgAction::Set)]
    enable_throttling: bool,
    /// Override the simulated prefix partition depth; zero uses the profile.
    #[arg(long, default_value_t = 0)]
    prefix_depth: usize,
    /// S3 connection-pool strategy. `churn` applies only to fakes3.
    #[arg(long, default_value = "tuned", value_parser = ["default", "tuned", "churn"])]
    http_pool: String,
}

pub(super) enum Factory {
    Memory(DelayOptions),
    Gcs {
        bucket: String,
    },
    S3 {
        client: aws_sdk_s3::Client,
        bucket: String,
        attempts: AttemptCounter,
        _fake: Option<FakeS3>,
    },
}

impl Options {
    pub(super) async fn initialize(&self) -> Result<Factory, Box<dyn Error>> {
        match self.backend.as_str() {
            "memory" => Ok(Factory::Memory(self.delay_profile()?)),
            "gcs" => Ok(Factory::Gcs {
                bucket: required_env("BUCKET")?,
            }),
            "s3" => {
                let mut loader = aws_config::defaults(aws_config::BehaviorVersion::latest());
                if self.http_pool == "tuned" {
                    loader = loader.http_client(tuned_http_client());
                }
                let config = loader.load().await;
                let attempts = AttemptCounter::default();
                let client = aws_sdk_s3::Client::from_conf(
                    aws_sdk_s3::config::Builder::from(&config)
                        .interceptor(attempts.clone())
                        .build(),
                );
                Ok(Factory::S3 {
                    client,
                    bucket: required_env("BUCKET")?,
                    attempts,
                    _fake: None,
                })
            }
            "fakes3" => self.initialize_fakes3().await,
            other => Err(format!("unknown backend {other:?}").into()),
        }
    }

    pub(super) fn label(&self) -> &str {
        &self.backend
    }

    /// Returns the options, for the result.
    pub(super) fn describe(&self) -> serde_json::Value {
        serde_json::json!({
            "backend": self.backend,
            "delays": self.delays,
            "latencyJitter": self.latency_jitter,
            "enableThrottling": self.enable_throttling,
            "prefixDepth": self.prefix_depth,
            "httpPool": self.http_pool,
        })
    }

    /// Returns whether the backend runs in this process: `memory` or `fakes3`.
    pub(super) fn is_synthetic(&self) -> bool {
        matches!(self.backend.as_str(), "memory" | "fakes3")
    }

    /// Checks that the options can run on virtual time.
    ///
    /// Only the memory backend has no operating-system waits that the virtual
    /// clock would skip.
    pub(super) fn check_virtual_time(&self) -> Result<(), Box<dyn Error>> {
        if self.backend != "memory" {
            return Err("--time=virtual needs --backend=memory".into());
        }
        Ok(())
    }

    fn delay_profile(&self) -> Result<DelayOptions, Box<dyn Error>> {
        let mut delays = match self.delays.as_str() {
            "gcs" => gcs_delays(),
            "s3" => s3_delays(),
            other => return Err(format!("unknown delay profile {other:?}").into()),
        };
        if !self.latency_jitter {
            for latency in delays.latency.latencies_mut() {
                latency.std_dev = Duration::ZERO;
            }
        }
        if !self.enable_throttling {
            delays.rate_limits.same_obj_write_ps = RateLimit::Unlimited;
            delays.rate_limits.prefix_read_ps = RateLimit::Unlimited;
            delays.rate_limits.prefix_write_ps = RateLimit::Unlimited;
        }
        if self.prefix_depth > 0 {
            delays.rate_limits.prefix_depth = self.prefix_depth;
        }
        Ok(delays)
    }

    async fn initialize_fakes3(&self) -> Result<Factory, Box<dyn Error>> {
        let delays = self.delay_profile()?;
        let fake = FakeS3::start_with(FakeS3Options {
            latency: Some(delays.latency),
            ..FakeS3Options::default()
        })
        .await;
        let mut config = fake.client_config();
        if let Some(client) = fake_http_client(&self.http_pool) {
            config = config.http_client(client);
        }
        let attempts = AttemptCounter::default();
        Ok(Factory::S3 {
            client: aws_sdk_s3::Client::from_conf(config.interceptor(attempts.clone()).build()),
            bucket: "bench".to_string(),
            attempts,
            _fake: Some(fake),
        })
    }
}

impl Factory {
    /// Creates an independent middleware instance over the selected storage.
    pub(super) fn backend(&self) -> Arc<dyn Backend> {
        match self {
            Factory::Memory(delays) => delayed(Arc::new(MemoryBackend::new()), *delays),
            Factory::Gcs { bucket } => Arc::new(glassdb::gcs::GcsBackend::new(bucket.clone())),
            Factory::S3 { client, bucket, .. } => {
                Arc::new(glassdb::s3::S3Backend::new(client.clone(), bucket.clone()))
            }
        }
    }

    /// Returns the counter of the S3 client's attempts, or none when the
    /// storage is not S3.
    pub(super) fn attempts(&self) -> Option<AttemptCounter> {
        match self {
            Factory::S3 { attempts, .. } => Some(attempts.clone()),
            Factory::Memory(_) | Factory::Gcs { .. } => None,
        }
    }

    /// Creates an empty storage whose state can be forked, or none when the
    /// selected storage cannot fork.
    pub(super) fn forkable(&self) -> Option<ForkableBackend> {
        match self {
            Factory::Memory(delays) => Some(ForkableBackend {
                memory: Arc::new(MemoryBackend::new()),
                delays: *delays,
            }),
            Factory::Gcs { .. } | Factory::S3 { .. } => None,
        }
    }
}

/// A simulated storage whose state can be copied into independent storages.
pub(super) struct ForkableBackend {
    memory: Arc<MemoryBackend>,
    delays: DelayOptions,
}

impl ForkableBackend {
    /// Returns a backend over this storage with the simulated provider delays.
    pub(super) fn backend(&self) -> Arc<dyn Backend> {
        delayed(self.memory.clone(), self.delays)
    }

    /// Returns an independent storage that starts with the current state.
    pub(super) fn fork(&self) -> ForkableBackend {
        ForkableBackend {
            memory: Arc::new(self.memory.fork()),
            delays: self.delays,
        }
    }

    /// Returns the storage without the simulated provider delays, for reads
    /// that are not part of the load.
    pub(super) fn undelayed(&self) -> &MemoryBackend {
        &self.memory
    }
}

/// Wraps `memory` in its own delay model, so that its rate limits do not
/// depend on traffic to other storages.
fn delayed(memory: Arc<MemoryBackend>, delays: DelayOptions) -> Arc<dyn Backend> {
    Arc::new(DelayBackend::new(memory, delays).expect("generated delay profile is valid"))
}

fn fake_http_client(pool: &str) -> Option<SharedHttpClient> {
    match pool {
        "default" => None,
        "churn" => Some(plaintext_http_client(Some(Duration::from_millis(1)))),
        _ => Some(plaintext_http_client(Some(Duration::from_secs(90)))),
    }
}

fn plaintext_http_client(pool_idle_timeout: Option<Duration>) -> SharedHttpClient {
    aws_smithy_http_client::Builder::new()
        .pool_idle_timeout(pool_idle_timeout)
        .build_http()
}

fn required_env(name: &str) -> Result<String, Box<dyn Error>> {
    match std::env::var(name) {
        Ok(value) if !value.is_empty() => Ok(value),
        _ => Err(format!("environment variable ${name} is required").into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;
    use glassdb_backend::BackendError;

    #[tokio::test(start_paused = true)]
    async fn fixed_latency_keeps_backend_waits_and_throttling() -> Result<(), Box<dyn Error>> {
        let cli =
            crate::Cli::try_parse_from(["perfbench", "--delays=gcs", "--latency-jitter=false"])?;
        let backend = cli.backend.initialize().await?.backend();
        let revision = backend.write_if_not_exists("db/key", vec![7]).await?;
        let mut elapsed = Vec::new();
        for _ in 0..2 {
            let start = tokio::time::Instant::now();
            assert_eq!(backend.read("db/key").await?.contents, vec![7]);
            elapsed.push(start.elapsed());
        }
        assert_eq!(elapsed[0], elapsed[1]);
        // The timer rounds a sleep up to the next millisecond.
        let read = gcs_delays().latency.read.mean;
        assert!(elapsed[0] >= read, "{elapsed:?}");
        assert!(elapsed[0] <= read + Duration::from_millis(1), "{elapsed:?}");

        // The object limiter admits an initial burst. Check the next window
        // after that burst has used more than its one-write-per-second budget.
        let revision = backend.write_if("db/key", vec![8], &revision).await?;
        let revision = backend.write_if("db/key", vec![9], &revision).await?;
        tokio::time::advance(Duration::from_secs(1)).await;
        let start = tokio::time::Instant::now();
        backend.write_if("db/key", vec![10], &revision).await?;
        assert!(start.elapsed() >= Duration::from_millis(500));
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn fakes3_counts_the_attempts_of_its_client() -> Result<(), Box<dyn Error>> {
        let cli = crate::Cli::try_parse_from(["perfbench", "--backend=fakes3"])?;
        let factory = cli.backend.initialize().await?;
        let counter = factory.attempts().expect("fakes3 counts its attempts");
        let start = counter.snapshot();
        let backend = factory.backend();
        let revision = backend.write_if_not_exists("db/key", vec![7]).await?;
        assert!(
            backend
                .write_if_not_exists("db/key", vec![8])
                .await
                .is_err()
        );
        let unchanged = backend.read_if_modified("db/key", &revision).await;
        assert!(matches!(unchanged, Err(BackendError::Precondition)));

        let counts = counter.snapshot() - start;
        assert_eq!(counts.writes.attempts, 2);
        assert_eq!(counts.reads.attempts, 1);
        Ok(())
    }
}
