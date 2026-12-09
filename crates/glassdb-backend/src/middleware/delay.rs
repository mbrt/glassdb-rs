//! A [`Backend`] decorator that simulates network latency and per-object write
//! rate limiting. Ported from the Go `middleware.DelayBackend`.

use std::collections::HashMap;
use std::convert::Infallible;
use std::num::{NonZeroU32, NonZeroUsize};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use glassdb_concurr::entropy;
use glassdb_concurr::rt::{self, Instant};
use rand::{RngExt, TryRng};

use crate::{Backend, BackendError, ListCursor, ListLimit, ListPage, ReadReply, Revision};

use super::latency::{Lognormal, LognormalError};

/// Typical latency values observed with Google Cloud Storage. There is no
/// measurement of unchanged reads and failed writes, so they take the latency
/// of a read and of a write.
pub fn gcs_delays() -> DelayOptions {
    let read = Latency::new(57, 7);
    let write = Latency::new(70, 15);
    DelayOptions {
        latency: ProviderLatencyProfile {
            read,
            read_unchanged: read,
            write,
            write_failed: write,
            list: Latency::new(10, 3),
        },
        rate_limits: WriteRateLimits {
            same_obj_write_ps: RateLimit::PerSecond(NonZeroU32::new(1).unwrap()),
            same_obj_write_retry_delay: Duration::from_millis(140),
            // GCS has no documented per-prefix request-rate limit, so the
            // prefix limiter is disabled.
            prefix_read_ps: RateLimit::Unlimited,
            prefix_write_ps: RateLimit::Unlimited,
            prefix_depth: 0,
            prefix_retries: ThrottleRetries::none(),
        },
    }
}

/// Typical latency values for Amazon S3 Standard accessed in-region. Each
/// lognormal has the p50 and the p90 of the requests of 1 KiB that
/// `backendbench` measured from EC2 in us-east-1
/// (`hack/aws-bench/out/backendbench.md`). Above the p90, the model is faster
/// than S3: its p99 of a write is about 50 ms, and S3 measured 68 ms.
///
/// Unlike GCS, S3 has no per-object write limit; throughput scales per prefix.
/// `same_obj_write_ps` is therefore set high so the per-object limiter never
/// binds, and the per-prefix request-rate limit is modeled separately via
/// `prefix_read_ps` / `prefix_write_ps` / `prefix_depth`. AWS documents 11,000
/// GET/HEAD and 3,500 PUT/COPY/POST/DELETE requests per second per partitioned
/// prefix, before S3 returns `503 SlowDown`. The model rejects a request over
/// the limit, and retries it as `S3Backend` does
/// ([`ThrottleRetries::s3_client`]).
///
/// S3 documents no partition boundary, and it partitions a prefix further under
/// sustained load. Depth 3 gives each collection (`db/_c/<collection>`) and each
/// first symbol of a transaction ID (`db/_t/<symbol>`) its own partition, the
/// granularity that S3 reaches under a sustained load on these prefixes. So
/// depth 3 models a warmed bucket, not the write limit of a new key range.
pub fn s3_delays() -> DelayOptions {
    DelayOptions {
        latency: ProviderLatencyProfile {
            read: Latency::new(24, 5),
            read_unchanged: Latency::new(10, 2),
            write: Latency::new(41, 4),
            write_failed: Latency::new(22, 3),
            list: Latency::new(15, 2),
        },
        rate_limits: WriteRateLimits {
            same_obj_write_ps: RateLimit::PerSecond(NonZeroU32::new(3500).unwrap()),
            same_obj_write_retry_delay: Duration::from_millis(110),
            prefix_read_ps: RateLimit::PerSecond(NonZeroU32::new(11_000).unwrap()),
            prefix_write_ps: RateLimit::PerSecond(NonZeroU32::new(3500).unwrap()),
            prefix_depth: 3,
            prefix_retries: ThrottleRetries::s3_client(),
        },
    }
}

/// The mean and standard deviation of an operation's duration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Latency {
    pub mean: Duration,
    pub std_dev: Duration,
}

/// The latency of each outcome of a provider request.
///
/// The provider applies a request part of the way into its latency. A
/// simulated request waits for a lead first: half the mean of the fast outcome
/// of its kind (`read_unchanged` for a read, `write_failed` for a write, and
/// `list` for a list). Then it runs, and it waits for the rest of the latency
/// of its outcome.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProviderLatencyProfile {
    /// A read that returns an object, or that finds no object.
    pub read: Latency,
    /// A conditional read of an object that did not change (`304`).
    pub read_unchanged: Latency,
    /// A write or a delete that applies.
    pub write: Latency,
    /// A conditional write or delete whose precondition fails (`412`).
    pub write_failed: Latency,
    /// One page of a list.
    pub list: Latency,
}

impl ProviderLatencyProfile {
    /// Returns a profile with zero latency for every provider operation.
    pub fn zero() -> Self {
        let zero = Latency::new(0, 0);
        Self {
            read: zero,
            read_unchanged: zero,
            write: zero,
            write_failed: zero,
            list: zero,
        }
    }

    /// Returns the outcome latencies as one sampler for each kind of request.
    pub fn samplers(&self) -> Result<RequestLatencies, LognormalError> {
        Ok(RequestLatencies {
            read: OutcomeLatency::new(self.read, self.read_unchanged)?,
            write: OutcomeLatency::new(self.write, self.write_failed)?,
            list: OutcomeLatency::new(self.list, self.list)?,
        })
    }

    /// Returns each latency of the profile, for a change of all of them.
    pub fn latencies_mut(&mut self) -> [&mut Latency; 5] {
        [
            &mut self.read,
            &mut self.read_unchanged,
            &mut self.write,
            &mut self.write_failed,
            &mut self.list,
        ]
    }
}

/// The latency samplers of each kind of provider request.
#[derive(Debug, Clone, Copy)]
pub struct RequestLatencies {
    pub read: OutcomeLatency,
    pub write: OutcomeLatency,
    pub list: OutcomeLatency,
}

/// Which result of a provider request sets the rest of its latency.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RequestOutcome {
    /// The request returned or changed an object, or found no object.
    Served,
    /// The precondition of the request was false: a conditional read of an
    /// unchanged object, or a rejected mutation.
    PreconditionFalse,
}

/// The latency of one kind of request: a fixed lead before the provider applies
/// it, and the rest of the latency of its outcome after. The lead is half the
/// mean of a request whose precondition is false, the fast outcome.
#[derive(Debug, Clone, Copy)]
pub struct OutcomeLatency {
    lead: Duration,
    served: Lognormal,
    precondition_false: Lognormal,
}

impl OutcomeLatency {
    fn new(served: Latency, precondition_false: Latency) -> Result<Self, LognormalError> {
        Ok(Self {
            lead: precondition_false.mean / 2,
            served: lognormal(served)?,
            precondition_false: lognormal(precondition_false)?,
        })
    }

    /// Returns the wait before the provider applies the request.
    pub fn lead(&self) -> Duration {
        self.lead
    }

    /// Samples the latency of `outcome`, and returns the part that is left
    /// after the lead.
    pub fn rest<R: rand::Rng + ?Sized>(
        &self,
        outcome: RequestOutcome,
        uniform: &mut R,
    ) -> Duration {
        let distribution = match outcome {
            RequestOutcome::Served => &self.served,
            RequestOutcome::PreconditionFalse => &self.precondition_false,
        };
        let total = secs_f64_or_zero(distribution.sample(uniform) / 1_000.0);
        total.saturating_sub(self.lead)
    }
}

fn lognormal(latency: Latency) -> Result<Lognormal, LognormalError> {
    let mean_ms = latency.mean.as_secs_f64() * 1_000.0;
    let standard_deviation_ms = latency.std_dev.as_secs_f64() * 1_000.0;
    Lognormal::new(mean_ms, standard_deviation_ms)
}

impl Latency {
    /// Builds a [`Latency`] from a mean and standard deviation in milliseconds.
    pub fn new(mean_ms: u64, std_dev_ms: u64) -> Self {
        Latency {
            mean: Duration::from_millis(mean_ms),
            std_dev: Duration::from_millis(std_dev_ms),
        }
    }
}

/// Selects whether an operation is unlimited or capped at a positive rate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RateLimit {
    /// Does not apply rate limiting.
    Unlimited,
    /// Allows the given positive number of operations per second.
    PerSecond(NonZeroU32),
}

/// Configures provider write and shared-prefix request-rate limits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WriteRateLimits {
    /// Caps writes to the same object.
    pub same_obj_write_ps: RateLimit,
    /// Delay before retrying when the same-object write limit is exceeded.
    pub same_obj_write_retry_delay: Duration,
    /// Caps the GET/HEAD/LIST request rate against a shared key prefix,
    /// modeling S3's documented per-prefix request-rate limit. The limiter
    /// rejects a request over the rate, and the request retries as
    /// [`Self::prefix_retries`] sets.
    pub prefix_read_ps: RateLimit,
    /// Caps the PUT/POST/DELETE request rate against a shared key prefix (the
    /// write analog of [`Self::prefix_read_ps`]).
    pub prefix_write_ps: RateLimit,
    /// Selects how many leading `/`-separated path segments form a throttled
    /// prefix, i.e. the partition granularity (depth 1 groups every object
    /// under the database prefix into a single hot partition; depth 2 throttles
    /// each immediate subtree independently). Ignored when both prefix limits
    /// are unlimited.
    pub prefix_depth: usize,
    /// Sets how a client retries a request that a prefix limiter rejects.
    pub prefix_retries: ThrottleRetries,
}

/// The retry policy of a client for each kind of request that a prefix limiter
/// rejects.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ThrottleRetries {
    /// Reads and lists.
    pub read: ClientRetry,
    /// Conditional writes.
    pub write: ClientRetry,
    /// Conditional deletes.
    pub delete: ClientRetry,
}

impl ThrottleRetries {
    /// Returns the policy of `S3Backend`. The SDK retryer retries reads and
    /// lists with full jitter. `S3Backend` retries a conditional write with
    /// the same bounds and no jitter. It does not retry a delete: a throttled
    /// delete is unavailable.
    pub fn s3_client() -> Self {
        let read = ClientRetry {
            max_attempts: NonZeroU32::new(10).unwrap(),
            initial_backoff: Duration::from_millis(25),
            max_backoff: Duration::from_secs(1),
            full_jitter: true,
        };
        Self {
            read,
            write: ClientRetry {
                full_jitter: false,
                ..read
            },
            delete: ClientRetry::none(),
        }
    }

    /// Returns a policy that does not retry a rejected request.
    pub fn none() -> Self {
        Self {
            read: ClientRetry::none(),
            write: ClientRetry::none(),
            delete: ClientRetry::none(),
        }
    }
}

/// How a client retries one kind of rejected request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClientRetry {
    /// The attempts of a request, including the first.
    pub max_attempts: NonZeroU32,
    /// The backoff before the first retry. Each later retry doubles it, up to
    /// [`Self::max_backoff`].
    pub initial_backoff: Duration,
    /// The longest backoff.
    pub max_backoff: Duration,
    /// Makes each backoff a uniform sample between zero and its value.
    pub full_jitter: bool,
}

impl ClientRetry {
    /// Returns a policy with one attempt.
    pub fn none() -> Self {
        Self {
            max_attempts: NonZeroU32::MIN,
            initial_backoff: Duration::ZERO,
            max_backoff: Duration::ZERO,
            full_jitter: false,
        }
    }

    /// Returns the backoff before the given (zero-based) retry.
    fn backoff<R: rand::Rng + ?Sized>(&self, retry: u32, uniform: &mut R) -> Duration {
        let bound = self
            .initial_backoff
            .saturating_mul(1u32.checked_shl(retry).unwrap_or(u32::MAX))
            .min(self.max_backoff);
        if self.full_jitter {
            bound.mul_f64(uniform.random::<f64>())
        } else {
            bound
        }
    }
}

/// Configures simulated provider latency and rate limiting.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DelayOptions {
    pub latency: ProviderLatencyProfile,
    pub rate_limits: WriteRateLimits,
}

/// An invalid combination of delay and rate-limit options.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum DelayOptionsError {
    /// An operation latency cannot form a lognormal distribution.
    #[error("invalid latency: {0}")]
    InvalidLatency(#[from] LognormalError),
    /// A prefix limit was enabled without selecting a prefix.
    #[error("prefix depth must be greater than zero when a prefix rate limit is enabled")]
    ZeroPrefixDepth,
    /// Per-object backoff was enabled without a positive retry delay.
    #[error("object write retry delay must be greater than zero when its rate limit is enabled")]
    ZeroObjectRetryDelay,
}

/// A [`Backend`] decorator that injects simulated network latency, per-object
/// write rate limiting, and per-prefix request-rate ceilings before delegating
/// to the inner backend.
pub struct DelayBackend {
    inner: Arc<dyn Backend>,
    latency: RequestLatencies,
    rlimit: Option<RateLimiter>,
    prefix_reads: Option<PrefixLimiter>,
    prefix_writes: Option<PrefixLimiter>,
    prefix_retries: ThrottleRetries,
}

impl DelayBackend {
    /// Wraps `inner`, simulating the latencies described by `opts`.
    pub fn new(inner: Arc<dyn Backend>, opts: DelayOptions) -> Result<Self, DelayOptionsError> {
        let DelayOptions {
            latency,
            rate_limits,
        } = opts;
        let retry_delay = rate_limits.same_obj_write_retry_delay;
        let rlimit = match rate_limits.same_obj_write_ps {
            RateLimit::Unlimited => None,
            RateLimit::PerSecond(rate) => {
                if retry_delay.is_zero() {
                    return Err(DelayOptionsError::ZeroObjectRetryDelay);
                }
                Some(RateLimiter::new(rate, retry_delay))
            }
        };
        let prefix_reads =
            PrefixLimiter::from_limit(rate_limits.prefix_read_ps, rate_limits.prefix_depth)?;
        let prefix_writes =
            PrefixLimiter::from_limit(rate_limits.prefix_write_ps, rate_limits.prefix_depth)?;
        let latency = latency.samplers()?;

        Ok(DelayBackend {
            inner,
            latency,
            rlimit,
            prefix_reads,
            prefix_writes,
            prefix_retries: rate_limits.prefix_retries,
        })
    }

    /// Runs `request` after the lead of `latency`, and waits for the rest of
    /// the latency of its outcome after it.
    async fn delayed<T>(
        &self,
        latency: &OutcomeLatency,
        request: impl Future<Output = Result<T, BackendError>>,
    ) -> Result<T, BackendError> {
        rt::sleep(latency.lead()).await;
        let result = request.await;
        let outcome = match result {
            Err(BackendError::Precondition) => RequestOutcome::PreconditionFalse,
            _ => RequestOutcome::Served,
        };
        rt::sleep(latency.rest(outcome, &mut ActiveEntropy)).await;
        result
    }

    /// Sends `op` on `path` to the prefix limiter until it is admitted.
    ///
    /// Each rejected attempt takes the latency of a request whose precondition
    /// is false, the fast outcome of `latency`, and waits for the backoff of
    /// `retry`. When the attempts of `retry` run out, the request is
    /// unavailable. Returns at once when `limiter` is disabled.
    async fn admit(
        &self,
        limiter: Option<&PrefixLimiter>,
        retry: &ClientRetry,
        latency: &OutcomeLatency,
        op: &str,
        path: &str,
    ) -> Result<(), BackendError> {
        let Some(limiter) = limiter else {
            return Ok(());
        };
        let attempts = retry.max_attempts.get();
        for attempt in 0..attempts {
            if limiter.try_acquire(path, Instant::now()) {
                return Ok(());
            }
            let rejection = latency.lead()
                + latency.rest(RequestOutcome::PreconditionFalse, &mut ActiveEntropy);
            rt::sleep(rejection).await;
            if attempt + 1 < attempts {
                rt::sleep(retry.backoff(attempt, &mut ActiveEntropy)).await;
            }
        }
        Err(BackendError::Unavailable(format!(
            "{op}({path}): throttled until the retry budget ran out"
        )))
    }

    /// Admits a read or a list of `path` through the read prefix limiter.
    async fn admit_read(
        &self,
        op: &str,
        path: &str,
        latency: &OutcomeLatency,
    ) -> Result<(), BackendError> {
        let retry = &self.prefix_retries.read;
        self.admit(self.prefix_reads.as_ref(), retry, latency, op, path)
            .await
    }

    /// Admits a mutation of `path` through the write prefix limiter.
    async fn admit_write(
        &self,
        op: &str,
        path: &str,
        retry: &ClientRetry,
    ) -> Result<(), BackendError> {
        let latency = &self.latency.write;
        self.admit(self.prefix_writes.as_ref(), retry, latency, op, path)
            .await
    }

    /// Blocks on the object limiter when one is enabled.
    async fn object_write_wait(&self, path: &str) {
        if let Some(l) = &self.rlimit {
            l.wait(path).await;
        }
    }
}

#[async_trait]
impl Backend for DelayBackend {
    async fn read(&self, path: &str) -> Result<ReadReply, BackendError> {
        self.admit_read("Read", path, &self.latency.read).await?;
        self.delayed(&self.latency.read, self.inner.read(path))
            .await
    }

    async fn read_if_modified(
        &self,
        path: &str,
        expected: &Revision,
    ) -> Result<ReadReply, BackendError> {
        self.admit_read("ReadIfModified", path, &self.latency.read)
            .await?;
        self.delayed(
            &self.latency.read,
            self.inner.read_if_modified(path, expected),
        )
        .await
    }

    async fn write_if(
        &self,
        path: &str,
        value: Vec<u8>,
        expected: &Revision,
    ) -> Result<Revision, BackendError> {
        self.admit_write("WriteIf", path, &self.prefix_retries.write)
            .await?;
        self.object_write_wait(path).await;
        self.delayed(
            &self.latency.write,
            self.inner.write_if(path, value, expected),
        )
        .await
    }

    async fn write_if_not_exists(
        &self,
        path: &str,
        value: Vec<u8>,
    ) -> Result<Revision, BackendError> {
        self.admit_write("WriteIfNotExists", path, &self.prefix_retries.write)
            .await?;
        self.object_write_wait(path).await;
        self.delayed(
            &self.latency.write,
            self.inner.write_if_not_exists(path, value),
        )
        .await
    }

    async fn delete_if(&self, path: &str, expected: &Revision) -> Result<(), BackendError> {
        self.admit_write("DeleteIf", path, &self.prefix_retries.delete)
            .await?;
        self.object_write_wait(path).await;
        self.delayed(&self.latency.write, self.inner.delete_if(path, expected))
            .await
    }

    async fn list(
        &self,
        prefix: &str,
        cursor: Option<&ListCursor>,
        limit: ListLimit,
    ) -> Result<ListPage, BackendError> {
        self.admit_read("List", prefix, &self.latency.list).await?;
        self.delayed(&self.latency.list, self.inner.list(prefix, cursor, limit))
            .await
    }
}

struct ActiveEntropy;

impl TryRng for ActiveEntropy {
    type Error = Infallible;

    fn try_next_u32(&mut self) -> Result<u32, Self::Error> {
        let mut bytes = [0; 4];
        entropy::fill_bytes(&mut bytes);
        Ok(u32::from_le_bytes(bytes))
    }

    fn try_next_u64(&mut self) -> Result<u64, Self::Error> {
        let mut bytes = [0; 8];
        entropy::fill_bytes(&mut bytes);
        Ok(u64::from_le_bytes(bytes))
    }

    fn try_fill_bytes(&mut self, bytes: &mut [u8]) -> Result<(), Self::Error> {
        entropy::fill_bytes(bytes);
        Ok(())
    }
}

/// A per-object token-bucket rate limiter. Mirrors the Go `rateLimiter`,
/// including its use of model monotonic time, so it stays coherent with
/// accelerated latency and deterministic under paused time in tests.
struct RateLimiter {
    tokens_per_sec: i64,
    retry_delay: Duration,
    buckets: Mutex<HashMap<String, BucketState>>,
}

#[derive(Debug, Clone, Copy)]
struct BucketState {
    last_check: Instant,
    tokens: i64,
}

impl RateLimiter {
    fn new(tokens_per_sec: NonZeroU32, retry_delay: Duration) -> Self {
        RateLimiter {
            tokens_per_sec: i64::from(tokens_per_sec.get()),
            retry_delay,
            buckets: Mutex::new(HashMap::new()),
        }
    }

    /// Blocks until a write token is available for `key`.
    async fn wait(&self, key: &str) {
        let max = self.retry_delay.saturating_mul(10);
        let mut interval = self.retry_delay;
        loop {
            if self.try_acquire_token(key) {
                return;
            }
            rt::sleep(interval).await;
            interval = std::cmp::min(interval.mul_f64(1.5), max);
        }
    }

    fn try_acquire_token(&self, key: &str) -> bool {
        let window = Duration::from_secs(1);
        let now = Instant::now();
        let mut buckets = self.buckets.lock().unwrap();
        let Some(entry) = buckets.get(key).copied() else {
            buckets.insert(
                key.to_string(),
                BucketState {
                    last_check: now,
                    tokens: self.tokens_per_sec - 1,
                },
            );
            return true;
        };
        let elapsed = now.duration_since(entry.last_check);
        if elapsed >= window {
            let refilled =
                (elapsed.as_secs_f64() / window.as_secs_f64() * self.tokens_per_sec as f64) as i64;
            let new_tokens = (entry.tokens + refilled).min(self.tokens_per_sec);
            if new_tokens <= 0 {
                return false;
            }
            buckets.insert(
                key.to_string(),
                BucketState {
                    last_check: now,
                    tokens: new_tokens - 1,
                },
            );
            return true;
        }
        buckets.insert(
            key.to_string(),
            BucketState {
                last_check: entry.last_check,
                tokens: entry.tokens - 1,
            },
        );
        true
    }
}

/// A per-prefix request-rate limiter using a continuous token bucket per
/// prefix. It admits a request while its prefix has a token, and rejects it
/// otherwise, as S3 does with `503 SlowDown`. A rejected request takes no
/// token. Timekeeping uses model monotonic time, so it stays coherent with
/// accelerated latency and deterministic under paused time.
struct PrefixLimiter {
    /// Tokens added per model second.
    rate: f64,
    /// Bucket capacity, in tokens.
    burst: f64,
    depth: NonZeroUsize,
    buckets: Mutex<HashMap<String, TokenBucket>>,
}

#[derive(Debug, Clone, Copy)]
struct TokenBucket {
    tokens: f64,
    last_fill: Instant,
}

impl PrefixLimiter {
    /// Builds the optional limiter selected by `limit`.
    fn from_limit(
        limit: RateLimit,
        depth: usize,
    ) -> Result<Option<PrefixLimiter>, DelayOptionsError> {
        let RateLimit::PerSecond(rate_per_sec) = limit else {
            return Ok(None);
        };
        let depth = NonZeroUsize::new(depth).ok_or(DelayOptionsError::ZeroPrefixDepth)?;
        let rate = f64::from(rate_per_sec.get());
        Ok(Some(PrefixLimiter {
            rate,
            burst: rate,
            depth,
            buckets: Mutex::new(HashMap::new()),
        }))
    }

    /// Takes a token for the prefix of `path` and returns true, or returns
    /// false when the prefix has no token.
    fn try_acquire(&self, path: &str, now: Instant) -> bool {
        let key = prefix_key(path, self.depth.get());
        let mut buckets = self.buckets.lock().unwrap();
        let b = buckets.entry(key.to_string()).or_insert(TokenBucket {
            tokens: self.burst,
            last_fill: now,
        });
        let elapsed = now.saturating_duration_since(b.last_fill).as_secs_f64();
        if elapsed > 0.0 {
            b.tokens = self.burst.min(b.tokens + elapsed * self.rate);
            b.last_fill = now;
        }
        if b.tokens < 1.0 {
            return false;
        }
        b.tokens -= 1.0;
        true
    }
}

/// Returns the first `depth` `/`-separated segments of `path`, which defines
/// the granularity at which the request-rate ceiling is applied.
fn prefix_key(path: &str, depth: usize) -> &str {
    let bytes = path.as_bytes();
    let mut idx = 0;
    for _ in 0..depth {
        match bytes[idx..].iter().position(|&c| c == b'/') {
            Some(rel) => idx += rel + 1,
            None => return path,
        }
    }
    &path[..idx - 1]
}

/// Builds a [`Duration`] from a fractional number of seconds, clamping
/// non-finite or negative inputs to zero (so a degenerate latency never
/// panics `Duration::from_secs_f64`).
fn secs_f64_or_zero(secs: f64) -> Duration {
    if secs.is_finite() && secs > 0.0 {
        Duration::from_secs_f64(secs)
    } else {
        Duration::ZERO
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::memory::MemoryBackend;

    /// Fixed latencies, each a different value, with every limiter disabled.
    fn outcome_options() -> DelayOptions {
        DelayOptions {
            latency: ProviderLatencyProfile {
                read: Latency::new(30, 0),
                read_unchanged: Latency::new(10, 0),
                write: Latency::new(50, 0),
                write_failed: Latency::new(20, 0),
                list: Latency::new(16, 0),
            },
            rate_limits: WriteRateLimits {
                same_obj_write_ps: RateLimit::Unlimited,
                same_obj_write_retry_delay: Duration::ZERO,
                prefix_read_ps: RateLimit::Unlimited,
                prefix_write_ps: RateLimit::Unlimited,
                prefix_depth: 0,
                prefix_retries: ThrottleRetries::none(),
            },
        }
    }

    // Advances the paused clock, and lets the woken tasks run.
    async fn settle_after(d: Duration) {
        advance(d).await;
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
    }

    async fn timed<T>(request: impl Future<Output = T>) -> (T, Duration) {
        let start = tokio::time::Instant::now();
        let result = request.await;
        (result, start.elapsed())
    }

    // Each request takes the latency of its outcome.
    #[tokio::test(start_paused = true)]
    async fn each_outcome_takes_its_latency() {
        let backend = DelayBackend::new(Arc::new(MemoryBackend::new()), outcome_options()).unwrap();
        let ms = Duration::from_millis;

        let (written, elapsed) = timed(backend.write_if_not_exists("k", vec![1])).await;
        let revision = written.unwrap();
        assert_eq!(elapsed, ms(50));
        let (failed, elapsed) = timed(backend.write_if_not_exists("k", vec![2])).await;
        assert!(matches!(failed, Err(BackendError::Precondition)));
        assert_eq!(elapsed, ms(20));
        let (read, elapsed) = timed(backend.read("k")).await;
        assert!(read.is_ok());
        assert_eq!(elapsed, ms(30));
        let (unchanged, elapsed) = timed(backend.read_if_modified("k", &revision)).await;
        assert!(matches!(unchanged, Err(BackendError::Precondition)));
        assert_eq!(elapsed, ms(10));
        let (missing, elapsed) = timed(backend.read("missing")).await;
        assert!(matches!(missing, Err(BackendError::NotFound)));
        assert_eq!(elapsed, ms(30));
        let (listed, elapsed) = timed(backend.list("", None, ListLimit::MAX)).await;
        assert!(listed.is_ok());
        assert_eq!(elapsed, ms(16));
    }

    // A write is visible after the lead, half the mean of a failed write, and
    // before the request returns.
    #[tokio::test(start_paused = true)]
    async fn a_write_is_visible_after_its_lead() {
        let memory = Arc::new(MemoryBackend::new());
        let backend = DelayBackend::new(memory.clone(), outcome_options()).unwrap();
        let write = tokio::spawn(async move { backend.write_if_not_exists("k", vec![1]).await });
        // The write starts its lead.
        settle_after(Duration::ZERO).await;

        settle_after(Duration::from_millis(9)).await;
        assert!(matches!(
            memory.read("k").await,
            Err(BackendError::NotFound)
        ));
        settle_after(Duration::from_millis(2)).await;
        assert_eq!(memory.read("k").await.unwrap().contents, vec![1]);
        assert!(!write.is_finished());
        write.await.unwrap().unwrap();
    }

    // Advances tokio's (paused) virtual clock.
    async fn advance(d: Duration) {
        tokio::time::advance(d).await;
    }

    /// Zero latencies, and a limit of one write per second for each object.
    fn object_limited_backend() -> DelayBackend {
        let mut options = outcome_options();
        options.latency = ProviderLatencyProfile::zero();
        options.rate_limits.same_obj_write_ps = RateLimit::PerSecond(NonZeroU32::MIN);
        options.rate_limits.same_obj_write_retry_delay = OBJECT_RETRY_DELAY;
        DelayBackend::new(Arc::new(MemoryBackend::new()), options).unwrap()
    }

    const OBJECT_RETRY_DELAY: Duration = Duration::from_millis(1);

    /// The longest wait of a write between two checks of the object limiter.
    const OBJECT_RETRY_MAX: Duration = OBJECT_RETRY_DELAY.saturating_mul(10);

    // Ports the Go middleware `TestRateLimiter`. Within the first second, the
    // writes to an object borrow tokens and go through at once. When the
    // window is over, the object waits until the refill pays back the debt.
    #[tokio::test(start_paused = true)]
    async fn object_writes_borrow_tokens_and_then_wait_for_the_debt() {
        let backend = object_limited_backend();
        let start = tokio::time::Instant::now();
        let mut revision = backend.write_if_not_exists("k", vec![0]).await.unwrap();
        let mut write = async |value| {
            let (written, elapsed) = timed(backend.write_if("k", vec![value], &revision)).await;
            revision = written.unwrap();
            elapsed
        };

        for wait in [100, 100, 700] {
            advance(Duration::from_millis(wait)).await;
            assert_eq!(write(1).await, Duration::ZERO);
        }
        advance(Duration::from_millis(150)).await;
        // One write per second pays back the 3 borrowed tokens and the token
        // of this write after 4 s.
        write(2).await;
        let repaid = start.elapsed();
        assert!(repaid >= Duration::from_secs(4), "{repaid:?}");
        assert!(
            repaid < Duration::from_secs(4) + OBJECT_RETRY_MAX,
            "{repaid:?}"
        );

        // The write that paid back the debt starts a new window, and 4 more
        // writes borrow in it.
        for _ in 0..4 {
            assert_eq!(write(3).await, Duration::ZERO);
        }
        advance(Duration::from_secs(1)).await;
        // The refill pays back the 4 borrowed tokens and the token of this
        // write 5 s after the new window starts.
        write(4).await;
        let repaid = start.elapsed();
        let window = Duration::from_secs(4 + 5);
        assert!(repaid >= window, "{repaid:?}");
        assert!(repaid < window + 2 * OBJECT_RETRY_MAX, "{repaid:?}");
    }

    /// Zero latencies, and requests that a prefix limiter rejects return at
    /// once.
    fn prefix_limited_backend(rate: u32, depth: usize) -> DelayBackend {
        let mut options = outcome_options();
        options.latency = ProviderLatencyProfile::zero();
        options.rate_limits.prefix_read_ps = RateLimit::PerSecond(NonZeroU32::new(rate).unwrap());
        options.rate_limits.prefix_depth = depth;
        DelayBackend::new(Arc::new(MemoryBackend::new()), options).unwrap()
    }

    async fn admitted(backend: &DelayBackend, path: &str) -> bool {
        !matches!(backend.read(path).await, Err(BackendError::Unavailable(_)))
    }

    // A prefix admits a burst of one second of requests, rejects the next one,
    // and admits one more after a token refills.
    #[tokio::test(start_paused = true)]
    async fn a_prefix_rejects_reads_over_the_rate() {
        let backend = prefix_limited_backend(100, 1);
        for _ in 0..100 {
            assert!(admitted(&backend, "bench/a").await);
        }
        assert!(!admitted(&backend, "bench/b").await);
        advance(Duration::from_millis(9)).await;
        assert!(!admitted(&backend, "bench/a").await);
        advance(Duration::from_millis(2)).await;
        assert!(admitted(&backend, "bench/a").await);
        assert!(admitted(&backend, "other").await);
    }

    // Ports the Go middleware `TestPrefixKey`. The first `prefix_depth`
    // segments of a path select its limiter. A path with fewer segments has a
    // limiter of its own.
    #[tokio::test(start_paused = true)]
    async fn the_prefix_depth_selects_the_limiter_of_a_path() {
        let backend = prefix_limited_backend(1, 1);
        assert!(admitted(&backend, "bench/_c/abc/_n/def").await);
        assert!(!admitted(&backend, "bench/_t/xyz").await);
        assert!(admitted(&backend, "other").await);

        let backend = prefix_limited_backend(1, 2);
        assert!(admitted(&backend, "bench/_c/abc/_n/def").await);
        assert!(!admitted(&backend, "bench/_c/xyz").await);
        assert!(admitted(&backend, "bench/_t/xyz").await);
        assert!(admitted(&backend, "bench").await);
        assert!(admitted(&backend, "a/b").await);
        assert!(!admitted(&backend, "a/b/c").await);
    }

    /// Fixed latencies, a limit of one read and one write per second for each
    /// prefix, and retries without jitter.
    fn throttled_options(retry: ClientRetry) -> DelayOptions {
        let mut options = outcome_options();
        let limit = RateLimit::PerSecond(NonZeroU32::MIN);
        options.rate_limits.prefix_read_ps = limit;
        options.rate_limits.prefix_write_ps = limit;
        options.rate_limits.prefix_depth = 1;
        options.rate_limits.prefix_retries = ThrottleRetries {
            read: retry,
            write: retry,
            delete: ClientRetry::none(),
        };
        options
    }

    fn retry(max_attempts: u32) -> ClientRetry {
        ClientRetry {
            max_attempts: NonZeroU32::new(max_attempts).unwrap(),
            initial_backoff: Duration::from_millis(250),
            max_backoff: Duration::from_millis(400),
            full_jitter: false,
        }
    }

    // A rejected attempt takes the latency of the fast outcome, and the
    // request retries after its backoff until a token refills.
    #[tokio::test(start_paused = true)]
    async fn a_throttled_request_retries_after_a_backoff() {
        let backend =
            DelayBackend::new(Arc::new(MemoryBackend::new()), throttled_options(retry(10)))
                .unwrap();
        let ms = Duration::from_millis;

        let (written, elapsed) = timed(backend.write_if_not_exists("p/k", vec![1])).await;
        let revision = written.unwrap();
        assert_eq!(elapsed, ms(50));
        // The token refills 1 s after the first write. Until then, rejections
        // of 20 ms, with backoffs of 250 ms and then 400 ms.
        let (written, elapsed) = timed(backend.write_if("p/k", vec![2], &revision)).await;
        written.unwrap();
        assert_eq!(elapsed, ms(20 + 250 + 20 + 400 + 20 + 400 + 50));

        let (read, elapsed) = timed(backend.read("p/k")).await;
        assert!(read.is_ok());
        assert_eq!(elapsed, ms(30));
        // Rejections of 10 ms each.
        let (read, elapsed) = timed(backend.read("p/k")).await;
        assert!(read.is_ok());
        assert_eq!(elapsed, ms(10 + 250 + 10 + 400 + 10 + 400 + 30));
    }

    // A request that is rejected on each attempt is unavailable, and does not
    // reach the storage.
    #[tokio::test(start_paused = true)]
    async fn a_request_out_of_attempts_is_unavailable() {
        let memory = Arc::new(MemoryBackend::new());
        let backend = DelayBackend::new(memory.clone(), throttled_options(retry(2))).unwrap();
        let ms = Duration::from_millis;
        let revision = backend.write_if_not_exists("p/k", vec![1]).await.unwrap();

        let (written, elapsed) = timed(backend.write_if("p/k", vec![2], &revision)).await;
        assert!(matches!(written, Err(BackendError::Unavailable(_))));
        assert_eq!(elapsed, ms(20 + 250 + 20));
        let (deleted, elapsed) = timed(backend.delete_if("p/k", &revision)).await;
        assert!(matches!(deleted, Err(BackendError::Unavailable(_))));
        assert_eq!(elapsed, ms(20));
        assert_eq!(memory.read("p/k").await.unwrap().contents, vec![1]);
    }

    // The backoff doubles after each rejection, up to the longest backoff.
    #[tokio::test(start_paused = true)]
    async fn the_backoff_doubles_up_to_its_bound() {
        let ms = Duration::from_millis;
        let mut retry = retry(10);
        retry.initial_backoff = ms(25);
        retry.max_backoff = ms(500);
        let mut options = throttled_options(retry);
        options.latency = ProviderLatencyProfile::zero();
        let backend = DelayBackend::new(Arc::new(MemoryBackend::new()), options).unwrap();

        let revision = backend.write_if_not_exists("p/k", vec![1]).await.unwrap();
        // The token refills 1 s after the first write.
        let (written, elapsed) = timed(backend.write_if("p/k", vec![2], &revision)).await;
        written.unwrap();
        assert_eq!(elapsed, ms(25 + 50 + 100 + 200 + 400 + 500));
    }

    // A full-jitter backoff is a sample between zero and its bound. Seven
    // attempts make at most six backoffs, so with zero latencies a throttled
    // request takes at most the sum of their bounds, admitted or not.
    #[tokio::test(start_paused = true)]
    async fn a_jittered_backoff_is_at_most_its_bound() {
        let ms = Duration::from_millis;
        let mut retry = retry(7);
        retry.initial_backoff = ms(25);
        retry.max_backoff = ms(500);
        retry.full_jitter = true;
        let mut options = throttled_options(retry);
        options.latency = ProviderLatencyProfile::zero();
        let backend = DelayBackend::new(Arc::new(MemoryBackend::new()), options).unwrap();
        let bounds = ms(25 + 50 + 100 + 200 + 400 + 500);

        // The first read takes the token, so the next ones are throttled.
        let _ = backend.read("p/k").await;
        let mut elapsed = Vec::new();
        for _ in 0..20 {
            elapsed.push(timed(backend.read("p/k")).await.1);
        }
        assert!(elapsed.iter().all(|e| *e <= bounds), "{elapsed:?}");
        // The native entropy has no seed. Twenty requests that all take the
        // full bounds are practically impossible with jitter.
        assert!(elapsed.iter().any(|e| *e != bounds), "{elapsed:?}");
    }
}
