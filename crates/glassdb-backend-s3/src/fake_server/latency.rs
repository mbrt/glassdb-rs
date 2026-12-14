//! Seeded per-operation latency for the fake S3 server.

use std::sync::Mutex;
use std::time::Duration;

use glassdb_backend::middleware::{
    OutcomeLatency, ProviderLatencyProfile, RequestLatencies, RequestOutcome,
};
use glassdb_concurr::Rng as DeterministicRng;
use hyper::{Method, StatusCode};

/// The latency of each outcome of each request, from a
/// [`ProviderLatencyProfile`]. Each HTTP method maps to the backend operation
/// that it implements, so the served latencies match the simulated
/// `DelayBackend`.
pub(super) struct LatencyModel {
    latency: RequestLatencies,
    entropy: Mutex<DeterministicRng>,
}

impl LatencyModel {
    pub(super) fn from_profile(profile: ProviderLatencyProfile, entropy_seed: u64) -> Self {
        LatencyModel {
            latency: profile
                .samplers()
                .expect("Duration-based fake S3 latency is representable"),
            entropy: Mutex::new(DeterministicRng::new(entropy_seed)),
        }
    }

    /// Returns the latency of a request, or none for a method without one.
    pub(super) fn of_request(&self, method: &Method, is_list: bool) -> Option<&OutcomeLatency> {
        if is_list {
            return Some(&self.latency.list);
        }
        match *method {
            Method::GET | Method::HEAD => Some(&self.latency.read),
            Method::PUT | Method::DELETE => Some(&self.latency.write),
            _ => None,
        }
    }

    /// Samples the rest of the latency of a request after its lead, from the
    /// status of its response.
    pub(super) fn rest(&self, latency: &OutcomeLatency, status: StatusCode) -> Duration {
        let outcome = match status {
            StatusCode::NOT_MODIFIED | StatusCode::PRECONDITION_FAILED => {
                RequestOutcome::PreconditionFalse
            }
            _ => RequestOutcome::Served,
        };
        let mut entropy = self.entropy.lock().unwrap();
        latency.rest(outcome, &mut *entropy)
    }
}

#[cfg(test)]
mod tests;
