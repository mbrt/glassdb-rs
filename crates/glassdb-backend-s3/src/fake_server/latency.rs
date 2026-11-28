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
mod tests {
    use glassdb_backend::middleware::s3_delays;

    use super::*;

    fn delay_sequence(seed: u64) -> [Duration; 6] {
        let model = LatencyModel::from_profile(s3_delays().latency, seed);
        let samples = [
            (Method::GET, false, StatusCode::OK),
            (Method::GET, false, StatusCode::NOT_MODIFIED),
            (Method::PUT, false, StatusCode::OK),
            (Method::PUT, false, StatusCode::PRECONDITION_FAILED),
            (Method::DELETE, false, StatusCode::NO_CONTENT),
            (Method::GET, true, StatusCode::OK),
        ];
        samples.map(|(method, is_list, status)| {
            let latency = *model.of_request(&method, is_list).unwrap();
            model.rest(&latency, status)
        })
    }

    // The status of the response selects the latency of the outcome.
    #[test]
    fn status_selects_the_outcome_latency() {
        use glassdb_backend::middleware::Latency;

        let profile = ProviderLatencyProfile {
            read: Latency::new(30, 0),
            read_unchanged: Latency::new(10, 0),
            write: Latency::new(50, 0),
            write_failed: Latency::new(20, 0),
            list: Latency::new(16, 0),
        };
        let model = LatencyModel::from_profile(profile, 1);
        let ms = Duration::from_millis;
        let cases = [
            (Method::GET, false, StatusCode::OK, ms(5), ms(25)),
            (Method::GET, false, StatusCode::NOT_MODIFIED, ms(5), ms(5)),
            (Method::GET, false, StatusCode::NOT_FOUND, ms(5), ms(25)),
            (Method::PUT, false, StatusCode::OK, ms(10), ms(40)),
            (
                Method::PUT,
                false,
                StatusCode::PRECONDITION_FAILED,
                ms(10),
                ms(10),
            ),
            (
                Method::DELETE,
                false,
                StatusCode::NO_CONTENT,
                ms(10),
                ms(40),
            ),
            (Method::GET, true, StatusCode::OK, ms(8), ms(8)),
        ];
        for (method, is_list, status, lead, rest) in cases {
            let latency = *model.of_request(&method, is_list).unwrap();
            assert_eq!(latency.lead(), lead, "{method} {status}");
            assert_eq!(model.rest(&latency, status), rest, "{method} {status}");
        }
        assert!(model.of_request(&Method::POST, false).is_none());
    }

    #[test]
    fn latency_entropy_replays_by_seed_and_diverges_across_seeds() {
        let first = delay_sequence(0xF2_5D);
        assert_eq!(first, delay_sequence(0xF2_5D));
        assert_ne!(first, delay_sequence(0xF2_5E));
    }
}
