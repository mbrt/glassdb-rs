//! The retry of the steps of a backup, and of the commits that wait for one.

use std::future::Future;

use futures::FutureExt;
use glassdb_concurr::{RetrySchedule, rt};
use glassdb_storage::StorageError;

use crate::error::TransError;

/// The attempts of a step after a transient error. The marks before the step can
/// have taken hours, so a few attempts cover a failure of about half a
/// second. A longer outage still ends the backup.
const ATTEMPTS: u32 = 8;

/// Runs the idempotent `step`, and runs it again after a transient error. A
/// writer in the CAS round of a mark can fail with an error of its own, which
/// the round gives to each member, so that is a transient error too.
pub(crate) async fn retry_transient<T, F>(
    retry: RetrySchedule,
    step: impl Fn() -> F,
) -> Result<T, TransError>
where
    F: Future<Output = Result<T, TransError>> + Send,
{
    // The box hides the type of the step. Without it, the futures of a backup
    // nest too deep for the compiler to prove that they are `Send`.
    let step = || step().boxed();
    let mut backoff = retry.backoff();
    for _ in 1..ATTEMPTS {
        match step().await {
            Err(
                TransError::Storage(StorageError::Unavailable(_))
                | TransError::Retry
                | TransError::MutationInDoubt(_),
            ) => rt::sleep(backoff.next_delay()).await,
            result => return result,
        }
    }
    step().await
}
