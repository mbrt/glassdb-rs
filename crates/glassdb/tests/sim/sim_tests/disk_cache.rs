//! PCT sweep of generated persistent-cache programs.
//!
//! The sweep runs the isolated cache harness of `glassdb-storage`. It is in
//! this test binary so that it runs in parallel with the other sweeps.

use glassdb::sim::pct_disk_cache_sweep;

#[test]
fn pct_generated_disk_cache_programs_hold_and_replay() {
    pct_disk_cache_sweep();
}
