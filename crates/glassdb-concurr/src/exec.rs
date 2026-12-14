#![cfg(sim)]

//! Deterministic simulation execution.
//!
//! This module is the control plane used to start a simulation with a chosen
//! scheduling policy. Code running inside that simulation uses [`crate::rt`]
//! for spawning, time, and other runtime services.

pub(crate) mod executor;
mod scheduler;

pub use executor::{block_on, block_on_with};
pub use scheduler::{PctScheduler, Scheduler, TapeScheduler, TaskId};

#[cfg(test)]
mod sim_tests;
