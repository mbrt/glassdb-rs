//! Protobuf definitions for persistent database records. Ported from the Go
//! `internal/proto` package. The Rust bindings in `generated.rs` are
//! pre-generated from `proto/transaction.proto` with `prost-build` and
//! checked into the repo, so building the crate does not require `protoc`.
//! Run `hack/regen-proto.sh` after editing the `.proto` file.

mod generated;
pub use generated::*;

#[cfg(test)]
mod tests;
