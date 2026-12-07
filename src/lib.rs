//! lazyview: materialized views for MySQL-family servers, maintained from the binlog.
#![allow(clippy::too_many_arguments, clippy::type_complexity)]

pub mod access;
pub mod analyze;
pub mod analyzer;
pub mod binlog;
pub mod cascade;
pub mod catalog;
pub mod config;
pub mod coord;
pub mod datum;
pub mod ddl;
pub mod dedup;
pub mod engine;
pub mod exec;
pub mod fence;
pub mod health;
pub mod intset;
pub mod lookback;
pub mod mem;
pub mod metrics;
pub mod otel;
pub mod pgoutput;
// Public (not `pub(crate)`) for one item: `pgsrc::transport`, whose gated integration test drives it
// as a caller would (PR S2a). `pgsrc`'s own items decide what leaves the crate; `pgsrc::catalog`
// stays `pub(crate)`.
pub mod pgsrc;
pub mod secrets;
pub mod source;
pub mod stats;

pub use config::Config;
pub use metrics::{Metrics, Snapshot};
pub mod accumulate;
pub mod dialect;
pub mod meta;
pub mod mv;
pub mod plan_swap;
pub mod supervisor;
pub mod target;
/// The one rustls `ClientConfig` builder both PostgreSQL halves use (ring provider, `sslrootcert`
/// rules): `src/target/postgres/connect.rs` and `src/pgsrc/walsender.rs`.
pub(crate) mod tls;

// The unit tests' counting allocator: `cfg(test)` only, so the library and the shipping binary
// keep the system allocator (src/alloc_measure.rs).
#[cfg(test)]
mod alloc_measure;
// The nightly per-unique-id scaling check of the dedup core, on that same counting allocator:
// `cfg(test)` only, and run by name by .github/workflows/nightly.yml's `scale` job.
#[cfg(test)]
mod scale_check;
