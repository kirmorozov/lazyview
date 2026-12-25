//! lazyview: materialized views for MySQL-family servers, maintained from the binlog.
//!
//! # Two shapes, one package
//!
//! The crate builds two ways, and the difference is one feature: `service`.
//!
//! **The service** (`service`, the default, and so what `cargo install lazyview` gets): everything,
//! plus the `lazyview` binary — the engine, the targets, the DB drivers, the health/HTTP server,
//! the OTLP exporter, the config and the CLI. This is the shape the whole test suite runs in.
//!
//! **The library** (`default-features = false`): the modules the two hosts share, and nothing else.
//! lazy-wire-fire vendors exactly these today (its `vendor/lazyview.lock`), so it takes them from
//! here as a dependency instead — the owner's ruling of 2026-12-07, relayed by lv-super. No engine,
//! no driver, no HTTP, no tonic: Cargo does not resolve those crates at all. What is left is the
//! binlog decode, the source seam, the catalog, both planners, the dedup core and the tracing seam:
//! sans-IO code that opens no connection, spawns nothing and logs nothing, which is also why it is
//! the part worth sharing.
//!
//! ```toml
//! # lazy-wire-fire's Cargo.toml
//! lazyview = { git = "…", default-features = false, features = ["otel-otlp"] }
//! ```
//!
//! The boundary is a code fact, not a convention: no module below the "shared" heading names
//! anything above the "service" one. The set is the one lazy-wire-fire's `vendor/lazyview.lock`
//! lists, file for file; `cargo check --no-default-features --lib` — the `nodefault` CI leg — is
//! what stops the rest from rotting, because a `crate::` path into a service module from below that
//! line is a compile error in the shape nobody builds by default.
//!
//! # What is `pub`, and what that costs
//!
//! The shared modules are `pub`, and their public items are the library's semver surface: every one
//! of them has a caller (lazy-wire-fire's per-use table and `tmp/lvs-lwf-callers.sh` decide it item
//! by item, and the PR that opened the dependency lists them). The service modules are `pub` only
//! while `service` is on, which is how the binary (`src/main.rs`) and the integration suites
//! (`tests/`, which are separate crates) reach them; before this split they were `pub` in every
//! build, so an outside crate could name `lazyview::engine` — the library shape is where that stops,
//! because with the feature off those modules are not compiled at all. Test-only helpers are `pub`
//! under the `testkit` feature alone, so a shipping dependency never carries a fixture builder or an
//! environment lock.
#![deny(unsafe_code)]
// No future awaited in line is larger than `clippy.toml` says (CI's lint job makes this an error).
#![warn(clippy::large_futures)]
// In the library shape the shared modules keep the crate-private items only the service calls: the
// flavor read endpoints (`source::{mysql,maria,percona}::{read_preflight, init_read_session,
// gtid_wait}`), the fence report builders, the image-layout answer. Their visibility is the public
// surface's question, decided item by item (lv-super's ruling of 2026-12-07), and a `pub(crate)`
//! item stays `pub(crate)`
// whether or not this build happens to contain its caller — so here it has none, and the dead-code
// pass would report the *shape*, not the code. Silenced for this shape alone: the `service` shape,
// where a caller exists or something really is dead, is the one CI's lint job lints. Removing this
// exemption makes `check --no-default-features --lib` report 49 dead-code warnings, so it is needed.
#![cfg_attr(not(feature = "service"), allow(dead_code))]

// ---- the shared modules: the library shape, and the host-neutral modules --------------------------
// Four of these paths are the definition's host-neutral modules (`.claude/agents/generic-guard.md`,
// S3): `src/source/mod.rs` and the rest of `src/source/`, `src/access.rs`, `src/dedup/`, and
// `src/otel.rs` and the rest of `src/otel/`. Their rules are the four module rules, in their own
// headers, and S3's host-module grep is scoped to exactly those paths. What every module below
// shares is a fact of the build rather than a rule carried here: a `crate::` path to a service
// module from under any of these paths fails CI's `library shape (--no-default-features)` cell,
// which builds the library with no service in it. The `pub` items
// below are the library's semver surface — every one of them a caller, not a hope (the per-use
// table lazywf keeps and tmp/lvs-lwf-callers.sh read decide it item by item).
pub mod access;
pub mod analyze;
pub mod analyzer;
pub mod binlog;
pub mod cascade;
pub mod catalog;
pub mod datum;
pub mod dedup;
pub mod dialect;
pub mod fence;
pub mod intset;
pub mod otel;
/// The PostgreSQL logical-decoding wire parser, shared for the same reason the binlog decoder is:
/// it is a pure function of bytes to messages, and the host that reads a slot (here `src/pgsrc/`,
/// in lazy-wire-fire its own replication reader) is the only thing that feeds it. `pgsrc` is the
/// service — the walsender session needs a driver — this is the protocol.
pub mod pgoutput;
pub mod source;

// ---- the service: gated on `service`, `pub(crate)`, and gone without it ----------------------------
// Everything that opens a connection, binds a port, spawns a task or reads the operator's
// environment. Each is `pub` while `service` is on because the binary (`src/main.rs`) and the
// integration suites (`tests/`, separate crates) reach it by name; `--no-default-features` compiles
// none of it, which is the whole point of the split.
#[cfg(feature = "service")]
pub mod accumulate;
#[cfg(feature = "service")]
pub mod cli;
#[cfg(feature = "service")]
pub mod config;
#[cfg(feature = "service")]
pub mod coord;
#[cfg(feature = "service")]
pub mod ddl;
#[cfg(feature = "service")]
pub mod engine;
#[cfg(feature = "service")]
pub mod exec;
#[cfg(feature = "service")]
pub mod health;
#[cfg(feature = "service")]
pub mod interface;
#[cfg(feature = "service")]
pub mod lookback;
#[cfg(feature = "service")]
pub mod mem;
#[cfg(feature = "service")]
pub mod meta;
#[cfg(feature = "service")]
pub mod metrics;
#[cfg(feature = "service")]
pub mod mv;
#[cfg(feature = "service")]
// Public (not `pub(crate)`) for two items: `pgsrc::transport`, whose gated integration test drives it
// as a caller would (PR S2a), and `pgsrc::preflight`, whose gated test drives the five probes as a
// caller would (PR S2e) — each names the seam it exposes and nothing more. `pgsrc`'s own items decide
// what leaves the crate; `pgsrc::catalog` stays `pub(crate)`.
pub mod pgsrc;
#[cfg(feature = "service")]
pub mod plan_swap;
#[cfg(feature = "service")]
pub mod secrets;
#[cfg(feature = "service")]
pub mod stats;
#[cfg(feature = "service")]
pub mod supervisor;
#[cfg(feature = "service")]
pub mod target;
#[cfg(feature = "service")]
/// The one rustls `ClientConfig` builder both PostgreSQL halves use (ring provider, `sslrootcert`
/// rules): `src/target/postgres/connect.rs` and `src/pgsrc/walsender.rs`.
pub(crate) mod tls;

#[cfg(feature = "service")]
pub use config::Config;
#[cfg(feature = "service")]
pub use metrics::{Metrics, Snapshot};

// The unit tests' counting allocator: `cfg(test)` only, so the library and the shipping binary
// keep the system allocator (src/alloc_measure.rs).
#[cfg(test)]
mod alloc_measure;
// The nightly per-unique-id scaling check of the dedup core, on that same counting allocator:
// `cfg(test)` only, and run by name by .github/workflows/nightly.yml's `scale` job.
#[cfg(test)]
mod scale_check;
// The live-server harness of the SQL audit's in-crate legs (`target::postgres::live`,
// `pgsrc::catalog::live`): `cfg(test)` only, and following the `service` gate like the modules
// whose private statements those legs prove. See src/livetest.rs.
#[cfg(all(test, feature = "service"))]
mod livetest;
// The shared `cfg(test)` wire fakes (the answered-`ErrorResponse` PostgreSQL server) the retry and
// rebuild classifiers are judged against: `cfg(test)` only, on the `service` gate like the modules
// whose classifiers they feed (`supervisor::is_overload`, `engine::connect::server_gone`). See
// src/testutil.rs.
#[cfg(all(test, feature = "service"))]
mod testutil;
