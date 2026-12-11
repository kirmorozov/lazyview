//! The PostgreSQL source's host side (issue #57): the `pg_catalog` loader, the walsender transport
//! of PR S2a, the slot lifecycle of PR S2c, the `Relation`-message cache of PR S2f and the
//! connect-time preflight of PR S2e; the stream that reads them and the fence join them in the
//! later PRs of the S-series.
//!
//! This is host code and is NOT part of the copy set (decision D5): it reaches PostgreSQL through
//! `tokio_postgres` and calls the target's type map and `crate::mv` (source plan §0.2) — imports
//! the copy-set files may never make, so no embedder copies it. It lives here rather than under
//! `src/source/` for exactly that reason, and `src/lib.rs` declares it.

pub(crate) mod catalog;
/// What a source table must look like, checked at connect (PR S2e): the five probes, the refusals
/// that print the DBA's own statement, and the one home of this family's `SourceCaps` answers.
/// Public, not `pub(crate)`, for the same reason as [`slot`] and [`transport`]: the gated
/// integration test (`tests/pgsrc_preflight.rs`) drives the probes as a caller would, against the
/// live servers of the CI source grid. Only the seams a caller needs are public — `preflight`, the
/// `identity_probe` beside it (a caller that prepares one view at a time asks for the identities of
/// its own tables, and the live test reads the `None` of their two columns off a table the server
/// does not have), and what they take and return.
pub mod preflight;
/// The `Relation` message → catalog cache and the old-image rule (PR S2f). `pub(crate)`: like the
/// loader, it is reached only from the crate's own reader, which S2g's stream becomes.
pub(crate) mod relation;
/// The one way this family reads a column out of a `tokio_postgres` row: `try_get`, so a type
/// mismatch or an unexpected `NULL` is an `Err` and never a panic. `pub(crate)`, and every read of a
/// source row goes through it — see the module doc for the two Rust-type mappings a panic in this
/// family comes from.
pub(crate) mod row;
/// The slot of the source: its name from `LAZYVIEW_INSTANCE_ID`, its lifecycle over an ordinary
/// session, its position as the text a `Cursor` holds, and the flush point a keepalive may carry
/// (PR S2c). The metadata tables that persist that text on a PostgreSQL meta connection are
/// `crate::meta::postgres` (PR S4a), which guards every save with [`slot::parse_cursor`].
/// Public, not `pub(crate)`, for the same reason as [`transport`]: the gated integration
/// test (`tests/pgsrc_slot.rs`) drives it as a caller would.
pub mod slot;
/// The walsender transport (PR S2a). Public, not `pub(crate)`: it is the surface S2a's gated
/// integration test drives as a caller would (`tests/pgsrc_transport.rs`), and the plan's S2a line
/// asks for a transport-level client. The items themselves decide what leaves the crate.
pub mod transport;
/// The walsender client loop we own (TLS, framing, status updates, the byte bound): see its
/// module doc for why the `pgwire-replication` crate does not speak TLS for us.
pub(crate) mod walsender;

#[cfg(test)]
mod tests;
