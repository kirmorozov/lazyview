//! The PostgreSQL source's host side (issue #57): the `pg_catalog` loader, the walsender transport
//! of PR S2a, the slot lifecycle of PR S2c, the `Relation`-message cache of PR S2f, the stream
//! that reads them all, of PR S2g, and the xid visibility fence of PR S3a; the preflight joins
//! them in the later PRs of the S-series.
//!
//! This is host code and is NOT part of the copy set (decision D5): it reaches PostgreSQL through
//! `tokio_postgres` and calls the target's type map and `crate::mv` (source plan §0.2) — imports
//! the copy-set files may never make, so no embedder copies it. It lives here rather than under
//! `src/source/` for exactly that reason, and `src/lib.rs` declares it.

pub(crate) mod catalog;
/// The xid visibility fence (PR S3a): the batch of delivered-but-unacked transactions the reader
/// keeps, the server's own snapshot that judges them, and the [`crate::source::FenceVerdict`] a
/// flush waits on before it reads, persists the cursor and acks the slot. Public, not
/// `pub(crate)`: the gated integration test (`tests/pgsrc_fence.rs`) drives it as a caller would,
/// the same reason [`transport`] and [`slot`] are public.
pub mod fence;
/// The `Relation` message → catalog cache and the old-image rule (PR S2f). `pub(crate)`: like the
/// loader, it is reached only from the crate's own reader, which S2g's stream becomes.
pub(crate) mod relation;
/// The slot of the source: its name from `LAZYVIEW_INSTANCE_ID`, its lifecycle over an ordinary
/// session, its position as the text a `Cursor` holds, and the flush point a keepalive may carry
/// (PR S2c). The metadata tables that persist that text on a PostgreSQL meta connection are
/// `crate::meta::postgres` (PR S4a), which guards every save with [`slot::parse_cursor`].
/// Public, not `pub(crate)`, for the same reason as [`transport`]: the gated integration
/// test (`tests/pgsrc_slot.rs`) drives it as a caller would.
pub mod slot;
/// The stream that turns the transport's events into items: the reader of the PostgreSQL family,
/// with the relation cache and the slot's lifecycle on one ordinary session beside it (PR S2g).
/// Public, not `pub(crate)`: it is the surface S2g's gated integration test drives as a caller would
/// (`tests/pgsrc_items.rs`), the same reason [`transport`] and [`slot`] are public, and it is what
/// [`crate::source::Reader`]'s PostgreSQL arm will hold.
pub mod stream;
/// The walsender transport (PR S2a). Public, not `pub(crate)`: it is the surface S2a's gated
/// integration test drives as a caller would (`tests/pgsrc_transport.rs`), and the plan's S2a line
/// asks for a transport-level client. The items themselves decide what leaves the crate.
pub mod transport;
/// The walsender client loop we own (TLS, framing, status updates, the byte bound): see its
/// module doc for why the `pgwire-replication` crate does not speak TLS for us.
pub(crate) mod walsender;

#[cfg(test)]
mod tests;
