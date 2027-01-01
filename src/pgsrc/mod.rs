//! The PostgreSQL source's host side (issue #57): the `pg_catalog` loader, the walsender transport
//! of PR S2a, the slot lifecycle of PR S2c, the `Relation`-message cache of PR S2f, the stream
//! that reads them all, of PR S2g, the xid visibility fence of PR S3a, the connect-time preflight of
//! PR S2e, and the catalog re-check of PR S3d that notices the DDL the stream never carries.
//!
//! This is host code (decision D5): it reaches PostgreSQL through `tokio_postgres` and calls the
//! target's type map and `crate::mv` (source plan §0.2) — the flavor-neutral source modules never
//! do either. It lives here rather than under
//! `src/source/` for exactly that reason, and `src/lib.rs` declares it.

/// The slot ack that waits for the replicated status save (failover finding E): when lazyview's own
/// tables are on the source cluster, the ack of a saved position waits until the stream has read
/// the save's own WAL back, so a promoted standby never holds a copy of the slot ahead of the
/// status row it holds. Public for the engine's flush, its one caller.
pub mod ack;
/// The first build of a PostgreSQL source (PR S3b): the slot created `SNAPSHOT 'export'`, the
/// plain `REPEATABLE READ` transaction that reads by that exported snapshot, and the read itself
/// — the plan rendered once and fetched in chunks over a server-side cursor, its cells decoded
/// by the target's own codec. Public, not `pub(crate)`: the gated integration test
/// (`tests/pgsrc_build.rs`) drives the whole flow as a caller would, against the live servers of
/// the CI source grid, which is the only place the snapshot-before-the-position promise can be
/// kept to.
pub mod build;
pub(crate) mod catalog;

/// One source table as the catalog loader reads it from `pg_catalog` ([`catalog`] itself stays
/// `pub(crate)`): the one seam the gated statement legs (`tests/pgsrc_source_select.rs`) need to
/// plan a view over the catalog a PostgreSQL source really gives, every column with its parameter
/// and generated-column facts. Test support (`#[doc(hidden)]`); E3a loads the same tables through
/// the engine's catalog.
#[doc(hidden)]
pub async fn load_table<C: tokio_postgres::GenericClient>(
    client: &C,
    schema: &str,
    name: &str,
) -> anyhow::Result<crate::catalog::TableInfo> {
    catalog::load_table_pg(client, schema, name).await
}
/// The catalog re-check per flush (PR S3d): the one `pg_catalog.pg_attribute` query that notices a
/// DDL the stream never carried, what its answer means per table, and what the caller has to drop
/// because of it. Public, not `pub(crate)`: like [`stream`], it is the surface the gated live leg
/// drives against a real server (`tests/pgsrc_ddl_check.rs`), which is the only place its statement
/// can be proven against `pg_catalog`.
pub mod ddl_check;
/// The xid visibility fence (PR S3a): the batch of delivered transactions no snapshot proved
/// visible yet, which the reader
/// keeps, the server's own snapshot that judges them, and the [`crate::source::FenceVerdict`] a
/// flush waits on before it reads, persists the cursor and acks the slot. Public, not
/// `pub(crate)`: the gated integration test (`tests/pgsrc_fence.rs`) drives it as a caller would,
/// the same reason [`transport`] and [`slot`] are public.
pub mod fence;
/// The failover slot recipe and the one readiness verdict (PR H2): the §5 query set behind
/// `failover: ready | degraded (names what) | unsupported (names the stop path)`, reads only,
/// with every operator fix — `ALTER_REPLICATION_SLOT`, the `ALTER SYSTEM` pair, the parameter-
/// group gate — printed and never run. Public like [`slot`]: the gated integration test
/// (`tests/pgsrc_ha.rs`) drives it as `lazyview check` will, against a live primary.
pub mod ha;
/// What a source table must look like, checked at connect (PR S2e): the five probes, the refusals
/// that print the DBA's own statement, and the one home of this family's `SourceCaps` answers.
/// Public, not `pub(crate)`, for the same reason as [`slot`] and [`transport`]: the gated
/// integration test (`tests/pgsrc_preflight.rs`) drives the probes as a caller would, against the
/// live servers of the CI source grid. Only the seams a caller needs are public — `preflight`, the
/// `identity_probe` beside it (a caller that prepares one view at a time asks for the identities of
/// its own tables, and the live test reads the `None` of their two columns off a table the server
/// does not have), and what they take and return.
pub mod preflight;
pub(crate) mod read;
/// The `Relation` message → catalog cache and the old-image rule (PR S2f). `pub(crate)`: like the
/// loader, it is reached only from the crate's own reader, which S2g's stream becomes.
pub(crate) mod relation;
/// The server-identity half of the resume guard (PR H3): the `IDENTIFY_SYSTEM`/`TIMELINE_HISTORY`
/// facts of the server we connected to, read against the cluster identity the saved cursor
/// carries, and the clean stop (in #781's shape, rebuild-by-hand-once) when that server is another
/// cluster or the saved position lies past the branch point of the timeline. Public like [`slot`]:
/// the gated integration test (`tests/pgsrc_resume.rs`) drives it as the wiring will. No
/// production caller yet — the wiring follows; see the module doc.
pub mod resume;
/// The way the connect-time probes read a column out of a `tokio_postgres` row: `try_get`, so a type
/// mismatch or an unexpected `NULL` is an `Err` and never a panic. `pub(crate)`, and no probe reads a
/// row beside it — see the module doc for the two Rust-type mappings a panic in this family comes
/// from, and for the sibling readers `catalog::col` and `slot`'s four named reads.
pub(crate) mod row;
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

/// The live proof of the PostgreSQL function vocabulary (PR S4c): the legs that read `pg_catalog`
/// and assert the lists in `crate::dialect::postgres` against the server. Gated on the servers the
/// CI `integration-pgsrc` job starts, exactly like `catalog`'s `mod live` and for the same reason
/// `crate::livetest` is gated (it reaches PostgreSQL through `tokio_postgres`).
#[cfg(all(test, feature = "service"))]
mod fn_vocab;

/// The live proof of the PostgreSQL `GROUP BY` scoping rules and of the two construct refusals
/// (PR S4d): the legs that run the statements `crate::dialect::Scoping::POSTGRES` claims about — the
/// output alias in `GROUP BY`/`HAVING`, the key that determines the row and the non-key that does not,
/// `LATERAL` and `DISTINCT ON` — against the servers the CI `integration-pgsrc` job starts. Same gate
/// and same reason as [`fn_vocab`]: `crate::dialect` may not reach `crate::livetest`.
#[cfg(all(test, feature = "service"))]
mod group_scope;

/// The live proof of the PostgreSQL jsonb and text unit keys (PR S4e): the legs that run the
/// shapes `crate::dialect::Scoping::POSTGRES` answers `jsonb_units` for — a `jsonb` column against
/// an untyped parameter in the unit filter's single `= $n` and in its multi-row `IN` list, the two
/// arrows splitting `jsonb` from unquoted `text`, and a `jsonb_*` result compared by value — against
/// the servers the CI `integration-pgsrc` job starts. Same gate and same reason as [`fn_vocab`]:
/// `crate::dialect` may not reach `crate::livetest`, and it is here that the claim is measured.
#[cfg(all(test, feature = "service"))]
mod jsonb_units;

#[cfg(test)]
mod tests;
