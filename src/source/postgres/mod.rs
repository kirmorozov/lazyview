//! The copy-set half of the PostgreSQL flavor: the text and order rules of the flavor's cursor
//! and the capability answers of the family — the twin of what [`crate::source::mysql`] holds for
//! the MySQL family.
//!
//! D5 (2026-11-15) split the PostgreSQL source code in two, and this directory is the half that
//! travels with [`crate::source::Cursor`]: everything that reaches the server —
//! `pg_replication_slots`, `pg_create_logical_replication_slot`, the walsender session, the
//! catalog load — is host code and lives in [`crate::pgsrc`], declared from `src/lib.rs`. What
//! lives here is pure text and order, which is what lets an embedder copy
//! [`crate::source`] verbatim and still get a complete `Cursor`: every arm of its flavor matches
//! reaches a file of this copy set, never into the host.
//!
//! Copy set: `std` + `anyhow` (the one refusal of [`cursor::resume_bails`]), no `crate::` beyond
//! the copy set, no environment variables (a knob is a parameter the caller passes), no logging.

pub(crate) mod cursor;

use crate::source::SourceCaps;

/// What the PostgreSQL source family can do, answered once by [`crate::source::Flavor::detect`].
///
/// These are the answers issue #57 and the lead decisions record for this family, stated here
/// (and, until this PR, as the placeholder the catalog carried) so the flavor answers for itself
/// in one place, the way each MySQL-family module answers for its own product. No engine code
/// reads them yet: the configuration still refuses a `postgres://` source and [`crate::source::Reader`]
/// has no PostgreSQL arm, so nothing can hand this flavor to `detect` in production. The PRs that
/// connect a real source (S2e's preflight at connect, S1c/S2g's reader) confirm or correct each
/// flag against the server's own answers — `generated_in_image` is the one lv-super (2026-12-03)
/// already named for S2e to set from the `Relation` message instead of the catalog — and this
/// function is the floor they correct, never a claim they replace.
pub(crate) fn caps() -> SourceCaps {
    SourceCaps {
        // PostgreSQL has no prepared-statement cache that survives a DDL the way MariaDB's does;
        // nothing here asks for a fresh execution plan today.
        fresh_snapshot: false,
        // No `CAST(? AS JSON)` parameter cast — the PostgreSQL rendering of every parameter
        // belongs to the dialect (A5), and the dialect asks the server, not the flavor.
        json_cast: false,
        // Not this family's question today: generated-column expressions are read from
        // `pg_attrdef`'s own catalog text by `crate::pgsrc::catalog`, never from a MySQL-shaped
        // `GENERATION_EXPRESSION`.
        sql_generation_expressions: false,
        // A slot loses WAL past its retain window (`max_slot_wal_keep_size`, WAL retention), so a
        // resume point that no longer answers is an expected event here, not a broken cursor:
        // `Config::on_missing_binlog` decides what it costs.
        cursor_purgeable: true,
        // PostgreSQL has no MySQL-family GTIDs; nothing resumes by a set here. (`detect` pins
        // this to `false` for every flavor anyway — the connect probe owns the flag, and there
        // is no probe that could ever set it for this family.)
        gtid: false,
        // The table is refused at connect unless its `REPLICA IDENTITY` logs the whole old row
        // (D2.6: refuse, name the fix, never degrade) — so an image that reaches the engine
        // carries every column the change names.
        old_image: true,
        // A cascade runs inside the server and its child rows arrive as rows of their own in the
        // stream, so no parent preload is needed (issue #57).
        cascades_logged: true,
        // A `TRUNCATE` arrives as a message of the stream (`pgoutput` sends one; no statement
        // ever says it), so the emptying of a view's table is found where the message is read.
        truncate_logged: true,
        // Logical decoding sends no DDL: the per-flush catalog re-check is what notices a shape
        // changed.
        ddl_in_stream: false,
        // No two-phase in v1 (lead decision D2.9): the slot is created without `two_phase`, so no
        // transaction is ever logged as prepared and the saved position waits on nothing.
        two_phase: false,
        // A STORED generated column is an ordinary column of the tuple and an image carries every
        // generated column the catalog names. PLACEHOLDER against S2e (see the function doc):
        // lv-super 2026-12-03 says PG18 made VIRTUAL the default and pgoutput publishes generated
        // columns only from 18, STORED ones on request — S2e sets the answer from what the
        // `Relation` message actually carries, per table.
        generated_in_image: true,
    }
}
