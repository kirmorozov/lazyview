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

/// What the PostgreSQL source family can do, answered once by [`crate::source::Flavor::detect`]
/// and read by nobody but that `detect` today.
///
/// These are the answers issue #57 and the lead decisions record for this family, stated here so
/// the flavor answers for itself in one place, the way each MySQL-family module answers for its own
/// product, and so an embedder who copies [`crate::source`] verbatim gets a complete flavor with
/// its own caps. The PROBED copy of these eleven flags is the host's: the connect preflight of S2e
/// (#668) fills the one the server answers and is what
/// [`crate::pgsrc::catalog`]'s `Column` construction builds from, through
/// [`crate::pgsrc::preflight::pg_caps`]. The copy set may not read the host (D5: `std` + `anyhow`,
/// no `crate::` beyond itself), so the same answer is stated in both places and
/// `pgsrc::preflight::tests::the_copy_set_and_the_preflight_agree_on_one_caps` is what keeps them
/// one answer — a flag that moves in one home and not the other is red there, not a drift.
/// No engine code reads them yet either way: the configuration still refuses a `postgres://`
/// source and [`crate::source::Reader`] has no PostgreSQL arm, so nothing can hand this flavor to
/// `detect` in production.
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
        // A `TRUNCATE` of a published table arrives as a message of the stream (`pgoutput`'s
        // `Truncate` record; `crate::pgsrc::stream::PgItem::Truncate`), never as a statement, so the
        // engine's statement arm has no keyword to ask this family — which is the one question
        // `SourceCaps::truncate_logged` answers, and the answer the engine's consumer of it needs.
        // Whether the message arrives at all is a different fact, the publication's `publish` list
        // (`pg_publication.pubtruncate`), and the connect pre-flight is where it is settled:
        // `crate::pgsrc::preflight::check_publication` refuses a publication that leaves `truncate`
        // out, with the `ALTER PUBLICATION` the DBA runs. Both homes of these eleven flags answer
        // alike, pinned by `pgsrc::preflight::tests::the_copy_set_and_the_preflight_agree_on_one_caps`.
        truncate_logged: false,
        // Logical decoding sends no DDL: the per-flush catalog re-check is what notices a shape
        // changed.
        ddl_in_stream: false,
        // No two-phase in v1 (lead decision D2.9): the slot is created without `two_phase`, so no
        // transaction is ever logged as prepared and the saved position waits on nothing.
        two_phase: false,
        // An image carries no generated column: pgoutput published none before 18, and after 18
        // (which made `VIRTUAL` the default) only `STORED` ones on request. That is lv-super's
        // answer of 2026-12-03, which S2e's preflight (#668) recorded as the family's — this line
        // and `preflight::caps`'s are one answer, pinned by the test named in the function doc.
        generated_in_image: false,
    }
}

/// The family's answer to `Flavor::dump_anchor_gap`: there is nothing on this side to anchor a dump
/// on. The rule the question is about belongs to another family's server (a dump a node can only
/// *locate* in its own written state); what this family's cursor carries in its `[g=…]` field is the
/// cluster identity — `pg_control_system`'s `system_identifier` with the database name (H1, ha plan
/// §3.2) — which names no position at all. So the answer is the gap: a resume asks for its LSN, and
/// the identity is carried to be *compared* (`pgsrc::resume::verdict`), never to be located in.
pub(crate) fn dump_anchor_gap() -> Option<String> {
    Some(
        "pg_control_system system_identifier with the database name: this family's [g=…] carries \
         the cluster identity, never a written position"
            .to_string(),
    )
}

/// The family's answer to `Flavor::dump_anchor_needs_state`: `false` — the gap above is stated by
/// the family alone (the cursor's `[g=…]` field carries the cluster identity whatever the server's
/// current state is, and this family's stream never anchors a dump by a set at all), so a caller
/// on this flavor is never asked to pay the `gtid_binlog_state` read.
pub(crate) const DUMP_ANCHOR_NEEDS_STATE: bool = false;
