//! The first build of a PostgreSQL source: the exported snapshot (issue #57, PR S3b).
//!
//! MySQL's first build is one transaction: `START TRANSACTION WITH CONSISTENT SNAPSHOT`, a read
//! of the tables, and the binlog position the snapshot was taken at, read from the same moment —
//! the pair the engine streams from afterwards, with nothing missed and nothing doubled. This
//! module is that moment for PostgreSQL, which has no status variable that pairs a snapshot with
//! a WAL position. It gets the pair from the slot instead, in the one statement that makes both
//! atomically:
//!
//! ```text
//! CREATE_REPLICATION_SLOT <slot> LOGICAL pgoutput (SNAPSHOT 'export', FAILOVER true)
//! ```
//!
//! The statement creates the failover-ready slot and answers, in its single row, the position
//! the slot starts from (`consistent_point`) and the name of a snapshot of the database as of
//! that very position. That snapshot is the read's: the session that will read the tables opens
//! a plain `REPEATABLE READ` transaction and makes it *be* the exported snapshot with
//! `SET TRANSACTION SNAPSHOT '<name>'` as the transaction's first statement, and every row the
//! build read then returns is exactly the committed state at `consistent_point` — the fact the
//! live legs of `tests/pgsrc_build.rs` prove against the servers, by committing a write behind
//! the snapshot and showing the read not see it and the stream from the position then deliver it.
//! The same number is where the stream starts: [`resume_from`] is the ordering rule that makes
//! the read and the stream one coverage with no gap and no unprovable overlap.
//!
//! Three rules this module keeps, each one lv-super's for the S-series:
//!
//! - **The export is all-or-nothing.** An exported snapshot belongs to the session that ran the
//!   create, and the protocol retires it at that session's next command or when the session
//!   closes ([`ExportSession`]) — and a slot can only be created once, so there is no "create it
//!   again without the export" path to fall back to, and this module does not pretend there is
//!   one: every failure of the create, of the answer's shape, or of the snapshot setup is an
//!   `Err` the caller reports, never a rebuild that quietly proceeds without a snapshot (which
//!   would read tables at a state the slot's position says nothing about — the silent wrong build
//!   the owner rule forbids).
//! - **No per-event cost anywhere.** The read's statement is composed exactly once per build
//!   ([`BuildRead::start`] — one [`build_read_sql`], one `DECLARE CURSOR`), and every chunk
//!   afterwards is the same fixed `FETCH FORWARD <n>` over the server-side cursor; the
//!   composition is paid once per build, never per chunk, per refresh statement, and never per
//!   event (the stream itself is [`super::stream`], and this
//!   module adds nothing to what it does per message).
//! - **Every cell is read with `try_get`** (lv-super's rule for the PostgreSQL source): the read
//!   asks for `Option<&str>` of each column — the exact type the read's text items produce and
//!   the exact nullability they keep — and a mismatch is an `Err` naming the column, not the
//!   panic `Row::get` takes down the run with.
//!
//! The value codec is the source's one ([`super::read`], E3b): every item is the column's output
//! text, the text the stream prints for the same value, and each cell becomes the row value through
//! [`crate::datum::Datum::from_pg_text`] — the stream's own decoder, so a built row and the same row
//! read again by a refresh, or keyed from the stream, are the same values. The session runs the
//! four text-form GUCs those texts are read under ([`READ_GUCS`], the first four of
//! `crate::target::postgres::session_setup`, pinned equal by a test below so the two cannot
//! drift), and a PostgreSQL layout carries no epoch columns (D1).
//!
//! The statement here is deliberately *not* [`super::transport`]'s `create_slot_sql`: that one
//! is the streaming path's `SNAPSHOT 'nothing'` — a slot whose snapshot nobody would ever read
//! (a snapshot pinned to a slot that only streams is WAL vacuum held for nothing). Both run on a
//! walsender session — `CREATE_REPLICATION_SLOT` is a walsender *command*, which an ordinary SQL
//! session answers `syntax error` (42601, [`super::slot`]'s doc, proven live by
//! [`super::transport`]) — and the difference is the option and what the session does after: the
//! streaming session goes on to `START_REPLICATION`, the export session [`ExportSession`] opens
//! answers the pair and then goes *quiet*, holding the snapshot open for the read. And this is
//! the first build's slot or the whole first build is refused: an existing slot answers `already
//! exists`, which is the *resume* path's answer ([`super::slot`], `super::ha`), not this one's.

use std::num::NonZeroUsize;

use anyhow::{Context, Result};
use futures_util::TryStreamExt;
use mysql_async::Value;

use crate::analyze::ViewPlan;
use crate::catalog::Column;
use crate::dialect::Family;
use crate::mv::Layout;

use super::slot::parse_cursor;
use super::transport::{check_slot_name, Options};
use super::walsender::Walsender;

/// The pair the first build is built on: the slot's start position and the snapshot of the
/// database as of that position, as the one `CREATE_REPLICATION_SLOT … SNAPSHOT 'export'`
/// statement answered them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExportedSnapshot {
    /// The slot this snapshot belongs to: the name [`ExportSession::export`] was asked to
    /// create, echoed back by the server (the echo is checked — see [`parse_export_row`]).
    pub slot: String,
    /// The slot's `consistent_point`, as a number: the LSN below which everything the snapshot
    /// shows is delivered, and the point the stream starts from ([`resume_from`]). Persisted as
    /// the cursor text of [`super::slot::cursor_text`], the one form [`super::super::meta`]
    /// writes and [`super::ha`] reads.
    pub consistent_point: u64,
    /// The exported snapshot's identifier, as the server spelled it (`pg_export_snapshot`'s
    /// text: hex groups separated by dashes). Sent back verbatim, and only if it is still
    /// spelled that way ([`set_snapshot_sql`]).
    pub snapshot: String,
    /// The cluster this position was read on, as THIS session's `IDENTIFY_SYSTEM` answered it
    /// ([`ExportSession::open`], before the create): the save side of the first build's cursor, so
    /// the position a first build persists names its server exactly like every position a stream
    /// confirms does. A build's cursor that carried a bare LSN would be resumed as
    /// [`super::resume::ServerIdentity::Unproven`] — a stopped first restart, on a run that did
    /// nothing wrong.
    pub identity: super::resume::ClusterIdentity,
}

impl ExportedSnapshot {
    /// The cursor a first build persists for this position: the `consistent_point` in
    /// [`super::slot`]'s one form, plus the `[g=…]` field this snapshot's own server answered with.
    ///
    /// This is the text [`super::super::meta`] writes to `binlog_cursor`, the text
    /// [`super::resume::saved`] reads the claim back out of at the next start, and therefore the
    /// reason the first restart is a resume rather than a stop: the guard can attribute a position a
    /// build saved to the cluster that wrote it, in the same words a stream uses
    /// ([`super::resume::ClusterIdentity::cursor_text`] is the one renderer of both).
    pub fn cursor(&self) -> String {
        self.identity.cursor_text(self.consistent_point)
    }
}

/// The one statement that makes a first build's slot: the same failover-ready slot of
/// [`Slot::create`] (the owner's HA fold of 2026-12-03: `FAILOVER true` is what survives a
/// promotion), and the difference the whole module exists for — `SNAPSHOT 'export'`, which
/// makes the server take a snapshot at the slot's `consistent_point` and answer its name.
///
/// The options form (not the legacy `EXPORT_SNAPSHOT` keyword) is the one both of the floor's
/// majors answer with all four columns; `super::transport`'s comment on its own `'nothing'`
/// spells out why the option form is the family's. The name is a validated slot name already
/// ([`ExportSession::open`] ran the same [`check_slot_name`] the transport's own create
/// applies), which is what lets it stand unquoted.
fn export_create_sql(slot: &str) -> String {
    format!("CREATE_REPLICATION_SLOT {slot} LOGICAL pgoutput (SNAPSHOT 'export', FAILOVER true)")
}

/// The four text-form GUCs the session runs before its snapshot transaction: the first four of
/// [`crate::target::postgres::session_setup`], which is the crate's one statement of what the
/// forms the source's decoder (`crate::datum::Datum::from_pg_text`) reads are (`TimeZone='UTC'`,
/// `DateStyle='ISO'`, `bytea_output='hex'`, `extra_float_digits=1`). The fifth — the swap's `lock_timeout` — belongs to a target session
/// doing DDL and has no meaning for a read. The test below pins the four equal to the target's,
/// so the read cannot quietly decode forms the session never asked for.
pub(crate) const READ_GUCS: [&str; 4] = [
    "SET TimeZone = 'UTC'",
    "SET DateStyle = 'ISO'",
    "SET bytea_output = 'hex'",
    "SET extra_float_digits = 1",
];

/// The transaction the snapshot is set into. Plain `REPEATABLE READ`, as the plan names it:
/// `SET TRANSACTION SNAPSHOT` must be the transaction's first statement and its isolation level
/// must be one that keeps a single snapshot for the whole transaction, and anything weaker would
/// let the read advance into later commits between statements.
pub(crate) const BEGIN_SQL: &str = "BEGIN ISOLATION LEVEL REPEATABLE READ";

/// `SET TRANSACTION SNAPSHOT '<name>'`, with the name the server printed.
///
/// The name is embedded as a literal, and it is *checked* rather than escaped: the snapshot name
/// is server-issued text of a fixed shape (hex groups and dashes), and anything else is not a
/// snapshot name at all — accepting a name outside that shape and dressing it in quotes would
/// put whatever the answer carried into the session's statement. A refusal here means the export
/// row was read wrong or the server is not the one this module speaks to; either way the answer
/// is an `Err` naming the text, never a guess.
fn set_snapshot_sql(snapshot: &str) -> Result<String> {
    let ok = !snapshot.is_empty() && snapshot.chars().all(|c| c.is_ascii_hexdigit() || c == '-');
    anyhow::ensure!(
        ok,
        "the exported snapshot name `{snapshot}` is not the hex-and-dashes form the server \
         prints: a name this shape cannot be a snapshot, and the read refuses to send it into \
         the session as one",
    );
    Ok(format!("SET TRANSACTION SNAPSHOT '{snapshot}'"))
}

/// The four cells of a `CREATE_REPLICATION_SLOT … (SNAPSHOT 'export')` answer, column names as
/// the server's own documentation names them; each is read as `Option<&str>` (the all-`::text`
/// rule of this crate's PostgreSQL reads — see [`super::slot`]'s `CURRENT_SQL`) and each carries
/// its own nullability, which the checks below are written against.
const EXPORT_COLUMNS: [&str; 4] = [
    "slot_name (name, NOT NULL)",
    "consistent_point (pg_lsn, NOT NULL)",
    "snapshot_name (text, NULL only when nothing was exported)",
    "output_plugin (name, NOT NULL)",
];

/// The pure reading of a create answer (the statement itself is [`export`], and this is what a
/// lib test can hold). Every failure is an `Err`, and none of them is a fallback: an export that
/// did not happen is a *failed first build*, reported, not a build to continue without the
/// snapshot — the read that proceeds without the exported snapshot sees a table state the
/// slot's position makes no promise about, and rows silently missing from a view is the failure
/// this whole PR exists to make impossible.
///
/// `cols` is the answer's four cells in order, each as the server's text or `None` for NULL.
/// `identity` is the session's own [`super::resume::ClusterIdentity`] — read by
/// [`ExportSession::open`] on this very session, which is what lets the cursor this build saves
/// name the server its position came from ([`ExportedSnapshot::cursor`]).
pub(crate) fn parse_export_row(
    slot: &str,
    cols: [Option<&str>; 4],
    identity: super::resume::ClusterIdentity,
) -> Result<ExportedSnapshot> {
    // The echo: the statement named this slot, and the answer must be about it. A different name
    // means the rows were read off the wrong statement or the session is shared — either way
    // nothing below this point can be trusted.
    anyhow::ensure!(
        cols[0] == Some(slot),
        "CREATE_REPLICATION_SLOT answered about slot {:?} while `{slot}` was created: the \
         snapshot and the position must belong to this slot, and they do not",
        cols[0]
    );
    let at = cols[1].ok_or_else(|| {
        anyhow::anyhow!(
            "CREATE_REPLICATION_SLOT {slot}: the answer carries no consistent_point: a slot \
             without a position cannot pair a read with a stream, so the first build cannot \
             start (an export that did not happen is an error, not a rebuild)"
        )
    })?;
    let consistent_point = parse_cursor(at)
        .with_context(|| format!("CREATE_REPLICATION_SLOT {slot}: consistent_point `{at}`"))?;
    // The whole point of this statement: a slot created `SNAPSHOT 'export'` that answers no
    // snapshot name did not export one (NULL is what `SNAPSHOT 'nothing'` answers — seeing it
    // here means the server took the options differently than asked, which no caller may paper
    // over by creating the slot again without the export: the name is taken, and the promise
    // was made at a position nobody has a snapshot of).
    let snapshot = cols[2].ok_or_else(|| {
        anyhow::anyhow!(
            "CREATE_REPLICATION_SLOT {slot} with (SNAPSHOT 'export') answered no snapshot name: \
             the export did not happen, and the first build stops here — reading the tables \
             without the exported snapshot would be reading a state the slot's position says \
             nothing about (fix the cause the server printed, or drop the slot and retry the \
             export, never fall back to a read without a snapshot)"
        )
    })?;
    if let Some(plugin) = cols[3] {
        anyhow::ensure!(
            plugin == "pgoutput",
            "CREATE_REPLICATION_SLOT {slot}: the answer names output plugin `{plugin}`, and \
             this reader speaks pgoutput — a slot of another plugin streams messages this stream \
             would decode into garbage",
        );
    }
    Ok(ExportedSnapshot {
        slot: slot.to_string(),
        consistent_point,
        snapshot: snapshot.to_string(),
        identity,
    })
}

/// The session the export runs on — its own, dedicated, and quiet after the one statement.
///
/// `CREATE_REPLICATION_SLOT` is a walsender **command**: an ordinary SQL session answers it
/// `syntax error at or near "CREATE_REPLICATION_SLOT"` (42601 — [`super::slot`]'s module doc, and
/// [`super::transport`] proves it live on the servers), and a walsender answers only the
/// simple-query protocol. So this is a `replication=database` session opened through the crate's
/// own [`Walsender`] — the same dial-in, TLS reading and startup grammar the stream uses, not a
/// second one — and [`ExportSession::export`] runs the statement over its `simple_query`.
///
/// The session then goes quiet, and that is a server rule, not a style choice: the replication
/// protocol makes the exported snapshot valid only *"until a new command is executed on this
/// connection or the replication connection is closed"* (`protocol-replication.html`). The caller
/// keeps this value alive and runs **nothing** on it until the build's last read has finished;
/// the read's sessions are elsewhere (plain sessions, [`BuildRead::start`]). Dropping it ends
/// the session and with it the snapshot — which is what a finished build wants, and nothing
/// else: the slot itself is persistent the moment the statement answered, and outlives this
/// session like every other slot of the instance ([`super::slot`]).
pub struct ExportSession {
    ws: Walsender,
    slot: String,
    /// What this session's `IDENTIFY_SYSTEM` answered, read at [`ExportSession::open`] before the
    /// create (the same read the stream's own connect makes, through
    /// [`super::resume::facts_of`]): the snapshot's save side, so the cursor a first build persists
    /// is rendered from the facts of the server that made the slot.
    identity: super::resume::ClusterIdentity,
}

impl ExportSession {
    /// Opens the export session for `slot` on `dsn`. `publication` and `options` are the ones
    /// this instance's stream will use — the export statement reads neither, but the session is
    /// configured exactly as a streaming one ([`super::transport::replication_config`], the same
    /// DSN reading, TLS decision and startup parameters), so the server sees one kind of
    /// lazyview session and the caller passes one pair of settings. The name goes through the
    /// transport's own [`check_slot_name`] — the rule that lets it stand unquoted in the
    /// statement — before the session is even opened.
    ///
    /// Then it reads its server, on this session, before the create: the version floor (the same
    /// [`super::transport::check_server_version`] the streaming connect applies, which here is the
    /// proof before a statement `FAILOVER true` would fail on) and the cluster's identity
    /// ([`super::resume::facts_of`], the one `IDENTIFY_SYSTEM` of this build). Both are read BEFORE
    /// [`ExportSession::export`] and never after it: the snapshot this session exports is alive only
    /// until the next command on this connection, so everything the session has to ask comes first
    /// and everything after the create is quiet.
    pub async fn open(dsn: &str, slot: &str, publication: &str, options: &Options) -> Result<Self> {
        check_slot_name(slot)
            .with_context(|| format!("the export session's slot name `{slot}`"))?;
        let (cfg, tls) = super::transport::replication_config(dsn, slot, publication, options)?;
        let mut ws = Walsender::connect(cfg, tls)
            .await
            .with_context(|| format!("opening the export session for slot `{slot}`"))?;
        let version = super::transport::read_server_version(&mut ws)
            .await
            .context("reading the server version on the export session")?;
        super::transport::check_server_version(version)?;
        let identity = super::resume::facts_of(&mut ws)
            .await
            .with_context(|| {
                format!("reading the identity of the export server for slot `{slot}`")
            })?
            .identity();
        Ok(Self {
            ws,
            slot: slot.to_string(),
            identity,
        })
    }

    /// The slot this session exists to export.
    pub fn name(&self) -> &str {
        &self.slot
    }

    /// The one statement, and its one row: the failover-ready slot `SNAPSHOT 'export'`, and the
    /// pair read out of the answer by [`parse_export_row`] — every failure an `Err`, never a
    /// fallback (the module doc's first rule). Runs once per session: this statement, like any
    /// second command here, retires the snapshot the first produced ([`ExportSession`]'s doc).
    ///
    /// Not idempotent, and deliberately so: an existing name answers `already exists`, and *that*
    /// is an error here too — the snapshot can only be taken while the slot is created, so a
    /// first build whose slot already exists has no snapshot to read at, and the caller decides
    /// between resume ([`super::slot::Slot::current`], the position a restart stops at) and the
    /// re-baseline [`super::ha`] prints. There is no path in this module that creates a slot
    /// without the export "so that something can proceed".
    pub async fn export(&self) -> Result<ExportedSnapshot> {
        let sql = export_create_sql(&self.slot);
        let rows = self.ws.simple_query(&sql).await.with_context(|| {
            format!(
                "creating the first build's slot `{}` with its snapshot",
                self.slot
            )
        })?;
        // The statement answers exactly one row of the four documented columns; anything else
        // is the session answering something other than this statement, and nothing below a
        // misread row can be trusted.
        anyhow::ensure!(
            rows.len() == 1,
            "CREATE_REPLICATION_SLOT {} answered {} rows: the statement answers exactly one, so \
             more means this session is answering something other than this statement",
            self.slot,
            rows.len(),
        );
        let cells = rows.first().expect("checked to be exactly one row above");
        anyhow::ensure!(
            cells.len() == EXPORT_COLUMNS.len(),
            "CREATE_REPLICATION_SLOT {} answered {} columns and not the four documented ones \
             ({})",
            self.slot,
            cells.len(),
            EXPORT_COLUMNS.join(", "),
        );
        // Simple-query cells are raw text bytes, read exactly as documented (only the snapshot
        // name may be NULL) and never pasted onward unexamined: the UTF-8 check keeps even a
        // hostile answer to a named column's error, in the same shape `try_get` gives the
        // extended-protocol reads elsewhere. This is not a tokio_postgres row read: `cells` is
        // the walsender's `QueryRow`, a `Vec<Option<Bytes>>` (pgwire-replication 0.5.0), so
        // `cells.get(i)` is a slice lookup returning an `Option` and cannot panic.
        let mut cols = [None; 4];
        for (i, what) in EXPORT_COLUMNS.iter().enumerate() {
            cols[i] = match cells.get(i).and_then(|c| c.as_deref()) {
                None => None,
                Some(bytes) => Some(std::str::from_utf8(bytes).with_context(|| {
                    format!("CREATE_REPLICATION_SLOT column {i} ({what}) is not valid UTF-8")
                })?),
            };
        }
        parse_export_row(&self.slot, cols, self.identity.clone())
    }
}

/// Where the stream that carries this build's later changes starts: the ordering rule that
/// makes the snapshot read and the stream one coverage of the timeline.
///
/// - `saved`: the cursor the instance has for this view (its `Cursor` row). There is none for a
///   first build, and the answer is then exactly the slot's `consistent_point`: every committed
///   transaction at or below it is already in the read, and every one above it arrives from the
///   stream. The resume cursor *equals* the slot's position, which `tests/pgsrc_build.rs` pins
///   against real servers by the round trip the spec names.
/// - A `saved` position at or above the point: a resume, and the saved position wins — it is
///   where this instance actually stopped, past what the read covered. (`Some` above the export
///   point means the caller has a position this slot never carried the WAL of before this
///   statement ran; that is the resume shape [`super::stream`] builds its start from, and the
///   caller persists whichever number this returns.)
/// - A `saved` position *below* the point is refused, and the refusal is the ordering assertion:
///   the rows between the two positions are already inside the snapshot the read took, and a
///   stream started below them would replay transactions into a view whose read never had a
///   chance to miss them — the pair has no gap only when the stream starts at or above the
///   point. Below it, the two answers belong to different moments and the build is wrong at its
///   base, so it is redone, not continued.
pub fn resume_from(exported: &ExportedSnapshot, saved: Option<u64>) -> Result<u64> {
    match saved {
        None => Ok(exported.consistent_point),
        Some(at) if at >= exported.consistent_point => Ok(at),
        Some(at) => Err(anyhow::anyhow!(
            "the saved position {} is below the snapshot's consistent_point {}: the read already \
             covers everything up to the point, so a stream from the saved position would replay \
             transactions the view's own read accounted for — the pair is only gap-free starting \
             at the point, which means this build is redone, not resumed",
            super::slot::cursor_text(at),
            super::slot::cursor_text(exported.consistent_point),
        )),
    }
}

/// The statement a build read declares its cursor for (E3a): the plan's own whole-rows statement —
/// printed in the plan's family when the layout was finished ([`Layout::source_sql`], B2's tree,
/// every hidden column included) — as a derived table whose columns are renamed by position and each
/// read as its output text under this layout's own name ([`super::read::text_read`]):
///
/// ```text
/// SELECT CASE WHEN _lv_read.c1 IS NULL THEN NULL ELSE pg_catalog.format('%s', _lv_read.c1) END
///        AS "<name 1>", … FROM (<rows statement>) AS _lv_read(c1, …)
/// ```
///
/// Composition around a finished statement, never a rewrite of it: nothing inside the rows
/// statement is scanned or requoted (the legacy `dialect::postgres::source_select` scanner is not
/// on this path), and the column alias list is what lets two items share a label or carry none —
/// the cells are mapped by position, the labels are for the operator's eyes. Every label is quoted
/// by the target's one quoting function, so a mixed-case name survives the fold. A count of columns
/// that differs from the statement's is the server's error naming both, never a misread row.
///
/// `Err`: a plan that is not PostgreSQL's (its text is another family's SQL, which this server
/// would read differently), or a UNION ALL plan, whose branch reads are not written for this family.
/// Once per build read, never per chunk or event.
pub fn build_read_sql(layout: &Layout, plan: &ViewPlan) -> Result<String> {
    anyhow::ensure!(
        plan.family == Family::Postgres,
        "view `{}` was planned as {:?} SQL: a PostgreSQL source reads only a plan of its own family",
        plan.name,
        plan.family
    );
    anyhow::ensure!(
        plan.branch.is_none() && plan.branches.is_none(),
        "view `{}`: a UNION ALL read on a PostgreSQL source is not supported",
        plan.name
    );
    Ok(super::read::text_read(
        &layout.source_sql(None),
        &layout.column_labels(),
    ))
}

/// The decoder of each layout column ([`super::read::decoder`] of the column's catalog pair): built
/// once per read, never per row.
fn layout_decoders(layout: &Layout) -> Vec<Column> {
    layout
        .cols
        .iter()
        .map(|c| super::read::decoder_of(&c.name, &c.data_type, &c.column_type, c.nullable))
        .collect()
}

/// The cursor the build read declares into its snapshot transaction. One per read; the plan's
/// hash makes it distinctive in `pg_stat_activity` (where an abandoned read shows up) without
/// making the name depend on anything that has to be re-parsed.
fn cursor_name(plan: &ViewPlan) -> String {
    format!("lv_build_{}", plan.hash)
}

/// The `DECLARE` that binds the composed read to the cursor — the read's statement, composed by
/// [`build_read_sql`] exactly once per build and then never re-read: every chunk afterwards is
/// [`fetch_sql`]. `read` has already refused what it could not read; this function adds no SQL of
/// its own around it beyond the cursor.
fn declare_sql(cursor: &str, read: &str) -> String {
    format!("DECLARE {cursor} CURSOR FOR {read}")
}

/// The one statement every chunk of the read takes: `FETCH FORWARD <n> FROM <cursor>`. `rows` is
/// this module's own `usize` (digits, by construction) and `cursor` comes from [`cursor_name`],
/// so neither carries text that came in from a plan or a parameter. It is rendered and prepared
/// once per read and chunk size ([`BuildRead::next_chunk`]), never per chunk.
fn fetch_sql(cursor: &str, rows: usize) -> String {
    format!("FETCH FORWARD {rows} FROM {cursor}")
}

/// How many rows one [`BuildRead::next_chunk`] asks the cursor for: a count that cannot be zero.
///
/// `FETCH FORWARD 0` and a cursor that has run out answer with the same thing — no rows — and the
/// read has no other way to tell the two apart. A caller whose chunk size came from a configuration
/// that permitted `0` would therefore watch a build finish having read nothing, with no error
/// anywhere: the rows are not missing, they were never asked for. Carrying the count as a
/// [`NonZeroUsize`] makes that state unrepresentable, and [`Self::new`] is the one place a number
/// becomes a request, where the refusal can say what `0` would have been mistaken for.
///
/// The engine's own chunk size cannot be `0` today either: `src/config.rs` refuses
/// `LAZYVIEW_QUERY_CHUNK=0` when it reads the setting, so a service with that value never starts.
/// That check is the operator's (one clear message at startup, long before a cursor is declared);
/// this type is the caller's, and it is what keeps the rule true for the callers that never went
/// through the configuration — a test, a tool, or the incremental path that asks for its own counts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChunkRows(NonZeroUsize);

impl ChunkRows {
    /// A count as a request, or the reason it is not one.
    pub fn new(rows: usize) -> Result<Self> {
        NonZeroUsize::new(rows)
            .with_context(|| {
                format!(
                    "{rows} is not a chunk: a cursor asked for {rows} rows answers with none, \
                     which is what a read that is over answers with"
                )
            })
            .map(Self)
    }

    /// The count, for [`fetch_sql`].
    pub fn get(self) -> usize {
        self.0.get()
    }
}

/// The build's read itself: the snapshot transaction, the rendered plan as its server-side
/// cursor, and rows in chunks — each cell arriving as its column's output text, read with
/// `try_get` and turned into a row value by the stream's own decoder
/// ([`super::read::decode_row`]).
///
/// The read lives on the session it opened its transaction on, and the transaction is the
/// snapshot: whoever starts a [`BuildRead`] on a client owns that client until [`BuildRead::finish`]
/// (or the client itself goes, which ends the transaction with it). A read that is left unfinished
/// pins the exported snapshot exactly as surely as an unclosed cursor pins nothing being vacuumed:
/// it is a read-only transaction, so what it holds is the slot's `catalog_xmin` and the rows the
/// snapshot still needs, and [`BuildRead::finish`] is how a build gives them back.
pub struct BuildRead<'c> {
    client: &'c tokio_postgres::Client,
    /// The decoder of each layout column ([`layout_decoders`]), built once when the read starts
    /// (O(columns)), so a cell costs its parse only.
    cols: Vec<Column>,
    cursor: String,
    /// The one rendering of the plan's read, kept for the context of every failure after this
    /// point: a `FETCH` that fails is this statement failing, and the operator should see it.
    read: String,
    /// Whether a `FETCH` has already answered no rows: past the end, a cursor answers empty
    /// forever, and the flag is only so `next_chunk` can say so without a round trip.
    exhausted: bool,
    /// [`fetch_sql`] for the chunk size asked last, prepared on this session: every chunk of that
    /// size is one Bind/Execute of it, with no text rendered and no Parse/Describe round trip.
    fetch: Option<(ChunkRows, tokio_postgres::Statement)>,
    /// Row vectors of written chunks, emptied, handed back by [`Self::recycle`]: the next chunk
    /// fills them before it allocates one. At most one chunk's rows.
    spare: Vec<Vec<Value>>,
}

impl<'c> BuildRead<'c> {
    /// Opens the build's read on `client`: the four [`READ_GUCS`], [`BEGIN_SQL`], the snapshot
    /// as the transaction's first real statement ([`set_snapshot_sql`] — the name the export
    /// answered, checked on the way), and the plan rendered **once**
    /// ([`build_read_sql`], the layout's own names on every column) bound as a
    /// server-side cursor. From here, everything is [`fetch_sql`].
    ///
    /// The exported snapshot is another session's: it lives on the [`ExportSession`] that ran
    /// the create, is retired by that session's next command, and dies when it closes — so the
    /// caller keeps that session alive and untouched for the read's whole life (the same
    /// fragility [`super::ha`] documents for a lost slot), and any *other* session may set the
    /// snapshot as its transaction's first statement. A snapshot whose exporter went answers
    /// `snapshot "…" does not exist`, in the error this call surfaces verbatim rather than
    /// retrying: a read that started after its snapshot died must not quietly continue on a
    /// later state.
    pub async fn start(
        client: &'c tokio_postgres::Client,
        layout: &'c Layout,
        plan: &ViewPlan,
        exported: &ExportedSnapshot,
    ) -> Result<Self> {
        Self::open(client, layout, plan, Some(exported)).await
    }

    /// [`BuildRead::start`] for a build outside the first wave: the read's own `REPEATABLE READ`
    /// snapshot, taken by its first statement. The caller starts such a build only where every
    /// transaction the stream delivered so far is proven visible (the flush fence), so this snapshot
    /// holds all of them and the stream replays what comes after by key.
    pub async fn start_fresh(
        client: &'c tokio_postgres::Client,
        layout: &'c Layout,
        plan: &ViewPlan,
    ) -> Result<Self> {
        Self::open(client, layout, plan, None).await
    }

    async fn open(
        client: &'c tokio_postgres::Client,
        layout: &'c Layout,
        plan: &ViewPlan,
        exported: Option<&ExportedSnapshot>,
    ) -> Result<Self> {
        for guc in READ_GUCS {
            client
                .batch_execute(guc)
                .await
                .with_context(|| format!("the build read's session form: {guc}"))?;
        }
        client
            .batch_execute(BEGIN_SQL)
            .await
            .context("the build read's snapshot transaction")?;
        if let Some(exported) = exported {
            let set = set_snapshot_sql(&exported.snapshot).with_context(|| {
                format!("the snapshot `{}` the export answered", exported.snapshot)
            })?;
            client.batch_execute(&set).await.with_context(|| {
                format!("setting the exported snapshot `{}`", exported.snapshot)
            })?;
        }
        // The one rendering per build — see the module doc's cost rule. The first build reads the
        // whole view; a filtered read is an incremental lookup's, and this module has none.
        let read = build_read_sql(layout, plan)
            .with_context(|| format!("the PostgreSQL build read of view `{}`", plan.name))?;
        let cursor = cursor_name(plan);
        client
            .batch_execute(&declare_sql(&cursor, &read))
            .await
            .with_context(|| format!("declaring the build read's cursor: {read}"))?;
        Ok(Self {
            client,
            cols: layout_decoders(layout),
            cursor,
            read,
            exhausted: false,
            fetch: None,
            spare: Vec::new(),
        })
    }

    /// The next `rows` rows of the read, appended to `into` in layout order; answers how many it
    /// appended. Every cell is the output text the read asked for (as `Option<&str>`, the exact type
    /// and nullability — never `Row::get`), and every cell becomes its row value through the
    /// stream's own decoder ([`super::read::decode_into`], one decoder per column of the read),
    /// which the target's diff read is pinned to agree with. The row's cells are
    /// taken **by position**, the rule the read was built on: the labels the read wrote are
    /// the layout's names for the operator's benefit, never the key anything is looked up by
    /// (two projection items may share a label).
    ///
    /// A read that has run out says so (0), and stays said; asking for nothing is not how that is
    /// said, which is what [`ChunkRows`] is for.
    ///
    /// Cost per chunk: one Bind/Execute of the prepared `FETCH FORWARD <rows>` (prepared on the
    /// first chunk of a size, [`Self::fetch`]), its rows decoded as they stream in, no `Vec` of
    /// driver rows. Allocations of ours: none once [`Self::recycle`] has handed rows back; each
    /// row's vector is a spare one when there is one. Per row: the driver's `Row` (its field ranges);
    /// per non-NULL text, bytea or unparsable cell: the bytes of its `Value`, which the target's
    /// `INSERT` binds. Rows held: `rows` at most, in `into`.
    pub async fn next_chunk(
        &mut self,
        rows: ChunkRows,
        into: &mut Vec<Vec<Value>>,
    ) -> Result<usize> {
        if self.exhausted {
            return Ok(0);
        }
        let fetch = self.fetch_for(rows).await?;
        let stream = self
            .client
            .query_raw(
                &fetch,
                std::iter::empty::<&(dyn tokio_postgres::types::ToSql + Sync)>(),
            )
            .await
            .with_context(|| {
                format!(
                    "the build read stopped after its cursor opened: {}",
                    self.read
                )
            })?;
        let mut stream = std::pin::pin!(stream);
        let mut got = 0;
        while let Some(row) = stream.try_next().await.with_context(|| {
            format!(
                "the build read stopped after its cursor opened: {}",
                self.read
            )
        })? {
            // (The read and the layout are rendered from one plan, so a column count that differs
            // means one of them is not the plan's: `decode_into` refuses it, naming the read.)
            let mut values = self
                .spare
                .pop()
                .unwrap_or_else(|| Vec::with_capacity(self.cols.len()));
            super::read::decode_into(&row, &self.cols, "the build read", &mut values)
                .with_context(|| format!("the build read: {}", self.read))?;
            into.push(values);
            got += 1;
        }
        if got == 0 {
            self.exhausted = true;
        }
        Ok(got)
    }

    /// The prepared [`fetch_sql`] for `rows`: the cached one when the size is the last one asked
    /// (every chunk of a fill), else rendered and prepared once on this session. A handle clone is
    /// a reference count, no allocation.
    async fn fetch_for(&mut self, rows: ChunkRows) -> Result<tokio_postgres::Statement> {
        if let Some((n, s)) = &self.fetch {
            if *n == rows {
                return Ok(s.clone());
            }
        }
        let sql = fetch_sql(&self.cursor, rows.get());
        let prepared = self
            .client
            .prepare(&sql)
            .await
            .with_context(|| format!("preparing `{sql}` for the build read: {}", self.read))?;
        self.fetch = Some((rows, prepared.clone()));
        Ok(prepared)
    }

    /// Takes back the rows of a chunk its caller has written, emptied: the next
    /// [`Self::next_chunk`] fills these vectors before it allocates one. Drains `rows`; O(rows).
    pub fn recycle(&mut self, rows: &mut Vec<Vec<Value>>) {
        self.spare.extend(rows.drain(..).map(|mut r| {
            r.clear();
            r
        }));
    }

    /// Closes the cursor and ends the snapshot transaction, releasing what the read pinned
    /// ([`BuildRead`]'s doc on what leaving it open costs). Read-only throughout, so `COMMIT`
    /// and `ROLLBACK` are the same release; `COMMIT` is what a finished read's transaction
    /// should say about itself.
    pub async fn finish(self) -> Result<()> {
        self.client
            .batch_execute(&format!("CLOSE {}; COMMIT", self.cursor))
            .await
            .with_context(|| format!("closing the build read's cursor {}", self.cursor))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The answer row of a real export, as the four text cells arrive from `try_get`.
    fn row<'a>(
        name: &'a str,
        at: &'a str,
        snap: Option<&'a str>,
        plugin: &'a str,
    ) -> [Option<&'a str>; 4] {
        [Some(name), Some(at), snap, Some(plugin)]
    }

    /// The build read's composition (E3a): the rows statement untouched inside, its columns renamed
    /// by position (so two items may share a label, or carry none of their own), each cast to text
    /// under its label quoted the PostgreSQL way — a mixed-case label survives the fold.
    #[test]
    fn the_build_read_casts_the_plans_columns_by_position() {
        let item = |c: &str, label: &str| {
            format!(
                "CASE WHEN _lv_read.{c} IS NULL THEN NULL ELSE pg_catalog.format('%s', \
                 _lv_read.{c}) END AS \"{label}\""
            )
        };
        assert_eq!(
            super::super::read::text_read(
                "SELECT \"Id\", count(*), count(*) FROM t GROUP BY \"Id\"",
                &["Id".into(), "count".into(), "count_2".into()],
            ),
            format!(
                "SELECT {}, {}, {} \
                 FROM (SELECT \"Id\", count(*), count(*) FROM t GROUP BY \"Id\") \
                 AS _lv_read(c1, c2, c3)",
                item("c1", "Id"),
                item("c2", "count"),
                item("c3", "count_2")
            )
        );
    }

    /// A chunk of `0` is refused where the count becomes a request, not where the cursor is asked.
    /// The two answers a read gives — "nothing this time" and "there is nothing left" — are the same
    /// bytes, so a caller that asked for 0 rows would have no way to tell that its build read
    /// nothing; the type is what makes the question unaskable.
    #[test]
    fn a_chunk_of_zero_rows_is_refused_where_it_is_made() {
        assert_eq!(
            ChunkRows::new(1).expect("one row is a chunk").get(),
            1,
            "the smallest chunk that means something stays askable"
        );
        let text = ChunkRows::new(0)
            .expect_err("0 rows asks for nothing, so it is not a chunk")
            .to_string();
        assert!(
            text.contains("0 is not a chunk"),
            "the refusal names the count it refused: {text}"
        );
        assert!(
            text.contains("a read that is over"),
            "and what the empty answer would have been taken for: {text}"
        );
    }

    /// The cluster a scripted export session's `IDENTIFY_SYSTEM` answered. An `ExportedSnapshot`
    /// always names its server — the create and the identity read are the same session
    /// ([`ExportSession::open`]) — so every row this file parses is parsed with one, and the digits
    /// are the sample identity `crate::source::postgres::cursor`'s tests use.
    fn built_on() -> crate::pgsrc::resume::ClusterIdentity {
        crate::pgsrc::resume::ClusterIdentity {
            system_identifier: "7001234567890123456".to_string(),
            database: "lvtest".to_string(),
            timeline: 1,
        }
    }

    /// [`parse_export_row`] as the session calls it: a row, and the identity this session read.
    fn parsed(slot: &str, cols: [Option<&str>; 4]) -> Result<ExportedSnapshot> {
        parse_export_row(slot, cols, built_on())
    }

    /// The export's statement: the option spelling of `SNAPSHOT 'export'` (the form the floor's
    /// majors answer with all four columns), `FAILOVER true` (the HA flag `Slot::create` and
    /// `super::transport`'s own create carry — the first build's slot is the instance's slot,
    /// it survives a promotion like every other), and the validated name unquoted.
    #[test]
    fn the_export_statement_is_the_one_the_server_answers_a_snapshot_with() {
        let sql = export_create_sql("lv_orders_eu_1");
        assert_eq!(
            sql,
            "CREATE_REPLICATION_SLOT lv_orders_eu_1 LOGICAL pgoutput \
             (SNAPSHOT 'export', FAILOVER true)"
        );
        // The two statements of the transaction that reads by the snapshot: plain
        // `REPEATABLE READ` (the plan's word for it), and nothing implicit about either.
        assert_eq!(BEGIN_SQL, "BEGIN ISOLATION LEVEL REPEATABLE READ");
        // The chunk statement is fixed text: what varies per chunk is the count this module
        // chose, never anything the plan or a parameter wrote — the once-per-build render rule.
        assert_eq!(
            fetch_sql("lv_build_aab11", 256),
            "FETCH FORWARD 256 FROM lv_build_aab11"
        );
        assert_eq!(
            declare_sql("lv_build_aab11", "SELECT (id)::text AS \"id\" FROM t"),
            "DECLARE lv_build_aab11 CURSOR FOR SELECT (id)::text AS \"id\" FROM t"
        );
    }

    /// The row that is not an export is an error, and the error is not a rebuild: the NULL of a
    /// slot that exported nothing (what `SNAPSHOT 'nothing'` answers — a create that did not do
    /// what this module asked) is refused with the reason, and no fallback to a slot without a
    /// snapshot exists to reach. The other unreadable answers fail the same way: no position,
    /// a foreign slot echo, another plugin.
    #[test]
    fn a_failed_export_is_an_error_not_a_rebuild() {
        // The shape `SNAPSHOT 'nothing'` answers: NULL where the snapshot name belongs.
        let e = parsed("lv_s", row("lv_s", "1/C298450", None, "pgoutput")).unwrap_err();
        let msg = e.to_string();
        assert!(msg.contains("export") && msg.contains("snapshot"), "{msg}");
        assert!(
            msg.contains("never fall back"),
            "the message must close the door this module has no fallback behind: {msg}"
        );
        // No position: a slot whose answer carries no `consistent_point` cannot pair the read
        // with the stream — a silent 0 would read as a slot at the start of the WAL.
        let e = parsed(
            "lv_s",
            [
                Some("lv_s"),
                None,
                Some("00000003-00000042-00000001"),
                Some("pgoutput"),
            ],
        )
        .unwrap_err()
        .to_string();
        assert!(e.contains("consistent_point"), "{e}");
        // A malformed position names what it could not read (the same parse `Cursor` round-
        // trips, so the number the build persists is the number the stream starts at).
        let e = parsed("lv_s", row("lv_s", "not-an-lsn", Some("A-B"), "pgoutput"))
            .unwrap_err()
            .to_string();
        assert!(e.contains("`not-an-lsn`"), "{e}");
        // The echo: a row about another slot is not an answer about ours.
        let e = parsed("lv_s", row("lv_other", "1/1", Some("A-B"), "pgoutput"))
            .unwrap_err()
            .to_string();
        assert!(e.contains("lv_other"), "{e}");
        // Another plugin is not a stream this reader speaks.
        let e = parsed("lv_s", row("lv_s", "1/1", Some("A-B"), "test_decoding"))
            .unwrap_err()
            .to_string();
        assert!(e.contains("test_decoding"), "{e}");
    }

    /// The happy row reads exactly: the position is the number `Cursor` persists
    /// (`slot::cursor_text`'s and `slot::parse_cursor`'s pair), and the snapshot keeps the
    /// server's own spelling.
    #[test]
    fn the_exported_row_reads_to_the_pair_the_build_is_built_on() {
        let got = parsed(
            "lv_s",
            row(
                "lv_s",
                "1/C298450",
                Some("00000003-00000042-00000001"),
                "pgoutput",
            ),
        )
        .unwrap();
        assert_eq!(got.slot, "lv_s");
        assert_eq!(got.consistent_point, (1 << 32) | 0x0C29_8450);
        assert_eq!(got.snapshot, "00000003-00000042-00000001");
        // And the cursor this build persists: the position AND the server that answered, so the
        // resume after a first build has a claim to check instead of stopping as `Unproven`. The
        // text is the flavor's own grammar (`crate::source::postgres::cursor`), read back by
        // [`super::resume::saved`] in the test of the same name there.
        assert_eq!(
            got.cursor(),
            "1/C298450[g=7001234567890123456:lvtest:timeline=1]",
            "the first build's cursor names its cluster, in the one form the guard reads"
        );
        assert_eq!(
            got.identity,
            built_on(),
            "the identity the session read is the one the snapshot carries"
        );
    }

    /// The ordering assertion, lib side: the stream starts **at** the snapshot's position (the
    /// resume cursor equals the slot's LSN — the number `pg_replication_slots.restart_lsn`
    /// agrees with, live-proven on pg17/18/19 in `tests/pgsrc_build.rs`), a saved position at
    /// or above it is kept (a resume past what the read covered), and one below it is refused:
    /// below the point the read already covers what the stream would replay, and the pair stops
    /// being one coverage.
    #[test]
    fn the_stream_starts_at_the_snapshot_and_never_below_it() {
        let exported = ExportedSnapshot {
            slot: "lv_s".into(),
            consistent_point: (1 << 32) | 0x0C29_8450,
            snapshot: "00000003-00000042-00000001".into(),
            identity: built_on(),
        };
        // The first build: the resume cursor is the slot's own position, to the bit.
        assert_eq!(
            resume_from(&exported, None).unwrap(),
            exported.consistent_point
        );
        // At it, or past it: the saved position is the instance's own stop, and wins.
        assert_eq!(
            resume_from(&exported, Some(exported.consistent_point)).unwrap(),
            exported.consistent_point
        );
        let past = exported.consistent_point + 1;
        assert_eq!(resume_from(&exported, Some(past)).unwrap(), past);
        // Below it: refused, and the message prints both positions so the operator sees the
        // pair that cannot be true at once.
        let below = exported.consistent_point - 1;
        let e = resume_from(&exported, Some(below)).unwrap_err().to_string();
        assert!(e.contains("below the snapshot's consistent_point"), "{e}");
        assert!(e.contains(&super::super::slot::cursor_text(below)), "{e}");
    }

    /// The snapshot name is sent only as the shape the server prints — checked, not escaped: a
    /// name with a quote, a space, or anything outside hex-and-dashes is refused outright,
    /// because no `SET TRANSACTION SNAPSHOT` needs one to run and accepting one would put the
    /// answer's text into the session's statement.
    #[test]
    fn the_snapshot_name_is_sent_as_checked_text_never_as_raw_answer() {
        assert_eq!(
            set_snapshot_sql("0000000A-00000001-1").unwrap(),
            "SET TRANSACTION SNAPSHOT '0000000A-00000001-1'"
        );
        for bad in [
            "",
            "x",
            "00000003-'; DROP TABLE x; --",
            "00000003 -0000",
            "a b-c",
        ] {
            let e = set_snapshot_sql(bad).unwrap_err().to_string();
            assert!(
                e.contains("does not") || e.contains("not the hex"),
                "{bad}: {e}"
            );
        }
    }

    /// The drift guard: the four forms this read asks its session for are the target's own
    /// first four — the forms the decoders read. A fifth `SET` on the target's list may
    /// join (it is the target's), and these four may never move without this test failing.
    #[test]
    fn the_read_asks_the_session_for_the_targets_own_text_forms() {
        let target = crate::target::postgres::session_setup(30, None);
        let want: Vec<&str> = target[..4].iter().map(String::as_str).collect();
        assert_eq!(
            &READ_GUCS[..],
            &want[..],
            "the build read and the target decode the same forms"
        );
    }
}
