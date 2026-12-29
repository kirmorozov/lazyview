//! The replication slot of the PostgreSQL source (issue #57, PR S2c): the name it has, the
//! lifecycle it goes through, the resume position as the text a `Cursor` holds, and the one
//! position a keepalive is allowed to acknowledge.
//!
//! # What lives here and why it is host code
//!
//! [`crate::pgsrc::transport`] speaks the replication protocol on a walsender session; this module
//! is everything about the slot that an **ordinary** session does: read it from
//! `pg_replication_slots`, make one with [`pg_create_logical_replication_slot`], drop one with
//! `pg_drop_replication_slot`, and decide what position may be sent back as the slot's
//! `confirmed_flush_lsn`. Like the rest of [`crate::pgsrc`] it is host code (D5): it reaches
//! PostgreSQL through `tokio_postgres`, the same seam
//! `crate::pgsrc::catalog` loads the catalog through.
//!
//! # The two ways to create one slot, and why both exist
//!
//! [`ReplicationStream::create_slot`] is a walsender *command* (`CREATE_REPLICATION_SLOT …`, and an
//! ordinary session answers that with 42601), while [`Slot::create`] is the SQL function of the same
//! name, which a walsender session is free to run but which is also the only way a managed service —
//! or a test, or an operator — makes a slot outside a streaming session. Both ask for the same slot:
//! `LOGICAL pgoutput`, no snapshot exported, **failover-ready**. The failover half is the owner's
//! floor (2026-12-03: "let it be 17+", `MIN_SOURCE_MAJOR` in [`crate::pgsrc::transport`]):
//! `FAILOVER` exists in both spellings from 17, so there is no branch on the major and no fallback
//! below it. An operator-configured slot that lacks it is told what to run ([`failover_fix`]) —
//! lazyview never changes a slot it does not own.
//!
//! # A lost slot is a stop that names its position, never a rebuild
//!
//! A slot does not only exist or not: the server can keep its row and mark it dead. When the WAL
//! behind it ages out (under `max_slot_wal_keep_size`, or because a checkpoint passed the position
//! the slot needed), when the rows it needed to decode are vacuumed away, or when `wal_level`
//! drops below `logical`, PostgreSQL writes [`pg_replication_slots.invalidation_reason`] into the
//! row — `wal_removed`, `rows_removed`, `wal_level_insufficient` — and leaves it there for the
//! operator. [`Slot::current`] reads that column (the row is the evidence: a *dropped* slot leaves
//! no row at all, and the two must not be confused), and [`Slot::resume_verdict`] turns what it
//! says into a [`ResumeVerdict`]: usable, lost with a cause and the gone position, or gone.
//!
//! The lost shapes are a clean **stop**, and [`ResumeVerdict`] has no rebuild arm on purpose: a lost
//! slot is a server-capacity event, and reading every source table again to work around one is the
//! expensive wrong answer to a slot the operator can create again. The line
//! [`ResumeVerdict::message`] prints is the operator's whole recovery path: the slot, the cause, the
//! position that is gone, the fact that the changes after it cannot be replayed (a recreated slot
//! starts at the server's CURRENT position and does not bring them back), and the play — fix the
//! cause, create the slot again, then start ONCE by hand with `LAZYVIEW_START_MODE=rebuild`, which
//! rebuilds the views from a new snapshot and is the one rebuild lazyview never runs by itself. An
//! operator left with only "create the slot again" would restart into silently missing those
//! changes. That is also why the read of the column belongs in this module rather than in a caller
//! that would have to rediscover the difference.
//! `tests/pgsrc_slot.rs`'s `pgsrc_slot_lost_stops_cleanly` proves all three shapes against a live
//! server, including that the verdict path never moves
//! [`Metrics::full_rebuilds`](crate::metrics::Metrics::full_rebuilds).
//!
//! The fourth answer is the one no column shows, and it belongs here too rather than in the stream
//! that would otherwise rediscover it wrong: a slot that is there, ours and usable, but **restored
//! ahead of the cursor lazyview saved** (recreated, or advanced, behind its back). Starting such a
//! stream skips every change in between and leaves the views wrong while they report themselves
//! fresh, because PostgreSQL resumes a logical stream at the greater of the position asked for and the
//! slot's own `confirmed_flush_lsn` ([`crate::pgsrc::transport::ReplicationStream::open_at`]): a saved
//! cursor behind the slot's is moved forward silently, never back. [`admission`] is the ONE answer to
//! "may this stream start from the saved cursor?" — the only place the saved cursor and the slot's
//! position are compared, with one call site in [`crate::pgsrc::stream::gate`]. It is
//! the gate that protects the engine's save-then-ack ordering (save the position durably, only then
//! let the server discard WAL), which the enum's doc quotes from `src/engine/flush.rs` and
//! `src/engine/state.rs`; the live legs of both are named there.
//!
//! [`pg_replication_slots.invalidation_reason`]: https://www.postgresql.org/docs/current/view-pg-replication-slots.html
//!
//! [`pg_create_logical_replication_slot`]: https://www.postgresql.org/docs/19/functions-admin.html
//! [`ReplicationStream::create_slot`]: crate::pgsrc::transport::ReplicationStream::create_slot

use anyhow::{anyhow, bail, Context, Result};
use pgwire_replication::Lsn;
use tokio_postgres::GenericClient;

use super::transport::check_slot_name;
use crate::source::FenceVerdict;

/// Every lazyview slot carries it: the name says whose slot this is in
/// `pg_replication_slots`, and it guarantees the name starts with a letter (an unquoted slot name
/// has to be an identifier, see `check_slot_name` in [`crate::pgsrc::transport`]).
const PREFIX: &str = "lv_";
/// The name of the instance `LAZYVIEW_INSTANCE_ID` never set (`src/config.rs`:
/// `get("LAZYVIEW_INSTANCE_ID").unwrap_or_else(|| "default")`), and the fallback for an id that
/// sanitizes to nothing at all. One unnamed instance is one instance, so all of them share this
/// one name rather than each getting a slot nobody can attribute.
const UNNAMED: &str = "default";
/// NAMEDATALEN-1: PostgreSQL truncates a longer name silently, and two instances truncated to the
/// same 63 bytes would share one slot — two readers acking each other's positions.
const MAX_NAME: usize = 63;
/// The discriminator appended to a name the sanitizer had to change: 8 hex digits of
/// [`fnv1a`], with the `_` that separates it.
const DISCRIMINATOR: usize = 1 + 8;

/// The slot name of one instance, from `LAZYVIEW_INSTANCE_ID` (`src/config.rs`): one slot per
/// instance, always the same name for the same instance, so a restart reuses its slot instead of
/// leaking a new one.
///
/// Three rules shape it, each one a PostgreSQL fact rather than a taste:
/// - **Lowercase `[a-z0-9_]` only.** The name reaches the server unquoted in
///   `CREATE_REPLICATION_SLOT <name> …` ([`crate::pgsrc::transport`]), where the parser folds an
///   identifier to lowercase, while the SQL function ([`Slot::create`]) takes it as text and folds
///   nothing. Only a name that is already lowercase survives both paths as one slot, and only
///   `[a-z0-9_]` survives the first at all (`check_slot_name`, same rule). Anything else becomes `_`.
/// - **Distinct ids stay distinct.** Sanitizing can flatten two ids to one text (`prod-1` and
///   `prod.1`), so a name that had to change also carries 8 hex digits of the raw id. Two instances
///   that share a slot is a correctness bug, not a cosmetic one: they would ack over each other's
///   positions.
/// - **Never longer than `MAX_NAME`.** A too-long id is cut, and the discriminator (which every
///   cut id has, a cut being a change) is what keeps two long ids apart.
///
/// The result always satisfies `check_slot_name` — the test asserts it for every shape here.
pub fn slot_name(instance_id: &str) -> String {
    // Sanitize by byte: the input is an operator-supplied id, so it may be any UTF-8, and every
    // byte we do not keep becomes one `_` (never dropped: `a.b` and `ab` must stay apart).
    let mut clean = String::with_capacity(instance_id.len());
    for b in instance_id.bytes() {
        clean.push(match b {
            b'a'..=b'z' | b'0'..=b'9' | b'_' => b as char,
            b'A'..=b'Z' => (b + (b'a' - b'A')) as char,
            _ => '_',
        });
    }
    let clean = clean.trim_matches('_');
    // An id that is nothing but separators (or empty) names no instance: it is the unnamed one,
    // and it takes the plain default name — no discriminator, because there is no distinct id to
    // keep distinct.
    let (body, mut changed) = if clean.is_empty() {
        (UNNAMED, false)
    } else {
        (clean, clean != instance_id)
    };
    // Cutting a name is a change too: two instance ids that share a 60-byte prefix would otherwise
    // land on the same slot, and the discriminator is the only thing that keeps them apart.
    let budget = MAX_NAME - PREFIX.len();
    changed |= body.len() > budget;
    let budget = budget - if changed { DISCRIMINATOR } else { 0 };
    let mut name = String::with_capacity(MAX_NAME);
    name.push_str(PREFIX);
    // `body` is ASCII by construction above, so a byte slice cannot split a character.
    name.push_str(&body[..body.len().min(budget)]);
    if changed {
        name.push('_');
        name.push_str(&format!("{:08x}", fnv1a(instance_id) as u32));
    }
    name
}

/// FNV-1a, 64-bit parameters truncated to 32 bits: one multiply and one xor per byte, no
/// dependency, and for telling two flattened instance ids apart an avalanche over 8 hex digits is
/// more than enough (it is a discriminator, not a security boundary).
fn fnv1a(text: &str) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in text.bytes() {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x100_0000_01b3);
    }
    h
}

/// The LSN `at` in the text the server itself prints and the metadata tables store: uppercase hex,
/// `high/low` (`0/1C298628`). This is the **one** rendering of a PostgreSQL source's position —
/// [`crate::source::Cursor`] holds this text for the PostgreSQL family, the way it holds
/// `file:pos` for the MySQL family, and S1c (`pgsrc-reader-enum`) wires the arm that builds a
/// `Cursor` from it; until that arm exists no engine code can ask a `Cursor` a PostgreSQL question.
pub fn cursor_text(at: u64) -> String {
    Lsn::from_u64(at).to_string()
}

/// The position a [`cursor_text`] text names, or an error naming what it was given.
///
/// Refusing is the whole job here: the saved position comes out of a text column, and a cursor
/// that is not an LSN is a different source's cursor — most often a MySQL-family `file:pos`, which
/// must never be read as a PostgreSQL position (an LSN misread as `0` would silently resume a
/// slot from the start of the WAL). The value is the crate's [`Lsn`], so there is no second
/// codec; what this adds is the shape check the crate's parse does not make (`pg_lsn` is at most
/// 8 hex digits per half, and `(hi << 32) | lo` would quietly drop the bits above 32 of a longer
/// high half).
pub fn parse_cursor(text: &str) -> Result<u64> {
    let at = text.trim();
    if at.is_empty() {
        bail!("an empty position is not a PostgreSQL source's LSN (`0/1C298628`)");
    }
    if at.contains(':') {
        bail!(
            "`{at}` is a binlog coordinate (`file:pos`), not a PostgreSQL source's LSN \
             (`0/1C298628`): the saved position was written by a MySQL-family source"
        );
    }
    let lsn = Lsn::parse(at).with_context(|| format!("`{at}` is not an LSN (`0/1C298628`)"))?;
    let (hi, lo) = at.split_once('/').expect("Lsn::parse required one `/`");
    if hi.len() > 8 || lo.len() > 8 {
        bail!("`{at}` is not an LSN: `pg_lsn` is at most 8 hex digits either side of the `/`");
    }
    Ok(lsn.as_u64())
}

/// What `pg_replication_slots` says about the slot right now. Read-only by nature and by rule: the
/// view is a picture, not a table (see [`failover_fix`]), so nothing in this module writes through
/// it — the two statements that change a slot are in [`Slot::create`] and [`Slot::drop`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SlotState {
    /// The slot's name as the server stores it.
    pub name: String,
    /// Whether a walsender holds it open. An active slot cannot be dropped, and a second reader of
    /// the same slot is refused: this is the flag that says "another instance is streaming this".
    pub active: bool,
    /// The oldest WAL the slot still needs. `None` is the server having printed nothing for the
    /// column — which on the 17+ floor this crate requires is not the state of a fresh logical slot:
    /// measured on pg17.12, `pg_create_logical_replication_slot` answers its consistent point
    /// (`0/30D1840`) and the row carries both positions from that moment. `None` is therefore a row
    /// this gate cannot read (a physical row, or a server that answers the column differently), and
    /// [`admission`] stops on it for a saved cursor rather than resuming on an unseen position. A
    /// lost slot prints it too, and there it means what invalidation is for: releasing the
    /// reservation is the whole point of losing one, so the row stops printing a restart point while
    /// it keeps printing its `confirmed_flush_lsn` — the position the operator needs. Both shapes are
    /// read by [`Slot::current`], and `tests/pgsrc_slot.rs` pins each one against the server's own
    /// row rather than against this module's belief.
    pub restart_lsn: Option<u64>,
    /// What the server believes is durable on our side: the last position a
    /// [`ReplicationStream::acknowledge`] carried ([crate::pgsrc::transport]). This is the slot's
    /// restored point, and the number [`admission`] compares a saved cursor against.
    ///
    /// It is an `Option` because the column is nullable in the view, not because a fresh slot lacks
    /// one: measured on pg17.12, `pg_create_logical_replication_slot` answers its consistent point
    /// (`0/30D1840`) and `pg_replication_slots` prints that same value as this column the moment the
    /// statement returns. A logical slot on this floor therefore always has one, so `None` here is a
    /// row the gate cannot read — a physical row of the same name, or a server answering the column
    /// differently — and a saved cursor meeting it is [`ResumeVerdict::NoFlushPosition`], never a
    /// resume on a position nobody compared.
    ///
    /// The server keeps printing this after the slot is lost, so it is also THE position a lost
    /// slot's stop message names — the one that can never be streamed from again.
    ///
    /// [`ReplicationStream::acknowledge`]: crate::pgsrc::transport::ReplicationStream::acknowledge
    pub confirmed_flush_lsn: Option<u64>,
    /// Whether the slot is synced to the standbys, so a promotion does not lose it (17+, the
    /// source's floor: `#RELEASE-17-LOGICAL` "Enable the failover of logical slots").
    pub failover: bool,
    /// How the server rates the WAL this slot claims — `pg_replication_slots.wal_status`, whose
    /// value [`LOST_WAL_STATUS`] means "this slot is no longer usable" ([the view's own
    /// page](https://www.postgresql.org/docs/17/view-pg-replication-slots.html); 17, 18 and 19 spell
    /// it identically, and there is no boolean for it on any of them — an earlier draft of this read
    /// asked for `invalidated`, which pg17 answered with `column "invalidated" does not exist`, an
    /// ERROR that would have taken the whole slot read down on every major).
    ///
    /// `None` is a slot with no WAL reserved yet (a fresh one). The other words — `reserved`,
    /// `extended`, and especially `unreserved`, which the docs say "can return to `reserved`" — are
    /// NOT stops: [`SlotState::is_lost`] stops only on the server's own unusable word, or on a
    /// printed cause, so a slot under WAL pressure keeps streaming.
    pub wal_status: Option<String>,
    /// Why the server says this slot is gone, exactly as `pg_replication_slots.invalidation_reason`
    /// prints it — `wal_removed`, `rows_removed` or `wal_level_insufficient`
    /// ([the view's own page](https://www.postgresql.org/docs/17/view-pg-replication-slots.html)):
    /// `wal_removed`, `rows_removed`, `wal_level_insufficient`, and on 18+ `idle_timeout`. `None` is
    /// the row saying nothing is wrong with the slot.
    ///
    /// This is the difference between a slot that is behind and a slot that is LOST: an invalidated
    /// slot KEEPS its row, so an operator can read the cause and the position, and only a dropped
    /// slot leaves no row at all. [`Slot::current`] reads both shapes apart — which, with
    /// [`SlotState::wal_status`], is what lets a lost slot be reported as a lost slot rather than as
    /// a missing one or a merely stalled one.
    pub invalidation_reason: Option<String>,
    /// `pg_replication_slots.synced` (17+): the row is a copy the slot-sync worker of a standby made
    /// from the primary's failover slot. It is recorded and never gated: after a promote the copy
    /// keeps `true` and is the slot a resume reads. NULL reads as `false`.
    pub synced: bool,
    /// `pg_replication_slots.temporary`: the slot ends with the session that holds it. A synced copy
    /// stays temporary until the standby could persist it, and PostgreSQL 17 §47.2.3 says such a
    /// copy "cannot be used for logical decoding", so [`admission`] stops on it
    /// ([`ResumeVerdict::NotPersisted`]). NULL reads as `false`.
    pub temporary: bool,
}

/// What resuming a stream from its own slot's position can do, as [`Slot::resume_verdict`] reads it
/// off the server's row.
///
/// **There is no rebuild arm, and one must not be added.** A lost slot is a capacity or
/// configuration event on the SERVER (its WAL aged out, its rows were vacuumed away, its
/// `wal_level` changed); rebuilding every view from scratch to work around one is the expensive
/// wrong answer — a full read of every source table, for a slot the operator can simply create
/// again. The designed answer is the one this enum can only say: stop this stream, name the gone
/// position, and print what the operator does next — fix the cause, create the slot again, and
/// start ONCE by hand with `LAZYVIEW_START_MODE=rebuild`, the only rebuild this path knows and the
/// one lazyview never starts itself, because the changes after the gone position are never streamed
/// again on their own and a recreated slot does not bring them back.
/// [`crate::metrics::Metrics::full_rebuilds`] is the counter such a thing would move, and the leg
/// `tests/pgsrc_slot.rs` names holds it still while the verdict is what a live server answered.
///
/// # The fourth answer: a slot restored AHEAD of the saved cursor
///
/// [`admission`] adds one case that no server column can tell us, and it is the reason this enum is
/// the one place the question is answered. The row is there, ours and usable, and its
/// `confirmed_flush_lsn` is **ahead** of the cursor lazyview saved. Nothing in the catalog looks
/// wrong — which is exactly what makes it dangerous. PostgreSQL restores a logical stream at the
/// **greater** of the position in `START_REPLICATION` and the slot's `confirmed_flush_lsn` (see
/// [`crate::pgsrc::transport::ReplicationStream::open_at`]): a position behind the slot's is moved
/// forward to it silently — no error, nothing the operator reads — and never back. So starting now
/// delivers the WAL from the slot's point and silently skips every transaction between the saved
/// cursor and it. Those transactions never reach the views, and the run reports itself fresh — a wrong
/// answer given silently, so a stop.
///
/// The state arrives from outside: a DBA who "fixed" a lost slot by dropping and re-creating it, a
/// slot restored from another node, a hand-run `pg_replication_slot_advance`. In every one of those
/// the WAL is present and a rebuild is the only honest way forward — and lazyview still does not
/// take it itself, see [`ResumeVerdict::message`]. The live leg that pins it on a server that really
/// moved the slot is `tests/pgsrc_stream.rs`'s
/// `pgsrc_stream_a_slot_ahead_of_the_saved_cursor_stops_and_names_both_positions`.
///
/// # The ordering these four answers guard: save, then ack
///
/// A stream may ask the server to discard WAL only for transactions whose position is **already in
/// the meta store**. Acking ahead of the saved cursor and crashing in between leaves a hole the WAL
/// cannot fill any more: the restart reads from what was saved, and the events in the gap were
/// discarded by the ack. Saving first and acking second therefore is not a style choice, and the
/// engine's flush already has that shape — `src/engine/flush.rs`'s `flush()`, step (6):
///
/// ```text
///             // (6) Save state.
///             if let Err(e) = self.persist_state().await {
/// ```
///
/// and inside it `src/engine/state.rs`'s `persist_position` moves the two fields an ack may never
/// pass, and only after the write itself succeeded:
///
/// ```text
///         self.persisted = pos.clone();
///         self.persisted_at = pos.clone();
/// ```
///
/// with its own words for what that buys: "A failed write therefore leaves both at the previous
/// boundary, which is what we want: the restart re-reads events from a position that was really
/// saved." So the PostgreSQL ack moves to `persisted_at` and nowhere further, the client pins that
/// position into [`crate::pgsrc::stream::Config::resume_from`], and [`admission`] refuses to start a
/// stream whose slot is restored past it. The live proof of the ordering — a flush whose save fails
/// costs a retry, never an ack — is `tests/pgsrc_stream.rs`'s
/// `pgsrc_stream_save_then_ack_never_acks_past_a_saved_position`; the live proof of what the other
/// half buys, that a crash after the save and before the ack re-reads nothing (the re-open asks the
/// server to start at the saved cursor, and PostgreSQL honours a position ahead of the slot's), is the
/// same file's `pgsrc_stream_a_crash_between_the_save_and_the_ack_rereads_nothing`.
///
/// Across a failover the order needs one more step when lazyview's own tables are on the source
/// cluster (failover finding E): the save is WAL of the source too, and a guarded standby can carry
/// the acked position in its copy of the slot before the save's record reaches it — a promoted node
/// then answers `Recreated` after a healthy failover. So there the engine acks a saved position only
/// once the stream has read that save back ([`super::ack`]); the gate below stays exactly as strict.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ResumeVerdict {
    /// The row is there and the server marks nothing wrong with it: resume from its
    /// `confirmed_flush_lsn`, exactly as before this verdict existed.
    Usable,
    /// The row is there and the server says the slot is lost, so the position it holds is gone.
    Lost {
        /// The server's own word for why: what `invalidation_reason` printed (`wal_removed`,
        /// `rows_removed`, `wal_level_insufficient`, and `idle_timeout` on 18+), or `wal_status`'s
        /// `lost` when the server said the slot is unusable without naming a cause.
        ///
        /// Not an `Option`: this arm is only built from [`SlotState::is_lost`], which turns on one
        /// of those two columns, so a row this module calls lost always has the word the server
        /// itself used — and the operator's line always names something the server said rather than
        /// a guess of ours. An empty cause column reads as no cause, so the line says `lost` rather
        /// than printing nothing as if it were a reason.
        reason: String,
        /// The position the slot last flushed — the gone position this verdict exists to name, or
        /// `None` when the server never advanced the slot at all.
        flushed_at: Option<u64>,
    },
    /// No row at all: someone dropped the slot (or this server never had it), so there is neither a
    /// position to resume from nor a cause to name.
    Gone,
    /// The row is there, ours and usable, but the server would restore the stream **past** the cursor
    /// lazyview saved: `flushed_at` is ahead of it, and everything in between is skipped without a
    /// word from the server. A stop, never a resume (the views would end up wrong and report
    /// themselves fresh) and never a rebuild of lazyview's own choosing. Built only by [`admission`],
    /// which is the one place the saved cursor is compared with the slot — [`Slot::resume_verdict`]
    /// cannot know the saved cursor and answers [`ResumeVerdict::Usable`] for this row.
    Recreated {
        /// Where the slot would really restore the stream: its `confirmed_flush_lsn`.
        flushed_at: u64,
        /// Where lazyview saved the stream: the cursor it asked to resume at. The line prints both,
        /// because the distance between them is what the operator has to judge, and a message that
        /// named one position made them go and ask the server for the other.
        saved: u64,
    },
    /// The row is there and ours, but it answers **no `confirmed_flush_lsn`** while the caller holds
    /// a saved cursor — so the position the server would restore the stream at is unknown, and the
    /// one comparison this gate exists to make cannot be made. A stop.
    ///
    /// Not the state of a new slot: on the 17+ floor this crate requires, a logical slot has a flush
    /// position from the instant its create answered (measured on pg17.12: `0/30D1840`, the number
    /// the statement itself returned). What prints none is a row this gate cannot read — a PHYSICAL
    /// slot of the same name is the usual one (only logical slots have the column), and a server that
    /// answers the column differently is the other. Resuming through either would be resuming from a
    /// position nobody compared, which is the same class of silence as [`Self::Recreated`].
    NoFlushPosition {
        /// The cursor the caller asked to resume at, so the line can name the position that could not
        /// be checked, beside the row that made the check impossible.
        saved: u64,
    },
    /// The row is there and ours, but it is **temporary**: it ends with the session that holds it.
    /// After a promote this is a synced copy the standby never persisted, and PostgreSQL 17 §47.2.3
    /// says "Temporary synced slots cannot be used for logical decoding". A stop, never a resume and
    /// never a rebuild; `START_REPLICATION` would otherwise die on the server's own refusal.
    NotPersisted {
        /// Whether the row says it is a synced copy, for the line.
        synced: bool,
    },
}

impl ResumeVerdict {
    /// Whether this verdict means "do not start this stream from this slot" — the stops together.
    /// Every one of them is a clean stop, never a rebuild.
    pub fn is_stop(&self) -> bool {
        matches!(
            self,
            Self::Lost { .. }
                | Self::Gone
                | Self::Recreated { .. }
                | Self::NoFlushPosition { .. }
                | Self::NotPersisted { .. }
        )
    }

    /// Whether this verdict means "do not resume from this slot" — the lost shapes together, the
    /// temporary row that dies with its session among them ([`Self::NotPersisted`]). Each is a clean
    /// stop, never a rebuild. A slot that is merely ahead of the saved cursor is
    /// not one of them: its WAL is there, which is why [`Self::is_stop`] is the question a stream
    /// asks before it starts.
    pub fn is_lost(&self) -> bool {
        matches!(
            self,
            Self::Lost { .. } | Self::Gone | Self::NotPersisted { .. }
        )
    }

    /// The line the operator reads: the slot, what the server said, the position that is gone, and
    /// the whole path back — the changes after that position cannot be replayed and a recreated slot
    /// does not bring them back (it starts at the server's CURRENT position), so the play is to fix
    /// the cause, create the slot again, and start ONCE by hand with `LAZYVIEW_START_MODE=rebuild`,
    /// which rebuilds the views from a new snapshot. It says lazyview is never the one that starts
    /// that rebuild, in the same breath it mentions one, because an operator left wondering whether
    /// lazyview will rebuild on its own tends to wait for a rebuild that is deliberately never
    /// coming — and an operator told only "create the slot again" restarts into silently missing
    /// every change between the last confirmed position and the recreation.
    pub fn message(&self, slot: &str) -> String {
        match self {
            ResumeVerdict::Usable => format!("replication slot {slot} is usable"),
            ResumeVerdict::Lost { reason, flushed_at } => {
                let why = reason;
                let pos = match flushed_at {
                    Some(at) => format!(
                        "{} (the last position the client confirmed)",
                        cursor_text(*at)
                    ),
                    None => "the position it had reached".to_string(),
                };
                format!(
                    "replication slot {slot} is lost on the server ({why}): the WAL it needed to \
                     resume from {pos} is gone, so this stream cannot continue and the changes \
                     after that position cannot be replayed — creating the slot again does not \
                     bring them back. lazyview stops here and does not rebuild the view from \
                     scratch around a lost slot. The operator's play: fix why this one died — \
                     max_slot_wal_keep_size is the usual one (the server log names the cause), with \
                     max_replication_slots and wal_level the other two — then create the slot again \
                     and start ONCE with LAZYVIEW_START_MODE=rebuild, which rebuilds the views \
                     from a new snapshot; lazyview never does that by itself"
                )
            }
            ResumeVerdict::Gone => format!(
                "replication slot {slot} does not exist on the server: it was dropped, or this \
                 server never had it, so there is no position to resume from and the changes after \
                 the position the client last confirmed cannot be replayed — creating the slot \
                 again does not bring them back. lazyview stops here and does not rebuild the view \
                 from scratch around a missing slot. The operator's play: find out what dropped it, \
                 then create the slot again and start ONCE with LAZYVIEW_START_MODE=rebuild, which \
                 rebuilds the views from a new snapshot; lazyview never does that by itself"
            ),
            ResumeVerdict::Recreated { flushed_at, saved } => format!(
                "replication slot {slot} is restored ahead of the position lazyview saved: the \
                 server would resume the stream at {} while the saved cursor is at {}, so every \
                 change between the two would be skipped and the views would keep it wrong while \
                 reporting themselves fresh. lazyview stops here rather than start such a stream, \
                 and it does not rebuild the view from scratch around a slot it did not make: it \
                 never creates, advances or drops a slot of this name. The operator's play: find \
                 out what recreated or advanced the slot behind lazyview's back (a hand-run \
                 pg_replication_slot_advance, a slot restored from another node, a drop-and-recreate \
                 that followed an earlier loss) so it does not happen again; the slot cannot be \
                 moved back to the saved position — PostgreSQL only ever moves a slot forward — so \
                 when the stream cannot simply be started from where the views are, the one way \
                 forward is to start ONCE with LAZYVIEW_START_MODE=rebuild, which rebuilds the views \
                 from a new snapshot; lazyview never does that by itself",
                cursor_text(*flushed_at),
                cursor_text(*saved)
            ),
            ResumeVerdict::NoFlushPosition { saved } => format!(
                "replication slot {slot} reports no confirmed_flush_lsn, so lazyview cannot see the \
                 position the server would restore this stream at, and cannot compare it with the \
                 saved cursor {}: resuming without that comparison is how a stream silently skips the \
                 transactions below the slot's own point and leaves the views wrong while they report \
                 themselves fresh. lazyview stops here and touches nothing: it never creates, \
                 advances or drops a slot of this name, and the saved cursor stays where it is. A \
                 logical slot on the 17+ floor this crate requires has had a flush position since the \
                 moment pg_create_logical_replication_slot answered, so a row that prints none is a \
                 row this gate cannot read rather than a new slot — look at what that name is with \
                 SELECT slot_name, slot_type, plugin, confirmed_flush_lsn FROM pg_replication_slots \
                 WHERE slot_name = '{slot}', where a PHYSICAL slot of the same name is the usual \
                 answer (only logical slots have this column). When the stream cannot simply be \
                 started from where the views are, the one way forward is to start ONCE with \
                 LAZYVIEW_START_MODE=rebuild, which rebuilds the views from a new snapshot; lazyview \
                 never does that by itself",
                cursor_text(*saved)
            ),
            ResumeVerdict::NotPersisted { synced } => {
                let what = if *synced {
                    "a synced copy the standby never made persistent before it was promoted"
                } else {
                    "a temporary slot, which ends with the session that holds it"
                };
                format!(
                    "replication slot {slot} is temporary on this server ({what}). PostgreSQL \
                     17 §47.2.3: \"Temporary synced slots cannot be used for logical decoding\", \
                     so the position it holds cannot be resumed from and the changes after the \
                     position the client last confirmed cannot be replayed here — creating the slot \
                     again does not bring them back. lazyview stops here and touches nothing: it \
                     never creates, advances or drops a slot of this name, and the saved cursor \
                     stays where it is. The operator's play: drop the temporary slot, create the slot \
                     again and start ONCE with LAZYVIEW_START_MODE=rebuild, which rebuilds the views \
                     from a new snapshot; lazyview never does that by itself. Before the next \
                     switchover, check the copy on the standby with SELECT slot_name, (synced AND NOT \
                     temporary AND invalidation_reason IS NULL) AS failover_ready FROM \
                     pg_replication_slots WHERE slot_name = '{slot}' and promote only when it is true"
                )
            }
        }
    }
}

/// The verdict a server row gives, apart from the connection that read it — the pure half of
/// [`Slot::resume_verdict`], so the three shapes are testable without a server. `None` here means
/// the read found no row, which is [`ResumeVerdict::Gone`]: this module has no second way a slot
/// can be missing, and no way to mistake "the server says it is lost" for "the server has no such
/// slot".
fn verdict_of(state: Option<&SlotState>) -> ResumeVerdict {
    match state {
        None => ResumeVerdict::Gone,
        Some(st) if st.is_lost() => ResumeVerdict::Lost {
            // The server's cause column when it printed one, otherwise its own `lost`. There is no
            // third possibility here — `is_lost` turned on one of the two — and the fallback is that
            // same word, never a cause we invented.
            reason: st.lost_cause().unwrap_or(LOST_WAL_STATUS).to_string(),
            flushed_at: st.confirmed_flush_lsn,
        },
        // Lost outranks it (the cause is the thing to fix); a temporary row is the server's own
        // "not usable for decoding" otherwise.
        Some(st) if st.temporary => ResumeVerdict::NotPersisted { synced: st.synced },
        Some(_) => ResumeVerdict::Usable,
    }
}

/// **The one answer to "may this stream start from the saved cursor?"** — the whole of PR S3c's
/// contract, and the only place the two positions are ever compared.
///
/// `state` is the row [`Slot::current`] read for the slot of our name and kind (`None`: no row),
/// `saved` the cursor the meta store holds — the position the views durably applied, which is what
/// [`crate::pgsrc::stream::Config::resume_from`] carries. `None` means the caller claims no saved
/// position at all and asks to start at the slot's own restored point (what a build's first stream
/// does with the position [`super::build::resume_from`] returned): nothing can then be ahead of it,
/// so the fourth case cannot fire and only what the server reports decides. `Some(0)` is **not** the
/// same claim — it says a position was saved and it was `0/0`, which no PostgreSQL stream ever is;
/// the gate treats it as a saved cursor and stops, which is what makes "someone deleted the meta
/// store's row" a refusal instead of a run that rebuilds nothing and reports itself fresh.
///
/// The caller starts nothing unless this answers [`ResumeVerdict::Usable`]; every other answer is a
/// clean stop that prints [`ResumeVerdict::message`] and leaves the views and the saved cursor
/// exactly as they were.
///
/// Four cases answer the server's row, and a fifth answers a row this gate cannot read:
///
/// 1. **usable, restored at the saved cursor** — resume;
/// 2. **lost** (the server killed it: WAL removed, vacuumed away, `wal_level` changed) — stop;
/// 3. **gone** (no row: dropped, or never made) — stop. The reader never creates a slot of this name
///    itself: silently making a missing slot would start the stream at the server's *current*
///    position and lose every change in between without a word, which is what "gone" means here;
/// 4. **recreated** — usable, but its `confirmed_flush_lsn` is ahead of `saved`. PostgreSQL restores
///    a logical stream at the greater of the position asked for and the slot's own point (see
///    [`crate::pgsrc::transport::ReplicationStream::open_at`]), so our saved cursor is moved forward
///    to the slot's and never back: a resume now silently skips the transactions in between and
///    the views end up wrong while reporting themselves fresh. Stop.
/// 5. **no flush position** — a row that answers no `confirmed_flush_lsn` while a saved cursor is
///    claimed. Nothing to compare the claim against, and the server's restored point is exactly what
///    the comparison protects, so this is the same silence as the fourth case: stop. It is *not* the
///    state of a new slot on this floor — see [`ResumeVerdict::NoFlushPosition`].
/// 6. **not persisted** — a temporary row (a synced copy the standby never made persistent): the
///    server cannot decode from it, so stop — see [`ResumeVerdict::NotPersisted`].
///
/// No answer rebuilds anything: see the enum's "**There is no rebuild arm**" above, and the
/// save-then-ack ordering this fourth case exists to protect. The server-identity check that asks
/// the other half of the question (another cluster, a diverged timeline: [`super::resume::verdict`])
/// runs IN FRONT of this function rather than beside it, at its one call site in
/// [`crate::pgsrc::stream::gate`] (which [`crate::pgsrc::stream::PgReader::connect`] asks): one gate,
/// one call site, so the two can never disagree.
pub fn admission(state: Option<&SlotState>, saved: Option<u64>) -> ResumeVerdict {
    let verdict = verdict_of(state);
    // The stops the server itself reports come first: their line names the gone position and the
    // cause, and a slot that is both lost and ahead of the cursor has lost its WAL — the worse of
    // the two things to tell the operator, and the one with a cause to fix.
    if verdict.is_lost() {
        return verdict;
    }
    // Usable: the one comparison this function exists for. A slot that reports NO flush position
    // while we hold a saved cursor is a stop, not a pass: what this column would have said IS the
    // position the server restores at, so with nothing in it there is nothing to compare the saved
    // cursor against, and "compare nothing, resume anyway" is the silent gap this function exists to
    // refuse. And it is not the state of a fresh slot — measured on pg17.12, `pg_create_logical_
    // replication_slot` answers `0/30D1840` and the row prints that same `confirmed_flush_lsn` the
    // moment the statement returns — so a logical slot of this floor always carries one, and a row
    // with none is a row this gate cannot read (see [`SlotState::confirmed_flush_lsn`]).
    //
    // With no saved position (`FirstStream`) there is no claim to check and the server's own restored
    // point decides, which is what that arm asks for: `None` there stays `Usable`.
    match (state.and_then(|st| st.confirmed_flush_lsn), saved) {
        (Some(at), Some(saved)) if at > saved => ResumeVerdict::Recreated {
            flushed_at: at,
            saved,
        },
        (None, Some(saved)) => ResumeVerdict::NoFlushPosition { saved },
        _ => ResumeVerdict::Usable,
    }
}

/// The one `wal_status` value that means the slot is finished: the view's own `lost`. The rest of
/// the words are not stops — `unreserved` says the WAL MAY go at the next checkpoint and the docs
/// promise the state "can return to `reserved`" — so treating them as one would stop healthy runs.
const LOST_WAL_STATUS: &str = "lost";

impl SlotState {
    /// The cause the server printed for a lost slot, or `None` when it printed nothing. An empty
    /// string reads as `None`: a server that printed nothing said nothing — which is why this is only
    /// the EXPLANATION, and [`SlotState::is_lost`] decides on the server's boolean.
    pub fn lost_reason(&self) -> Option<&str> {
        self.invalidation_reason
            .as_deref()
            .filter(|r| !r.is_empty())
    }

    /// Whether the server says the position in [`SlotState::confirmed_flush_lsn`] can never be
    /// streamed from again — the fact [`Slot::resume_verdict`] and [`ResumeVerdict::Lost`] are
    /// built from.
    ///
    /// The server's own word for an unusable slot — `wal_status = lost` — decides it; a printed
    /// cause counts on its own too, because the two columns are set together and a row that names
    /// `wal_removed` while its status still reads `reserved` is a server contradicting itself, and
    /// the safe reading of that is a stop. Neither column alone is enough: the cause can arrive
    /// empty on a row the server considers dead, and a merely-behind row prints `unreserved` with no
    /// cause and must keep streaming.
    pub fn is_lost(&self) -> bool {
        self.wal_status.as_deref() == Some(LOST_WAL_STATUS) || self.lost_reason().is_some()
    }

    /// The server's own word for WHY this slot is gone, for [`ResumeVerdict::Lost`]'s line: the
    /// cause column when it printed one, and otherwise the status column's `lost`, which is the
    /// view's own way of saying "no longer usable". `None` means the server said nothing in either
    /// column, and the operator's line says so rather than inventing a cause.
    pub fn lost_cause(&self) -> Option<&str> {
        self.lost_reason()
            .or_else(|| self.wal_status.as_deref().filter(|w| *w == LOST_WAL_STATUS))
    }

    /// The operator's fix when this slot is not failover-ready, or `None` when it already is.
    /// Lazyview prints it and never runs it: making an existing slot failover-ready is a change to
    /// server state the owner's no-new-writes rule keeps out of lazyview.
    pub fn ensure_failover(&self) -> Option<String> {
        (!self.failover).then(|| failover_fix(&self.name))
    }
}

/// The statement that makes an **existing** slot failover-ready, for the operator to run.
///
/// `ALTER_REPLICATION_SLOT <slot> (FAILOVER true)` is the only valid spelling: it is a replication
/// protocol command (`protocol-replication.html`, and `FAILOVER` is 17+, the floor), so it runs on
/// a session opened with `replication=database` — the kind [`crate::pgsrc::transport`] opens. An
/// ordinary SQL session answers `syntax error at or near "ALTER_REPLICATION_SLOT"` (42601), which is
/// the same reason the message has to say *where* to run it. The SQL alternative for an operator who
/// would rather recreate the slot is
/// `SELECT pg_create_logical_replication_slot('<slot>', 'pgoutput', temporary => false, failover => true)`
/// — `failover` bound by name, not the 4th position (which is `two_phase` on the floor's majors).
///
/// What it is **not**: `UPDATE pg_replication_slots SET failover = true`. `pg_replication_slots` is
/// a view (`view-pg-replication-slots.html`), so that statement fails — and the same is true of
/// `DELETE FROM pg_replication_slots` to drop a slot. The view answers questions; only the
/// walsender commands and the `pg_*_replication_slot` functions change anything.
pub fn failover_fix(slot: &str) -> String {
    format!(
        "replication slot `{slot}` is not failover-ready: on a replication connection run \
         ALTER_REPLICATION_SLOT {slot} (FAILOVER true)"
    )
}

/// The one refusal [`Slot::current`] makes at its read: `Some(text)` when the row that matched
/// our slot name is **not** the kind of slot lazyview owns, `None` when it is.
///
/// The row is ours only when the server itself says all three: `LOGICAL`, `pgoutput`, and the
/// very database the session is on (`here`, which [`CURRENT_SQL`] reads from
/// `current_database()` in the same statement — the server is the only one who knows what its
/// session is connected to). Every other row belongs to someone else — a physical replica's
/// slot wearing our name, another decoder's logical slot, the same name on another database —
/// and streaming from such a row is worse than refusing: the run would resume from a position
/// that is not its own, and the two writers would ack over each other. This is therefore the
/// user-mistake rule's shape: **one** ERROR, said once at the read, no retry loop, and nothing
/// dropped or altered by us (the row is not ours to touch), so the text has to name the slot,
/// say what the server says it is, and say what lazyview needs — one line is enough for the
/// operator to resolve the collision.
///
/// A cell the server did not answer is a refusal too (`None` never means "matches"): an
/// un-named type, plugin or database cannot be *proved* ours, and a check that skipped a NULL
/// is how a foreign row would be read as ours again.
fn slot_kind_refusal(
    name: &str,
    here: &str,
    slot_type: Option<&str>,
    plugin: Option<&str>,
    database: Option<&str>,
) -> Option<String> {
    if slot_type == Some("logical") && plugin == Some("pgoutput") && database == Some(here) {
        return None;
    }
    let kind = match slot_type {
        Some(t) if !t.is_empty() => t.to_ascii_uppercase(),
        _ => "UNKNOWN-TYPE".to_string(),
    };
    let said = |cell: Option<&str>| cell.map_or_else(|| "none".to_string(), |c| format!("`{c}`"));
    Some(format!(
        "replication slot `{name}` is not lazyview's: the server says it is a {kind} slot with \
         plugin {} on database {}; lazyview needs its own LOGICAL slot using plugin `pgoutput` \
         on database `{here}` — it never changes or drops a slot it does not own, so remove the \
         other slot or give this instance another `LAZYVIEW_INSTANCE_ID`",
        said(plugin),
        said(database),
    ))
}

/// What this instance's stream knows about `max_slot_wal_keep_size`: the bound the server puts on
/// how much WAL one slot may hold before PostgreSQL invalidates the slot, and whether the last
/// measurement was already past it (PR S2i).
///
/// # Why a latch, and what it is counted against
///
/// [`crate::engine`]'s flush pass measures the gap once per flush — many times a second on a busy
/// source. A line per measurement would bury the operator in the one warning they need to see, so
/// this type turns the series of measurements into the events in it: a line when the gap goes past
/// the bound and one when it comes back under, and nothing in between.
///
/// The gap is what the transport can see without asking the server a second question: the server's
/// own WAL position minus what this stream acked ([`KeepSize::note`]'s argument). Which number it
/// measures matters, because the two it gets compared with are not the same one: PostgreSQL's own
/// trigger is the WAL the slot *reserves*, measured from `restart_lsn`, and `restart_lsn` sits at or
/// below `confirmed_flush_lsn` — a slot with an open transaction or a catalog horizon has to keep
/// WAL from further back than the position its consumer reached. So the server's number is at least
/// this one, and the server may invalidate the slot at or before this warning rather than after it.
/// What this warning is good for is the half an operator can act on: the WAL **this instance** has
/// not drained, which is what a slow consumer, a stalled target or a paused process owns. A warning
/// only, always: lazyview never changes a server setting, and `max_slot_wal_keep_size` is the
/// operator's to raise — or this instance's speed to fix.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct KeepSize {
    /// The bound in bytes. `None` = the server bounds nothing (`-1`, the default, "keep WAL as
    /// long as the slot needs it") or answered nothing.
    bytes: Option<u64>,
    /// Whether the last measurement was past the bound: the edge this type fires on. `false` to
    /// start, so the first flush under the bound prints nothing.
    over: bool,
}

/// The one change of state [`KeepSize::note`] can report.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Crossing {
    /// This measurement is the first past the bound: the operator's warning.
    Above,
    /// The gap is back inside the bound after a warning: the line that closes it.
    Below,
}

impl KeepSize {
    /// The bound as `max_slot_wal_keep_size` read it. An unbounded server — `-1`, the default,
    /// where a slot's WAL is kept as long as the slot lives — is `KeepSize::new(None)`.
    pub(crate) fn new(bytes: Option<u64>) -> Self {
        Self { bytes, over: false }
    }

    /// The bound, for the log line that names it (and for the live leg that asserts the reader read
    /// what its own server prints).
    pub(crate) fn bytes(&self) -> Option<u64> {
        self.bytes
    }

    /// Records one measurement of the gap and reports the crossing it is, if it is one.
    ///
    /// Strictly `>`: a gap exactly at the bound is what the server still keeps, so it is not worth
    /// a line. Equal measurements repeat nothing, and a bound of `None` never crosses.
    pub(crate) fn note(&mut self, gap_bytes: u64) -> Option<Crossing> {
        let limit = self.bytes?;
        let over = gap_bytes > limit;
        (over != self.over).then(|| {
            self.over = over;
            if over {
                Crossing::Above
            } else {
                Crossing::Below
            }
        })
    }
}

/// The one statement [`read_keep_size`] runs. `pg_catalog.` qualified, the way every catalog read
/// of this family names itself (S2e's live leg: a schema placed ahead of `pg_catalog` on the
/// `search_path` must not be able to answer a probe): `pg_settings` is a view of that schema and
/// an unqualified name would be a question put to whoever defined one first.
const KEEP_SIZE_SQL: &str = "SELECT setting, unit FROM pg_catalog.pg_settings \
                             WHERE name = 'max_slot_wal_keep_size'";

/// Reads `max_slot_wal_keep_size` on an ordinary session (PR S2i): the number the slot's lag is
/// compared against, in bytes.
///
/// One read per stream, at connect, next to the slot's own read — never on the event path or the
/// flush path, and no second session: it rides the same connection the catalog reads and the slot
/// lifecycle use. Both columns are read as the nullable `text` they are, with `try_get` (a
/// `Row::get` panic here would lose the stream at connect with no message for the operator — the
/// rule `crate::pgsrc::tests::a_pgsrc_row_is_never_read_with_get` keeps). `unit` is what makes the
/// number mean something: `pg_settings` prints
/// such a setting as a bare number and names its scale in that second column, while
/// `SHOW max_slot_wal_keep_size` folds the two into one text like `128MB` — the reader here
/// accepts either spelling ([`keep_size_bytes`]).
pub(crate) async fn read_keep_size<C: GenericClient>(client: &C) -> Result<Option<u64>> {
    let row = client
        .query_opt(KEEP_SIZE_SQL, &[])
        .await
        .context("reading max_slot_wal_keep_size from pg_catalog.pg_settings")?;
    let Some(row) = row else {
        // No such setting to ask about: nothing is bounded by it.
        return Ok(None);
    };
    let setting: Option<String> = row.try_get(0).context(
        "pg_settings.setting for max_slot_wal_keep_size (text; NULL for a setting with no value)",
    )?;
    let unit: Option<String> = row.try_get(1).context(
        "pg_settings.unit for max_slot_wal_keep_size (text; NULL when the value \
                 carries its own unit)",
    )?;
    let Some(setting) = setting else {
        return Ok(None);
    };
    keep_size_bytes(&setting, unit.as_deref())
}

/// The one statement [`read_wal_segment_size`] runs. The server turns its own spelling (`16MB`) into
/// bytes, so there is no unit to read here.
const WAL_SEGMENT_SQL: &str = "SELECT pg_catalog.pg_size_bytes(\
                               pg_catalog.current_setting('wal_segment_size'))";

/// Reads `wal_segment_size` on an ordinary session, in bytes: the unit the server frees WAL in, so the
/// smallest step worth moving a quiet stream by ([`super::stream`], `follow`). Fixed when the
/// cluster was made, so one read per stream, at connect. A value that is not a size is an error: `0`
/// would make every beat a step.
pub(crate) async fn read_wal_segment_size<C: GenericClient>(client: &C) -> Result<u64> {
    let bytes: i64 = client
        .query_one(WAL_SEGMENT_SQL, &[])
        .await
        .and_then(|row| row.try_get(0))
        .context("reading wal_segment_size on the catalog session")?;
    u64::try_from(bytes)
        .ok()
        .filter(|b| *b > 0)
        .ok_or_else(|| anyhow!("the server reports a wal_segment_size of {bytes} bytes"))
}

/// `max_slot_wal_keep_size` as the server printed it, in bytes — or `None` when it bounds nothing,
/// which is what `-1` means (the default: a slot's WAL is kept for as long as the slot lives) and
/// what an empty answer means too.
///
/// `setting` is `pg_settings.setting` and `unit` its `unit` column, either of which may carry the
/// scale; the suffix in the text wins when both do. Refusing an unknown scale is deliberate: a
/// number whose scale is guessed is a warning that fires at the wrong size, and the fix the
/// operator is told (raise `max_slot_wal_keep_size`) would be the wrong fix.
pub(crate) fn keep_size_bytes(setting: &str, unit: Option<&str>) -> Result<Option<u64>> {
    let text = setting.trim();
    if text.is_empty() {
        return Ok(None);
    }
    if text == "-1" {
        return Ok(None);
    }
    // Split the number from the unit letters that may follow it (`128MB`, `64 kB`, `1048576`).
    let digits = text
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(text.len());
    let (number, suffix) = text.split_at(digits);
    let value: u64 = number
        .parse()
        .with_context(|| format!("max_slot_wal_keep_size `{setting}` is not a byte count"))?;
    let suffix = suffix.trim();
    let scale = if suffix.is_empty() {
        unit.unwrap_or("").trim()
    } else {
        suffix
    };
    let multiplier: u64 = match scale.to_ascii_lowercase().as_str() {
        "" | "b" => 1,
        "kb" => 1 << 10,
        "mb" => 1 << 20,
        "gb" => 1 << 30,
        "tb" => 1 << 40,
        // `pg_settings` names a block-scaled setting's unit `8kB`; accepting it costs one arm and
        // keeps the reader honest about a server that prints this GUC that way.
        "8kb" => 8 << 10,
        other => bail!(
            "max_slot_wal_keep_size `{setting}`{unit_note} names a scale this reader does not \
             know: `{other}` (known: B, kB, MB, GB, TB, 8kB)",
            unit_note = match unit {
                Some(u) if !u.trim().is_empty() => format!(", unit column `{u}`", u = u.trim()),
                _ => String::new(),
            }
        ),
    };
    value
        .checked_mul(multiplier)
        .map(Some)
        .with_context(|| format!("max_slot_wal_keep_size `{setting}` overflows a byte count"))
}

/// The one position of this stream that may be sent to the server as durable: **the last fenced
/// LSN, never further**.
///
/// # Why the fence, and not the stream
///
/// [`crate::pgsrc::transport`] hands over every `XLogData` record the server sends and one
/// [`Event::Commit`] per transaction, and it acks nothing on its own (its own module header says
/// so): the position in a standby status update becomes the slot's `confirmed_flush_lsn`, below
/// which PostgreSQL releases WAL and never sends those records again. So the number that goes
/// there is a promise that everything at or below it is *stored and correct*, not a report of how
/// far the socket has been read. Between those two sits the visibility fence
/// ([`FenceVerdict`], the engine's `fence` of the commit-order seam): binlog/WAL records arrive
/// while the transactions behind them are still in flight, and reading the source tables before
/// they are visible answers with rows that do not exist yet. `Exact` is the only verdict that
/// makes a boundary worth promising, so it is the only one that moves this.
///
/// The shape S3a and S2g use: the reader calls [`FlushPoint::read`] for every record it takes from
/// the stream, the engine calls [`FlushPoint::fence`] with the verdict it got for the boundary it
/// is about to persist, and only [`FlushPoint::flush_lsn`] ever reaches
/// [`ReplicationStream::acknowledge`](crate::pgsrc::transport::ReplicationStream::acknowledge).
///
/// [`Event::Commit`]: crate::pgsrc::transport::Event::Commit
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct FlushPoint {
    /// How far the reader has taken records. Never an ack: it says the socket delivered them, not
    /// that they are applied, durable and visible.
    read: u64,
    /// The highest boundary the fence answered `Exact` for. Monotonic, the way the crate's ack and
    /// PostgreSQL's own flush check are: a position that already went out cannot be taken back.
    fenced: u64,
}

impl FlushPoint {
    /// Nothing read and nothing fenced: the position of a stream that has just opened. Acking `0`
    /// is a no-op on both sides (the crate's atomic, and PostgreSQL's never-backwards flush check),
    /// so a stream that has applied nothing tells the server nothing.
    pub fn new() -> Self {
        Self::default()
    }

    /// The reader took the record that ends at `end`. Records arrive ahead of what may be promised
    /// — that is the gap this type exists to keep — so this only moves what a lag gauge would show
    /// ([`FlushPoint::read_lsn`]), never what is acked.
    pub fn read(&mut self, end: u64) {
        self.read = self.read.max(end);
    }

    /// The fence answered `verdict` for the boundary `at`: returns whether the ackable position
    /// moved.
    ///
    /// `Exact` says every transaction up to `at` is visible, so everything at or below it can be
    /// promised. `NotYet` and `Unknown` say the opposite — the last transaction is still in flight,
    /// or no fence answered at all — and promise nothing: the position stays where the last
    /// `Exact` left it, which keeps WAL reserved (the safe direction: extra bytes retained beat
    /// rows lost).
    pub fn fence(&mut self, at: u64, verdict: FenceVerdict) -> bool {
        if verdict != FenceVerdict::Exact || at <= self.fenced {
            return false;
        }
        self.fenced = at;
        true
    }

    /// The position to hand to
    /// [`ReplicationStream::acknowledge`](crate::pgsrc::transport::ReplicationStream::acknowledge):
    /// the last fenced LSN, or `0` when nothing has been fenced yet.
    pub fn flush_lsn(&self) -> u64 {
        self.fenced
    }

    /// How far the reader has read, for the lag question (`flush_lsn` behind `read_lsn` is WAL the
    /// slot still holds for us). Never an ack position: see [`FlushPoint::read`].
    pub fn read_lsn(&self) -> u64 {
        self.read
    }
}

/// The logical replication slot of one lazyview instance on one source database.
///
/// `C` is the ordinary (non-walsender) session — [`GenericClient`] is implemented for
/// `tokio_postgres::Client` and for a `Transaction`, the same kind of seam `crate::pgsrc::catalog`
/// loads the catalog through. A slot outlives every session, so its lifecycle does not belong to the
/// streaming one. The handle takes the session by value, because `Client` is not `Clone` and
/// `GenericClient` is sealed to those two types: [`Slot::client`] borrows it back for statements
/// outside this module and [`Slot::into_client`] hands it over for good.
#[derive(Debug)]
pub struct Slot<C> {
    client: C,
    name: String,
}

impl<C: GenericClient> Slot<C> {
    /// The slot this instance owns: [`slot_name`] of `LAZYVIEW_INSTANCE_ID` (`Config::instance_id`).
    pub fn for_instance(client: C, instance_id: &str) -> Self {
        Self {
            client,
            name: slot_name(instance_id),
        }
    }

    /// A slot under a name the operator chose — the managed-service path, where the console or a
    /// DBA made it. The name has to be one this module can send unquoted (`check_slot_name`).
    pub fn named(client: C, name: &str) -> Result<Self> {
        check_slot_name(name)?;
        Ok(Self {
            client,
            name: name.to_string(),
        })
    }

    /// The name the server knows this slot by.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// The session this handle runs its three statements on, borrowed back. `tokio_postgres::Client`
    /// is not `Clone` and [`GenericClient`] is sealed to `Client` and `Transaction`, so a handle
    /// takes the session it owns by value — and this is what keeps the caller from having to keep a
    /// second connection for the statements this module does not have (the server-side reads a
    /// diagnostic wants, the publication a later PR of the S-series manages).
    pub fn client(&self) -> &C {
        &self.client
    }

    /// Gives the session back: the lifecycle is over, the caller's own queries continue.
    pub fn into_client(self) -> C {
        self.client
    }

    /// Creates the slot, failover-ready, on this ordinary session:
    /// `pg_create_logical_replication_slot(<name>, 'pgoutput', temporary => false, failover => true)`.
    /// Returns the position it starts from (the function's `lsn`, the same number the walsender
    /// command calls `consistent_point`).
    ///
    /// Two things the statement is deliberate about:
    /// - **No snapshot.** The function has no snapshot parameter at all, which is what
    ///   [`crate::pgsrc::transport`]'s `NOEXPORT_SNAPSHOT`/`SNAPSHOT 'nothing'` comes to: a snapshot
    ///   nobody consumes pins the slot's `catalog_xmin`, so the tables the publication covers stop
    ///   being vacuumed below it. Reading the initial table data through an exported snapshot is
    ///   S3b's, not this row's.
    /// - **`failover => true`** (bound by name, not position — it is the 5th parameter on the
    ///   floor's majors, after `two_phase`; 17+, so no branch): the slot is
    ///   synced to the standbys, so a promotion does not lose the position we resumed from
    ///   (`#RELEASE-17-LOGICAL`).
    ///
    /// Not idempotent: an existing name answers `replication slot "…" already exists`. The caller
    /// reads that as "reuse it" — [`Slot::current`] first, which is also how a restart finds the
    /// position it stopped at.
    pub async fn create(&self) -> Result<u64> {
        let row = self
            .client
            .query_opt(CREATE_SQL, &[&self.name])
            .await
            .with_context(|| format!("creating the replication slot `{}`", self.name))?
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "pg_create_logical_replication_slot(`{}`) answered no row: a slot was made or \
                     the server said why not, and it did neither",
                    self.name
                )
            })?;
        // `try_get`, never `get`: `Row::get` panics on a value whose type it does not match and on
        // a NULL it was not told to expect, and a panic here — mid-setup, on the session that is
        // about to stream — is a dead run with no message. The name and the position are both NOT
        // NULL in this function's answer, so a NULL is the read failing, not an answer.
        let at: String = row.try_get(0).context(
            "pg_create_logical_replication_slot's first column (slot name: text, NOT NULL)",
        )?;
        parse_cursor(&at)
            .with_context(|| format!("the new slot's position `{at}` as the server printed it"))
    }

    /// What `pg_replication_slots` says right now, or `None` when the slot is not there.
    ///
    /// A read, never a write (the view cannot be written: [`failover_fix`]), and the columns are
    /// the floor's own: `failover` and `invalidation_reason` are 17+ and 15+
    /// (`#RELEASE-17-REPLICATION`), which every supported source has. Below the floor the server
    /// answers `column "failover" does not exist` — loud, and unreachable anyway: the source is
    /// refused at connect (`crate::pgsrc::transport::MIN_SOURCE_MAJOR`), and the ordinary-session
    /// half of that gate is S2e's preflight. `inactive_since` is deliberately not read: how long a
    /// slot has been idle is a gauge, while whether the slot can still be resumed from is the fact
    /// this module decides on, and `invalidation_reason` is that fact.
    ///
    /// A row that matches the name is not yet our slot: the name alone cannot say so, because
    /// `pg_replication_slots` is cluster-wide and answers for every database and every kind of
    /// slot on the server. So this read also compares the row's kind — `slot_type`, `plugin`,
    /// `database` — against what lazyview owns, and a row that is not (LOGICAL, pgoutput, this
    /// session's database) is **refused here, at the read**, with one clear error naming the
    /// slot, what it is and what lazyview needs ([`slot_kind_refusal`]). Reading it as ours would
    /// resume from a position that is not ours and surface later and less clearly; and nothing
    /// is ever dropped or changed by us here — the row belongs to someone else.
    pub async fn current(&self) -> Result<Option<SlotState>> {
        let row = self
            .client
            .query_opt(CURRENT_SQL, &[&self.name])
            .await
            .with_context(|| format!("reading pg_replication_slots for `{}`", self.name))?;
        let Some(row) = row else { return Ok(None) };
        // Every read below is `try_get` on the column's real type and nullability (lv-super's rule
        // for the PostgreSQL source, and the reason is concrete here rather than theoretical):
        // `Row::get` panics on either mismatch, and this is a read a run does on the way to
        // streaming — a panic loses the run with no error for the operator.
        let read = |i: usize, what: &str| -> Result<Option<u64>> {
            let cell: Option<String> = row
                .try_get(i)
                .with_context(|| format!("pg_replication_slots column {i} ({what})"))?;
            cell.as_deref().map(parse_cursor).transpose()
        };
        let active: bool = row
            .try_get(0)
            .context("pg_replication_slots.active (bool, NOT NULL for a slot that exists)")?;
        // Both positions are `Option` because the VIEW's columns are nullable — not because a fresh
        // logical slot lacks them: measured on pg17.12, `pg_create_logical_replication_slot` answers
        // its consistent point (`0/30D1840`) and the row carries both numbers from that instant
        // (pinned live by `tests/pgsrc_stream.rs`'s
        // `pgsrc_stream_a_slot_dropped_and_recreated_stops_and_names_both_positions`, which reads the
        // row of a slot it just created and asserts `confirmed_flush_lsn` is the position that create
        // answered). `None` is a physical row of the name, or a server
        // that answers the column differently — which is why [`admission`] stops on it for a saved
        // cursor instead of resuming on an unseen position.
        let restart_lsn = read(
            1,
            "restart_lsn::text: pg_lsn cast, NULL only where the server has no answer",
        )?;
        let confirmed_flush_lsn = read(
            2,
            "confirmed_flush_lsn::text: pg_lsn cast, NULL only where the server has no answer",
        )?;
        // `failover` is the one column of this view that answers NULL for a row that is otherwise
        // real: it belongs to logical slots, so a slot this server carried across the 17 upgrade
        // can have none. (A physical slot of the same name never reaches this line: the kind check
        // below refuses it at the read.) `None` means the server did not say, which is exactly the
        // state [`SlotState::ensure_failover`] exists to fix: reading it as `false` makes the
        // operator see the (idempotent, never run by us) `ALTER REPLICATION SLOT … ENABLE
        // FAILOVER` rather than a run that panicked on a column this floor made nullable
        // (lv-super's rule: NULL is `false`, the fix is printed, never run).
        let failover: Option<bool> = row
            .try_get(3)
            .context("pg_replication_slots.failover (bool, NULL where the server has no answer)")?;
        // The kind columns and the session's own database, the four this one read added so a
        // row of someone else cannot be read as ours (the refusal below says what happens when
        // they disagree with the name). All four as the nullable `text` they are: `plugin` and
        // `database` answer NULL for a physical row, so a plain-`String` read of them is the
        // panic the rule above exists to keep out.
        let slot_type: Option<String> = row.try_get(4).context(
            "pg_replication_slots.slot_type (text; 'logical' or 'physical' for a slot that exists)",
        )?;
        let plugin: Option<String> = row
            .try_get(5)
            .context("pg_replication_slots.plugin (name::text cast; NULL for a physical slot)")?;
        let database: Option<String> = row
            .try_get(6)
            .context("pg_replication_slots.database (name::text cast; NULL for a physical slot)")?;
        let here: Option<String> = row
            .try_get(7)
            .context("current_database() (name::text cast; the database this session is on)")?;
        let Some(here) = here else {
            // Not the operator's mistake — the server answered the row but not its own session.
            // Nothing can be compared without it, and a silent skip of the database half of the
            // check is how another database's slot would sneak through as ours.
            bail!(
                "reading pg_replication_slots for `{}`: the server named the row but not the \
                 database of this session (current_database() answered NULL), so the row cannot \
                 be checked against ours",
                self.name
            );
        };
        if let Some(refusal) = slot_kind_refusal(
            &self.name,
            &here,
            slot_type.as_deref(),
            plugin.as_deref(),
            database.as_deref(),
        ) {
            bail!("{refusal}");
        }
        // The lost-slot columns, read as the nullable text they are. The server sets
        // `invalidation_reason` when it invalidates the slot — the WAL it needed aged out under
        // `max_slot_wal_keep_size`, the rows it needed to decode were vacuumed away, `wal_level`
        // dropped below `logical` — and keeps the row, so the cause survives the loss. `None` is
        // the ordinary answer for a healthy slot, and a read that cannot see it would report a lost
        // slot as a merely stalled one and let the stream resume toward WAL that is already gone.
        // (They sit after the kind check, which is the first thing this read has to settle: a row of
        // someone else is refused before anything of it is read as ours.)
        let invalidation_reason: Option<String> = row.try_get(8).context(
            "pg_replication_slots.invalidation_reason (text, NULL while the slot is usable)",
        )?;
        // WAL availability, the column that carries the server's own "no longer usable" (see
        // [`SlotState::wal_status`]). It is read beside the cause rather than instead of it: the
        // cause can be NULL on a row the server considers dead, and this is the column that says so.
        let wal_status: Option<String> = row.try_get(9).context(
            "pg_replication_slots.wal_status (text, NULL while no WAL is reserved for the slot)",
        )?;
        // The failover-copy columns (17+, the floor), nullable like `failover`: NULL is `false`.
        let synced: Option<bool> = row
            .try_get(10)
            .context("pg_replication_slots.synced (bool, NULL where the server has no answer)")?;
        let temporary: Option<bool> = row.try_get(11).context(
            "pg_replication_slots.temporary (bool, NULL where the server has no answer)",
        )?;
        Ok(Some(SlotState {
            name: self.name.clone(),
            active,
            restart_lsn,
            confirmed_flush_lsn,
            failover: failover.unwrap_or(false),
            wal_status,
            invalidation_reason,
            synced: synced.unwrap_or(false),
            temporary: temporary.unwrap_or(false),
        }))
    }

    /// Whether this stream can resume from its own slot's position, read off the server's row right
    /// now — the lost-slot verdict.
    ///
    /// The point of the read is the two shapes a slot can be in that a resume must NOT ride through:
    /// the server's row says the slot is lost (`wal_status = lost`, with `invalidation_reason`
    /// naming why, the WAL behind
    /// [`SlotState::confirmed_flush_lsn`] gone), or there is no row at all (dropped). Both are
    /// [`ResumeVerdict::is_lost`], and both mean: stop this stream and print [`ResumeVerdict::message`]
    /// — the gone position named, the operator's whole play named (fix the cause, create the slot
    /// again, then start ONCE by hand with `LAZYVIEW_START_MODE=rebuild`, which lazyview never does
    /// by itself), and no rebuild lazyview runs around the loss. See [`ResumeVerdict`] for
    /// why a rebuild is not an arm of this enum at all.
    ///
    /// A read, never a write: like [`Slot::current`], this asks the view and changes nothing. A slot
    /// that does not exist yet is not "lost" — it is absent, and the caller who is about to create it
    /// has no verdict to ask for. So callers reach here when they already have a slot name they intend
    /// to resume from.
    pub async fn resume_verdict(&self) -> Result<ResumeVerdict> {
        Ok(verdict_of(self.current().await?.as_ref()))
    }

    /// Drops the slot, releasing the WAL it held: `pg_drop_replication_slot(<name>)`, the function,
    /// because the view cannot be deleted from ([`failover_fix`]). Returns `false` when the slot was
    /// already gone, so a teardown can call it without first asking and a half-finished run still
    /// cleans up.
    ///
    /// A slot a walsender still holds answers `replication slot "…" is active`: end the stream
    /// ([`crate::pgsrc::transport::ReplicationStream::close`]) before calling this. And a foreign
    /// row of the same name is refused, not dropped: this reads the slot through
    /// [`Slot::current`] first, so the kind check runs before the server function — the row is
    /// not ours to remove.
    pub async fn drop(&self) -> Result<bool> {
        if self.current().await?.is_none() {
            return Ok(false);
        }
        self.client
            .execute(DROP_SQL, &[&self.name])
            .await
            .with_context(|| format!("dropping the replication slot `{}`", self.name))?;
        Ok(true)
    }
}

/// The one statement that makes a slot. `failover` is bound **by name, not position**: the
/// positional order on the floor's majors is `(slot_name, plugin, temporary, two_phase, failover)`
/// (the docs render the 4th as `twophase`), so `failover` is the **5th** positional — a positional
/// `…, false, true` would set `two_phase` and leave `failover` at its `false` default, and the slot
/// would silently miss the HA flag (the 2026-12-03 CI red on `pgsrc_slot_lifecycle_create_current_
/// drop`). Naming `temporary` and `failover` (both stable names since 17) keeps the intent
/// unmistakable and leaves `two_phase` at its default (S1a's `two_phase: false`, D2.9); `lsn` is
/// the function's own output name, and catalog column names are never assumed.
const CREATE_SQL: &str =
    "SELECT lsn::text FROM pg_create_logical_replication_slot($1, 'pgoutput', \
                          temporary => false, failover => true)";
/// The one statement that reads one. `::text` on every name and `pg_lsn` column, the way
/// `crate::pgsrc::catalog` casts them: `slot_name` is of type `name`, and a `name = text`
/// comparison has no operator under the extended protocol.
///
/// It reads the row's **kind** — `slot_type`, `plugin`, `database` — and this session's own
/// database (`current_database()`, the one number the comparison in [`Slot::current`] needs
/// and the server is the only one who knows) beside the position columns, because the name
/// alone does not identify our slot: a physical slot, or a logical slot of another plugin or
/// another database, can carry it too, and only these columns tell that row from ours. All
/// four are read `::text` and nullable for the same reason ([`Slot::current`]'s `try_get`
/// rule): `plugin` and `database` are NULL for a physical row, and a `Row::get` on one of
/// those is a panic on the way to streaming. `pg_catalog.` qualified, the way every catalog
/// read of this family names itself ([`KEEP_SIZE_SQL`]'s comment tells why).
///
/// The statement is the ONE round trip for this read, so the lost-slot columns ride in it too:
/// `invalidation_reason` is the column that names why the server gave up on the slot — nullable
/// text, NULL while the slot is usable — and it is what lets [`Slot::current`] tell a lost slot
/// (the server's row, with the cause) from a dropped one (no row at all), with `wal_status` beside
/// it for the rows whose cause the server leaves NULL; see [`ResumeVerdict`]. `synced` and
/// `temporary` ride in it too: a temporary row (a synced copy the standby never persisted) is
/// [`ResumeVerdict::NotPersisted`].
const CURRENT_SQL: &str = "SELECT active, restart_lsn::text, confirmed_flush_lsn::text, failover, \
                           slot_type, plugin::text, database::text, current_database()::text, \
                           invalidation_reason, wal_status, synced, temporary \
                           FROM pg_catalog.pg_replication_slots WHERE slot_name::text = $1";
/// The one statement that removes one.
const DROP_SQL: &str = "SELECT pg_drop_replication_slot($1)";

#[cfg(test)]
mod tests {
    use super::*;

    /// The row's own first named test: the slot name is `LAZYVIEW_INSTANCE_ID`, sanitized, one per
    /// instance, stable across restarts, and always something the transport can send unquoted.
    #[test]
    fn slot_name_from_instance() {
        // The common case is the readable one: the instance `src/config.rs` names when the
        // operator set nothing gets `lv_default`, and the same id always gives the same name.
        assert_eq!(slot_name("default"), "lv_default");
        assert_eq!(slot_name("default"), slot_name("default"));
        // A restart of the same instance reuses its slot: nothing here depends on time, a pid or
        // randomness.
        for _ in 0..2 {
            assert_eq!(slot_name("orders-eu-1"), slot_name("orders-eu-1"));
        }
        // An id that is already a slot name keeps its spelling (no discriminator noise); anything
        // else is rewritten and carries the id's own hash, so two ids the sanitizer flattens
        // cannot land on one slot.
        assert_eq!(slot_name("orders_eu_1"), "lv_orders_eu_1");
        let dashed = slot_name("orders-eu-1");
        assert!(dashed.starts_with("lv_orders_eu_1_"), "{dashed}");
        assert_ne!(dashed, slot_name("orders.eu-1"), "flattened ids stay apart");
        assert_ne!(slot_name("a.b"), slot_name("a-b"));
        // Lowercase, because the walsender command folds an unquoted identifier and the SQL
        // function does not: one case is the only spelling both paths agree on.
        assert_eq!(&slot_name("OrderSvc")[..3], "lv_");
        assert!(
            slot_name("OrderSvc").starts_with("lv_ordersvc_"),
            "{}",
            slot_name("OrderSvc")
        );
        // An id that names nothing is the unnamed instance, which is one instance: plain default
        // name, no discriminator.
        for blank in ["", "   ", "---", "///", "___"] {
            assert_eq!(
                slot_name(blank),
                "lv_default",
                "`{blank}` names no instance"
            );
        }
        // Too long for the server is cut, never silently truncated by the server (two names cut
        // to the same 63 bytes would be one slot) — and a cut counts as a change, so the cut names
        // carry the discriminator: these two ids share their whole first 60 bytes.
        let long = "i".repeat(200);
        let name = slot_name(&long);
        assert_eq!(name.len(), MAX_NAME, "{name}");
        assert_ne!(name, slot_name(&format!("{}x", "i".repeat(199))));
        // The invariant that makes the rest of this module safe: whatever the operator wrote, the
        // name the server is sent is one the transport accepts unquoted.
        for id in [
            "default",
            "",
            "OrderSvc",
            "orders-eu-1",
            "  padded  ",
            "héllo",
            "8",
            "a;DROP TABLE x",
            &long,
            &"_".repeat(70),
        ] {
            let n = slot_name(id);
            crate::pgsrc::transport::check_slot_name(&n)
                .unwrap_or_else(|e| panic!("slot_name({id:?}) = `{n}`: {e}"));
            assert!(n.starts_with(PREFIX), "{n}");
        }
    }

    /// The row's second named test: the resume position is the server's own LSN text in both
    /// directions, and anything that is not that text is refused rather than guessed.
    #[test]
    fn lsn_text_round_trip() {
        // Text as the server prints it (`pg_lsn` output is uppercase hex), in and out.
        for (text, at) in [
            ("0/0", 0u64),
            ("0/1C298628", 0x1C29_8628),
            ("1/C298450", (1 << 32) | 0x0C29_8450),
            ("16/B374D848", (0x16 << 32) | 0xB374_D848),
            ("FFFFFFFF/FFFFFFFF", u64::MAX),
        ] {
            assert_eq!(parse_cursor(text).unwrap(), at, "`{text}`");
            assert_eq!(cursor_text(at), text, "the other way");
        }
        // The forms a text column or a log line actually carries: the server's own `0/0`, padding
        // around the value, and lowercase from a client that lowercased it.
        assert_eq!(parse_cursor("  0/1C298628  ").unwrap(), 0x1C29_8628);
        assert_eq!(parse_cursor("0/1c298628").unwrap(), 0x1C29_8628);
        assert_eq!(parse_cursor("0/0").unwrap(), 0);
        // A position is its value, not its typography, and on a real server the two come apart. Run
        // on the grid's own images — `SELECT '0/3246BD0'::pg_lsn::text, '0/03246BD0'::pg_lsn::text,
        // '0/0'::pg_lsn::text` — the three majors answer:
        //
        // ```text
        // pg17.12  0/3246BD0  | 0/3246BD0   | 0/0
        // pg18.7   0/3246BD0  | 0/3246BD0   | 0/0
        // pg19.0   0/03246BD0 | 0/03246BD0  | 0/00000000
        // ```
        //
        // So 17 and 18 print the shortest form — which is what `Lsn`'s own `Display`, and therefore
        // [`cursor_text`], prints too — and 19 pads the low half to eight digits. A text read out of a
        // pg19 row is therefore NOT textually equal to our rendering of the same position, and both
        // spellings must parse: comparing positions as STRINGS is a check whose verdict depends on how
        // many significant digits the WAL happened to reach. (The lost-slot leg found this by being red
        // on pg19 and green on 17/18 — green by luck of the position, not by any property of 17/18.)
        assert_eq!(parse_cursor("0/3246BD0").unwrap(), 0x0324_6BD0);
        assert_eq!(
            parse_cursor("0/03246BD0").unwrap(),
            parse_cursor("0/3246BD0").unwrap(),
            "the padded and the shortest spelling name one position"
        );
        assert_eq!(cursor_text(0x0324_6BD0), "0/3246BD0");
        // A cursor of the other family, or of no family at all, is refused with the text the
        // operator needs: a position that silently became `0` would resume from the start of the
        // WAL and re-deliver everything.
        let e = parse_cursor("binlog.000003:4").unwrap_err().to_string();
        assert!(e.contains("binlog coordinate"), "{e}");
        assert!(e.contains("binlog.000003:4"), "{e}");
        for bad in [
            "",
            "   ",
            "not-an-lsn",
            "1/2/3",
            "0x1/2",
            "/",
            "1/",
            "/2",
            "1 2",
        ] {
            let e = parse_cursor(bad).unwrap_err().to_string();
            assert!(
                e.contains(bad.trim()) || e.contains("not an LSN"),
                "`{bad}`: {e}"
            );
        }
        // More than 8 digits in a half is not a `pg_lsn`, and the crate's parse would shift the
        // high half out of the u64 without saying so.
        let e = parse_cursor("123456789/1").unwrap_err().to_string();
        assert!(e.contains("8 hex digits"), "{e}");
    }

    /// The row's third named test, and the one the owner's data-loss rule rests on: a keepalive may
    /// only ever carry the **last fenced** LSN. Reading further, or a fence that did not answer,
    /// never moves what is acked — a position the server releases WAL for is a position lazyview
    /// must be able to rebuild the view from.
    #[test]
    fn keepalive_flush_never_aheads_the_fence() {
        let mut fp = FlushPoint::new();
        assert_eq!(
            fp.flush_lsn(),
            0,
            "a stream that fenced nothing acks nothing"
        );
        assert_eq!(fp.read_lsn(), 0);

        // The stream is far ahead; the fence has only approved the first commit. The ack is the
        // fence's number, not the reader's.
        fp.read((1 << 32) | 0x1000);
        fp.read((1 << 32) | 0x2000);
        assert!(fp.fence((1 << 32) | 0x0500, FenceVerdict::Exact));
        assert_eq!(fp.flush_lsn(), (1 << 32) | 0x0500);
        assert!(fp.read_lsn() > fp.flush_lsn(), "the gap the fence is for");

        // More records, no new verdict: the ack does not follow the socket.
        fp.read((1 << 32) | 0x9000);
        fp.read(u64::MAX);
        assert_eq!(
            fp.flush_lsn(),
            (1 << 32) | 0x0500,
            "reading is not promising"
        );

        // A fence that did not settle the boundary promises nothing, however far ahead it is.
        for verdict in [FenceVerdict::NotYet, FenceVerdict::Unknown] {
            assert!(
                !fp.fence(u64::MAX, verdict),
                "{verdict:?} must not move the flush point"
            );
            assert_eq!(fp.flush_lsn(), (1 << 32) | 0x0500, "{verdict:?}");
        }
        // `Unknown` is the engine's default verdict, so this is the shape of "no fence available":
        // WAL stays reserved, which is the safe direction.
        assert_eq!(FenceVerdict::default(), FenceVerdict::Unknown);

        // An `Exact` boundary moves it, and one at or below the last does not: PostgreSQL never
        // moves `confirmed_flush_lsn` backwards and the crate's ack is a monotonic atomic, so a
        // replayed older boundary must not even ask.
        assert!(fp.fence((1 << 32) | 0x0600, FenceVerdict::Exact));
        assert_eq!(fp.flush_lsn(), (1 << 32) | 0x0600);
        assert!(!fp.fence((1 << 32) | 0x0500, FenceVerdict::Exact), "older");
        assert!(
            !fp.fence((1 << 32) | 0x0600, FenceVerdict::Exact),
            "the same one again"
        );
        assert_eq!(fp.flush_lsn(), (1 << 32) | 0x0600);
        assert!(!fp.fence(0, FenceVerdict::Exact), "no position at all");
        assert_eq!(fp.flush_lsn(), (1 << 32) | 0x0600);
    }

    /// The fold the owner ruled on 2026-12-03 (the HA erratum): an operator's slot is fixed with
    /// `ALTER_REPLICATION_SLOT … (FAILOVER true)` on a replication connection, and never by
    /// writing to `pg_replication_slots`, which is a view.
    #[test]
    fn a_slot_without_failover_is_fixed_by_altering_the_slot() {
        let state = SlotState {
            name: "lv_orders_eu_1".into(),
            active: false,
            restart_lsn: Some((1 << 32) | 0x0500),
            confirmed_flush_lsn: Some((1 << 32) | 0x0400),
            failover: false,
            // A slot whose WAL is fine, lacking only the HA flag: that is the state this test's fix
            // is about. A lost slot is a different answer entirely — see
            // a_lost_slot_is_a_stop_that_names_its_position.
            wal_status: Some("reserved".into()),
            invalidation_reason: None,
            synced: false,
            temporary: false,
        };
        let fix = state.ensure_failover().expect("not failover-ready");
        assert!(
            fix.contains("ALTER_REPLICATION_SLOT lv_orders_eu_1 (FAILOVER true)"),
            "{fix}"
        );
        assert!(fix.contains("on a replication connection"), "{fix}");
        assert!(!fix.contains("UPDATE pg_replication_slots"), "{fix}");
        // A slot that already has it needs no fix at all: lazyview stays quiet.
        let ready = SlotState {
            failover: true,
            ..state.clone()
        };
        assert_eq!(ready.ensure_failover(), None);
        // The statement is the protocol command's own grammar (option list, boolean after the
        // name), which is what makes it valid on 17+, the floor.
        assert!(failover_fix("lv_s").contains("ALTER_REPLICATION_SLOT lv_s (FAILOVER true)"));
    }

    /// The row's own named test on this side of the line (the pg-parity inventory's row 11): the
    /// three shapes a slot can be in answer three different verdicts, and each of the two lost ones
    /// says out loud the operator's whole path — which slot, why, which position is never coming
    /// back, that the changes after it are not replayed and no recreated slot brings them back, and
    /// the one start that rebuilds the views (LAZYVIEW_START_MODE=rebuild, by hand) — while
    /// refusing the rebuild lazyview might run itself.
    ///
    /// The reason this is pinned on texts rather than on a log capture: the stop's VALUE is the
    /// sentence. A verdict that is right but unreadable sends the operator to grep the server's
    /// catalog themselves, which is the behavior the row's "clean stop" exists to replace. The
    /// live-server half — that a real `wal_removed` really produces the row this reads — is
    /// `tests/pgsrc_slot.rs`'s `pgsrc_slot_lost_stops_cleanly`.
    #[test]
    fn a_lost_slot_is_a_stop_that_names_its_position() {
        let at = 0x1C29_8628u64;
        // WAL status and cause are separate arguments on purpose: the server sets them together,
        // and [`SlotState::is_lost`] turns on either of them, so the test has to be able to say one
        // without the other — including the shapes a real server prints only rarely.
        let row =
            |wal_status: Option<&str>, reason: Option<&str>, flushed: Option<u64>| SlotState {
                name: "lv_orders_eu_1".into(),
                active: false,
                restart_lsn: flushed,
                confirmed_flush_lsn: flushed,
                failover: true,
                wal_status: wal_status.map(str::to_string),
                invalidation_reason: reason.map(str::to_string),
                synced: false,
                temporary: false,
            };

        // A healthy row is not a stop, and its line says nothing about loss: an operator reading it
        // must not start looking for a lost slot, and a run must not end because of it.
        let ok = verdict_of(Some(&row(Some("reserved"), None, Some(at))));
        assert_eq!(ok, ResumeVerdict::Usable);
        assert!(!ok.is_lost());
        assert!(!ok.is_stop());
        assert_eq!(
            ok.message("lv_orders_eu_1"),
            "replication slot lv_orders_eu_1 is usable"
        );
        // The causes the server prints, each carried through to the line verbatim: an operator who
        // sees `rows_removed` needs a different fix than one who sees `wal_removed`, so the word the
        // server chose must survive to the log. `idle_timeout` is 18+ (`idle_replication_slot_timeout`
        // gave a slot a shelf life), which is exactly why nothing here switches on the words: a new
        // one on a new major must still arrive in the operator's line, and must still be a stop.
        for reason in [
            "wal_removed",
            "rows_removed",
            "wal_level_insufficient",
            "idle_timeout",
        ] {
            let st = row(Some("lost"), Some(reason), Some(at));
            assert!(st.is_lost(), "{reason} must read as lost");
            assert_eq!(st.lost_reason(), Some(reason));
            let v = verdict_of(Some(&st));
            assert_eq!(
                v,
                ResumeVerdict::Lost {
                    reason: reason.to_string(),
                    flushed_at: Some(at),
                }
            );
            assert!(v.is_lost(), "{reason} is a stop");
            let line = v.message("lv_orders_eu_1");
            assert!(line.contains("lv_orders_eu_1"), "{line}");
            assert!(
                line.contains(reason),
                "{line} names the cause the server gave"
            );
            assert!(
                line.contains(&cursor_text(at)),
                "{line} names the gone position in the text a Cursor holds"
            );
            assert!(
                line.contains("max_slot_wal_keep_size"),
                "{line} names the usual fix"
            );
            assert!(
                line.contains("does not rebuild the view from scratch"),
                "{line} refuses the rebuild in the same breath it mentions one"
            );
            // The recovery must be the WHOLE path: an operator told only "create the slot again"
            // restarts and silently misses every change between the confirmed position and the
            // recreation, because a recreated slot starts at the server's CURRENT position. So the
            // line must say those changes are not replayed and name the one start that does
            // rebuild them — LAZYVIEW_START_MODE=rebuild, run by hand.
            assert!(
                line.contains("cannot be replayed") && line.contains("does not bring them back"),
                "{line} says the changes after the gone position are never streamed again and a \
                 recreated slot does not bring them back"
            );
            assert!(
                line.contains("LAZYVIEW_START_MODE=rebuild"),
                "{line} names the one start that rebuilds the views from a new snapshot, which is \
                 the operator's to run and lazyview's never to run by itself"
            );
        }
        // The words that are NOT a stop, and the case that matters most: `unreserved` is the
        // server saying the WAL it claims may go at the next checkpoint — the view's own page promises
        // the state "can return to `reserved`" — so a slot under WAL pressure with no cause printed is
        // still the slot to resume from. Reading it as lost would be the other way this row fails: a
        // healthy run ended because the server ran tight.
        for status in ["reserved", "extended", "unreserved"] {
            let behind = verdict_of(Some(&row(Some(status), None, Some(at))));
            assert_eq!(
                behind,
                ResumeVerdict::Usable,
                "`{status}` is a slot that is behind, not a slot that is gone: {behind:?}"
            );
            assert!(!behind.is_lost(), "`{status}` is no reason to stop");
        }
        // A row that says lost without naming why (the column is there; a reason is the server's
        // choice to fill) still stops, and says so plainly instead of inventing a cause.
        // A cause column that exists but says nothing is NOT a cause: the line must fall back to
        // the server's other word, `lost`, and must not print the empty value as a reason or borrow
        // one of the causes this leg did not observe.
        let whyless = verdict_of(Some(&row(Some("lost"), Some(""), Some(at))));
        assert_eq!(
            whyless,
            ResumeVerdict::Lost {
                reason: "lost".to_string(),
                flushed_at: Some(at)
            },
            "an empty reason is the server saying nothing, so its status word is what the line carries"
        );
        assert!(whyless.is_lost());
        let whyless_line = whyless.message("lv_s");
        assert!(
            whyless_line.contains("lost"),
            "{whyless_line}: the server's own word carries the line"
        );
        for invented in ["wal_removed", "rows_removed", "wal_level_insufficient"] {
            assert!(
                !whyless_line.contains(invented),
                "{whyless_line}: the line names no cause the server did not print (`{invented}`)"
            );
        }
        // The shape that decided the read: the server's boolean says dead and its text says nothing
        // at all (the column is nullable; the wording is the server's choice). An operator must still
        // get a stop, or a run streams toward WAL the server has already recycled.
        let status_only = verdict_of(Some(&row(Some("lost"), None, Some(at))));
        assert_eq!(
            status_only,
            ResumeVerdict::Lost {
                reason: "lost".to_string(),
                flushed_at: Some(at)
            },
            "the server's own `lost` is the fact: a slot it calls unusable is unusable, cause or no \
             cause — and the word it used travels to the line, which is why the line says `lost` \
             rather than nothing"
        );
        assert!(status_only.is_lost(), "and that is a stop");
        assert!(
            status_only.message("lv_s").contains("lost"),
            "{}",
            status_only.message("lv_s")
        );
        // And the reverse contradiction fails CLOSED: the two columns are set together, so a row
        // that prints `wal_removed` while its status still reads `reserved` is a server contradicting
        // itself, and the safe reading is a stop.
        let prose_only = verdict_of(Some(&row(Some("reserved"), Some("wal_removed"), Some(at))));
        assert!(
            prose_only.is_lost(),
            "{prose_only:?}: a named cause is a stop even against a flag that reads false"
        );
        // The slot the server never advanced has no position to name, and the line says so rather
        // than printing `0/0` as though that were a place to resume from.
        let fresh = verdict_of(Some(&row(Some("lost"), Some("wal_removed"), None)));
        assert_eq!(
            fresh,
            ResumeVerdict::Lost {
                reason: "wal_removed".to_string(),
                flushed_at: None
            }
        );
        assert!(
            !fresh.message("lv_s").contains("0/0"),
            "{}",
            fresh.message("lv_s")
        );
        // The play does not depend on having a position: the slot the server never advanced loses
        // nothing of the line — same "not replayed", same one start the operator runs by hand.
        let fresh_line = fresh.message("lv_s");
        assert!(
            fresh_line.contains("cannot be replayed")
                && fresh_line.contains("does not bring them back"),
            "{fresh_line}: no position to name, same truth about the missed changes"
        );
        assert!(
            fresh_line.contains("LAZYVIEW_START_MODE=rebuild"),
            "{fresh_line}: the operator still gets the one start that rebuilds the views"
        );
        // And the shape that is NOT a lost slot: no row at all. Same stop, different sentence,
        // because the operator's play differs — there is no cause to read in the catalog, because
        // there is nothing left to read.
        let gone = verdict_of(None);
        assert_eq!(gone, ResumeVerdict::Gone);
        assert!(gone.is_lost());
        let line = gone.message("lv_orders_eu_1");
        assert!(
            line.contains("lv_orders_eu_1") && line.contains("does not exist"),
            "{line}"
        );
        assert!(
            line.contains("does not rebuild the view from scratch"),
            "{line}"
        );
        assert!(
            !line.contains("0/1C298628"),
            "{line}: a dropped slot has no position to name"
        );
        for stopped in [&whyless, &status_only, &prose_only, &fresh, &gone] {
            assert!(stopped.is_stop(), "{stopped:?} is a clean stop");
        }
        // And the same whole path as the lost arm: with no row there is no position to print, but
        // the operator still has to hear that the changes the client had not confirmed are gone from
        // the stream — a recreated slot starts at the server's CURRENT position — and still has to
        // be told the one start that rebuilds the views from a new snapshot.
        assert!(
            line.contains("cannot be replayed") && line.contains("does not bring them back"),
            "{line}: a recreated slot does not bring back what the dropped slot never streamed"
        );
        assert!(
            line.contains("LAZYVIEW_START_MODE=rebuild"),
            "{line}: the gone arm names the same one start the lost arm names"
        );

        // The guarantee is structural, not a string: the enum has exactly these six arms, so a
        // future "or just rebuild it" has nowhere to go but a compile error here. (The match below
        // is exhaustive, which is the assertion; the tags only make which six arms visible.) None
        // of the six is a rebuild: PR S3c's fourth arm is the stop that keeps it that way, H3's
        // fifth is the row this gate must not guess about (see
        // [`ResumeVerdict::NoFlushPosition`]), and the sixth is a temporary row the server cannot
        // decode from (see [`ResumeVerdict::NotPersisted`]).
        fn arm(v: &ResumeVerdict) -> &'static str {
            match v {
                ResumeVerdict::Usable => "usable",
                ResumeVerdict::Lost { .. } => "lost",
                ResumeVerdict::Gone => "gone",
                ResumeVerdict::Recreated { .. } => "recreated",
                ResumeVerdict::NoFlushPosition { .. } => "no flush position",
                ResumeVerdict::NotPersisted { .. } => "not persisted",
            }
        }
        let arms: Vec<&str> = [&ok, &whyless, &fresh, &gone]
            .iter()
            .map(|v| arm(v))
            .collect();
        assert_eq!(arms, vec!["usable", "lost", "lost", "gone"]);

        // The counter a rebuild would move does not move on any of these paths — and the control two
        // lines below is what makes that zero mean something: the same read that reports nothing
        // across four verdicts reports one when a build really happens. Without the control this
        // asserts only that an untouched atomic is zero, which no lost slot could ever falsify.
        let m = crate::metrics::Metrics::default();
        let before = m.snapshot().full_rebuilds;
        for v in [&ok, &whyless, &fresh, &gone] {
            let _ = v.is_lost();
            let _ = v.message("lv_orders_eu_1");
            let _ = verdict_of(Some(&row(Some("lost"), Some("wal_removed"), Some(at))));
        }
        assert_eq!(
            m.snapshot().full_rebuilds,
            before,
            "a lost slot is a stop, not a rebuild"
        );
        crate::metrics::Metrics::add(&m.full_rebuilds, 1);
        assert_eq!(
            m.snapshot().full_rebuilds,
            before + 1,
            "the counter this test reads is live"
        );
    }

    /// PR S3c's case (b): the slot of our name is **not there**, and that is a clean stop — one line,
    /// nothing made, nothing rebuilt.
    ///
    /// What the gate answers is only half of this; the other half is what it refuses to be clever
    /// about. The reader used to make a missing slot (S2c's "caller's half"), and on a run that has a
    /// saved cursor that is the worst possible recovery: a slot created now starts at the server's
    /// CURRENT point, so every change since the saved cursor is skipped, the views keep the hole, and
    /// the run reports itself fresh. `tests/pgsrc_stream.rs`'s
    /// `pgsrc_stream_a_missing_slot_is_a_clean_stop_and_no_slot_is_made` proves the server-side half
    /// (no row afterwards, the views and the cursor untouched); this pins the decision and the line.
    #[test]
    fn missing_slot_stops_not_rebuilds() {
        let saved = 0x1C29_8628u64;
        let v = admission(None, Some(saved));
        assert_eq!(
            v,
            ResumeVerdict::Gone,
            "no row is no position to resume from"
        );
        assert!(v.is_stop(), "and that is a stop");
        assert!(
            v.is_lost(),
            "with nothing left to read, it is also a lost slot"
        );
        let line = v.message("lv_orders_eu_1");
        for want in [
            "lv_orders_eu_1",
            "does not exist",
            "lazyview stops here",
            "does not rebuild the view from scratch",
            "cannot be replayed",
            "does not bring them back",
            "LAZYVIEW_START_MODE=rebuild",
            "lazyview never does that by itself",
        ] {
            assert!(
                line.contains(want),
                "the operator's line must carry {want}:\n{line}"
            );
        }
        assert!(
            !line.contains("0/0"),
            "a slot that is not there has no position to print as a place to resume from:\n{line}"
        );
        // And the claim the contract makes for the whole stop: the rebuild arm does not exist to be
        // reached. The counter such a thing would move is read here with the control that makes the
        // zero mean something (the same pattern `a_lost_slot_is_a_stop_that_names_its_position` uses).
        let m = crate::metrics::Metrics::default();
        let before = m.snapshot().full_rebuilds;
        for at in [saved, 0, u64::MAX] {
            let stop = admission(None, Some(at));
            assert_eq!(
                stop,
                ResumeVerdict::Gone,
                "no row is a stop at any position"
            );
            let _ = stop.is_stop();
            let _ = stop.message("lv_orders_eu_1");
        }
        assert_eq!(
            m.snapshot().full_rebuilds,
            before,
            "a missing slot stops the stream; it never rebuilds a view"
        );
        crate::metrics::Metrics::add(&m.full_rebuilds, 1);
        assert_eq!(
            m.snapshot().full_rebuilds,
            before + 1,
            "the counter read is live"
        );
    }

    /// PR S3c's case (c), the one no server column shows: the row is there, ours and usable, and its
    /// `confirmed_flush_lsn` is **ahead of the cursor the client saved** — a slot someone recreated or
    /// advanced behind lazyview's back. A stop, never a resume.
    ///
    /// The first assert below is the whole reason this test exists: `verdict_of`, which reads only
    /// what the server printed, calls this row `Usable`. A stream started on it delivers the WAL from
    /// the slot's point — PostgreSQL moves the position we ask for forward to the slot's and never
    /// back — and so silently skips the transactions between it and the saved cursor: views wrong,
    /// freshness claimed, no error anywhere. Only the comparison with the saved cursor sees it, so the
    /// comparison lives in this module, in the one gate the stream asks.
    #[test]
    fn an_older_cursor_than_the_slot_stops() {
        let at = 0x1C29_8628u64;
        let saved = at - 4_096;
        let row = |flushed: Option<u64>| SlotState {
            name: "lv_orders_eu_1".into(),
            active: false,
            restart_lsn: flushed,
            confirmed_flush_lsn: flushed,
            failover: true,
            wal_status: Some("reserved".into()),
            invalidation_reason: None,
            synced: false,
            temporary: false,
        };
        let ahead = row(Some(at));

        // The server's own read of this row: nothing wrong with it at all.
        assert_eq!(verdict_of(Some(&ahead)), ResumeVerdict::Usable);
        // The gate, asked with the saved cursor: the fourth stop.
        let v = admission(Some(&ahead), Some(saved));
        assert_eq!(
            v,
            ResumeVerdict::Recreated {
                flushed_at: at,
                saved
            }
        );
        assert!(
            v.is_stop(),
            "a stream that would skip changes does not start"
        );
        assert!(
            !v.is_lost(),
            "its WAL is there: this is not a lost slot, it is a slot moved past the saved cursor"
        );
        let line = v.message("lv_orders_eu_1");
        for want in [
            "lv_orders_eu_1",
            &cursor_text(at),
            &cursor_text(saved),
            "lazyview stops here",
            "does not rebuild the view from scratch",
            "LAZYVIEW_START_MODE=rebuild",
            "lazyview never does that by itself",
        ] {
            assert!(
                line.contains(want),
                "the operator's line must carry {want}:\n{line}"
            );
        }
        // The play must not promise what PostgreSQL cannot do: a slot's position only ever moves
        // forward, so "put it back to the saved position" is advice nobody can follow, and the line
        // says why the only way on is the operator's one rebuild.
        assert!(
            line.contains("only ever moves a slot forward"),
            "the line tells the operator the slot cannot be rewound:\n{line}"
        );
        assert!(
            !line.contains("put it back"),
            "and does not send them to do the impossible:\n{line}"
        );

        // The three shapes that are NOT this stop, each for its own reason:
        // - equal: the ordinary restart, the acked position IS the slot's restored point;
        // - the slot behind the cursor: the stream repeats what was applied (dedup's business), and
        //   repeating is safe while skipping is not — which is why save-before-ack is what makes it so;
        // - no saved position: nothing can be ahead of a claim the caller never made, so only what the
        //   server reports decides (that is [`ResumeFrom::FirstStream`]'s question).
        assert_eq!(admission(Some(&ahead), Some(at)), ResumeVerdict::Usable);
        assert_eq!(admission(Some(&ahead), Some(at + 1)), ResumeVerdict::Usable);
        assert_eq!(admission(Some(&ahead), None), ResumeVerdict::Usable);
        // A slot that reports NO flush position is NOT "nothing to compare". Measured on the floor
        // this crate accepts (pg17.12): `pg_create_logical_replication_slot` answers `0/30D1840` and
        // `pg_replication_slots` prints that same `confirmed_flush_lsn` the moment the statement
        // returns — so a logical slot of this floor always has one, and `None` is a row the gate
        // cannot read (a physical slot of the name, a server answering the column differently).
        // `Usable` there would be a resume on a position nobody compared, which is the silence the
        // comparison above exists to refuse. The live twin of this line is
        // `tests/pgsrc_stream.rs`'s
        // `pgsrc_stream_a_slot_dropped_and_recreated_stops_and_names_both_positions`: a slot created
        // seconds ago answers its own consistent point, and a resume from a saved cursor behind it
        // stops with BOTH positions in the line.
        let no_flush = admission(Some(&row(None)), Some(9));
        assert_eq!(no_flush, ResumeVerdict::NoFlushPosition { saved: 9 });
        assert!(no_flush.is_stop());
        assert!(!no_flush.is_lost());
        let line = no_flush.message("lv_orders_eu_1");
        for want in [
            "lv_orders_eu_1",
            "confirmed_flush_lsn",
            "0/9",      // the saved cursor it could not check
            "PHYSICAL", // the row this usually is
            "lazyview stops here",
            "LAZYVIEW_START_MODE=rebuild",
            "lazyview never does that by itself",
        ] {
            assert!(
                line.contains(want),
                "the operator's line must carry {want}:\n{line}"
            );
        }
        assert!(
            !line.contains("mark_unusable"),
            "a stop never unusables:\n{line}"
        );
        // With no saved position the same row is not a stop: nothing was claimed, so the server's own
        // restored point decides — which is exactly what [`ResumeFrom::FirstStream`] asks it to do.
        assert_eq!(admission(Some(&row(None)), None), ResumeVerdict::Usable);
        // `Some(0)` is NOT "nothing saved": `0/0` is no PostgreSQL stream's position, so a meta store
        // whose row was wiped while the slot kept its place stops here instead of streaming from the
        // slot and reporting empty views as fresh.
        assert_eq!(
            admission(Some(&ahead), Some(0)),
            ResumeVerdict::Recreated {
                flushed_at: at,
                saved: 0
            }
        );
        // What the server itself reports outranks the comparison: a row that is both lost and ahead of
        // the cursor has lost the WAL, which is the thing with a cause to fix and a position to name.
        let lost = SlotState {
            wal_status: Some("lost".into()),
            invalidation_reason: Some("wal_removed".into()),
            ..row(Some(at))
        };
        assert_eq!(
            admission(Some(&lost), Some(saved)),
            ResumeVerdict::Lost {
                reason: "wal_removed".into(),
                flushed_at: Some(at)
            }
        );
        // No row is the same stop whichever arm asked, including the one that may make a slot: the
        // gate has no opinion about creating, the caller's arm does (`connect` asks it before create
        // for a saved cursor and after create for a first stream).
        assert_eq!(admission(None, Some(saved)), ResumeVerdict::Gone);
        assert_eq!(admission(None, None), ResumeVerdict::Gone);

        // The structural half of lv-super's ruling of 2026-12-15: the stream asks ONE gate, at ONE
        // place. A second call site would be a second copy of the comparison, and two copies of this
        // one is how a resume starts agreeing with the operator's line again.
        let stream = include_str!("stream.rs");
        assert_eq!(
            stream.matches("slot::admission(").count(),
            1,
            "`connect` is the gate's only call site, so a server-identity check has one place to go"
        );
    }

    /// The same rule read off this module's own statements: the view is only ever selected from,
    /// and a slot is made and removed through the functions that can actually do it. A future edit
    /// that "simplified" a lifecycle step into `UPDATE`/`DELETE pg_replication_slots` fails here
    /// first — that statement cannot work on any major, and the fold names it explicitly.
    #[test]
    fn the_slot_statements_write_nothing_through_the_view() {
        for sql in [CREATE_SQL, CURRENT_SQL, DROP_SQL] {
            let up = sql.to_uppercase();
            assert!(
                !up.starts_with("UPDATE") && !up.starts_with("DELETE"),
                "{sql}"
            );
            assert!(
                !(up.contains("UPDATE PG_REPLICATION_SLOTS")
                    || up.contains("DELETE FROM PG_REPLICATION_SLOTS")),
                "{sql} writes through the view"
            );
        }
        assert!(CREATE_SQL.contains("pg_create_logical_replication_slot"));
        // Failover-ready at creation (17+, the floor) and not temporary: the two options this row
        // is about, in the one statement that creates a slot on an ordinary session.
        assert!(
            CREATE_SQL.contains("$1, 'pgoutput'")
                && CREATE_SQL.contains("temporary => false")
                && CREATE_SQL.contains("failover => true"),
            "{CREATE_SQL}"
        );
        // The trap this pins: on the floor's majors `failover` is the 5th positional (after
        // `two_phase`), so a positional `…, false, true)` sets `two_phase` and silently drops the
        // HA flag — exactly the CI red this row exists to keep from returning. `failover` is bound
        // by name and `two_phase` is left at its default (never passed as `=> true`).
        let lower = CREATE_SQL.to_lowercase();
        assert!(
            !lower.contains("false, true)")
                && !lower.contains("two_phase => true")
                && !lower.contains("twophase => true"),
            "{CREATE_SQL}: bind failover by name and leave two_phase at its default"
        );
        assert!(CURRENT_SQL.starts_with("SELECT"));
        assert!(
            CURRENT_SQL.contains("slot_name::text = $1"),
            "{CURRENT_SQL}"
        );
        // The read must be able to answer "is this row even ours": the kind columns and the
        // session's own database sit beside the positions in the ONE statement (a second round
        // trip per read buys nothing the server cannot answer in the first), and the view is
        // `pg_catalog`-qualified like every other catalog read of this family — a shadow schema
        // must not get to answer what a slot is.
        assert!(
            CURRENT_SQL.contains(" FROM pg_catalog.pg_replication_slots"),
            "{CURRENT_SQL}: an unqualified pg_replication_slots is answerable by a shadow schema"
        );
        assert!(
            CURRENT_SQL.contains("slot_type")
                && CURRENT_SQL.contains("plugin::text")
                && CURRENT_SQL.contains("database::text")
                && CURRENT_SQL.contains("current_database()::text"),
            "{CURRENT_SQL}: without the kind columns and current_database() a foreign row of \
             our name is read as ours"
        );
        // The lost-slot columns are part of THE read, not an option of it. A `CURRENT_SQL` that stops
        // asking for `invalidation_reason` still answers a row for a slot the server has marked dead,
        // so nothing above it can tell lost from merely stalled: the stream would resume toward WAL
        // that is already gone and fail somewhere less legible than a named position. The columns are
        // positional (`current` reads them by index), so this also pins the order they are read in.
        assert!(
            CURRENT_SQL.contains("invalidation_reason")
                && CURRENT_SQL.contains("wal_status")
                && CURRENT_SQL.contains("confirmed_flush_lsn::text")
                && CURRENT_SQL.contains("failover"),
            "{CURRENT_SQL}: the cause of a lost slot is part of the one statement that reads one"
        );
        assert!(
            DROP_SQL.contains("pg_drop_replication_slot($1)"),
            "{DROP_SQL}"
        );
        // The setting the slot's lag is compared against is read from `pg_catalog` too, like every
        // other catalog read of this family: S2e's live leg proved a schema with a `pg_settings`
        // view of its own can sit ahead of `pg_catalog` on a `search_path` lazyview never sets, and
        // a shadowed `max_slot_wal_keep_size` would be a warning tuned to a number the server never
        // set.
        assert!(
            KEEP_SIZE_SQL.starts_with("SELECT setting, unit FROM pg_catalog.pg_settings")
                && KEEP_SIZE_SQL.contains("WHERE name = 'max_slot_wal_keep_size'")
                && !KEEP_SIZE_SQL.contains(" FROM pg_settings"),
            "{KEEP_SIZE_SQL}: an unqualified pg_settings is answerable by a shadow schema"
        );
    }

    /// The user-mistake rule for a name collision, as the pure check the read runs: **one**
    /// ERROR at the read, no retry loop, nothing dropped by us. Every row shape that is not
    /// ours is refused with a message that names the slot, says what the server says it is,
    /// and says what lazyview needs; the row that is ours passes the check unchanged. The
    /// live leg `pgsrc_slot_refuses_foreign_slot_of_our_name` (`tests/pgsrc_slot.rs`) makes
    /// real servers produce each of these rows, red on main for each.
    #[test]
    fn a_foreign_slot_of_our_name_is_refused_at_the_read() {
        // Ours, exactly as this module's own `create` makes it: the check is silent.
        assert_eq!(
            slot_kind_refusal(
                "lv_s",
                "lvtest",
                Some("logical"),
                Some("pgoutput"),
                Some("lvtest")
            ),
            None
        );
        // What every refusal must carry: the name (whose slot), what it is (said per case
        // below), what lazyview needs (the three words), and the promise we touch nothing.
        let says = |e: &str| {
            assert!(e.contains("lv_s"), "the refusal must name the slot: {e}");
            assert!(
                e.contains("LOGICAL"),
                "…must say what lazyview needs (kind): {e}"
            );
            assert!(e.contains("pgoutput"), "…(plugin): {e}");
            assert!(e.contains("`lvtest`"), "…(its own database): {e}");
            assert!(
                e.contains("never changes or drops"),
                "…and that we touch nothing: {e}"
            );
        };
        // (1) A PHYSICAL replication slot wearing our name — the `failover`-NULL case the #689
        // comment names: below this check it was read as ours, its NULLs folded to a usable
        // state, and the failure surfaced later and less clearly.
        let e = slot_kind_refusal("lv_s", "lvtest", Some("physical"), None, None).unwrap();
        says(&e);
        assert!(e.contains("PHYSICAL"), "{e}");
        // (2) A LOGICAL slot of another plugin: the name is shared with whatever else decodes
        // on this server (test_decoding, wal2json, a colleague's pipeline).
        let e = slot_kind_refusal(
            "lv_s",
            "lvtest",
            Some("logical"),
            Some("test_decoding"),
            Some("lvtest"),
        )
        .unwrap();
        says(&e);
        assert!(e.contains("test_decoding"), "{e}");
        // (3) A logical pgoutput slot of ANOTHER database: `pg_replication_slots` is
        // cluster-wide, so the same name on two databases is two rows, and the other one is
        // not ours — it would resume us from another database's position.
        let e = slot_kind_refusal(
            "lv_s",
            "lvtest",
            Some("logical"),
            Some("pgoutput"),
            Some("lvother"),
        )
        .unwrap();
        says(&e);
        assert!(e.contains("lvother"), "{e}");
        // A cell the server did not answer matches nothing: a NULL cannot be proved to be
        // ours, and a check that skipped NULLs is how a foreign row gets back in.
        for (ty, pl, db) in [
            (None, Some("pgoutput"), Some("lvtest")),
            (Some("logical"), None, Some("lvtest")),
            (Some("logical"), Some("pgoutput"), None),
            (None, None, None),
        ] {
            let e = slot_kind_refusal("lv_s", "lvtest", ty, pl, db)
                .unwrap_or_else(|| panic!("({ty:?}, {pl:?}, {db:?}) is not provably ours"));
            says(&e);
        }
        // The server's own spellings are lowercase and the comparison does not fold: a
        // lookalike that is not the server's word is a mismatch, not a match.
        assert!(slot_kind_refusal(
            "lv_s",
            "lvtest",
            Some("Logical"),
            Some("pgoutput"),
            Some("lvtest")
        )
        .is_some());
        assert!(slot_kind_refusal(
            "lv_s",
            "lvtest",
            Some("logical"),
            Some("PGOUTPUT"),
            Some("lvtest")
        )
        .is_some());
        // And our own slot passes on any database's name: nothing here is lvtest-shaped.
        assert_eq!(
            slot_kind_refusal(
                "lv_s",
                "orders_eu",
                Some("logical"),
                Some("pgoutput"),
                Some("orders_eu")
            ),
            None
        );
    }

    /// `max_slot_wal_keep_size` reaches this reader in either of the two shapes a server answers a
    /// sized setting with, and the byte count it returns is what the slot's lag is compared against:
    /// a scale guessed wrong here is a warning that fires at the wrong size, telling the operator to
    /// grow a parameter that was never the problem.
    #[test]
    fn max_slot_wal_keep_size_is_read_in_whichever_shape_the_server_prints_it() {
        // `pg_settings`' own spelling: a bare number, the scale named in the column beside it.
        assert_eq!(keep_size_bytes("4096", Some("B")).unwrap(), Some(4096));
        assert_eq!(keep_size_bytes("64", Some("kB")).unwrap(), Some(64 << 10));
        assert_eq!(keep_size_bytes("128", Some("MB")).unwrap(), Some(128 << 20));
        assert_eq!(keep_size_bytes("1", Some("GB")).unwrap(), Some(1 << 30));
        assert_eq!(keep_size_bytes("1", Some("TB")).unwrap(), Some(1u64 << 40));
        // A block-scaled setting, which `pg_settings` spells `8kB`: one arm, and the reader stays
        // honest about a server that prints this GUC that way.
        assert_eq!(
            keep_size_bytes("1024", Some("8kB")).unwrap(),
            Some(1024 * 8192)
        );
        assert_eq!(keep_size_bytes("4096", None).unwrap(), Some(4096));
        // `SHOW`'s spelling — both in one text — and the suffix wins when the text and the column
        // both carry one (`128MB` with unit `MB` is 128 MB, not that squared).
        assert_eq!(
            keep_size_bytes("128MB", Some("MB")).unwrap(),
            Some(128 << 20)
        );
        assert_eq!(
            keep_size_bytes("64 kB", Some("kB")).unwrap(),
            Some(64 << 10)
        );
        assert_eq!(keep_size_bytes("1GB", None).unwrap(), Some(1 << 30));
        assert_eq!(keep_size_bytes(" 1 GB ", None).unwrap(), Some(1 << 30));
        // The answers that bound nothing, one of them the default: no bound, so no crossing, so no
        // line an operator cannot act on.
        assert_eq!(keep_size_bytes("-1", Some("kB")).unwrap(), None);
        assert_eq!(keep_size_bytes("", Some("kB")).unwrap(), None);
        assert_eq!(keep_size_bytes("   ", None).unwrap(), None);
        // A scale this reader does not know is refused, never guessed, and the refusal names the
        // text it could not read; so is a number that is not a number.
        for (setting, unit) in [("128", Some("XB")), ("128PB", None), ("x128", None)] {
            let e = keep_size_bytes(setting, unit).unwrap_err();
            assert!(
                e.to_string().contains(setting),
                "a refusal that does not name `{setting}` is no use to an operator: {e:#}"
            );
        }
        // A bound too large to be a byte count is an error too: a wrapped one is a bound of a few
        // bytes, and the warning would then fire on every flush of a healthy stream.
        keep_size_bytes(&u64::MAX.to_string(), Some("TB")).unwrap_err();
    }

    /// The other half of the lag warning: the flush pass measures the gap many times a second, and
    /// what an operator needs is the **events** in that series — one line when the slot goes past the
    /// bound, one when it comes back under, silence in between.
    /// [`crate::pgsrc::stream::PgReader::observe_slot`] prints exactly one line per `Some` this
    /// returns, so this is the count of log lines, tested as the pure function it is.
    #[test]
    fn the_keep_size_warning_fires_once_per_crossing_of_the_bound() {
        let mut k = KeepSize::new(Some(100));
        // Inside it, from the first measurement, nothing is said: `over` starts false, so a stream
        // that has always been inside the bound never opens its life with a warning.
        assert_eq!(k.note(0), None);
        assert_eq!(k.note(99), None);
        assert_eq!(
            k.note(100),
            None,
            "at the bound is still what the server keeps"
        );
        // Past it: one line.
        assert_eq!(k.note(101), Some(Crossing::Above));
        // And nothing more however many flushes stay past it, the same gap or a far worse one — this
        // is the difference between one warning and one per 10 ms.
        assert_eq!(k.note(101), None);
        assert_eq!(k.note(1 << 40), None);
        // Back inside: the line that closes the first, once.
        assert_eq!(k.note(50), Some(Crossing::Below));
        assert_eq!(k.note(50), None);
        // And it can go round again: a consumer on the edge earns a pair per oscillation, which is
        // the picture an operator wants of a stream that is barely keeping up.
        assert_eq!(k.note(500), Some(Crossing::Above));
        assert_eq!(k.note(1), Some(Crossing::Below));
        // A server that bounds nothing (`-1`, the default) crosses nothing at any gap.
        let mut unbounded = KeepSize::new(None);
        assert_eq!(unbounded.note(0), None);
        assert_eq!(unbounded.note(u64::MAX), None);
        assert_eq!(unbounded.note(0), None);
        // The bound the line names is the one that was read.
        assert_eq!(KeepSize::new(Some(1024)).bytes(), Some(1024));
        assert_eq!(KeepSize::new(None).bytes(), None);
    }

    /// The automatic missing-position policy stays family-safe at the pure config seam. PostgreSQL
    /// accepts only the clean-stop arm; its explicit, operator-run rebuild remains a separate path.
    #[test]
    fn postgres_automatic_rebuild_remains_refused() {
        use crate::config::{check_missing_binlog, MissingBinlog};
        use crate::dialect::Family;

        assert!(check_missing_binlog(Family::Postgres, MissingBinlog::Fail).is_ok());
        assert!(check_missing_binlog(Family::Mysql, MissingBinlog::Rebuild).is_ok());
        let error = check_missing_binlog(Family::Postgres, MissingBinlog::Rebuild)
            .expect_err("PostgreSQL has no automatic binlog rebuild");
        let line = format!("{error:#}");
        assert!(
            line.contains("LAZYVIEW_ON_MISSING_BINLOG=rebuild"),
            "{line}"
        );
        assert!(line.contains("slot"), "{line}");
        assert!(line.contains("LAZYVIEW_START_MODE=rebuild"), "{line}");
    }

    /// One LSN, one rendering. The engine persists and reloads a PostgreSQL cursor through the
    /// **copy-set** grammar (`Flavor::parse_cursor` and `Cursor::Display`,
    /// `src/source/postgres/cursor.rs`), while this module renders and parses the LSN text that
    /// comes off the **server** (`pg_replication_slots`, the create result). Two grammars over one
    /// number are one refactor away from a position the metadata table writes and cannot read
    /// back — so the two are pinned against each other here, on the host side where both are
    /// visible (the copy set may not reach this module): every [`cursor_text`] is exactly the
    /// `Cursor` display of the same value, every such text parses back to the same number on both
    /// sides, and the binlog coordinate both must refuse, they refuse alike.
    #[test]
    fn the_copy_set_and_the_slot_agree_on_one_lsn() {
        use crate::source::{Cursor, Flavor};
        for at in [
            0u64,
            1,
            9,
            15,
            0xFFFF_FFFF,
            0x1_0000_0000,
            0x1C29_8628,
            u64::MAX,
        ] {
            let text = cursor_text(at);
            assert_eq!(
                Cursor::from_parts(Flavor::Postgres, text.clone(), 0).to_string(),
                text,
                "the copy set displays the slot module's text unchanged (0x{at:x})"
            );
            assert_eq!(
                parse_cursor(&text).unwrap(),
                at,
                "this module parses it back to the number (0x{at:x})"
            );
            let cursor = Flavor::Postgres
                .parse_cursor(&text)
                .unwrap_or_else(|| panic!("the copy set parses `{text}` (0x{at:x})"));
            assert_eq!(cursor.to_string(), text, "and round-trips it byte-for-byte");
            assert_eq!(parse_cursor(&cursor.to_string()).unwrap(), at);
        }
        // The shared refusal: a binlog coordinate is another family's cursor, and neither grammar
        // may read it as an LSN (an LSN silently become `0` would resume from the start of the
        // WAL; a position from `0` would silently skip — both are exactly what the two refusals
        // exist to prevent).
        assert!(Flavor::Postgres.parse_cursor("binlog.000004:228").is_none());
        assert!(parse_cursor("binlog.000004:228").is_err());
    }

    /// A usable, persistent row of our slot, for the failover-copy tests below.
    fn copy_row(synced: bool, temporary: bool) -> SlotState {
        SlotState {
            name: "lv_orders_eu_1".into(),
            active: false,
            restart_lsn: Some(0x1C29_8000),
            confirmed_flush_lsn: Some(0x1C29_8628),
            failover: true,
            wal_status: Some("reserved".into()),
            invalidation_reason: None,
            synced,
            temporary,
        }
    }

    /// PostgreSQL 17 §47.2.3: "Temporary synced slots cannot be used for logical decoding". A
    /// temporary row is a stop with or without a saved cursor, and a lost one keeps its own stop.
    #[test]
    fn admission_a_temporary_synced_copy_is_not_persisted() {
        let at = 0x1C29_8628u64;
        let copy = copy_row(true, true);
        let stop = ResumeVerdict::NotPersisted { synced: true };
        assert_eq!(verdict_of(Some(&copy)), stop);
        assert_eq!(admission(Some(&copy), Some(at)), stop);
        assert_eq!(admission(Some(&copy), None), stop);
        assert!(stop.is_stop() && stop.is_lost());
        // Any temporary row, synced or not: it ends with the session that holds it.
        assert_eq!(
            admission(Some(&copy_row(false, true)), Some(at)),
            ResumeVerdict::NotPersisted { synced: false }
        );
        let lost = SlotState {
            wal_status: Some("lost".into()),
            invalidation_reason: Some("wal_removed".into()),
            ..copy
        };
        assert!(matches!(
            admission(Some(&lost), Some(at)),
            ResumeVerdict::Lost { .. }
        ));
    }

    /// The copy a promote leaves is persistent and keeps `synced = true`: that row is the slot a
    /// resume reads, so `synced` is recorded and never gated.
    #[test]
    fn admission_a_persistent_synced_copy_is_usable() {
        let at = 0x1C29_8628u64;
        assert_eq!(
            admission(Some(&copy_row(true, false)), Some(at)),
            ResumeVerdict::Usable
        );
        assert_eq!(
            admission(Some(&copy_row(false, false)), Some(at)),
            ResumeVerdict::Usable
        );
    }

    /// The stop's line names what the row is, the docs' sentence, the standby-side readiness query
    /// of PostgreSQL 17 §29.3 and the rebuild-once play lazyview never runs itself.
    #[test]
    fn not_persisted_names_the_standby_query() {
        let line = ResumeVerdict::NotPersisted { synced: true }.message("lv_orders_eu_1");
        for want in [
            "lv_orders_eu_1",
            "synced copy the standby never made persistent",
            "Temporary synced slots cannot be used for logical decoding",
            "(synced AND NOT temporary AND invalidation_reason IS NULL) AS failover_ready",
            "slot_name = 'lv_orders_eu_1'",
            "LAZYVIEW_START_MODE=rebuild",
            "lazyview never does that by itself",
        ] {
            assert!(line.contains(want), "{want} missing from: {line}");
        }
        let other = ResumeVerdict::NotPersisted { synced: false }.message("lv_s");
        assert!(
            other.contains("ends with the session that holds it"),
            "{other}"
        );
    }

    /// The one slot read carries the two failover-copy columns, at the positions
    /// [`Slot::current`] reads them from.
    #[test]
    fn current_sql_reads_synced_and_temporary() {
        let cols = CURRENT_SQL
            .split(" FROM ")
            .next()
            .expect("a SELECT list")
            .trim_start_matches("SELECT ")
            .split(',')
            .map(str::trim)
            .collect::<Vec<_>>();
        assert_eq!(cols.len(), 12, "{CURRENT_SQL}");
        assert_eq!(cols[10], "synced", "{CURRENT_SQL}");
        assert_eq!(cols[11], "temporary", "{CURRENT_SQL}");
    }
}
