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
//! `confirmed_flush_lsn`. Like the rest of [`crate::pgsrc`] it is host code and not part of the
//! copy set (D5): it reaches PostgreSQL through `tokio_postgres`, the same seam
//! `crate::pgsrc::catalog` loads the catalog through, so no embedder copies it.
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
//! [`pg_create_logical_replication_slot`]: https://www.postgresql.org/docs/19/functions-admin.html
//! [`ReplicationStream::create_slot`]: crate::pgsrc::transport::ReplicationStream::create_slot

use anyhow::{bail, Context, Result};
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
    /// The oldest WAL the slot still needs. `None` before the server has decided (a fresh slot).
    pub restart_lsn: Option<u64>,
    /// What the server believes is durable on our side: the last position a
    /// [`ReplicationStream::acknowledge`] carried ([crate::pgsrc::transport]).
    ///
    /// [`ReplicationStream::acknowledge`]: crate::pgsrc::transport::ReplicationStream::acknowledge
    pub confirmed_flush_lsn: Option<u64>,
    /// Whether the slot is synced to the standbys, so a promotion does not lose it (17+, the
    /// source's floor: `#RELEASE-17-LOGICAL` "Enable the failover of logical slots").
    pub failover: bool,
}

impl SlotState {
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
    /// the floor's own: `failover`, `invalidation_reason` and `inactive_since` are 17+
    /// (`#RELEASE-17-REPLICATION`), which every supported source has. Below the floor the server
    /// answers `column "failover" does not exist` — loud, and unreachable anyway: the source is
    /// refused at connect (`crate::pgsrc::transport::MIN_SOURCE_MAJOR`), and the ordinary-session
    /// half of that gate is S2e's preflight.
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
        let restart_lsn = read(1, "restart_lsn::text: pg_lsn cast, NULL for a fresh slot")?;
        let confirmed_flush_lsn = read(
            2,
            "confirmed_flush_lsn::text: pg_lsn cast, NULL for a fresh slot",
        )?;
        // `failover` is the one column of this view that answers NULL for a row that is otherwise
        // real: it belongs to logical slots, so a physical slot of the same name — or a slot that
        // predates the 17 upgrade — has none. `None` means the server did not say, which is exactly
        // the state [`SlotState::ensure_failover`] exists to fix: reading it as `false` makes the
        // operator see the (idempotent, never run by us) `ALTER REPLICATION SLOT … ENABLE FAILOVER`
        // rather than a run that panicked on a column this floor made nullable.
        let failover: Option<bool> = row
            .try_get(3)
            .context("pg_replication_slots.failover (bool, NULL where the server has no answer)")?;
        Ok(Some(SlotState {
            name: self.name.clone(),
            active,
            restart_lsn,
            confirmed_flush_lsn,
            failover: failover.unwrap_or(false),
        }))
    }

    /// Drops the slot, releasing the WAL it held: `pg_drop_replication_slot(<name>)`, the function,
    /// because the view cannot be deleted from ([`failover_fix`]). Returns `false` when the slot was
    /// already gone, so a teardown can call it without first asking and a half-finished run still
    /// cleans up.
    ///
    /// A slot a walsender still holds answers `replication slot "…" is active`: end the stream
    /// ([`crate::pgsrc::transport::ReplicationStream::close`]) before calling this.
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
const CURRENT_SQL: &str = "SELECT active, restart_lsn::text, confirmed_flush_lsn::text, failover \
                           FROM pg_replication_slots WHERE slot_name::text = $1";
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
        assert!(
            DROP_SQL.contains("pg_drop_replication_slot($1)"),
            "{DROP_SQL}"
        );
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
}
