//! PostgreSQL as a SOURCE, the slot leg (issue #57, PR S2c): the lifecycle of the replication slot
//! itself, live.
//!
//! Why these tests and not only the lib tests: `src/pgsrc/slot.rs` decides five things that only a
//! server can answer for — that the name `slot_name` builds is stored verbatim (so the walsender
//! command and the SQL function mean one slot, not two), that a slot made through
//! `pg_create_logical_replication_slot` really is `failover = true` in `pg_replication_slots` (the
//! owner's HA fold: a slot that is not failover-ready is lost on a promotion, and the flag is the
//! only evidence there is), that `restart_lsn`/`confirmed_flush_lsn` come back through our LSN
//! parser as the numbers they are, that dropping one actually removes it, and that a row of
//! `pg_replication_slots` matching our name but not our **kind** (physical, another plugin,
//! another database) is refused at the read rather than read as ours. A lib test can pin
//! the statements; only the server pins the effect. The failover half is what the CI grid runs on
//! each major the source floor keeps (pg17, pg18, pg19): the option exists from 17, so there is no
//! older-major leg to run and no branch to cover.
//!
//! Gated like every other PostgreSQL-source leg: the server comes from `LAZYVIEW_TEST_PG_DSNS`
//! (first entry) and `LAZYVIEW_TEST_REQUIRE_PG=1` (which the CI `integration-pgsrc` job always
//! sets) turns a missing server into a failure instead of a printed SKIP. Slots are named per run
//! (`lvsrc_slot*_…_<rand>`) because the server is shared with the smoke and the transport legs, and
//! everything is dropped before the asserts, so a failure leaves no slot behind retaining WAL.
//!
//! The third leg is the lost-slot engine proof of the pg-parity inventory's row 11, and it is the
//! reason EVERY test of this binary takes its turn on the server (the `SERVER` lock) rather than
//! running side by side: it bounds WAL retention on the SERVER (`max_slot_wal_keep_size` is no
//! session setting — see its comment), which is the one thing here that can invalidate a slot
//! another test of this binary is holding — the four kind-check legs at the bottom of this file
//! included, since each of them holds slots of its own across the same cluster.

mod common;

use std::sync::LazyLock;
use std::time::Duration;

use anyhow::{anyhow, bail, Context, Result};
use common::{pg, wait_until};
use lazyview::metrics::Metrics;
use lazyview::pgsrc::slot::{
    cursor_text, failover_fix, parse_cursor, ResumeVerdict, Slot, SlotState,
};
use lazyview::pgsrc::transport::{Options, ReplicationStream};
use tokio_postgres::Client;

/// The bound on the two server-side round trips of the walsender leg: slack, not work — the
/// statements are one query each once the server answers.
const SERVER_DEADLINE: Duration = Duration::from_secs(30);
/// The bound on the lost-slot leg's waits, which include a checkpoint: the work PostgreSQL does
/// there is real (it flushes and recycles WAL), and the bound only has to be far above it.
const LOST_SLOT_DEADLINE: Duration = Duration::from_secs(120);
/// Rows per round of the lost-slot leg's WAL drive — enough to be worth a round trip. The number
/// that decides when to STOP is [`WalDrive::drive_past`]'s segment arithmetic, not this guess.
const WAL_BURST: i64 = 100_000;
/// How far past the slot's `restart_lsn` the leg insists the server's WAL has moved before it asks
/// for the checkpoint, in WAL segments. One crossing is the math PostgreSQL invalidates on: with
/// `max_slot_wal_keep_size = 0` the checkpoint's cutoff IS the current segment, so a slot whose
/// `restart_lsn` sits in an OLDER one is invalidated by that very `CHECKPOINT`. The second segment is
/// not slack for a slow server (the leg's waits cover that) — it is slack against the one thing a
/// fixed row count cannot know: where inside its segment the slot's `restart_lsn` happened to land.
/// "Write 100 000 rows and hope it crossed a boundary" is a coin flip, and a coin flip is the
/// non-determinism this leg exists to keep out.
const WAL_SEGMENTS_PAST_SLOT: u64 = 2;
/// How many rounds [`WalDrive::drive_past`] may write: enough that a server which cannot move WAL is a
/// failure that reports its numbers, never a hang.
const WAL_DRIVE_ROUNDS: u32 = 20;
/// The three tests share one server, and one of them bounds its WAL retention: an invalidated slot
/// is a slot whose `restart_lsn` fell behind what the server keeps, and the WAL one test writes and
/// the checkpoint it forces decide that for EVERY slot on the box — including a slot another test of
/// this binary made a moment ago. libtest runs them side by side, so they take turns instead (the
/// process-local lock `tests/xa.rs` and `tests/pgsrc_metrics.rs` use for state that is not one
/// test's to measure at once).
static SERVER: LazyLock<tokio::sync::Mutex<()>> = LazyLock::new(|| tokio::sync::Mutex::new(()));

/// The slot of one run: a name this module accepts, unique because the server is shared with the
/// smoke and the transport legs that run beside this suite.
fn slot_of(prefix: &str) -> String {
    let name = format!("lvsrc_{prefix}_{}", rand::random::<u32>());
    assert!(name.len() <= 63, "{name}");
    assert!(
        name.bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_'),
        "{name}"
    );
    name
}

/// The row's lifecycle, on an ordinary (non-walsender) session: absent, created failover-ready,
/// reported with its positions, and gone after `drop` — with `drop` idempotent, because that is
/// what makes a half-finished run cleanable.
#[tokio::test]
async fn pgsrc_slot_lifecycle_create_current_drop() {
    const TEST: &str = "pgsrc_slot_lifecycle_create_current_drop";
    let Some(servers) = pg::servers_or_skip(TEST) else {
        return;
    };
    let _turn = SERVER.lock().await;
    let dsn = servers[0].base_dsn.clone();
    let admin = pg::connect(&dsn)
        .await
        .expect("admin connection to the PostgreSQL source");

    // The name comes from the instance id, as the engine will get it from `Config::instance_id`.
    // Uppercase and a dash are deliberate: they are what the sanitizer exists for, and the name the
    // server stores has to be exactly the one our module produced — the SQL function takes the name
    // as text and folds nothing, while `CREATE_REPLICATION_SLOT` on the walsender takes an
    // identifier and folds it to lowercase, so verbatim storage of an already-lowercase name is the
    // only spelling under which both paths mean the same slot.
    let instance = format!("Lvsrc-Instance-{}", rand::random::<u32>());
    let slot = Slot::for_instance(admin, &instance);
    let name = slot.name().to_string();
    assert!(
        name.starts_with("lv_lvsrc_instance_"),
        "{name} from `{instance}`"
    );
    assert_eq!(
        name,
        name.to_lowercase(),
        "the name the server will be sent, verbatim"
    );

    let absent = slot
        .current()
        .await
        .expect("pg_replication_slots is readable");
    let created = slot.create().await;
    let state = slot
        .current()
        .await
        .expect("pg_replication_slots is readable");
    let twice = slot.create().await;
    // Teardown through the tested call itself: `drop` is the row's third lifecycle step, and an
    // idempotent one, so the cleanup and the assertion are the same statement.
    let dropped = slot.drop().await;
    let dropped_again = slot.drop().await;
    let after = slot
        .current()
        .await
        .expect("pg_replication_slots is readable");

    // --- asserts, after the server has been cleaned up ---
    assert!(
        absent.is_none(),
        "a name this run made is not on the server before `create`"
    );
    let consistent = created.expect("pg_create_logical_replication_slot on an ordinary session");
    assert!(
        consistent > 0,
        "the slot reports the position it starts from"
    );
    let state = state.expect("the server names the slot it just made");
    assert_eq!(state.name, name);
    assert!(
        !state.active,
        "nothing streams it: no walsender holds it open"
    );
    assert!(
        state.failover,
        "the slot lazyview creates is failover-ready from the moment it exists (17+, the floor)"
    );
    for (what, at) in [
        ("restart_lsn", state.restart_lsn),
        ("confirmed_flush_lsn", state.confirmed_flush_lsn),
    ] {
        if let Some(at) = at {
            assert!(at > 0 && at <= consistent, "{what} = {at} vs {consistent}");
        }
    }
    let e = twice.expect_err("the same name twice is an error, not a second slot");
    // The whole chain, not `e.to_string()`: `Slot::create` wraps the server's answer with
    // `.with_context`, and anyhow prints only that outermost text, so the needle — the server's
    // `replication slot "…" already exists` — is reachable only through the alternate Display.
    let words = format!("{e:#}");
    assert!(
        words.contains("already exists"),
        "the server's own words: {words}"
    );
    assert!(dropped.expect("`drop` removes the slot"));
    assert!(
        !dropped_again.expect("`drop` of a slot that is gone is not an error"),
        "a teardown can be called again on a run that got partway"
    );
    assert!(
        after.is_none(),
        "the slot is gone from pg_replication_slots"
    );
}

/// The failover half of the fold, on the session that actually streams: the walsender command
/// lazyview sends makes a `failover = true` slot, the same slot our ordinary-session read finds by
/// the same name, and the statement printed for an operator's slot that lacks it is
/// `ALTER_REPLICATION_SLOT <slot> (FAILOVER true)` on a replication connection — never a write to
/// `pg_replication_slots`, which is a view.
#[tokio::test]
async fn pgsrc_slot_is_created_failover_ready() {
    const TEST: &str = "pgsrc_slot_is_created_failover_ready";
    let Some(servers) = pg::servers_or_skip(TEST) else {
        return;
    };
    // The slot this test streams is on the same server the lost-slot leg bounds, so the three tests
    // of this file take turns (see [`SERVER`]).
    let _turn = SERVER.lock().await;
    let dsn = servers[0].base_dsn.clone();
    let admin = pg::connect(&dsn)
        .await
        .expect("admin connection to the PostgreSQL source");

    let name = slot_of("slotw");
    // A publication is only needed by `START_REPLICATION`; this leg stops after the slot exists,
    // so the name is a placeholder and no table is created.
    let publication = format!("lvsrc_slotw_pub_{}", rand::random::<u32>());
    let opts = Options {
        connect_timeout: SERVER_DEADLINE,
        status_interval: Duration::from_millis(200),
    };
    let opened = ReplicationStream::open(&dsn, &name, &publication, &opts).await;
    let mut stream = match opened {
        Ok(s) => s,
        Err(e) => panic!("a walsender session for `{name}`: {e}"),
    };
    let created = stream.create_slot().await;
    // What this module's own read says about the slot the walsender made, and what the server says
    // directly: the same slot under the same name, seen from the two sessions that can reach it.
    let handle = Slot::named(admin, &name).expect("the name this module sent is usable");
    let seen = handle
        .current()
        .await
        .expect("pg_replication_slots is readable");
    let row = tokio::time::timeout(
        SERVER_DEADLINE,
        handle.client().query_opt(
            "select plugin, slot_type, active, failover from pg_replication_slots \
             where slot_name::text = $1",
            &[&name],
        ),
    )
    .await
    .expect("pg_replication_slots answers within the bound")
    .with_context(|| format!("reading pg_replication_slots for `{name}`"))
    .expect("the read works");
    // Teardown first: nothing of this test is left on a shared server when the asserts run.
    let closed = stream.close().await;
    let dropped = handle.drop().await;
    let gone = handle
        .current()
        .await
        .expect("pg_replication_slots is readable");

    // --- asserts, after the server has been cleaned up ---
    let consistent = created.expect(
        "CREATE_REPLICATION_SLOT … LOGICAL pgoutput (SNAPSHOT 'nothing', FAILOVER true) \
         on the walsender session",
    );
    assert!(consistent > 0, "the answer carries the consistent point");
    let seen = seen.expect("our read finds the slot the walsender made, by the same name");
    assert_eq!(seen.name, name);
    assert!(
        !seen.active,
        "created and not started: no walsender holds it"
    );
    assert!(seen.failover, "our reader sees the flag the server set");
    assert_eq!(
        seen.ensure_failover(),
        None,
        "a failover-ready slot needs no operator fix"
    );
    let row = row.expect("the slot the walsender just made is in pg_replication_slots");
    let plugin: String = row.get(0);
    let slot_type: String = row.get(1);
    let active: bool = row.get(2);
    let failover: bool = row.get(3);
    assert_eq!(plugin, "pgoutput", "the plugin lazyview decodes");
    assert_eq!(slot_type, "logical", "a logical slot, not a physical one");
    assert!(!active, "the server agrees: nobody is streaming it");
    assert!(
        failover,
        "the slot lazyview creates is failover-synced: a promotion does not lose the position \
         it resumed from (#RELEASE-17-LOGICAL, and 17 is the source's floor)"
    );
    closed.expect("the unstarted walsender session closes");
    assert!(
        dropped.expect("the slot this test made is dropped"),
        "`drop` reports it was there to drop"
    );
    assert!(gone.is_none(), "and it is gone from pg_replication_slots");
    // The fix lazyview prints for an operator's slot that lacks the flag is the replication
    // protocol's own command — the SQL session cannot run it, and the view cannot be written.
    let fix = failover_fix(&name);
    assert!(
        fix.contains(&format!("ALTER_REPLICATION_SLOT {name} (FAILOVER true)")),
        "{fix}"
    );
    assert!(fix.contains("on a replication connection"), "{fix}");
    assert!(
        !fix.contains("UPDATE pg_replication_slots"),
        "the view cannot be written: {fix}"
    );
    // And the position the slot was made at survives the text a `Cursor` holds for it, which is
    // what a restart resumes from.
    assert_eq!(parse_cursor(&cursor_text(consistent)).unwrap(), consistent);
}

/// What the server's row says about a slot, read straight from `pg_catalog` — the witness beside
/// [`Slot::current`], so the verdict below is judged against what the server printed and not only
/// against what our own read of it believes. The two loss columns are the only two there are on the
/// grid's majors: `wal_status` (whose `lost` is the view's own word for "no longer usable") and
/// `invalidation_reason` (the cause). There is no boolean column for the loss on 17, 18 or 19 — the
/// pg17 leg found that out by being refused with `column "invalidated" does not exist`, which is an
/// ERROR, not a NULL, and is why this witness names the columns the view actually has. The two
/// positions are read as the server prints them (`pg_lsn` needs a driver feature to be typed, the
/// same reason `tests/pgsrc_metrics.rs` keeps them in text).
#[derive(Debug)]
struct ServerRow {
    wal_status: Option<String>,
    reason: Option<String>,
    restart_lsn: Option<String>,
    confirmed_flush_lsn: Option<String>,
}

impl ServerRow {
    /// Whether the server's own columns say this slot is finished. Written against the RAW columns
    /// rather than by asking [`SlotState::is_lost`], because this row exists to be the independent
    /// witness the verdict is judged against: a witness that borrowed our predicate would agree by
    /// construction and prove nothing.
    fn says_lost(&self) -> bool {
        self.wal_status.as_deref() == Some("lost")
            || self.reason.as_deref().is_some_and(|r| !r.is_empty())
    }
}

async fn server_row(admin: &Client, name: &str) -> Result<Option<ServerRow>> {
    let row = admin
        .query_opt(
            "SELECT wal_status, invalidation_reason, restart_lsn::text, confirmed_flush_lsn::text \
             FROM pg_catalog.pg_replication_slots WHERE slot_name::text = $1",
            &[&name.to_string()],
        )
        .await
        .with_context(|| format!("reading pg_replication_slots for `{name}`"))?;
    let Some(row) = row else { return Ok(None) };
    Ok(Some(ServerRow {
        wal_status: row
            .try_get(0)
            .context("pg_replication_slots.wal_status (text, NULL while no WAL is reserved)")?,
        reason: row
            .try_get(1)
            .context("pg_replication_slots.invalidation_reason (nullable text)")?,
        restart_lsn: row
            .try_get(2)
            .context("pg_replication_slots.restart_lsn (nullable pg_lsn, read as text)")?,
        confirmed_flush_lsn: row
            .try_get(3)
            .context("pg_replication_slots.confirmed_flush_lsn (nullable pg_lsn, read as text)")?,
    }))
}

/// What this session's server prints for `max_slot_wal_keep_size`, in its own spelling (`-1` is the
/// grid's default: nothing bounds a slot). `pg_catalog`-qualified for the reason S2e's live leg
/// found — an unqualified `pg_settings` is answerable by a shadow schema on the `search_path`.
async fn keep_size_of(client: &Client) -> Result<Option<String>> {
    let row = client
        .query_opt(
            "SELECT setting FROM pg_catalog.pg_settings WHERE name = 'max_slot_wal_keep_size'",
            &[],
        )
        .await
        .context("reading max_slot_wal_keep_size from pg_catalog.pg_settings")?;
    let Some(row) = row else { return Ok(None) };
    row.try_get(0)
        .context("pg_settings.setting (nullable text) for max_slot_wal_keep_size")
}

/// Writes the WAL this leg needs, on a table it created and no publication covers — the leg is
/// about how far the server's WAL has moved, not about what the slot decodes.
///
/// The id range is the leg's own state, and that is the whole reason this is a type and not a
/// function. Every round of a WAL drive writes more rows into a table whose `id` is the PRIMARY KEY,
/// so a `generate_series(1, n)` fixed per call is a duplicate-key error on the SECOND round
/// (`Key (id)=(1) already exists`) — the pg17 leg hit exactly that once the drive became a loop
/// instead of one burst. Counting the ids here makes "rounds do not collide" a property of the type
/// rather than a rule each caller has to remember.
///
/// The casts are load-bearing too. Left untyped, the server resolves `generate_series(1, $1)` to its
/// **int4** overload and reports `$1` as `int4`, which tokio-postgres then refuses to fill from an
/// `i64` (`cannot convert between the Rust type i64 and the Postgres type int4`) — the pg17 leg found
/// that out as well. Naming the parameters' type picks the `int8` overload and matches the `bigint`
/// the `id` column is, so the count the leg asks for is the count the server is told to generate.
struct WalDrive<'a> {
    admin: &'a Client,
    tbl: &'a str,
    /// The id the next round starts at: one past the highest id this leg has written.
    next_id: i64,
}

impl WalDrive<'_> {
    fn new<'a>(admin: &'a Client, tbl: &'a str) -> WalDrive<'a> {
        WalDrive {
            admin,
            tbl,
            next_id: 1,
        }
    }

    /// Appends `rows` filler rows and returns the highest id written.
    async fn write(&mut self, rows: i64) -> Result<i64> {
        if rows <= 0 {
            bail!("writing {rows} rows moves no WAL: the leg asks for a burst, not for nothing");
        }
        let first = self.next_id;
        let last = first.checked_add(rows - 1).with_context(|| {
            format!("{} rows from id {first} would overflow the id column", rows)
        })?;
        let written = self
            .admin
            .execute(
                &format!(
                    "INSERT INTO {} (id, v) \
                     SELECT g, repeat('x', 100) FROM generate_series($1::bigint, $2::bigint) AS g",
                    self.tbl
                ),
                &[&first, &last],
            )
            .await
            .with_context(|| {
                format!(
                    "writing ids {first}..={last} into `{}` to move the server's WAL forward",
                    self.tbl
                )
            })?;
        if written != rows as u64 {
            bail!(
                "`{}`: asked for {rows} rows (ids {first}..={last}), the server answered {written}",
                self.tbl
            );
        }
        self.next_id = last + 1;
        Ok(last)
    }

    /// Writes until the server's flush position is [`WAL_SEGMENTS_PAST_SLOT`] segments beyond `from`
    /// (the slot's `restart_lsn`), and returns how far it actually got.
    ///
    /// The loop's condition is the server's own two numbers — `pg_current_wal_flush_lsn()` and the
    /// position it read off the slot's row — through this module's LSN grammar, never a row count it
    /// hoped would be enough and never the clock. `flush` and not `insert` is the conservative
    /// choice: flush is never ahead of insert, so two segments of flush are at least two segments of
    /// whatever the checkpoint measures.
    async fn drive_past(&mut self, from: u64) -> Result<u64> {
        let target = wal_segment_bytes(self.admin)
            .await?
            .saturating_mul(WAL_SEGMENTS_PAST_SLOT);
        let mut rounds = 0u32;
        loop {
            rounds += 1;
            self.write(WAL_BURST).await?;
            let printed = self
                .admin
                .query_one("SELECT pg_catalog.pg_current_wal_flush_lsn()::text", &[])
                .await
                .context("reading the server's current WAL flush position")?
                .get::<_, String>(0);
            let now = parse_cursor(&printed)?;
            // The one direction that cannot mean "write some more": the server's flush point BEHIND
            // the WAL the slot holds. Bailing with both spellings beats grinding to the round cap on
            // a leg whose premise is already gone.
            let Some(gap) = now.checked_sub(from) else {
                bail!(
                    "the server's WAL ({printed}) is behind the WAL the slot holds ({}): nothing to \
                     drive past, and the checkpoint that follows would have nothing to recycle either",
                    cursor_text(from),
                );
            };
            if gap >= target {
                return Ok(gap);
            }
            if rounds >= WAL_DRIVE_ROUNDS {
                bail!(
                    "the server's WAL moved only {gap} bytes past the slot's held position ({}) in \
                     {rounds} rounds of {} rows, and {target} were needed: the CHECKPOINT that \
                     follows would have had nothing to recycle",
                    cursor_text(from),
                    WAL_BURST,
                );
            }
        }
    }
}

/// The server's WAL segment size in bytes, from `pg_catalog`: the invalidation decision is made per
/// segment, so the leg measures its WAL drive in segments rather than in a hard-coded 16 MiB an image
/// could disagree with. `wal_segment_size`'s `pg_settings` row carries the byte count with a NULL
/// unit, which is why this parses the text directly instead of asking for a unit it does not have.
async fn wal_segment_bytes(admin: &Client) -> Result<u64> {
    let setting = admin
        .query_one(
            "SELECT setting FROM pg_catalog.pg_settings WHERE name = 'wal_segment_size'",
            &[],
        )
        .await
        .context("reading wal_segment_size from pg_catalog.pg_settings")?
        .get::<_, String>(0);
    setting
        .parse::<u64>()
        .with_context(|| format!("parsing wal_segment_size = {setting:?} as a byte count"))
}

/// Puts the bound on the server, takes it off again, and waits for each to land — see
/// [`invalidate_by_wal_removal`] for why this setting can live nowhere else.
///
/// The wait is on a FRESH session, one that inherited nothing from before: a reload is asynchronous
/// by design, and the checkpoint this leg issues next is the thing that reads the bound. Waiting on
/// the session that set it would let the checkpoint run while the postmaster still held the old
/// value, which is a slot that survives and a leg that times out for the wrong reason.
async fn set_keep_size(admin: &Client, base: &str, value: &str) -> Result<()> {
    if value == "-1" {
        admin
            .batch_execute("ALTER SYSTEM RESET max_slot_wal_keep_size")
            .await
            .context("taking the leg's bound off the server again (ALTER SYSTEM RESET)")?;
    } else {
        admin
            .batch_execute(&format!(
                "ALTER SYSTEM SET max_slot_wal_keep_size = {value}"
            ))
            .await
            .context(
                "putting the leg's bound on the server (ALTER SYSTEM, which only a superuser may \
                 write: the grid's `lv` is one)",
            )?;
    }
    admin
        .batch_execute("SELECT pg_catalog.pg_reload_conf()")
        .await
        .context("the server re-reads its configuration file")?;
    // `value` is a `&str`: the repeated closure copies it instead of moving it, so every attempt
    // makes the same comparison.
    wait_until(
        &format!("a session that never saw the old configuration to answer with {value}"),
        LOST_SLOT_DEADLINE,
        || {
            let base = base.to_string();
            // A FRESH connection per attempt, and not only because `Client` is not `Clone`: the
            // session that set the value inherited it from before the reload and is the last one
            // that would notice it changing.
            async move {
                let fresh = pg::connect(&base).await.context("a fresh session")?;
                Ok(keep_size_of(&fresh).await?.as_deref() == Some(value))
            }
        },
    )
    .await
}

/// What the lost-slot leg observed: the server's row, and this module's verdict on it.
#[derive(Debug)]
struct Loss {
    row: Option<ServerRow>,
    verdict: ResumeVerdict,
    /// This module's OWN read of the same row (`Slot::current`), kept beside the server's columns so
    /// a positional slip in the statement is caught here instead of in a verdict that agrees with
    /// the row it was read from.
    ours: Option<SlotState>,
    /// The resume position this leg gave the slot, as the number [`parse_cursor`] reads it. The
    /// test compares it against what the server prints AFTER the loss: the line must name exactly
    /// the position the slot had, not a position the leg guessed at after the fact.
    advanced: u64,
}

/// How long the guard waits for its thread to confirm the server is unbounded again, and how long it
/// waits for that thread's session at arming. The thread's work is two statements on a session it
/// already holds, so this is slack against a server that has stopped answering — no part of the leg
/// waits on it in the normal path.
const BOUND_REMOVAL_WAIT: Duration = Duration::from_secs(30);

/// The removal this leg owes the server, armed before the bound goes on.
///
/// `max_slot_wal_keep_size` is nobody's private setting: it is a line in the server's own
/// `postgresql.auto.conf` and a postmaster-wide cap on how much WAL ANY slot may hold, so a run that
/// died between putting it on and taking it off hands every later slot on the box to the invalidation
/// path — a red belonging to whoever runs next, pointing at nothing. The leg takes the bound off on
/// its normal path itself (and asserts the server reads its default back afterwards); this is the
/// path a panic takes, where nothing else in the test runs.
///
/// `Drop` cannot await, and the runtime a `#[tokio::test]` runs on is a current-thread one being torn
/// down around the panic, so the guard does its work on a thread of its own with a runtime of its own.
/// That thread opens its session at arming, and [`Bound::armed`] refuses to report ready without one:
/// the leg bounds a server only where it has proven it can get back to it. What no in-process guard
/// can cover is the process itself dying (SIGKILL, OOM): the acceptance script
/// `tmp/lv-worker-pgt-11-pgsrc-leg.sh` resets the setting after every run and fails the run if the
/// server is still bounded, which is the same promise from outside.
struct Bound {
    /// Dropping this IS the order: the thread's `recv` ends and it takes the bound off.
    order: Option<std::sync::mpsc::Sender<()>>,
    /// The thread's ack. `Some(text)` is the reason it could not unbound the server.
    done: std::sync::mpsc::Receiver<Option<String>>,
}

impl Bound {
    /// Starts the guard and waits for its session to be open, so a caller that gets `Ok` knows a
    /// removal is reachable and may put the bound on.
    fn armed(base: &str) -> Result<Self> {
        let dsn = base.to_string();
        let (ready_tx, ready_rx) = std::sync::mpsc::channel::<Option<String>>();
        let (order_tx, order_rx) = std::sync::mpsc::channel::<()>();
        let (done_tx, done) = std::sync::mpsc::channel::<Option<String>>();
        std::thread::Builder::new()
            .name("pgsrc-slot-lost-bound".to_string())
            .spawn(move || {
                // The thread's failure must reach `Drop` as a message, not as a panic on a thread
                // nobody joins: a guard that died quietly is the hole this one exists to close.
                let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    let rt = tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                        .map_err(|e| format!("no runtime for the guard's session: {e}"))?;
                    rt.block_on(async {
                        let client = pg::connect(&dsn)
                            .await
                            .map_err(|e| format!("the guard's session: {e:#}"))?;
                        let _ = ready_tx.send(None);
                        let _ = order_rx.recv();
                        client
                            .batch_execute("ALTER SYSTEM RESET max_slot_wal_keep_size")
                            .await
                            .map_err(|e| {
                                format!("ALTER SYSTEM RESET max_slot_wal_keep_size: {e}")
                            })?;
                        client
                            .batch_execute("SELECT pg_catalog.pg_reload_conf()")
                            .await
                            .map_err(|e| {
                                format!("pg_catalog.pg_reload_conf() after the reset: {e}")
                            })
                    })
                }));
                let _ = done_tx.send(match outcome {
                    Ok(Ok(())) => None,
                    Ok(Err(e)) => Some(e),
                    Err(_) => Some("the guard's own thread panicked".to_string()),
                });
            })
            .context("starting the thread that owes the server its bound back")?;
        match ready_rx
            .recv_timeout(BOUND_REMOVAL_WAIT)
            .context("the guard's session never reported in")?
        {
            Some(e) => {
                bail!("the guard could not reach the server, so this leg will not bound it: {e}")
            }
            None => Ok(Bound {
                order: Some(order_tx),
                done,
            }),
        }
    }
}

impl Drop for Bound {
    fn drop(&mut self) {
        drop(self.order.take());
        match self.done.recv_timeout(BOUND_REMOVAL_WAIT) {
            // The ordinary path: the leg had already taken the bound off itself, and this is the same
            // idempotent statement once more.
            Ok(None) => {}
            Ok(Some(e)) => eprintln!(
                "BOUND LEFT ON THE SERVER: {e} — max_slot_wal_keep_size may still be 0 on this \
                 source; tmp/lv-worker-pgt-11-pgsrc-leg.sh resets it after the run and fails on it"
            ),
            Err(_) => eprintln!(
                "BOUND LEFT ON THE SERVER: the guard's thread did not answer within \
                 {BOUND_REMOVAL_WAIT:?}; tmp/lv-worker-pgt-11-pgsrc-leg.sh resets \
                 max_slot_wal_keep_size after the run and fails on it"
            ),
        }
    }
}

/// Makes the server lose the slot `name` in the one way this row is about — its WAL recycled out
/// from under it — and reports what the server then says.
///
/// Every step is a `?`, never an `expect`, and that is load-bearing rather than stylistic: the
/// caller takes the bound off the SERVER the moment this returns, and a panic partway through here
/// would strand `max_slot_wal_keep_size = 0` on a box the rest of the suite still runs on (the
/// acceptance script resets it after the run as well, for the case where this process dies outright).
///
/// The order is the server's own. `max_slot_wal_keep_size` is a `sighup` setting (server-wide, applied
/// by a reload, no restart), so it
/// goes on with `ALTER SYSTEM` + `pg_reload_conf` — `tests/pgsrc_metrics.rs` records why the two
/// session-level routes cannot carry it ("cannot be changed now") — and the trigger is
/// `CHECKPOINT`: PostgreSQL's `CreateCheckPoint()` calls
/// `InvalidateObsoleteReplicationSlots(RS_INVAL_WAL_REMOVED, …)` at the point where it decides which
/// WAL segments it may delete (`src/backend/access/transam/xlog.c`), so the statement that recycles
/// WAL is the statement that invalidates the slot. Nothing here sleeps, polls a clock or hopes: the
/// bound is waited for on a fresh session, `CHECKPOINT` is synchronous, and the wait that follows
/// only absorbs a reload still landing — if the server never says so, the leg fails with its row
/// printed.
async fn invalidate_by_wal_removal(
    admin: &Client,
    base: &str,
    slot: &Slot<Client>,
    name: &str,
    tbl: &str,
) -> Result<Loss> {
    slot.create()
        .await
        .with_context(|| format!("creating the slot `{name}` this leg loses"))?;
    admin
        .batch_execute(&format!(
            "CREATE TABLE {tbl} (id bigint PRIMARY KEY, v text)"
        ))
        .await
        .with_context(|| format!("creating `{tbl}` to write WAL through"))?;

    // WAL first: the advance can only put a slot at a position the server has actually reached, so
    // on a cluster with nothing written there would be nowhere to advance to.
    let mut wal = WalDrive::new(admin, tbl);
    wal.write(WAL_BURST).await?;
    // The row BEFORE the advance. "It moved" is a comparison against this, not a hope: a slot that
    // already stood where the advance left it would mean the leg is naming a position it never gave.
    let at_before = slot
        .current()
        .await
        .context("the slot's own row, before the advance")?
        .and_then(|st| st.confirmed_flush_lsn);
    // A slot nobody ever acked has `confirmed_flush_lsn` NULL, and "the gone position" would be
    // nothing to name: the engine's lost slot is one that HAD a resume point. The server's own
    // advance function gives it one (the same position a first flush would have acked), which is also
    // why the WAL above comes first — the target has to be ahead of where the slot stands.
    //
    // `SELECT 1 FROM …` is deliberate. The function returns a RECORD, and an earlier draft of this
    // leg named its columns (`consistent_point`, the signature of an older release); pg17 refused it
    // outright with `column "consistent_point" does not exist` — 17 answers `(slot_name, end_lsn)`.
    // A leg that names columns it never uses is a leg that breaks on the next major, so this asks
    // only whether the call ran. Whether the POSITION moved is answered below by the slot's own row,
    // which is the fact the leg is about anyway.
    let called = admin
        .query_opt(
            "SELECT 1 FROM pg_catalog.pg_replication_slot_advance($1::name, \
             pg_catalog.pg_current_wal_flush_lsn())",
            &[&name.to_string()],
        )
        .await
        .with_context(|| {
            format!("giving `{name}` a resume position (pg_replication_slot_advance)")
        })?
        .is_some();
    if !called {
        bail!(
            "pg_replication_slot_advance(`{name}`) answered no row at all, so the leg cannot tell \
             whether the slot got a position to lose"
        );
    }
    // The position this leg owns, and the WAL the slot holds for it, read from the SLOT's own row
    // while it is still usable: the asserts after the loss compare the server's column and this
    // module's line against THESE numbers, so "the line names the position it lost" is pinned to
    // values the leg holds rather than to whatever the row prints once the slot is dead (a verdict
    // carrying some other position would otherwise be compared only with the row it came from, and
    // agree with it).
    let st = slot
        .current()
        .await
        .context("the slot's own row, to pin the position this leg loses")?
        .ok_or_else(|| {
            anyhow!("`{name}` disappeared between creating it and pinning its position")
        })?;
    let advanced_at = st.confirmed_flush_lsn.ok_or_else(|| {
        anyhow!(
            "`{name}` has no confirmed_flush_lsn after the advance, so the leg has no position it \
             could require anyone to name"
        )
    })?;
    if advanced_at == 0 {
        bail!("`{name}` advanced to LSN 0, which is no position for this leg to lose");
    }
    if at_before == Some(advanced_at) {
        bail!(
            "`{name}` already stood at {} before the advance and never moved: the leg would be \
             naming a position it never gave the slot",
            cursor_text(advanced_at),
        );
    }
    // The checkpoint's decision is made against `restart_lsn`, not the flush position, so that is
    // what the WAL has to get behind. A slot with no restart_lsn has nothing for the checkpoint to
    // consider at all, which is the wrong kind of green: say so.
    let held = st.restart_lsn.ok_or_else(|| {
        anyhow!(
            "`{name}` printed no restart_lsn, so the leg cannot measure how far the WAL has to move \
             past the WAL it holds"
        )
    })?;
    // Both positions exist while the slot is usable, and a logical slot keeps them in this order:
    // the WAL it holds for us sits at or below the point a resume would start from. Pinned HERE,
    // where the pair is real — after the loss the server has released the held one (see the asserts
    // in pgsrc_slot_lost_stops_cleanly), so this is the only moment the ordering can be checked.
    if held > advanced_at {
        bail!(
            "`{name}` held WAL from {} but had flushed to {}: a slot whose reservation runs past its \
             own resume point is not the slot this leg bounded, and nothing after this line is worth \
             reading",
            cursor_text(held),
            cursor_text(advanced_at),
        );
    }
    let driven = wal.drive_past(held).await?;

    set_keep_size(admin, base, "0").await?;
    admin
        .batch_execute("CHECKPOINT")
        .await
        .context("the checkpoint that recycles the WAL the slot needed")?;

    // And the row says it. Bound, not a pause: if `CHECKPOINT` did its job this is already true when
    // first asked, and the wait is only there for a reload that has not landed.
    let waited = wait_until(
        &format!("the server to invalidate `{name}` for want of WAL"),
        LOST_SLOT_DEADLINE,
        || {
            let base = base.to_string();
            let name = name.to_string();
            // Read on its own session, for the same reason the bound is waited for on one: a session
            // this leg has been holding is a session that was open across the change it is judging.
            async move {
                let fresh = pg::connect(&base).await.context("a fresh session")?;
                Ok(server_row(&fresh, &name)
                    .await?
                    .map(|r| r.says_lost())
                    .unwrap_or(false))
            }
        },
    )
    .await;
    // Read what the server says either way, so a failure below reports the row instead of a timeout
    // alone: "the checkpoint never invalidated it" and "it invalidated it differently" are different
    // bugs and the operator must be able to tell them apart from the log.
    let row = server_row(admin, name).await?;
    let ours = slot.current().await?;
    let verdict = slot.resume_verdict().await?;
    if let Err(e) = waited {
        // All the leg's own numbers, because this is the message the next reader diagnoses from:
        // "the checkpoint never invalidated it" and "the WAL never actually got past the slot" look
        // identical without them.
        bail!(
            "the server never lost the slot: {e}\n\
             the leg gave it {} and it held WAL from {}; the WAL reached {} bytes past that before \
             the CHECKPOINT\nrow: {row:?}\nverdict: {verdict:?}",
            cursor_text(advanced_at),
            cursor_text(held),
            driven,
        );
    }
    Ok(Loss {
        row,
        ours,
        verdict,
        advanced: advanced_at,
    })
}

/// pg-parity inventory row 11, on a server that really kills the slot: a lost slot is a stop that
/// names the gone position, and never a rebuild.
///
/// The row's sentence has two halves, and this leg is the half that needs a live server — that the
/// two shapes a lost slot reaches lazyview in are distinguishable at all, and that the words printed
/// for them carry what the operator needs. The lib pins in `src/pgsrc/slot.rs` (`mod tests`) hold the
/// sentences themselves, so what is proven here is the part a server can falsify:
///
/// - **dropped** — no row: `Slot::current` answers `None` and the verdict is
///   [`ResumeVerdict::Gone`], the same verdict a slot that never existed gets;
/// - **WAL removed** — the row survives with `invalidation_reason = wal_removed` and
///   `confirmed_flush_lsn` still printed, which is the whole reason a lost slot is not simply a
///   missing one: the position that cannot be resumed from is still there to name.
///
/// and that neither path touches `full_rebuilds`: a lost slot is a server-capacity event, and the
/// answer is the operator creating the slot again, not lazyview rereading every source table (see
/// [`ResumeVerdict`], which has no rebuild arm to reach for in the first place).
#[tokio::test]
async fn pgsrc_slot_lost_stops_cleanly() {
    const TEST: &str = "pgsrc_slot_lost_stops_cleanly";
    let Some(servers) = pg::servers_or_skip(TEST) else {
        return;
    };
    let _turn = SERVER.lock().await;
    let base = servers[0].base_dsn.clone();
    let admin = pg::connect(&base)
        .await
        .expect("admin connection to the PostgreSQL source");

    // The counter a rebuild would move, and the control that makes its zero mean something: the same
    // read that reports nothing across this whole leg reports one after a build is recorded. No
    // engine runs here, so without that control the assertion would only be that an untouched atomic
    // holds still — something no lost slot could ever falsify.
    let counters = Metrics::default();
    let before = counters.snapshot().full_rebuilds;

    // A clean slate first, whatever an earlier run left on this server: the bound this leg puts on
    // the box is the box's, so it is off before anything is measured.
    set_keep_size(&admin, &base, "-1")
        .await
        .expect("the server starts this leg unbounded");

    // --- (A) the slot that is not there: no row, so no position, and the same stop anyway -------
    let gone_name = slot_of("slotgone");
    let gone = Slot::named(
        pg::connect(&base).await.expect(
            "a session for the dropped slot (`Client` is not `Clone`, so each handle gets its own)",
        ),
        &gone_name,
    )
    .expect("the name this module builds is usable");
    let never = gone
        .resume_verdict()
        .await
        .expect("pg_replication_slots is readable");
    let made = gone.create().await;
    let usable = gone
        .resume_verdict()
        .await
        .expect("pg_replication_slots is readable");
    let dropped = gone.drop().await;
    let dropped_again = gone.drop().await;
    let after_drop = gone
        .resume_verdict()
        .await
        .expect("pg_replication_slots is readable");

    // --- (B) the slot the server itself kills ----------------------------------------------------
    let lost_name = slot_of("slotlost");
    let tbl = format!("lvsrc_slotlost_{}", rand::random::<u32>());
    let lost = Slot::named(
        pg::connect(&base).await.expect(
            "a session for the lost slot (`Client` is not `Clone`, so each handle gets its own)",
        ),
        &lost_name,
    )
    .expect("the name this module builds is usable");
    // Armed BEFORE the bound goes on, and the leg refuses to bound the server if the guard cannot
    // reach it: from this line on, the removal is owed on every exit path, panic included (see
    // [`Bound`]).
    let _bound = Bound::armed(&base).expect("a guard that can take the bound off again");
    let measured = invalidate_by_wal_removal(&admin, &base, &lost, &lost_name, &tbl).await;

    // --- teardown, before any assert and whatever the measurement said ---------------------------
    // The bound off the server first: a box left at `0` invalidates every slot the next leg of this
    // run makes, which is a red that points at nothing. Then the objects.
    set_keep_size(&admin, &base, "-1")
        .await
        .expect("the leg's bound is off the server again");
    let dropped_lost = lost.drop().await;
    let lost_gone = lost
        .current()
        .await
        .expect("pg_replication_slots is readable");
    let cleaned = admin
        .batch_execute(&format!("DROP TABLE IF EXISTS {tbl}"))
        .await
        .with_context(|| format!("dropping the WAL table `{tbl}`"));

    // --- asserts, on a server this run leaves as it found it ------------------------------------
    let loss = match measured {
        Ok(loss) => loss,
        Err(e) => panic!(
            "the lost-slot leg could not make its server say so (cleaned: {cleaned:?}): {e:#}"
        ),
    };
    cleaned.expect("the WAL table is gone");

    // (A) A slot this server never had, and a slot it dropped, are the same verdict: the stream has
    // no position either way, and lazyview stops rather than inventing one.
    assert_eq!(never, ResumeVerdict::Gone);
    assert!(
        never.is_lost(),
        "a slot that is not there cannot be resumed from"
    );
    let made = made.expect("pg_create_logical_replication_slot on an ordinary session");
    assert!(made > 0, "the slot reports the position it starts from");
    assert_eq!(
        usable,
        ResumeVerdict::Usable,
        "while it exists, it is resumable"
    );
    assert!(!usable.is_lost(), "a healthy slot is not a stop");
    assert!(dropped.expect("`drop` removes the slot"));
    assert!(!dropped_again.expect("`drop` of a slot that is gone is not an error"));
    assert_eq!(after_drop, ResumeVerdict::Gone);
    assert_eq!(
        after_drop.message(&gone_name),
        never.message(&gone_name),
        "the dropped slot and the never-created one get the operator the same line, because lazyview \
         cannot tell them apart from the view and does not pretend to"
    );
    let line = after_drop.message(&gone_name);
    for needle in [
        &gone_name,
        "does not exist",
        "does not rebuild the view from scratch",
    ] {
        assert!(
            line.contains(needle),
            "the missing-slot line must carry {needle:?}: {line}"
        );
    }
    assert!(
        !line.contains(&cursor_text(made)),
        "{line}: a dropped slot's line invents no position — `confirmed_flush_lsn` went with the row"
    );

    // (B) The row is still there, which is the difference this whole read exists for.
    let row = loss.row.expect(
        "a lost slot KEEPS its row: the cause and the position are there for the operator to read, \
         which is exactly what a dropped slot does not leave behind",
    );
    assert!(
        row.says_lost(),
        "the server's own columns say this slot is finished, in its words and not ours: {row:?}"
    );
    // And which of its words said so. `lost` is the unusable one; `unreserved` is accepted as well,
    // because on the way there the row can print the cause while the status still reads "some of them
    // are to be removed at the next checkpoint". What must NOT appear here is `reserved` or `extended`:
    // either would mean the WAL was still retained for this slot, and so that the CHECKPOINT this leg
    // issued never recycled anything and the leg is proving nothing.
    assert!(
        matches!(row.wal_status.as_deref(), Some("lost") | Some("unreserved")),
        "the WAL this slot needed is gone or going, not still held for it: {row:?}"
    );
    assert_eq!(
        row.reason.as_deref(),
        Some("wal_removed"),
        "the cause the server printed, unedited: {row:?}"
    );
    let flushed = parse_cursor(
        row.confirmed_flush_lsn
            .as_deref()
            .expect("the leg advanced the slot, so the row has a position to lose"),
    )
    .expect("the server's position parses through this module's own LSN grammar");
    assert!(flushed > 0, "the gone position is a real one: {flushed}");
    // And it is the position THIS LEG gave the slot, read off the row before anything could lose it:
    // without this, the row, the verdict and the line could all three carry the same wrong number
    // and agree with each other perfectly.
    assert_eq!(
        flushed, loss.advanced,
        "the position the server says is gone is the one the leg set ({}), not one read back after \
         the loss and compared only with itself",
        cursor_text(loss.advanced),
    );
    // What the loss does to the slot's two positions is the difference between a lost slot and a
    // merely stalled one, and the server does NOT treat them alike: `confirmed_flush_lsn` — the
    // position a resume would have started from, and the one this verdict exists to name — SURVIVES
    // (asserted above, against the value the leg set), while `restart_lsn` becomes NULL because
    // releasing the WAL the slot was reserving is the entire point of invalidating it. pg17 is what
    // taught this leg that: it printed the cause and the flush point and no restart point at all.
    //
    // Requiring NULL is the strict reading, not a loosened one: a "lost" slot that still reserved WAL
    // would be a slot the server had not finished with, and a leg that accepted that would be
    // reporting a release that did not happen. The ordering of the pair is pinned before the loss,
    // where both halves exist.
    assert!(
        row.restart_lsn.is_none(),
        "the server released the WAL this slot held: its row keeps the position it lost ({}) and \
         stops reserving the WAL behind it — a lost slot that still held WAL is a slot the server \
         has not finished with: {row:?}",
        cursor_text(flushed),
    );
    // And this module's read of that row is the server's row, not a story of its own: `current()`
    // picks the columns by INDEX, so a statement whose columns slipped one place would be caught by
    // these three lines rather than by a verdict that only ever agrees with the row it came from.
    let ours = loss
        .ours
        .as_ref()
        .expect("the module reads the row the server still prints for a lost slot");
    assert_eq!(
        ours.wal_status, row.wal_status,
        "our `wal_status` is the server's column, not a reading of the cause's text: {ours:?} vs \
         {row:?}"
    );
    assert!(
        ours.is_lost(),
        "{ours:?}: the row this module read is the lost one"
    );
    assert_eq!(
        ours.confirmed_flush_lsn,
        Some(loss.advanced),
        "the position this module parsed out of the server's text is the position the leg set"
    );
    assert_eq!(
        ours.restart_lsn, None,
        "this module's read mirrors the server's release of the held WAL, column for column, rather \
         than holding on to a reservation the server gave up: {ours:?}"
    );
    assert_eq!(
        loss.verdict,
        ResumeVerdict::Lost {
            reason: "wal_removed".to_string(),
            flushed_at: Some(flushed),
        },
        "our read of the server's row says lost, with the cause and the position it cannot come back to"
    );
    assert!(loss.verdict.is_lost(), "and that is a stop, not a resume");
    let line = loss.verdict.message(&lost_name);
    for needle in [
        lost_name.as_str(),
        "wal_removed",
        &cursor_text(flushed),
        "max_slot_wal_keep_size",
        "create the slot again",
        "does not rebuild the view from scratch",
    ] {
        assert!(
            line.contains(needle),
            "the operator's line must carry {needle:?}, or they are left to find it in the catalog \
             themselves: {line}"
        );
    }
    // The position the line names is the server's — compared as a VALUE, not as a string, because the
    // two are not the same text and never were. Measured on the grid's images (`'0/3246BD0'::pg_lsn::
    // text`): pg17.12 and pg18.7 print `0/3246BD0`, pg19.0 prints `0/03246BD0` — 19 pads the low half
    // to eight digits, 17 and 18 print the shortest form, which is also what our own `cursor_text`
    // prints. The first draft of this line required the server's text to equal ours; it was green on
    // 17 and 18 only because those runs' WAL position happened to have eight significant digits, and
    // red on 19 where it did not — a check whose verdict depended on the data, which is the shape of
    // bug that survives to CI on the newest major. So: compare parsed values, and let the operator's
    // line keep OUR one canonical spelling (asserted in the loop above) so a log line reads the same
    // whatever major the slot came from, while naming a position that is the server's, not ours.
    let server_position = row
        .confirmed_flush_lsn
        .expect("checked above: a lost slot keeps printing the position it lost");
    assert_eq!(
        parse_cursor(&server_position)
            .expect("the server's own position parses through this module's LSN grammar"),
        flushed,
        "the row's position and the position the leg set are one position, whatever either of them \
         prints"
    );
    assert_eq!(
        parse_cursor(&cursor_text(flushed))
            .expect("this module's own rendering is readable by this module's own grammar"),
        flushed,
        "the spelling the line carries round-trips: it names that position and not a nearby one"
    );

    // Teardown of the lost slot is the ordinary one: the row is only a row, and dropping it is what
    // releases the WAL it could no longer hold.
    assert!(
        dropped_lost.expect("an invalidated slot is still droppable"),
        "`drop` reports it was there to drop"
    );
    assert!(
        lost_gone.is_none(),
        "and afterwards it is gone from pg_replication_slots"
    );

    // And nothing in any of that rebuilt a view.
    assert_eq!(
        counters.snapshot().full_rebuilds,
        before,
        "a lost slot stopped this leg's path; no full rebuild was asked for"
    );
    Metrics::add(&counters.full_rebuilds, 1);
    assert_eq!(
        counters.snapshot().full_rebuilds,
        before + 1,
        "the counter above is one that moves when a build happens — which is what makes that zero \
         a fact and not a tautology"
    );

    // The server is left as the grid keeps it: a session that inherited nothing from this leg reads
    // the default back.
    let fresh = pg::connect(&base)
        .await
        .expect("a fresh session, for what the server kept after the leg");
    assert_eq!(
        keep_size_of(&fresh)
            .await
            .expect("pg_settings answers")
            .as_deref(),
        Some("-1"),
        "the leg's bound is off the server"
    );
}

// ---------------------------------------------------------------------------------------------
// The kind check, live: a row of `pg_replication_slots` that matches our slot name is not yet
// OUR slot. Three legs, one per foreign shape — a PHYSICAL slot of the name, a LOGICAL slot of
// another plugin (`test_decoding`), and a logical pgoutput slot of another database — each
// refused at [`Slot::current`]'s own read with one clear error (the user-mistake rule: one
// ERROR, no retry loop, nothing dropped by us), and each name then re-read as ours once the
// collision is cleared, our own slot unchanged. Three separate tests because "red on main for
// each" means each refuses on its own: on main every one of these reads returns `Ok` and each
// leg's `expect_err` is its own failure.
// ---------------------------------------------------------------------------------------------

/// The name of the database the DSN connects to, asked of the server: the refusal's "what
/// lazyview needs" half must carry the database the run actually streams, not a hardcoded one.
async fn this_database(dsn: &str) -> String {
    let c = pg::connect(dsn)
        .await
        .expect("a session to ask the server its own database");
    c.query_one("SELECT current_database()::text", &[])
        .await
        .expect("the server names its database")
        .try_get(0)
        .expect("current_database()::text (name cast to text, NOT NULL)")
}

/// Reads `name` exactly the way the reader does: our own [`Slot::current`] on a fresh session
/// on the source database. The result is returned, never unwrapped here — every leg finishes
/// its server cleanup before the first assert, so a failed leg leaves no slot behind.
async fn read_as_ours(dsn: &str, name: &str) -> anyhow::Result<Option<SlotState>> {
    let c = pg::connect(dsn)
        .await
        .context("opening the session of the slot read")?;
    Slot::named(c, name)?.current().await
}

/// Our own `create` on `name`, on a session of its own. Returned, not unwrapped.
async fn ours_create(dsn: &str, name: &str) -> anyhow::Result<u64> {
    let c = pg::connect(dsn)
        .await
        .context("opening the session of the slot create")?;
    Slot::named(c, name)?.create().await
}

/// Our own `drop` on `name`, on a session of its own. Returned, not unwrapped.
async fn ours_drop(dsn: &str, name: &str) -> anyhow::Result<bool> {
    let c = pg::connect(dsn)
        .await
        .context("opening the session of the slot drop")?;
    Slot::named(c, name)?.drop().await
}

/// Removes `name` through the raw server function — deliberately **not** `Slot::drop`: a
/// foreign row must be refused by the product, so the test may not ask the product to touch
/// what the product must not touch.
async fn drop_raw(dsn: &str, name: &str) -> anyhow::Result<()> {
    let c = pg::connect(dsn)
        .await
        .context("opening the cleanup session")?;
    c.execute("SELECT pg_drop_replication_slot($1)", &[&name])
        .await
        .with_context(|| format!("pg_drop_replication_slot `{name}`"))?;
    Ok(())
}

/// Whether `name` is a row of `pg_replication_slots` right now, asked of the server **raw** —
/// deliberately **not** through [`Slot::current`], which refuses a foreign row and so could never
/// report that such a row is still there. This is the "the product left the foreign slot alone"
/// half of the drop test: the only way to prove `Slot::drop` did not remove what it must not touch
/// is to look past the product, straight at the catalog.
async fn foreign_exists(dsn: &str, name: &str) -> bool {
    let c = pg::connect(dsn)
        .await
        .expect("a session to check the foreign slot survived the drop attempt");
    c.query_opt(
        "SELECT 1 FROM pg_catalog.pg_replication_slots WHERE slot_name::text = $1",
        &[&name],
    )
    .await
    .expect("pg_replication_slots is readable")
    .is_some()
}

/// What every refusal must carry in its ONE message: the slot's name, and what lazyview
/// needs (LOGICAL, `pgoutput`, this database), plus the promise that we touch nothing. What
/// the row IS is case-specific and asserted by each leg beside this.
fn assert_refusal(words: &str, name: &str, here: &str) {
    assert!(words.contains(name), "the refusal names the slot: {words}");
    assert!(words.contains("LOGICAL"), "…says the kind we need: {words}");
    assert!(
        words.contains("pgoutput"),
        "…says the plugin we need: {words}"
    );
    assert!(
        words.contains(&format!("`{here}`")),
        "…says the database we need: {words}"
    );
    assert!(
        words.contains("never changes or drops"),
        "…says we touch nothing: {words}"
    );
}

/// Our own slot, on a name the refusal has just refused: made by our own statement, read by
/// our own read, removed by our own drop — the "our own slot unchanged" half, shared by the
/// three legs and run after each foreign row is gone.
async fn assert_ours_unchanged(
    name: &str,
    made: anyhow::Result<u64>,
    state: anyhow::Result<Option<SlotState>>,
    dropped: anyhow::Result<bool>,
) {
    let consistent = made.unwrap_or_else(|e| panic!("our own slot `{name}` is accepted: {e:#}"));
    assert!(consistent > 0, "the new slot reports its position");
    let state = state
        .unwrap_or_else(|e| panic!("our kind of row reads back without a refusal: {e:#}"))
        .unwrap_or_else(|| panic!("the server names the slot we just made: `{name}`"));
    assert_eq!(state.name, name);
    assert!(
        state.failover,
        "the slot lazyview creates is still failover-ready (the failover NULL rule unchanged)"
    );
    assert!(
        dropped.expect("our own slot drops"),
        "`drop` reports `{name}` was there to drop"
    );
}

/// A PHYSICAL slot wearing our name — the case the #689 comment names, where the row's NULL
/// `failover` used to be folded into a usable `SlotState` (`None` -> `false`) and read as
/// ours. The refusal fires at the read; the same name then reads as ours once the physical
/// row is dropped (by raw statement: `Slot::drop` must refuse that row, not remove it).
#[tokio::test]
async fn pgsrc_slot_refuses_physical_slot_of_our_name() {
    const TEST: &str = "pgsrc_slot_refuses_physical_slot_of_our_name";
    let Some(servers) = pg::servers_or_skip(TEST) else {
        return;
    };
    // The same server turn the three legs above take: the lost-slot leg bounds WAL retention for
    // the whole cluster, and this leg holds slots of its own across the shared server.
    let _turn = SERVER.lock().await;
    let dsn = servers[0].base_dsn.clone();
    let name = slot_of("slotkphys");

    // Every server round trip first, teardown before any assert: the server is shared.
    let out = tokio::time::timeout(4 * SERVER_DEADLINE, async {
        let here = this_database(&dsn).await;
        let made = {
            let c = pg::connect(&dsn)
                .await
                .expect("a session for the physical fixture");
            c.execute("SELECT pg_create_physical_replication_slot($1)", &[&name])
                .await
        };
        let refused = read_as_ours(&dsn, &name).await;
        let cleared = drop_raw(&dsn, &name).await;
        let ours_made = ours_create(&dsn, &name).await;
        let ours_state = read_as_ours(&dsn, &name).await;
        let ours_dropped = ours_drop(&dsn, &name).await;
        (
            here,
            made,
            refused,
            cleared,
            ours_made,
            ours_state,
            ours_dropped,
        )
    })
    .await
    .expect("the physical-name leg finishes within the bound");
    let (here, made, refused, cleared, ours_made, ours_state, ours_dropped) = out;

    made.expect("the fixture: a PHYSICAL slot of our name exists");
    cleared.expect("the foreign row this leg made is dropped");
    let e = refused.expect_err("a PHYSICAL slot of our name is refused at the read");
    let words = format!("{e:#}");
    assert_refusal(&words, &name, &here);
    assert!(
        words.contains("PHYSICAL"),
        "…and says what the row is: {words}"
    );
    assert_ours_unchanged(&name, ours_made, ours_state, ours_dropped).await;
}

/// A LOGICAL slot of ANOTHER PLUGIN under our name — what a colleague's pipeline or a
/// `pg_recvlogical`-style tool makes. The name matches; the decoder does not; the read
/// refuses rather than stream a foreign plugin's decisions, and the same name is ours again
/// once the foreign row is gone.
#[tokio::test]
async fn pgsrc_slot_refuses_other_plugin_slot_of_our_name() {
    const TEST: &str = "pgsrc_slot_refuses_other_plugin_slot_of_our_name";
    let Some(servers) = pg::servers_or_skip(TEST) else {
        return;
    };
    // The same server turn as the legs above (the lost-slot leg bounds WAL retention for the
    // whole cluster while it runs).
    let _turn = SERVER.lock().await;
    let dsn = servers[0].base_dsn.clone();
    let name = slot_of("slotkdec");

    let out = tokio::time::timeout(4 * SERVER_DEADLINE, async {
        let here = this_database(&dsn).await;
        let made = {
            let c = pg::connect(&dsn)
                .await
                .expect("a session for the test_decoding fixture");
            c.execute(
                "SELECT pg_create_logical_replication_slot($1, 'test_decoding', \
                 temporary => false)",
                &[&name],
            )
            .await
        };
        let refused = read_as_ours(&dsn, &name).await;
        let cleared = drop_raw(&dsn, &name).await;
        let ours_made = ours_create(&dsn, &name).await;
        let ours_state = read_as_ours(&dsn, &name).await;
        let ours_dropped = ours_drop(&dsn, &name).await;
        (
            here,
            made,
            refused,
            cleared,
            ours_made,
            ours_state,
            ours_dropped,
        )
    })
    .await
    .expect("the other-plugin-name leg finishes within the bound");
    let (here, made, refused, cleared, ours_made, ours_state, ours_dropped) = out;

    made.expect("the fixture: a LOGICAL test_decoding slot of our name exists");
    cleared.expect("the foreign row this leg made is dropped");
    let e = refused.expect_err("a LOGICAL slot of another plugin is refused at the read");
    let words = format!("{e:#}");
    assert_refusal(&words, &name, &here);
    assert!(
        words.contains("test_decoding"),
        "…and says the plugin the row has: {words}"
    );
    assert_ours_unchanged(&name, ours_made, ours_state, ours_dropped).await;
}

/// A logical **pgoutput** slot of ANOTHER DATABASE under our name: `pg_replication_slots` is
/// cluster-wide, so the same name on two databases is two rows and the other one is not
/// ours — reading it as ours would resume this instance from another database's position.
/// The fixture creates the row from a session on its own database (a leg of this test's
/// own, dropped before the asserts); the refusal then names both databases: the row's and
/// ours.
#[tokio::test]
async fn pgsrc_slot_refuses_slot_of_another_database() {
    const TEST: &str = "pgsrc_slot_refuses_slot_of_another_database";
    let Some(servers) = pg::servers_or_skip(TEST) else {
        return;
    };
    // The same server turn as the legs above: the lost-slot leg bounds WAL retention for the
    // whole cluster, including the database this leg creates.
    let _turn = SERVER.lock().await;
    let server = &servers[0];
    let dsn = server.base_dsn.clone();
    let name = slot_of("slotkdb");

    let out = tokio::time::timeout(4 * SERVER_DEADLINE, async {
        let here = this_database(&dsn).await;
        let other = pg::new_pg_db(server, "slotk")
            .await
            .expect("a database of our own for the other-database leg");
        let other_db = other.schema.clone();
        let made = {
            let c = pg::connect(&other.dsn)
                .await
                .expect("a session on the other database");
            c.execute(
                "SELECT pg_create_logical_replication_slot($1, 'pgoutput', temporary => false)",
                &[&name],
            )
            .await
        };
        let refused = read_as_ours(&dsn, &name).await;
        // The foreign row goes on the session of its own database: the drop function takes
        // the slot of the database you are on, which is the fact this case is about.
        let cleared = {
            let c = pg::connect(&other.dsn)
                .await
                .expect("a second session on the other database");
            c.execute("SELECT pg_drop_replication_slot($1)", &[&name])
                .await
        };
        pg::drop_dbs(std::slice::from_ref(&other))
            .await
            .expect("this leg's database is dropped");
        let ours_made = ours_create(&dsn, &name).await;
        let ours_state = read_as_ours(&dsn, &name).await;
        let ours_dropped = ours_drop(&dsn, &name).await;
        (
            here,
            other_db,
            made,
            refused,
            cleared,
            ours_made,
            ours_state,
            ours_dropped,
        )
    })
    .await
    .expect("the other-database-name leg finishes within the bound");
    let (here, other_db, made, refused, cleared, ours_made, ours_state, ours_dropped) = out;

    made.expect("the fixture: a logical pgoutput slot of the same name exists on another database");
    cleared.expect("the foreign row this leg made is dropped");
    let e = refused.expect_err("a logical slot of another database is refused at the read");
    let words = format!("{e:#}");
    assert_refusal(&words, &name, &here);
    assert!(
        words.contains(&format!("`{other_db}`")),
        "…and says the database the row belongs to: {words}"
    );
    assert_ours_unchanged(&name, ours_made, ours_state, ours_dropped).await;
}

/// The most safety-relevant line of this module, live: `Slot::drop` of a **foreign** row wearing
/// our name is a refusal, not a removal. `drop` reads the slot through [`Slot::current`] first, so
/// the same kind check that refuses the read runs *before* the server's `pg_drop_replication_slot`
/// — the product must never destroy another tool's replication slot (dropping it stops that tool's
/// stream and loses the position it had reached). Two legs, one per foreign shape (a PHYSICAL slot,
/// then a LOGICAL `test_decoding` slot): make the foreign row under our name, call our `drop`,
/// assert it returned the refusal, then read `pg_replication_slots` RAW — past the product, which
/// would refuse the row — and assert the foreign slot is STILL there, before clearing it with a raw
/// drop. On main `current` folded such a row into a usable state and `drop` ran
/// `pg_drop_replication_slot`, so each leg is its own red: the drop removed it. The physical shape
/// is #689's fold (a physical slot's NULL `failover` used to read as ours); the other-plugin shape
/// is the colleague's pipeline or a `pg_recvlogical`-style tool.
#[tokio::test]
async fn pgsrc_slot_drop_refuses_a_foreign_slot_and_leaves_it() {
    const TEST: &str = "pgsrc_slot_drop_refuses_a_foreign_slot_and_leaves_it";
    let Some(servers) = pg::servers_or_skip(TEST) else {
        return;
    };
    // The same server turn as the legs above (the lost-slot leg bounds WAL retention for the
    // whole cluster).
    let _turn = SERVER.lock().await;
    let dsn = servers[0].base_dsn.clone();

    // Every server round trip first, teardown before the asserts: the server is shared, so a failed
    // leg leaves no foreign slot behind. Each shape captures what our `drop` answered and whether
    // the foreign row survived it — both read *before* the raw clear, so the "still there" reading
    // sees the product's own effect, not the cleanup's. The two foreign names are made here, before
    // the block, so the asserts can name the row each leg refused. The bound is slack for the legs.
    let phys_name = slot_of("slotdphys");
    let dec_name = slot_of("slotddec");
    let out = tokio::time::timeout(8 * SERVER_DEADLINE, async {
        let here = this_database(&dsn).await;

        // --- shape 1: a PHYSICAL slot of our name (#689's fold) ---
        let phys_made = {
            let c = pg::connect(&dsn)
                .await
                .expect("a session for the physical drop fixture");
            c.execute(
                "SELECT pg_create_physical_replication_slot($1)",
                &[&phys_name],
            )
            .await
        };
        let phys_drop = {
            let c = pg::connect(&dsn)
                .await
                .expect("a session to attempt dropping the physical row");
            Slot::named(c, &phys_name)
                .expect("the name this module sent is usable")
                .drop()
                .await
        };
        let phys_still = foreign_exists(&dsn, &phys_name).await;
        let phys_cleared = drop_raw(&dsn, &phys_name).await;

        // --- shape 2: a LOGICAL slot of another plugin (test_decoding) ---
        let dec_made = {
            let c = pg::connect(&dsn)
                .await
                .expect("a session for the test_decoding drop fixture");
            c.execute(
                "SELECT pg_create_logical_replication_slot($1, 'test_decoding', \
                 temporary => false)",
                &[&dec_name],
            )
            .await
        };
        let dec_drop = {
            let c = pg::connect(&dsn)
                .await
                .expect("a session to attempt dropping the test_decoding row");
            Slot::named(c, &dec_name)
                .expect("the name this module sent is usable")
                .drop()
                .await
        };
        let dec_still = foreign_exists(&dsn, &dec_name).await;
        let dec_cleared = drop_raw(&dsn, &dec_name).await;

        (
            here,
            phys_made,
            phys_drop,
            phys_still,
            phys_cleared,
            dec_made,
            dec_drop,
            dec_still,
            dec_cleared,
        )
    })
    .await
    .expect("both drop-refusal legs finish within the bound");
    let (
        here,
        phys_made,
        phys_drop,
        phys_still,
        phys_cleared,
        dec_made,
        dec_drop,
        dec_still,
        dec_cleared,
    ) = out;

    // --- asserts: the semantic half first (what the drop did), then the raw cleanup result, so a
    // red reads as "the drop removed it" rather than as a teardown error. ---
    phys_made.expect("the fixture: a PHYSICAL slot of our name exists");
    let e = phys_drop.expect_err("Slot::drop of a PHYSICAL row of our name is refused, not run");
    let words = format!("{e:#}");
    assert_refusal(&words, &phys_name, &here);
    assert!(
        words.contains("PHYSICAL"),
        "…and says what the row is: {words}"
    );
    assert!(
        phys_still,
        "the refused drop left the PHYSICAL slot in place — the product must not destroy another \
         tool's replication slot (this is the line #689's fold exists to protect)"
    );
    phys_cleared.expect("the foreign PHYSICAL row this leg made is dropped (raw)");

    dec_made.expect("the fixture: a LOGICAL test_decoding slot of our name exists");
    let e = dec_drop
        .expect_err("Slot::drop of a LOGICAL test_decoding row of our name is refused, not run");
    let words = format!("{e:#}");
    assert_refusal(&words, &dec_name, &here);
    assert!(
        words.contains("test_decoding"),
        "…and says the plugin the row has: {words}"
    );
    assert!(
        dec_still,
        "the refused drop left the test_decoding slot in place — the product must not destroy \
         another tool's replication slot"
    );
    dec_cleared.expect("the foreign test_decoding row this leg made is dropped (raw)");
}
