//! PostgreSQL as a SOURCE, the slot-metrics leg (issue #57, PR S2i): the two numbers `/metrics`
//! carries for a slot, proved against the server that owns the slot.
//!
//! # Why this test and not only the unit ones
//!
//! [`lazyview::pgsrc::stream::PgReader::observe_slot`] is the whole distance between the walsender
//! session and `lazyview_pg_flush_lsn` / `lazyview_pg_slot_lag_bytes`: the flush pass
//! (`crate::engine::flush`) publishes exactly what it returns and `crate::health::prometheus`
//! renders exactly what that pass wrote. What no in-process test can say is that those two numbers
//! are the SERVER's numbers:
//!
//! - the flushed position is the position `pg_replication_slots.confirmed_flush_lsn` reports after
//!   the ack — the resume point a restart will really come back to;
//! - the gap is measured against the position the server itself calls its WAL end, and it grows
//!   while the consumer holds its ack, which is what makes it a lag and not a position;
//! - and the bound the gap is warned against is the one `pg_settings` prints for
//!   `max_slot_wal_keep_size`, parsed from whichever of its two shapes the server uses, and said
//!   once per crossing of it.
//!
//! The scripted tests cover the rest: `the_two_positions_the_slot_gauges_are_measured_from` in
//! [`lazyview::pgsrc::walsender`] (the two positions the session shares, a beat's `wal_end`
//! included, and a position that must not walk backwards),
//! `the_slot_lag_is_the_servers_position_minus_what_this_instance_acked` in
//! [`lazyview::pgsrc::stream`] (the subtraction and its two zero/`None` rules), and
//! `max_slot_wal_keep_size_is_read_in_whichever_shape_the_server_prints_it` with
//! `the_keep_size_warning_fires_once_per_crossing_of_the_bound` in [`lazyview::pgsrc::slot`] (the
//! parse, and one log line per crossing instead of one per measurement).
//!
//! # Why the crossing leg bounds the SERVER, and how it knows that worked
//!
//! The bound has to be the SERVER's, not a number the leg keeps beside it: the leg asserts what
//! `PgReader` parsed out of `pg_settings`, and — more than that — the event the warning announces
//! is one only the server can make true. `max_slot_wal_keep_size` is not a session setting, which
//! the live servers demonstrated twice while this leg was being written: the startup packet's
//! `options` (the route `pgsrc_items` uses for `wal_sender_timeout`) is refused with `FATAL:
//! parameter "max_slot_wal_keep_size" cannot be changed now`, and so is `ALTER DATABASE ... SET`,
//! as an `ERROR 55P02` out of `set_config_with_handle`. And the value that decides a slot's fate is
//! the server's anyway: the process that recycles WAL and invalidates a slot whose reserved WAL
//! passed its bound reads the server's configuration, not a session's. So the leg sets the bound
//! with `ALTER SYSTEM SET` plus `pg_catalog.pg_reload_conf()` on the server its own run boots, and
//! takes it off again — at the start, in case an earlier run left one standing, and the moment the
//! measurement is over, before anything else can fail.
//!
//! Setting a bound is not the same as proving one, and a leg that only read a catalog view back
//! could pass while nothing bounded anything. So before the crossing the leg asserts two things the
//! server has to agree to: a session it never touched answers with the byte count the leg's own
//! parse makes of it, and `pg_replication_slots.safe_wal_size` — how much more WAL the server says
//! it can keep for that slot — is non-NULL, which is PostgreSQL's own way of saying a bound is in
//! force on that slot. The setting's `context` and `source` are printed with it, so each major's log
//! carries what kind of setting this really is instead of this file's opinion about it.
//!
//! And a real crossing does cancel the stream: the reader compares the server's position with what
//! this instance acked, the walsender compares the same reserved WAL with the slot's `restart_lsn`,
//! and `restart_lsn` sits at or below the acked position — so the server is free to end the stream
//! at or before the line this leg waits for, and that cancellation IS the event the warning
//! announces. The leg therefore measures from the positions the messages already carried (which
//! outlive the session), leaves the read loop the moment the stream ends instead of failing on it,
//! and tolerates in teardown a session the server closed first. What it pins is the reader's own
//! contract: the bound as `pg_settings` prints it, one line for the crossing, and no second line
//! however many flushes measured it.
//!
//! Gated like every other PostgreSQL leg: the server comes from `LAZYVIEW_TEST_PG_DSNS`, and
//! `LAZYVIEW_TEST_REQUIRE_PG=1` (which CI's pgsrc steps set) turns a missing server into a failure
//! instead of a SKIP. Objects are named per run, and everything is dropped — and the server's
//! bound taken off — before the asserts, so a failure leaves neither a slot behind retaining WAL
//! nor a bounded server.

mod common;

use std::io::Write;
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use common::{pg, wait_until};
use lazyview::pgsrc::slot::Slot;
use lazyview::pgsrc::stream::{Config, PgItem, PgReader, SlotLag, ResumeFrom};
use tokio_postgres::Client;

/// The reader reports an acked position within this interval, and the legs wait on it to see
/// `confirmed_flush_lsn` move.
const STATUS_INTERVAL: Duration = Duration::from_millis(200);
/// The bound on one `next_item`: keepalives keep the session alive, so silence past this means
/// nothing more is coming.
const RECV_WAIT: Duration = Duration::from_secs(10);
/// The bound on the whole read of one stream, burst included.
const STREAM_DEADLINE: Duration = Duration::from_secs(120);
/// The bound on the server-side round trips (the recorded ack, the droppable slot).
const SERVER_DEADLINE: Duration = Duration::from_secs(30);
/// Rows in the burst that moves the server's position ahead of an ack the consumer holds. Together
/// with [`ROW_PAD`] the WAL it writes is about ten times [`KEEP_SIZE`] and ten times [`LAG_STEP`],
/// which is what makes the two assertions about size size rather than an equality a busy host could
/// break.
const BURST_ROWS: i64 = 100_000;
/// How much text each burst row carries, on top of the value naming this run: WAL is what the gauge
/// measures, and this is how the leg buys it without needing a million rows.
const ROW_PAD: usize = 100;
/// The least the published gap must grow by when the server moved and the consumer did not ack: a
/// tenth of the WAL the burst writes. A leg that measured the gap against the ack, or never
/// refreshed it, fails on the size of the difference instead of on a flaky equality.
const LAG_STEP: u64 = 1 << 20;
/// How far behind [`pg_current_wal_flush_lsn`] the position the stream last carried may sit and
/// still be "the server's position, as its own messages said". Slack, not a bound the product
/// promises: the two reads are not one instant, and the server writes WAL for its own reasons
/// (checkpoints, other databases of the grid). Far below the distance between two different
/// sessions' positions, which is the mistake this catches.
///
/// [`pg_current_wal_flush_lsn`]: https://www.postgresql.org/docs/current/functions-admin.html
const WAL_SLACK: u64 = 8 << 20;
/// The bound the crossing leg puts on its own database, in bytes: far above the tens of kilobytes
/// of WAL that leg writes to get a slot with a resume point, far below the burst that crosses it,
/// and far below the 64 MiB the walsender queue may hold (`QueueBudget::default`) — a bound the
/// producer could not queue past would be a bound the gauge could never measure, and so never warn.
const KEEP_SIZE: u64 = 2 << 20;
/// The flushes the crossing leg takes after the drain ended, as the flush pass takes them (it
/// measures on every pass, item or no item). Enough of them that one line for the crossing is a
/// fact about the latch and not about where the read loop happened to stop.
const FLUSHES_AFTER_DRAIN: usize = 8;
/// The two legs share one server, and one of them bounds its slot: reserved WAL is counted against
/// the SERVER's position, so the burst one leg writes moves the number the other is judged on — and
/// can cancel the bounded session before the warning was ever heard. libtest runs the two tests of
/// this binary side by side, so they take turns on the server instead (the process-local lock
/// `tests/xa.rs` uses for state that is not one test's to measure at once).
static SERVER: LazyLock<tokio::sync::Mutex<()>> = LazyLock::new(|| tokio::sync::Mutex::new(()));

/// `pg_lsn`'s text (`1/C298450`) as the number the transport's API uses. Text because the crate's
/// `pg_lsn` has no `tokio-postgres` type without a `with-*` feature (the same reason
/// `lazyview::target::postgres` keeps LSNs in text form).
fn pg_lsn(text: &str) -> Result<u64> {
    let (hi, lo) = text
        .split_once('/')
        .with_context(|| format!("not a pg_lsn: `{text}`"))?;
    let hi = u64::from_str_radix(hi, 16).with_context(|| format!("bad pg_lsn: `{text}`"))?;
    let lo = u64::from_str_radix(lo, 16).with_context(|| format!("bad pg_lsn: `{text}`"))?;
    Ok((hi << 32) | lo)
}

/// The slot's `confirmed_flush_lsn`, or `None` when the slot is not there. `try_get` and an exact
/// `Option<String>`: the column is `pg_lsn`, which really is NULL until a slot reaches its
/// consistent point, and `Row::get` would panic there — crashing the suite instead of failing a leg.
async fn confirmed_flush(admin: &Client, slot: &str) -> Result<Option<u64>> {
    let row = admin
        .query_opt(
            "SELECT confirmed_flush_lsn::text FROM pg_catalog.pg_replication_slots \
             WHERE slot_name = $1",
            &[&slot.to_string()],
        )
        .await
        .with_context(|| format!("reading pg_replication_slots for `{slot}`"))?;
    let Some(row) = row else { return Ok(None) };
    let text: Option<String> = row
        .try_get(0)
        .with_context(|| format!("reading confirmed_flush_lsn of `{slot}`"))?;
    text.map(|t| pg_lsn(&t)).transpose()
}

/// Where the server says its WAL ends right now, as the same number the reader reports. Qualified
/// with `pg_catalog.` like every catalog read of this family, and read with `try_get` into an
/// `Option<String>` because `pg_current_wal_flush_lsn()` answers NULL on a standby — which must fail
/// this leg with a message rather than panic it.
async fn current_wal_flush(admin: &Client) -> Result<u64> {
    let row = admin
        .query_one("SELECT pg_catalog.pg_current_wal_flush_lsn()::text", &[])
        .await
        .context("reading pg_current_wal_flush_lsn")?;
    let text: Option<String> = row
        .try_get(0)
        .context("pg_current_wal_flush_lsn()::text (nullable: NULL on a standby)")?;
    let text =
        text.context("pg_current_wal_flush_lsn() answered NULL: this server is not a writer")?;
    pg_lsn(&text)
}

/// What `pg_settings` says about `max_slot_wal_keep_size` on one session: the two text columns the
/// byte count is made of, plus the two that say where the value came from and what kind of setting
/// it is. Every column is read as the nullable `text` it is, with `try_get`.
struct KeepSizeRow {
    setting: Option<String>,
    unit: Option<String>,
    context: Option<String>,
    source: Option<String>,
}

impl KeepSizeRow {
    /// The bound in bytes, by this leg's OWN parse — deliberately spelled out again instead of
    /// calling the reader's [`lazyview::pgsrc::slot::keep_size_bytes`]: a change to that parse must
    /// not be able to move both sides of the leg's comparison together.
    fn bytes(&self) -> Result<Option<u64>> {
        let Some(setting) = self.setting.as_deref() else {
            return Ok(None);
        };
        let text = setting.trim();
        if text.is_empty() || text == "-1" {
            return Ok(None);
        }
        let digits = text
            .find(|c: char| !c.is_ascii_digit())
            .unwrap_or(text.len());
        let value: u64 = text[..digits]
            .parse()
            .with_context(|| format!("max_slot_wal_keep_size `{setting}` is not a number"))?;
        let suffix = text[digits..].trim();
        let scale = if suffix.is_empty() {
            self.unit
                .as_deref()
                .unwrap_or("")
                .trim()
                .to_ascii_lowercase()
        } else {
            suffix.to_ascii_lowercase()
        };
        let mult: u64 = match scale.as_str() {
            "" | "b" => 1,
            "kb" => 1 << 10,
            "mb" => 1 << 20,
            "gb" => 1 << 30,
            "tb" => 1 << 40,
            "8kb" => 8 << 10,
            other => anyhow::bail!(
                "max_slot_wal_keep_size `{setting}` names the scale `{other}`, which this leg's own \
                 reader does not know either (B, kB, MB, GB, TB, 8kB)"
            ),
        };
        value
            .checked_mul(mult)
            .with_context(|| format!("max_slot_wal_keep_size `{setting}` overflows a byte count"))
            .map(Some)
    }

    /// The whole row, for the messages and the CI log: `context` and `source` are what say whether a
    /// bound set by this leg could ever be in force, which is the difference between a leg that
    /// proves something and a leg that proves nothing.
    fn describe(&self) -> String {
        format!(
            "setting={:?} unit={:?} context={:?} source={:?}",
            self.setting, self.unit, self.context, self.source
        )
    }
}

/// The one `pg_settings` read of this setting, on `client`.
async fn keep_size_row(client: &Client) -> Result<KeepSizeRow> {
    let row = client
        .query_opt(
            "SELECT setting, unit, context, source FROM pg_catalog.pg_settings \
             WHERE name = 'max_slot_wal_keep_size'",
            &[],
        )
        .await
        .context("reading max_slot_wal_keep_size from pg_catalog.pg_settings")?;
    let Some(row) = row else {
        return Ok(KeepSizeRow {
            setting: None,
            unit: None,
            context: None,
            source: None,
        });
    };
    Ok(KeepSizeRow {
        setting: row
            .try_get(0)
            .context("pg_settings.setting (nullable text) for max_slot_wal_keep_size")?,
        unit: row
            .try_get(1)
            .context("pg_settings.unit (nullable text) for max_slot_wal_keep_size")?,
        context: row
            .try_get(2)
            .context("pg_settings.context (nullable text) for max_slot_wal_keep_size")?,
        source: row
            .try_get(3)
            .context("pg_settings.source (nullable text) for max_slot_wal_keep_size")?,
    })
}

/// What `max_slot_wal_keep_size` is on this session, in bytes, as the server prints it.
async fn server_keep_size(client: &Client) -> Result<Option<u64>> {
    keep_size_row(client).await?.bytes()
}

/// The server's own statement of how much more WAL it can keep for this slot under the bound:
/// `pg_replication_slots.safe_wal_size`, which PostgreSQL answers NULL for exactly when nothing
/// bounds the slot (`max_slot_wal_keep_size = -1`). This is the leg's proof that a bound it just set
/// is really in force where the invalidation decision gets made, and not only in a view a session
/// prints: a leg that measured a warning without this could pass while the server bounded nothing.
/// Read as text because the column is `pg_lsn`, which the driver needs a feature to type.
async fn slot_safe_wal_size(admin: &Client, slot: &str) -> Result<Option<String>> {
    let row = admin
        .query_opt(
            "SELECT safe_wal_size::text FROM pg_catalog.pg_replication_slots WHERE slot_name = $1",
            &[&slot.to_string()],
        )
        .await
        .with_context(|| format!("reading pg_replication_slots.safe_wal_size for `{slot}`"))?;
    let Some(row) = row else { return Ok(None) };
    row.try_get(0)
        .with_context(|| format!("safe_wal_size (nullable pg_lsn) of `{slot}`"))
}

/// Puts the server back the way the grid keeps it. The crossing leg needs its bound on the SERVER
/// (see its comment), and a run that left a 2 MiB bound standing would make every later slot on this
/// box invalidatable — so this runs at the leg's start (a clean slate whatever an earlier run left)
/// and the moment the measurement is over, before anything else can fail.
async fn reset_keep_size(admin: &Client) {
    admin
        .batch_execute("ALTER SYSTEM RESET max_slot_wal_keep_size")
        .await
        .expect("the leg's bound is taken off the server again (ALTER SYSTEM RESET)");
    admin
        .batch_execute("SELECT pg_catalog.pg_reload_conf()")
        .await
        .expect("the server re-reads its file so the reset reaches the processes that enforce it");
}

/// Drops the slot, retrying while the server still calls it `active`: a walsender told to stop can
/// outlive [`PgReader::close`], and PostgreSQL refuses to drop an active slot.
async fn drop_slot(admin: &Client, slot: &str) -> Result<()> {
    wait_until(
        &format!("the slot `{slot}` to be droppable"),
        SERVER_DEADLINE,
        || {
            let admin = &admin;
            let slot = slot.to_string();
            async move {
                Ok(admin
                    .query("SELECT pg_catalog.pg_drop_replication_slot($1)", &[&slot])
                    .await
                    .is_ok())
            }
        },
    )
    .await
}

/// The reader this leg streams with: both sessions on `dsn`, the slot named for `instance`, and an
/// ack that reaches the server inside the leg's waits.
async fn open_reader(dsn: &str, instance: &str, publication: &str) -> PgReader {
    PgReader::connect(&Config {
        dsn,
        instance_id: instance,
        publication,
        connect_timeout: Duration::from_secs(10),
        status_interval: STATUS_INTERVAL,
        resume_from: ResumeFrom::FirstStream,
    })
    .await
    .expect("the item stream: catalog session, slot, walsender session, START_REPLICATION")
}

/// The table and the publication that publishes its inserts, named for this run.
async fn create_source(admin: &Client, tbl: &str, publication: &str) {
    admin
        .batch_execute(&format!(
            "CREATE TABLE {tbl}(id int primary key, v text); \
             CREATE PUBLICATION {publication} FOR TABLE {tbl} WITH (publish = 'insert');"
        ))
        .await
        .expect("the source table and the publication that publishes its inserts");
}

/// Drops the leg's own objects, always: the asserts come after this, so a red leg leaves no slot
/// behind retaining WAL on the shared server.
async fn drop_source(admin: &Client, tbl: &str, publication: &str) {
    admin
        .batch_execute(&format!(
            "DROP PUBLICATION IF EXISTS {publication}; DROP TABLE IF EXISTS {tbl};"
        ))
        .await
        .expect("the leg's own objects are dropped");
}

/// The `id` of the one row each leg inserts to give its slot a position to ack. The burst starts its
/// ids one past this: the table's primary key is `id`, and the two inserts are in the same table, so
/// the second one has to know about the first (the live servers caught this: `duplicate key value
/// violates unique constraint ... Key (id)=(1) already exists`).
const SEED_ID: i32 = 1;

/// The burst: [`BURST_ROWS`] rows, each carrying `value` (so the leg recognizes its own WAL) plus
/// [`ROW_PAD`] bytes of text, so the WAL it writes is a multiple of what the legs assert about. The
/// count goes over as `int4` because that is what `generate_series(1, $4)` infers for the parameter
/// when nothing else pins it, and `id` is an `int` column; the ids start one past [`SEED_ID`] for the
/// reason named there.
async fn insert_burst(admin: &Client, tbl: &str, value: &str) {
    admin
        .execute(
            &format!(
                "INSERT INTO {tbl}(id, v) SELECT $3 + g, $1 || '-' || g::text || '-' || repeat('x', \
                 $2) FROM generate_series(1, $4) g"
            ),
            &[
                &value.to_string(),
                &(ROW_PAD as i32),
                &SEED_ID,
                &(i32::try_from(BURST_ROWS).expect("the burst fits an int4 row count")),
            ],
        )
        .await
        .expect("the committed burst that moves the server's position ahead of the held ack");
}

/// What a drain of the stream saw.
struct Drain {
    /// How many items the stream handed over.
    items: usize,
    /// Whether one of them carried the leg's marker (its own row, and so its own WAL).
    saw_row: bool,
    /// The end of the commit that closed that transaction, or `None` when the stream fell silent or
    /// ended first. `None` is not a failure for the leg that measures the gap: the burst's WAL is
    /// already in the two positions the session reported, and those outlive the session.
    commit: Option<u64>,
}

/// Reads forward to the commit that closes a transaction carrying `marker`. Requiring the row is
/// what makes the position *this leg's* commit and not another session's; the rest of the stream's
/// shape (boundaries, beats, a truncate) is `pgsrc_items`' subject, not this leg's.
async fn drain_to_commit(reader: &mut PgReader, marker: &str) -> Drain {
    let mut items = 0usize;
    let mut saw_row = false;
    let deadline = Instant::now() + STREAM_DEADLINE;
    while Instant::now() < deadline {
        let item = match tokio::time::timeout(RECV_WAIT, reader.next_item()).await {
            Ok(Ok(Some(item))) => item,
            // Silence (nothing more is coming), an ended session, or an error.
            _ => {
                return Drain {
                    items,
                    saw_row,
                    commit: None,
                }
            }
        };
        items += 1;
        match item {
            PgItem::Row { data, .. } => {
                if data.len() >= marker.len()
                    && data.windows(marker.len()).any(|w| w == marker.as_bytes())
                {
                    saw_row = true;
                }
            }
            PgItem::Commit { end, .. } if saw_row => {
                return Drain {
                    items,
                    saw_row,
                    commit: Some(end),
                }
            }
            _ => {}
        }
    }
    Drain {
        items,
        saw_row,
        commit: None,
    }
}

/// [`drain_to_commit`] for a stream that is supposed to be alive and readable: the end of the leg's
/// own commit, panicked on if it never came.
async fn read_commit_with(reader: &mut PgReader, marker: &str) -> u64 {
    let d = drain_to_commit(reader, marker).await;
    match d.commit {
        Some(end) => end,
        None => panic!(
            "no commit closed a transaction carrying `{marker}` within {STREAM_DEADLINE:?}: {} \
             items read, the row was {}",
            d.items,
            if d.saw_row { "seen" } else { "not seen" }
        ),
    }
}

/// What one crossing leg watched `observe_slot` publish, one entry per flush pass.
#[derive(Default)]
struct Measures {
    /// How many passes measured the gap: the count the "one line per crossing" claim is about.
    passes: usize,
    /// The widest gap any pass published.
    widest: u64,
    /// The first gap that passed the bound, if any pass did.
    crossed: Option<u64>,
}

impl Measures {
    fn note(&mut self, lag: &SlotLag) {
        if let Some(bytes) = lag.slot_lag_bytes {
            // A pass that could not measure the gap (no ack yet, or no position from the server) is
            // not a pass that measured it, and the "one line per measurement" claim counts
            // measurements.
            self.passes += 1;
            self.widest = self.widest.max(bytes);
            if self.crossed.is_none() && bytes > KEEP_SIZE {
                self.crossed = Some(bytes);
            }
        }
    }
}

/// The lines `tracing` wrote on this thread from now until the returned guard is dropped — the shape
/// `lazyview`'s `src/otel/tests.rs` uses. `observe_slot` warns from the caller's thread (the flush
/// pass is the caller), and `#[tokio::test]` runs the leg on one thread, so this sees the leg's own
/// lines and cannot swallow another test's.
fn capture_logs() -> (Arc<Mutex<String>>, tracing::subscriber::DefaultGuard) {
    #[derive(Clone, Default)]
    struct LogLines(Arc<Mutex<String>>);
    impl Write for LogLines {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push_str(&String::from_utf8_lossy(buf));
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let cap = LogLines::default();
    let subscriber = tracing_subscriber::fmt::Subscriber::builder()
        .with_ansi(false)
        .with_writer({
            let cap = cap.clone();
            move || cap.clone()
        })
        .finish();
    (cap.0, tracing::subscriber::set_default(subscriber))
}

/// The two gauges' numbers, against the server that owns the slot: the acked position IS the slot's
/// `confirmed_flush_lsn`, the gap is measured against the server's own WAL end and grows while the
/// consumer holds its ack, and the bound the gap is warned against is the one `pg_settings` prints.
#[tokio::test]
async fn pgsrc_metrics_publishes_the_slots_positions_for_the_gauges() {
    const TEST: &str = "pgsrc_metrics_publishes_the_slots_positions_for_the_gauges";
    let Some(servers) = pg::servers_or_skip(TEST) else {
        return;
    };
    let _turn = SERVER.lock().await;
    let dsn = servers[0].base_dsn.clone();
    let admin = pg::connect(&dsn)
        .await
        .expect("admin connection to the PostgreSQL source");

    let sfx: u32 = rand::random();
    let instance = format!("metrics{sfx}");
    let tbl = format!("lvsrc_metrics_{sfx}");
    let publication = format!("lvsrc_metrics_pub_{sfx}");
    let slot = lazyview::pgsrc::slot::slot_name(&instance);
    let value = format!("row-{sfx}");
    create_source(&admin, &tbl, &publication).await;

    let mut reader = open_reader(&dsn, &instance, &publication).await;
    assert_eq!(reader.slot_name(), slot, "the slot of this instance's id");

    // --- before anything has been read: no position promised, and the bound is the server's ---
    let fresh = reader.observe_slot();
    assert_eq!(
        fresh.flush_lsn, 0,
        "a stream that has acknowledged nothing has no resume point to publish"
    );
    // And no gap either — the half the live pg17 server proved wrong before this leg ever passed.
    // With nothing acknowledged there is no resume point to measure from, so the raw difference
    // would publish the server's whole WAL end (tens of megabytes on this test server, gigabytes on
    // a real one) as "the WAL this instance has not drained"; `observe_slot` warns off exactly that
    // number, so every fresh instance would have logged "PostgreSQL will invalidate the slot" before
    // it had acknowledged a single commit.
    assert!(
        fresh.slot_lag_bytes.is_none(),
        "a stream that has promised nothing published a gap of {:?} bytes: that is where the \
         server's WAL ends, not what this instance has failed to drain, and the crossing warning is \
         measured against it",
        fresh.slot_lag_bytes
    );
    let bound = server_keep_size(&admin)
        .await
        .expect("what the server itself prints for max_slot_wal_keep_size");
    assert_eq!(
        fresh.keep_size_bytes, bound,
        "the bound the reader parsed at connect is the bound the server prints, in bytes (the \
         grid's `-1` bounds nothing, and so is `None`)"
    );

    // --- one commit, acked: the reader's number and the server's are the same number ---
    admin
        .execute(
            &format!("INSERT INTO {tbl}(id, v) VALUES ($1, $2)"),
            &[&SEED_ID, &value],
        )
        .await
        .expect("the committed INSERT the stream must carry");
    let ack = read_commit_with(&mut reader, &value).await;
    // Carried is not promised. The stream has this commit's `end` in hand, and the gauge still says
    // nothing, because `flush_lsn` is the CONSUMER's promise and [`PgReader::acknowledge`] is the
    // only thing that moves it: a stream that has read WAL without committing to it keeps the resume
    // point where it was, which is what saves a restart from skipping what never reached a target.
    assert_eq!(
        reader.observe_slot().flush_lsn,
        0,
        "the stream carried a transaction up to {ack:x} and promised nothing to the server"
    );
    // The promise the flush pass makes, made the way the flush pass makes it.
    reader.acknowledge(ack);
    let just_acked = reader.observe_slot();
    assert_eq!(
        just_acked.flush_lsn, ack,
        "the flushed gauge is the position the caller acked — the commit's end — and not a position \
         the stream merely carried past"
    );

    // The server's own answer, which is what a restart resumes from: `confirmed_flush_lsn` becomes
    // exactly that number, no more and no less.
    let slot_admin = pg::connect(&dsn)
        .await
        .expect("a second admin connection, for the slot's own handle");
    let handle = Slot::named(slot_admin, &slot).expect("the name this module sent is usable");
    wait_until(
        "confirmed_flush_lsn to become the acked position",
        SERVER_DEADLINE,
        || {
            let handle = &handle;
            async move {
                Ok(handle
                    .current()
                    .await
                    .context("reading pg_replication_slots")?
                    .is_some_and(|s| s.confirmed_flush_lsn == Some(ack)))
            }
        },
    )
    .await
    .expect("the server to record the acked position as the slot's confirmed_flush_lsn");
    assert_eq!(
        confirmed_flush(&admin, &slot)
            .await
            .expect("reading the slot back"),
        Some(ack),
        "the number the gauge publishes is the number pg_replication_slots holds"
    );

    // --- the gap: the server's position, the consumer's ack, and the WAL between them ---
    let before = reader
        .observe_slot()
        .slot_lag_bytes
        .expect("the server has reported a position on a stream that just carried a commit");
    let at = current_wal_flush(&admin)
        .await
        .expect("the server's own WAL end");
    assert!(
        ack.saturating_add(before) <= at,
        "the position the reader remembered ({} bytes past {ack:x}) is ahead of where the server \
         says its WAL ends ({at:x}): the gap is measured against something other than this stream",
        before
    );
    assert!(
        at.saturating_sub(ack.saturating_add(before)) <= WAL_SLACK,
        "the position the reader remembered is only {before} bytes past an ack of {ack:x} while the \
         server is at {at:x}: more than {WAL_SLACK} bytes of WAL the messages carried and the \
         session never noticed"
    );

    // A burst the consumer has NOT acked: the server moves, the resume point does not, and the gap
    // the gauge publishes grows by what the burst cost.
    insert_burst(&admin, &tbl, &value).await;

    // The backpressure surface sees the batch arriving before the consumer takes it: the producer
    // charges what it queues, so a session that has been handed work holds bytes for its consumer.
    // Nothing in lazyview waits on this — it is the number that says *why* the gap is what it is.
    wait_until(
        "the burst to be queued behind the next item",
        SERVER_DEADLINE,
        || {
            let reader = &reader;
            async move {
                let p = reader.pending();
                anyhow::ensure!(
                    p.bytes <= p.bound,
                    "the queue holds {} bytes of a bound of {}",
                    p.bytes,
                    p.bound
                );
                Ok(p.bytes > 0)
            }
        },
    )
    .await
    .unwrap_or_else(|e| {
        panic!(
            "the server sent {BURST_ROWS} rows and the session never held a byte of them for the \
             consumer, or held more than its own bound: {e:#}"
        )
    });

    // Drained, as the flush pass would: the gap grew by the step, and the acked position is the same
    // number it was — the resume point moves only when the caller says so.
    let d = drain_to_commit(&mut reader, &value).await;
    assert!(
        d.commit.is_some(),
        "the burst never arrived as a transaction: {} items read, the row was {}",
        d.items,
        if d.saw_row { "seen" } else { "not seen" }
    );
    let after = reader.observe_slot();
    assert_eq!(
        after.flush_lsn,
        ack,
        "reading WAL does not acknowledge it: the drain took {} items up to {:x} and the gauge \
         still says {ack:x}",
        d.items,
        d.commit.unwrap_or_default()
    );
    let after_lag = after
        .slot_lag_bytes
        .expect("the stream has carried positions since the ack");
    assert!(
        after_lag >= before.saturating_add(LAG_STEP),
        "the server moved by at least the {BURST_ROWS}-row burst and the published gap moved from \
         {before} to {after_lag} bytes"
    );
    assert_eq!(
        after.keep_size_bytes, bound,
        "the bound is read once, at connect: a flush does not ask the server again"
    );

    // --- teardown first: a failure above leaves no slot holding WAL, no publication, no table ---
    let closed = reader.close().await;
    let dropped = drop_slot(&admin, &slot).await;
    closed.expect("both sessions of the reader close");
    dropped.expect("the slot is droppable once its session is gone");
    drop_source(&admin, &tbl, &publication).await;
}

/// The `max_slot_wal_keep_size` warning, on a server that really bounds the slot: the reader reads
/// the bound off `pg_settings` in bytes, says the line the first time the gap passes it, and says it
/// once however many flushes measure the same crossing.
#[tokio::test]
async fn pgsrc_metrics_warns_once_when_the_slot_crosses_max_slot_wal_keep_size() {
    const TEST: &str = "pgsrc_metrics_warns_once_when_the_slot_crosses_max_slot_wal_keep_size";
    let Some(servers) = pg::servers_or_skip(TEST) else {
        return;
    };
    let _turn = SERVER.lock().await;
    let base = servers[0].base_dsn.clone();
    let admin = pg::connect(&base)
        .await
        .expect("admin connection to the PostgreSQL source");

    let sfx: u32 = rand::random();
    let instance = format!("mwarn{sfx}");
    let tbl = format!("lvsrc_mwarn_{sfx}");
    let publication = format!("lvsrc_mwarn_pub_{sfx}");
    let slot = lazyview::pgsrc::slot::slot_name(&instance);
    let value = format!("warn-{sfx}");

    // A clean slate first, whatever an earlier run left on this server (see [`reset_keep_size`]).
    reset_keep_size(&admin).await;
    create_source(&admin, &tbl, &publication).await;

    // --- the bound, on the SERVER: the only place it can be put, and the only place it counts ---
    //
    // `max_slot_wal_keep_size` is no session setting. The live servers said so twice: the startup
    // packet's `options` gets `FATAL: parameter "max_slot_wal_keep_size" cannot be changed now`, and
    // `ALTER DATABASE ... SET` gets the same words back as an `ERROR 55P02` out of
    // `set_config_with_handle`. And the server's own value is the one that matters here, because
    // what invalidates a slot whose reserved WAL passes the bound is the process that recycles WAL
    // reading the server's configuration — so a bound only our session could see would have this leg
    // measure a warning that the server would never have had a reason to make true. `ALTER SYSTEM`
    // plus `pg_reload_conf` on the server this run owns is the honest route, and the leg is written
    // so the bound is off the server again before anything else can fail.
    admin
        .batch_execute(&format!(
            "ALTER SYSTEM SET max_slot_wal_keep_size = '{}kB'",
            KEEP_SIZE >> 10
        ))
        .await
        .expect(
            "the bound on the server (the grid's `lv` is a superuser, which is what may write \
                 the configuration file)",
        );
    admin
        .batch_execute("SELECT pg_catalog.pg_reload_conf()")
        .await
        .expect("the server re-reads its configuration file");

    // What this setting is on this major, printed BEFORE it is touched, so the run's log carries
    // `context` and `source` even if the reload below never lands: they are the record of what kind
    // of setting this is, and the evidence that `ALTER SYSTEM` is the route at all.
    let before_row = keep_size_row(&admin)
        .await
        .expect("the setting's row before this leg bounds the server");
    println!(
        "max_slot_wal_keep_size before this leg: {}",
        before_row.describe()
    );

    // A reload is asynchronous by design, so the leg waits for it on a FRESH session — one that
    // inherited nothing from before. `wait_until` is itself bounded, and its message carries what it
    // was waiting for.
    wait_until(
        "a session that never saw the old configuration to answer with the bound",
        SERVER_DEADLINE,
        || {
            let base = base.clone();
            async move {
                let fresh = pg::connect(&base).await.context("a fresh session")?;
                Ok(keep_size_row(&fresh).await?.bytes()? == Some(KEEP_SIZE))
            }
        },
    )
    .await
    .expect("the server to answer a new session with the bound this leg set");
    let fresh = pg::connect(&base)
        .await
        .expect("a fresh session, for the row this leg reports");
    let row = keep_size_row(&fresh)
        .await
        .expect("what the server itself prints for max_slot_wal_keep_size after the reload");
    println!(
        "max_slot_wal_keep_size after ALTER SYSTEM + pg_reload_conf: {}",
        row.describe()
    );
    let server_bound = row
        .bytes()
        .expect("the leg's own parse of the server's answer");
    assert_eq!(
        server_bound,
        Some(KEEP_SIZE),
        "the bound is not in force on the server, so there is nothing to cross and the warning \
         below would be measured against nothing ({})",
        row.describe()
    );

    let mut reader = open_reader(&base, &instance, &publication).await;
    let mut m = Measures::default();
    // The parse, live: `pg_settings` answers this GUC as a bare number with the scale in its own
    // column, and the reader turns that into bytes once, at connect, on its own session.
    let opened = reader.observe_slot();
    m.note(&opened);
    assert_eq!(
        opened.keep_size_bytes,
        Some(KEEP_SIZE),
        "the reader made the server's reloaded bound into these bytes"
    );

    // One commit, acked: the slot has a resume point, and everything after it is the gap. The ack is
    // this leg's own promise, and the one that decides where the gap starts
    // (`pgsrc_metrics_publishes_the_slots_positions_for_the_gauges` pins the carried-vs-acked
    // difference itself).
    admin
        .execute(
            &format!("INSERT INTO {tbl}(id, v) VALUES ($1, $2)"),
            &[&SEED_ID, &value],
        )
        .await
        .expect("the committed INSERT that gives the slot a position to ack");
    let ack = read_commit_with(&mut reader, &value).await;
    reader.acknowledge(ack);
    let at_ack = reader.observe_slot();
    m.note(&at_ack);
    assert_eq!(
        at_ack.flush_lsn, ack,
        "the crossing is measured against the acked position, so the ack has to be in place first"
    );

    // Before the crossing: the server's own proof that the bound applies to THIS slot.
    // `pg_replication_slots.safe_wal_size` is how much more WAL the server says it can keep for the
    // slot under its bound, and it is NULL exactly when nothing bounds the slot. Without this the
    // leg could have measured a warning on a server that bounded nothing, which is the vacuous pass
    // a leg like this most easily writes.
    wait_until(
        "the server to report a safe_wal_size for the slot (a bound in force on it)",
        SERVER_DEADLINE,
        || {
            let admin = &admin;
            let slot = slot.clone();
            async move { Ok(slot_safe_wal_size(admin, &slot).await?.is_some()) }
        },
    )
    .await
    .expect(
        "`pg_replication_slots.safe_wal_size` stayed NULL for this slot after the bound was set: \
         the server bounds nothing, so no crossing here could ever have been real",
    );
    let safe = slot_safe_wal_size(&admin, &slot)
        .await
        .expect("the slot's safe_wal_size, once the wait above says it is there");
    println!("slot `{slot}` safe_wal_size before the crossing: {safe:?}");

    // Then a burst past the bound, measured the way the flush pass measures it: one `observe_slot`
    // per pass. The line has to arrive once, across all of them — including the passes after the
    // server itself noticed the bound and ended the session, which is what a bound is for.
    let (cap, guard) = capture_logs();
    let taken = |cap: &Arc<Mutex<String>>| {
        cap.lock()
            .unwrap_or_else(|e| e.into_inner())
            .lines()
            .count()
    };
    insert_burst(&admin, &tbl, &value).await;
    let d = drain_to_commit(&mut reader, &value).await;
    // One `observe_slot` per pass, and a note of what THAT pass saw — the gap it measured and how
    // many log lines existed when it finished. The pairing is the point: the contract is that the
    // one WARN carries the gap of the pass that crossed, so a line appearing between two passes that
    // both say the same number, or a number in the line that no pass measured, is a real defect and
    // this is where it shows up.
    let mut passes_seen = Vec::new();
    for i in 0..FLUSHES_AFTER_DRAIN {
        let lag = reader.observe_slot();
        m.note(&lag);
        passes_seen.push(format!(
            "  pass {i}: flush_lsn={:x} gap={:?} lines_after={}",
            lag.flush_lsn,
            lag.slot_lag_bytes,
            taken(&cap)
        ));
    }
    println!(
        "burst commit {:?}, acked {ack:x}, bound {KEEP_SIZE} bytes, {} rows:\n{}",
        d.commit,
        BURST_ROWS,
        passes_seen.join("\n")
    );
    drop(guard);
    let log = cap.lock().unwrap_or_else(|e| e.into_inner()).clone();
    let (drained, widest, passes) = (d.items, m.widest, m.passes);

    // --- the server back the way it was, FIRST: the bound was on the whole server, and a run that
    // left it there would make every later slot on this box invalidatable. Then the leg's own
    // objects; the asserts come last either way. ---
    reset_keep_size(&admin).await;
    let closed = reader.close().await;
    // A session the server ended first (its own bound was passed — the very event under test) is not
    // this leg's failure; a slot that cannot be dropped, or a table left behind, is.
    if let Err(e) = closed {
        println!(
            "note: the reader's own close reported {e:#} (the server ends a session whose slot \
             passed its bound)"
        );
    }
    let dropped = drop_slot(&admin, &slot).await;
    dropped.expect("the slot is droppable once its session is gone");
    drop_source(&admin, &tbl, &publication).await;

    // --- now assert ---
    let crossed = m.crossed.unwrap_or_else(|| {
        panic!(
            "the gap never passed the bound the server was given, so there was no crossing to warn \
             about (widest measurement {widest} bytes after a {BURST_ROWS}-row burst, {drained} \
             items drained, acked {ack:x}; {})",
            row.describe()
        )
    });
    let lines: Vec<&str> = log
        .lines()
        .filter(|l| l.contains("max_slot_wal_keep_size"))
        .collect();
    assert_eq!(
        lines.len(),
        1,
        "{} passes measured a gap that passed {KEEP_SIZE} bytes (widest {widest}, {drained} items \
         drained) and produced {} lines about the bound; exactly the one warning is the contract:\n\
         {log}",
        passes,
        lines.len()
    );
    let line = lines[0];
    assert!(
        line.contains(&slot) && line.contains("WARN"),
        "the one line is not a warning naming the slot `{slot}` it is about: {line}"
    );
    assert!(
        line.contains(&crossed.to_string()),
        "the warning does not name the gap it measured ({crossed} bytes), which is the number the \
         operator compares with the bound: {line}"
    );
    assert!(
        !log.contains("is back inside"),
        "the gap came back under the bound with nobody acknowledging anything: {log}"
    );
}
