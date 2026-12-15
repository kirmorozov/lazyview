//! PostgreSQL as a SOURCE, the stream's admission and ack legs (issue #57, PR S3c): what a stream
//! does when the slot it must resume from is not the slot it expects, and what it tells the server
//! after a flush.
//!
//! Why these tests and not only the lib tests. `src/pgsrc/slot.rs`'s `mod tests` pins the four
//! verdicts and every sentence the operator reads, and it can do that without a server because they
//! are functions of a row and a number. What only a server can falsify is the two claims the whole
//! PR rests on:
//!
//! - **a refused start leaves the slot exactly as it found it.** A stop that quietly created the
//!   missing slot — which is what this reader did before S3c, S2c's "caller's half" — is the bug the
//!   contract exists to kill: the new slot starts at the server's CURRENT point, the transactions
//!   between it and the saved cursor are never delivered, and the views keep the hole while `ready`
//!   says otherwise. So every refusal here is followed by asking the SERVER, through its own catalog,
//!   whether a row appeared, whether the row's positions moved, and whether anything became active.
//!   A unit test cannot falsify any of that: it has no catalog to disagree with it.
//! - **the ack never runs ahead of the position the caller saved.** `flush_and_ack` puts the durable
//!   save between the fence and the ack; whether that ordering is real is visible only in
//!   `pg_replication_slots.confirmed_flush_lsn`, which the server sets from the status update the ack
//!   sends. So each ordering leg reads that column: a failed save must leave it where it was, a
//!   successful one must find it at exactly the position the save covered — never further.
//!
//! The third leg is the fourth verdict, the one no catalog column shows: a slot that is there, ours
//! and usable, and restored **past** the saved cursor (the state a hand-run
//! `pg_replication_slot_advance` or a drop-and-recreate leaves behind). The server's own columns call
//! that row fine; only the comparison with the saved cursor sees it, so the leg drives the real
//! advance and shows the stream refusing to start on the row a resume would have silently shortened.
//!
//! And the last is the batch the fence cannot answer for: past
//! [`lazyview::pgsrc::fence::MAX_UNACKED`] the honest answer is `Unknown` and the honest action is to
//! re-open the stream at the saved cursor, so the leg fills the batch with that many real committed
//! transactions (one `CALL` of a procedure that commits per row — the transactions have to be the
//! server's own), shows the flush refuse to ack, and then does the re-open the flag asks for to prove
//! the WAL was still there to read because nothing had been acked away.
//!
//! The negative case runs beside all of them: an ordinary kill and restart — same slot, same saved
//! position — resumes and keeps delivering. Every stop is a stop because of something specific; a
//! gate that stopped healthy restarts would be the worse bug, and `full_rebuilds` is read with a
//! control in each leg so "it never rebuilt" means the counter does move when a build is recorded.
//!
//! Gated like every other PostgreSQL-source leg: `LAZYVIEW_TEST_PG_DSNS` for the server,
//! `LAZYVIEW_TEST_REQUIRE_PG=1` to turn a missing one into a failure, and every slot is named from a
//! per-run instance id (`slot_name("str<tag><rand>")`) and dropped before the asserts, so a failed
//! leg leaves nothing retaining WAL on the shared box.

mod common;

use std::future::Ready;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{anyhow, Context, Result};
use common::{pg, wait_until};
use lazyview::metrics::Metrics;
use lazyview::pgsrc::fence::MAX_UNACKED;
use lazyview::pgsrc::slot::{cursor_text, slot_name, Slot, SlotState};
use lazyview::pgsrc::stream::{Config, PgItem, PgReader, ResumeFrom};
use lazyview::source::FenceVerdict;
use tokio_postgres::Client;

/// The bound on one `next_item`: the keepalives arrive about twice a second on these DSNs, so a
/// silence this long is a session that is not answering, not a source that is idle.
const RECV_WAIT: Duration = Duration::from_secs(20);
/// The bound on the server-side effects this leg waits for (a slot's `confirmed_flush_lsn` after an
/// ack, which needs the walsender to process the status update).
const SERVER_WAIT: Duration = Duration::from_secs(30);

/// One run's source: a published table to change, an instance id whose slot this is, and the sessions
/// to change it and to ask about it. Every leg gets a fresh suffix, so two legs of this binary — or a
/// leg of another one on the same box — can never read each other's slot.
struct Src {
    /// An ordinary session on the source database: writes the changes, drives the server functions
    /// (the operator's `pg_replication_slot_advance`), and reads the catalog back.
    admin: Client,
    /// The DSN the reader is opened on. `wal_sender_timeout=1s` through the startup packet's
    /// `options`, the setting `tests/pgsrc_items.rs` uses, so an idle walsender sends its keepalive
    /// twice a second instead of once in 30 s and a bounded wait never mistakes a quiet source for a
    /// dead one.
    dsn: String,
    instance: String,
    publication: String,
    table: String,
    /// `slot_name(&instance)`: the name the reader will use — asserted against the server rather than
    /// trusted from the same function that built it.
    slot: String,
}

impl Src {
    /// The fixture, or `None` after the harness's SKIP (which `LAZYVIEW_TEST_REQUIRE_PG=1` turns into
    /// a failure). Creates the published table; **creates no slot** — the slot is what these legs are
    /// about, so each one says which arm of the reader may reach it.
    async fn new(test: &str, tag: &str) -> Option<Self> {
        let servers = pg::servers_or_skip(test)?;
        let dsn = format!(
            "{}?options=-c%20wal_sender_timeout%3D1s",
            servers[0].base_dsn
        );
        let admin = pg::connect(&dsn)
            .await
            .expect("an ordinary session on the PostgreSQL source");
        let sfx: u32 = rand::random();
        let instance = format!("str{tag}{sfx}");
        let table = format!("lvsrc_stream_{tag}_{sfx}");
        let publication = format!("lvsrc_stream_pub_{sfx}");
        admin
            .batch_execute(&format!(
                "CREATE TABLE {table}(id bigint primary key, v text); \
                 CREATE PUBLICATION {publication} FOR TABLE {table} \
                   WITH (publish = 'insert,update,delete');"
            ))
            .await
            .expect("a published table to change");
        Some(Self {
            slot: slot_name(&instance),
            admin,
            dsn,
            instance,
            publication,
            table,
        })
    }

    /// The server's WAL segment, in bytes: what the quiet-source legs measure their distances in.
    async fn wal_segment(&self) -> u64 {
        let row = self
            .admin
            .query_one(
                "SELECT pg_catalog.pg_size_bytes(pg_catalog.current_setting('wal_segment_size'))",
                &[],
            )
            .await
            .expect("the server says how large a WAL segment is");
        let bytes: i64 = row.try_get(0).expect("pg_size_bytes answers a bigint");
        u64::try_from(bytes).expect("a size")
    }

    /// Where the server writes its next WAL record.
    async fn wal_insert(&self) -> u64 {
        let row = self
            .admin
            .query_one(
                "SELECT pg_catalog.pg_wal_lsn_diff(pg_catalog.pg_current_wal_insert_lsn(), \
                 '0/0')::bigint",
                &[],
            )
            .await
            .expect("the server says where its WAL ends");
        let at: i64 = row.try_get(0).expect("a bigint");
        u64::try_from(at).expect("an LSN below 2^63")
    }

    /// A table the publication does not publish: what the rest of a busy server writes to, and where
    /// a leg keeps what lazyview's own tables would hold.
    async fn other_table(&self) -> String {
        let other = format!("{}_other", self.table);
        self.admin
            .batch_execute(&format!(
                "CREATE TABLE {other}(id bigint primary key, n bigint); \
                 INSERT INTO {other} VALUES (0, 0);"
            ))
            .await
            .expect("a table outside the publication");
        other
    }

    /// Committed writes to `other` that fill `n` WAL segments: each round closes the segment it
    /// wrote to, so the distance is the server's own and no bulk data is needed for it.
    async fn fill_segments(&self, other: &str, n: u64) {
        for _ in 0..n {
            self.admin
                .batch_execute(&format!(
                    "UPDATE {other} SET n = n + 1 WHERE id = 0; SELECT pg_catalog.pg_switch_wal();"
                ))
                .await
                .expect("a committed write outside the publication");
        }
    }

    /// The reader's config, from this run's fixture. The publication name reaches
    /// `START_REPLICATION` unchanged, as every other pgsrc leg asserts.
    fn config(&self, resume_from: ResumeFrom) -> Config<'_> {
        Config {
            dsn: &self.dsn,
            instance_id: &self.instance,
            publication: &self.publication,
            connect_timeout: Duration::from_secs(10),
            status_interval: Duration::from_millis(200),
            resume_from,
        }
    }

    /// The slot as the server sees it, read through the product's own `Slot::current` on a session of
    /// its own. Returned, never unwrapped: every leg finishes its cleanup before its first assert.
    async fn row(&self) -> Result<Option<SlotState>> {
        let c = pg::connect(&self.dsn)
            .await
            .context("opening the session of the slot read")?;
        Slot::named(c, &self.slot)?.current().await
    }

    /// Where the server says a stream would be restored: `confirmed_flush_lsn`, `None` while the slot
    /// has confirmed nothing.
    async fn confirmed(&self) -> Option<u64> {
        self.row()
            .await
            .expect("our own slot is readable")
            .and_then(|st| st.confirmed_flush_lsn)
    }

    /// Makes the slot through the product's own create (failover-ready, this instance's name) and
    /// answers where it starts. A leg uses this instead of the reader's create arm when it has to say
    /// "the slot was there already" without also saying "and the reader made it".
    async fn create_slot(&self) -> u64 {
        let c = pg::connect(&self.dsn)
            .await
            .expect("a session to create the slot");
        Slot::named(c, &self.slot)
            .expect("the slot name is one lazyview accepts")
            .create()
            .await
            .expect("the slot is made")
    }

    /// Drops our own slot, so no leg leaves WAL pinned behind it.
    ///
    /// A closed reader is not yet a gone walsender: `close` ends our side of the connection and the
    /// server retires its backend a moment later, and `DROP REPLICATION SLOT` refuses a slot some
    /// PID is still holding (`is active for PID …`) — which would turn a green leg red for a race
    /// with the server's own teardown. So wait for the server's word (`active` false) and only then
    /// drop — on a fresh session per poll, the way the other pgsrc suites wait for a catalog row, so
    /// the poll can never read a answer its own backend cached.
    async fn drop_slot(&self) -> bool {
        let (dsn, slot) = (self.dsn.clone(), self.slot.clone());
        wait_until(
            "the server stops reporting a walsender on our slot",
            SERVER_WAIT,
            || {
                let (dsn, slot) = (dsn.clone(), slot.clone());
                async move {
                    let c = pg::connect(&dsn).await.map_err(|e| {
                        anyhow!("a session to read the slot's active column: {e:#}")
                    })?;
                    let row = c
                        .query_one(
                            "SELECT pg_catalog.count(*) FROM pg_catalog.pg_replication_slots \
                             WHERE slot_name = $1 AND active",
                            &[&slot],
                        )
                        .await
                        .map_err(|e| anyhow!("reading the slot's active column: {e:#}"))?;
                    let active: i64 = row
                        .try_get(0)
                        .map_err(|e| anyhow!("the count of active walsenders: {e:#}"))?;
                    Ok(active == 0)
                }
            },
        )
        .await
        .expect("a closed reader's walsender stops holding the slot");
        let c = pg::connect(&self.dsn)
            .await
            .expect("a session to drop the slot");
        Slot::named(c, &self.slot)
            .expect("the slot name is one lazyview accepts")
            .drop()
            .await
            .expect("our own slot drops")
    }

    /// One committed transaction of its own: the smallest thing that produces a `Begin` / row /
    /// `Commit` triple on the stream.
    async fn insert(&self, id: i64, v: &str) {
        self.admin
            .execute(
                &format!("INSERT INTO {}(id, v) VALUES ($1, $2)", self.table),
                &[&id, &v.to_string()],
            )
            .await
            .expect("a committed INSERT");
    }

    /// Moves the slot FORWARD to the server's current WAL position the way an operator does it:
    /// `pg_replication_slot_advance`. This is the trigger of the fourth verdict and the statement the
    /// operator's line names — so the leg reaches past the product for it, because the product never
    /// advances a slot and must not.
    ///
    /// Answered with where the slot IS afterwards, read back out of `pg_replication_slots`: the
    /// witness has to be the catalog the gate reads, not a value the same call printed. (And
    /// `SELECT pg_replication_slot_advance(…)` hands back ONE composite column whose fields are the
    /// function's OUT list — a leg that asked for "the second column" is asking the function's
    /// signature to stay as it liked it across 17, 18 and 19.)
    async fn advance_to_current_wal(&self) -> u64 {
        self.admin
            .execute(
                "SELECT pg_catalog.pg_replication_slot_advance($1, \
                        pg_catalog.pg_current_wal_lsn())",
                &[&self.slot],
            )
            .await
            .expect("the operator's advance of our own slot");
        self.confirmed()
            .await
            .expect("an advanced slot reports where the server restored it")
    }

    /// Commits `n` single-row transactions in ONE round trip: a procedure that commits inside its
    /// loop, which is the only way to make that many transactions without that many client waits.
    /// They are the server's own transactions — each reaches the stream as its own `Begin`, which is
    /// the point (a client-side batch would be one transaction and one xid).
    ///
    /// `synchronous_commit = off` for the session while they go in: this leg's subject is the size of
    /// the fence's batch, not what a crash costs, and 8 192 commits that each wait for a WAL flush
    /// measured twenty minutes of leg on a shared box. They still commit, still get an xid and still
    /// reach the stream — the wait that is skipped is for the flush, not for the visibility. Reset
    /// afterwards, so the rest of the leg's writes are ordinary ones.
    async fn commit_many(&self, n: i64) {
        let proc = format!("lvsrc_stream_spill_{}", self.table);
        self.admin
            .batch_execute(&format!(
                "CREATE PROCEDURE {proc}(n bigint) LANGUAGE plpgsql AS $$ \
                 BEGIN \
                   FOR i IN 1..n LOOP \
                     INSERT INTO {table} (id, v) VALUES (i, i::text); \
                     COMMIT; \
                   END LOOP; \
                 END \
                 $$; \
                 SET synchronous_commit = off;",
                table = self.table
            ))
            .await
            .expect("the procedure that commits one transaction per row");
        self.admin
            .execute(&format!("CALL {proc}($1)"), &[&n])
            .await
            .expect("the transactions are committed");
        self.admin
            .batch_execute(&format!(
                "RESET synchronous_commit; DROP PROCEDURE {proc}(bigint);"
            ))
            .await
            .expect(
                "the procedure is this leg's alone and the session is the server's default again",
            );
    }
}

/// Reads forward to the next transaction boundary and answers what it carried: the commit's position,
/// the cursor text beside it, and how many row records came between the `Begin` and it.
async fn read_commit(reader: &mut PgReader) -> (u64, String, usize) {
    let mut rows = 0;
    let started = Instant::now();
    loop {
        let item = tokio::time::timeout(RECV_WAIT, reader.next_item())
            .await
            .expect("the session answers within the recv bound")
            .expect("the stream stays readable")
            .expect("the server does not end the session on its own");
        match item {
            PgItem::Commit { end, cursor } => {
                assert!(rows > 0, "a boundary with no row record inside it: {end}");
                return (end, cursor, rows);
            }
            PgItem::Row { .. } => rows += 1,
            // A beat while waiting, or a record that cannot change a row: nothing this leg counts.
            PgItem::Heartbeat { .. } | PgItem::Other | PgItem::Truncate { .. } => {}
            PgItem::Begin { .. } => {}
        }
        assert!(
            started.elapsed() < SERVER_WAIT * 2,
            "no transaction boundary arrived within {SERVER_WAIT:?} (rows so far: {rows})"
        );
    }
}

/// The next item, within the bound every leg gives a session to answer.
async fn next(reader: &mut PgReader) -> PgItem {
    tokio::time::timeout(RECV_WAIT, reader.next_item())
        .await
        .expect("the session answers within the recv bound")
        .expect("the stream stays readable")
        .expect("the server does not end the session on its own")
}

/// A durable save that succeeds, recording what it was asked to save: the legs assert that the ack
/// named exactly the position the save covered, and this is how they know what was covered.
#[derive(Clone, Default)]
struct Saves(Arc<Mutex<Vec<u64>>>);

impl Saves {
    fn new() -> Self {
        Self(Arc::new(Mutex::new(Vec::new())))
    }
    fn taken(&self) -> Vec<u64> {
        self.0
            .lock()
            .expect("the save log is never poisoned")
            .clone()
    }
    /// The seam [`PgReader::flush_and_ack`] calls instead of the meta store.
    fn seal(&self) -> impl FnOnce(u64) -> Ready<Result<()>> {
        let cell = Arc::clone(&self.0);
        move |at| {
            cell.lock()
                .expect("the save log is never poisoned")
                .push(at);
            std::future::ready(Ok(()))
        }
    }
}

/// The counter every stop is measured against, with the control that makes a zero mean something: no
/// leg of this binary runs an engine, so without the control "0" would only say an untouched atomic
/// was never touched.
struct NoRebuild {
    m: Metrics,
    before: u64,
}

impl NoRebuild {
    fn start() -> Self {
        let m = Metrics::default();
        let before = m.snapshot().full_rebuilds;
        Self { m, before }
    }
    fn assert_still_zero(self, test: &str) {
        assert_eq!(
            self.m.snapshot().full_rebuilds,
            self.before,
            "{test}: a refused start never rebuilds a view"
        );
        Metrics::add(&self.m.full_rebuilds, 1);
        assert_eq!(
            self.m.snapshot().full_rebuilds,
            self.before + 1,
            "{test}: the counter this leg reads is live"
        );
    }
}

/// A saved cursor and no slot: the clean stop, and no slot made.
///
/// The half that needs the server is the second assert. The reader used to create the slot it could
/// not find, which turns "the DBA dropped our slot" into a stream that starts at the server's current
/// position, skips every change in between, and reports the views fresh. A refusal that leaves a row
/// behind in `pg_replication_slots` is that bug wearing a success.
#[tokio::test]
async fn pgsrc_stream_a_missing_slot_is_a_clean_stop_and_no_slot_is_made() {
    const TEST: &str = "pgsrc_stream_a_missing_slot_is_a_clean_stop_and_no_slot_is_made";
    let Some(src) = Src::new(TEST, "gone").await else {
        return;
    };
    let no_rebuild = NoRebuild::start();
    assert!(
        src.row().await.expect("the catalog is readable").is_none(),
        "the leg starts with no slot of this instance's name"
    );

    // A position the views never had: what the meta store would hold for a run that streamed before
    // and whose slot someone dropped. A plausible LSN, so the leg also shows the stop happens BEFORE
    // the protocol — a position the server would have refused is refused here, not there.
    let saved = 0x0000_0001_0000_0000u64;
    let e = PgReader::connect(&src.config(ResumeFrom::Saved(saved)))
        .await
        .err()
        .unwrap_or_else(|| panic!("no slot of our name is no stream"));
    let line = format!("{e:#}");
    for want in [
        src.slot.as_str(),
        "does not exist",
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
        "a dropped slot has no position to print:\n{line}"
    );

    // The bug this leg exists for, measured where it would happen: on the server.
    assert!(
        src.row().await.expect("the catalog is readable").is_none(),
        "a refused start created no slot: a slot made here would resume at the server's current \
         position and lose every change since the saved cursor"
    );
    no_rebuild.assert_still_zero(TEST);
}

/// The fourth verdict, on a server that really moved the slot: usable by every column, and restored
/// past the saved cursor — so the stream does not start.
///
/// The trigger is the operator's own statement (`pg_replication_slot_advance`), not a simulation, and
/// the leg asserts the two things that make this case dangerous rather than merely wrong: the server
/// sees nothing wrong with the row (`is_lost` is false, which is all a catalog-only check could ever
/// say), and the refusal names BOTH positions, because the distance between them is what the operator
/// has to judge.
#[tokio::test]
async fn pgsrc_stream_a_slot_ahead_of_the_saved_cursor_stops_and_names_both_positions() {
    const TEST: &str =
        "pgsrc_stream_a_slot_ahead_of_the_saved_cursor_stops_and_names_both_positions";
    let Some(src) = Src::new(TEST, "ahead").await else {
        return;
    };
    let no_rebuild = NoRebuild::start();
    let saved = src.create_slot().await;
    // WAL has to exist between the slot's point and the position it is advanced to, so the advance is
    // no no-op: these are the transactions a resume here would have skipped.
    src.insert(1, "before the advance").await;
    let ahead = src.advance_to_current_wal().await;
    assert!(
        ahead > saved,
        "the leg's trigger: the slot is restored at {} while the saved cursor is at {}",
        cursor_text(ahead),
        cursor_text(saved)
    );

    // What every server column says about this row: nothing is wrong with it. This assert is the
    // reason the gate needs the saved cursor and not only the catalog.
    let row = src
        .row()
        .await
        .expect("our own slot is readable")
        .expect("the slot is there");
    assert!(
        !row.is_lost(),
        "{row:?}: a slot ahead of the saved cursor is not a lost slot"
    );
    assert_eq!(row.confirmed_flush_lsn, Some(ahead));

    let e = PgReader::connect(&src.config(ResumeFrom::Saved(saved)))
        .await
        .err()
        .unwrap_or_else(|| {
            panic!("a stream that would skip the changes in between does not start")
        });
    let line = format!("{e:#}");
    for want in [
        src.slot.as_str(),
        &cursor_text(ahead),
        &cursor_text(saved),
        "lazyview stops here",
        "does not rebuild the view from scratch",
        "only ever moves a slot forward",
        "LAZYVIEW_START_MODE=rebuild",
        "lazyview never does that by itself",
    ] {
        assert!(
            line.contains(want),
            "the operator's line must carry {want}:\n{line}"
        );
    }

    // The slot is where the operator left it: the refusal neither acked it nor moved it nor opened a
    // walsender session on it (`active` is the server's word for a stream attached to the slot).
    let after = src
        .row()
        .await
        .expect("our own slot is readable")
        .expect("the slot is still there");
    assert_eq!(
        after.confirmed_flush_lsn,
        Some(ahead),
        "the stop acked nothing"
    );
    assert!(!after.active, "the stop opened no stream on the slot");

    // And the resume the same reader DOES allow, at the position the slot is really at: the stop is
    // about the gap, not about this slot being unusable in general.
    let reader = PgReader::connect(&src.config(ResumeFrom::Saved(ahead)))
        .await
        .unwrap_or_else(|e| panic!("a cursor equal to the slot's own point resumes: {e:#}"));
    assert_eq!(reader.slot_name(), src.slot);
    reader.close().await.expect("the session ends cleanly");

    assert!(
        src.drop_slot().await,
        "the leg's own slot is removed before the asserts"
    );
    no_rebuild.assert_still_zero(TEST);
}

/// Save, then ack — with the ordering read off the server rather than from the code that did it.
///
/// `flush_and_ack` sits between the engine's durable save and the slot's `confirmed_flush_lsn`, so
/// both claims the contract makes are visible in that column:
///
/// - a save that FAILS must leave it exactly where it was. That is the data-loss half: an ack that
///   ran ahead of the meta store would discard the WAL the restart needs, the gap would be permanent,
///   and the saved cursor would be the only witness;
/// - a save that succeeds moves it to exactly the position the save covered, and no further (the save
///   log says what the caller was asked to save, and the ack is asserted to name the same number).
#[tokio::test]
async fn pgsrc_stream_save_then_ack_never_acks_past_a_saved_position() {
    const TEST: &str = "pgsrc_stream_save_then_ack_never_acks_past_a_saved_position";
    let Some(src) = Src::new(TEST, "ack").await else {
        return;
    };
    let mut reader = PgReader::connect(&src.config(ResumeFrom::FirstStream))
        .await
        .expect("the first stream of a slot of this instance's name");
    assert_eq!(reader.slot_name(), src.slot);

    src.insert(1, "one transaction").await;
    let (end, cursor, rows) = read_commit(&mut reader).await;
    assert_eq!(rows, 1, "the INSERT the leg wrote reached the stream");
    assert_eq!(cursor, cursor_text(end), "one number in both forms");
    assert_eq!(
        reader.unacked().len(),
        1,
        "the transaction the stream delivered is owed a verdict"
    );
    let before = src.confirmed().await;

    // (1) The save FAILS: the flush's error travels, and the server must not have heard an ack.
    let e = reader
        .flush_and_ack(end, |_| {
            std::future::ready(Err(anyhow!("the meta store is on fire")))
        })
        .await
        .err()
        .unwrap_or_else(|| panic!("the caller's save error is handed back"));
    assert!(
        format!("{e:#}").contains("the meta store is on fire"),
        "the save's own error keeps its chain: {e:#}"
    );
    assert_eq!(
        src.confirmed().await,
        before,
        "a flush whose durable save failed never acks: the WAL of what the views do not have stays \
         where a restart can read it"
    );
    assert_eq!(
        reader.unacked().len(),
        1,
        "and the batch still owes its verdict: nothing was promised"
    );

    // (2) The save SUCCEEDS: fence first, then the save, then the ack at the saved position.
    let saves = Saves::new();
    let out = reader
        .flush_and_ack(end, saves.seal())
        .await
        .expect("the flush of a committed, visible transaction");
    assert_eq!(out.verdict, FenceVerdict::Exact, "the fence answered");
    assert_eq!(
        out.acked,
        Some(end),
        "the ack names the position the save covered"
    );
    assert!(
        !out.restart,
        "one transaction is nowhere near the batch bound"
    );
    assert_eq!(
        saves.taken(),
        vec![end],
        "and the save was asked for exactly that position"
    );
    assert!(
        reader.unacked().is_empty(),
        "the ack drains what it covered: {:?}",
        reader.unacked()
    );
    wait_until(
        "the slot reports the saved position as its confirmed_flush_lsn",
        SERVER_WAIT,
        || async { Ok(src.confirmed().await == Some(end)) },
    )
    .await
    .unwrap_or_else(|e| panic!("the server heard the ack of {}: {e:#}", cursor_text(end)));

    reader.close().await.expect("the session ends cleanly");
    assert!(src.drop_slot().await, "the leg's own slot is removed");
}

/// The negative case: an ordinary kill and restart resumes from the saved cursor and keeps delivering.
///
/// Every stop in this file is a stop because of something specific; the same code that stops those
/// must not stop this, or the fix would be the worse bug. The restart is the real thing — the session
/// closed, a new reader opened on the same slot with the position the durable save confirmed — and
/// the proof it resumed is the next transaction arriving whole.
#[tokio::test]
async fn pgsrc_stream_an_ordinary_restart_resumes_from_the_saved_cursor() {
    const TEST: &str = "pgsrc_stream_an_ordinary_restart_resumes_from_the_saved_cursor";
    let Some(src) = Src::new(TEST, "restart").await else {
        return;
    };
    let no_rebuild = NoRebuild::start();

    // First life of the stream: one transaction, fenced, saved, acked.
    let mut reader = PgReader::connect(&src.config(ResumeFrom::FirstStream))
        .await
        .expect("the first stream of a slot of this instance's name");
    src.insert(1, "first life").await;
    let (end, _, rows) = read_commit(&mut reader).await;
    assert_eq!(rows, 1);
    let saves = Saves::new();
    let out = reader
        .flush_and_ack(end, saves.seal())
        .await
        .expect("the flush of the first life");
    assert_eq!(out.acked, Some(end));
    assert_eq!(saves.taken(), vec![end]);
    // The save is what the meta store would hold on restart; read it back from the server, so the
    // resume asks for the position the slot itself agrees it confirmed.
    wait_until(
        "the slot confirms the saved position",
        SERVER_WAIT,
        || async { Ok(src.confirmed().await == Some(end)) },
    )
    .await
    .expect("the server confirms what the flush saved");
    // The kill: the session ends; the process would exit here.
    reader.close().await.expect("the session ends cleanly");

    // Second life: the same slot, the saved cursor, and the stream carries on.
    let mut again = PgReader::connect(&src.config(ResumeFrom::Saved(end)))
        .await
        .unwrap_or_else(|e| panic!("an ordinary restart resumes from its saved cursor: {e:#}"));
    assert_eq!(again.slot_name(), src.slot, "the same slot, not a new one");
    src.insert(2, "second life").await;
    let (end2, _, rows2) = read_commit(&mut again).await;
    assert_eq!(rows2, 1, "the transaction after the restart arrived whole");
    assert!(
        end2 > end,
        "the stream carried on past the saved cursor: {} -> {}",
        cursor_text(end),
        cursor_text(end2)
    );
    again
        .close()
        .await
        .expect("the second session ends cleanly");

    assert!(src.drop_slot().await, "the leg's own slot is removed");
    no_rebuild.assert_still_zero(TEST);
}

/// The crash between the durable save and the ack: the re-opened stream delivers the transaction
/// AFTER the saved cursor, not the saved one again.
///
/// The save-then-ack ordering (`flush_and_ack`, and the engine's own `persist_state` step it quotes)
/// has a failure mode on its far side that only a server can falsify. The save reached the meta store;
/// the process died before the ack, so the slot's `confirmed_flush_lsn` never moved and the WAL of
/// every transaction since is still there. Two answers are then possible, and they are not
/// equivalent:
///
/// - ask the server for nothing (a `START_REPLICATION` with no position of ours) and the stream is
///   restored at the slot's own point, so the run re-reads — and the core re-applies — every
///   transaction the views already have;
/// - ask for the saved cursor, and PostgreSQL starts the stream there: it restores at the GREATER of
///   the position it is given and the slot's own point, so the first transaction the stream carries is
///   the first one the views do not have.
///
/// The second is what `ResumeFrom::Saved` asks for, and this leg is the assert that says so — with the
/// catalog checked on the way, because a slot that was never acked is exactly the case where the
/// replay would have been invisible in it.
#[tokio::test]
async fn pgsrc_stream_a_crash_between_the_save_and_the_ack_rereads_nothing() {
    const TEST: &str = "pgsrc_stream_a_crash_between_the_save_and_the_ack_rereads_nothing";
    let Some(src) = Src::new(TEST, "crash").await else {
        return;
    };
    let no_rebuild = NoRebuild::start();
    let mut reader = PgReader::connect(&src.config(ResumeFrom::FirstStream))
        .await
        .expect("the first stream of a slot of this instance's name");
    src.insert(1, "saved, never acked").await;
    let (saved, _, rows) = read_commit(&mut reader).await;
    assert_eq!(rows, 1, "the leg's first transaction is one row");

    // THE CRASH: the position is durable here (this is what the meta store would hold), the ack never
    // happened, and the session ends — `acknowledge` is the only call that moves the server's copy and
    // this leg's whole point is that it was never made.
    let at_the_crash = src.confirmed().await;
    reader
        .close()
        .await
        .expect("the process ends with the save behind it and the ack unwritten");

    // Committed while nothing was streaming: the transaction the restart must deliver, and the one a
    // replay would bury under the transaction the views already have.
    src.insert(2, "committed during the outage").await;

    let mut again = PgReader::connect(&src.config(ResumeFrom::Saved(saved)))
        .await
        .unwrap_or_else(|e| panic!("the stream re-opens at the saved cursor: {e:#}"));
    let (first, _, rows) = read_commit(&mut again).await;
    assert_eq!(rows, 1, "and it arrives whole, as it was committed");
    assert!(
        first > saved,
        "the first transaction the re-opened stream carries is the one AFTER the saved cursor: it \
         delivered {} when {} was already saved and applied (the slot still reports {}, so the server \
         was never told anything and would have replayed from there)",
        cursor_text(first),
        cursor_text(saved),
        at_the_crash.map_or_else(|| "no position at all".to_string(), cursor_text),
    );
    assert_eq!(
        src.confirmed().await,
        at_the_crash,
        "and asking for a position moves nothing: only an ack moves the slot"
    );
    again
        .close()
        .await
        .expect("the re-opened session ends cleanly");

    assert!(src.drop_slot().await, "the leg's own slot is removed");
    no_rebuild.assert_still_zero(TEST);
}

/// A batch the fence cannot answer for is a re-opened stream, not an ack.
///
/// Past [`MAX_UNACKED`] the fence answers `Unknown` for the whole batch (judging the part it could
/// check would ack WAL for the part it could not), and `flush_and_ack` turns that into
/// `Flushed::restart`: stop reading, re-open the stream at the saved cursor. Two things are proven
/// here that only a live stream can prove:
///
/// - the flush that refused also refused to save and refused to ack (the save seam was never called,
///   the slot's position did not move), so the WAL the re-open reads is still there;
/// - and the re-open at the saved cursor really does deliver again, which is the whole point of the
///   flag: the position was never promised away, so reading the stream again from it is safe rather
///   than a hole.
///
/// The transactions are the server's own (a procedure committing per row, one round trip), because
/// the bound counts delivered transactions, not rows.
#[tokio::test]
async fn pgsrc_stream_an_unanswerable_batch_restarts_the_stream() {
    const TEST: &str = "pgsrc_stream_an_unanswerable_batch_restarts_the_stream";
    let Some(src) = Src::new(TEST, "spill").await else {
        return;
    };
    let no_rebuild = NoRebuild::start();
    let mut reader = PgReader::connect(&src.config(ResumeFrom::FirstStream))
        .await
        .expect("the first stream of a slot of this instance's name");
    // Where the server restored this stream — the slot's own point, which is also the last position
    // anything was ever SAVED here, because the flush below refuses and so saved nothing. The re-open
    // at the end of the leg goes back to exactly this number.
    let slot_point = reader.position().pos;
    // More transactions than the fence answers for, and the server's own transactions each one: a
    // procedure that commits inside its loop (a client-side batch would be one transaction with one
    // xid, and would test nothing).
    const N: usize = MAX_UNACKED + 64;
    src.commit_many(N as i64).await;

    // Read until the fence's own bound bites. The bound is the thing under test, so the wait is written
    // against what `Batch::record` actually does with it: past `MAX_UNACKED` it REFUSES the record (the
    // bounded-memory rule, the same reason the transport's queue is bounded) and marks the batch one the
    // snapshot cannot answer as a whole. So the length stops at exactly the bound while the stream goes
    // on delivering — a leg that waited for `MAX_UNACKED + 1` recorded entries was waiting for a state
    // this reader is built never to reach, and it timed out having seen 8 192 of them, which is the
    // product being right and the leg being wrong.
    let started = Instant::now();
    let mut boundary: Option<u64> = None;
    let mut delivered = 0usize;
    while delivered <= MAX_UNACKED {
        let item = tokio::time::timeout(RECV_WAIT * 3, reader.next_item())
            .await
            .expect("the stream answers")
            .expect("the stream stays readable")
            .expect("the server does not end the session");
        if let PgItem::Commit { end, .. } = item {
            boundary = Some(end);
            delivered += 1;
        }
        let (took, recorded) = (started.elapsed(), reader.unacked().len());
        assert!(
            took < SERVER_WAIT * 8,
            "the stream never delivered past the fence's bound: {delivered} transactions delivered \
             and {recorded} recorded in {took:?}"
        );
    }
    let refused = delivered - MAX_UNACKED;
    assert_eq!(
        reader.unacked().len(),
        MAX_UNACKED,
        "the batch holds the bound and nothing more: {delivered} transactions were delivered, so \
         {refused} of them were refused a record — which is exactly why no single snapshot question \
         can answer for the batch"
    );
    let recorded = reader.unacked().len();
    assert!(
        reader
            .unacked()
            .windows(2)
            .all(|w| w[0].final_lsn <= w[1].final_lsn),
        "the {recorded} recorded transactions are in stream order, oldest first"
    );
    let boundary = boundary.expect("the stream delivered a committed transaction");
    let before = src.confirmed().await;

    // The flush of a boundary inside that batch: refused, nothing saved, nothing acked, restart.
    let saves = Saves::new();
    let out = reader
        .flush_and_ack(boundary, saves.seal())
        .await
        .expect("an unanswerable batch is a verdict, never an Err that reads as a dead stream");
    assert_eq!(
        out.verdict,
        FenceVerdict::Unknown,
        "the fence answers for none of it"
    );
    assert_eq!(out.acked, None, "and an unanswerable batch is never acked");
    assert!(
        out.restart,
        "the answer to a batch past the bound is to re-read the stream"
    );
    assert!(
        saves.taken().is_empty(),
        "the refused flush did not save either: {:?}",
        saves.taken()
    );
    assert_eq!(
        src.confirmed().await,
        before,
        "the slot kept the WAL the re-open is about to read"
    );

    // And the re-open the flag asks for works — at the position that was REALLY saved. In this leg that
    // is the slot's own point: the refused flush saved nothing, so nothing past `slot_point` is durable
    // and the stream has to be re-read from there. (Re-opening at `boundary` — the position the refused
    // flush was *asked* for — would prove the opposite of what this leg is about: that position never
    // reached the meta store, and asking the server for it, which PostgreSQL honours when it is ahead of
    // the slot's, would skip the very batch whose WAL the leg is proving is still there.)
    reader.close().await.expect("the session ends cleanly");
    let mut again = PgReader::connect(&src.config(ResumeFrom::Saved(slot_point)))
        .await
        .unwrap_or_else(|e| {
            panic!(
                "the stream re-opens at the position that was really saved ({}): {e:#}",
                cursor_text(slot_point),
            )
        });
    // ALL of the refused batch arrives again, each transaction once. That is what "nothing was promised
    // away" costs to check: the WAL is still on the server because no ack ever told it to discard any of
    // it, and a re-read that quietly lost the front of the batch would be the same bug the leg exists
    // for, wearing the other hat.
    let started = Instant::now();
    let mut replayed: Vec<u64> = Vec::with_capacity(N);
    while replayed.len() < N {
        let (at, _, _) = read_commit(&mut again).await;
        replayed.push(at);
        let took = started.elapsed();
        assert!(
            took < SERVER_WAIT * 8,
            "the re-open delivered {} of the batch's {N} transactions in {took:?}",
            replayed.len(),
        );
    }
    let (first, last) = (replayed[0], replayed[replayed.len() - 1]);
    assert!(
        replayed.windows(2).all(|w| w[0] < w[1]),
        "each of the batch's {N} transactions arrived once, oldest first: {} ends from {} to {}",
        replayed.len(),
        cursor_text(first),
        cursor_text(last),
    );
    assert_eq!(
        replayed[MAX_UNACKED], boundary,
        "and it is the same stream the refused flush had in hand: the {}th transaction ends at {}, the \
         position that flush was asked to promise",
        MAX_UNACKED + 1,
        cursor_text(boundary),
    );
    // Past the replayed batch the stream is an ordinary one: the next transaction arrives whole.
    src.insert(999_999, "after the re-open").await;
    let (end2, _, rows) = read_commit(&mut again).await;
    assert_eq!(
        rows, 1,
        "the re-opened stream delivered one row of the new transaction"
    );
    assert!(
        end2 > last,
        "delivery continued past the replayed batch: {} -> {}",
        cursor_text(last),
        cursor_text(end2),
    );
    assert_eq!(
        src.confirmed().await,
        before,
        "and a re-read stream still owes the server no promise: nothing was acked on either session"
    );
    again
        .close()
        .await
        .expect("the re-opened session ends cleanly");

    assert!(src.drop_slot().await, "the leg's own slot is removed");
    no_rebuild.assert_still_zero(TEST);
}

/// A quiet published table on a busy server does not pin the server's WAL.
///
/// Nothing this stream publishes is written, so no commit ever arrives; the server writes more than
/// two WAL segments for a table of its own. Before the idle advance the slot stayed where the stream
/// began: the server kept every segment since, until its disk was full or `max_slot_wal_keep_size`
/// invalidated the slot. Now the beats move the reader, the consumer saves and acks, and the slot
/// passes the first segment — with the ack never ahead of the save, read from the server after each.
#[tokio::test]
async fn pgsrc_stream_a_quiet_published_table_releases_the_servers_wal() {
    const TEST: &str = "pgsrc_stream_a_quiet_published_table_releases_the_servers_wal";
    let Some(src) = Src::new(TEST, "quiet").await else {
        return;
    };
    let segment = src.wal_segment().await;
    let other = src.other_table().await;
    let mut reader = PgReader::connect(&src.config(ResumeFrom::FirstStream))
        .await
        .expect("the first stream of a slot of this instance's name");
    let began = reader.position().pos;
    src.fill_segments(&other, 3).await;

    let saves = Saves::new();
    let mut saved = began;
    let started = Instant::now();
    while saved < began + 2 * segment {
        let item = next(&mut reader).await;
        assert!(
            matches!(item, PgItem::Heartbeat { .. }),
            "nothing this stream publishes was written: {item:?}"
        );
        let at = reader.position().pos;
        if at != saved {
            assert!(at >= saved + segment, "an idle step is a whole segment");
            let out = reader
                .flush_and_ack(at, saves.seal())
                .await
                .expect("an idle position is a boundary a flush may close");
            assert_eq!(out.acked, Some(at));
            saved = at;
            let confirmed = src.confirmed().await.expect("the slot has a position");
            assert!(
                confirmed <= saved,
                "the slot is at {} and only {} is saved",
                cursor_text(confirmed),
                cursor_text(saved)
            );
        }
        assert!(
            started.elapsed() < SERVER_WAIT,
            "the stream stands at {} while the server wrote three segments past {}: the slot pins \
             all of them",
            cursor_text(at),
            cursor_text(began)
        );
    }
    wait_until("the slot passes the first segment", SERVER_WAIT, || async {
        Ok(src.confirmed().await.is_some_and(|c| c >= began + segment))
    })
    .await
    .expect("the ack reaches the slot");
    let confirmed = src.confirmed().await.expect("the slot has a position");
    assert!(confirmed <= saved, "and is never ahead of the saved cursor");

    // The position is a real resume point: the gate accepts it, and the next change arrives.
    reader.close().await.expect("the session ends cleanly");
    let mut again = PgReader::connect(&src.config(ResumeFrom::Saved(saved)))
        .await
        .unwrap_or_else(|e| panic!("an idle position resumes: {e:#}"));
    src.insert(1, "the table is not quiet any more").await;
    let (end, _, rows) = read_commit(&mut again).await;
    assert!(
        rows == 1 && end > saved,
        "{rows} rows at {}",
        cursor_text(end)
    );
    again.close().await.expect("the session ends cleanly");
    assert!(src.drop_slot().await, "the leg's own slot is removed");
}

/// A transaction that is open on the server while the idle position moves past its first change loses
/// nothing when it commits: what the server sends is decided by where a transaction commits.
///
/// Both ways a run can meet it: on the stream that saw the position move, and on one opened at that
/// saved position — after a restart — where the change itself lies below the position asked for.
#[tokio::test]
async fn pgsrc_stream_an_open_transaction_survives_the_idle_position_passing_it() {
    const TEST: &str = "pgsrc_stream_an_open_transaction_survives_the_idle_position_passing_it";
    for (tag, restart) in [("open", false), ("openre", true)] {
        let Some(src) = Src::new(TEST, tag).await else {
            return;
        };
        let other = src.other_table().await;
        let mut reader = PgReader::connect(&src.config(ResumeFrom::FirstStream))
            .await
            .expect("the first stream of a slot of this instance's name");
        let writer = pg::connect(&src.dsn).await.expect("a second session");
        writer
            .batch_execute(&format!(
                "BEGIN; INSERT INTO {}(id, v) VALUES (1, 'before the idle position');",
                src.table
            ))
            .await
            .expect("a transaction with its first change written, and still open");
        let first_change = src.wal_insert().await;
        src.fill_segments(&other, 3).await;

        let saves = Saves::new();
        let mut saved = reader.position().pos;
        let started = Instant::now();
        while saved <= first_change {
            next(&mut reader).await;
            let at = reader.position().pos;
            if at != saved {
                let out = reader.flush_and_ack(at, saves.seal()).await.expect("saved");
                assert_eq!(out.acked, Some(at));
                saved = at;
            }
            assert!(
                started.elapsed() < SERVER_WAIT,
                "the idle position stands at {}, below the open transaction's change at {}",
                cursor_text(at),
                cursor_text(first_change)
            );
        }
        if restart {
            reader.close().await.expect("the session ends cleanly");
            reader = PgReader::connect(&src.config(ResumeFrom::Saved(saved)))
                .await
                .unwrap_or_else(|e| panic!("the stream re-opens at the idle position: {e:#}"));
        }
        writer
            .batch_execute(&format!(
                "INSERT INTO {}(id, v) VALUES (2, 'after it'); COMMIT;",
                src.table
            ))
            .await
            .expect("the transaction commits");
        let (end, _, rows) = read_commit(&mut reader).await;
        assert_eq!(
            rows,
            2,
            "restart {restart}: the change below the saved position {} is part of the transaction",
            cursor_text(saved)
        );
        assert!(end > saved);
        reader.close().await.expect("the session ends cleanly");
        assert!(src.drop_slot().await, "the leg's own slot is removed");
    }
}

/// A source nobody else writes to: the position is not saved again and again for the WAL of the saves.
///
/// Every save here is a committed write on the source, as it is when lazyview's own tables are there,
/// so each one moves the server's next beat. Counted, not timed: 200 beats that all stand ahead of the
/// saved position, and no save among them.
#[tokio::test]
async fn pgsrc_stream_a_save_does_not_feed_the_next_one() {
    const TEST: &str = "pgsrc_stream_a_save_does_not_feed_the_next_one";
    const BEATS: usize = 200;
    let Some(src) = Src::new(TEST, "echo").await else {
        return;
    };
    let other = src.other_table().await;
    let mut cfg = src.config(ResumeFrom::FirstStream);
    // The server answers each status update with a beat while its WAL is ahead of the ack.
    cfg.status_interval = Duration::from_millis(10);
    let mut reader = PgReader::connect(&cfg)
        .await
        .expect("the first stream of a slot of this instance's name");
    src.insert(1, "the last change before the silence").await;
    let (mut saved, _, _) = read_commit(&mut reader).await;
    let mut saves = 0usize;
    let save = |at: u64| {
        let (admin, other) = (&src.admin, &other);
        async move {
            let at = i64::try_from(at).expect("an LSN below 2^63");
            admin
                .execute(&format!("UPDATE {other} SET n = $1 WHERE id = 0"), &[&at])
                .await
                .context("the save, a committed write on the source")?;
            Ok(())
        }
    };
    reader
        .flush_and_ack(saved, save)
        .await
        .expect("the change is saved");
    let mut ahead = 0usize;
    while ahead < BEATS {
        let item = next(&mut reader).await;
        assert!(
            matches!(item, PgItem::Heartbeat { .. }),
            "nothing is written but the saves: {item:?}"
        );
        if src.wal_insert().await > saved {
            ahead += 1;
        }
        let at = reader.position().pos;
        if at != saved {
            reader.flush_and_ack(at, save).await.expect("saved");
            saved = at;
            saves += 1;
        }
    }
    assert_eq!(
        saves, 0,
        "{BEATS} beats ahead of the saved position, and nobody wrote but the saves themselves"
    );
    reader.close().await.expect("the session ends cleanly");
    assert!(src.drop_slot().await, "the leg's own slot is removed");
}

/// `next_item` dropped while it reads the catalog for a `Relation` message: the description is not
/// lost, and the rows behind it resolve.
///
/// The engine drops that call whenever a flush or a build report is ready first. The gate is a lock on
/// `pg_constraint`, the last catalog the description reads and one the walsender does not need: the
/// drop happens when the server itself reports the read waiting, not after a guessed time.
#[tokio::test]
async fn pgsrc_stream_a_dropped_read_keeps_the_relation_it_was_resolving() {
    const TEST: &str = "pgsrc_stream_a_dropped_read_keeps_the_relation_it_was_resolving";
    let Some(src) = Src::new(TEST, "drop").await else {
        return;
    };
    let mut reader = PgReader::connect(&src.config(ResumeFrom::FirstStream))
        .await
        .expect("the first stream of a slot of this instance's name");
    let waiting = "SELECT pg_catalog.count(*) FROM pg_catalog.pg_locks \
                   WHERE NOT granted AND relation = 'pg_catalog.pg_constraint'::pg_catalog.regclass";
    let watcher = pg::connect(&src.dsn)
        .await
        .expect("a session to watch from");
    // Once before the gate closes, so nothing this session still has to look up can wait behind it.
    watcher.query_one(waiting, &[]).await.expect("pg_locks");
    src.insert(1, "a row of a relation nobody described yet")
        .await;
    while !matches!(next(&mut reader).await, PgItem::Begin { .. }) {}

    let gate = pg::connect(&src.dsn)
        .await
        .expect("a session to hold the gate");
    gate.batch_execute("BEGIN; LOCK TABLE pg_catalog.pg_constraint IN ACCESS EXCLUSIVE MODE")
        .await
        .expect("the gate closes");
    let blocked = wait_until("the description's read waits", SERVER_WAIT, || async {
        let n: i64 = watcher.query_one(waiting, &[]).await?.try_get(0)?;
        Ok(n > 0)
    });
    tokio::select! {
        biased;
        item = reader.next_item() => panic!("the gate is closed and yet: {item:?}"),
        seen = blocked => seen.expect("the read reaches the gate"),
    }
    gate.batch_execute("ROLLBACK")
        .await
        .expect("the gate opens");

    let row = loop {
        match next(&mut reader).await {
            PgItem::Heartbeat { .. } => {}
            item => break item,
        }
    };
    let PgItem::Row { rel_id, .. } = &row else {
        panic!("the transaction's row comes next: {row:?}");
    };
    let table = reader
        .table(*rel_id)
        .unwrap_or_else(|e| panic!("the dropped call took the description with it: {e:#}"));
    assert_eq!(table.name, src.table);
    reader.close().await.expect("the session ends cleanly");
    assert!(src.drop_slot().await, "the leg's own slot is removed");
}
