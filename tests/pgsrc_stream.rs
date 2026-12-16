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
//! Two legs are about a backlog: more transactions than the fence's batch holds
//! ([`lazyview::pgsrc::fence::MAX_UNPROVEN`]) pass through one stream, with a consumer that flushes less
//! often than that and with one whose save does not return at all. Three more are about the opposite, a
//! stream that has nothing to deliver while its server writes WAL for others.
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
use lazyview::datum::Datum;
use lazyview::metrics::Metrics;
use lazyview::pgsrc::fence::MAX_UNPROVEN;
use lazyview::pgsrc::resume;
use lazyview::pgsrc::slot::{self, cursor_text, slot_name, Slot, SlotState};
use lazyview::pgsrc::stream::{Config, DecodedRow, PgItem, PgReader, ResumeFrom};
use lazyview::pgsrc::transport;
use lazyview::source::{FenceVerdict, Flavor};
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

    /// The server's own facts, read the way a stream reads them: the product's
    /// [`resume::server_facts`], which dials a `replication=database` session of the same kind the
    /// stream dials (same DSN reading, same startup parameters, same source-floor refusal) and asks
    /// `IDENTIFY_SYSTEM` on it. A leg uses this instead of typing the digits, so a server that
    /// answers differently than the fixture guessed cannot make a leg pass on its own guess.
    async fn facts(&self) -> resume::ServerFacts {
        let opts = transport::Options {
            connect_timeout: Duration::from_secs(10),
            status_interval: Duration::from_millis(200),
        };
        resume::server_facts(&self.dsn, &self.slot, &self.publication, &opts)
            .await
            .expect("the server answers its own identity")
    }

    /// The claim a restart makes for a position THIS server wrote: the whole cursor the meta store
    /// would hold for `at` — the LSN plus the `[g=…]` field this server's own `IDENTIFY_SYSTEM`
    /// answers, read through the product's own read (`resume::server_facts`, the same commands the
    /// stream's connect runs, on a session of the same kind). A leg that handed the reader a bare
    /// LSN would be testing a cursor shape no stream ever writes: the identity gate would stop it as
    /// `Unproven` before the slot gate it means to exercise was even asked.
    async fn claim(&self, at: u64) -> resume::Saved {
        self.facts().await.identity().saved_at(at)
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

    /// Waits until the server has let go of our slot after a reader was closed.
    ///
    /// A closed reader is not yet a gone walsender: `close` ends our side of the connection and the
    /// server retires its backend when it next looks at the socket, which takes longer the more WAL it
    /// is decoding. Until then the slot is refused (`is active for PID …`) to a `DROP REPLICATION SLOT`
    /// and to the next stream alike — which would turn a green leg red for a race with the server's own
    /// teardown. So wait for the server's word (`active` false), on a fresh session per poll, the way
    /// the other pgsrc suites wait for a catalog row, so the poll can never read an answer its own
    /// backend cached.
    async fn released(&self) {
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
    }

    /// Drops our own slot, so no leg leaves WAL pinned behind it.
    async fn drop_slot(&self) -> bool {
        self.released().await;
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
    /// `synchronous_commit = off` for the session while they go in: the subject is the size of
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
    let (end, cursor, rows) = read_commit_rows(reader).await;
    (end, cursor, rows.len())
}

/// The same wait, handing the row records back as well, so a leg can read a value out of the
/// transaction it just waited for instead of only counting it.
async fn read_commit_rows(reader: &mut PgReader) -> (u64, String, Vec<PgItem>) {
    let mut rows = Vec::new();
    let started = Instant::now();
    loop {
        let item = tokio::time::timeout(RECV_WAIT, reader.next_item())
            .await
            .expect("the session answers within the recv bound")
            .expect("the stream stays readable")
            .expect("the server does not end the session on its own");
        match item {
            PgItem::Commit { end, cursor } => {
                assert!(!rows.is_empty(), "a boundary with no row record inside it: {end}");
                return (end, cursor, rows);
            }
            PgItem::Row { .. } => rows.push(item),
            // A beat while waiting, or a record that cannot change a row: nothing this leg counts.
            PgItem::Heartbeat { .. } | PgItem::Other | PgItem::Truncate { .. } => {}
            PgItem::Begin { .. } => {}
        }
        assert!(
            started.elapsed() < SERVER_WAIT * 2,
            "no transaction boundary arrived within {SERVER_WAIT:?} (rows so far: {})",
            rows.len()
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
    let e = PgReader::connect(&src.config(ResumeFrom::Saved(src.claim(saved).await)))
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

    let e = PgReader::connect(&src.config(ResumeFrom::Saved(src.claim(saved).await)))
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
    let reader = PgReader::connect(&src.config(ResumeFrom::Saved(src.claim(ahead).await)))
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
        reader.unproven().len(),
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
    assert!(
        reader.unproven().is_empty(),
        "what the fence proved stays proven: the next flush saves and acks, and asks nothing twice"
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
    assert!(!out.restart);
    assert_eq!(
        saves.taken(),
        vec![end],
        "and the save was asked for exactly that position"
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
    src.released().await;

    // Second life: the same slot, the saved cursor, and the stream carries on.
    let mut again = PgReader::connect(&src.config(ResumeFrom::Saved(src.claim(end).await)))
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
    src.released().await;

    // Committed while nothing was streaming: the transaction the restart must deliver, and the one a
    // replay would bury under the transaction the views already have.
    src.insert(2, "committed during the outage").await;

    let mut again = PgReader::connect(&src.config(ResumeFrom::Saved(src.claim(saved).await)))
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

/// The same digit string with one digit changed: a `system_identifier` of another cluster.
///
/// Changed rather than invented, because the shape matters: the field is read as digits, and the
/// stop has to be the one that fires on *a different cluster*, not the one that fires on garbage
/// (which is the `Unproven` arm, and the next leg pins that separately).
fn another_cluster(system_identifier: &str) -> String {
    let mut digits: Vec<char> = system_identifier.chars().collect();
    let last = digits.last_mut().expect("a system_identifier is never empty");
    *last = if *last == '0' { '1' } else { '0' };
    digits.into_iter().collect()
}

/// GATE ONE, live: a saved cursor whose `[g=…]` names **another cluster** is a clean stop — while
/// the slot row beside it is perfectly usable.
///
/// This is the case the slot check cannot see and the reason the guard is not an extra: the same
/// `pg_replication_slots` row answers `Usable` here (the leg asserts exactly that, through the
/// product's own [`slot::admission`]), because a slot restored onto another server — a base backup,
/// a restored snapshot, a DSN that silently reaches a different container — keeps its name and its
/// `confirmed_flush_lsn` while none of the WAL behind the saved position exists any more. Resuming
/// on that row is a stream that starts at the slot's point, skips everything between, and leaves
/// views that report themselves fresh.
///
/// A stop has to be worth reading, so the leg checks the whole contract: one line, naming BOTH
/// digit strings and the one way out; the slot untouched in every column the stop could move; the
/// cursor not advanced; and `full_rebuilds` unmoved.
#[tokio::test]
async fn pgsrc_stream_a_cursor_naming_another_cluster_stops_and_touches_nothing() {
    const TEST: &str = "pgsrc_stream_a_cursor_naming_another_cluster_stops_and_touches_nothing";
    let Some(src) = Src::new(TEST, "other-cluster").await else {
        return;
    };
    let no_rebuild = NoRebuild::start();
    let made = src.create_slot().await;
    let before = src
        .row()
        .await
        .expect("our own slot is readable")
        .expect("the slot is there");
    // The position the slot itself would restore at: the claim is AT the slot's point, so the slot
    // half of the question is silent and only the cluster can be what stops this stream.
    let at = before
        .confirmed_flush_lsn
        .expect("a logical slot of this floor has a flush position from its create");
    assert!(
        made > 0,
        "the create answered a consistent point: {made}"
    );

    let facts = src.facts().await;
    let mut foreign = facts.identity();
    foreign.system_identifier = another_cluster(&facts.system_identifier);
    let claim = foreign.saved_at(at);

    // The half the slot gate has, answered by the product's own function on the row the server
    // printed: nothing about this slot objects. Without this line the leg could pass on a slot the
    // slot gate itself was refusing, and prove nothing about the identity check.
    assert_eq!(
        slot::admission(Some(&before), Some(at)),
        slot::ResumeVerdict::Usable,
        "the stop below must be the identity's doing: {before:?}"
    );

    let e = PgReader::connect(&src.config(ResumeFrom::Saved(claim)))
        .await
        .err()
        .expect("a cursor from another cluster is no stream");
    let line = format!("{e:#}");
    for want in [
        src.slot.as_str(),
        facts.system_identifier.as_str(),
        foreign.system_identifier.as_str(),
        "cannot be replayed",
        "LAZYVIEW_START_MODE=rebuild",
        "lazyview never does that by itself",
    ] {
        assert!(
            line.contains(want),
            "the operator's line must carry {want}:\n{line}"
        );
    }
    assert!(
        !line.contains("no cluster identity"),
        "this is the other-cluster stop, not the no-identity one: {line}"
    );

    // Nothing moved: same row, same positions, no walsender acquired, nothing created or dropped.
    let after = src
        .row()
        .await
        .expect("our own slot is still readable")
        .expect("a refused start drops no slot");
    assert_eq!(
        after.confirmed_flush_lsn, before.confirmed_flush_lsn,
        "a stop by the identity gate moves the slot nowhere: {after:?}"
    );
    assert_eq!(after.restart_lsn, before.restart_lsn, "{after:?}");
    assert!(
        !after.active,
        "a stopped stream never became the slot's active pid: {after:?}"
    );
    assert!(src.drop_slot().await, "the leg's own slot is removed");
    no_rebuild.assert_still_zero(TEST);
}

/// GATE ONE, live: a cursor that carries no identity at all is a stop that names the row which has
/// to save one — and it is a DIFFERENT line from the other-cluster stop, because the server said
/// nothing here, we did.
///
/// This is every status row written before a stream ever carried the field, and every row a human
/// edited: the position is real, the cluster it belongs to is unknown, and resuming on it would be
/// trusting a number nobody can attribute. The stop must therefore be legible as "save the identity"
/// rather than as "your cluster is wrong", and it must be a stop rather than the `GoOn` that a
/// matching identity gets.
#[tokio::test]
async fn pgsrc_stream_a_cursor_without_an_identity_stops_and_names_the_row_that_saves_it() {
    const TEST: &str =
        "pgsrc_stream_a_cursor_without_an_identity_stops_and_names_the_row_that_saves_it";
    let Some(src) = Src::new(TEST, "no-identity").await else {
        return;
    };
    let no_rebuild = NoRebuild::start();
    src.create_slot().await;
    let before = src
        .row()
        .await
        .expect("our own slot is readable")
        .expect("the slot is there");
    let at = before
        .confirmed_flush_lsn
        .expect("a logical slot of this floor has a flush position from its create");

    let unproven = resume::Saved {
        at,
        system_identifier: None,
        database: None,
        timeline: None,
    };
    // The same silence as the leg above refuses to be: nothing about the slot objects either, so the
    // stop is the missing identity's alone.
    assert_eq!(
        slot::admission(Some(&before), Some(at)),
        slot::ResumeVerdict::Usable,
        "the stop below must be the missing identity's doing: {before:?}"
    );

    let e = PgReader::connect(&src.config(ResumeFrom::Saved(unproven)))
        .await
        .err()
        .expect("a position no run can attribute to a server is no stream");
    let line = format!("{e:#}");
    for want in [
        "identity",
        "_lazyview_status",
        "binlog_cursor",
        "LAZYVIEW_START_MODE=rebuild",
        "lazyview never does that by itself",
    ] {
        assert!(
            line.contains(want),
            "the operator's line must carry {want}:\n{line}"
        );
    }
    assert!(src.drop_slot().await, "the leg's own slot is removed");
    no_rebuild.assert_still_zero(TEST);
}

/// The upgrade case, live: a cursor saved by an older build — the cluster id and the database, and
/// **no timeline at all** — resumes, and the first position this run saves carries the timeline.
///
/// This is the line between a guard and a wall. Every status row written before the timeline joined
/// the carried field looks like this, and refusing them would stop every existing deployment on an
/// upgrade for no safety at all: the identity HAS been compared, and the branch rule simply has no
/// timeline to judge — inventing one would fail every promoted server on an ordinary same-server
/// restart. So the verdict is `GoOn`, the stream starts, and the row stops looking like that at its
/// first save: the position this run persists is rendered with the timeline the session answered,
/// which is what the next restart's branch rule can judge.
#[tokio::test]
async fn pgsrc_stream_an_older_cursor_without_a_timeline_resumes() {
    const TEST: &str = "pgsrc_stream_an_older_cursor_without_a_timeline_resumes";
    let Some(src) = Src::new(TEST, "pre-timeline").await else {
        return;
    };
    let no_rebuild = NoRebuild::start();
    src.create_slot().await;
    let before = src
        .row()
        .await
        .expect("our own slot is readable")
        .expect("the slot is there");
    let at = before
        .confirmed_flush_lsn
        .expect("a logical slot of this floor has a flush position from its create");
    let facts = src.facts().await;

    // What `resume::saved` answers for an H1-era cursor text: the two facts H1 wrote, and no
    // timeline. Built as that function leaves it, so the leg tests the row shape and not a hope.
    let older = resume::Saved {
        at,
        system_identifier: Some(facts.system_identifier.clone()),
        database: Some(facts.database.clone()),
        timeline: None,
    };
    assert_eq!(
        resume::verdict(&older, &facts),
        resume::ServerIdentity::GoOn,
        "a compared identity with no timeline to judge is a resume, not an upgrade wall"
    );

    let mut reader = PgReader::connect(&src.config(ResumeFrom::Saved(older)))
        .await
        .unwrap_or_else(|e| panic!("a cursor with a matching cluster id resumes: {e:#}"));
    src.insert(1, "after the upgrade").await;
    let (end, _, rows) = read_commit(&mut reader).await;
    assert_eq!(rows, 1, "the stream delivers the transaction");

    // And the save it makes from here is not the row it started on: the same position, rendered
    // with the timeline this session answered — the fact the next restart's branch rule reads.
    let saved_text = reader.cursor_at(end);
    assert_eq!(
        saved_text,
        format!(
            "{}[g={}:{}:timeline={}]",
            cursor_text(end),
            facts.system_identifier,
            facts.database,
            facts.timeline
        ),
        "the first save after an old cursor carries the timeline, in the flavor's one grammar"
    );
    assert_eq!(
        resume::saved(&Flavor::Postgres.parse_cursor(&saved_text).expect("its own text")),
        Some(facts.identity().saved_at(end)),
        "and the guard reads that text back as the claim the stream meant to make"
    );

    reader
        .close()
        .await
        .expect("the session ends cleanly");
    src.released().await;
    assert!(src.drop_slot().await, "the leg's own slot is removed");
    no_rebuild.assert_still_zero(TEST);
}

/// The round trip the whole guard rests on, live end to end: what a stream SAVES is what its own
/// CHECK reads.
///
/// The two halves are written by different code — the save side renders a position through
/// [`resume::ClusterIdentity::cursor_text`], the check side parses it back in [`resume::saved`] and
/// judges it in [`resume::verdict`] — and a lib test that hands the check a string it wrote itself
/// proves only that the two agree with each other. Here the digits come from a server: the text is
/// the one this stream would persist, the facts are the one this server answered, the verdict is the
/// product's own, and then a second run really resumes on that text and delivers the next
/// transaction and only that one.
#[tokio::test]
async fn pgsrc_stream_a_restarted_stream_resumes_on_the_cursor_it_saved() {
    const TEST: &str = "pgsrc_stream_a_restarted_stream_resumes_on_the_cursor_it_saved";
    let Some(src) = Src::new(TEST, "round-trip").await else {
        return;
    };
    let no_rebuild = NoRebuild::start();
    let mut reader = PgReader::connect(&src.config(ResumeFrom::FirstStream))
        .await
        .expect("the first stream of a slot of this instance's name");
    src.insert(1, "before the restart").await;
    let (end, item_cursor, rows) = read_commit(&mut reader).await;
    assert_eq!(rows, 1);
    assert_eq!(
        item_cursor,
        cursor_text(end),
        "the item hands the core a bare coordinate: a carried field in a `Position::file` would \
         normalize to no position at all"
    );

    // The text this run would persist for that position, and the claim the next run reads out of it.
    let saved_text = reader.cursor_at(end);
    let facts = src.facts().await;
    assert_eq!(
        saved_text,
        format!(
            "{}[g={}:{}:timeline={}]",
            cursor_text(end),
            facts.system_identifier,
            facts.database,
            facts.timeline
        ),
        "the saved cursor names its cluster, its database and its branch, in the flavor's grammar"
    );
    let claim = resume::saved(&Flavor::Postgres.parse_cursor(&saved_text).expect("its own text"))
        .expect("a position to check");
    assert_eq!(
        claim,
        facts.identity().saved_at(end),
        "save side and check side are one claim, from the server's own digits"
    );
    assert_eq!(
        resume::verdict(&claim, &facts),
        resume::ServerIdentity::GoOn,
        "and the server that is asked to serve it agrees it wrote the position"
    );

    reader
        .close()
        .await
        .expect("the first run ends");
    src.released().await;

    // The outage: one transaction committed with nobody streaming, which the restart owes the views.
    src.insert(2, "during the outage").await;
    let confirmed_before = src.confirmed().await;
    let mut again = PgReader::connect(&src.config(ResumeFrom::Saved(claim)))
        .await
        .unwrap_or_else(|e| panic!("the stream re-opens on the cursor it saved: {e:#}"));
    let (first, _, rows) = read_commit_rows(&mut again).await;
    assert_eq!(rows.len(), 1, "the whole transaction, and only it");
    assert!(
        first > end,
        "the first transaction after the resume point is the one committed during the outage: {} \
         over the saved {}",
        cursor_text(first),
        cursor_text(end)
    );
    assert_eq!(
        row_id(&again, &rows[0]),
        2,
        "the row the outage committed is the one the views were missing"
    );
    assert_eq!(
        src.confirmed().await,
        confirmed_before,
        "resuming moves nothing: only an ack moves the slot"
    );
    again
        .close()
        .await
        .expect("the re-opened session ends cleanly");
    assert!(src.drop_slot().await, "the leg's own slot is removed");
    no_rebuild.assert_still_zero(TEST);
}

/// GATE TWO, live, the shape an operator actually causes: drop the slot, make it again, commit
/// nothing — and the resume stops naming BOTH positions.
///
/// `tests/pgsrc_stream.rs`'s other ahead-of-cursor leg reaches the same verdict with the operator's
/// own `pg_replication_slot_advance`. This one reaches it the way a slot is really recreated after
/// a loss, and it is the case that the "NULL for a fresh slot" belief used to answer wrongly: a
/// fresh logical slot is NOT without a position — the create answers its consistent point and the
/// row prints it as `confirmed_flush_lsn` the moment the statement returns (measured on pg17.12:
/// `0/30D1840`), so the recreated slot sits AHEAD of the saved cursor and every change in between
/// would be skipped in silence. Nothing needs to be committed for that to be true, which is what
/// makes this leg's setup so short.
#[tokio::test]
async fn pgsrc_stream_a_slot_dropped_and_recreated_stops_and_names_both_positions() {
    const TEST: &str = "pgsrc_stream_a_slot_dropped_and_recreated_stops_and_names_both_positions";
    let Some(src) = Src::new(TEST, "recreated").await else {
        return;
    };
    let no_rebuild = NoRebuild::start();
    let saved = src.create_slot().await;
    assert!(src.drop_slot().await, "the leg's trigger: the slot is gone");
    // Re-made, and NOTHING committed since: the new slot's restored point is its own consistent
    // point, which is ahead of the position the saved cursor claims.
    let made = src.create_slot().await;
    let row = src
        .row()
        .await
        .expect("our own slot is readable")
        .expect("the recreated slot is there");
    let restored = row
        .confirmed_flush_lsn
        .expect("a fresh logical slot of this floor answers its consistent point, not NULL");
    assert!(
        restored >= made,
        "the row prints the position the create answered: {restored:?} against {made:?}"
    );
    assert!(
        restored > saved,
        "the leg's premise: a recreated slot is restored ahead of the saved cursor ({restored} \
         against {saved}) — which is exactly what a fresh slot has a position for"
    );

    let e = PgReader::connect(&src.config(ResumeFrom::Saved(src.claim(saved).await)))
        .await
        .err()
        .expect("a resume that would silently skip the changes in between does not start");
    let line = format!("{e:#}");
    for want in [
        src.slot.as_str(),
        &cursor_text(restored),
        &cursor_text(saved),
        "PostgreSQL only ever moves a slot forward",
        "does not rebuild the view from scratch",
        "LAZYVIEW_START_MODE=rebuild",
        "lazyview never does that by itself",
    ] {
        assert!(
            line.contains(want),
            "the operator's line must carry {want}:\n{line}"
        );
    }
    let after = src
        .row()
        .await
        .expect("the recreated slot is still readable")
        .expect("the stop dropped nothing");
    assert_eq!(
        after.confirmed_flush_lsn, row.confirmed_flush_lsn,
        "a stop moves the slot nowhere: {after:?}"
    );
    assert!(
        !after.active,
        "and never became its active pid: {after:?}"
    );
    assert!(src.drop_slot().await, "the leg's own slot is removed");
    no_rebuild.assert_still_zero(TEST);
}

/// The `id` of a row this fixture wrote.
fn row_id(reader: &PgReader, item: &PgItem) -> i64 {
    let DecodedRow::Images(row) = reader.decoded_row(item).expect("a row record decodes") else {
        panic!("the fixture's rows are readable: {item:?}");
    };
    let after = row.after().expect("an INSERT has a new row");
    match after.datum(row.slot_of(0).expect("id is published"), &row.columns[0]) {
        Datum::Int(id) => id,
        other => panic!("id is a bigint: {other:?}"),
    }
}

/// A backlog of any length passes through one stream.
///
/// Three batches' worth of transactions were committed while no reader was connected — what every
/// instance meets that was down for a while on a busy source. The consumer flushes at an interval
/// longer than the batch, so the batch fills between two flushes. It used to become unanswerable
/// there: no save, no ack, and a restart at the saved cursor, where the same transactions came again,
/// for ever. Now every row arrives once and in order, no flush asks for a restart, and the ack is never
/// ahead of the save.
///
/// The transactions are the server's own (a procedure committing per row, one round trip), because the
/// bound counts transactions, not rows.
#[tokio::test]
async fn pgsrc_stream_a_long_backlog_passes_without_a_restart() {
    const TEST: &str = "pgsrc_stream_a_long_backlog_passes_without_a_restart";
    const N: i64 = 3 * MAX_UNPROVEN as i64;
    const INTERVAL: i64 = 10_000;
    let Some(src) = Src::new(TEST, "backlog").await else {
        return;
    };
    let began = src.create_slot().await;
    src.commit_many(N).await;

    let mut reader = PgReader::connect(&src.config(ResumeFrom::Saved(src.claim(began).await)))
        .await
        .expect("the stream opens at the slot's own point");
    let saves = Saves::new();
    let (mut seen, mut restarts) = (0i64, 0);
    while seen < N {
        match next(&mut reader).await {
            row @ PgItem::Row { .. } => {
                seen += 1;
                assert_eq!(
                    row_id(&reader, &row),
                    seen,
                    "every row once, in commit order"
                );
            }
            PgItem::Commit { end, .. } if seen % INTERVAL == 0 => {
                let out = reader
                    .flush_and_ack(end, saves.seal())
                    .await
                    .expect("a flush in the middle of a backlog");
                restarts += usize::from(out.restart);
                let confirmed = src.confirmed().await.expect("the slot has a position");
                let saved = saves.taken().last().copied().unwrap_or(began);
                assert!(
                    confirmed <= saved,
                    "the slot is at {} and only {} is saved",
                    cursor_text(confirmed),
                    cursor_text(saved)
                );
            }
            _ => {}
        }
    }
    let end = loop {
        if let PgItem::Commit { end, .. } = next(&mut reader).await {
            break end;
        }
    };
    let out = reader
        .flush_and_ack(end, saves.seal())
        .await
        .expect("the flush that ends the backlog");
    restarts += usize::from(out.restart);
    assert_eq!(restarts, 0, "a backlog is no reason to read it again");
    assert_eq!(
        out.acked,
        Some(end),
        "and the whole of it is saved and acked"
    );
    assert_eq!(
        saves.taken().len() as i64,
        N / INTERVAL + 1,
        "every flush saved"
    );
    reader.close().await.expect("the session ends cleanly");
    assert!(src.drop_slot().await, "the leg's own slot is removed");
}

/// A save that does not return — a target that is down, a build that holds the floor — stops neither
/// the reader nor the proof: the batch is emptied by what the server's snapshot shows, not by the ack.
///
/// The gate is an advisory lock the save's session asks for first, so the server itself holds the save
/// up. Three batches' worth of transactions arrive while it waits, and no transaction is open that
/// long: creating a slot waits for every one of them, the slots of the legs beside this one included.
#[tokio::test]
async fn pgsrc_stream_a_flush_held_open_does_not_stop_the_reader() {
    const TEST: &str = "pgsrc_stream_a_flush_held_open_does_not_stop_the_reader";
    const N: i64 = 3 * MAX_UNPROVEN as i64;
    let Some(src) = Src::new(TEST, "held").await else {
        return;
    };
    let other = src.other_table().await;
    let mut reader = PgReader::connect(&src.config(ResumeFrom::FirstStream))
        .await
        .expect("the first stream of a slot of this instance's name");
    let before = src.confirmed().await;
    src.insert(0, "the transaction of the flush that is held")
        .await;
    let (through, _, _) = read_commit(&mut reader).await;

    // The flush's own three steps, taken apart so that the stream can go on during the second.
    assert_eq!(reader.fence().await.verdict, FenceVerdict::Exact);
    let gate = pg::connect(&src.dsn)
        .await
        .expect("a session to hold the gate");
    gate.batch_execute(&format!(
        "SELECT pg_catalog.pg_advisory_lock(pg_catalog.hashtext('{other}'))"
    ))
    .await
    .expect("the gate closes");
    let saver = pg::connect(&src.dsn).await.expect("the save's session");
    let save = tokio::spawn(async move {
        let at = i64::try_from(through).expect("an LSN below 2^63");
        saver
            .batch_execute(&format!(
                "SELECT pg_catalog.pg_advisory_lock(pg_catalog.hashtext('{other}'))"
            ))
            .await?;
        saver
            .execute(&format!("UPDATE {other} SET n = $1 WHERE id = 0"), &[&at])
            .await
    });

    src.commit_many(N).await;
    let (mut seen, mut fullest, mut last) = (0i64, 0, 0);
    while last == 0 || seen < N {
        match next(&mut reader).await {
            PgItem::Begin { .. } => fullest = fullest.max(reader.unproven().len()),
            row @ PgItem::Row { .. } => {
                seen += 1;
                assert_eq!(
                    row_id(&reader, &row),
                    seen,
                    "every row once, in commit order"
                );
            }
            PgItem::Commit { end, .. } if seen == N => last = end,
            _ => {}
        }
    }
    assert_eq!(fullest, MAX_UNPROVEN, "the batch filled, and never past it");
    assert!(!save.is_finished(), "all of it arrived behind the gate");
    assert_eq!(src.confirmed().await, before, "and nothing was acked");

    gate.batch_execute("SELECT pg_catalog.pg_advisory_unlock_all()")
        .await
        .expect("the gate opens");
    let saved = save.await.expect("the save's task").expect("the save");
    assert_eq!(saved, 1, "the position is durable");
    reader.acknowledge(through);
    wait_until(
        "the held flush's ack reaches the slot",
        SERVER_WAIT,
        || async { Ok(src.confirmed().await == Some(through)) },
    )
    .await
    .expect("the ack of what was saved, and of no more");

    let out = reader
        .flush_and_ack(last, Saves::new().seal())
        .await
        .expect("the next flush takes the rest");
    assert_eq!((out.acked, out.restart), (Some(last), false));
    reader.close().await.expect("the session ends cleanly");
    assert!(src.drop_slot().await, "the leg's own slot is removed");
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
    src.released().await;
    let mut again = PgReader::connect(&src.config(ResumeFrom::Saved(src.claim(saved).await)))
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
            src.released().await;
            reader = PgReader::connect(&src.config(ResumeFrom::Saved(src.claim(saved).await)))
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

/// A quiet source: the position is not saved again and again for the WAL of the saves.
///
/// Every save here is a committed write on the source, as it is when lazyview's own tables are there,
/// so each one moves the server's next beat. Counted, not timed: 200 beats that all stand ahead of the
/// saved position, and at most one save for each whole segment the server wrote meanwhile. Alone on the
/// server that is none; the legs beside this one write segments of their own. Without the one-segment
/// step the saves feed each other: 16 to 22 of them in these 200 beats, over one or two segments.
#[tokio::test]
async fn pgsrc_stream_a_save_does_not_feed_the_next_one() {
    const TEST: &str = "pgsrc_stream_a_save_does_not_feed_the_next_one";
    const BEATS: usize = 200;
    let Some(src) = Src::new(TEST, "echo").await else {
        return;
    };
    let segment = src.wal_segment().await;
    let other = src.other_table().await;
    let mut cfg = src.config(ResumeFrom::FirstStream);
    // The server answers each status update with a beat while its WAL is ahead of the ack.
    cfg.status_interval = Duration::from_millis(10);
    let mut reader = PgReader::connect(&cfg)
        .await
        .expect("the first stream of a slot of this instance's name");
    src.insert(1, "the last change before the silence").await;
    let (mut saved, _, _) = read_commit(&mut reader).await;
    let (began, mut saves) = (saved, 0u64);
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
    let wrote = src.wal_insert().await - began;
    assert!(
        saves <= wrote / segment,
        "{saves} saves in {BEATS} beats, while the server wrote {wrote} bytes of WAL: a segment is \
         {segment}"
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
