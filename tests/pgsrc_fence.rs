//! PostgreSQL as a SOURCE, the fence leg (issue #57, PR S3a): the xid visibility fence, live.
//!
//! Why this suite and not only the lib tests: `src/pgsrc/fence.rs` reads what only the server can
//! print — its current snapshot — and judges it by a rule that is the server's. Only the server can
//! say that its snapshot does not see a transaction a second session holds open (the one state a flush
//! must never read over), that it sees it the moment that session commits, and that
//! [`Snapshot::sees`] answers as the server's own `pg_visible_in_snapshot` does, also on a cluster
//! that has used more than 2^32 transaction ids. A session which cannot be asked produces the
//! `Unknown` with the driver's error kept — never a panic, never a wait, never an `Err` that reads as
//! a dead stream.
//!
//! The live leg also closes the loop the unit tests cannot: the xids the reader records per
//! `Begin` are the ones the stream delivered — [`PgReader::unacked`] against the transaction that
//! arrived — and the ack that releases WAL is the same ack that drops those xids from the batch.
//!
//! Gated like every other PostgreSQL-source leg: the server comes from `LAZYVIEW_TEST_PG_DSNS`
//! and `LAZYVIEW_TEST_REQUIRE_PG=1` (which the CI `integration-pgsrc` job always sets) turns a
//! missing server into a failure rather than a printed SKIP. Tables, the publication and the slot
//! are named per run and everything is dropped before the asserts, so a failure leaves no slot
//! behind retaining WAL on the shared server; a second session's held-open transaction aborts
//! with its connection if a panic ever reaches that far.

mod common;

use std::time::{Duration, Instant};

use common::pg;
use lazyview::pgsrc::fence::{visibility, Batch, Outcome, Snapshot};
use lazyview::pgsrc::slot::{slot_name, Slot};
use lazyview::pgsrc::stream::{Config, PgItem, PgReader, ResumeFrom};
use lazyview::source::FenceVerdict;

/// How long one `next_item` may take before the leg calls the session dead. The DSN pins
/// `wal_sender_timeout=1s`, so keepalives arrive about twice a second and a bound this short only
/// fires on a stream that really stopped.
const RECV_WAIT: Duration = Duration::from_secs(15);
/// How long a whole transaction may take to arrive, from the moment it was committed.
const STREAM_DEADLINE: Duration = Duration::from_secs(60);
/// The bound on a server-side round trip (the fence's statements, the closed-session case).
const SERVER_DEADLINE: Duration = Duration::from_secs(30);

/// One transaction as the item layer handed it over, and what the fence later said about it —
/// kept as plain values, so every assert runs after this run's teardown (a fence verdict is
/// evidence, not a server side effect: it can be held in a variable).
#[derive(Debug, Default)]
struct Evidence {
    /// `Begin.xid` / `Begin.final_lsn` / `Commit.end` of the streamed transaction.
    xid: u32,
    final_lsn: u64,
    end: u64,
    /// What `PgReader::unacked` held for it, before the first fence.
    recorded: Vec<(u32, u64)>,
    /// The reader's own fence on the committed batch.
    reader_verdict: Option<FenceVerdict>,
    reader_err: Option<String>,
    /// The same reader fence while the second session holds a transaction open: an unrelated
    /// in-progress transaction must not contaminate a verdict about only committed work.
    reader_verdict_held: Option<FenceVerdict>,
    /// The held-open xid, as `pg_current_xact_id` printed it.
    held_xid: u32,
    /// `visibility` on the held-open xid: `NotYet` — the state a flush must not read over.
    held_verdict: Option<FenceVerdict>,
    held_err: Option<String>,
    /// The same xid after its session committed: `Exact`.
    committed_verdict: Option<FenceVerdict>,
    /// `PgReader::unacked` after the ack: empty, the batch released with the WAL.
    unacked_after_ack: usize,
}

fn outcome_of(out: &Outcome) -> (FenceVerdict, Option<String>) {
    (out.verdict, out.error.as_ref().map(|e| format!("{e:#}")))
}

/// Reads forward until a transaction closes, or the bound runs out.
async fn read_transaction(reader: &mut PgReader) -> (u32, u64, u64) {
    let mut txn = (0u32, 0u64, 0u64);
    let deadline = Instant::now() + STREAM_DEADLINE;
    while Instant::now() < deadline {
        let item = tokio::time::timeout(RECV_WAIT, reader.next_item())
            .await
            .expect("an item within the recv bound (the keepalives keep the session alive)")
            .expect("the stream alive while reading")
            .expect("an item (nobody closed the reader under this test)");
        match item {
            PgItem::Begin { xid, final_lsn } => txn = (xid, final_lsn, txn.2),
            PgItem::Commit { end, .. } => return (txn.0, txn.1, end),
            _ => {}
        }
    }
    panic!("no transaction arrived within the streaming bound");
}

/// The verdict sequence on a real server: a committed transaction is `Exact` (through
/// [`PgReader::fence`], the batch the stream itself filled), a transaction a second session holds
/// open is `NotYet` and nothing else, and the same xid is `Exact` the moment that session commits.
#[tokio::test]
async fn pgsrc_fence_committed_transactions_are_exact_and_a_held_open_one_is_not_yet() {
    const TEST: &str =
        "pgsrc_fence_committed_transactions_are_exact_and_a_held_open_one_is_not_yet";
    let Some(servers) = pg::servers_or_skip(TEST) else {
        return;
    };
    let dsn = format!(
        "{}?options=-c%20wal_sender_timeout%3D1s",
        servers[0].base_dsn
    );
    let admin = pg::connect(&dsn)
        .await
        .expect("admin connection to the PostgreSQL source");

    let sfx: u32 = rand::random();
    let instance = format!("fence{sfx}");
    let tbl = format!("lvsrc_fence_{sfx}");
    let publication = format!("lvsrc_fence_pub_{sfx}");
    let slot = slot_name(&instance);

    admin
        .batch_execute(&format!(
            "CREATE TABLE {tbl}(id int primary key, v text); \
             CREATE PUBLICATION {publication} FOR TABLE {tbl} \
               WITH (publish = 'insert,update,delete,truncate');"
        ))
        .await
        .expect("a published table for the transactions to change");

    let mut reader = PgReader::connect(&Config {
        dsn: &dsn,
        instance_id: &instance,
        publication: &publication,
        connect_timeout: Duration::from_secs(10),
        status_interval: Duration::from_millis(200),
        resume_from: ResumeFrom::FirstStream,
    })
    .await
    .expect("the item stream: catalog session, slot, walsender session, START_REPLICATION");

    let mut ev = Evidence::default();

    // --- one committed transaction: the reader's batch, then the reader's own fence ---
    admin
        .execute(
            &format!("INSERT INTO {tbl}(id, v) VALUES (1, $1)"),
            &[&"committed".to_string()],
        )
        .await
        .expect("the committed INSERT");
    let (xid, final_lsn, end) = read_transaction(&mut reader).await;
    ev.xid = xid;
    ev.final_lsn = final_lsn;
    ev.end = end;
    ev.recorded = reader
        .unacked()
        .iter()
        .map(|u| (u.xid, u.final_lsn))
        .collect();
    let (verdict, err) = outcome_of(&reader.fence().await);
    ev.reader_verdict = Some(verdict);
    ev.reader_err = err;

    // --- the held-open second session: a transaction the snapshot cannot see yet ---
    let held = pg::connect(&dsn)
        .await
        .expect("the second session, to hold a transaction open");
    held.batch_execute("BEGIN")
        .await
        .expect("BEGIN of the transaction the fence will catch in progress");
    held.execute(
        &format!("INSERT INTO {tbl}(id, v) VALUES (2, 'held open')"),
        &[],
    )
    .await
    .expect("a write, so the transaction owns a transaction id");
    let row = held
        .query_one("SELECT pg_catalog.pg_current_xact_id()::text", &[])
        .await
        .expect("the id this transaction is known by");
    // `try_get`, never `get`: the same rule the product code follows for every server row.
    let held_text: String = row.try_get(0).expect("the xid8 printed as text");
    ev.held_xid = held_text.trim().parse::<u64>().unwrap_or_else(|e| {
        panic!("`{held_text}` is not the number pg_current_xact_id prints: {e}")
    }) as u32;

    let mut batch = Batch::default();
    batch.record(ev.held_xid, end + 1);
    let held_out = tokio::time::timeout(SERVER_DEADLINE, visibility(&admin, &batch))
        .await
        .expect("asking the server does not hang: it answers or the session says it cannot");
    let (verdict, err) = outcome_of(&held_out);
    ev.held_verdict = Some(verdict);
    ev.held_err = err;
    assert!(
        !held_out.transient(),
        "a NotYet is the server's answer, not a wire failure: {:?}",
        held_out.error
    );

    // While that transaction is in progress, the reader's own batch — only the committed one —
    // still fences Exact: the verdict is about the batch asked about, never about whatever else
    // the cluster happens to have open.
    let (verdict, _) = outcome_of(&reader.fence().await);
    ev.reader_verdict_held = Some(verdict);

    // --- the commit the snapshot was waiting for: the same xid, the same question, Exact ---
    held.batch_execute("COMMIT")
        .await
        .expect("COMMIT of the held-open transaction");
    let committed = tokio::time::timeout(SERVER_DEADLINE, visibility(&admin, &batch))
        .await
        .expect("the fence answers after the commit too");
    ev.committed_verdict = Some(committed.verdict);
    assert!(
        !committed.transient(),
        "an Exact is the server's answer: {:?}",
        committed.error
    );

    // --- the ack releases both the WAL and the xids the fence owed a verdict for ---
    reader.acknowledge(end);
    ev.unacked_after_ack = reader.unacked().len();

    // --- teardown first, so a failure below leaves nothing behind ---
    let closed = reader.close().await;
    let slot_admin = pg::connect(&dsn)
        .await
        .expect("a session of its own for the slot's handle");
    let handle = Slot::named(slot_admin, &slot).expect("the name this module sent is usable");
    let dropped = handle.r#drop().await;
    let cleaned = admin
        .batch_execute(&format!(
            "DROP PUBLICATION IF EXISTS {publication}; DROP TABLE IF EXISTS {tbl};"
        ))
        .await;

    // --- now assert ---
    assert!(xid > 0 && final_lsn > 0 && end > final_lsn, "{ev:?}");
    assert_eq!(
        ev.recorded,
        vec![(xid, final_lsn)],
        "the fence's batch is the transaction the stream delivered: one Begin, its xid and where \
         its changes end, and nothing else"
    );
    assert_eq!(
        ev.reader_verdict,
        Some(FenceVerdict::Exact),
        "a committed, unacked transaction fences Exact on the real server: {:?}",
        ev.reader_err
    );
    assert!(
        ev.reader_err.is_none(),
        "an Exact carries no failure: {:?}",
        ev.reader_err
    );
    assert_eq!(
        ev.held_verdict,
        Some(FenceVerdict::NotYet),
        "a transaction the snapshot counts as in progress is NOT visible — the one state a flush \
         must not read over, caught on a real server: {:?}",
        ev.held_err
    );
    assert!(
        ev.held_err.is_none(),
        "a NotYet is an answer, not a failure: {:?}",
        ev.held_err
    );
    assert_eq!(
        ev.reader_verdict_held,
        Some(FenceVerdict::Exact),
        "the reader's committed batch answers Exact while an unrelated transaction is open: the \
         verdict is about its own xids, and acking them acks nothing about the open one"
    );
    assert_eq!(
        ev.committed_verdict,
        Some(FenceVerdict::Exact),
        "the same xid the fence refused while its session was open is Exact after the commit: \
         the snapshot moved, and the fence moves with it"
    );
    assert_eq!(
        ev.unacked_after_ack, 0,
        "the ack that released the WAL released the batch: nothing is owed a verdict twice"
    );
    closed.expect("both sessions closed cleanly");
    dropped.expect("the slot is dropped");
    cleaned.expect("the publication and the table are dropped");
}

/// The failure contract, live: a session that cannot be asked says `Unknown` with the driver's
/// error kept and classified transient — it does not panic, does not hang, and does not read as a
/// dead stream — while a batch that owes no verdict never touches the (dead) session at all.
#[tokio::test]
async fn pgsrc_fence_a_session_that_cannot_be_asked_is_unknown_not_a_failure() {
    const TEST: &str = "pgsrc_fence_a_session_that_cannot_be_asked_is_unknown_not_a_failure";
    let Some(servers) = pg::servers_or_skip(TEST) else {
        return;
    };
    // A real session, established and then abandoned: the driver's side of the socket is gone,
    // which is exactly what the fence meets when a pool session dies between flushes.
    let (client, conn) = tokio_postgres::connect(&servers[0].base_dsn, tokio_postgres::NoTls)
        .await
        .expect("a session to kill, on the source the grid serves");
    drop(conn);

    let mut batch = Batch::default();
    batch.record(1234, 100);
    let out = tokio::time::timeout(SERVER_DEADLINE, visibility(&client, &batch))
        .await
        .expect("a dead session fails the asking, it does not hang the flush");
    assert!(
        matches!(out.verdict, FenceVerdict::Unknown),
        "the server could not be asked, so the only honest verdict: {:?}",
        out.error
    );
    let is_transient = out.transient();
    let err = out
        .error
        .expect("an Unknown keeps the driver's reason for the caller's policy");
    assert!(
        format!("{err:#}").contains("the PostgreSQL xid fence"),
        "the message names the fence as its source: {err:#}"
    );
    assert!(
        is_transient,
        "a session whose socket died is the wire's fault, for the supervisor's one retry policy: \
         {err:#}"
    );

    // The empty batch on the same dead session: no verdict owed, no query issued — proved on a
    // session where any query at all would have failed.
    let idle = tokio::time::timeout(SERVER_DEADLINE, visibility(&client, &Batch::default()))
        .await
        .expect("nothing was owed, so nothing was asked of the dead session");
    assert!(
        matches!(idle.verdict, FenceVerdict::Exact) && idle.error.is_none(),
        "an idle stream costs the fence no query at all: {:?}",
        idle.error
    );
}

/// The rule is the server's: for every id around a snapshot, in the first epoch, in a later one and
/// across the boundary between two, [`Snapshot::sees`] answers from the low 32 bits what
/// `pg_visible_in_snapshot` answers from the full id. The snapshots are literals, so no cluster has to
/// be aged for it.
///
/// The control is the question as it was asked before: the low 32 bits cast to `xid8`. Past the first
/// epoch the server calls a running transaction visible then, and a flush would read the source before
/// the change is there.
#[tokio::test]
async fn pgsrc_fence_a_snapshot_sees_what_the_server_says_past_the_first_epoch() {
    const TEST: &str = "pgsrc_fence_a_snapshot_sees_what_the_server_says_past_the_first_epoch";
    let Some(servers) = pg::servers_or_skip(TEST) else {
        return;
    };
    let admin = pg::connect(&servers[0].base_dsn)
        .await
        .expect("a session on the PostgreSQL source");
    let visible = async |xid: u64, snapshot: &str| -> bool {
        admin
            .query_one(
                "SELECT pg_catalog.pg_visible_in_snapshot($1::text::xid8, $2::text::pg_snapshot)",
                &[&xid.to_string(), &snapshot],
            )
            .await
            .expect("the server judges a literal snapshot")
            .try_get(0)
            .expect("a boolean")
    };
    for (xmin, xmax, running) in [
        (1_000u64, 1_010u64, vec![1_004u64, 1_007]),
        (4_294_967_400, 4_294_967_500, vec![4_294_967_450]),
        (4_294_967_290, 4_294_967_300, vec![4_294_967_293, 4_294_967_298]),
        (12_884_901_880, 12_884_901_890, vec![12_884_901_887, 12_884_901_888]),
    ] {
        let list: Vec<String> = running.iter().map(u64::to_string).collect();
        let text = format!("{xmin}:{xmax}:{}", list.join(","));
        let ours = Snapshot::parse(&text).expect("the server's own spelling");
        for xid in xmin - 3..=xmax + 3 {
            assert_eq!(
                ours.sees(xid as u32),
                visible(xid, &text).await,
                "{text}: transaction {xid}, {} on the wire",
                xid as u32
            );
        }
        if xmin > u64::from(u32::MAX) {
            let low = running[0] & 0xFFFF_FFFF;
            assert!(
                visible(low, &text).await && !visible(running[0], &text).await,
                "{text}: the low half alone names a transaction that was over long ago"
            );
        }
    }
}
