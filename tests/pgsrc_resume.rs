//! PostgreSQL as a SOURCE, the resume guard's identity leg (issue #57, PR H3): the two
//! replication commands, live.
//!
//! Why this test and not only the lib truth table: the table pins what `verdict` does with the
//! facts it is handed, and every one of those facts so far came from a string this crate wrote.
//! Here they come from a server — `IDENTIFY_SYSTEM` and `TIMELINE_HISTORY` over a real
//! `replication=database` session opened by [`lazyview::pgsrc::resume::server_facts`], which is
//! the transport's own code path ([`lazyview::pgsrc::transport::replication_config`] and the
//! walsender client, the server-floor refusal included), and then each fact is checked against a
//! *second, ordinary* reading of the same thing from the same server:
//!
//! * `systemid` against `pg_control_system()`, on a plain SQL session — the number H2's
//!   [`lazyview::pgsrc::ha`] reads for readiness and the number H1 writes into the carried field
//!   must be the number the guard compares, or the guard compares a fact no second source
//!   confirms;
//! * `timeline` against the timeline prefix of `pg_walfile_name(pg_current_wal_lsn())` — the
//!   branch the guard reasons about, named by the server's own file naming;
//! * `xlogpos` bracketed by two readings of the server's WAL *flush* end taken around the session,
//!   so the position the guard prints is a position this server actually had. The flush end is the
//!   end `IDENTIFY_SYSTEM` answers with and the end that only moves forward; the write end
//!   `pg_current_wal_lsn()` prints is not a bound for it, because a record reaches the operating
//!   system before it reaches the platter and PostgreSQL leaves a written tail unflushed until
//!   `wal_writer_flush_after` bytes accumulate or `wal_writer_delay` passes. The leg drives that
//!   state on purpose before it opens the session ([`written_not_flushed`]), so the bracket is
//!   checked under the one condition under which the server's two ends disagree — the condition
//!   #867's red run hit by luck, 88 bytes below a write end that had not moved.
//!
//! The second leg drives the verdict on those live facts the way the wiring will: the identity the
//! server just printed goes on, a digit changed in it stops naming both sides, a saved timeline
//! above the server's stops with no branch point to name, and a cursor that carries no identity
//! stops naming the row that has to save one (`_lazyview_status.binlog_cursor`, the column
//! `lazyview::meta::postgres::save_position_sql` writes — today's cursor rows carry the cluster id
//! and database only, no timeline, which is why the branch rule has no live cursor to fire on
//! yet; see the module doc of `src/pgsrc/resume.rs`).
//!
//! Nothing is created: the slot and publication names the session opens with are per-run
//! (`lvsrc_resume_*_<rand>`) and are never made, because the identity read is two commands that
//! touch no state — and the leg asserts afterwards that no slot by the probe name exists, so a
//! guard that quietly started creating one would fail here. The one session that does write (the
//! writer behind [`written_not_flushed`]) writes inside a transaction that is rolled back, so its
//! rows and its scratch table go back the way they came and only WAL bytes are left, which is what
//! the bracket is there to be checked against. The promotion itself (the timeline
//! actually advancing) waits for the pg-ha flavors that can promote: no flavor in
//! `docker-compose.test.yml` today does, so the live history here is timeline 1's empty one and
//! the multi-entry file is pinned in the lib truth table from a recorded real promote.
//!
//! Gated like every other PostgreSQL leg: `LAZYVIEW_TEST_PG_DSNS` lists the servers, and
//! `LAZYVIEW_TEST_REQUIRE_PG=1` (which the CI `integration-pgsrc` job always sets) turns a missing
//! server into a failure instead of a printed SKIP; the leg's `PGSRC_STRICT=pgsrc_` turns a SKIP
//! into a failure too.

mod common;

use anyhow::{bail, Context, Result};
use common::pg;
use lazyview::pgsrc::resume::{self, ServerIdentity};
use lazyview::pgsrc::slot;
use lazyview::pgsrc::transport::Options;
use lazyview::source::{Cursor, Flavor};
use tokio_postgres::Client;

/// One scalar from an ordinary SQL session, as text. `try_get` into an `Option<String>` on every
/// read: `get` PANICS on a type mismatch or an unexpected NULL, and a panic here would take the
/// whole suite down instead of failing one leg (the two reads of #667 are why this crate bans
/// `get` on PostgreSQL rows).
async fn scalar(admin: &Client, sql: &str) -> Result<String> {
    let row = admin
        .query_one(sql, &[])
        .await
        .with_context(|| format!("`{sql}`"))?;
    let text: Option<String> = row
        .try_get(0)
        .with_context(|| format!("reading the answer of `{sql}`"))?;
    text.with_context(|| format!("`{sql}` answered NULL"))
}

/// `pg_lsn`'s text (`1/C298450`) as the number the guard's API uses — the same reading
/// `tests/pgsrc_transport.rs` uses, for the same reason (the crate's `pg_lsn` has no
/// `tokio-postgres` type without a `with-*` feature).
fn pg_lsn(text: &str) -> Result<u64> {
    let (hi, lo) = text
        .split_once('/')
        .with_context(|| format!("not a pg_lsn: `{text}`"))?;
    let hi = u64::from_str_radix(hi, 16).with_context(|| format!("bad pg_lsn: `{text}`"))?;
    let lo = u64::from_str_radix(lo, 16).with_context(|| format!("bad pg_lsn: `{text}`"))?;
    Ok((hi << 32) | lo)
}

/// The probe names: never created, only ridden on the session's startup parameters. The suffix is
/// per run because the servers are shared with the other legs.
fn probe_names() -> (String, String) {
    let sfx: u32 = rand::random();
    (
        format!("lvsrc_resume_slot_{sfx}"),
        format!("lvsrc_resume_pub_{sfx}"),
    )
}

/// The scratch table the WAL tail of [`written_not_flushed`] is driven through: per-run like the
/// probe names, created inside a transaction that is rolled back (and aborted by the closed
/// connection if the leg panics), so the leg still creates nothing that outlives it.
fn wal_table() -> String {
    format!("lvsrc_resume_wal_{}", rand::random::<u32>())
}

/// The two WAL ends a PostgreSQL writer keeps apart, as one session of the server itself prints
/// them. `write` is what `pg_current_wal_lsn()` answers (`GetXLogWriteRecPtr()`), the point the
/// server has handed to the operating system; `flush` is what `pg_current_wal_flush_lsn()` answers
/// (`GetFlushRecPtr()`), the point it has fsynced — and the point `IDENTIFY_SYSTEM` prints as
/// `xlogpos`. PostgreSQL's own order is `flush <= write`, and the two are one number only while
/// nothing is left written and unflushed, so a leg that brackets a flush-point answer with write
/// points is comparing two different things.
struct WalEnds {
    write: u64,
    flush: u64,
}

/// Both ends in ONE statement, so the pair is as close to one instant as the server gives it, and
/// read through `try_get` into an `Option<String>` like every other PostgreSQL read in this file
/// (`get` panics, and a panic here takes the suite down for one leg).
async fn wal_ends(admin: &Client) -> Result<WalEnds> {
    let row = admin
        .query_one(
            "select pg_catalog.pg_current_wal_lsn()::text, \
                    pg_catalog.pg_current_wal_flush_lsn()::text",
            &[],
        )
        .await
        .context("reading the server's WAL write and flush ends")?;
    let end = |col: usize, what: &str| -> Result<u64> {
        let text: Option<String> = row
            .try_get(col)
            .with_context(|| format!("reading the server's WAL {what} end"))?;
        let text =
            text.with_context(|| format!("the server answered NULL for its WAL {what} end"))?;
        pg_lsn(&text)
    };
    Ok(WalEnds {
        write: end(0, "write")?,
        flush: end(1, "flush")?,
    })
}

/// The rows one round drives, and how many rounds the leg is willing to drive: the WAL buffer of a
/// default cluster (1/32 of the 128 MB `shared_buffers` `docker-compose.test.yml` gives the pinned
/// servers, so 4 MB), with the bound 16x above it. The bound is a stall check, not a wait — the
/// loop's condition is the server's own pair of ends, and it exits the round it sees them apart.
const WAL_ROWS_PER_ROUND: i64 = 256;
const WAL_MAX_ROUNDS: u32 = 256;

/// Drive the server into the one state in which `IDENTIFY_SYSTEM` and `pg_current_wal_lsn()`
/// disagree: WAL written to the operating system and not yet flushed.
///
/// How PostgreSQL gets there by itself, and so how this gets there on purpose: a backend inserting
/// past the WAL buffer must hand the page it is about to reuse to the kernel, and it does that
/// WITHOUT a flush (`AdvanceXLInsertBuffer` calls `XLogWrite` with `WriteRqst.Flush = 0`), while the
/// background writer leaves such a tail alone until it is `wal_writer_flush_after` (1 MB) long or
/// `wal_writer_delay` (60 s) has passed since its last flush (`XLogBackgroundFlush`). So a writer
/// that inserts inside ONE transaction that is never committed leaves exactly that tail behind, and
/// the caller opens its replication session over it.
///
/// The loop's condition is the server's own two ends, read on the ADMIN session in one statement and
/// compared as the server prints them — never a row count it hoped would be enough and never the
/// clock. The reading it exits on IS the `before` bracket: the caller gets back the same three
/// catalog facts the loop last read, so the bracket is taken under `write > flush` by construction
/// rather than by hoping the tail outlives another round. Reaching the round bound without ever
/// seeing the ends apart is a failure, not a pass: a leg that never saw them apart never tested the
/// bracket that matters. Nothing is committed — the rows and the scratch table are undone by the
/// caller's `ROLLBACK` (and by the closed connection if the leg panics first), so the leg leaves no
/// state behind, only WAL.
async fn written_not_flushed(
    admin: &Client,
    writer: &Client,
    table: &str,
) -> Result<(String, u32, WalEnds)> {
    writer
        .batch_execute("begin")
        .await
        .context("opening the writer transaction that leaves a written tail behind")?;
    writer
        .execute(&format!("create table {table} (payload text)"), &[])
        .await
        .with_context(|| format!("creating the scratch table `{table}`"))?;
    let sql = format!(
        "insert into {table} (payload) select repeat('x', 1000) from generate_series(1, \
         {WAL_ROWS_PER_ROUND})"
    );
    for round in 1..=WAL_MAX_ROUNDS {
        let rows = writer
            .execute(&sql, &[])
            .await
            .with_context(|| format!("round {round} of driving WAL into the buffer"))?;
        if rows != WAL_ROWS_PER_ROUND as u64 {
            bail!(
                "round {round}: asked the server for {WAL_ROWS_PER_ROUND} rows, it wrote {rows} into \
                 `{table}`"
            );
        }
        let facts = catalog_facts(admin).await?;
        if facts.2.write > facts.2.flush {
            return Ok(facts);
        }
    }
    let (_, _, ends) = catalog_facts(admin).await?;
    bail!(
        "{} rounds of {} rows of 1 KB left the server's WAL ends together at write {} / flush {}: \
         written-not-flushed WAL never happened, so the flush bracket would prove nothing",
        WAL_MAX_ROUNDS,
        WAL_ROWS_PER_ROUND,
        ends.write,
        ends.flush,
    )
}

/// The server's own answer for the same three facts, on an ordinary SQL session: the cluster id
/// from `pg_control_system()`, the timeline as the WAL file name prints it, and both WAL ends
/// (the caller brackets the identity read between two of those).
async fn catalog_facts(admin: &Client) -> Result<(String, u32, WalEnds)> {
    let sysid = scalar(
        admin,
        "select system_identifier::text from pg_catalog.pg_control_system()",
    )
    .await
    .context("reading the cluster id from pg_control_system()")?;
    let file = scalar(admin, "select pg_walfile_name(pg_current_wal_lsn())")
        .await
        .context("reading the current WAL file name")?;
    let timeline = u32::from_str_radix(
        file.get(..8)
            .with_context(|| format!("the WAL file name `{file}` is shorter than a timeline"))?,
        16,
    )
    .with_context(|| format!("the WAL file name `{file}` does not begin with a timeline"))?;
    let ends = wal_ends(admin)
        .await
        .context("reading the current WAL ends")?;
    Ok((sysid, timeline, ends))
}

/// No slot by the probe name, and none ever made by the identity read.
async fn assert_no_slot(admin: &Client, slot: &str) -> Result<()> {
    let row = admin
        .query(
            "select count(*) from pg_replication_slots where slot_name = $1",
            &[&slot.to_string()],
        )
        .await
        .with_context(|| format!("asking pg_replication_slots about `{slot}`"))?;
    let n: Option<i64> = row
        .first()
        .context("no answer row")?
        .try_get(0)
        .with_context(|| format!("reading the slot count for `{slot}`"))?;
    assert_eq!(
        n,
        Some(0),
        "the identity read is two commands that create nothing: a slot named `{slot}` means the \
         guard started creating state it does not own"
    );
    Ok(())
}

/// The three facts `IDENTIFY_SYSTEM` / `TIMELINE_HISTORY` answer with, against the server's own
/// catalog answers for the same three things. Every assertion here is a disagreement between two
/// sessions on one server, which is exactly what a guard built on those facts cannot survive.
#[tokio::test]
async fn pgsrc_resume_identity_read_back_from_a_real_server() {
    const TEST: &str = "pgsrc_resume_identity_read_back_from_a_real_server";
    let Some(servers) = pg::servers_or_skip(TEST) else {
        return;
    };
    for server in &servers {
        let dsn = server.base_dsn.clone();
        let admin = pg::connect(&dsn)
            .await
            .expect("an ordinary SQL session on the PostgreSQL source");
        let (slot, publication) = probe_names();

        // Before the session opens: the server's own words for the same three facts, read while a
        // writer of ours holds WAL that is written and not yet flushed (see
        // [`written_not_flushed`]). The identity answer is that same flush point, so this is the
        // reading that decides whether the bracket below means anything: it is taken in the state
        // where `pg_current_wal_lsn()` is ahead of the answer #867 saw, not only in the lucky
        // state where the two ends are one number.
        let writer = pg::connect(&dsn)
            .await
            .expect("a writer session on the PostgreSQL source");
        let table = wal_table();
        let (sysid, timeline, before) = written_not_flushed(&admin, &writer, &table)
            .await
            .expect("a WAL end written and not yet flushed on the source");

        let facts = resume::server_facts(&dsn, &slot, &publication, &Options::default())
            .await
            .expect("IDENTIFY_SYSTEM and TIMELINE_HISTORY on a replication=database session");

        let (_, _, after) = catalog_facts(&admin)
            .await
            .expect("the catalog answers again");
        writer
            .batch_execute("rollback")
            .await
            .expect("the writer transaction ends the way it came");

        // 1. Who answers: the guard's number and the catalog's number are one number, printed the
        //    same way (the carried field stores this text, so a formatting difference is a stop).
        assert_eq!(
            facts.system_identifier, sysid,
            "{}: `IDENTIFY_SYSTEM`'s systemid must be `pg_control_system()`'s system_identifier",
            server.flavor
        );
        assert!(
            facts.system_identifier.bytes().all(|b| b.is_ascii_digit()),
            "{}: the cluster id is a run of digits (H1's grammar reads it as an identity only \
             then): `{}`",
            server.flavor,
            facts.system_identifier
        );
        // 2. Which branch: the answer's timeline is the one in the WAL file name the same server
        //    prints a moment later.
        assert_eq!(
            facts.timeline, timeline,
            "{}: `IDENTIFY_SYSTEM`'s timeline must be the timeline of `pg_walfile_name`",
            server.flavor
        );
        // 3. Where its WAL stands. `IDENTIFY_SYSTEM` answers with the server's WAL FLUSH point:
        //    `IdentifySystem()` in PostgreSQL's `src/backend/replication/walsender.c` prints
        //    `GetFlushRecPtr()` as its third column. So the bracket is the flush point read around
        //    the session — the same quantity, and it only moves forward, so the answer has to sit
        //    between the two readings. The WRITE point is no bound for it: `pg_current_wal_lsn()`
        //    prints `GetXLogWriteRecPtr()`, and WAL reaches the operating system before it reaches
        //    the platter and may sit there until `wal_writer_flush_after` bytes accumulate or
        //    `wal_writer_delay` passes. Bracketing this answer with the write point is what let
        //    #867 go red on a quiet server: the two write readings were one number and the answer
        //    was 88 bytes under it, which is a server in order, not a server disagreeing with
        //    itself. The tail above is what makes this line mean something — it is checked with the
        //    two ends apart, the state the old bracket could only meet by luck.
        assert!(
            before.flush <= facts.xlogpos && facts.xlogpos <= after.flush,
            "{}: xlogpos {} lies outside the server's own WAL flush end before ( {}) and after \
             ( {}) the session",
            server.flavor,
            facts.xlogpos,
            before.flush,
            after.flush
        );
        // PostgreSQL's own order at both ends of the bracket: flush is never ahead of write. Cheap
        // to check, and it is the guard against a helper that read one end twice — the pair the leg
        // reasons about has to be the pair the server prints.
        assert!(
            before.flush <= before.write && after.flush <= after.write,
            "{}: the server's WAL flush ends ({} before, {} after) are not behind its own write \
             ends ({} before, {} after): PostgreSQL's order is flush <= write, so these are not the \
             two ends this leg says they are",
            server.flavor,
            before.flush,
            after.flush,
            before.write,
            after.write
        );
        // And the state the bracket was taken in, stated where a reader can see it: the driving loop
        // returns on this pair, so a leg that quietly stopped driving says so here instead of
        // re-running #867 as a green that measured nothing.
        assert!(
            before.flush < before.write,
            "{}: the server's WAL was written to ({}) and flushed to ({}) at the same point, so the \
             tail this bracket is checked under never existed",
            server.flavor,
            before.write,
            before.flush
        );
        // The history file: timeline 1 has none and gets no command (the module sends none), and
        // any file the server does answer with has to be the list a promote writes — the file of
        // timeline T names exactly T's ancestors, each once, oldest first, each with the point
        // where it was left. Timeline NUMBERS may skip (PostgreSQL allocates the next free id from
        // the files on disk, so an abandoned promote leaves its number behind), so the assertions
        // are the shape that holds for every real file, not a contiguous 1 → 2 → … chain.
        if facts.timeline == 1 {
            assert!(
                facts.history.is_empty(),
                "{}: timeline 1 has no history file and the module asks for none: {:?}",
                server.flavor,
                facts.history
            );
        } else {
            assert!(
                !facts.history.is_empty(),
                "{}: a timeline above 1 has a history file, and the server answered without one: \
                 {:?}",
                server.flavor,
                facts.history
            );
            let mut prev = 0u32; // timeline ids start at 1, so the first ancestor clears this
            for entry in &facts.history {
                assert!(
                    entry.from > prev && entry.from < facts.timeline,
                    "{}: the file lists T's ancestors once each, older than T and oldest first: \
                     {:?}",
                    server.flavor,
                    facts.history
                );
                prev = entry.from;
                assert!(
                    !entry.reason.is_empty(),
                    "{}: every real history line ends with the server's own words: {:?}",
                    server.flavor,
                    entry
                );
            }
        }
        // The read itself created nothing on a shared server.
        assert_no_slot(&admin, &slot)
            .await
            .expect("the identity read leaves no slot behind");
        // No `pg::leg_ran` line here on purpose: scripts/ci-pgsrc-legs.sh gates this leg on the whole
        // line `test <name> ... ok`, and a print from inside the test lands between the dots and the
        // `ok`, which would read as a test that never passed. The runner already proves the flavor
        // ran — it pins LAZYVIEW_TEST_PG_DSNS to it, exports REQUIRE_PG, and the leg's
        // PGSRC_STRICT=pgsrc_ turns a skip into a failure.
    }
}

/// The guard's answers on the facts a live server printed: the identity it just said goes on; a
/// digit changed in it stops, naming both clusters and the way out; a saved timeline above the
/// server's stops with nothing to name; and a cursor that never recorded an identity stops naming
/// the row that has to save one. Positions come from the server's own `xlogpos`, so the LSN the
/// guard prints is one this server actually had.
#[tokio::test]
async fn pgsrc_resume_verdict_against_the_server_that_answered() {
    const TEST: &str = "pgsrc_resume_verdict_against_the_server_that_answered";
    let Some(servers) = pg::servers_or_skip(TEST) else {
        return;
    };
    let server = &servers[0];
    let dsn = server.base_dsn.clone();
    let admin = pg::connect(&dsn)
        .await
        .expect("an ordinary SQL session on the PostgreSQL source");
    let (slot, publication) = probe_names();

    let facts = resume::server_facts(&dsn, &slot, &publication, &Options::default())
        .await
        .expect("IDENTIFY_SYSTEM and TIMELINE_HISTORY on a replication=database session");
    let at = facts.xlogpos;
    let text = slot_text(at);

    // The cursor the engine saves today: the cluster id and the database, no timeline. The guard's
    // answer on the same server is GoOn — the slot check (#781's question) decides the position.
    let same = resume::saved(&cursor(&format!(
        "{text}[g={}:lvsrc_resume]",
        facts.system_identifier
    )))
    .expect("a position");
    assert_eq!(
        same.at, at,
        "the LSN codec round-trips the server's own position"
    );
    assert_eq!(same.timeline, None, "nothing saves a timeline today");
    assert_eq!(
        resume::verdict(&same, &facts),
        ServerIdentity::GoOn,
        "the server that printed this identity is the server the position names"
    );

    // The same position on the same timeline: still GoOn (the branch rule fires only when the
    // saved timeline differs from the answer, and even then only on a timeline the file names).
    let same_tl = resume::saved(&cursor(&format!(
        "{text}[g={}:lvsrc_resume:timeline={}]",
        facts.system_identifier, facts.timeline
    )))
    .expect("a position");
    assert_eq!(same_tl.timeline, Some(facts.timeline));
    assert_eq!(resume::verdict(&same_tl, &facts), ServerIdentity::GoOn);

    // A cluster id with one digit added is another cluster: the guard stops, and the operator's
    // line names both sides and the one way out. A slot row that looks usable changes nothing.
    let wrong = format!("{}0", facts.system_identifier);
    let other =
        resume::saved(&cursor(&format!("{text}[g={wrong}:lvsrc_resume]"))).expect("a position");
    let v = resume::verdict(&other, &facts);
    assert_eq!(
        v,
        ServerIdentity::AnotherCluster {
            saved: wrong.clone(),
            answered: facts.system_identifier.clone(),
            at,
        },
        "one digit of difference is a different cluster"
    );
    let msg = v.message();
    for want in [
        wrong.as_str(),
        facts.system_identifier.as_str(),
        text.as_str(),
        "cannot be replayed",
        "LAZYVIEW_START_MODE=rebuild",
    ] {
        assert!(msg.contains(want), "the line must contain `{want}`: {msg}");
    }
    assert!(
        !msg.contains("mark_unusable"),
        "a stop never unusables: {msg}"
    );

    // A saved timeline above the server's own: every ancestor in the answer's file was allocated
    // before T, so the file cannot name this one and there is no point to name.
    let ahead = resume::saved(&cursor(&format!(
        "{text}[g={}:lvsrc_resume:timeline={}]",
        facts.system_identifier,
        facts.timeline + 1
    )))
    .expect("a position");
    let v = resume::verdict(&ahead, &facts);
    assert_eq!(
        v,
        ServerIdentity::BranchBeyond {
            saved_timeline: facts.timeline + 1,
            answered_timeline: facts.timeline,
            at,
            branch_point: None,
        },
        "a timeline the server has never stood on is not a timeline whose WAL is here"
    );
    assert!(
        v.message().contains("LAZYVIEW_START_MODE=rebuild"),
        "the line points at the operator's way out: {}",
        v.message()
    );

    // A cursor that carries no identity at all: neither a go-on (nothing was verified) nor an
    // "another cluster" stop (the server never said that), and the line names the row that has to
    // start saving it — the fact the PR body states as today's gap.
    let bare = resume::saved(&cursor(&text)).expect("a position");
    assert_eq!(bare.system_identifier, None);
    let v = resume::verdict(&bare, &facts);
    assert!(matches!(v, ServerIdentity::Unproven { .. }), "{v:?}");
    assert!(
        !v.is_go_on(),
        "an unverified position never passes the guard"
    );
    let msg = v.message();
    for want in [
        "_lazyview_status.binlog_cursor",
        "save_position_sql",
        "LAZYVIEW_START_MODE=rebuild",
    ] {
        assert!(msg.contains(want), "the line must contain `{want}`: {msg}");
    }

    // And the whole leg created nothing on the shared server.
    assert_no_slot(&admin, &slot)
        .await
        .expect("the identity read leaves no slot behind");
}

/// A cursor's text as `slot::cursor_text` spells it (the shape `meta::postgres::save_position_sql`
/// stores), and the same text read back as a cursor of this flavor — the round trip a status row's
/// content goes through.
fn slot_text(at: u64) -> String {
    slot::cursor_text(at)
}

fn cursor(text: &str) -> Cursor {
    Flavor::Postgres
        .parse_cursor(text)
        .unwrap_or_else(|| panic!("`{text}` is this flavor's cursor text"))
}
