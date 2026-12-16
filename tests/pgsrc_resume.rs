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
//! * `xlogpos` bracketed by two `pg_current_wal_lsn()` readings taken around the session, so the
//!   position the guard prints is a position this server actually had.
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
//! guard that quietly started creating one would fail here. The promotion itself (the timeline
//! actually advancing) waits for the pg-ha flavors that can promote: no flavor in
//! `docker-compose.test.yml` today does, so the live history here is timeline 1's empty one and
//! the multi-entry file is pinned in the lib truth table from a recorded real promote.
//!
//! Gated like every other PostgreSQL leg: `LAZYVIEW_TEST_PG_DSNS` lists the servers, and
//! `LAZYVIEW_TEST_REQUIRE_PG=1` (which the CI `integration-pgsrc` job always sets) turns a missing
//! server into a failure instead of a printed SKIP; the leg's `PGSRC_STRICT=pgsrc_` turns a SKIP
//! into a failure too.

mod common;

use anyhow::{Context, Result};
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

/// The server's own answer for the same three facts, on an ordinary SQL session: the cluster id
/// from `pg_control_system()`, the timeline as the WAL file name prints it, and the current WAL
/// end (the caller brackets the identity read between two of those).
async fn catalog_facts(admin: &Client) -> Result<(String, u32, u64)> {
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
    let end = pg_lsn(
        &scalar(admin, "select pg_current_wal_lsn()::text")
            .await
            .context("reading the current WAL end")?,
    )?;
    Ok((sysid, timeline, end))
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

        // Before the session opens: the server's own words for the same three facts.
        let (sysid, timeline, before) = catalog_facts(&admin)
            .await
            .expect("the catalog answers on the source");

        let facts = resume::server_facts(&dsn, &slot, &publication, &Options::default())
            .await
            .expect("IDENTIFY_SYSTEM and TIMELINE_HISTORY on a replication=database session");

        let (_, _, after) = catalog_facts(&admin)
            .await
            .expect("the catalog answers again");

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
        // 3. Where its WAL stands: bracketed by the two readings around the session, WAL only
        //    moves forward, so the answer has to sit between them.
        assert!(
            before <= facts.xlogpos && facts.xlogpos <= after,
            "{}: xlogpos {} lies outside the server's own WAL end before ( {}) and after ( {}) \
             the session",
            server.flavor,
            facts.xlogpos,
            before,
            after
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
