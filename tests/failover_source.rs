//! Source failover, purge and GTID-resume suite (review A-01, work-list item 5: "lazyview
//! resumes on a promoted replica or a restored server without rebuilding views"; plan
//! `tmp/out/lvs-gtid/plan/breakdown.md` §5 PR F, absorbing task 101-failover-src and the §7 spec
//! deltas; lv-super's rulings 2/4/6/7 in `plan/decisions.md` are binding).
//!
//! What each scenario pins, and where the engine's own rules live (`src/engine/startup.rs`,
//! `adopt_decision`):
//!
//! | test | topology | proves |
//! |---|---|---|
//! | `failover_purged_past_stops` | one server (mysql84, mariadb1011) | binlogs purged while the engine is down: a clean actionable stop, no silent skip, no automatic rebuild; the explicit knob rebuilds and streams on (101 scenario 2) |
//! | `failover_upgrade_cursor_no_set` | one server | the upgrade case: a saved cursor whose text predates lazyview's GTID set (no `[g=]`) still resumes on its own server by file/pos, with no rebuild, and regains the set (§2.4 upgrade, §7.4 text shape) |
//! | `failover_crash_resume_gtid_anchor` | one server | SIGKILL mid-load, restart on the same server: the views are exact (nothing lost, nothing doubled), the saved position advanced past the backlog, and the cursor text round-trips `file:pos[g=…]` through `_lazyview_status` (101 scenario 3, §7.4) |
//! | `failover_adopted_cursor_moves_into_this_servers_coordinates` | one server | #576 without the pair: a cursor another server wrote (its file beyond this server's, its set covered here) is adopted by GTID, and from then on the applied position `/metrics` publishes and the status row are this server's coordinates; a SIGKILL right after the adoption resumes; writes after it converge exact. GTIDs off: the set-less cursor is refused and the row left alone |
//! | `failover_async_promote_and_resume` | `failover-async` pair (§3.1/§3.2), one run per writer flavor | promote-and-resume on a promoted async replica (the RDS Multi-AZ analogue): the new `@@server_uuid` and its own binlog series are adopted by GTID with zero rebuilds, and the resumed engine publishes and saves the promoted node's own coordinates (#576); an older restore of that node stops cleanly naming the missing ranges (§7.2); a source whose binlogs moved past the saved resume point stops with the §7.3 pre-check; the rebuild knob is the only rebuild path; and the pair is put back at the end (re-paired to the writer's executed state, applier running, canary-proven), because the older-restore leg is what takes the reader out of it |
//! | `failover_endpoint_switch_mid_run` | `failover-async` pair behind one endpoint name the test moves | #684: the server behind the same name changes under a running engine (a VIP or DNS failover, no restart): the run ends by itself before it asks the new server anything (exit 3, one WARN naming both servers, nothing written there), and the restart through the same name adopts the cursor by the set, in the new server's coordinates, exact at convergence; the failback to the old writer the same way, on both flavors |
//! | `failover_galera_member_switch` | `galera114` (§3.3) | node 1 streams, node 1 is shut down for good, the engine resumes on node 2 (`wsrep_gtid_mode` continuity): by GTID, no rebuild, views exact, writes flow on node 2 |
//! | `failover_pxc_member_switch` | `pxc84` (§3.4) | the same member switch on Percona XtraDB Cluster 8.4 with the MySQL GTID text |
//! | `failover_gr_primary_change` | `gr84` (§3.5) | primary change in Group Replication single-primary: members stamp with the group uuid, so the change is a non-event for the cursor — resume on the new primary, no rebuild |
//!
//! Rules this suite obeys: every view-against-source comparison happens **at convergence** (the
//! writers stopped, the engine caught up, then compare — the owner's rule, through the shared
//! bounded helpers in `tests/common`; no fixed sleeps, no fixed observation windows); a
//! cross-server scenario pins that baseline on **both** sides of the switch — the old node must
//! hold every view live (exact views, `ready`+`managed` state rows) before it goes, and the new
//! node must have applied everything the old one committed before its metadata is read (a
//! wsrep/GR member keeps draining its certified queue after the old primary leaves); no target
//! transactions; neutral fixtures only (`entities`, `items`, `links` from `common::recovery`).
//! Nothing here adds per-event cost to the engine or allocates on a hot path.
//!
//! Environment: the cluster scenarios read the nodes they promote to or switch members on from
//! `LAZYVIEW_TEST_FAILOVER_DSNS` (comma list `name=dsn`, the shape of `LAZYVIEW_TEST_DSNS`) with
//! the role names `mysql84b`, `mariadb114b`, `galera114-2`, `pxc84-2`, `gr84-2`, `gr84-3` — set
//! by the cluster lanes of `.github/workflows/ci.yml` and by `tmp/lvs-cluster.sh` runs. Each lane
//! filters to its own test names and sets `LAZYVIEW_TEST_STRICT` for them, so a scenario that
//! finds the wrong topology cannot go green by quietly doing nothing (`Ctx::skip` is a failure
//! there). `failover_purged_past_stops` purges the server's binlogs and runs only with
//! `LAZYVIEW_TEST_PURGE_BINLOGS=1` — the shared opt-in `reg_saved_position_purged_while_down`
//! uses; the lanes and the proof runs set it.

mod common;

use anyhow::{ensure, Context, Result};
use common::endpoint;
use common::engineproc::EngineProc;
use common::recovery;
use common::*;
use lazyview::source::Position;
use std::net::{TcpStream, ToSocketAddrs};
use std::time::{Duration, Instant};

/// Boot + first build + stream open + catch-up: patient for a loaded shared server, bounded.
const T_CATCH: Duration = Duration::from_secs(180);
/// How long an engine that must stop at startup gets to say so and leave.
const T_FATAL: Duration = Duration::from_secs(60);
/// A shut-down member's port going silent, a GR election, a replica catching up.
const T_NODE: Duration = Duration::from_secs(120);
/// One status-row save is due every 500 ms in this suite.
const T_SAVE: Duration = Duration::from_secs(30);

// ---------------------------------------------------------------------------------------------
// Small shared helpers (all harness-side; none of them is a fixed sleep)
// ---------------------------------------------------------------------------------------------

/// The env every engine of this suite runs with: a position save every 500 ms, so a resume proof
/// reads the saved cursor without waiting on an arbitrary window. The idle backstop has a
/// production 60 s floor (#853); lower that test-only floor too, so the bounded wait never depends
/// on the production cadence.
fn engine_env<'a>(extra: &[(&'a str, &'a str)]) -> Vec<(&'a str, &'a str)> {
    let mut v = vec![
        ("LAZYVIEW_POSITION_PERSIST_MS", "500"),
        ("LAZYVIEW_TEST_IDLE_SAVE_FLOOR_MS", "50"),
    ];
    v.extend_from_slice(extra);
    v
}

/// The role DSNs the promote/member-switch scenarios use: `LAZYVIEW_TEST_FAILOVER_DSNS`
/// (`name=dsn,...`, the `LAZYVIEW_TEST_DSNS` shape).
fn role_dsn(name: &str) -> Option<String> {
    let raw = std::env::var("LAZYVIEW_TEST_FAILOVER_DSNS").ok()?;
    for part in raw.split(',').map(str::trim).filter(|s| !s.is_empty()) {
        if let Some((n, d)) = part.split_once('=') {
            if n.trim() == name {
                return Some(d.trim().to_string());
            }
        }
    }
    None
}

fn role_db(role: &str, dsn: &str, schema: &str) -> Db {
    Db {
        flavor: role.to_string(),
        server_idx: 0,
        name: schema.to_string(),
        dsn: dsn_with_db(dsn, schema),
    }
}

/// What server the run actually talks to, probed and never guessed from a flavor label: MariaDB
/// family, a wsrep member (Galera/PXC), a Group Replication member.
#[derive(Debug, Clone, Copy)]
struct Kind {
    maria: bool,
    wsrep: bool,
    gr: bool,
    /// The server actually runs with GTIDs on (`gtid_mode=ON` on the MySQL family; MariaDB's
    /// `domain-server-seq` ids have no off switch). Several of the compose servers — mysql80,
    /// percona84 — run with it off, and on those an engine saves a file/pos cursor with no set
    /// by design (§7.3), so a set expectation there would be the test's error, not the engine's.
    gtid_on: bool,
}

async fn probe_kind(base_dsn: &str) -> Result<Kind> {
    let mut c = connect(base_dsn).await?;
    let ver = scalar(&mut c, "SELECT VERSION()")
        .await?
        .unwrap_or_default();
    let maria = ver.to_ascii_lowercase().contains("mariadb");
    // A wsrep member, asked two ways: the flavor's variable (MariaDB answers `1`, the MySQL
    // family's provider may answer `ON`, a server without the provider has no such variable),
    // and the provider's own status, which is there even when `performance_schema` is off (the
    // PXC lane runs with it off).
    let wsrep_var = scalar(&mut c, "SELECT @@GLOBAL.wsrep_on")
        .await
        .ok()
        .flatten();
    let wsrep_state = rows(&mut c, "SHOW GLOBAL STATUS LIKE 'wsrep_local_state'")
        .await
        .ok()
        .and_then(|r| r.into_iter().next())
        .and_then(|r| r.get(1).cloned().flatten());
    let wsrep = wsrep_var.is_some_and(|v| v == "1" || v.eq_ignore_ascii_case("on"))
        || wsrep_state.as_deref() == Some("4");
    let gr = scalar_i64(
        &mut c,
        "SELECT COUNT(*) FROM performance_schema.replication_group_members",
    )
    .await
    .unwrap_or(0)
        > 0;
    // GTIDs actually on: the MySQL family answers `ON`/`OFF`, MariaDB has no off switch for its
    // `domain-server-seq` ids. A variable the server does not have reads as off, which is what
    // makes the file/pos cursor the honest expectation there.
    let gtid_mode = if maria {
        "ON".to_string()
    } else {
        scalar(&mut c, "SELECT @@GLOBAL.gtid_mode")
            .await
            .ok()
            .flatten()
            .unwrap_or_default()
    };
    let gtid_on = gtid_mode.eq_ignore_ascii_case("on");
    c.disconnect().await.ok();
    Ok(Kind {
        maria,
        wsrep,
        gr,
        gtid_on,
    })
}

/// This run's servers are not the topology the scenario was written for. The lanes filter by
/// test name and set `LAZYVIEW_TEST_STRICT` for it, so here it is a failure rather than a `SKIP`
/// line the lane would have to explain; outside a lane it is the shared, visible skip.
fn wrong_topology(ctx: &Ctx, want: &str) {
    ctx.skip(&format!("not this topology: {want}"));
}

/// The neutral workload of `common::recovery`: three tables, three incremental views, seeded
/// rows — the same fixture the kill-and-recover suite proves against.
async fn neutral_db(ctx: &Ctx, tag: &str, seed: u64) -> Result<(Db, Vec<recovery::View>)> {
    let db = ctx.new_db(tag).await?;
    let mut c = db.conn().await?;
    exec_all(&mut c, &recovery::neutral_ddl()).await?;
    ensure_lazyview_table(&mut c).await?;
    let views = recovery::neutral_views();
    add_views(&mut c, &recovery::specs(&views)).await?;
    exec_all(&mut c, &recovery::seed_statements(seed, 200)).await?;
    c.disconnect().await.ok();
    Ok((db, views))
}

/// `n` new rows through the source (ids at and above `base`, spread over the 8 seeded entities;
/// every second item gets a link, so all three views see the new traffic).
async fn insert_rows(db: &Db, base: i64, n: i64) -> Result<()> {
    let mut c = db.conn().await?;
    for id in base..base + n {
        exec(
            &mut c,
            &format!(
                "INSERT INTO items (id, entity_id, qty, price) VALUES ({id}, {}, 20, '10.00')",
                1 + id.rem_euclid(8)
            ),
        )
        .await?;
        if id % 2 == 0 {
            exec(
                &mut c,
                &format!("INSERT INTO links (id, item_id, tag) VALUES ({id}, {id}, 'tz')"),
            )
            .await?;
        }
    }
    c.disconnect().await.ok();
    Ok(())
}

/// Start an engine and wait for the state every comparison in this file happens at: booted,
/// streaming, caught up to the source position.
async fn start_recover(ctx: &Ctx, db: &Db, extra: &[(&str, &str)]) -> Result<EngineProc> {
    let mut e = EngineProc::start(ctx, db, &engine_env(extra)).await?;
    recovery::recover(&mut e, db, T_CATCH).await?;
    Ok(e)
}

/// `(server_identity, binlog_cursor)` as the status row holds them — the cursor whose
/// `file:pos[g=…]` text the §7.4 shape assertions pin.
async fn status_row(db: &Db) -> Result<(String, String)> {
    let mut c = db.conn().await?;
    let id = scalar(&mut c, "SELECT server_identity FROM _lazyview_status")
        .await?
        .unwrap_or_default();
    let cur = scalar(&mut c, "SELECT binlog_cursor FROM _lazyview_status")
        .await?
        .unwrap_or_default();
    c.disconnect().await.ok();
    Ok((id, cur))
}

async fn set_saved_identity(db: &Db, identity: &str) -> Result<()> {
    let mut c = db.conn().await?;
    exec(
        &mut c,
        &format!(
            "UPDATE _lazyview_status SET server_identity = '{}'",
            identity.replace('\'', "''")
        ),
    )
    .await?;
    c.disconnect().await.ok();
    Ok(())
}

fn gtid_part(cursor: &str) -> Option<&str> {
    let (_, rest) = cursor.split_once("[g=")?;
    rest.split_once(']').map(|(s, _)| s)
}

/// The set a saved cursor of this flavor must carry: `uuid:interval,…` on the MySQL family,
/// `domain-server-seq,…` on MariaDB (§7.4).
fn assert_set_text(kind: Kind, cursor: &str, who: &str) -> Result<()> {
    if !kind.gtid_on {
        // A gtid_mode=OFF server (mysql80, percona84 in the compose file): the engine has no set
        // to save, and the §7.3 file/pos text is the correct shape — demanding a set here would
        // be the test asserting a server configuration the lane does not have.
        ensure!(
            !cursor.contains("[g=") && cursor.contains(':'),
            "{who}: a gtid_mode=OFF server saved a set-bearing cursor: {cursor:?}"
        );
        return Ok(());
    }
    let g =
        gtid_part(cursor).with_context(|| format!("{who}: cursor carries no set: {cursor:?}"))?;
    ensure!(!g.is_empty(), "{who}: empty GTID set in {cursor:?}");
    if kind.maria {
        // `domain-server-seq`, with a run collapsed to `domain-server-lo-hi` (the shape
        // `src/source/maria.rs::render_list` writes and `src/source/mod.rs:1248` pins).
        ensure!(
            g.split(',').all(|e| {
                let f = e.split('-').collect::<Vec<_>>();
                (f.len() == 3 || f.len() == 4)
                    && f.iter()
                        .all(|p| !p.is_empty() && p.bytes().all(|b| b.is_ascii_digit()))
            }),
            "{who}: {cursor:?} is not the MariaDB `domain-server-seq` text (§7.4)"
        );
    } else {
        // `uuid:interval[,uuid:interval…]`, an interval a run or a single sequence
        // (`src/source/mod.rs:1134`).
        ensure!(
            g.split(',').all(|e| {
                let Some((u, seqs)) = e.split_once(':') else {
                    return false;
                };
                !u.is_empty()
                    && !seqs.is_empty()
                    && seqs
                        .split('-')
                        .all(|p| !p.is_empty() && p.bytes().all(|b| b.is_ascii_digit()))
            }),
            "{who}: {cursor:?} is not the MySQL `uuid:interval` text (§7.4)"
        );
    }
    Ok(())
}

/// An engine that must refuse to start: it exits non-zero on its own and its own log names the
/// reason. A process that instead keeps running (the defect class: a silent wrong resume) never
/// exits — `wait_exit` reports that, log tail included.
async fn expect_fatal(e: &mut EngineProc, needles: &[&str], what: &str) -> Result<()> {
    let st = e
        .wait_exit(T_FATAL)
        .with_context(|| format!("{what}: the engine did not stop by itself"))?;
    ensure!(
        !st.success(),
        "{what}: the engine exited {st} instead of stopping with an error"
    );
    for n in needles {
        ensure!(
            e.log_tail(400).contains(n),
            "{what}: the engine's stop does not name {n:?}; log tail:\n{}",
            e.log_tail(40)
        );
    }
    Ok(())
}

/// The whole-view-build proof for a replacement process, in the shape the kill suite uses: from
/// its own spawn it moved `full_rebuilds` exactly as often as it announced first builds, it wrote
/// no `rebuilding` marker, and every build belongs to a pair it genuinely owed. With every view
/// already live before the switch, `owed` is empty and the three facts collapse to "no view was
/// ever handed to the whole-view path".
async fn assert_no_rebuild(who: &str, e: &EngineProc, owed: &[(String, String)]) -> Result<()> {
    let bl = recovery::build_log(&e.log_path)?;
    let s0 = e.scrape().await?; // a started engine answers; the counter is its own from spawn
    recovery::assert_first_builds(
        who,
        "resume across the switch",
        s0.counter("full_rebuilds"),
        &bl,
        owed,
    )
}

/// The engine's own words for the adoption rules (`src/engine/startup.rs:911`): resuming on
/// another server is an INFO event and the stream opens **by GTID**. A file/pos resume on a node
/// with a new identity would prove nothing about the rules, so each cross-server scenario asks.
fn assert_resumed_by_gtid(e: &EngineProc, who: &str) -> Result<()> {
    ensure!(
        common::engineproc::first_line_with(&e.log_path, "the stream opens by GTID", &mut 0)
            .is_some(),
        "{who}: the engine never said it opened the stream by GTID; log tail:\n{}",
        e.log_tail(30)
    );
    Ok(())
}

/// The state rows as the engine wrote them, one line each (`v_join@source=error/0`): a failure
/// that refuses the switch quotes them, so the reader sees what the node itself believes about
/// each view instead of only the harness's summary of it.
async fn state_rows_dump(db: &Db) -> Result<String> {
    let mut c = db.conn().await?;
    let d = rows(
        &mut c,
        "SELECT CONCAT(`name`, '@', `target`, '=', `state`, '/', `managed`) \
         FROM `_lazyview_state`",
    )
    .await?
    .into_iter()
    .filter_map(|r| r.first()?.clone())
    .collect::<Vec<_>>()
    .join(", ");
    c.disconnect().await.ok();
    Ok(d)
}

/// Pin the baseline **where the switch happens**, not only where it ends: the engine has just
/// stopped at convergence on the node the run streamed from (writers stopped, it caught up), and
/// that node itself must hold every view live — `ready` and `managed` in the state rows — with
/// the views exact against their definitions. Without this a switch can run off a node that
/// never had the view at all, and the resume's owed-build check then reports someone else's
/// failure as the new node's debt (round 1's `views not live before the resume:
/// [("v_join", "source")]` on the elected GR primary was a build the **old** primary had already
/// lost to `ERROR 3098`, and the resumed node merely replicated the state rows that said so). A
/// failure here names the node, quotes the state rows and the engine's own `WARN`/`ERROR` lines.
async fn assert_live_before_switch(
    e: &EngineProc,
    db: &Db,
    views: &[recovery::View],
    who: &str,
) -> Result<()> {
    let owed = recovery::owed_first_builds(db, &recovery::specs(views)).await?;
    ensure!(
        owed.is_empty(),
        "{who}: views not live on the node before the switch: {owed:?}; state rows [{}]; the \
         engine's own complaints:\n{}",
        state_rows_dump(db).await?,
        e.log_tail(400)
            .lines()
            .filter(|l| l.contains("ERROR") || l.contains("WARN"))
            .collect::<Vec<_>>()
            .join("\n"),
    );
    recovery::assert_views_exact(db, views).await?;
    Ok(())
}

/// The GTID state a server reports as executed: `@@GLOBAL.gtid_executed` on the MySQL family,
/// `@@GLOBAL.gtid_binlog_state` on MariaDB, whitespace folded — the form every GTID wait here
/// and in `promote` compares on.
async fn executed_state(base_dsn: &str, maria: bool) -> Result<String> {
    let mut c = connect(base_dsn).await?;
    let st = if maria {
        "SELECT @@GLOBAL.gtid_binlog_state"
    } else {
        "SELECT @@GLOBAL.gtid_executed"
    };
    let got = scalar(&mut c, st)
        .await?
        .unwrap_or_default()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join("");
    c.disconnect().await.ok();
    ensure!(
        !got.is_empty(),
        "the server reports no executed GTID state via {st}"
    );
    Ok(got)
}

/// Wait (bounded, at the shared 50 ms beat, on the condition itself) until `node_dsn` has
/// executed everything `want` lists. A wsrep/GR member keeps draining its certified queue after
/// the old primary leaves, so reading the engine's metadata there before it has caught up reads
/// history that predates the last build — and a "resumed with zero rebuilds" measured against
/// that proves nothing. The same convergence rule `promote` already applies to the async pair,
/// now on the member switch and the primary change too. A refused connection (an election under
/// way, a member still joining) simply means "not yet".
///
/// On MariaDB the question goes to the member's own `@@GLOBAL.gtid_binlog_state`, not to
/// `MASTER_GTID_WAIT`: a Galera member applies the group's writesets without an async applier, so
/// its `@@gtid_slave_pos` stays empty and `MASTER_GTID_WAIT` never answers 0 there. Measured on
/// galera114 (run of 2026-12-22T05:01Z, `tmp/out/lv-worker-ha-maria-resume/probe1`): node 2's
/// binlog state equal to node 1's (`0-33511-9,42-33511-6`), an empty slave position, and
/// `MASTER_GTID_WAIT` answering -1 for the whole state and for each pair. `wsrep_gtid_mode` with
/// `log_slave_updates` keeps the origin's `domain-server` pair in every member's binlog state, so
/// that state is where "applied" shows.
async fn wait_covers(node_dsn: &str, want: &str, maria: bool) -> Result<()> {
    let dsn = node_dsn.to_string();
    let want = want.to_string();
    wait_until(
        &format!("the new node to have applied everything the old node committed ({want})"),
        T_NODE,
        || {
            let dsn = dsn.clone();
            let want = want.clone();
            async move {
                let Ok(mut c) = connect(&dsn).await else {
                    return Ok(false);
                };
                let done = if maria {
                    scalar(&mut c, "SELECT @@GLOBAL.gtid_binlog_state")
                        .await
                        .ok()
                        .flatten()
                        .is_some_and(|have| maria_state_covers(&have, &want))
                } else {
                    let q = format!("SELECT GTID_SUBSET('{want}', @@GLOBAL.gtid_executed)");
                    scalar(&mut c, &q).await.ok().flatten().as_deref() == Some("1")
                };
                c.disconnect().await.ok();
                Ok(done)
            }
        },
    )
    .await
}

/// `@@GLOBAL.gtid_purged`, or `None` where the server has no such variable: MariaDB answers
/// `ERROR 1193 (HY000): Unknown system variable 'gtid_purged'` (run of 2026-12-22T04:50Z,
/// mariadb114b), and the purged-past leg proves its pre-check only where the variable exists.
async fn purged_set(base_dsn: &str) -> Result<Option<String>> {
    let mut c = connect(base_dsn).await?;
    let r = scalar(&mut c, "SELECT @@GLOBAL.gtid_purged").await;
    c.disconnect().await.ok();
    match r {
        Ok(v) => Ok(v),
        Err(e) if server_code(&e) == Some(1193) => Ok(None),
        Err(e) => Err(e).context("reading @@GLOBAL.gtid_purged"),
    }
}

/// Whether the MariaDB GTID state `have` (`domain-server-seq` per pair, the form
/// `@@gtid_binlog_state` lists) holds every pair of `want` at or past `want`'s sequence number.
fn maria_state_covers(have: &str, want: &str) -> bool {
    let entry = |g: &str| -> Option<(String, u64)> {
        let (pair, seq) = g.trim().rsplit_once('-')?;
        Some((pair.to_string(), seq.parse::<u64>().ok()?))
    };
    let have: Vec<(String, u64)> = have.split(',').filter_map(entry).collect();
    want.split(',').filter(|g| !g.trim().is_empty()).all(|g| {
        entry(g).is_some_and(|(pair, seq)| have.iter().any(|(p, s)| *p == pair && *s >= seq))
    })
}

/// Start an engine on a node whose views are already live and prove it resumed without rebuilding
/// anything: no owed first builds, the adoption event, the counter and the markers.
async fn resume_no_rebuild(
    ctx: &Ctx,
    db: &Db,
    views: &[recovery::View],
    who: &str,
) -> Result<EngineProc> {
    let owed = recovery::owed_first_builds(db, &recovery::specs(views)).await?;
    ensure!(
        owed.is_empty(),
        "{who}: views not live before the resume: {owed:?}"
    );
    let mut e = EngineProc::start(ctx, db, &engine_env(&[])).await?;
    recovery::recover(&mut e, db, T_CATCH).await?;
    assert_resumed_by_gtid(&e, who)?;
    assert_no_rebuild(who, &e, &owed).await?;
    assert_in_own_coordinates(&e, db, who).await?;
    Ok(e)
}

// ---------------------------------------------------------------------------------------------
// Single-server scenarios (mysql84, mariadb1011 via tmp/lvs-suite.sh)
// ---------------------------------------------------------------------------------------------

/// 101 scenario 2 (+ §7.3 note): binlogs purged while the engine is down — the RDS/Aurora
/// retention case. The engine refuses cleanly and names the position being gone: no silent skip,
/// no automatic rebuild (owner rule: a rebuild is an explicit operator choice). With
/// `LAZYVIEW_ON_MISSING_BINLOG=rebuild` it rebuilds and then streams on exactly.
#[test]
fn failover_purged_past_stops() {
    scenario("failover_purged_past_stops", |ctx| async move {
        if std::env::var("LAZYVIEW_TEST_PURGE_BINLOGS")
            .map(|v| v != "1")
            .unwrap_or(true)
        {
            ctx.skip(
                "purges the server's binlogs; set LAZYVIEW_TEST_PURGE_BINLOGS=1 to run it (only on a server no other binlog reader uses)",
            );
            return Ok(());
        }
        let (db, views) = neutral_db(&ctx, "fail_purged", ctx.sub_seed("purged")).await?;
        let mut e = start_recover(&ctx, &db, &[]).await?;
        insert_rows(&db, 10_000, 40).await?;
        recovery::recover(&mut e, &db, T_CATCH).await?;
        e.stop()?;

        let (id, cur) = status_row(&db).await?;
        ensure!(!id.is_empty(), "no server identity saved: {id:?}");
        let kind = probe_kind(&ctx.server().base_dsn).await?;
        assert_set_text(kind, &cur, "the saved cursor")?;
        let saved_file = {
            let mut c = db.conn().await?;
            let f = scalar(&mut c, "SELECT binlog_file FROM _lazyview_status")
                .await?
                .unwrap_or_default();
            ensure!(!f.is_empty(), "no saved binlog file to purge");
            // Writes land in newer files, then everything before the newest is purged.
            for i in 0..2 {
                exec(&mut c, "FLUSH BINARY LOGS").await?;
                c.disconnect().await.ok();
                insert_rows(&db, 11_000 + i * 100, 20).await?;
                c = db.conn().await?;
            }
            exec(&mut c, "FLUSH BINARY LOGS").await?;
            let logs = rows(&mut c, "SHOW BINARY LOGS").await?;
            let newest = logs
                .last()
                .and_then(|r| r.first().cloned().flatten())
                .context("no binary logs listed")?;
            // Evidence for the record (and for a failure): what reads this server's binlog, and
            // the server's own retention answers, at the moment of the purge.
            let pl = rows(
                &mut c,
                "SELECT ID,USER,COMMAND,IFNULL(STATE,'') FROM information_schema.processlist",
            )
            .await?
            .iter()
            .map(|r| {
                r.iter()
                    .filter_map(|v| v.clone())
                    .collect::<Vec<_>>()
                    .join("/")
            })
            .collect::<Vec<_>>()
            .join(" ; ");
            let vars = rows(
                &mut c,
                "SHOW GLOBAL VARIABLES WHERE Variable_name IN ('log_bin','log_bin_basename','gtid_purged','gtid_binlog_state','expire_logs_days','max_binlog_size','max_binlog_total_size','max_binlog_total_state')",
            )
            .await?
            .iter()
            .map(|r| r.iter().filter_map(|v| v.clone()).collect::<Vec<_>>().join("="))
            .collect::<Vec<_>>()
            .join(" ; ");
            ctx.log(format!(
                "purging to {newest} (list {}); readers [{pl}]; vars [{vars}]",
                logs.iter()
                    .filter_map(|r| r.first().cloned().flatten())
                    .collect::<Vec<_>>()
                    .join(" ")
            ));
            exec(&mut c, &format!("PURGE BINARY LOGS TO '{newest}'")).await?;
            // A server that refuses to give the files up (MariaDB keeps the binlogs whose GTIDs
            // are still in its `gtid_binlog_state`, and says nothing when a purge is refused) is
            // the same hole made with the server's own hammer: the binlog series the saved
            // position lives in is gone. Which route was needed is logged as evidence.
            let mut route = format!("PURGE BINARY LOGS TO '{newest}'");
            let still = rows(&mut c, "SHOW BINARY LOGS")
                .await?
                .iter()
                .filter_map(|r| r.first().cloned().flatten())
                .any(|n| n == f);
            if still {
                exec(&mut c, "PURGE BINARY LOGS BEFORE NOW() + INTERVAL 1 SECOND").await?;
                route = "PURGE BINARY LOGS BEFORE NOW()".to_string();
                let still = rows(&mut c, "SHOW BINARY LOGS")
                    .await?
                    .iter()
                    .filter_map(|r| r.first().cloned().flatten())
                    .any(|n| n == f);
                if still {
                    exec(
                        &mut c,
                        if kind.maria {
                            "RESET MASTER"
                        } else {
                            "RESET BINARY LOGS AND GTIDS"
                        },
                    )
                    .await?;
                    route = if kind.maria {
                        "RESET MASTER"
                    } else {
                        "RESET BINARY LOGS AND GTIDS"
                    }
                    .to_string();
                }
            }
            ctx.log(format!("the saved binlog went away through: {route}"));
            c.disconnect().await.ok();
            // A purged file can linger a moment on MariaDB while the server releases the handle a
            // dump thread still had (the zombie-binlog-reader caveat PR D recorded): the bounded
            // wait is on the fact itself, the listing is the evidence a failure quotes.
            let list = std::sync::Mutex::new(String::from("no listing yet"));
            let want = f.clone();
            wait_until(
                "the saved binlog file to be gone",
                Duration::from_secs(30),
                || {
                    let db = db.clone();
                    let want = want.clone();
                    let list = &list;
                    async move {
                        let mut c = db.conn().await?;
                        let left = rows(&mut c, "SHOW BINARY LOGS").await?;
                        c.disconnect().await.ok();
                        let names = left
                            .iter()
                            .filter_map(|r| r.first().cloned().flatten())
                            .collect::<Vec<_>>()
                            .join(" ");
                        *list.lock().unwrap() = names.clone();
                        Ok(!names.split(' ').any(|n| n == want.as_str()))
                    }
                },
            )
            .await
            .with_context(|| {
                format!(
                    "{f} was not purged; the server still lists: {}",
                    list.lock().unwrap()
                )
            })?;
            f
        };

        // Default policy: a clean, actionable stop — and nothing else happened. The rows written
        // while the engine was down are *meant* to be missing until it runs again, so the proof
        // that the refusal did not touch the views is the engine's own log: no whole-view build.
        let mut e2 = EngineProc::start(&ctx, &db, &engine_env(&[])).await?;
        expect_fatal(
            &mut e2,
            &["no longer available", saved_file.as_str()],
            "purge while down",
        )
        .await?;
        recovery::assert_no_rebuild_markers(
            "the refused start after a purge",
            "the purged-past stop",
            &recovery::build_log(&e2.log_path)?,
        )?;

        // The operator path: the existing knob, and only it, rebuilds — then streams on.
        let mut e3 = EngineProc::start(
            &ctx,
            &db,
            &engine_env(&[("LAZYVIEW_ON_MISSING_BINLOG", "rebuild")]),
        )
        .await?;
        recovery::recover(&mut e3, &db, T_CATCH).await?;
        let bl = recovery::build_log(&e3.log_path)?;
        let s = e3.scrape().await?;
        ensure!(
            !bl.rebuilt.is_empty() || s.counter("full_rebuilds") > 0,
            "LAZYVIEW_ON_MISSING_BINLOG=rebuild rebuilt nothing; log tail:\n{}",
            e3.log_tail(30)
        );
        insert_rows(&db, 12_000, 40).await?;
        recovery::recover(&mut e3, &db, T_CATCH).await?;
        recovery::assert_views_exact(&db, &views).await?;
        e3.stop()?;
        Ok(())
    });
}

/// §2.4's upgrade case + §7.4's text shape: a cursor whose text predates lazyview's GTID set
/// (no `[g=…]` — what every pre-GTID cursor looks like) resumes **on its own server** by
/// file/pos, with no rebuild, and regains the set as the stream advances.
#[test]
fn failover_upgrade_cursor_no_set() {
    scenario("failover_upgrade_cursor_no_set", |ctx| async move {
        let (db, views) = neutral_db(&ctx, "fail_upgr", ctx.sub_seed("upgrade")).await?;
        let mut e = start_recover(&ctx, &db, &[]).await?;
        insert_rows(&db, 20_000, 40).await?;
        recovery::recover(&mut e, &db, T_CATCH).await?;
        e.stop()?;

        let (_, cur) = status_row(&db).await?;
        // On a server whose GTIDs are off (mysql80, percona84 in the compose file) the saved
        // cursor already *is* the pre-GTID text: the synthetic strip would edit what the engine
        // never wrote. The scenario then proves the same thing it was written for — a cursor of
        // that text resumes on its own server by file/pos, no rebuild — on the server's own
        // cursor. On a GTID server it strips a real set, the upgrade case.
        let kind = probe_kind(&ctx.server().base_dsn).await?;
        let (head, g) = match cur.split_once("[g=") {
            Some(split) => split,
            None => {
                ensure!(
                    !kind.gtid_on,
                    "the saved cursor carries no set to strip: {cur:?}"
                );
                ensure!(
                    cur.contains(':') && !cur.is_empty(),
                    "unexpected cursor shape {cur:?} (expected `file:pos` on a gtid_mode=OFF server)"
                );
                ("", "")
            }
        };
        if !g.is_empty() {
            ensure!(
                !head.is_empty() && head.contains(':'),
                "unexpected cursor shape {cur:?} (expected `file:pos[g=…]`)"
            );
            let mut c = db.conn().await?;
            exec(
                &mut c,
                &format!(
                    "UPDATE _lazyview_status SET binlog_cursor = '{}'",
                    head.replace('\'', "''")
                ),
            )
            .await?;
            c.disconnect().await.ok();
        }
        // What the pre-GTID cursor says goodbye to: writes land after the saved position, so a
        // resume that skipped them would leave the views short.
        insert_rows(&db, 21_000, 40).await?;

        let owed = recovery::owed_first_builds(&db, &recovery::specs(&views)).await?;
        ensure!(
            owed.is_empty(),
            "views not live before the resume: {owed:?}"
        );
        let mut e2 = EngineProc::start(&ctx, &db, &engine_env(&[])).await?;
        recovery::recover(&mut e2, &db, T_CATCH).await?;
        // The rows written while the engine was down arrived through the stream — and a rebuild
        // would be exact too, so the counter and the log, not the rows, are the proof.
        assert_no_rebuild("upgrade resume (pre-GTID cursor)", &e2, &owed).await?;
        recovery::assert_views_exact(&db, &views).await?;
        // The stream re-attaches the set: the next saves carry it again (§7.4 round-trip). On a
        // gtid_mode=OFF server there is no set to regain — the file/pos cursor staying as it is
        // (exact views, no rebuild) is the whole proof there.
        if kind.gtid_on {
            wait_until("the cursor regains [g=", T_SAVE, || {
                let db = db.clone();
                async move { Ok(status_row(&db).await?.1.contains("[g=")) }
            })
            .await?;
        }
        e2.stop()?;
        Ok(())
    });
}

/// 101 scenario 3 + §7.4: SIGKILL mid-load, restart on the same server. The views are exact —
/// nothing lost, nothing doubled (the oracle is each view against its own definition, at
/// convergence) — the saved position advanced past the backlog, and the cursor text round-trips
/// through `_lazyview_status` as `file:pos[g=…]`.
#[test]
fn failover_crash_resume_gtid_anchor() {
    scenario("failover_crash_resume_gtid_anchor", |ctx| async move {
        let (db, views) = neutral_db(&ctx, "fail_kill", ctx.sub_seed("kill")).await?;
        let mut e1 = start_recover(&ctx, &db, &[]).await?;
        insert_rows(&db, 30_000, 300).await?;
        let before = recovery::saved_position(&db).await?;
        // Mid-load: kill without waiting for the tail. The kernel closes the sockets.
        e1.kill_now()?;
        EngineProc::wait_pid_gone(e1.pid(), Duration::from_secs(30))?;
        let backlog = {
            let mut c = db.conn().await?;
            let p = server_position(&mut c).await?;
            c.disconnect().await.ok();
            p
        };

        let owed = recovery::owed_first_builds(&db, &recovery::specs(&views)).await?;
        ensure!(
            owed.is_empty(),
            "views not live before the restart: {owed:?}"
        );
        let mut e2 = EngineProc::start(&ctx, &db, &engine_env(&[])).await?;
        recovery::recover(&mut e2, &db, T_CATCH).await?;
        assert_no_rebuild("crash resume", &e2, &owed).await?;
        // Exactness at convergence is the dedup oracle: every row once, and only once.
        recovery::assert_views_exact(&db, &views).await?;
        // The saved row is the last thing to reach the tail, so it is waited for, not sampled
        // (#686). `recover` ends on the engine's `applied` counter, which `after_boundary` publishes
        // on the event path unthrottled (`src/engine/lag.rs`), while the row is written by
        // `persist_position` once per `LAZYVIEW_POSITION_PERSIST_MS` — 500 ms in this suite
        // ([`engine_env`], `src/engine/state.rs`). The row therefore legitimately trails `applied`
        // by up to one interval: one read of it is a sample of a value still on its way, and on
        // CI's runner (which finished this whole binary in 3 s against the 35 s this host needs) the
        // sample landed 1 407 bytes short while the views above it were already exact. The same
        // predicate, on the shared bounded wait, is what every other comparison in this file uses.
        let want = backlog.clone();
        wait_until("the saved row to reach the backlog", T_SAVE, || {
            let (db, want) = (db.clone(), want.clone());
            async move {
                Ok(recovery::saved_position(&db)
                    .await?
                    .is_some_and(|p| p >= want))
            }
        })
        .await
        .with_context(|| {
            format!(
                "the saved position never reached the backlog {backlog:?} within {T_SAVE:?} \
                 (it stood at {before:?} before the kill)"
            )
        })?;
        let after = recovery::saved_position(&db).await?;
        ensure!(
            after.as_ref().is_some_and(|p: &Position| *p >= backlog),
            "the saved position did not reach the backlog: {after:?} < {backlog:?} (was {before:?})"
        );
        // The cursor of that same converged row: `meta::save_position` writes the position and the
        // cursor text in one statement, and a position-only save (`meta::save_position_pair`) never
        // publishes a position the row's set does not back, so the row the wait just proved carries
        // the backlog position is also the row whose cursor the §7.4 shape is judged on.
        let (_, cur) = status_row(&db).await?;
        // The cursor text the flavor must carry after a crash resume — the same §7.4 split as
        // `assert_set_text`, applied to the post-crash save: a set on a GTID server (the anchor
        // survived the SIGKILL), the pure file/pos text where GTIDs are off.
        let kind = probe_kind(&ctx.server().base_dsn).await?;
        if kind.gtid_on {
            let (head, g) = cur
                .split_once("[g=")
                .with_context(|| format!("the crash-resume cursor lost the set: {cur:?}"))?;
            ensure!(
                head.contains(':') && g.ends_with(']') && !g[..g.len() - 1].is_empty(),
                "the cursor does not round-trip `file:pos[g=…]`: {cur:?}"
            );
        } else {
            ensure!(
                !cur.contains("[g=") && cur.contains(':'),
                "a gtid_mode=OFF server saved a set-bearing cursor: {cur:?}"
            );
        }
        e2.stop()?;
        Ok(())
    });
}

/// The binlog files this server lists (`SHOW BINARY LOGS`): the only files a position of its own
/// can name.
async fn own_binlogs(db: &Db) -> Result<Vec<String>> {
    let mut c = db.conn().await?;
    let files = rows(&mut c, "SHOW BINARY LOGS")
        .await?
        .into_iter()
        .filter_map(|r| r.into_iter().next().flatten())
        .collect();
    c.disconnect().await.ok();
    Ok(files)
}

/// Whether `at` is a place in the binlog of `db`'s server: a file the server lists, at or before
/// the server's end. A position another server wrote can name a file of the same name, so the
/// name alone does not answer it.
async fn in_own_binlog(db: &Db, at: &Position) -> Result<Result<(), String>> {
    let files = own_binlogs(db).await?;
    let end = {
        let mut c = db.conn().await?;
        let p = server_position(&mut c).await?;
        c.disconnect().await.ok();
        p
    };
    Ok(if !files.contains(&at.file) {
        Err(format!(
            "the server lists no file {} (it lists {files:?})",
            at.file
        ))
    } else if *at > end {
        Err(format!("the server's binlog ends at {end}"))
    } else {
        Ok(())
    })
}

/// The status row is one pair: when it names this server (`own`) as the server its position
/// belongs to, the position must be a place in this server's binlog. A row that named this server
/// next to another server's file sends the next start down the file/pos path for a file that is
/// not there ("no longer available"), or that holds other contents.
async fn assert_row_is_one_pair(db: &Db, own: &str, when: &str) -> Result<()> {
    let (id, cur) = status_row(db).await?;
    if id != own {
        return Ok(());
    }
    let at = cur
        .split('[')
        .next()
        .and_then(|head| head.rsplit_once(':'))
        .and_then(|(file, pos)| {
            Some(Position {
                file: file.to_string(),
                pos: pos.parse().ok()?,
            })
        })
        .with_context(|| format!("{when}: unexpected cursor shape {cur:?}"))?;
    if let Err(why) = in_own_binlog(db, &at).await? {
        anyhow::bail!(
            "{when}: the status row names this server ({own}) next to {at}, which is not a place in \
             this server's binlog: {why}"
        );
    }
    Ok(())
}

/// #576: an engine that resumed on `db`'s server stands in that server's own coordinates. The
/// applied position `/metrics` publishes is a place in the server's binlog, so a caught-up check
/// against the server's position means what it says, and the status row is one pair
/// ([`assert_row_is_one_pair`]). Before the fix, a resume on another server kept the cursor's
/// file and position as its applied position, frozen above the new server's binlog whenever the
/// writer's numbering ran ahead.
async fn assert_in_own_coordinates(e: &EngineProc, db: &Db, who: &str) -> Result<()> {
    wait_until(
        &format!("{who}: an applied position"),
        T_CATCH,
        || async move { Ok(e.scrape().await?.applied_position().is_some()) },
    )
    .await?;
    // Published from the first flush on, and never withdrawn.
    let applied = e
        .scrape()
        .await?
        .applied_position()
        .context("the applied position went away")?;
    if let Err(why) = in_own_binlog(db, &applied).await? {
        anyhow::bail!(
            "{who}: the applied position the engine publishes is {applied}, not a place in this \
             server's binlog: {why}"
        );
    }
    let own = {
        let mut c = db.conn().await?;
        let id = recovery::server_identity(&mut c).await?;
        c.disconnect().await.ok();
        id
    };
    assert_row_is_one_pair(db, &own, who).await
}

/// #576 on one server: an engine resumes on a cursor another server wrote, a set this server
/// covers. This is the promoted replica of `failover_async_promote_and_resume` without the pair.
/// The cursor's file is far beyond this server's own files, as the writer's cursor is to a
/// promoted replica once the writer has rotated more often (a `FLUSH BINARY LOGS` is not
/// replicated). The adoption itself already holds (by GTID, no rebuild). What this pins is where
/// the run stands afterwards:
///
/// 1. the applied position `/metrics` publishes is a place in this server's binlog, never the
///    adopted file. It was frozen there before the fix, because the gauge only grows within one
///    server's binlog. So a caught-up check against this server's position passed at once, and
///    the pair's views were compared before the engine had applied the writes on the new node;
/// 2. the status row never names this server next to the adopted file;
/// 3. a SIGKILL right after the adopted start, before any write moved anything, resumes. Before
///    the fix, the restart refused: "saved binlog position … is no longer available";
/// 4. writes on this server after the switch converge exact.
///
/// With GTIDs off (mysql80, percona84) a cursor has no set, so no other server can adopt it. The
/// scenario then proves that refusal and that the refused start leaves the row as it was.
#[test]
fn failover_adopted_cursor_moves_into_this_servers_coordinates() {
    scenario(
        "failover_adopted_cursor_moves_into_this_servers_coordinates",
        |ctx| async move {
            let kind = probe_kind(&ctx.server().base_dsn).await?;
            let (db, views) = neutral_db(&ctx, "fail_adopt", ctx.sub_seed("adopt")).await?;
            let mut e1 = start_recover(&ctx, &db, &[]).await?;
            insert_rows(&db, 50_000, 40).await?;
            recovery::recover(&mut e1, &db, T_CATCH).await?;
            e1.stop()?;
            let own = {
                let mut c = db.conn().await?;
                let id = recovery::server_identity(&mut c).await?;
                c.disconnect().await.ok();
                id
            };
            let (_, cur) = status_row(&db).await?;
            let Some((head, g)) = cur.split_once("[g=") else {
                ensure!(
                    !kind.gtid_on,
                    "a GTID server saved a cursor with no set: {cur:?}"
                );
                set_saved_identity(&db, "another-node").await?;
                let mut e = EngineProc::start(&ctx, &db, &engine_env(&[])).await?;
                expect_fatal(
                    &mut e,
                    &["the saved cursor carries no GTID set"],
                    "a set-less cursor of another server",
                )
                .await?;
                let (id, after) = status_row(&db).await?;
                ensure!(
                    id == "another-node" && after == cur,
                    "the refused start rewrote the row: {id:?} / {after:?} (was {cur:?})"
                );
                return Ok(());
            };
            let (file, pos) = head
                .rsplit_once(':')
                .with_context(|| format!("unexpected cursor shape {cur:?}"))?;
            let base = file
                .rsplit_once('.')
                .map(|(b, _)| b)
                .with_context(|| format!("unexpected binlog file name {file:?}"))?;
            // Another server's coordinates: its file, numbered past anything this server has.
            let foreign = format!("{base}.999999");
            {
                let mut c = db.conn().await?;
                exec(
                    &mut c,
                    &format!(
                        "UPDATE _lazyview_status SET server_identity = 'another-node', \
                         binlog_file = '{foreign}', binlog_cursor = '{foreign}:{pos}[g={g}'"
                    ),
                )
                .await?;
                c.disconnect().await.ok();
            }
            let owed = recovery::owed_first_builds(&db, &recovery::specs(&views)).await?;
            ensure!(
                owed.is_empty(),
                "views not live before the adoption: {owed:?}"
            );

            let mut e2 = EngineProc::start(&ctx, &db, &engine_env(&[])).await?;
            e2.wait_streaming(T_CATCH).await?;
            assert_resumed_by_gtid(&e2, "the adopted cursor")?;
            // 1. and 2.
            assert_in_own_coordinates(&e2, &db, &format!("after adopting {foreign}:{pos}")).await?;
            // 3. The crash leaves the row as it is now; the restart reads it.
            e2.kill_now()?;
            EngineProc::wait_pid_gone(e2.pid(), Duration::from_secs(30))?;
            assert_row_is_one_pair(&db, &own, "after a SIGKILL of the adopted run").await?;
            let mut e3 = EngineProc::start(&ctx, &db, &engine_env(&[])).await?;
            recovery::recover(&mut e3, &db, T_CATCH).await?;
            assert_no_rebuild("the restart after the adopted start", &e3, &owed).await?;
            // 4.
            insert_rows(&db, 51_000, 40).await?;
            recovery::recover(&mut e3, &db, T_CATCH).await?;
            recovery::assert_views_exact(&db, &views).await?;
            assert_row_is_one_pair(&db, &own, "at convergence").await?;
            e3.stop()?;
            Ok(())
        },
    );
}

// ---------------------------------------------------------------------------------------------
// failover-async pair: promote-and-resume, older restore, purged-past (§3.1/§3.2, §7.2, §7.3)
// ---------------------------------------------------------------------------------------------

/// Wait until the replica has executed everything the writer holds (the bounded wait every
/// promotion here starts from), then cut it and make it writable — the promoted-replica analogue
/// of RDS Multi-AZ: new `@@server_uuid`, its own binlog series, a continuous GTID set.
async fn promote(writer_dsn: &str, reader_dsn: &str, maria: bool) -> Result<()> {
    let want = executed_state(writer_dsn, maria).await?;

    let mut cr = connect(reader_dsn).await?;
    let waited = if maria {
        format!("SELECT MASTER_GTID_WAIT('{want}', 60)")
    } else {
        format!("SELECT WAIT_FOR_EXECUTED_GTID_SET('{want}', 60)")
    };
    let ok = scalar(&mut cr, &waited).await?;
    ensure!(
        ok.as_deref() == Some("0"),
        "the reader never reached {want}"
    );
    exec(&mut cr, if maria { "STOP SLAVE" } else { "STOP REPLICA" }).await?;
    cr.disconnect().await.ok();

    // The applier is gone before anything is written on the new writer: bounded waits on the
    // flavor's own state, at the shared 50 ms beat.
    let poll = reader_dsn.to_string();
    if maria {
        wait_until(
            "the MariaDB applier to stop",
            Duration::from_secs(60),
            || {
                let dsn = poll.clone();
                async move {
                    let mut c = connect(&dsn).await?;
                    let n = scalar_i64(
                        &mut c,
                        "SELECT COUNT(*) FROM information_schema.processlist \
                     WHERE COMMAND IN ('Slave_IO','Slave_SQL','Binlog Dump')",
                    )
                    .await?;
                    c.disconnect().await.ok();
                    Ok(n == 0)
                }
            },
        )
        .await?;
    } else {
        wait_until("the replica applier to stop", Duration::from_secs(60), || {
            let dsn = poll.clone();
            async move {
                let mut c = connect(&dsn).await?;
                let n = scalar_i64(
                    &mut c,
                    "SELECT (SELECT COUNT(*) FROM performance_schema.replication_applier_status_by_coordinator \
                            WHERE SERVICE_STATE='OFF') \
                            + (SELECT COUNT(*) FROM performance_schema.replication_connection_status \
                                WHERE CHANNEL_NAME='' AND SERVICE_STATE<>'ON')",
                )
                .await?;
                c.disconnect().await.ok();
                Ok(n >= 2)
            }
        })
        .await?;
    }
    let mut cr = connect(reader_dsn).await?;
    exec(&mut cr, "SET GLOBAL read_only=OFF").await?;
    cr.disconnect().await.ok();
    Ok(())
}

/// Whether `base` has a schema called `name` — the question the re-pair canary asks of the server
/// that is supposed to have applied it.
async fn has_schema(base: &str, name: &str) -> Result<bool> {
    let mut c = connect(base).await?;
    let n = scalar_i64(
        &mut c,
        &format!("SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name='{name}'"),
    )
    .await?;
    c.disconnect().await.ok();
    Ok(n == 1)
}

/// One statement on the writer, for the re-pair canary (clear, create, drop): each gets its own
/// connection, so a canary statement that fails cannot poison the connection a later one needs.
async fn writer_exec(dsn: &str, sql: &str) -> Result<()> {
    let mut c = connect(dsn).await?;
    let r = exec(&mut c, sql).await;
    c.disconnect().await.ok();
    r
}

/// Why a canary wait failed, in the channel's own words — and the canary taken off the writer on the
/// way out, because a leaked one would meet the next run of this scenario at its `CREATE` instead of
/// at its proof. The wait that got here waited on `has_schema`, so the message has to say what the
/// applier is doing instead: a timeout with no word from the channel would mean the wait was a window.
async fn canary_missed(
    reader_dsn: &str,
    writer_dsn: &str,
    maria: bool,
    canary: &str,
    what: &str,
    e: anyhow::Error,
) -> anyhow::Error {
    let why = applier_said(reader_dsn, maria).await;
    let _ = writer_exec(writer_dsn, &format!("DROP DATABASE IF EXISTS {canary}")).await;
    anyhow::anyhow!(
        "the re-pair canary {canary} was never seen to {what} on the reader: {why} ({e})"
    )
}

/// What the channel itself says about why it is not applying, for a failure message: the applier
/// threads' own state (both flavors keep that in `information_schema.processlist`) plus, on the
/// MySQL family, the connection/worker error text where the server keeps one. Never fails: a
/// diagnostic that can break the run is worse than no diagnostic.
async fn applier_said(base: &str, maria: bool) -> String {
    let mut c = match connect(base).await {
        Ok(c) => c,
        Err(e) => return format!("the reader is not reachable: {e}"),
    };
    let threads = scalar(
        &mut c,
        // The columns both families keep in their processlist: NAME is performance_schema's, and
        // asking for it here is how a diagnostic ends up saying nothing at all.
        "SELECT IFNULL(GROUP_CONCAT(CONCAT(ID,':',IFNULL(COMMAND,''),'/',IFNULL(STATE,'')) \
         SEPARATOR ' | '), 'no applier threads') \
         FROM information_schema.processlist WHERE USER='system user'",
    )
    .await
    .ok()
    .flatten()
    .unwrap_or_else(|| "<unreadable>".to_string());
    let err = if maria {
        None
    } else {
        scalar(
            &mut c,
            "SELECT CONCAT('io=[', IFNULL((SELECT LAST_ERROR_MESSAGE \
                     FROM performance_schema.replication_connection_status \
                     WHERE CHANNEL_NAME='' LIMIT 1), '<none>'), \
                     '] sql=[', IFNULL((SELECT LAST_ERROR_MESSAGE \
                     FROM performance_schema.replication_applier_status_by_worker LIMIT 1), '<none>'), ']')",
        )
        .await
        .ok()
        .flatten()
        .filter(|e| e != "io=[<none>] sql=[<none>]")
    };
    // Where the server keeps no error of its own to show (nothing failed, or the flavor's error
    // tables are not populated on this server — `mysql84b` starts with `--performance-schema=OFF`),
    // the status statement itself still carries the words, so the diagnostic does not go silent
    // exactly when it is needed.
    let err = match err {
        Some(e) => Some(e),
        None => status_said(&mut c, maria).await,
    };
    c.disconnect().await.ok();
    match err {
        Some(e) => format!("applier threads: {threads}; channel said: {e}"),
        None => format!("applier threads: {threads}"),
    }
}

/// The error fields of the flavor's own `SHOW REPLICA STATUS` / `SHOW SLAVE STATUS`, as one string.
/// Positional because the driver hands rows back without column names here, so this keeps the values
/// that read like a failure rather than guessing at an index that moves between versions. Diagnostic
/// only: nothing is asserted from it, and it never fails.
async fn status_said(c: &mut mysql_async::Conn, maria: bool) -> Option<String> {
    let stmt = if maria {
        "SHOW SLAVE STATUS"
    } else {
        "SHOW REPLICA STATUS"
    };
    let said: Vec<String> = rows(c, stmt)
        .await
        .ok()?
        .into_iter()
        .next()?
        .into_iter()
        .flatten()
        .filter(|v| {
            let l = v.to_lowercase();
            v.len() > 8
                && [
                    "error",
                    "duplicate",
                    "fatal",
                    "errno",
                    "could not",
                    "denied",
                ]
                .iter()
                .any(|k| l.contains(k))
        })
        .collect();
    if said.is_empty() {
        None
    } else {
        Some(said.join(" | "))
    }
}

/// Puts the writer→reader pair back the way the older-restore leg of
/// [`failover_async_promote_and_resume`] left it, which is not the way the lane found it. Measured
/// on the pre-change bytes, from the server itself (`tmp/lv-worker-promote-cleanup-pair.sh`): the
/// leg's `RESET BINARY LOGS AND GTIDS` (MySQL) / `RESET MASTER` (MariaDB) leaves the a→b channel up
/// but stopped (`IO=No SQL=No`, `Auto_Position=1`), `read_only` off, and the reader's
/// `@@GLOBAL.gtid_executed` and `@@GLOBAL.gtid_purged` holding ONLY the reader's own uuid —
/// `GTID_SUBSET(<the writer's set>, @@GLOBAL.gtid_executed)` is 0, so as far as the reader now
/// records, it has never seen one transaction of the writer's. The pair keeps looking healthy for one
/// reason only: the relay logs still remember where the IO thread stopped, and a bare
/// `STOP REPLICA; START REPLICA` on those bytes does resume and apply (also measured). That memory is
/// what the next step on the pair throws away — CI's re-pair recipe is
/// `RESET REPLICA ALL; CHANGE REPLICATION SOURCE TO ... SOURCE_AUTO_POSITION=1; START REPLICA` — and
/// once it is gone the request position is recomputed from those two sets, so the writer is asked for
/// its WHOLE history and the coordinator dies on its first non-idempotent write: 1062 "Duplicate
/// entry" on the wiring step's `INSERT INTO lvcl.entities VALUES (1,1),(2,2),(777,777)` — the shape
/// that made #556's read step red (run 48660030850: the applier died, every pair case then SKIPped
/// and `LAZYVIEW_TEST_STRICT` refused them). The mutant in this PR's evidence record pins the
/// mechanism to this file: `repair_pair` with the one `SET GLOBAL gtid_purged` below made a no-op and
/// everything else kept, and the canary is never carried — same 1062, on the same row — because
/// `RESET REPLICA` is what clears that memory, which is why the fix has to be a declared position and
/// not a start. The read step defends itself against this; a step that tests on the pair owns the
/// pair it tests on, so the leg that cut the pair puts it back.
///
/// The reader's data is declared to be the writer's executed state (`gtid_purged`), and that is the
/// truth here: the reader applied every one of those transactions before the cutover and the writer
/// has written nothing since. Then the applier is started and PROVEN with a canary, the way the
/// lane's own wiring step proves its pair — an applier that merely claims to be running is what left
/// the landmine, so the canary is the assertion, not a courtesy. One seed-named schema, three
/// questions, each a bounded wait on the fact itself: the reader must be seen NOT to have it after
/// the writer cleared it (a copy an earlier failed run left on the reader would otherwise satisfy
/// the next question without anything having been carried), to have it after the writer created it,
/// and to have lost it after the writer dropped it. `read_only` goes back on the reader too, which
/// [`promote`] lifted, and the canary arrives while it is on — the same proof the lane's own re-pair
/// step makes.
///
/// Two deliberate differences from that step, both about what this harness may not know:
///
/// * the channel is kept, not dropped. `RESET REPLICA` (without `ALL`) clears the relay logs and the
///   saved position and keeps the connection config, which holds the replication account's password:
///   `lvdoc:doc` is the lane's business (the CI step and `tmp/lvs-cluster.sh` each hardcode it) and a
///   test that dropped the channel would have to hardcode it a third time to rebuild it, then fail on
///   any lane that wires the pair with another account.
/// * the MariaDB arm declares no position: that flavor positions its applier from
///   `@@gtid_slave_pos`, and `RESET MASTER` moves only the flavor's own binlog state, not that
///   position, so restarting that applier resumes where the cutover left it instead of replaying
///   the writer's history. The lane proves that premise and the outcome together
///   (`tmp/lv-worker-promote-cleanup-pair.sh`, phase C): `RESET MASTER` on the pair's reader,
///   `@@gtid_slave_pos` `0-33414-12` -> `0-33414-12`, `@@gtid_binlog_state` `0-33414-12` -> ``, then
///   the applier carries the writer's next write. The arm runs that `RESET MASTER` itself, right
///   before the applier starts, so the reader is in exactly the state the lane measured: since the
///   leg's own reset the promoted reader has written domain-0 transactions of its own (steps 2 and
///   3: the rebuild, the rows, the purge), and under `gtid_strict_mode` the reader's binlog refuses
///   a writer transaction whose sequence number is not past them (code reading of the strict-mode
///   check, not measured here). Clearing the promoted node's own binlog series is what the MySQL
///   arm does too, and it leaves the endpoint switch that runs next on the pair a reader whose
///   state holds only the writer's pair. The arm runs in CI since #568 (the mariadb114 promote
///   step of `.github/workflows/ci.yml`).
async fn repair_pair(ctx: &Ctx, writer_dsn: &str, reader_dsn: &str, maria: bool) -> Result<()> {
    // What the writer holds now is what the reader's data is declared to be.
    let want = executed_state(writer_dsn, maria).await?;

    let mut cr = connect(reader_dsn).await?;
    let r = async {
        exec(&mut cr, if maria { "STOP SLAVE" } else { "STOP REPLICA" })
            .await
            .context("the re-pair: stopping the reader's applier")?;
        if maria {
            exec(&mut cr, "RESET MASTER")
                .await
                .context("the re-pair: clearing the promoted node's own binlog series")?;
        } else {
            exec(&mut cr, "RESET REPLICA")
                .await
                .context("the re-pair: clearing the reader's saved applier position")?;
            exec(&mut cr, "RESET BINARY LOGS AND GTIDS")
                .await
                .context("the re-pair: clearing the promoted node's own binlog series")?;
            exec(&mut cr, &format!("SET GLOBAL gtid_purged='{want}'"))
                .await
                .with_context(|| {
                    format!("the re-pair: the reader refused to be declared at {want}")
                })?;
            exec(
                &mut cr,
                "CHANGE REPLICATION SOURCE TO SOURCE_AUTO_POSITION=1",
            )
            .await
            .context("the re-pair: re-affirming the GTID start on the lane's channel")?;
        }
        exec(
            &mut cr,
            if maria {
                "START SLAVE"
            } else {
                "START REPLICA"
            },
        )
        .await
        .context("the re-pair: starting the reader's applier")?;
        exec(&mut cr, "SET GLOBAL read_only=1")
            .await
            .context("the re-pair: putting read_only back on the reader")?;
        Ok::<(), anyhow::Error>(())
    }
    .await;
    cr.disconnect().await.ok();
    r?;

    // The canary, in both directions: a GTID-safe DDL keeps the writer's data (the wiring row, the
    // other lanes' schemas) untouched, and create-then-drop proves the channel is *carrying*, not
    // merely configured. Bounded waits on the condition itself, at the shared 50 ms beat. The name
    // comes from the seed, so a canary a failed earlier run left behind is cleared first — and
    // cleared on the reader too, by the applier under test: a stale copy there would otherwise
    // satisfy the "arrived" half without anything having been carried.
    let canary = format!("lvt_repair_{:x}", ctx.sub_seed("pair-repair-canary"));
    let applied = |want_present: bool| {
        let d = reader_dsn.to_string();
        let n = canary.clone();
        move || {
            let (d, n) = (d.clone(), n.clone());
            async move { Ok(has_schema(&d, &n).await? == want_present) }
        }
    };
    // The name comes from the seed, so the wait paths take the canary off the writer on the way out
    // (see [`canary_missed`]), and the clear step below covers a run that dies at a statement itself.
    writer_exec(writer_dsn, &format!("DROP DATABASE IF EXISTS {canary}"))
        .await
        .with_context(|| format!("the re-pair: clearing any old canary {canary} on the writer"))?;
    if let Err(e) = wait_until(
        "the reader to clear the old re-pair canary",
        T_NODE,
        applied(false),
    )
    .await
    {
        return Err(canary_missed(
            reader_dsn,
            writer_dsn,
            maria,
            &canary,
            "clear (a copy an earlier run left)",
            e,
        )
        .await);
    }
    writer_exec(writer_dsn, &format!("CREATE DATABASE {canary}"))
        .await
        .with_context(|| format!("the re-pair: writing the canary {canary} on the writer"))?;
    if let Err(e) = wait_until(
        "the reader to apply the re-pair canary",
        T_NODE,
        applied(true),
    )
    .await
    {
        return Err(canary_missed(reader_dsn, writer_dsn, maria, &canary, "arrive", e).await);
    }
    writer_exec(writer_dsn, &format!("DROP DATABASE {canary}"))
        .await
        .with_context(|| format!("the re-pair: dropping the canary {canary} on the writer"))?;
    if let Err(e) = wait_until(
        "the reader to drop the re-pair canary",
        T_NODE,
        applied(false),
    )
    .await
    {
        return Err(canary_missed(reader_dsn, writer_dsn, maria, &canary, "go away", e).await);
    }

    // The channel carried both canaries, so on the MySQL family the reader comes to cover the writer's
    // state — the question the lane's wiring step asks its own pair, and asked the way that step asks
    // it: with the server's own bounded wait. One look is one moment too early, because a replica
    // shows a transaction's effect before its GTID: the commit makes the change visible in InnoDB,
    // flushes the redo log (a DDL always does), and only then adds the GTID to `gtid_executed` (run
    // 50038258820 looked in between). A reader without GTID continuity never reaches the set, so the
    // bound is what it costs to say so, not what decides it. MariaDB cannot be asked it in
    // those terms: the flavor has no MySQL-style uuid set to compare with. Its applier positions from
    // `@@gtid_slave_pos`, a `domain-server_id-seq` series of the reader's own (the lane read
    // `0-33414-12` there), which is neither a superset of the writer's state nor comparable to it.
    // What the leg does empty on that flavor is `@@gtid_binlog_state`; the lane measured that writing
    // it is reachable at runtime (`SET GLOBAL` returned rc=0) and this arm still leaves it, so the two
    // canaries above are that flavor's whole proof.
    if !maria {
        let now = executed_state(writer_dsn, maria).await?;
        let mut cr = connect(reader_dsn).await?;
        let waited = scalar(
            &mut cr,
            &format!("SELECT WAIT_FOR_EXECUTED_GTID_SET('{now}', 60)"),
        )
        .await?;
        cr.disconnect().await.ok();
        if waited.as_deref() != Some("0") {
            let has = executed_state(reader_dsn, maria)
                .await
                .unwrap_or_else(|e| format!("<{e:#}>"));
            anyhow::bail!(
                "the re-paired reader does not cover the writer's state {now}: it applied the \
                 canaries without GTID continuity (after 60 s its own executed set is {has})"
            );
        }
    }
    ctx.log(format!(
        "pair restored: the reader is at {} with the applier running and read_only=1 (canary {canary})",
        if maria { "the writer's state" } else { want.as_str() }
    ));
    Ok(())
}

/// `PURGE BINARY LOGS` up to the newest file, after moving the current writes out of it. Returns
/// the file that remains (the engine must never be asked to read anything older).
async fn purge_to_newest(db: &Db) -> Result<String> {
    let mut c = db.conn().await?;
    exec(&mut c, "FLUSH BINARY LOGS").await?;
    exec(&mut c, "FLUSH BINARY LOGS").await?;
    let logs = rows(&mut c, "SHOW BINARY LOGS").await?;
    let newest = logs
        .last()
        .and_then(|r| r.first().cloned().flatten())
        .context("the server lists no binary logs")?;
    exec(&mut c, &format!("PURGE BINARY LOGS TO '{newest}'")).await?;
    c.disconnect().await.ok();
    Ok(newest)
}

/// Async pair (§3.1/§3.2), one run per writer flavor (the lane's `LAZYVIEW_TEST_DSNS` holds both
/// writers, so `scenario` runs the MySQL and the MariaDB pair in parallel): resume by GTID on the
/// promoted node with zero rebuilds; then an older restore of that node (its GTID state emptied,
/// as a restore from an older dump of another node would leave it) stops cleanly naming the
/// missing ranges (§7.2); then a source whose binlogs moved past the saved resume point stops with
/// the §7.3 pre-check. The rebuild knob is the only path that rebuilds.
///
/// The scenario ends by putting the family back ([`repair_pair`]): the older-restore leg is what
/// takes the reader out of the pair, and a stopped applier whose GTID state is empty is a landmine
/// for anything on these servers afterwards, so the leg that cut the pair re-establishes it and
/// proves it with a canary.
#[test]
fn failover_async_promote_and_resume() {
    scenario("failover_async_promote_and_resume", |ctx| async move {
        let kind = probe_kind(&ctx.server().base_dsn).await?;
        if kind.wsrep || kind.gr {
            wrong_topology(&ctx, "the async writer/reader pair (failover-async)");
            return Ok(());
        }
        let role = if kind.maria {
            "mariadb114b"
        } else {
            "mysql84b"
        };
        let b_dsn = match role_dsn(role) {
            Some(d) => d,
            None => {
                wrong_topology(&ctx, &format!("LAZYVIEW_TEST_FAILOVER_DSNS lacks {role}"));
                return Ok(());
            }
        };
        let (db, views) = neutral_db(&ctx, "fail_prom", ctx.sub_seed("promote")).await?;
        let mut e1 = start_recover(&ctx, &db, &[]).await?;
        insert_rows(&db, 40_000, 40).await?;
        recovery::recover(&mut e1, &db, T_CATCH).await?;
        e1.stop()?;
        let (id_a, cur_a) = status_row(&db).await?;
        ensure!(!id_a.is_empty(), "no server identity saved: {id_a:?}");
        assert_set_text(kind, &cur_a, "the writer's saved cursor")?;
        // The pair is cut over only from a writer that genuinely held the views.
        assert_live_before_switch(&e1, &db, &views, "the async pair's writer").await?;

        // ---- 1. promote the replica and resume on it --------------------------------------
        let b_base = dsn_with_db(&b_dsn, "lvtest");
        promote(&ctx.server().base_dsn, &b_base, kind.maria).await?;
        let db_b = role_db(role, &b_dsn, &db.name);
        recovery::wait_table(&db_b, "items", T_NODE).await?;
        recovery::wait_table(&db_b, "_lazyview_status", T_NODE).await?;
        let mut e2 =
            resume_no_rebuild(&ctx, &db_b, &views, "resume on the promoted replica").await?;
        insert_rows(&db_b, 41_000, 40).await?; // writes flow on the promoted node
        recovery::recover(&mut e2, &db_b, T_CATCH).await?;
        recovery::assert_views_exact(&db_b, &views).await?;
        e2.stop()?;
        let (_, cur_b) = status_row(&db_b).await?;
        assert_set_text(kind, &cur_b, "the promoted node's saved cursor")?;

        // ---- 2. an older restore of that node ---------------------------------------------
        // The node comes back older than what the views consumed: its GTID state emptied, and its
        // saved state attributed to another server (which is exactly what a restore from an older
        // dump of a different node looks like to the engine). The stop names the missing side,
        // touches nothing, and the explicit knob is the only way out.
        let mut cb = connect(&b_base).await?;
        exec(
            &mut cb,
            if kind.maria {
                "RESET MASTER"
            } else {
                "RESET BINARY LOGS AND GTIDS"
            },
        )
        .await?;
        cb.disconnect().await.ok();
        set_saved_identity(&db_b, "restored-from-an-older-dump").await?;
        let mut e3 = EngineProc::start(&ctx, &db_b, &engine_env(&[])).await?;
        expect_fatal(
            &mut e3,
            &[
                "this server has not executed what the saved state consumed",
                "it is missing",
            ],
            "older restore",
        )
        .await?;
        let (id3, cur3) = status_row(&db_b).await?;
        ensure!(
            cur3 == cur_b && id3 == "restored-from-an-older-dump",
            "the refused start rewrote the saved state: {id3:?} / {cur3:?} (was {cur_b:?})"
        );
        recovery::assert_views_exact(&db_b, &views).await?; // untouched: no partial rebuild

        let mut e4 = EngineProc::start(
            &ctx,
            &db_b,
            &engine_env(&[("LAZYVIEW_ON_MISSING_BINLOG", "rebuild")]),
        )
        .await?;
        recovery::recover(&mut e4, &db_b, T_CATCH).await?;
        let bl = recovery::build_log(&e4.log_path)?;
        let s = e4.scrape().await?;
        ensure!(
            !bl.rebuilt.is_empty() || s.counter("full_rebuilds") > 0,
            "the rebuild knob did not rebuild after the refused start; log tail:\n{}",
            e4.log_tail(30)
        );
        insert_rows(&db_b, 42_000, 40).await?;
        recovery::recover(&mut e4, &db_b, T_CATCH).await?;
        recovery::assert_views_exact(&db_b, &views).await?;
        e4.stop()?;

        // ---- 3. the source purged past the saved resume point (§7.3) ----------------------
        // The node keeps moving while the engine is down and loses those binlogs; the saved
        // state is attributed to another server, so the cursor goes through the adoption rules,
        // where the pre-check stops it cleanly — before the server's own dump error, and before
        // any view is touched.
        let purged_before = purged_set(&b_base).await?;
        insert_rows(&db_b, 43_000, 10).await?;
        purge_to_newest(&db_b).await?;
        let purged_after = purged_set(&b_base).await?;
        if purged_before.is_none() || purged_before == purged_after {
            // Nothing for the pre-check to read on this server (`@@gtid_purged` absent, or it
            // does not move when binlogs are purged): the engine's answer here is the server's
            // own dump error, which the file/pos path covers on both flavors
            // (`failover_purged_past_stops`). Proven where the variable exists (MySQL).
            ctx.log(format!(
                "no purged pre-check to prove: @@gtid_purged {purged_before:?} -> {purged_after:?}"
            ));
        } else {
            set_saved_identity(&db_b, "another-node").await?;
            let mut e5 = EngineProc::start(&ctx, &db_b, &engine_env(&[])).await?;
            expect_fatal(
                &mut e5,
                &["the source has purged past the saved resume point"],
                "purged past the saved resume point",
            )
            .await?;
            recovery::assert_no_rebuild_markers(
                "the refused start past the purge point",
                "the §7.3 pre-check",
                &recovery::build_log(&e5.log_path)?,
            )?;
            let mut e6 = EngineProc::start(
                &ctx,
                &db_b,
                &engine_env(&[("LAZYVIEW_ON_MISSING_BINLOG", "rebuild")]),
            )
            .await?;
            recovery::recover(&mut e6, &db_b, T_CATCH).await?;
            recovery::assert_views_exact(&db_b, &views).await?;
            e6.stop()?;
        }

        // ---- 4. the pair, as the lane found it ----------------------------------------------
        // Legs 1 and 2 took the reader out of the family: `promote` stopped its applier and made
        // it writable, the older restore emptied the GTID state the applier positions itself by.
        // Nothing left in this scenario needs the pair, but the next thing that runs on these
        // servers does (CI's read-endpoint step is the one that already pays for it), so the leg
        // that cut the pair puts it back and proves it. See [`repair_pair`].
        repair_pair(&ctx, &ctx.server().base_dsn, &b_base, kind.maria).await?;
        Ok(())
    });
}

/// The identity a node reports (`@@server_uuid`, MariaDB's `server_id:domain`): the value the
/// engine's own server check compares.
async fn identity_of(db: &Db) -> Result<String> {
    let mut c = db.conn().await?;
    let id = recovery::server_identity(&mut c).await?;
    c.disconnect().await.ok();
    Ok(id)
}

/// The engine stops by itself at a server change behind its endpoint (#684): exit code 3, one
/// WARN that names both servers, and no `fatal:` line (a failover is an event, not an error).
async fn expect_server_change(
    e: &mut EngineProc,
    found: &str,
    expected: &str,
    who: &str,
) -> Result<()> {
    let st = e
        .wait_exit(T_FATAL)
        .with_context(|| format!("{who}: the engine did not stop at the server change"))?;
    let tail = e.log_tail(400);
    ensure!(
        st.code() == Some(3),
        "{who}: the engine exited {st}, not with the server change's exit code 3; log tail:\n{}",
        e.log_tail(40)
    );
    let said = format!(
        "the source endpoint now reaches server {found}, but the stream's positions belong to \
         server {expected}"
    );
    let named = tail
        .lines()
        .filter(|l| l.contains(&said))
        .collect::<Vec<_>>();
    ensure!(
        named.len() == 1 && named[0].contains("WARN"),
        "{who}: the stop is not one WARN naming {found} and {expected} ({} lines); log tail:\n{}",
        named.len(),
        e.log_tail(40)
    );
    ensure!(
        !tail.contains("fatal:"),
        "{who}: the server change was reported as a fatal error; log tail:\n{}",
        e.log_tail(40)
    );
    Ok(())
}

/// #684: the server behind the SAME endpoint changes under a running engine, with no restart in
/// between — a VIP or DNS failover (the RDS Multi-AZ shape), here the async pair behind one name
/// the test moves ([`endpoint::Endpoint`], a loopback relay inside the test process). Every
/// engine connection, the binlog dump, the query and the metadata sessions and the view writes,
/// goes through the name; the harness itself reads each node directly.
///
/// The writer's binlog is rotated before the switch, so its coordinates run ahead of the promoted
/// node's: the shape in which a position of one server passes a caught-up check on the other
/// (#576), and in which the writer's files do not exist on the promoted node at all. Before the
/// fix the reconnect landed on the promoted node with the writer's positions: a dump by file and
/// position asked it for a file it does not have (ERROR 1236, the views marked unusable), and a
/// dump by the set streamed on with the writer's file and position as its applied position.
///
/// 1. The run streams from A through the name, every view live and exact.
/// 2. B is promoted and the name moved to it, every open connection cut. The run ends by itself
///    before it asked B for anything: exit code 3, one WARN naming both servers. B's status row
///    is not rewritten with A's position, and no view is marked unusable there.
/// 3. The restart a supervisor makes, through the same name: the cursor is adopted by the GTID set
///    (#576's start path), with no rebuild, in B's own coordinates (no false caught-up); writes on
///    B converge exact.
/// 4. The failback: the name moves back to A, which never saw B's writes. The run on B ends the
///    same way, and the restart on A resumes from A's own row, the pair A's views and data make,
///    exact at convergence.
///
/// On MariaDB every start on the promoted node writes there before it adopts (the leadership
/// epoch), so B's state carries a `domain-server` pair of its own that A's set never saw. Before
/// #568 that pair held the GTID anchor back to A's file and position, which name nothing on B, and
/// the restart died there; the restart now asks B by the set, and steps 3 and 4 hold on both
/// flavors.
#[test]
fn failover_endpoint_switch_mid_run() {
    scenario("failover_endpoint_switch_mid_run", |ctx| async move {
        let kind = probe_kind(&ctx.server().base_dsn).await?;
        if kind.wsrep || kind.gr {
            wrong_topology(&ctx, "the async writer/reader pair (failover-async)");
            return Ok(());
        }
        let role = if kind.maria {
            "mariadb114b"
        } else {
            "mysql84b"
        };
        let Some(b_dsn) = role_dsn(role) else {
            wrong_topology(&ctx, &format!("LAZYVIEW_TEST_FAILOVER_DSNS lacks {role}"));
            return Ok(());
        };
        let (db, views) = neutral_db(&ctx, "fail_vip", ctx.sub_seed("vip")).await?;
        let db_b = role_db(role, &b_dsn, &db.name);
        let (a_at, b_at) = (
            endpoint::host_port(&ctx.server().base_dsn)?,
            endpoint::host_port(&b_dsn)?,
        );
        let ep = endpoint::Endpoint::bind(&a_at)?;
        let via = ep.dsn(&db.dsn)?;
        let env = engine_env(&[("LAZYVIEW_DSN", via.as_str())]);
        let id_a = identity_of(&db).await?;
        let id_b = identity_of(&db_b).await?;
        ensure!(
            id_a != id_b,
            "the pair's nodes report one identity ({id_a}): nothing could tell them apart"
        );

        // ---- 1. the run on A, through the name ------------------------------------------
        let mut e1 = EngineProc::start(&ctx, &db, &env).await?;
        recovery::recover(&mut e1, &db, T_CATCH).await?;
        insert_rows(&db, 60_000, 40).await?;
        recovery::recover(&mut e1, &db, T_CATCH).await?;
        assert_live_before_switch(&e1, &db, &views, "the name's first server").await?;
        {
            let mut c = db.conn().await?;
            for _ in 0..3 {
                exec(&mut c, "FLUSH BINARY LOGS").await?;
            }
            c.disconnect().await.ok();
        }

        // ---- 2. B promoted, the name moved: the run ends before it asks B anything -------
        promote(
            &ctx.server().base_dsn,
            &dsn_with_db(&b_dsn, "lvtest"),
            kind.maria,
        )
        .await?;
        let cut = ep.switch(&b_at);
        ensure!(
            cut > 0,
            "the switch cut no connection: the engine was not using the name"
        );
        expect_server_change(&mut e1, &id_b, &id_a, "the run on A").await?;
        // B's row is still the one A's run left there (it replicated): never re-attributed to B
        // next to a position of A's, and no view marked unusable.
        let (row_id, row_cur) = status_row(&db_b).await?;
        ensure!(
            row_id == id_a,
            "B's status row names {row_id:?} next to {row_cur:?}: the run that met B wrote there"
        );
        let owed = recovery::owed_first_builds(&db_b, &recovery::specs(&views)).await?;
        ensure!(
            owed.is_empty(),
            "views not live on B after the run that met it ended: {owed:?}; state rows [{}]",
            state_rows_dump(&db_b).await?
        );
        // ---- 3. the restart, through the same name: adopted by the set, B's coordinates ---
        let who = "the restart behind the moved name";
        let mut e2 = EngineProc::start(&ctx, &db_b, &env).await?;
        recovery::recover(&mut e2, &db_b, T_CATCH).await?;
        assert_resumed_by_gtid(&e2, who)?;
        assert_no_rebuild(who, &e2, &owed).await?;
        assert_in_own_coordinates(&e2, &db_b, who).await?;
        insert_rows(&db_b, 61_000, 40).await?;
        recovery::recover(&mut e2, &db_b, T_CATCH).await?;
        recovery::assert_views_exact(&db_b, &views).await?;
        assert_in_own_coordinates(&e2, &db_b, "at convergence on B").await?;

        // ---- 4. the failback to A, which never saw B's writes -----------------------------
        let cut = ep.switch(&a_at);
        ensure!(cut > 0, "the failback cut no connection");
        expect_server_change(&mut e2, &id_a, &id_b, "the run on B").await?;
        let mut e3 = EngineProc::start(&ctx, &db, &env).await?;
        recovery::recover(&mut e3, &db, T_CATCH).await?;
        insert_rows(&db, 62_000, 40).await?;
        recovery::recover(&mut e3, &db, T_CATCH).await?;
        recovery::assert_views_exact(&db, &views).await?;
        assert_in_own_coordinates(&e3, &db, "after the failback").await?;
        e3.stop()?;
        Ok(())
    });
}

// ---------------------------------------------------------------------------------------------
// Galera / PXC / GR member switches (§3.3, §3.4, §3.5)
// ---------------------------------------------------------------------------------------------

/// Wait until `dsn`'s server stops answering TCP at all (its container left the building).
async fn wait_port_gone(dsn: &str, t: Duration) -> Result<()> {
    let hostport = dsn
        .rsplit_once('@')
        .map(|(_, r)| r.split('/').next().unwrap_or(r).to_string())
        .with_context(|| format!("cannot read a host:port from a dsn: {dsn}"))?;
    wait_until("the member's port to go silent", t, || {
        let hp = hostport.clone();
        async move {
            let addr = hp
                .as_str()
                .to_socket_addrs()?
                .next()
                .with_context(|| format!("no address for {hp}"))?;
            Ok(TcpStream::connect_timeout(&addr, Duration::from_millis(50)).is_err())
        }
    })
    .await
}

/// The shared member-switch body: stream on node 1, stop the engine, shut node 1 down for good,
/// resume on node 2 — by GTID (the wsrep continuity of §3.3/§3.4), with zero rebuilds — and
/// writes then flow on node 2 with the views exact at convergence.
async fn member_switch(ctx: &Ctx, tag: &str, role: &str, kind: Kind) -> Result<()> {
    let n_dsn = match role_dsn(role) {
        Some(d) => d,
        None => {
            wrong_topology(ctx, &format!("LAZYVIEW_TEST_FAILOVER_DSNS lacks {role}"));
            return Ok(());
        }
    };
    let (db, views) = neutral_db(ctx, &format!("fail_{tag}"), ctx.sub_seed(tag)).await?;
    let mut e1 = start_recover(ctx, &db, &[]).await?;
    insert_rows(&db, 60_000, 40).await?;
    recovery::recover(&mut e1, &db, T_CATCH).await?;
    e1.stop()?;
    let (id_a, cur_a) = status_row(&db).await?;
    ensure!(!id_a.is_empty(), "no server identity saved: {id_a:?}");
    assert_set_text(kind, &cur_a, "node 1's saved cursor")?;
    // Node 2 is asked to be the survivor only after node 1 is proven to have held the views
    // (converged), and everything node 1 had committed is captured as the set node 2 must cover.
    assert_live_before_switch(&e1, &db, &views, "member switch: node 1 before it goes").await?;
    let want = executed_state(&ctx.server().base_dsn, kind.maria).await?;

    // Node 1 is gone — not frozen, not silenced: `SHUTDOWN`, and its container never comes back
    // (the compose services have `restart: "no"`; the runner tears the family down anyway). What
    // survives is what every member kept through wsrep: the rows, the metadata, and the
    // cluster-continuous GTID state the plan's §3.3/§3.4 rest on.
    let mut c1 = db.conn().await?;
    let _ = exec(&mut c1, "SHUTDOWN").await; // the connection dies with the server
    c1.disconnect().await.ok();
    wait_port_gone(&ctx.server().base_dsn, T_NODE).await?;

    let db_n = role_db(role, &n_dsn, &db.name);
    recovery::wait_table(&db_n, "items", T_NODE).await?;
    recovery::wait_table(&db_n, "_lazyview_status", T_NODE).await?;
    // The survivor is still applying what the group certified while node 1 stood: read its
    // metadata only after it covers node 1's committed state (a table-only wait would pass on a
    // node that has not applied the last builds yet).
    wait_covers(&dsn_with_db(&n_dsn, "lvtest"), &want, kind.maria).await?;
    let mut e2 = resume_no_rebuild(ctx, &db_n, &views, &format!("member switch to {role}")).await?;
    let (_, cur_n) = status_row(&db_n).await?;
    assert_set_text(kind, &cur_n, &format!("{role}'s saved cursor"))?;
    ctx.log(format!(
        "{role}: resumed by GTID with node 1 gone; cursor {cur_n}"
    ));
    insert_rows(&db_n, 61_000, 40).await?;
    recovery::recover(&mut e2, &db_n, T_CATCH).await?;
    recovery::assert_views_exact(&db_n, &views).await?;
    e2.stop()?;
    Ok(())
}

/// Galera (§3.3): the plan's blocking proof — read node 1, lose it, resume on node 2 with
/// `wsrep_gtid_mode` continuity, oracle clean, no rebuild.
#[test]
fn failover_galera_member_switch() {
    scenario("failover_galera_member_switch", |ctx| async move {
        let kind = probe_kind(&ctx.server().base_dsn).await?;
        if !kind.maria || !kind.wsrep {
            wrong_topology(&ctx, "a MariaDB wsrep member (galera114)");
            return Ok(());
        }
        member_switch(&ctx, "galera", "galera114-2", kind).await
    });
}

/// PXC 8.4 (§3.4): the same member switch on the MySQL GTID text (the rules the plan puts in
/// `percona.rs` are the engine's; this is the proof they hold on the cluster).
#[test]
fn failover_pxc_member_switch() {
    scenario("failover_pxc_member_switch", |ctx| async move {
        let kind = probe_kind(&ctx.server().base_dsn).await?;
        if kind.maria || !kind.wsrep {
            wrong_topology(&ctx, "a MySQL-family wsrep member (pxc84)");
            return Ok(());
        }
        member_switch(&ctx, "pxc", "pxc84-2", kind).await
    });
}

/// The leadership lease on a server that refuses named locks (#569): PXC's default
/// `pxc_strict_mode=ENFORCING` answers `GET_LOCK` with ERROR 1105, and leadership is then the lease
/// on the instance's `_lazyview_status` row (`src/coord.rs`, `LEASE_TAKE`). Two instances with one
/// `LAZYVIEW_INSTANCE_ID`: exactly one leads, the other stands by without moving the epoch while the
/// leader renews past a whole lease; the leader killed, the standby takes over within the lease and
/// a beat; a leader stopped cleanly gives the lease back and its standby takes over within a beat.
/// Only keyed views: a keyless one cannot get a table on this server at all (#945).
#[test]
fn failover_pxc_lease_standby() {
    scenario("failover_pxc_lease_standby", |ctx| async move {
        let kind = probe_kind(&ctx.server().base_dsn).await?;
        if kind.maria || !kind.wsrep {
            wrong_topology(&ctx, "a MySQL-family wsrep member (pxc84)");
            return Ok(());
        }
        let db = ctx.new_db("lease_pxc").await?;
        let mut c = db.conn().await?;
        exec_all(&mut c, &recovery::neutral_ddl()).await?;
        ensure_lazyview_table(&mut c).await?;
        let views: Vec<recovery::View> = recovery::neutral_views()
            .into_iter()
            .filter(|v| v.spec.name != "v_join")
            .collect();
        add_views(&mut c, &recovery::specs(&views)).await?;
        exec_all(
            &mut c,
            &recovery::seed_statements(ctx.sub_seed("lease"), 50),
        )
        .await?;
        c.disconnect().await.ok();

        let env = engine_env(&recovery::lease_env());
        let ms = |i: usize| -> Result<Duration> {
            Ok(Duration::from_millis(recovery::lease_env()[i].1.parse()?))
        };
        let (beat, lease) = (ms(0)?, ms(1)?);
        // What a takeover may take besides the lease and the beat it is tried at: the standby's
        // two statements and the scrape that sees the result (20 ms apart).
        let observe = Duration::from_millis(500);
        let refused = "the named lock is skipped";

        let mut a = EngineProc::start(&ctx, &db, &env).await?;
        a.wait_streaming(T_CATCH).await?;
        let a_log = a.log_tail(400);
        ensure!(
            a_log.matches(refused).count() == 1,
            "the first instance did not log the refusal exactly once, so this server's GET_LOCK \
             was not refused and the scenario proves no lease (log tail:\n{})",
            a.log_tail(30)
        );
        let (epoch0, _, _) = lease_row(&db).await?;

        let mut b = EngineProc::start(&ctx, &db, &env).await?;
        b.wait_scrape(T_CATCH, "the second instance to stand by", |s| {
            s.gauge("standby") == 1.0
        })
        .await?;
        // The leader renews past a whole lease and two beats more while the second one waits:
        // every poll reads the lease row on the server's clock, and the epoch must not move.
        let (_, from_us, _) = lease_row(&db).await?;
        let need_us = i64::try_from((lease + 2 * beat).as_micros())?;
        let lease_us = i64::try_from(lease.as_micros())?;
        let (a_ref, b_ref, db_ref) = (&a, &b, &db);
        wait_until(
            "the leader to renew its lease past a whole lease while the other instance stands by",
            T_CATCH,
            || async move {
                let (epoch, renewed_us, age_us) = lease_row(db_ref).await?;
                ensure!(
                    epoch == epoch0,
                    "the epoch moved from {epoch0} to {epoch} under a live leader: the standby took \
                     its lease"
                );
                ensure!(
                    age_us < lease_us,
                    "the live leader's lease ran out: last renewed {age_us} us ago, lease {lease_us} us"
                );
                let sb = b_ref.scrape().await?;
                ensure!(
                    sb.gauge("standby") == 1.0 && sb.gauge("streaming") == 0.0,
                    "the second instance stopped standing by under a live leader: {}",
                    sb.state_line()
                );
                let sa = a_ref.scrape().await?;
                ensure!(
                    sa.counter("leader_fenced") == 0 && sa.gauge("streaming") == 1.0,
                    "the leader lost its leadership to a standby: {}",
                    sa.state_line()
                );
                Ok(renewed_us >= from_us + need_us)
            },
        )
        .await?;
        ctx.log(format!(
            "epoch {epoch0}: one leader, one standby over more than a lease ({lease:?}, beat {beat:?})"
        ));

        // The leader dies without a word: its lease runs out and the standby takes it.
        a.kill_now()?;
        a.wait_exit(T_FATAL)?;
        let t_kill = Instant::now();
        b.wait_scrape(lease + beat + observe, "the standby to take over", |s| {
            s.gauge("standby") == 0.0
        })
        .await
        .with_context(|| format!("no takeover within lease {lease:?} + beat {beat:?}"))?;
        let took = t_kill.elapsed();
        b.wait_streaming(T_CATCH).await?;
        let (epoch1, _, _) = lease_row(&db).await?;
        ensure!(
            epoch1 == epoch0 + 1,
            "one takeover moved the epoch from {epoch0} to {epoch1}"
        );
        ensure!(
            b.log_tail(400).contains("took over as active instance"),
            "the second instance streams without having taken over"
        );
        recovery::measured(format!(
            "failover_pxc_lease_standby: leader killed, standby took over in {took:?} \
             (lease {lease:?}, beat {beat:?})"
        ));

        // A clean stop gives the lease back: the next standby takes over at its next beat, long
        // before the lease would have run out.
        let mut c3 = EngineProc::start(&ctx, &db, &env).await?;
        c3.wait_scrape(T_CATCH, "the third instance to stand by", |s| {
            s.gauge("standby") == 1.0
        })
        .await?;
        b.stop()?;
        let t_stop = Instant::now();
        ensure!(
            b.log_tail(60).contains("leadership lease released"),
            "the leader stopped cleanly without giving its lease back: {}",
            b.log_tail(15)
        );
        c3.wait_scrape(
            beat + observe,
            "the standby to take over the released lease",
            |s| s.gauge("standby") == 0.0,
        )
        .await
        .with_context(|| format!("a released lease was not taken within a beat ({beat:?})"))?;
        let released = t_stop.elapsed();
        c3.wait_streaming(T_CATCH).await?;
        let (epoch2, _, _) = lease_row(&db).await?;
        ensure!(
            epoch2 == epoch1 + 1,
            "the takeover of a released lease moved the epoch from {epoch1} to {epoch2}"
        );
        recovery::measured(format!(
            "failover_pxc_lease_standby: leader stopped, its released lease taken in {released:?} \
             (beat {beat:?})"
        ));
        c3.stop()?;
        Ok(())
    });
}

/// The test instance's lease row as the server reads it: `(epoch, updated_at in microseconds since
/// the Unix epoch, microseconds since updated_at on the server's NOW)`. `UNIX_TIMESTAMP` of a
/// `TIMESTAMP` column is its stored value, with no time zone in between.
async fn lease_row(db: &Db) -> Result<(i64, i64, i64)> {
    let mut c = db.conn().await?;
    let row = scalar(
        &mut c,
        "SELECT CONCAT_WS(',', `epoch`, CAST(UNIX_TIMESTAMP(`updated_at`) * 1000000 AS SIGNED), \
         TIMESTAMPDIFF(MICROSECOND, `updated_at`, NOW(6))) FROM `_lazyview_status` \
         WHERE `instance_id` = 'test'",
    )
    .await?
    .context("no status row for instance `test`")?;
    c.disconnect().await.ok();
    let f: Vec<i64> = row
        .split(',')
        .map(|v| {
            v.parse::<i64>()
                .with_context(|| format!("lease row {row:?}"))
        })
        .collect::<Result<_>>()?;
    ensure!(f.len() == 3, "lease row {row:?}");
    Ok((f[0], f[1], f[2]))
}

/// GR single-primary (§3.5): members stamp with the group uuid, so a primary change is a
/// non-event for the cursor — stop the group on the primary, wait for the election (bounded, at
/// the shared 50 ms beat), resume on the new primary with no rebuild.
#[test]
fn failover_gr_primary_change() {
    scenario("failover_gr_primary_change", |ctx| async move {
        let kind = probe_kind(&ctx.server().base_dsn).await?;
        if kind.maria || kind.wsrep || !kind.gr {
            wrong_topology(&ctx, "a Group Replication member (gr84)");
            return Ok(());
        }
        let roles: Vec<(String, String)> = ["gr84-2", "gr84-3"]
            .iter()
            .filter_map(|n| role_dsn(n).map(|d| (n.to_string(), d)))
            .collect();
        if roles.len() < 2 {
            wrong_topology(
                &ctx,
                "LAZYVIEW_TEST_FAILOVER_DSNS lacks gr84-2 and/or gr84-3",
            );
            return Ok(());
        }
        let (db, views) = neutral_db(&ctx, "fail_gr", ctx.sub_seed("gr")).await?;
        let mut e1 = start_recover(&ctx, &db, &[]).await?;
        insert_rows(&db, 70_000, 40).await?;
        recovery::recover(&mut e1, &db, T_CATCH).await?;
        e1.stop()?;
        let (_, cur_a) = status_row(&db).await?;
        assert_set_text(kind, &cur_a, "the primary's saved cursor")?;
        // The election runs only from a primary that genuinely held the views, and everything it
        // had committed is captured first: the survivor keeps applying the certified queue after
        // the stop, so that is the set it must cover before its metadata is read.
        assert_live_before_switch(&e1, &db, &views, "the primary before it leaves the group")
            .await?;
        let want = executed_state(&ctx.server().base_dsn, false).await?;

        let mut c1 = db.conn().await?;
        exec(&mut c1, "STOP GROUP_REPLICATION").await?;
        c1.disconnect().await.ok();
        // The election: the bounded wait for the condition itself, at the shared 50 ms beat.
        let t0 = Instant::now();
        let mut elected: Option<(String, String)> = None;
        while elected.is_none() {
            for (name, dsn) in &roles {
                let mut c = connect(&dsn_with_db(dsn, "lvtest")).await?;
                let role = scalar(
                    &mut c,
                    "SELECT MEMBER_ROLE FROM performance_schema.replication_group_members \
                     WHERE MEMBER_ID=@@server_uuid",
                )
                .await
                .ok()
                .flatten();
                c.disconnect().await.ok();
                if role.as_deref() == Some("PRIMARY") {
                    elected = Some((name.clone(), dsn.clone()));
                    break;
                }
            }
            ensure!(
                t0.elapsed() < T_NODE,
                "no survivor became PRIMARY within {T_NODE:?}"
            );
            if elected.is_none() {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
        let (name, dsn) = elected.unwrap();
        ctx.log(format!("the group elected {name}"));
        let db_n = role_db(&name, &dsn, &db.name);
        recovery::wait_table(&db_n, "items", T_NODE).await?;
        recovery::wait_table(&db_n, "_lazyview_status", T_NODE).await?;
        // The new primary is still draining its certified queue: read its metadata only once it
        // covers everything the old primary had committed.
        wait_covers(&dsn_with_db(&dsn, "lvtest"), &want, false).await?;
        // The group uuid is what makes a primary change a non-event, so the resume must be the
        // GTID one; a file/pos resume on the new primary would prove nothing.
        let mut e2 =
            resume_no_rebuild(&ctx, &db_n, &views, &format!("primary change to {name}")).await?;
        insert_rows(&db_n, 71_000, 40).await?;
        recovery::recover(&mut e2, &db_n, T_CATCH).await?;
        recovery::assert_views_exact(&db_n, &views).await?;
        e2.stop()?;
        Ok(())
    });
}
