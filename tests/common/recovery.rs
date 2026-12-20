//! The kill-and-recover suite's own machinery (plan `tmp/out/lvs-perf/plan/breakdown.md` §2, PR2;
//! the binary that uses it is `tests/chaos_recovery.rs`).
//!
//! [`super::engineproc`] owns the process (spawn, endpoints, signals, `/proc`) and the seeded
//! kill-point *picker*; this file owns what a scenario does with it: the waits that place a kill on
//! an observable ([`wait_kill_point`]), the three times a recovery prints ([`recover`], [`Table`]),
//! the exactness check, and the paced writer that keeps a backlog in flight while a signal lands.
//!
//! Rules kept:
//! * **Nothing per binlog event.** Every function here runs once per kill or once per poll of a
//!   bounded wait, from the harness; the engine is untouched, which is why PR2 is tests only.
//! * **No path holds a whole view.** Exactness is one row of server-side aggregates
//!   ([`checksum`]) — `oracle::fingerprint` fetches every row, so it is deliberately not used here.
//! * **Neutral names.** [`neutral_ddl`], [`neutral_views`] and [`start_writer`] use `entities`,
//!   `items`, `links`; nothing here is named after an application.
//! * **Definitions live where every other test puts them** — the `_lazyview` rows
//!   [`super::add_views`] writes. There is no control store, so there is nothing else to write to,
//!   and the workload's DML is the source's own data (owner's rule of 2026-11-15).

use super::*;

use super::engineproc::{EngineProc, KillPoint, Rng, Scraped};
use super::soakcheck::percentiles;
use anyhow::{ensure, Context};

/// What one killed process took to come back, in seconds **from its spawn** (the owner's ruling:
/// "process start" is the health port answering, and spawn→answer is the other half of that
/// number). PR2 records these; it asserts no budget — PR5 of the plan sets budgets from the
/// distribution these times build up across the suite's runs: the integration cells run it at the
/// harness defaults (no workflow sets `LAZYVIEW_TEST_RECOVERY_KILLS` or
/// `LAZYVIEW_TEST_RECOVERY_LOOP`, so 3 kills and a loop of 5 is what CI measures), and a hand run
/// before a release can size the loops by env instead.
#[derive(Debug, Clone, Copy)]
pub struct Times {
    /// Spawn → `/startupz` answered: spawn, config parse, first listen.
    pub boot_s: f64,
    /// Spawn → the first scrape with `streaming == 1`.
    pub stream_s: f64,
    /// Spawn → caught up (`/readyz` green and the source's position applied).
    pub catch_s: f64,
    /// Whether `/livez` answered non-200 at any poll of the catch-up wait (review item 20: how
    /// close a catch-up comes to the 120 s liveness limit). Recorded, never asserted.
    pub livez_red: bool,
}

impl Times {
    /// The instance-lock, connect and catalog-load component: everything between the health port
    /// answering and the binlog stream opening (plan §3 candidates 2 and 3).
    pub fn lock_s(&self) -> f64 {
        (self.stream_s - self.boot_s).max(0.0)
    }
}

/// One measured kill, and the table the plan asks for: per-kill lines plus p50/p95/max per mode.
#[derive(Default)]
pub struct Table {
    rows: Vec<(String, String, Times)>,
}

impl Table {
    /// Records one kill and prints it past the harness's stdout capture (so a *green* run's log
    /// holds the numbers, like `engineproc::measured`).
    pub fn record(&mut self, mode: &str, point: &str, t: Times, extra: impl AsRef<str>) {
        engineproc::measured(format!(
            "{mode} kill #{:02} at {point}: boot {:.3}s lock-wait {:.3}s streaming {:.3}s \
             caught-up {:.3}s livez_red={} {}",
            self.rows.len() + 1,
            t.boot_s,
            t.lock_s(),
            t.stream_s,
            t.catch_s,
            t.livez_red,
            extra.as_ref()
        ));
        self.rows.push((mode.to_string(), point.to_string(), t));
    }

    fn col(&self, mode: &str, f: impl Fn(&Times) -> f64) -> Vec<f64> {
        self.rows
            .iter()
            .filter(|(m, _, _)| m == mode)
            .map(|(_, _, t)| f(t))
            .collect()
    }

    /// `n`, p50/p95/max of each time, per mode (`percentiles` of the soak harness: nearest rank).
    /// Printed by every mode, which is the acceptance criterion of the PR's table.
    pub fn summary(&self) {
        let mut modes: Vec<&str> = self.rows.iter().map(|(m, _, _)| m.as_str()).collect();
        modes.sort_unstable();
        modes.dedup();
        for m in modes {
            let pts: Vec<&str> = self
                .rows
                .iter()
                .filter(|(x, _, _)| x == m)
                .map(|(_, p, _)| p.as_str())
                .collect();
            let (b50, b95, bmax) = percentiles(&self.col(m, |t| t.boot_s));
            let (l50, l95, lmax) = percentiles(&self.col(m, Times::lock_s));
            let (s50, s95, smax) = percentiles(&self.col(m, |t| t.stream_s));
            let (c50, c95, cmax) = percentiles(&self.col(m, |t| t.catch_s));
            let red = self
                .rows
                .iter()
                .filter(|(x, _, t)| x == m && t.livez_red)
                .count();
            engineproc::measured(format!(
                "{m} over {} kills at [{}]: boot p50={b50:.3} p95={b95:.3} max={bmax:.3}; \
                 lock-wait p50={l50:.3} p95={l95:.3} max={lmax:.3}; streaming p50={s50:.3} \
                 p95={s95:.3} max={smax:.3}; caught-up p50={c50:.3} p95={c95:.3} max={cmax:.3}; \
                 livez-red {red}",
                self.rows.iter().filter(|(x, _, _)| x == m).count(),
                pts.join(", ")
            ));
        }
    }
}

/// The observable that defines each [`KillPoint`], so a kill lands where the plan says and a rerun
/// with the same seed lands at the same place. `backlog` is the source's position as of the moment
/// the caller put work in flight; `spawn_pos` is the applied position (or `None`) when the process
/// spawned, which is what "a position save has run" compares against.
///
/// `Startup`, `Setup` and `Shutdown` need no wait — the caller kills, or stops, right away.
pub async fn wait_kill_point(
    e: &EngineProc,
    p: KillPoint,
    backlog: &Position,
    spawn_pos: &Option<Position>,
    t: Duration,
) -> Result<()> {
    match p {
        KillPoint::Startup | KillPoint::Setup | KillPoint::Shutdown => Ok(()),
        KillPoint::FirstBuild => {
            e.wait_scrape(t, "a view building", |s| s.gauge("views_building") > 0.0)
                .await?;
            Ok(())
        }
        KillPoint::CatchUp => {
            let want = backlog.clone();
            e.wait_scrape(t, "a backlog to catch up", move |s| {
                s.gauge("streaming") == 1.0
                    && s.applied_position().as_ref().is_some_and(|a| *a < want)
            })
            .await?;
            Ok(())
        }
        KillPoint::Steady => {
            let want = backlog.clone();
            e.wait_scrape(t, "steady state", move |s| {
                s.gauge("streaming") == 1.0
                    && s.gauge("inflight_rows") == 0.0
                    && s.applied_position().as_ref().is_some_and(|a| *a >= want)
            })
            .await?;
            Ok(())
        }
        KillPoint::PositionSave => {
            let began = spawn_pos.clone();
            e.wait_scrape(t, "the applied position to advance", move |s| {
                s.gauge("streaming") == 1.0
                    && match (&began, s.applied_position()) {
                        (None, Some(_)) => true,
                        (Some(a), Some(b)) => b > *a,
                        _ => false,
                    }
            })
            .await?;
            Ok(())
        }
        // A flush genuinely in flight with the target transaction open, in **either** supervisor
        // mode. The caller holds `LOCK TABLES … WRITE` on the view table (`hold_writer_lock`), so
        // the engine's write there cannot commit. Which proof `/metrics` gives depends on how the
        // engine runs the flush, so the wait accepts the one the running mode can give and nothing
        // else can satisfy it while the table is ours:
        //   * supervisor on (`adaptive`/`fixed`): the write goes through the refresh supervisor's
        //     admission budget, which publishes `inflight_rows` > 0 for the rows being written;
        //   * supervisor `off`: the flush is sequential on the binlog loop (`SupervisorMode::Off`,
        //     `src/config.rs`) and the `inflight_rows` gauge is **never moved** — only the
        //     supervisor's `Budget` counts rows in it (`src/supervisor.rs`; #599 made that counter
        //     the gauge itself) — so the blocked write instead parks the loop on the flush future
        //     and the loop's own heartbeat stops advancing.
        // `WEDGE_AGE` sits far above the healthy beat (the suite runs a 1 s binlog and lock beat)
        // and far below the 120 s liveness stall, so a streaming engine's beat only ages that far
        // when the loop is stuck inside the flush. Requiring the applied position still short of the
        // backlog keeps a caught-up process from passing as "in flight" — the state is proved, not
        // guessed, which is what the no-SKIP rule asks of a green leg.
        KillPoint::Swap => {
            const WEDGE_AGE: f64 = 5.0;
            let want = backlog.clone();
            e.wait_scrape(t, "a flush in flight", move |s| {
                s.gauge("streaming") == 1.0
                    && s.applied_position().as_ref().is_some_and(|a| *a < want)
                    && (s.gauge("inflight_rows") > 0.0
                        || s.gauge("heartbeat_age_seconds") >= WEDGE_AGE)
            })
            .await?;
            Ok(())
        }
    }
}

/// Waits until the engine is **actively flushing** a backlog it has read but not yet applied — the
/// window `m3` cuts the link in. Unlike the blocked-swap [`wait_kill_point`] arm it does not assume
/// the harness is holding the target table: here the flush is real and fast, so it neither parks the
/// loop (no stale beat) nor, under `SupervisorMode::Off`, moves the supervisor-only `inflight_rows`
/// gauge. The mode-independent proof it is underway is the engine's **own** `flushes` counter
/// advancing while the applied position is still short of `backlog`: a completed flush between two
/// polls means the flushes are churning through the backlog, so the cut is armed during dense
/// catch-up rather than at an idle moment. Same reading under every supervisor mode, because
/// `flushes` belongs to the engine, not to the supervisor.
pub async fn wait_flush_underway(e: &EngineProc, backlog: &Position, t: Duration) -> Result<()> {
    let start = e.scrape().await?.counter("flushes");
    let want = backlog.clone();
    e.wait_scrape(t, "the engine to be flushing the backlog", move |s| {
        s.gauge("streaming") == 1.0
            && s.applied_position().as_ref().is_some_and(|a| *a < want)
            && s.counter("flushes") > start
    })
    .await?;
    Ok(())
}

/// Brings a process that was just spawned (or killed and restarted) back to the point a measurement
/// ends: `/startupz`, `streaming == 1`, then everything the source held when this call began applied
/// and written — `/readyz` green, `inflight_rows` back to zero, and the engine's own saved position
/// at or past the target (the applied counter is only published once something has been applied, so
/// a process that had nothing to write proves it through `_lazyview_status`).
///
/// `/livez` is sampled on every poll of that wait that has not yet seen the caught-up state,
/// which is review item 20's measurement. The wait itself runs on the shared 50 ms helper
/// ([`wait_until`]): two consecutive caught-up polls are the condition, so a process that merely
/// flickers across the target once does not end the measurement.
pub async fn recover(e: &mut EngineProc, src: &Db, t: Duration) -> Result<Times> {
    let boot_s = e.wait_startup(t).await?.as_secs_f64();
    let stream_s = e.wait_streaming(t).await?.as_secs_f64();
    // The saved rows count only where they name this server: `target` is a place in this server's
    // binlog, and a row still holding the position another server wrote (an adopted cursor before
    // the engine saved one of this server's) compares with it by the accident of file numbering.
    // That comparison passed at once on the promoted replica of #576, and the views were checked
    // before the engine had applied the writes it was waiting for.
    let (target, identity) = {
        let mut c = src.conn().await?;
        let p = server_position(&mut c).await?;
        let id = server_identity(&mut c).await?;
        c.disconnect().await.ok();
        (p, id)
    };
    // The two consecutive-poll stability and the `/livez` sampling are measured state, so they
    // live in thread-safe handles the poll closure owns on every call (the scenario futures are
    // spawned `Send`, so `Cell`/`RefCell` are out: atomics and `Mutex`, the harness idiom); the
    // 50 ms beat belongs to the shared helper.
    let eng = &*e;
    let rounds = std::sync::atomic::AtomicU32::new(0);
    let red = std::sync::atomic::AtomicBool::new(false);
    let last = std::sync::Mutex::new(String::from("no scrape yet"));
    let saved = std::sync::Mutex::new(None::<Position>);
    let (rounds, red, last, saved) = (&rounds, &red, &last, &saved);
    let identity = identity.as_str();
    wait_until("the engine to catch up to the source", t, || {
        let (eng, src, target, rounds, red, last, saved) =
            (eng, src, target.clone(), rounds, red, last, saved);
        async move {
            let s = eng.scrape().await?;
            let sv = saved_position_of_server(src, identity).await?;
            let read = sv.as_ref().is_some_and(|p| *p >= target);
            let applied = s.applied_position().as_ref().is_some_and(|p| *p >= target);
            *last.lock().unwrap_or_else(|e| e.into_inner()) = s.state_line();
            *saved.lock().unwrap_or_else(|e| e.into_inner()) = sv;
            if s.gauge("streaming") == 1.0 && s.gauge("inflight_rows") == 0.0 && (read || applied) {
                rounds.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                if rounds.load(std::sync::atomic::Ordering::Relaxed) >= 2 {
                    return Ok(true);
                }
            } else {
                rounds.store(0, std::sync::atomic::Ordering::Relaxed);
            }
            if eng.get("/livez", false).await?.0 != 200 {
                red.store(true, std::sync::atomic::Ordering::Relaxed);
            }
            Ok(false)
        }
    })
    .await
    .with_context(|| {
        format!(
            "{} never caught up to {target} within {t:?} (last: {}; saved: {:?}); log tail:\n{}",
            e.label,
            *last.lock().unwrap_or_else(|e| e.into_inner()),
            *saved.lock().unwrap_or_else(|e| e.into_inner()),
            e.log_tail(15)
        )
    })?;
    e.wait_ready(t).await?;
    Ok(Times {
        boot_s,
        stream_s,
        catch_s: e.spawned_at.elapsed().as_secs_f64(),
        livez_red: red.load(std::sync::atomic::Ordering::Relaxed),
    })
}

/// The highest position any `_lazyview_status` row of this schema holds — the position a replacement
/// resumes from, and the counter a crash loop's forward progress is measured on (the same reading
/// `soakchaos::max_saved_position` makes, over this suite's own schemas).
pub async fn saved_position(db: &Db) -> Result<Option<Position>> {
    let mut c = db.conn().await?;
    let best = saved_position_on(&mut c).await;
    c.disconnect().await.ok();
    best
}

pub async fn saved_position_on(conn: &mut Conn) -> Result<Option<Position>> {
    best_saved_position(conn, "").await
}

/// [`saved_position`] over the rows that name `identity` (see [`server_identity`]) as the server
/// their position belongs to. A binlog position is a place in one server's binlog. A row whose
/// position another server wrote (a cursor adopted after a failover, before the engine saved one
/// of this server's) is above or below this server's positions only by the accident of file
/// numbering (#576), so a comparison with this server's position must not count it.
pub async fn saved_position_of_server(db: &Db, identity: &str) -> Result<Option<Position>> {
    let mut c = db.conn().await?;
    let filter = format!(
        " WHERE CAST(`server_identity` AS CHAR) = '{}'",
        identity.replace('\\', "\\\\").replace('\'', "''")
    );
    let best = best_saved_position(&mut c, &filter).await;
    c.disconnect().await.ok();
    best
}

/// The identity the engine saves for the server `conn` talks to, by the engine's own rule
/// (`server_identity` in `src/engine/connect.rs`): `@@server_uuid` on the MySQL family,
/// `server_id:gtid_domain_id` on MariaDB, which has no `server_uuid`.
pub async fn server_identity(conn: &mut Conn) -> Result<String> {
    let version = scalar(conn, "SELECT VERSION()").await?.unwrap_or_default();
    let sql = if version.to_ascii_lowercase().contains("mariadb") {
        "SELECT CAST(CONCAT(@@server_id, ':', @@gtid_domain_id) AS CHAR)"
    } else {
        "SELECT CAST(@@server_uuid AS CHAR)"
    };
    Ok(scalar(conn, sql).await?.unwrap_or_default())
}

/// The highest `binlog_file`/`binlog_pos` of the `_lazyview_status` rows `filter` (a `WHERE`
/// clause, or empty) keeps.
async fn best_saved_position(conn: &mut Conn, filter: &str) -> Result<Option<Position>> {
    let rows = rows(
        conn,
        &format!(
            "SELECT CAST(`binlog_file` AS CHAR), CAST(`binlog_pos` AS CHAR) FROM `_lazyview_status`{filter}"
        ),
    )
    .await?;
    let mut best: Option<Position> = None;
    for r in rows {
        let file = r.first().and_then(|v| v.clone()).unwrap_or_default();
        if file.is_empty() {
            continue;
        }
        let p = Position {
            pos: r
                .get(1)
                .and_then(|v| v.clone())
                .unwrap_or_default()
                .parse()
                .unwrap_or(0),
            file,
        };
        if best.as_ref().is_none_or(|b| p > *b) {
            best = Some(p);
        }
    }
    Ok(best)
}

/// Waits until `/proc` says the process is stopped, i.e. the `SIGSTOP` was actually delivered. A
/// process read a moment after `freeze` can still be `R` (or `D` in a syscall), and a "pull the
/// plug" mode that measures a takeover from a host that is not yet dead measures nothing — so the
/// scenario waits on the shared 50 ms helper, and fails loudly if the stop never lands.
pub async fn wait_frozen(pid: u32, t: Duration) -> Result<()> {
    let last = std::sync::atomic::AtomicU8::new(0);
    let last = &last;
    wait_until(&format!("pid {pid} to be stopped"), t, || {
        let last = &*last;
        async move {
            let st = engineproc::proc_state(pid);
            if let Some(s) = st {
                last.store(s as u8, std::sync::atomic::Ordering::Relaxed);
            }
            Ok(st == Some('T'))
        }
    })
    .await
    .with_context(|| {
        let seen = match last.load(std::sync::atomic::Ordering::Relaxed) {
            0 => None,
            b => Some(char::from(b)),
        };
        format!(
            "pid {pid} is in state {seen:?}, not stopped, {t:?} after SIGSTOP: this mode measures \
             nothing"
        )
    })
}

/// Waits until a position *persisted* in `_lazyview_status` is past `since`, and returns it. The
/// point a crash-loop kill must land after: `applied_position` moves before the row is written, so
/// a kill placed on the counter can land in the window where the instance applied events nobody has
/// recorded yet — which is the tail this mode measures rather than the fact it asserts. Polls on
/// the shared 50 ms helper.
pub async fn wait_position_saved(
    db: &Db,
    since: &Option<Position>,
    t: Duration,
) -> Result<Position> {
    let began = since.clone();
    let last = std::sync::Mutex::new(None::<Position>);
    let last = &last;
    wait_until("a saved position to advance", t, || {
        let (db, began, last) = (db, began.clone(), last);
        async move {
            let now = saved_position(db).await?;
            let advanced = now
                .as_ref()
                .is_some_and(|p| began.as_ref().is_none_or(|b| p > b));
            *last.lock().unwrap_or_else(|e| e.into_inner()) = now;
            Ok(advanced)
        }
    })
    .await
    .with_context(|| {
        format!(
            "no position save advanced {began:?} within {t:?} (the row still holds {:?})",
            *last.lock().unwrap_or_else(|e| e.into_inner())
        )
    })?;
    let p = saved_position(db)
        .await?
        .context("a position was saved past the wait, then the row read empty")?;
    Ok(p)
}

/// Waits until `table` is there — the point a swap can actually land on. A scenario that induces a
/// swap holds a lock on a *live* view table (plan §2 M1: a flush blocked mid-swap with its target
/// transaction open), and a process killed before its first build has no table to swap into: there
/// the wait fails loudly instead of a lock on a missing table reading as a swap. Polls on the
/// shared 50 ms helper.
pub async fn wait_table(db: &Db, table: &str, t: Duration) -> Result<()> {
    wait_until(&format!("`{table}` to appear in `{}`", db.name), t, || {
        let (db, table) = (db, table.to_string());
        async move {
            let mut c = db.conn().await?;
            let r = table_exists(&mut c, &table).await;
            c.disconnect().await.ok();
            r
        }
    })
    .await
    .with_context(|| {
        format!(
            "`{table}` never appeared in `{}` within {t:?} — nothing to swap into",
            db.name
        )
    })
}

/// `(rows, checksum)` of `from` — a table name or a `(SELECT …) x` — with every column cast to text
/// and folded by `CRC32` **on the server**: one row crosses the wire, so exactness never costs a
/// copy of the view. Two tables agree when both numbers do.
pub async fn checksum(conn: &mut Conn, from: &str, cols: &[&str]) -> Result<(i64, i64)> {
    let parts = cols
        .iter()
        .map(|c| format!("COALESCE(CAST({} AS CHAR), '<null>')", ident(c)))
        .collect::<Vec<_>>()
        .join(", ");
    let r = rows(
        conn,
        &format!(
            "SELECT COUNT(*), COALESCE(SUM(CAST(CRC32(CONCAT_WS('|', {parts})) AS SIGNED)), 0) \
             FROM {from}"
        ),
    )
    .await?;
    let one = r.first().context("the server answered no row")?;
    let n: i64 = one
        .first()
        .and_then(|v| v.clone())
        .context("no row count")?
        .parse()?;
    let h: i64 = one
        .get(1)
        .and_then(|v| v.clone())
        .context("no checksum")?
        .parse()?;
    Ok((n, h))
}

/// One view of the neutral set: its definition and the columns [`checksum`] reads, in the order the
/// `SELECT` lists them.
#[derive(Debug, Clone)]
pub struct View {
    pub spec: ViewSpec,
    pub cols: Vec<&'static str>,
}

/// The three neutral tables: parents `entities`, driven rows `items`, and `links` hanging off them.
pub fn neutral_ddl() -> Vec<String> {
    vec![
        "CREATE TABLE entities (id BIGINT PRIMARY KEY, name VARCHAR(32) NOT NULL, \
         region VARCHAR(16) NOT NULL)"
            .to_string(),
        "CREATE TABLE items (id BIGINT PRIMARY KEY, entity_id BIGINT NOT NULL, qty INT NOT NULL, \
         price DECIMAL(10,2) NOT NULL)"
            .to_string(),
        "CREATE TABLE links (id BIGINT PRIMARY KEY, item_id BIGINT NOT NULL, \
         tag VARCHAR(16) NOT NULL)"
            .to_string(),
    ]
}

/// Every view is one the engine maintains incrementally — a filter/projection, an SPJ join, a
/// grouped aggregate. No full-mode view is in this set on purpose: `full_rebuilds` is a *global*
/// counter (`src/metrics.rs:65`), so a whole-refreshing view sharing the schema would make "an
/// incremental view never fell back to a rebuild" unreadable (the same reason `tests/efficiency.rs`
/// gives each scenario its own minimal view set).
pub fn neutral_views() -> Vec<View> {
    vec![
        View {
            spec: ViewSpec::new(
                "v_items",
                Kind::Incremental,
                "SELECT id, qty, price FROM items WHERE qty > 10",
            ),
            cols: vec!["id", "qty", "price"],
        },
        View {
            spec: ViewSpec::new(
                "v_join",
                Kind::Incremental,
                "SELECT i.id AS id, e.name AS name, l.tag AS tag, i.price AS price \
                 FROM items i JOIN entities e ON e.id = i.entity_id \
                 JOIN links l ON l.item_id = i.id",
            ),
            cols: vec!["id", "name", "tag", "price"],
        },
        View {
            spec: ViewSpec::new(
                "v_agg",
                Kind::Incremental,
                "SELECT e.region AS region, COUNT(*) AS n, SUM(i.price) AS total \
                 FROM items i JOIN entities e ON e.id = i.entity_id GROUP BY e.region",
            ),
            cols: vec!["region", "n", "total"],
        },
    ]
}

/// Seeded inserts: 8 entities, `n` items over them, one link on every second item.
pub fn seed_statements(seed: u64, n: usize) -> Vec<String> {
    let mut rng = Rng::new(seed);
    let mut out = Vec::new();
    for id in 1..=8i64 {
        out.push(format!(
            "INSERT INTO entities (id, name, region) VALUES ({id}, 'e{id}', 'r{}')",
            id % 4
        ));
    }
    for id in 1..=n as i64 {
        let e = 1 + rng.below(8) as i64;
        out.push(format!(
            "INSERT INTO items (id, entity_id, qty, price) VALUES ({id}, {e}, {}, '{}.{:02}')",
            rng.below(40) as i64,
            rng.below(500),
            rng.below(100)
        ));
        if id % 2 == 0 {
            out.push(format!(
                "INSERT INTO links (id, item_id, tag) VALUES ({id}, {id}, 't{}')",
                rng.below(6)
            ));
        }
    }
    out
}

/// Every view of the neutral set exact against its own definition over the base tables: the same
/// aggregate read twice (plan §2: views exact against the oracle after *every* kill, so no lost and
/// no duplicated row).
pub async fn assert_views_exact(db: &Db, views: &[View]) -> Result<()> {
    let mut c = db.conn().await?;
    let r = assert_on(&mut c, views).await;
    c.disconnect().await.ok();
    r
}

pub async fn assert_on(conn: &mut Conn, views: &[View]) -> Result<()> {
    for v in views {
        let got = checksum(conn, &ident(&v.spec.name), &v.cols).await?;
        let want = checksum(conn, &format!("({}) lv_expected", v.spec.select), &v.cols).await?;
        ensure!(
            got == want,
            "view `{}` is not exact: the materialized table holds {got:?}, its definition over \
             the base tables holds {want:?}",
            v.spec.name
        );
    }
    Ok(())
}

/// Stops the engine's next flush by taking the view table away from it: `LOCK TABLES … WRITE` held
/// across an open session, which is how a swap is induced black-box (plan §2 M1 — the N-01/N-02
/// mechanic of a flush waiting with its target transaction open). A row lock would not do: the rows
/// a flush writes are not the rows a `SELECT … FOR UPDATE` of today's contents locks, so the engine
/// would simply finish the very flush the scenario means to catch in flight. `lock_wait_timeout`
/// keeps a flush that is already wedged from wedging the harness with it. The caller must hand the
/// connection back ([`release`]) — the lock is the point, so is letting go of it.
pub async fn hold_writer_lock(db: &Db, table: &str) -> Result<Conn> {
    let mut c = db.conn().await?;
    exec(&mut c, "SET SESSION lock_wait_timeout = 30").await?;
    exec(&mut c, &format!("LOCK TABLES {} WRITE", ident(table)))
        .await
        .with_context(|| "holding the view table the swap must wait behind".to_string())?;
    Ok(c)
}

pub async fn release(mut c: Conn) {
    let _ = exec(&mut c, "UNLOCK TABLES").await;
    c.disconnect().await.ok();
}

/// A paced writer on the neutral schema: inserts, updates and deletes on `items` and `links`, at
/// `per_tick` statements every `tick`, from its own connection. This is what puts a backlog in
/// flight when a kill or a cut lands, and what the drain-to-zero measurement drains. The id space
/// rolls (the oldest rows are deleted as new ones go in), so a long run does not grow the tables.
pub struct Writer {
    stop: watch::Sender<bool>,
    h: Option<tokio::task::JoinHandle<u64>>,
}

impl Writer {
    pub fn start(db: &Db, seed: u64, per_tick: u32, tick: Duration) -> Result<Writer> {
        let (stop, mut gone) = watch::channel(false);
        let dsn = db.dsn.clone();
        let h = tokio::spawn(async move {
            let mut rng = Rng::new(seed);
            let mut conn = match connect(&dsn).await {
                Ok(c) => c,
                Err(_) => return 0,
            };
            let mut seq: i64 = 100_000;
            let mut done: u64 = 0;
            loop {
                tokio::select! {
                    _ = tokio::time::sleep(tick) => {}
                    _ = gone.changed() => if *gone.borrow() { return done },
                }
                for _ in 0..per_tick {
                    seq += 1;
                    let stmts: Vec<String> = match seq % 5 {
                        0 => vec![format!(
                            "UPDATE items SET qty = qty + 1, price = price + 1 WHERE id = {}",
                            1 + rng.below(200) as i64
                        )],
                        1 | 2 => vec![format!(
                            "INSERT INTO items (id, entity_id, qty, price) VALUES ({seq}, {}, {}, '{}.50')",
                            1 + rng.below(8) as i64,
                            rng.below(40) as i64,
                            rng.below(500)
                        )],
                        3 => vec![
                            format!(
                                "INSERT INTO links (id, item_id, tag) VALUES ({seq}, {seq}, 'w{}')",
                                rng.below(6)
                            ),
                            format!("INSERT INTO items (id, entity_id, qty, price) VALUES ({seq}, {}, 20, '9.50')", 1 + rng.below(8) as i64),
                        ],
                        _ => vec![
                            format!("DELETE FROM links WHERE id = {}", seq - 40),
                            format!("DELETE FROM items WHERE id = {}", seq - 40),
                        ],
                    };
                    for s in stmts {
                        // A lock the engine's own write holds (or a deadlock with another writer) is
                        // transient: the statement is retried once on a fresh connection, and a
                        // failure that survives is counted as a lost statement, which the caller
                        // asserts against zero.
                        let mut tries = 0;
                        loop {
                            tries += 1;
                            match exec(&mut conn, &s).await {
                                Ok(()) => break,
                                Err(e) if tries < 3 && is_transient(&e) => {
                                    match connect(&dsn).await {
                                        Ok(c) => conn = c,
                                        Err(e2) => {
                                            failed(&s, &e2);
                                            return done;
                                        }
                                    }
                                }
                                Err(e) => failed(&s, &e),
                            }
                        }
                        done += 1;
                    }
                }
            }
        });
        Ok(Writer { stop, h: Some(h) })
    }

    /// Stops the writer and returns how many statements it ran. A writer that died early (its
    /// connection could not be established) returns fewer than it was asked for; the caller asserts
    /// against that.
    pub async fn stop(mut self) -> Result<u64> {
        let _ = self.stop.send(true);
        let h = self.h.take().context("the writer was already stopped")?;
        let n = h.await.context("the writer task panicked")?;
        Ok(n)
    }
}

fn failed(stmt: &str, e: &anyhow::Error) {
    use std::io::Write as _;
    let _ = writeln!(
        std::io::stderr(),
        "WRITER statement failed (not transient, or its third try): {}: {e:#}",
        clip(stmt, 90)
    );
}

/// `LAZYVIEW_TEST_RECOVERY_KILLS` (default 3, and 3 is the N every CI run measures: no workflow of
/// this repo sets it, so the gate runs the default and a bigger N is a hand run's dial —
/// `LAZYVIEW_TEST_RECOVERY_KILLS=20` beside `tmp/lvs-suite.sh` is how a run before a release sizes
/// the loops): how many kills a mode measures. Kept out of the scenario bodies so the gate and a
/// hand run differ only by env.
pub fn kills_n() -> usize {
    std::env::var("LAZYVIEW_TEST_RECOVERY_KILLS")
        .ok()
        .and_then(|v| v.trim().parse::<usize>().ok())
        .filter(|v| (1..=100).contains(v))
        .unwrap_or(3)
}

/// `LAZYVIEW_TEST_RECOVERY_LOOP` (default 5, the plan's crash loop): how many consecutive kills,
/// each landing during the previous recovery.
pub fn loop_k() -> usize {
    std::env::var("LAZYVIEW_TEST_RECOVERY_LOOP")
        .ok()
        .and_then(|v| v.trim().parse::<usize>().ok())
        .filter(|v| (2..=100).contains(v))
        .unwrap_or(5)
}

/// The lease the leadership lock lives on, as a scenario sets it (`LAZYVIEW_LOCK_LEASE_MS` and its
/// beat): short enough that a frozen host's lock is freed inside the scenario's patience, and
/// printed with the takeover time so a "lease PRs absent" run reads differently from this one.
pub fn lease_env() -> [(&'static str, &'static str); 2] {
    [
        ("LAZYVIEW_LOCK_HEARTBEAT_MS", "1000"),
        ("LAZYVIEW_LOCK_LEASE_MS", "4000"),
    ]
}

/// Counters a replacement's own `/metrics` must not move past once it was killed or fenced: the
/// rows it wrote to view tables, and the flushes that wrote them.
pub struct WriteCounters {
    pub rows: u64,
    pub flushes: u64,
    pub fenced: u64,
}

impl WriteCounters {
    pub fn of(s: &Scraped) -> WriteCounters {
        WriteCounters {
            rows: s.counter("mv_rows_inserted")
                + s.counter("mv_rows_upserted")
                + s.counter("mv_rows_deleted"),
            flushes: s.counter("flushes"),
            fenced: s.counter("leader_fenced"),
        }
    }
}

// ---------------------------------------------------------------------------------------------
// M2's lever: control-store links that go silent with the host behind them (#472)
// ---------------------------------------------------------------------------------------------

type Shared<T> = std::sync::Arc<std::sync::Mutex<T>>;

/// A TCP forwarder in front of one of an engine's control-store sessions (`LAZYVIEW_TEST_LOCK_DSN`,
/// `LAZYVIEW_TEST_META_DSN`). It passes bytes both ways until [`SilentLink::silence`]; from then on
/// every connection open at that moment stays open and carries nothing more in either direction,
/// not even its close: what a host whose packets are lost sees — no answer, no FIN, no RST. A
/// connection opened after the silence passes bytes as before, so a session the engine opens anew
/// (the lock's rejoin) reaches the server.
///
/// What the engine sends into a silenced connection never reaches the server, so the link is the
/// only witness of it: every MySQL command it swallows is kept, worded, for [`SilentLink::heard`]
/// — whether or not the process that sent it is still alive to be scraped.
///
/// One command is no news: the execute of a statement whose prepare was the connection's last command
/// before the silence. The engine asked its write gate before it began that statement, and a freeze can
/// fall between the two packets (CI run 49950411419, mariadb131); no gate can take the second one back.
/// So that execute, at most one per connection, goes on to the server, and [`SilentLink::finished`]
/// keeps the server's answer: the `epoch` in its `WHERE` has to make it match no row. An execute of a
/// statement that was prepared earlier begins anew and is heard like everything else, although a freeze
/// between the gate and that one packet would look the same.
///
/// Why M2 needs it: `SIGSTOP` alone freezes the process but not its kernel, which still takes the
/// server's close of the expired lock session and hands it over at `SIGCONT`, so the woken beat fails
/// within microseconds and the window in which only the write gate can stop a flush is a scheduler's
/// coin toss (#472 needed CI's sixth flavor to lose it once). With the lock link silent the woken
/// beat waits out its whole bound (one heartbeat): the window a woken host behind a slow or lossy
/// path to its control store really has.
///
/// One task per direction per connection, and nothing per byte beyond the copy until the silence;
/// every task is aborted with the link (`Drop`), so no path leaves a forwarder running.
pub struct SilentLink {
    listen: u16,
    generation: std::sync::Arc<std::sync::atomic::AtomicU64>,
    heard: Shared<Vec<String>>,
    finished: Shared<Vec<Finished>>,
    hold: std::sync::Arc<Hold>,
    /// When a byte last passed the link, either way.
    passed: Shared<Instant>,
    conns: Shared<Vec<tokio::task::JoinHandle<()>>>,
    accept: tokio::task::JoinHandle<()>,
}

/// A statement begun before the silence and executed after it ([`SilentLink::finished`]).
#[derive(Debug, Clone)]
pub struct Finished {
    pub sql: String,
    /// What the server answered, once it has. The families differ in shape and both are kept as
    /// they arrived: MySQL puts an info string in the OK packet of an `UPDATE`
    /// (`Rows matched: 0  Changed: 0  Warnings: 0`) and the link keeps that text, MariaDB sends no
    /// info string at all and the link keeps the OK body itself, whose first field is the affected
    /// row count as a length-encoded integer. [`Finished::matched_rows`] reads the one number both
    /// shapes carry.
    pub answer: Option<String>,
}

impl Finished {
    /// The rows the statement matched, from the two shapes of [`Finished::answer`]: the first run of
    /// digits after `Rows matched` where the server sent the info string, the OK body's length-encoded
    /// affected-row count where it did not. `None` when the answer has not come back, is an error
    /// packet, or is a count too large to have survived the link's lossy read of the packet as text
    /// (only the low bytes are exact) — a shape it cannot read is the caller's loud failure, never a
    /// pass. A result set would read as its column count, so this asks about a statement the caller
    /// knows is a write, as [`SilentLink::finished`] guarantees.
    pub fn matched_rows(&self) -> Option<u64> {
        let answer = self.answer.as_deref()?;
        if let Some(at) = answer.find("Rows matched") {
            return answer[at + "Rows matched".len()..]
                .chars()
                .skip_while(|c| !c.is_ascii_digit())
                .take_while(char::is_ascii_digit)
                .collect::<String>()
                .parse()
                .ok();
        }
        // No info string: the OK body is `affected_rows`, `last_insert_id`, status (2), warnings (2).
        // A length-encoded integer below 251 is one byte, and only bytes below 0x80 are certain to
        // have survived being carried as text.
        let first = *answer.as_bytes().first()?;
        (first < 0x80).then_some(first as u64)
    }
}

/// The answer to one prepare, kept back on purpose ([`SilentLink::hold_prepare`]).
struct Hold {
    /// Part of the statement's text; taken by the first prepare that has it.
    of: std::sync::Mutex<Option<String>>,
    at: tokio::sync::watch::Sender<HoldAt>,
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum HoldAt {
    Open,
    Held,
    Released,
    Delivered,
}

impl SilentLink {
    /// Listens on a loopback port and forwards each connection to `db`'s server.
    pub async fn start(db: &Db) -> Result<SilentLink> {
        let o = mysql_async::Opts::from_url(&db.dsn).context("the DSN the link forwards to")?;
        SilentLink::to(format!("{}:{}", o.ip_or_hostname(), o.tcp_port())).await
    }

    async fn to(upstream: String) -> Result<SilentLink> {
        use std::sync::atomic::Ordering;
        let l = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .context("bind the silent link's listener")?;
        let listen = l.local_addr().context("the silent link's port")?.port();
        let generation = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
        let heard: Shared<Vec<String>> = Default::default();
        let finished: Shared<Vec<Finished>> = Default::default();
        let hold = std::sync::Arc::new(Hold {
            of: Default::default(),
            at: tokio::sync::watch::Sender::new(HoldAt::Open),
        });
        let passed = std::sync::Arc::new(std::sync::Mutex::new(Instant::now()));
        let conns: Shared<Vec<tokio::task::JoinHandle<()>>> = Default::default();
        let (g, h, c) = (generation.clone(), heard.clone(), conns.clone());
        let (f, held, p) = (finished.clone(), hold.clone(), passed.clone());
        let accept = tokio::spawn(async move {
            while let Ok((client, _)) = l.accept().await {
                // The generation this connection belongs to: a silence ends it, not the ones after.
                let born = g.load(Ordering::SeqCst);
                let (g, h, upstream) = (g.clone(), h.clone(), upstream.clone());
                let (f, held, p) = (f.clone(), held.clone(), p.clone());
                let task = tokio::spawn(async move {
                    let Ok(server) = tokio::net::TcpStream::connect(&upstream).await else {
                        return;
                    };
                    let (cr, cw) = client.into_split();
                    let (sr, sw) = server.into_split();
                    let wire: Shared<Wire> = Default::default();
                    tokio::join!(
                        silent_pipe(
                            cr,
                            sw,
                            born,
                            g.clone(),
                            wire.clone(),
                            Side::Engine(h),
                            &f,
                            &held,
                            &p
                        ),
                        silent_pipe(sr, cw, born, g, wire, Side::Server, &f, &held, &p)
                    );
                });
                c.lock().unwrap().push(task);
            }
        });
        Ok(SilentLink {
            listen,
            generation,
            heard,
            finished,
            hold,
            passed,
            conns,
            accept,
        })
    }

    /// The DSN an engine's control-store session uses through this link: the engine's own (its
    /// least-privilege user, as [`EngineProc`] gives it), over TCP only — `mysql_async` would
    /// otherwise switch a `127.0.0.1` connection to the server's unix socket and bypass the link.
    pub fn dsn(&self, db: &Db) -> Result<String> {
        let own = match std::env::var("LAZYVIEW_TEST_ENGINE_USER") {
            Ok(u) if !u.trim().is_empty() => dsn_with_user(&db.dsn, u.trim()),
            _ => db.dsn.clone(),
        };
        let d = super::toxi::dsn_via_proxy(&own, self.listen)?;
        let sep = if d.contains('?') { '&' } else { '?' };
        Ok(format!("{d}{sep}prefer_socket=false"))
    }

    /// From now on, every connection open through the link carries nothing more, either way.
    pub fn silence(&self) {
        self.generation
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }

    /// The commands the engine sent into the silenced connections, in order and worded (a
    /// `COM_QUIT` is a goodbye, not a command, and is left out).
    pub fn heard(&self) -> Vec<String> {
        self.heard.lock().unwrap().clone()
    }

    /// The statements the engine had begun before the silence and executed after it.
    pub fn finished(&self) -> Vec<Finished> {
        self.finished.lock().unwrap().clone()
    }

    /// Waits until nothing has passed the link for `idle`. No event says that an engine has nothing
    /// more to say, but a statement that its write gate has let through is sent at once: with `idle`
    /// longer than the time between two saves, none is under way and none is due.
    pub async fn quiet_for(&self, idle: Duration, bound: Duration) -> Result<()> {
        wait_until("the control link to fall quiet", bound, || {
            let quiet = self.passed.lock().unwrap().elapsed() >= idle;
            async move { Ok(quiet) }
        })
        .await
    }

    /// Closes every connection open through the link, so that the engine opens new ones, on which no
    /// statement has been prepared yet.
    pub fn cut(&self) {
        for h in self.conns.lock().unwrap().drain(..) {
            h.abort();
        }
    }

    /// Keeps back the server's answer to the next prepare of a statement with `part` in its text: the
    /// engine then stands between the prepare and the execute until [`SilentLink::release`].
    pub fn hold_prepare(&self, part: &str) {
        *self.hold.of.lock().unwrap() = Some(part.to_string());
    }

    /// Waits until such an answer is kept back.
    pub async fn held(&self, bound: Duration) -> Result<()> {
        self.hold_reaches(HoldAt::Held, bound).await
    }

    /// Hands the answer over: it is in the engine's socket when this returns, read or not.
    pub async fn release(&self, bound: Duration) -> Result<()> {
        self.hold.at.send_replace(HoldAt::Released);
        self.hold_reaches(HoldAt::Delivered, bound).await
    }

    async fn hold_reaches(&self, at: HoldAt, bound: Duration) -> Result<()> {
        let mut now = self.hold.at.subscribe();
        tokio::time::timeout(bound, now.wait_for(|x| *x == at))
            .await
            .with_context(|| format!("the kept answer was not {at:?} within {bound:?}"))?
            .context("the link is gone")?;
        Ok(())
    }
}

impl Drop for SilentLink {
    fn drop(&mut self) {
        self.accept.abort();
        for h in self.conns.lock().unwrap().drain(..) {
            h.abort();
        }
    }
}

/// What one [`SilentLink`] connection has said, as far as its witness needs it: the SQL of every
/// statement the client prepared, by the id the server gave it, so an execute swallowed after the
/// silence is worded by what it runs rather than by a number.
#[derive(Default)]
struct Wire {
    /// The text of a `COM_STMT_PREPARE` whose answer has not come back yet.
    asked: Option<String>,
    prepared: std::collections::HashMap<u32, String>,
    /// The text of the last prepare while no other command has followed it: the statement a freeze at
    /// this moment would cut in two.
    begun: Option<String>,
    /// The [`Finished`] statement whose answer is next.
    answering: Option<usize>,
}

/// Whose bytes a [`silent_pipe`] reads; the engine's come with the list its lost commands go to.
enum Side {
    Engine(Shared<Vec<String>>),
    Server,
}

/// One direction of a [`SilentLink`] connection. Until the silence it forwards every byte and reads
/// the MySQL packets as they pass (a 3-byte length, a sequence id, the payload) for the [`Wire`].
/// After it, what arrives — bytes or the close — is lost on the way and both ends are held open: the
/// peer reads nothing, ever. The engine's direction still reads the lost bytes, and every command in
/// them is kept, worded, in its list, but for the execute that completes a statement
/// ([`SilentLink::finished`]): that one is forwarded, and the server's direction reads its answer.
#[allow(clippy::too_many_arguments)]
async fn silent_pipe(
    mut from: tokio::net::tcp::OwnedReadHalf,
    mut to: tokio::net::tcp::OwnedWriteHalf,
    born: u64,
    now: std::sync::Arc<std::sync::atomic::AtomicU64>,
    wire: Shared<Wire>,
    side: Side,
    finished: &Shared<Vec<Finished>>,
    hold: &Hold,
    passed: &Shared<Instant>,
) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut buf = vec![0u8; 16 * 1024];
    let mut unread = Vec::new();
    loop {
        let n = from.read(&mut buf).await.unwrap_or(0);
        let silenced = now.load(std::sync::atomic::Ordering::SeqCst) != born;
        *passed.lock().unwrap() = Instant::now();
        unread.extend_from_slice(&buf[..n]);
        let mut through = Vec::new();
        let mut keep_back = false;
        for (seq, payload) in mysql_packets(&mut unread) {
            let mut w = wire.lock().unwrap();
            match &side {
                Side::Engine(heard) if seq == 0 => {
                    let Some(said) = command_words(&payload, &w) else {
                        continue;
                    };
                    let begun = w.begun.take();
                    match begun.filter(|sql| said == execute_words(sql)) {
                        Some(sql) if silenced => {
                            let mut f = finished.lock().unwrap();
                            w.answering = Some(f.len());
                            f.push(Finished { sql, answer: None });
                            through = mysql_packet(seq, &payload);
                        }
                        _ if silenced => heard.lock().unwrap().push(said),
                        _ if payload[0] == COM_STMT_PREPARE => {
                            w.asked = Some(sql_text(&payload[1..]));
                            w.begun = w.asked.clone();
                        }
                        _ => {}
                    }
                }
                Side::Server if silenced => {
                    if let Some(i) = w.answering.take() {
                        let all = String::from_utf8_lossy(&payload);
                        let info = all.find("Rows matched").map_or(&*all, |at| &all[at..]);
                        finished.lock().unwrap()[i].answer = Some(info.to_string());
                    }
                }
                // The first answer to a prepare: `0x00`, then the statement id.
                Side::Server if seq == 1 && w.asked.is_some() => {
                    let sql = w.asked.take().unwrap_or_default();
                    if payload.len() >= 5 && payload[0] == 0x00 {
                        let mut of = hold.of.lock().unwrap();
                        if of.as_ref().is_some_and(|part| sql.contains(part)) {
                            *of = None;
                            keep_back = true;
                        }
                        let id =
                            u32::from_le_bytes([payload[1], payload[2], payload[3], payload[4]]);
                        w.prepared.insert(id, sql);
                    }
                }
                _ => {}
            }
        }
        if silenced {
            if n == 0 || (!through.is_empty() && to.write_all(&through).await.is_err()) {
                std::future::pending::<()>().await;
            }
            continue;
        }
        if keep_back {
            let mut at = hold.at.subscribe();
            hold.at.send_replace(HoldAt::Held);
            if at.wait_for(|x| *x == HoldAt::Released).await.is_err() {
                return;
            }
        }
        if n == 0 || to.write_all(&buf[..n]).await.is_err() {
            return;
        }
        if keep_back {
            hold.at.send_replace(HoldAt::Delivered);
        }
    }
}

const COM_STMT_PREPARE: u8 = 0x16;

fn mysql_packet(seq: u8, payload: &[u8]) -> Vec<u8> {
    let mut out = (payload.len() as u32).to_le_bytes()[..3].to_vec();
    out.push(seq);
    out.extend_from_slice(payload);
    out
}

/// The packets complete in `bytes`, drained as `(sequence id, payload)`; a packet that has not fully
/// arrived stays for the next read.
fn mysql_packets(bytes: &mut Vec<u8>) -> Vec<(u8, Vec<u8>)> {
    let mut out = Vec::new();
    let mut at = 0;
    while bytes.len() >= at + 4 {
        let len = usize::from(bytes[at])
            | usize::from(bytes[at + 1]) << 8
            | usize::from(bytes[at + 2]) << 16;
        if bytes.len() < at + 4 + len {
            break;
        }
        out.push((bytes[at + 3], bytes[at + 4..at + 4 + len].to_vec()));
        at += 4 + len;
    }
    bytes.drain(..at);
    out
}

fn sql_text(p: &[u8]) -> String {
    String::from_utf8_lossy(p).chars().take(160).collect()
}

fn execute_words(sql: &str) -> String {
    format!("COM_STMT_EXECUTE `{sql}`")
}

/// A client command, worded for [`SilentLink::heard`]; `None` for the two that ask the server for
/// nothing: `COM_QUIT`, a goodbye, and `COM_STMT_CLOSE`, with which the driver's statement cache drops
/// an old entry, also between a prepare and its execute.
fn command_words(payload: &[u8], w: &Wire) -> Option<String> {
    let c = *payload.first()?;
    Some(match c {
        0x01 | 0x19 => return None,
        0x03 => format!("COM_QUERY `{}`", sql_text(&payload[1..])),
        COM_STMT_PREPARE => format!("COM_STMT_PREPARE `{}`", sql_text(&payload[1..])),
        0x17 if payload.len() >= 5 => {
            let id = u32::from_le_bytes([payload[1], payload[2], payload[3], payload[4]]);
            match w.prepared.get(&id) {
                Some(sql) => execute_words(sql),
                None => format!("COM_STMT_EXECUTE of statement {id}"),
            }
        }
        c => format!("command 0x{c:02x}"),
    })
}

// ---------------------------------------------------------------------------------------------
// The R1 proof: a whole-view build is allowed, a rebuild of an incrementally maintained view is not
// ---------------------------------------------------------------------------------------------

/// The specs of a neutral view set, for [`owed_first_builds`] (it reads the targets the way the
/// definitions name them, which is the only naming the engine's state rows use).
pub fn specs(views: &[View]) -> Vec<ViewSpec> {
    views.iter().map(|v| v.spec.clone()).collect()
}

/// One whole-view build, as the engine itself announced it: `info!(view = …, targets = …, …,
/// "building")` (`src/engine/build.rs:184`). Exactly one of that line or its routine twin
/// `debug!("rebuilding")` (`:182`) is written per build, and every one of them — routine or
/// not — moves `full_rebuilds` once (`:193`). That pair of facts is what tells the two things the
/// counter conflates apart, and why the counter is never read on its own (see
/// [`assert_first_builds`]).
#[derive(Debug)]
pub struct Build {
    /// The `view=` field.
    pub view: String,
    /// The `targets=` field, split: one line names every target the build covers.
    pub targets: Vec<String>,
    /// The line itself, so a failure quotes the engine rather than the harness's summary of it.
    pub line: String,
}

/// What one engine process's own log says about whole-view builds ([`build_log`]).
#[derive(Default, Debug)]
pub struct BuildLog {
    /// The `info!("building")` lines: every build the process performed that the engine did not
    /// call routine.
    pub builds: Vec<Build>,
    /// Every line carrying the word `rebuilding` — the engine's own words for handing a view it
    /// already maintains incrementally to the whole-view path:
    /// `warn!("{why}; rebuilding all views")` (`src/engine/startup.rs:945`),
    /// `warn!("cannot resume, rebuilding: {e:#}")` (`:1202`) and
    /// `warn!("binlog position {…} purged; rebuilding all views")` (`src/engine/stream.rs:1150`).
    /// All three are `warn!`, so the harness's default engine filter `lazyview=info,warn`
    /// (tests/common/engineproc.rs:998-1004) shows them without `LAZYVIEW_TEST_LOG`. The per-view
    /// routine marker at `src/engine/build.rs:182` is `debug!` and joins this list only when
    /// `LAZYVIEW_TEST_LOG` puts debug on the filter — which is why it is never the only proof,
    /// and why [`assert_first_builds`] also reads the counter against the `building` lines.
    pub rebuilt: Vec<String>,
}

/// `phrase` occurs in `line` as a word of its own, not as the tail of a longer one: `rebuilding all
/// views` carries `rebuilding` and does **not** carry `building view=`, and
/// `building view=v_items targets=source` the other way round. That is how the two kinds of build
/// line are told apart without parsing the line around them.
fn has_word(line: &str, phrase: &str) -> bool {
    line.match_indices(phrase).any(|(i, _)| {
        !line.as_bytes()[..i]
            .last()
            .is_some_and(|b| b.is_ascii_alphanumeric())
    })
}

/// One streaming pass over the process's own log: the builds it announced and the rebuild markers it
/// carries. Line by line, never the whole file — a log's size is the engine's business, and reading
/// one whole into memory is how the harness OOMed itself on 2026-11-18 (the rule
/// [`super::engineproc::tail_lines`] was written for). A log that is not there yet (a child that died
/// before its first line) reads empty.
pub fn build_log(path: &std::path::Path) -> Result<BuildLog> {
    use std::io::BufRead;
    let mut out = BuildLog::default();
    let Ok(file) = std::fs::File::open(path) else {
        return Ok(out);
    };
    let mut r = std::io::BufReader::new(file);
    let mut line = String::new();
    loop {
        line.clear();
        if r.read_line(&mut line)? == 0 {
            break;
        }
        if has_word(&line, "building view=") {
            let field = |k: &str| {
                let pat = format!("{k}=");
                line.split(pat.as_str())
                    .nth(1)
                    .and_then(|s| s.split_whitespace().next())
                    .map(str::to_string)
            };
            out.builds.push(Build {
                view: field("view").unwrap_or_default(),
                targets: field("targets")
                    .map(|t| t.split(',').map(|s| s.trim().to_string()).collect())
                    .unwrap_or_default(),
                line: line.trim_end().to_string(),
            });
        }
        if has_word(&line, "rebuilding") {
            out.rebuilt.push(line.trim_end().to_string());
        }
    }
    Ok(out)
}

/// The `(view, target)` pairs a process started **now** still owes a whole-view build of, read from
/// the engine's own metadata: the definitions of `defs` whose state row is not `ready` **and**
/// `managed` — exactly the test `try_resume` applies before it lets a live table go unbuilt
/// (`src/engine/startup.rs:1433-1434`; `managed` is what puts a row into the `owned` map at
/// `src/engine/state.rs:306`). Read it
/// where the previous instance is provably dead and the next one does not exist yet: that is the
/// table the next start itself reads to decide what resumes, so it is the honest baseline — every
/// view live before the kill leaves the budget **empty**, and an empty budget is the `delta == 0` the
/// incremental-first rule asks a replacement to meet. A kill that landed inside a first build leaves
/// in the budget exactly the views that build still owes, which is the only case a build is allowed.
pub async fn owed_first_builds(db: &Db, defs: &[ViewSpec]) -> Result<Vec<(String, String)>> {
    let mut c = db.conn().await?;
    let r = owed_on(&mut c, defs).await;
    c.disconnect().await.ok();
    r
}

async fn owed_on(conn: &mut Conn, defs: &[ViewSpec]) -> Result<Vec<(String, String)>> {
    let want: Vec<(String, String)> = defs
        .iter()
        .flat_map(|d| {
            let name = d.name.clone();
            d.target_names().into_iter().map(move |t| (name.clone(), t))
        })
        .collect();
    if !table_exists(conn, "_lazyview_state").await? {
        // Nothing has ever been built here: all of it still owes its first build.
        return Ok(want);
    }
    let live: std::collections::HashSet<(String, String)> = rows(
        conn,
        "SELECT CAST(`name` AS CHAR), CAST(`target` AS CHAR), CAST(`state` AS CHAR), \
         CAST(`managed` AS CHAR) FROM `_lazyview_state`",
    )
    .await?
    .into_iter()
    .filter(|r| {
        r.get(2).and_then(|v| v.clone()).as_deref() == Some("ready")
            && r.get(3).and_then(|v| v.clone()).as_deref() == Some("1")
    })
    .filter_map(|r| Some((r.first()?.clone()?, r.get(1)?.clone()?)))
    .collect();
    Ok(want.into_iter().filter(|p| !live.contains(p)).collect())
}

/// The marker half of the rebuild proof, on its own for the window of a process that **survived**
/// its fault (it has no baseline budget: its own first builds are history that predates the window,
/// so the counter half there is the delta — [`assert_no_rebuild_in_window`]).
pub fn assert_no_rebuild_markers(who: &str, window: &str, log: &BuildLog) -> Result<()> {
    ensure!(
        log.rebuilt.is_empty(),
        "{who} wrote {} `rebuilding` line(s) in {window}: the engine's own words for handing a view \
         it maintains incrementally to the whole-view path (src/engine/startup.rs:945, :1202, \
         src/engine/stream.rs:1150):\n{}",
        log.rebuilt.len(),
        log.rebuilt.join("\n"),
    );
    Ok(())
}

/// The R1 proof for a process seen **from its own spawn** — the replacement of a killed or fenced
/// instance. Three facts, each with its own message:
///
/// * its log carries no `rebuilding` line ([`assert_no_rebuild_markers`]): none of the start's
///   fallbacks gave up on the incremental path;
/// * `counter` (the process's own `full_rebuilds`, [`Scraped::counter`] `"full_rebuilds"`) moved
///   exactly as often as the log shows a `building` line: the routine rebuild of a live view moves
///   the same counter (`src/engine/build.rs:193`) and logs only `debug!` (`:182`), invisible
///   under the harness's `lazyview=info,warn` filter, so a counter ahead of the lines *is* that
///   rebuild;
/// * every `(view, target)` those lines name is in `owed` — the pairs that were not live when the
///   process started ([`owed_first_builds`], read before it existed). A pair `owed` does not name was
///   `ready` and `managed` before the process was spawned: building it is the defect class this suite
///   exists to catch, and with every view live before the kill `owed` is empty, so the three facts
///   collapse to what the guard asks for — the replacement's delta over the window is 0.
///
/// `who` is the process's label and `window` says what the window was; both are printed.
pub fn assert_first_builds(
    who: &str,
    window: &str,
    counter: u64,
    log: &BuildLog,
    owed: &[(String, String)],
) -> Result<()> {
    assert_no_rebuild_markers(who, window, log)?;
    ensure!(
        counter as usize == log.builds.len(),
        "{who} counted {counter} whole-view build(s) in {window} while its own log shows {} \
         `building` line(s): the extra {} moved `full_rebuilds` without announcing a first build, \
         which is the routine rebuild of a live view (the two share src/engine/build.rs:193 and \
         differ only in `:182`'s `debug!`); its builds were {:?} and it legitimately owed {:?}",
        log.builds.len(),
        counter.saturating_sub(log.builds.len() as u64),
        log.builds.iter().map(|b| &b.line).collect::<Vec<_>>(),
        owed,
    );
    let live: Vec<&Build> = log
        .builds
        .iter()
        .filter(|b| {
            b.targets.is_empty()
                || b.targets
                    .iter()
                    .any(|t| !owed.iter().any(|(v, o)| v == &b.view && o == t))
        })
        .collect();
    ensure!(
        live.is_empty(),
        "{who} built {} view(s) that were already live in {window}: those `building` lines name \
         (view, target) pairs the engine's own `_lazyview_state` called `ready` and `managed` \
         before it started — {} (it legitimately owed only {:?})",
        live.len(),
        live.iter()
            .map(|b| format!("`{}`", b.line))
            .collect::<Vec<_>>()
            .join("\n"),
        owed,
    );
    Ok(())
}

/// The same proof for a window **inside** one long-lived process: `full_rebuilds` read as the delta
/// between the two scrapes that bracket the window (the branch where the engine survived its own cut,
/// whose first builds are its own history and so are outside the window), which must be 0, plus the
/// markers over its whole log.
pub fn assert_no_rebuild_in_window(
    who: &str,
    window: &str,
    delta: u64,
    log: &BuildLog,
) -> Result<()> {
    assert_no_rebuild_markers(who, window, log)?;
    ensure!(
        delta == 0,
        "{who} moved `full_rebuilds` {delta} time(s) across {window} after its first build was done: \
         an incrementally maintained view was handed to the whole-view path \
         (src/engine/build.rs:193 counts a first build and a routine rebuild alike, so past the \
         first build a move is a rebuild); its rebuild lines were {:?}",
        log.rebuilt,
    );
    Ok(())
}

/// Where a takeover came from, read out of the replacement's own log (plan §2 M2: the number is
/// reported with what cut it). Only the strings the engine actually writes.
pub fn takeover_mechanism(log: &str) -> &'static str {
    if log.contains("took over as active instance") {
        "lease expired, server ended the dead session"
    } else if log.contains("is active on schema") {
        "still standing by"
    } else {
        "unknown"
    }
}

/// The `MEASURED` line a mode prints for a fact that is not a kill time (a takeover mechanism, a
/// killed process's peak RSS).
pub fn measured(what: impl AsRef<str>) {
    engineproc::measured(what);
}

#[cfg(test)]
mod silent_link_tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    /// A server that gives the statements it prepares the ids 1, 2, … and answers every execute with
    /// "no row matched".
    async fn server() -> Result<String> {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let at = l.local_addr()?.to_string();
        tokio::spawn(async move {
            while let Ok((mut c, _)) = l.accept().await {
                tokio::spawn(async move {
                    let (mut buf, mut unread, mut id) = ([0u8; 1024], Vec::new(), 0u32);
                    while let Ok(n @ 1..) = c.read(&mut buf).await {
                        unread.extend_from_slice(&buf[..n]);
                        for (_, p) in mysql_packets(&mut unread) {
                            let mut answer = vec![0u8];
                            if p[0] == COM_STMT_PREPARE {
                                id += 1;
                                answer.extend_from_slice(&id.to_le_bytes());
                            } else {
                                answer.extend_from_slice(
                                    b"\0\0\x02\0\0\0(Rows matched: 0  Changed: 0  Warnings: 0",
                                );
                            }
                            let _ = c.write_all(&mysql_packet(1, &answer)).await;
                        }
                    }
                });
            }
        });
        Ok(at)
    }

    async fn say(c: &mut tokio::net::TcpStream, command: u8, rest: &[u8]) -> Result<()> {
        let payload = [&[command][..], rest].concat();
        Ok(c.write_all(&mysql_packet(0, &payload)).await?)
    }

    async fn prepare(c: &mut tokio::net::TcpStream, sql: &str) -> Result<()> {
        say(c, COM_STMT_PREPARE, sql.as_bytes()).await?;
        Ok(c.read_exact(&mut [0u8; 9]).await.map(|_| ())?)
    }

    /// What may cross the silence is exactly the execute of the statement prepared last, once. All
    /// else a woken engine sends is heard: the same execute again, one of a statement prepared
    /// earlier, a new prepare; and on a connection that stood between two statements, every execute.
    #[tokio::test]
    async fn only_the_statement_cut_in_two_crosses_the_silence() -> Result<()> {
        let link = SilentLink::to(server().await?).await?;
        let mut cut = tokio::net::TcpStream::connect(("127.0.0.1", link.listen)).await?;
        prepare(&mut cut, "first").await?;
        prepare(&mut cut, "second").await?;
        let mut whole = tokio::net::TcpStream::connect(("127.0.0.1", link.listen)).await?;
        prepare(&mut whole, "third").await?;
        say(&mut whole, 0x17, &1u32.to_le_bytes()).await?;
        whole.read_exact(&mut [0u8; 8]).await?;
        link.silence();

        for id in [2u32, 2, 1] {
            say(&mut cut, 0x17, &id.to_le_bytes()).await?;
        }
        say(&mut cut, 0x19, &1u32.to_le_bytes()).await?;
        say(&mut cut, COM_STMT_PREPARE, b"fourth").await?;
        wait_until("the first connection's commands", T, || {
            let done =
                link.heard().len() >= 3 && link.finished().iter().any(|f| f.answer.is_some());
            async move { Ok(done) }
        })
        .await?;
        say(&mut whole, 0x17, &1u32.to_le_bytes()).await?;
        wait_until("the second connection's command", T, || {
            let done = link.heard().len() >= 4;
            async move { Ok(done) }
        })
        .await?;

        assert_eq!(
            link.heard(),
            [
                "COM_STMT_EXECUTE `second`",
                "COM_STMT_EXECUTE `first`",
                "COM_STMT_PREPARE `fourth`",
                "COM_STMT_EXECUTE `third`"
            ]
        );
        let f = link.finished();
        assert_eq!(f.len(), 1, "{f:?}");
        assert_eq!(f[0].sql, "second");
        assert_eq!(
            f[0].answer.as_deref(),
            Some("Rows matched: 0  Changed: 0  Warnings: 0")
        );
        Ok(())
    }

    const T: Duration = Duration::from_secs(20);
}
