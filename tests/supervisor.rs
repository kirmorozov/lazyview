//! Concurrent refreshes (`LAZYVIEW_SUPERVISOR=fixed`, src/supervisor.rs): many transactions hit
//! the same units across consecutive flushes while chunks are read and written concurrently
//! (small chunks, several writes in flight per target) and a reader holds row locks on the
//! view tables now and then (a slowed target). No write may be lost or land after a newer one:
//! a monitor polls the views during the load and fails if a row's sequence number ever goes
//! back, and every phase ends with the oracle matching. Each test runs on every flavor in
//! `LAZYVIEW_TEST_DSNS`.
//!
//! The two cases whose subject is the write path — [`sup_hot_units_converge_without_reordering`]
//! and [`sup_timed_out_writes_are_fenced`] — run that shape over BOTH target families
//! (pg-parity inventory row 9, V2, 2026-12-14): once with the views materialized on the
//! MySQL-family source, as this file has always run them, and once with the same views declared
//! `targets = 'pg'` on a PostgreSQL target beside the same MySQL source. Before row 9 nothing in
//! this file named a PostgreSQL target at all, so the component that decides which units to
//! refresh and when had never made that decision for the family whose write path is
//! `PgConn::write_tx` and whose zombie fence is `pg_terminate_backend`
//! (`src/target/mod.rs:930` dispatches it, `src/supervisor.rs:1788` is the arm that reaches it):
//! only the *unsupervised* arm had a PG leg (`tests/targets.rs:1060`). `Run::start` is the one
//! place that decides where a leg's views live — the `case_both` / `with_pg` shape of
//! `tests/indexes.rs:1221` and `:1250` — so the two legs of a case cannot drift apart, and a leg
//! that cannot reach its PostgreSQL server FAILS instead of quietly running nothing
//! (`pg_target_or_note` below, the owner's rule of pg-parity row 2).
//!
//! Two more cases run over both families (#789, [`dead_target_case`]): a target that is down while it
//! owes a full-mode view must not hold up that view's rebuild for the healthy targets. And two
//! (#811, [`LateRow`]): a row that only one target ever held leaves that target too; and one (#910): so
//! does a row that is left on the target a flush did not ask.

mod common;

use std::collections::{BTreeSet, HashMap};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, bail, ensure, Result};
use common::*;
use lazyview::binlog::Position;
use lazyview::coord::lock_name;
use mysql_async::prelude::Queryable;

/// Rows with a sequence number that only ever grows (`seq`): 1..=HOT.
const HOT: i64 = 60;
const GROUPS: i64 = 12;

const DDL: &[&str] = &[
    "CREATE TABLE grps (id INT PRIMARY KEY, name VARCHAR(40) NOT NULL)",
    "CREATE TABLE ctr (id INT PRIMARY KEY, grp INT NOT NULL, v BIGINT NOT NULL, seq BIGINT NOT NULL, \
     note VARCHAR(60) NULL, KEY (grp))",
];

fn specs(targets: Option<&str>) -> Vec<ViewSpec> {
    let v = vec![
        // One row per unit (PRIMARY KEY): upserts.
        ViewSpec::new(
            "s_ctr",
            Kind::Incremental,
            "SELECT id, grp, v, seq, note FROM ctr",
        ),
        ViewSpec::new(
            "s_grp",
            Kind::Incremental,
            "SELECT grp, COUNT(*) AS n, SUM(v) AS sv, MAX(seq) AS mseq FROM ctr GROUP BY grp",
        ),
        // Unit + lineage (`_lv_row`).
        ViewSpec::new(
            "s_join",
            Kind::Incremental,
            "SELECT c.id, c.seq, c.v, g.name FROM ctr c JOIN grps g ON g.id = c.grp",
        ),
        // Many rows per unit, written per unit.
        ViewSpec::new(
            "s_fan",
            Kind::Incremental,
            "SELECT g.id, g.name, c.id AS cid, c.v, c.seq FROM grps g JOIN ctr c ON c.grp = g.id",
        ),
    ];
    match targets {
        Some(t) => v.into_iter().map(|s| s.with_targets(t)).collect(),
        None => v,
    }
}

async fn setup(db: &Db) -> Result<()> {
    let mut c = db.conn().await?;
    exec_all(
        &mut c,
        &DDL.iter().map(|s| s.to_string()).collect::<Vec<_>>(),
    )
    .await?;
    let grps: Vec<String> = (1..=GROUPS)
        .map(|g| format!("({g}, 'group {g}')"))
        .collect();
    exec(
        &mut c,
        &format!("INSERT INTO grps VALUES {}", grps.join(", ")),
    )
    .await?;
    let rows: Vec<String> = (1..=HOT)
        .chain(1000..1400)
        .map(|i| format!("({i}, {}, 0, 0, 'n{i}')", i % GROUPS + 1))
        .collect();
    exec(
        &mut c,
        &format!(
            "INSERT INTO ctr (id, grp, v, seq, note) VALUES {}",
            rows.join(", ")
        ),
    )
    .await?;
    c.disconnect().await.ok();
    Ok(())
}

fn xorshift(seed: &mut u64) -> u64 {
    *seed ^= *seed << 13;
    *seed ^= *seed >> 7;
    *seed ^= *seed << 17;
    *seed
}

/// One writer: transactions over a few hot rows (always `seq + 1`), plus moves, inserts and
/// deletes of cold rows (ids >= 1000) and group renames.
async fn writer(db: Db, mut seed: u64, stop: Arc<AtomicBool>, txns: Arc<AtomicU64>) -> Result<()> {
    let mut c = db.conn().await?;
    while !stop.load(Ordering::Relaxed) {
        let r = xorshift(&mut seed);
        let hot: Vec<String> = (0..1 + r % 5)
            .map(|k| ((xorshift(&mut seed) + k) % HOT as u64 + 1).to_string())
            .collect();
        let mut stmts = vec![format!(
            "UPDATE ctr SET v = v + {}, seq = seq + 1 WHERE id IN ({})",
            r % 7 + 1,
            hot.join(",")
        )];
        let cold = 1000 + (xorshift(&mut seed) % 600) as i64;
        stmts.push(match r % 5 {
            0 => format!(
                "UPDATE ctr SET grp = {} WHERE id = {cold}",
                xorshift(&mut seed) % GROUPS as u64 + 1
            ),
            1 => format!(
                "INSERT INTO ctr (id, grp, v, seq, note) VALUES ({cold}, {}, 1, 0, 'ins') \
                 ON DUPLICATE KEY UPDATE v = v + 1",
                cold % GROUPS + 1
            ),
            2 => format!("DELETE FROM ctr WHERE id = {cold}"),
            3 => format!(
                "UPDATE grps SET name = CONCAT('group ', id, ' r', {}) WHERE id = {}",
                r % 1000,
                xorshift(&mut seed) % GROUPS as u64 + 1
            ),
            _ => format!(
                "UPDATE ctr SET note = CONCAT('n', {}) WHERE id = {cold}",
                r % 100
            ),
        });
        let r = async {
            exec(&mut c, "START TRANSACTION").await?;
            for s in &stmts {
                exec(&mut c, s).await?;
            }
            exec(&mut c, "COMMIT").await
        }
        .await;
        match r {
            Ok(()) => {
                txns.fetch_add(1, Ordering::Relaxed);
            }
            // Writers deadlock with each other now and then: drop the transaction.
            Err(e) if common::workload::txn_retryable(&e, false) => {
                exec(&mut c, "ROLLBACK").await.ok();
            }
            Err(e) => return Err(e),
        }
    }
    c.disconnect().await.ok();
    Ok(())
}

/// Holds row locks on view rows of `db` for 300 ms every 700 ms (the engine's writes to them
/// wait meanwhile).
async fn locker(db: Db, stop: Arc<AtomicBool>) -> Result<u64> {
    let mut c = db.conn().await?;
    let mut n = 0;
    while !stop.load(Ordering::Relaxed) {
        let r = async {
            exec(&mut c, "START TRANSACTION").await?;
            let _: Vec<mysql_async::Row> = c
                .query(format!(
                    "SELECT id FROM s_ctr WHERE id <= {} FOR UPDATE",
                    HOT / 3
                ))
                .await?;
            let _: Vec<mysql_async::Row> = c
                .query("SELECT grp FROM s_grp WHERE grp <= 3 FOR UPDATE")
                .await?;
            tokio::time::sleep(Duration::from_millis(300)).await;
            exec(&mut c, "COMMIT").await
        }
        .await;
        match r {
            Ok(()) => n += 1,
            // The engine's write won the deadlock: InnoDB rolled this one back.
            Err(e) if common::workload::txn_retryable(&e, false) => {
                exec(&mut c, "ROLLBACK").await.ok();
            }
            Err(e) => return Err(e),
        }
        tokio::time::sleep(Duration::from_millis(400)).await;
    }
    c.disconnect().await.ok();
    Ok(n)
}

/// Polls the hot rows of `s_ctr` and `s_join` on `db`: a row's `seq` must never go back (an
/// older write landing after a newer one).
async fn monitor(db: Db, stop: Arc<AtomicBool>) -> Result<u64> {
    let mut c = db.conn().await?;
    let mut seen: HashMap<(&str, i64), i64> = HashMap::new();
    let mut polls = 0;
    while !stop.load(Ordering::Relaxed) {
        for view in ["s_ctr", "s_join"] {
            let rows: Vec<(i64, i64)> = c
                .query(format!("SELECT id, seq FROM {view} WHERE id <= {HOT}"))
                .await?;
            for (id, seq) in rows {
                let last = seen.entry((view, id)).or_insert(seq);
                if seq < *last {
                    bail!(
                        "{}.{view}: row {id} went back from seq {} to {seq}",
                        db.name,
                        *last
                    );
                }
                *last = seq;
            }
        }
        polls += 1;
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
    c.disconnect().await.ok();
    Ok(polls)
}

/// The contention a leg puts on its target while the writers run: one session holding view row
/// locks and the monitors that fail if a row's sequence ever goes back. Both target families fill
/// the same two roles on their own server — `locker`/`monitor` on the MySQL family's schema,
/// `pg_locker`/`pg_monitor` on the PostgreSQL family's — which is what lets one case body drive
/// both (pg-parity inventory row 9).
struct Contention {
    lock: tokio::task::JoinHandle<Result<u64>>,
    monitors: Vec<tokio::task::JoinHandle<Result<u64>>>,
}

impl Contention {
    /// The MySQL family's: `locker` on `slowed`, a `monitor` on each of `watched`.
    fn mysql(slowed: &Db, watched: &[Db], stop: &Arc<AtomicBool>) -> Self {
        Contention {
            lock: tokio::spawn(locker(slowed.clone(), stop.clone())),
            monitors: watched
                .iter()
                .map(|d| tokio::spawn(monitor(d.clone(), stop.clone())))
                .collect(),
        }
    }

    /// The PostgreSQL family's: the same two roles on the target's own server, each on a backend
    /// of its own (`pg::PgDb::client` spawns one driver task per client).
    fn pg(pgdb: &pg::PgDb, stop: &Arc<AtomicBool>) -> Self {
        Contention {
            lock: tokio::spawn(pg_locker(pgdb.clone(), stop.clone())),
            monitors: vec![tokio::spawn(pg_monitor(pgdb.clone(), stop.clone()))],
        }
    }
}

/// Runs `c`'s lock holder and monitors beside six writers on `src` for `secs` seconds, then
/// stops them and reports what they saw. A monitor that saw a row's sequence go back, a lock
/// holder or monitor that died, or a load too small to prove anything is an error.
async fn load(
    ctx: &Ctx,
    src: &Db,
    stop: &Arc<AtomicBool>,
    c: Contention,
    secs: u64,
    label: &str,
) -> Result<()> {
    let txns = Arc::new(AtomicU64::new(0));
    let mut writers = Vec::new();
    for w in 0..6u64 {
        writers.push(tokio::spawn(writer(
            src.clone(),
            ctx.sub_seed(&format!("{label}/w{w}")) | 1,
            stop.clone(),
            txns.clone(),
        )));
    }
    tokio::time::sleep(Duration::from_secs(secs)).await;
    stop.store(true, Ordering::Relaxed);
    for w in writers {
        w.await??;
    }
    let locks = c.lock.await??;
    let mut polls = 0;
    for m in c.monitors {
        polls += m.await??;
    }
    ctx.log(format!(
        "{label}: {} transactions, {locks} lock holds, {polls} monitor polls",
        txns.load(Ordering::Relaxed)
    ));
    ensure!(
        txns.load(Ordering::Relaxed) > 50,
        "{label}: too little load"
    );
    Ok(())
}

/// Most write ops the engine ran at once on any write pool.
fn peak_writes(eng: &Engine) -> u64 {
    eng.metrics
        .pool_gauges()
        .iter()
        .filter(|p| p.pool == "write")
        .map(|p| p.peak.load(Ordering::Relaxed))
        .max()
        .unwrap_or(0)
}

// ---------------------------------------------------------------------------------------------
// Both target families (pg-parity inventory row 9, V2, 2026-12-14)
// ---------------------------------------------------------------------------------------------

/// Which target family a leg materializes its views on.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Family {
    /// the family this suite has always run: the views in the source's own schema
    Mysql,
    /// the same views declared `targets = 'pg'`, materialized on a PostgreSQL target beside the
    /// same MySQL source (`tests/targets.rs:1060` proves the unsupervised arm of this shape)
    Pg,
}

impl Family {
    /// Every family, in the order a case runs them: the MySQL family first, because that is the
    /// leg every cell of the grid runs and the one a changed assertion must keep passing.
    const ALL: [Family; 2] = [Family::Mysql, Family::Pg];

    /// The name of this family in a log line, a schema tag and a `PG-LEG` line.
    fn label(self) -> &'static str {
        match self {
            Family::Mysql => "mysql",
            Family::Pg => "pg",
        }
    }
}

/// One leg of a case: a source schema of its own, the case's views, and an engine that
/// materializes them on one target family. The case body is written once against this and runs
/// over [`Family::ALL`], so the two legs share every statement, every phase and every assertion —
/// the `case_both` / `with_pg` shape of `tests/indexes.rs:1250` and `:1221`, with the target
/// declaration of `tests/targets.rs:1060`. Nothing here is a copy of the MySQL case: a second
/// suite of `sup_pg_*` twins would be the drift this shape exists to prevent.
struct Run {
    /// `mysql` / `pg`: what every line and every assertion message of this leg is prefixed with,
    /// so a red says which family said it
    leg: &'static str,
    ctx: Arc<Ctx>,
    /// the MySQL source of both families: the fixtures, the writers and the oracle live here
    src: Db,
    /// this leg's views — `targets = 'pg'` on the PostgreSQL family
    specs: Vec<ViewSpec>,
    eng: Engine,
    /// this leg's schema on the PostgreSQL server; `None` on the MySQL family, whose views live in
    /// `src`
    pgdb: Option<pg::PgDb>,
}

impl Run {
    /// Starts one leg: a fresh source schema with the case's fixtures, its views inserted, and an
    /// engine that keeps them on `family`'s target. `tag` names the schemas (so a case that runs the
    /// pair twice, like the hot-unit case with its two batch windows, says which run made which
    /// schema) and is the tag of the leg's PostgreSQL schema, whose name every message of the
    /// PostgreSQL leg quotes.
    ///
    /// `Ok(None)` is the PostgreSQL family's answer when the run publishes no PostgreSQL server
    /// (with [`pg_target_or_note`]'s note): the caller moves on to the next leg, and where the
    /// step that owns the leg runs, it is a panic instead.
    async fn start(
        ctx: &Arc<Ctx>,
        tag: &str,
        family: Family,
        ov: &[(&str, &str)],
        specs: &[ViewSpec],
    ) -> Result<Option<Run>> {
        Self::start_with(ctx, tag, family, ov, specs, &[]).await
    }

    /// [`Run::start`] with `extra` statements run on the source after the case's fixtures and
    /// before the engine starts (the tables and rows of a case's own views).
    async fn start_with(
        ctx: &Arc<Ctx>,
        tag: &str,
        family: Family,
        ov: &[(&str, &str)],
        specs: &[ViewSpec],
        extra: &[&str],
    ) -> Result<Option<Run>> {
        let (specs, env, pgdb) = match family {
            Family::Mysql => (specs.to_vec(), Vec::new(), None),
            Family::Pg => {
                let Some(server) = pg::pg_target_or_note(ctx, tag, "supervisor (postgres target)")
                else {
                    return Ok(None);
                };
                let pgdb = pg::new_pg_db(&server, tag).await?;
                // one line per leg that reached a real server: a step whose target vanished has
                // nothing to count and says so (tests/common/pg.rs `leg_ran`)
                pg::leg_ran(&ctx.test, family.label(), &server);
                (
                    specs
                        .iter()
                        .cloned()
                        .map(|s| s.with_targets("pg"))
                        .collect(),
                    target_env(&[("pg", &pgdb.dsn)]),
                    Some(pgdb),
                )
            }
        };
        let src = ctx.new_db(&format!("{tag}_{}", family.label())).await?;
        setup(&src).await?;
        if !extra.is_empty() {
            let mut c = src.conn().await?;
            exec_all(&mut c, extra).await?;
            c.disconnect().await.ok();
        }
        let mut ovv: Vec<(&str, &str)> = ov_refs(&env);
        ovv.extend_from_slice(ov);
        let (eng, _) = start_with_views(ctx, &src, &specs, &ovv).await?;
        Ok(Some(Run {
            leg: family.label(),
            ctx: ctx.clone(),
            src,
            specs,
            eng,
            pgdb,
        }))
    }

    /// The exactness oracle for this leg's target family: catch-up, then every view compared with
    /// the source's own oracle rows — on the source's schema for the MySQL family, on the
    /// PostgreSQL schema for the other (`verify_targets`' PostgreSQL arm, the same comparison
    /// `tests/targets.rs:1060` holds the unsupervised arm to). One call, both families: the
    /// case says what to check, never on which server.
    async fn verify(&mut self, what: &str) -> Result<()> {
        let what = format!("{} {what}", self.leg);
        let pgdb = self.pgdb.clone();
        match pgdb {
            None => verify(&self.ctx, &mut self.eng, &self.src, &self.specs, &what).await,
            Some(pgdb) => {
                let tmap: HashMap<String, Db> = HashMap::new();
                let pgmap: HashMap<String, pg::PgDb> = [("pg".to_string(), pgdb)].into();
                verify_targets(
                    &self.ctx,
                    &mut self.eng,
                    &self.src,
                    &tmap,
                    &pgmap,
                    &self.specs,
                    &what,
                )
                .await
            }
        }
    }

    /// The contention of this leg's target family, for [`load`]: `locker` and a `monitor` on the
    /// schema the views live on, or their PostgreSQL counterparts on the target's server. The
    /// pressure is the case's subject (a slowed target), so it is asked of the target the leg
    /// actually has — the MySQL leg is unaffected by the PostgreSQL leg's existence.
    fn contention(&self, stop: &Arc<AtomicBool>) -> Contention {
        match &self.pgdb {
            None => Contention::mysql(&self.src, std::slice::from_ref(&self.src), stop),
            Some(pgdb) => Contention::pg(pgdb, stop),
        }
    }

    /// Holds the row locks of rows `..=upto` of `view` on this leg's target until the returned
    /// [`Guard`] is released: the target's OWN `SELECT … FOR UPDATE` — on a connection of the
    /// schema for the MySQL family (what these cases did inline before row 9), on a backend of the
    /// PostgreSQL server for the other, which is exactly the session the engine's zombie fence has
    /// to terminate there (`src/target/mod.rs:930`, `postgres::fence_and_wait`).
    ///
    /// Two handshakes, and both are the subject of the case rather than decoration. The locks have
    /// to be held BEFORE the case writes, so the session reports through `held` the moment its
    /// locking read has returned and this waits for that — never for a fixed moment. And they have
    /// to STAY held while the engine's write waits behind them, so the holder's own transaction
    /// waits on `release`, which only [`Guard::release`] fires: a holder that committed as soon as
    /// it had reported would hand the locks back at once, the write would never time out, and the
    /// case would sit in its own `wait_until` for the kill that can no longer happen.
    async fn hold(&self, view: &str, upto: i64) -> Result<Guard> {
        self.hold_where(view, &format!("id <= {upto}")).await
    }

    /// [`Run::hold`] of the rows of `view` that `filter` (an SQL condition both families read
    /// alike) selects.
    async fn hold_where(&self, view: &str, filter: &str) -> Result<Guard> {
        let (held_tx, held_rx) = tokio::sync::oneshot::channel::<Result<()>>();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
        let what = format!("{} {view} {filter}", self.leg);
        let filter = filter.to_string();
        let held = match (&self.src, &self.pgdb) {
            (src, None) => {
                let (src, view) = (src.clone(), view.to_string());
                tokio::spawn(
                    async move { mysql_hold(src, &view, &filter, held_tx, release_rx).await },
                )
            }
            (_, Some(pgdb)) => {
                let (pgdb, view) = (pgdb.clone(), view.to_string());
                tokio::spawn(
                    async move { pg_hold(pgdb, &view, &filter, held_tx, release_rx).await },
                )
            }
        };
        held_rx.await.map_err(|e| {
            anyhow!("the lock holder of {what} died before it held the locks: {e}")
        })??;
        Ok(Guard {
            held: Some(held),
            release: Some(release_tx),
            what,
        })
    }

    /// The sessions of the engine whose statement on `view` runs right now on this leg's target:
    /// MySQL connection ids (the process list, by the view's quoted name), PostgreSQL backend pids
    /// (`pg_stat_activity`, active). A write waiting for a held row lock is one of them for as long
    /// as it waits; the test's own session, and a holder idle inside its transaction, are not.
    async fn sessions_on(&self, view: &str) -> Result<Vec<u64>> {
        self.active_on(view, false).await
    }

    /// [`Run::sessions_on`] less the reads: the sessions of the engine whose WRITE on `view` runs
    /// right now. The engine reads view rows without locking them (no `FOR UPDATE` anywhere), so a
    /// read never waits on a held row: a lookup or old-rows read of the same refresh is no second
    /// writer, only a statement that happened to run while the list was read.
    async fn writers_on(&self, view: &str) -> Result<Vec<u64>> {
        self.active_on(view, true).await
    }

    /// [`Run::sessions_on`] (`writes`: [`Run::writers_on`]).
    async fn active_on(&self, view: &str, writes: bool) -> Result<Vec<u64>> {
        match &self.pgdb {
            // `Execute` for the engine's prepared statements, `Query` for the others.
            None => {
                let writes = if writes {
                    " AND UPPER(TRIM(INFO)) NOT LIKE 'SELECT%'"
                } else {
                    ""
                };
                self.sessions_where(&format!(
                    "COMMAND <> 'Sleep' AND INFO LIKE '%`{}`.`{view}`%'{writes}",
                    self.src.name
                ))
                .await
            }
            Some(pgdb) => {
                let writes = if writes {
                    " AND upper(btrim(query)) NOT LIKE 'SELECT%'"
                } else {
                    ""
                };
                let c = pgdb.client().await?;
                let rows = c
                    .query(
                        &format!(
                            "SELECT pid::bigint FROM pg_stat_activity WHERE state = 'active' \
                             AND datname = current_database() AND pid <> pg_backend_pid() \
                             AND query LIKE $1{writes}"
                        ),
                        &[&format!("%{view}%")],
                    )
                    .await?;
                Ok(rows.iter().map(|r| r.get::<_, i64>(0) as u64).collect())
            }
        }
    }

    /// The sessions of the MySQL source server that `filter` (a condition on the process list)
    /// selects, the test's own excluded.
    async fn sessions_where(&self, filter: &str) -> Result<Vec<u64>> {
        let mut c = self.src.conn().await?;
        let ids = session_ids(&mut c, filter).await;
        c.disconnect().await.ok();
        ids
    }

    /// The one session of the engine that runs a statement on `view` ([`Run::sessions_on`]),
    /// waited for at most `timeout`; two at once is an error of its own.
    async fn one_session_on(&self, view: &str, what: &str, timeout: Duration) -> Result<u64> {
        let deadline = std::time::Instant::now() + timeout;
        loop {
            match self.sessions_on(view).await?.as_slice() {
                [id] => return Ok(*id),
                [] if std::time::Instant::now() < deadline => {
                    tokio::time::sleep(Duration::from_millis(20)).await
                }
                [] => bail!("{}: timed out after {timeout:?} waiting for {what}", self.leg),
                more => bail!(
                    "{}: {what}: {} sessions of the engine run statements on {view} at once: {more:?}",
                    self.leg,
                    more.len()
                ),
            }
        }
    }

    /// The engine's log from byte `off` on.
    fn log_since(&self, off: u64) -> Result<String> {
        let bytes = std::fs::read(&self.eng.log_path)?;
        let from = (off as usize).min(bytes.len());
        Ok(String::from_utf8_lossy(&bytes[from..]).into_owned())
    }

    /// The length of the engine's log now, for [`Run::log_since`].
    fn log_len(&self) -> u64 {
        std::fs::metadata(&self.eng.log_path)
            .map(|m| m.len())
            .unwrap_or(0)
    }

    /// Ends the leg: the engine stops, and the leg's PostgreSQL schema goes with it
    /// (`pg::drop_dbs` drops `WITH (FORCE)`, so the engine's backends go too). The MySQL schemas
    /// are the `Ctx`'s to drop. Both are reported, never swallowed: a schema left behind is a
    /// leftover the next run has no part in, and a stopped engine is what a `PG-LEG` count is
    /// counted against.
    async fn finish(self) {
        let Run {
            leg,
            ctx,
            eng,
            pgdb,
            ..
        } = self;
        if let Err(e) = eng.stop().await {
            ctx.log(format!("{leg}: engine stop failed: {e:#}"));
        }
        if let Some(pgdb) = pgdb.as_ref() {
            if let Err(e) = pg::drop_dbs(std::slice::from_ref(pgdb)).await {
                ctx.log(format!("{leg}: dropping {} failed: {e:#}", pgdb.schema));
            }
        }
    }
}

/// The MySQL family's side of [`Run::hold`]: the locking read this suite used inline, held open
/// until `release` fires — the COMMIT that used to be the case's next statement is this task's.
async fn mysql_hold(
    db: Db,
    view: &str,
    filter: &str,
    held: tokio::sync::oneshot::Sender<Result<()>>,
    release: tokio::sync::oneshot::Receiver<()>,
) -> Result<()> {
    let mut c = db.conn().await?;
    let r = async {
        exec(&mut c, "START TRANSACTION").await?;
        let _: Vec<mysql_async::Row> = c
            .query(format!("SELECT 1 FROM {view} WHERE {filter} FOR UPDATE"))
            .await?;
        Ok(())
    }
    .await;
    if held.send(r).is_err() {
        // nobody is waiting for these locks any more: give them back and leave
        c.disconnect().await.ok();
        return Ok(());
    }
    // the locks are the case's premise: hold them until the guard releases them
    if release.await.is_err() {
        exec(&mut c, "ROLLBACK").await.ok();
        c.disconnect().await.ok();
        return Ok(());
    }
    let r = exec(&mut c, "COMMIT").await;
    c.disconnect().await.ok();
    r
}

/// The PostgreSQL family's side of [`Run::hold`]: the same locking read on the target's own
/// server, on a backend of its own (`pg::PgDb::client`), so the engine's op that waits behind it
/// is fenced by terminating exactly that backend — and held open until `release` fires, which is
/// what makes the engine's write time out at all.
async fn pg_hold(
    pgdb: pg::PgDb,
    view: &str,
    filter: &str,
    held: tokio::sync::oneshot::Sender<Result<()>>,
    release: tokio::sync::oneshot::Receiver<()>,
) -> Result<()> {
    let c = pgdb.client().await?;
    let sql = format!("SELECT 1 FROM {view} WHERE {filter} FOR UPDATE");
    let r = async {
        c.batch_execute("BEGIN").await?;
        c.query(sql.as_str(), &[]).await?;
        Ok(())
    }
    .await;
    if held.send(r).is_err() {
        c.batch_execute("ROLLBACK").await.ok();
        return Ok(());
    }
    if release.await.is_err() {
        c.batch_execute("ROLLBACK").await.ok();
        return Ok(());
    }
    let r = c.batch_execute("COMMIT").await;
    drop(c);
    r.map_err(|e| anyhow!("the PostgreSQL lock holder could not commit: {e}"))
}

/// A held row lock: released by [`Guard::release`], which tells the session that took it to commit
/// and waits for that commit. A failing assertion that drops the guard without releasing it ends
/// that session instead — the server rolls its locking transaction back with it, so the engine is
/// never left waiting behind locks nobody holds while the next case runs.
struct Guard {
    held: Option<tokio::task::JoinHandle<Result<()>>>,
    release: Option<tokio::sync::oneshot::Sender<()>>,
    what: String,
}

impl Guard {
    /// Fires the release signal and waits for the holder's COMMIT.
    async fn release(mut self) -> Result<()> {
        let held = self.held.take().expect("a guard is released once");
        if let Some(tx) = self.release.take() {
            let _ = tx.send(());
        }
        held.await
            .map_err(|e| anyhow!("the lock holder of {} panicked: {e}", self.what))??;
        Ok(())
    }
}

impl Drop for Guard {
    fn drop(&mut self) {
        if let Some(held) = self.held.take() {
            held.abort();
        }
    }
}

/// Whether a PostgreSQL error is the target's own way of saying this lock attempt did not win: a
/// deadlock it broke (40P01), a serialization failure (40001), or a lock that did not come within
/// the holding session's `lock_timeout` (55P03). The counterpart of the MySQL side's retryable
/// list, spelled with the server's own conditions — the ones `src/target/mod.rs:744` and
/// `src/pgsrc/fence.rs:187` already name, rather than a driver's list of error numbers.
fn pg_lock_retryable(e: &tokio_postgres::Error) -> bool {
    use tokio_postgres::error::SqlState;
    matches!(
        e.code(),
        Some(&SqlState::T_R_DEADLOCK_DETECTED)
            | Some(&SqlState::T_R_SERIALIZATION_FAILURE)
            | Some(&SqlState::LOCK_NOT_AVAILABLE)
    )
}

/// The PostgreSQL family's `locker`: holds row locks on the target's view rows for 300 ms every
/// 700 ms, so the engine's writes to them wait meanwhile — the same pressure on the other family's
/// server. The session caps its own wait (`lock_timeout`), so a lock the engine will not give up
/// ends the HOLD ATTEMPT (55P03, counted like a lost race) instead of hanging the load phase.
async fn pg_locker(pgdb: pg::PgDb, stop: Arc<AtomicBool>) -> Result<u64> {
    let c = pgdb.client().await?;
    let mut n = 0;
    while !stop.load(Ordering::Relaxed) {
        let r = async {
            c.batch_execute("BEGIN").await?;
            c.batch_execute("SET LOCAL lock_timeout = '5s'").await?;
            let sql = format!("SELECT id FROM s_ctr WHERE id <= {} FOR UPDATE", HOT / 3);
            c.query(sql.as_str(), &[]).await?;
            c.query("SELECT grp FROM s_grp WHERE grp <= 3 FOR UPDATE", &[])
                .await?;
            tokio::time::sleep(Duration::from_millis(300)).await;
            c.batch_execute("COMMIT").await
        }
        .await;
        match r {
            Ok(()) => n += 1,
            // the engine's write won the race, or this hold waited past the session's own bound:
            // the transaction is aborted either way, and the load's point is that the engine moved
            Err(e) if pg_lock_retryable(&e) => {
                c.batch_execute("ROLLBACK").await.ok();
            }
            Err(e) => return Err(e.into()),
        }
        tokio::time::sleep(Duration::from_millis(400)).await;
    }
    Ok(n)
}

/// The PostgreSQL family's `monitor`: polls the hot rows of `s_ctr` and `s_join` on the target and
/// fails if a row's sequence number ever goes back — an older write landing after a newer one, the
/// invariant this whole suite exists for and the one the `PgConn::write_tx` path has never been
/// watched under. The cells are read as `text` because the target's column types are the engine's
/// mapping of the view's, not the source's, and a `NULL` is a row this poll simply does not
/// compare.
async fn pg_monitor(pgdb: pg::PgDb, stop: Arc<AtomicBool>) -> Result<u64> {
    let c = pgdb.client().await?;
    let mut seen: HashMap<(&str, i64), i64> = HashMap::new();
    let mut polls = 0;
    while !stop.load(Ordering::Relaxed) {
        for view in ["s_ctr", "s_join"] {
            let sql = format!("SELECT id::text, seq::text FROM {view} WHERE id <= {HOT}");
            for r in c.query(sql.as_str(), &[]).await? {
                let (Some(id), Some(seq)) =
                    (r.get::<_, Option<String>>(0), r.get::<_, Option<String>>(1))
                else {
                    continue;
                };
                let id = id.parse::<i64>().map_err(|e| {
                    anyhow!("{}.{view}: id {id:?} is not a number: {e}", pgdb.schema)
                })?;
                let seq = seq.parse::<i64>().map_err(|e| {
                    anyhow!(
                        "{}.{view}: row {id}'s seq {seq:?} is not a number: {e}",
                        pgdb.schema
                    )
                })?;
                let last = seen.entry((view, id)).or_insert(seq);
                if seq < *last {
                    bail!(
                        "{}.{view}: row {id} went back from seq {} to {seq}",
                        pgdb.schema,
                        *last
                    );
                }
                *last = seq;
            }
        }
        polls += 1;
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
    Ok(polls)
}

/// Hot units across consecutive flushes, chunks of 7 units, 4 reads and 4 writes in flight,
/// batch windows 0 and 200 ms; the view tables are locked now and then. Both target families
/// (pg-parity row 9): the same phases, the same monitor and the same oracle, once with the views
/// on the MySQL-family source and once with them on a PostgreSQL target — which is where the
/// peak-writes bound below stops being a claim about one write path.
#[test]
fn sup_hot_units_converge_without_reordering() {
    scenario("sup_hot", |ctx| async move {
        for window in ["0", "200"] {
            for family in Family::ALL {
                let tag = format!("sup_hot_{window}");
                let Some(mut run) = Run::start(
                    &ctx,
                    &tag,
                    family,
                    &[
                        ("LAZYVIEW_SUPERVISOR", "fixed"),
                        ("LAZYVIEW_QUERY_CHUNK", "7"),
                        ("LAZYVIEW_MAX_SOURCE_CONCURRENCY", "4"),
                        ("LAZYVIEW_MAX_TARGET_CONCURRENCY", "4"),
                        ("LAZYVIEW_BATCH_WINDOW_MS", window),
                    ],
                    &specs(None),
                )
                .await?
                else {
                    continue;
                };
                run.verify("initial").await?;
                for phase in 1..=2 {
                    let label = format!("window {window} ms, phase {phase}");
                    let stop = Arc::new(AtomicBool::new(false));
                    let c = run.contention(&stop);
                    load(&ctx, &run.src, &stop, c, 12, &label).await?;
                    run.verify(&label).await?;
                }
                let peak = peak_writes(&run.eng);
                let d = run.eng.snapshot();
                ctx.log(format!(
                    "{} window {window} ms: peak writes in flight {peak}; {}",
                    run.leg,
                    fmt_snapshot(&d)
                ));
                ensure!(
                    peak > 1,
                    "{} window {window} ms: writes to the target never ran concurrently (peak \
                     {peak}): the write pool is per target, so this is the {} target's own bound",
                    run.leg,
                    run.leg
                );
                ensure!(d.mv_rows_upserted > 0, "{}: no upserts", run.leg);
                run.finish().await;
            }
        }
        Ok(())
    });
}

/// The same with a second target that is slowed by row locks: the source's copy keeps up
/// meanwhile, and both converge. With one server in the job that target is a second schema of it
/// (`scenario_multi` repeats the list), so the run is real on every flavor.
#[test]
fn sup_two_targets_one_slowed() {
    scenario_multi("sup_targets", 1, |ctx| async move {
        let src = ctx.new_db("sup_t_src").await?;
        let tb = ctx.new_db_on(1, "sup_t_b").await?;
        setup(&src).await?;
        let specs = specs(Some("source,b"));
        let env = target_env(&[("b", &tb.dsn)]);
        let mut ov = ov_refs(&env);
        ov.extend([
            ("LAZYVIEW_SUPERVISOR", "fixed"),
            ("LAZYVIEW_QUERY_CHUNK", "7"),
            ("LAZYVIEW_MAX_TARGET_CONCURRENCY", "3"),
            ("LAZYVIEW_TARGET_B_MAX_CONCURRENCY", "2"),
        ]);
        let (mut eng, _) = start_with_views(&ctx, &src, &specs, &ov).await?;
        let tmap: HashMap<String, Db> = [("b".to_string(), tb.clone())].into();
        verify_targets(
            &ctx,
            &mut eng,
            &src,
            &tmap,
            &HashMap::new(),
            &specs,
            "initial",
        )
        .await?;
        let stop = Arc::new(AtomicBool::new(false));
        let c = Contention::mysql(&tb, &[src.clone(), tb.clone()], &stop);
        load(&ctx, &src, &stop, c, 15, "slowed target b").await?;
        verify_targets(
            &ctx,
            &mut eng,
            &src,
            &tmap,
            &HashMap::new(),
            &specs,
            "after the load",
        )
        .await?;
        let caps: HashMap<String, u64> = eng
            .metrics
            .pool_gauges()
            .iter()
            .filter(|p| p.pool == "write")
            .map(|p| (p.endpoint.clone(), p.peak.load(Ordering::Relaxed)))
            .collect();
        ctx.log(format!("peak writes per target: {caps:?}"));
        ensure!(
            caps.get("b").is_some_and(|&n| (1..=2).contains(&n)),
            "target b: {caps:?} (limit 2)"
        );
        ensure!(
            caps.get("source").is_some_and(|&n| (1..=3).contains(&n)),
            "source: {caps:?} (limit 3)"
        );
        eng.stop().await?;
        Ok(())
    });
}

/// Writes that time out inside their transaction (view rows locked for longer than
/// `LAZYVIEW_TARGET_TIMEOUT_MS`) are killed before they are retried (the zombie fence), and the
/// view converges once the lock is gone. Both target families (pg-parity row 9): the held lock is
/// the target's own `SELECT … FOR UPDATE` and the kill is the target's own fence statement —
/// `KILL QUERY` on the MySQL family, `pg_terminate_backend` on the PostgreSQL one
/// (`src/target/postgres.rs:570`), which is the part of this case a MySQL target could never
/// prove. `supervisor_zombie_kills` and `supervisor_retries` are bumped from the same supervisor
/// tail for both (`src/supervisor.rs:1818`, the arm that reaches `fenced`), so the counters below
/// are the same claim either way.
#[test]
fn sup_timed_out_writes_are_fenced() {
    scenario("sup_fence", |ctx| async move {
        let specs: Vec<ViewSpec> = specs(None)
            .into_iter()
            .filter(|s| s.name == "s_ctr")
            .collect();
        for family in Family::ALL {
            let Some(mut run) = Run::start(
                &ctx,
                "sup_fence",
                family,
                &[
                    ("LAZYVIEW_SUPERVISOR", "fixed"),
                    ("LAZYVIEW_TARGET_TIMEOUT_MS", "1000"),
                ],
                &specs,
            )
            .await?
            else {
                continue;
            };
            run.verify("initial").await?;
            let before = run.eng.snapshot();
            // The view rows are locked for longer than the write's timeout: the target's own
            // locking read, held until the guard goes out of scope below.
            let guard = run.hold("s_ctr", 10).await?;
            let mut c = run.src.conn().await?;
            exec(
                &mut c,
                "UPDATE ctr SET seq = seq + 1, v = v + 5 WHERE id <= 10",
            )
            .await?;
            // The engine's writes wait for the lock, time out after 1 s, are killed and retried.
            let kills = before.supervisor_zombie_kills;
            let metrics = run.eng.metrics.clone();
            wait_until("a write to be fenced", Duration::from_secs(60), || {
                let metrics = metrics.clone();
                async move { Ok(metrics.snapshot().supervisor_zombie_kills > kills) }
            })
            .await?;
            // the lock is gone: the retry lands and the view converges
            guard.release().await?;
            run.verify("after the lock").await?;
            let d = run.eng.snapshot().since(&before);
            ctx.log(format!("{} fence: {}", run.leg, fmt_snapshot(&d)));
            ensure!(
                d.supervisor_retries > 0,
                "{}: no retry after a timeout",
                run.leg
            );
            // Nothing of the killed transactions remains: the oracle matched above, and the
            // engine's connections that timed out are gone.
            c.disconnect().await.ok();
            run.finish().await;
        }
        Ok(())
    });
}

/// #1005 (release-soak red): a lock wait the target ANSWERED, at the row-lock bound of a write
/// session (`LAZYVIEW_TARGET_LOCK_WAIT_MS`: MySQL 1205, PostgreSQL 55P03), is contention on a live
/// connection. Placed, not raced (the gate-tests style): the test holds the view rows past the
/// bound, sees the write wait on them, sees the server answer it, sees the retry wait on the SAME
/// session, and releases. The write lands on that retry: no zombie kill, no fence, no WARN, an INFO
/// line and the view's `lock_conflicts_retried` in `/stats`. Red before: the answered 1205 counted as
/// a lost connection (`is_conn_lost` read the one transient list), so the session was parked and
/// KILLed (`supervisor_zombie_kills` rose, the soak's FAIL) and the retry ran on another connection.
#[test]
fn sup_an_answered_lock_wait_is_retried_on_its_own_connection() {
    scenario("sup_lockwait", |ctx| async move {
        let specs: Vec<ViewSpec> = specs(None)
            .into_iter()
            .filter(|s| s.name == "s_ctr")
            .collect();
        for family in Family::ALL {
            let Some(mut run) = Run::start(
                &ctx,
                "sup_lockwait",
                family,
                &[
                    ("LAZYVIEW_SUPERVISOR", "fixed"),
                    // The bound's floor: the server answers a held write within a second, far
                    // inside the client's own bound, so the answer is the server's, never a timeout.
                    ("LAZYVIEW_TARGET_LOCK_WAIT_MS", "1000"),
                    ("LAZYVIEW_TARGET_TIMEOUT_MS", "60000"),
                ],
                &specs,
            )
            .await?
            else {
                continue;
            };
            const T: Duration = Duration::from_secs(60);
            let leg = run.leg;
            run.verify("initial").await?;
            let before = run.eng.snapshot();
            let cleared_before = run
                .eng
                .view_stats(&run.src, "s_ctr")
                .map_or(0, |s| s.lock_conflicts_retried);
            let off = run.log_len();
            let guard = run.hold("s_ctr", 10).await?;
            let mut c = run.src.conn().await?;
            exec(
                &mut c,
                "UPDATE ctr SET seq = seq + 1, v = v + 7 WHERE id <= 10",
            )
            .await?;
            let first = run
                .one_session_on("s_ctr", "the write to wait on the held rows", T)
                .await?;
            let (m, retried) = (run.eng.metrics.clone(), before.supervisor_retries);
            wait_until("the server to answer the held write", T, || {
                let m = m.clone();
                async move { Ok(m.snapshot().supervisor_retries > retried) }
            })
            .await?;
            let again = run
                .one_session_on("s_ctr", "the retry to wait on the held rows", T)
                .await?;
            guard.release().await?;
            run.verify("after the lock").await?;
            let d = run.eng.snapshot().since(&before);
            let cleared =
                run.eng.stats_of(&run.src, "s_ctr")?.lock_conflicts_retried - cleared_before;
            let tail = run.log_since(off)?;
            let warns: Vec<&str> = tail
                .lines()
                .filter(|l| {
                    l.contains(" WARN ")
                        && (l.contains("writing to target")
                            || l.contains("write failed")
                            || l.contains("lagged target refresh failed"))
                })
                .collect();
            let infos = tail
                .lines()
                .filter(|l| l.contains(" INFO ") && l.contains("a lock conflict cleared on retry"))
                .count();
            ctx.log(format!(
                "{leg} answered lock wait: session {first}, retry on session {again}; \
                 lock_conflicts_retried +{cleared}; {infos} INFO line(s); {}",
                fmt_snapshot(&d)
            ));
            ensure!(
                again == first,
                "{leg}: the answered write ran on session {first} and its retry on {again}: a lock \
                 wait the server answered must keep its connection"
            );
            ensure!(
                d.supervisor_zombie_kills == 0,
                "{leg}: an answered lock wait parked {} session(s) of ours as zombies",
                d.supervisor_zombie_kills
            );
            ensure!(d.supervisor_retries >= 1, "{leg}: no retry was counted");
            ensure!(
                cleared >= 1,
                "{leg}: /stats lock_conflicts_retried did not count the lock wait the retry won"
            );
            ensure!(
                warns.is_empty(),
                "{leg}: a lock wait the retry won logged WARN: {warns:?}"
            );
            ensure!(
                infos >= 1,
                "{leg}: no INFO line for the lock wait the retry won"
            );
            c.disconnect().await.ok();
            run.finish().await;
        }
        Ok(())
    });
}

/// #1005, the integrator's shape (an embedding program saw rc.2 never become Ready while a fence
/// statement waited on a held metadata lock): a METADATA lock held past `lock_wait_timeout` is
/// answered with 1205 too, and it is the same contention on a live connection as a row lock. Two
/// placed legs on the MySQL family, `LOCK TABLES … READ` from a session of the test and the lock
/// bound at its floor (`LAZYVIEW_TEST_LOCK_WAIT_S=1`): (a) the view table, so the target write
/// waits on it; (b) the commit-order fence table `_lazyview_fence`, so the flush's own fence write
/// waits on it (only where the server uses that fence, the Oracle MySQL family without GTIDs: a
/// server that fences by GTID or by a snapshot watermark never writes that table, and the leg
/// says so). In both, the statement waits, the server answers it, the retry waits on the SAME
/// session, the lock is released and the change lands: no zombie kill, no reconnect of the source
/// session (`src_heals`), no WARN, `lock_conflicts_retried` and an INFO line. Red before: the
/// answered 1205 was "transient", so the write's session was killed and the fence's healed (a
/// reconnect), each retry on another connection.
#[test]
fn sup_a_held_metadata_lock_is_waited_out_on_the_same_connection() {
    scenario("sup_mdl", |ctx| async move {
        let specs: Vec<ViewSpec> = specs(None)
            .into_iter()
            .filter(|s| s.name == "s_ctr")
            .collect();
        let Some(mut run) = Run::start(
            &ctx,
            "sup_mdl",
            Family::Mysql,
            &[
                ("LAZYVIEW_SUPERVISOR", "fixed"),
                ("LAZYVIEW_TEST_LOCK_WAIT_S", "1"),
                ("LAZYVIEW_TARGET_TIMEOUT_MS", "60000"),
            ],
            &specs,
        )
        .await?
        else {
            return Ok(());
        };
        const T: Duration = Duration::from_secs(60);
        run.verify("initial").await?;
        let mut c = run.src.conn().await?;
        let fence_rows = scalar_i64(
            &mut c,
            "SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE() \
             AND TABLE_NAME = '_lazyview_fence'",
        )
        .await?;
        let fence_used = fence_rows > 0
            && scalar_i64(&mut c, "SELECT COALESCE(SUM(n), 0) FROM _lazyview_fence").await? > 0;
        let legs: &[(&str, &str, String)] = &[
            (
                "view table",
                "s_ctr",
                format!(
                    "COMMAND <> 'Sleep' AND INFO LIKE '%`{}`.`s_ctr`%'",
                    run.src.name
                ),
            ),
            (
                "fence table",
                "_lazyview_fence",
                format!(
                    "COMMAND <> 'Sleep' AND DB = '{}' AND INFO LIKE '%lazyview_fence%'",
                    run.src.name
                ),
            ),
        ];
        for (round, (leg, table, filter)) in legs.iter().enumerate() {
            if *table == "_lazyview_fence" && !fence_used {
                ctx.log(format!(
                    "{leg}: this server fences by GTID or by a snapshot watermark, the engine \
                     wrote no commit-order fence row: the leg has no statement to hold"
                ));
                continue;
            }
            let before = run.eng.snapshot();
            let off = run.log_len();
            let mut holder = run.src.conn().await?;
            exec(&mut holder, &format!("LOCK TABLES `{table}` READ")).await?;
            exec(
                &mut c,
                &format!(
                    "UPDATE ctr SET seq = seq + 1, v = v + {} WHERE id <= 3",
                    round + 1
                ),
            )
            .await?;
            let one = |what: &'static str| {
                let (run, filter) = (&run, filter.clone());
                async move {
                    let deadline = std::time::Instant::now() + T;
                    loop {
                        match run.sessions_where(&filter).await?.as_slice() {
                            [id] => return Ok::<u64, anyhow::Error>(*id),
                            [] if std::time::Instant::now() < deadline => {
                                tokio::time::sleep(Duration::from_millis(20)).await
                            }
                            [] => bail!("{leg}: timed out after {T:?} waiting for {what}"),
                            more => bail!("{leg}: {what}: several sessions at once: {more:?}"),
                        }
                    }
                }
            };
            let first = one("the statement to wait on the held table").await?;
            let (m, retried) = (run.eng.metrics.clone(), before.supervisor_retries);
            wait_until("the server to answer the held statement", T, || {
                let m = m.clone();
                async move { Ok(m.snapshot().supervisor_retries > retried) }
            })
            .await?;
            let again = one("the retry to wait on the held table").await?;
            exec(&mut holder, "UNLOCK TABLES").await?;
            holder.disconnect().await.ok();
            run.verify(&format!("after the {leg} lock")).await?;
            let d = run.eng.snapshot().since(&before);
            let tail = run.log_since(off)?;
            let warns: Vec<&str> = tail
                .lines()
                .filter(|l| l.contains(" WARN ") && l.contains("Lock wait timeout"))
                .collect();
            let infos = tail
                .lines()
                .filter(|l| l.contains(" INFO ") && l.contains("a lock conflict cleared on retry"))
                .count();
            ctx.log(format!(
                "{leg}: held statement on session {first}, retry on session {again}; {infos} INFO \
                 line(s); {}",
                fmt_snapshot(&d)
            ));
            ensure!(
                again == first,
                "{leg}: the answered statement ran on session {first} and its retry on {again}"
            );
            ensure!(
                d.supervisor_zombie_kills == 0 && d.src_heals == 0,
                "{leg}: an answered metadata-lock wait killed {} session(s) and reconnected the \
                 source {} time(s)",
                d.supervisor_zombie_kills,
                d.src_heals
            );
            ensure!(
                d.lock_conflicts_retried >= 1,
                "{leg}: lock_conflicts_retried did not count the wait the retry won"
            );
            ensure!(
                warns.is_empty(),
                "{leg}: WARN for a wait the retry won: {warns:?}"
            );
            ensure!(infos >= 1, "{leg}: no INFO line for the wait the retry won");
        }
        c.disconnect().await.ok();
        run.finish().await;
        Ok(())
    });
}

/// The tables of [`sup_overlapping_chunks_of_one_refresh_never_write_at_once`]: `pairs` keyed by
/// two columns, joined to `heads` on the first. The case's view groups by both, so `pairs` gives
/// whole units and a `heads` row gives the first unit column only: a PARTIAL unit key (every unit
/// with that `a`). A select/join view of the same tables would not do: there `heads` is traced by
/// lineage, whose hop resolves the change to whole units before chunking (`tracing=p:unit,h:lineage`,
/// one cursor), which is also the shape of the soak's `w_item_tags`.
const PAIRS_DDL: &[&str] = &[
    "CREATE TABLE heads (id INT PRIMARY KEY, w BIGINT NOT NULL)",
    "CREATE TABLE pairs (a INT NOT NULL, b INT NOT NULL, v BIGINT NOT NULL, PRIMARY KEY (a, b))",
    "INSERT INTO heads VALUES (1,0),(2,0),(3,0),(4,0),(5,0),(6,0)",
    "INSERT INTO pairs VALUES (1,1,0),(1,2,0),(2,1,0),(3,1,0),(4,1,0),(5,1,0),(5,2,0),(5,3,0),(6,1,0)",
];

/// #1005 (lv-super ruling 2): one refresh of a view never runs two writes to one target at once on
/// the same rows. One source transaction changes `pairs` row (5,1) — a full unit — and `heads` row
/// 5 — a partial key covering every unit with `a = 5`, (5,1) included — so one refresh holds a unit
/// chunk and a partial chunk whose rows overlap. Placed, not raced: the test holds view row (5,1)
/// past the row-lock bound and records every session of the engine that WRITES the view until the
/// server has answered that hold once (reads take no row lock and are logged apart). Red before:
/// the partial chunk's op ran beside the unit chunk's (one `JoinSet` in `Supervisor::run`) and
/// waited on the same row from a second session. Green: one writer (its retries included), the
/// partial chunk's write after it, and the view exact. The premise is checked, not assumed: the
/// plan traces `heads` as a partial key, and ONE refresh took two ids (the unit and the key).
#[test]
fn sup_overlapping_chunks_of_one_refresh_never_write_at_once() {
    scenario("sup_overlap", |ctx| async move {
        let specs = vec![ViewSpec::new(
            "s_pairs",
            Kind::Incremental,
            "SELECT p.a, p.b, SUM(p.v) AS v, MAX(h.w) AS w FROM pairs p \
             JOIN heads h ON h.id = p.a GROUP BY p.a, p.b",
        )];
        for family in Family::ALL {
            let Some(mut run) = Run::start_with(
                &ctx,
                "sup_overlap",
                family,
                &[
                    ("LAZYVIEW_SUPERVISOR", "fixed"),
                    ("LAZYVIEW_TARGET_LOCK_WAIT_MS", "1000"),
                    ("LAZYVIEW_TARGET_TIMEOUT_MS", "60000"),
                ],
                &specs,
                PAIRS_DDL,
            )
            .await?
            else {
                continue;
            };
            const T: Duration = Duration::from_secs(60);
            let leg = run.leg;
            run.verify("initial").await?;
            let plan = run.log_since(0)?;
            ensure!(
                plan.contains("tracing=p:unit,h:partial"),
                "{leg}: the premise is a view whose `heads` rows give partial unit keys; the \
                 engine planned otherwise (see its `building` line)"
            );
            let before = run.eng.snapshot();
            let (marked_before, refreshed_before) = run
                .eng
                .view_stats(&run.src, "s_pairs")
                .map_or((0, 0), |s| (s.entities_updated, s.flushes));
            let guard = run.hold_where("s_pairs", "a = 5 AND b = 1").await?;
            let mut c = run.src.conn().await?;
            exec_all(
                &mut c,
                &[
                    "START TRANSACTION".to_string(),
                    "UPDATE pairs SET v = v + 1 WHERE a = 5 AND b = 1".to_string(),
                    "UPDATE heads SET w = w + 1 WHERE id = 5".to_string(),
                    "COMMIT".to_string(),
                ],
            )
            .await?;
            // Every session seen writing the view until the server answered the held write once:
            // the unit chunk's write has waited a whole bound by then, so a write of the partial
            // chunk running beside it would have been waiting on the same row all that time. The
            // sessions running any statement on the view are kept apart, for the log only.
            let (mut writers, mut any) = (BTreeSet::new(), BTreeSet::new());
            let deadline = std::time::Instant::now() + T;
            loop {
                writers.extend(run.writers_on("s_pairs").await?);
                any.extend(run.sessions_on("s_pairs").await?);
                if !writers.is_empty()
                    && run.eng.snapshot().supervisor_retries > before.supervisor_retries
                {
                    break;
                }
                ensure!(
                    std::time::Instant::now() < deadline,
                    "{leg}: timed out after {T:?} waiting for the held write to be answered \
                     (writers seen: {writers:?}, any statement: {any:?})"
                );
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            guard.release().await?;
            run.verify("after the lock").await?;
            let s = run.eng.stats_of(&run.src, "s_pairs")?;
            let (marked, refreshed) = (
                s.entities_updated - marked_before,
                s.flushes - refreshed_before,
            );
            ctx.log(format!(
                "{leg} overlapping chunks: writers of the view while (5,1) was held: {writers:?} \
                 (any statement: {any:?}); {marked} id(s) in {refreshed} refresh(es)"
            ));
            ensure!(
                marked == 2 && refreshed == 1,
                "{leg}: the premise is one unit and one partial key in ONE refresh, it refreshed \
                 {marked} id(s) in {refreshed} refresh(es)"
            );
            ensure!(
                writers.len() == 1,
                "{leg}: {} sessions of one refresh wrote the same view rows at once: {writers:?}",
                writers.len()
            );
            c.disconnect().await.ok();
            run.finish().await;
        }
        Ok(())
    });
}

/// #785: a target that stops answering is one line at the operator's level and one when it takes
/// writes again, whatever the number of views that write to it. The rows of two views are locked
/// for longer than the write's timeout, so the flush loses both writes and hands both to the
/// target's own retry, which heals them once the locks go. Counted from the engine's own log: both
/// views have their lines at debug level, and none of them at WARN or INFO.
#[test]
fn sup_a_lost_target_is_one_line_not_one_per_view() {
    scenario("sup_lost_line", |ctx| async move {
        let db = ctx.new_db("sup_lost_line").await?;
        setup(&db).await?;
        let views = ["s_ctr", "s_join"];
        let specs: Vec<ViewSpec> = specs(None)
            .into_iter()
            .filter(|s| views.contains(&s.name.as_str()))
            .collect();
        let ov = [
            ("LAZYVIEW_SUPERVISOR", "fixed"),
            ("LAZYVIEW_TARGET_TIMEOUT_MS", "1000"),
        ];
        let (mut eng, _) = start_with_views(&ctx, &db, &specs, &ov).await?;
        verify(&ctx, &mut eng, &db, &specs, "initial").await?;
        let path = eng.log_path.clone();
        let lines = |level: &str, what: &str| -> usize {
            let text = std::fs::read_to_string(&path).unwrap_or_default();
            text.lines()
                .filter(|l| l.contains(&format!(" {level} ")) && l.contains(what))
                .count()
        };
        // At any level: what the run waits for must not depend on the level it is about to judge.
        let every_view_has = |what: &str| -> bool {
            let text = std::fs::read_to_string(&path).unwrap_or_default();
            views.iter().all(|v| {
                let view = format!("view={v} ");
                text.lines().any(|l| l.contains(what) && l.contains(&view))
            })
        };
        let mut lock = db.conn().await?;
        exec(&mut lock, "START TRANSACTION").await?;
        for v in views {
            let sql = format!("SELECT id FROM {v} WHERE id <= 10 FOR UPDATE");
            let _: Vec<mysql_async::Row> = lock.query(sql).await?;
        }
        let mut c = db.conn().await?;
        exec(
            &mut c,
            "UPDATE ctr SET seq = seq + 1, v = v + 5 WHERE id <= 10",
        )
        .await?;
        wait_until("both views' writes to be lost", t_ready(), || {
            let lost = every_view_has("write failed");
            async move { Ok(lost) }
        })
        .await?;
        exec(&mut lock, "COMMIT").await?;
        lock.disconnect().await.ok();
        verify(&ctx, &mut eng, &db, &specs, "after the locks").await?;
        wait_until("both views to catch up", t_ready(), || {
            let healed = every_view_has("target caught up");
            async move { Ok(healed) }
        })
        .await?;
        let said = (
            lines("WARN", "write failed"),
            lines("WARN", "views_waiting=2"),
            lines("INFO", "the target takes writes again"),
            lines("INFO", "target caught up"),
        );
        ensure!(
            said == (1, 1, 1, 0),
            "one outage of one target under two views must be one WARN that counts both and one \
             INFO when it is over; found {said:?} of (WARN write failed, of those with 2 views, \
             INFO takes writes again, INFO caught up)"
        );
        c.disconnect().await.ok();
        eng.stop().await?;
        Ok(())
    });
}

/// A schema on a server of `family` for a case's second target, as its handle of that family and its
/// DSN. `None`: the leg has no PostgreSQL server ([`pg_target_or_note`]).
async fn far_target(
    ctx: &Ctx,
    tag: &str,
    family: Family,
) -> Result<Option<(Option<Db>, Option<pg::PgDb>, String)>> {
    Ok(match family {
        Family::Mysql => {
            let db = ctx.new_db(&format!("{tag}_far")).await?;
            Some((Some(db.clone()), None, db.dsn))
        }
        Family::Pg => match pg::pg_target_or_note(ctx, tag, "supervisor (postgres target)") {
            None => None,
            Some(server) => {
                let pgdb = pg::new_pg_db(&server, tag).await?;
                pg::leg_ran(&ctx.test, family.label(), &server);
                Some((None, Some(pgdb.clone()), pgdb.dsn))
            }
        },
    })
}

/// How the target of [`dead_target_case`] comes to owe the whole view.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Dies {
    /// It was maintained and dies under the running engine: it lags the whole view.
    Running,
    /// It dies while the engine is down, so the next run cannot resume it and builds it again.
    Stopped,
}

/// #789: the build that brings one target back must not hold the view's only build slot while that
/// target does not even answer a connect. A full-mode view on two healthy targets (`source` and `t2`)
/// and on `dead`, whose name takes connections and answers none ([`endpoint::Endpoint::silence`]).
///
/// What is asserted is an order of events: a change committed while a connect to `dead` is pending
/// shows on both healthy targets while that same connect is still pending. The regular rebuild that
/// carries the change needs the slot, so an engine that holds the slot for the connect can never
/// pass, however fast it is. The engine's own connect bound ends a connect after 10 s; on a host
/// where one tiny rebuild takes longer than that, the next connect is the next try.
///
/// Then the connect runs out, `dead` answers again, and all three targets must be exact: what it is
/// owed was kept.
async fn dead_target_case(ctx: &Arc<Ctx>, tag: &str, family: Family, dies: Dies) -> Result<()> {
    let leg = family.label();
    let Some((far, pgdb, base)) = far_target(ctx, tag, family).await? else {
        return Ok(());
    };
    let upstream = endpoint::host_port(&base)?;
    let dead = endpoint::Endpoint::bind(&upstream)?;
    let t2 = ctx.new_db(&format!("{tag}_t2_{leg}")).await?;
    let src = ctx.new_db(&format!("{tag}_{leg}")).await?;
    setup(&src).await?;
    let specs = [ViewSpec::new(
        "s_full",
        Kind::Full,
        // NOW() keeps it a full-mode view.
        "SELECT grp, MAX(seq) AS mseq FROM ctr WHERE NOW() > '2000-01-01' GROUP BY grp",
    )
    .with_targets("source,t2,dead")];
    let env = target_env(&[("t2", &t2.dsn), ("dead", &dead.dsn(&base)?)]);
    let ov = ov_refs(&env);
    let mut tmap: HashMap<String, Db> = [("t2".to_string(), t2.clone())].into();
    tmap.extend(far.map(|db| ("dead".to_string(), db)));
    let pgmap: HashMap<String, pg::PgDb> = pgdb
        .map(|db| ("dead".to_string(), db))
        .into_iter()
        .collect();

    let (mut eng, _) = start_with_views(ctx, &src, &specs, &ov).await?;
    let what = format!("{leg}: built on all three targets");
    verify_targets(ctx, &mut eng, &src, &tmap, &pgmap, &specs, &what).await?;

    let mut c = src.conn().await?;
    let on = [
        tokio::sync::Mutex::new(src.conn().await?),
        tokio::sync::Mutex::new(t2.conn().await?),
    ];
    // The change `seq`, on both healthy targets.
    let shown = |seq: i64| {
        let on = &on;
        async move {
            let sql = format!("SELECT COUNT(*) FROM s_full WHERE mseq = {seq}");
            for c in on {
                if scalar_i64(&mut *c.lock().await, &sql).await? == 0 {
                    return Ok(false);
                }
            }
            Ok(true)
        }
    };
    let change = |seq: i64| format!("UPDATE ctr SET seq = {seq} WHERE id = 1");

    match dies {
        Dies::Running => {
            dead.silence();
            // The rebuild that finds out still has `dead` among its targets and waits for it.
            exec(&mut c, &change(1)).await?;
            wait_until("the rebuild that finds out", t_ready(), || shown(1)).await?;
        }
        Dies::Stopped => {
            eng.stop().await?;
            dead.silence();
            eng = ctx.start_engine(&src, &ov)?;
        }
    }
    let mut seen = 0;
    let mut tries = Vec::new();
    // A slot held by the connect makes every change late, so one in time is the proof. On a loaded
    // host a rebuild can take longer than the connect's 10 s: that costs another change.
    for seq in 2..14 {
        let mut pending = None;
        wait_until("a new connect to the dead target", t_ready(), || {
            pending = dead.newest().filter(|n| *n > seen);
            let found = pending.is_some();
            async move { Ok(found) }
        })
        .await?;
        seen = pending.expect("the wait above found one");
        let t0 = std::time::Instant::now();
        exec(&mut c, &change(seq)).await?;
        wait_until("the healthy targets to show the change", t_ready(), || {
            shown(seq)
        })
        .await?;
        let still = dead.waits(seen);
        ctx.log(format!(
            "{leg} {dies:?}: change {seq} on both healthy targets after {:?}, connect {seen} to the \
             dead target still pending: {still}",
            t0.elapsed()
        ));
        tries.push(still);
        if still {
            break;
        }
    }
    ensure!(
        tries.last() == Some(&true),
        "{leg} {dies:?}: {} changes in a row reached the healthy targets only after the connect to \
         the dead target had ended: its catch-up build held the view's build slot while it connected",
        tries.len()
    );
    // A connect that is out schedules nothing (the spins of #405 and #419, thousands of empty
    // flushes a second): what is left of its 10 s costs the idle engine next to no flush.
    let before = eng.snapshot();
    wait_until("the pending connect to run out", t_ready(), || {
        let over = !dead.waits(seen);
        async move { Ok(over) }
    })
    .await?;
    let flushes = eng.snapshot().since(&before).flushes;
    ctx.log(format!(
        "{leg} {dies:?}: {flushes} flush(es) until connect {seen} ran out"
    ));
    ensure!(
        flushes < 100,
        "{leg} {dies:?}: {flushes} flushes while one connect was pending"
    );
    eng.check_alive()?;

    dead.switch(&upstream);
    // A target the view has no table on does not hold the reported position: its row says when the
    // table is there.
    wait_ready_tolerant(&mut c, &mut eng, &["s_full"], t_ready()).await?;
    let what = format!("{leg}: the dead target answers again");
    verify_targets(ctx, &mut eng, &src, &tmap, &pgmap, &specs, &what).await?;
    c.disconnect().await.ok();
    eng.stop().await
}

/// [`dead_target_case`] over both target families at once (each has its own source schema and
/// engine, and what they wait for is the same connect bound). A red names every family it found.
async fn dead_target_both(ctx: &Arc<Ctx>, tag: &str, dies: Dies) -> Result<()> {
    let legs = Family::ALL.map(|family| dead_target_case(ctx, tag, family, dies));
    let red: Vec<String> = futures_util::future::join_all(legs)
        .await
        .into_iter()
        .filter_map(|r| r.err().map(|e| format!("{e:#}")))
        .collect();
    ensure!(red.is_empty(), "{}", red.join("\n"));
    Ok(())
}

/// #789, a maintained target that dies under the running engine ([`dead_target_case`]).
#[test]
fn sup_a_dead_targets_catch_up_holds_no_build_slot() {
    scenario("sup_dead_lag", |ctx| async move {
        dead_target_both(&ctx, "sup_dead_lag", Dies::Running).await
    });
}

/// #789, a target the engine finds dead when it starts ([`dead_target_case`]).
#[test]
fn sup_a_target_dead_at_the_start_holds_no_build_slot() {
    scenario("sup_dead_start", |ctx| async move {
        dead_target_both(&ctx, "sup_dead_start", Dies::Stopped).await
    });
}

/// What [`missed_version_case`] does to the target that a version of its view goes live without.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Missed {
    /// It is down, and owes units, when the definitions change: the builds of the new versions fail
    /// on it.
    Definition,
    /// It dies inside a rebuild it has a part in, and owes units before that rebuild is over.
    Rebuild,
    /// It owes units already, so a rebuild leaves it out, and its retry writes those units afterwards.
    Retry,
}

/// #846: a version of a view that goes live without one of its targets owes that target the whole view.
/// `far` owes units at that moment, and no list of units names what the version changed: once it
/// answers, the units alone must not count as caught up. A target that the definition no longer lists is
/// owed nothing.
///
/// `m_grp` groups `mc`, whose rows of parent `k` (1 to 4) are all of group `10 + k`. A deleted parent
/// takes them along through a foreign key and the table has no key, so the view is rebuilt, and that
/// rebuild is what empties the group where the server does not log the cascaded rows. Every step is
/// held or waited for by its own effect; `far` is a name the case moves ([`endpoint::Endpoint`]).
async fn missed_version_case(
    ctx: &Arc<Ctx>,
    tag: &str,
    family: Family,
    missed: Missed,
) -> Result<()> {
    let leg = format!("{} {missed:?}", family.label());
    let Some((far_db, pgdb, base)) = far_target(ctx, tag, family).await? else {
        return Ok(());
    };
    let upstream = endpoint::host_port(&base)?;
    let far = endpoint::Endpoint::bind(&upstream)?;
    let src = ctx.new_db(&format!("{tag}_{}", family.label())).await?;
    let mut c = src.conn().await?;
    for sql in [
        "CREATE TABLE mp (id INT PRIMARY KEY)",
        "CREATE TABLE mc (pid INT NOT NULL, grp INT NOT NULL, v INT NOT NULL, \
         FOREIGN KEY (pid) REFERENCES mp (id) ON DELETE CASCADE)",
        "INSERT INTO mp VALUES (1), (2), (3), (4), (9)",
        "INSERT INTO mc VALUES (1, 11, 7), (2, 12, 7), (3, 13, 7), (4, 14, 7), (9, 1, 5), (9, 2, 7)",
    ] {
        exec(&mut c, sql).await?;
    }
    let view = |name: &str, kind, cols: &str, cond: &str, targets: &str| {
        let sql = format!("SELECT grp, COUNT(*) AS n, {cols} FROM mc{cond} GROUP BY grp");
        ViewSpec::new(name, kind, &sql).with_targets(targets)
    };
    let both = "source,far";
    let names: &[&str] = match missed {
        Missed::Definition => &["m_grp", "m_cols", "m_mode", "m_gone"],
        _ => &["m_grp"],
    };
    let plain = |name: &&str| view(name, Kind::Incremental, "SUM(v) AS s", "", both);
    let mut specs: Vec<ViewSpec> = names.iter().map(plain).collect();
    let mut env = target_env(&[("far", &far.dsn(&base)?)]);
    for (k, v) in [
        ("LAZYVIEW_SUPERVISOR", "fixed"),
        // A rebuild starts in the round that asks for it, whatever cadence a CI leg sets.
        ("LAZYVIEW_FULL_REFRESH_MS", "0"),
        // The held statements wait for the case, not for a bound.
        ("LAZYVIEW_TARGET_TIMEOUT_MS", "120000"),
    ] {
        env.push((k.to_string(), v.to_string()));
    }
    let tmap: HashMap<String, Db> = far_db.map(|db| ("far".into(), db)).into_iter().collect();
    let pgmap: HashMap<String, pg::PgDb> = pgdb.map(|db| ("far".into(), db)).into_iter().collect();
    let (mut eng, ids) = start_with_views(ctx, &src, &specs, &ov_refs(&env)).await?;
    let what = format!("{leg}: initial");
    verify_targets(ctx, &mut eng, &src, &tmap, &pgmap, &specs, &what).await?;

    let log = eng.log_path.clone();
    // The lines about `far` that say all of `what`, for the view that has the fewest of them.
    let said = |what: &[&str]| {
        let of = |name: &&str| {
            let view = format!("view={name} ");
            lines_with(&log, &[what, &[view.as_str(), "target=far"]].concat())
        };
        names.iter().map(of).min().unwrap_or(0)
    };
    let rebuilt = || lines_with(&log, &["rebuilt", "view=m_grp"]);
    let traced = "INSERT INTO mc VALUES (9, 1, 1)";
    // The fifth failure in a row reports a target down: of the retry of its units, or of the build that
    // it is owed instead.
    let down = || {
        let units = said(&["lagged target refresh failed", "failures=5 "]);
        units + said(&["it is reported down"]) > 0
    };

    match missed {
        Missed::Definition => {
            far.switch(REFUSES);
            exec(&mut c, traced).await?;
            wait_until("far to be reported down", t_ready(), || {
                let is = down();
                async move { Ok(is) }
            })
            .await?;
            // Every row of the old tables is wrong now, and only `m_cols` shows it in its columns: the sum
            // of the others keeps its name and its type. `m_mode` becomes a full-mode view, and `m_gone`
            // no longer wants `far`.
            let (cond, inc) = (" WHERE grp <> 2", Kind::Incremental);
            let full = format!("{cond} AND NOW() > '2000-01-01'");
            specs = vec![
                view("m_grp", inc, "SUM(pid) AS s", cond, both),
                view("m_cols", inc, "SUM(pid) AS s, MAX(v) AS top", cond, both),
                view("m_mode", Kind::Full, "SUM(pid) AS s", &full, both),
                view("m_gone", inc, "SUM(pid) AS s", cond, "source"),
            ];
            for s in &specs {
                let sql = format!(
                    "UPDATE _lazyview SET definition = {}, targets = '{}' WHERE id = {}",
                    q(&s.definition),
                    s.targets.as_deref().unwrap_or_default(),
                    ids[&s.name]
                );
                exec(&mut c, &sql).await?;
            }
            let on = tokio::sync::Mutex::new(src.conn().await?);
            wait_until("the new versions on the source", t_ready(), || {
                let on = &on;
                async move {
                    let of =
                        |name: &&str| format!("SELECT COUNT(*) AS n FROM {name} WHERE grp = 2");
                    let of: Vec<String> = names.iter().map(of).collect();
                    let sql = format!("SELECT SUM(n) FROM ({}) t", of.join(" UNION ALL "));
                    Ok(scalar_i64(&mut *on.lock().await, &sql).await? == 0)
                }
            })
            .await?;
            far.switch(&upstream);
        }
        Missed::Rebuild => {
            let before = rebuilt();
            far.hold("m_grp__lv_new");
            exec(&mut c, "DELETE FROM mp WHERE id = 1").await?;
            wait_until("the rebuild to make its table on far", t_ready(), || {
                let is = !far.parked().is_empty();
                async move { Ok(is) }
            })
            .await?;
            // From here on the live table's statements wait too, so the flush stands at `far` and the
            // rebuild cannot end before the flush has noted what `far` owes.
            far.hold("m_grp");
            exec(&mut c, traced).await?;
            let on = tokio::sync::Mutex::new(src.conn().await?);
            wait_until("the flush to stand at far", t_ready(), || {
                let on = &on;
                let live = |s: &String| !s.starts_with("m_grp__lv_new");
                let stands = far.parked().iter().any(live);
                async move {
                    let sql = "SELECT COUNT(*) FROM m_grp WHERE grp = 1 AND n = 2";
                    Ok(stands && scalar_i64(&mut *on.lock().await, sql).await? == 1)
                }
            })
            .await?;
            far.switch(REFUSES);
            far.release();
            wait_until("the rebuild without far to go live", t_ready(), || {
                let is = said(&["write failed"]) > 0 && rebuilt() > before;
                async move { Ok(is) }
            })
            .await?;
            wait_until("far to be reported down", t_ready(), || {
                let is = down();
                async move { Ok(is) }
            })
            .await?;
            far.switch(&upstream);
        }
        Missed::Retry => {
            let mut formed = false;
            // The engine's 10 s connect bound can end the retry first on a loaded host: another parent.
            for k in 1..=4 {
                let (claimed, failed) = ("lag refresh claimed", "write failed");
                let (before, fails) = (rebuilt(), said(&[failed]));
                far.switch(REFUSES);
                exec(&mut c, traced).await?;
                wait_until("the flush to lose its write to far", t_ready(), || {
                    let is = said(&[failed]) > fails;
                    async move { Ok(is) }
                })
                .await?;
                let claims = said(&[claimed]);
                far.silence();
                wait_until("far's retry to wait for its connect", t_ready(), || {
                    let is = said(&[claimed]) > claims && far.newest().is_some();
                    async move { Ok(is) }
                })
                .await?;
                exec(&mut c, &format!("DELETE FROM mp WHERE id = {k}")).await?;
                wait_until("the rebuild without far to go live", t_ready(), || {
                    let is = rebuilt() > before;
                    async move { Ok(is) }
                })
                .await?;
                let wrote = said(&["lag retry wrote its claim"]);
                far.answer(&upstream);
                wait_ready_tolerant(&mut c, &mut eng, names, t_ready()).await?;
                let what = format!("{leg}: parent {k}");
                verify_targets(ctx, &mut eng, &src, &tmap, &pgmap, &specs, &what).await?;
                // The units were written, and what the rebuild added was still owed.
                formed = said(&["lag retry wrote its claim"]) > wrote;
                if formed {
                    break;
                }
            }
            ensure!(
                formed,
                "{leg}: no retry of far was still under way after the rebuild"
            );
        }
    }
    wait_ready_tolerant(&mut c, &mut eng, names, t_ready()).await?;
    let what = format!("{leg}: far answers again");
    verify_targets(ctx, &mut eng, &src, &tmap, &pgmap, &specs, &what).await?;
    let gone = "SELECT COUNT(*) FROM _lazyview_state WHERE name = 'm_gone' AND target = 'far'";
    ensure!(
        scalar_i64(&mut c, gone).await? == 0,
        "{leg}: far is kept as a target of a view whose definition no longer lists it"
    );
    c.disconnect().await.ok();
    eng.stop().await
}

/// #846 ([`missed_version_case`]) over both target families. A red names every leg that failed.
#[test]
fn sup_a_version_that_misses_a_target_owes_it_the_view() {
    let name = "sup_a_version_that_misses_a_target_owes_it_the_view";
    scenario(name, |ctx| async move {
        let all = [Missed::Definition, Missed::Rebuild, Missed::Retry];
        let legs = Family::ALL.map(|f| all.map(|missed| (f, missed)));
        late_row_legs(legs.into_iter().flatten().map(|(family, missed)| {
            let ctx = ctx.clone();
            async move { missed_version_case(&ctx, "sup_missed", family, missed).await }
        }))
        .await
    });
}

/// The views of the #855 cases: a single row over `ow` and a keyed view, both on `target` alone, and the
/// witness that says how far the flush has come, on the source.
fn owed_specs(target: &str) -> [ViewSpec; 3] {
    let total = "SELECT COUNT(*) AS n, SUM(v) AS s FROM ow /*owed*/";
    [
        ViewSpec::new("o_total", Kind::Incremental, total).with_targets(target),
        ViewSpec::new("o_hot", Kind::Incremental, "SELECT id, n FROM hot").with_targets(target),
        ViewSpec::new("o_tick", Kind::Incremental, "SELECT id, n FROM tick").with_targets("source"),
    ]
}

/// What happens to the held build of [`owed_row_case`].
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Build {
    /// It lands.
    Lands,
    /// It lands after `LAZYVIEW_LAG_HOLD_MAX_MS` has passed.
    Late,
    /// It lands, and the engine dies before the changes that came meanwhile are written.
    Crash,
}

/// One leg of the #855 cases.
struct Owed {
    leg: &'static str,
    ctx: Arc<Ctx>,
    env: Vec<(String, String)>,
    src: Db,
    /// The case's own connection to the source, never through a name.
    c: mysql_async::Conn,
    /// The name the engine knows the views' target by.
    far: endpoint::Endpoint,
    upstream: String,
    specs: [ViewSpec; 3],
    tmap: HashMap<String, Db>,
    pgmap: HashMap<String, pg::PgDb>,
    eng: Engine,
    /// The id of the next row of `ow` this case writes; its writer takes ids of its own.
    next: i64,
}

impl Owed {
    /// The views on a target of `family`; `None` keeps them on the source, and the name then stands for
    /// the one server that every connection of the engine goes to.
    async fn start(
        ctx: &Arc<Ctx>,
        tag: &str,
        family: Option<Family>,
        ov: &[(&str, &str)],
    ) -> Result<Option<Owed>> {
        let leg = family.map_or("source", Family::label);
        let src = ctx.new_db(&format!("{tag}_{leg}")).await?;
        let (far_db, pgdb, base) = match family {
            None => (None, None, src.dsn.clone()),
            Some(family) => match far_target(ctx, tag, family).await? {
                Some(far) => far,
                None => return Ok(None),
            },
        };
        let upstream = endpoint::host_port(&base)?;
        let far = endpoint::Endpoint::bind(&upstream)?;
        let mut c = src.conn().await?;
        exec_all(
            &mut c,
            &[
                "CREATE TABLE ow (id BIGINT PRIMARY KEY, v INT NOT NULL)",
                "CREATE TABLE hot (id INT PRIMARY KEY, n BIGINT NOT NULL)",
                "CREATE TABLE tick (id INT PRIMARY KEY, n INT NOT NULL)",
                "INSERT INTO ow VALUES (1, 5), (2, 7)",
                "INSERT INTO hot VALUES (1, 0)",
                "INSERT INTO tick VALUES (1, 0)",
            ],
        )
        .await?;
        let named = far.dsn(&base)?;
        let (target, mut env) = match family {
            Some(_) => ("far", target_env(&[("far", &named)])),
            None => {
                let user = std::env::var("LAZYVIEW_TEST_ENGINE_USER").unwrap_or_default();
                let dsn = match user.as_str() {
                    "" => named,
                    user => dsn_with_user(&named, user),
                };
                ("source", vec![("LAZYVIEW_DSN".into(), dsn)])
            }
        };
        env.push(("LAZYVIEW_SUPERVISOR".into(), "fixed".into()));
        // A held statement waits for the case, not for a bound.
        env.push(("LAZYVIEW_TARGET_TIMEOUT_MS".into(), "120000".into()));
        env.extend(ov.iter().map(|(k, v)| (k.to_string(), v.to_string())));
        let specs = owed_specs(target);
        let tmap = far_db.map(|db| ("far".into(), db)).into_iter().collect();
        let pgmap = pgdb.map(|db| ("far".into(), db)).into_iter().collect();
        let (eng, _) = start_with_views(ctx, &src, &specs, &ov_refs(&env)).await?;
        let mut o = Owed {
            leg,
            ctx: ctx.clone(),
            env,
            src,
            c,
            far,
            upstream,
            specs,
            tmap,
            pgmap,
            eng,
            next: 10,
        };
        o.verify("initial").await?;
        Ok(Some(o))
    }

    async fn verify(&mut self, what: &str) -> Result<()> {
        let what = format!("{} {what}", self.leg);
        let (ctx, eng, src) = (&self.ctx, &mut self.eng, &self.src);
        verify_targets(ctx, eng, src, &self.tmap, &self.pgmap, &self.specs, &what).await
    }

    /// One more row of `ow`, and the source's position after it.
    async fn write(&mut self) -> Result<Position> {
        let sql = format!("INSERT INTO ow VALUES ({}, 3)", self.next);
        self.next += 1;
        exec(&mut self.c, &sql).await?;
        server_position(&mut self.c).await
    }

    /// Drives a whole flush that begins after everything written so far: the second tick is read after
    /// the first one shows, so its flush began after that of the first had ended.
    async fn flush(&mut self) -> Result<()> {
        let on = tokio::sync::Mutex::new(self.src.conn().await?);
        for _ in 0..2 {
            exec(&mut self.c, "UPDATE tick SET n = n + 1 WHERE id = 1").await?;
            wait_until("the witness to show the tick", t_catchup(), || {
                let on = &on;
                async move {
                    let sql =
                        "SELECT COUNT(*) FROM o_tick o JOIN tick t ON t.id = o.id AND t.n = o.n";
                    Ok(scalar_i64(&mut *on.lock().await, sql).await? == 1)
                }
            })
            .await?;
        }
        Ok(())
    }

    /// Holds the next statement that contains `needle`, in the place of what was held before, and waits
    /// until one stands there.
    async fn held_at(&self, needle: &str, what: &str) -> Result<()> {
        let before = self.far.parked().len();
        self.far.hold(needle);
        wait_until(what, t_ready(), || {
            let is = self.far.parked().len() > before;
            async move { Ok(is) }
        })
        .await
    }

    /// Cuts the connections to `far` until `view` has lost a write. A cut between two writes can be
    /// healed before the next one.
    async fn lose_a_write(&self, view: &str) -> Result<()> {
        let (log, view) = (&self.eng.log_path, format!("view={view} "));
        wait_until("the target to lose a write", t_ready(), || {
            let is = lines_with(log, &["write failed", &view]) > 0;
            if !is {
                self.far.switch(&self.upstream);
            }
            async move { Ok(is) }
        })
        .await
    }

    /// The one server behind the name goes away while a write of `o_total` stands at it, and that view
    /// has lost the write. It is away until the next [`endpoint::Endpoint::switch`].
    async fn goes_at_a_write(&mut self) -> Result<()> {
        self.far.hold("`o_total` (");
        self.write().await?;
        wait_until("the write to reach the server", t_ready(), || {
            let is = !self.far.parked().is_empty();
            async move { Ok(is) }
        })
        .await?;
        self.far.switch(REFUSES);
        wait_until("the write to be lost", t_ready(), || {
            let is = self.lines("write failed") > 0;
            async move { Ok(is) }
        })
        .await
    }

    /// The builds of `o_total` that were held on their way to the server ([`shadow_ddl`]).
    fn builds_at_far(&self) -> Vec<String> {
        let ddl = shadow_ddl(&self.src);
        let mut parked = self.far.parked();
        parked.retain(|s| s.starts_with(&ddl));
        parked
    }

    /// `o_total` gets its rows although `what` happened, and the engine ends.
    async fn not_given_up(mut self, what: &str) -> Result<()> {
        wait_until("the server to be caught up", t_catchup(), || {
            let of = |what: &str| self.lines(what);
            let is = of("target caught up") + of("catch-up gave up on this target") > 0;
            async move { Ok(is) }
        })
        .await?;
        let n = self.lines("catch-up gave up on this target");
        ensure!(
            n == 0,
            "{what}, and the view was given up: {}",
            self.account()
        );
        wait_ready(&mut self.c, &mut self.eng, &["o_total", "o_hot"], t_ready()).await?;
        self.verify(what).await?;
        self.ctx.log(self.account());
        self.c.disconnect().await.ok();
        self.eng.stop().await
    }

    fn lines(&self, what: &str) -> usize {
        log_lines(&self.eng, &[what, "view=o_total "])
    }

    /// How often the view was built after its first build.
    fn builds(&self) -> usize {
        self.lines(" building ") - 1
    }

    /// What the engine made of the debt, for a red.
    fn account(&self) -> String {
        format!(
            "{}: {} build(s) after the lost write, reported caught up {} time(s), given up {} time(s)",
            self.leg,
            self.builds(),
            self.lines("target caught up"),
            self.lines("catch-up gave up on this target")
        )
    }

    /// The one build the debt costs has paid it, and nothing else came of it.
    async fn paid_once(&mut self, when: &str) -> Result<()> {
        let said = (
            self.builds(),
            self.lines("target caught up"),
            self.lines("catch-up gave up on this target"),
        );
        ensure!(said == (1, 1, 0), "{when}: {}", self.account());
        let state = view_state(&mut self.c, "o_total").await?;
        ensure!(
            state.len() == 1 && state[0].state == "ready",
            "{when}: {}: the state row is {:?}",
            self.leg,
            state.iter().map(|s| &s.state).collect::<Vec<_>>()
        );
        Ok(())
    }
}

/// #855: a target that is owed a single-row view gets ONE build for it, however fast the source writes.
///
/// `far` loses a write, and the build it is owed is held on its way to `far`. Under the hold the source
/// writes on, and a whole flush follows each write, so each of them is fed to a target that is behind
/// after the read that pays it had begun. Then the build may land ([`Build`]). It has to end the debt:
/// no second build, not given up, and the changes that came meanwhile are written with the next flush
/// like any other change. Until that flush has written them the saved position waits for them, so a
/// crash in between loses none.
async fn owed_row_case(ctx: &Arc<Ctx>, tag: &str, family: Family, build: Build) -> Result<()> {
    // Long enough for the first attempt on a loaded host, which has to come before it.
    const LIMIT: Duration = Duration::from_secs(10);
    let max = LIMIT.as_millis().to_string();
    let ov: &[(&str, &str)] = match build {
        Build::Lands => &[],
        Build::Late => &[("LAZYVIEW_LAG_HOLD_MAX_MS", &max)],
        Build::Crash => &[("LAZYVIEW_POSITION_PERSIST_MS", "1")],
    };
    let Some(mut o) = Owed::start(ctx, tag, Some(family), ov).await? else {
        return Ok(());
    };
    o.far.hold("o_total__lv_new");
    o.far.switch(REFUSES);
    o.write().await?;
    let log = o.eng.log_path.clone();
    wait_until("the flush to lose its write to far", t_ready(), || {
        let is = lines_with(&log, &["write failed", "view=o_total "]) > 0;
        async move { Ok(is) }
    })
    .await?;
    let lost = std::time::Instant::now();
    o.far.switch(&o.upstream);
    wait_until("the build far is owed to reach it", t_ready(), || {
        let is = !o.far.parked().is_empty();
        async move { Ok(is) }
    })
    .await?;
    for _ in 0..3 {
        o.write().await?;
        o.flush().await?;
    }
    let held = server_position(&mut o.c).await?;
    if build == Build::Late {
        wait_until("the hold limit to pass", LIMIT * 2, || {
            let is = lost.elapsed() > LIMIT;
            async move { Ok(is) }
        })
        .await?;
    }
    if build == Build::Crash {
        let (rename, quote) = match o.pgmap.is_empty() {
            true => ("RENAME TABLE ", '`'),
            false => (" RENAME TO ", '"'),
        };
        // The build goes on and takes in what came under the hold. It stands again at its rename, and
        // what comes now is in neither table.
        o.held_at(rename, "the build to reach its rename").await?;
        let late = o.write().await?;
        o.flush().await?;
        // The next statement that writes to the live table itself is of the first flush after the swap.
        let live = format!("{quote}o_total{quote} (");
        o.held_at(&live, "the flush after the swap to reach far")
            .await?;
        ensure!(
            o.lines("target caught up") == 1,
            "{}: far was written before its build had landed: {:?}",
            o.leg,
            o.far.parked()
        );
        o.eng.crash().await?;
        o.far.switch(&o.upstream);
        o.far.release();
        let saved = soakchaos::saved_position(&o.src).await?;
        ensure!(
            saved < late,
            "{}: the saved position {saved} passed {late}, and far never got what came before it",
            o.leg
        );
        o.eng = ctx.start_engine(&o.src, &ov_refs(&o.env))?;
        o.verify("after the crash").await?;
        o.c.disconnect().await.ok();
        return o.eng.stop().await;
    }
    o.far.release();
    wait_until("what follows the build that landed", t_catchup(), || {
        let of = |what: &str| lines_with(&log, &[what, "view=o_total "]);
        let is = of("target caught up") + of("catch-up gave up on this target") > 0
            || of(" building ") > 2;
        async move { Ok(is) }
    })
    .await?;
    o.paid_once("the held build landed").await?;
    // The writer goes on: every change is the next flush's, and none of them builds anything.
    o.eng.wait_applied(&held, t_catchup()).await?;
    for _ in 0..20 {
        let at = o.write().await?;
        o.eng.wait_applied(&at, t_catchup()).await?;
    }
    o.paid_once("20 changes later").await?;
    let src = o.src.clone();
    wait_until("the saved position to pass the hold", t_catchup(), || {
        let (src, held) = (&src, &held);
        async move { Ok(soakchaos::saved_position(src).await? >= *held) }
    })
    .await?;
    o.verify("after the one build").await?;
    ctx.log(o.account());
    o.c.disconnect().await.ok();
    o.eng.stop().await
}

/// #855, the database is away for longer than `LAZYVIEW_LAG_HOLD_MAX_MS`: source and target are one
/// server, as in most installations, and every connection of the engine goes to it. It goes while a
/// write of `view`, made by `change`, stands at it. When it is back it takes what it is owed, so the
/// view must not be given up for the time it was away.
async fn owed_through_an_outage(ctx: &Arc<Ctx>, tag: &str, view: &str, change: &str) -> Result<()> {
    const LIMIT: Duration = Duration::from_secs(3);
    let max = LIMIT.as_millis().to_string();
    let ov = [("LAZYVIEW_LAG_HOLD_MAX_MS", max.as_str())];
    let Some(mut o) = Owed::start(ctx, tag, None, &ov).await? else {
        bail!("the source is always there");
    };
    let log = o.eng.log_path.clone();
    let of = |what: &str| lines_with(&log, &[what, &format!("view={view} ")]);
    o.far.hold(&format!("`{view}` ("));
    exec(&mut o.c, change).await?;
    wait_until("the write to reach the server", t_ready(), || {
        let is = !o.far.parked().is_empty();
        async move { Ok(is) }
    })
    .await?;
    o.far.switch(REFUSES);
    wait_until("the write to be lost", t_ready(), || {
        let is = of("write failed") > 0;
        async move { Ok(is) }
    })
    .await?;
    let lost = std::time::Instant::now();
    o.far.release();
    o.write().await?;
    // Far past it, so attempts that the outage itself fails would show: two of them give a target up.
    wait_until("the hold limit to pass three times", LIMIT * 4, || {
        let is = lost.elapsed() > LIMIT * 3;
        async move { Ok(is) }
    })
    .await?;
    let tries = of("its catch-up is the streamed build");
    o.far.switch(&o.upstream);
    let given_up = || of("its catch-up build never landed");
    wait_until("the server to be caught up", t_catchup(), || {
        let is = of("target caught up") + given_up() > 0;
        async move { Ok(is) }
    })
    .await?;
    ctx.log(format!(
        "{view}: {tries} tries to build it while the server was away, {} build(s) in all for the lost write",
        of(" building ") - 1
    ));
    ensure!(
        given_up() == 0,
        "the server was away for longer than the limit and is back, and {view} was given up"
    );
    wait_ready(&mut o.c, &mut o.eng, &["o_total", "o_hot"], t_ready()).await?;
    o.verify("after the outage").await?;
    o.c.disconnect().await.ok();
    o.eng.stop().await
}

/// The catch-up build of `o_total` on its way to the one server, in the two cases below: the statement
/// that creates its shadow table.
fn shadow_ddl(src: &Db) -> String {
    format!("CREATE TABLE `{}`.`o_total__lv_new` (", src.name)
}

/// The limit is for the time in which the target does not take its rows, so a maintenance of the server
/// that is source and target does not use it up. After one that is longer than the limit the first build
/// is cut off as well, and the view must not be given up for that.
async fn owed_after_a_maintenance(ctx: &Arc<Ctx>, tag: &str) -> Result<()> {
    // Long enough for the first attempt after it on a loaded host, which has to begin within it.
    const LIMIT: Duration = Duration::from_secs(10);
    let max = LIMIT.as_millis().to_string();
    // The lock is back soon after the server.
    let ov = [
        ("LAZYVIEW_LAG_HOLD_MAX_MS", max.as_str()),
        ("LAZYVIEW_LOCK_HEARTBEAT_MS", "1000"),
        ("LAZYVIEW_LOCK_LEASE_MS", "4000"),
    ];
    let Some(mut o) = Owed::start(ctx, tag, None, &ov).await? else {
        bail!("the source is always there");
    };
    o.goes_at_a_write().await?;
    let gone = std::time::Instant::now();
    wait_until("the maintenance to pass the limit", LIMIT * 2, || {
        let is = gone.elapsed() > LIMIT;
        async move { Ok(is) }
    })
    .await?;
    o.far.hold(&shadow_ddl(&o.src));
    o.far.switch(&o.upstream);
    wait_until("the first build after it", t_ready(), || {
        let is = !o.builds_at_far().is_empty();
        async move { Ok(is) }
    })
    .await?;
    o.far.switch(&o.upstream);
    o.far.release();
    o.not_given_up("the first build after a maintenance was cut off")
        .await
}

/// An attempt that this engine refused itself is none. The server was away, and each time the build the
/// view is owed stands at it the leadership lock is not confirmed until the engine has refused that
/// build. The second one began past the limit, so a failure of it would be the last.
async fn owed_under_a_late_lock(ctx: &Arc<Ctx>, tag: &str) -> Result<()> {
    const LIMIT: Duration = Duration::from_secs(3);
    let max = LIMIT.as_millis().to_string();
    let ov = [
        ("LAZYVIEW_LAG_HOLD_MAX_MS", max.as_str()),
        ("LAZYVIEW_LOCK_HEARTBEAT_MS", "1000"),
        ("LAZYVIEW_LOCK_LEASE_MS", "4000"),
    ];
    let Some(mut o) = Owed::start(ctx, tag, None, &ov).await? else {
        bail!("the source is always there");
    };
    o.goes_at_a_write().await?;
    let log = o.eng.log_path.clone();
    let (build, lock) = (shadow_ddl(&o.src), lock_name(&o.src.name, "test"));
    // Every check of the lock names it: the beat, and the way back to it on a new session.
    let checks = || o.far.parked().iter().filter(|s| s.contains(&lock)).count();
    let refused = || {
        lines_with(
            &log,
            &["build failed: the leadership lock", "fill of `o_total`"],
        )
    };
    o.far.hold(&build);
    o.far.switch(&o.upstream);
    let given_up = || o.lines("catch-up gave up on this target") > 0;
    let mut stood = 0;
    for n in 1..=2 {
        wait_until("the build to reach the server", t_ready(), || {
            let is = o.builds_at_far().len() > stood || given_up();
            async move { Ok(is) }
        })
        .await?;
        if given_up() {
            break;
        }
        stood = o.builds_at_far().len();
        let there = std::time::Instant::now();
        wait_until("the hold limit to pass", LIMIT * 4, || {
            let is = there.elapsed() > LIMIT;
            async move { Ok(is) }
        })
        .await?;
        let (checked, before) = (checks(), refused());
        o.far.hold_also(&lock);
        // Once a check stands at the server none before it is open, so the engine's last word holds.
        wait_until("the lock to be in doubt", t_ready(), || {
            let is = checks() > checked && lock_in_doubt(&log);
            async move { Ok(is) }
        })
        .await?;
        o.far.let_go(&build);
        wait_until("the engine to refuse its own build", t_ready(), || {
            let is = refused() > before;
            async move { Ok(is) }
        })
        .await?;
        if n == 1 {
            o.far.hold_also(&build);
        }
        o.far.let_go(&lock);
    }
    o.not_given_up("the engine refused the build itself").await
}

/// A leadership hold during a live aggregate refresh must retry the batch, not turn it into a
/// whole-view catch-up. The endpoint gates make the order deterministic: the source read is parked
/// first, then the lock beat is parked until its proof expires, and only then is the read released.
async fn held_batch_case(ctx: &Arc<Ctx>, tag: &str) -> Result<()> {
    let ov = [
        ("LAZYVIEW_LOCK_HEARTBEAT_MS", "1000"),
        ("LAZYVIEW_LOCK_LEASE_MS", "4000"),
        // This case exercises the supervised live-refresh path. The unsupervised path has the same
        // hold-is-an-aborted-refresh rule in `Engine::refresh`.
        ("LAZYVIEW_SUPERVISOR", "fixed"),
    ];
    let Some(mut o) = Owed::start(ctx, tag, None, &ov).await? else {
        return Ok(());
    };
    let log = o.eng.log_path.clone();
    let builds_before = lines_with(&log, &["live view=o_total"]);
    let read = "FROM ow";
    let lock = lock_name(&o.src.name, "test");
    let parked_before = o.far.parked().len();

    // Park the aggregate's source read before the lock loses a beat. The insert is the batch that
    // must remain owed until the lock is confirmed again.
    o.far.hold(read);
    let at = o.write().await?;
    wait_until(
        "the aggregate read to be parked with its batch",
        t_ready(),
        || {
            let parked = o.far.parked();
            let found = parked.iter().skip(parked_before).any(|s| s.contains(read));
            async move { Ok(found) }
        },
    )
    .await?;

    // Now park the lock's own statements. The read stays parked while the beat fails and the gate
    // closes; releasing it afterwards makes the write meet the closed gate, not a target outage.
    o.far.hold_also(&lock);
    wait_until(
        "the leadership gate to close while the batch is pending",
        t_ready(),
        || {
            let log = log.clone();
            async move { Ok(lines_with(&log, &["holding every write gate"]) > 0) }
        },
    )
    .await?;
    o.far.let_go(read);
    // No trailing space after the view's name: the live path's line ends with it (no `target=`
    // field follows), and `o_total` is the only view of the case whose name starts so.
    wait_until("the pending aggregate write to be held", t_ready(), || {
        let log = log.clone();
        async move {
            Ok(lines_with(
                &log,
                &["write held by the leadership lock", "view=o_total"],
            ) > 0)
        }
    })
    .await?;

    // Re-confirm the lock, then require the held batch to land without another streamed build.
    o.far.let_go(&lock);
    wait_until("the lock to be confirmed again", t_ready(), || {
        let log = log.clone();
        async move {
            Ok(lines_with(
                &log,
                &["session re-opened, the lock and epoch confirmed"],
            ) > 0)
        }
    })
    .await?;
    o.eng.wait_applied(&at, t_catchup()).await?;
    o.verify("after the leadership-held batch").await?;
    let n = scalar_i64(&mut o.c, "SELECT n FROM o_total").await?;
    let s = scalar_i64(&mut o.c, "SELECT s FROM o_total").await?;
    ensure!(
        (n, s) == (3, 15),
        "the held batch did not land exactly: o_total has n={n}, s={s}, expected 3 and 15"
    );
    let builds_after = lines_with(&log, &["live view=o_total"]);
    ensure!(
        builds_after == builds_before,
        "a leadership-held batch became a whole-view catch-up: live view=o_total {builds_before} -> {builds_after}"
    );
    o.c.disconnect().await.ok();
    o.eng.stop().await
}

/// Whether the last word of the engine on its leadership lock is that it waits for it.
fn lock_in_doubt(log: &std::path::Path) -> bool {
    let text = std::fs::read_to_string(log).unwrap_or_default();
    let doubt = |l: &str| l.contains("holding every write gate");
    let mut words = text.lines().rev();
    let last = words.find(|l| doubt(l) || l.contains("the lock and epoch confirmed"));
    last.is_some_and(doubt)
}

/// #855 as a user meets it: a `COUNT`/`SUM` view without `GROUP BY`, a writer that never pauses, and the
/// target's connections cut once. While the writer goes on, the saved position has to pass the loss and
/// the view has to be built at most once.
///
/// The writer must not pause: a pause longer than a build ends the debt of an engine that has the
/// defect. The build is made longer than a flush window, as it is on a busy server.
async fn owed_row_under_a_writer(ctx: &Arc<Ctx>, tag: &str, family: Family) -> Result<()> {
    let ov = [("LAZYVIEW_TEST_BUILD_DELAY", "/*owed*/:500")];
    let Some(mut o) = Owed::start(ctx, tag, Some(family), &ov).await? else {
        return Ok(());
    };
    let writer = Writer::start(&o.src).await?;
    o.lose_a_write("o_total").await?;
    // Taken after the loss: the position may still reach the lost write itself.
    let lost = server_position(&mut o.c).await?;
    // A defect ends the wait too: the count is the message.
    let (src, log) = (o.src.clone(), o.eng.log_path.clone());
    wait_until("the saved position to pass the loss", t_catchup(), || {
        let many = lines_with(&log, &[" building ", "view=o_total "]) > 4;
        let (src, lost) = (&src, &lost);
        async move { Ok(many || soakchaos::saved_position(src).await? > *lost) }
    })
    .await?;
    let saved = soakchaos::saved_position(&o.src).await?;
    ensure!(
        o.builds() <= 1 && saved > lost,
        "the writer goes on, and the saved position is at {saved} for a loss before {lost}: {}",
        o.account()
    );
    for _ in 0..5 {
        let now = server_position(&mut o.c).await?;
        o.eng.wait_applied(&now, t_catchup()).await?;
    }
    o.paid_once("while the writer goes on").await?;
    let wrote = writer.stop().await?;
    o.verify("after the writer stopped").await?;
    ctx.log(format!("{}; the writer wrote {wrote} rows", o.account()));
    o.c.disconnect().await.ok();
    o.eng.stop().await
}

/// #855 for a target that owes keys: one key that changes in every flush. The first retry that reaches
/// the target has to end the debt, whatever was fed to it meanwhile.
async fn owed_key_under_a_writer(ctx: &Arc<Ctx>, tag: &str, family: Family) -> Result<()> {
    // A flush follows a flush, so one falls into nearly every retry.
    let ov = [("LAZYVIEW_BATCH_WINDOW_MS", "0")];
    let Some(mut o) = Owed::start(ctx, tag, Some(family), &ov).await? else {
        return Ok(());
    };
    let writer = Writer::start(&o.src).await?;
    o.lose_a_write("o_hot").await?;
    let log = o.eng.log_path.clone();
    let hot = |what: &str| lines_with(&log, &[what, "view=o_hot "]);
    wait_until("the hot key to be caught up", t_catchup(), || {
        let is = hot("target caught up") > 0;
        async move { Ok(is) }
    })
    .await?;
    let again = hot("lag retry wrote its claim");
    ensure!(
        again == 0,
        "{}: {again} retries of one hot key reached the target and left it behind",
        o.leg
    );
    writer.stop().await?;
    o.verify("after the writer stopped").await?;
    o.c.disconnect().await.ok();
    o.eng.stop().await
}

/// Writes to `ow` and to the one row of `hot` without a pause, until it is stopped.
struct Writer {
    stop: Arc<AtomicBool>,
    task: tokio::task::JoinHandle<Result<i64>>,
}

impl Writer {
    async fn start(src: &Db) -> Result<Writer> {
        const FIRST: i64 = 1_000_000;
        let stop = Arc::new(AtomicBool::new(false));
        let (ends, mut c) = (stop.clone(), src.conn().await?);
        let task = tokio::spawn(async move {
            let mut id = FIRST;
            while !ends.load(Ordering::Relaxed) {
                exec(&mut c, &format!("INSERT INTO ow VALUES ({id}, 1)")).await?;
                exec(&mut c, "UPDATE hot SET n = n + 1 WHERE id = 1").await?;
                id += 1;
            }
            c.disconnect().await.ok();
            Ok(id - FIRST)
        });
        Ok(Writer { stop, task })
    }

    /// How many rows of `ow` it wrote. A writer that ended before this has failed, and says why.
    async fn stop(self) -> Result<i64> {
        self.stop.store(true, Ordering::Relaxed);
        self.task.await?
    }
}

/// #855, the build held while the source writes ([`owed_row_case`]), over both target families.
#[test]
fn sup_a_landed_build_ends_the_debt_of_a_single_row_view() {
    let name = "sup_a_landed_build_ends_the_debt_of_a_single_row_view";
    scenario(name, |ctx| async move {
        late_row_legs(Family::ALL.map(|family| {
            let ctx = ctx.clone();
            async move { owed_row_case(&ctx, "sup_owed", family, Build::Lands).await }
        }))
        .await
    });
}

/// #855, the hold limit passes while the target answers and is being built ([`owed_row_case`]): the view
/// must not be given up.
#[test]
fn sup_the_hold_limit_spares_a_target_whose_build_landed() {
    let name = "sup_the_hold_limit_spares_a_target_whose_build_landed";
    scenario(name, |ctx| async move {
        late_row_legs(Family::ALL.map(|family| {
            let ctx = ctx.clone();
            async move { owed_row_case(&ctx, "sup_owed_max", family, Build::Late).await }
        }))
        .await
    });
}

/// #855, the server of the source and the target is away for longer than the hold limit
/// ([`owed_through_an_outage`]), for a view that owes its one row and for one that owes a key.
#[test]
fn sup_an_outage_longer_than_the_hold_limit_gives_no_view_up() {
    let name = "sup_an_outage_longer_than_the_hold_limit_gives_no_view_up";
    scenario(name, |ctx| async move {
        let legs = [
            ("o_total", "INSERT INTO ow VALUES (3, 11)"),
            ("o_hot", "UPDATE hot SET n = n + 1 WHERE id = 1"),
        ];
        late_row_legs(legs.map(|(view, change)| {
            let ctx = ctx.clone();
            async move { owed_through_an_outage(&ctx, "sup_owed_out", view, change).await }
        }))
        .await
    });
}

/// A maintenance longer than the hold limit, and the first build after it fails
/// ([`owed_after_a_maintenance`]).
#[test]
fn sup_a_maintenance_does_not_use_up_the_hold_limit() {
    let name = "sup_a_maintenance_does_not_use_up_the_hold_limit";
    scenario(name, |ctx| async move {
        owed_after_a_maintenance(&ctx, "sup_owed_mnt").await
    });
}

/// The last attempt past the hold limit is one the engine refused itself ([`owed_under_a_late_lock`]).
#[test]
fn sup_an_attempt_the_engine_refused_gives_no_view_up() {
    let name = "sup_an_attempt_the_engine_refused_gives_no_view_up";
    scenario(name, |ctx| async move {
        owed_under_a_late_lock(&ctx, "sup_owed_lock").await
    });
}

/// A write held by the leadership lock stays a buffered batch and is written after re-confirmation;
/// it must not become a second whole-view catch-up of the single-row view.
#[test]
fn sup_a_held_batch_retries_without_a_catch_up_build() {
    let name = "sup_a_held_batch_retries_without_a_catch_up_build";
    scenario(name, |ctx| async move {
        held_batch_case(&ctx, "sup_held_batch").await
    });
}

/// #855, the engine dies between the swap and the flush that writes what came during the build
/// ([`owed_row_case`]): the saved position has waited for it.
#[test]
fn sup_a_crash_after_the_landed_build_loses_no_change() {
    let name = "sup_a_crash_after_the_landed_build_loses_no_change";
    scenario(name, |ctx| async move {
        late_row_legs(Family::ALL.map(|family| {
            let ctx = ctx.clone();
            async move { owed_row_case(&ctx, "sup_owed_die", family, Build::Crash).await }
        }))
        .await
    });
}

/// #855, one hot key under a writer that never pauses ([`owed_key_under_a_writer`]).
#[test]
fn sup_a_hot_key_is_caught_up_by_the_first_retry_that_lands() {
    let name = "sup_a_hot_key_is_caught_up_by_the_first_retry_that_lands";
    scenario(name, |ctx| async move {
        late_row_legs(Family::ALL.map(|family| {
            let ctx = ctx.clone();
            async move { owed_key_under_a_writer(&ctx, "sup_owed_k", family).await }
        }))
        .await
    });
}

/// #855 under a writer that never pauses ([`owed_row_under_a_writer`]), over both target families.
#[test]
fn sup_a_lost_write_under_a_writer_that_never_pauses_costs_one_build() {
    let name = "sup_a_lost_write_under_a_writer_that_never_pauses_costs_one_build";
    scenario(name, |ctx| async move {
        late_row_legs(Family::ALL.map(|family| {
            let ctx = ctx.clone();
            async move { owed_row_under_a_writer(&ctx, "sup_owed_w", family).await }
        }))
        .await
    });
}

/// The legs of [`late_row_retry`]: what happens once the row has left the source again.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Late {
    /// The retry writes the row, then the flush applies its going.
    WriteFirst,
    /// The flush applies its going, then the retry writes the row.
    FlushFirst,
    /// [`Late::FlushFirst`], and the engine dies before it has folded the retry.
    Crash,
    /// [`Late::WriteFirst`] with a second target that fell behind with `far` and comes back after it,
    /// without the row.
    Two,
    /// [`Late::FlushFirst`] with a lag budget of less than one key, and another change while the retry
    /// is out:
    /// `far` still owes something when its retry ends, so the keys it was not asked for stay kept.
    Bound,
}

impl Late {
    fn label(self) -> &'static str {
        match self {
            Late::WriteFirst => "write",
            Late::FlushFirst => "flush",
            Late::Crash => "crash",
            Late::Two => "two",
            Late::Bound => "bound",
        }
    }
}

/// The row lock on the one row of a helper view, on the source.
struct RowLock(mysql_async::Conn);

impl RowLock {
    async fn take(db: &Db, view: &str) -> Result<RowLock> {
        let mut c = db.conn().await?;
        exec(&mut c, "START TRANSACTION").await?;
        let sql = format!("SELECT id FROM {view} WHERE id = 1 FOR UPDATE");
        let _: Vec<mysql_async::Row> = c.query(sql).await?;
        Ok(RowLock(c))
    }

    async fn release(mut self) -> Result<()> {
        exec(&mut self.0, "COMMIT").await?;
        self.0.disconnect().await.ok();
        Ok(())
    }
}

/// #811, the two cases below: a target that is written from a source read of its own can hold a row no
/// other target ever held. It entered the view before that read and left it after, and the change that
/// takes it out again has to find it on that target.
///
/// Every step is held, none is timed. `far` is a name the cases move ([`endpoint::Endpoint`]), and two
/// helper views on the source hold the engine's loop by a row lock each: a flush waits for the write of
/// `l_before` together with the write of `l_row`, then hands `far` its retry, then waits for the write
/// of `l_after`. Row `k` of `l_row` is `ctr` row `k`, which is there while its group is. `l_none` is the
/// same without a row identity: its middle table has no key, so it is written by row values.
struct LateRow {
    leg: String,
    src: Db,
    /// A session on the source for the case's own statements.
    c: mysql_async::Conn,
    far: endpoint::Endpoint,
    upstream: String,
    far_db: Option<Db>,
    pgdb: Option<pg::PgDb>,
    /// The second target of [`Late::Two`], behind a name of its own.
    also: Option<(endpoint::Endpoint, String, Db)>,
    specs: Vec<ViewSpec>,
    env: Vec<(String, String)>,
    /// The value both helper tables were last given.
    v: i64,
}

/// A port of this host that refuses every connect.
const REFUSES: &str = "127.0.0.1:1";

impl LateRow {
    /// The schemas, and the engine with every view ready and checked on `source` and `far`. `None`:
    /// the leg has no PostgreSQL server ([`pg_target_or_note`]).
    async fn start(
        ctx: &Ctx,
        tag: &str,
        family: Family,
        what: &str,
        two: bool,
        (ddl, views): (&[&str], Vec<ViewSpec>),
        ov: &[(&str, &str)],
    ) -> Result<Option<(LateRow, Engine)>> {
        let (far_db, pgdb, base) = match family {
            Family::Mysql => {
                let db = ctx.new_db(&format!("{tag}_{what}_far")).await?;
                (Some(db.clone()), None, db.dsn)
            }
            Family::Pg => {
                let Some(server) = pg::pg_target_or_note(ctx, tag, "supervisor (postgres target)")
                else {
                    return Ok(None);
                };
                let pgdb = pg::new_pg_db(&server, tag).await?;
                pg::leg_ran(&ctx.test, family.label(), &server);
                (None, Some(pgdb.clone()), pgdb.dsn)
            }
        };
        let upstream = endpoint::host_port(&base)?;
        let far = endpoint::Endpoint::bind(&upstream)?;
        let src = ctx
            .new_db(&format!("{tag}_{what}_{}", family.label()))
            .await?;
        setup(&src).await?;
        let mut c = src.conn().await?;
        for sql in [
            "CREATE TABLE b (id INT PRIMARY KEY, p INT NOT NULL, v INT NOT NULL)",
            "CREATE TABLE bp (id INT PRIMARY KEY, name VARCHAR(20) NOT NULL)",
            "CREATE TABLE a (id INT PRIMARY KEY, v INT NOT NULL)",
            "CREATE TABLE lk (cid INT NOT NULL, gid INT NOT NULL, KEY (cid), KEY (gid))",
            "INSERT INTO lk SELECT id, grp FROM ctr WHERE id <= 60",
            "INSERT INTO b VALUES (1, 1, 0)",
            "INSERT INTO bp VALUES (1, 'one')",
            "INSERT INTO a VALUES (1, 0)",
        ]
        .iter()
        .chain(ddl)
        {
            exec(&mut c, sql).await?;
        }
        let also = match two {
            false => None,
            true => {
                let db = ctx.new_db(&format!("{tag}_{what}_also")).await?;
                let upstream = endpoint::host_port(&db.dsn)?;
                Some((endpoint::Endpoint::bind(&upstream)?, upstream, db))
            }
        };
        let targets = if two { "source,far,also" } else { "source,far" };
        let view = |name, sql| ViewSpec::new(name, Kind::Incremental, sql);
        let mut specs = vec![
            view(
                "l_row",
                "SELECT c.id, c.seq, g.name FROM ctr c JOIN grps g ON g.id = c.grp",
            )
            .with_targets(targets),
            view(
                "l_none",
                "SELECT c.id, c.seq, g.name FROM ctr c JOIN lk ON lk.cid = c.id \
                 JOIN grps g ON g.id = lk.gid",
            )
            .with_targets(targets),
            // Found through its lineage, so it is refreshed together with `l_row`.
            view(
                "l_before",
                "SELECT b.id, b.v, bp.name FROM b JOIN bp ON bp.id = b.p",
            ),
            // One table: the dedup core's, which a flush runs last.
            view("l_after", "SELECT id, v FROM a"),
        ];
        specs.extend(views);
        let mut dsns = vec![("far", far.dsn(&base)?)];
        if let Some((name, _, db)) = &also {
            dsns.push(("also", name.dsn(&db.dsn)?));
        }
        let dsns: Vec<(&str, &str)> = dsns.iter().map(|(t, d)| (*t, d.as_str())).collect();
        let mut env = target_env(&dsns);
        for (k, v) in [
            ("LAZYVIEW_SUPERVISOR", "fixed"),
            // The held writes wait for the case, not for a bound.
            ("LAZYVIEW_TARGET_TIMEOUT_MS", "120000"),
            ("LAZYVIEW_TARGET_LOCK_WAIT_MS", "100000"),
        ]
        .iter()
        .chain(ov)
        {
            env.push((k.to_string(), v.to_string()));
        }
        let (eng, _) = start_with_views(ctx, &src, &specs, &ov_refs(&env)).await?;
        let mut run = LateRow {
            leg: format!("{} {what}", family.label()),
            src,
            c,
            far,
            upstream,
            far_db,
            pgdb,
            also,
            specs,
            env,
            v: 0,
        };
        let mut eng = eng;
        run.verify(ctx, &mut eng, "initial").await?;
        Ok(Some((run, eng)))
    }

    async fn verify(&mut self, ctx: &Ctx, eng: &mut Engine, what: &str) -> Result<()> {
        let far = |db: &Db| ("far".to_string(), db.clone());
        let mut tmap: HashMap<String, Db> = self.far_db.iter().map(far).collect();
        tmap.extend(self.also.iter().map(|a| ("also".to_string(), a.2.clone())));
        let far = |db: &pg::PgDb| ("far".to_string(), db.clone());
        let pgmap: HashMap<String, pg::PgDb> = self.pgdb.iter().map(far).collect();
        let what = format!("{}: {what}", self.leg);
        verify_targets(ctx, eng, &self.src, &tmap, &pgmap, &self.specs, &what).await
    }

    /// The transaction that takes row `k` out: to a group that does not exist.
    fn moves(k: i64, g: i64) -> [String; 2] {
        [
            format!("UPDATE ctr SET grp = {g} WHERE id = {k}"),
            format!("UPDATE lk SET gid = {g} WHERE cid = {k}"),
        ]
    }

    /// One transaction: `sql`, and a new value in the table of `l_before` and, with `after`, in the one
    /// of `l_after`.
    async fn change(&mut self, sql: &[String], after: bool) -> Result<()> {
        self.v += 1;
        let v = self.v;
        exec(&mut self.c, "START TRANSACTION").await?;
        for sql in sql {
            exec(&mut self.c, sql).await?;
        }
        exec(&mut self.c, &format!("UPDATE b SET v = {v}")).await?;
        if after {
            exec(&mut self.c, &format!("UPDATE a SET v = {v}")).await?;
        }
        exec(&mut self.c, "COMMIT").await
    }

    /// Waits until the last [`Self::change`] shows in `l_before`. A flush resolves every view's rows
    /// before it writes the first one, so that flush has looked up everything up to that change.
    async fn flushed(&mut self) -> Result<()> {
        let c = tokio::sync::Mutex::new(&mut self.c);
        let sql = format!("SELECT COUNT(*) FROM l_before WHERE v = {}", self.v);
        wait_until("the flush of the last change", t_ready(), || {
            let (c, sql) = (&c, &sql);
            async move { Ok(scalar_i64(&mut **c.lock().await, sql).await? == 1) }
        })
        .await
    }

    /// Waits until the flush of the last change is over. A flush reads the source as it is, so the first
    /// new value may still be shown by that flush; the second one can only be by a later flush.
    async fn settled(&mut self) -> Result<()> {
        for _ in 0..2 {
            self.change(&[], false).await?;
            self.flushed().await?;
        }
        Ok(())
    }

    /// Makes the loop stand at `l_after`, everything before it applied.
    async fn stand(&mut self) -> Result<RowLock> {
        let hold = RowLock::take(&self.src, "l_after").await?;
        self.change(&[], true).await?;
        self.flushed().await?;
        Ok(hold)
    }

    /// How many rows `k` the two views hold together on the source, and how many late ones on `far`.
    async fn rows(&mut self, k: i64) -> Result<(i64, i64)> {
        let (mut here, mut there) = (0, 0);
        for t in LATE {
            let sql = format!("SELECT COUNT(*) FROM {t} WHERE id = {k}");
            here += scalar_i64(&mut self.c, &sql).await?;
            there += self.on_far(t, k).await?;
        }
        Ok((here, there))
    }

    /// The rows `k` of the late group in table `t` on `far`. Until its own write `far` still holds row
    /// `k` of the group it was in before, which proves nothing.
    async fn on_far(&self, t: &str, k: i64) -> Result<i64> {
        self.count_on_far(&format!("{t} WHERE id = {k} AND name = 'late'"))
            .await
    }

    /// `SELECT COUNT(*) FROM <from>` on `far`.
    async fn count_on_far(&self, from: &str) -> Result<i64> {
        let sql = format!("SELECT COUNT(*) FROM {from}");
        match (&self.far_db, &self.pgdb) {
            (Some(db), _) => {
                let mut c = db.conn().await?;
                let n = scalar_i64(&mut c, &sql).await?;
                c.disconnect().await.ok();
                Ok(n)
            }
            (_, Some(pgdb)) => {
                let c = pgdb.client().await?;
                Ok(c.query_one(sql.as_str(), &[]).await?.get(0))
            }
            _ => unreachable!("a leg has one far target"),
        }
    }

    async fn finish(self, eng: Engine) -> Result<()> {
        self.c.disconnect().await.ok();
        eng.stop().await?;
        if let Some(pgdb) = &self.pgdb {
            pg::drop_dbs(std::slice::from_ref(pgdb)).await?;
        }
        Ok(())
    }
}

/// The views of [`LateRow`] whose row only `far` ever holds.
const LATE: [&str; 2] = ["l_row", "l_none"];

/// The line of a behind target whose kept keys passed its own share of the lag budget.
const OVER_SHARE: &str = "the keys kept for this behind target passed its own budget";

/// The lines of the engine's log that contain every word of `what`.
fn log_lines(eng: &Engine, what: &[&str]) -> usize {
    lines_with(&eng.log_path, what)
}

/// [`log_lines`] for a case that uses the engine meanwhile.
fn lines_with(log: &std::path::Path, what: &[&str]) -> usize {
    let text = std::fs::read_to_string(log).unwrap_or_default();
    text.lines()
        .filter(|l| what.iter().all(|w| l.contains(w)))
        .count()
}

/// The fewest lines that say `what` about either of the two views ([`LATE`]) and target, if given.
fn of_both(eng: &Engine, what: &str, target: &str) -> usize {
    let of = |view| log_lines(eng, &[what, &format!("view={view} "), target]);
    LATE.into_iter().map(of).min().expect("two views")
}

/// #811 for a target's own retry ([`LateRow`]).
/// 1. `far` refuses connects. One transaction moves `ctr` row `k` to a group that does not exist and
///    touches both helpers. The flush takes row `k` from the source's tables, loses the writes to `far`
///    and stands at `l_before`.
/// 2. The group is inserted (row `k` enters), `far` goes silent, `l_before` is released: the retries
///    read row `k` from the source, then wait for their connects. The loop stands at `l_after`.
/// 3. The group is deleted (row `k` leaves).
/// 4. `far` answers and takes row `k`, before or after the loop goes on and applies both changes
///    ([`Late`]). The case sees the row on `far` while the loop stands.
///
/// The case counts only if `far` was seen with row `k` and the source's tables without it; the engine's
/// 10 s connect bound can end a retry before its release on a loaded host, which costs another row.
async fn late_row_retry(ctx: &Arc<Ctx>, tag: &str, family: Family, late: Late) -> Result<()> {
    let ov: &[(&str, &str)] = match late {
        // Saved with every flush: the position must wait for what only memory holds.
        Late::Crash => &[("LAZYVIEW_POSITION_PERSIST_MS", "1")],
        // Under the estimate of one kept key (96), over that of a whole-view debt (32 at most), which
        // would else be past the budget itself and release the target before a build was tried.
        Late::Bound => &[("LAZYVIEW_TEST_LAG_TARGET_BYTES", "64")],
        _ => &[],
    };
    let two = late == Late::Two;
    let started = LateRow::start(ctx, tag, family, late.label(), two, (&[], vec![]), ov);
    let Some((mut run, mut eng)) = started.await? else {
        return Ok(());
    };
    let before = eng.snapshot();
    let mut formed = false;
    for k in 1..=5 {
        let g = 900 + k;
        let hold_before = RowLock::take(&run.src, "l_before").await?;
        let mut hold_after = RowLock::take(&run.src, "l_after").await?;
        let (ran, claimed, failed) = (
            "refreshed concurrently",
            "lag refresh claimed",
            "lagged target refresh failed",
        );
        let far = "target=far ";
        let (runs, claims) = (of_both(&eng, ran, ""), of_both(&eng, claimed, far));
        let sheds = of_both(&eng, OVER_SHARE, far);
        // 1.
        run.far.switch(REFUSES);
        if let Some((also, ..)) = &run.also {
            also.switch(REFUSES);
        }
        run.change(&LateRow::moves(k, g), true).await?;
        wait_until("the flush to lose its writes to far", t_ready(), || {
            let lost = of_both(&eng, ran, "") > runs;
            async move { Ok(lost) }
        })
        .await?;
        // 2.
        let enters = format!("INSERT INTO grps VALUES ({g}, 'late')");
        exec(&mut run.c, &enters).await?;
        run.far.silence();
        hold_before.release().await?;
        let mut pending = Vec::new();
        wait_until(
            "far's own retries to wait for their connects",
            t_ready(),
            || {
                pending = run.far.pending();
                let waits = pending.len() >= LATE.len() && of_both(&eng, claimed, far) > claims;
                async move { Ok(waits) }
            },
        )
        .await?;
        // 3.
        let leaves = format!("DELETE FROM grps WHERE id = {g}");
        run.change(&[leaves], false).await?;
        // 4.
        if matches!(late, Late::FlushFirst | Late::Crash | Late::Bound) {
            hold_after.release().await?;
            run.flushed().await?;
            if late == Late::Bound {
                let more = format!("UPDATE ctr SET seq = seq + 1 WHERE id = {}", k + 10);
                run.change(&[more], false).await?;
                run.flushed().await?;
            }
            // The loop stands again, so nothing follows the retry's write before it is seen.
            hold_after = run.stand().await?;
            if late == Late::Bound {
                // No retry has ended, so only the flush that adds the keys can bound them.
                wait_until(
                    "the keys kept for far to be dropped while it is silent",
                    t_ready(),
                    || {
                        let shed = of_both(&eng, OVER_SHARE, far) > sheds;
                        async move { Ok(shed) }
                    },
                )
                .await?;
            }
        }
        let fails = log_lines(&eng, &[failed, far]);
        let held = pending.iter().all(|n| run.far.waits(*n));
        run.far.answer(&run.upstream);
        if let Some((also, upstream, _)) = &run.also {
            also.switch(upstream);
        }
        wait_until("far's own retries to write or to fail", t_ready(), || {
            let over = !held || log_lines(&eng, &[failed, far]) > fails;
            let there = futures_util::future::join_all(LATE.map(|t| run.on_far(t, k)));
            async move {
                let mut all = true;
                for n in there.await {
                    all &= n? == 1;
                }
                Ok(over || all)
            }
        })
        .await?;
        let (here, there) = run.rows(k).await?;
        ctx.log(format!(
            "{}: row {k}: the retries were held until their release: {held}; rows on far {there}, on \
             the source {here}",
            run.leg
        ));
        if late == Late::Crash {
            eng.crash().await?;
            eng = ctx.start_engine(&run.src, &ov_refs(&run.env))?;
        }
        hold_after.release().await?;
        if held && there == 2 && here == 0 {
            formed = true;
            break;
        }
        run.verify(ctx, &mut eng, &format!("row {k} did not count"))
            .await?;
    }
    ensure!(
        formed,
        "{}: the engine's connect bound ended every retry before the case could release it",
        run.leg
    );
    run.verify(ctx, &mut eng, "the rows only far held are gone there too")
        .await?;
    match late {
        // A run of its own counts from 0.
        Late::Crash => {}
        // Its keys passed their budget, so the whole view is built; seen above.
        Late::Bound => {}
        _ => {
            let d = eng.snapshot().since(&before);
            ensure!(
                d.full_rebuilds == 0,
                "{}: {} rebuilds: what a target is owed is applied by key",
                run.leg,
                d.full_rebuilds
            );
        }
    }
    run.finish(eng).await
}

/// #811 for a build that brings one target back ([`LateRow`]): its last read of the source is the one
/// that applies what the build buffered.
/// 1. The engine starts while `far` refuses connects, so the view is maintained on the source alone
///    and `far` gets a build of its own once it answers. `grps` is locked, so that build waits with
///    its read. `ctr` row `k` moves to a group that does not exist: the build buffers row `k`.
/// 2. `grps` is unlocked. The build waits to make its table on `far` until `l_none` is back there. Then
///    it ends, and the run that applies its buffer stands at its gate (`LAZYVIEW_TEST_CATCHUP_PARK`).
///    The loop is made to stand at `l_after`.
/// 3. The group is inserted (row `k` enters) and the gate opens: the run reads row `k` and writes it
///    to `far`'s new table, where the case sees it.
/// 4. The group is deleted (row `k` leaves) and the loop goes on: it applies both changes to the
///    source and swaps the new table in on `far`.
async fn late_row_build(ctx: &Arc<Ctx>, tag: &str, family: Family) -> Result<()> {
    let started = LateRow::start(ctx, tag, family, "build", false, (&[], vec![]), &[]);
    let Some((mut run, eng)) = started.await? else {
        return Ok(());
    };
    let (k, g) = (1, 901);
    // 1.
    eng.stop().await?;
    run.far.switch(REFUSES);
    let mut env = run.env.clone();
    env.push(("LAZYVIEW_TEST_CATCHUP_PARK".into(), "l_row".into()));
    let mut eng = ctx.start_engine(&run.src, &ov_refs(&env))?;
    // Inside the replay window of the restart every target is asked anyway (#393).
    run.change(&[], true).await?;
    eng.wait_log_line("replay window closed", t_ready()).await?;
    let mut lock = run.src.conn().await?;
    exec(&mut lock, "LOCK TABLES grps WRITE").await?;
    run.far.switch(&run.upstream);
    let waits = format!(
        "DB = '{}' AND INFO LIKE '%grps%' AND STATE LIKE 'Waiting for table%'",
        run.src.name
    );
    let watch = tokio::sync::Mutex::new(run.src.conn().await?);
    let waiting = |n: usize| {
        let (watch, waits) = (&watch, &waits);
        async move { Ok(session_ids(&mut *watch.lock().await, waits).await?.len() >= n) }
    };
    // One build per view.
    wait_until("far's builds to wait with their reads", t_ready(), || {
        waiting(2)
    })
    .await?;
    let moves = format!("UPDATE ctr SET grp = {g} WHERE id = {k}");
    exec(&mut run.c, &moves).await?;
    // The loop has read the change once its own refresh waits beside the builds.
    wait_until("the flush of row k to wait too", t_ready(), || waiting(3)).await?;
    // 2.
    // The run gets `far` from the engine when the build ends, and never asks again. `l_none` is back on
    // `far` only once the engine is past the connect pause that step 1 left it.
    run.far.hold("l_row__lv_new");
    exec(&mut lock, "UNLOCK TABLES").await?;
    lock.disconnect().await.ok();
    wait_ready_tolerant(&mut run.c, &mut eng, &["l_none"], t_ready()).await?;
    run.far.release();
    eng.wait_log_line(
        "the catch-up stands parked inside its lookup phase",
        t_ready(),
    )
    .await?;
    let hold_after = run.stand().await?;
    // 3.
    let enters = format!("INSERT INTO grps VALUES ({g}, 'late')");
    exec(&mut run.c, &enters).await?;
    let sent = ["catch-up report: sending", "view=l_row "];
    let sents = log_lines(&eng, &sent);
    eng.release_catchup_park()?;
    wait_until(
        "the run to apply what the build buffered",
        t_ready(),
        || {
            let done = log_lines(&eng, &sent) > sents;
            async move { Ok(done) }
        },
    )
    .await?;
    let there = run.on_far("l_row__lv_new", k).await?;
    let here = format!("SELECT COUNT(*) FROM l_row WHERE id = {k}");
    let here = scalar_i64(&mut run.c, &here).await?;
    ensure!(
        (here, there) == (0, 1),
        "{}: the case did not form: rows on far's new table {there}, on the source {here}",
        run.leg
    );
    // 4.
    let leaves = format!("DELETE FROM grps WHERE id = {g}");
    run.change(&[leaves], false).await?;
    hold_after.release().await?;
    wait_ready_tolerant(&mut run.c, &mut eng, &LATE, t_ready()).await?;
    run.verify(ctx, &mut eng, "the row only far's build saw is gone there")
        .await?;
    run.finish(eng).await
}

/// #910, the other side of #811 ([`LateRow`]): the row is on both targets, `far`'s own retry no longer
/// finds it, and the flush that applies its going asks `far` alone, because the source is behind.
/// 1. Row `k` is in a group of its own, on the source and on `far`.
/// 2. `far` refuses connects and row `k` is written again: the flush takes it from the source's tables,
///    loses the writes to `far` and stands at `l_before`.
/// 3. The group is deleted (row `k` leaves), `far` answers again and `l_before` is released: the retries
///    read the source without row `k` and take it off `far`. The loop stands at `l_after`, the source
///    still with the row.
/// 4. `l_after` is released. The deletion was read while that flush ran, which puts the source behind
///    (`LAZYVIEW_TEST_LAG_HOLD_BYTES`), so the next flush looks the group up on `far` only.
///
/// The flag that leaves the source out of that flush must be the one the held flush sets as it ends:
/// a flag ends at its retry time (`connect_retry_delay(1)`, 0.5 s at the least), and the next flush
/// decides on it a few steps of the loop later. A flag an earlier flush set would run out while the
/// loop is held, and the source would be back. The engine does not flag a target again while one
/// is pending, so before step 2 the case waits until the source has none ([`source_settled`]).
///
/// The case counts only if that flush left the source out, which its claim afterwards shows; a row
/// whose flush did not is not counted, and a run where no row formed the case fails.
async fn late_row_left_out(ctx: &Arc<Ctx>, tag: &str, family: Family) -> Result<()> {
    let ov = [("LAZYVIEW_TEST_LAG_HOLD_BYTES", "1")];
    let started = LateRow::start(ctx, tag, family, "out", false, (&[], vec![]), &ov);
    let Some((mut run, mut eng)) = started.await? else {
        return Ok(());
    };
    let before = eng.snapshot();
    let (claimed, source) = ("lag refresh claimed", "target=source ");
    let mut formed = false;
    for k in 1..=5 {
        let g = 900 + k;
        // 1.
        let mut enters = vec![format!("INSERT INTO grps VALUES ({g}, 'late')")];
        enters.extend(LateRow::moves(k, g));
        run.change(&enters, false).await?;
        run.verify(ctx, &mut eng, &format!("row {k} is on both targets"))
            .await?;
        wait_until("no flag of the source to be pending", t_ready(), || {
            let settled = source_settled(&eng);
            async move { Ok(settled) }
        })
        .await?;
        // 2.
        let hold_before = RowLock::take(&run.src, "l_before").await?;
        let hold_after = RowLock::take(&run.src, "l_after").await?;
        let ran = "refreshed concurrently";
        let runs = of_both(&eng, ran, "");
        run.far.switch(REFUSES);
        let again = format!("UPDATE ctr SET seq = seq + 1 WHERE id = {k}");
        run.change(&[again], true).await?;
        wait_until("the flush to lose its writes to far", t_ready(), || {
            let lost = of_both(&eng, ran, "") > runs;
            async move { Ok(lost) }
        })
        .await?;
        // 3.
        let leaves = format!("DELETE FROM grps WHERE id = {g}");
        run.change(&[leaves], false).await?;
        run.far.switch(&run.upstream);
        hold_before.release().await?;
        wait_until("far's own retries to take the row off", t_ready(), || {
            let there = futures_util::future::join_all(LATE.map(|t| run.on_far(t, k)));
            async move {
                let mut gone = true;
                for n in there.await {
                    gone &= n? == 0;
                }
                Ok(gone)
            }
        })
        .await?;
        let (here, there) = run.rows(k).await?;
        // 4.
        let claims = of_both(&eng, claimed, source);
        hold_after.release().await?;
        run.flushed().await?;
        run.verify(ctx, &mut eng, &format!("row {k} is gone on both targets"))
            .await?;
        let left_out = of_both(&eng, claimed, source) > claims;
        ctx.log(format!(
            "{}: row {k}: rows on far {there}, on the source {here}; the flush left the source out: \
             {left_out}",
            run.leg
        ));
        if (here, there) == (2, 0) && left_out {
            formed = true;
            break;
        }
    }
    ensure!(
        formed,
        "{}: the case never formed: the source was back in every flush that should have left it \
         out, so no row's deletion was looked up on far alone",
        run.leg
    );
    let d = eng.snapshot().since(&before);
    ensure!(
        d.full_rebuilds == 0,
        "{}: {} rebuilds: what a target is owed is applied by key",
        run.leg,
        d.full_rebuilds
    );
    run.finish(eng).await
}

/// Whether no behind flag of the source and no lag entry it led to is pending for either view of
/// [`LATE`], by the engine's own lines: a flag is set with `writes to this target are behind`, and it
/// ends either at its retry time with nothing owed, or as a lag entry, whose retry ends with
/// `lag retry caught up`. While an entry or a flag is pending the engine sets no other one. The source
/// never fails a write in this case, so every entry of it comes from a flag.
fn source_settled(eng: &Engine) -> bool {
    LATE.into_iter().all(|view| {
        let of = |what: &str| log_lines(eng, &[what, &format!("view={view} "), "target=source"]);
        let resolved = "behind flag resolved with nothing owed: back to the flush path";
        of("writes to this target are behind") <= of(resolved) + of("lag retry caught up")
    })
}

/// Runs the legs of one #811 case at once, each with its own schemas and engine, and each on a task of
/// its own: a leg that blocks its thread (a log file on a busy disk) must not hold another leg's login
/// past the server's `connect_timeout`, which MySQL 8.4 and later answer with a packet the driver can
/// only call out of sync. A red names every leg that failed.
async fn late_row_legs<F>(legs: impl IntoIterator<Item = F>) -> Result<()>
where
    F: std::future::Future<Output = Result<()>> + Send + 'static,
{
    let legs: Vec<_> = legs.into_iter().map(tokio::spawn).collect();
    let mut red = Vec::new();
    for leg in legs {
        match leg.await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => red.push(format!("{e:#}")),
            Err(e) => red.push(format!("a leg panicked: {e}")),
        }
    }
    ensure!(red.is_empty(), "{}", red.join("\n"));
    Ok(())
}

/// #811, a target's own retry ([`late_row_retry`]): both orders over both target families, the other
/// legs on the MySQL family alone, because what they ask is not the target's to answer.
#[test]
fn sup_a_row_only_a_retry_saw_is_taken_back() {
    let name = "sup_a_row_only_a_retry_saw_is_taken_back";
    scenario(name, |ctx| async move {
        let leg = |(family, late)| {
            let ctx = ctx.clone();
            async move { late_row_retry(&ctx, "sup_late_row", family, late).await }
        };
        let orders = [Late::WriteFirst, Late::FlushFirst];
        let pairs = Family::ALL.map(|f| orders.map(|late| (f, late)));
        late_row_legs(pairs.into_iter().flatten().map(leg)).await?;
        let more = [Late::Crash, Late::Two, Late::Bound];
        late_row_legs(more.map(|late| (Family::Mysql, late)).map(leg)).await
    });
}

/// #910, a flush that asks only a target whose own retry has already lost the row, over both target
/// families ([`late_row_left_out`]).
#[test]
fn sup_a_row_a_retry_no_longer_saw_is_taken_back() {
    let name = "sup_a_row_a_retry_no_longer_saw_is_taken_back";
    scenario(name, |ctx| async move {
        late_row_legs(Family::ALL.map(|family| {
            let ctx = ctx.clone();
            async move { late_row_left_out(&ctx, "sup_late_row", family).await }
        }))
        .await
    });
}

/// #811, a build that brings one target back, over both target families ([`late_row_build`]).
#[test]
fn sup_a_row_only_a_build_saw_is_taken_back() {
    let name = "sup_a_row_only_a_build_saw_is_taken_back";
    scenario(name, |ctx| async move {
        late_row_legs(Family::ALL.map(|family| {
            let ctx = ctx.clone();
            async move { late_row_build(&ctx, "sup_late_row", family).await }
        }))
        .await
    });
}

/// A lock of the case on one table of `far`: the engine still reads the table, and waits to write, drop
/// or rename it.
enum FarLock {
    /// The holder, and the database a waiting session is in.
    Mysql(mysql_async::Conn, Db, String),
    Pg(tokio_postgres::Client, pg::PgDb, String),
}

impl FarLock {
    async fn take(run: &LateRow, table: &str) -> Result<FarLock> {
        let t = table.to_string();
        match (&run.far_db, &run.pgdb) {
            (Some(db), _) => {
                let mut c = db.conn().await?;
                exec(&mut c, &format!("LOCK TABLES {table} READ")).await?;
                Ok(FarLock::Mysql(c, db.clone(), t))
            }
            (_, Some(pgdb)) => {
                let c = pgdb.client().await?;
                c.batch_execute(&format!("BEGIN; LOCK TABLE {table} IN SHARE MODE"))
                    .await?;
                Ok(FarLock::Pg(c, pgdb.clone(), t))
            }
            _ => unreachable!("a leg has one far target"),
        }
    }

    /// How many sessions wait for this lock; with `end`, they are ended too.
    async fn waiters(&self, end: bool) -> Result<usize> {
        match self {
            FarLock::Mysql(_, db, table) => {
                let mut c = db.conn().await?;
                let filter = format!(
                    "DB = '{}' AND INFO LIKE '%{table}%' AND STATE LIKE 'Waiting for table%'",
                    db.name
                );
                let ids = session_ids(&mut c, &filter).await?;
                for id in ids.iter().filter(|_| end) {
                    kill_session(&mut c, id).await?;
                }
                c.disconnect().await.ok();
                Ok(ids.len())
            }
            FarLock::Pg(_, pgdb, table) => {
                let what = if end {
                    "pg_terminate_backend(pid)"
                } else {
                    "pid"
                };
                let sql = format!(
                    "SELECT {what} FROM pg_locks WHERE NOT granted AND relation = to_regclass($1)"
                );
                let c = pgdb.client().await?;
                Ok(c.query(sql.as_str(), &[table]).await?.len())
            }
        }
    }

    /// Waits until the engine stands at this lock.
    async fn met(&self, what: &str) -> Result<()> {
        wait_until(what, t_ready(), || async move {
            Ok(self.waiters(false).await? > 0)
        })
        .await
    }

    /// Ends the sessions a dead engine left waiting: what they wait to write must not land after it.
    async fn end_waiters(&self) -> Result<()> {
        wait_until(
            "the dead engine's sessions to end",
            t_ready(),
            || async move { Ok(self.waiters(true).await? == 0) },
        )
        .await
    }

    async fn release(self) -> Result<()> {
        match self {
            FarLock::Mysql(mut c, ..) => {
                exec(&mut c, "UNLOCK TABLES").await?;
                c.disconnect().await.ok();
            }
            FarLock::Pg(c, ..) => c.batch_execute("COMMIT").await?,
        }
        Ok(())
    }
}

/// The tables of [`build_keeps`]: `ctr` row `i` has one row in `px`, which names row `i` of `pz`.
const KEPT_DDL: &[&str] = &[
    "CREATE TABLE px (cid INT PRIMARY KEY, zid INT NOT NULL, KEY (zid))",
    "CREATE TABLE pz (id INT PRIMARY KEY, w INT NOT NULL)",
    "INSERT INTO px SELECT id, id FROM ctr WHERE id <= 24",
    "INSERT INTO pz SELECT id, 10 FROM ctr WHERE id <= 24",
];

/// The views of [`build_keeps`], each with what its row on `far` is until row 1 of `px` has moved.
/// * `l_keys`: its rows are found by their unit (`px`) and by a key they hold (`pz`).
/// * `l_images`: a group holds no key of `px` or of `pz`, so a changed row of one is joined with the
///   other as it is now, and with the changed rows of the other that are remembered.
const KEPT: [(&str, &str, &str); 2] = [
    (
        "l_keys",
        "SELECT x.cid, x.zid, z.w FROM px x JOIN pz z ON z.id = x.zid",
        "cid = 1",
    ),
    (
        "l_images",
        "SELECT c.grp, COUNT(*) AS n, SUM(z.w) AS w FROM ctr c JOIN px x ON x.cid = c.id \
         JOIN pz z ON z.id = x.zid GROUP BY c.grp",
        "grp = 2 AND n = 2",
    ),
];

/// What a build that brings one target back has buffered reaches that target, also when the engine
/// dies between the target's `ready` and the next write to it. Every step is held ([`LateRow`],
/// [`FarLock`]).
/// 1. The engine starts while `far` refuses connects, so `far` gets a build of its own once it answers.
///    The build stands twice: before it makes its table (a table of that name is left over, as a build
///    that died leaves one, and is locked) and, with its read of the source behind it, before its first
///    write. Row 1 of `px` then moves to a row `pz` does not have, and the source's table follows.
/// 2. The build goes on, and the run that applies what it buffered stands at its gate
///    (`LAZYVIEW_TEST_CATCHUP_PARK`). Rows 1 and 2 of `pz` go: the run sees neither the old row of `px`
///    nor its partner in the source any more, only the images say which group held them.
/// 3. The run goes on and the new table is swapped in on `far`. With `crash`, the swap is held until the
///    loop stands, and the new table is locked: the engine dies with `far` `ready` and its first write
///    to it waiting.
async fn build_keeps(
    ctx: &Arc<Ctx>,
    family: Family,
    (view, sql, before): (&'static str, &str, &str),
    crash: bool,
) -> Result<()> {
    let what = format!("{view}{}", if crash { "_crash" } else { "" });
    let spec = ViewSpec::new(view, Kind::Incremental, sql).with_targets("source,far");
    let ov = [
        // Saved with every flush: the position must wait for what only memory holds.
        ("LAZYVIEW_POSITION_PERSIST_MS", "1"),
        // The held statements wait for the case, not for a bound.
        ("LAZYVIEW_TEST_LOCK_WAIT_S", "100"),
        ("LAZYVIEW_SWAP_LOCK_WAIT_S", "100"),
    ];
    let extra = (KEPT_DDL, vec![spec]);
    let started = LateRow::start(ctx, "sup_kept", family, &what, false, extra, &ov);
    let Some((mut run, eng)) = started.await? else {
        return Ok(());
    };
    let shadow = format!("{view}__lv_new");
    // 1.
    eng.stop().await?;
    run.far.switch(REFUSES);
    let def_id = definition_id(&mut run.c, view).await?;
    let marker = format!("lazyview:v1 view={view} def={def_id}");
    let left = format!("CREATE TABLE {shadow} (id INT)");
    match (&run.far_db, &run.pgdb) {
        (Some(db), _) => {
            let mut c = db.conn().await?;
            exec(&mut c, &format!("{left} COMMENT '{marker}'")).await?;
            c.disconnect().await.ok();
        }
        (_, Some(pgdb)) => {
            pgdb.client()
                .await?
                .batch_execute(&format!("{left}; COMMENT ON TABLE {shadow} IS '{marker}'"))
                .await?
        }
        _ => unreachable!("a leg has one far target"),
    }
    let mut env = run.env.clone();
    env.push(("LAZYVIEW_TEST_CATCHUP_PARK".into(), view.into()));
    let mut eng = ctx.start_engine(&run.src, &ov_refs(&env))?;
    // Inside the replay window of the restart every target is asked anyway (#393).
    run.change(&[], true).await?;
    eng.wait_log_line("replay window closed", t_ready()).await?;
    let held = FarLock::take(&run, &shadow).await?;
    run.far.switch(&run.upstream);
    held.met("far's build to stand before it makes its table")
        .await?;
    let mut lock = run.src.conn().await?;
    exec(&mut lock, "LOCK TABLES pz WRITE").await?;
    held.release().await?;
    let reads = format!(
        "DB = '{}' AND INFO LIKE '%pz%' AND STATE LIKE 'Waiting for table%'",
        run.src.name
    );
    let watch = tokio::sync::Mutex::new(run.src.conn().await?);
    wait_until("far's build to stand with its read", t_ready(), || {
        let (watch, reads) = (&watch, &reads);
        async move {
            Ok(!session_ids(&mut *watch.lock().await, reads)
                .await?
                .is_empty())
        }
    })
    .await?;
    let held = FarLock::take(&run, &shadow).await?;
    exec(&mut lock, "UNLOCK TABLES").await?;
    lock.disconnect().await.ok();
    held.met("far's build to stand before its first write")
        .await?;
    // The other views have come back on `far`, so the engine is past its own connect backoff: a build
    // that meets it fails when it ends, and the next one reads the source afresh.
    wait_ready_tolerant(&mut run.c, &mut eng, &LATE, t_ready()).await?;
    let moves = [
        "UPDATE px SET zid = zid + 1000 WHERE cid = 1".to_string(),
        "UPDATE pz SET w = w + 1 WHERE id = 3".to_string(),
    ];
    run.change(&moves, true).await?;
    let moved = server_position(&mut run.c).await?;
    // The live version forgets those images, and the position is saved, in the flushes after it.
    for _ in 0..2 {
        run.settled().await?;
    }
    // 2.
    held.release().await?;
    let parked = "the catch-up stands parked inside its lookup phase";
    eng.wait_log_line(parked, t_ready()).await?;
    let there = run
        .count_on_far(&format!("{shadow} WHERE {before}"))
        .await?;
    ensure!(
        there == 1,
        "{}: the case did not form: far's build did not read the source before row 1 moved",
        run.leg
    );
    let gone = [
        "DELETE FROM pz WHERE id IN (1, 2)".to_string(),
        "UPDATE ctr SET grp = 5 WHERE id = 14".to_string(),
    ];
    run.change(&gone, true).await?;
    // Over, `l_after` included: the loop is made to stand there next.
    run.settled().await?;
    // 3.
    if crash {
        let hold = run.stand().await?;
        let sent = ["catch-up report: sending", &format!("view={view} ")];
        eng.release_catchup_park()?;
        wait_until(
            "the run to apply what the build buffered",
            t_ready(),
            || {
                let done = log_lines(&eng, &sent) > 0;
                async move { Ok(done) }
            },
        )
        .await?;
        let held = FarLock::take(&run, &shadow).await?;
        hold.release().await?;
        held.met("the swap to stand").await?;
        let hold = run.stand().await?;
        held.release().await?;
        let here = match family {
            Family::Mysql => "DATABASE()",
            Family::Pg => "current_schema()",
        };
        let old = format!(
            "information_schema.tables WHERE table_name = '{shadow}' AND table_schema = {here}"
        );
        wait_until("far's new table to be swapped in", t_ready(), || {
            let (run, old) = (&run, &old);
            async move { Ok(run.count_on_far(old).await? == 0) }
        })
        .await?;
        let held = FarLock::take(&run, view).await?;
        hold.release().await?;
        // First `ready`, then the write: the swap's own last statement, the DROP of the old table, names
        // the view too and may be the session that waits until then. A write before `ready` would stand
        // at the lock, and the row would never say it.
        let c = tokio::sync::Mutex::new(&mut run.c);
        wait_until("far's row to say ready", t_ready(), || {
            let c = &c;
            async move {
                let states = view_state(&mut **c.lock().await, view).await?;
                Ok(states
                    .iter()
                    .any(|s| s.target.as_deref() == Some("far") && s.state == "ready"))
            }
        })
        .await?;
        held.met("the first write to far's new table to stand")
            .await?;
        let saved = common::recovery::saved_position_on(&mut run.c).await?;
        ctx.log(format!(
            "{}: dies with far ready; saved {saved:?}, row 1 moved before {moved:?}",
            run.leg
        ));
        one_build(&run, &eng, view)?;
        eng.crash().await?;
        held.end_waiters().await?;
        held.release().await?;
        eng = ctx.start_engine(&run.src, &ov_refs(&run.env))?;
    } else {
        eng.release_catchup_park()?;
    }
    wait_ready_tolerant(&mut run.c, &mut eng, &[view], t_ready()).await?;
    if !crash {
        one_build(&run, &eng, view)?;
    }
    run.verify(ctx, &mut eng, "far has what its build buffered")
        .await?;
    run.finish(eng).await
}

/// A second build of `view` for `far` would have read the source after the changes the case is about.
fn one_build(run: &LateRow, eng: &Engine, view: &str) -> Result<()> {
    let builds = log_lines(eng, &["building", &format!("view={view} "), "targets=far "]);
    ensure!(
        builds == 1,
        "{}: the case did not form: far took {builds} builds",
        run.leg
    );
    Ok(())
}

/// [`build_keeps`], over both target families.
#[test]
fn sup_a_build_for_one_target_keeps_what_it_buffered() {
    let name = "sup_a_build_for_one_target_keeps_what_it_buffered";
    scenario(name, |ctx| async move {
        let mut red = Vec::new();
        for crash in [false, true] {
            let legs = Family::ALL.map(|f| KEPT.map(|view| (f, view)));
            let run = late_row_legs(legs.into_iter().flatten().map(|(family, view)| {
                let ctx = ctx.clone();
                async move { build_keeps(&ctx, family, view, crash).await }
            }));
            red.extend(run.await.err().map(|e| format!("crash {crash}: {e:#}")));
        }
        ensure!(red.is_empty(), "{}", red.join("\n"));
        Ok(())
    });
}

/// The tables of the two cases below: a parent whose rows take their children with them, which the
/// server does not log (MySQL before 9.6, MariaDB), and a table grouped by a generated column, which
/// some servers leave out of an UPDATE's images ([`ViewSpec`] `l_gen`).
const ALONE_DDL: &[&str] = &[
    "CREATE TABLE par (id INT PRIMARY KEY)",
    "CREATE TABLE ch (pid INT NOT NULL, n INT NOT NULL, grp INT NOT NULL, val INT NOT NULL, \
     PRIMARY KEY (pid, n), FOREIGN KEY (pid) REFERENCES par (id) ON DELETE CASCADE)",
    "CREATE TABLE gen (id INT PRIMARY KEY, a INT NOT NULL, grp INT NOT NULL, \
     s INT AS (a + 2) STORED)",
    "INSERT INTO par VALUES (1), (2), (3), (4)",
    "INSERT INTO ch SELECT p.id, g.id, g.id, 0 FROM par p JOIN grps g ON g.id <= 3",
    "INSERT INTO gen (id, a, grp) SELECT id, id, 1 FROM grps WHERE id <= 6",
];

/// A view that only `far` has, so a round in which `far` is behind has no target at all.
fn alone(name: &str, sql: &str) -> ViewSpec {
    ViewSpec::new(name, Kind::Incremental, sql).with_targets("far")
}

/// A round that finds every target of a view behind keeps what it could not hand to them as units.
/// `far` refuses connects and loses a write, so it is behind. The next round carries, beside units, the
/// base values of a generated group (`l_gen`), and for `l_casc` the key of a lookup table alone. `far`
/// answers again and must get both. Then a parent goes: the children the server took are found through
/// the rows the view keeps of them, which that round must have left in place.
async fn round_without_a_target(ctx: &Arc<Ctx>) -> Result<()> {
    let views = vec![
        alone(
            "l_casc",
            "SELECT h.pid, h.n, h.val, g.name FROM ch h JOIN grps g ON g.id = h.grp",
        ),
        alone(
            "l_gen",
            "SELECT t.s, COUNT(*) AS n FROM gen t JOIN grps g ON g.id = t.grp GROUP BY t.s",
        ),
    ];
    let (tag, extra) = ("sup_alone", (ALONE_DDL, views));
    let started = LateRow::start(ctx, tag, Family::Mysql, "round", false, extra, &[]).await?;
    let (mut run, mut eng) = started.expect("the MySQL family is always there");
    run.far.switch(REFUSES);
    let sql = |s: &[&str]| s.iter().map(|s| s.to_string()).collect::<Vec<_>>();
    run.change(
        &sql(&[
            "UPDATE ch SET val = val + 1 WHERE pid = 1",
            "INSERT INTO gen (id, a, grp) VALUES (7, 7, 1)",
        ]),
        false,
    )
    .await?;
    wait_until("far to lose a write of both views", t_ready(), || {
        let lost = ["view=l_casc ", "view=l_gen "]
            .iter()
            .all(|v| log_lines(&eng, &["write failed", v, "target=far"]) > 0);
        async move { Ok(lost) }
    })
    .await?;
    run.change(
        &sql(&[
            "UPDATE grps SET name = 'renamed' WHERE id = 2",
            "INSERT INTO gen (id, a, grp) VALUES (8, 8, 1)",
            "UPDATE gen SET a = 20 WHERE id = 1",
        ]),
        false,
    )
    .await?;
    run.settled().await?;
    run.far.switch(&run.upstream);
    run.verify(ctx, &mut eng, "far has what the round without it carried")
        .await?;
    run.change(&sql(&["DELETE FROM par WHERE id = 3"]), false)
        .await?;
    run.verify(ctx, &mut eng, "the children a parent took are gone on far")
        .await?;
    run.finish(eng).await
}

/// [`round_without_a_target`] for the children only the view's own rows can name: a parent deleted
/// while the engine was down took them, so neither the source nor the rows kept of them have them.
/// Three transactions wait for the engine, each a flush of its own (`LAZYVIEW_BATCH_MAX_KEYS`): the loop
/// stands at `l_after` in the first one while `far` starts to refuse connects, the second loses its
/// write to `far`, and the third carries the parent beside units.
async fn round_without_a_target_replayed(ctx: &Arc<Ctx>) -> Result<()> {
    let views = vec![alone("l_named", "SELECT pid, n, val FROM ch")];
    let ov = [("LAZYVIEW_BATCH_MAX_KEYS", "1")];
    let (tag, extra) = ("sup_alone", (ALONE_DDL, views));
    let started = LateRow::start(ctx, tag, Family::Mysql, "replay", false, extra, &ov).await?;
    let (mut run, eng) = started.expect("the MySQL family is always there");
    eng.stop().await?;
    let hold = RowLock::take(&run.src, "l_after").await?;
    run.change(&[], true).await?;
    let units = "UPDATE ch SET val = val + 1 WHERE pid = ";
    exec(&mut run.c, &format!("{units}1")).await?;
    run.change(
        &[
            "DELETE FROM par WHERE id = 2".to_string(),
            format!("{units}3"),
        ],
        false,
    )
    .await?;
    let mut eng = ctx.start_engine(&run.src, &ov_refs(&run.env))?;
    run.flushed().await?;
    run.far.switch(REFUSES);
    hold.release().await?;
    run.settled().await?;
    // `far` lost one write, then the parent came: had that round asked `far` too, it would have lost a
    // second write, or failed as a whole (a retry of `far`'s own says "lagged target refresh failed").
    let text = std::fs::read_to_string(&eng.log_path)?;
    let of = |what: &str, view: &str| -> Vec<usize> {
        let lines = text.lines().enumerate();
        lines
            .filter(|(_, l)| l.contains(what) && l.contains(view))
            .map(|(i, _)| i)
            .collect()
    };
    let lost = of("write failed", "view=l_named ");
    let failed = of(": refresh failed", "view=l_named ");
    let parent = of("the cascade cache missed", "view=\"l_named\"");
    ensure!(
        matches!((&lost[..], &parent[..]), ([l], [p]) if l < p) && failed.is_empty(),
        "{}: the case did not form: log lines of far's lost writes {lost:?}, of failed rounds \
         {failed:?}, of the parent {parent:?}",
        run.leg
    );
    run.far.switch(&run.upstream);
    run.verify(ctx, &mut eng, "the children a parent took are gone on far")
        .await?;
    run.finish(eng).await
}

/// [`round_without_a_target`] and [`round_without_a_target_replayed`]. What is kept is the engine's, not
/// the target's, so the MySQL family alone.
#[test]
fn sup_a_round_without_a_target_keeps_what_it_carried() {
    let name = "sup_a_round_without_a_target_keeps_what_it_carried";
    scenario(name, |ctx| async move {
        let replayed = ctx.clone();
        let legs: [futures_util::future::BoxFuture<'static, Result<()>>; 2] = [
            Box::pin(async move { round_without_a_target(&ctx).await }),
            Box::pin(async move { round_without_a_target_replayed(&replayed).await }),
        ];
        late_row_legs(legs).await
    });
}

/// #260 (readiness review N-02's defect class): an op stuck behind a degraded target lags for
/// minutes with no line at the default level. Same shape as `sup_timed_out_writes_are_fenced`
/// (the view table locked, a 1 s op timeout), but the proof is the operator's trace: every try
/// still counts (`supervisor_overload_errors`, `supervisor_retries`) while the overload WARN
/// itself is rate limited — one line per op class per 60 s with the folded tries, not one per
/// try (the run is kept well inside one interval, and the interval logic is pinned by the
/// `overload_log_gate` unit test in `src/supervisor.rs`). Red before the WARN existed: the
/// counters rose, the log stayed silent at the default level.
#[test]
fn sup_overload_retries_leave_a_visible_trace() {
    scenario("sup_trace", |ctx| async move {
        let db = ctx.new_db("sup_trace").await?;
        setup(&db).await?;
        let specs: Vec<ViewSpec> = specs(None)
            .into_iter()
            .filter(|s| s.name == "s_ctr")
            .collect();
        let ov = [
            ("LAZYVIEW_SUPERVISOR", "fixed"),
            ("LAZYVIEW_TARGET_TIMEOUT_MS", "1000"),
        ];
        let (mut eng, _) = start_with_views(&ctx, &db, &specs, &ov).await?;
        verify(&ctx, &mut eng, &db, &specs, "initial").await?;
        let before = eng.snapshot();
        let mut lock = db.conn().await?;
        exec(&mut lock, "START TRANSACTION").await?;
        let _: Vec<mysql_async::Row> = lock
            .query("SELECT id FROM s_ctr WHERE id <= 10 FOR UPDATE")
            .await?;
        // Two flushes against the held row locks: each write op burns its full policy (4
        // timed-out tries), so the counters advance far past one interval's worth of tries
        // while the WARN folds them. The phase is timed: the rate-limit assertion holds only
        // inside one 60 s interval, and an environment too slow for that says so — a real
        // environment (this scenario's own sibling) finishes in seconds.
        let phase_start = std::time::Instant::now();
        let mut c = db.conn().await?;
        for round in 0..2u64 {
            exec(
                &mut c,
                &format!(
                    "UPDATE ctr SET seq = seq + {}, v = v + 1 WHERE id <= 10",
                    1000 * (round + 1)
                ),
            )
            .await?;
            // Wait for one full policy run of the write op (attempts + the returning try), so
            // COMMIT cannot land mid-op and shorten the run the counters must show.
            let m = eng.metrics.clone();
            let seen = m.snapshot().supervisor_overload_errors + 4;
            wait_until(
                "a full policy run of overloaded writes",
                Duration::from_secs(60),
                move || {
                    let m = m.clone();
                    async move { Ok(m.snapshot().supervisor_overload_errors >= seen) }
                },
            )
            .await?;
        }
        let phase = phase_start.elapsed();
        exec(&mut lock, "COMMIT").await?;
        lock.disconnect().await.ok();
        verify(&ctx, &mut eng, &db, &specs, "after the lock").await?;
        let d = eng.snapshot().since(&before);
        ctx.log(format!(
            "trace: {phase:?} of locked target: {}",
            fmt_snapshot(&d)
        ));
        ensure!(
            phase < Duration::from_secs(55),
            "the overloaded phase ran {phase:?}, past one rate-limit interval: too slow to \
             prove the rate limit here (the gate logic is pinned in src/supervisor.rs)"
        );
        ensure!(
            d.supervisor_retries >= 3,
            "the first policy run must count all 3 of its retries: {}",
            d.supervisor_retries
        );
        ensure!(
            d.supervisor_overload_errors > d.supervisor_retries,
            "every policy run errors once more than it retries (its last try returns): errors \
             {} retries {}",
            d.supervisor_overload_errors,
            d.supervisor_retries
        );
        // The trace itself: exactly one WARN line for the timed-out op class while the counters
        // say several policy runs happened. The per-try line stays at DEBUG with the full
        // chain; the WARN is what an operator sees at the default level.
        let log = std::fs::read_to_string(&eng.log_path)?;
        let warns = log
            .lines()
            .filter(|l| l.contains("WARN") && l.contains("; retry ") && l.contains(" of "))
            .count();
        ensure!(
            warns == 1,
            "expected exactly one rate-limited overload WARN line, found {warns} \
             (counters: errors {} retries {})",
            d.supervisor_overload_errors,
            d.supervisor_retries
        );
        let debugs = log
            .lines()
            .filter(|l| l.contains("DEBUG") && l.contains("; retry ") && l.contains(" of "))
            .count();
        ensure!(
            debugs >= 6,
            "the per-try DEBUG chain is gone: {debugs} lines for {} retries",
            d.supervisor_retries
        );
        c.disconnect().await.ok();
        eng.stop().await?;
        Ok(())
    });
}

/// Crash consistency (invariant I2): the engine is killed at random points while concurrent
/// refreshes are in flight under load, restarted in resume mode each time, and the views
/// converge: the saved position never passed a change that was not applied.
#[test]
fn sup_crash_during_concurrent_refreshes() {
    scenario("sup_crash", |ctx| async move {
        let db = ctx.new_db("sup_crash").await?;
        setup(&db).await?;
        let specs = specs(None);
        let ov = [
            ("LAZYVIEW_SUPERVISOR", "fixed"),
            ("LAZYVIEW_QUERY_CHUNK", "7"),
            ("LAZYVIEW_POSITION_PERSIST_MS", "100"),
        ];
        let (mut eng, _) = start_with_views(&ctx, &db, &specs, &ov).await?;
        verify(&ctx, &mut eng, &db, &specs, "initial").await?;
        let stop = Arc::new(AtomicBool::new(false));
        let txns = Arc::new(AtomicU64::new(0));
        let writers: Vec<_> = (0..4u64)
            .map(|w| {
                tokio::spawn(writer(
                    db.clone(),
                    ctx.sub_seed(&format!("crash/w{w}")) | 1,
                    stop.clone(),
                    txns.clone(),
                ))
            })
            .collect();
        let mut seed = ctx.sub_seed("crash/at") | 1;
        let names: Vec<&str> = specs.iter().map(|s| s.name.as_str()).collect();
        let mut c = db.conn().await?;
        for round in 1..=5 {
            tokio::time::sleep(Duration::from_millis(500 + xorshift(&mut seed) % 2500)).await;
            let flushes = eng.snapshot().flushes;
            eng.crash().await?;
            ctx.log(format!("round {round}: crashed after {flushes} flushes"));
            eng = ctx.start_engine(&db, &ov)?;
            wait_ready(&mut c, &mut eng, &names, t_ready()).await?;
        }
        stop.store(true, Ordering::Relaxed);
        for w in writers {
            w.await??;
        }
        ctx.log(format!("{} transactions", txns.load(Ordering::Relaxed)));
        verify(&ctx, &mut eng, &db, &specs, "after 5 crashes").await?;
        c.disconnect().await.ok();
        eng.stop().await?;
        Ok(())
    });
}

/// The binlog keeps being read while a flush waits (here on a row lock of a view row): the
/// transactions committed meanwhile are queued during that flush and applied right after it,
/// in order, instead of being left in the server's socket, which made catch-up stall in CI
/// (run 39346546709). Runs in the leg's supervisor mode (the read loop is the same in both).
#[test]
fn sup_binlog_read_while_a_flush_waits() {
    scenario("sup_drain", |ctx| async move {
        let db = ctx.new_db("sup_drain").await?;
        let mut c = db.conn().await?;
        exec_all(
            &mut c,
            &[
                "CREATE TABLE entity (id INT PRIMARY KEY, v BIGINT NOT NULL)".to_string(),
                "CREATE TABLE item (id INT PRIMARY KEY, entity_id INT NOT NULL, n INT NOT NULL, KEY (entity_id))".to_string(),
                format!(
                    "INSERT INTO entity VALUES {}",
                    (1..=10).map(|i| format!("({i}, 0)")).collect::<Vec<_>>().join(", ")
                ),
            ],
        )
        .await?;
        let specs = vec![
            ViewSpec::new("e_view", Kind::Incremental, "SELECT id, v FROM entity"),
            ViewSpec::new(
                "i_view",
                Kind::Incremental,
                "SELECT entity_id, COUNT(*) AS n, SUM(n) AS total FROM item GROUP BY entity_id",
            ),
        ];
        let (mut eng, _) = start_with_views(&ctx, &db, &specs, &[]).await?;
        verify(&ctx, &mut eng, &db, &specs, "initial").await?;
        let before = eng.snapshot();
        // A reader holds a view row: the flush that writes it waits.
        let mut lock = db.conn().await?;
        exec(&mut lock, "START TRANSACTION").await?;
        let _: Vec<mysql_async::Row> = lock
            .query("SELECT id FROM e_view WHERE id = 1 FOR UPDATE")
            .await?;
        exec(&mut c, "UPDATE entity SET v = v + 1 WHERE id = 1").await?;
        tokio::time::sleep(Duration::from_secs(1)).await;
        // Committed while that flush waits.
        for k in 0..300 {
            exec(
                &mut c,
                &format!("INSERT INTO item VALUES ({k}, {}, {k})", k % 10 + 1),
            )
            .await?;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
        exec(&mut lock, "COMMIT").await?;
        lock.disconnect().await.ok();
        verify(&ctx, &mut eng, &db, &specs, "after the waiting flush").await?;
        let d = eng.snapshot().since(&before);
        ctx.log(format!("drain: {}", fmt_snapshot(&d)));
        ensure!(
            d.flushes_overlapped > 0,
            "the binlog was not read while the flush waited: {}",
            fmt_snapshot(&d)
        );
        c.disconnect().await.ok();
        eng.stop().await?;
        Ok(())
    });
}

/// R-02: the supervised whole-view refresh is fed by the two unit cursors, never by one read of
/// the whole view. A view far larger than the batch is made whole-dirty by a replayed cascade
/// parent delete — the #167 gap window — and at `LAZYVIEW_QUERY_CHUNK=2` the run must read and
/// write it a chunk of units at a time: the view's `source_queries` scales with the unit count
/// (a chunk read of pass S plus an existence read of pass T per two units), while the refresh
/// still counts as ONE whole refresh, no rebuild happens, the view is exact at convergence, and
/// the peak of writes in flight stays inside the pool bound the endpoints set.
#[test]
fn sup_whole_view_refresh_runs_from_the_unit_cursors() {
    scenario("sup_sweep", |ctx| async move {
        let db = ctx.new_db("sup_sweep").await?;
        let units: i64 = 120;
        let mut ddl: Vec<String> = vec![
            "CREATE TABLE items (gid INT UNSIGNED PRIMARY KEY, label VARCHAR(20) NOT NULL)".into(),
            "CREATE TABLE entities (eid INT UNSIGNED PRIMARY KEY, label VARCHAR(20) NOT NULL)"
                .into(),
            "CREATE TABLE links (gid INT UNSIGNED NOT NULL, eid INT UNSIGNED NOT NULL, \
             pos INT NOT NULL, PRIMARY KEY (gid, eid), \
             FOREIGN KEY (eid) REFERENCES entities (eid) ON DELETE CASCADE ON UPDATE CASCADE, \
             FOREIGN KEY (gid) REFERENCES items (gid))"
                .into(),
        ];
        let items: Vec<String> = (1..=units).map(|g| format!("({g}, 'i{g}')")).collect();
        ddl.push(format!("INSERT INTO items VALUES {}", items.join(", ")));
        ddl.push("INSERT INTO entities VALUES (5, 'e5'), (6, 'e6')".into());
        // One link per group; the groups under entity 6 are the ones the parent delete vanishes.
        let links: Vec<String> = (1..=units)
            .map(|g| format!("({g}, {}, {})", if g % 10 == 3 { 6 } else { 5 }, g * 10))
            .collect();
        ddl.push(format!(
            "INSERT INTO links (gid, eid, pos) VALUES {}",
            links.join(", ")
        ));
        let mut c = db.conn().await?;
        exec_all(&mut c, &ddl).await?;
        drop(c);
        let specs = vec![
            ViewSpec::new(
                "s_sweep",
                Kind::Incremental,
                "SELECT l.gid, COUNT(*) AS n, SUM(l.pos) AS s FROM links l GROUP BY l.gid",
            ),
            // A second unit-based view over the same cascade: the replayed parent delete makes BOTH
            // whole-dirty at the same moment, so two sweeps run side by side — each holding its
            // cursors' permits — which is what must not starve the read pool of the chunk ops
            // (#573's startup stampede). Same aggregates, reordered, so both plans are the shape
            // the unit path already proves.
            ViewSpec::new(
                "s_sweep2",
                Kind::Incremental,
                "SELECT l.gid, SUM(l.pos) AS s, COUNT(*) AS n FROM links l GROUP BY l.gid",
            ),
        ];
        let (mut eng, _) = start_with_views(
            &ctx,
            &db,
            &specs,
            &[
                ("LAZYVIEW_SUPERVISOR", "fixed"),
                ("LAZYVIEW_MAX_TARGET_CONCURRENCY", "2"),
            ],
        )
        .await?;
        verify(&ctx, &mut eng, &db, &specs, "initial").await?;
        let mut sc = db.conn().await?;
        eng.stop().await?;
        // The replayed parent delete (its rows are gone before the startup seed read): the
        // resume counts a gap and the unit-based view is refreshed as a whole — of `units`
        // units, against a batch of 2.
        exec(&mut sc, "DELETE FROM entities WHERE eid = 6").await?;
        let mut eng = ctx.start_engine(
            &db,
            &[
                ("LAZYVIEW_SUPERVISOR", "fixed"),
                ("LAZYVIEW_QUERY_CHUNK", "2"),
                ("LAZYVIEW_MAX_TARGET_CONCURRENCY", "2"),
            ],
        )?;
        wait_ready(
            &mut sc,
            &mut eng,
            &common::workload::names(&specs),
            t_ready(),
        )
        .await?;
        eng.wait_caught_up(&mut sc, t_catchup()).await?;
        verify(&ctx, &mut eng, &db, &specs, "after the sweep").await?;
        // /stats is published at the end of a flush; wait (bounded) for the flush that counts
        // the gap and applied the whole refresh it triggered, as the #167 pair does.
        // (The per-view `source_queries` scaling with the unit count over the batch is the
        // cursors' evidence — one read per chunk of pass S plus one existence read per chunk of
        // pass T. The sweep's OWN accounting, `whole_view_sweeps` / `sweep_chunks` /
        // `sweep_max_chunk_rows`, is asserted for both views below; `whole_view_refreshes` is
        // deliberately not the sweep's counter, which stays the read-whole-in-one-statement alarm
        // `assert_no_rebuilds` and `scripts/stats-check.sh` hold at 0 for an incremental view.)
        let floor = (units / 2 + units / 10) as u64;
        let names = ["s_sweep", "s_sweep2"];
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        let stats = loop {
            let got: Vec<_> = names.iter().map(|n| eng.view_stats(&db, n)).collect();
            if got.iter().all(|s| {
                s.as_ref()
                    .is_some_and(|s| s.cascade_gaps >= 1 && s.source_queries >= floor)
            }) {
                break got.into_iter().map(Option::unwrap).collect::<Vec<_>>();
            }
            ensure!(
                std::time::Instant::now() < deadline,
                "the replayed parent delete never produced a counted gap-window sweep fed \
                 by the unit cursors for both views (two sweeps at once must not starve the \
                 pools of each other's chunk ops): last {got:?}"
            );
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        };
        let d = eng.snapshot();
        for (name, s) in names.into_iter().zip(&stats) {
            // The gap window ran as ONE refresh (one sweep, not one per chunk: the whole view
            // was refreshed once, in chunks), and no rebuild happened on the way.
            ensure!(
                s.flushes == 1 && d.full_rebuilds == 0,
                "{name}: the gap window was not exactly one refresh without a rebuild: {s:?} {}",
                fmt_snapshot(&d)
            );
            // The proof of the cursors: the single whole read costs ONE source query (plus the
            // replayed units' chunk refreshes). Fed by the cursors, the same run read the source
            // once per chunk of pass S (~54) and once per chunk of pass T (60) — `floor` is far
            // above the single read and below the sweep's total.
            ensure!(
                s.source_queries >= floor,
                "{name}: the whole-view refresh was not fed by the unit cursors: {s:?}"
            );
            // The 12 units the parent delete vanished lost their rows and only theirs.
            ensure!(
                s.rows_deleted == 12 && s.rows_unchanged == 108,
                "{name}: the vanished units were not deleted exactly: {s:?}"
            );
        }
        // The sweep's own account of itself, on the route production runs. `run_sweep` prints ONE
        // line per whole-view refresh (`src/supervisor.rs`, the same shape as the unsupervised
        // sweep's completion line in `src/engine/sweep.rs`) carrying the chunks its two cursors
        // walked and the most view rows any one of them held — the same two numbers the run reports
        // in `supervisor::Outcome` and the engine folds into the view's `/stats`
        // (`whole_view_sweeps`, `sweep_chunks`, `sweep_max_chunk_rows`). Both are checked against
        // that line, so the counter is measured against the engine's evidence and not against a
        // second estimate of it, and both are pinned by EQUALITY: pass S reads one chunk per
        // `CHUNK` of the 108 units the source still answers for (54), pass T one per `CHUNK` of the
        // 120 the target still holds (60 — the 12 the parent delete took are removed by pass T
        // itself, which is what `rows_deleted == 12` above proves), and one chunk of this GROUP BY
        // view is `CHUNK` rows. Nothing writes while the cursors run in this case; the only things
        // that could move the count are a unit appearing or vanishing between the two cursors'
        // opens (the incremental path may run during a sweep, lv-super's ruling 5) and a
        // `Vanished::Ambiguous` chunk, which a numeric unit key cannot produce.
        const CHUNK: u64 = 2; // LAZYVIEW_QUERY_CHUNK, the restart's override above
        const CHUNK_ROWS: u64 = CHUNK; // one view row per unit of this GROUP BY view
        const VANISHED: u64 = 12; // the groups under entity 6, as `rows_deleted` asserts above
        let all_units = units as u64;
        let source_units = all_units - VANISHED;
        let chunks_at_batch = source_units / CHUNK + all_units / CHUNK;
        // What the two cursors owe, spelled once for both failure paths: pass S over the units the
        // source still answers for, pass T over the ones the target still holds, one chunk per
        // `CHUNK` units, one view row per unit.
        let why = format!(
            "pass S over the source's {source_units} units, pass T over the target's \
             {all_units}, at a {CHUNK}-unit batch of {CHUNK_ROWS} view rows per unit"
        );
        for name in ["s_sweep", "s_sweep2"] {
            // The per-view needle is the `view=<name> chunks=` pair of the run's completion line
            // (`... INFO lazyview::supervisor: whole-view refresh: swept the view in chunks,
            // nothing held view=s_sweep chunks=114 max_chunk_rows=2 chunk=2 source_units=108`):
            // both views log the same message, and `s_sweep2`'s line cannot match
            // `view=s_sweep chunks=`, so the pair says THIS view's run ended — and the assertion
            // below holds the view's `/stats` to what that run said about itself.
            let needle = format!("view={name} chunks=");
            // The line IS one of the asserted values, so its absence is reported with the values it
            // was meant to be checked against (and the view's `/stats`), not as a bare timeout: a
            // red that names which side disagreed is the difference between a diagnosis and a
            // flake narrative (lv-super-deputy's requirement, #596's first run).
            let line = match eng.wait_log_line(&needle, t_catchup()).await {
                Ok(l) => l,
                Err(e) => {
                    let s = eng.stats_of(&db, name)?;
                    let (sweeps, chunks, max_rows, refreshes) = (
                        s.whole_view_sweeps,
                        s.sweep_chunks,
                        s.sweep_max_chunk_rows,
                        s.whole_view_refreshes,
                    );
                    bail!(
                        "{name}: no whole-view sweep completion line matching `{needle}` within \
                         t_catchup — line=<none within t_catchup>; `/stats` for this view says \
                         whole_view_sweeps={sweeps} sweep_chunks={chunks} \
                         sweep_max_chunk_rows={max_rows} whole_view_refreshes={refreshes}; the run \
                         was expected to report chunks={chunks_at_batch} \
                         max_chunk_rows={CHUNK_ROWS} ({why}); full snapshot {s:?}; wait error \
                         {e:#}"
                    );
                }
            };
            ctx.log(line.clone());
            let s = eng.stats_of(&db, name)?;
            let (logged_chunks, logged_rows) = (
                log_field(&line, "chunks"),
                log_field(&line, "max_chunk_rows"),
            );
            ensure!(
                s.whole_view_sweeps == 1
                    && s.sweep_chunks == chunks_at_batch
                    && s.sweep_max_chunk_rows == CHUNK_ROWS
                    && s.whole_view_refreshes == 0
                    && logged_chunks == Some(chunks_at_batch)
                    && logged_rows == Some(CHUNK_ROWS),
                "{name}: the supervised sweep did not account for itself as it reported itself — \
                 whole_view_sweeps: expected 1, got {} | sweep_chunks: expected {chunks_at_batch}, \
                 /stats says {}, the completion line says {logged_chunks:?} (expected \
                 {chunks_at_batch}) | sweep_max_chunk_rows: expected {CHUNK_ROWS}, /stats says {}, \
                 the completion line says {logged_rows:?} (expected {CHUNK_ROWS}) | \
                 whole_view_refreshes: expected 0, got {} | one completed sweep is one refresh, and \
                 the whole view was never read in one statement | why that count: {why} | the only \
                 movement a correct engine can show is a unit appearing or vanishing between the \
                 two cursors' opens (the incremental path may run during a sweep, lv-super's ruling \
                 5) or a chunk going `Vanished::Ambiguous`, which a numeric unit key cannot produce \
                 | completion line: {line} | full snapshot: {s:?}",
                s.whole_view_sweeps,
                s.sweep_chunks,
                s.sweep_max_chunk_rows,
                s.whole_view_refreshes,
            );
        }
        // The write bound is the pool's, unchanged by the run's shape: the cursor's permit
        // included, never more than `LAZYVIEW_MAX_TARGET_CONCURRENCY` write ops at once.
        let peak = peak_writes(&eng);
        ctx.log(format!(
            "sweep-fed whole refresh: {stats:?} peak writes {peak} {}",
            fmt_snapshot(&d)
        ));
        ensure!(
            peak <= 2,
            "writes in flight {peak} passed the pool bound of 2"
        );
        eng.stop().await
    });
}

/// The window half of the same proof, and the half #588's chunked whole-read task opened: a view
/// whose unit IS the PARTITION BY its windows share (`WINDOW w AS (PARTITION BY …)`, `Mode::Grouped`)
/// is walked by the two unit cursors too, instead of reading its whole view in one statement.
/// [`crate::mv::streamable`] lets such a plan through because a chunk filter selects WHOLE
/// partitions: the chunk read computes every window value over exactly the rows the whole view
/// computes it over — the same read the incremental unit path already performs for these views —
/// and it refuses the plan again the moment a `HAVING` could drop rows INSIDE a partition (where a
/// units statement cannot even name the window its HAVING was written against).
///
/// The shape is [`sup_whole_view_refresh_runs_from_the_unit_cursors`]'s, with TWO rows per group so
/// the window values are real ones (`rn` is 1 and 2, `s` the partition's running sum): a replayed
/// cascade parent delete makes the view whole-dirty, `LAZYVIEW_QUERY_CHUNK=2` puts the run at many
/// chunks, and the engine still accounts for exactly ONE whole refresh — no rebuild, no chunk ever
/// holding more than its `2 units × 2 rows` of view rows, the sweep's own counters equal to the
/// chunks the two cursors owed, and the view exact against the oracle. That last one is what says
/// no partition was cut in half on the way: a chunk that saw only part of a partition would number
/// its rows differently from the source's own answer, and `verify` compares the two row for row.
#[test]
fn sup_grouped_window_whole_view_refresh_runs_from_the_unit_cursors() {
    scenario(
        "sup_grouped_window_whole_view_refresh_runs_from_the_unit_cursors",
        |ctx| async move {
            let db = ctx.new_db("sup_win").await?;
            let units: i64 = 120;
            let mut ddl: Vec<String> = vec![
                "CREATE TABLE items (gid INT UNSIGNED PRIMARY KEY, label VARCHAR(20) NOT NULL)"
                    .into(),
                "CREATE TABLE entities (eid INT UNSIGNED PRIMARY KEY, label VARCHAR(20) NOT NULL)"
                    .into(),
                "CREATE TABLE links (gid INT UNSIGNED NOT NULL, eid INT UNSIGNED NOT NULL, \
             pos INT NOT NULL, PRIMARY KEY (gid, eid, pos), \
             FOREIGN KEY (eid) REFERENCES entities (eid) ON DELETE CASCADE ON UPDATE CASCADE, \
             FOREIGN KEY (gid) REFERENCES items (gid))"
                    .into(),
            ];
            let items: Vec<String> = (1..=units).map(|g| format!("({g}, 'i{g}')")).collect();
            ddl.push(format!("INSERT INTO items VALUES {}", items.join(", ")));
            ddl.push("INSERT INTO entities VALUES (5, 'e5'), (6, 'e6')".into());
            // TWO links rows in every group, so every partition has two rows to number and to sum. The
            // groups under entity 6 (both of their rows) are the ones the parent delete vanishes.
            let mut links: Vec<String> = Vec::new();
            for g in 1..=units {
                let eid = if g % 10 == 3 { 6 } else { 5 };
                links.push(format!("({g}, {eid}, {})", g * 10));
                links.push(format!("({g}, {eid}, {})", g * 10 + 1));
            }
            ddl.push(format!(
                "INSERT INTO links (gid, eid, pos) VALUES {}",
                links.join(", ")
            ));
            let mut c = db.conn().await?;
            exec_all(&mut c, &ddl).await?;
            drop(c);
            // One named window, used by both window functions: the analyzer makes its PARTITION BY the
            // view's unit (an inline `OVER (PARTITION BY …)` would leave `window_sql` empty and take
            // the same route; the named form is the shape that used to be refused).
            let specs = vec![ViewSpec::new(
                "s_win",
                Kind::Incremental,
                "SELECT l.gid, l.eid, l.pos, ROW_NUMBER() OVER w AS rn, SUM(l.pos) OVER w AS s \
             FROM links l WINDOW w AS (PARTITION BY l.gid ORDER BY l.pos)",
            )];
            let (mut eng, _) = start_with_views(
                &ctx,
                &db,
                &specs,
                &[
                    ("LAZYVIEW_SUPERVISOR", "fixed"),
                    ("LAZYVIEW_MAX_TARGET_CONCURRENCY", "2"),
                ],
            )
            .await?;
            verify(&ctx, &mut eng, &db, &specs, "initial").await?;
            let mut sc = db.conn().await?;
            eng.stop().await?;
            // The replayed parent delete: a counted gap window, and the whole refresh of a view of
            // `units` units against a batch of 2.
            exec(&mut sc, "DELETE FROM entities WHERE eid = 6").await?;
            let mut eng = ctx.start_engine(
                &db,
                &[
                    ("LAZYVIEW_SUPERVISOR", "fixed"),
                    ("LAZYVIEW_QUERY_CHUNK", "2"),
                    ("LAZYVIEW_MAX_TARGET_CONCURRENCY", "2"),
                ],
            )?;
            wait_ready(
                &mut sc,
                &mut eng,
                &common::workload::names(&specs),
                t_ready(),
            )
            .await?;
            eng.wait_caught_up(&mut sc, t_catchup()).await?;
            verify(&ctx, &mut eng, &db, &specs, "after the sweep").await?;
            // One sweep, counted: pass S over the source's units, pass T over the target's, and the
            // cursor reads far above the single whole read the same refresh would have cost.
            const CHUNK: u64 = 2; // LAZYVIEW_QUERY_CHUNK, the restart's override above
            const ROWS_PER_UNIT: u64 = 2; // the two links rows of every partition
            const CHUNK_ROWS: u64 = CHUNK * ROWS_PER_UNIT;
            const VANISHED: u64 = 12; // the groups under entity 6, both of their rows
            let all_units = units as u64;
            let source_units = all_units - VANISHED;
            let chunks_at_batch = source_units / CHUNK + all_units / CHUNK;
            let floor = (units / 2 + units / 10) as u64;
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
            let stats = loop {
                let got = eng.view_stats(&db, "s_win");
                if got.as_ref().is_some_and(|s| {
                    s.cascade_gaps >= 1 && s.source_queries >= floor && s.whole_view_sweeps >= 1
                }) {
                    break got.unwrap();
                }
                ensure!(
                std::time::Instant::now() < deadline,
                "the replayed parent delete never produced a counted gap-window sweep fed by the \
                 unit cursors (a whole refresh of a windowed view must be swept in chunks, not \
                 read in one statement): last {got:?}"
            );
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            };
            let d = eng.snapshot();
            ensure!(
                stats.flushes == 1 && d.full_rebuilds == 0,
                "s_win: the gap window was not exactly one refresh without a rebuild: {stats:?} {}",
                fmt_snapshot(&d)
            );
            ensure!(
                stats.source_queries >= floor,
                "s_win: the whole-view refresh was not fed by the unit cursors: {stats:?}"
            );
            // The 12 vanished partitions lost their rows and only theirs; the 108 the source still
            // answers for were re-read chunk by chunk and found equal.
            ensure!(
                stats.rows_deleted == VANISHED * ROWS_PER_UNIT
                    && stats.rows_unchanged == source_units * ROWS_PER_UNIT,
                "s_win: the swept whole refresh did not leave exactly the vanished partitions \
             deleted and the rest untouched: {stats:?}"
            );
            // The engine's own account of the run, checked against the completion line it printed (the
            // pair `view=s_win chunks=` is this view's run: the same shape as the GROUP BY case).
            let needle = "view=s_win chunks=".to_string();
            let line = match eng.wait_log_line(&needle, t_catchup()).await {
                Ok(l) => l,
                Err(e) => {
                    let s = eng.stats_of(&db, "s_win")?;
                    let (sweeps, chunks, max_rows, refreshes) = (
                        s.whole_view_sweeps,
                        s.sweep_chunks,
                        s.sweep_max_chunk_rows,
                        s.whole_view_refreshes,
                    );
                    bail!(
                        "s_win: no whole-view sweep completion line matching `{needle}` within \
                     t_catchup; `/stats` says whole_view_sweeps={sweeps} sweep_chunks={chunks} \
                     sweep_max_chunk_rows={max_rows} whole_view_refreshes={refreshes}; expected \
                     chunks={chunks_at_batch} max_chunk_rows={CHUNK_ROWS}; wait error {e:#}"
                    );
                }
            };
            ctx.log(line.clone());
            let s = eng.stats_of(&db, "s_win")?;
            let (logged_chunks, logged_rows) = (
                log_field(&line, "chunks"),
                log_field(&line, "max_chunk_rows"),
            );
            ensure!(
            s.whole_view_sweeps == 1
                && s.sweep_chunks == chunks_at_batch
                && s.sweep_max_chunk_rows == CHUNK_ROWS
                && s.whole_view_refreshes == 0
                && logged_chunks == Some(chunks_at_batch)
                && logged_rows == Some(CHUNK_ROWS),
            "s_win: the swept window refresh did not account for itself as it reported itself — \
             whole_view_sweeps: expected 1, got {} | sweep_chunks: expected {chunks_at_batch}, \
             /stats says {}, the line says {logged_chunks:?} | sweep_max_chunk_rows: expected \
             {CHUNK_ROWS} ({CHUNK} units of {ROWS_PER_UNIT} rows), /stats says {}, the line says \
             {logged_rows:?} | whole_view_refreshes: expected 0, got {} | one completed sweep is \
             one refresh, and the whole view was never read in one statement | why that count: \
             pass S over the source's {source_units} units and pass T over the target's \
             {all_units}, at a {CHUNK}-unit batch | the window is the point: a chunk that cut a \
             partition would number its rows wrongly and fail `verify` above \
             | completion line: {line} | full snapshot: {s:?}",
            s.whole_view_sweeps,
            s.sweep_chunks,
            s.sweep_max_chunk_rows,
            s.whole_view_refreshes,
        );
            let peak = peak_writes(&eng);
            ctx.log(format!(
                "sweep-fed whole refresh of a grouped window view: {s:?} peak writes {peak} {}",
                fmt_snapshot(&d)
            ));
            ensure!(
                peak <= 2,
                "writes in flight {peak} passed the pool bound of 2"
            );
            eng.check_alive()?;
            eng.stop().await
        },
    );
}

/// The other half of the pair lv-super-deputy asked for on the `PoolPermits` ruling
/// (msg_5a6329480583): the whole read this site still takes, on the same view shape as
/// [`sup_grouped_window_whole_view_refresh_runs_from_the_unit_cursors`], with the reason it was
/// taken read out of the process's own counter rather than asserted by the test. The pools are
/// pinned to ONE source permit (`LAZYVIEW_MAX_SOURCE_CONCURRENCY=1`), which is exactly the
/// condition `Supervisor::sweep_permits` asks about: a sweep holds one permit of the read pool for
/// the whole of pass S (`s_conn` and `s_permit` in `run_sweep`, because the MySQL unit cursor *is*
/// that connection's open result set) while every chunk op of the same run acquires another one,
/// so a pool of one cannot host a sweep at all — the guard is structural, not a preference.
///
/// What the case therefore pins, in the order the run does it:
/// * the sweep is refused at this site (`whole_view_sweeps` and `sweep_chunks` stay 0) and the whole
///   read answers the debt instead (`whole_view_reads` at least 1, and `whole_view_refreshes` — the
///   rebuild storm alarm — stays 0, because an in-place read is a refresh and not a rebuild) — with
///   the fallback present the read IS taken, which is the fail-before half of the ruling;
/// * the reason is the starved pool and not a plan class: the process's
///   `lazyview_budget_decisions_total{kind="whole_pool_permits"}` row moves for this view (the
///   number `admit_whole_read` records under the `WholeReason` that made the read whole,
///   `src/engine/sweep.rs`), so the fail-before says which conjunct it saw;
/// * the view is still EXACTLY its oracle: the read is expensive at a pool of one, never wrong.
///
/// Its twin, at the default pools, is the fail-after half: same view, same chunk, swept in 114
/// chunks with no whole read at all. Together they are the pair — one view, two pool sizes, and the
/// sweep or the read following from the number the operator set.
#[test]
fn sup_a_grouped_window_whole_view_read_is_taken_when_the_pools_hold_one_permit() {
    scenario(
        "sup_a_grouped_window_whole_view_read_is_taken_when_the_pools_hold_one_permit",
        |ctx| async move {
            let db = ctx.new_db("sup_win_pool").await?;
            let units: i64 = 60;
            let mut ddl: Vec<String> = vec![
                "CREATE TABLE items (gid INT UNSIGNED PRIMARY KEY, label VARCHAR(20) NOT NULL)"
                    .into(),
                "CREATE TABLE entities (eid INT UNSIGNED PRIMARY KEY, label VARCHAR(20) NOT NULL)"
                    .into(),
                "CREATE TABLE links (gid INT UNSIGNED NOT NULL, eid INT UNSIGNED NOT NULL, \
                 pos INT NOT NULL, PRIMARY KEY (gid, eid, pos), \
                 FOREIGN KEY (eid) REFERENCES entities (eid) ON DELETE CASCADE ON UPDATE CASCADE, \
                 FOREIGN KEY (gid) REFERENCES items (gid))"
                    .into(),
            ];
            let items: Vec<String> = (1..=units).map(|g| format!("({g}, 'i{g}')")).collect();
            ddl.push(format!("INSERT INTO items VALUES {}", items.join(", ")));
            ddl.push("INSERT INTO entities VALUES (5, 'e5'), (6, 'e6')".into());
            let mut links: Vec<String> = Vec::new();
            for g in 1..=units {
                let eid = if g % 10 == 3 { 6 } else { 5 };
                links.push(format!("({g}, {eid}, {})", g * 10));
                links.push(format!("({g}, {eid}, {})", g * 10 + 1));
            }
            ddl.push(format!(
                "INSERT INTO links (gid, eid, pos) VALUES {}",
                links.join(", ")
            ));
            let mut c = db.conn().await?;
            exec_all(&mut c, &ddl).await?;
            drop(c);
            let specs = vec![ViewSpec::new(
                "s_win_pool",
                Kind::Incremental,
                "SELECT l.gid, l.eid, l.pos, ROW_NUMBER() OVER w AS rn, SUM(l.pos) OVER w AS s \
                 FROM links l WINDOW w AS (PARTITION BY l.gid ORDER BY l.pos)",
            )];
            let (mut eng, _) =
                start_with_views(&ctx, &db, &specs, &[("LAZYVIEW_SUPERVISOR", "fixed")]).await?;
            verify(&ctx, &mut eng, &db, &specs, "initial").await?;
            let mut sc = db.conn().await?;
            eng.stop().await?;
            // The same debt as the twin: a replayed parent delete makes the view whole-dirty.
            exec(&mut sc, "DELETE FROM entities WHERE eid = 6").await?;
            // The reason counter, before the run that must move it: the process is the shared one,
            // so the case compares the row's own delta and not its absolute value.
            let pool = lazyview::metrics::held_gauge("whole_pool_permits");
            let asked0 = pool.decisions();
            let mut eng = ctx.start_engine(
                &db,
                &[
                    ("LAZYVIEW_SUPERVISOR", "fixed"),
                    ("LAZYVIEW_QUERY_CHUNK", "2"),
                    // The one conjunct: one source permit cannot hold pass S's cursor beside the
                    // chunk ops' own reads. Targets keep two, so the starved pool is the source's.
                    ("LAZYVIEW_MAX_SOURCE_CONCURRENCY", "1"),
                    ("LAZYVIEW_MAX_TARGET_CONCURRENCY", "2"),
                ],
            )?;
            wait_ready(
                &mut sc,
                &mut eng,
                &common::workload::names(&specs),
                t_ready(),
            )
            .await?;
            eng.wait_caught_up(&mut sc, t_catchup()).await?;
            // Expensive at a pool of one, and still exactly right.
            verify(
                &ctx,
                &mut eng,
                &db,
                &specs,
                "after the starved-pool whole read",
            )
            .await?;
            let s = eng.stats_of(&db, "s_win_pool")?;
            // The read answered the whole-view ask in place (`whole_view_reads`, `src/stats.rs`),
            // the sweep never claimed the view (`whole_view_sweeps`, `sweep_chunks`, and no chunk
            // ever held rows), and it was a REFRESH and not a rebuild: `whole_view_refreshes` counts
            // rebuilds that replaced a live version, and its non-zero value on an incremental view is
            // `stats-check.sh`'s storm alarm — which is why the read of a whole view is priced in
            // `whole_view_reads` and never here.
            ensure!(
                s.whole_view_sweeps == 0
                    && s.sweep_chunks == 0
                    && s.sweep_max_chunk_rows == 0
                    && s.whole_view_reads >= 1
                    && s.whole_view_refreshes == 0,
                "s_win_pool at one source permit: the whole refresh was not served by the whole \
                 read (whole_view_sweeps={}, sweep_chunks={}, sweep_max_chunk_rows={}, \
                 whole_view_reads={}, whole_view_refreshes={}) — a sweep holds a read permit for all \
                 of pass S while its chunk ops ask another, so a pool of one must be refused the \
                 sweep and answered by the in-place whole read, and that read is a refresh, not a \
                 rebuild: {s:?}",
                s.whole_view_sweeps,
                s.sweep_chunks,
                s.sweep_max_chunk_rows,
                s.whole_view_reads,
                s.whole_view_refreshes,
            );
            let asked = pool.decisions();
            ensure!(
                asked > asked0,
                "s_win_pool at one source permit: the whole read was taken without saying why — \
                 lazyview_budget_decisions_total{{kind=\"whole_pool_permits\"}} did not move ({} \
                 before the run, {} after) while whole_view_reads={}: the read the guard leaves \
                 must be counted under the WholeReason that made it whole, or the fail-before of \
                 this case says nothing about which conjunct it saw | {s:?}",
                asked0,
                asked,
                s.whole_view_reads,
            );
            ctx.log(format!(
                "starved-pool whole read of a grouped window view: {s:?} asks under \
                 whole_pool_permits {asked0} -> {asked}"
            ));
            eng.check_alive()?;
            eng.stop().await
        },
    );
}

/// The body of the two global-window cases: one view whose windows share no PARTITION BY, one
/// refresh route (`supervisor` is `"fixed"` or `"off"`), one row count the whole read must carry.
///
/// The shape is deliberate: two named windows over two different columns
/// (`w1 PARTITION BY l.gid`, `w2 PARTITION BY l.eid`), so the analyzer's own mode rule
/// (`analyze/build.rs`: `windowed && (partition.is_empty() || has_agg || …)`) finds no PARTITION BY
/// the windows share and plans `Mode::Global` — the build says so out loud
/// (`building view=… (single-row aggregate)`), and a Global plan has no unit, so neither cursor has
/// anything to page and the refresh is one `mv::read_source` over every row the view holds. That is
/// the one whole read left whose peak is the size of the view rather than the size of a chunk, and
/// the same branch holds a global aggregate's ONE row and a top-N's `LIMIT`: the row count, not the
/// mode, is the fact worth printing, which is what
/// [`crate::engine::sweep::note_whole_read_size`] does with it.
///
/// The order of the work is what makes the assertion mean something. The view is built by an engine
/// that is then stopped (a build is not a whole read: it logs `building view=…`, never
/// `whole-view refresh`, and does not touch the once-per-`schema`-and-`view` set the line is gated
/// by). The change is written while NO engine runs. So the first whole read of this `(schema, view)`
/// in this process is the one this case asserts on — the engine's catch-up of that change, carrying
/// `rows` of 83 (the 80 seeded rows and the 3 the change adds) against the `chunk` of 2 the sweep
/// would have used. Everything the case then says is about that one read:
/// * the line, with the numbers the read really held (`log_field` ties the line to `/stats`, so the
///   test compares the engine's report with its own counters and never with a second estimate);
/// * `whole_view_reads` 1, `whole_view_sweeps` / `sweep_chunks` / `sweep_max_chunk_rows` 0 — the
///   sweep never claimed a plan with no unit, which is the honest limit of the chunking and why the
///   chunked global read is a filed follow-up rather than a claim of this patch;
/// * `whole_view_refreshes` 0: the read is a refresh, not a rebuild, and its non-zero value on an
///   incremental view is `stats-check.sh`'s storm alarm;
/// * and the view EXACTLY its oracle: a whole read is allowed to be expensive, never wrong.
///
/// Why one route per case: the line is said once per `(schema, view)` per process, and an engine
/// serves every view of its schema. Two routes in one case would mean two engines over one schema,
/// and the first of them would answer the whole read of BOTH views — the second route's view would
/// have had its line already spent, and the case would fail on the harness's de-duplication rather
/// than on the engine.
async fn global_window_route(
    ctx: &Arc<Ctx>,
    db_tag: &str,
    view: &str,
    supervisor: &str,
) -> Result<()> {
    let db = ctx.new_db(db_tag).await?;
    let groups: i64 = 40;
    let mut ddl: Vec<String> = vec![
        "CREATE TABLE items (gid INT UNSIGNED PRIMARY KEY, label VARCHAR(20) NOT NULL)".into(),
        "CREATE TABLE entities (eid INT UNSIGNED PRIMARY KEY, label VARCHAR(20) NOT NULL)".into(),
        "CREATE TABLE links (gid INT UNSIGNED NOT NULL, eid INT UNSIGNED NOT NULL, \
         pos INT NOT NULL, PRIMARY KEY (gid, eid, pos), \
         FOREIGN KEY (eid) REFERENCES entities (eid) ON DELETE CASCADE ON UPDATE CASCADE, \
         FOREIGN KEY (gid) REFERENCES items (gid))"
            .into(),
    ];
    let items: Vec<String> = (1..=groups).map(|g| format!("({g}, 'i{g}')")).collect();
    ddl.push(format!("INSERT INTO items VALUES {}", items.join(", ")));
    ddl.push("INSERT INTO entities VALUES (5, 'e5')".into());
    let mut links: Vec<String> = Vec::new();
    for g in 1..=groups {
        for k in 0..2 {
            links.push(format!("({g}, 5, {})", g * 10 + k));
        }
    }
    ddl.push(format!(
        "INSERT INTO links (gid, eid, pos) VALUES {}",
        links.join(", ")
    ));
    let mut c = db.conn().await?;
    exec_all(&mut c, &ddl).await?;
    // TWO windows whose PARTITION BYs share nothing, so the analyzer keeps no unit for the plan.
    const SQL: &str = "SELECT l.gid, l.eid, l.pos, ROW_NUMBER() OVER w1 AS rn, \
                       SUM(l.pos) OVER w2 AS s FROM links l \
                       WINDOW w1 AS (PARTITION BY l.gid ORDER BY l.pos), \
                       w2 AS (PARTITION BY l.eid ORDER BY l.pos)";
    let specs = vec![ViewSpec::new(view, Kind::Incremental, SQL)];
    // The build, by an engine that is then stopped: it reads the view whole, but as a BUILD, which
    // is not the whole read this case is about and leaves the line's gate untouched.
    let (mut eng, _) =
        start_with_views(ctx, &db, &specs, &[("LAZYVIEW_SUPERVISOR", supervisor)]).await?;
    verify(ctx, &mut eng, &db, &specs, "initial").await?;
    eng.stop().await?;
    // The change, with no engine running: the asserting engine's first whole read of this view is
    // its catch-up of these rows, so `rows` below is the row count it must carry and not a race.
    exec(&mut c, "INSERT INTO items VALUES (41, 'i41')").await?;
    exec(
        &mut c,
        "INSERT INTO links (gid, eid, pos) VALUES (41, 5, 1000), (41, 5, 1001), (41, 5, 1002)",
    )
    .await?;
    let rows_now = (groups * 2 + 3) as u64;
    const CHUNK: u64 = 2; // LAZYVIEW_QUERY_CHUNK, the override below
    let mut eng = ctx.start_engine(
        &db,
        &[
            ("LAZYVIEW_SUPERVISOR", supervisor),
            ("LAZYVIEW_QUERY_CHUNK", "2"),
        ],
    )?;
    let needle = format!("view={view} rows={rows_now} chunk={CHUNK}");
    // The absence of the line is reported with what it was supposed to say (lv-super-deputy's
    // requirement of a red that names the side that disagreed, #596).
    let line = match eng.wait_log_line(&needle, t_catchup()).await {
        Ok(l) => l,
        Err(e) => bail!(
            "{view} on the {supervisor} route: the whole read of a window with no shared PARTITION \
             BY said nothing about its size (expected a line matching '{needle}' — one statement \
             over every row of the view, which is the one peak the sweep does not bound; `rows` is \
             the view's rows and `chunk` the batch the sweep would have used); last /stats {}; \
             wait error {e:#}",
            eng.stats_of(&db, view)
                .map_or_else(|e| format!("{e:#}"), |s| format!("{s:?}")),
        ),
    };
    ctx.log(line.clone());
    let (rows, chunk) = (log_field(&line, "rows"), log_field(&line, "chunk"));
    ensure!(
        rows == Some(rows_now) && chunk == Some(CHUNK) && rows > chunk,
        "{view} on the {supervisor} route: the loud line did not price the read it describes — \
         rows: expected {rows_now} (every links row of the view), got {rows:?} | chunk: expected \
         {CHUNK} (LAZYVIEW_QUERY_CHUNK, the batch the sweep would have used), got {chunk:?} | the \
         point of the line is that one read carried the view while the batch stayed a chunk | \
         line: {line}",
    );
    eng.wait_caught_up(&mut c, t_catchup()).await?;
    verify(ctx, &mut eng, &db, &specs, "after the whole read").await?;
    let s = eng.stats_of(&db, view)?;
    ensure!(
        s.whole_view_sweeps == 0
            && s.sweep_chunks == 0
            && s.sweep_max_chunk_rows == 0
            && s.whole_view_reads >= 1
            && s.whole_view_refreshes == 0,
        "{view} on the {supervisor} route: the global window view was not served by the in-place \
         whole read alone (whole_view_sweeps={}, sweep_chunks={}, sweep_max_chunk_rows={}, \
         whole_view_reads={}, whole_view_refreshes={}) — a plan with no unit has no cursor to \
         walk, so the sweep must never claim it and the whole read must be what served it, as a \
         refresh and not a rebuild: {s:?}",
        s.whole_view_sweeps,
        s.sweep_chunks,
        s.sweep_max_chunk_rows,
        s.whole_view_reads,
        s.whole_view_refreshes,
    );
    ctx.log(format!("{view} on the {supervisor} route: {s:?}"));
    eng.check_alive()?;
    eng.stop().await
}

/// The inline-OVER route with and without HAVING. With HAVING, both windows share `gid`, so the
/// analyzer makes that the unit; the derived units cursor keeps the HAVING read bounded. Without
/// HAVING, the windows have disjoint partitions, so the whole read is the intended route on every
/// revision (a pre-existing Global-plan route).
async fn inline_window_route(ctx: &Arc<Ctx>, db_tag: &str, view: &str, having: bool) -> Result<()> {
    let db = ctx.new_db(db_tag).await?;
    let groups: i64 = 12;
    let mut ddl = vec![
        "CREATE TABLE items (gid INT UNSIGNED PRIMARY KEY, label VARCHAR(20) NOT NULL)".into(),
        "CREATE TABLE entities (eid INT UNSIGNED PRIMARY KEY, label VARCHAR(20) NOT NULL)".into(),
        "CREATE TABLE links (gid INT UNSIGNED NOT NULL, eid INT UNSIGNED NOT NULL, pos INT NOT NULL, PRIMARY KEY (gid, eid, pos), FOREIGN KEY (eid) REFERENCES entities (eid) ON DELETE CASCADE ON UPDATE CASCADE, FOREIGN KEY (gid) REFERENCES items (gid))".into(),
    ];
    let items: Vec<String> = (1..=groups).map(|g| format!("({g}, 'i{g}')")).collect();
    ddl.push(format!("INSERT INTO items VALUES {}", items.join(", ")));
    ddl.push("INSERT INTO entities VALUES (5, 'e5'), (6, 'e6')".into());
    let mut links = Vec::new();
    for g in 1..=groups {
        let eid = if g % 4 == 0 { 6 } else { 5 };
        links.push(format!("({g}, {eid}, {})", g * 10));
        links.push(format!("({g}, {eid}, {})", g * 10 + 1));
    }
    ddl.push(format!(
        "INSERT INTO links (gid, eid, pos) VALUES {}",
        links.join(", ")
    ));
    let mut c = db.conn().await?;
    exec_all(&mut c, &ddl).await?;
    drop(c);
    let sql = if having {
        "SELECT l.gid, l.eid, l.pos, \
         ROW_NUMBER() OVER (PARTITION BY l.gid ORDER BY l.pos) AS rn, \
         ROW_NUMBER() OVER (PARTITION BY l.gid, l.eid ORDER BY l.pos) AS rn_by_entity \
         FROM links l HAVING l.pos > 10"
    } else {
        "SELECT l.gid, l.eid, l.pos, \
         ROW_NUMBER() OVER (PARTITION BY l.gid ORDER BY l.pos) AS rn, \
         ROW_NUMBER() OVER (PARTITION BY l.eid ORDER BY l.pos) AS rn_by_entity \
         FROM links l"
    };
    let specs = vec![ViewSpec::new(view, Kind::Incremental, sql)];
    let (mut eng, _) =
        start_with_views(ctx, &db, &specs, &[("LAZYVIEW_SUPERVISOR", "fixed")]).await?;
    verify(ctx, &mut eng, &db, &specs, "initial").await?;
    let mut sc = db.conn().await?;
    eng.stop().await?;
    exec(&mut sc, "DELETE FROM entities WHERE eid = 6").await?;
    let mut eng = ctx.start_engine(
        &db,
        &[
            ("LAZYVIEW_SUPERVISOR", "fixed"),
            ("LAZYVIEW_QUERY_CHUNK", "2"),
            ("LAZYVIEW_MAX_TARGET_CONCURRENCY", "2"),
        ],
    )?;
    wait_ready(
        &mut sc,
        &mut eng,
        &common::workload::names(&specs),
        t_ready(),
    )
    .await?;
    eng.wait_caught_up(&mut sc, t_catchup()).await?;
    verify(
        ctx,
        &mut eng,
        &db,
        &specs,
        "after the inline-window refresh",
    )
    .await?;
    let s = eng.stats_of(&db, view)?;
    if having {
        ensure!(
            s.whole_view_sweeps >= 1
                && s.sweep_chunks >= 1
                && s.sweep_max_chunk_rows >= 1
                && s.sweep_max_chunk_rows <= 4
                && s.whole_view_reads == 1
                && s.whole_view_refreshes == 0,
            "the inline HAVING window must use bounded chunks with an exact oracle: {s:?}"
        );
    } else {
        ensure!(
            s.whole_view_sweeps == 0
                && s.sweep_chunks == 0
                && s.sweep_max_chunk_rows == 0
                && s.whole_view_reads >= 1
                && s.whole_view_refreshes == 0,
            "the disjoint inline-window shape must use the pre-existing whole read with an exact oracle: {s:?}"
        );
    }
    eng.check_alive()?;
    eng.stop().await
}

#[test]
fn sup_inline_window_with_having_uses_bounded_chunks_and_preserves_the_oracle() {
    scenario(
        "sup_inline_window_with_having_uses_bounded_chunks_and_preserves_the_oracle",
        |ctx| async move {
            inline_window_route(&ctx, "sup_inline_win_having", "s_inline_win_having", true).await
        },
    );
}

#[test]
fn sup_inline_window_without_having_with_disjoint_partitions_preserves_the_oracle() {
    scenario(
        "sup_inline_window_without_having_with_disjoint_partitions_preserves_the_oracle",
        |ctx| async move {
            inline_window_route(
                &ctx,
                "sup_inline_win_disjoint",
                "s_inline_win_disjoint",
                false,
            )
            .await
        },
    );
}

/// The whole read the sweep does not take, on the **supervised** route: see
/// [`global_window_route`] for the shape and for why one route is one case.
#[test]
fn sup_a_global_window_view_says_the_size_of_the_read_the_sweep_cannot_take() {
    scenario(
        "sup_a_global_window_view_says_the_size_of_the_read_the_sweep_cannot_take",
        |ctx| async move { global_window_route(&ctx, "sup_global_win", "g_win_sup", "fixed").await },
    );
}

/// The same read, on the **sequential** route (`LAZYVIEW_SUPERVISOR=off`): the two routes read whole
/// in two different places (the supervised run's single read, priced from the run's biggest op, and
/// the engine's own `Mode::Global` branch, priced from the rows it read), so each needs its own
/// proof that the line is said and the view still converges exact.
#[test]
fn sup_a_global_window_view_says_the_same_line_on_the_sequential_route() {
    scenario(
        "sup_a_global_window_view_says_the_same_line_on_the_sequential_route",
        |ctx| async move { global_window_route(&ctx, "sup_global_win_seq", "g_win_seq", "off").await },
    );
}
