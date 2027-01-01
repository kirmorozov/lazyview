use super::*;

// ---------------------------------------------------------------------------------------------
// Engine handle
// ---------------------------------------------------------------------------------------------

/// The interval every bounded wait in this harness polls at, named because #346's reproduction has
/// to reason about it: a scenario that heals a fault *after* a wait's bound has passed must be past
/// the bound **by at least one poll**, or the wait under demonstration still had a look at the state
/// left and the "red" it is supposed to prove would be a race instead of a fact
/// (`chaos_src_streaming_survives_a_slow_reattach`).
pub const HARNESS_POLL: Duration = Duration::from_millis(50);

/// An engine running `lazyview::engine::run` on its own runtime + thread.
///
/// Dropping the handle kills the engine (like `kill -9`: its futures are dropped, its runtime shut
/// down, open DB transactions are rolled back by the server).
pub struct Engine {
    pub label: String,
    pub metrics: Arc<Metrics>,
    pub cfg: Config,
    pub log_path: PathBuf,
    /// What the engine's health endpoint logged as its own address, read back by
    /// [`Engine::wait_health_addr`] (issue #431: the harness never knows the port in advance).
    served_health: Option<String>,
    shutdown: watch::Sender<bool>,
    kill: Option<oneshot::Sender<()>>,
    done: oneshot::Receiver<std::result::Result<(), String>>,
    exit: Option<std::result::Result<(), String>>,
}

impl Engine {
    pub(crate) fn spawn(cfg: Config, label: String, log_path: PathBuf) -> Result<Engine> {
        let metrics = Arc::new(Metrics::default());
        let (sd_tx, sd_rx) = watch::channel(false);
        let (kill_tx, kill_rx) = oneshot::channel::<()>();
        let (done_tx, done_rx) = oneshot::channel();
        let file = Arc::new(
            std::fs::File::create(&log_path)
                .with_context(|| format!("create {}", log_path.display()))?,
        );
        let filter = std::env::var("LAZYVIEW_TEST_LOG")
            .or_else(|_| std::env::var("RUST_LOG"))
            .unwrap_or_else(|_| "lazyview=debug,warn".into());
        // The harness reads the endpoint's bind line back to learn the port the engine bound
        // (`Engine::wait_health_addr`, issue #431), so that one line does not depend on what the CI
        // leg set the filter to: `lazyview::health` is heard at `info` whatever the rest is.
        let env_filter = tracing_subscriber::EnvFilter::new(filter).add_directive(
            "lazyview::health=info"
                .parse()
                .expect("valid log directive"),
        );
        let subscriber = tracing_subscriber::fmt()
            .with_writer(file)
            .with_ansi(false)
            .with_env_filter(env_filter)
            .finish();
        let dispatch = tracing::Dispatch::new(subscriber);
        let m = metrics.clone();
        let run_cfg = cfg.clone();
        let thread_label = label.clone();
        std::thread::Builder::new()
            .name(format!("lv-engine-{label}"))
            .spawn(move || {
                let _guard = tracing::dispatcher::set_default(&dispatch);
                let d2 = dispatch.clone();
                let rt = tokio::runtime::Builder::new_multi_thread()
                    .worker_threads(2)
                    .enable_all()
                    .thread_name(format!("lv-{thread_label}"))
                    .on_thread_start(move || {
                        // Thread-local subscriber for the whole life of the worker thread.
                        std::mem::forget(tracing::dispatcher::set_default(&d2));
                    })
                    .build()
                    .expect("engine runtime");
                let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    rt.block_on(async move {
                        tokio::select! {
                            r = lazyview::engine::run(run_cfg, m, sd_rx) => Some(r),
                            _ = kill_rx => None,
                        }
                    })
                }));
                rt.shutdown_timeout(Duration::from_secs(2));
                let out = match res {
                    Ok(Some(Ok(()))) => Ok(()),
                    Ok(Some(Err(e))) => Err(format!("engine returned error: {e:#}")),
                    Ok(None) => Err("engine killed".to_string()),
                    Err(p) => Err(format!("engine panicked: {}", panic_msg(p))),
                };
                let _ = done_tx.send(out);
            })
            .context("spawn engine thread")?;
        Ok(Engine {
            label,
            metrics,
            cfg,
            log_path,
            served_health: None,
            shutdown: sd_tx,
            kill: Some(kill_tx),
            done: done_rx,
            exit: None,
        })
    }

    /// `Some(result)` once the engine has exited.
    pub fn exited(&mut self) -> Option<&std::result::Result<(), String>> {
        if self.exit.is_none() {
            match self.done.try_recv() {
                Ok(r) => self.exit = Some(r),
                Err(oneshot::error::TryRecvError::Empty) => {}
                Err(oneshot::error::TryRecvError::Closed) => {
                    self.exit = Some(Err("engine thread vanished".into()))
                }
            }
        }
        self.exit.as_ref()
    }

    /// Errors if the engine has exited (for any reason).
    pub fn check_alive(&mut self) -> Result<()> {
        let label = self.label.clone();
        let log = self.log_path.display().to_string();
        match self.exited() {
            None => Ok(()),
            Some(Ok(())) => bail!("engine {label} exited unexpectedly (Ok) — log {log}"),
            Some(Err(e)) => bail!("engine {label} died: {e} — log {log}"),
        }
    }

    /// Lets go a catch-up parked by `LAZYVIEW_TEST_CATCHUP_PARK` (`Config::catchup_park`). The gate
    /// is the harness's, not the engine's: a test that measures what a run costs drives the reads it
    /// wants the run to EXCLUDE while the run stands parked, asserts that they happened, and only
    /// then releases. The overlap is arranged that way rather than raced, and no leg of the proof
    /// waits on a clock.
    pub fn release_catchup_park(&self) -> Result<()> {
        match self.cfg.catchup_park.as_ref() {
            Some(gate) => {
                gate.add_permits(1);
                Ok(())
            }
            None => bail!(
                "release_catchup_park: LAZYVIEW_TEST_CATCHUP_PARK was not set for this engine, so \
                 nothing is parked to release"
            ),
        }
    }

    /// Lets go the one-shot fence gate of `LAZYVIEW_TEST_FENCE_PARK` after the test has healed
    /// the source. The gate is the harness's, not a delay in the engine.
    pub fn release_fence_park(&self) -> Result<()> {
        match self.cfg.fence_park.as_ref() {
            Some(gate) => {
                gate.add_permits(1);
                Ok(())
            }
            None => bail!(
                "release_fence_park: LAZYVIEW_TEST_FENCE_PARK was not set for this engine, so \
                 nothing is parked to release"
            ),
        }
    }

    pub fn snapshot(&self) -> Snapshot {
        self.metrics.snapshot()
    }

    /// Consecutive position refusals of one registered read endpoint, for #591's gauge assertion.
    /// `None` means this engine has no read endpoint with that `host:port` label.
    pub fn read_refused(&self, endpoint: &str) -> Option<u64> {
        self.metrics
            .read_endpoints()
            .into_iter()
            .find(|(registered, _)| registered == endpoint)
            .map(|(_, count)| count)
    }

    /// The position every view reflects, full-mode views included (`Metrics::views_applied`): what
    /// a test means by "caught up". The engine's own floor, which the resume point follows and a
    /// full-mode view's deferred changes do not hold, is `metrics.applied()`.
    pub fn applied(&self) -> Option<Position> {
        self.metrics.views_applied()
    }

    async fn wait_exit(&mut self, timeout: Duration) -> Result<std::result::Result<(), String>> {
        let deadline = Instant::now() + timeout;
        loop {
            if let Some(r) = self.exited() {
                return Ok(r.clone());
            }
            if Instant::now() > deadline {
                bail!(
                    "engine {} did not exit within {timeout:?} — log {}",
                    self.label,
                    self.log_path.display()
                );
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// Graceful shutdown; errors if the engine failed or does not stop within 60 s.
    pub async fn stop(mut self) -> Result<()> {
        let _ = self.shutdown.send(true);
        match self.wait_exit(Duration::from_secs(60)).await? {
            Ok(()) => Ok(()),
            Err(e) => bail!(
                "engine {} stopped with error: {e} — log {}",
                self.label,
                self.log_path.display()
            ),
        }
    }

    /// Waits for the engine to exit on its own (`once` / `LAZYVIEW_SYNC=false`); returns its result.
    pub async fn wait_finished(
        mut self,
        timeout: Duration,
    ) -> Result<std::result::Result<(), String>> {
        self.wait_exit(timeout).await
    }

    /// Simulates a crash: drops the engine's futures and runtime at an arbitrary await point.
    pub async fn crash(mut self) -> Result<()> {
        if let Some(k) = self.kill.take() {
            let _ = k.send(());
        }
        match self.wait_exit(Duration::from_secs(30)).await? {
            Err(e) if e == "engine killed" => Ok(()),
            Err(e) => bail!(
                "engine {} had already failed before the crash: {e} — log {}",
                self.label,
                self.log_path.display()
            ),
            Ok(()) => bail!(
                "engine {} had already exited (Ok) before the crash — log {}",
                self.label,
                self.log_path.display()
            ),
        }
    }

    /// Waits until a line of this engine's log contains `needle`, checking every turn that the
    /// engine is still alive, and returns that line. The log is read forward from its first byte
    /// ([`engineproc::first_line_with`]), each turn going on where the last one stopped: the lines
    /// waited for here are written once per run, and a tail of the log loses them as soon as the
    /// engine has logged past them (issue #438).
    ///
    /// This belongs to the engine rather than to a leg: `Engine` owns the log path and the exit
    /// status, and a test that polls either from its own closure would have to hold `&mut self`
    /// across the `FnMut` boundary `wait_until` polls through, which does not compile. Same rule
    /// as [`Self::wait_exit`] and [`Self::wait_applied`]: one bounded deadline, 50 ms a turn.
    pub async fn wait_log_line(&mut self, needle: &str, timeout: Duration) -> Result<String> {
        let deadline = Instant::now() + timeout;
        let mut from = 0;
        loop {
            self.check_alive()?;
            if let Some(line) = engineproc::first_line_with(&self.log_path, needle, &mut from) {
                return Ok(line);
            }
            if Instant::now() > deadline {
                bail!(
                    "engine {} did not log {needle:?} within {timeout:?} — log tail:\n{}",
                    self.label,
                    super::clip(&engineproc::tail_lines(&self.log_path, 400), 2000),
                );
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Waits up to `timeout` for the engine to exit on its own and returns how it ended — the
    /// message it died with, or `None` if it is still running when the deadline passes. Whether a
    /// death is the expected outcome is the caller's business: a leg that exists to prove the
    /// engine *refuses* to run asserts on the message, and a leg that would be broken by a death
    /// uses [`Self::check_alive`] instead.
    pub async fn wait_death(&mut self, timeout: Duration) -> Option<String> {
        let deadline = Instant::now() + timeout;
        loop {
            if let Some(r) = self.exited() {
                return Some(match r {
                    Ok(()) => "engine exited Ok".to_string(),
                    Err(e) => e.clone(),
                });
            }
            if Instant::now() > deadline {
                return None;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Waits until `applied() >= target`, with a fixed wall-clock `timeout`. The
    /// [`Self::wait_applied_progressive`] variant is what a *catch-up* uses (#248); this one is
    /// for the waits that want a hard wall — a scenario that proves the engine does *not* catch
    /// up, or that measures how long something takes.
    pub async fn wait_applied(&mut self, target: &Position, timeout: Duration) -> Result<()> {
        let deadline = Instant::now() + timeout;
        loop {
            if let Some(a) = self.applied() {
                if &a >= target {
                    return Ok(());
                }
            }
            if let Err(e) = self.check_alive() {
                // A transient probe error spends budget, it does not abort the wait; a dead
                // engine (the only non-transient error here) still fails at once.
                if !super::is_transient(&e) || Instant::now() > deadline {
                    return Err(e);
                }
            }
            if Instant::now() > deadline {
                bail!(
                    "engine {} not caught up within {timeout:?}: applied={:?} target={target} metrics={:?} — log {}",
                    self.label,
                    self.applied().map(|p| p.to_string()),
                    self.metrics.snapshot(),
                    self.log_path.display()
                );
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    }

    /// Captures the source's binlog end and waits until the engine applied it, `rounds` times
    /// (MV writes advance the binlog; chained views need one extra round per chain level).
    pub async fn wait_caught_up_rounds(
        &mut self,
        src: &mut Conn,
        timeout: Duration,
        rounds: usize,
    ) -> Result<()> {
        let deadline = Instant::now() + timeout;
        for _ in 0..rounds.max(1) {
            let target = server_position(src).await?;
            let left = deadline
                .saturating_duration_since(Instant::now())
                .max(Duration::from_millis(1));
            self.wait_applied(&target, left).await?;
        }
        Ok(())
    }

    /// `wait_caught_up_rounds` with 3 rounds (enough for one level of chained views + margin).
    pub async fn wait_caught_up(&mut self, src: &mut Conn, timeout: Duration) -> Result<()> {
        self.wait_caught_up_rounds(src, timeout, 3).await
    }

    /// The catch-up wait of issue #248: the same target test as [`Self::wait_applied`], bounded
    /// by the engine's own numbers instead of a fixed wall clock.
    ///
    /// `floor` (the caller's [`t_catchup`]) is exactly what a healthy engine is held to today —
    /// nothing is raised for an engine that catches up inside it. Past the floor the wait goes on
    /// while `applied()` advances, and it still fails the moment a living engine stands still
    /// longer than [`engine_bounds::stall`] accounts for. A catch-up that is genuinely stuck
    /// therefore fails, and its message names the bound it died on instead of guessing 180 s.
    pub async fn wait_applied_progressive(
        &mut self,
        target: &Position,
        floor: Duration,
    ) -> Result<()> {
        // The op bound of the engine this handle runs: an operator who raises
        // `LAZYVIEW_TARGET_TIMEOUT_MS` above the default gets the longer allowance that engine
        // can actually need; one who lowers it is still bounded by the harness's patience floor.
        let timeout = self.cfg.target_timeout.max(Duration::from_millis(
            lazyview::config::DEFAULT_TARGET_TIMEOUT_MS,
        ));
        let start = Instant::now();
        let mut rule = CatchUp::new(start, floor, engine_bounds::stall(timeout));
        loop {
            let applied = self.applied();
            if let Some(a) = &applied {
                if a >= target {
                    return Ok(());
                }
            }
            if let Err(e) = self.check_alive() {
                // As in `wait_applied`: a transient probe error spends budget, a dead engine fails
                // at once.
                if !super::is_transient(&e) || Instant::now() > start + floor {
                    return Err(e);
                }
            }
            if let CatchUpVerdict::Failed(why) = rule.sample(Instant::now(), applied.as_ref()) {
                bail!(
                    "engine {} not caught up: applied={:?} target={target} metrics={:?} — log {}\n{why}",
                    self.label,
                    self.applied().map(|p| p.to_string()),
                    self.metrics.snapshot(),
                    self.log_path.display(),
                );
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    }

    /// [`Self::wait_caught_up_rounds`] with the progress rule of
    /// [`Self::wait_applied_progressive`] (#248): every round keeps the caller's floor, and an
    /// engine that is still advancing is never cut off at it. The fixed variant stays for the
    /// waits that *want* a hard wall (a scenario that proves the engine cannot catch up).
    pub async fn wait_caught_up_rounds_progressive(
        &mut self,
        src: &mut Conn,
        floor: Duration,
        rounds: usize,
    ) -> Result<()> {
        let deadline = Instant::now() + floor;
        for _ in 0..rounds.max(1) {
            let target = server_position(src).await?;
            let left = deadline
                .saturating_duration_since(Instant::now())
                .max(Duration::from_millis(1));
            self.wait_applied_progressive(&target, left).await?;
        }
        Ok(())
    }

    /// [`Self::wait_caught_up`] with the progress rule of [`Self::wait_applied_progressive`].
    pub async fn wait_caught_up_progressive(
        &mut self,
        src: &mut Conn,
        floor: Duration,
    ) -> Result<()> {
        self.wait_caught_up_rounds_progressive(src, floor, 3).await
    }

    /// Waits until this engine reports itself attached to the binlog stream again
    /// (`streaming == 1`, `src/metrics.rs:252`), with the rule of #248 applied to the
    /// re-attach (#346).
    ///
    /// `floor` (the caller's [`t_catchup`]) is exactly what a healthy engine is held to today.
    /// Every re-attach of the nightly long soak that ever completed happened well inside it: run
    /// 45086682083 logged `start engine` for its three `crash` restarts, and the two that came
    /// back had their event's `check` line 0.7 s and 1.3 s after their start lines — and that
    /// check runs *after* this wait, so the attach was inside those numbers. The third restart
    /// never attached at all, and the run died at `timed out after 180s waiting for the engine
    /// streaming again` — the harness asked at +3895.1 s of a 4077.5 s run and the wait expired at
    /// +4077.5 s, 182.4 s of an engine the writers were still feeding at TPS 40. The stream loop
    /// retries `Policy::CONNECT` forever (`src/engine/stream.rs:600-780`, the `'reconnect` loop):
    /// the engine puts **no** bound on how long re-attaching takes (refined review N-03/N-05), so
    /// a fixed guess fails a live engine exactly as it did for #248, and only the engine's own
    /// numbers may take the wait longer. Past the floor it goes on while the loop keeps publishing
    /// its own attempts — another ended round, another of its per-round re-attach lines, an
    /// `applied()` advance, see [`ReattachSig`] — and it fails the moment a living engine goes
    /// silent on all three for longer than [`engine_bounds::stall`] accounts for. A stream that
    /// really is wedged therefore still fails, and its message names the bound it died on.
    ///
    /// Returns how long the wait took, and prints the same number when it ran past the floor:
    /// what re-attaching costs an engine was unmeasured until #346, and an unmeasured bound is
    /// what turned this into a 68-minute nightly mystery.
    pub async fn wait_streaming_progressive(&mut self, floor: Duration) -> Result<Duration> {
        // The same op bound `wait_applied_progressive` reads from this handle's engine: an
        // operator (or a scenario, `tests/chaos.rs`'s `setup_extra`) who lowers
        // `LAZYVIEW_TARGET_TIMEOUT_MS` is still bounded by the harness's patience floor.
        let timeout = self.cfg.target_timeout.max(Duration::from_millis(
            lazyview::config::DEFAULT_TARGET_TIMEOUT_MS,
        ));
        let start = Instant::now();
        let mut rule = ReattachProgress::new(start, floor, engine_bounds::stall(timeout));
        // The engine's log, read forward once by one reader: every sample asks only for the bytes
        // the last one did not read, and counts what it has seen since it began (#438,
        // [`engineproc::first_line_with`] and [`ReattachReader`]).
        let mut rd = ReattachReader::for_engine(self);
        loop {
            // A dead engine has no re-attach to wait for: fail at once, as the other waits do.
            self.check_alive()?;
            let sig = rd.read(&self.metrics);
            if sig.streaming {
                let elapsed = start.elapsed();
                if elapsed > rule.floor() {
                    eprintln!(
                        "streaming-wait measure [{}]: attached in {elapsed:?} past the {:?} floor \
                         — {} progress tick(s), at {} stream round(s) and {} re-attach line(s) \
                         since this wait began (#346: what re-attaching costs this engine)",
                        self.label,
                        rule.floor(),
                        rule.ticks(),
                        sig.rounds,
                        sig.statements
                    );
                }
                return Ok(elapsed);
            }
            if let CatchUpVerdict::Failed(why) = rule.sample(Instant::now(), &sig) {
                bail!(
                    "engine {} never streamed again: {why} (at {} stream round(s), {} re-attach line(s) \
                      since this wait began, applied {:?}) metrics={:?} — log {}",
                    self.label,
                    sig.rounds,
                    sig.statements,
                    sig.applied.map(|p| p.to_string()),
                    self.metrics.snapshot(),
                    self.log_path.display(),
                );
            }
            tokio::time::sleep(HARNESS_POLL).await;
        }
    }

    /// The **fixed wall-clock** variant of [`Self::wait_streaming_progressive`]: a hard deadline,
    /// extended by nothing. This is precisely what `soakchaos::wait_streaming` was before #346 —
    /// the bound that killed `scripts/soak.sh long` — and it stays for the waits that *want* a
    /// hard wall: a scenario proving the engine does **not** re-attach, and the red half of the
    /// deterministic #346 reproduction (`chaos_src_streaming_survives_a_slow_reattach`), exactly
    /// as [`Self::wait_applied`] is kept beside [`Self::wait_applied_progressive`] for #248.
    ///
    /// It reads the two numbers it needs — the published metrics and the label for its message —
    /// instead of `&self`, for the one thing a `&mut self` future cannot do: that scenario holds
    /// this wall and [`Self::wait_streaming_progressive`] over the **same engine at the same
    /// instant**, so the old bound and the new one expire (or don't) against one another in a
    /// single armed window. Two borrows of the engine would be a double borrow.
    pub async fn wait_streaming_fixed(
        metrics: Arc<Metrics>,
        label: String,
        timeout: Duration,
    ) -> Result<()> {
        wait_until("the engine streaming again", timeout, || {
            let m = metrics.clone();
            async move { Ok(m.gauges.streaming.load(Ordering::Relaxed) == 1) }
        })
        .await
        .with_context(|| format!("engine {label} never streamed again within {timeout:?}"))
    }

    /// Update statistics of view `view` of `db`, as `GET /stats` reports them (src/stats.rs).
    /// Every flush hands them to the aggregator task before it advances the applied position;
    /// this waits (at most 5 s) until the task published every batch handed over so far, so
    /// after a catch-up they include everything applied. `None` until a flush listed the view.
    pub fn view_stats(&self, db: &Db, view: &str) -> Option<ViewStats> {
        self.view_stats_in(&db.name, view)
    }

    /// [`Self::view_stats`] of view `view` in schema `schema` (a source whose schema is no `Db`
    /// of this harness: the PostgreSQL-source legs).
    pub fn view_stats_in(&self, schema: &str, view: &str) -> Option<ViewStats> {
        let reg = &self.metrics.view_stats;
        let sent = reg.sent();
        let deadline = Instant::now() + Duration::from_secs(5);
        while !reg.includes(sent) && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(2));
        }
        reg.view(&format!("{schema}.{view}"))
    }

    /// [`Self::view_stats`], failing when the view is not listed.
    pub fn stats_of(&self, db: &Db, view: &str) -> Result<ViewStats> {
        self.view_stats(db, view)
            .with_context(|| format!("view `{view}` is not listed in /stats"))
    }
}

// ---------------------------------------------------------------------------------------------
// Catch-up bounds (issue #248): waits sized from the engine, never from a wall-clock guess
// ---------------------------------------------------------------------------------------------

/// The engine's own bounds on one catch-up.
///
/// `t_catchup()` — 180 s of wall clock, fixed — was the only bound on "the engine has applied
/// everything", and it failed a catch-up that was still going:
/// `exclusive_server_restarts_are_not_fatal` died 1 run in 114 on mariadb130 with `applied` on the
/// old binlog file and the target on the next one, i.e. with the engine inside a reconnect cycle.
/// The engine puts no bound on a catch-up (refined review N-03/N-05), so a fixed guess is wrong by
/// construction; the honest number is the engine's own arithmetic, which also sizes the
/// blackhole scenario's waits (`tests/chaos.rs`). Read from `src/` rather than mirrored there, so
/// it cannot drift (lv-super's ruling of 2026-11-18, #2).
///
/// Two things keep `applied()` from advancing while the engine is alive and the harness is waiting:
///
/// * one failed `Policy::CONNECT` run of the stream loop ([`engine_bounds::connect_cycle`]):
///   `Policy::CONNECT.attempts` tries of `BINLOG_CONNECT_TIMEOUT` each, the widest backoff between them,
///   plus the one cap wait a wholly failed run pays before the next run (`src/engine/stream.rs:578`,
///   `'reconnect`);
/// * one statement of the flush being caught up ([`engine_bounds::statement_op`]):
///   `Policy::STATEMENTS.attempts + 1` tries of the target timeout each, the widest backoff between them
///   (`supervisor.rs`, `retrying`).
///
/// They can come one after the other — a flush whose statement times out is followed by the
/// stream's own reconnect — so [`engine_bounds::stall`] sums them: 152.5 s + 240.5 s = 393 s on the
/// library's defaults, more than twice the 180 s the harness used to insist on, and the same for
/// every flavor. No bound here is a guess; each term names its `src/` number.
pub mod engine_bounds {
    use std::time::Duration;

    use lazyview::{
        config::DEFAULT_TARGET_TIMEOUT_MS,
        engine::BINLOG_CONNECT_TIMEOUT,
        supervisor::{self, Policy},
    };

    /// The widest `p`'s wait between two tries gets at try `n` (`supervisor.rs::backoff`, whose
    /// jitter tops out at 1.5 × `min(base · 2^(n−1), cap)`).
    fn backoff(p: Policy, n: u32) -> Duration {
        supervisor::backoff_max(n, p.base, p.cap, p.jitter)
    }

    /// One whole failed `Policy::CONNECT` run of the binlog stream loop, including the cap wait
    /// that follows a run that failed entirely.
    pub fn connect_cycle() -> Duration {
        let p = Policy::CONNECT;
        (0..p.attempts)
            .map(|_| BINLOG_CONNECT_TIMEOUT)
            .sum::<Duration>()
            + (1..p.attempts).map(|n| backoff(p, n)).sum::<Duration>()
            + p.cap
    }

    /// One statement of a refresh under `Policy::STATEMENTS`, every try at the target's own
    /// timeout: the cost of a target that answers nothing until `LAZYVIEW_TARGET_TIMEOUT_MS`.
    pub fn statement_op(target_timeout: Duration) -> Duration {
        let p = Policy::STATEMENTS;
        (0..=p.attempts).map(|_| target_timeout).sum::<Duration>()
            + (1..=p.attempts).map(|n| backoff(p, n)).sum::<Duration>()
    }

    /// The longest a **living** engine can stand still without advancing `applied()`: one timed-out
    /// statement of the flush it is catching up, then one failed reconnect cycle before the flush
    /// can be tried again. Past this, the wait fails: the engine is not slow, it is stuck.
    pub fn stall(target_timeout: Duration) -> Duration {
        connect_cycle() + statement_op(target_timeout)
    }

    /// `LAZYVIEW_TARGET_TIMEOUT_MS` as the engine ships it: what a catch-up's statements are
    /// bounded by unless an operator says otherwise.
    pub fn default_target_timeout() -> Duration {
        Duration::from_millis(DEFAULT_TARGET_TIMEOUT_MS)
    }
}

/// The rule of [`Engine::wait_applied_progressive`] as a state machine over (`now`, `applied`), so
/// its arithmetic is testable without an engine and without a server (#248).
pub struct CatchUp {
    floor: Duration,
    stall: Duration,
    start: Instant,
    last_advance: Instant,
    last_applied: Option<Position>,
    ticks: u64,
}

/// Where [`CatchUp`] stands after one sample.
#[derive(Debug)]
pub enum CatchUpVerdict {
    /// The wait may keep going: the engine is inside what its own bounds allow.
    Waiting,
    /// The wait is over and the engine did not catch up: the string says which bound died.
    Failed(String),
}

impl CatchUp {
    /// `floor` is the fixed bound a healthy engine is held to (its `t_catchup()`), `stall` the
    /// engine's own bound on one silent stretch ([`engine_bounds::stall`]). The floor is a floor
    /// only: a bound never comes out *shorter* than the wait its caller asked for.
    pub fn new(start: Instant, floor: Duration, stall: Duration) -> CatchUp {
        CatchUp {
            floor,
            stall: stall.max(floor),
            start,
            last_advance: start,
            last_applied: None,
            ticks: 0,
        }
    }

    /// One sample of the clock and of `applied()`. Strict progress resets the stall clock; the
    /// wait ends when a stretch with no progress outlasts the engine's own bound. The first
    /// position the wait sees is **not** progress: the stall clock starts when the caller started
    /// waiting, so an engine that was already frozen when the wait began is measured from then.
    pub fn sample(&mut self, now: Instant, applied: Option<&Position>) -> CatchUpVerdict {
        if let Some(a) = applied {
            let advanced = match &self.last_applied {
                None => false,
                Some(p) => a > p,
            };
            if self.last_applied.is_none() {
                self.last_applied = Some(a.clone());
            } else if advanced {
                self.last_advance = now;
                self.last_applied = Some(a.clone());
                self.ticks += 1;
            }
        }
        let stalled = now.saturating_duration_since(self.last_advance);
        if stalled <= self.stall {
            return CatchUpVerdict::Waiting;
        }
        let elapsed = now.saturating_duration_since(self.start);
        let where_ = match &self.last_applied {
            Some(p) => format!("applied {p} has not advanced"),
            None => "the engine has never reported an applied position".to_string(),
        };
        CatchUpVerdict::Failed(format!(
            "{where_} for {stalled:?}, past the {:?} a living engine can account for \
             ({} progress tick(s) so far, floor {:?}, {elapsed:?} elapsed): one failed connect \
             cycle of {:?} plus one timed-out statement of {:?}",
            self.stall,
            self.ticks,
            self.floor,
            engine_bounds::connect_cycle(),
            engine_bounds::statement_op(engine_bounds::default_target_timeout()),
        ))
    }
}

/// The rule of the `ready`/`rebuilt` waits of issue #231, as a state machine over
/// (`now`, a signature of what those waits observe), so its arithmetic is testable without an
/// engine and without a server — the shape [`CatchUp`] established for #248.
///
/// A build is **progressing** when either channel moves: a state row of a view the wait names
/// (`state`, `refreshed_at`, `definition_id`, `definition_hash`, target — the fields the swap
/// and the refresh stamp) **or** the engine's `applied()` position. The build task runs off the
/// binlog loop on its own connection (refined review A-04) while the loop keeps applying, so a
/// building view shows up on one channel or the other for as long as it is honestly working;
/// what no live engine can do is go silent on **both** for longer than
/// [`engine_bounds::stall`] accounts for — one failed `Policy::CONNECT` run (the stream
/// reconnecting) plus one timed-out statement of the flush (the source read or target write
/// the catch-up behind the build waits on). `t_ready()` stays the **floor**: an engine that
/// finishes in time is held to exactly what it is held to today, and the wait that extends
/// prints its elapsed and tick count — the review's unmeasured build length (N-04), measured.
pub struct ReadyProgress {
    what: String,
    floor: Duration,
    stall: Duration,
    start: Instant,
    last_advance: Instant,
    last_sig: Option<String>,
    ticks: u64,
}

impl ReadyProgress {
    /// `what` names the views in every failure; `floor` is the fixed bound a healthy engine is
    /// held to (its `t_ready()`); `stall` the engine's own bound on one silent stretch on both
    /// channels ([`engine_bounds::stall`]). As in [`CatchUp::new`], the bound never comes out
    /// shorter than the wait its caller asked for.
    pub fn new(
        start: Instant,
        floor: Duration,
        stall: Duration,
        what: impl Into<String>,
    ) -> ReadyProgress {
        ReadyProgress {
            what: what.into(),
            floor,
            stall: stall.max(floor),
            start,
            last_advance: start,
            last_sig: None,
            ticks: 0,
        }
    }

    /// One sample of the clock and of the observed signature (see [`CatchUp::sample`] for the
    /// same rule on `applied` alone). The **first** signature is not progress: the stall clock
    /// starts when the caller started waiting, so a view that was already silent when the wait
    /// began is measured from then.
    pub fn sample(&mut self, now: Instant, sig: &str) -> CatchUpVerdict {
        match &self.last_sig {
            None => self.last_sig = Some(sig.to_string()),
            Some(p) if p != sig => {
                self.last_advance = now;
                self.last_sig = Some(sig.to_string());
                self.ticks += 1;
            }
            Some(_) => {}
        }
        let stalled = now.saturating_duration_since(self.last_advance);
        if stalled <= self.stall {
            return CatchUpVerdict::Waiting;
        }
        let elapsed = now.saturating_duration_since(self.start);
        CatchUpVerdict::Failed(format!(
            "the {} did not move its state rows nor advance `applied` for {stalled:?}, past \
             the {:?} a living engine can account for ({} progress tick(s) so far, floor {:?}, \
             {elapsed:?} elapsed): one failed connect cycle of {:?} plus one timed-out statement \
             of {:?}",
            self.what,
            self.stall,
            self.ticks,
            self.floor,
            engine_bounds::connect_cycle(),
            engine_bounds::statement_op(engine_bounds::default_target_timeout()),
        ))
    }

    /// Progress ticks so far — reported by the ready waits when they run past their floor, so
    /// the unmeasured build length (review N-04) is measured in every flake-adjacent run.
    pub fn ticks(&self) -> u64 {
        self.ticks
    }

    /// The floor the wait was given (what a healthy engine is held to).
    pub fn floor(&self) -> Duration {
        self.floor
    }
}

/// The lines the binlog stream loop writes **once per round** while it is not attached
/// (`src/engine/stream.rs`): a `Policy::CONNECT` run that failed outright (:772), a round the
/// silence detector ended (:908), a round the server closed (:954) and a round that ended on a
/// stream error (:975). Each is one per round — never per binlog event — so counting them counts
/// what the loop actually did, and a loop wedged inside one connect writes none of them. With the
/// `stream_reconnect_*` counters this is the witness that lets the streaming wait of #346 go past
/// its floor while the engine is honestly retrying: the counter only moves at a round's end
/// (`src/engine/stream.rs:1078-1131`), and a round whose *connect* failed moves no counter at all,
/// so the words the loop prints about that failure are the only record that it tried.
pub const REATTACH_LINES: &[&str] = &[
    "binlog connect failed",
    "no binlog event or heartbeat",
    "binlog stream closed by server",
    "binlog stream error:",
];

/// Everything [`Engine::wait_streaming_progressive`] can see of one engine's stream loop at one
/// instant. Everything in it is the engine's own published number or its own log line: the wait
/// measures the loop by what the loop reports, never by how much time has passed.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ReattachSig {
    /// `streaming == 1`: the stream is attached — the property the wait is for.
    pub streaming: bool,
    /// The four `stream_reconnect_*` counters summed (`src/metrics.rs:190-193`): the rounds the
    /// loop has ended since this engine started. One per round, never per event.
    pub rounds: u64,
    /// How many [`REATTACH_LINES`] the [`ReattachReader`] that produced this signature has seen
    /// since it began — one per round, the loop's own words about why it is not attached. A count
    /// of what the loop *did*, not of what one poll happened to read: see the reader for why that
    /// distinction is the difference between evidence and a coincidence.
    pub statements: u64,
    /// `applied()` as the engine publishes it: an attached loop that is working advances it.
    pub applied: Option<Position>,
}

/// Reads [`ReattachSig`]s of one engine's stream loop, carrying the state a forward-only reader
/// needs: where the last read stopped, and what it has counted since it began. The second is why
/// this is a type and not a function over a `&mut u64`: what a wait's failure message and a
/// scenario's premise both need is "what this loop published **while I watched it**", and the
/// number of one poll answers a different question — the poll that finds nothing reports 0 about a
/// loop that has written three lines, which is precisely the misleading evidence #346 is about.
/// The log is still read forward exactly once: never from its head twice, never into memory whole
/// (#438, the discipline of [`engineproc::first_line_with`]).
#[derive(Debug, Clone)]
pub struct ReattachReader {
    log_path: std::path::PathBuf,
    from: u64,
    statements: u64,
}

impl ReattachReader {
    /// A reader over `eng`'s log, positioned at its beginning: the first [`Self::read`] counts
    /// every line the engine has written so far.
    pub fn for_engine(eng: &Engine) -> Self {
        Self::new(eng.log_path.clone())
    }

    /// [`Self::for_engine`] over a path directly — what the reader's own scripted test uses.
    pub fn new(log_path: std::path::PathBuf) -> Self {
        Self {
            log_path,
            from: 0,
            statements: 0,
        }
    }

    /// The loop's signature at this instant: the numbers it publishes itself (`streaming`, the
    /// rounds it ended, `applied()`) plus every [`REATTACH_LINES`] line written since the last
    /// read, added to the running total. A log that is not there yet simply holds no new lines,
    /// and a last line without its newline is left for the next read because its writer has not
    /// finished it (`first_line_with` does the same).
    pub fn read(&mut self, m: &Metrics) -> ReattachSig {
        ReattachSig {
            streaming: Metrics::get(&m.gauges.streaming) == 1,
            rounds: Metrics::get(&m.stream_reconnect_transient)
                + Metrics::get(&m.stream_reconnect_closed)
                + Metrics::get(&m.stream_reconnect_silence)
                + Metrics::get(&m.stream_reconnect_undecodable),
            statements: self.lines(),
            applied: m.views_applied(),
        }
    }

    /// The [`REATTACH_LINES`] seen since this reader began, after reading what the log gained since
    /// the last call: the part of [`Self::read`] that needs no in-process [`Metrics`], so an engine
    /// that runs as a process of its own is measured by the same words (`soakengine::Shipped`).
    pub fn lines(&mut self) -> u64 {
        use std::io::{BufRead, Seek, SeekFrom};
        let Ok(file) = std::fs::File::open(&self.log_path) else {
            return self.statements;
        };
        let mut r = std::io::BufReader::new(file);
        if r.seek(SeekFrom::Start(self.from)).is_err() {
            return self.statements;
        }
        let mut buf = Vec::new();
        loop {
            buf.clear();
            if !matches!(r.read_until(b'\n', &mut buf), Ok(n) if n > 0)
                || buf.last() != Some(&b'\n')
            {
                break;
            }
            self.from += buf.len() as u64;
            let line = String::from_utf8_lossy(&buf);
            if REATTACH_LINES.iter().any(|n| line.contains(n)) {
                self.statements += 1;
            }
        }
        self.statements
    }
}

/// The rule of [`Engine::wait_streaming_progressive`] as a state machine over (`now`, a
/// [`ReattachSig`]), so its arithmetic is testable without an engine and without a server — the
/// shape [`CatchUp`] established for #248 and [`ReadyProgress`] for #231.
///
/// A stream loop is **progressing** while any of its own witnesses moves: an ended round
/// (`stream_reconnect_*`), another per-round line in its log, or `applied()`. What no living
/// engine can do is stay silent on all three for longer than [`engine_bounds::stall`] accounts
/// for — one failed `Policy::CONNECT` run of the stream loop, then one timed-out statement of the
/// flush that runs between its rounds — so that is the bound the stall is measured against, and
/// `t_catchup()` stays a **floor**: an engine that re-attaches in time is held to exactly what it
/// is held to today, and the wait that runs past it prints what it measured.
pub struct ReattachProgress {
    floor: Duration,
    stall: Duration,
    start: Instant,
    last_advance: Instant,
    last_sig: Option<ReattachSig>,
    ticks: u64,
}

impl ReattachProgress {
    /// `floor` is the fixed bound a healthy engine is held to (its `t_catchup()`), `stall` the
    /// engine's own bound on one silent stretch across all three witnesses. As in
    /// [`CatchUp::new`] and [`ReadyProgress::new`], a bound never comes out *shorter* than the
    /// wait its caller asked for.
    pub fn new(start: Instant, floor: Duration, stall: Duration) -> ReattachProgress {
        ReattachProgress {
            floor,
            stall: stall.max(floor),
            start,
            last_advance: start,
            last_sig: None,
            ticks: 0,
        }
    }

    /// One sample of the clock and of the witnesses (see [`CatchUp::sample`] for the rule on
    /// `applied` alone). The **first** sample is not progress: the stall clock starts when the
    /// caller started waiting, so a loop that was already wedged when the wait began is measured
    /// from then.
    pub fn sample(&mut self, now: Instant, sig: &ReattachSig) -> CatchUpVerdict {
        match &self.last_sig {
            None => self.last_sig = Some(sig.clone()),
            Some(p) if p != sig => {
                self.last_advance = now;
                self.last_sig = Some(sig.clone());
                self.ticks += 1;
            }
            Some(_) => {}
        }
        let stalled = now.saturating_duration_since(self.last_advance);
        if stalled <= self.stall {
            return CatchUpVerdict::Waiting;
        }
        let elapsed = now.saturating_duration_since(self.start);
        CatchUpVerdict::Failed(format!(
            "the binlog stream loop published no new round, no re-attach line and no `applied` \
             advance for {stalled:?}, past the {:?} a living engine can account for ({} progress \
             tick(s) so far, floor {:?}, {elapsed:?} elapsed): one failed connect cycle of {:?} \
             plus one timed-out statement of {:?}",
            self.stall,
            self.ticks,
            self.floor,
            engine_bounds::connect_cycle(),
            engine_bounds::statement_op(engine_bounds::default_target_timeout()),
        ))
    }

    /// Progress ticks so far — reported when the wait runs past its floor, so what re-attaching
    /// costs an engine is measured in every run instead of guessed at.
    pub fn ticks(&self) -> u64 {
        self.ticks
    }

    /// The floor the wait was given (what a healthy engine is held to).
    pub fn floor(&self) -> Duration {
        self.floor
    }
}

/// Waits until the engine is caught up and idle, so a following step or measurement starts a new
/// batch window (two catch-ups on one connection around one fixed idle sleep).
pub async fn quiesce(engine: &mut Engine, db: &Db) -> Result<()> {
    let mut c = db.conn().await?;
    engine.wait_caught_up(&mut c, t_catchup()).await?;
    tokio::time::sleep(Duration::from_millis(300)).await;
    engine.wait_caught_up(&mut c, t_catchup()).await?;
    c.disconnect().await.ok();
    Ok(())
}

/// One `<field>=<number>` of a structured engine log line (`chunks` of `... chunks=116 ...`), so a
/// test can check a counter of `/stats` against the engine's own report of it instead of against a
/// second estimate of it: both whole-view sweep routes print their `chunks` and `max_chunk_rows`
/// when the sweep ends (`src/engine/sweep.rs`, `src/supervisor.rs`), and `/stats` must say the same
/// numbers. `None` when the line has no such field or its value is not a number; the caller decides
/// whether that is a failure or a default.
pub fn log_field(line: &str, field: &str) -> Option<u64> {
    let rest = line.split_once(&format!(" {field}="))?.1;
    rest.chars()
        .take_while(|c| c.is_ascii_digit())
        .collect::<String>()
        .parse()
        .ok()
}

pub use lazyview::stats::ViewSnapshot as ViewStats;

/// The health address the harness gives an engine: port `0`, so the **kernel** picks the port in the
/// instant the engine binds it.
///
/// The harness used to pick the number itself — bind `127.0.0.1:0`, read the port, **drop the
/// listener**, hand the number over — and that released port sat there free for exactly as long as
/// the engine still needed to get there (`Ctx::start_engine` runs the setup step's round trips and
/// starts the engine thread first). Anything binding `:0` in that window could take it, and on main
/// it did: another flavour's in-test database proxy bound the port percona97's engine had been told
/// to serve, so that flavour's `/readyz` poll was answered by *the other* flavour's MySQL server —
/// the "bad HTTP response" of issue #431 was a `26.10.0` greeting packet ending in `Got packets out
/// of order`, and the engine's own endpoint never listened because its bind failed and
/// [`lazyview::health::REBIND_EVERY`] retried the same dead address forever. The rule the fix rests
/// on: whoever must bind a port is the one who allocates it, so there is no window in which to lose
/// it.
pub const HEALTH_ADDR_ANY: &str = "127.0.0.1:0";

/// The one slack term of the harness's derived bounds: what a loaded shared host (every agent, every
/// server and this suite's own engines on 12 GiB) may take to run a future that is already ready to
/// run. No configuration of the engine bounds it, so a bound that needs it carries exactly one of
/// these — and the wait that uses the bound logs what it actually measured, so a slack that stops
/// being enough shows up in the next red instead of being guessed at.
pub const SCHEDULING_SLACK: Duration = Duration::from_secs(10);

/// What [`lazyview::health`] logs the moment its endpoint starts serving
/// (`src/health/server.rs`): the address **of the socket the engine holds**, port included, which is
/// the address a test must poll.
pub const HEALTH_BIND_LINE: &str = "health endpoint on http://";

/// The address a health endpoint logged as its own, or `None` when `log` holds no such line yet.
pub fn logged_health_addr(log: &str) -> Option<std::net::SocketAddr> {
    // The last occurrence: a bind that failed and was retried logs the line again, and the last one
    // is the socket that is accepting today.
    let at = log.rfind(HEALTH_BIND_LINE)? + HEALTH_BIND_LINE.len();
    let shown = log[at..].split_whitespace().next()?;
    shown.parse().ok()
}

/// How long a wait for that line gives the endpoint. `engine::run` spawns `health::serve` before it
/// touches the database (`src/engine/startup.rs:54`), so the first bind attempt is one scheduling
/// step from the spawn; a failed attempt is retried every `REBIND_EVERY`, and two intervals cover a
/// bind that raced
/// something leaving the port. The `:0` port itself cannot be taken — that is the point of
/// [`HEALTH_ADDR_ANY`].
pub fn health_bind_bound() -> Duration {
    2 * lazyview::health::REBIND_EVERY + SCHEDULING_SLACK
}

impl Engine {
    /// The address this engine's health endpoint reported, as read from its own log by
    /// [`Self::wait_health_addr`]: `None` while it has not been read and for an engine started with
    /// `LAZYVIEW_HEALTH_ADDR=off`. It is the only address a test may poll — the harness does not know
    /// the port any more (issue #431, see [`HEALTH_ADDR_ANY`]).
    pub fn health_addr(&self) -> Option<&str> {
        self.served_health.as_deref()
    }

    /// Reads the address the health endpoint of this engine bound (issue #431: the engine binds
    /// `:0`, so the endpoint's own log is the authority on the port) and remembers it on the handle,
    /// which makes every later ask free. The wait is the engine's own bounded 50 ms log wait.
    ///
    /// The engine must have been started with [`HEALTH_ADDR_ANY`].
    pub async fn wait_health_addr(&mut self) -> Result<String> {
        if let Some(a) = &self.served_health {
            return Ok(a.clone());
        }
        let log = self
            .wait_log_line(HEALTH_BIND_LINE, health_bind_bound())
            .await
            .with_context(|| {
                format!(
                    "engine {} never reported its health address (started with {HEALTH_ADDR_ANY}?)",
                    self.label
                )
            })?;
        let addr = logged_health_addr(&log).with_context(|| {
            format!(
                "no address after {HEALTH_BIND_LINE:?} in engine {}'s log {}",
                self.label,
                self.log_path.display()
            )
        })?;
        let shown = addr.to_string();
        self.served_health = Some(shown.clone());
        Ok(shown)
    }
}

/// Starts an engine with the harness's defaults and its health endpoint on a port of the kernel's
/// choosing, and returns the address that endpoint is actually serving (issue #431, see
/// [`HEALTH_ADDR_ANY`]). `overrides` must not name `LAZYVIEW_HEALTH_ADDR`: the harness does not pick
/// health ports any more.
pub async fn start_engine_with_health(
    ctx: &Ctx,
    db: &Db,
    overrides: &[(&str, &str)],
) -> Result<(Engine, String)> {
    ensure!(
        !overrides.iter().any(|(k, _)| *k == "LAZYVIEW_HEALTH_ADDR"),
        "the harness allocates the health port (issue #431): {HEALTH_ADDR_ANY} is what the engine \
         gets, and `Engine::wait_health_addr` reads back what it bound"
    );
    let mut eng = ctx.start_engine(
        db,
        &[&[("LAZYVIEW_HEALTH_ADDR", HEALTH_ADDR_ANY)][..], overrides].concat(),
    )?;
    let addr = eng.wait_health_addr().await?;
    Ok((eng, addr))
}

/// A loopback address that answers nothing, held by the harness until the guard is dropped: the
/// database an engine must *not* be able to reach.
///
/// The old shape of this was a port the harness allocated and released, hoping nobody would take it
/// — the same give-away as issue #431, and a test whose "dead" port had become somebody else's MySQL
/// server failed for a reason that had nothing to do with what it tests. This one keeps the port:
/// every connection is accepted and dropped at once, which is what a database whose process died
/// mid-handshake does (the peer's connect succeeds and its first read is EOF).
pub struct DeadEndpoint {
    addr: String,
    accept: Option<tokio::task::JoinHandle<()>>,
}

impl DeadEndpoint {
    pub async fn bind() -> Result<DeadEndpoint> {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .context("bind the dead database endpoint")?;
        let addr = l
            .local_addr()
            .context("local_addr of the dead database endpoint")?
            .to_string();
        let accept = tokio::spawn(async move {
            loop {
                // Accepted and dropped on the spot: no bytes ever answer, the peer sees EOF.
                if l.accept().await.is_err() {
                    break;
                }
            }
        });
        Ok(DeadEndpoint {
            addr,
            accept: Some(accept),
        })
    }

    /// The `host:port` to put in a DSN that must not connect.
    pub fn addr(&self) -> &str {
        &self.addr
    }
}

impl Drop for DeadEndpoint {
    fn drop(&mut self) {
        // Cancelling the accept loop drops the listener, which is what frees the port.
        if let Some(h) = self.accept.take() {
            h.abort();
        }
    }
}

/// An HTTP response read off one short-lived connection to an engine's health endpoint.
pub struct Resp {
    pub status: u16,
    pub head: String,
    pub body: String,
}

/// Decode a `Transfer-Encoding: chunked` answer (`size\r\nbytes\r\n` repetitions, terminated by
/// `0\r\n`); the identity when the header is absent. Chunk extensions are not used by the engines
/// of the harness (the health endpoint, the toxiproxy API), so a size line is parsed as plain hex;
/// on anything unparsable the function stops with what it has (the caller's JSON parse then fails
/// loudly, as it must). The single decode of the harness: a Go server (toxiproxy, whose
/// `GET /proxies` answer is far too large for one write) answers `Transfer-Encoding: chunked`
/// whenever it does not know the length up front, and reading that body as plain hands the caller
/// the size lines as if they were payload (issue #216).
fn decode_chunked(head: &str, answer: &str) -> String {
    if !head
        .to_ascii_lowercase()
        .contains("transfer-encoding: chunked")
    {
        return answer.to_string();
    }
    let mut out = String::new();
    let mut rest = answer;
    while let Some((line, tail)) = rest.split_once("\r\n") {
        let Ok(size) = usize::from_str_radix(line.trim(), 16) else {
            break;
        };
        if size == 0 {
            break;
        }
        let take = size.min(tail.len());
        out.push_str(&tail[..take]);
        rest = tail[take..].strip_prefix("\r\n").unwrap_or(&tail[take..]);
    }
    out
}

/// The shared read of one HTTP/1.1 answer, used by both [`request`] and [`http_json`]: status from
/// the status line, the header block as it came (callers match headers in it), and the body with a
/// `Transfer-Encoding: chunked` answer decoded by [`decode_chunked`]. `what` labels the exchange in
/// every failure (`"GET 127.0.0.1:8080/stats"`).
fn split_response(what: &str, text: &str) -> Result<(u16, String, String)> {
    let (head, answer) = text
        .split_once("\r\n\r\n")
        .with_context(|| format!("{what}: bad HTTP response {text:?}"))?;
    let status = head
        .split_whitespace()
        .nth(1)
        .and_then(|v| v.parse::<u16>().ok())
        .with_context(|| format!("{what}: bad status line {head:?}"))?;
    Ok((status, head.to_string(), decode_chunked(head, answer)))
}

/// One HTTP request to an engine's health endpoint (`addr` as given in `LAZYVIEW_HEALTH_ADDR`):
/// 5 s connect and read timeouts, the response read by [`split_response`].
pub async fn request(addr: &str, method: &str, path: &str, headers: &str) -> Result<Resp> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut s = tokio::time::timeout(Duration::from_secs(5), tokio::net::TcpStream::connect(addr))
        .await
        .context("connect timeout")??;
    s.write_all(format!("{method} {path} HTTP/1.1\r\nHost: localhost\r\n{headers}\r\n").as_bytes())
        .await?;
    let mut buf = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), s.read_to_end(&mut buf))
        .await
        .context("read timeout")??;
    let text = String::from_utf8_lossy(&buf).to_string();
    let (status, head, body) = split_response(&format!("{method} {addr}{path}"), &text)?;
    Ok(Resp { status, head, body })
}

/// `GET <path>` on an engine's health endpoint (`addr` as given in `LAZYVIEW_HEALTH_ADDR`):
/// status and body.
pub async fn http_get(addr: &str, path: &str) -> Result<(u16, String)> {
    let r = request(addr, "GET", path, "").await?;
    Ok((r.status, r.body))
}

/// One HTTP request **with a JSON body** and the parsed answer, on the same one-shot connection as
/// [`request`] (the shape chaos plan §2.1 asks for: `Host:`, `Content-Length`, `Connection: close`,
/// `read_to_end` behind the 5 s timeouts). It does not call [`request`]: `request` sends no body,
/// so a `POST` there would sit waiting for the bytes its own `Content-Length` promised; both do
/// share [`split_response`], so a chunked answer is decoded here too (issue #216). A
/// body-less answer (the 204 of toxiproxy's `DELETE` and `POST /reset`) parses as
/// [`serde_json::Value::Null`]. No new dependency: `serde_json` is already here for [`fetch_stats`].
pub async fn http_json(
    addr: &str,
    method: &str,
    path: &str,
    body: &str,
) -> Result<(u16, serde_json::Value)> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut s = tokio::time::timeout(Duration::from_secs(5), tokio::net::TcpStream::connect(addr))
        .await
        .with_context(|| format!("{method} {addr}{path}: connect timeout"))?
        .with_context(|| format!("{method} {addr}{path}: connect"))?;
    let req = format!(
        "{method} {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\nContent-Type: \
         application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    tokio::time::timeout(Duration::from_secs(5), s.write_all(req.as_bytes()))
        .await
        .with_context(|| format!("{method} {addr}{path}: write timeout"))?
        .with_context(|| format!("{method} {addr}{path}: write"))?;
    let mut buf = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), s.read_to_end(&mut buf))
        .await
        .with_context(|| format!("{method} {addr}{path}: read timeout"))?
        .with_context(|| format!("{method} {addr}{path}: read"))?;
    let text = String::from_utf8_lossy(&buf).to_string();
    let (status, _head, answer) = split_response(&format!("{method} {addr}{path}"), &text)?;
    if answer.trim().is_empty() {
        return Ok((status, serde_json::Value::Null));
    }
    let v = serde_json::from_str(answer.trim())
        .with_context(|| format!("{method} {addr}{path}: status {status}, not JSON: {answer}"))?;
    Ok((status, v))
}

/// `GET /stats` of an engine started with `LAZYVIEW_HEALTH_ADDR=addr`, as JSON.
pub async fn fetch_stats(addr: &str) -> Result<serde_json::Value> {
    let (status, body) = http_get(addr, "/stats").await?;
    if status != 200 {
        bail!("GET {addr}/stats: status {status}: {body}");
    }
    serde_json::from_str(&body).with_context(|| format!("GET {addr}/stats: not JSON: {body}"))
}

/// `LAZYVIEW_FULL_REFRESH_MS` given to test engines: `LAZYVIEW_TEST_FULL_REFRESH_MS` (default 0 =
/// rebuild full-mode / unknown-unit views on every flush, so checks are exact right after
/// catch-up). With a cadence > 0, [`verify`] checks incrementally maintained views right after
/// catch-up and polls the lazily rebuilt ones (Full, Chained, FK-child) for up to 2 × cadence.
pub fn test_full_refresh_ms() -> u64 {
    std::env::var("LAZYVIEW_TEST_FULL_REFRESH_MS")
        .ok()
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(0)
}

/// Views rebuilt on the `LAZYVIEW_FULL_REFRESH_MS` cadence rather than per flush.
pub fn is_cadence_rebuilt(spec: &ViewSpec) -> bool {
    spec.kind != Kind::Incremental || workload::reads_fk_child(&spec.name)
}

/// Default timeouts (scaled). `t_catchup` is a **floor** for the catch-up waits of #248:
/// [`Engine::wait_applied_progressive`] holds a healthy engine to exactly this and lets only the
/// engine's own numbers ([`engine_bounds`]) take it longer; every other wait ends at it.
/// `t_ready` is the same kind of **floor** for the ready/rebuilt waits of #231:
/// [`wait_ready`](crate::common::wait_ready) and [`wait_rebuilt`](crate::common::wait_rebuilt)
/// hold a healthy engine to exactly this and let only observable progress (state rows moving,
/// `applied` advancing) past it, bounded by [`engine_bounds::stall`].
pub fn t_ready() -> Duration {
    Duration::from_secs_f64(180.0 * scale().max(1.0))
}
pub fn t_catchup() -> Duration {
    Duration::from_secs_f64(180.0 * scale().max(1.0))
}

// ---------------------------------------------------------------------------------------------
// The catch-up rule of #248, scripted: no engine, no server, no sleep
// ---------------------------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    /// Issue #438: a line an engine writes ONCE per run is found wherever it sits in that run's
    /// log. `soak_smoke_30m` first asked for the health address at its first check, a minute in,
    /// when the bind line was line 1 of 5,271 — and the reader looked at the last 400 only. This
    /// log is that shape: the bind line first, a thousand lines after it, and a last line its
    /// writer has not finished.
    #[test]
    fn a_once_per_run_line_is_found_however_much_the_engine_logged_after_it() {
        let dir = super::super::logs_root().join("harness-selftest");
        std::fs::create_dir_all(&dir).expect("the harness's own log dir");
        let path = dir.join(format!("first-line-with-{}.log", std::process::id()));
        let mut text = String::from(
            "2026-11-30T00:00:00Z  INFO lazyview::health::server: health endpoint on \
             http://127.0.0.1:41234 (/livez /readyz /startupz /metrics)\n",
        );
        for i in 0..1000 {
            text.push_str(&format!(
                "2026-11-30T00:00:01Z DEBUG lazyview::supervisor: refreshed concurrently view=v{i}\n"
            ));
        }
        let unfinished = "2026-11-30T00:00:02Z DEBUG lazyview::engine: still being writ";
        text.push_str(unfinished);
        std::fs::write(&path, &text).expect("write the scripted log");

        // What the harness read before: a bounded tail, which cannot see line 1 of 1,001.
        assert_eq!(
            logged_health_addr(&engineproc::tail_lines(&path, 400)),
            None,
            "the tail reader would have found the bind line: the shape of #438 is not reproduced"
        );
        let mut from = 0;
        let line = engineproc::first_line_with(&path, HEALTH_BIND_LINE, &mut from)
            .expect("the bind line, read forward from the first byte");
        assert_eq!(
            logged_health_addr(&line),
            Some("127.0.0.1:41234".parse().expect("an address")),
            "the address of the line found: {line}"
        );
        // A line that is not there yet: every complete line is read once and passed over, and the
        // unfinished last one is left for the next turn of the poll.
        let mut from = 0;
        assert_eq!(
            engineproc::first_line_with(&path, "ready:", &mut from),
            None
        );
        assert_eq!(from as usize, text.len() - unfinished.len());
        std::fs::remove_file(&path).ok();
    }

    /// #1052: a refusal can be visible before its writer has finished the line. The reader must
    /// leave that partial line for the next poll, then return the complete line with its position.
    #[test]
    fn an_unfinished_refusal_is_not_a_complete_error_line() {
        let dir = super::super::logs_root().join("harness-selftest");
        std::fs::create_dir_all(&dir).expect("the harness's own log dir");
        let path = dir.join(format!(
            "first-line-with-refusal-{}.log",
            std::process::id()
        ));
        let prefix = "2026-12-27T07:03:52.571848Z ERROR lazyview::engine::stream: binlog event cannot be decoded";
        std::fs::write(&path, prefix).expect("write the partial refusal");

        let mut from = 0;
        assert_eq!(
            engineproc::first_line_with(&path, "binlog event cannot be decoded", &mut from),
            None,
            "a partial line is not a complete refusal"
        );
        assert_eq!(from, 0, "the partial line stays for the next poll");

        let complete = format!(
            "{prefix}; the reader stays here position=binlog.000003:554076 read_to=binlog.000003:554383\n"
        );
        std::fs::write(&path, complete).expect("finish the refusal");
        let line = engineproc::first_line_with(&path, "binlog event cannot be decoded", &mut from)
            .expect("the completed refusal");
        assert!(
            line.contains("position=binlog.000003:554076"),
            "the completed refusal names its position: {line}"
        );
        std::fs::remove_file(&path).ok();
    }

    /// #346: what a streaming wait is allowed to *say* about a stream loop. The number it prints
    /// when it gives up, and the number a scenario asserts on, have to mean "what this loop
    /// published while I watched it": a count of one poll reports 0 about a loop that has written
    /// three lines, and a bound that fails on evidence nobody can read is how this became a
    /// 68-minute nightly mystery. The reading itself stays the #438 discipline — forward once,
    /// never from the head twice, an unfinished last line left for the reader that sees its newline.
    #[test]
    fn the_reattach_reader_counts_what_the_loop_published_while_it_was_watched() {
        let dir = super::super::logs_root().join("harness-selftest");
        std::fs::create_dir_all(&dir).expect("the harness's own log dir");
        let path = dir.join(format!("reattach-reader-{}.log", std::process::id()));
        std::fs::remove_file(&path).ok();
        let m = Metrics::default();
        let round = |n: u32| {
            format!(
                "2026-11-30T00:00:0{n}Z  WARN lazyview::engine::stream: binlog connect failed: \
                 opening the binlog connection: timed out; retrying with the shared policy\n"
            )
        };
        let noise = |n: u32| {
            format!(
                "2026-11-30T00:00:0{n}Z DEBUG lazyview::supervisor: refreshed concurrently view=v\n"
            )
        };

        let mut text = format!("{}{}{}", noise(0), round(1), noise(2));
        std::fs::write(&path, &text).expect("write the scripted log");
        let mut rd = ReattachReader::new(path.clone());
        assert_eq!(
            rd.read(&m).statements,
            1,
            "the first read counts what the log holds, noise included and ignored"
        );
        assert_eq!(
            rd.read(&m).statements,
            1,
            "nothing was written since: the same total, and no line counted twice"
        );

        // The loop works while the wait watches: two more rounds of its own, and a third line its
        // writer has not finished. The unfinished one is not a statement yet — counting it would
        // report a round the engine has not written.
        text.push_str(&round(3));
        text.push_str(&round(4));
        let half = "2026-11-30T00:00:05Z  WARN lazyview::engine::stream: no binlog event or \
                    heartbeat for 15s; reconnecti";
        text.push_str(half);
        std::fs::write(&path, &text).expect("append the rounds");
        assert_eq!(
            rd.read(&m).statements,
            3,
            "two rounds published while the reader was watching, the unfinished line left for the \
             read that will see its newline"
        );
        text.push_str("ng\n");
        std::fs::write(&path, &text).expect("finish the line");
        assert_eq!(
            rd.read(&m).statements,
            4,
            "the completed line is counted once, by the read that saw it complete"
        );

        // The other witnesses are the engine's own published numbers, fresh in every read; the log
        // total is the reader's, and grows only with the log.
        Metrics::set(&m.gauges.streaming, 1);
        Metrics::add(&m.stream_reconnect_transient, 2);
        let s = rd.read(&m);
        assert!(s.streaming, "the gauge is the property the wait waits for");
        assert_eq!(
            s.rounds, 2,
            "the rounds are the engine's counter, not the reader's"
        );
        assert_eq!(
            s.statements, 4,
            "the log total did not move when nothing was written"
        );

        // A log that is not there yet holds no lines and is not an error: an engine that has not
        // opened its log is watched the same way, and the wait fails on its own bound, not here.
        let missing = dir.join(format!(
            "reattach-reader-missing-{}.log",
            std::process::id()
        ));
        std::fs::remove_file(&missing).ok();
        assert_eq!(
            ReattachReader::new(missing).read(&m).statements,
            0,
            "no log, no lines, no panic"
        );
        std::fs::remove_file(&path).ok();
    }

    fn pos(file: &str, pos: u64) -> Position {
        Position {
            file: file.to_string(),
            pos,
        }
    }

    /// The premise of #248: what a living engine may legitimately take is more than the fixed
    /// 180 s it used to be held to — and it is the same for every flavor, because it is made of
    /// the engine's own constants and not of anything the server is.
    #[test]
    fn the_engine_own_bound_exceeds_the_old_fixed_guess() {
        let stall = engine_bounds::stall(engine_bounds::default_target_timeout());
        assert!(
            stall > t_catchup(),
            "{stall:?} vs the fixed {:?}: if the engine's numbers came down to this, the \
             progress rule is dead weight and #248's premise needs re-reading",
            t_catchup()
        );
    }

    /// The two terms, pinned to the arithmetic of the `src/` numbers they are made of — a drift
    /// guard on both sides (ruling 2026-11-18 #2: no literals feed a bound, but a bound's shape
    /// must still be written down somewhere).
    #[test]
    fn bounds_follow_the_engine_constants() {
        // src/engine/connect.rs:224 and src/supervisor.rs: 5 attempts × 20 s of connect.
        // src/supervisor.rs: CONNECT backs off
        // 1 s doubling to 30 s, jittered (× 1.5 at the top) → 1.5 + 3 + 6 + 12 = 22.5 s, and a
        // wholly failed run pays one 30 s cap; STATEMENTS runs 3 retries + the first try at the
        // 60 s target timeout, backing off 50 ms doubling to 500 ms → 0.075 + 0.15 + 0.3 s.
        let cases = [
            (
                engine_bounds::connect_cycle(),
                Duration::from_secs_f64(152.5),
                "connect cycle",
            ),
            (
                engine_bounds::statement_op(Duration::from_secs(60)),
                Duration::from_secs_f64(240.525),
                "timed-out statement",
            ),
            (
                engine_bounds::stall(Duration::from_secs(60)),
                Duration::from_secs_f64(393.025),
                "stall",
            ),
        ];
        for (got, want, what) in cases {
            assert!(
                got.abs_diff(want) <= Duration::from_millis(1),
                "{what}: {got:?}, expected {want:?} from the engine's own numbers"
            );
        }
    }

    /// An engine that keeps advancing is never cut off at the floor — the case the old fixed
    /// deadline got wrong.
    #[test]
    fn a_progressing_engine_outlives_the_floor() {
        let start = Instant::now();
        let stall = engine_bounds::stall(engine_bounds::default_target_timeout());
        let mut rule = CatchUp::new(start, Duration::from_secs(180), stall);
        let step = Duration::from_secs(30);
        for n in 1..=30u64 {
            // 15 minutes of steady progress: 5× the floor, and never a stall near the bound.
            let v = rule.sample(
                start + step * (n as u32),
                Some(&pos("mariadb-bin.000011", n * 100)),
            );
            assert!(
                matches!(v, CatchUpVerdict::Waiting),
                "sample {n} ended a wait that was still advancing: {v:?}"
            );
        }
    }

    /// A frozen engine still fails, at the bound the engine's numbers allow — not at 180 s, and
    /// not forever.
    #[test]
    fn a_frozen_engine_fails_at_its_bound() {
        let start = Instant::now();
        let stall = engine_bounds::stall(engine_bounds::default_target_timeout());
        let mut rule = CatchUp::new(start, Duration::from_secs(180), stall);
        let frozen = Some(pos("mariadb-bin.000011", 1841));
        // Past the floor and still inside what a reconnect cycle plus a timed-out statement
        // explain: the wait that flaked (#248) is allowed to run.
        assert!(matches!(
            rule.sample(start + Duration::from_secs(200), frozen.as_ref()),
            CatchUpVerdict::Waiting
        ));
        assert!(matches!(
            rule.sample(start + stall - Duration::from_millis(1), frozen.as_ref()),
            CatchUpVerdict::Waiting
        ));
        let v = rule.sample(start + stall + Duration::from_millis(1), frozen.as_ref());
        match v {
            CatchUpVerdict::Failed(why) => {
                assert!(why.contains("has not advanced"), "{why}");
                // The frozen position the message must name (#453: not a substring — a
                // `Duration` Debug of `2.1841s` must not satisfy this either).
                assert!(quotes_whole_number(&why, 1841), "{why}");
            }
            CatchUpVerdict::Waiting => panic!("a stall past the engine's own bound must fail"),
        }
    }

    /// An engine that never reports a position is stuck too, on the same clock.
    #[test]
    fn an_engine_that_never_reports_fails_on_the_same_clock() {
        let start = Instant::now();
        let stall = engine_bounds::stall(engine_bounds::default_target_timeout());
        let mut rule = CatchUp::new(start, Duration::from_secs(180), stall);
        assert!(matches!(
            rule.sample(start + stall, None),
            CatchUpVerdict::Waiting
        ));
        match rule.sample(start + stall + Duration::from_millis(1), None) {
            CatchUpVerdict::Failed(why) => assert!(why.contains("never reported"), "{why}"),
            CatchUpVerdict::Waiting => panic!("no position forever must fail"),
        }
    }

    /// The floor is a floor: a wait never ends *earlier* than the bound its caller asked for, so
    /// swapping in the rule cannot make any other test fail sooner.
    #[test]
    fn the_floor_is_never_shortened() {
        let start = Instant::now();
        let mut rule = CatchUp::new(start, Duration::from_secs(600), Duration::from_secs(60));
        assert!(matches!(
            rule.sample(start + Duration::from_secs(599), None),
            CatchUpVerdict::Waiting
        ));
        assert!(matches!(
            rule.sample(start + Duration::from_secs(601), None),
            CatchUpVerdict::Failed(_)
        ));
    }

    // ---- the ready/rebuilt rule of #231, scripted: fake state rows, no engine, no sleep ----

    /// The premise of #231 in the same shape as #248's: the engine's own bound on a *building*
    /// view (silent on both channels) is more than the fixed 180 s it was held to, and it is the
    /// same for every flavor.
    #[test]
    fn the_engine_own_bound_exceeds_the_old_fixed_ready_guess() {
        let stall = engine_bounds::stall(engine_bounds::default_target_timeout());
        assert!(
            stall > t_ready(),
            "{stall:?} vs the fixed {:?}: if the engine's numbers came down to this, the \
             progress rule is dead weight and #231's premise needs re-reading",
            t_ready()
        );
    }

    /// Fake state rows that keep moving (a `refreshed_at` stamp, then a `definition_id` swap,
    /// and `applied` advancing in the tail of the signature) are never cut off at the floor —
    /// the case the old fixed deadline got wrong when the throttled host stretched a build.
    #[test]
    fn slowly_progressing_state_rows_outlive_the_ready_floor() {
        let start = Instant::now();
        let stall = engine_bounds::stall(engine_bounds::default_target_timeout());
        let mut rule = ReadyProgress::new(start, Duration::from_secs(180), stall, "view vm_x");
        let step = Duration::from_secs(30);
        for n in 1..=30u64 {
            // 15 minutes of steady progress: 5× the floor. Two channels tick alternately: the
            // state row (refreshed_at / definition_id) and the applied position in the tail.
            let sig = if n % 2 == 0 {
                format!("source|building|t{n}|{:?}|h1@pos{n}", n / 2)
            } else {
                format!("source|building|t0|{{Some(7)}}|h1@pos{n}")
            };
            let v = rule.sample(start + step * (n as u32), &sig);
            assert!(
                matches!(v, CatchUpVerdict::Waiting),
                "sample {n} ended a wait that was still progressing: {v:?}"
            );
        }
        // 29, not 30: the **first** sample is the baseline, not progress (same rule as `CatchUp`
        // — an engine already frozen when the wait begins is measured from then).
        assert_eq!(
            rule.ticks(),
            29,
            "every sample after the first moved a channel"
        );
    }

    /// A view whose state rows and `applied` are both frozen still fails, at the bound the
    /// engine's numbers allow — not at 180 s, and not forever.
    #[test]
    fn a_frozen_ready_wait_fails_at_its_bound() {
        let start = Instant::now();
        let stall = engine_bounds::stall(engine_bounds::default_target_timeout());
        let mut rule = ReadyProgress::new(start, Duration::from_secs(180), stall, "view vm_x");
        let frozen = "source|building|t0|{Some(3)}|h1@pos841";
        // Past the floor and inside what one reconnect plus one timed-out statement explain.
        assert!(matches!(
            rule.sample(start + Duration::from_secs(200), frozen),
            CatchUpVerdict::Waiting
        ));
        assert!(matches!(
            rule.sample(start + stall - Duration::from_millis(1), frozen),
            CatchUpVerdict::Waiting
        ));
        match rule.sample(start + stall + Duration::from_millis(1), frozen) {
            CatchUpVerdict::Failed(why) => {
                assert!(why.contains("did not move its state rows"), "{why}");
                assert!(why.contains("view vm_x"), "{why}");
                assert!(why.contains("0 progress tick(s)"), "{why}");
            }
            CatchUpVerdict::Waiting => panic!("a stall past the engine's own bound must fail"),
        }
    }

    /// The floor is a floor here too: a ready wait never ends earlier than the bound its caller
    /// asked for, so making the waits progress-aware cannot make any other test fail sooner.
    #[test]
    fn the_ready_floor_is_never_shortened() {
        let start = Instant::now();
        let mut rule = ReadyProgress::new(
            start,
            Duration::from_secs(600),
            Duration::from_secs(60),
            "v",
        );
        assert!(matches!(
            rule.sample(start + Duration::from_secs(599), "same"),
            CatchUpVerdict::Waiting
        ));
        assert!(matches!(
            rule.sample(start + Duration::from_secs(601), "same"),
            CatchUpVerdict::Failed(_)
        ));
    }

    // ---- the re-attach rule of #346, scripted: fake stream loops, no engine, no sleep ----

    /// The same witness the live wait reads, with every field at its silent value.
    fn sig(streaming: bool, rounds: u64, statements: u64, at: Option<(&str, u64)>) -> ReattachSig {
        ReattachSig {
            streaming,
            rounds,
            statements,
            applied: at.map(|(f, p)| pos(f, p)),
        }
    }

    /// A stream loop that keeps retrying is never cut off at the floor — the case the old fixed
    /// `t_catchup()` bound got wrong, and the shape of the nightly long soak's death
    /// (`timed out after 180s waiting for the engine streaming again`, 68 min into the run). The
    /// loop here publishes one of its own witnesses every 25 s, which is well inside what a live
    /// `Policy::CONNECT` run costs (20 s per try, a 30 s cap after a failed run), and the wait
    /// still runs to more than twice the floor.
    #[test]
    fn a_retrying_stream_loop_outlives_the_streaming_floor() {
        let start = Instant::now();
        let stall = engine_bounds::stall(engine_bounds::default_target_timeout());
        let mut rule = ReattachProgress::new(start, Duration::from_secs(180), stall);
        let step = Duration::from_secs(25);
        for n in 1..=20u64 {
            // 8⅓ minutes of honest retrying: 2.8× the floor, three witnesses turning in turn.
            let s = match n % 3 {
                0 => sig(false, n, 3, Some(("mysql-bin.000007", 4096))),
                1 => sig(false, 2, n, Some(("mysql-bin.000007", 4096))),
                _ => sig(false, 2, 3, Some(("mysql-bin.000007", 1024 * n))),
            };
            let v = rule.sample(start + step * (n as u32), &s);
            assert!(
                matches!(v, CatchUpVerdict::Waiting),
                "sample {n} ended a wait whose stream loop was still reporting rounds: {v:?}"
            );
        }
        assert!(
            step * 20 > Duration::from_secs(180),
            "the scripted case must run past the floor it replaces"
        );
        // 19, not 20: the **first** sample is the baseline, not progress (same rule as `CatchUp`).
        assert_eq!(
            rule.ticks(),
            19,
            "every sample after the first moved a witness"
        );
    }

    /// Each witness alone is progress: the counters move without the log (a round that ended
    /// quietly), the log moves without the counters (a failed `Policy::CONNECT` run bumps no
    /// counter at all — `src/engine/stream.rs:750-776`), and `applied()` moves while the loop is
    /// attached and flushing. A rule that needed all three at once would fail a live engine. The
    /// sample lands *past* the bound on purpose: the same instant at which the unchanged witness
    /// below fails, so the only thing that can keep the wait alive is the one field that moved.
    #[test]
    fn each_reattach_witness_alone_is_progress() {
        let stall = engine_bounds::stall(engine_bounds::default_target_timeout());
        let past = stall + Duration::from_millis(1);
        let bases = [
            sig(false, 1, 1, Some(("mysql-bin.000007", 100))),
            sig(false, 0, 0, None),
        ];
        for base in bases {
            // The same base twice is not progress: the bound that follows has to fail.
            let start = Instant::now();
            let mut rule = ReattachProgress::new(start, Duration::from_secs(180), stall);
            rule.sample(start, &base);
            assert!(
                matches!(rule.sample(start + past, &base), CatchUpVerdict::Failed(_)),
                "a witness that never moved must fail the wait (base {base:?})"
            );
            for moved in [
                ReattachSig {
                    rounds: base.rounds + 1,
                    ..base.clone()
                },
                ReattachSig {
                    statements: base.statements + 1,
                    ..base.clone()
                },
                ReattachSig {
                    applied: Some(pos("mysql-bin.000007", 9_999)),
                    ..base.clone()
                },
            ] {
                let start = Instant::now();
                let mut rule = ReattachProgress::new(start, Duration::from_secs(180), stall);
                assert!(
                    matches!(rule.sample(start, &base), CatchUpVerdict::Waiting),
                    "the first sample never fails"
                );
                let v = rule.sample(start + past, &moved);
                assert!(
                    matches!(v, CatchUpVerdict::Waiting),
                    "one witness moving for the whole bound must keep the wait alive: {v:?} \
                     (base {base:?} -> {moved:?})"
                );
            }
        }
    }

    /// A wedged loop still fails, at the bound the engine's numbers allow — not at 180 s, and
    /// not forever. This is the half the owner rule asks for: a wait that only ever gets longer
    /// proves nothing.
    #[test]
    fn a_wedged_stream_loop_fails_at_the_engines_own_bound() {
        let start = Instant::now();
        let stall = engine_bounds::stall(engine_bounds::default_target_timeout());
        let mut rule = ReattachProgress::new(start, Duration::from_secs(180), stall);
        let frozen = sig(false, 1, 1, Some(("mysql-bin.000007", 1841)));
        // Past the floor and inside what one failed connect run plus one timed-out statement
        // explain: the wait that died on main is allowed to run.
        assert!(matches!(
            rule.sample(start + Duration::from_secs(200), &frozen),
            CatchUpVerdict::Waiting
        ));
        assert!(matches!(
            rule.sample(start + stall - Duration::from_millis(1), &frozen),
            CatchUpVerdict::Waiting
        ));
        match rule.sample(start + stall + Duration::from_millis(1), &frozen) {
            CatchUpVerdict::Failed(why) => {
                assert!(why.contains("no new round"), "{why}");
                assert!(why.contains("0 progress tick(s)"), "{why}");
                // The bound it died on, named (#453's rule: not a substring of anything else).
                assert!(why.contains(&format!("{:?}", stall)), "{why}");
            }
            CatchUpVerdict::Waiting => {
                panic!("a loop silent past the engine's own bound must fail")
            }
        }
    }

    /// A loop that never reported anything at all — an engine wedged in `Engine::start`, before
    /// the stream loop's first round — fails on the same clock, so the wait the soak events use
    /// cannot hang on a start that never reached a connect.
    #[test]
    fn a_stream_loop_that_never_reports_fails_on_the_same_clock() {
        let start = Instant::now();
        let stall = engine_bounds::stall(engine_bounds::default_target_timeout());
        let mut rule = ReattachProgress::new(start, Duration::from_secs(180), stall);
        let nothing = ReattachSig::default();
        assert!(matches!(
            rule.sample(start + stall, &nothing),
            CatchUpVerdict::Waiting
        ));
        match rule.sample(start + stall + Duration::from_millis(1), &nothing) {
            CatchUpVerdict::Failed(why) => assert!(why.contains("no new round"), "{why}"),
            CatchUpVerdict::Waiting => panic!("no witness forever must fail"),
        }
    }

    /// The floor is a floor here too: the streaming wait never ends earlier than the bound its
    /// caller asked for, so making it progress-aware cannot make the soak or chaos legs fail
    /// sooner than the fixed `t_catchup()` they had.
    #[test]
    fn the_streaming_floor_is_never_shortened() {
        let start = Instant::now();
        let mut rule =
            ReattachProgress::new(start, Duration::from_secs(600), Duration::from_secs(60));
        assert!(matches!(
            rule.sample(start + Duration::from_secs(599), &ReattachSig::default()),
            CatchUpVerdict::Waiting
        ));
        assert!(matches!(
            rule.sample(start + Duration::from_secs(601), &ReattachSig::default()),
            CatchUpVerdict::Failed(_)
        ));
    }
}
