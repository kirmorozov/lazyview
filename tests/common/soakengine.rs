//! The engine of a soak run: inside the test process ([`Engine`]), as every suite runs it, or the
//! `lazyview` binary as a process of its own ([`Shipped`]). Only the second one is what a user gets:
//! the image carries a static musl build in the release profile, with another allocator than a test
//! binary and without the `LAZYVIEW_TEST_*` settings. Both run with what a deployment has
//! ([`Defaults::Service`]): every setting the soak does not name is the engine's own default.

use std::future::Future;
use std::path::Path;

use lazyview::binlog::Position;
use lazyview::Snapshot;

use super::engineproc::{EngineProc, Sample, Scraped, Signal, BIN_ENV};
use super::soakcheck::{unix_now, vm_rss_kib, Heap};
use super::*;

/// How often the memory of an engine process is read: often enough for a slope over two hours, and
/// 48 hours of it are under a megabyte.
const RSS_EVERY: Duration = Duration::from_secs(10);

/// What the soak reads of an engine at one moment.
#[derive(Debug, Clone)]
pub struct Reading {
    pub counters: Snapshot,
    pub applied: Option<Position>,
    pub inflight_rows: u64,
    pub lag_bytes_held: u64,
    pub streaming: bool,
}

/// What the soak reads of `/stats` for one view.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ViewNow {
    /// `full` or `incremental`, as the engine keeps the view.
    pub mode: String,
    pub whole_view_refreshes: u64,
    /// Target-only and first builds, kept apart from live-version replacements.
    pub builds: u64,
    /// Typed causes of the live-version replacements, keyed by stable reason code.
    pub rebuild_reasons: BTreeMap<String, u64>,
    pub last_whole_view_refresh: Option<(String, u64)>,
    pub ids_pending: u64,
    pub cascade_cached_rows: u64,
    /// The replay position of the oldest change the view's table does not have yet, and the unix
    /// time the engine first showed it; `None` when the view holds nothing back.
    pub since: Option<(Position, u64)>,
}

/// The `/stats` document, as far as the soak reads it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ViewsNow {
    pub batches_dropped: u64,
    /// The replay position the engine had read when it handed over these numbers: a view whose
    /// `since` is `None` had every change before it. `None` before the first hand-over.
    pub read: Option<Position>,
    /// `<schema>.<view>`.
    views: BTreeMap<String, ViewNow>,
}

/// `file:pos`, the text `/stats` writes a position in.
fn position_of(text: &str) -> Result<Position> {
    let (file, pos) = text
        .rsplit_once(':')
        .with_context(|| format!("`{text}` is not a file:pos position"))?;
    Ok(Position {
        file: file.to_string(),
        pos: pos
            .parse()
            .with_context(|| format!("`{text}` is not a file:pos position"))?,
    })
}

/// What a wait asks of the views the engine keeps in `full` mode (lv-super ruling on
/// soak-proposal.md, option (a)). Such a view is rebuilt at most once per `LAZYVIEW_FULL_REFRESH_MS`
/// and keeps what changed meanwhile deferred until that rebuild goes live, by design: with the
/// production cadence (600 s) waiting for it costs up to one interval per wait.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FullViews {
    /// Waited for like every other view: the wait ends once a rebuild that covers the target has
    /// gone live, so the oracle can compare the view. The long run's checks: they compare full-mode
    /// views at every slot they observe.
    Wait,
    /// Not waited for while its refresh slot defers it within [`SoakEngine::position_hold`]
    /// ([`Standing::deferred`]); past that bound the wait fails ([`Standing::overdue`]).
    Defer,
}

/// A view in `full` mode whose oldest change is not in its table yet.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Deferral {
    /// The view's name, without the schema.
    pub view: String,
    /// How long ago the engine first showed that change as the view's oldest.
    pub age: Duration,
}

/// Where the views stand against one target position ([`ViewsNow::standing`]).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Standing {
    /// Views that do not have every change up to the target yet and are waited for: every view in
    /// `incremental` mode, and with [`FullViews::Wait`] every view.
    pub behind: Vec<String>,
    /// Full-mode views their refresh slot defers, within the bound ([`FullViews::Defer`]).
    pub deferred: Vec<Deferral>,
    /// Full-mode views deferred for longer than the bound: the engine did not rebuild them in time.
    pub overdue: Vec<Deferral>,
}

impl Standing {
    /// Every view has the target, or is a full-mode view its slot defers within the bound.
    pub fn done(&self) -> bool {
        self.behind.is_empty() && self.overdue.is_empty()
    }

    /// One line per (view, target) of the full-mode views in `of`, against the engine's
    /// `interval` (e.g. `w_union_kinds@source: deferred 212 s of 600 s + stall, not compared at
    /// this check`). A view `specs` does not name gets one line without a target.
    pub fn lines(
        of: &[Deferral],
        specs: &[ViewSpec],
        interval: Duration,
        what: &str,
    ) -> Vec<String> {
        let mut out = Vec::new();
        for d in of {
            let at = |t: &str| {
                format!(
                    "{}{t}: deferred {} s of {} s + stall, {what}",
                    d.view,
                    d.age.as_secs(),
                    interval.as_secs()
                )
            };
            match specs.iter().find(|s| s.name == d.view) {
                Some(s) => out.extend(s.target_names().iter().map(|t| at(&format!("@{t}")))),
                None => out.push(at("")),
            }
        }
        out
    }
}

impl ViewsNow {
    /// A value that is missing is an error: read as 0 it would be a check that cannot fail.
    pub fn of(doc: &serde_json::Value) -> Result<ViewsNow> {
        let num = |v: &serde_json::Value, key: &str| {
            v[key]
                .as_u64()
                .with_context(|| format!("/stats has no number `{key}`"))
        };
        let read = match doc.get("read_position") {
            None => bail!("/stats has no `read_position`"),
            Some(serde_json::Value::Null) => None,
            Some(p) => Some(position_of(
                p.as_str().context("a read position that is no text")?,
            )?),
        };
        let mut views = BTreeMap::new();
        for (name, v) in doc["views"].as_object().context("/stats has no `views`")? {
            let last = match v.get("last_whole_view_refresh") {
                None => bail!("/stats has no `last_whole_view_refresh` for {name}"),
                Some(serde_json::Value::Null) => None,
                Some(l) => {
                    let why = l["reason"].as_str().context("a refresh without a reason")?;
                    Some((why.to_string(), num(l, "unix")?))
                }
            };
            let since = match v.get("since") {
                None => bail!("/stats has no `since` for {name}"),
                Some(serde_json::Value::Null) => None,
                Some(s) => {
                    let at = s["position"]
                        .as_str()
                        .context("a `since` without a position")?;
                    Some((position_of(at)?, num(s, "unix")?))
                }
            };
            let now = ViewNow {
                mode: v["mode"]
                    .as_str()
                    .with_context(|| format!("/stats has no `mode` for {name}"))?
                    .to_string(),
                whole_view_refreshes: num(v, "whole_view_refreshes")?,
                builds: num(v, "builds")?,
                rebuild_reasons: v["rebuild_reasons"]
                    .as_object()
                    .with_context(|| format!("/stats has no rebuild_reasons for {name}"))?
                    .iter()
                    .map(|(reason, count)| {
                        Ok((
                            reason.clone(),
                            count.as_u64().with_context(|| {
                                format!("/stats has a non-number rebuild reason {name}/{reason}")
                            })?,
                        ))
                    })
                    .collect::<Result<BTreeMap<_, _>>>()?,
                last_whole_view_refresh: last,
                ids_pending: num(v, "ids_pending")?,
                cascade_cached_rows: num(v, "cascade_cached_rows")?,
                since,
            };
            views.insert(name.clone(), now);
        }
        Ok(ViewsNow {
            batches_dropped: num(doc, "batches_dropped")?,
            read,
            views,
        })
    }

    /// Where every view stands against `target` at `now_unix`: one that holds nothing back has it
    /// once the engine has read past it, one that holds a change back has it once that change is
    /// past it. A full-mode view below it is, with [`FullViews::Defer`], deferred while the change
    /// has waited at most `hold` ([`SoakEngine::position_hold`]: one `LAZYVIEW_FULL_REFRESH_MS` for
    /// the slot and the engine's stall bound for the rebuild), and overdue after that.
    pub fn standing(
        &self,
        target: &Position,
        now_unix: u64,
        hold: Duration,
        full: FullViews,
    ) -> Standing {
        let mut out = Standing::default();
        let read = self.read.as_ref().is_some_and(|r| r >= target);
        for (key, v) in &self.views {
            let name = key
                .split_once('.')
                .map_or(key.as_str(), |(_, n)| n)
                .to_string();
            let at = match &v.since {
                None if read => continue,
                Some((p, _)) if p >= target => continue,
                None => {
                    out.behind.push(name);
                    continue;
                }
                Some((_, at)) => *at,
            };
            if full == FullViews::Wait || v.mode != "full" {
                out.behind.push(name);
                continue;
            }
            let age = Duration::from_secs(now_unix.saturating_sub(at));
            let d = Deferral { view: name, age };
            if age <= hold {
                out.deferred.push(d);
            } else {
                out.overdue.push(d);
            }
        }
        out
    }

    /// `None` until a flush listed the view.
    pub fn view(&self, db: &Db, view: &str) -> Option<&ViewNow> {
        self.views.get(&format!("{}.{view}", db.name))
    }
}

/// The resident memory of one engine process over its life, filled while it runs.
pub type RssSeries = Arc<Mutex<Vec<Sample>>>;

/// One engine of a run, from its start on.
#[derive(Debug, Clone)]
pub struct Life {
    pub began: Instant,
    /// `None` for an engine inside the test process, which has no memory of its own.
    pub rss: Option<RssSeries>,
    /// Its `LAZYVIEW_FULL_REFRESH_MS`: the report names the cadence its full-mode views rebuilt on.
    pub full_refresh: Duration,
}

/// What a soak needs of its engine, wherever that runs.
pub trait SoakEngine: Sized + Send + Sync {
    /// Whether it obeys the `LAZYVIEW_TEST_*` settings. A release build ignores them
    /// (`TEST_HOOKS_ON`, src/config.rs), so an event that needs one has to know.
    const TEST_HOOKS: bool;

    fn start(ctx: &Ctx, db: &Db, ov: &[(&str, &str)]) -> impl Future<Output = Result<Self>> + Send;
    fn log_path(&self) -> &Path;
    fn target_timeout(&self) -> Duration;
    /// The aggregate byte budget against which `Reading::lag_bytes_held` is compared.
    fn lag_hold_budget(&self) -> u64;
    /// `LAZYVIEW_FULL_REFRESH_MS` as the engine reads it: how often at most a view in `full` mode is
    /// rebuilt as a whole while its tables change.
    fn full_refresh_interval(&self) -> Duration;
    /// Errors when the engine has ended, with how it ended.
    fn check_alive(&mut self) -> Result<()>;
    fn reading(&mut self) -> impl Future<Output = Result<Reading>> + Send;
    fn views(&self) -> impl Future<Output = Result<ViewsNow>> + Send;
    /// The text of `/metrics`, empty for an engine without an endpoint.
    fn metrics_text(&mut self) -> impl Future<Output = Result<String>> + Send;
    /// `VmRSS` of the process the engine runs in, and that process's heap where it can be read.
    fn memory(&self) -> Result<(u64, Option<Heap>)>;
    fn life(&self) -> Life;
    fn stop(self) -> impl Future<Output = Result<()>> + Send;
    /// Like `kill -9`.
    fn crash(self) -> impl Future<Output = Result<()>> + Send;
    /// Waits until the engine is attached to the binlog stream again, with the rule of #346:
    /// `floor` is what a healthy engine is held to, and past it the wait goes on only while the
    /// stream loop publishes progress ([`ReattachProgress`]). Returns how long it took.
    fn wait_streaming(&mut self, floor: Duration) -> impl Future<Output = Result<Duration>> + Send;

    /// The longest a living engine with this configuration holds its reported and saved position
    /// still: [`engine_bounds::stall`] of `target_timeout` (one failed connect cycle and one
    /// timed-out statement), plus one `LAZYVIEW_FULL_REFRESH_MS`. A view in `full` mode holds both
    /// positions at its oldest change until its next refresh slot opens and that rebuild goes live
    /// (`Version::since`, src/engine/mod.rs), by design: with the suites' cadence of 0 the term is 0,
    /// with production's it is one interval (60 s; 600 s with #918, past the 393 s of the first term
    /// alone, so without it every catch-up after the writers stop would fail as a stall).
    fn position_hold(&self, target_timeout: Duration) -> Duration {
        engine_bounds::stall(target_timeout) + self.full_refresh_interval()
    }

    /// Waits until a reading satisfies `want`, and returns it. An engine that ended ends the wait; one
    /// that does not answer for a moment only spends the time.
    fn wait_for(
        &mut self,
        what: &str,
        timeout: Duration,
        mut want: impl FnMut(&Reading) -> bool + Send,
    ) -> impl Future<Output = Result<Reading>> + Send {
        async move {
            let began = Instant::now();
            loop {
                self.check_alive()?;
                let now = self.reading().await;
                if let Ok(r) = &now {
                    if want(r) {
                        return now;
                    }
                }
                ensure!(
                    began.elapsed() < timeout,
                    "timed out after {timeout:?} waiting for {what}: {now:?}, log {}",
                    self.log_path().display()
                );
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
    }

    /// Waits until the engine has applied what the source holds, `rounds` times. `floor` bounds an
    /// engine that stands still; one that gains goes on ([`CatchUp`], issue #248), and one that
    /// stands still longer than [`Self::position_hold`] fails.
    ///
    /// A round is over once every view has the source's position ([`ViewsNow::standing`], from a
    /// `/stats` hand-over made after the engine read past it), or, with [`FullViews::Defer`], every
    /// view but the full-mode views their refresh slot (or their whole read at a start) defers
    /// within that bound: those keep their oldest change in their own `since` by design, for up to
    /// one `LAZYVIEW_FULL_REFRESH_MS` and their rebuild, and the reported position no longer
    /// waits for them. One deferred past the bound fails the wait. Returns where the views stood
    /// when the last round ended: every view not in [`Standing::deferred`] is exact at that
    /// round's position. With [`FullViews::Wait`] the catch-up is the wait for their rebuild, and
    /// nothing is deferred.
    fn catch_up(
        &mut self,
        src: &mut Conn,
        floor: Duration,
        rounds: usize,
        full: FullViews,
    ) -> impl Future<Output = Result<Standing>> + Send {
        async move {
            let deadline = Instant::now() + floor;
            let stall = self.position_hold(
                self.target_timeout()
                    .max(engine_bounds::default_target_timeout()),
            );
            let mut last = Standing::default();
            for _ in 0..rounds.max(1) {
                let target = server_position(src).await?;
                let start = Instant::now();
                let left = deadline
                    .saturating_duration_since(start)
                    .max(Duration::from_millis(1));
                let mut rule = CatchUp::new(start, left, stall);
                loop {
                    self.check_alive()?;
                    let now = self.reading().await;
                    let applied = now.as_ref().ok().and_then(|r| r.applied.as_ref());
                    // The reported position is the engine's floor, which does not wait for what a
                    // maintained full-mode view defers to its refresh slot (nor for its whole read
                    // at a start): past the target it ends no round by itself. The round is over
                    // once a `/stats` hand-over made after the engine read past the target shows
                    // every view with it, or, with [`FullViews::Defer`], deferred within the bound.
                    // The hand-over is what makes the view list whole: an engine that has not
                    // handed any over shows no view, and an empty list is not "every view".
                    let passed = applied.is_some_and(|p| *p >= target);
                    if passed || full == FullViews::Defer {
                        // An engine that does not answer `/stats` for a moment only spends the time.
                        if let Ok(views) = self.views().await {
                            let st = views.standing(&target, unix_now(), stall, full);
                            ensure!(
                                st.overdue.is_empty(),
                                "not caught up to {target}: a full-mode view was not rebuilt within \
                                 its slot and the stall bound ({stall:?}): {}, log {}",
                                Standing::lines(
                                    &st.overdue,
                                    &[],
                                    self.full_refresh_interval(),
                                    "past the bound"
                                )
                                .join("; "),
                                self.log_path().display()
                            );
                            if st.done() && views.read.as_ref().is_some_and(|r| *r >= target) {
                                last = st;
                                break;
                            }
                        }
                    }
                    if let CatchUpVerdict::Failed(why) = rule.sample(Instant::now(), applied) {
                        bail!(
                            "not caught up to {target}: {now:?}, log {}\n{why}",
                            self.log_path().display()
                        );
                    }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            }
            Ok(last)
        }
    }
}

impl SoakEngine for Engine {
    const TEST_HOOKS: bool = true;

    async fn start(ctx: &Ctx, db: &Db, ov: &[(&str, &str)]) -> Result<Engine> {
        ctx.start_engine_as_service(db, ov)
    }

    fn log_path(&self) -> &Path {
        &self.log_path
    }

    fn target_timeout(&self) -> Duration {
        self.cfg.target_timeout
    }

    fn lag_hold_budget(&self) -> u64 {
        self.cfg.mem.lag_hold_bytes as u64
    }

    fn full_refresh_interval(&self) -> Duration {
        self.cfg.full_refresh_interval
    }

    fn check_alive(&mut self) -> Result<()> {
        Engine::check_alive(self)
    }

    async fn reading(&mut self) -> Result<Reading> {
        let g = &self.metrics.gauges;
        Ok(Reading {
            counters: self.metrics.snapshot(),
            applied: self.metrics.applied(),
            inflight_rows: self.metrics.inflight_rows_value(),
            lag_bytes_held: Metrics::get(&g.lag_bytes_held),
            streaming: g.streaming.load(Ordering::Relaxed) == 1,
        })
    }

    /// Waits, at most 5 s, for what the engine has flushed up to now, like [`Engine::view_stats`].
    async fn views(&self) -> Result<ViewsNow> {
        let reg = self.metrics.view_stats.clone();
        let sent = reg.sent();
        wait_until(
            "/stats to be up to date",
            Duration::from_secs(5),
            || async { Ok(reg.includes(sent)) },
        )
        .await
        .ok();
        ViewsNow::of(&reg.snapshot().to_json())
    }

    async fn metrics_text(&mut self) -> Result<String> {
        if self.cfg.health_addr.is_none() {
            return Ok(String::new());
        }
        let addr = self.wait_health_addr().await?;
        let (status, body) = http_get(&addr, "/metrics").await?;
        ensure!(status == 200, "/metrics answered {status}");
        Ok(body)
    }

    fn memory(&self) -> Result<(u64, Option<Heap>)> {
        Ok((vm_rss_kib()?, Heap::now()))
    }

    fn life(&self) -> Life {
        Life {
            began: Instant::now(),
            rss: None,
            full_refresh: self.cfg.full_refresh_interval,
        }
    }

    async fn stop(self) -> Result<()> {
        Engine::stop(self).await
    }

    async fn crash(self) -> Result<()> {
        Engine::crash(self).await
    }

    async fn wait_streaming(&mut self, floor: Duration) -> Result<Duration> {
        self.wait_streaming_progressive(floor).await
    }
}

/// The binary of a soak with `LAZYVIEW_TEST_SOAK_ENGINE=process`.
pub struct Shipped {
    proc: EngineProc,
    /// What the process runs with, read by the engine's own parser from what it was given.
    cfg: Config,
    rss: RssSeries,
}

/// The switch, and what `--version` has to print behind the program's name: a run that measured another
/// build than the one it is the gate of would be worth nothing.
pub const ENGINE_ENV: &str = "LAZYVIEW_TEST_SOAK_ENGINE";
const VERSION_ENV: &str = "LAZYVIEW_TEST_SOAK_ENGINE_VERSION";

impl Shipped {
    /// `None` when the run keeps its engine inside the test process, else the version of the binary,
    /// which has to be named and has to be the expected one.
    pub fn version() -> Result<Option<String>> {
        match std::env::var(ENGINE_ENV).as_deref() {
            Err(_) | Ok("") => return Ok(None),
            Ok("process") => {}
            Ok(v) => bail!("{ENGINE_ENV}={v}: only `process` is known"),
        }
        let env = |k: &str| {
            std::env::var(k)
                .ok()
                .filter(|v| !v.trim().is_empty())
                .with_context(|| format!("{ENGINE_ENV}=process needs {k}"))
        };
        let (bin, expected) = (env(BIN_ENV)?, env(VERSION_ENV)?);
        let out = std::process::Command::new(bin.trim())
            .arg("--version")
            .output()
            .with_context(|| format!("run {bin} --version"))?;
        let said = String::from_utf8_lossy(&out.stdout).trim().to_string();
        ensure!(
            said == format!("lazyview {}", expected.trim()),
            "{bin} says {said:?}, but this run is about version {expected}"
        );
        Ok(Some(said))
    }

    pub fn pid(&self) -> u32 {
        self.proc.pid()
    }

    async fn scrape(&mut self) -> Result<Scraped> {
        match self.proc.scrape().await {
            Ok(s) => Ok(s),
            // Why it does not answer is the news when the process is gone.
            Err(e) => Err(SoakEngine::check_alive(self).err().unwrap_or(e)),
        }
    }
}

/// The counters the soak reads, each of which has to be there.
fn counters_of(s: &Scraped) -> Result<Snapshot> {
    macro_rules! read {
        ($($name:ident),* $(,)?) => {
            Snapshot {
                $($name: s.need(concat!(stringify!($name), "_total"))? as u64,)*
                ..Default::default()
            }
        };
    }
    Ok(read!(
        flushes,
        full_rebuilds,
        refresh_errors,
        plans_timed_out,
        binlog_backpressure,
        lag_over_budget,
        target_catchups,
        supervisor_zombie_kills,
        definition_reloads,
        src_heals,
    ))
}

/// A [`Reading`] out of `/metrics`.
pub fn reading_of(s: &Scraped) -> Result<Reading> {
    Ok(Reading {
        counters: counters_of(s)?,
        applied: s.applied_position(),
        inflight_rows: s.need("inflight_rows")? as u64,
        lag_bytes_held: s.need("lag_bytes_held")? as u64,
        streaming: s.need("streaming")? == 1.0,
    })
}

impl SoakEngine for Shipped {
    const TEST_HOOKS: bool = false;

    async fn start(ctx: &Ctx, db: &Db, ov: &[(&str, &str)]) -> Result<Shipped> {
        let mut proc = EngineProc::start_service(ctx, db, ov).await?;
        let cfg = proc.config()?;
        let rss = proc.start_sampler(RSS_EVERY);
        Ok(Shipped { proc, cfg, rss })
    }

    fn log_path(&self) -> &Path {
        &self.proc.log_path
    }

    fn target_timeout(&self) -> Duration {
        self.cfg.target_timeout
    }

    fn lag_hold_budget(&self) -> u64 {
        self.cfg.mem.lag_hold_bytes as u64
    }

    fn full_refresh_interval(&self) -> Duration {
        self.cfg.full_refresh_interval
    }

    fn check_alive(&mut self) -> Result<()> {
        match self.proc.try_exit()? {
            None => Ok(()),
            Some(status) => bail!(
                "engine {} ended by itself: {status}; the end of its log {}:\n{}",
                self.proc.label,
                self.proc.log_path.display(),
                self.proc.log_tail(20)
            ),
        }
    }

    async fn reading(&mut self) -> Result<Reading> {
        reading_of(&self.scrape().await?)
    }

    /// The engine publishes `/stats` a moment after a flush, and nothing outside says when. The counts
    /// only grow, so what one check misses the next one reads.
    async fn views(&self) -> Result<ViewsNow> {
        let (status, body) = self.proc.get("/stats", true).await?;
        ensure!(status == 200, "/stats answered {status}");
        ViewsNow::of(&serde_json::from_str(&body).context("/stats is not JSON")?)
    }

    async fn metrics_text(&mut self) -> Result<String> {
        let (status, body) = self.proc.get("/metrics", true).await?;
        ensure!(status == 200, "/metrics answered {status}");
        Ok(body)
    }

    fn memory(&self) -> Result<(u64, Option<Heap>)> {
        Ok((engineproc::read_proc(self.proc.pid())?.rss_kib, None))
    }

    fn life(&self) -> Life {
        Life {
            began: self.proc.spawned_at,
            rss: Some(self.rss.clone()),
            full_refresh: self.cfg.full_refresh_interval,
        }
    }

    /// As a deployment does it, with the time the in-process engine gets.
    async fn stop(mut self) -> Result<()> {
        self.check_alive()?;
        self.proc.send(Signal::Term)?;
        let status = self.ended(Duration::from_secs(60)).await?;
        ensure!(
            status.success(),
            "engine {} was asked to stop and ended with {status}:\n{}",
            self.proc.label,
            self.proc.log_tail(20)
        );
        Ok(())
    }

    async fn crash(mut self) -> Result<()> {
        self.check_alive()?;
        self.proc.kill_now()?;
        self.ended(Duration::from_secs(30)).await.map(|_| ())
    }

    /// [`Engine::wait_streaming_progressive`] over what the process publishes: the witnesses come
    /// from `/metrics` and from its log, the bounds are the same. A scrape that gets no answer
    /// changes no witness, so a moment without an endpoint is neither progress nor the end.
    async fn wait_streaming(&mut self, floor: Duration) -> Result<Duration> {
        let start = Instant::now();
        let stall = engine_bounds::stall(self.target_timeout());
        let mut rule = ReattachProgress::new(start, floor, stall);
        let mut rd = ReattachReader::new(self.proc.log_path.clone());
        let mut sig = ReattachSig::default();
        loop {
            self.check_alive()?;
            if let Ok(s) = self.scrape().await {
                sig.streaming = s.need("streaming")? == 1.0;
                sig.rounds = ["transient", "closed", "silence", "undecodable"]
                    .iter()
                    .map(|why| s.counter(&format!("stream_reconnect_{why}")))
                    .sum();
                sig.applied = s.applied_position();
            }
            sig.statements = rd.lines();
            if sig.streaming {
                let elapsed = start.elapsed();
                if elapsed > rule.floor() {
                    eprintln!(
                        "streaming-wait measure [{}]: attached in {elapsed:?} past the {:?} floor \
                         — {} progress tick(s), at {} stream round(s) and {} re-attach line(s) \
                         since this wait began (#346: what re-attaching costs this engine)",
                        self.proc.label,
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
                    "engine {} never streamed again: {why} (at {} stream round(s), {} re-attach \
                     line(s) since this wait began, applied {:?}) — log {}",
                    self.proc.label,
                    sig.rounds,
                    sig.statements,
                    sig.applied.map(|p| p.to_string()),
                    self.proc.log_path.display(),
                );
            }
            tokio::time::sleep(HARNESS_POLL).await;
        }
    }
}

impl Shipped {
    async fn ended(&mut self, timeout: Duration) -> Result<std::process::ExitStatus> {
        let began = Instant::now();
        loop {
            if let Some(status) = self.proc.try_exit()? {
                return Ok(status);
            }
            ensure!(
                began.elapsed() < timeout,
                "engine {} still runs {timeout:?} after the signal:\n{}",
                self.proc.label,
                self.proc.log_tail(20)
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}
