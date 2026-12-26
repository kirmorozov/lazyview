// ------------------------------------------------------------------------------------ metrics

use std::fmt::Write as _;

use crate::metrics::Metrics;

use super::{evaluate, Observed, Probe, ReadyOpts, Settings};

fn escape_label(v: &str) -> String {
    v.replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

pub(super) fn prometheus(m: &Metrics, o: &Observed, s: &Settings) -> String {
    let mut out = String::new();
    for (name, v) in m.counters() {
        let _ = writeln!(
            out,
            "# TYPE lazyview_{name}_total counter\nlazyview_{name}_total {v}"
        );
    }
    let alive = evaluate(Probe::Live, o, s, ReadyOpts::default()).ok;
    let ready = evaluate(Probe::Ready, o, s, ReadyOpts::default()).ok;
    let b = |v: bool| v as u64;
    let mut gauges = vec![
        ("views", "View definitions loaded.", o.views),
        (
            "views_ready",
            "Views with a live, error-free version.",
            o.views_ready,
        ),
        (
            "views_building",
            "Views with a version building in the background.",
            o.views_building,
        ),
        (
            "views_error",
            "Views in error state (see _lazyview_state.last_error).",
            o.views_error,
        ),
        (
            "streaming",
            "1 while connected to the binlog stream.",
            b(o.streaming),
        ),
        (
            "standby",
            "1 while waiting for another instance's lock on the schema (hot standby).",
            b(o.standby),
        ),
        (
            "starting",
            "1 until the binlog stream is first connected.",
            b(o.starting),
        ),
        ("alive", "1 while /livez passes.", b(alive)),
        (
            "ready",
            "1 while plain /readyz passes (not on hot standby or while a view builds its first version).",
            b(ready),
        ),
        (
            "heartbeat_age_seconds",
            "Seconds since the engine loop last reported progress.",
            o.heartbeat_age(),
        ),
        (
            "liveness_limit_seconds",
            "Heartbeat age at which /livez fails (larger while booting).",
            o.stall_limit(s),
        ),
        (
            "binlog_disconnected_seconds",
            "Seconds an instance that streamed before has been without a connected binlog stream (0 while streaming, on standby and before the first connect).",
            o.disconnected_for(),
        ),
    ];
    if o.applied_changed > 0 {
        gauges.push((
            "applied_position_age_seconds",
            "Seconds since the applied binlog position last changed (also grows while the source is idle).",
            o.now.saturating_sub(o.applied_changed),
        ));
    }
    for (name, help, v) in gauges {
        let _ = writeln!(
            out,
            "# HELP lazyview_{name} {help}\n# TYPE lazyview_{name} gauge\nlazyview_{name} {v}"
        );
    }
    let _ = writeln!(
        out,
        "# HELP lazyview_inflight_rows Rows read from the sources and not yet written to every target (concurrent refreshes).\n# TYPE lazyview_inflight_rows gauge\nlazyview_inflight_rows {}",
        m.inflight_rows_value()
    );
    // #593: the build/swap population the write-pool gauge never sees. A build fills its shadow
    // table and a swap renames a table on connections of their own, so while they run the write
    // pool can read empty and yet the instance IS writing to a target; this is the number the
    // at-rest proof of the chaos scenarios (#581) now requires beside the pool gauge, and what an
    // operator reads to see what the build is writing right now. One hold per build/swap phase,
    // never per row (`Metrics::hold_build_writes`).
    let _ = writeln!(
        out,
        "# HELP lazyview_build_writes_in_flight Build and swap write phases in flight: 1 per build filling its shadow table or swap renaming a table on a target (their statements run on connections of their own and hold no supervisor write permit, so lazyview_supervisor_inflight does not see them; #593).\n# TYPE lazyview_build_writes_in_flight gauge\nlazyview_build_writes_in_flight {}",
        m.build_writes_in_flight()
    );
    let _ = writeln!(
        out,
        "# HELP lazyview_lag_bytes_held Estimated bytes of the keys kept for targets that are behind; compare it with the derived lag budget; the bound that acts is per target (lazyview_lag_keys_dropped counts the behind targets whose kept key sets were shed, so the streamed catch-up build fills the view instead; lazyview_lag_targets_released counts the behind targets released when even that build never landed and the reported position stopped waiting for them. Neither holds the binlog reader: only a building version over its byte budget does, and that wait is the build budget's, not a lagging target's).\n# TYPE lazyview_lag_bytes_held gauge\nlazyview_lag_bytes_held {}",
        Metrics::get(&m.gauges.lag_bytes_held)
    );
    // The PostgreSQL source's slot, as its own walsender session sees it (PR S2i). Both are written
    // by the flush pass from the two positions that session already holds — the server's last
    // reported `wal_end` and the position last sent as durable — so neither is a copy an earlier
    // pass computed about itself (#599's rule) and reading `/metrics` asks the server nothing. A
    // MySQL instance has no slot, so both of its numbers are the `0` they start at.
    let _ = writeln!(
        out,
        "# HELP lazyview_pg_flush_lsn The WAL position this instance last told its PostgreSQL source \
         was durable — the flush of the walsender status update, which the server records as its \
         replication slot's confirmed_flush_lsn, so it is where this instance resumes from after a \
         restart. It moves only when a flush lands. 0 before the first acknowledged commit of a \
         stream, and on a MySQL source, which has no slot.\n\
         # TYPE lazyview_pg_flush_lsn gauge\n\
         lazyview_pg_flush_lsn {}",
        Metrics::get(&m.gauges.pg_flush_lsn)
    );
    let _ = writeln!(
        out,
        "# HELP lazyview_pg_slot_lag_bytes How far this instance's slot trails its server: the \
         server's own WAL position, as the last message on the stream carried it, minus \
         lazyview_pg_flush_lsn — the WAL this instance has not drained, which is the half a slow \
         consumer, a stalled target or a paused process owns. A number that only grows means this \
         stream is the slow part; the server bounds a slot's reserved WAL with max_slot_wal_keep_size \
         and invalidates the slot, and the resume point with it, when that bound is exceeded (the \
         engine warns once on the way past it and once on the way back under, naming the size — \
         compare this number with it). What keeps it down is this instance draining its stream: \
         lazyview_supervisor_* and lazyview_inflight_rows say whether the writes are the slow part. \
         0 until both positions are known — this instance's first acknowledged commit and the \
         server's first reported position — and on a MySQL source; before that there is no resume \
         point to be behind, and publishing the server's whole WAL end would be a false alarm on \
         every fresh instance.\n\
         # TYPE lazyview_pg_slot_lag_bytes gauge\n\
         lazyview_pg_slot_lag_bytes {}",
        Metrics::get(&m.gauges.pg_slot_lag_bytes)
    );
    // What the unresolved XA transactions keep, and what a whole-view read charged against the same
    // pot, are the shared `xa` kind of `lazyview_bytes_held` below (`crate::metrics::xa_held_gauge`,
    // review R-7.2 / #599): no hand-written gauge for this bound, and no value of it that is a copy
    // somebody computed. What the bound gave up stays a pair of counters (`xa_rows_dropped`,
    // `xa_txn_shed`).
    // Per connection pool of the refresh supervisor (src/supervisor.rs). Every pool's `values()`
    // has the same shape, so the names come from the first one and the values line up by position;
    // a gauge a pool does not maintain is `None` there and gets no series at all — a `0` for a
    // number nobody measured would be a lie on the endpoint (`PoolGauges::values`, #786).
    let pools = m.pool_gauges();
    if let Some(first) = pools.first() {
        for (k, (name, help, _)) in first.values().into_iter().enumerate() {
            let lines: Vec<String> = pools
                .iter()
                .filter_map(|p| {
                    let v = p.values()[k].2?;
                    Some(format!(
                        "lazyview_supervisor_{}{{pool=\"{}\",endpoint=\"{}\"}} {v}",
                        name,
                        escape_label(&p.pool),
                        escape_label(&p.endpoint),
                    ))
                })
                .collect();
            if lines.is_empty() {
                continue;
            }
            let _ = writeln!(
                out,
                "# HELP lazyview_supervisor_{name} {help}\n# TYPE lazyview_supervisor_{name} gauge"
            );
            for l in lines {
                let _ = writeln!(out, "{l}");
            }
        }
    }
    // Every bounded buffer of the engine, one `kind` per buffer (`crate::metrics::HeldGauge`,
    // review R-7.2 / issue #599): the bytes it holds, the decisions its byte budget made, and the
    // budget it is held to. The first two are loaded from the counter the bound itself maintains,
    // at the moment this text is built — never from a copy an earlier pass computed about itself,
    // which is exactly the shape that let #599 report rows in flight on a provably idle engine.
    // The reading of the `cascade` row, and what to compare it with, is the `HeldGauge` doc's
    // operator section and `Config::mem.cascade_hold_bytes`.
    let held = crate::metrics::held_gauges();
    if !held.is_empty() {
        let _ = writeln!(
            out,
            "# HELP lazyview_bytes_held Estimated bytes one bounded buffer of the engine holds, by kind, loaded from the counter the bound itself maintains. For cascade the ceiling is ONE process-wide pot every view and live version draws from (Config's cascade_hold_bytes and the module docs of lazyview::mem), so this sum sits at that budget, not above it; a sum pinned at the budget while lazyview_budget_decisions_total rises means views are being turned away from keeping rows.\n# TYPE lazyview_bytes_held gauge"
        );
        for g in &held {
            let _ = writeln!(
                out,
                "lazyview_bytes_held{{kind=\"{}\"}} {}",
                escape_label(g.kind()),
                g.held()
            );
        }
        let _ = writeln!(
            out,
            "# HELP lazyview_budget_decisions_total Times a byte budget made a decision for one of the engine's bounded buffers, by kind: a keep it refused (the rows were never kept, the route latched as a gap) or a repair it cost (a parent change on such a route paying the bounded name read or the whole-view refresh rather than the map). One per decision, never per binlog event: a rate here is the bound doing its work, and it is the counter to read next to lazyview_bytes_held.\n# TYPE lazyview_budget_decisions_total counter"
        );
        for g in &held {
            let _ = writeln!(
                out,
                "lazyview_budget_decisions_total{{kind=\"{}\"}} {}",
                escape_label(g.kind()),
                g.decisions()
            );
        }
        let _ = writeln!(
            out,
            "# HELP lazyview_bytes_budget_bytes The byte budget this kind is held to, as the engine's startup resolved it from the process's memory total (lazyview::mem). For cascade it is ONE process-wide pot (U/8: the memory total less its reserve, over 8) that every view and live version draws from: lazyview_bytes_held for the same kind is the sum of them all and sits at this number (plus one entry, nothing is evicted) once the pot is full, never at a multiple of it.\n# TYPE lazyview_bytes_budget_bytes gauge"
        );
        for g in &held {
            let _ = writeln!(
                out,
                "lazyview_bytes_budget_bytes{{kind=\"{}\"}} {}",
                escape_label(g.kind()),
                g.budget()
            );
        }
    }
    // Per target the engine has reported down at least once (Part B, pg targets): 1 while none of
    // its writes land — the changes are buffered for it and retried at the connect backoff — and 0
    // once the owed set was written. The entry stays after the recovery so that "never down" and
    // "was down" are told apart without a history query. The error CLASSES of the failed writes are
    // the `lazyview_target_write_err_*_total` counters above.
    let targets = m.target_states();
    if !targets.is_empty() {
        let _ = writeln!(
            out,
            "# HELP lazyview_target_down 1 while no write to this target lands (its changes are buffered and retried); 0 once it answered and its owed rows were written.\n# TYPE lazyview_target_down gauge"
        );
        for (name, g) in &targets {
            let _ = writeln!(
                out,
                "lazyview_target_down{{target=\"{}\"}} {}",
                escape_label(name),
                g.down as u64
            );
        }
    }
    // One series per configured read endpoint: consecutive asks whose server answered that the
    // needed position was not reached. The entry remains at zero after recovery, so a scrape can
    // distinguish "never refused" from "recovered". Alert on this rising while the view is not
    // catching up; a stuck applier never takes down a working materialization by itself (#591).
    let read_endpoints = m.read_endpoints();
    if !read_endpoints.is_empty() {
        let _ = writeln!(
            out,
            "# HELP lazyview_read_refused Consecutive read-endpoint asks refused at LAZYVIEW_READ_MAX_LAG_MS since the last answered ask; 0 after recovery. A stuck applier is a degraded deployment: alert on this rising while the materialization is not catching up; never stop a working materialization because a replica fell behind.\n# TYPE lazyview_read_refused gauge"
        );
        for (endpoint, refused) in read_endpoints {
            let _ = writeln!(
                out,
                "lazyview_read_refused{{endpoint=\"{}\"}} {}",
                escape_label(&endpoint),
                refused
            );
        }
    }
    if let Some(p) = m.applied() {
        let _ = writeln!(
            out,
            "# HELP lazyview_applied_binlog_pos Binlog position every change before which is in every incrementally kept view (and the resume point follows); a full-mode view may defer changes before it until its next refresh (its /stats since), and every start rebuilds it from a whole read.\n# TYPE lazyview_applied_binlog_pos gauge\nlazyview_applied_binlog_pos{{file=\"{}\"}} {}",
            escape_label(&p.file),
            p.pos
        );
    }
    if let Some(p) = m.views_applied() {
        let _ = writeln!(
            out,
            "# HELP lazyview_views_applied_binlog_pos Binlog position every change before which is in every view, full-mode views included (their deferred changes hold it).\n# TYPE lazyview_views_applied_binlog_pos gauge\nlazyview_views_applied_binlog_pos{{file=\"{}\"}} {}",
            escape_label(&p.file),
            p.pos
        );
    }
    // Per view (label `view`, see src/stats.rs).
    m.view_stats
        .snapshot()
        .write_prometheus(&mut out, escape_label);
    let _ = writeln!(
        out,
        "# HELP lazyview_build_info lazyview version.\n# TYPE lazyview_build_info gauge\nlazyview_build_info{{version=\"{}\"}} 1",
        env!("CARGO_PKG_VERSION")
    );
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::binlog::Position;
    use crate::health::tests::{booting, healthy, standby, NOW};

    #[test]
    fn prometheus_output() {
        let m = Metrics::default();
        Metrics::set(&m.gauges.views, 2);
        Metrics::set(&m.gauges.views_ready, 2);
        // The PostgreSQL slot's two numbers (PR S2i), set here because the interesting property is
        // that the render shows what the atomics hold: the flush pass writes these two, nothing else
        // does, and an instance with no PostgreSQL source (any MySQL one) leaves both at 0 — the
        // standby render below asserts that half.
        Metrics::set(&m.gauges.pg_flush_lsn, 65536);
        Metrics::set(&m.gauges.pg_slot_lag_bytes, 512);
        m.set_applied(Position {
            file: "bin\"log.000001".into(),
            pos: 42,
        });
        let o = Observed {
            views: 2,
            views_ready: 2,
            ..healthy()
        };
        let pool = std::sync::Arc::new(crate::metrics::PoolGauges::new("write", "an\"x"));
        Metrics::set(&pool.max, 4);
        Metrics::set_f64(&pool.limit, 4.0);
        m.register_pool(pool);
        let text = prometheus(&m, &o, &Settings::default());
        assert!(
            text.contains("lazyview_supervisor_max{pool=\"write\",endpoint=\"an\\\"x\"} 4"),
            "{text}"
        );
        assert!(text.contains("lazyview_inflight_rows 0"), "{text}");
        for line in text.lines().filter(|l| !l.starts_with('#')) {
            let (name, value) = line.rsplit_once(' ').unwrap();
            assert!(name.starts_with("lazyview_"), "{line}");
            assert!(value.parse::<f64>().is_ok(), "{line}");
        }
        for want in [
            "lazyview_events_total 0",
            "lazyview_views 2",
            "lazyview_streaming 1",
            "lazyview_standby 0",
            "lazyview_starting 0",
            "lazyview_alive 1",
            "lazyview_ready 1",
            "lazyview_heartbeat_age_seconds 1",
            "lazyview_liveness_limit_seconds 120",
            "lazyview_binlog_disconnected_seconds 0",
            "lazyview_applied_position_age_seconds 2",
            "lazyview_pg_flush_lsn 65536",
            "lazyview_pg_slot_lag_bytes 512",
            "# TYPE lazyview_pg_slot_lag_bytes gauge",
            "lazyview_applied_binlog_pos{file=\"bin\\\"log.000001\"} 42",
            "# TYPE lazyview_ready gauge",
        ] {
            assert!(
                text.lines().any(|l| l == want),
                "missing {want:?} in\n{text}"
            );
        }
        assert!(text.contains(&format!(
            "lazyview_build_info{{version=\"{}\"}} 1",
            env!("CARGO_PKG_VERSION")
        )));
        // a standby that has been waiting for 10 minutes is not "disconnected"
        let waiting = Observed {
            since: NOW - 600,
            ..standby()
        };
        let text = prometheus(&Metrics::default(), &waiting, &Settings::default());
        for want in [
            "lazyview_ready 0",
            "lazyview_standby 1",
            "lazyview_binlog_disconnected_seconds 0",
            // No PostgreSQL source, no slot: both stay at the 0 they start at, and are rendered as
            // such rather than being left out of the text (a scrape must be able to ask either way).
            "lazyview_pg_flush_lsn 0",
            "lazyview_pg_slot_lag_bytes 0",
        ] {
            assert!(
                text.lines().any(|l| l == want),
                "missing {want:?} in\n{text}"
            );
        }
        assert!(!text.contains("applied_position_age"), "{text}");
        let text = prometheus(&Metrics::default(), &booting(), &Settings::default());
        assert!(
            text.contains("lazyview_liveness_limit_seconds 900\n"),
            "{text}"
        );
    }

    /// #593: the build/swap gauge renders what the guards hold NOW — `0` on an idle instance (an
    /// absent series would let a scrape read rest for a build that is writing), the live count
    /// while phases are held, and the count that is left when one releases. The guard, not the
    /// render, owns the arithmetic: a phase that dies mid-write releases with its holder, which is
    /// the same single-writer shape #599 established for `lazyview_inflight_rows`.
    #[test]
    fn prometheus_build_writes_gauge_follows_the_holds() {
        let m = std::sync::Arc::new(Metrics::default());
        let render = || prometheus(&m, &healthy(), &Settings::default());
        assert!(
            render().contains("lazyview_build_writes_in_flight 0\n"),
            "an idle instance must publish the gauge as 0: {}",
            render()
        );
        let _phase = m.hold_build_writes();
        let also = m.hold_build_writes();
        assert!(
            render().contains("lazyview_build_writes_in_flight 2\n"),
            "two phases in flight must read 2: {}",
            render()
        );
        drop(also);
        assert!(
            render().contains("lazyview_build_writes_in_flight 1\n"),
            "the released phase must leave the other counted: {}",
            render()
        );
        // The guard's own drop is the way out; a phase that ends by leaving scope releases too.
        {
            let _scoped = m.hold_build_writes();
            assert_eq!(m.build_writes_in_flight(), 2);
        }
        assert_eq!(m.build_writes_in_flight(), 1);
        drop(_phase);
        assert_eq!(m.build_writes_in_flight(), 0);
    }

    /// #591: the read endpoint's consecutive-refusal gauge is labeled by endpoint, follows the
    /// streak, and remains visible at zero after recovery.
    #[test]
    fn read_endpoint_refusals_render_and_reset() {
        let m = Metrics::default();
        let refused = m.read_endpoint("reader:3306");
        assert!(refused.refused());
        assert!(!refused.refused());
        let text = prometheus(&m, &healthy(), &Settings::default());
        assert!(
            text.contains("lazyview_read_refused{endpoint=\"reader:3306\"} 2"),
            "{text}"
        );
        assert!(refused.answered().is_some());
        let text = prometheus(&m, &healthy(), &Settings::default());
        assert!(
            text.contains("lazyview_read_refused{endpoint=\"reader:3306\"} 0"),
            "{text}"
        );
    }

    /// Every kind reaches the text an operator scrapes, and each on its own row (review R-7.2): a
    /// kind that counts but never renders is decoration, so this asserts the rows and the numbers of
    /// two kinds charged differently — and that the number is what the counter holds *now*, not a
    /// copy some earlier pass remembered (the property #599 was filed for, visible in the text).
    #[test]
    fn held_kinds_render_their_own_rows() {
        let m = Metrics::default();
        let a = crate::metrics::held_gauge("render_cascade_like");
        let b = crate::metrics::held_gauge("render_other_like");
        a.charge(700);
        a.decide_n(3);
        a.set_budget(4096);
        b.set_budget(8192);
        let text = prometheus(&m, &healthy(), &Settings::default());
        for want in [
            "lazyview_bytes_held{kind=\"render_cascade_like\"} 700",
            "lazyview_bytes_held{kind=\"render_other_like\"} 0",
            "lazyview_budget_decisions_total{kind=\"render_cascade_like\"} 3",
            "lazyview_budget_decisions_total{kind=\"render_other_like\"} 0",
            "lazyview_bytes_budget_bytes{kind=\"render_cascade_like\"} 4096",
            "lazyview_bytes_budget_bytes{kind=\"render_other_like\"} 8192",
            "# TYPE lazyview_bytes_held gauge",
        ] {
            assert!(
                text.lines().any(|l| l == want),
                "missing {want:?} in\n{text}"
            );
        }
        a.charge(100);
        let text = prometheus(&m, &healthy(), &Settings::default());
        assert!(
            text.contains("lazyview_bytes_held{kind=\"render_cascade_like\"} 800"),
            "the text follows the counter, not a remembered copy:\n{text}"
        );
    }
}
