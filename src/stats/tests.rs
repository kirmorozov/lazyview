use super::*;
use crate::accumulate::{RebuildReason, RebuildReasons};
use crate::datum::{Datum, Key};

fn ints(v: &[i64]) -> UnitSet {
    let mut s = UnitSet::default();
    for &i in v {
        s.insert_int(i);
    }
    s
}

fn keys(v: &[(&str, i64)]) -> UnitSet {
    let mut s = UnitSet::default();
    for (a, b) in v {
        s.insert(Key::from([
            Datum::Bytes(a.as_bytes().to_vec()),
            Datum::Int(*b),
        ]));
    }
    s
}

fn fold(view: &str, tally: Tally, flush: Flush, pending: u64) -> Fold {
    Fold {
        view: view.into(),
        mode: "incremental",
        tally,
        flush,
        pending,
        cascade_cached_rows: 0,
        cascade_cached_bytes: 0,
        refresh_failures: 0,
        source_lag_seconds: 0,
        since: None,
        // The tests below count rows and flushes, not the index records of the view.
        failed_indexes: Arc::default(),
        pending_indexes: Arc::default(),
        built_indexes: Arc::default(),
        covered_keys: Arc::default(),
    }
}

/// The replay position a batch is handed over at.
fn read(at: u64) -> Position {
    Position {
        file: "binlog.000004".into(),
        pos: at,
    }
}

/// Marks `ids` into `buffer` as the binlog loop does.
fn mark(t: &mut Tally, buffer: &mut UnitSet, ids: &[i64]) {
    for &i in ids {
        let new = !buffer.contains(&[Datum::Int(i)]);
        buffer.insert_int(i);
        t.id(new);
    }
}

#[test]
fn tally_counts_marks_and_absorbed() {
    let mut t = Tally::default();
    let mut buf = UnitSet::default();
    mark(&mut t, &mut buf, &[1, 2, 1, 1, 3, 2]);
    t.row(false);
    t.row(true);
    t.image(true);
    t.image(false);
    // The gap window's whole-view fallback is a fact the feed records directly (there is no
    // tally method for it: `ViewDirty::mark_all_gap` counts it where the cache lives), so it is
    // set here the same way and the assertion below is that `add` carries it like the rest.
    t.cascade_gap_mark_all += 2;
    assert_eq!(
        t,
        Tally {
            rows: 2,
            rows_skipped: 1,
            ids_marked: 6,
            ids_absorbed: 3,
            images_marked: 2,
            images_absorbed: 1,
            cascade_rows: 0,
            cascade_gaps: 0,
            xa_unknown_commits: 0,
            cascade_short_images: 0,
            cascade_budget_decisions: 0,
            cascade_gap_mark_all: 2,
        }
    );
    assert_eq!(buf.len(), 3);
    let mut sum = Tally::default();
    sum.add(&t);
    sum.add(&t);
    assert_eq!(sum.ids_marked, 12);
    assert_eq!(sum.ids_absorbed, 6);
    assert_eq!(
        sum.cascade_gap_mark_all, 4,
        "`add` sums the gap fallbacks too"
    );
}

#[test]
fn rows_split_upserts_into_inserted_and_updated() {
    let mut r = Rows::default();
    r.applied(&Applied {
        units_changed: 2,
        deleted: 1,
        inserted: 5,
        updated: 3,
        unchanged: 7,
    });
    assert_eq!(
        r,
        Rows {
            inserted: 2,
            updated: 3,
            deleted: 1,
            unchanged: 7,
        }
    );
}

/// Marks, absorption, refreshes and pending ids over several flushes keep
/// `ids_marked = ids_absorbed + entities_updated + ids_pending` (integer and composite ids).
#[test]
fn folds_keep_the_invariant() {
    let mut agg = Aggregator::default();
    // Flush 1: ids 1..=100 marked three times each; all refreshed.
    let mut t = Tally::default();
    let mut buf = UnitSet::default();
    for _ in 0..3 {
        mark(&mut t, &mut buf, &(1..=100).collect::<Vec<_>>());
    }
    let mut f = Flush::default();
    f.refreshed(
        &std::mem::take(&mut buf),
        &[],
        false,
        &Work {
            source_queries: 1,
            rows: Rows {
                updated: 100,
                ..Default::default()
            },
            ..Default::default()
        },
    );
    agg.apply(vec![fold("s.v", t, f, 0)]);
    let s = agg.snapshot().views["s.v"].clone();
    assert_eq!(s.ids_marked, 300);
    assert_eq!(s.ids_absorbed, 200);
    assert_eq!(s.entities_updated, 100);
    assert_eq!(s.flushes, 1);
    assert_eq!(s.rows_updated, 100);
    assert!(s.balanced(), "{s:?}");

    // Flush 2: ids 51..=150 marked, 151..=160 still pending after the flush; lookups add 5
    // composite ids, two of them twice.
    let mut t = Tally::default();
    mark(&mut t, &mut buf, &(51..=150).collect::<Vec<_>>());
    let mut f = Flush::default();
    let mut taken = std::mem::take(&mut buf);
    taken.extend(keys(&[("a", 1), ("a", 2), ("b", 1), ("c", 1), ("c", 2)]));
    f.refreshed(
        &taken,
        &[],
        false,
        &Work {
            ids_resolved: 5,
            ..Default::default()
        },
    );
    mark(&mut t, &mut buf, &(151..=160).collect::<Vec<_>>());
    agg.apply(vec![fold("s.v", t, f, buf.len() as u64)]);
    let s = agg.snapshot().views["s.v"].clone();
    assert_eq!(s.ids_marked, 300 + 100 + 5 + 10);
    assert_eq!(s.entities_updated, 100 + 105);
    assert_eq!(s.ids_pending, 10);
    assert!(s.balanced(), "{s:?}");

    // Flush 3: the pending ids are refreshed; a build hands 3 ids over, one already pending.
    let mut f = Flush::default();
    f.refreshed(&std::mem::take(&mut buf), &[], false, &Work::default());
    f.carried(3, 1);
    agg.apply(vec![fold("s.v", Tally::default(), f, 2)]);
    let s = agg.snapshot().views["s.v"].clone();
    assert_eq!(s.ids_pending, 2);
    assert_eq!(
        (s.ids_marked, s.ids_absorbed, s.entities_updated),
        (418, 201, 215)
    );
    assert!(s.balanced(), "{s:?}");
    assert_eq!(s.whole_view_refreshes, 0);
}

#[test]
fn idle_refreshes_are_not_counted() {
    let mut f = Flush::default();
    f.refreshed(&UnitSet::default(), &[], false, &Work::default());
    assert_eq!((f.refreshes, f.updated), (0, 0));
    // Lookups that found nothing still cost a refresh.
    f.refreshed(
        &UnitSet::default(),
        &[],
        false,
        &Work {
            lookup_queries: 2,
            ..Default::default()
        },
    );
    assert_eq!((f.refreshes, f.updated, f.work.lookup_queries), (1, 0, 2));
}

/// Partial unit keys count as ids: one per key of each partial set, added to the full units.
#[test]
fn partial_keys_count_as_ids() {
    let mut agg = Aggregator::default();
    let mut t = Tally::default();
    for new in [true, true, true, true, false] {
        t.id(new);
    }
    let mut f = Flush::default();
    f.refreshed(
        &ints(&[1]),
        &[ints(&[1, 2]), ints(&[1])],
        false,
        &Work::default(),
    );
    agg.apply(vec![fold("s.p", t, f, 0)]);
    let s = agg.view("s.p");
    assert_eq!(
        (s.ids_marked, s.ids_absorbed, s.entities_updated),
        (5, 1, 4)
    );
    assert!(s.balanced(), "{s:?}");
}

#[test]
fn global_views_count_their_single_unit() {
    let mut agg = Aggregator::default();
    let mut t = Tally::default();
    t.id(true);
    t.id(false);
    let mut f = Flush::default();
    f.refreshed(&UnitSet::default(), &[], true, &Work::default());
    agg.apply(vec![fold("s.g", t, f, 0)]);
    let mut f = Flush::default();
    let mut t = Tally::default();
    t.id(true);
    f.refreshed(&UnitSet::default(), &[], true, &Work::default());
    agg.apply(vec![fold("s.g", t, f, 0)]);
    let s = agg.view("s.g");
    assert_eq!(
        (s.ids_marked, s.ids_absorbed, s.entities_updated),
        (3, 1, 2)
    );
    assert!(s.balanced());
}

#[test]
fn builds_and_whole_view_refreshes() {
    let mut agg = Aggregator::default();
    let mut f = Flush::default();
    f.built(false, "first build");
    agg.apply(vec![fold("s.v", Tally::default(), f, 0)]);
    let s = agg.view("s.v");
    assert_eq!((s.builds, s.whole_view_refreshes), (1, 0));
    assert_eq!(s.last_whole_view_refresh, None);
    assert_eq!(
        s.last_build.as_ref().map(|r| r.0.as_str()),
        Some("first build"),
        "a build says why it ran, as a whole refresh does"
    );
    let mut f = Flush::default();
    f.built(true, "affected ids unknown");
    agg.apply(vec![fold("s.v", Tally::default(), f, 0)]);
    let s = agg.view("s.v");
    assert_eq!((s.builds, s.whole_view_refreshes), (1, 1));
    assert_eq!(
        s.last_whole_view_refresh.as_ref().map(|r| r.0.as_str()),
        Some("affected ids unknown")
    );
    let j = agg.snapshot().to_json();
    assert_eq!(j["views"]["s.v"]["whole_view_refreshes"], 1);
    assert_eq!(
        j["views"]["s.v"]["last_whole_view_refresh"]["reason"],
        "affected ids unknown"
    );
    assert_eq!(
        j["views"]["s.v"]["last_build"]["reason"], "first build",
        "a whole refresh leaves the last build's reason as it was"
    );
    // A view no longer listed is forgotten.
    agg.apply(vec![fold("s.w", Tally::default(), Flush::default(), 0)]);
    let snap = agg.snapshot();
    assert_eq!(snap.views.keys().collect::<Vec<_>>(), ["s.w"]);
}

#[test]
fn rebuild_reasons_are_counted_in_stats_and_prometheus() {
    let mut agg = Aggregator::default();
    let mut f = Flush::default();
    let mut reasons = RebuildReasons::one(RebuildReason::UntracedChange);
    reasons.insert(RebuildReason::InFlightReplan);
    f.built_with_reasons(true, "affected ids unknown", reasons);
    agg.apply(vec![fold("s.v", Tally::default(), f, 0)]);

    let s = agg.view("s.v");
    assert_eq!(s.rebuild_reasons["untraced-change"], 1);
    assert_eq!(s.rebuild_reasons["in-flight-replan"], 1);
    let j = agg.snapshot().to_json();
    assert_eq!(j["views"]["s.v"]["rebuild_reasons"]["untraced-change"], 1);
    assert_eq!(j["views"]["s.v"]["rebuild_reasons"]["in-flight-replan"], 1);

    let mut out = String::new();
    agg.snapshot()
        .write_prometheus(&mut out, |v| v.replace('"', "\\\""));
    assert!(out.contains(
        "lazyview_view_rebuild_reason_total{view=\"s.v\",reason=\"untraced-change\"} 1\n"
    ));
    assert!(out.contains(
        "lazyview_view_rebuild_reason_total{view=\"s.v\",reason=\"in-flight-replan\"} 1\n"
    ));
    assert!(out.contains("# TYPE lazyview_view_rebuild_reason_total counter\n"));
}

/// A view's `since` is the newest batch's, as `{position, unix}` (what the soak harness and an
/// operator read), and `null` once a batch says the view holds nothing back.
#[test]
fn since_is_the_newest_batch_value() {
    let mut agg = Aggregator::default();
    let mut f = fold("s.v", Tally::default(), Flush::default(), 0);
    f.since = Some(Arc::new((read(400), 1_766_000_000)));
    agg.apply(vec![f]);
    let j = agg.snapshot().to_json();
    assert_eq!(j["views"]["s.v"]["since"]["position"], "binlog.000004:400");
    assert_eq!(j["views"]["s.v"]["since"]["unix"], 1_766_000_000u64);
    agg.apply(vec![fold("s.v", Tally::default(), Flush::default(), 0)]);
    assert_eq!(
        agg.snapshot().to_json()["views"]["s.v"]["since"],
        Value::Null
    );
}

/// The sweep's accounting (R-02): `Flush::swept` is called once per sweep, so two sweeps of one
/// flush are two whole-view refreshes and five chunks, and `sweep_max_chunk_rows` is the PEAK of
/// their chunks (12, not 17 and not 12+5) — the number an operator checks against the batch to
/// see that the whole-view refresh is bounded by the batch and not by the view. A sweep is not
/// the rebuild alarm: `whole_view_refreshes` stays 0, so the storm check
/// (`assert_no_rebuilds`, `scripts/stats-check.sh`) keeps meaning what it said.
#[test]
fn sweeps_account_once_and_keep_their_bound() {
    let mut agg = Aggregator::default();
    let mut f = Flush::default();
    f.swept(3, 12); // one sweep: 3 chunks, the widest held 12 rows
    f.swept(2, 5); // another, narrower: the peak stays 12
                   // The two answered whole-view asks, charged once each at their completion (R-02 keeps the
                   // CHUNKS separate: `sweep_chunks` is 5, `whole_view_reads` is the number of views' worth of
                   // reading, which is what a bounded repair is priced in).
    f.whole_read();
    f.whole_read();
    agg.apply(vec![fold("s.v", Tally::default(), f, 0)]);
    let s = agg.view("s.v");
    assert_eq!(
        (s.whole_view_sweeps, s.sweep_chunks, s.sweep_max_chunk_rows),
        (2, 5, 12)
    );
    assert_eq!(s.whole_view_refreshes, 0);
    assert_eq!(
        s.whole_view_reads, 2,
        "the reads the sweep answered are counted, once per sweep, not per chunk"
    );
    assert!(s.balanced(), "{s:?}");
    let j = agg.snapshot().to_json();
    assert_eq!(j["views"]["s.v"]["whole_view_sweeps"], 2);
    assert_eq!(j["views"]["s.v"]["sweep_chunks"], 5);
    assert_eq!(j["views"]["s.v"]["sweep_max_chunk_rows"], 12);
    assert_eq!(j["views"]["s.v"]["whole_view_reads"], 2);
    let mut out = String::new();
    agg.snapshot()
        .write_prometheus(&mut out, |v| v.replace('"', "\\\""));
    assert!(out.contains("lazyview_view_whole_view_sweeps_total{view=\"s.v\"} 2\n"));
    assert!(out.contains("lazyview_view_sweep_chunks_total{view=\"s.v\"} 5\n"));
    assert!(out.contains("# TYPE lazyview_view_sweep_max_chunk_rows gauge\n"));
    assert!(out.contains("lazyview_view_sweep_max_chunk_rows{view=\"s.v\"} 12\n"));
    assert!(out.contains("lazyview_view_whole_view_reads_total{view=\"s.v\"} 2\n"));
}

/// A view whose refresh keeps failing while it stays `ready` (O-02): the engine's streak
/// reaches `/metrics` and `/stats` as reported, and the success that ends the streak (a fold
/// carrying 0) clears it — it is a point-in-time value, not a cumulative counter.
#[test]
fn refresh_failure_streak_is_published_and_cleared() {
    let mut agg = Aggregator::default();
    let mut f = fold("s.v", Tally::default(), Flush::default(), 0);
    f.refresh_failures = 3;
    agg.apply(vec![f]);
    assert_eq!(agg.view("s.v").refresh_failures, 3);
    let mut out = String::new();
    agg.snapshot().write_prometheus(&mut out, |v| v.to_string());
    assert!(out.contains("# TYPE lazyview_view_refresh_failures gauge\n"));
    assert!(out.contains("lazyview_view_refresh_failures{view=\"s.v\"} 3\n"));
    assert_eq!(
        agg.snapshot().to_json()["views"]["s.v"]["refresh_failures"],
        3
    );
    agg.apply(vec![fold("s.v", Tally::default(), Flush::default(), 0)]);
    let mut out = String::new();
    agg.snapshot().write_prometheus(&mut out, |v| v.to_string());
    assert!(out.contains("lazyview_view_refresh_failures{view=\"s.v\"} 0\n"));
    assert_eq!(
        agg.snapshot().to_json()["views"]["s.v"]["refresh_failures"],
        0
    );
}

#[test]
fn prometheus_series_per_view() {
    let mut agg = Aggregator::default();
    let mut t = Tally::default();
    t.row(false);
    t.id(true);
    let mut f = Flush::default();
    f.refreshed(&ints(&[1]), &[], false, &Work::default());
    agg.apply(vec![
        fold("s.a", t, f, 0),
        fold("s.b\"q", Tally::default(), Flush::default(), 0),
    ]);
    let mut out = String::new();
    agg.snapshot()
        .write_prometheus(&mut out, |v| v.replace('"', "\\\""));
    assert!(out.contains("# TYPE lazyview_view_entities_updated_total counter\n"));
    assert!(out.contains("lazyview_view_entities_updated_total{view=\"s.a\"} 1\n"));
    assert!(out.contains("lazyview_view_entities_updated_total{view=\"s.b\\\"q\"} 0\n"));
    assert!(out.contains("# TYPE lazyview_view_ids_pending gauge\n"));
    assert!(out.contains("lazyview_view_whole_view_refreshes_total{view=\"s.a\"} 0\n"));
    // Without views only the dropped-batches counter is written.
    let mut empty = String::new();
    Aggregator::default()
        .snapshot()
        .write_prometheus(&mut empty, |v| v.to_string());
    assert_eq!(
        empty
            .lines()
            .filter(|l| !l.starts_with('#'))
            .collect::<Vec<_>>(),
        ["lazyview_stats_batches_dropped_total 0"]
    );
}

/// The task applies every batch handed over, publishes them for `/stats`, and ends once
/// the sender is dropped (the engine stopped).
#[tokio::test(flavor = "current_thread")]
async fn aggregator_publishes_batches_and_ends_with_the_sender() {
    let reg = Arc::new(Registry::default());
    let (tx, task) = spawn_aggregator(reg.clone());
    let mut t = Tally::default();
    t.id(true);
    t.id(false);
    tx.send(read(400), vec![fold("s.v", t, Flush::default(), 1)]);
    tx.send(read(410), vec![fold("s.v", t, Flush::default(), 2)]);
    let sent = reg.sent();
    assert_eq!(sent, 2);
    // The current-thread runtime has not run the task yet: nothing is published.
    assert!(!reg.includes(sent) && reg.view("s.v").is_none());
    drop(tx);
    tokio::time::timeout(std::time::Duration::from_secs(5), task)
        .await
        .expect("the task ends once the sender is dropped")
        .expect("the task does not panic");
    assert!(reg.includes(sent));
    let s = reg.view("s.v").expect("published");
    assert_eq!((s.ids_marked, s.ids_absorbed, s.ids_pending), (4, 2, 2));
    let snap = reg.snapshot();
    assert_eq!((snap.batches, snap.batches_dropped), (2, 0));
    let j = snap.to_json();
    assert_eq!(j["views"]["s.v"]["ids_marked"], 4);
    assert_eq!(j["batches_dropped"], 0);
    // The point the views' `since` is measured against: the newest batch's.
    assert_eq!(j["read_position"], "binlog.000004:410");
    assert!(j.get("batches").is_none());
}

/// A full channel (the task lags) drops the batch instead of waiting and counts it, in
/// the snapshot and as `lazyview_stats_batches_dropped_total`.
#[tokio::test(flavor = "current_thread")]
async fn full_channel_drops_and_counts_the_batch() {
    let reg = Arc::new(Registry::default());
    let (tx, task) = spawn_aggregator(reg.clone());
    // The current-thread runtime runs the task only at an await: nothing is consumed here.
    for _ in 0..=CHANNEL_BATCHES {
        tx.send(
            read(0),
            vec![fold("s.v", Tally::default(), Flush::default(), 0)],
        );
    }
    assert_eq!(reg.snapshot().batches_dropped, 1);
    drop(tx);
    task.await.expect("the task does not panic");
    let snap = reg.snapshot();
    assert_eq!(
        (snap.batches, snap.batches_dropped),
        (CHANNEL_BATCHES as u64, 1)
    );
    assert!(reg.includes(reg.sent()));
    let mut out = String::new();
    snap.write_prometheus(&mut out, |v| v.to_string());
    assert!(
        out.contains("# HELP lazyview_stats_batches_dropped_total "),
        "{out}"
    );
    assert!(
        out.contains("# TYPE lazyview_stats_batches_dropped_total counter\nlazyview_stats_batches_dropped_total 1\n"),
        "{out}"
    );
    assert_eq!(snap.to_json()["batches_dropped"], 1);
}

impl Aggregator {
    fn view(&self, name: &str) -> ViewSnapshot {
        self.snapshot().views[name].clone()
    }
}
