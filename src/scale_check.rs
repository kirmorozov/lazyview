//! The nightly per-unique-id scaling check of the dedup core: `.github/workflows/nightly.yml`'s
//! `scale` job runs it and reports it.
//!
//! It answers the owner's question of 2026-12-06 — "it should be near O(1) per unique main id, is
//! it?" — in process, with NO server: one `Core`, driven the way the read loop drives it, lives
//! through ONE flush window of `n` unique ids. Per id that is one rows event (`row`) plus the read
//! loop's per-item byte check (`over_bound`, asked once per item of the transaction: TABLE_MAP +
//! ROWS, so twice), then the `commit` of the whole window, then the flush (`due` / `complete` until
//! nothing is pending). The sweep: `n` = 1k / 10k / 100k unique ids, an integer PK (`items.id`) and
//! a VARCHAR PK (`slugs.slug`, the tuple id), and 1 / 10 / 100 targets reading the same table.
//!
//! THE METRIC is COUNTED work, the model #607 reported on: how many allocations the calling thread
//! made, from `crate::alloc_measure`'s counting global allocator. A count is the same number on
//! every runner, so the nightly's verdict cannot depend on how loaded the machine is; wall time per
//! id is printed beside it as CONTEXT only (median of 3 rounds) and decides nothing. Every column is
//! per UNIQUE id of the window (`n`, not `n * views`): what one source id costs the core, every
//! target that must learn about it included, so a 100-target shape reads 100x a 1-target one.
//!
//! The nightly's one rule (`scripts/scale-check.sh`, which parses the `SCALE_CORE` lines this test
//! prints): per-id counted work at n = 100k more than 2x the n = 1k value of the same shape is work
//! per id that grows with the window — a super-constant term — and the job annotates it with
//! `::warning::`, naming the step of the window that grew (`feed`, the read loop's per-item path, or
//! `flush`, the generation's drain). The check is a report, never a gate: it is not on a pull request
//! and it is not a required check, and the term itself is a warning, not a red run. What IS asserted
//! here is that a printed number means what it says: every id of every target left the core exactly
//! once, and every shape of `cases()` was measured.
//!
//! Run it by hand (the release binary is what the wall-time column is worth):
//!   `cargo test --release --lib -- --exact --nocapture --test-threads=1 scale_check::core_scale`
//! `LAZYVIEW_SCALE_CASES` (a comma list of the case names of `Case::name`, or `*`) narrows the
//! sweep for a local round; the nightly never sets it, and `scripts/scale-check.sh` fails a run that
//! reported fewer shapes than `all_cases()` holds.

use std::hint::black_box;
use std::time::Instant;

use crate::alloc_measure::count;
use crate::datum::RowImage;
use crate::dedup::testkit::{self, Cell as TCell};
use crate::dedup::{
    Core, CoreConfig, JobKind, JobResult, NoItem, NoJob, Schedule, TargetNeeds, TargetSpec,
};

/// The core's byte bound, far above any case's footprint: `over_bound` never cuts a window short,
/// so every id of the window really is pending when the window commits.
const MAX_BYTES: usize = 1 << 40;

/// A flush chunk's budget, in ids and in items (the engine's own order of magnitude): at n = 100k
/// the window leaves the core in ten flush jobs per target, the way a real 100k-id window does.
const CHUNK: usize = 10_000;

/// Rounds per case. The wall-time column is the median of these, so one slow round on a shared
/// runner cannot make the report lie; the counted work needs no median (a count does not depend on
/// the machine) and gets one anyway, because a first round can pay a one-off the others do not.
const ROUNDS: usize = 3;

/// One measured shape of one flush window.
struct Case {
    /// `false`: an integer PK (`items.id`, a `Key::Int` id); `true`: a VARCHAR PK (`slugs.slug`, a
    /// one-part `Datum::Bytes` id — the tuple path).
    tuple: bool,
    /// Unique ids of the window: the rows of the one transaction, each with an id of its own.
    n: usize,
    /// Targets reading the same table, so every id is pending `views` times over.
    views: usize,
}

impl Case {
    /// The case's name: what `LAZYVIEW_SCALE_CASES` selects by, and what a report line reads as.
    fn name(&self) -> String {
        if self.views == 1 {
            format!("{}{}", if self.tuple { "tuple" } else { "int" }, self.n)
        } else {
            format!("views{}", self.views)
        }
    }

    /// (the view's SQL, the table it reads): one table per case, so `views` targets differ by
    /// nothing but the target.
    fn sql_and_table(&self) -> (&'static str, &'static str) {
        if self.tuple {
            ("SELECT slug, kind_id FROM slugs", "slugs")
        } else {
            ("SELECT id, kind_id FROM items", "items")
        }
    }
}

/// The sweep the nightly reports: the id sweep (integer PK and VARCHAR PK, 1k / 10k / 100k unique
/// ids, one target) and the fan-out sweep (10 and 100 targets on a 10k-id window). The ratio the
/// nightly warns on compares the two ends of an id sweep, so it exists for the 1-target shapes only;
/// the fan-out shapes are reported as context — they are where a super-constant term per id shows up
/// first in the wall column, hours before it moves the 1-target counts.
fn all_cases() -> Vec<Case> {
    let mut v = Vec::new();
    for tuple in [false, true] {
        for n in [1_000usize, 10_000, 100_000] {
            v.push(Case { tuple, n, views: 1 });
        }
    }
    for views in [10usize, 100] {
        v.push(Case {
            tuple: true,
            n: 10_000,
            views,
        });
    }
    v
}

/// The sweep of this run: `all_cases()`, narrowed by `LAZYVIEW_SCALE_CASES` when it is set.
fn cases() -> Vec<Case> {
    let only = std::env::var("LAZYVIEW_SCALE_CASES").ok();
    all_cases()
        .into_iter()
        .filter(|c| {
            only.as_ref().is_none_or(|o| {
                o.split(',')
                    .any(|w| w.trim() == c.name() || w.trim() == "*")
            })
        })
        .collect()
}

/// A VARCHAR PK value unique per row and shaped like the real thing (a UUID), so the tuple path sees
/// `n` distinct one-part ids and none of them coalesce in the key map.
fn slug(i: usize) -> String {
    format!(
        "{:08x}-{:04x}-4{:03x}-8000-{:012x}",
        (i as u32).wrapping_mul(2_654_435_761),
        i & 0xffff,
        (i >> 20) & 0xfff,
        i
    )
}

/// The window's rows, built OUTSIDE the counted window (the id's own bytes are the fixture's cost,
/// not the core's): `n` single-row after-images, one per unique id.
fn rows(n: usize, tuple: bool) -> Vec<mysql_async::binlog::row::BinlogRow> {
    (0..n)
        .map(|i| {
            if tuple {
                testkit::row_typed(&[TCell::Text(&slug(i)), TCell::Int(1)])
            } else {
                testkit::row(&[Some(i as i64), Some(1), Some(1)])
            }
        })
        .collect()
}

/// What one round of one case measured.
struct Round {
    /// Allocations of the feed: the `n` rows events, the 2n byte checks and the commit.
    feed_allocs: usize,
    /// Allocations of the flush: every `due` and `complete` until the core starts nothing more.
    flush_allocs: usize,
    /// Nanoseconds of the same two phases — the wall-time context column.
    feed_ns: u128,
    flush_ns: u128,
    /// `Core::bytes` with the whole window pending: #607's running sum, per id, as the third
    /// opinion (a count of bytes rather than of allocations, and the one a bound decision reads).
    pending_bytes: usize,
    /// Flush jobs the window took, over every target (`Schedule::immediate`'s chunk budget).
    flush_jobs: usize,
    /// `Core::bytes` once the window is flushed: 0 for these shapes, with no hop cache to keep.
    residual_bytes: usize,
}

/// One window of one case: `n` unique ids fed to a core with `views` targets, then its flush.
fn one_round(case: &Case) -> Round {
    let (sql, table) = case.sql_and_table();
    let mut core = Core::<u64, NoItem, NoJob>::new(0, CoreConfig::direct(MAX_BYTES));
    for _ in 0..case.views {
        core.add_target(TargetSpec {
            plans: vec![testkit::plan(sql)],
            labels: Vec::new(),
            start: 0,
            schedule: Schedule::immediate(CHUNK, CHUNK),
            needs: TargetNeeds::default(),
        })
        .unwrap();
    }
    let src = core
        .source(&(("db".into()), table.into()), None)
        .expect("the testkit catalog has the case's table");
    let rows = rows(case.n, case.tuple);
    let now = Instant::now();

    // The feed, in the read loop's order: one row event per item of the transaction, and the byte
    // check asked once per item — two checks per id, because one row of one autocommit transaction
    // is two items (TABLE_MAP, ROWS). That is the mix #607 measured: `src/engine/stream.rs` asks
    // `flush_due_within` per item, and `src/engine/flush.rs` asks `over_bound` inside it.
    let t0 = Instant::now();
    let (pending_bytes, feed_allocs) = count(|| {
        for r in &rows {
            core.row(&src, None, Some(RowImage::Binlog(r)));
            black_box(core.over_bound());
            black_box(core.over_bound());
        }
        core.commit(1, true, now);
        core.bytes()
    });
    let feed_ns = t0.elapsed().as_nanos();

    // The flush: what the engine does with the generation, one job at a time, until the core starts
    // nothing more. Counted with the same allocator, so a term that grew with the window shows up
    // here as allocations per id rather than only as a slower column.
    let t1 = Instant::now();
    let ((flushed, flush_jobs), flush_allocs) = count(|| {
        let mut flushed = 0usize;
        let mut jobs = 0usize;
        loop {
            let due = core.due(now);
            if due.is_empty() {
                break;
            }
            for j in due {
                if let JobKind::Flush(c) = &j.kind {
                    flushed += c.ids.iter().map(|(_, s)| s.len()).sum::<usize>();
                }
                jobs += 1;
                core.complete(j.id, JobResult::ok());
            }
        }
        (flushed, jobs)
    });
    let flush_ns = t1.elapsed().as_nanos();
    let residual_bytes = core.bytes();

    // A number that did not come from a full window is worthless, so the shape is asserted, not
    // assumed: every id of every target left the core exactly once.
    assert_eq!(
        flushed,
        case.n * case.views,
        "{}: {} unique ids of {} targets must flush exactly once",
        case.name(),
        case.n,
        case.views
    );
    Round {
        feed_allocs,
        flush_allocs,
        feed_ns,
        flush_ns,
        pending_bytes,
        flush_jobs,
        residual_bytes,
    }
}

/// The middle of the values (the mean of the two middle ones for an even count).
fn median(mut v: Vec<f64>) -> f64 {
    v.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    match v.len() {
        0 => 0.0,
        n if n % 2 == 1 => v[n / 2],
        n => (v[n / 2 - 1] + v[n / 2]) / 2.0,
    }
}

/// The nightly's one test: every case of `cases()`, `ROUNDS` rounds each, one `SCALE_CORE` line
/// per case.
///
/// That line is the workflow's contract: `scripts/scale-check.sh` parses it (one `key=value` per
/// token) and groups it by the shape's `key` / `n` / `views`, so those three tokens keep their names.
/// The nightly's run step selects this test by its full name with `--exact`, and the script fails a
/// report that is missing a shape of `all_cases()`, so a rename here fails the nightly instead of
/// passing it with nothing measured.
#[test]
fn core_scale() {
    let cs = cases();
    assert!(
        !cs.is_empty(),
        "LAZYVIEW_SCALE_CASES selected none of the {} shapes",
        all_cases().len()
    );
    for c in &cs {
        let rs: Vec<Round> = (0..ROUNDS).map(|_| one_round(c)).collect();
        // EVERY column is per UNIQUE id of the window (`n`, not `n * views`): what one source id
        // costs the core, every target that must learn about it included. At views = 1 the two
        // readings agree, which is what the nightly's 2x rule compares.
        let ids = c.n as f64;
        // The median of the rounds per column: the counted work first (the allocation count is what
        // the nightly judges), then the wall-time context column, then the core's own byte counter
        // as the third opinion.
        let feed = median(rs.iter().map(|r| r.feed_allocs as f64 / ids).collect());
        let flush = median(rs.iter().map(|r| r.flush_allocs as f64 / ids).collect());
        println!(
            "SCALE_CORE key={} n={} views={} feed_allocs_per_id={feed:.2} \
             flush_allocs_per_id={flush:.2} total_allocs_per_id={:.2} \
             feed_ns_per_id={:.0} flush_ns_per_id={:.0} flush_jobs={} \
             pending_bytes_per_id={:.0} residual_bytes={} rounds={ROUNDS}",
            if c.tuple { "tuple" } else { "int" },
            c.n,
            c.views,
            feed + flush,
            median(rs.iter().map(|r| r.feed_ns as f64 / ids).collect()),
            median(rs.iter().map(|r| r.flush_ns as f64 / ids).collect()),
            median(rs.iter().map(|r| r.flush_jobs as f64).collect()) as usize,
            median(rs.iter().map(|r| r.pending_bytes as f64 / ids).collect()),
            rs[0].residual_bytes,
        );
    }
}
