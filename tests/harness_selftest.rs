//! Self-tests of the integration harness that do not need the in-process engine: fresh schemas,
//! binlog positions, workload generator + all view SQL on every flavor, the oracle (hand-filled
//! table vs view, mismatch detection and diff formatting), and the engine-as-process harness
//! (`common::engineproc`: the real binary spawned, scraped, sampled and killed).
//!
//! The maintenance tools that used to live here (schema cleanup, workload dumping) are
//! examples: `cargo run --example cleanup_test_schemas`, `cargo run --example dump_workload`.

mod common;

use std::sync::Arc;

use anyhow::{bail, ensure, Context, Result};
use common::engineproc::{self, EngineProc, KillPoint, KillPointPlan, ProcStat, Sample, Scraped};
use common::oracle::{diff_tables, hand_materialize, Table};
use common::soakcheck::{
    counters_since, judge_engines, percentiles, scan_warn_text, scan_warns, slope_kib_per_hour,
    split_words, unexpected_warns, unix_now, Attribution, Check, EngineMem, Heap, Report, RssTrend,
    SourceLoss, ViewRow,
};
use common::soakengine::{reading_of, FullViews, Life, Shipped, SoakEngine, ViewsNow};
use common::workload::{
    ecommerce_views, run_batches, run_concurrent, run_txn, seed_statements, setup_ecommerce, Sizes,
    Txn, Workload,
};
use common::*;
use std::fmt::Write as _;
use std::os::unix::process::ExitStatusExt;
use std::path::PathBuf;
use std::time::{Duration, Instant};

/// tests/common/mod.rs `real_test_name` reads a test's libtest name off its thread. These two pin
/// that on the toolchain in use: the default run and a `--test-threads=1` run both give every test
/// a thread named with its full path (a module-qualified one here).
mod libtest_thread_name_probe {
    #[test]
    fn full_path_is_the_thread_name() {
        let actual = std::thread::current().name().map(str::to_owned);
        assert_eq!(
            actual.as_deref(),
            Some("libtest_thread_name_probe::full_path_is_the_thread_name"),
            "libtest must name each test thread with its full path"
        );
    }

    #[test]
    fn one_test_thread_names_it_too() {
        let out = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "libtest_thread_name_probe::full_path_is_the_thread_name",
                "--test-threads=1",
            ])
            .output()
            .expect("run the probe with one test thread");
        let text = format!(
            "{}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(
            out.status.success() && text.contains("test result: ok. 1 passed;"),
            "--test-threads=1 must keep the full-path thread name:\n{text}"
        );
    }
}

#[test]
fn selftest_schema_and_position() {
    scenario("selftest_pos", |ctx| async move {
        let db = ctx.new_db("selftest_pos").await?;
        let mut c = db.conn().await?;
        ensure!(
            scalar(&mut c, "SELECT DATABASE()").await?.as_deref() == Some(db.name.as_str()),
            "DSN schema not selected"
        );
        let version = scalar(&mut c, "SELECT VERSION()")
            .await?
            .unwrap_or_default();
        let fmt = rows(&mut c, "SELECT @@log_bin, @@binlog_format, @@binlog_row_image, @@time_zone, @@system_time_zone").await?;
        ctx.log(format!(
            "version {version}, log_bin/format/image/tz = {:?}",
            fmt[0]
        ));
        let p1 = server_position(&mut c).await?;
        exec(&mut c, "CREATE TABLE t (id INT PRIMARY KEY)").await?;
        exec(&mut c, "INSERT INTO t VALUES (1), (2)").await?;
        let p2 = server_position(&mut c).await?;
        ensure!(p2 > p1, "binlog position did not advance: {p1} → {p2}");
        ensure!(table_exists(&mut c, "t").await?, "table_exists");
        ensure!(!table_exists(&mut c, "nope").await?, "table_exists(nope)");
        ensure_lazyview_table(&mut c).await?;
        let id =
            add_definition(&mut c, "CREATE VIEW v AS SELECT id FROM t", Some("source")).await?;
        ensure!(id >= 1, "definition id");
        ensure!(view_states(&mut c).await?.is_empty(), "no state table yet");
        c.disconnect().await.ok();
        Ok(())
    });
}

#[test]
fn selftest_workload_views_and_oracle() {
    scenario("selftest_wl", |ctx| async move {
        let db = ctx.new_db("selftest_wl").await?;
        let ids = setup_ecommerce(&db, ctx.sub_seed("seed"), Sizes::scaled()).await?;
        let specs = ecommerce_views();
        ensure!(specs.len() >= 12, "view count");
        hand_materialize(&db, &specs, true).await?;
        check_views(&db, &specs).await?;

        // Sanity: every view is non-trivial on the seed data (except possibly a few).
        let mut c = db.conn().await?;
        let mut empty = Vec::new();
        for s in &specs {
            if count(&mut c, &s.oracle_name()).await? == 0 {
                empty.push(s.name.clone());
            }
        }
        ctx.log(format!("views empty on seed data: {empty:?}"));
        ensure!(
            empty.len() <= 2,
            "too many empty views on seed data: {empty:?}"
        );

        // Single writer, then concurrent writers.
        let mut wl = Workload::new(ctx.sub_seed("wl"), ids.clone());
        let n = run_batches(&mut c, &mut wl, scaled(300)).await?;
        ctx.log(format!("single writer: {n} txns; ops: {}", wl.stats_line()));
        let n = run_concurrent(&db, ids.clone(), ctx.sub_seed("conc"), 4, scaled(80)).await?;
        ctx.log(format!("4 concurrent writers: {n} txns"));

        // The hand-filled MVs are stale now: must be detected.
        match check_views(&db, &specs).await {
            Ok(()) => bail!("oracle did not notice stale hand-filled MVs"),
            Err(e) => {
                let msg = format!("{e:#}");
                ensure!(
                    msg.contains("differs from oracle"),
                    "unexpected error: {msg}"
                );
                ctx.log(format!(
                    "stale MVs detected as expected ({} chars of diff)",
                    msg.len()
                ));
            }
        }
        hand_materialize(&db, &specs, false).await?;
        check_views(&db, &specs).await?;

        // Tamper: change one value, delete one row, duplicate one row.
        exec(
            &mut c,
            "UPDATE v_order_lines SET qty = qty + 1000 ORDER BY order_id, line_no LIMIT 1",
        )
        .await?;
        exec(&mut c, "DELETE FROM v_customer_cards ORDER BY id LIMIT 1").await?;
        exec(
            &mut c,
            "INSERT INTO v_status_counts SELECT * FROM v_status_counts LIMIT 1",
        )
        .await?;
        let err = match check_views(&db, &specs).await {
            Ok(()) => bail!("tampering not detected"),
            Err(e) => format!("{e:#}"),
        };
        for needle in [
            "v_order_lines",
            "v_customer_cards",
            "v_status_counts",
            "3 view(s) differ",
        ] {
            ensure!(
                err.contains(needle),
                "diff does not mention {needle}:\n{err}"
            );
        }
        ctx.log(format!("tamper diff:\n{err}"));
        c.disconnect().await.ok();
        Ok(())
    });
}

#[test]
fn selftest_typed_schema() {
    scenario("selftest_typed", |ctx| async move {
        let db = ctx.new_db("selftest_typed").await?;
        let mut c = db.conn().await?;
        for s in common::typed::ddl() {
            exec(&mut c, &s).await?;
        }
        let mut g = common::workload::Gen::new(ctx.sub_seed("typed"));
        for s in common::typed::seed(&mut g, 60) {
            exec(&mut c, &s).await?;
        }
        let specs = common::typed::views();
        hand_materialize(&db, &specs, true).await?;
        check_views(&db, &specs).await?;
        for _ in 0..scaled(150) {
            let stmts = common::typed::random_change(&mut g);
            exec(&mut c, "START TRANSACTION").await?;
            exec_all(&mut c, &stmts).await?;
            exec(&mut c, "COMMIT").await?;
        }
        hand_materialize(&db, &specs, false).await?;
        check_views(&db, &specs).await?;
        c.disconnect().await.ok();
        Ok(())
    });
}

#[test]
fn selftest_deterministic_generator() {
    let ids = || Arc::new(seed_statements(42, Sizes::tiny()).1);
    let a: Vec<Vec<String>> = {
        let mut w = Workload::new(7, ids());
        (0..300)
            .flat_map(|_| w.next_batch())
            .map(|t| t.stmts)
            .collect()
    };
    let b: Vec<Vec<String>> = {
        let mut w = Workload::new(7, ids());
        (0..300)
            .flat_map(|_| w.next_batch())
            .map(|t| t.stmts)
            .collect()
    };
    assert_eq!(a, b, "same seed must give the same statements");
    let c: Vec<Vec<String>> = {
        let mut w = Workload::new(8, ids());
        (0..300)
            .flat_map(|_| w.next_batch())
            .map(|t| t.stmts)
            .collect()
    };
    assert_ne!(a, c);
    assert_eq!(
        seed_statements(1, Sizes::tiny()).0,
        seed_statements(1, Sizes::tiny()).0
    );
    assert_eq!(derive_seed(1, "x"), derive_seed(1, "x"));
    assert_ne!(derive_seed(1, "x"), derive_seed(1, "y"));
}

#[test]
fn selftest_diff_and_dsn() {
    let t = |rows: &[&[Option<&str>]]| Table {
        columns: vec!["id".into(), "v".into()],
        rows: rows
            .iter()
            .map(|r| r.iter().map(|c| c.map(|s| s.as_bytes().to_vec())).collect())
            .collect(),
    };
    let a = t(&[
        &[Some("1"), Some("x")],
        &[Some("2"), None],
        &[Some("2"), None],
    ]);
    let b = t(&[
        &[Some("2"), None],
        &[Some("1"), Some("x")],
        &[Some("2"), None],
    ]);
    assert!(diff_tables(&a, &b, 10).is_none(), "order must not matter");
    let c = t(&[
        &[Some("1"), Some("y")],
        &[Some("2"), None],
        &[Some("3"), Some("z")],
    ]);
    let d = diff_tables(&a, &c, 10).expect("diff");
    assert!(d.contains("≠ expected ('1', 'x')"), "{d}");
    assert!(d.contains("MV has ('1', 'y')"), "{d}");
    assert!(d.contains("- missing  ('2', NULL)"), "{d}");
    assert!(d.contains("+ extra    ('3', 'z')"), "{d}");
    let mut e = a.clone();
    e.columns[1] = "w".into();
    assert!(diff_tables(&a, &e, 10).unwrap().contains("column mismatch"));

    assert_eq!(
        dsn_with_db("mysql://lv:lv@127.0.0.1:33084/lvtest", "x"),
        "mysql://lv:lv@127.0.0.1:33084/x"
    );
    assert_eq!(
        dsn_with_db("mysql://lv:lv@h:1/lvtest?require_ssl=true", "y"),
        "mysql://lv:lv@h:1/y?require_ssl=true"
    );
    assert_eq!(dsn_with_db("mysql://lv:lv@h:1", "z"), "mysql://lv:lv@h:1/z");
    assert_eq!(
        dsn_with_db("mysql://lv:lv@h:1?a=b", "z"),
        "mysql://lv:lv@h:1/z?a=b"
    );
    assert_eq!(q("a'b\\c"), "'a\\'b\\\\c'");
}

/// A multi-server scenario with too few servers: a visible, counted `SKIP` on stderr outside CI,
/// a failure in CI (`CI=true`) or with `LAZYVIEW_TEST_REQUIRE_MULTI=1`. Runs
/// `selftest_multi_skip_probe` in a child test process (the only way to control its environment
/// and to see past the harness's output capture).
#[test]
fn selftest_multi_skip_or_fail() {
    let run_with = |ci: Option<&str>, require: Option<&str>, strict: Option<&str>| {
        let mut cmd = std::process::Command::new(std::env::current_exe().unwrap());
        cmd.args(["--exact", "--ignored", "selftest_multi_skip_probe"])
            .env_remove("LAZYVIEW_TEST_DSNS")
            .env_remove("CI")
            .env_remove("LAZYVIEW_TEST_REQUIRE_MULTI")
            .env_remove("LAZYVIEW_TEST_STRICT");
        if let Some(v) = ci {
            cmd.env("CI", v);
        }
        if let Some(v) = require {
            cmd.env("LAZYVIEW_TEST_REQUIRE_MULTI", v);
        }
        if let Some(v) = strict {
            cmd.env("LAZYVIEW_TEST_STRICT", v);
        }
        let out = cmd.output().expect("run the probe");
        let text = format!(
            "{}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        (out.status.success(), text)
    };
    let run = |ci: Option<&str>, require: Option<&str>| run_with(ci, require, None);
    let skip_line = "SKIP selftest_multi_skip_probe [selftest_multi]: needs 3 servers in LAZYVIEW_TEST_DSNS, have 0";
    // Outside CI: skipped, and the SKIP line shows without --nocapture.
    let (ok, text) = run(None, None);
    assert!(ok, "skip outside CI should pass:\n{text}");
    assert!(text.contains(skip_line), "no visible SKIP line:\n{text}");
    assert!(
        text.contains("[multi-server scenario 1 skipped"),
        "no count:\n{text}"
    );
    // ...and once more after the harness's summary, which counts it as passed.
    let summary = "SKIPPED 1 multi-server scenario(s), counted as passed above: \
                   selftest_multi_skip_probe [selftest_multi] (needs 3, have 0)";
    assert!(
        text.find("test result: ok")
            .zip(text.find(summary))
            .is_some_and(|(result, skipped)| skipped > result),
        "no skip summary after the test result:\n{text}"
    );
    let (ok, text) = run(Some("false"), None);
    assert!(
        ok && text.contains(skip_line),
        "CI=false should skip:\n{text}"
    );
    // CI, or an explicit requirement: a failure naming the rule.
    for (ci, require) in [
        (Some("true"), None),
        (None, Some("1")),
        (Some("1"), Some("1")),
    ] {
        let (ok, text) = run(ci, require);
        assert!(!ok, "CI={ci:?} REQUIRE={require:?} should fail:\n{text}");
        assert!(
            text.contains("selftest_multi_skip_probe [selftest_multi]: needs 3 servers")
                && text.contains("multi-server scenarios must run here"),
            "CI={ci:?} REQUIRE={require:?}: wrong failure:\n{text}"
        );
        assert!(
            !text.contains("SKIP selftest_multi_skip_probe") && !text.contains("SKIPPED"),
            "failed AND skipped:\n{text}"
        );
    }
    // An explicit `0` allows the skip even in CI (the single-server matrix jobs).
    let (ok, text) = run(Some("true"), Some("0"));
    assert!(
        ok && text.contains(skip_line),
        "REQUIRE=0 should skip in CI:\n{text}"
    );

    // The real libtest name and its prefix refuse even though the scenario tag differs. The tag
    // entry remains a valid strict rule too; the pure rules test above separates tag-only matches.
    for strict in [
        "selftest_multi_skip_probe",
        "selftest_multi_skip",
        "selftest_multi",
    ] {
        let (ok, text) = run_with(None, None, Some(strict));
        assert!(!ok, "STRICT={strict} should refuse the skip:\n{text}");
        assert!(
            text.contains("SKIP refused by LAZYVIEW_TEST_STRICT")
                && text.contains("selftest_multi_skip_probe [selftest_multi]"),
            "STRICT={strict}: wrong refusal:\n{text}"
        );
        assert!(
            !text.contains("SKIP selftest_multi_skip_probe ["),
            "STRICT={strict} printed instead of refusing:\n{text}"
        );
    }
    // A STRICT value that covers neither name leaves the visible skip in place.
    let (ok, text) = run_with(None, None, Some("unrelated_"));
    assert!(
        ok && text.contains(skip_line),
        "a nonmatching STRICT must still print:\n{text}"
    );
}

/// Child of `selftest_multi_skip_or_fail`: the parent spawns it as its own process (`--exact
/// --ignored` at the call site above), so it stays `#[ignore]`d — a plan that ran it on its own
/// would report the very SKIP or failure the parent is asserting on. No plan asks for it:
/// `scripts/ci-run-binaries.sh` passes `--skip selftest_multi_skip_probe` to this suite in every
/// tier, from the data in `tests/harness-children.txt`. The parent runs for real everywhere.
#[test]
#[ignore]
fn selftest_multi_skip_probe() {
    scenario_multi("selftest_multi", 2, |_ctx| async move {
        bail!("the probe must not run against servers")
    });
}

/// A scenario body runs on a Tokio worker, not on libtest's test thread. This parent runs an
/// ignored child with a dummy DSN: the child skips before opening a connection, so the test proves
/// the name captured at entry without needing a database. Both a direct skip and `Ctx::skip` must
/// print the real libtest name, with the scenario tag in brackets, in a default run and in a
/// `--test-threads=1` run; strict refuses by the exact real name, a prefix of it, or the tag.
#[test]
fn selftest_scenario_skip_names() {
    let run = |strict: Option<&str>, threads: &[&str]| {
        let mut cmd = std::process::Command::new(std::env::current_exe().unwrap());
        cmd.args(["--exact", "--ignored", "selftest_scenario_skip_probe"])
            .args(threads)
            .env(
                "LAZYVIEW_TEST_DSNS",
                "mysql84=mysql://lv:lv@127.0.0.1:1/lvtest",
            )
            .env_remove("CI")
            .env_remove("LAZYVIEW_TEST_REQUIRE_MULTI")
            .env_remove("LAZYVIEW_TEST_STRICT");
        if let Some(v) = strict {
            cmd.env("LAZYVIEW_TEST_STRICT", v);
        }
        let out = cmd.output().expect("run the scenario skip probe");
        let text = format!(
            "{}{}",
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        (out.status.success(), text)
    };
    for threads in [&[][..], &["--test-threads=1"][..]] {
        let (ok, text) = run(None, threads);
        assert!(
            ok,
            "{threads:?}: the two visible skips should pass:\n{text}"
        );
        for line in [
            "SKIP selftest_scenario_skip_probe [selftest_scenario_tag]: direct body",
            "SKIP selftest_scenario_skip_probe [selftest_scenario_tag]: on mysql84: ctx body",
        ] {
            assert!(
                text.contains(line),
                "{threads:?}: missing {line:?}:\n{text}"
            );
        }
    }
    for strict in [
        "selftest_scenario_skip_probe",
        "selftest_scenario_skip",
        "selftest_scenario_tag",
    ] {
        let (ok, text) = run(Some(strict), &[]);
        assert!(!ok, "STRICT={strict} must refuse the body skip:\n{text}");
        assert!(
            text.contains("SKIP refused by LAZYVIEW_TEST_STRICT")
                && text.contains("selftest_scenario_skip_probe [selftest_scenario_tag]"),
            "STRICT={strict}: wrong refusal:\n{text}"
        );
        assert!(
            !text.contains("SKIP selftest_scenario_skip_probe ["),
            "STRICT={strict}: the refused skip was printed instead:\n{text}"
        );
    }
}

/// Child of `selftest_scenario_skip_names`; see `tests/harness-children.txt`.
#[test]
#[ignore]
fn selftest_scenario_skip_probe() {
    scenario("selftest_scenario_tag", |ctx| async move {
        skip_scenario("selftest_scenario_tag", "direct body");
        ctx.skip("ctx body");
        Ok(())
    });
}

/// run_txn retries a duplicate key (ERROR 1062) for transactions that delete a row and
/// re-create it by its key (`retry_duplicate`, MySQL 26.x with DDL in the schema) and fails on it
/// otherwise: here the re-created key is held by another row until a second session removes it.
#[test]
fn selftest_duplicate_key_retry() {
    scenario("selftest_dup", |ctx| async move {
        let db = ctx.new_db("selftest_dup").await?;
        let mut c = db.conn().await?;
        exec(
            &mut c,
            "CREATE TABLE entity (id INT PRIMARY KEY, name VARCHAR(20) NOT NULL)",
        )
        .await?;
        exec(&mut c, "INSERT INTO entity VALUES (1, 'held'), (2, 'item')").await?;
        let txn = |retry_duplicate| Txn {
            label: "recreate".into(),
            stmts: vec![
                "DELETE FROM entity WHERE id = 2".into(),
                "INSERT INTO entity (id, name) VALUES (1, 'reborn')".into(),
            ],
            rollback: false,
            retry_duplicate,
        };
        let e = run_txn(&mut c, &txn(false)).await.unwrap_err();
        ensure!(
            server_code(&e) == Some(1062),
            "expected ERROR 1062, got {e:#}"
        );
        ensure!(
            scalar_i64(&mut c, "SELECT COUNT(*) FROM entity").await? == 2,
            "the failed transaction was rolled back"
        );
        let dbc = db.clone();
        let release = tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(300)).await;
            let mut c = dbc.conn().await?;
            exec(&mut c, "DELETE FROM entity WHERE id = 1").await
        });
        run_txn(&mut c, &txn(true)).await?;
        release.await??;
        ensure!(
            scalar(&mut c, "SELECT GROUP_CONCAT(name ORDER BY id) FROM entity")
                .await?
                .as_deref()
                == Some("reborn"),
            "the retried transaction applied once"
        );
        Ok(())
    });
}

/// A writer whose session dies goes on with a new one, inside an XA branch too. The long soak stops
/// its source's container under the paced writers (`Chaos::SourcePause`), and both runs of
/// 2026-11-21 ended there: the retry kept using the closed connection. `KILL` closes it the same way,
/// before the first statement, so every shape of the workload meets it.
#[test]
fn selftest_writer_replaces_a_dead_session() {
    scenario("selftest_dead", |ctx| async move {
        let db = ctx.new_db("selftest_dead").await?;
        let mut other = db.conn().await?;
        exec(
            &mut other,
            "CREATE TABLE entity (id INT PRIMARY KEY, name VARCHAR(20) NOT NULL)",
        )
        .await?;
        let xid = format!("{}-dead", db.name);
        let insert = |id: i32| format!("INSERT INTO entity VALUES ({id}, 'item')");
        let shapes: [Vec<String>; 4] = [
            vec![insert(1)],
            vec![insert(2), insert(3)],
            vec![
                format!("XA START '{xid}'"),
                insert(4),
                format!("XA END '{xid}'"),
                format!("XA PREPARE '{xid}'"),
                format!("XA COMMIT '{xid}'"),
            ],
            vec![
                format!("XA START '{xid}'"),
                insert(5),
                format!("XA END '{xid}'"),
                format!("XA COMMIT '{xid}' ONE PHASE"),
            ],
        ];
        let mut c = db.conn().await?;
        for (i, stmts) in shapes.into_iter().enumerate() {
            exec(&mut other, &format!("KILL {}", c.id())).await?;
            let txn = Txn {
                label: format!("shape {i}"),
                stmts,
                rollback: false,
                retry_duplicate: false,
            };
            run_txn(&mut c, &txn).await?;
        }
        ensure!(
            scalar_i64(&mut other, "SELECT COUNT(*) FROM entity").await? == 5,
            "every transaction applied once"
        );
        Ok(())
    });
}

/// A KILL for a session that ended after its id was read is already the desired outcome. The
/// close is observed through the process list first, so this exercises the server's 1094 path,
/// rather than relying on a timing window or on an error-message substring.
#[test]
fn selftest_kill_of_an_ended_session_is_cleared() {
    scenario("selftest_kill_ended", |ctx| async move {
        let db = ctx.new_db("selftest_kill_ended").await?;
        let mut admin = db.conn().await?;
        let session = db.conn().await?;
        let id = u64::from(session.id());
        close_session(session, &mut admin).await?;
        let killed = kill_session(&mut admin, id).await?;
        ensure!(
            !killed,
            "KILL {id} killed a session that was already ended before the KILL"
        );
        admin.disconnect().await.ok();
        Ok(())
    });
}

// ---------------------------------------------------------------------------------------------
// The soak checks' pure parts (S2.8 of `tmp/out/lvs-soak/breakdown.md`): no server, no engine.
// ---------------------------------------------------------------------------------------------

/// Nearest-rank percentiles (§4's lag numbers): the 1..=100 case, an unsorted slice, one sample,
/// and the empty case a run that never reached a check shows.
#[test]
fn selftest_percentiles() {
    let hundred: Vec<f64> = (1..=100).map(|x| x as f64).collect();
    assert_eq!(percentiles(&hundred), (50.0, 95.0, 100.0));
    assert_eq!(percentiles(&[3.0, 1.0, 2.0, 10.0]), (2.0, 10.0, 10.0));
    assert_eq!(percentiles(&[7.5]), (7.5, 7.5, 7.5));
    assert_eq!(percentiles(&[]), (0.0, 0.0, 0.0));
}

/// The RSS trend rule of §4/D7: flat samples are flat, +1 KiB/s is 3600 KiB/h, one point or none
/// cannot show a trend, and a flat run is inside the default budget.
#[test]
fn selftest_slope_flat_and_growing() {
    let flat: Vec<(f64, u64)> = (0u64..20).map(|i| (i as f64 * 60.0, 500_000)).collect();
    assert!(
        slope_kib_per_hour(&flat).abs() < 1e-9,
        "flat samples: {}",
        slope_kib_per_hour(&flat)
    );
    // One KiB per second (every sample one minute later, 60 KiB higher).
    let growing: Vec<(f64, u64)> = (0u64..20)
        .map(|i| (i as f64 * 60.0, 500_000 + i * 60))
        .collect();
    let slope = slope_kib_per_hour(&growing);
    assert!(
        (slope - 3600.0).abs() < 1e-6,
        "1 KiB/s must be 3600 KiB/h, got {slope}"
    );
    assert_eq!(slope_kib_per_hour(&[(0.0, 1)]), 0.0);
    assert_eq!(slope_kib_per_hour(&[]), 0.0);
    assert!(slope_kib_per_hour(&growing) > slope_kib_per_hour(&flat));
}

/// The heap account behind a soak's RSS is declared by hand (`mallinfo2` has no crate here), so a
/// field in the wrong place would read as a plausible number. 64 MiB taken and given back must show in
/// the memory in use, and the other tests of this binary allocate nothing near that.
#[test]
#[cfg(all(target_os = "linux", target_env = "gnu"))]
fn the_heap_in_use_follows_what_is_allocated() {
    const MIB: u64 = 1024;
    let used = || Heap::now().expect("glibc").used_kib;
    let before = used();
    // Small blocks come from the allocator's arenas, one large block is mapped on its own: both count.
    let small: Vec<Vec<u8>> = (0..32 * MIB).map(|_| vec![1u8; 1000]).collect();
    let large = vec![1u8; 32 << 20];
    let held = used();
    assert!(
        (60 * MIB..80 * MIB).contains(&(held.saturating_sub(before))),
        "64 MiB held: {before} KiB -> {held} KiB"
    );
    drop((small, large));
    let after = used();
    assert!(
        after < before + 8 * MIB,
        "given back: {before} KiB -> {held} KiB -> {after} KiB"
    );
}

/// A chaos event that failed its own check fails the run, though every scheduled check passed.
#[test]
fn selftest_a_failed_event_fails_the_run() {
    let mut r = Report {
        checks: vec![Check::ok("check", "exact")],
        events: vec![Check::ok("stop", "caught up")],
        ..Default::default()
    };
    assert_eq!(r.done_line(), "ALL_OK");
    r.events
        .push(Check::failed("target_down", "never caught up"));
    assert_eq!(r.done_line(), "FAILED target_down");
}

/// The leak check of a long run, on 48 hours of samples five minutes apart: noise is steady, a climb
/// that ends with the warm-up is steady, and 10 MiB/h for two days is not, although no hour of it
/// looks like a leak. Too few samples are no proof.
#[test]
fn selftest_rss_growth_of_a_long_run() {
    let run = |mib: &dyn Fn(f64) -> f64| -> RssTrend {
        let points: Vec<(f64, u64)> = (1u32..=576)
            .map(|i| {
                (
                    f64::from(i) * 300.0,
                    (mib(f64::from(i) / 12.0) * 1024.0) as u64,
                )
            })
            .collect();
        RssTrend::of(&points)
    };
    let noise = run(&|h| {
        200.0
            + if ((h * 12.0) as u32).is_multiple_of(2) {
                20.0
            } else {
                0.0
            }
    });
    assert!(noise.steady(64.0), "{noise:?}");
    let warm_up = run(&|h| 100.0 + 20.0 * h.min(20.0));
    assert!(
        warm_up.first_mib_h > 15.0 && warm_up.steady(64.0),
        "{warm_up:?}"
    );
    let leak = run(&|h| 100.0 + 10.0 * h);
    assert!((leak.growth_mib - 240.0).abs() < 2.0, "{leak:?}");
    assert!(!leak.steady(64.0), "{leak:?}");
    assert!(!RssTrend::of(&[(300.0, 1), (600.0, 1), (900.0, 1)]).steady(64.0));
}

/// With the engine inside the test process the heap in use decides and not the RSS of that process,
/// which holds the allocator's reserves too. Where no heap can be read, the RSS decides.
#[test]
fn selftest_memory_is_judged_by_the_heap_in_use() {
    let hours = |kib_per_hour: f64| -> Vec<(f64, u64)> {
        (1u32..=48)
            .map(|h| {
                let h = f64::from(h);
                (h * 3600.0, (50_000.0 + h * kib_per_hour) as u64)
            })
            .collect()
    };
    let (flat, climbs) = (hours(0.0), hours(10.0 * 1024.0));
    let verdict = |heap: &[(f64, u64)], rss: &[(f64, u64)]| {
        let r = Report {
            heap: heap.to_vec(),
            rss: rss.to_vec(),
            ..Default::default()
        };
        r.mem_check()
    };
    let reserves = verdict(&flat, &climbs);
    assert_eq!(reserves.pass, Some(true), "{reserves:?}");
    assert!(
        reserves.detail.starts_with("heap in use: 0.0 MiB"),
        "{reserves:?}"
    );
    assert_eq!(verdict(&climbs, &flat).pass, Some(false), "a leak");
    assert_eq!(verdict(&[], &climbs).pass, Some(false), "no heap: the RSS");
    assert_eq!(verdict(&[], &flat).pass, Some(true));
    assert_eq!(
        verdict(&[], &[]).pass,
        Some(false),
        "no samples prove nothing"
    );
}

/// Engines that were processes of their own: each is judged over its own life. Too short a life is said
/// and not passed, and a run of a day or more fails when it had nothing to judge.
#[test]
fn selftest_each_engine_process_is_judged_over_its_life() {
    let life = |hours: f64, mib_per_hour: f64| {
        let n = (hours * 360.0) as u32;
        let points: Vec<(f64, u64)> = (0..=n)
            .map(|i| {
                let at = f64::from(i) * 10.0;
                let grown = at / 3600.0 * mib_per_hour * 1024.0;
                (at, (40_960.0 + grown) as u64)
            })
            .collect();
        EngineMem::of(&points)
    };
    let verdict = |lives: &[EngineMem], minutes: u32| judge_engines(lives, minutes);
    let day = 48 * 60;
    let steady = verdict(&[life(0.3, 50.0), life(24.0, 1.0)], day);
    assert_eq!(steady.pass, Some(true), "{steady:?}");
    assert!(steady.detail.contains("1 NOT JUDGED"), "{steady:?}");
    // The one that grows is found beside one that does not, though it was killed long before the end.
    let killed = verdict(&[life(10.0, 20.0), life(24.0, 0.0)], day);
    assert_eq!(killed.pass, Some(false), "{killed:?}");
    let short = [life(0.3, 0.0), life(1.9, 0.0)];
    assert_eq!(verdict(&short, 60).pass, None, "an hour judges nothing");
    let blind = verdict(&short, day);
    assert_eq!(blind.pass, Some(false), "{blind:?}");
    assert!(
        blind.detail.contains("the longest lived 1 h 5"),
        "{blind:?}"
    );
}

/// What the soak reads of an engine process has to be there: the exporter's own text gives every value,
/// and a missing metric is an error, because a check on a 0 that nobody exported cannot fail.
#[test]
fn selftest_a_missing_metric_is_an_error() {
    let mut text: String = lazyview::Metrics::default()
        .counters()
        .iter()
        .map(|(name, _)| format!("lazyview_{name}_total 1\n"))
        .collect();
    text += "lazyview_inflight_rows 2\nlazyview_lag_bytes_held 3\nlazyview_streaming 1\n";
    let read = |t: &str| reading_of(&Scraped::parse(Instant::now(), t).expect("a scrape"));
    let r = read(&text).expect("every value is there");
    assert_eq!(
        (r.inflight_rows, r.lag_bytes_held, r.streaming),
        (2, 3, true)
    );
    let table = counters_since(&r.counters, &Default::default());
    assert!(table.iter().all(|(_, v)| *v == 1), "{table:?}");
    assert_eq!(
        (r.counters.src_heals, r.counters.definition_reloads),
        (1, 1)
    );
    for gone in [
        "lazyview_refresh_errors_total 1\n",
        "lazyview_streaming 1\n",
    ] {
        assert!(read(&text.replace(gone, "")).is_err(), "without {gone}");
    }
    assert!(ViewsNow::of(&serde_json::json!({"views": {}})).is_err());
}

/// The soak's waits judge each view by its mode, from `/stats` alone (lv-super ruling on
/// soak-proposal.md, option (a)): a view has the target once its oldest held-back change is past it,
/// or, holding nothing back, once the engine had read past it when it said so. A full-mode view below
/// the target is deferred within the bound and fails past it; an incremental one is waited for, and
/// with `FullViews::Wait` every view is.
#[test]
fn selftest_soak_waits_judge_each_view_by_its_mode() {
    let view = |mode: &str, since: serde_json::Value| {
        serde_json::json!({
            "mode": mode, "whole_view_refreshes": 0, "builds": 0, "rebuild_reasons": {},
            "last_whole_view_refresh": null, "ids_pending": 0, "cascade_cached_rows": 0, "since": since,
        })
    };
    let doc = |read: &str, views: serde_json::Value| {
        let mut d = serde_json::json!({ "batches_dropped": 0, "views": views });
        d["read_position"] = serde_json::json!(read);
        ViewsNow::of(&d).expect("a /stats document")
    };
    let target = lazyview::binlog::Position {
        file: "binlog.000004".into(),
        pos: 500,
    };
    let (now, hold) = (10_000, Duration::from_secs(600 + 393));
    let held = |at: u64, unix: u64| serde_json::json!({ "position": format!("binlog.000004:{at}"), "unix": unix });
    let st = |v: &ViewsNow, full| v.standing(&target, now, hold, full);
    let caught = doc(
        "binlog.000004:900",
        serde_json::json!({ "s.inc": view("incremental", serde_json::Value::Null),
                            "s.full": view("full", held(600, 9_000)) }),
    );
    assert!(
        st(&caught, FullViews::Defer).done() && st(&caught, FullViews::Defer).deferred.is_empty()
    );
    // Nothing held back at a hand-over that had not read the target yet says nothing about it.
    let early = doc(
        "binlog.000004:450",
        serde_json::json!({ "s.inc": view("incremental", serde_json::Value::Null) }),
    );
    assert_eq!(st(&early, FullViews::Defer).behind, ["inc"]);
    let slot = doc(
        "binlog.000004:900",
        serde_json::json!({ "s.inc": view("incremental", serde_json::Value::Null),
                            "s.full": view("full", held(400, now - 212)) }),
    );
    let d = st(&slot, FullViews::Defer);
    assert!(d.done(), "{d:?}");
    assert_eq!(
        (d.deferred[0].view.as_str(), d.deferred[0].age),
        ("full", Duration::from_secs(212))
    );
    assert_eq!(
        common::soakengine::Standing::lines(
            &d.deferred,
            &[],
            Duration::from_secs(600),
            "not compared at this check"
        ),
        ["full: deferred 212 s of 600 s + stall, not compared at this check"]
    );
    assert_eq!(st(&slot, FullViews::Wait).behind, ["full"]);
    let late = doc(
        "binlog.000004:900",
        serde_json::json!({ "s.full": view("full", held(400, now - hold.as_secs() - 1)) }),
    );
    let o = st(&late, FullViews::Defer);
    assert!(!o.done() && o.overdue.len() == 1, "past the bound: {o:?}");
    let inc = doc(
        "binlog.000004:900",
        serde_json::json!({ "s.inc": view("incremental", held(400, now)) }),
    );
    assert_eq!(st(&inc, FullViews::Defer).behind, ["inc"]);
}

/// The report keeps the rebuilds of full-mode views apart from those of incremental views, in the
/// words `incremental: N; full-mode, by design every <interval>: M`: a later check of the same engine
/// replaces what an earlier one read (the `/stats` counts are cumulative per engine start), and a new
/// engine adds its own.
#[test]
fn selftest_soak_report_shows_full_mode_rebuilds_apart() {
    let view = |name: &str, mode: &str, n: u64| ViewRow {
        name: name.into(),
        target: "source".into(),
        mode: mode.into(),
        whole_view_refreshes: n,
        ..Default::default()
    };
    let minute = Duration::from_secs(60);
    let mut r = Report::new("smoke", 1, "mysql://u:p@127.0.0.1:1/d", "mysql84");
    r.lives.push(Life {
        began: Instant::now(),
        rss: None,
        full_refresh: minute,
    });
    r.observe_rebuilds(&[view("w_i", "incremental", 2), view("w_f", "full", 30)]);
    r.observe_rebuilds(&[view("w_i", "incremental", 3), view("w_f", "full", 31)]);
    r.lives.push(Life {
        began: Instant::now(),
        rss: None,
        full_refresh: minute,
    });
    r.observe_rebuilds(&[view("w_i", "incremental", 0), view("w_f", "full", 4)]);
    let line = r.rebuilds_line();
    assert!(
        line.contains("incremental: 3; full-mode, by design every 1 min: 35"),
        "{line}"
    );
    assert!(line.contains("2 engine start(s)"), "{line}");
    assert_eq!(
        split_words(0, 7, &[Duration::ZERO]),
        "incremental: 0; full-mode, by design on every flush: 7"
    );
    assert_eq!(
        split_words(1, 2, &[Duration::from_millis(600_000)]),
        "incremental: 1; full-mode, by design every 10 min: 2"
    );
}

/// The soak's engines run what a deployment runs: the harness gives them no `LAZYVIEW_*` beyond
/// [`SERVICE_KEYS`], and every setting the short suites change is the engine's own default there, so
/// the soak's one full-mode view is rebuilt on the production cadence and not on every flush. The
/// test defaults are read through the same parser and must differ, or the comparison proves nothing.
#[test]
fn selftest_soak_engines_run_production_defaults() {
    let dsn = "mysql://lv:lv@127.0.0.1:3306/lvtest";
    let parse = |env: &std::collections::BTreeMap<String, String>| {
        lazyview::Config::from_lookup(|k| env.get(k).cloned()).expect("a configuration")
    };
    let stock = parse(&[("LAZYVIEW_DSN".to_string(), dsn.to_string())].into());
    for env in [
        engine_env(dsn, Defaults::Service),
        in_process_env(dsn, Defaults::Service),
    ] {
        let stray: Vec<&String> = env
            .keys()
            .filter(|k| k.starts_with("LAZYVIEW_") && !SERVICE_KEYS.contains(&k.as_str()))
            .collect();
        assert!(stray.is_empty(), "set beyond SERVICE_KEYS: {stray:?}");
        let c = parse(&env);
        assert_eq!(c.full_refresh_interval, stock.full_refresh_interval);
        assert_eq!(c.batch_window, stock.batch_window);
        assert_eq!(c.heartbeat, stock.heartbeat);
        assert_eq!(c.instance_id, stock.instance_id);
        assert!(!c.server_id_fixed, "the engine draws its own server id");
        assert!(
            c.health_addr.is_some(),
            "the soak reads /metrics and /stats"
        );
        assert!(c.health_token.is_none(), "a stock endpoint has no token");
    }
    let short = parse(&in_process_env(dsn, Defaults::Test));
    assert_ne!(short.batch_window, stock.batch_window);
    assert_ne!(short.heartbeat, stock.heartbeat);
    assert_eq!(
        short.full_refresh_interval,
        Duration::from_millis(test_full_refresh_ms())
    );
}

/// What the soak's check relies on for a view in `full` mode, against a real server and an engine
/// with a full-refresh interval of its own (20 s, the test's short setting for the cadence): the
/// reported position does not wait for the view's deferred changes, so the catch-up reads the view's
/// own `since` in `/stats` and returns only after the rebuild that has them went live, and the view is
/// exact the moment it returns, with no wait of its own. The rebuild count shows the catch-up waited
/// for one. The catch-up's stall bound is the engine's own and covers that hold
/// ([`SoakEngine::position_hold`]).
///
/// Then the start: the engine is stopped, the view's tables change while it is down, and a new
/// engine builds the view from a whole read instead of resuming it. A catch-up that defers full-mode
/// views ([`FullViews::Defer`]) right after that start must not call the views caught up on the
/// reported position alone, nor on a `/stats` with no hand-over yet: it returns with the view named
/// deferred (the changes replayed into its build are owed to its next slot), and the waiting
/// catch-up then finds it exact.
#[test]
fn selftest_soak_full_mode_view_is_exact_after_the_catch_up() {
    scenario(
        "selftest_soak_full_mode_view_is_exact_after_the_catch_up",
        |ctx| async move {
            let db = ctx.new_db("self_soak_full").await?;
            let mut c = db.conn().await?;
            exec(&mut c, "CREATE TABLE fa (id INT PRIMARY KEY, v INT)").await?;
            exec(&mut c, "CREATE TABLE fb (id INT PRIMARY KEY, v INT)").await?;
            exec(&mut c, "INSERT INTO fa VALUES (1, 1)").await?;
            let specs = [ViewSpec::new(
                "sf_union",
                Kind::Full,
                "SELECT 'a' AS src, id, v FROM fa UNION SELECT 'b', id, v FROM fb",
            )];
            let interval = Duration::from_secs(20);
            let every = interval.as_millis().to_string();
            let (mut eng, _) = start_engine_with_views::<Engine>(
                &ctx,
                &db,
                &specs,
                &[("LAZYVIEW_FULL_REFRESH_MS", every.as_str())],
            )
            .await?;
            let tt = SoakEngine::target_timeout(&eng);
            ensure!(
                eng.position_hold(tt) == engine_bounds::stall(tt) + interval,
                "the hold bound is the engine's stall bound plus its own interval"
            );
            let mode = rows(
                &mut c,
                "SELECT CAST(mode AS CHAR) FROM _lazyview_state WHERE name = 'sf_union'",
            )
            .await?;
            ensure!(
                mode.iter().all(|r| r[0].as_deref() == Some("full")) && !mode.is_empty(),
                "the premise: the engine keeps sf_union in full mode, not {mode:?}"
            );
            let refreshes = |v: &ViewsNow| {
                v.view(&db, "sf_union")
                    .map_or(0, |s| s.whole_view_refreshes)
            };
            for (i, stmt) in [
                "INSERT INTO fb VALUES (1, 1)",
                "INSERT INTO fa VALUES (2, 2)",
                "UPDATE fb SET v = 3 WHERE id = 1",
            ]
            .into_iter()
            .enumerate()
            {
                let before = refreshes(&eng.views().await?);
                let t = Instant::now();
                exec(&mut c, stmt).await?;
                eng.catch_up(&mut c, t_catchup(), 2, FullViews::Wait)
                    .await?;
                let took = t.elapsed();
                check_views(&db, &specs)
                    .await
                    .with_context(|| format!("change {i} ({stmt}), {took:?} after it"))?;
                let after = refreshes(&eng.views().await?);
                ensure!(
                    after > before,
                    "change {i}: the catch-up returned without a rebuild of the full-mode view \
                     ({before} -> {after} whole-view refreshes, {took:?})"
                );
                ctx.log(format!(
                    "change {i}: exact after a catch-up of {took:?}, whole-view refreshes {before} -> {after}"
                ));
            }
            eng.stop().await?;
            exec(&mut c, "UPDATE fa SET v = v + 10").await?;
            exec(&mut c, "INSERT INTO fb VALUES (2, 7)").await?;
            // A slot of its own, longer than an idle `/stats` hand-over (15 s), so the deferral is
            // still there when the hand-over that shows it comes.
            let restarted = Duration::from_secs(60).as_millis().to_string();
            let mut eng = <Engine as SoakEngine>::start(
                &ctx,
                &db,
                &[("LAZYVIEW_FULL_REFRESH_MS", restarted.as_str())],
            )
            .await?;
            let st = eng
                .catch_up(&mut c, t_catchup(), 1, FullViews::Defer)
                .await?;
            ensure!(
                st.deferred.iter().any(|d| d.view == "sf_union"),
                "right after a start the full-mode view owes the changes replayed into its build: \
                 the deferring catch-up must name it, not call it caught up ({st:?})"
            );
            eng.catch_up(&mut c, t_catchup(), 2, FullViews::Wait)
                .await?;
            check_views(&db, &specs)
                .await
                .context("after the start, once the waiting catch-up returned")?;
            let log = std::fs::read_to_string(eng.log_path())?;
            ensure!(
                !log.lines()
                    .any(|l| l.contains("resuming existing materialized table")),
                "a full-mode view is built at a start, never resumed"
            );
            ctx.log(format!(
                "after the start: deferred {:?}, then exact",
                st.deferred
            ));
            eng.stop().await?;
            Ok(())
        },
    );
}

/// A soak's engine as a process of its own, against a real server: what is read of it, its memory, a
/// crash, a stop, and one that ends by itself, which has to be told with how it ended.
#[test]
fn selftest_soak_engine_as_a_process() {
    scenario("self_soak_proc", |ctx| async move {
        let db = ctx.new_db("self_soak_proc").await?;
        let mut c = db.conn().await?;
        exec(&mut c, "CREATE TABLE t (id INT PRIMARY KEY, n INT)").await?;
        exec(&mut c, "INSERT INTO t VALUES (1, 1)").await?;
        let specs = [ViewSpec::new(
            "sp_rows",
            Kind::Incremental,
            "SELECT t.id, t.n FROM t",
        )];
        let (mut eng, _) = start_engine_with_views::<Shipped>(&ctx, &db, &specs, &[]).await?;
        exec(&mut c, "INSERT INTO t VALUES (2, 2)").await?;
        eng.catch_up(&mut c, t_catchup(), 2, FullViews::Wait)
            .await?;
        check_views(&db, &specs).await?;
        wait_until("the flush in /stats", t_catchup(), || async {
            Ok(eng.views().await?.view(&db, "sp_rows").is_some())
        })
        .await?;
        let (rss, heap) = eng.memory()?;
        ensure!(rss > 0 && heap.is_none(), "{rss} KiB, {heap:?}");
        let life = eng.life().rss.context("a process has a series")?;
        eng.crash().await?;
        ensure!(!life.lock().unwrap().is_empty(), "no memory sample");

        // Not before it streams: SIGTERM ends a process that has not set up its handler yet.
        let mut eng = Shipped::start(&ctx, &db, &[]).await?;
        eng.wait_for("streaming", t_ready(), |r| r.streaming)
            .await?;
        eng.stop().await?;

        let mut eng = Shipped::start(&ctx, &db, &[]).await?;
        eng.wait_for("streaming", t_ready(), |r| r.streaming)
            .await?;
        engineproc::signal(eng.pid(), engineproc::Signal::Kill)?;
        let told = eng
            .wait_for("nothing", t_catchup(), |_| false)
            .await
            .expect_err("the process is gone");
        let told = format!("{told:#}");
        ensure!(
            told.contains("ended by itself") && told.contains("signal: 9"),
            "{told}"
        );
        Ok(())
    });
}

/// WARN accounting (§4): a synthetic 40-line log, two allowlisted buckets (a target behind and
/// reconnecting, `EXPECTED_WARNS`) and one unexpected one; an `ERROR` line and a panic are hard
/// failures, and a level word inside a message must not move the line's bucket.
#[test]
fn selftest_warn_bucketing() {
    let mut lines: Vec<String> = (0..37)
        .map(|i| format!("2026-11-12T11:00:{i:02}Z  INFO lazyview::engine: flush {i} rows=3"))
        .collect();
    lines.push(
        "2026-11-12T11:01:00Z  WARN lazyview::engine: view=items target=t1 buffered_mib=2 the \
         changes kept for this target exceed their 4194304 byte budget"
            .to_string(),
    );
    lines.push(
        "2026-11-12T11:01:01Z  WARN lazyview::engine: view=items target=t1 write failed: \
         connection reset; retrying in 250ms"
            .to_string(),
    );
    lines
        .push("2026-11-12T11:01:02Z  WARN lazyview::engine: something nobody expected".to_string());
    assert_eq!(lines.len(), 40, "the synthetic log is 40 lines");

    let warns =
        scan_warn_text(&lines.join("\n"), "synthetic", &[]).expect("the log has no ERROR line");
    assert_eq!(warns.len(), 3, "one bucket per WARN: {warns:?}");
    assert_eq!(warns.values().sum::<u64>(), 3);
    let bad = unexpected_warns(&warns);
    assert_eq!(bad.len(), 1, "one unexpected bucket: {warns:?}");
    assert!(
        bad[0].starts_with("something nobody"),
        "the unexpected bucket: {}",
        bad[0]
    );
    // The two expected buckets are bucketed by their message, not by their `view=`/`target=` fields.
    assert!(warns
        .keys()
        .any(|k| k.starts_with("the changes kept for this target")));
    assert!(warns
        .keys()
        .any(|k| k.starts_with("write failed: connection reset")));

    // A level word inside a message does not make the line an ERROR, and an ERROR line fails.
    let quiet = "2026-11-12T11:02:00Z  INFO lazyview::engine: no WARN here, ERROR words stay INFO";
    assert!(scan_warn_text(quiet, "synthetic", &[]).unwrap().is_empty());
    assert!(
        scan_warn_text(
            "2026-11-12T11:03:00Z ERROR lazyview::engine: refresh failed: ERROR 1062 (23000)",
            "synthetic",
            &[]
        )
        .is_err(),
        "an ERROR line fails the run"
    );
    assert!(
        scan_warn_text(
            "thread 'main' panicked at src/engine.rs:1: boom",
            "synthetic",
            &[]
        )
        .is_err(),
        "a panic fails the run"
    );
}

/// What a source outage of the run's own making explains (`Attribution::source_outage_began`): the
/// WARN lines that name the lost server, while it lasts. The same words a second after the check
/// that ended it, another cause inside it, and any ERROR are what they always were.
#[test]
fn selftest_warns_of_a_source_outage() {
    let line = |second: &str, level: &str, msg: &str| {
        format!("2026-11-12T11:0{second}.250000Z {level} lazyview::engine::fence: {msg}")
    };
    let lost = "leadership lock: beat failed (ERROR 1053 (08S01): Server shutdown in progress)";
    let mut run = Attribution::default();
    run.source_outage_began(1_794_481_260); // 11:01:00
    let still = "the reported position has not advanced for 30s: changes";
    let open = [
        line("0:59", " WARN", lost),
        line("1:00", " WARN", lost),
        line(
            "9:59",
            " WARN",
            "recording refresh times: connection closed",
        ),
        line("1:30", " WARN", "something nobody expected"),
        line(
            "1:31",
            " WARN",
            "the target stopped answering, its own retry takes over",
        ),
        line(
            "1:32",
            " WARN",
            "the swap's lock wait timed out after 5 s per try",
        ),
        line("1:33", " WARN", still),
        line(
            "1:34",
            " WARN",
            "writing to target source: ERROR 1317 (70100): Query execution was interrupted; retry 1",
        ),
    ];
    let warns = scan_warn_text(&open.join("\n"), "synthetic", run.outages()).unwrap();
    assert_eq!(
        unexpected_warns(&warns).len(),
        3,
        "the line before the outage and the two with another cause: {warns:?}"
    );
    assert_eq!(
        warns.get("source outage: 2026-11-12T11:01:00"),
        Some(&5),
        "one bucket per outage, named after its beginning: {warns:?}"
    );
    run.source_outage_ended(1_794_481_260 + 40); // 11:01:40
    let late = [
        line("1:40", " WARN", lost),
        line("1:41", " WARN", lost),
        line("1:42", " WARN", still),
    ];
    let warns = scan_warn_text(&late.join("\n"), "synthetic", run.outages()).unwrap();
    assert_eq!(
        unexpected_warns(&warns).len(),
        2,
        "two lines are late: {warns:?}"
    );
    let error = line(
        "1:30",
        "ERROR",
        "the source read stopped: connection closed",
    );
    assert!(
        scan_warn_text(&error, "synthetic", run.outages()).is_err(),
        "an ERROR line fails the run, outage or not"
    );
}

/// A source outage is over when the engine has found every session it lost, not when the server is
/// back and the views are exact: this one is shorter than a beat of the leadership lock by
/// construction. All of the engine's sessions are killed right after an answered beat, so the lock
/// finds its loss when the server has long been back.
#[test]
fn selftest_an_outage_ends_when_every_session_is_replaced() {
    scenario("selftest_outage_end", |ctx| async move {
        let db = ctx.new_db("selftest_outage_end").await?;
        let mut c = db.conn().await?;
        exec_all(
            &mut c,
            &[
                "CREATE TABLE t (id INT PRIMARY KEY, n INT NOT NULL)",
                "INSERT INTO t VALUES (1, 1), (2, 2)",
            ],
        )
        .await?;
        let specs = [ViewSpec::new(
            "v_t",
            Kind::Incremental,
            "SELECT t.id, t.n FROM t",
        )];
        let (mut eng, _) = start_with_views(&ctx, &db, &specs, &[]).await?;
        let metrics = eng.metrics.clone();
        let beat = move || lazyview::Metrics::get(&metrics.gauges.leader_last_beat_ok);
        let last = beat();
        wait_until("an answered beat", t_ready(), || {
            let fresh = beat() != last;
            async move { Ok(fresh) }
        })
        .await?;

        let loss = SourceLoss::before(&mut eng).await?;
        let began = unix_now();
        let ids = session_ids(&mut c, &format!("DB = {}", q(&db.name))).await?;
        ensure!(ids.len() >= 3, "the engine's sessions: {ids:?}");
        for id in ids {
            // A session can end on its own between the listing and the KILL. Only 1094 means it
            // was already gone; any other error still fails the scenario.
            kill_session(&mut c, id).await?;
        }
        let back = unix_now();
        exec(&mut c, "UPDATE t SET n = n + 1").await?;
        ctx.log(loss.noticed(&mut eng, back).await?);
        verify(&ctx, &mut eng, &db, &specs, "the sessions replaced").await?;

        let warns = |ended: u64| -> Result<Vec<String>> {
            let mut run = Attribution::default();
            run.source_outage_began(began);
            run.source_outage_ended(ended);
            let warns = scan_warns(std::slice::from_ref(&eng.log_path), run.outages())?;
            Ok(unexpected_warns(&warns).into_iter().cloned().collect())
        };
        let late = warns(back)?;
        ensure!(
            late.iter()
                .any(|w| w.contains("leadership lock: beat failed")),
            "the lock found its loss at once, so this run proves nothing: {late:?}"
        );
        let left = warns(unix_now())?;
        ensure!(left.is_empty(), "news after the outage: {left:?}");
        eng.stop().await
    });
}

// ---------------------------------------------------------------------------------------------
// The harness's own HTTP client (issue #216): no server, no engine.
// ---------------------------------------------------------------------------------------------

/// Both helpers of `common::engine` decode a `Transfer-Encoding: chunked` answer. The toxiproxy
/// API answers chunked once a body is large, and a chunk-blind read hands the caller the size
/// lines as payload (`"200, not JSON: 14de"`), which is how the chaos suite's `Drop` cleanup
/// leaked proxies into the listen band. A canned listener stands in for the server: chunked on one
/// connection, plain `Content-Length` on the next (where the decode must be the identity).
#[tokio::test]
async fn selftest_http_decodes_chunked_body() -> anyhow::Result<()> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    // Big enough that the size lines are two hex digits, as the leaked `GET /proxies` answer's
    // were (`14de` = 5342 bytes) — a decoder that only handled `0`..=`9` would pass a toy body.
    let payload = format!(
        "{{\"name\":\"{}\",\"n\":7,\"items\":[1,2,3],\"ok\":true}}",
        "entity".repeat(8)
    );
    let mut chunked: Vec<u8> =
        b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n".to_vec();
    for part in payload.as_bytes().chunks(23) {
        chunked.extend_from_slice(format!("{:x}\r\n", part.len()).as_bytes());
        chunked.extend_from_slice(part);
        chunked.extend_from_slice(b"\r\n");
    }
    chunked.extend_from_slice(b"0\r\n\r\n");
    let plain = format!(
        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{payload}",
        payload.len()
    );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?.to_string();
    let serve = tokio::spawn(async move {
        for answer in [chunked, plain.into_bytes()] {
            // One canned answer per connection: the client asks once and the server closes.
            let (mut s, _) = listener
                .accept()
                .await
                .expect("the harness client connects");
            let mut request = [0u8; 512];
            let got = s.read(&mut request).await.expect("the request arrives");
            assert!(got > 0, "the client sent its request");
            s.write_all(&answer).await.expect("the answer goes out");
            s.shutdown().await.expect("the answer is the whole body");
        }
    });

    let (status, v) = http_json(&addr, "POST", "/proxies", "{}").await?;
    assert_eq!(status, 200, "the chunked answer's status");
    assert_eq!(v["name"].as_str(), Some("entity".repeat(8).as_str()));
    assert_eq!(v["n"].as_i64(), Some(7));
    assert_eq!(v["items"].as_array().map(|a| a.len()), Some(3));

    let r = request(&addr, "GET", "/stats", "").await?;
    assert_eq!(r.status, 200, "the plain answer's status");
    assert_eq!(
        r.body, payload,
        "Content-Length body passes through untouched"
    );
    assert!(
        r.head.contains("Content-Length: "),
        "the head stays raw: {}",
        r.head
    );
    serve.await.expect("the canned server finished");
    Ok(())
}

/// Strict mode (`LAZYVIEW_TEST_STRICT`): the prefix list decides which tests may not skip, and a
/// refused skip names the reason. Checked on the pure functions, since the environment is shared
/// by the parallel tests of this binary.
#[test]
fn selftest_strict_skip_rules() {
    // "1" covers every test; a comma list covers the tests whose name starts with an entry.
    assert!(strict_applies("1", "tg_fanout"));
    assert!(strict_applies("targets_", "targets_one_target_down"));
    assert!(!strict_applies("targets_", "tg_fanout"));
    assert!(strict_applies(
        "selftest_x, targets_",
        "targets_fan_out_and_retarget"
    ));
    assert!(!strict_applies("selftest_x, targets_", "soak_run"));
    assert!(!strict_applies(" , ", "targets_fan_out_and_retarget"));
    // Strict on and covering the test: the skip is a failure, and the message names the reason.
    let msg = skip_failure(
        Some("targets_"),
        "targets_pg_first_build",
        "no PostgreSQL DSN",
    )
    .expect("a covered skip must fail");
    assert!(msg.contains("targets_pg_first_build"), "{msg}");
    assert!(msg.contains("no PostgreSQL DSN"), "{msg}");
    // Strict off, or not covering the test: the skip stays a visible skip.
    assert!(skip_failure(None, "targets_pg_first_build", "no PostgreSQL DSN").is_none());
    assert!(skip_failure(Some("targets_"), "tg_fanout", "no DSN").is_none());

    // A scenario tag is not necessarily the libtest name. Strict must judge either name, including
    // the last segment of a module-qualified path, while the printed line keeps the tag as context.
    const TAG: &str = "reg_xa_def";
    const REAL: &str = "availability::reg_xa_view_defined_while_prepared";
    assert!(strict_applies_to(REAL, TAG, REAL));
    assert!(strict_applies_to(
        "reg_xa_view_defined_while_prepared",
        TAG,
        REAL
    ));
    assert!(strict_applies_to("reg_xa_view_", TAG, REAL));
    assert!(strict_applies_to(TAG, TAG, REAL));
    assert!(!strict_applies_to("reg_other", TAG, REAL));
    assert!(skip_failure_for(None, TAG, REAL, "no DSN").is_none());
    let msg = skip_failure_for(Some(REAL), TAG, REAL, "no DSN")
        .expect("the exact real name must refuse a skip with a different tag");
    assert!(msg.contains(REAL) && msg.contains(TAG), "{msg}");
    assert!(msg.contains("no DSN"), "{msg}");
    assert_eq!(
        skip_line(TAG, REAL, "no DSN"),
        "SKIP availability::reg_xa_view_defined_while_prepared [reg_xa_def]: no DSN"
    );
    assert_eq!(
        skip_line(REAL, REAL, "no DSN"),
        "SKIP availability::reg_xa_view_defined_while_prepared: no DSN"
    );
    // A module prefix of the real path covers it too.
    assert!(strict_applies_to("availability::", TAG, REAL));
    // Only a libtest-shaped thread name stands for the test; other threads fall back to the tag.
    assert!(is_test_path(REAL) && is_test_path("reg_xa_def"));
    for other in ["main", "tokio-runtime-worker", "", "a::", "::a", "1st"] {
        assert!(!is_test_path(other), "{other:?} is no libtest name");
    }
}

// ---------------------------------------------------------------------------------------------
// The engine-as-process harness (tests/common/engineproc.rs, plan tmp/out/lvs-perf/plan §PR1)
// ---------------------------------------------------------------------------------------------

/// The Prometheus reader, on the shape `src/health/prometheus.rs` writes: counters carry `_total`,
/// gauges are plain, labels are quoted and escaped; and a malformed exposition must not sneak
/// through. Pure: no server, so it can never print a SKIP.
#[test]
fn selftest_engineproc_prom_parse() {
    let text = "# HELP lazyview_events_total x\n# TYPE lazyview_events_total counter\n\
                lazyview_events_total 17\nlazyview_flushes_total 3\nlazyview_streaming 1\n\
                lazyview_inflight_rows 0\nlazyview_applied_binlog_pos{file=\"binlog.000007\"} 4213\n\
                lazyview_supervisor_max{pool=\"write\",endpoint=\"an\\\"x\"} 4\n\
                lazyview_heartbeat_age_seconds 1.5\n";
    let s = Scraped::parse(Instant::now(), text).expect("parse the exposition");
    assert_eq!(s.counter("events"), 17, "counters carry the _total suffix");
    assert_eq!(
        s.gauge("lazyview_streaming"),
        1.0,
        "the lazyview_ prefix is optional"
    );
    assert_eq!(s.gauge("no_such_metric"), 0.0, "an absent metric reads 0");
    assert_eq!(
        s.labelled("supervisor_max", "endpoint", "an\"x"),
        Some(4.0),
        "an escaped label value"
    );
    assert_eq!(s.gauge("heartbeat_age_seconds"), 1.5, "a fractional gauge");
    let p = s.applied_position().expect("the applied position");
    assert_eq!((p.file.as_str(), p.pos), ("binlog.000007", 4213));
    assert!(s.state_line().contains("streaming=1"), "{}", s.state_line());
    // Counter deltas; a restart whose counter went back down saturates at 0.
    let later = Scraped::parse(Instant::now(), "lazyview_events_total 25\n").unwrap();
    assert_eq!(later.delta(&s, "events"), 8);
    assert_eq!(s.delta(&later, "events"), 0);
    for bad in [
        "lazyview_x",
        "lazyview_x notanumber",
        "lazyview_x{a=\"1\" 1",
        " 5",
    ] {
        assert!(
            engineproc::parse_prometheus(bad).is_err(),
            "accepted {bad:?}"
        );
    }
}

/// `/proc` parsing on fixtures — a `comm` holding spaces and parentheses is the classic trap — and
/// the reduction of a sample list: median, peak, the kernel's high-water mark, the CPU delta.
#[test]
fn selftest_engineproc_proc_parse() {
    let line = "42 (lazy view (x)) S 1 42 41 0 -1 0 0 0 0 0 1200 34 0 0 2 0 4195868 0 0 0 0";
    let (state, ticks) = engineproc::parse_stat(line).expect("parse stat");
    assert_eq!(state, 'S');
    assert_eq!(ticks, 1234, "utime+stime, counted from the last `)`");
    assert_eq!(
        engineproc::parse_stat("1 (x) S 1"),
        None,
        "too few fields is not a reading"
    );

    let status = "Name:lazyview\nVmRSS:   123456 kB\nRssAnon:     100 kB\nVmHWM:   234567 kB\n";
    assert_eq!(
        engineproc::parse_status_mem(status),
        Some((123456, 234567)),
        "VmRSS and VmHWM in KiB"
    );
    assert_eq!(
        engineproc::parse_status_mem("Name:lazyview\nVmRSS: 1 kB\n"),
        None,
        "a status without VmHWM is not a reading"
    );

    let st = |state: char, cpu_ticks: u64, rss_kib: u64, vmhwm_kib: u64| ProcStat {
        state,
        cpu_ticks,
        rss_kib,
        vmhwm_kib,
    };
    let samples = vec![
        Sample {
            at: Duration::from_millis(0),
            stat: st('R', 100, 100, 120),
        },
        Sample {
            at: Duration::from_millis(10),
            stat: st('T', 100, 300, 320),
        },
        Sample {
            at: Duration::from_millis(20),
            stat: st('T', 100, 200, 320),
        },
        Sample {
            at: Duration::from_millis(30),
            stat: st('S', 150, 500, 520),
        },
        Sample {
            at: Duration::from_millis(40),
            stat: st('S', 150, 400, 520),
        },
    ];
    let u = engineproc::reduce_samples(samples);
    assert_eq!(
        (u.samples, u.stopped_samples),
        (5, 2),
        "the stopped window is counted"
    );
    assert_eq!(u.rss_med_kib, 300, "the median of 100,200,300,400,500");
    assert_eq!((u.rss_first_kib, u.rss_peak_kib), (100, 500));
    assert_eq!(u.rss_mean_kib, 300);
    assert_eq!(u.vmhwm_kib, 520, "the kernel's peak, not the sampled one");
    assert_eq!(u.wall, Duration::from_millis(40));
    assert!((u.cpu_seconds - 0.5).abs() < 1e-9, "{}", u.cpu_seconds);
    assert_eq!(
        engineproc::reduce_samples(vec![]).samples,
        0,
        "no samples, no claim"
    );
}

/// The kill-point picker: the same seed gives the same sequence (so a red run reproduces), every
/// point is dealt once per deck (a crash loop covers every mode before any repeats), and `peek` does
/// not consume the plan.
#[test]
fn selftest_engineproc_kill_points_seeded() {
    let seq = |seed: u64| -> Vec<&'static str> {
        KillPointPlan::new(seed)
            .peek(24)
            .iter()
            .map(|k| k.name())
            .collect()
    };
    assert_eq!(seq(7), seq(7), "the same seed must give the same sequence");
    assert_ne!(seq(7), seq(8), "different seeds must differ");
    for seed in [1u64, 7, 99, 1_234_567] {
        let s = seq(seed);
        for k in KillPoint::all() {
            let n = s[..KillPoint::all().len()]
                .iter()
                .filter(|x| **x == k.name())
                .count();
            assert_eq!(
                n,
                1,
                "seed {seed}: {} dealt {n} times in the first deck",
                k.name()
            );
        }
    }
    let mut p = KillPointPlan::new(3);
    let expected = p.peek(3);
    let dealt: Vec<KillPoint> = (0..3).map(|_| p.next()).collect();
    assert_eq!(expected, dealt, "peek previews exactly what next() deals");
    assert!(
        KillPoint::all().contains(&expected[0]),
        "a point outside the deck"
    );
    // Every name is distinct, so a table row per point cannot collide.
    let names: Vec<&str> = KillPoint::all().iter().map(|k| k.name()).collect();
    let mut sorted = names.clone();
    sorted.sort_unstable();
    sorted.dedup();
    assert_eq!(sorted.len(), names.len(), "{names:?}");
}

/// The sampler against the kernel's own accounting for **one** process: `VmHWM` is what `time -v`
/// prints as maximum resident set size and `utime+stime` what it prints as user+system (both come
/// from `getrusage`'s source), so the sampled peak RSS has to land within 5 % of the peak the kernel
/// recorded. GNU `time` is compared as well when the host has it; a host without it still gets the
/// kernel's numbers (the same ones `time -v` reports), and the missing `time -v` leg is a **loud**
/// skip — a visible `SKIP` line that `LAZYVIEW_TEST_STRICT` or CI turns red rather than a captured
/// note that reads green (#407). `sort` on a seeded file:
/// deterministic, and it holds megabytes in memory, so a 5 % band says something.
///
/// The window is sized by **work**, not by the runner: the sampler takes one sample per interval, so a
/// fixed input measures a different number of samples on every machine class — a fast runner sorted the
/// first input in 20 ms and the window came out at 9 samples, too few to say anything about a peak. So
/// the input doubles from the size that proves the claim on a slow host until the run outlasts the
/// minimum window by a margin. A fast runner gets more work, never a shorter look. The bars below are
/// what has to be cleared either way.
///
/// The second bar is in **CPU**, from the reference itself (`time -v`'s user+sys, the kernel's
/// cumulative figure for the child): the sampler's window can sit below that figure only by the CPU
/// the child spent before the sampler's first and after its last `/proc` read — a runner-side attach
/// gap of some tens of ms that no workload size shrinks (on a loaded CI runner a 60 ms gap over a
/// 160 ms window crossed the old 5 %-with-0.05 s-floor band, #407). A window whose kernel figure is a
/// multiple of that gap cannot be crossed by it; the same multiple is what keeps the first sample
/// inside `sort`'s ramp, so "the sampler saw the memory grow" holds under load too.
#[test]
fn selftest_engineproc_sampler_vs_time() {
    /// The bar: below it a "peak" is one `/proc` read of one process and nothing more.
    const MIN_SAMPLES: usize = 10;
    /// How far above the bar the window is driven, so a runner several times faster than this host
    /// cannot land the sample count on the edge of the bar.
    const WINDOW_MARGIN: usize = 3;
    /// The CPU bar the growth loop also sizes to, read from the reference (`time -v`'s user+sys;
    /// the sampler's own window figure when the host has no `time`, which asks nothing of it).
    /// `sort` of the cap-size file below measured 2.3 s of user+sys on this host, so the bar has
    /// room for a runner whose `sort` is several times more CPU-efficient; a runner that reaches
    /// the cap below the bar sorts the cap anyway — it is the work floor, and the band below is
    /// priced for it.
    const MIN_KERNEL_CPU: f64 = 1.8;
    /// The CPU-vs-reference band, as a share of the kernel's cumulative figure plus three clock
    /// ticks (0.01 s each): one for the `/proc` field's tick resolution, two for `time`'s own 0.01 s
    /// display rounding of user and sys. At the CPU bar that is 0.21 s — several times the worst
    /// attach gap observed on a loaded runner (60 ms, #407), while everything this cross-check
    /// exists to catch (the wrong pid, the wrong field, the wrong tick rate) misses by multiples.
    const CPU_BAND: f64 = 0.10;
    /// Ceiling on the growth: room to clear the sample margin and the CPU bar on a very fast
    /// runner, small enough that `sort` (which holds its whole input) stays a fraction of the
    /// harness's own memory — 1.92 M lines sorted ~290 MiB here.
    const MAX_LINES: usize = 1_920_000;
    const INTERVAL: Duration = Duration::from_millis(2);

    let dir = logs_root().join(format!("selftest-sampler-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let input = dir.join("sort-in.txt");
    let sort = ["/usr/bin/sort", "/bin/sort"]
        .iter()
        .map(PathBuf::from)
        .find(|p| p.is_file())
        .expect("sort");

    let mut lines = 60_000;
    let (u, gnu) = loop {
        let mut r = engineproc::Rng::new(0x243f_6a88_85a3_08d3); // fixed: every size is the same file, longer
        let mut data = String::new();
        for i in 0..lines {
            writeln!(data, "{:020x} line-{i}", r.next_u64()).unwrap();
        }
        assert!(
            data.len() >= 1 << 20,
            "the workload is too small to measure: {} B",
            data.len()
        );
        std::fs::write(&input, &data).unwrap();
        let (u, gnu) = engineproc::run_measured(
            &sort,
            &[input.display().to_string(), "-o".into(), "/dev/null".into()],
            INTERVAL,
        )
        .expect("run sort under the sampler");
        engineproc::measured(format!(
            "sampler: {lines} lines, {} KiB in, kernel cpu {:.3}s: {}",
            data.len() / 1024,
            gnu.map_or(u.cpu_seconds, |t| t.user_s + t.sys_s),
            u.line()
        ));
        // Both bars, from the reference where it has one: `sort` keeps doubling until the window
        // is wide enough to say anything (samples) and the kernel's cumulative figure for the run
        // is far enough above any runner-side attach gap to price a band against it (CPU). The
        // cap is the work floor: a runner whose `sort` burns little CPU still sorts it.
        let kernel_cpu = gnu.map_or(u.cpu_seconds, |t| t.user_s + t.sys_s);
        if u.samples >= MIN_SAMPLES * WINDOW_MARGIN
            && (gnu.is_none() || kernel_cpu >= MIN_KERNEL_CPU || lines >= MAX_LINES)
        {
            break (u, gnu);
        }
        assert!(
            lines * 2 <= MAX_LINES,
            "sort of {} lines still only filled the window with {}/{} samples and {:.2}/{:.2}s \
             of kernel cpu: {}",
            lines,
            u.samples,
            MIN_SAMPLES,
            kernel_cpu,
            MIN_KERNEL_CPU,
            u.line()
        );
        lines *= 2;
    };
    engineproc::measured(format!("kernel : time -v: {gnu:?}"));
    assert!(
        u.samples >= MIN_SAMPLES,
        "too few samples to say anything: {}",
        u.line()
    );
    assert!(u.cpu_seconds > 0.0, "sort used no CPU: {}", u.line());
    assert!(
        u.rss_peak_kib > u.rss_first_kib,
        "the sampler never saw the memory grow: {}",
        u.line()
    );
    assert!(
        u.rss_first_kib <= u.rss_med_kib && u.rss_med_kib <= u.rss_peak_kib,
        "{}",
        u.line()
    );
    assert!(
        u.vmhwm_kib >= u.rss_peak_kib,
        "the kernel's peak below the sampled one: {}",
        u.line()
    );
    // The fidelity claim: at 2 ms the sampled peak came within 5 % of the peak the kernel recorded.
    let missed = 100.0 - 100.0 * u.rss_peak_kib as f64 / u.vmhwm_kib as f64;
    assert!(
        u.vmhwm_kib.saturating_sub(u.rss_peak_kib) <= (u.vmhwm_kib * 5 / 100).max(256),
        "the sampler missed {missed:.1}% of the peak: {}",
        u.line()
    );
    if let Some(t) = gnu {
        // The reference is the kernel's OWN CUMULATIVE figure for the measured child: `time -v`'s
        // user+sys is `getrusage` on the waited-for child, the same finalized `utime+stime` the
        // sampler's `/proc` reads sample. The window it takes is a slice of that total and can sit
        // below it only by the CPU spent before its first and after its last read — a runner-side
        // attach gap, not a property of the program (#407: the old `near` with its constant 0.05 s
        // floor let a 60 ms gap red a 160 ms window on a loaded runner). Priced as a share of the
        // figure itself, with the window sized to MIN_KERNEL_CPU of it above, no scheduling noise
        // has room to cross; quantization — three ticks, the `/proc` field's resolution and
        // `time`'s own display rounding — covers the rest.
        let kernel = t.user_s + t.sys_s;
        assert!(
            (u.cpu_seconds - kernel).abs() <= kernel * CPU_BAND + 0.03,
            "sampler cpu {:.3}s vs time -v {:.3}+{:.3}s: {:.1}% off the kernel's cumulative \
             {kernel:.3}s (band {:.0}% + 3 ticks): {}",
            u.cpu_seconds,
            t.user_s,
            t.sys_s,
            100.0 * (u.cpu_seconds - kernel).abs() / kernel,
            CPU_BAND * 100.0,
            u.line()
        );
        let near = |a: f64, b: f64, floor: f64| (a - b).abs() <= (a.max(b) * 0.05).max(floor);
        assert!(
            near(u.vmhwm_kib as f64, t.max_rss_kib as f64, 256.0),
            "sampler vmhwm {}KiB vs time -v {}KiB",
            u.vmhwm_kib,
            t.max_rss_kib
        );
    } else {
        // The leg that compares against `time -v` ran nowhere: it used to print a captured NOTE
        // and count as green, which is #407's own class (a self-test that does not self-test)
        // living on the other side of the band. The skip is now the loud kind, the shape
        // `skip_multi` and the gate above `selftest_engineproc_finished_time_run` use: visible on
        // the real stderr where the job's skip guard (#285) reads it, refused by
        // `LAZYVIEW_TEST_STRICT` covering this test, and refused outright on CI — CI runs
        // ubuntu-24.04, which has GNU `time`, so a CI runner that cannot find it has broken
        // under the test, and that is a red rather than a silently missing leg. The kernel's own
        // numbers above are asserted either way.
        let why = "/usr/bin/time (GNU time) is not usable here (missing, or `-v /bin/true` does \
                   not exit 0): the cpu/vmhwm cross-check against `time -v` did not run (CI runs \
                   ubuntu-24.04, which has it)";
        if std::env::var("CI")
            .is_ok_and(|v| !matches!(v.trim(), "" | "0" | "false" | "FALSE" | "no"))
        {
            panic!(
                "selftest_engineproc_sampler_vs_time: {why}; on CI this leg must run — a runner \
                 without GNU time is the runner breaking, not a reason to skip: install the \
                 `time` package in this job (ubuntu-24.04 ships it; `apt-get install -y time` \
                 restores it after an image regression) or run this leg where GNU time exists"
            );
        }
        skip_scenario("selftest_engineproc_sampler_vs_time", why);
    }
    engineproc::measured(format!(
        "sampler-test harness peak RSS {} MiB (cap: well under 500)",
        engineproc::self_vmhwm_mib()
    ));
    std::fs::remove_dir_all(&dir).ok();
}

/// The finished-before-attach outcome, tested **without the race** — which is why it is a separate
/// test and not a line in the loop below. Whether `/bin/true` dies before the fork wait's one `/proc`
/// scan is the runner's choice, so demanding that outcome from 50 spawns asserts on a scheduling race
/// and fails a runner that always attaches in time. The step that produces it is
/// [`engineproc::finished_time_run_result`], so this hands it the two facts the fork wait leaves when
/// `time` exits first — the exit status, and the report `time` wrote to its stderr — and demands the
/// answer the fix is about: `Ok`, the empty measurement, and `time`'s own numbers. No spawn, no scan,
/// no sleep, so it says the same on every runner class; and it goes red the moment that step reports a
/// finished run as an error again, which is exactly what `main`'s 5 s deadline did (#360).
#[test]
fn selftest_engineproc_finished_time_run_before_attach() {
    // `ExitStatusExt` (already imported here) is what builds one from a wait status: the step under
    // test is handed a status, so the test needs no process to have one.
    use std::process::ExitStatus;

    /// GNU `time` 1.9-0.2 writing the report of `/bin/sort` on 1e6 lines — captured from a real
    /// `time -v` run, tabs and all, because the parse is part of what is under test and a fixture
    /// that flatters it proves nothing. `user`, `sys` and `maxrss` are non-zero on purpose: with an
    /// all-zero report, a step that threw the report away and returned zeros would pass too.
    const REPORT: &str = concat!(
        "\tCommand being timed: \"/bin/sort -o big-out.txt big.txt\"\n",
        "\tUser time (seconds): 0.82\n",
        "\tSystem time (seconds): 0.15\n",
        "\tPercent of CPU this job got: 290%\n",
        "\tElapsed (wall clock) time (h:mm:ss or m:ss): 0:00.33\n",
        "\tAverage shared text size (kbytes): 0\n",
        "\tAverage unshared data size (kbytes): 0\n",
        "\tAverage stack size (kbytes): 0\n",
        "\tAverage total size (kbytes): 0\n",
        "\tMaximum resident set size (kbytes): 157384\n",
        "\tAverage resident set size (kbytes): 0\n",
        "\tMajor (requiring I/O) page faults: 0\n",
        "\tMinor (reclaiming a frame) page faults: 39400\n",
        "\tVoluntary context switches: 1292\n",
        "\tInvoluntary context switches: 127\n",
        "\tSwaps: 0\n",
        "\tFile system inputs: 0\n",
        "\tFile system outputs: 64236\n",
        "\tSocket messages sent: 0\n",
        "\tSocket messages received: 0\n",
        "\tSignals delivered: 0\n",
        "\tPage size (bytes): 4096\n",
        "\tExit status: 0\n",
    );
    let sort = PathBuf::from("/bin/sort");

    // The run exactly as the fork wait leaves it: `time` exited 0 and printed its report, and its
    // child was gone before the scan could name a pid to sample.
    let (u, t) = engineproc::finished_time_run_result(
        &sort,
        ExitStatus::from_raw(0),
        Some(REPORT.to_string()),
    )
    .expect(
        "a `time` run that finished before the sampler attached is measured, not an error (#360)",
    );
    // The empty measurement: 0 samples and every counter 0. That shape is what the caller's "too few
    // samples, double the input" loop reads as "give me work", and it is the shape `Sampler::finish`
    // reduces a child that died before the first read to, so the two runs are not told apart.
    assert_eq!(u.samples, 0, "nothing was sampled: {}", u.line());
    assert_eq!(
        (
            u.wall,
            u.cpu_seconds,
            u.rss_first_kib,
            u.rss_med_kib,
            u.rss_mean_kib,
            u.rss_peak_kib,
            u.vmhwm_kib,
            u.stopped_samples,
        ),
        (Duration::ZERO, 0.0, 0, 0, 0, 0, 0, 0),
        "a run that sampled nothing must report the empty measurement, not a partial one: {}",
        u.line()
    );
    assert_eq!(
        u.line(),
        engineproc::reduce_samples(Vec::new()).line(),
        "the same line the sampler itself prints for an empty window"
    );
    // And `time`'s own numbers, read from that report: the run was taken as finished and its report
    // was read, which is the half that "never forked" threw away along with the measurement.
    assert_eq!(
        t,
        Some(engineproc::GnuTime {
            user_s: 0.82,
            sys_s: 0.15,
            max_rss_kib: 157_384,
        }),
        "`time`'s numbers must come back with the empty measurement"
    );

    // The step is not an unconditional `Ok`, either: the exit status is `time`'s own verdict on the
    // run, and a report whose fields cannot be read is not evidence of a finished run. Both fail
    // loudly here, as they do in `run_measured` — a finished run must be *attested*, not invented.
    let e = engineproc::finished_time_run_result(
        &sort,
        ExitStatus::from_raw(0x100),
        Some(REPORT.to_string()),
    )
    .expect_err("`time` exited 1: that run is not a measured one");
    assert!(format!("{e:#}").contains("exited with"), "{e:#}");
    for bad in ["", "not a report at all", "\tUser time (seconds): 0.82\n"] {
        let e = engineproc::finished_time_run_result(
            &sort,
            ExitStatus::from_raw(0),
            Some(bad.to_string()),
        )
        .expect_err("a report without its three fields is not a finished run");
        assert!(
            format!("{e:#}").contains("cannot read `time -v`'s report"),
            "{e:#}"
        );
    }
    // A run that never went under `time` at all has no report to read: `None` is the honest answer
    // there, and the measurement is still the empty one rather than an error.
    let (u, t) = engineproc::finished_time_run_result(&sort, ExitStatus::from_raw(0), None)
        .expect("no `time` on the host is not an error either");
    assert_eq!(t, None, "no `time`, no numbers");
    assert_eq!(u.samples, 0, "{}", u.line());
}

/// Both ends of the fork wait itself, taken from **the process the test hands it** instead of from
/// the runner's scheduling. [`engineproc::time_child`] is the loop that turns "a child appeared" into
/// a pid to sample and "`time` exited" into `None`, and pre-fix the second of those ended in the error
/// `` `time` never forked `` (#360) — so both ends have to be answered on demand, and a test that only
/// spawned `/bin/true` under a real `time` would be back at the mercy of the race.
///
/// * **a child to find**: `sh -c 'sleep 30 & wait'` forks `sleep` and then blocks in `wait`, so it is
///   alive for as long as the loop looks. A loop with no deadline can leave that only one way — by
///   finding the child — so `Some(pid)` is forced, and the pid is checked to be a live process that is
///   a child of the process it was given (the pid a sampler would then have sampled).
/// * **nothing left to find**: a process the test already `wait`ed and reaped, which is the state
///   `time` is in when its program finished first. The scan has no child to name and `try_wait`
///   answers the moment it is asked, so `Ok(None)` comes back immediately — no sleep, no timeout.
#[test]
fn selftest_engineproc_time_child_ends_both_ways() {
    let null = || std::process::Stdio::null();

    // (a) A child to find.
    let mut parent = std::process::Command::new("/bin/sh")
        .args(["-c", "sleep 30 & wait"])
        .stdin(null())
        .stdout(null())
        .stderr(null())
        .spawn()
        .expect("spawn a shell that waits for a child of its own");
    let ppid = parent.id();
    let found = engineproc::time_child(&mut parent)
        .expect("a parent with a live child is answered, never reported as one that never forked")
        .expect(
            "the loop ends by finding the child: it has no other way out but the parent exiting",
        );
    assert_ne!(
        found, ppid,
        "the wait hands back the child to sample, not the process it was given"
    );
    assert!(
        engineproc::pid_alive(found),
        "the pid the wait returned names a live process: {found}"
    );
    assert!(
        engineproc::child_pids(ppid).contains(&found),
        "the pid the wait returned is a child of {ppid}: {found}"
    );
    // Teardown in the order that leaves nothing behind: the grandchild first (an orphaned `sleep 30`
    // would outlive the test), then the shell, whose `wait` returns as soon as that child dies.
    engineproc::signal(found, engineproc::Signal::Kill).ok();
    let _ = parent.kill();
    let _ = parent.wait();

    // (b) Nothing left to find: the run is over and the pid is reaped. Pre-fix, this is the state that
    // came back as an error, which is what turned a finished run into a failed test.
    let mut done = std::process::Command::new("/bin/true")
        .stdin(null())
        .stdout(null())
        .stderr(null())
        .spawn()
        .expect("spawn /bin/true");
    assert!(
        done.wait().expect("reap /bin/true").success(),
        "the finished run this case is about must itself have succeeded"
    );
    assert_eq!(
        engineproc::time_child(&mut done).expect("a finished run is an answer, not an error (#360)"),
        None,
        "an exited, reaped parent leaves no child to sample: the fork wait must say `None`, not error"
    );
}

/// The same outcome with **two real processes**, kept as the integration smoke check of the wiring: 50
/// spawns of `/bin/true` under `time -v` — a program gone in about a millisecond, so the fork wait and
/// the spawn are what actually run. It is a smoke check and nothing more: what it asserts holds
/// whichever way the race between `time`'s fork and the one `/proc` scan falls — every call is `Ok`,
/// every run carries `time -v`'s report, and a run that sampled nothing reports the all-zero
/// measurement — and how the 50 split between "finished first" and "caught the child" is only printed,
/// with [`engineproc::measured`]. The split says nothing either way and asserts nothing: the two
/// outcomes the race decides are each pinned without a race by
/// [`selftest_engineproc_time_child_ends_both_ways`] and
/// [`selftest_engineproc_finished_time_run_before_attach`], and those are what a runner must keep
/// green. Before #360's fix this test failed on the first run with `` `time` never forked ``.
#[test]
fn selftest_engineproc_finished_time_run() {
    // Independent runs, each a spawn of `time` plus the fork wait's `/proc` scan: the split the loop
    // prints is the runner's, never this test's expectation.
    const RUNS: usize = 50;

    // The gate is the `time` binary and nothing else: `gnu_time` is what decides whether a run goes
    // under `time` at all (it probes `/usr/bin/time -v /bin/true`), so without it there is no
    // finished-`time` run for this test to talk about. Both files it needs are the ones it checked.
    if engineproc::gnu_time().is_none() {
        skip_scenario(
            "selftest_engineproc_finished_time_run",
            "/usr/bin/time (GNU time) is not usable here (missing, or `-v /bin/true` does not exit \
             0): nothing runs under `time` on this host, so there is no finished-`time` run to \
             report (CI runs ubuntu-24.04, which has it)",
        );
        return;
    }
    let true_bin = PathBuf::from("/bin/true");

    let mut unsampled = 0;
    for run in 0..RUNS {
        let (u, t) = engineproc::run_measured(&true_bin, &[], Duration::from_millis(2))
            .unwrap_or_else(|e| panic!("run {run} of /bin/true under the sampler: {e:#}"));
        // `time` always prints its report on this path, and a run that sampled something saw a live
        // process: both halves of that hold in either order the race falls.
        let t = t.unwrap_or_else(|| panic!("run {run}: no `time -v` report from a `time` run"));
        assert!(
            t.max_rss_kib > 0,
            "run {run}: `time -v` saw no memory: {t:?}"
        );
        if u.samples == 0 {
            unsampled += 1;
            assert_eq!(
                (
                    u.wall,
                    u.cpu_seconds,
                    u.rss_first_kib,
                    u.rss_med_kib,
                    u.rss_mean_kib,
                    u.rss_peak_kib,
                    u.vmhwm_kib,
                    u.stopped_samples,
                ),
                (
                    Duration::ZERO,
                    0.0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0
                ),
                "a run that sampled nothing must report the empty measurement, not a partial one: {}",
                u.line()
            );
        } else {
            assert!(
                u.rss_peak_kib > 0,
                "run {run} sampled {} samples with no memory in it: {}",
                u.samples,
                u.line()
            );
        }
    }
    // The split this runner happened to see, recorded and **not** asserted on: demanding that at least
    // one of the 50 finished before the scan is an assertion on which way the race fell, and a runner
    // that always attaches in time would fail it — the same class of flake #360 is about. That outcome
    // is demanded of the step that produces it, without a race, by
    // `selftest_engineproc_finished_time_run_before_attach`.
    engineproc::measured(format!(
        "finished-run /bin/true x{RUNS}: {unsampled} finished before the sampler could attach, {} \
         caught a window",
        RUNS - unsampled
    ));
}

/// The engine as a real process killed with real signals: `/startupz` answers, `/metrics` is gated by
/// `LAZYVIEW_HEALTH_TOKEN` and parses, the sampler sees the process, `SIGSTOP` freezes it (its health
/// endpoint with it — the pull-the-plug model, not a simulation), `SIGCONT` thaws it, and `kill -9`
/// leaves the signal in the exit status. The timings are printed: PR2's recovery table starts here.
#[test]
fn selftest_engineproc_process_lifecycle() {
    scenario("selftest_engineproc_live", |ctx| async move {
        let db = ctx.new_db("eplive").await?;
        let mut e = EngineProc::start(&ctx, &db, &[]).await?;
        let pid = e.pid();
        let t_boot = e.wait_startup(Duration::from_secs(60)).await?;
        engineproc::measured(format!(
            "startupz: {} pid {pid} answered after {t_boot:.2?} (spawn→health port)",
            e.label
        ));
        ctx.log(format!(
            "engine {} pid {pid}: /startupz after {t_boot:.2?}, log {}",
            e.label,
            e.log_path.display()
        ));
        // The open probes answer; `/metrics` is not open to an untokened request.
        assert_eq!(e.get("/livez", false).await?.0, 200, "/livez is open");
        assert_eq!(
            e.scrape_unauthorized().await?,
            401,
            "an untokened /metrics must be refused"
        );

        e.start_sampler(Duration::from_millis(20));
        let t_stream = e.wait_streaming(Duration::from_secs(90)).await?;
        let s = e.scrape().await?;
        assert!(
            s.samples.iter().any(|p| p.name == "lazyview_events_total"),
            "the counters block is missing from /metrics"
        );
        assert_eq!(s.gauge("streaming"), 1.0);
        assert_eq!(
            s.gauge("starting"),
            0.0,
            "starting goes to 0 when the stream opens"
        );
        engineproc::measured(format!(
            "streaming: {} reached streaming after {t_stream:.2?}",
            e.label
        ));
        ctx.log(format!(
            "engine streaming after {t_stream:.2?}; {}",
            s.state_line()
        ));

        // SIGSTOP: the process stops, so its health endpoint stops with it.
        e.freeze()?;
        let t0 = Instant::now();
        while engineproc::proc_state(pid) != Some('T') {
            assert!(
                t0.elapsed() < Duration::from_secs(10),
                "never stopped (state {:?})",
                engineproc::proc_state(pid)
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let frozen = tokio::time::timeout(Duration::from_millis(1500), e.scrape()).await;
        assert!(frozen.is_err(), "the frozen engine answered /metrics");

        // SIGCONT: the process and its endpoint come back.
        e.resume()?;
        let t0 = Instant::now();
        while !matches!(engineproc::proc_state(pid), Some('R') | Some('S')) {
            assert!(
                t0.elapsed() < Duration::from_secs(10),
                "never resumed (state {:?})",
                engineproc::proc_state(pid)
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(
            e.get("/livez", false).await?.0,
            200,
            "the resumed engine answers again"
        );

        let u = e.stop_sampler()?;
        engineproc::measured(format!("sampler: {} pid {pid}: {}", e.label, u.line()));
        ctx.log(format!("engine {} pid {pid}: {}", e.label, u.line()));
        assert!(u.samples >= 5, "the sampler saw {} samples", u.samples);
        assert!(
            u.rss_med_kib > 0 && u.rss_peak_kib >= u.rss_med_kib,
            "{}",
            u.line()
        );
        assert!(
            u.stopped_samples >= 1,
            "the SIGSTOP window was never sampled: {}",
            u.line()
        );

        // kill -9: the kernel closes the sockets, so the servers see the drop and the instance lock
        // goes with the connection; the harness sees the signal in the exit status.
        e.kill_now()?;
        let st = e.wait_exit(Duration::from_secs(10))?;
        assert_eq!(st.signal(), Some(9), "not killed by SIGKILL: {st:?}");
        EngineProc::wait_pid_gone(pid, Duration::from_secs(10))?;
        assert!(e.exit_status().is_some(), "the exit status is recorded");
        engineproc::measured(format!(
            "lifecycle-test harness peak RSS {} MiB (cap: well under 500)",
            engineproc::self_vmhwm_mib()
        ));
        Ok(())
    });
}

/// The real binary applying real binlog events: a filter/projection view over a neutral `items`
/// table converges while the process runs, its counters move, an incremental view does not fall back
/// to a rebuild (`full_rebuilds` delta 0 over the incremental phase), and `SIGTERM` stops it. This is
/// what PR2 measures the recovery *of*, so the times are printed here first.
#[test]
fn selftest_engineproc_applies_changes() {
    scenario("selftest_engineproc_applies", |ctx| async move {
        let db = ctx.new_db("epapply").await?;
        let mut c = db.conn().await?;
        exec(
            &mut c,
            "CREATE TABLE items (id BIGINT PRIMARY KEY, qty INT NOT NULL, kind VARCHAR(16) NOT NULL)",
        )
        .await?;
        ensure_lazyview_table(&mut c).await?;
        add_definition(
            &mut c,
            "CREATE VIEW items_big AS SELECT id, qty FROM items WHERE qty > 100",
            None,
        )
        .await?;
        c.disconnect().await.ok();

        let mut e =
            EngineProc::start(&ctx, &db, &[("LAZYVIEW_POSITION_PERSIST_MS", "500")]).await?;
        let t_boot = e.wait_startup(Duration::from_secs(60)).await?;
        let t_stream = e.wait_streaming(Duration::from_secs(90)).await?;
        // /readyz is red until every view has a live version, so green here means the first build is
        // done and what comes next is the incremental path the rule is about.
        let t_ready = e.wait_ready(Duration::from_secs(120)).await?;
        engineproc::measured(format!(
            "first build: {} startupz {t_boot:.2?}, streaming {t_stream:.2?}, readyz {t_ready:.2?} (spawn→)",
            e.label
        ));
        ctx.log(format!(
            "engine {} built its first view: startupz {t_boot:.2?}, streaming {t_stream:.2?}, \
             readyz {t_ready:.2?}",
            e.label
        ));
        let before = e.scrape().await?;

        // The workload, through the source: half the rows are above the filter.
        let (mut want_n, mut want_sum) = (0i64, 0i64);
        let mut ins = String::from("INSERT INTO items (id, qty, kind) VALUES ");
        for id in 1..=500i64 {
            let qty = if id % 2 == 0 { 150 } else { 50 };
            if qty > 100 {
                want_n += 1;
                want_sum += id;
            }
            write!(ins, "({id}, {qty}, 'k{}'),", id % 5).unwrap();
        }
        ins.truncate(ins.len() - 1);
        let mut c = db.conn().await?;
        exec(&mut c, &ins).await?;
        c.disconnect().await.ok();

        // The view converges on what the test wrote, compared as aggregates in SQL: the harness never
        // holds a whole view in memory.
        let t0 = Instant::now();
        wait_until(
            "items_big to hold the rows written after the first build",
            Duration::from_secs(120),
            || {
                // Copies, so the FnMut can be called again after the first future is consumed.
                let (db, want_n, want_sum) = (&db, want_n, want_sum);
                async move {
                    let mut c = db.conn().await?;
                    let n = count(&mut c, "items_big").await?;
                    let s =
                        scalar_i64(&mut c, "SELECT COALESCE(SUM(id), 0) FROM items_big").await?;
                    c.disconnect().await.ok();
                    Ok(n == want_n && s == want_sum)
                }
            },
        )
        .await?;
        let t_caught = t0.elapsed();

        let after = e.scrape().await?;
        let events = after.delta(&before, "events");
        let applied = after.delta(&before, "mv_rows_inserted")
            + after.delta(&before, "mv_rows_upserted")
            + after.delta(&before, "mv_rows_deleted");
        engineproc::measured(format!(
            "apply: {} applied {applied} MV rows from {events} binlog events, caught up in {t_caught:.2?}, \
             full_rebuilds delta 0",
            e.label
        ));
        ctx.log(format!(
            "engine applied {applied} MV rows from {events} binlog events, caught up in {t_caught:.2?}; \
             {}",
            after.state_line()
        ));
        assert!(events > 0, "the binlog loop read no events");
        assert!(
            applied >= want_n as u64,
            "the engine wrote {applied} MV rows, expected at least {want_n}"
        );
        assert_eq!(
            after.delta(&before, "full_rebuilds"),
            0,
            "an incremental view fell back to a full rebuild"
        );

        // And it stops when asked: the graceful shutdown, whose time is recorded (no budget yet —
        // PR5 sets budgets from the measured distribution).
        let t_stop = Instant::now();
        let st = e.stop()?;
        engineproc::measured(format!(
            "stop: {} left on SIGTERM in {:.2?}: {st:?}",
            e.label,
            t_stop.elapsed()
        ));
        engineproc::measured(format!(
            "apply-test harness peak RSS {} MiB (cap: well under 500)",
            engineproc::self_vmhwm_mib()
        ));
        ctx.log(format!(
            "engine stopped in {:.2?}: {st:?}",
            e.spawned_at.elapsed()
        ));
        EngineProc::wait_pid_gone(e.pid(), Duration::from_secs(10))?;
        Ok(())
    });
}

/// The product default for a full-mode view, exercised by the real binary rather than the
/// in-process harness (which deliberately supplies cadence 0). The view and its source rows exist
/// before the process starts, so its first build must converge even though the cadence is ten
/// minutes; no `LAZYVIEW_FULL_REFRESH_MS` override is supplied to the child.
#[test]
fn full_refresh_default_process_converges() {
    scenario("full_refresh_default_process_converges", |ctx| async move {
        let db = ctx.new_db("frd").await?;
        let spec = ViewSpec::new(
            "frd_union",
            Kind::Full,
            "SELECT 'a' AS src, id FROM items UNION SELECT 'b', id FROM items",
        );
        let mut c = db.conn().await?;
        exec_all(
            &mut c,
            &[
                "CREATE TABLE items (id INT PRIMARY KEY)",
                "INSERT INTO items VALUES (1), (2), (3)",
            ],
        )
        .await?;
        ensure_lazyview_table(&mut c).await?;
        add_views(&mut c, std::slice::from_ref(&spec)).await?;
        common::oracle::install_oracle(&mut c, &spec).await?;
        c.disconnect().await.ok();

        // EngineProc clears the child's environment and this override list is empty on purpose:
        // the product's 600000 ms default, not the harness's cadence 0, is under test.
        let mut e = EngineProc::start(&ctx, &db, &[]).await?;
        e.wait_ready(Duration::from_secs(120)).await?;

        let mut c = db.conn().await?;
        let mode = scalar(
            &mut c,
            "SELECT mode FROM _lazyview_state WHERE name = 'frd_union'",
        )
        .await?;
        ensure!(
            mode.as_deref() == Some("full"),
            "the live case did not plan a full-mode view: {mode:?}"
        );
        c.disconnect().await.ok();
        common::oracle::check_views(&db, std::slice::from_ref(&spec)).await?;
        e.stop()?;
        Ok(())
    });
}

// ── Issue #431: the harness never hands out a port it has released ──────────────────────────────
// `health_database_outage` failed on main at seed 492910921413 (CI job 141397841478, percona97):
// the `/readyz` poll was answered by *another flavour's* MySQL server. The polled engine had been
// told to serve a port the harness allocated by binding `:0`, reading the port and **dropping the
// listener** (`free_local_addr`, `engineproc::free_port`), and the engine bound that number later —
// after `run_setup_step`'s round trips and the thread spawn. Six flavours run in one process and
// each holds its own `bind(":0")` database forwarder, so one flavour took another's released port;
// `src/health/server.rs` then retried the dead bind every 5 s while the test polled a port that
// answered with a `26.10.0` greeting packet. The fix is the rule these two tests hold: **whoever
// must bind a port allocates it** — engines get `LAZYVIEW_HEALTH_ADDR=127.0.0.1:0` and read the
// port back from the line the endpoint logs when it binds (`Engine::wait_health_addr`).

/// The rule of issue #431, checked in the source: no test and no harness file hands an engine a
/// health port it computed itself. Every `LAZYVIEW_HEALTH_ADDR` the suites set names
/// `HEALTH_ADDR_ANY` (port `0`, so the kernel picks it in the instant the engine binds) or turns the
/// endpoint off, and the two allocators that released a port before handing it over are gone.
///
/// Red on main, where `free_local_addr()` and `engineproc::free_port()` were the harness's way of
/// choosing a health port. Green after the fix, and green for as long as it stays fixed: a future
/// `let addr = some_port(); ("LAZYVIEW_HEALTH_ADDR", addr)` is a red test, not a flake three months
/// later.
#[test]
fn selftest_health_ports_are_the_engines_to_allocate() -> anyhow::Result<()> {
    let dir = common::repo_dir().join("tests");
    let mut files: Vec<PathBuf> = Vec::new();
    for sub in ["", "common", "regressions"] {
        let d = if sub.is_empty() {
            dir.clone()
        } else {
            dir.join(sub)
        };
        let Ok(rd) = std::fs::read_dir(&d) else {
            continue;
        };
        files.extend(
            rd.filter_map(|e| e.ok().map(|e| e.path()))
                .filter(|p| p.extension().is_some_and(|e| e == "rs")),
        );
    }
    files.sort();
    ensure!(files.len() > 10, "the scan found {:#?}", files);
    let mut problems: Vec<String> = Vec::new();
    for f in &files {
        let text = std::fs::read_to_string(f).unwrap_or_default();
        let rel = f.file_name().unwrap().to_string_lossy().into_owned();
        // (1) the give-away allocators, by name: they are the bug, not just one way to write it.
        // Built from parts, so that this file — the one that bans them — does not contain them and
        // report its own list of banned words.
        let banned = [
            ["free", "local", "addr"].join("_"),
            ["free", "port"].join("_"),
        ];
        for banned in &banned {
            for (i, line) in text.lines().enumerate() {
                let t = line.trim_start();
                if t.starts_with("//") {
                    continue;
                }
                if t.contains(banned.as_str()) {
                    problems.push(format!(
                        "{rel}:{}: {banned} released a port the engine had to bind \
                                          later (issue #431)",
                        i + 1
                    ));
                }
            }
        }
        // (2) every health address the suites set: port `0`, or the endpoint off. The window is the
        // three lines around it, because the override lists wrap.
        let lines: Vec<&str> = text.lines().collect();
        for (i, line) in lines.iter().enumerate() {
            let t = line.trim_start();
            if t.starts_with("//") || !line.contains("\"LAZYVIEW_HEALTH_ADDR\"") {
                continue;
            }
            let lo = i.saturating_sub(3);
            let hi = (i + 3).min(lines.len().saturating_sub(1));
            let around = lines[lo..=hi].join("\n");
            if !around.contains("HEALTH_ADDR_ANY") && !around.contains("\"off\"") {
                problems.push(format!(
                    "{rel}:{}: a health address the harness picked itself (issue #431): {}",
                    i + 1,
                    t
                ));
            }
        }
    }
    ensure!(
        problems.is_empty(),
        "the harness allocates health ports it does not hold (issue #431):\n{}",
        problems.join("\n")
    );
    Ok(())
}

/// The invariant #431 broke, checked where it broke: several engines in **one process**, each with
/// the harness's health endpoint, while other components allocate loopback ports and keep them — the
/// shape of `tests/health.rs`'s per-flavour database forwarder, which is what took the port in CI.
///
/// Each engine must answer on the address it reported: the answer is the engine's own endpoint (the
/// `/livez` body), on a port no component of the harness ever held, and no two engines share one.
/// Under the released-port allocator this raced — the ports were free for exactly the window between
/// the harness choosing one and the engine binding it, and anything binding `:0` in that window won.
#[test]
fn selftest_engines_answer_on_the_ports_they_report() {
    scenario("selftest_health_ports", |ctx| async move {
        let db = ctx.new_db("selftest_health_ports").await?;
        let mut c = db.conn().await?;
        exec(&mut c, "CREATE TABLE t (id INT PRIMARY KEY, g INT, v INT)").await?;
        exec(
            &mut c,
            "INSERT INTO t VALUES (1, 1, 10), (2, 1, 20), (3, 2, 30)",
        )
        .await?;
        ensure_lazyview_table(&mut c).await?;
        add_definition(
            &mut c,
            "CREATE VIEW v_sum AS SELECT g, SUM(v) AS s FROM t GROUP BY g",
            None,
        )
        .await?;
        drop(c);

        // The neighbours that keep their ports: 24 forwarders, bound and held, while the engines are
        // started — the CI process had six of these, one per flavour, each one a chance to win a
        // port the harness had just let go.
        let mut held = Vec::new();
        for _ in 0..24 {
            held.push(tokio::net::TcpListener::bind("127.0.0.1:0").await?);
        }
        // And one that allocates while the engines bind: `Ctx::start_engine` runs the setup step's
        // round trips and spawns the engine thread before the endpoint binds, which is the window.
        let mut engines = Vec::new();
        let mut addrs: Vec<String> = Vec::new();
        for i in 0..3 {
            let racer = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
            let (eng, a) = start_engine_with_health(&ctx, &db, &[]).await?;
            // The engine was asked to serve an ephemeral port — the assertion that makes this test
            // fail on its own, not only in CI: a harness that hands out a number it chose would have
            // a `LAZYVIEW_HEALTH_ADDR` with a real port in the config.
            ensure!(
                eng.cfg.health_addr.is_some_and(|x| x.port() == 0),
                "engine #{i} was started with a health port the harness picked: {:?}",
                eng.cfg.health_addr
            );
            // The address is the engine's: its own endpoint answers there, not a forwarded MySQL.
            let (code, body) = http_get(&a, "/livez").await?;
            ensure!(
                code == 200,
                "engine #{i} did not answer /livez on the address it reported ({a}): {code} {body:?}"
            );
            ensure!(
                !a.ends_with(":0") && !addrs.contains(&a),
                "engine #{i} reported {a}: not a bound port, or the address of an engine started \
                 before it"
            );
            ctx.log(format!(
                "health port: engine {} serves {a} with {} forwarder ports held",
                eng.label,
                held.len()
            ));
            drop(racer);
            addrs.push(a);
            engines.push(eng);
        }
        for e in engines {
            e.stop().await?;
        }
        Ok(())
    });
}
