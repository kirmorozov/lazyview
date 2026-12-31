//! A chained view's recompute and the write of the upstream view it reads: clean cutoffs (#1136).
//!
//! One flush refreshes the live views of its round together (`refresh_all_live`: chunk reads and
//! writes on the shared pools), and a unit write is several autocommit statements (#389, no target
//! transactions #331). For a keyless U the statements are "insert the new copies, then delete the
//! old ones" (#399), so a downstream view D that read U between them would count a row of U twice:
//! once in its old form and once in its new one (P-6 finding 1: 21.50 = 6.00 + 8.00 + 7.50). The
//! engine therefore runs the round in waves: D, whose upstream U is in the same round, reads only
//! after U's write of the round is complete.
//!
//! Only views on the viewplan executor overlap this way. A view on the dedup core is refreshed by
//! the core's jobs, one job at a time after the live round (`flush_dedup`), so two core views of
//! one flush never overlap. Both views here therefore read `statuses` through a hop (a join on a
//! column that is not the view's unit), which the core refuses (`Dedup::core_refusal`): U and D
//! stay on the viewplan executor and are refreshed in the same live round.
//!
//! The test places the overlap, it does not race it. Two trigger gates on U's table hold its
//! writes: gate 1 the first window's insert (so that the second window's source changes are
//! committed and read together, in one later flush), gate 2 the second window's last statement. A
//! table lock on `customers`, which D reads and U does not, holds any read of D in the process
//! list. While U is held at gate 2, the wait ends on the first of two positive events: D's read
//! waiting for that lock (D read U mid-write: the test fails at once) or the engine's line that D's
//! read waits for this round's writes of the views it reads. Then gate 2 and the lock are released.
//! An audit trigger on D's table records every total D writes. Every recorded total must be one the
//! source had in a committed state.

use super::*;

/// The payments of order 10 (customer 1): payment 100 is the row the second window rewrites.
/// `statuses` is the hop table both views join on a column that is not their unit.
const PAYMENTS: &[&str] = &[
    "CREATE TABLE payments (id INT PRIMARY KEY, order_id INT NOT NULL, \
     amount DECIMAL(10,2) NOT NULL)",
    "INSERT INTO payments VALUES (100, 10, 5.00), (101, 10, 7.50), (102, 12, 9.00)",
    "CREATE TABLE statuses (code VARCHAR(10) PRIMARY KEY, label VARCHAR(30) NOT NULL)",
    "INSERT INTO statuses VALUES ('new', 'open'), ('paid', 'closed')",
];

/// D: a grouped SUM over U, joined to `customers` (the workload's `v_tier_revenue` shape), and to
/// `statuses` through U's `status`: a hop, so D stays on the viewplan executor.
const DOWN: &str = "SELECT c.id, MAX(c.note) AS note, SUM(u.amount) AS total \
                    FROM r_chain_up u JOIN customers c ON c.id = u.customer_id \
                    JOIN statuses s ON s.code = u.status GROUP BY c.id";

/// Customer 1's totals in the source's committed states: before (5.00 + 7.50), after window 1
/// (6.00 + 7.50) and after window 2 (8.00 + 7.50).
const CLEAN: [&str; 3] = ["12.50", "13.50", "15.50"];

/// Window 1: payment 100 changes, and only U reads it.
const WINDOW1: &str = "UPDATE payments SET amount = 6.00 WHERE id = 100";

/// One shape of U and of the second window.
struct Shape {
    /// Scenario tag; also names the gate and audit tables.
    tag: &'static str,
    /// U's SELECT. Its columns `pay_id` and `amount` are what the gates match.
    up: &'static str,
    /// The trigger time and event of U's window-2 statement that gate 2 holds: the statement
    /// after which the write is complete.
    held: &'static str,
    /// The statement U's write sends for it: what the process list names when it shows the outer
    /// statement rather than the trigger's.
    held_verb: &'static str,
    /// The window-2 source transaction. It also changes customer 1's `note`, which D reads
    /// directly, so U and D are dirty in the same flush.
    window2: &'static [&'static str],
}

/// U without row identity: a unit (`o.id`) with the rows of an alias it does not identify, so a
/// changed unit is written as a multiset (#399): new copies inserted, then old copies deleted.
/// `statuses` joins on `o.status`, not the unit: a hop.
const KEYLESS: Shape = Shape {
    tag: "reg_chain_keyless",
    up: "SELECT o.id AS order_id, o.customer_id, o.status, p.id AS pay_id, p.amount FROM orders o \
         JOIN statuses s ON s.code = o.status LEFT JOIN payments p ON p.order_id = o.id",
    held: "BEFORE DELETE",
    held_verb: "DELETE",
    window2: &[
        "UPDATE payments SET amount = 8.00 WHERE id = 100",
        "UPDATE customers SET note = 'w2' WHERE id = 1",
    ],
};

/// U with a row key (`p.id`): the changed row is upserted in place, one statement. `orders`
/// reaches the unit through `p.order_id`: a hop.
const KEYED: Shape = Shape {
    tag: "reg_chain_keyed",
    up: "SELECT p.id AS pay_id, p.order_id, o.customer_id, o.status, p.amount FROM payments p \
         JOIN orders o ON o.id = p.order_id",
    held: "BEFORE UPDATE",
    held_verb: "INSERT",
    window2: KEYLESS.window2,
};

/// The keyed U again, but window 2 replaces payment 100 by payment 104: the new key is upserted
/// and the vanished key deleted after it (#399's order for keyed chunks too).
const REKEYED: Shape = Shape {
    tag: "reg_chain_rekeyed",
    up: KEYED.up,
    held: "BEFORE DELETE",
    held_verb: "DELETE",
    window2: &[
        "DELETE FROM payments WHERE id = 100",
        "INSERT INTO payments VALUES (104, 10, 8.00)",
        "UPDATE customers SET note = 'w2' WHERE id = 1",
    ],
};

/// The engine's DEBUG line that a view of the live round reads only after this round's writes of
/// the views it reads (`refresh_all_live`'s waves). The harness's default log filter
/// (`lazyview=debug`) keeps it.
const WAVE_LINE: &str =
    "chained view: its read waits for this round's writes of the views it reads";

/// Whether the engine log at `log` holds [`WAVE_LINE`] for D at or after byte `*from`, which moves
/// past every complete line read, so each poll reads only what was written since the last one.
fn wave_logged(log: &std::path::Path, from: &mut u64) -> bool {
    while let Some(line) = engineproc::first_line_with(log, WAVE_LINE, from) {
        if line.contains("view=r_chain_down") {
            return true;
        }
    }
    false
}

/// Sessions of `db`'s server that match `filter` (see [`session_ids`]).
async fn sessions(db: &Db, filter: &str) -> Result<usize> {
    let mut p = db.conn().await?;
    let n = session_ids(&mut p, filter).await?.len();
    p.disconnect().await.ok();
    Ok(n)
}

/// The sessions working in `db`, one line each: id, command, seconds, state and the head of the
/// statement.
async fn session_dump(db: &Db) -> String {
    let q = format!(
        "SELECT ID, COMMAND, TIME, STATE, LEFT(INFO, 240) FROM information_schema.PROCESSLIST \
         WHERE (DB = '{0}' OR INFO LIKE '%{0}%') AND ID <> CONNECTION_ID() ORDER BY ID",
        db.name
    );
    let read = async {
        let mut p = db.conn().await?;
        let r = common::rows(&mut p, &q).await;
        p.disconnect().await.ok();
        r
    };
    match read.await {
        Ok(rows) => rows
            .iter()
            .map(|r| {
                r.iter()
                    .map(|v| v.clone().unwrap_or_else(|| "NULL".into()))
                    .collect::<Vec<_>>()
                    .join(" | ")
            })
            .collect::<Vec<_>>()
            .join("\n  "),
        Err(e) => format!("(process list unreadable: {e:#})"),
    }
}

/// Passes a premise wait's result on; when it failed, the sessions working in `db` are logged
/// first, so a premise that never came true says what the engine was doing instead.
async fn with_sessions(ctx: &Ctx, db: &Db, r: Result<()>) -> Result<()> {
    if r.is_err() {
        ctx.log(format!(
            "sessions when the wait ended:\n  {}",
            session_dump(db).await
        ));
    }
    r
}

async fn chain_window(ctx: std::sync::Arc<Ctx>, s: &Shape) -> Result<()> {
    if std::env::var("LAZYVIEW_SUPERVISOR").as_deref() == Ok("off") {
        ctx.skip(
            "LAZYVIEW_SUPERVISOR=off refreshes one view at a time, so an upstream write and a \
             downstream read of one flush never overlap",
        );
        return Ok(());
    }
    let specs = vec![
        ViewSpec::new("r_chain_up", Kind::Incremental, s.up),
        ViewSpec::new("r_chain_down", Kind::Chained, DOWN),
    ];
    let db = ctx.new_db(s.tag).await?;
    let mut c = db.conn().await?;
    exec_all(&mut c, DDL).await?;
    exec_all(&mut c, PAYMENTS).await?;
    // The held writes and the held read wait for the test, never for a timeout of their own.
    let ov = [
        ("LAZYVIEW_TARGET_TIMEOUT_MS", "300000"),
        ("LAZYVIEW_TARGET_LOCK_WAIT_MS", "300000"),
        ("LAZYVIEW_TEST_LOCK_WAIT_S", "300"),
    ];
    let (mut eng, _) = start_with_views(&ctx, &db, &specs, &ov).await?;
    verify(&ctx, &mut eng, &db, &specs, "initial").await?;
    let up_ddl = common::rows(&mut c, "SHOW CREATE TABLE r_chain_up").await?;
    ctx.log(format!(
        "U's table: {}",
        up_ddl
            .first()
            .and_then(|r| r.get(1).cloned().flatten())
            .unwrap_or_default()
            .replace('\n', " ")
    ));

    let (g1, g2, seen) = (
        format!("lv_gate1_{}", s.tag),
        format!("lv_gate2_{}", s.tag),
        format!("lv_seen_{}", s.tag),
    );
    exec_all(
        &mut c,
        &[
            format!("CREATE TABLE {g1} (id INT PRIMARY KEY, v TINYINT NOT NULL)"),
            format!("INSERT INTO {g1} VALUES (1, 1)"),
            format!("CREATE TABLE {g2} (id INT PRIMARY KEY, v TINYINT NOT NULL)"),
            format!("INSERT INTO {g2} VALUES (1, 1)"),
            format!(
                "CREATE TABLE {seen} (seq INT AUTO_INCREMENT PRIMARY KEY, id INT NOT NULL, \
                 total DECIMAL(32,2) NULL)"
            ),
            // Gate 1: window 1's write of payment 100 (6.00), at its first statement.
            format!(
                "CREATE TRIGGER {g1} BEFORE INSERT ON r_chain_up FOR EACH ROW BEGIN \
                 DECLARE gv TINYINT; \
                 IF NEW.pay_id = 100 AND NEW.amount = 6.00 THEN \
                 SELECT v INTO gv FROM {g1} WHERE id = 1 FOR UPDATE; \
                 END IF; \
                 END"
            ),
            // Gate 2: window 2's statement that retires payment 100's 6.00 row, the write's last.
            format!(
                "CREATE TRIGGER {g2} {} ON r_chain_up FOR EACH ROW BEGIN \
                 DECLARE gv TINYINT; \
                 IF OLD.pay_id = 100 AND OLD.amount = 6.00 THEN \
                 SELECT v INTO gv FROM {g2} WHERE id = 1 FOR UPDATE; \
                 END IF; \
                 END",
                s.held
            ),
            format!(
                "CREATE TRIGGER {seen}_i AFTER INSERT ON r_chain_down FOR EACH ROW \
                 INSERT INTO {seen} (id, total) VALUES (NEW.id, NEW.total)"
            ),
            format!(
                "CREATE TRIGGER {seen}_u AFTER UPDATE ON r_chain_down FOR EACH ROW \
                 INSERT INTO {seen} (id, total) VALUES (NEW.id, NEW.total)"
            ),
        ],
    )
    .await?;
    // A statement of U's write waiting at a gate: the process list names the trigger's statement
    // or the outer one (servers differ), so both are matched; the outer one by its schema.
    // An upsert's update is written as an INSERT, a keyless or vanished row's delete as a DELETE.
    let at_gate = |gate: &str, verb: &str| {
        format!(
            "(INFO LIKE '%FROM {gate} %' OR INFO LIKE '{verb}%{}%r_chain_up%')",
            db.name
        )
    };
    // D's read of `customers` waiting for the test's table lock.
    let down_read = format!(
        "STATE LIKE 'Waiting for table metadata lock' AND INFO LIKE '%r_chain_up%' \
         AND INFO LIKE '%customers%' AND (DB = '{0}' OR INFO LIKE '%{0}%')",
        db.name
    );

    // 1. Window 1 is held at its first statement: the flush that writes it does not end.
    let mut h1 = db.conn().await?;
    exec_all(
        &mut h1,
        &[
            "START TRANSACTION".to_string(),
            format!("SELECT v FROM {g1} WHERE id = 1 FOR UPDATE"),
        ],
    )
    .await?;
    exec(&mut c, WINDOW1).await?;
    let f1 = at_gate(&g1, "INSERT");
    let r = wait_until("U's window-1 write held at gate 1", t_ready(), || {
        let (db, f) = (&db, f1.as_str());
        async move { Ok(sessions(db, f).await? > 0) }
    })
    .await;
    with_sessions(&ctx, &db, r).await?;

    // 2. Window 2 is committed meanwhile, then D's read is held by the lock on `customers` and
    // U's last statement by gate 2. Releasing gate 1 ends the held flush; the next one reads
    // window 2 and refreshes U and D together.
    exec(&mut c, "START TRANSACTION").await?;
    exec_all(&mut c, s.window2).await?;
    exec(&mut c, "COMMIT").await?;
    let mut lock = db.conn().await?;
    exec(&mut lock, "LOCK TABLES customers WRITE").await?;
    let mut h2 = db.conn().await?;
    exec_all(
        &mut h2,
        &[
            "START TRANSACTION".to_string(),
            format!("SELECT v FROM {g2} WHERE id = 1 FOR UPDATE"),
        ],
    )
    .await?;
    // The engine log from here on: the flush that refreshes U and D together starts after this.
    let log = eng.log_path.clone();
    let mut from = std::fs::metadata(&log).map_or(0, |m| m.len());
    exec(&mut h1, "COMMIT").await?;

    // 3. The cutoff: U's window-2 write stands before its last statement, and D, refreshed in the
    // same flush, must not read U now. The wait ends on the first of two positive events, both
    // while U is held at gate 2: (A) D's read waits for the lock on `customers`, so D read U
    // mid-write: the test fails at once, the sessions as its evidence; (B) the engine logged that
    // D's read waits for this round's writes of the views it reads (its wave comes after U's).
    let f2 = at_gate(&g2, s.held_verb);
    let mut waits = false;
    let r = wait_until(
        "U's window-2 write held at gate 2 while the engine holds D's read back (the engine log \
         filter must keep lazyview=debug)",
        t_ready(),
        || {
            waits = waits || wave_logged(&log, &mut from);
            let (db, f2, fd) = (&db, f2.as_str(), down_read.as_str());
            async move {
                if sessions(db, f2).await? == 0 {
                    return Ok(false);
                }
                ensure!(
                    sessions(db, fd).await? == 0,
                    "D's read waits for its table lock while U's window-2 write is held at gate 2: \
                     D read U between the statements of U's write"
                );
                Ok(waits)
            }
        },
    )
    .await;
    with_sessions(&ctx, &db, r).await?;
    // 4. U's write completes, then D reads U and writes what it read.
    exec(&mut h2, "COMMIT").await?;
    exec(&mut lock, "UNLOCK TABLES").await?;
    let seen_q = format!("SELECT COUNT(*) FROM {seen} WHERE id = 1");
    let r = wait_until(
        "D's write of what it read after U's write",
        t_ready(),
        || {
            let (db, q) = (&db, seen_q.as_str());
            async move {
                let mut p = db.conn().await?;
                let n: u64 = scalar(&mut p, q)
                    .await?
                    .and_then(|v| v.parse().ok())
                    .unwrap_or(0);
                p.disconnect().await.ok();
                Ok(n > 0)
            }
        },
    )
    .await;
    with_sessions(&ctx, &db, r).await?;
    verify(&ctx, &mut eng, &db, &specs, "after both windows").await?;

    let history: Vec<String> = common::rows(
        &mut c,
        &format!("SELECT CAST(total AS CHAR) FROM {seen} WHERE id = 1 ORDER BY seq"),
    )
    .await?
    .into_iter()
    .map(|r| r[0].clone().unwrap_or_else(|| "NULL".into()))
    .collect();
    ctx.log(format!(
        "D's totals for customer 1, in write order: {history:?}"
    ));
    let unclean: Vec<&String> = history
        .iter()
        .filter(|t| !CLEAN.contains(&t.as_str()))
        .collect();
    ensure!(
        unclean.is_empty(),
        "D wrote customer 1's total as {unclean:?}, a state the source never had (its committed \
         states give {CLEAN:?}; D's writes in order: {history:?}): D read U while U's write was \
         between its statements"
    );
    for conn in [h1, h2, lock] {
        conn.disconnect().await.ok();
    }
    eng.stop().await
}

/// P-6 finding 1 (an external report on lazyview 0.2.0): D = grouped SUM over a keyless U summed
/// one row of U twice for one flush. Here window 2 rewrites payment 100 from 6.00 to 8.00; U's
/// unit is written as "insert 8.00, then delete 6.00", and D, refreshed in the same flush, must
/// never total 6.00 + 8.00 + 7.50.
#[test]
fn reg_chain_reads_no_keyless_unit_mid_write() {
    scenario(KEYLESS.tag, |ctx| async move {
        chain_window(ctx, &KEYLESS).await
    });
}

/// The same protocol over a keyed U: its row is upserted in place, one statement, so even a read
/// beside the write would see it before or after the change; under clean cutoffs D still reads only
/// after it.
#[test]
fn reg_chain_reads_a_keyed_upsert_whole() {
    scenario(
        KEYED.tag,
        |ctx| async move { chain_window(ctx, &KEYED).await },
    );
}

/// A keyed U whose window replaces one key by another: the new key is upserted before the
/// vanished one is deleted (#399), so D must never total both.
#[test]
fn reg_chain_reads_no_replaced_key_mid_write() {
    scenario(REKEYED.tag, |ctx| async move {
        chain_window(ctx, &REKEYED).await
    });
}
