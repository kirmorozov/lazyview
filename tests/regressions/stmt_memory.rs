use super::*;

/// The engine's server-side prepared statements stay bounded under a burst (m2-cdc #343): a bulk
/// load of parent rows, each touching many rows of wide attribute tables that several views join
/// under several aliases, made the source session keep up to its driver cache's 32 statements, each
/// a lookup whose changed-rows tables held up to a whole chunk of rows — about 2.2 GB on one
/// session of a 3 GiB server. Measured by the server itself (`performance_schema`, per session):
/// the memory its prepared statements hold once the burst is applied, their high-water mark during
/// the burst, and how many are open. The burst runs at two sizes, each with an engine of its own,
/// and both must stay under the same bounds: what a session keeps may not grow with the burst.
#[test]
fn reg_prepared_statement_memory_is_bounded_under_a_burst() {
    scenario("reg_stmt_mem", |ctx| async move {
        let mut probe = connect(&ctx.servers[0].base_dsn).await?;
        if let Some(why) = statement_memory_unmeasured(&mut probe).await {
            ctx.skip(&why);
            return Ok(());
        }
        let small = burst_and_measure(&ctx, "reg_stmt_mem_s", SMALL_BURST).await?;
        let large = burst_and_measure(&ctx, "reg_stmt_mem_l", SMALL_BURST * 4).await?;
        for (items, m) in [(SMALL_BURST, &small), (SMALL_BURST * 4, &large)] {
            ensure!(
                m.retained <= RETAINED_MAX,
                "burst of {items} items: a session still holds {} bytes of prepared statements \
                 once the burst is applied (bound {RETAINED_MAX}): {m:?}",
                m.retained
            );
            ensure!(
                m.high <= HIGH_MAX,
                "burst of {items} items: a session's prepared statements reached {} bytes during \
                 the burst (bound {HIGH_MAX}): {m:?}",
                m.high
            );
            ensure!(
                m.open <= OPEN_MAX,
                "burst of {items} items: a session holds {} open prepared statements (bound \
                 {OPEN_MAX}): {m:?}",
                m.open
            );
        }
        Ok(())
    });
}

/// Parent rows of the smaller burst; the larger one has four times as many.
const SMALL_BURST: usize = 250;

/// Parent rows per transaction of a burst, as a bulk import commits them.
const BURST_TXN: usize = 250;

/// The most bytes of prepared statements one engine session may still hold once a burst is
/// applied: the driver cache's 32 statements, each of a view's own size plus at most
/// `PREPARED_PARAMS_KEPT` (64) parameters (src/mv.rs), a few hundred KB apiece for these views.
const RETAINED_MAX: u64 = 16 << 20;

/// The most bytes of prepared statements one engine session may hold at any moment of a burst:
/// [`RETAINED_MAX`] and the one large statement in flight, a lookup of at most a chunk of rows per
/// changed alias (`LAZYVIEW_QUERY_CHUNK`), which these views keep under about 40 MB.
const HIGH_MAX: u64 = 64 << 20;

/// The most prepared statements one engine session may hold open: the driver's statement cache
/// (`mysql_async`'s default of 32) and the statement in flight.
const OPEN_MAX: u64 = 33;

/// Why this server cannot measure the memory of each session's prepared statements, or `None`
/// when it can: `performance_schema` with the statement memory and statement-prepare instruments
/// enabled. docker-compose.test.yml turns them on for every MySQL, Percona and MariaDB server of
/// the matrix, so in CI this never skips: a skip there fails the job's skip guard.
async fn statement_memory_unmeasured(c: &mut mysql_async::Conn) -> Option<String> {
    let enabled = scalar_i64(
        c,
        "SELECT COUNT(*) FROM performance_schema.setup_instruments WHERE ENABLED = 'YES' AND \
         NAME IN ('memory/sql/Prepared_statement::main_mem_root', 'statement/com/Prepare')",
    )
    .await;
    match enabled {
        Ok(2) => None,
        Ok(_) => Some(
            "the server measures no per-session prepared-statement memory (performance_schema \
             is off or its statement memory instruments are disabled)"
                .into(),
        ),
        Err(e) => Some(format!(
            "the server has no performance_schema to measure prepared-statement memory with: {e:#}"
        )),
    }
}

/// What the busiest engine sessions held, each figure the largest over the sessions.
#[derive(Debug, Default)]
struct StatementMemory {
    /// Bytes of prepared statements held once the burst is applied.
    retained: u64,
    /// Bytes of prepared statements held at the high-water mark of the session.
    high: u64,
    /// Prepared statements open once the burst is applied.
    open: u64,
    /// Sessions measured.
    sessions: usize,
}

/// A fresh schema and engine, a burst of `items` parent rows, the views checked against their
/// oracles, and what the engine's sessions held.
async fn burst_and_measure(ctx: &Ctx, tag: &str, items: usize) -> Result<StatementMemory> {
    let specs = burst_views();
    let (db, mut eng) = setup_views(ctx, tag, BURST_DDL, &specs, &[]).await?;
    let mut c = db.conn().await?;
    let mut sc = db.conn().await?;
    for lo in (1..=items).step_by(BURST_TXN) {
        let hi = (lo + BURST_TXN - 1).min(items);
        txn(&mut c, &burst_rows(lo, hi), false).await?;
    }
    eng.wait_caught_up(&mut sc, t_catchup()).await?;
    // Measured before the oracles run: their sessions are the test's own.
    let mut probe = db.conn().await?;
    let m = session_statement_memory(&mut probe, &db.name).await?;
    ctx.log(format!("burst of {items} items: {m:?}"));
    verify(
        ctx,
        &mut eng,
        &db,
        &specs,
        &format!("burst of {items} items"),
    )
    .await?;
    eng.stop().await?;
    Ok(m)
}

/// The prepared statements of every session using `schema` but the probe's own, per session, as
/// the server accounts them.
async fn session_statement_memory(
    probe: &mut mysql_async::Conn,
    schema: &str,
) -> Result<StatementMemory> {
    let sql = format!(
        "SELECT t.PROCESSLIST_ID, \
           (SELECT COUNT(*) FROM performance_schema.prepared_statements_instances p \
             WHERE p.OWNER_THREAD_ID = t.THREAD_ID), \
           IFNULL(m.CURRENT_NUMBER_OF_BYTES_USED, 0), IFNULL(m.HIGH_NUMBER_OF_BYTES_USED, 0) \
         FROM performance_schema.threads t \
         LEFT JOIN performance_schema.memory_summary_by_thread_by_event_name m \
           ON m.THREAD_ID = t.THREAD_ID \
           AND m.EVENT_NAME = 'memory/sql/Prepared_statement::main_mem_root' \
         WHERE t.PROCESSLIST_DB = '{schema}' AND t.PROCESSLIST_ID <> CONNECTION_ID()"
    );
    let num = |v: &Option<String>| -> Result<u64> {
        v.as_deref()
            .unwrap_or("0")
            .parse()
            .with_context(|| format!("not a count: {v:?}"))
    };
    let mut out = StatementMemory::default();
    for r in common::rows(probe, &sql).await? {
        out.sessions += 1;
        out.open = out.open.max(num(&r[1])?);
        out.retained = out.retained.max(num(&r[2])?);
        out.high = out.high.max(num(&r[3])?);
    }
    ensure!(out.sessions > 0, "no session of the engine uses {schema}");
    Ok(out)
}

/// Wide attribute tables of integer and decimal values per (row, attribute, scope), a parent link,
/// stock and category tables; the attributes, scopes and category ancestry the views read.
const BURST_DDL: &[&str] = &[
    "CREATE TABLE item (id INT PRIMARY KEY, kind TINYINT NOT NULL, code VARCHAR(32) NOT NULL)",
    "CREATE TABLE attr (id INT PRIMARY KEY, code VARCHAR(32) NOT NULL, backend VARCHAR(8) NOT NULL, indexed TINYINT NOT NULL)",
    "CREATE TABLE scope (id INT PRIMARY KEY, grp INT NOT NULL)",
    "CREATE TABLE item_int (item_id INT NOT NULL, attr_id INT NOT NULL, scope_id INT NOT NULL, value INT NULL, PRIMARY KEY (item_id, attr_id, scope_id))",
    "CREATE TABLE item_dec (item_id INT NOT NULL, attr_id INT NOT NULL, scope_id INT NOT NULL, value DECIMAL(12,4) NULL, PRIMARY KEY (item_id, attr_id, scope_id))",
    "CREATE TABLE item_link (child_id INT PRIMARY KEY, parent_id INT NOT NULL, KEY (parent_id))",
    "CREATE TABLE stock (item_id INT NOT NULL, stock_id INT NOT NULL, qty DECIMAL(12,4) NOT NULL, in_stock TINYINT NOT NULL, PRIMARY KEY (item_id, stock_id))",
    "CREATE TABLE cat_item (cat_id INT NOT NULL, item_id INT NOT NULL, position INT NOT NULL, PRIMARY KEY (cat_id, item_id), KEY (item_id))",
    "CREATE TABLE cat_anc (cat_id INT NOT NULL, ancestor_id INT NOT NULL, PRIMARY KEY (cat_id, ancestor_id))",
    "INSERT INTO attr VALUES (1, 'a1', 'int', 0), (2, 'a2', 'int', 0), (3, 'a3', 'int', 1), (4, 'a4', 'int', 1), \
     (5, 'a5', 'int', 1), (6, 'a6', 'int', 1), (7, 'a7', 'decimal', 1), (8, 'a8', 'decimal', 1)",
    "INSERT INTO scope VALUES (0, 0), (1, 1), (2, 1)",
    "INSERT INTO cat_anc SELECT c.n, c.n FROM (SELECT 1 AS n UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4 \
     UNION ALL SELECT 5 UNION ALL SELECT 6 UNION ALL SELECT 7 UNION ALL SELECT 8) c",
    "INSERT INTO cat_anc SELECT cat_id, 100 + cat_id % 2 FROM cat_anc WHERE cat_id = ancestor_id",
    "INSERT INTO cat_anc SELECT cat_id, 1000 FROM cat_anc WHERE cat_id = ancestor_id",
];

/// Four views of the shapes the report ran: two attribute indexes that join one attribute table
/// under six aliases (one pair through the parent link), a grouped stock view over parents and
/// their children, and a grouped category view over the ancestry.
fn burst_views() -> Vec<ViewSpec> {
    let attr_index = |name: &str, values: &str, backend: &str| {
        ViewSpec::new(
            name,
            Kind::Incremental,
            &format!(
                "SELECT p.id AS item_id, a.id AS attr_id, s.id AS scope_id, COALESCE(vs.value, vd.value) AS value \
                 FROM item p \
                 JOIN attr a ON a.backend = '{backend}' AND a.indexed = 1 \
                 JOIN scope s ON s.id <> 0 \
                 LEFT JOIN item_link l ON l.child_id = p.id \
                 LEFT JOIN {values} vd ON vd.item_id = p.id AND vd.attr_id = a.id AND vd.scope_id = 0 \
                 LEFT JOIN {values} vs ON vs.item_id = p.id AND vs.attr_id = a.id AND vs.scope_id = s.id \
                 LEFT JOIN item_int sd ON sd.item_id = p.id AND sd.attr_id = 1 AND sd.scope_id = 0 \
                 LEFT JOIN item_int ss ON ss.item_id = p.id AND ss.attr_id = 1 AND ss.scope_id = s.id \
                 LEFT JOIN item_int pd ON pd.item_id = l.parent_id AND pd.attr_id = 2 AND pd.scope_id = 0 \
                 LEFT JOIN item_int ps ON ps.item_id = l.parent_id AND ps.attr_id = 2 AND ps.scope_id = s.id \
                 WHERE COALESCE(vs.value, vd.value) IS NOT NULL AND COALESCE(ss.value, sd.value) = 1 \
                 AND (l.parent_id IS NULL OR COALESCE(ps.value, pd.value) > 1)"
            ),
        )
    };
    vec![
        attr_index("sm_attr_int", "item_int", "int"),
        attr_index("sm_attr_dec", "item_dec", "decimal"),
        ViewSpec::new(
            "sm_stock",
            Kind::Incremental,
            "SELECT p.id AS item_id, st.stock_id, SUM(st.qty) AS qty, MAX(st.in_stock) AS in_stock, \
             SUM(IFNULL(cst.qty, 0)) AS child_qty, MAX(csd.value) AS child_status \
             FROM item p \
             JOIN stock st ON st.item_id = p.id \
             JOIN item_int sd ON sd.item_id = p.id AND sd.attr_id = 1 AND sd.scope_id = 0 AND sd.value = 1 \
             LEFT JOIN item_link cl ON cl.parent_id = p.id \
             LEFT JOIN stock cst ON cst.item_id = cl.child_id AND cst.stock_id = st.stock_id \
             LEFT JOIN item_int csd ON csd.item_id = cl.child_id AND csd.attr_id = 1 AND csd.scope_id = 0 \
             GROUP BY p.id, st.stock_id",
        ),
        ViewSpec::new(
            "sm_cat",
            Kind::Incremental,
            "SELECT anc.ancestor_id AS cat_id, p.id AS item_id, MIN(ci.position) AS position, \
             MAX(COALESCE(vs.value, vd.value)) AS visibility, MAX(pv.value) AS parent_visibility \
             FROM cat_item ci \
             JOIN item p ON p.id = ci.item_id \
             JOIN cat_anc anc ON anc.cat_id = ci.cat_id \
             JOIN item_int vd ON vd.item_id = p.id AND vd.attr_id = 2 AND vd.scope_id = 0 \
             LEFT JOIN item_int vs ON vs.item_id = p.id AND vs.attr_id = 2 AND vs.scope_id = 1 \
             LEFT JOIN item_link l ON l.child_id = p.id \
             LEFT JOIN item_int pv ON pv.item_id = l.parent_id AND pv.attr_id = 2 AND pv.scope_id = 0 \
             GROUP BY anc.ancestor_id, p.id",
        ),
    ]
}

/// The statements of one bulk-import transaction: parent rows `lo..=hi`, each with its attribute
/// values in three scopes, its decimals, two stock rows and two categories; every row whose id is
/// not a multiple of 5 is the child of the one that is.
fn burst_rows(lo: usize, hi: usize) -> Vec<String> {
    let ids = || lo..=hi;
    let join = |rows: Vec<String>| rows.join(", ");
    let mut ints = Vec::new();
    let mut decs = Vec::new();
    for i in ids() {
        for a in 1..=6usize {
            for s in 0..=2usize {
                let v = match a {
                    1 => 1,
                    2 => 2 + (i + s) % 3,
                    _ => (i * a + s) % 50,
                };
                ints.push(format!("({i}, {a}, {s}, {v})"));
            }
        }
        for a in 7..=8usize {
            for s in 0..=1usize {
                decs.push(format!(
                    "({i}, {a}, {s}, {}.{:04})",
                    i % 97,
                    (i * a + s) % 10_000
                ));
            }
        }
    }
    let items = ids().map(|i| format!("({i}, {}, 'c{i}')", i % 3)).collect();
    let links = ids()
        .filter(|i| i % 5 != 0 && *i > 5)
        .map(|i| format!("({i}, {})", i - i % 5))
        .collect();
    let stock = ids()
        .flat_map(|i| (1..=2).map(move |st| format!("({i}, {st}, {}.5, {})", i % 40, i % 2)))
        .collect();
    let cats = ids()
        .flat_map(|i| {
            let first = i % 8 + 1;
            [(first, i), (first % 8 + 1, i + 1)]
                .into_iter()
                .map(move |(cat, pos)| format!("({cat}, {i}, {pos})"))
        })
        .collect();
    [
        ("item", items),
        ("item_int", ints),
        ("item_dec", decs),
        ("item_link", links),
        ("stock", stock),
        ("cat_item", cats),
    ]
    .into_iter()
    .filter(|(_, rows)| !rows.is_empty())
    .map(|(table, rows)| format!("INSERT INTO {table} VALUES {}", join(rows)))
    .collect()
}
