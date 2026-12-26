//! Deterministic seeded e-commerce workload: schema, seed data, view set and a random
//! transaction generator covering the nasty cases (PK updates, moves between groups / join
//! partners, deletes of parents, rollbacks, bulk statements, REPLACE, ODKU, multi-table DML, the
//! same id hammered across tables, updates of columns no view reads).

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{bail, Context, Result};
use mysql_async::prelude::Queryable;
use mysql_async::Conn;
use rand::rngs::Xoshiro256PlusPlus;
use rand::{RngExt, SeedableRng};

use super::oracle::{Kind, ViewSpec};
use super::{exec, q, rows, scaled, server_code, Db};

/// `NULL` with probability `p`, else the (lazily evaluated) value.
macro_rules! opt {
    ($g:expr, $p:expr, $v:expr) => {
        if $g.chance($p) {
            "NULL".to_string()
        } else {
            $v
        }
    };
}

// ---------------------------------------------------------------------------------------------
// Schema
// ---------------------------------------------------------------------------------------------

/// Source tables. No foreign keys on purpose: FK cascades are not row-logged in the binlog.
pub const ECOMMERCE_DDL: &[&str] = &[
    "CREATE TABLE regions (
       id INT NOT NULL PRIMARY KEY,
       name VARCHAR(40) NULL,
       country CHAR(2) NOT NULL DEFAULT 'US',
       tax_rate DECIMAL(5,3) NOT NULL DEFAULT 0.000,
       notes TEXT NULL
     )",
    "CREATE TABLE customers (
       id INT NOT NULL PRIMARY KEY,
       region_id INT NULL,
       referrer_id INT NULL,
       name VARCHAR(64) NOT NULL,
       email VARCHAR(128) NULL,
       tier ENUM('bronze','silver','gold','platinum') NULL,
       flags SET('vip','newsletter','blocked','test') NOT NULL DEFAULT '',
       credit DECIMAL(12,2) NULL,
       birth DATE NULL,
       meta JSON NULL,
       signup_ts TIMESTAMP(6) NULL DEFAULT NULL,
       last_seen_at DATETIME(6) NULL,
       KEY k_region (region_id),
       KEY k_referrer (referrer_id)
     )",
    "CREATE TABLE products (
       id INT NOT NULL PRIMARY KEY,
       sku VARCHAR(32) NOT NULL,
       name VARCHAR(100) NOT NULL,
       category VARCHAR(32) NULL,
       price DECIMAL(10,2) NOT NULL,
       weight DOUBLE NULL,
       stock INT UNSIGNED NOT NULL DEFAULT 0,
       active TINYINT(1) NOT NULL DEFAULT 1,
       updated_at TIMESTAMP(3) NULL DEFAULT NULL
     )",
    "CREATE TABLE orders (
       id BIGINT NOT NULL PRIMARY KEY,
       customer_id INT NULL,
       status ENUM('new','paid','shipped','cancelled','refunded') NOT NULL DEFAULT 'new',
       created_at DATETIME(6) NOT NULL,
       shipped_at TIMESTAMP(6) NULL DEFAULT NULL,
       note VARCHAR(255) NULL,
       KEY k_customer (customer_id)
     )",
    "CREATE TABLE order_items (
       order_id BIGINT NOT NULL,
       line_no INT NOT NULL,
       product_id INT NOT NULL,
       qty INT NOT NULL,
       price DECIMAL(10,2) NOT NULL,
       discount DECIMAL(5,2) NULL,
       PRIMARY KEY (order_id, line_no),
       KEY k_product (product_id)
     )",
    "CREATE TABLE payments (
       id BIGINT NOT NULL PRIMARY KEY,
       order_id BIGINT NULL,
       method ENUM('card','paypal','wire','cash') NOT NULL,
       amount DECIMAL(12,2) NOT NULL,
       status VARCHAR(16) NOT NULL DEFAULT 'ok',
       paid_at TIMESTAMP(6) NULL DEFAULT NULL,
       KEY k_order (order_id)
     )",
    // No primary key, no unique key.
    "CREATE TABLE events_log (
       customer_id INT NULL,
       kind VARCHAR(20) NOT NULL,
       amount DECIMAL(10,2) NULL,
       happened_at DATETIME NOT NULL
     )",
    // Composite primary key.
    "CREATE TABLE inventory (
       region_id INT NOT NULL,
       product_id INT NOT NULL,
       qty INT NOT NULL DEFAULT 0,
       reserved INT NOT NULL DEFAULT 0,
       PRIMARY KEY (region_id, product_id)
     )",
    // FK cascades (storage-engine cascades are NOT row-logged in the binlog):
    // fk_groups → fk_parents → fk_children is a 2-level ON DELETE/UPDATE CASCADE chain,
    // fk_notes uses ON DELETE SET NULL, customer_addresses cascades from customers.
    "CREATE TABLE fk_groups (
       id INT NOT NULL PRIMARY KEY,
       name VARCHAR(30) NOT NULL
     )",
    "CREATE TABLE fk_parents (
       id INT NOT NULL PRIMARY KEY,
       group_id INT NULL,
       label VARCHAR(30) NOT NULL,
       KEY k_group (group_id),
       CONSTRAINT fk_parents_group FOREIGN KEY (group_id) REFERENCES fk_groups (id) ON DELETE CASCADE ON UPDATE CASCADE
     )",
    "CREATE TABLE fk_children (
       parent_id INT NOT NULL,
       seq INT NOT NULL,
       qty INT NOT NULL,
       PRIMARY KEY (parent_id, seq),
       CONSTRAINT fk_children_parent FOREIGN KEY (parent_id) REFERENCES fk_parents (id) ON DELETE CASCADE ON UPDATE CASCADE
     )",
    "CREATE TABLE fk_notes (
       id INT NOT NULL PRIMARY KEY,
       parent_id INT NULL,
       body VARCHAR(40) NOT NULL,
       KEY k_parent (parent_id),
       CONSTRAINT fk_notes_parent FOREIGN KEY (parent_id) REFERENCES fk_parents (id) ON DELETE SET NULL ON UPDATE CASCADE
     )",
    "CREATE TABLE customer_addresses (
       customer_id INT NOT NULL,
       seq INT NOT NULL,
       city VARCHAR(30) NOT NULL,
       PRIMARY KEY (customer_id, seq),
       CONSTRAINT fk_addr_customer FOREIGN KEY (customer_id) REFERENCES customers (id) ON DELETE CASCADE ON UPDATE CASCADE
     )",
];

/// The shared, heavily overlapping view set (minus `LAZYVIEW_TEST_SKIP_VIEWS`).
pub fn ecommerce_views() -> Vec<ViewSpec> {
    super::skip_views(all_ecommerce_views())
}

fn all_ecommerce_views() -> Vec<ViewSpec> {
    use Kind::*;
    vec![
        // single-table filter, written with noise + column list + LOCAL CHECK OPTION
        ViewSpec::new(
            "v_paid_orders",
            Incremental,
            "SELECT id, customer_id, created_at, status FROM orders WHERE status IN ('paid','shipped')",
        )
        .noisy(
            "ALGORITHM=UNDEFINED DEFINER=CURRENT_USER SQL SECURITY DEFINER",
            Some("order_id, customer_id, created_at, status"),
            "WITH LOCAL CHECK OPTION",
        ),
        // projection with expressions
        ViewSpec::new(
            "v_customer_cards",
            Incremental,
            "SELECT id, UPPER(name) AS uname, CONCAT(name, ' <', COALESCE(email, '-'), '>') AS contact,
                    COALESCE(credit, 0) * 2 AS dbl_credit, tier, FIND_IN_SET('vip', flags) > 0 AS is_vip,
                    JSON_UNQUOTE(JSON_EXTRACT(meta, '$.lang')) AS lang, YEAR(birth) AS birth_year, signup_ts
             FROM customers WHERE FIND_IN_SET('blocked', flags) = 0",
        ),
        // 2-way inner join, composite-PK anchor
        ViewSpec::new(
            "v_order_lines",
            Incremental,
            "SELECT i.order_id, i.line_no, i.qty, i.price, p.sku, p.name AS product
             FROM order_items i JOIN products p ON p.id = i.product_id",
        ),
        // 3-way inner join
        ViewSpec::new(
            "v_order_customer_region",
            Incremental,
            "SELECT o.id, o.status, c.name AS customer, c.tier, r.name AS region
             FROM orders o JOIN customers c ON c.id = o.customer_id JOIN regions r ON r.id = c.region_id",
        ),
        // 4-way inner join
        ViewSpec::new(
            "v_line_details",
            Incremental,
            "SELECT i.order_id, i.line_no, c.name AS customer, p.sku, i.qty * i.price AS amount, o.status
             FROM order_items i
             JOIN orders o ON o.id = i.order_id
             JOIN customers c ON c.id = o.customer_id
             JOIN products p ON p.id = i.product_id
             WHERE i.qty > 0",
        ),
        // LEFT JOIN chain (rows go NULL <-> matched)
        ViewSpec::new(
            "v_orders_left",
            Incremental,
            "SELECT o.id, o.status, pay.id AS payment_id, pay.amount, c.name AS customer, r.name AS region
             FROM orders o
             LEFT JOIN payments pay ON pay.order_id = o.id
             LEFT JOIN customers c ON c.id = o.customer_id
             LEFT JOIN regions r ON r.id = c.region_id",
        ),
        ViewSpec::new(
            "v_customer_regions",
            Incremental,
            "SELECT c.id, c.name, r.name AS region, r.tax_rate
             FROM customers c LEFT JOIN regions r ON r.id = c.region_id",
        ),
        // self-join
        ViewSpec::new(
            "v_referrals",
            Incremental,
            "SELECT c.id, c.name, r.id AS referrer_id, r.name AS referrer, r.tier AS referrer_tier
             FROM customers c JOIN customers r ON r.id = c.referrer_id",
        ),
        // GROUP BY + SUM/COUNT/MIN/MAX/AVG + HAVING, NULL group keys (customer_id NULL)
        ViewSpec::new(
            "v_customer_stats",
            Incremental,
            "SELECT o.customer_id, COUNT(*) AS n_lines, SUM(i.qty * i.price) AS revenue,
                    MIN(o.created_at) AS first_order, MAX(o.created_at) AS last_order, AVG(i.qty) AS avg_qty
             FROM orders o JOIN order_items i ON i.order_id = o.id
             WHERE o.status <> 'cancelled'
             GROUP BY o.customer_id
             HAVING COUNT(*) > 1",
        ),
        // GROUP BY select alias
        ViewSpec::new(
            "v_status_counts",
            Incremental,
            "SELECT status AS st, COUNT(*) AS n, SUM(id % 7) AS s, MAX(shipped_at) AS last_shipped
             FROM orders GROUP BY st",
        ),
        // GROUP BY ordinal on a joined (non-anchor) column, NULL keys (category NULL)
        ViewSpec::new(
            "v_category_sales",
            Incremental,
            "SELECT p.category, COUNT(*) AS n_lines, SUM(i.qty) AS units, MAX(i.price) AS max_price,
                    MIN(i.discount) AS min_discount
             FROM order_items i JOIN products p ON p.id = i.product_id
             GROUP BY 1",
        ),
        // GROUP BY a column two joins away from the anchor, COUNT(DISTINCT), NULL keys
        ViewSpec::new(
            "v_region_revenue",
            Incremental,
            "SELECT c.region_id, COUNT(DISTINCT o.id) AS n_orders, SUM(pay.amount) AS paid, MAX(pay.paid_at) AS last_paid
             FROM payments pay JOIN orders o ON o.id = pay.order_id JOIN customers c ON c.id = o.customer_id
             GROUP BY c.region_id",
        ),
        // global aggregate
        ViewSpec::new(
            "v_global_orders",
            Incremental,
            "SELECT COUNT(*) AS n, SUM(CASE WHEN status = 'paid' THEN 1 ELSE 0 END) AS n_paid,
                    MAX(created_at) AS latest, MIN(id) AS min_id
             FROM orders",
        ),
        // composite-PK anchor + inner + left join
        ViewSpec::new(
            "v_inventory",
            Incremental,
            "SELECT inv.region_id, inv.product_id, inv.qty - inv.reserved AS available, p.sku, r.name AS region
             FROM inventory inv JOIN products p ON p.id = inv.product_id LEFT JOIN regions r ON r.id = inv.region_id",
        ),
        // expressions over DECIMAL / TIMESTAMP / ENUM
        ViewSpec::new(
            "v_payment_days",
            Incremental,
            "SELECT id, order_id, DATE(paid_at) AS pay_day, amount * 100 AS cents, UPPER(method) AS m
             FROM payments WHERE paid_at IS NOT NULL",
        ),
        // the noisiest definition: OR REPLACE / ALGORITHM / DEFINER / SQL SECURITY / columns / CHECK OPTION
        ViewSpec::new("v_noisy_products", Incremental, "SELECT id, sku, price FROM products WHERE active = 1").noisy(
            "OR REPLACE ALGORITHM=MERGE DEFINER=CURRENT_USER SQL SECURITY INVOKER",
            Some("pid, psku, pprice"),
            "WITH CHECK OPTION",
        ),
        // grouped view over a table without primary key
        ViewSpec::new(
            "v_events_by_kind",
            Incremental,
            "SELECT kind, customer_id, COUNT(*) AS n, SUM(amount) AS total FROM events_log GROUP BY kind, customer_id",
        ),
        // full-refresh fallbacks
        ViewSpec::new("v_events_big", Incremental, "SELECT customer_id, kind, amount FROM events_log WHERE amount > 50"),
        ViewSpec::new("v_distinct_methods", Incremental, "SELECT DISTINCT method, status FROM payments"),
        ViewSpec::new(
            "v_union_names",
            Full,
            "SELECT 'c' AS kind, id, name FROM customers WHERE tier = 'gold'
             UNION SELECT 'p', id, name FROM products WHERE active = 1",
        ),
        ViewSpec::new(
            "v_top_products",
            Incremental,
            "SELECT id, sku, price FROM products WHERE active = 1 ORDER BY price DESC, id LIMIT 5",
        ),
        ViewSpec::new(
            "v_big_spenders",
            Incremental,
            "SELECT c.id, c.name FROM customers c
             WHERE c.id IN (SELECT o.customer_id FROM orders o JOIN payments p ON p.order_id = o.id WHERE p.amount > 400)",
        ),
        // chained: MVs over another MV
        ViewSpec::new(
            "v_vip_stats",
            Chained,
            "SELECT customer_id, revenue, n_lines FROM v_customer_stats WHERE revenue > 500",
        ),
        ViewSpec::new(
            "v_tier_revenue",
            Chained,
            "SELECT c.tier, COUNT(*) AS n_customers, SUM(s.revenue) AS revenue
             FROM v_customer_stats s JOIN customers c ON c.id = s.customer_id GROUP BY c.tier",
        ),
        // over FK-cascading children: joined to the parent via the FK, 2-level chain
        ViewSpec::new(
            "vf_child_parent",
            Incremental,
            "SELECT ch.parent_id, ch.seq, ch.qty, p.label, g.name AS grp
             FROM fk_children ch JOIN fk_parents p ON p.id = ch.parent_id LEFT JOIN fk_groups g ON g.id = p.group_id",
        ),
        // grouped by the FK column
        ViewSpec::new(
            "vf_child_by_parent",
            Incremental,
            "SELECT parent_id, COUNT(*) AS n, SUM(qty) AS total FROM fk_children GROUP BY parent_id",
        ),
        // plain child-only view, composite PK
        ViewSpec::new("vf_children", Incremental, "SELECT parent_id, seq, qty FROM fk_children WHERE qty >= 0"),
        // ON DELETE SET NULL child (NULL group keys appear through the cascade)
        ViewSpec::new("vf_notes", Incremental, "SELECT id, parent_id, body FROM fk_notes"),
        ViewSpec::new("vf_notes_by_parent", Incremental, "SELECT parent_id, COUNT(*) AS n FROM fk_notes GROUP BY parent_id"),
        // parent grouped by its own cascading FK column
        ViewSpec::new("vf_parents_by_group", Incremental, "SELECT group_id, COUNT(*) AS n FROM fk_parents GROUP BY group_id"),
        // child of customers (customer deletes / PK updates cascade)
        ViewSpec::new(
            "vf_addresses",
            Incremental,
            "SELECT a.customer_id, a.seq, a.city, c.name FROM customer_addresses a JOIN customers c ON c.id = a.customer_id",
        ),
        ViewSpec::new("vf_addresses_by_city", Incremental, "SELECT city, COUNT(*) AS n FROM customer_addresses GROUP BY city"),
    ]
}

/// Whether a view of [`ecommerce_views`] reads a child table of a cascading foreign key.
pub fn reads_fk_child(name: &str) -> bool {
    name.starts_with("vf_")
}

/// Views of the given kinds.
pub fn views_of(kinds: &[Kind]) -> Vec<ViewSpec> {
    ecommerce_views()
        .into_iter()
        .filter(|v| kinds.contains(&v.kind))
        .collect()
}

pub fn names(specs: &[ViewSpec]) -> Vec<&str> {
    specs.iter().map(|s| s.name.as_str()).collect()
}

// ---------------------------------------------------------------------------------------------
// Ids and sizes
// ---------------------------------------------------------------------------------------------

/// Seed sizes.
#[derive(Debug, Clone, Copy)]
pub struct Sizes {
    pub regions: i64,
    pub customers: i64,
    pub products: i64,
    pub orders: i64,
    pub events: i64,
}

impl Sizes {
    /// Default sizes × `LAZYVIEW_TEST_SCALE`.
    pub fn scaled() -> Sizes {
        Sizes {
            regions: 6,
            customers: scaled(50) as i64,
            products: scaled(30) as i64,
            orders: scaled(150) as i64,
            events: scaled(120) as i64,
        }
    }

    pub fn tiny() -> Sizes {
        Sizes {
            regions: 3,
            customers: 8,
            products: 6,
            orders: 12,
            events: 10,
        }
    }
}

/// Id allocators shared by concurrent writers (fresh ids never collide).
#[derive(Debug)]
pub struct Ids {
    pub regions: i64,
    /// Order ids 1..=seed_orders came from the seed data (never handed out by the allocator).
    pub seed_orders: i64,
    pub customer: AtomicI64,
    pub product: AtomicI64,
    pub order: AtomicI64,
    pub line: AtomicI64,
    pub payment: AtomicI64,
    pub fk_group: AtomicI64,
    pub fk_parent: AtomicI64,
    pub fk_seq: AtomicI64,
    pub fk_note: AtomicI64,
    pub addr_seq: AtomicI64,
}

impl Ids {
    fn fresh(c: &AtomicI64) -> i64 {
        c.fetch_add(1, Ordering::SeqCst)
    }
    /// Highest id handed out so far.
    fn max(c: &AtomicI64) -> i64 {
        (c.load(Ordering::SeqCst) - 1).max(1)
    }
}

// ---------------------------------------------------------------------------------------------
// Random values
// ---------------------------------------------------------------------------------------------

const NAMES: &[&str] = &[
    "alice",
    "Bob",
    "carol",
    "Dave",
    "Eve",
    "mallory",
    "Zoë",
    "José",
    "李雷",
    "Ольга",
    "o'brien",
    "back\\slash",
    "😀 smiley",
    "trent",
    "peggy",
    "victor",
    "walter",
    "Sybil",
    "x",
];
const KINDS: &[&str] = &["login", "view", "cart", "refund", "promo"];
const CATEGORIES: &[Option<&str>] = &[
    Some("books"),
    Some("toys"),
    Some("food"),
    Some("garden"),
    Some("tools"),
    None,
];
const ORDER_STATUS: &[&str] = &["new", "paid", "shipped", "cancelled", "refunded"];
const METHODS: &[&str] = &["card", "paypal", "wire", "cash"];
const PAY_STATUS: &[&str] = &["ok", "pending", "failed"];
const TIERS: &[&str] = &["bronze", "silver", "gold", "platinum"];
const FLAGS: &[&str] = &["vip", "newsletter", "blocked", "test"];
const LANGS: &[&str] = &["en", "de", "fr", "ja"];
const CITIES: &[&str] = &["Berlin", "Paris", "Tokyo", "Lima", "Oslo"];
/// Seeded fk_groups ids (1..=N); only these are re-created by id (fresh ids belong to the allocator).
const N_FK_GROUPS: i64 = 5;
const REGION_NAMES: &[&str] = &[
    "North",
    "South",
    "East",
    "West",
    "Central",
    "Overseas",
    "Île-de-France",
    "Zürich",
];

pub struct Gen {
    pub rng: Xoshiro256PlusPlus,
}

impl Gen {
    pub fn new(seed: u64) -> Gen {
        Gen {
            rng: Xoshiro256PlusPlus::seed_from_u64(seed),
        }
    }
    pub fn range(&mut self, lo: i64, hi_incl: i64) -> i64 {
        if hi_incl <= lo {
            lo
        } else {
            self.rng.random_range(lo..=hi_incl)
        }
    }
    pub fn chance(&mut self, p: f64) -> bool {
        self.rng.random_bool(p.clamp(0.0, 1.0))
    }
    pub fn pick<'a, T>(&mut self, xs: &'a [T]) -> &'a T {
        &xs[self.rng.random_range(0..xs.len())]
    }
    pub fn name(&mut self) -> String {
        let base = *self.pick(NAMES);
        let s = match self.range(0, 3) {
            0 => base.to_uppercase(),
            1 => format!("{base} {}", self.range(1, 99)),
            _ => base.to_string(),
        };
        q(&s)
    }
    pub fn decimal(&mut self, lo_cents: i64, hi_cents: i64) -> String {
        let c = self.range(lo_cents, hi_cents);
        let sign = if c < 0 { "-" } else { "" };
        format!("{sign}{}.{:02}", c.abs() / 100, c.abs() % 100)
    }
    pub fn dt6(&mut self) -> String {
        format!(
            "'{:04}-{:02}-{:02} {:02}:{:02}:{:02}.{:06}'",
            self.range(2020, 2025),
            self.range(1, 12),
            self.range(1, 28),
            self.range(0, 23),
            self.range(0, 59),
            self.range(0, 59),
            self.range(0, 999_999)
        )
    }
    /// TIMESTAMP(6) literal, avoiding 01:00–03:59 local time (DST gaps on non-UTC servers).
    pub fn ts6(&mut self) -> String {
        format!(
            "'{:04}-{:02}-{:02} {:02}:{:02}:{:02}.{:06}'",
            self.range(2020, 2025),
            self.range(1, 12),
            self.range(1, 28),
            self.range(4, 23),
            self.range(0, 59),
            self.range(0, 59),
            self.range(0, 999_999)
        )
    }
    pub fn dt0(&mut self) -> String {
        format!(
            "'{:04}-{:02}-{:02} {:02}:{:02}:{:02}'",
            self.range(2020, 2025),
            self.range(1, 12),
            self.range(1, 28),
            self.range(0, 23),
            self.range(0, 59),
            self.range(0, 59)
        )
    }
    pub fn date(&mut self) -> String {
        format!(
            "'{:04}-{:02}-{:02}'",
            self.range(1950, 2010),
            self.range(1, 12),
            self.range(1, 28)
        )
    }
    pub fn flags(&mut self) -> String {
        let mut set = Vec::new();
        for f in FLAGS {
            let p = if *f == "blocked" { 0.1 } else { 0.3 };
            if self.chance(p) {
                set.push(*f);
            }
        }
        q(&set.join(","))
    }
    pub fn meta(&mut self) -> String {
        if self.chance(0.2) {
            return "NULL".into();
        }
        let lang = *self.pick(LANGS);
        q(&format!(
            "{{\"lang\": \"{lang}\", \"score\": {}}}",
            self.range(0, 10)
        ))
    }
}

// ---------------------------------------------------------------------------------------------
// Setup: schema + seed data
// ---------------------------------------------------------------------------------------------

/// Creates the e-commerce tables and seeds deterministic data; returns the id allocators.
pub async fn setup_ecommerce(db: &Db, seed: u64, sizes: Sizes) -> Result<Arc<Ids>> {
    let mut c = db.conn().await?;
    for ddl in ECOMMERCE_DDL {
        exec(&mut c, ddl).await?;
    }
    let (stmts, ids) = seed_statements(seed, sizes);
    for s in &stmts {
        exec(&mut c, s).await?;
    }
    c.disconnect().await.ok();
    Ok(Arc::new(ids))
}

fn chunked_insert(out: &mut Vec<String>, head: &str, rows: Vec<String>) {
    for chunk in rows.chunks(200) {
        out.push(format!("{head} VALUES {}", chunk.join(", ")));
    }
}

/// Deterministic seed data as multi-row INSERTs.
pub fn seed_statements(seed: u64, s: Sizes) -> (Vec<String>, Ids) {
    let mut g = Gen::new(seed ^ 0x5eed);
    let mut out = Vec::new();
    let regions: Vec<String> = (1..=s.regions)
        .map(|id| {
            let name = opt!(
                g,
                0.1,
                q(REGION_NAMES[(id as usize - 1) % REGION_NAMES.len()])
            );
            format!("({id}, {name}, 'US', 0.{:03}, NULL)", g.range(0, 250))
        })
        .collect();
    chunked_insert(
        &mut out,
        "INSERT INTO regions (id, name, country, tax_rate, notes)",
        regions,
    );

    let customers: Vec<String> = (1..=s.customers)
        .map(|id| {
            let region = opt!(g, 0.1, g.range(1, s.regions + 1).to_string());
            let referrer = opt!(g, 0.4, g.range(1, s.customers + 2).to_string());
            let email = opt!(g, 0.2, q(&format!("user{id}@example.com")));
            let tier = opt!(g, 0.15, q(g.pick(TIERS)));
            let credit = opt!(g, 0.2, g.decimal(-50_000, 500_000));
            let birth = opt!(g, 0.3, g.date());
            let signup = opt!(g, 0.3, g.ts6());
            format!(
                "({id}, {region}, {referrer}, {}, {email}, {tier}, {}, {credit}, {birth}, {}, {signup}, NULL)",
                g.name(),
                g.flags(),
                g.meta()
            )
        })
        .collect();
    chunked_insert(
        &mut out,
        "INSERT INTO customers (id, region_id, referrer_id, name, email, tier, flags, credit, birth, meta, signup_ts, last_seen_at)",
        customers,
    );

    let products: Vec<String> = (1..=s.products)
        .map(|id| {
            let cat = match g.pick(CATEGORIES) {
                Some(c) => q(c),
                None => "NULL".into(),
            };
            let weight = opt!(g, 0.2, format!("{}.{}", g.range(0, 50), g.range(0, 9)));
            format!(
                "({id}, 'SKU-{id:05}', {}, {cat}, {}, {weight}, {}, {}, NULL)",
                q(&format!("Product {id}")),
                g.decimal(50, 99_999),
                g.range(0, 1000),
                if g.chance(0.85) { 1 } else { 0 }
            )
        })
        .collect();
    chunked_insert(
        &mut out,
        "INSERT INTO products (id, sku, name, category, price, weight, stock, active, updated_at)",
        products,
    );

    let mut orders = Vec::new();
    let mut items = Vec::new();
    let mut payments = Vec::new();
    let mut line: i64 = 1;
    let mut pay_id: i64 = 1;
    for id in 1..=s.orders {
        let cust = opt!(g, 0.05, g.range(1, s.customers + 2).to_string());
        let status = q(g.pick(ORDER_STATUS));
        let shipped = opt!(g, 0.5, g.ts6());
        orders.push(format!(
            "({id}, {cust}, {status}, {}, {shipped}, NULL)",
            g.dt6()
        ));
        for _ in 0..g.range(0, 4) {
            let disc = opt!(g, 0.6, g.decimal(0, 5000));
            items.push(format!(
                "({id}, {line}, {}, {}, {}, {disc})",
                g.range(1, s.products + 1),
                g.range(1, 5),
                g.decimal(50, 50_000)
            ));
            line += 1;
        }
        for _ in 0..g.range(0, 2) {
            let paid_at = opt!(g, 0.2, g.ts6());
            payments.push(format!(
                "({pay_id}, {id}, {}, {}, {}, {paid_at})",
                q(g.pick(METHODS)),
                g.decimal(100, 90_000),
                q(g.pick(PAY_STATUS))
            ));
            pay_id += 1;
        }
    }
    chunked_insert(
        &mut out,
        "INSERT INTO orders (id, customer_id, status, created_at, shipped_at, note)",
        orders,
    );
    chunked_insert(
        &mut out,
        "INSERT INTO order_items (order_id, line_no, product_id, qty, price, discount)",
        items,
    );
    chunked_insert(
        &mut out,
        "INSERT INTO payments (id, order_id, method, amount, status, paid_at)",
        payments,
    );

    let events: Vec<String> = (0..s.events)
        .map(|_| {
            let cust = opt!(g, 0.1, g.range(1, s.customers).to_string());
            let amount = opt!(g, 0.2, g.decimal(0, 20_000));
            format!("({cust}, {}, {amount}, {})", q(g.pick(KINDS)), g.dt0())
        })
        .collect();
    chunked_insert(
        &mut out,
        "INSERT INTO events_log (customer_id, kind, amount, happened_at)",
        events,
    );

    let mut inv = Vec::new();
    for r in 1..=s.regions {
        for p in 1..=s.products {
            if g.chance(0.3) {
                inv.push(format!(
                    "({r}, {p}, {}, {})",
                    g.range(0, 100),
                    g.range(0, 10)
                ));
            }
        }
    }
    if inv.is_empty() {
        inv.push("(1, 1, 5, 0)".into());
    }
    chunked_insert(
        &mut out,
        "INSERT INTO inventory (region_id, product_id, qty, reserved)",
        inv,
    );

    // FK tables (parents before children).
    let n_groups = N_FK_GROUPS;
    let n_parents = (s.customers / 2).max(4);
    let groups: Vec<String> = (1..=n_groups)
        .map(|id| format!("({id}, 'group {id}')"))
        .collect();
    chunked_insert(&mut out, "INSERT INTO fk_groups (id, name)", groups);
    let parents: Vec<String> = (1..=n_parents)
        .map(|id| {
            let gid = opt!(g, 0.15, g.range(1, n_groups).to_string());
            format!("({id}, {gid}, 'parent {id}')")
        })
        .collect();
    chunked_insert(
        &mut out,
        "INSERT INTO fk_parents (id, group_id, label)",
        parents,
    );
    let mut fk_seq = 1i64;
    let mut children = Vec::new();
    for pid in 1..=n_parents {
        for _ in 0..g.range(0, 4) {
            children.push(format!("({pid}, {fk_seq}, {})", g.range(-2, 20)));
            fk_seq += 1;
        }
    }
    if !children.is_empty() {
        chunked_insert(
            &mut out,
            "INSERT INTO fk_children (parent_id, seq, qty)",
            children,
        );
    }
    let n_notes = n_parents;
    let notes: Vec<String> = (1..=n_notes)
        .map(|id| {
            let pid = opt!(g, 0.1, g.range(1, n_parents).to_string());
            format!("({id}, {pid}, 'note {id}')")
        })
        .collect();
    chunked_insert(
        &mut out,
        "INSERT INTO fk_notes (id, parent_id, body)",
        notes,
    );
    let mut addr_seq = 1i64;
    let mut addrs = Vec::new();
    for cid in 1..=s.customers {
        for _ in 0..g.range(0, 2) {
            addrs.push(format!("({cid}, {addr_seq}, {})", q(g.pick(CITIES))));
            addr_seq += 1;
        }
    }
    if !addrs.is_empty() {
        chunked_insert(
            &mut out,
            "INSERT INTO customer_addresses (customer_id, seq, city)",
            addrs,
        );
    }

    let ids = Ids {
        regions: s.regions,
        seed_orders: s.orders,
        customer: AtomicI64::new(s.customers + 1),
        product: AtomicI64::new(s.products + 1),
        order: AtomicI64::new(s.orders + 1),
        line: AtomicI64::new(line),
        payment: AtomicI64::new(pay_id),
        fk_group: AtomicI64::new(n_groups + 1),
        fk_parent: AtomicI64::new(n_parents + 1),
        fk_seq: AtomicI64::new(fk_seq),
        fk_note: AtomicI64::new(n_notes + 1),
        addr_seq: AtomicI64::new(addr_seq),
    };
    (out, ids)
}

// ---------------------------------------------------------------------------------------------
// Transactions
// ---------------------------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct Txn {
    pub label: String,
    pub stmts: Vec<String>,
    pub rollback: bool,
    /// Deletes a row and re-creates it by the same primary key (see [`run_txn`]).
    pub retry_duplicate: bool,
}

/// Random transaction generator over the e-commerce schema.
pub struct Workload {
    pub g: Gen,
    pub ids: Arc<Ids>,
    /// op label → count (for logs).
    pub stats: BTreeMap<&'static str, u64>,
    /// Probability that a transaction is rolled back.
    pub p_rollback: f64,
}

impl Workload {
    pub fn new(seed: u64, ids: Arc<Ids>) -> Workload {
        Workload {
            g: Gen::new(seed),
            ids,
            stats: BTreeMap::new(),
            p_rollback: 0.07,
        }
    }

    fn order(&mut self) -> i64 {
        let hi = Ids::max(&self.ids.order);
        self.g.range(1, hi + 1)
    }
    fn customer(&mut self) -> i64 {
        let hi = Ids::max(&self.ids.customer);
        self.g.range(1, hi + 2)
    }
    fn customer_opt(&mut self) -> String {
        let c = self.customer();
        opt!(self.g, 0.05, c.to_string())
    }
    fn product(&mut self) -> i64 {
        let hi = Ids::max(&self.ids.product);
        self.g.range(1, hi + 1)
    }
    fn region(&mut self) -> i64 {
        self.g.range(1, self.ids.regions + 2)
    }
    fn payment(&mut self) -> i64 {
        let hi = Ids::max(&self.ids.payment);
        self.g.range(1, hi + 1)
    }

    fn item_row(&mut self, order: i64) -> String {
        let line = Ids::fresh(&self.ids.line);
        let disc = opt!(self.g, 0.6, self.g.decimal(0, 5000));
        let p = self.product();
        format!(
            "({order}, {line}, {p}, {}, {}, {disc})",
            self.g.range(1, 6),
            self.g.decimal(50, 50_000)
        )
    }

    fn payment_row(&mut self, order: String) -> String {
        let id = Ids::fresh(&self.ids.payment);
        let paid_at = opt!(self.g, 0.25, self.g.ts6());
        format!(
            "({id}, {order}, {}, {}, {}, {paid_at})",
            q(self.g.pick(METHODS)),
            self.g.decimal(100, 90_000),
            q(self.g.pick(PAY_STATUS))
        )
    }

    /// Next unit of work: usually one transaction, several for the "hammer" op.
    pub fn next_batch(&mut self) -> Vec<Txn> {
        if self.g.chance(0.025) {
            return self.hammer();
        }
        let n_ops = self.g.range(1, 4);
        let mut stmts = Vec::new();
        let mut labels = Vec::new();
        for _ in 0..n_ops {
            let (label, s) = self.op();
            *self.stats.entry(label).or_default() += 1;
            labels.push(label);
            stmts.extend(s);
        }
        let rollback = self.g.chance(self.p_rollback);
        if rollback {
            *self.stats.entry("(rollback)").or_default() += 1;
        }
        vec![Txn {
            retry_duplicate: labels.contains(&"fk_recreate"),
            label: labels.join("+"),
            stmts,
            rollback,
        }]
    }

    /// The same order id written ~30× across orders / order_items / payments, as one big
    /// transaction, a few transactions or 30 single-statement transactions.
    pub fn hammer(&mut self) -> Vec<Txn> {
        *self.stats.entry("hammer").or_default() += 1;
        let id = self.order();
        let mut stmts = Vec::new();
        for k in 0..30 {
            let s = match k % 6 {
                0 => format!(
                    "UPDATE orders SET status = {} WHERE id = {id}",
                    q(self.g.pick(ORDER_STATUS))
                ),
                1 => format!(
                    "UPDATE order_items SET qty = qty + {} WHERE order_id = {id}",
                    self.g.range(-1, 2)
                ),
                2 => format!("UPDATE payments SET amount = amount + 1.25 WHERE order_id = {id}"),
                3 => {
                    let row = self.item_row(id);
                    format!("INSERT INTO order_items (order_id, line_no, product_id, qty, price, discount) VALUES {row}")
                }
                4 => format!(
                    "UPDATE orders SET customer_id = {} WHERE id = {id}",
                    self.customer_opt()
                ),
                _ => {
                    let row = self.payment_row(id.to_string());
                    format!("INSERT INTO payments (id, order_id, method, amount, status, paid_at) VALUES {row}")
                }
            };
            stmts.push(s);
        }
        let per = *self.g.pick(&[30usize, 10, 1]);
        stmts
            .chunks(per)
            .map(|c| Txn {
                label: format!("hammer({id})"),
                stmts: c.to_vec(),
                rollback: false,
                retry_duplicate: false,
            })
            .collect()
    }

    /// One random operation: (label, statements).
    pub fn op(&mut self) -> (&'static str, Vec<String>) {
        let w = self.g.range(0, 111);
        if w >= 100 {
            // (fk_op's last arm, 10 and 11, deletes a seeded group and re-creates it by id.)
            let label = if w >= 110 { "fk_recreate" } else { "fk" };
            return (label, self.fk_op(w - 100));
        }
        match w {
            0..=9 => ("new_order", self.new_order()),
            10..=13 => {
                let o = self.order();
                let n = self.g.range(1, 3);
                let rows: Vec<String> = (0..n).map(|_| self.item_row(o)).collect();
                (
                    "add_items",
                    vec![format!(
                        "INSERT INTO order_items (order_id, line_no, product_id, qty, price, discount) VALUES {}",
                        rows.join(", ")
                    )],
                )
            }
            14..=19 => {
                let o = self.order();
                let s = match self.g.range(0, 3) {
                    0 => format!(
                        "UPDATE order_items SET qty = qty + {} WHERE order_id = {o} ORDER BY line_no LIMIT 1",
                        self.g.range(-2, 4)
                    ),
                    1 => format!("UPDATE order_items SET price = {} WHERE order_id = {o}", self.g.decimal(50, 50_000)),
                    2 => format!(
                        "UPDATE order_items SET discount = {} WHERE order_id = {o} ORDER BY line_no DESC LIMIT 1",
                        opt!(self.g, 0.5, self.g.decimal(0, 5000))
                    ),
                    _ => format!("UPDATE order_items SET product_id = {} WHERE order_id = {o}", self.product()),
                };
                ("item_update", vec![s])
            }
            20..=22 => {
                // composite PK changes: move a line to another order / renumber it
                let o = self.order();
                let s = if self.g.chance(0.6) {
                    format!("UPDATE order_items SET order_id = {} WHERE order_id = {o} ORDER BY line_no LIMIT 1", self.order())
                } else {
                    let l = Ids::fresh(&self.ids.line);
                    format!("UPDATE order_items SET line_no = {l} WHERE order_id = {o} ORDER BY line_no LIMIT 1")
                };
                ("item_move", vec![s])
            }
            23..=24 => {
                let o = self.order();
                (
                    "item_delete",
                    vec![format!(
                        "DELETE FROM order_items WHERE order_id = {o} ORDER BY line_no LIMIT 1"
                    )],
                )
            }
            25..=31 => {
                let o = self.order();
                let st = q(self.g.pick(ORDER_STATUS));
                let shipped = opt!(self.g, 0.5, self.g.ts6());
                (
                    "order_status",
                    vec![format!(
                        "UPDATE orders SET status = {st}, shipped_at = {shipped} WHERE id = {o}"
                    )],
                )
            }
            32..=34 => {
                let o = self.order();
                (
                    "order_customer",
                    vec![format!(
                        "UPDATE orders SET customer_id = {} WHERE id = {o}",
                        self.customer_opt()
                    )],
                )
            }
            35..=36 => {
                // PK update of a parent; sometimes children follow
                let o = self.order();
                let n = Ids::fresh(&self.ids.order);
                let mut v = vec![format!("UPDATE orders SET id = {n} WHERE id = {o}")];
                if self.g.chance(0.5) {
                    v.push(format!(
                        "UPDATE order_items SET order_id = {n} WHERE order_id = {o}"
                    ));
                    v.push(format!(
                        "UPDATE payments SET order_id = {n} WHERE order_id = {o}"
                    ));
                }
                ("order_pk", v)
            }
            37..=38 => {
                // delete a parent (children stay orphaned or go too)
                let o = self.order();
                let mut v = vec![format!("DELETE FROM orders WHERE id = {o}")];
                if self.g.chance(0.5) {
                    v.push(format!("DELETE FROM order_items WHERE order_id = {o}"));
                }
                ("order_delete", v)
            }
            39..=45 => ("customer_update", vec![self.customer_update()]),
            46..=47 => {
                let id = Ids::fresh(&self.ids.customer);
                let region = opt!(self.g, 0.1, self.region().to_string());
                let referrer = opt!(self.g, 0.4, self.customer().to_string());
                let tier = opt!(self.g, 0.15, q(self.g.pick(TIERS)));
                let credit = opt!(self.g, 0.2, self.g.decimal(-50_000, 500_000));
                let s = format!(
                    "INSERT INTO customers (id, region_id, referrer_id, name, email, tier, flags, credit, birth, meta, signup_ts)
                     VALUES ({id}, {region}, {referrer}, {}, NULL, {tier}, {}, {credit}, {}, {}, {})",
                    self.g.name(),
                    self.g.flags(),
                    self.g.date(),
                    self.g.meta(),
                    self.g.ts6()
                );
                ("customer_insert", vec![s])
            }
            48 => {
                let c = self.customer();
                (
                    "customer_delete",
                    vec![format!("DELETE FROM customers WHERE id = {c}")],
                )
            }
            49 => {
                let c = self.customer();
                let n = Ids::fresh(&self.ids.customer);
                (
                    "customer_pk",
                    vec![format!("UPDATE customers SET id = {n} WHERE id = {c}")],
                )
            }
            50..=54 => ("unreferenced", vec![self.unreferenced()]),
            55..=58 => {
                let p = self.product();
                let s = match self.g.range(0, 3) {
                    0 => format!(
                        "UPDATE products SET price = {} WHERE id = {p}",
                        self.g.decimal(50, 99_999)
                    ),
                    1 => {
                        let cat = match self.g.pick(CATEGORIES) {
                            Some(c) => q(c),
                            None => "NULL".into(),
                        };
                        format!("UPDATE products SET category = {cat} WHERE id = {p}")
                    }
                    2 => format!("UPDATE products SET active = 1 - active WHERE id = {p}"),
                    _ => format!(
                        "UPDATE products SET name = {}, stock = {} WHERE id = {p}",
                        self.g.name(),
                        self.g.range(0, 500)
                    ),
                };
                ("product_update", vec![s])
            }
            59..=60 => {
                let p = if self.g.chance(0.2) {
                    Ids::fresh(&self.ids.product)
                } else {
                    self.product()
                };
                let cat = match self.g.pick(CATEGORIES) {
                    Some(c) => q(c),
                    None => "NULL".into(),
                };
                let s = format!(
                    "REPLACE INTO products (id, sku, name, category, price, weight, stock, active)
                     VALUES ({p}, 'SKU-{p:05}', {}, {cat}, {}, NULL, {}, {})",
                    self.g.name(),
                    self.g.decimal(50, 99_999),
                    self.g.range(0, 100),
                    if self.g.chance(0.8) { 1 } else { 0 }
                );
                ("product_replace", vec![s])
            }
            61..=64 => {
                let o = self.order().to_string();
                let o = opt!(self.g, 0.05, o);
                let row = self.payment_row(o);
                ("payment_insert", vec![format!("INSERT INTO payments (id, order_id, method, amount, status, paid_at) VALUES {row}")])
            }
            65..=67 => {
                let p = self.payment();
                let s = match self.g.range(0, 3) {
                    0 => format!(
                        "UPDATE payments SET amount = {} WHERE id = {p}",
                        self.g.decimal(100, 90_000)
                    ),
                    1 => format!(
                        "UPDATE payments SET method = {}, status = {} WHERE id = {p}",
                        q(self.g.pick(METHODS)),
                        q(self.g.pick(PAY_STATUS))
                    ),
                    2 => format!(
                        "UPDATE payments SET paid_at = {} WHERE id = {p}",
                        opt!(self.g, 0.4, self.g.ts6())
                    ),
                    _ => format!(
                        "UPDATE payments SET order_id = {} WHERE id = {p}",
                        self.order()
                    ),
                };
                ("payment_update", vec![s])
            }
            68..=69 => {
                let p = self.payment();
                (
                    "payment_delete",
                    vec![format!("DELETE FROM payments WHERE id = {p}")],
                )
            }
            70..=74 => ("events", self.events()),
            75..=79 => ("inventory", self.inventory()),
            80..=81 => ("region", self.region_op()),
            82..=84 => {
                let o = self.order();
                let s = if self.g.chance(0.5) {
                    format!(
                        "UPDATE orders o JOIN customers c ON c.id = o.customer_id
                         SET o.status = 'shipped', o.shipped_at = {}, c.credit = COALESCE(c.credit, 0) + 1.00
                         WHERE o.id BETWEEN {o} AND {}",
                        self.g.ts6(),
                        o + 3
                    )
                } else {
                    format!(
                        "UPDATE order_items i JOIN products p ON p.id = i.product_id
                         SET i.price = p.price WHERE i.order_id BETWEEN {o} AND {}",
                        o + 2
                    )
                };
                ("multi_update", vec![s])
            }
            85..=86 => {
                let o = self.order();
                let s = if self.g.chance(0.5) {
                    format!("DELETE o, i FROM orders o LEFT JOIN order_items i ON i.order_id = o.id WHERE o.id = {o}")
                } else {
                    format!(
                        "DELETE pay FROM payments pay JOIN orders o ON o.id = pay.order_id
                         WHERE o.status = 'cancelled' AND o.id BETWEEN {o} AND {}",
                        o + 10
                    )
                };
                ("multi_delete", vec![s])
            }
            87..=91 => ("bulk", self.bulk()),
            92..=95 => {
                // re-insert previously deleted parents with ON DUPLICATE KEY UPDATE (NULL <-> matched);
                // only seed ids: fresh ids belong to the allocator (concurrent writers)
                let o = self.g.range(1, self.ids.seed_orders);
                let s = format!(
                    "INSERT INTO orders (id, customer_id, status, created_at) VALUES ({o}, {}, 'new', {})
                     ON DUPLICATE KEY UPDATE status = VALUES(status)",
                    self.customer_opt(),
                    self.g.dt6()
                );
                ("order_upsert", vec![s])
            }
            _ => {
                let c = self.customer();
                let n = Ids::fresh(&self.ids.customer);
                // Insert a customer, reference it, then delete it again in the same txn.
                ("transient", vec![
                    format!("INSERT INTO customers (id, name, tier, region_id) VALUES ({n}, 'transient', 'gold', 1)"),
                    format!("UPDATE orders SET customer_id = {n} WHERE customer_id = {c}"),
                    format!("UPDATE orders SET customer_id = {c} WHERE customer_id = {n}"),
                    format!("DELETE FROM customers WHERE id = {n}"),
                ])
            }
        }
    }

    /// Operations on the FK-cascading tables (deletes / PK updates of parents cascade silently).
    fn fk_op(&mut self, k: i64) -> Vec<String> {
        // Any allocated group id for deletes / updates; only seeded ids are re-created by id.
        let gid = self.g.range(1, Ids::max(&self.ids.fk_group));
        let seed_gid = self.g.range(1, N_FK_GROUPS);
        let parents_hi = Ids::max(&self.ids.fk_parent) + 1;
        let pid = self.g.range(1, parents_hi);
        let pid2 = self.g.range(1, parents_hi);
        match k {
            0 | 1 => vec![format!("DELETE FROM fk_parents WHERE id = {pid}")],
            2 => vec![format!("DELETE FROM fk_groups WHERE id = {gid}")],
            3 => {
                let n = Ids::fresh(&self.ids.fk_parent);
                vec![format!("UPDATE fk_parents SET id = {n} WHERE id = {pid}")]
            }
            4 => {
                let n = Ids::fresh(&self.ids.fk_group);
                vec![format!("UPDATE fk_groups SET id = {n} WHERE id = {gid}")]
            }
            5 => {
                let n = Ids::fresh(&self.ids.fk_parent);
                let mut v = vec![
                    format!("INSERT IGNORE INTO fk_groups (id, name) VALUES ({seed_gid}, 'group {seed_gid}')"),
                    format!("INSERT INTO fk_parents (id, group_id, label) SELECT {n}, id, 'parent {n}' FROM fk_groups WHERE id = {gid}"),
                ];
                if self.g.chance(0.3) {
                    let m = Ids::fresh(&self.ids.fk_parent);
                    v.push(format!("INSERT INTO fk_parents (id, group_id, label) VALUES ({m}, NULL, 'orphan {m}')"));
                }
                v
            }
            6 => {
                let n = self.g.range(1, 3);
                (0..n)
                    .map(|_| {
                        let seq = Ids::fresh(&self.ids.fk_seq);
                        format!("INSERT INTO fk_children (parent_id, seq, qty) SELECT id, {seq}, {} FROM fk_parents WHERE id = {pid}", self.g.range(-2, 20))
                    })
                    .collect()
            }
            7 => match self.g.range(0, 2) {
                0 => vec![format!("UPDATE fk_children SET qty = qty + {} WHERE parent_id = {pid}", self.g.range(-3, 3))],
                1 => vec![format!(
                    "UPDATE fk_children ch JOIN fk_parents p ON p.id = {pid2} SET ch.parent_id = p.id WHERE ch.parent_id = {pid}"
                )],
                _ => vec![format!("DELETE FROM fk_children WHERE parent_id = {pid} ORDER BY seq LIMIT 1")],
            },
            8 => {
                let id = Ids::fresh(&self.ids.fk_note);
                match self.g.range(0, 2) {
                    0 => vec![format!("INSERT INTO fk_notes (id, parent_id, body) SELECT {id}, id, 'n{id}' FROM fk_parents WHERE id = {pid}")],
                    1 => vec![format!("UPDATE fk_notes n JOIN fk_parents p ON p.id = {pid2} SET n.parent_id = p.id WHERE n.parent_id = {pid} OR n.parent_id IS NULL")],
                    _ => vec![format!("DELETE FROM fk_notes WHERE parent_id = {pid}")],
                }
            }
            9 => {
                let c = self.customer();
                let seq = Ids::fresh(&self.ids.addr_seq);
                match self.g.range(0, 2) {
                    0 => vec![format!(
                        "INSERT INTO customer_addresses (customer_id, seq, city) SELECT id, {seq}, {} FROM customers WHERE id = {c}",
                        q(self.g.pick(CITIES))
                    )],
                    1 => vec![format!("UPDATE customer_addresses SET city = {} WHERE customer_id = {c}", q(self.g.pick(CITIES)))],
                    _ => vec![format!("DELETE FROM customer_addresses WHERE customer_id = {c} ORDER BY seq LIMIT 1")],
                }
            }
            _ => {
                // 2-level cascade in one statement plus a re-creation in the same transaction
                let n = Ids::fresh(&self.ids.fk_parent);
                let seq = Ids::fresh(&self.ids.fk_seq);
                vec![
                    format!("DELETE FROM fk_groups WHERE id = {seed_gid}"),
                    format!("INSERT INTO fk_groups (id, name) VALUES ({seed_gid}, 'reborn {seed_gid}')"),
                    format!("INSERT INTO fk_parents (id, group_id, label) VALUES ({n}, {seed_gid}, 'new {n}')"),
                    format!("INSERT INTO fk_children (parent_id, seq, qty) VALUES ({n}, {seq}, 1)"),
                ]
            }
        }
    }

    fn new_order(&mut self) -> Vec<String> {
        let id = Ids::fresh(&self.ids.order);
        let cust = self.customer_opt();
        let st = q(self.g.pick(ORDER_STATUS));
        let mut v = vec![format!(
            "INSERT INTO orders (id, customer_id, status, created_at, shipped_at, note) VALUES ({id}, {cust}, {st}, {}, NULL, {})",
            self.g.dt6(),
            opt!(self.g, 0.5, q("fresh"))
        )];
        let n = self.g.range(0, 4);
        if n > 0 {
            let rows: Vec<String> = (0..n).map(|_| self.item_row(id)).collect();
            v.push(format!(
                "INSERT INTO order_items (order_id, line_no, product_id, qty, price, discount) VALUES {}",
                rows.join(", ")
            ));
        }
        if self.g.chance(0.6) {
            let row = self.payment_row(id.to_string());
            v.push(format!(
                "INSERT INTO payments (id, order_id, method, amount, status, paid_at) VALUES {row}"
            ));
        }
        v
    }

    fn customer_update(&mut self) -> String {
        let c = self.customer();
        match self.g.range(0, 9) {
            8 => format!("UPDATE customers SET signup_ts = {} WHERE id = {c}", opt!(self.g, 0.3, self.g.ts6())),
            0 => format!("UPDATE customers SET region_id = {} WHERE id = {c}", opt!(self.g, 0.2, self.region().to_string())),
            1 => format!("UPDATE customers SET tier = {} WHERE id = {c}", opt!(self.g, 0.2, q(self.g.pick(TIERS)))),
            2 => format!("UPDATE customers SET name = UPPER(name) WHERE id = {c}"),
            3 => format!("UPDATE customers SET name = LOWER(name) WHERE id = {c}"),
            4 => format!("UPDATE customers SET referrer_id = {} WHERE id = {c}", opt!(self.g, 0.3, self.customer().to_string())),
            5 => format!("UPDATE customers SET credit = {} WHERE id = {c}", opt!(self.g, 0.2, self.g.decimal(-50_000, 500_000))),
            6 => format!("UPDATE customers SET flags = {} WHERE id = {c}", self.g.flags()),
            7 => format!(
                "UPDATE customers SET meta = JSON_SET(COALESCE(meta, '{{}}'), '$.lang', {}) WHERE id = {c}",
                q(self.g.pick(LANGS))
            ),
            _ => format!("UPDATE customers SET name = {}, email = {} WHERE id = {c}", self.g.name(), opt!(self.g, 0.3, q("new@example.com"))),
        }
    }

    /// An update touching only columns no view reads.
    pub fn unreferenced(&mut self) -> String {
        match self.g.range(0, 3) {
            0 => {
                let c = self.customer();
                format!(
                    "UPDATE customers SET last_seen_at = {} WHERE id BETWEEN {c} AND {}",
                    self.g.dt6(),
                    c + 5
                )
            }
            1 => {
                let o = self.order();
                format!(
                    "UPDATE orders SET note = {} WHERE id BETWEEN {o} AND {}",
                    q(&format!("note {}", self.g.range(0, 1_000_000))),
                    o + 5
                )
            }
            2 => {
                let p = self.product();
                format!(
                    "UPDATE products SET updated_at = {} WHERE id = {p}",
                    self.g.ts6()
                )
            }
            _ => format!(
                "UPDATE regions SET notes = {} WHERE id = {}",
                q(&format!("n{}", self.g.range(0, 9999))),
                self.region()
            ),
        }
    }

    fn events(&mut self) -> Vec<String> {
        let c = self.customer();
        match self.g.range(0, 3) {
            0 => {
                // duplicates on purpose (no PK)
                let n = self.g.range(1, 4);
                let amount = opt!(self.g, 0.2, self.g.decimal(0, 20_000));
                let kind = q(self.g.pick(KINDS));
                let at = self.g.dt0();
                let row = format!("({c}, {kind}, {amount}, {at})");
                vec![format!(
                    "INSERT INTO events_log (customer_id, kind, amount, happened_at) VALUES {}",
                    vec![row; n as usize].join(", ")
                )]
            }
            1 => vec![format!(
                "UPDATE events_log SET amount = COALESCE(amount, 0) + {} WHERE customer_id = {c} AND kind = {}",
                self.g.decimal(-1000, 9000),
                q(self.g.pick(KINDS))
            )],
            2 => vec![format!("DELETE FROM events_log WHERE customer_id = {c} LIMIT 1")],
            _ => vec![format!("UPDATE events_log SET customer_id = {} WHERE customer_id = {c} LIMIT 2", self.customer())],
        }
    }

    fn inventory(&mut self) -> Vec<String> {
        let r = self.region();
        let p = self.product();
        match self.g.range(0, 3) {
            0 => vec![format!(
                "INSERT INTO inventory (region_id, product_id, qty, reserved) VALUES ({r}, {p}, {}, 0)
                 ON DUPLICATE KEY UPDATE qty = qty + VALUES(qty)",
                self.g.range(1, 20)
            )],
            1 => vec![format!(
                "REPLACE INTO inventory (region_id, product_id, qty, reserved) VALUES ({r}, {p}, {}, {})",
                self.g.range(0, 100),
                self.g.range(0, 10)
            )],
            2 => vec![format!("UPDATE inventory SET reserved = reserved + 1 WHERE product_id = {p}")],
            _ => vec![format!("DELETE FROM inventory WHERE region_id = {r} AND product_id = {p}")],
        }
    }

    fn region_op(&mut self) -> Vec<String> {
        let r = self.region();
        match self.g.range(0, 2) {
            0 => vec![format!(
                "UPDATE regions SET name = {} WHERE id = {r}",
                opt!(self.g, 0.2, q(self.g.pick(REGION_NAMES)))
            )],
            1 => vec![format!("DELETE FROM regions WHERE id = {r}")],
            _ => vec![format!(
                "REPLACE INTO regions (id, name, country, tax_rate) VALUES ({r}, {}, 'DE', {})",
                q(self.g.pick(REGION_NAMES)),
                format!("0.{:03}", self.g.range(0, 250))
            )],
        }
    }

    fn bulk(&mut self) -> Vec<String> {
        let o = self.order();
        match self.g.range(0, 4) {
            0 => vec![format!(
                "UPDATE order_items SET price = price + 0.01 WHERE order_id BETWEEN {o} AND {}",
                o + 15
            )],
            1 => vec![format!(
                "UPDATE orders SET status = 'paid' WHERE id BETWEEN {o} AND {} AND status = 'new'",
                o + 10
            )],
            2 => vec![format!(
                "DELETE FROM payments WHERE order_id BETWEEN {o} AND {} AND status = 'failed'",
                o + 8
            )],
            3 => {
                // big order: one parent + many lines in one statement
                let id = Ids::fresh(&self.ids.order);
                let n = self.g.range(10, 30);
                let rows: Vec<String> = (0..n).map(|_| self.item_row(id)).collect();
                vec![
                    format!("INSERT INTO orders (id, customer_id, status, created_at) VALUES ({id}, {}, 'paid', {})", self.customer_opt(), self.g.dt6()),
                    format!("INSERT INTO order_items (order_id, line_no, product_id, qty, price, discount) VALUES {}", rows.join(", ")),
                ]
            }
            _ => vec![format!(
                "UPDATE customers SET credit = COALESCE(credit, 0) - 1 WHERE region_id = {}",
                self.region()
            )],
        }
    }

    pub fn stats_line(&self) -> String {
        self.stats
            .iter()
            .map(|(k, v)| format!("{k}={v}"))
            .collect::<Vec<_>>()
            .join(" ")
    }
}

// ---------------------------------------------------------------------------------------------
// Execution
// ---------------------------------------------------------------------------------------------

/// The harness's one retry predicate: deadlock and lock-wait timeouts are retried, a duplicate
/// key only for transactions that delete a row and re-create it by the same key (`duplicate_ok`,
/// MySQL 26.x with DDL in the schema), and anything the product's classifier calls transient.
pub fn txn_retryable(e: &anyhow::Error, duplicate_ok: bool) -> bool {
    matches!(server_code(e), Some(1213 | 1205))
        || (duplicate_ok && server_code(e) == Some(1062))
        || super::is_transient(e)
}

/// Whether `e` says the session is gone: the codes a server ends a session with, or a transient
/// failure that carries no server answer at all (the socket closed under the statement).
fn session_lost(e: &anyhow::Error) -> bool {
    match server_code(e) {
        Some(code) => matches!(code, 1053 | 1927 | 2006 | 2013 | 3169 | 4031),
        None => super::is_transient(e),
    }
}

/// Replaces a dead session by a new one to the same server, waiting while the server is down (the
/// soak's source pause stops its container). `Conn::reset` cannot: it sends `COM_RESET_CONNECTION`
/// over the very socket that is closed.
async fn reconnect(conn: &mut Conn) -> Result<()> {
    let opts = conn.opts().clone();
    let fresh = std::sync::Mutex::new(None);
    super::wait_until(
        "the server to accept a new session",
        super::t_catchup(),
        || async {
            match Conn::new(opts.clone()).await {
                Ok(c) => {
                    *fresh.lock().unwrap() = Some(c);
                    Ok(true)
                }
                Err(e) => {
                    let e = anyhow::Error::from(e);
                    if super::is_transient(&e) {
                        Ok(false)
                    } else {
                        Err(e)
                    }
                }
            }
        },
    )
    .await?;
    let fresh = fresh.into_inner().unwrap();
    *conn = fresh.context("reconnect: the wait ended without a session")?;
    Ok(())
}

/// Runs one transaction, retrying the whole transaction on deadlock / lock wait timeout, and on
/// a duplicate key for transactions that delete a row and re-create it by the same primary key
/// (`retry_duplicate`): MySQL 26.x checks and cascades foreign keys in the SQL layer
/// (`innodb_native_foreign_keys=OFF`), and while DDL runs in the same schema (the engine's
/// probe views and shadow tables during its builds) the re-INSERT can fail with ERROR 1062
/// although the same transaction just deleted the row. Reproduced with two writers replaying
/// the fk ops and a third session creating and dropping views and tables: 19 and 2 errors in
/// 3,000 transactions on 26.7 (durable / local settings), none without the DDL, none on 8.4.
/// A session that dies under the transaction (a server restart) is replaced ([`reconnect`]) and the
/// transaction runs again. Its outcome was open: if the commit landed and only its answer was lost,
/// the re-run meets its own rows, so a duplicate key after a lost session means it is done.
/// A batch in XA form (see [`xa_branch`]) skips this loop and goes to [`run_xa_txn`].
pub async fn run_txn(conn: &mut Conn, t: &Txn) -> Result<()> {
    if let Some(xid) = xa_branch(t) {
        return run_xa_txn(conn, t, xid).await;
    }
    let mut attempt = 0;
    let mut lost = false;
    loop {
        attempt += 1;
        let res: Result<()> = async {
            if t.stmts.len() == 1 && !t.rollback {
                return exec(conn, &t.stmts[0]).await;
            }
            exec(conn, "START TRANSACTION").await?;
            for s in &t.stmts {
                exec(conn, s).await?;
            }
            exec(conn, if t.rollback { "ROLLBACK" } else { "COMMIT" }).await
        }
        .await;
        match res {
            Ok(()) => return Ok(()),
            Err(e) if session_lost(&e) && attempt < 30 => {
                reconnect(conn).await.with_context(|| {
                    format!("transaction '{}' lost its session: {e:#}", t.label)
                })?;
                lost = true;
            }
            Err(e) => {
                let _ = conn.query_drop("ROLLBACK").await;
                if lost && server_code(&e) == Some(1062) {
                    return Ok(());
                }
                if txn_retryable(&e, t.retry_duplicate) && attempt < 30 {
                    tokio::time::sleep(Duration::from_millis(5 * attempt)).await;
                    continue;
                }
                return Err(e).with_context(|| {
                    format!("transaction '{}' failed (attempt {attempt})", t.label)
                });
            }
        }
    }
}

// ---------------------------------------------------------------------------------------------
// XA branches (soak S1.6, Q1)
// ---------------------------------------------------------------------------------------------

/// Every retry of an XA branch that the server had rolled back (deadlock, restart, killed
/// mid-branch): the report's `xa_rolled_back_retries` line reads it (`tests/soak.rs`). Process
/// scope because `run_txn` carries no run state — the soak binary runs one scenario at a time.
pub static XA_ROLLED_BACK_RETRIES: AtomicU64 = AtomicU64::new(0);

/// Whether `t` is an XA branch — first statement `XA START '<xid>'`, last statement resolving
/// that same xid (`XA COMMIT` / `XA ROLLBACK`, optionally `ONE PHASE`) — returning its xid. Such
/// a batch runs statement-for-statement like the single-statement fast path (wrapping a branch
/// in `START TRANSACTION` is ERROR 1399), but as *one unit*: [`run_xa_txn`] retries the whole
/// branch when the server rolls it back, which per-statement batches could never do.
fn xa_branch(t: &Txn) -> Option<&str> {
    if t.rollback || t.stmts.len() < 3 {
        return None;
    }
    let xid = quoted_xid(t.stmts.first()?, "XA START ")?;
    let last = t.stmts.last()?;
    for prefix in ["XA COMMIT ", "XA ROLLBACK "] {
        if quoted_xid(last, prefix) == Some(xid) {
            return Some(xid);
        }
    }
    None
}

/// The `'<xid>'` of a statement that starts with `prefix` (ignoring leading whitespace), when the
/// prefix and a quoted value follow it.
fn quoted_xid<'a>(s: &'a str, prefix: &str) -> Option<&'a str> {
    s.trim_start()
        .strip_prefix(prefix)?
        .strip_prefix('\'')?
        .split('\'')
        .next()
}

/// Whether the branch's last statement commits (rather than rolls back) the branch.
fn xa_commits(t: &Txn) -> bool {
    t.stmts
        .last()
        .is_some_and(|s| s.trim_start().starts_with("XA COMMIT"))
}

/// One XA branch, retried as a whole while the server keeps rolling it back: an XA branch is
/// rolled back invisibly under the session (deadlock detection answers the *next* XA statement
/// with `XA_RBDEADLOCK`, and a server restart under an open branch loses it), which is how the
/// 30-minute smoke died at +852 s (`ERROR 1614 (XA102): XA_RBDEADLOCK` on attempt 2 — the retry
/// loop below is what "attempt" means here). The decision to retry is by server code only
/// ([`server_code`], never message text): `1213`/`1205` (deadlock, lock wait — the branch
/// survives but its work is gone), `1402` (unknown XID — the branch is not there), `1613`/`1614`
/// (the server rolled the branch back), the `1399` (XAER_RMFAIL) that follows them when the
/// next XA statement meets the lost state, `1440` (XAER_DUPID — the id is held by a PREPARED
/// branch, #575) and `1317` (query interrupted, a chaos KILL landing mid-branch); a session
/// that died under the branch is replaced first ([`reconnect`]). Anything else is fatal, as
/// before. Before every re-run [`xa_kill_branch`] drops any branch of the *attempt's own* xid
/// in any state, and the
/// re-run draws a **fresh id** (#575): a failed attempt can leave its branch PREPARED on the
/// server (a crash between `XA PREPARE` and its resolve keeps the branch over the session and
/// over the restart), and `XA START` under that id answers `XAER_DUPID` before any statement
/// runs — exactly how the pinned cascade seeds died in the paced writer on #575. The batch
/// counts as *done* without a re-run only when the kill found no branch and the failing
/// statement was the commit: for the two-phase shape `PREPARE` was acknowledged, so a branch
/// that is gone was committed (only this harness ever resolves a prepared branch, and a prepared
/// branch does not vanish on its own). `ONE PHASE` commits without an acknowledged prepare, so
/// nothing tells a lost answer from a lost commit: it runs again. Its rows are upserts, and a
/// view follows the source whichever of the two it was.
async fn run_xa_txn(conn: &mut Conn, t: &Txn, xid: &str) -> Result<()> {
    let last = t.stmts.len() - 1;
    let two_phase_commit = xa_commits(t) && !t.stmts[last].contains("ONE PHASE");
    let mut attempt = 0;
    loop {
        attempt += 1;
        // #575: attempt 1 runs under the id the batch drew, every retry under a fresh one
        // (see [`fresh_xa_xid`]) — the previous attempt's id may sit on the server as a
        // PREPARED branch the kill below could not reach, and re-running under it would die
        // on `XA START` with XAER_DUPID. The statements carry the id inside their quotes, so
        // a retry re-renders them with its own.
        let cur = if attempt == 1 {
            xid.to_string()
        } else {
            fresh_xa_xid(xid)
        };
        let stmts: Vec<String> = if cur == xid {
            t.stmts.clone()
        } else {
            let (from, to) = (format!("'{xid}'"), format!("'{cur}'"));
            t.stmts.iter().map(|s| s.replace(&from, &to)).collect()
        };
        let mut at = 0usize;
        let res: Result<()> = async {
            for (i, s) in stmts.iter().enumerate() {
                at = i;
                exec(conn, s).await?;
            }
            Ok(())
        }
        .await;
        match res {
            Ok(()) => return Ok(()),
            Err(e) => {
                let lost = session_lost(&e);
                // `1440` (XAER_DUPID, #575) is retryable because the kill below resolves the
                // branch that collided with the id (a crashed attempt's leftover, or the rare
                // external one) and the re-run draws a fresh id; `1317` (query interrupted) is
                // the KILL a chaos run drives into a branch mid-statement, whose branch the
                // same kill resolves.
                let retryable = lost
                    || matches!(
                        server_code(&e),
                        Some(1213 | 1205 | 1399 | 1402 | 1613 | 1614 | 1440 | 1317)
                    );
                if !retryable || attempt >= 30 {
                    return Err(e).with_context(|| {
                        format!("transaction '{}' failed (attempt {attempt})", t.label)
                    });
                }
                XA_ROLLED_BACK_RETRIES.fetch_add(1, Ordering::Relaxed);
                // The kill needs a live session: "no such branch" may only come from a server that
                // answered, or a prepared branch would read as committed and stay behind.
                if lost {
                    reconnect(conn).await.context("xa recovery")?;
                }
                let present = loop {
                    match xa_kill_branch(conn, &cur).await {
                        Ok(present) => break present,
                        Err(_) if attempt < 30 => {
                            attempt += 1;
                            reconnect(conn).await.context("xa recovery")?;
                        }
                        Err(e) => {
                            return Err(e).with_context(|| {
                                format!("transaction '{}' failed (attempt {attempt})", t.label)
                            })
                        }
                    }
                };
                let committed = at == last && !present && two_phase_commit;
                if committed {
                    return Ok(());
                }
                tokio::time::sleep(Duration::from_millis(5 * attempt)).await;
            }
        }
    }
}

/// The fresh ids the retry attempts of [`run_xa_txn`] draw (#575): the counter is process-wide,
/// so no attempt of any writer ever meets another attempt's id either. The token rides on the id
/// of the attempt it replaces, so a branch under one of these ids still carries the scenario's
/// own prefix (the `soak-<pid>-<nonce>-` of [`super::soakwork::SoakIds::xa_prefix`]) and the
/// crash sweep of [`sweep_prepared_xa_branches`] still owns it.
static XA_RETRY_SEQ: AtomicU64 = AtomicU64::new(1);

fn fresh_xa_xid(base: &str) -> String {
    format!("{base}-r{}", XA_RETRY_SEQ.fetch_add(1, Ordering::Relaxed))
}

/// Drops any branch of `xid` in any state (ACTIVE on this session, IDLE after `XA END`, or
/// PREPARED — `XA ROLLBACK` is allowed on all three), and answers whether one was there. A
/// branch under the attempt's own xid was put there by that attempt (and since #575 no re-run
/// ever draws an id again, so a branch under the id a *failed* attempt used is either this
/// batch's leftover, which this kill resolves, or an inert remnant no re-run will meet), so
/// killing it keeps the F5/D5 rule "no branch is ever left prepared" true across the retry and
/// makes the re-run apply the branch exactly once. Expected refusals
/// (1402 unknown XID, 1399 wrong state) just mean "not there in that state"; the pair of
/// statements covers every state by construction, so no `XA RECOVER` (and its
/// `XA_RECOVER_ADMIN` privilege) is needed. `Err` is a session that died: no answer either way.
async fn xa_kill_branch(conn: &mut Conn, xid: &str) -> Result<bool> {
    // `XA END` first: an ACTIVE branch accepts it and becomes IDLE, where the rollback reaches
    // it; from there 1399/1402 are the expected "nothing to end" answers.
    let mut there = false;
    for stmt in [format!("XA END '{xid}'"), format!("XA ROLLBACK '{xid}'")] {
        match exec(conn, &stmt).await {
            Ok(()) => there = true,
            Err(e) if session_lost(&e) => return Err(e),
            Err(_) => {}
        }
    }
    Ok(there)
}

/// Whether `e` is the server refusing [`XA_RECOVER_STMT`] to this account. The codes are measured,
/// not guessed (`tmp/lv-worker-fix-575-gate-probe.sh`, on the grid's own pinned images with this
/// repo's `docker/initdb` mounted): with `XA_RECOVER_ADMIN` revoked from `lv`, MySQL 8.0.46, 8.4.13
/// and 26.10.0 all answer `XA RECOVER` with `ERROR 1401 (XAE03): XAER_RMERR` — the XA layer's own
/// refusal, not the generic `1227` privilege error — while revoking `SUPER` changes nothing. `1227`
/// and `1044` stay in the set because that is how a server refuses a privilege outside the XA
/// layer, and MariaDB (whose answer to the same revocations was to keep answering: see
/// `soak_xa_recover_privilege_is_provisioned`) has no XA-layer wrapper.
///
/// Narrow on purpose: this is asked only of the error of this one statement, on a session that
/// never opened a branch, which is the only situation where `XAER_RMERR` here can mean "not for
/// you". Anywhere else 1401 is a real branch error and stays an `Err`.
fn xa_recover_refused(e: &anyhow::Error) -> bool {
    matches!(server_code(e), Some(1227 | 1044 | 1401))
}

/// `XA RECOVER` with `CONVERT XID` is deliberately not used: that clause turns the data column
/// into hex digits (the prefix test below would compare ASCII against hex and clear nothing), and
/// MariaDB does not parse the clause at all (`ERROR 1064`, measured). `SUPER` is not needed for
/// either form — revoking it left both answering.
///
/// Public because a leg that asks the same statement must ask the *same string*: the sweep and
/// `soak_xa_retry_survives_a_branch_its_session_still_holds` read the same table, and two literals
/// drift the moment one of them gains a clause.
pub const XA_RECOVER_STMT: &str = "XA RECOVER";

/// Whether `conn`'s server answers `XA RECOVER` at all. MySQL from 8.0.29 gates it on the dynamic
/// `XA_RECOVER_ADMIN` — the refusal it gives is [`xa_recover_refused`]'s set, whose common case is
/// `1401/XAER_RMERR`, not `1227` — and lv holds that privilege because its **global**
/// `GRANT ALL PRIVILEGES ON *.*` (`docker/initdb/01-lazyview.sql`, mirrored by
/// `scripts/test-servers.sh`) carries the dynamic list too: `SHOW GRANTS` prints it verbatim and
/// `soak_xa_recover_privilege_is_provisioned` pins that line, so a refusal here means the run is
/// dialing an account that is not the one the grid provisions. A session that died is an `Err`;
/// "no" is only a refusal of the statement itself.
pub async fn xa_recover_supported(conn: &mut Conn) -> Result<bool> {
    match conn.query::<mysql_async::Row, _>(XA_RECOVER_STMT).await {
        Ok(_) => Ok(true),
        Err(e) => {
            let e = anyhow::Error::from(e);
            if xa_recover_refused(&e) {
                Ok(false)
            } else {
                Err(e).context(format!("xa_recover_supported: {XA_RECOVER_STMT}"))
            }
        }
    }
}

/// Whether the "rows came back, none was ours" sample has been printed: the row-shape problem is
/// systematic (a whole family answers differently), so the harness says it once per process instead
/// of once per writer start on a server where other flows' branches are the norm.
static XA_SWEEP_SAMPLED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// What one [`sweep_prepared_xa_branches`] pass actually did, so a caller can **observe** the
/// cleanup instead of inferring it from an id that happens to be free — the difference between
/// "the sweep resolved the remnant" and "the sweep never got there", which an id probe cannot see.
/// `listed` counts the branches under our prefix the server named; `cleared` counts the ones this
/// pass resolved (a branch crash recovery had already resolved counts: it holds nothing). A pass
/// that listed 1 and cleared 0 is a sweep that ran and could not resolve — the case an assertion
/// on the free id alone would have read as a pass.
#[derive(Clone, Copy, Debug, Default)]
pub struct XaSweep {
    pub listed: usize,
    pub cleared: usize,
    /// `XA RECOVER` was refused for want of the privilege: nothing was listed and the writers run
    /// uncleared (the function prints the visible SKIP line for exactly this case).
    pub refused: bool,
}

impl XaSweep {
    /// One line for the test log, naming the prefix it worked on.
    pub fn summary(&self, prefix: &str) -> String {
        if self.refused {
            format!("{XA_RECOVER_STMT} refused: nothing listed under '{prefix}%'")
        } else {
            format!(
                "listed {} '{prefix}%' branch(es), cleared {}",
                self.listed, self.cleared
            )
        }
    }
}

/// Clears the PREPARED branches whose id starts with `prefix` off the server (the #575 crash
/// cleanup, run at every paced-writer start): a writer a chaos crash caught between
/// `XA PREPARE` and its resolve leaves its branch behind, and the server keeps a PREPARED
/// branch over the session *and* over a restart — nothing else ever names it. Such a remnant
/// is inert (the ids are never re-drawn: [`fresh_xa_xid`] and the run-unique
/// `soak-<pid>-<nonce>-` prefix), but it sits in the server's recovered-branch table for the
/// rest of its life, so the writer clears the ones its own run left. The sweep is scoped to
/// the prefix on purpose: a live branch of a concurrent scenario carries a different prefix,
/// and resolving it would turn that writer's `XA COMMIT` into a not-there answer its
/// committed-inference must never meet.
///
/// `XA ROLLBACK` reaches every state a remnant can sit in: a branch crash recovery already
/// resolved answers it `1397/XAER_NOTA` and holds nothing, so there is nothing else to clear —
/// there is no second statement to try (`XA FORGET` is answered `ERROR 1064` by both families,
/// measured on 8.0.46 and 10.11.20, so it is not sent).
/// Reports [`refused`](XaSweep::refused) (after a visible SKIP line on stderr, so the leg that did
/// not run reads as one) when the server refuses `XA RECOVER` for want of the privilege: the
/// writers then run uncleared, which cannot hurt them, and the test that pins this sweep skips on
/// the same answer through [`xa_recover_supported`] — while the leg that pins the privilege,
/// `soak_xa_recover_privilege_is_provisioned`, fails by name in the same run, and the CI step's
/// `LAZYVIEW_TEST_STRICT=soak_xa_` refuses the skip (both directions proven by
/// `tmp/lv-worker-fix-575-redpriv-live.sh`).
pub async fn sweep_prepared_xa_branches(conn: &mut Conn, prefix: &str) -> Result<XaSweep> {
    let found = match conn.query::<mysql_async::Row, _>(XA_RECOVER_STMT).await {
        Ok(r) => r,
        Err(e) => {
            let e = anyhow::Error::from(e);
            if xa_recover_refused(&e) {
                use std::io::Write as _;
                let _ = writeln!(
                    std::io::stderr(),
                    "SKIP xa_sweep: {XA_RECOVER_STMT} is refused for this account ({e:#}): it does \
                     not hold the privilege that gates the statement, so the sweep has no way to \
                     list the branches (this is not the account the grid provisions — \
                     soak_xa_recover_privilege_is_provisioned names what is missing)"
                );
                return Ok(XaSweep {
                    refused: true,
                    ..Default::default()
                });
            }
            return Err(e).context(format!("sweep: {XA_RECOVER_STMT}"));
        }
    };
    let mut rep = XaSweep::default();
    // The first reason a branch of ours would not resolve, kept for the log line: "listed 1,
    // cleared 0" without a reason is a dead end a reader cannot follow.
    let mut first_err: Option<String> = None;
    // And the shape of a row we did NOT take, in the driver's own words. `listed 0` beside a
    // non-empty table is the row-shape case, and this leg paid two rounds for reasoning about it
    // from a manual instead of printing it: the CLI shows both families' `XA RECOVER` identically
    // (`1 23 0 lv575-probe-…`), which made a value-type difference look like the obvious answer.
    // It was not — the branch was not in the table at all, because the fixture's session had not
    // ended (see soak.rs). The sample is what turns the next such guess into a log line.
    let mut rows_seen = 0usize;
    let mut sample: Option<String> = None;
    for row in found {
        rows_seen += 1;
        let raw = |i: usize| match row.get::<mysql_async::Value, _>(i) {
            Some(mysql_async::Value::Bytes(b)) => format!("Bytes({})", String::from_utf8_lossy(&b)),
            Some(mysql_async::Value::Int(v)) => format!("Int({v})"),
            Some(mysql_async::Value::UInt(v)) => format!("UInt({v})"),
            // What this driver actually hands back matters more than what the CLI prints: text
            // columns arrive as `Bytes`, and there is no `String` variant to match (a draft that
            // assumed one failed to compile, which is how I learned the row shape was not my
            // `String`-vs-`Bytes` guess at all — see the fixture's comment in soak.rs).
            Some(v) => format!("{v:?}"),
            None => "NULL".to_string(),
        };
        macro_rules! skip {
            () => {{
                if sample.is_none() {
                    sample = Some((0..4).map(raw).collect::<Vec<_>>().join(" | "));
                }
                continue;
            }};
        }
        let num = |i: usize| -> Option<i64> {
            match row.get::<mysql_async::Value, _>(i)? {
                mysql_async::Value::Int(v) => Some(v),
                mysql_async::Value::UInt(v) => Some(v as i64),
                // Tolerant on purpose: this driver carries text columns as `Bytes`, so a server
                // that answers the count columns as text names the same branch. `skip!` above
                // would have shown the text in the log either way.
                mysql_async::Value::Bytes(b) => String::from_utf8_lossy(&b).parse().ok(),
                _ => None,
            }
        };
        let (Some(format_id), Some(gtrid_len), Some(bqual_len)) = (num(0), num(1), num(2)) else {
            skip!()
        };
        // The data column: `Bytes`, which is how this driver carries both families' answer (the
        // CLI prints MySQL's varbinary and MariaDB's string column identically; the driver has no
        // string variant to tell them apart). A branch MariaDB has not detached yet never reaches
        // this line at all — it is not in the table, which is the fixture's problem, not the
        // predicate's (see `soak_xa_writer_start_sweeps_prepared_remnants`).
        let data = match row.get::<mysql_async::Value, _>(3) {
            Some(mysql_async::Value::Bytes(b)) => b,
            _ => skip!(),
        };
        // Ours only when it is the branch this harness draws: a bare gtrid (no branch
        // qualifier), the formatID the string form of `XA START` gives it (1), the whole id
        // counted by gtrid_length, text (every id we draw is ASCII), and under our own prefix.
        // Anything else belongs to another flow and is left exactly as it is.
        if bqual_len != 0 || gtrid_len < 0 || data.len() as i64 != gtrid_len || format_id != 1 {
            skip!()
        }
        if !data.starts_with(prefix.as_bytes()) {
            skip!()
        }
        rep.listed += 1;
        // The same string form that created it (`XA START '<id>'`, the shape of
        // [`xa_kill_branch`] and `tests/xa.rs`), which both families answer; a hex literal is
        // MySQL dialect and there is no reason to reach for it. A branch crash recovery already
        // resolved answers `1397/XAER_NOTA`: it holds nothing, so the id is free and the sweep has
        // done its job. Any other answer leaves the branch exactly as it found it — and is
        // reported, because a sweep that listed 1 and cleared 0 is the case a free-id probe reads
        // as a pass.
        let Ok(id) = std::str::from_utf8(&data) else {
            first_err.get_or_insert_with(|| "the branch id is not UTF-8".to_string());
            continue;
        };
        match exec(conn, &format!("XA ROLLBACK '{id}'")).await {
            Ok(()) => rep.cleared += 1,
            Err(e) if matches!(server_code(&e), Some(1397)) => rep.cleared += 1,
            Err(e) => {
                if first_err.is_none() {
                    first_err = Some(format!("XA ROLLBACK '{id}': {e:#}"));
                }
            }
        }
    }
    use std::io::Write as _;
    if rep.listed > 0 {
        let _ = writeln!(
            std::io::stderr(),
            "[harness] xa sweep: {}{}",
            rep.summary(prefix),
            match &first_err {
                Some(e) if rep.cleared < rep.listed => format!(" (first refusal: {e})"),
                _ => String::new(),
            }
        );
    } else if rows_seen > 0 && !XA_SWEEP_SAMPLED.swap(true, std::sync::atomic::Ordering::Relaxed) {
        // Rows came back and we took none: the row-shape case. Once per process — on a shared
        // server other flows' branches are the norm, so the systematic problem is worth one
        // sentence with the driver's own value types in it, not a line per writer start.
        let _ = writeln!(
            std::io::stderr(),
            "[harness] xa sweep: {XA_RECOVER_STMT} answered {rows_seen} row(s) and none was ours; \
             first row was [{}]",
            sample.unwrap_or_default()
        );
    }
    Ok(rep)
}

/// Runs `n` batches from `wl` on `conn`; returns the number of transactions executed.
pub async fn run_batches(conn: &mut Conn, wl: &mut Workload, n: usize) -> Result<usize> {
    let mut txns = 0;
    for _ in 0..n {
        for t in wl.next_batch() {
            run_txn(conn, &t).await?;
            txns += 1;
        }
    }
    Ok(txns)
}

/// Runs `writers` concurrent writer tasks (each with its own connection and derived seed),
/// `batches_each` batches per writer. Returns total transactions.
pub async fn run_concurrent(
    db: &Db,
    ids: Arc<Ids>,
    seed: u64,
    writers: usize,
    batches_each: usize,
) -> Result<usize> {
    let mut handles = Vec::new();
    for w in 0..writers {
        let db = db.clone();
        let ids = ids.clone();
        handles.push(tokio::spawn(async move {
            let mut c = db.conn().await?;
            let mut wl = Workload::new(super::derive_seed(seed, &format!("writer{w}")), ids);
            let n = run_batches(&mut c, &mut wl, batches_each)
                .await
                .with_context(|| format!("writer {w}"))?;
            c.disconnect().await.ok();
            Ok::<usize, anyhow::Error>(n)
        }));
    }
    let mut total = 0;
    for h in handles {
        match h.await {
            Ok(r) => total += r?,
            Err(e) => bail!("writer task panicked: {e}"),
        }
    }
    Ok(total)
}

/// Runs `writers` concurrent writers until `stop` turns true. Returns total transactions.
pub async fn run_until_stopped(
    db: &Db,
    ids: Arc<Ids>,
    seed: u64,
    writers: usize,
    stop: tokio::sync::watch::Receiver<bool>,
) -> Result<usize> {
    let mut handles = Vec::new();
    for w in 0..writers {
        let db = db.clone();
        let ids = ids.clone();
        let stop = stop.clone();
        handles.push(tokio::spawn(async move {
            let mut c = db.conn().await?;
            let mut wl = Workload::new(super::derive_seed(seed, &format!("bg{w}")), ids);
            let mut n = 0;
            while !*stop.borrow() {
                n += run_batches(&mut c, &mut wl, 1)
                    .await
                    .with_context(|| format!("background writer {w}"))?;
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
            c.disconnect().await.ok();
            Ok::<usize, anyhow::Error>(n)
        }));
    }
    let mut total = 0;
    for h in handles {
        match h.await {
            Ok(r) => total += r?,
            Err(e) => bail!("writer task panicked: {e}"),
        }
    }
    Ok(total)
}

// ---------------------------------------------------------------------------------------------
// The neutral trio — the corpus a PostgreSQL source writes (issue #57, PR S5a)
// ---------------------------------------------------------------------------------------------

/// The three neutral tables a live corpus writes when it does not need the e-commerce schema:
/// `entities` the parent, `items` and `links` its `ON DELETE CASCADE` children. The names are the
/// owner's rule (PR1: neutral names, nothing that reads like a customer's domain), and they are the
/// same three [`super::benchwork`]'s throughput shapes drive, so ONE view set describes a workload on
/// either side of the family seam: the suites over a PostgreSQL source (PR S5b) and the bench shapes
/// over a MySQL-family one read the same tables.
///
/// The DDL is each family's own (types and quoting differ), so this file holds the PostgreSQL
/// spelling next to these names and [`super::benchwork::ddl`] holds the MySQL one. What must not
/// drift between the two is the SHAPE — the three names, the column names, the two cascades — and
/// `tests/pgsrc_harness.rs::pgsrc_harness_run_batches_writes_the_neutral_trio` is what pins it: every
/// column this list declares has to appear in the MySQL DDL text of the same table.
pub const NEUTRAL_TABLES: [&str; 3] = ["entities", "items", "links"];

/// The trio's column names in declaration order — the list a view's `SELECT` may read on either
/// family, and the list the harness pins the server's own columns against.
pub const NEUTRAL_COLUMNS: [(&str, &[&str]); 3] = [
    ("entities", &["id", "name", "region", "score"]),
    ("items", &["id", "entity_id", "cat", "price", "qty", "note"]),
    ("links", &["id", "entity_id", "item_id", "kind"]),
];

/// The value pools the trio draws from. Deliberately ASCII and quote-free: the statements are
/// portable text both families' servers run verbatim, and a quote would need a spelling difference
/// the corpus has no reason to carry.
const TRIO_CATS: [&str; 8] = ["c0", "c1", "c2", "c3", "c4", "c5", "c6", "c7"];
const TRIO_REGIONS: [&str; 6] = ["r1", "r2", "r3", "r4", "r5", "r6"];
const TRIO_KINDS: [&str; 4] = ["k1", "k2", "k3", "k4"];
const TRIO_NOTES: [&str; 4] = ["new", "held", "sent", "x"];

/// The trio's DDL for a PostgreSQL source, schema-qualified: the same columns as
/// [`super::benchwork::ddl`]'s MySQL text (`DECIMAL(10,2)` → `numeric(10,2)`, `TINYINT`/`INT` →
/// `integer`/`bigint`, nothing else changes) and the same two cascades — deleting an `entities` row
/// takes its `items` and their `links`; deleting an `items` row takes its `links`. A PostgreSQL
/// server logs those cascades as rows of its own in the stream
/// (`SourceCaps::cascades_logged`, `src/source/postgres/mod.rs`), which is one reason the corpus
/// writes through cascades rather than only beside them.
///
/// `REPLICA IDENTITY FULL` is NOT in here: a table's identity is the source harness's business
/// ([`super::pgsrc::Fixture`] sets it on every table it creates, and a self-test reads it back off
/// the server), not the workload's.
pub fn neutral_ddl_pg(schema: &str) -> Vec<String> {
    let s = super::pg::qid(schema);
    vec![
        format!(
            "CREATE TABLE {s}.entities (id bigint PRIMARY KEY, name varchar(24) NOT NULL, \
             region varchar(6) NOT NULL, score integer NOT NULL DEFAULT 0)"
        ),
        format!(
            "CREATE TABLE {s}.items (id bigint PRIMARY KEY, entity_id bigint NOT NULL, \
             cat varchar(4) NOT NULL, price numeric(10,2) NOT NULL, qty integer NOT NULL, \
             note varchar(24) NULL, \
             CONSTRAINT lv_items_entity FOREIGN KEY (entity_id) \
             REFERENCES {s}.entities (id) ON DELETE CASCADE)"
        ),
        format!(
            "CREATE TABLE {s}.links (id bigint PRIMARY KEY, entity_id bigint NOT NULL, \
             item_id bigint NOT NULL, kind varchar(6) NOT NULL, \
             CONSTRAINT lv_links_entity FOREIGN KEY (entity_id) \
             REFERENCES {s}.entities (id) ON DELETE CASCADE, \
             CONSTRAINT lv_links_item FOREIGN KEY (item_id) \
             REFERENCES {s}.items (id) ON DELETE CASCADE)"
        ),
    ]
}

/// What the trio holds after a round: the generator's own bookkeeping, which a suite compares with
/// the server's counts. `i64` because that is what `count(*)` answers on either side.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NeutralCounts {
    pub entities: i64,
    pub items: i64,
    pub links: i64,
}

/// One round's write: the statements, in the order they must run, and what they are worth.
pub struct NeutralBatch {
    /// The round's statements, WITHOUT any `BEGIN`/`COMMIT`: the caller wraps them in one
    /// transaction, because for a PostgreSQL source the transaction boundary is what the stream's
    /// `Begin`/`Commit` records carry — a corpus that wrote each statement in its own transaction
    /// would be exercising a shape no engine ever sees.
    pub stmts: Vec<String>,
    /// The row-level operations the round performs, cascade rows included (the number a suite prints
    /// as its write budget, and the number of rows the stream then has to carry).
    pub row_ops: usize,
    /// What the three tables hold after the round.
    pub live: NeutralCounts,
}

/// The trio's writer, seeded once: [`NeutralRun::round`] hands out round after round, and two runs
/// of one seed write the same rows in the same order. That determinism is the point — it is what
/// lets PR S5b compare two engines' views of one stream, and what makes a failed leg reproducible
/// from `LAZYVIEW_TEST_SEED` alone.
///
/// Ids are monotonic per table and never reused after a delete (the rule [`super::benchwork`]'s write
/// plans keep too: a reused id lets a stale view look right by colliding with an old row).
pub struct NeutralRun {
    rng: Gen,
    next_entity: i64,
    next_item: i64,
    next_link: i64,
    /// Live ids in insertion order, so a round's victims are a function of the seed and the round
    /// and never of a hash map's iteration order.
    entities: Vec<i64>,
    items: Vec<i64>,
    /// Each live entity's live items, and each live item's live links: what a cascade takes, which
    /// is why [`NeutralBatch::live`] can be the generator's answer rather than a second query.
    items_of: BTreeMap<i64, Vec<i64>>,
    links_of: BTreeMap<i64, Vec<i64>>,
}

impl NeutralRun {
    /// A writer whose first round follows from `seed` alone.
    pub fn new(seed: u64) -> NeutralRun {
        NeutralRun {
            rng: Gen::new(seed ^ 0x9E37_79B9_7F4A_7C15),
            next_entity: 1,
            next_item: 1,
            next_link: 1,
            entities: Vec::new(),
            items: Vec::new(),
            items_of: BTreeMap::new(),
            links_of: BTreeMap::new(),
        }
    }

    /// What the three tables hold right now, per this writer's own bookkeeping.
    pub fn counts(&self) -> NeutralCounts {
        NeutralCounts {
            entities: self.entities.len() as i64,
            items: self.items.len() as i64,
            links: self.links_of.values().map(|v| v.len() as i64).sum::<i64>(),
        }
    }

    /// The next round: fresh rows in all three tables, updates in two of them, and deletes that
    /// cross both cascades. `rows` is the round's target size (the caller scales it), not a promise:
    /// every table gets at least one row either way, so a run with `LAZYVIEW_TEST_SCALE` below 1
    /// still exercises every table, both cascades and the nullable `items.note`.
    pub fn round(&mut self, rows: usize) -> NeutralBatch {
        let rows = rows.max(1);
        let n_entities = (rows / 10).max(1);
        let n_items = (rows / 4).max(1);
        let n_links = (rows / 4).max(1);
        let mut stmts: Vec<String> = Vec::new();
        let mut row_ops = 0usize;

        // 1. Parents first: a child's FK has to find its entity inside this same transaction.
        let mut fresh_entities: Vec<i64> = Vec::with_capacity(n_entities);
        let mut values = Vec::with_capacity(n_entities);
        for _ in 0..n_entities {
            let id = self.next_entity;
            self.next_entity += 1;
            let region = *self.rng.pick(&TRIO_REGIONS);
            let score = self.rng.range(0, 999);
            values.push(format!("({id}, 'e{id}', '{region}', {score})"));
            self.entities.push(id);
            self.items_of.insert(id, Vec::new());
            fresh_entities.push(id);
        }
        stmts.push(format!(
            "INSERT INTO entities (id, name, region, score) VALUES {}",
            values.join(", ")
        ));
        row_ops += fresh_entities.len();

        // 2. Items: half hung on this round's entities, half on an older one, so a fresh parent and
        //    a long-lived one both stand in front of the stream in the same transaction.
        let older = self.entities.len() - fresh_entities.len();
        let mut fresh_items: Vec<(i64, i64)> = Vec::with_capacity(n_items);
        let mut values = Vec::with_capacity(n_items);
        for i in 0..n_items {
            let id = self.next_item;
            self.next_item += 1;
            let parent = if i % 2 == 0 || older == 0 {
                let idx = self.rng.range(0, (fresh_entities.len() - 1) as i64) as usize;
                fresh_entities[idx]
            } else {
                let idx = self.rng.range(0, (older - 1) as i64) as usize;
                self.entities[idx]
            };
            let cat = *self.rng.pick(&TRIO_CATS);
            let price = format!("{}.{}", self.rng.range(1, 999), self.rng.range(0, 99));
            let qty = self.rng.range(0, 500);
            // The nullable column, driven every round: the first row of every batch leaves `note`
            // NULL (lv-super's rule that a nullable column has a live case — and the shape the
            // old-image path cares about most, since a NULL is the value a short image cannot hide).
            let note = if i == 0 || self.rng.chance(0.3) {
                "NULL".to_string()
            } else {
                format!("'{}'", self.rng.pick(&TRIO_NOTES))
            };
            values.push(format!("({id}, {parent}, '{cat}', {price}, {qty}, {note})"));
            self.items.push(id);
            if let Some(v) = self.items_of.get_mut(&parent) {
                v.push(id);
            }
            self.links_of.insert(id, Vec::new());
            fresh_items.push((id, parent));
        }
        stmts.push(format!(
            "INSERT INTO items (id, entity_id, cat, price, qty, note) VALUES {}",
            values.join(", ")
        ));
        row_ops += fresh_items.len();

        // 3. Links, each pointing at an item of this round or an older one — and at that item's own
        //    entity, so the two cascades of one row are the same cascade.
        let live_items = self.live_items();
        let mut values = Vec::with_capacity(n_links);
        for i in 0..n_links {
            let id = self.next_link;
            self.next_link += 1;
            let pool: &[(i64, i64)] = if i % 2 == 0 || fresh_items.is_empty() {
                &live_items
            } else {
                &fresh_items
            };
            let (item_id, entity_id) = *self.rng.pick(pool);
            let kind = *self.rng.pick(&TRIO_KINDS);
            values.push(format!("({id}, {entity_id}, {item_id}, '{kind}')"));
            if let Some(v) = self.links_of.get_mut(&item_id) {
                v.push(id);
            }
        }
        stmts.push(format!(
            "INSERT INTO links (id, entity_id, item_id, kind) VALUES {}",
            values.join(", ")
        ));
        row_ops += n_links;

        // 4. Updates: the columns a grouped view reads, in both parent and child.
        let items_now = self.items.clone();
        for _ in 0..(n_items / 3).max(1) {
            let id = self.pick(&items_now);
            let qty = self.rng.range(0, 500);
            let price = format!("{}.{}", self.rng.range(1, 999), self.rng.range(0, 99));
            stmts.push(format!(
                "UPDATE items SET qty = {qty}, price = {price} WHERE id = {id}"
            ));
            row_ops += 1;
        }
        let entities_now = self.entities.clone();
        for _ in 0..(n_entities / 2).max(1) {
            let id = self.pick(&entities_now);
            let score = self.rng.range(0, 999);
            stmts.push(format!(
                "UPDATE entities SET score = {score} WHERE id = {id}"
            ));
            row_ops += 1;
        }

        // 5. Deletes across both cascades: some items on their own (their links go with them) and
        //    one entity whose whole subtree goes. `row_ops` counts the cascade rows because the
        //    stream carries them as rows of its own, and [`NeutralBatch::live`] is the bookkeeping
        //    a suite compares with the server's own counts.
        let mut gone_items: Vec<i64> = Vec::new();
        let item_pool = self.items.clone();
        for _ in 0..(n_items / 8).max(1) {
            if item_pool.is_empty() {
                break;
            }
            let id = self.pick(&item_pool);
            if gone_items.contains(&id) {
                continue;
            }
            row_ops += 1 + self.links_of.remove(&id).unwrap_or_default().len();
            gone_items.push(id);
        }
        if !gone_items.is_empty() {
            stmts.push(format!(
                "DELETE FROM items WHERE id IN ({})",
                joined(&gone_items)
            ));
            self.items.retain(|i| !gone_items.contains(i));
            for v in self.items_of.values_mut() {
                v.retain(|i| !gone_items.contains(i));
            }
        }
        // Never the last entity: a later round's child needs a parent to hang on.
        let mut gone_entities: Vec<i64> = Vec::new();
        let mut cascaded: Vec<i64> = Vec::new();
        let entity_pool = self.entities.clone();
        for _ in 0..(n_entities / 5).max(1) {
            if entity_pool.len() - gone_entities.len() < 2 {
                break;
            }
            let id = self.pick(&entity_pool);
            if gone_entities.contains(&id) {
                continue;
            }
            let items = self.items_of.remove(&id).unwrap_or_default();
            for it in &items {
                row_ops += 1 + self.links_of.remove(it).unwrap_or_default().len();
            }
            row_ops += 1; // the entity row itself
            gone_entities.push(id);
            cascaded.extend(items);
        }
        if !gone_entities.is_empty() {
            stmts.push(format!(
                "DELETE FROM entities WHERE id IN ({})",
                joined(&gone_entities)
            ));
            self.entities.retain(|e| !gone_entities.contains(e));
            self.items.retain(|i| !cascaded.contains(i));
            for v in self.items_of.values_mut() {
                v.retain(|i| !cascaded.contains(i));
            }
        }

        NeutralBatch {
            stmts,
            row_ops,
            live: self.counts(),
        }
    }

    /// `(item id, its entity id)` for every live item — the pool a link draws from.
    fn live_items(&self) -> Vec<(i64, i64)> {
        self.items_of
            .iter()
            .flat_map(|(e, items)| items.iter().map(move |i| (*i, *e)))
            .collect()
    }

    /// One id of `pool`, chosen by the run's own rng (so a victim list is reproducible). Callers
    /// pass a copy: `pool` may not borrow `self` while the rng half of `self` is being advanced.
    fn pick(&mut self, pool: &[i64]) -> i64 {
        debug_assert!(!pool.is_empty(), "a victim pool is never empty here");
        if pool.is_empty() {
            return 0;
        }
        let i = self.rng.range(0, (pool.len() - 1) as i64) as usize;
        pool[i]
    }
}

/// A `WHERE id IN (…)` list, spelled the same way on both families.
fn joined(ids: &[i64]) -> String {
    ids.iter()
        .map(i64::to_string)
        .collect::<Vec<_>>()
        .join(", ")
}
