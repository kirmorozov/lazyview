//! Byte identity: every statement lazyview sends to a MySQL-family source for the view definitions
//! of `tests/source_statements.sql`, against the hashes kept there. The file is a script: a `CREATE TABLE`
//! (re)defines a table, a `CREATE VIEW` is planned over the tables before it, and the `-- =` line
//! after it holds its mode and one hash per kind of statement; the views below an `-- in full` line
//! keep the statements themselves too (`-- >`).
//!
//! `LAZYVIEW_STATEMENTS=<file>` writes `<file>.new`, the script in `<file>` with the hashes of this
//! tree, and `<file>.txt`, the statements themselves: run it on two trees to see what differs.

use std::collections::HashMap;
use std::fmt::Write as _;
use std::sync::Arc;

use mysql_async::Value;
use sqlparser::ast::{
    ColumnOption, GeneratedExpressionMode, Ident, ObjectName, ObjectNamePart, ReferentialAction,
    Statement, TableConstraint,
};

use super::read::LookupRun;
use crate::access::{AccessPlan, Path};
use crate::accumulate::{KeySet, UnitChunk};
use crate::analyze::{
    definition_hash, follow, ident_name, parse_definition, parse_sql, Mode, ViewPlan,
};
use crate::catalog::{Column, FkAction, ForeignKey, Generated, TableInfo, TableRef};
use crate::datum::{Datum, Key};
use crate::exec::Dedup;
use crate::mv::{self, Layout, MvCol};
use crate::source::mysql::generated_deps;

type Tables = HashMap<TableRef, Arc<TableInfo>>;

const SCRIPT: &str = include_str!("../../tests/source_statements.sql");

/// Most tables whose lookups are combined in every way; above it one by one, in pairs and all.
const ALL_WAYS: usize = 5;

/// Most statements of one kind that a view kept in full shows.
const IN_FULL: usize = 4;

#[test]
fn statements_are_byte_identical() {
    if let Ok(path) = std::env::var("LAZYVIEW_STATEMENTS") {
        let (script, texts) = run(&std::fs::read_to_string(&path).unwrap());
        std::fs::write(format!("{path}.new"), script).unwrap();
        std::fs::write(format!("{path}.txt"), texts).unwrap();
        return;
    }
    let (script, _) = run(SCRIPT);
    let views = SCRIPT.lines().filter(|l| l.starts_with("-- = ")).count();
    assert!(views > 500, "only {views} views in the script");
    let differ: Vec<String> = SCRIPT
        .lines()
        .zip(script.lines())
        .filter(|(want, got)| want != got)
        .map(|(want, got)| format!("want {want}\n got {got}"))
        .collect();
    assert!(
        differ.is_empty() && SCRIPT.lines().count() == script.lines().count(),
        "{} lines differ:\n{}",
        differ.len(),
        differ.join("\n")
    );
}

/// The script with the hashes of this tree, and the text behind every hash.
fn run(script: &str) -> (String, String) {
    let (mut out, mut texts) = (String::new(), String::new());
    let (mut tables, mut in_full) = (Tables::new(), false);
    let answer = |l: &str| l.starts_with("-- = ") || l.starts_with("-- > ");
    for st in script.lines().filter(|l| !answer(l)) {
        writeln!(out, "{st}").unwrap();
        if st.starts_with("-- ") {
            in_full = st.starts_with("-- in full");
        } else if st.starts_with("CREATE TABLE") {
            let t = table(st);
            tables.insert((t.schema.clone(), t.name.clone()), Arc::new(t));
        } else if st.starts_with("CREATE") {
            let (mode, statements) = match planned(st, &tables) {
                Ok(p) => (format!("{:?}", p.mode), statements(&p)),
                Err(e) => (format!("error {e:#}"), Vec::new()),
            };
            writeln!(texts, "{st}\n  {mode}").unwrap();
            let mut kinds: Vec<(&str, String)> = Vec::new();
            for (kind, text) in &statements {
                writeln!(texts, "  {kind}: {text}").unwrap();
                match kinds.iter_mut().find(|(k, _)| k == kind) {
                    Some((_, all)) => all.push_str(text),
                    None => kinds.push((kind, text.clone())),
                }
            }
            let hashes: Vec<String> = kinds
                .iter()
                .map(|(k, t)| format!(" {k}={}", definition_hash(t)))
                .collect();
            let mode = mode.replace('\n', " ");
            writeln!(out, "-- = {mode}{}", hashes.concat()).unwrap();
            let mut shown: Vec<(&str, &str)> = Vec::new();
            for (kind, text) in statements.iter().filter(|_| in_full) {
                let of_kind = shown.iter().filter(|(k, _)| k == kind).count();
                if of_kind < IN_FULL && !shown.contains(&(kind, text)) {
                    writeln!(out, "-- > {kind}: {}", text.replace('\n', "␊")).unwrap();
                    shown.push((kind, text));
                }
            }
        }
    }
    (out, texts)
}

fn planned(view: &str, tables: &Tables) -> anyhow::Result<ViewPlan> {
    // A line of the script is one statement: `␊` stands for a line break in it.
    let def = parse_definition(&view.replace('␊', "\n"))?;
    crate::analyzer::plan(&def, "db", tables)
}

/// Every statement for `p`, by kind, with its parameters.
fn statements(p: &ViewPlan) -> Vec<(&'static str, String)> {
    let mut out = Vec::new();
    if matches!(p.mode, Mode::Full(_)) {
        out.extend(p.full_select.clone().map(|s| ("full", s)));
        return out;
    }
    let bound = |(sql, params): (String, Vec<Value>)| format!("{sql} {params:?}");
    // The types of the columns are the server's answer: each type that is read its own way, for
    // every column at once.
    for ty in ["int", "timestamp", "json"] {
        let l = layout(p, ty);
        out.push(("build", l.source_sql(None)));
        for c in chunks(p.unit_exprs.len()) {
            let (f, ps) = c.filter_typed(&p.unit_exprs, &l.unit_kinds());
            out.push(("refresh", bound((l.source_sql(Some(&f)), ps))));
            if mv::streamable(p, &l).is_ok() {
                out.push((
                    "chunk-units",
                    bound(mv::chunk_units_sql(p, &l, &c).unwrap()),
                ));
            }
        }
        for set in &p.partial.sets {
            for c in chunks(set.len()) {
                let c = UnitChunk::partial(set.clone(), c);
                let (f, ps) = c.filter_typed(&p.unit_exprs, &l.unit_kinds());
                out.push(("partial", bound((l.source_sql(Some(&f)), ps))));
            }
        }
        if let Ok((sql, _)) = mv::units_sql(p, &l) {
            out.push(("units", sql));
        }
    }
    for k in &p.lineage {
        for c in chunks(k.exprs.len()) {
            let (f, ps) = c.filter(&k.exprs);
            out.push(("keys", bound((p.key_lookup_sql(&f), ps))));
        }
    }
    for x in &p.presence {
        let v = Datum::Int(7);
        out.push(("presence", p.key_lookup_sql(&x.holds(&v))));
    }
    lookups(p, &mut out);
    for d in &p.sql.derive {
        out.extend(d.as_ref().map(|d| match d {
            Ok(d) => ("derive", format!("{} / {}", d.sql(1), d.sql(3))),
            Err(why) => ("derive", why.clone()),
        }));
    }
    for o in AccessPlan::of(p).occurrences {
        if let Path::Hop(hop) = o.path {
            for d in [
                |i| Datum::Int(i),
                |i: i64| Datum::Bytes(i.to_string().into()),
            ] {
                let links: Vec<Key> = (0..2)
                    .map(|i| (0..hop.partner.len()).map(|j| d(i + j as i64)).collect())
                    .collect();
                out.push(("hop", bound(Dedup::hop_sql(&hop, &links).unwrap())));
            }
        }
    }
    for c in &p.cascades {
        out.extend(crate::cascade::seed_sql(c).map(|s| ("seed", s)));
    }
    out
}

/// Every placeholder of every statement a flush sends has its value: over the whole corpus, each
/// statement holds exactly as many `?` as its production binder gives it values (counted as the
/// MySQL family's tokenizer reads the text, so a `?` inside a string or a name is none), and a
/// statement sent without values holds none. A template's place that reached the text unfilled
/// (#989's hop: the key filter's `?` of the plan dump sent as SQL) fails here.
#[test]
fn every_placeholder_has_its_value() {
    let mut tables = Tables::new();
    let mut seen: HashMap<&str, usize> = HashMap::new();
    for st in SCRIPT.lines().filter(|l| !l.starts_with("-- ")) {
        if st.starts_with("CREATE TABLE") {
            let t = table(st);
            tables.insert((t.schema.clone(), t.name.clone()), Arc::new(t));
        } else if st.starts_with("CREATE") {
            let Ok(p) = planned(st, &tables) else {
                continue;
            };
            for (kind, sql, values) in sends(&p) {
                let tokens = crate::dialect::tokenize(crate::dialect::Family::Mysql, &sql)
                    .unwrap_or_else(|| panic!("{kind} does not tokenize: {sql}"));
                let marks = tokens
                    .iter()
                    .filter(|t| matches!(&t.token, sqlparser::tokenizer::Token::Placeholder(m) if m == "?"))
                    .count();
                assert_eq!(marks, values, "{kind} of `{st}`: {sql}");
                *seen.entry(kind).or_default() += usize::from(values > 0);
            }
        }
    }
    for kind in [
        "refresh",
        "chunk-units",
        "partial",
        "keys",
        "lookup",
        "combination",
        "derive",
        "hop",
    ] {
        assert!(
            seen.get(kind).is_some_and(|&n| n > 0),
            "no {kind} with values: {seen:?}"
        );
    }
}

/// Every statement a flush sends for `p`, with the number of values its production binder gives
/// it: the filters' parameters, a lookup run's, a derivation's (`Derivation::params`), a hop's.
fn sends(p: &ViewPlan) -> Vec<(&'static str, String, usize)> {
    let mut out = Vec::new();
    if matches!(p.mode, Mode::Full(_)) {
        out.extend(p.full_select.clone().map(|s| ("full", s, 0)));
        return out;
    }
    for ty in ["int", "timestamp", "json"] {
        let l = layout(p, ty);
        out.push(("build", l.source_sql(None), 0));
        for c in chunks(p.unit_exprs.len()) {
            let (f, ps) = c.filter_typed(&p.unit_exprs, &l.unit_kinds());
            out.push(("refresh", l.source_sql(Some(&f)), ps.len()));
            if mv::streamable(p, &l).is_ok() {
                let (sql, ps) = mv::chunk_units_sql(p, &l, &c).unwrap();
                out.push(("chunk-units", sql, ps.len()));
            }
        }
        for set in &p.partial.sets {
            for c in chunks(set.len()) {
                let c = UnitChunk::partial(set.clone(), c);
                let (f, ps) = c.filter_typed(&p.unit_exprs, &l.unit_kinds());
                out.push(("partial", l.source_sql(Some(&f)), ps.len()));
            }
        }
        if let Ok((sql, _)) = mv::units_sql(p, &l) {
            out.push(("units", sql, 0));
        }
    }
    for k in &p.lineage {
        for c in chunks(k.exprs.len()) {
            let (f, ps) = c.filter(&k.exprs);
            out.push(("keys", p.key_lookup_sql(&f), ps.len()));
        }
    }
    for x in &p.presence {
        out.push(("presence", p.key_lookup_sql(&x.holds(&Datum::Int(7))), 0));
    }
    let plain: Vec<usize> = (0..p.aliases.len())
        .filter(|&a| {
            let t = &p.aliases[a];
            t.direct_unit.is_none()
                && p.lineage_of(a).is_none()
                && p.partial_of(a).is_none()
                && !t.image_cols.is_empty()
                && (t.semi.is_some() || t.pos.0 != usize::MAX)
        })
        .collect();
    for rows in [1i64, 3] {
        let images: Vec<KeySet> = p
            .aliases
            .iter()
            .map(|t| {
                (0..rows)
                    .map(|r| {
                        (0..t.image_cols.len())
                            .map(|c| Datum::Int(10 * r + c as i64))
                            .collect()
                    })
                    .collect()
            })
            .collect();
        for m in 1u32..1 << plain.len().min(ALL_WAYS) {
            let kind = if m.count_ones() == 1 {
                "lookup"
            } else {
                "combination"
            };
            let parts: Vec<_> = (plain.iter().enumerate())
                .filter(|(b, _)| m >> b & 1 == 1)
                .map(|(_, &a)| (a, &images[a], &[][..]))
                .collect();
            for (sql, ps) in LookupRun::new(p, &parts, usize::MAX).unwrap() {
                out.push((kind, sql, ps.len()));
            }
        }
    }
    for (site, d) in p.sql.derive.iter().enumerate() {
        let (Some(Ok(d)), Some((t, _))) = (d, p.site(site)) else {
            continue;
        };
        for n in [1i64, 3] {
            let keys: Vec<Key> = (0..n)
                .map(|r| d.cols.iter().map(|_| Datum::Int(r)).collect())
                .collect();
            out.push(("derive", d.sql(n as usize), d.params(t, keys.iter()).len()));
        }
    }
    for o in AccessPlan::of(p).occurrences {
        if let Path::Hop(hop) = o.path {
            for d in [
                |i| Datum::Int(i),
                |i: i64| Datum::Bytes(i.to_string().into()),
            ] {
                let links: Vec<Key> = (0..2)
                    .map(|i| (0..hop.partner.len()).map(|j| d(i + j as i64)).collect())
                    .collect();
                let (sql, ps) = Dedup::hop_sql(&hop, &links).unwrap();
                out.push(("hop", sql, ps.len()));
            }
        }
    }
    for c in &p.cascades {
        out.extend(crate::cascade::seed_sql(c).map(|s| ("seed", s, 0)));
    }
    out
}

/// The lookups of the tables that are neither unit, lineage nor partial, in every combination.
fn lookups(p: &ViewPlan, out: &mut Vec<(&'static str, String)>) {
    let plain: Vec<usize> = (0..p.aliases.len())
        .filter(|&a| {
            let t = &p.aliases[a];
            p.is_incremental()
                && t.direct_unit.is_none()
                && p.lineage_of(a).is_none()
                && p.partial_of(a).is_none()
                && !t.image_cols.is_empty()
                && (t.semi.is_some() || t.pos.0 != usize::MAX)
        })
        .collect();
    let images = |rows: i64| -> Vec<KeySet> {
        p.aliases
            .iter()
            .enumerate()
            .map(|(a, t)| {
                (0..rows)
                    .map(|r| {
                        (0..t.image_cols.len())
                            .map(|c| Datum::Int(100 * a as i64 + 10 * r + c as i64))
                            .collect()
                    })
                    .collect()
            })
            .collect()
    };
    let (one, three) = (images(1), images(3));
    for m in 1u32..1 << plain.len() {
        let n = m.count_ones() as usize;
        if plain.len() > ALL_WAYS && n > 2 && n < plain.len() {
            continue;
        }
        let of = |images: &'_ [KeySet]| -> Vec<(String, Vec<Value>)> {
            let set = plain.iter().enumerate().filter(|(b, _)| m >> b & 1 == 1);
            let parts: Vec<_> = set.map(|(_, &a)| (a, &images[a], &[][..])).collect();
            LookupRun::new(p, &parts, usize::MAX).unwrap().collect()
        };
        for rows in [1, 3] {
            let set: Vec<(usize, usize)> = (plain.iter().enumerate())
                .filter(|(b, _)| m >> b & 1 == 1)
                .map(|(_, &a)| (a, rows))
                .collect();
            let (sql, _) = p.sql.lookup.fill(&set);
            assert_eq!(
                sql,
                follow::lookup_text(p, &set),
                "the template and the tree"
            );
        }
        let kind = if n == 1 { "lookup" } else { "combination" };
        out.extend(of(&one).iter().map(|s| (kind, format!("{s:?}"))));
        // (The keys of a set come in no order: the text alone.)
        out.extend(of(&three).into_iter().map(|(sql, _)| (kind, sql)));
    }
}

/// Chunks of `n`-column keys with every shape of key filter.
fn chunks(n: usize) -> Vec<UnitChunk> {
    if n == 0 {
        return Vec::new();
    }
    let key = |f: &dyn Fn(usize) -> Datum| -> Key { (0..n).map(f).collect() };
    let mut out = vec![
        UnitChunk::Keys(vec![key(&|i| Datum::Int(i as i64))]),
        UnitChunk::Keys(vec![
            key(&|i| Datum::Int(i as i64)),
            key(&|i| Datum::Int(10 + i as i64)),
            key(&|i| match i {
                0 => Datum::Null,
                _ => Datum::Int(20 + i as i64),
            }),
            key(&|i| Datum::Date(2024, 1, 2, 3, 4, i as u8, 0)),
            key(&|i| Datum::Time(false, 0, 1, 2, i as u8, 5)),
        ]),
    ];
    if n == 1 {
        out.push(UnitChunk::Ints(vec![1, 2, 3, 4, 5, 9]));
    }
    out
}

/// The layout of `p` on a server that answers `ty` for every column.
fn layout(p: &ViewPlan, ty: &str) -> Layout {
    let hidden = p.unit_in_projection.iter().filter(|u| u.is_none()).count();
    let names = (0..p.select().projection.len() + hidden)
        .map(|i| format!("c{i}"))
        .chain(p.lineage.iter().flat_map(|k| k.cols.clone()))
        .chain(p.presence.iter().map(|x| x.name.clone()));
    let cols = names
        .map(|name| MvCol {
            src_name: name.clone(),
            name,
            column_type: ty.into(),
            data_type: ty.into(),
            charset: None,
            collation: None,
            nullable: true,
        })
        .collect();
    mv::layout_from(p, cols).unwrap()
}

/// The table a `CREATE TABLE` of the script makes, in schema `db`.
fn table(ddl: &str) -> TableInfo {
    let Some(Statement::CreateTable(ct)) = parse_sql(ddl, |p| p.parse_statement()) else {
        panic!("not a CREATE TABLE: {ddl}");
    };
    let word = |o: &ObjectName| match o.0.last() {
        Some(ObjectNamePart::Identifier(i)) => ident_name(i),
        _ => panic!("{o}"),
    };
    let names: Vec<String> = ct.columns.iter().map(|c| ident_name(&c.name)).collect();
    let at = |i: &Ident| {
        let n = ident_name(i);
        names
            .iter()
            .position(|x| x.eq_ignore_ascii_case(&n))
            .unwrap()
    };
    let action = |a: &Option<ReferentialAction>| match a {
        Some(ReferentialAction::Cascade) => FkAction::Cascade,
        Some(ReferentialAction::SetNull) => FkAction::SetNull,
        _ => FkAction::Restrict,
    };
    let mut t = TableInfo {
        schema: "db".into(),
        name: word(&ct.name),
        columns: Vec::new(),
        pk: Vec::new(),
        unique_keys: Vec::new(),
        cascades: Vec::new(),
        is_view: false,
        view_bases: Vec::new(),
    };
    for (i, c) in ct.columns.iter().enumerate() {
        let ty = c.data_type.to_string().to_lowercase();
        let data_type = ty.split(['(', ' ']).next().unwrap();
        let text = ["char", "text", "enum", "set"]
            .iter()
            .any(|x| data_type.ends_with(x));
        let (mut charset, mut collation) = (text.then(|| "utf8mb4".to_string()), None);
        let (mut nullable, mut generated) = (true, None);
        for o in &c.options {
            match &o.option {
                ColumnOption::NotNull => nullable = false,
                ColumnOption::PrimaryKey(_) => t.pk = vec![i],
                ColumnOption::Unique(_) => t.unique_keys.push(vec![i]),
                ColumnOption::CharacterSet(x) => charset = Some(word(x)),
                ColumnOption::Collation(x) => collation = Some(word(x)),
                ColumnOption::Generated {
                    generation_expr: Some(e),
                    generation_expr_mode: mode,
                    ..
                } => {
                    let expr = e.to_string();
                    generated = Some(Generated {
                        deps: generated_deps(&expr, &names),
                        stored: matches!(mode, Some(GeneratedExpressionMode::Stored)),
                        expr,
                    });
                }
                _ => {}
            }
        }
        // (The default collation of a character set is the one the parameter leaves out.)
        let default = charset.as_ref().map(|cs| format!("{cs}_general_ci"));
        let collation = collation.or(default.clone());
        let octets = ty.split(['(', ')']).nth(1).and_then(|n| n.parse().ok());
        let mut col = Column::new(
            &names[i],
            data_type,
            &ty,
            charset.as_deref(),
            collation.as_deref(),
            octets,
            false,
        )
        .with_default_collation(default.as_deref());
        (col.nullable, col.generated) = (nullable, generated);
        t.columns.push(col);
    }
    for c in &ct.constraints {
        let cols = |cs: &[sqlparser::ast::IndexColumn]| -> Vec<usize> {
            cs.iter()
                .filter_map(|c| match &c.column.expr {
                    sqlparser::ast::Expr::Identifier(i) => Some(at(i)),
                    _ => None,
                })
                .collect()
        };
        match c {
            TableConstraint::PrimaryKey(k) => t.pk = cols(&k.columns),
            TableConstraint::Unique(k) => t.unique_keys.push(cols(&k.columns)),
            TableConstraint::ForeignKey(k) => {
                let (on_delete, on_update) = (action(&k.on_delete), action(&k.on_update));
                if (on_delete, on_update) != (FkAction::Restrict, FkAction::Restrict) {
                    t.cascades.push(ForeignKey {
                        parent: ("db".into(), word(&k.foreign_table)),
                        child_cols: k.columns.iter().map(at).collect(),
                        parent_cols: k.referred_columns.iter().map(ident_name).collect(),
                        on_delete,
                        on_update,
                    });
                }
            }
            _ => {}
        }
    }
    for &k in &t.pk {
        t.columns[k].nullable = false;
    }
    // Only a key of NOT NULL columns identifies a row.
    let columns = &t.columns;
    t.unique_keys
        .retain(|k| k.iter().all(|&c| !columns[c].nullable));
    t
}

/// The PostgreSQL twin of the corpus: tables as `pg_catalog` describes them (the loader's own
/// assembly, `pgsrc::catalog::columns_from_pg_rows`, so every column carries the parameter and the
/// generated-column facts a live catalog gives), and views written in PostgreSQL's SQL. The live
/// legs run the same definitions on pg17/pg18/pg19 (`tests/pgsrc_source_select.rs`).
const PG_VIEWS: &[&str] = &[
    "CREATE VIEW v1 AS SELECT o.id, c.name FROM orders o JOIN customers c ON c.id = o.customer_id AND c.region_id = 3",
    "CREATE VIEW v2 AS SELECT c.name, COUNT(*) AS n FROM orders o JOIN customers c ON c.id = o.customer_id GROUP BY c.name",
    "CREATE VIEW v3 AS SELECT o.status, COUNT(*) AS n FROM orders o JOIN gen_t g ON g.st = o.customer_id GROUP BY o.status",
    "CREATE VIEW v4 AS SELECT o.status, COUNT(*) AS n FROM orders o JOIN customers c ON c.id = o.customer_id JOIN regions r ON r.id = c.region_id GROUP BY o.status",
    "CREATE VIEW v5 AS SELECT o.customer_id, i.kind_id, COUNT(*) AS n FROM orders o JOIN items i ON i.owner_id = o.customer_id GROUP BY o.customer_id, i.kind_id",
    "CREATE VIEW v6 AS SELECT i.kind_id, COUNT(*) AS n FROM items i JOIN item_values iv ON iv.item_id = i.id GROUP BY i.kind_id",
    "CREATE VIEW v7 AS SELECT \"Id\", \"Label\" FROM \"MixedCase\" WHERE \"Id\" > 0",
    "CREATE VIEW v8 AS SELECT ID, Label FROM MixedCase WHERE Id > 0",
    "CREATE VIEW v9 AS SELECT c.id, c.name FROM customers c WHERE EXISTS (SELECT 1 FROM orders o WHERE o.customer_id = c.id)",
    "CREATE VIEW v10 AS SELECT id, status FROM orders ORDER BY random() LIMIT 2",
];

/// The tables of [`PG_VIEWS`], in schema `public`.
fn pg_tables() -> Tables {
    use crate::pgsrc::catalog::{attribute_row, columns_from_pg_rows};
    type Col<'a> = (&'a str, &'a str, bool, Option<&'a str>);
    let fk = |parent: &str, child: usize, on_delete| ForeignKey {
        parent: ("public".into(), parent.into()),
        child_cols: vec![child],
        parent_cols: vec!["id".into()],
        on_delete,
        on_update: FkAction::Restrict,
    };
    let table = |name: &str, cols: &[Col], pk: &[usize], cascades: Vec<ForeignKey>| {
        let rows = cols.iter().map(|&(n, ty, not_null, generated)| {
            let kind = if generated.is_some() { "s" } else { "" };
            attribute_row(n, ty, not_null, "", kind, generated)
        });
        let mut columns = columns_from_pg_rows(rows.collect());
        pk.iter().for_each(|&k| columns[k].nullable = false);
        TableInfo {
            schema: "public".into(),
            name: name.into(),
            columns,
            pk: pk.to_vec(),
            unique_keys: Vec::new(),
            cascades,
            is_view: false,
            view_bases: Vec::new(),
        }
    };
    let int = |n| (n, "integer", false, None);
    let text = |n| (n, "text", false, None);
    let key = |n| (n, "integer", true, None);
    [
        table("regions", &[key("id"), text("name")], &[0], vec![]),
        table(
            "customers",
            &[key("id"), text("name"), int("region_id")],
            &[0],
            vec![fk("regions", 2, FkAction::SetNull)],
        ),
        table(
            "orders",
            &[
                key("id"),
                int("customer_id"),
                text("status"),
                ("total", "numeric(10,2)", false, None),
            ],
            &[0],
            vec![],
        ),
        table(
            "items",
            &[key("id"), int("kind_id"), int("owner_id")],
            &[0],
            vec![],
        ),
        table(
            "item_values",
            &[key("item_id"), key("key_id"), text("val")],
            &[0, 1],
            vec![fk("items", 0, FkAction::Cascade)],
        ),
        table(
            "gen_t",
            &[
                key("id"),
                int("a"),
                ("st", "integer", false, Some("(a % 10)")),
            ],
            &[0],
            vec![],
        ),
        table("MixedCase", &[key("Id"), text("Label")], &[0], vec![]),
        table("mixedcase", &[key("id"), text("label")], &[0], vec![]),
    ]
    .into_iter()
    .map(|t| (("public".to_string(), t.name.clone()), Arc::new(t)))
    .collect()
}

/// Every statement of every kind a PostgreSQL plan sends is PostgreSQL's own SQL, from the plan's
/// trees: it tokenizes and parses on the PostgreSQL profile as one statement and prints back as
/// the same text (the tree, there and back), holds no backtick-quoted name and no `?`, and numbers
/// its parameters `$1`, `$2`, … in the order they stand, exactly as many as its binder gives
/// values. All thirteen kinds are seen, and a quoted mixed-case name stays exact while an unquoted
/// one arrives folded.
#[test]
fn every_postgres_statement_is_its_own_sql() {
    use crate::dialect::Family;
    use sqlparser::tokenizer::Token;
    let tables = pg_tables();
    let mut seen: HashMap<&str, usize> = HashMap::new();
    let mut texts: HashMap<&str, String> = HashMap::new();
    for view in PG_VIEWS {
        let def = crate::analyze::parse_definition_in(Family::Postgres, view).unwrap();
        let p = crate::analyzer::plan(&def, "public", &tables)
            .unwrap_or_else(|e| panic!("{view}: {e:#}"));
        assert_eq!(p.family, Family::Postgres);
        let samples = super::samples::samples(&p, &layout(&p, "int"), &[1, 2, 3])
            .unwrap_or_else(|e| panic!("{view}: {e:#}"));
        for s in &samples {
            let shown = format!("{} of `{view}` ({:?}): {}", s.kind, p.mode, s.sql);
            let tokens = crate::dialect::tokenize(Family::Postgres, &s.sql)
                .unwrap_or_else(|| panic!("does not tokenize: {shown}"));
            let mut numbers = Vec::new();
            for t in &tokens {
                match &t.token {
                    Token::Placeholder(m) => numbers.push(
                        m.strip_prefix('$')
                            .and_then(|n| n.parse::<usize>().ok())
                            .unwrap_or_else(|| panic!("the placeholder {m}: {shown}")),
                    ),
                    Token::Word(w) => assert_ne!(w.quote_style, Some('`'), "{shown}"),
                    Token::Char('`') => panic!("a backtick: {shown}"),
                    _ => {}
                }
            }
            let want: Vec<usize> = (1..=s.values.len()).collect();
            assert_eq!(numbers, want, "{shown}");
            let parsed = crate::dialect::parser(Family::Postgres, tokens)
                .parse_statements()
                .unwrap_or_else(|e| panic!("{e}: {shown}"));
            assert_eq!(parsed.len(), 1, "{shown}");
            if s.kind != "full" {
                // (The leaves the fillers write as text read back in the parser's own spelling: a
                // key filter's lists without a space after the comma, a parameter's cast with the
                // type as the server names it. The rest is the printed tree; the case of a name is
                // pinned below.)
                let tight = |t: &str| t.replace(", ", ",").to_lowercase();
                let back = parsed[0].to_string();
                assert_eq!(tight(&back), tight(&s.sql), "there and back: {shown}");
            }
            *seen.entry(s.kind).or_default() += 1;
            texts.entry(view).or_default().push_str(&s.sql);
        }
    }
    let kinds = [
        "full",
        "build",
        "refresh",
        "chunk-units",
        "partial",
        "units",
        "keys",
        "presence",
        "lookup",
        "combination",
        "derive",
        "hop",
        "seed",
    ];
    for kind in kinds {
        assert!(seen.contains_key(kind), "no {kind}: {seen:?}");
    }
    let quoted = &texts[PG_VIEWS[6]];
    assert!(
        quoted.contains("FROM \"MixedCase\"") && quoted.contains("\"Id\""),
        "{quoted}"
    );
    let folded = &texts[PG_VIEWS[7]];
    assert!(
        folded.contains("FROM mixedcase") && folded.contains("label"),
        "{folded}"
    );
    let shouted = ["MixedCase", "Label", "ID"];
    assert!(shouted.iter().all(|n| !folded.contains(n)), "{folded}");
}
