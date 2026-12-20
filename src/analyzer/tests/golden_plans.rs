//! Golden plan-equivalence check (PR0 of the determinism/plan-ivm work): every
//! view definition the test suites use is compiled here for BOTH dialect
//! profiles. NOTHING is stored: the plans are regenerated whenever they are
//! compared (owner 2026-12-20: "if generated, can we commit generator instead?").
//! The CI job `golden plans` (`.github/workflows/ci.yml`) generates them at the
//! merge base with `origin/main` and at the PR head and diffs the two — same
//! plans green, different plans red naming the definitions that moved, unless
//! the PR carries the `plans-change` label (then the diff is a reviewed part of
//! the PR). A planner change that was not meant to change plans fails there.
//! Locally, `scripts/golden-plans-local-diff.sh` does the same against
//! `origin/main` before pushing (its generated files live under `tmp/out/`,
//! never in git).
//!
//! The ONE command is this binary in dump mode: run the lib test binary with
//! `LAZYVIEW_GOLDEN_DUMP=mysql|postgres` and `LAZYVIEW_GOLDEN_OUT=<file>` set
//! and the `golden_plan_corpus_dump` test selected — it renders that family's
//! whole dump (every corpus definition, in extraction order) and writes it to
//! that file. `scripts/golden-plans.sh dump` is the wrapper CI and the local
//! script call; without `LAZYVIEW_GOLDEN_DUMP` the same test is a no-op and
//! `golden_plan_corpus_replans` is the leg `unit tests` runs.
//!
//! The corpus and its catalog are generated too, not hand-written: run
//! `python3 scripts/extract-golden-corpus.py` (CI diffs a fresh extraction with
//! `--check`) after adding or editing a suite definition.
//!
//! The definitions plan against the analyzer's `wide_catalog()` merged with the
//! tables parsed from the suites' static `CREATE TABLE` literals
//! (`tests/golden/catalog.tsv`); a definition whose tables no static DDL defines
//! is still pinned — through its error text. Views the corpus itself defines are
//! registered as catalog views (their declared or aliased output column names,
//! no key) so the chained definitions plan too, until the catalog settles.

use super::*;
use crate::access::AccessPlan;
use crate::catalog::{FkAction, ForeignKey};
use std::collections::HashSet;
use std::fs;
use std::path::PathBuf;

fn golden_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/golden")
}

/// `\t`, `\n`, `\r` and `\\` are the only escapes the extractor uses.
fn unescape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut chars = s.chars();
    while let Some(c) = chars.next() {
        if c != '\\' {
            out.push(c);
            continue;
        }
        match chars.next() {
            Some('t') => out.push('\t'),
            Some('n') => out.push('\n'),
            Some('r') => out.push('\r'),
            Some('\\') => out.push('\\'),
            Some(other) => panic!("golden corpus: unknown escape \\{other}"),
            None => panic!("golden corpus: definition ends with a lone backslash"),
        }
    }
    out
}

fn escape(s: &str) -> String {
    s.replace('\\', "\\\\")
        .replace('\t', "\\t")
        .replace('\n', "\\n")
        .replace('\r', "\\r")
}

/// `(id, definition)` from `corpus.tsv`, in extraction order — the stable
/// order every dump and every diff is written and read in.
fn corpus() -> Vec<(String, String)> {
    let text = fs::read_to_string(golden_dir().join("corpus.tsv"))
        .expect("tests/golden/corpus.tsv: run python3 scripts/extract-golden-corpus.py");
    text.lines()
        .filter(|l| !l.is_empty() && !l.starts_with('#'))
        .map(|l| {
            let (tag, rest) = l.split_once('\t').expect("corpus line without a tag");
            assert_eq!(tag, "def", "corpus line with an unknown tag: {l}");
            let (id, def) = rest
                .split_once('\t')
                .expect("corpus line without a definition");
            (id.to_string(), unescape(def))
        })
        .collect()
}

fn fk_action(a: &str) -> FkAction {
    match a {
        "CASCADE" => FkAction::Cascade,
        "SET NULL" => FkAction::SetNull,
        _ => FkAction::Restrict,
    }
}

/// One `catalog.tsv` table: columns in file order, keys by NAME — the ordinals
/// are decided only when the table is built, so merging onto
/// `wide_catalog()` can answer them against the merged column list.
#[derive(Default)]
struct Build {
    cols: Vec<Column>,
    pk: Vec<String>,
    uq: Vec<Vec<String>>,
    /// (parent, child cols, parent cols, on delete, on update)
    fk: Vec<(String, Vec<String>, Vec<String>, String, String)>,
}

impl Build {
    fn col(&self, name: &str) -> Option<&Column> {
        self.cols.iter().find(|c| c.name == name)
    }

    fn ord_in(cols: &[Column], name: &str) -> Option<usize> {
        cols.iter().position(|c| c.name == name)
    }

    /// The table over its own columns, or merged onto the analyzer's own table
    /// of the same name: existing columns, its key and its keys win; the
    /// extracted side adds columns, further NOT-NULL unique keys and cascades.
    fn into_table(self, name: &str, existing: Option<&TableInfo>) -> TableInfo {
        let mut columns = existing.map(|t| t.columns.clone()).unwrap_or_default();
        for c in &self.cols {
            if Self::ord_in(&columns, &c.name).is_none() {
                columns.push(c.clone());
            }
        }
        let pk: Vec<usize> = match existing {
            Some(t) if !t.pk.is_empty() => t.pk.clone(),
            _ => self
                .pk
                .iter()
                .filter_map(|n| Self::ord_in(&columns, n))
                .collect(),
        };
        let mut unique_keys: Vec<Vec<usize>> =
            existing.map(|t| t.unique_keys.clone()).unwrap_or_default();
        for key in &self.uq {
            match key.iter().map(|n| Self::ord_in(&columns, n)).collect() {
                Some(k) if !unique_keys.contains(&k) => unique_keys.push(k),
                _ => {}
            }
        }
        let mut cascades: Vec<ForeignKey> =
            existing.map(|t| t.cascades.clone()).unwrap_or_default();
        for (parent, child, parents, del, upd) in &self.fk {
            let Some(child_cols) = child.iter().map(|c| Self::ord_in(&columns, c)).collect() else {
                continue;
            };
            let f = ForeignKey {
                parent: ("db".into(), parent.clone()),
                child_cols,
                parent_cols: parents.clone(),
                on_delete: fk_action(del),
                on_update: fk_action(upd),
            };
            if !cascades.contains(&f) {
                cascades.push(f);
            }
        }
        TableInfo {
            schema: "db".into(),
            name: name.into(),
            columns,
            pk,
            unique_keys,
            cascades,
            is_view: false,
            view_bases: vec![],
        }
    }
}

/// The extracted tables merged onto `wide_catalog()`, keyed like the test
/// catalog's (`db`, name). A column seen in several suites keeps the shape of
/// the first DDL that defined it, as the extractor merged them.
fn golden_catalog() -> HashMap<TableRef, Arc<TableInfo>> {
    let text = fs::read_to_string(golden_dir().join("catalog.tsv"))
        .expect("tests/golden/catalog.tsv: run python3 scripts/extract-golden-corpus.py");
    let mut order: Vec<String> = Vec::new();
    let mut built: HashMap<String, Build> = HashMap::new();
    for line in text.lines() {
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let f: Vec<&str> = line.split('\t').collect();
        if !built.contains_key(f[1]) {
            order.push(f[1].to_string());
        }
        let table = built.entry(f[1].to_string()).or_default();
        match f[0] {
            "col" => {
                if table.col(f[3]).is_some() {
                    continue; // first definition wins, matching the extractor
                }
                let charset = if f[7] == "-" { "utf8mb4" } else { f[7] };
                let collation = if f[8] == "-" {
                    "utf8mb4_general_ci"
                } else {
                    f[8]
                };
                let mut c = Column::new(
                    f[3],
                    f[4],
                    f[5],
                    Some(charset),
                    Some(collation),
                    None,
                    false,
                );
                c.nullable = f[6] == "1";
                table.cols.push(c);
                if f[2] != "-" {
                    table.pk.push(f[3].to_string());
                }
            }
            "uq" => table.uq.push(f[2].split(',').map(str::to_string).collect()),
            "fk" => table.fk.push((
                f[2].to_string(),
                f[3].split(',').map(str::to_string).collect(),
                f[4].split(',').map(str::to_string).collect(),
                f[5].to_string(),
                f[6].to_string(),
            )),
            tag => panic!("catalog line with an unknown tag: {line} (tag {tag})"),
        }
    }
    let mut cat = wide_catalog();
    for name in order {
        let key: TableRef = ("db".into(), name.clone());
        let b = built.remove(&name).expect("catalog order entry");
        let existing = cat.get(&key).map(|a| &**a);
        cat.insert(key, Arc::new(b.into_table(&name, existing)));
    }
    cat
}

/// One definition's block: `parse-error` / `plan-error`, or the `ViewPlan`
/// Debug, the `AccessPlan` Display and the Full reason; on success the plan
/// and the output column names as far as they can be named statically (the
/// declared list, else the aliases the SELECT itself gives).
fn dump(
    def: &str,
    cat: &HashMap<TableRef, Arc<TableInfo>>,
    family: Family,
) -> (String, Option<(ViewPlan, Vec<String>)>) {
    match parse_definition(def) {
        Err(e) => (format!("parse-error: {e:#}\n"), None),
        Ok(d) => match plan_for(&d, "db", cat, family) {
            Err(e) => (format!("plan-error: {e:#}\n"), None),
            Ok(p) => {
                let mut s = String::new();
                s.push_str("plan:\n");
                s.push_str(&format!("{p:#?}\n"));
                s.push_str("access:\n");
                s.push_str(&format!("{}\n", AccessPlan::of(&p)));
                if let Mode::Full(r) = &p.mode {
                    s.push_str(&format!("full-reason: {r}\n"));
                }
                let names = p
                    .output_names
                    .clone()
                    .filter(|n| !n.is_empty())
                    .unwrap_or_else(|| crate::analyze::decls::view_columns(&d.query));
                (s, Some((p, names)))
            }
        },
    }
}

/// The whole dump for one family. Views the corpus itself defines are
/// registered as catalog views (their static output names, no key) between
/// passes so the chained definitions resolve, until no new view can be added.
fn render(
    defs: &[(String, String)],
    base: &HashMap<TableRef, Arc<TableInfo>>,
    family: Family,
) -> String {
    let mut cat = base.clone();
    loop {
        let mut out = String::new();
        let mut added = false;
        for (id, def) in defs {
            out.push_str(&format!("### {id}\ndef: {}\n", escape(def)));
            let (body, planned) = dump(def, &cat, family);
            out.push_str(&body);
            if let Some((p, names)) = planned {
                let key: TableRef = ("db".into(), p.name.clone());
                // A view the corpus defines joins the catalog with whatever
                // output names it can be named by; without any the dependent
                // keeps its (pinned) resolution error.
                if !cat.contains_key(&key) && !names.is_empty() {
                    let t = TableInfo {
                        schema: "db".into(),
                        name: p.name.clone(),
                        columns: names.iter().map(|n| Column::simple(n, "int")).collect(),
                        pk: vec![],
                        unique_keys: vec![],
                        cascades: vec![],
                        is_view: true,
                        view_bases: p.tables.clone(),
                    };
                    cat.insert(key, Arc::new(t));
                    added = true;
                }
            }
        }
        if !added {
            return out;
        }
    }
}

/// One `### ` block per corpus definition — the contract of a dump file,
/// checked by both tests below so a truncated write never reads as a plan set.
fn assert_complete(text: &str, defs: &[(String, String)], family: &str) {
    let blocks = text.lines().filter(|l| l.starts_with("### ")).count();
    assert_eq!(
        blocks,
        defs.len(),
        "{family}: the dump holds {blocks} blocks, not one per corpus definition ({} of them)",
        defs.len()
    );
}

/// The dump command's request, or None when this is an ordinary test run.
/// A set-but-bogus value is a hard failure: a mistyped family or a missing
/// out-path must never read as plans that rendered.
fn dump_request() -> Option<(Family, PathBuf)> {
    let f = std::env::var("LAZYVIEW_GOLDEN_DUMP").ok()?;
    let family = match f.as_str() {
        "mysql" => Family::Mysql,
        "postgres" => Family::Postgres,
        other => panic!("LAZYVIEW_GOLDEN_DUMP={other}: expected mysql or postgres"),
    };
    let out = std::env::var_os("LAZYVIEW_GOLDEN_OUT").unwrap_or_else(|| {
        panic!("LAZYVIEW_GOLDEN_OUT: the file to write the dump to (the dump mode writes a file, it never prints plans into the test log)")
    });
    Some((family, PathBuf::from(out)))
}

/// THE COMMAND (header): render one family's whole dump to
/// `LAZYVIEW_GOLDEN_OUT`. Selected by name with `--exact` by
/// `scripts/golden-plans.sh dump`; a no-op in the ordinary `unit tests` run.
#[test]
fn golden_plan_corpus_dump() {
    let Some((family, path)) = dump_request() else {
        return;
    };
    let defs = corpus();
    assert!(defs.len() > 300, "the corpus holds only {}", defs.len());
    let text = render(&defs, &golden_catalog(), family);
    assert_complete(&text, &defs, "dump");
    fs::write(&path, &text).expect("write the golden dump file");
}

/// The leg `unit tests` runs: every definition plans (or fails with its pinned
/// error text) without panicking, for BOTH families, and each family's dump is
/// complete. The plans are no longer compared with anything committed — the CI
/// job `golden plans` regenerates them at the merge base and at the head and
/// diffs the two, which is where a not-meant-to-move plan turns red (with the
/// `plans-change` label as the author's way of saying the move is planned).
#[test]
fn golden_plan_corpus_replans() {
    let defs = corpus();
    assert!(defs.len() > 300, "the corpus holds only {}", defs.len());
    let mut ids: HashSet<&str> = HashSet::new();
    for (id, _) in &defs {
        assert!(ids.insert(id), "corpus id {id} is not unique");
    }
    let base = golden_catalog();
    assert_complete(&render(&defs, &base, Family::Mysql), &defs, "mysql");
    assert_complete(
        &render(&defs, &base, Family::Postgres),
        &defs,
        "postgres",
    );
}
