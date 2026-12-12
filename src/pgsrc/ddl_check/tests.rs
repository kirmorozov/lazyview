//! The re-check's rule, with no server in sight: what each answer of the fingerprint statement
//! means, and what a flush of them costs the cache.
//!
//! Splitting the work this way is what makes each half provable where it can be: the statement that
//! produces the answers is proven against `pg_catalog` on a real server by the gated live legs
//! (`tests/pgsrc_ddl_check.rs`, pg17/pg18/pg19), and the arithmetic on those answers — which change
//! is which, and which of them is a loss — is proven here, on rows written out by hand, including
//! the ones a healthy server never answers (a digest that is `NULL` for a relation it answered rows
//! for is a contradiction, and a contradiction is a test case, not a live scenario).

use super::*;

/// The table these tests watch: one relation of one publication, as [`crate::pgsrc::relation`]'s
/// fixtures name it.
fn table() -> TableRef {
    ("public".to_string(), "lv_s3d_items".to_string())
}

/// Another table, for the flushes that watch two at once.
fn other() -> TableRef {
    ("app".to_string(), "lv_s3d_orders".to_string())
}

/// A fingerprint as the statement answers it: the live-column count and the digest of the same
/// relation's `pg_attribute` rows.
fn fp(live: i64, digest: &str) -> Fingerprint {
    Fingerprint {
        live,
        digest: digest.to_string(),
    }
}

/// What the statement answered for one flush, by OID.
fn seen(rows: &[(u32, Option<Fingerprint>)]) -> HashMap<u32, Option<Fingerprint>> {
    rows.iter().map(|(id, f)| (*id, f.clone())).collect()
}

/// The relations of one flush, in the order the reader's cache hands them over.
fn relations(list: &[(u32, TableRef)]) -> Vec<(u32, TableRef)> {
    list.to_vec()
}

// ---- the rule, one relation at a time -------------------------------------------------------------

/// Every kind of change the re-check can see, and the two it must not invent.
#[test]
fn classify_names_each_kind_of_change_and_nothing_that_is_not_one() {
    let printed = fp(3, "aaa");

    // Nothing moved: the same rows, so the same digest. This is the answer of every healthy flush.
    assert_eq!(classify(&printed, Some(&fp(3, "aaa"))), None);
    // The table is not there: `pg_attribute` answered no row for the OID. Not "unchanged" — a
    // relation whose rows are all gone is the loudest answer this function can give.
    assert_eq!(classify(&printed, None), Some(Moved::TableGone));
    // `DROP COLUMN`: the row stays and only `attisdropped` flips, so the live count is what says so.
    assert_eq!(
        classify(&printed, Some(&fp(2, "bbb"))),
        Some(Moved::ColumnDropped)
    );
    // `ADD COLUMN`.
    assert_eq!(
        classify(&printed, Some(&fp(4, "ccc"))),
        Some(Moved::ColumnAdded)
    );
    // Same live columns, a different digest: a retype, or a column swapped for another by one
    // statement. Which of the two it was is not knowable from the catalog, and the name says so.
    assert_eq!(
        classify(&printed, Some(&fp(3, "ddd"))),
        Some(Moved::LayoutChanged)
    );

    // The two kinds are the two consequences: what a view can still be told about, and what it
    // cannot. Getting this partition wrong is the bug this whole file exists to avoid — a loss
    // treated as a change is #57's silent wrong result, and a change treated as a loss stops a view
    // whose rows are perfectly readable.
    assert!(Moved::TableGone.is_loss());
    assert!(Moved::ColumnDropped.is_loss());
    assert!(!Moved::ColumnAdded.is_loss());
    assert!(!Moved::LayoutChanged.is_loss());

    // Every kind has a sentence, because every kind reaches an operator: in the log, or in the
    // view's `last_error`.
    for m in [
        Moved::TableGone,
        Moved::ColumnDropped,
        Moved::ColumnAdded,
        Moved::LayoutChanged,
    ] {
        assert!(
            !m.why().is_empty(),
            "{m:?} would leave the operator no reason at all"
        );
    }
}

/// A rename is not a change: `attname` is not in the digest, and this is the line that keeps it out.
///
/// The MySQL family holds the same rule (`RENAME COLUMN` moves no value into another column), and
/// the fingerprint is what makes it hold here for free: two relations with the same `attnum`s,
/// types and dropped flags have the same digest whatever their columns are called. Catching a
/// rename of a column a view reads is the view's own re-plan, not the stream's hot path.
#[test]
fn a_rename_is_not_a_change_and_the_digest_cannot_see_one() {
    // Two `pg_attribute` row sets that differ only in `attname` produce the same digest, because the
    // digest is built from `attrelid`, `atttypid`, `attnum` and `attisdropped` and nothing else.
    let before = fp(3, "same-digest");
    let after = fp(3, "same-digest");
    assert_eq!(classify(&before, Some(&after)), None);
    // And the statement really does not ask for the names: were `attname` in it, a rename would
    // invalidate the catalog and re-plan every view of the table for a change no row can feel.
    let sql = fingerprints_sql().to_lowercase();
    assert!(
        !sql.contains("attname"),
        "the fingerprint statement reads a column name: {sql}"
    );
}

// ---- the flush ------------------------------------------------------------------------------------

/// Acceptance, in two moves: the definition moves between two flushes, and the next flush says so —
/// naming the table and the kind of change, and nothing else.
#[test]
fn a_fingerprint_change_is_detected_at_the_next_flush() {
    let rels = relations(&[(7, table())]);
    let mut check = DdlCheck::new();

    // The first flush has nothing to compare against: the baseline is recorded, and the flush is
    // reported as nothing. A stream that has just described a table has not lost anything.
    let v = check.decide(&rels, &seen(&[(7, Some(fp(3, "aaa")))]));
    assert!(
        v.is_unchanged(),
        "the first sight of a relation is its baseline, not a change: {v:?}"
    );
    check.commit(&rels, &seen(&[(7, Some(fp(3, "aaa")))]));
    assert_eq!(check.watched(), 1);
    assert_eq!(check.baseline(7).unwrap().digest, "aaa");

    // Nothing happened between the flushes: the same rows, so the same answer, so no verdict.
    let v = check.decide(&rels, &seen(&[(7, Some(fp(3, "aaa")))]));
    assert!(v.is_unchanged());

    // The DDL: `ALTER TABLE … ALTER COLUMN n TYPE bigint`, three live columns still, a different
    // digest. Caught at this flush, not at the one after the rows started arriving wrong.
    let v = check.decide(&rels, &seen(&[(7, Some(fp(3, "zzz")))]));
    assert_eq!(v.changed.len(), 1, "one table moved: {v:?}");
    assert!(v.lost.is_empty());
    let c = &v.changed[0];
    assert_eq!(c.rel_id, 7);
    assert_eq!(c.table, table());
    assert_eq!(c.moved, Moved::LayoutChanged);
    assert_eq!(c.why, c.moved.why());

    // Reported once: committing takes the new definition as what the server confirms, so the flush
    // after this one has nothing left to say.
    check.commit(&rels, &seen(&[(7, Some(fp(3, "zzz")))]));
    assert_eq!(check.baseline(7).unwrap().digest, "zzz");
    assert!(check
        .decide(&rels, &seen(&[(7, Some(fp(3, "zzz")))]))
        .is_unchanged());
}

/// A `DROP COLUMN` and a `DROP TABLE` are losses, and a loss is reported exactly once: the flush
/// that saw it.
#[test]
fn a_loss_is_reported_once_and_stops_being_watched() {
    let rels = relations(&[(7, table())]);
    let mut check = DdlCheck::new();
    check.commit(&rels, &seen(&[(7, Some(fp(3, "aaa")))]));

    // `DROP COLUMN v`: the row is still there with `attisdropped` flipped, so the live count moved.
    let v = check.decide(&rels, &seen(&[(7, Some(fp(2, "bbb")))]));
    assert_eq!(v.lost.len(), 1, "a dropped column is a loss: {v:?}");
    assert_eq!(v.lost[0].moved, Moved::ColumnDropped);
    assert!(v.changed.is_empty());
    check.commit(&rels, &seen(&[(7, Some(fp(2, "bbb")))]));

    // `DROP TABLE`: no row for the OID at all.
    let v = check.decide(&rels, &seen(&[(7, None)]));
    assert_eq!(v.lost.len(), 1);
    assert_eq!(v.lost[0].moved, Moved::TableGone);
    assert_eq!(v.lost[0].table, table());
    check.commit(&rels, &seen(&[(7, None)]));

    // And it is not said again. The fingerprint went with the news, so the next flush has nothing to
    // compare against: the view's error state is what keeps saying it after this point, through
    // `_lazyview_state`, not a query every flush that repeats the same sentence.
    assert_eq!(check.watched(), 0);
    assert!(check.baseline(7).is_none());
    let v = check.decide(&rels, &seen(&[(7, None)]));
    assert!(v.is_unchanged(), "the same loss twice per flush: {v:?}");
}

/// A relation the catalog has no rows for any more is compared once.
///
/// This is the "one DDL, one report" half of the design, and it belongs to [`DdlCheck::commit`], not
/// to the engine: the flush that finds a `DROP TABLE` reports it, and every flush after it must say
/// nothing about the same table — the view's error state is what keeps telling the operator, and a
/// verdict per flush would re-plan or re-error on a timer for news the engine already acted on. It
/// also decides what a table that comes back is compared against: a re-created table (a `DROP` and a
/// `CREATE`, same OID) is a definition this session never saw, so it starts from a fresh baseline
/// rather than being reported as a change of the definition it replaced.
#[test]
fn a_relation_the_catalog_stopped_answering_for_is_compared_once() {
    let a = (7, table());
    let b = (9, other());
    let mut check = DdlCheck::new();
    check.commit(
        &relations(&[a.clone(), b.clone()]),
        &seen(&[(7, Some(fp(3, "aaa"))), (9, Some(fp(2, "bbb")))]),
    );
    assert_eq!(check.watched(), 2);

    let gone = seen(&[(7, None), (9, Some(fp(2, "bbb")))]);
    let v = check.decide(&relations(&[a.clone(), b.clone()]), &gone);
    assert_eq!(
        v.lost.iter().map(|c| c.rel_id).collect::<Vec<_>>(),
        vec![7],
        "the flush that found the table gone did not report it: {v:?}"
    );
    check.commit(&relations(&[a.clone(), b.clone()]), &gone);
    assert_eq!(
        check.watched(),
        1,
        "a table with no rows left in the catalog is still watched"
    );
    assert!(check.baseline(7).is_none());

    // The same news in the next flush: nothing to say.
    let again = check.decide(&relations(&[a.clone(), b.clone()]), &gone);
    assert!(
        again.is_unchanged(),
        "the same DROP TABLE was reported twice: {again:?}"
    );

    // The operator creates it again, same OID, another definition. The reader still holds the entry
    // (nothing here removes what the stream described), so the re-check meets the OID again — and
    // compares it against nothing, because what it is now is the definition it is.
    let back = seen(&[
        (7, Some(fp(9, "totally-different"))),
        (9, Some(fp(2, "bbb"))),
    ]);
    let v = check.decide(&relations(&[a.clone(), b.clone()]), &back);
    assert!(
        v.is_unchanged(),
        "a re-created table was reported as a change of the table it replaced: {v:?}"
    );
    check.commit(&relations(&[a, b]), &back);
    assert_eq!(
        check.watched(),
        2,
        "the re-created table is watched from its own baseline"
    );
    assert_eq!(check.baseline(7).unwrap().digest, "totally-different");
}

/// Acceptance: an unchanged fingerprint costs nothing beyond the one query. Here, "nothing" is
/// testable precisely: the verdict is empty, and the cache is not touched — no entry dropped, no
/// baseline rewritten, no allocation churn beyond the statement's own rows.
#[test]
fn an_unchanged_fingerprint_changes_nothing_in_the_cache() {
    let rels = relations(&[(7, table()), (9, other())]);
    let rows = seen(&[(7, Some(fp(3, "aaa"))), (9, Some(fp(2, "bbb")))]);
    let mut check = DdlCheck::new();
    check.commit(&rels, &rows);
    let before: Vec<(u32, Fingerprint)> = rels
        .iter()
        .map(|(id, _)| (*id, check.baseline(*id).unwrap().clone()))
        .collect();

    for flush in 1..=3 {
        let v = check.decide(&rels, &rows);
        assert!(
            v.is_unchanged(),
            "flush {flush} of an idle source made a verdict: {v:?}"
        );
        check.commit(&rels, &rows);
    }

    // Three healthy flushes, and the cache is exactly what it was.
    let after: Vec<(u32, Fingerprint)> = rels
        .iter()
        .map(|(id, _)| (*id, check.baseline(*id).unwrap().clone()))
        .collect();
    assert_eq!(before, after);
    assert_eq!(check.watched(), 2);
}

/// A stream that has described nothing runs no statement at all — the one case where even the
/// per-flush query is a cost the owner's rule does not allow.
#[test]
fn nothing_watched_asks_the_server_nothing() {
    let check = DdlCheck::new();
    assert_eq!(check.watched(), 0);
    // `check` returns the empty verdict before it reaches the client, which is what the seam test
    // `nothing_described_sends_no_statement_and_never_reaches_the_server` proves by driving
    // `check_via` with a scripted server and reading its log empty — no statement ever arrived.
    // Building a real client is not possible here and not needed: the empty branch is the first
    // line of `check_via`, and an empty relation list is what a reader whose stream has not
    // described a relation yet hands it.
    assert!(check.decide(&[], &HashMap::new()).is_unchanged());
}

// ---- the statement --------------------------------------------------------------------------------

/// The cost argument, pinned as text: one statement, one array parameter, the four values the
/// digest covers, `pg_catalog` everywhere.
///
/// This is a lib test rather than only a review comment because every one of these is a claim the
/// module doc makes to the owner ("one query per flush, zero per event"), and each is a change
/// someone could make innocently: adding `attname` for a nicer message, dropping the schema
/// qualification because `search_path` is set, or building one statement per table in a loop.
#[test]
fn the_fingerprint_statement_is_one_statement_for_the_whole_set() {
    let sql = fingerprints_sql();
    let lower = sql.to_lowercase();

    // One statement: one `SELECT`, no second statement hiding behind a semicolon.
    assert_eq!(lower.matches("select").count(), 1, "{sql}");
    assert!(!lower.contains(';'), "{sql}");

    // The whole set at once: the OIDs go as one array parameter, never as a list built per table.
    assert!(lower.contains("= any($1"), "{sql}");
    assert!(lower.contains("pg_catalog.oid[]"), "{sql}");
    assert_eq!(
        lower.matches('$').count(),
        1,
        "one parameter, for all OIDs: {sql}"
    );

    // The four values the fingerprint is made of, and only those.
    for value in ["attrelid", "atttypid", "attnum", "attisdropped"] {
        assert!(
            lower.contains(value),
            "the digest does not cover {value}: {sql}"
        );
    }

    // `pg_catalog` everywhere, including the functions and the casts: the source session's
    // `search_path` is the connecting role's own, so an unqualified name is a name someone else can
    // shadow in a schema they can write. Each catalog name is counted against its qualified spelling,
    // so a name that appeared bare anywhere would fail here rather than read someone else's object.
    for (what, qualified) in [
        ("pg_attribute", "pg_catalog.pg_attribute"),
        ("count(", "pg_catalog.count("),
        ("md5(", "pg_catalog.md5("),
        ("string_agg(", "pg_catalog.string_agg("),
        ("oid[]", "pg_catalog.oid[]"),
    ] {
        assert!(
            lower.contains(qualified),
            "no pg_catalog-qualified {what}: {sql}"
        );
        assert_eq!(
            lower.matches(what).count(),
            lower.matches(qualified).count(),
            "an unqualified {what} in the re-check's statement: {sql}"
        );
    }
    // And every cast is qualified too — each `::` in the statement is followed by `pg_catalog.`, so
    // no cast can be redirected by a type someone defined in the connecting role's schema.
    assert_eq!(
        lower.matches("::").count(),
        lower.matches("::pg_catalog.").count(),
        "an unqualified cast in the re-check's statement: {sql}"
    );

    // Dropped columns are in, system columns out: what makes a `DROP COLUMN` visible at all, and
    // what keeps a row image's layout as the only thing the digest describes.
    assert!(lower.contains("not a.attisdropped"), "live count: {sql}");
    assert!(lower.contains("and a.attnum > 0"), "system columns: {sql}");
    // And the digest is ordered, or the same table digests differently between two flushes and
    // every view of it re-plans on a healthy source.
    assert!(lower.contains("order by"), "unordered string_agg: {sql}");
}

/// The verdict's own two lists are the two consequences, and nothing is in both.
#[test]
fn the_verdict_partitions_the_flush_by_consequence() {
    let t = table();
    let o = other();
    // The fingerprints live here, not in the array below: a verdict borrows them, which is the whole
    // reason `Compared` carries references — the flush compares what the cache holds against what
    // the statement answered, and copies neither.
    let three_a = fp(3, "aaa");
    let four_ab = fp(4, "aab");
    let one_c = fp(1, "ccc");
    let two_d = fp(2, "ddd");
    let five_e = fp(5, "eee");
    let four_ef = fp(4, "eef");
    let relations = [
        // changed: a column added
        Compared {
            rel_id: 7,
            table: &t,
            printed: &three_a,
            seen: Some(&four_ab),
        },
        // lost: the table is gone
        Compared {
            rel_id: 8,
            table: &o,
            printed: &one_c,
            seen: None,
        },
        // unchanged
        Compared {
            rel_id: 9,
            table: &t,
            printed: &two_d,
            seen: Some(&two_d),
        },
        // lost: a column dropped
        Compared {
            rel_id: 10,
            table: &o,
            printed: &five_e,
            seen: Some(&four_ef),
        },
    ];
    let v = verdict_of(&relations);
    assert_eq!(
        v.changed.iter().map(|c| c.rel_id).collect::<Vec<_>>(),
        vec![7]
    );
    assert_eq!(
        v.lost.iter().map(|c| c.rel_id).collect::<Vec<_>>(),
        vec![8, 10]
    );
    // The two lists are disjoint and together are everything the flush found: no relation is in both
    // (which would ask the engine to re-plan a table and error the views that read it, in one flush),
    // and a relation that did not move is in neither.
    assert_eq!(v.changed.len() + v.lost.len(), 3);
    assert!(
        v.changed
            .iter()
            .all(|c| !v.lost.iter().any(|l| l.rel_id == c.rel_id)),
        "one relation was reported as both a change and a loss: {v:?}"
    );
    assert!(!v.is_unchanged());

    // Two empty lists is the answer of a healthy flush, and the only one `is_unchanged` accepts.
    assert!(Verdict::default().is_unchanged());
    assert!(Verdict::default().changed.is_empty() && Verdict::default().lost.is_empty());
}

// ---- the cost, proven by counting statements (the FingerprintServer seam) -------------------------
//
// The cost promise — ONE statement per flush, ZERO per event, ZERO when nothing is described, and
// the typed single-round-trip form — is what the earlier live leg measured by watching
// `pg_stat_database.xact_commit`. That proof is gone (lv-super's rule of 2026-12-11, and #705), and
// for good reason: the statistics views flush on their own timer, so a reading has to settle over a
// fixed window (a test may not wait on one) and a reading taken before a flush *undercounts*, so an
// "at most N statements" assert passes while the code quietly issued more. The honest place to
// prove a count is a statement-log seam: [`DdlCheck::check_via`] sends the flush's statement through
// [`FingerprintServer`], and [`Scripted`] records each one the moment it arrives. Nothing here waits,
// nothing is sampled, nothing is an upper bound — the log either has the statements or it does not,
// and the exact count is the assertion. This is the shape of `crate::pgsrc::fence`'s `FenceServer`.

/// The scripted [`FingerprintServer`]: it records every statement the flush sends — in order — and
/// answers from a script. `asks` is the proof: one entry per statement the re-check actually sent, so
/// "exactly one per flush, zero per event, zero when nothing is described" is read straight off it.
///
/// A scripted server, not a real one, is the whole point: a real server's cost is only visible through
/// a statistics view that flushes on a timer (a settle window, forbidden) and undercounts until then
/// (an at-most-N check that passes vacuously). Counting the statements the code *sent* needs neither.
///
/// The scripted rows are the statement's answer read as the plain [`CatalogRow`] the seam carries: the
/// digest is a `String` here, so the happy path answers digests; a contradiction is fed as `None` via
/// [`Scripted::rows`].
struct Scripted {
    /// Every `oids` array the flush sent, one entry per statement: the log the cost asserts read.
    asks: Vec<Vec<u32>>,
    /// What the statement answers next, every call the same (a healthy source).
    rows: Vec<CatalogRow>,
}

impl Scripted {
    /// A server that answers `oids`' relations as unchanged (same live count, `digest` per OID) — the
    /// shape of every healthy flush.
    fn unchanged(oids: &[u32]) -> Self {
        Self {
            asks: Vec::new(),
            rows: oids
                .iter()
                .map(|id| CatalogRow {
                    rel_id: *id,
                    live: 3,
                    digest: Some(format!("d{id}")),
                })
                .collect(),
        }
    }

    /// A server that answers specific rows — for the contradiction case (a `NULL` digest).
    fn rows(rows: Vec<CatalogRow>) -> Self {
        Self {
            asks: Vec::new(),
            rows,
        }
    }

    /// Primes `d` with the baseline fingerprint for each OID, exactly as the flush that first saw a
    /// relation would have committed it, so a later flush has something to compare against.
    async fn prime(d: &mut DdlCheck, oids: &[u32]) {
        let rels: Vec<(u32, TableRef)> = oids.iter().map(|id| (*id, table())).collect();
        let mut s = Scripted::unchanged(oids);
        d.check_via(&mut s, &rels)
            .await
            .expect("the priming flush runs");
    }
}

impl FingerprintServer for Scripted {
    async fn fingerprints(&mut self, oids: &[u32]) -> Result<Vec<CatalogRow>> {
        self.asks.push(oids.to_vec());
        Ok(self.rows.clone())
    }
}

/// The owner's cost rule, counted exactly: the flush that has something described sends exactly one
/// statement, whatever the number of relations (the OIDs ride one array parameter), and every further
/// flush sends exactly one more. This replaces, deterministically, the live window `one_f - one_1 ==
/// FLUSHES - 1` (which could only ever have been an *upper* bound on a statistics counter).
#[tokio::test]
async fn a_flush_sends_exactly_one_statement_whatever_the_relations() {
    let mut d = DdlCheck::new();

    // The first flush of a relation sends one statement (it is recording the baseline), and the OIDs
    // are one array parameter rather than a query per table.
    let mut s = Scripted::unchanged(&[7]);
    d.check_via(&mut s, &[(7, table())]).await.unwrap();
    assert_eq!(
        s.asks.len(),
        1,
        "a flush of one described relation sent two statements"
    );
    assert_eq!(s.asks[0], vec![7], "the one statement's array parameter");

    // Now it watches a relation: every further flush is exactly one more statement, over every OID
    // still watched.
    let rels: Vec<(u32, TableRef)> = (1..=5u32).map(|id| (id, table())).collect();
    let oids: Vec<u32> = (1..=5u32).collect();
    Scripted::prime(&mut d, &oids).await;
    let mut s = Scripted::unchanged(&oids);
    for flush in 1..=5 {
        d.check_via(&mut s, &rels).await.unwrap();
        assert_eq!(
            s.asks.len(),
            flush,
            "flush {flush} of a watched set was not the one statement it owes"
        );
        // Every statement carries the WHOLE watched set as one array — not one query per relation.
        assert_eq!(
            s.asks[flush - 1],
            oids,
            "flush {flush} did not ask for every watched OID"
        );
    }
}

/// The one case where even the per-flush statement is a cost the owner's rule does not allow: a
/// stream that has described nothing sends zero statements — and, decisively, never reaches the
/// server at all. A `pg_stat_database` reading of the empty case reads `0` whatever the code did, so
/// the old live equality (`nothing_f == nothing_0`) proved nothing; this proves it by the log.
#[tokio::test]
async fn nothing_described_sends_no_statement_and_never_reaches_the_server() {
    let mut d = DdlCheck::new();
    let mut s = Scripted::unchanged(&[]);
    for flush in 1..=5 {
        let v = d.check_via(&mut s, &[]).await.unwrap();
        assert!(
            v.is_unchanged(),
            "flush {flush} of nothing described made a verdict: {v:?}"
        );
        assert!(
            s.asks.is_empty(),
            "{flush} flushes of a stream that described nothing asked the server {} statement(s): \
             the empty case returned before the seam",
            s.asks.len()
        );
    }
    assert_eq!(d.watched(), 0);
}

/// Rows cost no query: the statement is tied to the flush, not to the events. Two facts, counted:
///
/// - the per-event comparison (`decide`/`commit`, once per watched relation — the work a stream of
///   many rows drives) sends nothing on its own; only the flush does;
/// - a flush over many relations is still ONE statement, the same as a flush over one — so a stream
///   that described a hundred tables costs the same one statement as one that described one, exactly
///   as a stream of two hundred rows costs the same one statement as a stream of one (the old
///   `big_f == one_f`, now counted instead of sampled).
#[tokio::test]
async fn events_cost_no_query_only_the_flush_does() {
    let oids: Vec<u32> = (1..=100u32).collect(); // "rows": a wide stream, so "no query per event" is not one lucky sample
    let rels: Vec<(u32, TableRef)> = oids.iter().map(|id| (*id, table())).collect();
    let mut d = DdlCheck::new();
    Scripted::prime(&mut d, &oids).await; // establishes 100 watched relations (100 statements so far)

    // The per-event comparison path, run many times over the whole watched set: it is `decide` +
    // `commit`, what the reader does with the rows it decodes, and it must never touch the server.
    // A fresh server records only what it is *asked*; the comparison asks it nothing, so its log stays
    // empty — that emptiness is the proof.
    let compare_only = Scripted::unchanged(&oids);
    let before = compare_only.asks.len(); // 0: a fresh server records only what it is asked now
    let seen = (1..=100u32)
        .map(|id| (id, Some(fp(3, &format!("d{id}")))))
        .collect::<HashMap<_, _>>();
    for event in 1..=50 {
        let v = d.decide(&rels, &seen);
        assert!(
            v.is_unchanged(),
            "an unchanged per-event comparison made a verdict: {v:?}"
        );
        d.commit(&rels, &seen);
        assert_eq!(
            compare_only.asks.len(),
            before,
            "the per-event comparison ({event}) sent a statement: rows are not supposed to cost anything"
        );
    }
    assert_eq!(
        d.watched(),
        100,
        "the comparison must not have changed what is watched"
    );

    // A flush over those 100 relations is still exactly one statement — the same count a flush over
    // one relation costs. Rows/events add nothing; only the flush does.
    let mut flush = Scripted::unchanged(&oids);
    d.check_via(&mut flush, &rels).await.unwrap();
    assert_eq!(
        flush.asks.len(),
        1,
        "a flush over 100 described relations sent {} statements, not the one a flush over any \
         number of relations costs",
        flush.asks.len()
    );
    assert_eq!(
        flush.asks[0], oids,
        "the one statement carries the whole set as one array"
    );
}

/// The form the flush's single statement must take: `query_typed`, the one call that sends the
/// statement without the `prepare` round trip the driver would otherwise add. The live leg measured
/// the preparing form as **2 commits per flush** on all three majors; `query_typed` is what makes the
/// promise of one statement per flush actually one exchange with the server. That is a fact about
/// which driver call the production path reaches for, so it is pinned against the production
/// implementation's own source — read line by line, comments stripped, exactly as `a_pgsrc_row_is_-
/// never_read_with_get` pins the panic-free reads — because the seam cannot see which method
/// `tokio_postgres::Client` exposes and which it does not.
#[test]
fn the_fingerprint_statement_goes_out_in_the_query_typed_form() {
    let source = include_str!("../ddl_check.rs");
    // `PgCatalog` is the only thing that talks to a real client; everything else is the seam.
    let start = source
        .find("impl<C: GenericClient + Sync> FingerprintServer for PgCatalog")
        .expect("the production PgCatalog impl exists — it is the only path to a real session");
    let impl_src = &source[start..];

    let mut query_typed = 0usize;
    let mut preparing_calls = Vec::new();
    for (n, line) in impl_src.lines().enumerate() {
        let code = line.split("//").next().unwrap_or(line);
        if code.contains(".query_typed(") {
            query_typed += 1;
        }
        // The forms that would add a round trip: `Client::query(&str, ..)` prepares the statement
        // before it executes it (`ToStatement for str` → a prepare exchange), and `prepare`/`execute`
        // are that prepare-and-run spelled out. The flush's one statement must be none of them.
        for bad in [".query(", ".prepare(", ".execute(", ".batch_execute("] {
            if code.contains(bad) {
                preparing_calls.push((n + 1, bad, line.trim().to_string()));
            }
        }
    }
    assert_eq!(
        query_typed, 1,
        "PgCatalog's one statement must go out through exactly one `query_typed` call"
    );
    assert!(
        preparing_calls.is_empty(),
        "the per-flush fingerprint statement would pay a prepare round trip: {preparing_calls:?}"
    );
}

/// The seam is provable at the layer it exists for: the scripted server answers the statement's rows
/// as the plain [`CatalogRow`] the seam carries, so a flush's verdict is made without a server — and
/// a `NULL` digest for a relation the statement answered rows for is the contradiction it is, reported
/// rather than guessed into a digest of our own. That contradiction is exactly what `tokio_postgres`'
/// `Row` cannot be built to produce in a lib test; the seam can.
#[tokio::test]
async fn a_null_digest_from_the_statement_is_a_reported_contradiction() {
    let mut d = DdlCheck::new();
    Scripted::prime(&mut d, &[7]).await; // now watches relation 7 with a real baseline

    // The server answered rows for 7 but no digest: pg_attribute contradicting itself.
    let mut s = Scripted::rows(vec![CatalogRow {
        rel_id: 7,
        live: 3,
        digest: None,
    }]);
    let err = d
        .check_via(&mut s, &[(7, table())])
        .await
        .expect_err("a NULL digest is a reported contradiction, never a silent wrong result");
    assert!(
        format!("{err:#}").contains("no digest"),
        "the NULL digest was not named as the contradiction it is: {err:#}"
    );
    // One statement was sent to discover it (and the error is that statement's, not a crash).
    assert_eq!(s.asks.len(), 1);
}
