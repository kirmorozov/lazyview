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
    // `check` returns the empty verdict before it reaches the client; the live leg measures the same
    // fact on a real server through `pg_stat_database.xact_commit`
    // (`pgsrc_ddl_check_rows_cost_no_query_and_a_flush_costs_one`). Building a client is not
    // possible here and not needed: the branch is the first line of `check`, and an empty relation
    // list is what a reader whose stream has not described a relation yet hands it.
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
