//! Per-thread allocation counting, for the tests of the dedup core's hot path (`src/dedup/`,
//! `src/intset.rs`). Declared `#[cfg(test)] mod alloc_measure;` from `lib.rs`, so the
//! `#[global_allocator]` below is compiled only into the lib's own test binary: no non-test build
//! sees this file, and the only `#[global_allocator]` that ships in a binary is the musl-only
//! mimalloc of `src/main.rs`, the memory-return allocator of the shipped image (a glibc build
//! keeps the system one, as does the library; besides the test ones, like the counting allocator
//! here and the one of `tests/otel_off_free.rs`).
//!
//! `count` runs a closure and reports how many allocations the *calling* thread made while it
//! ran, so `#[test]`s running in parallel on other threads cannot perturb the number. Build the
//! data under test outside the counted window and warm the function up first: a first call can
//! pay a one-off (a hash table's first allocation, a lazy seed) that is not the code's cost.
//!
//! The numbers the asserts pin are stated as a `BASELINE_*` (what the same scenario cost on the
//! unmodified code) and an `AFTER_*` (what it costs now) pair, so a future "optimisation" that
//! allocates again fails here instead of in a profile.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::hint::black_box;

use mysql_async::binlog::row::BinlogRow;
use mysql_async::binlog::value::BinlogValue;
use mysql_async::consts::ColumnType;
use mysql_async::Value;

use crate::datum::{Datum, RowImage};
use crate::dedup::buffer::IdSet;
use crate::dedup::consumer::changed;
use crate::dedup::key::Key;

thread_local! {
    // Const-initialized and non-`Drop`: touching these from inside the allocator cannot itself
    // allocate (no lazy init, no TLS destructor to register).
    static ALLOCS: Cell<usize> = const { Cell::new(0) };
    static BYTES: Cell<usize> = const { Cell::new(0) };
    static ON: Cell<bool> = const { Cell::new(false) };
}

struct Counting;

// SAFETY: every call delegates to `System` with the same `Layout` and returns its pointer
// unchanged; the hook only tallies the calling thread's successful allocations while its own
// flag is on. `dealloc` adds nothing.
// The one `unsafe` in the crate: a `#[global_allocator]` must implement `GlobalAlloc`,
// whose trait methods are `unsafe fn`. This is the counting allocator of the unit tests
// (`cfg(test)` only, never shipped); the safety argument is above.
#[allow(unsafe_code)]
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let p = unsafe { System.alloc(layout) };
        if !p.is_null() && ON.with(|on| on.get()) {
            ALLOCS.with(|c| c.set(c.get() + 1));
            BYTES.with(|c| c.set(c.get().saturating_add(layout.size())));
        }
        p
    }

    unsafe fn dealloc(&self, p: *mut u8, layout: Layout) {
        unsafe { System.dealloc(p, layout) };
    }
}

#[global_allocator]
static COUNTING: Counting = Counting;

/// Runs `f` on this thread, returning its value and the number of allocations this thread made
/// while it ran (allocations of other threads are not counted). `pub(crate)` for its two consumers
/// outside this module: the nightly scaling check (`src/scale_check.rs`) and `accumulate`'s
/// cascade-pot cost pin.
pub(crate) fn count<T>(f: impl FnOnce() -> T) -> (T, usize) {
    let (out, n, _) = count_bytes(f);
    (out, n)
}

/// As [`count`], but also returns the bytes requested from the allocator. The counters are reset
/// immediately before `f` runs, so a caller can measure one hot-path call without setup allocations.
pub(crate) fn count_bytes<T>(f: impl FnOnce() -> T) -> (T, usize, usize) {
    ALLOCS.with(|c| c.set(0));
    BYTES.with(|c| c.set(0));
    ON.with(|on| on.set(true));
    let out = f();
    let n = ALLOCS.with(|c| c.get());
    let bytes = BYTES.with(|c| c.get());
    ON.with(|on| on.set(false));
    (out, n, bytes)
}

/// Reports a measured cost, so `cargo test --lib alloc_measure -- --nocapture` shows every
/// scenario's number next to the constants that pin it. `pub(crate)` so a pin that lives with the
/// code it measures (the engine's row branch) prints its number the same way.
pub(crate) fn report(what: &str, n: usize, baseline: &str) {
    println!("alloc_measure: {what} = {n} allocations (unmodified code: {baseline})");
}

/// The size of every `IdSet` scenario: bounded, like a worker's chunk budget.
const N: usize = 64;

/// The integer ids of a scenario, in the `IntSet`'s own encoding (`from_i64`, which keeps the
/// `u64` order equal to the `i64` order).
fn ids(n: usize) -> Vec<u64> {
    (1..=n as i64).map(crate::intset::from_i64).collect()
}

/// `n` integer ids, `1..=n`.
fn ints(n: usize) -> IdSet {
    let mut s = IdSet::default();
    for v in ids(n) {
        s.insert_int(v);
    }
    s
}

/// `n` tuple ids, `b"t0"` .. `b"t{n-1}"` (a one-part `Bytes` id, so none of them lands in the
/// integers).
fn tuples(n: usize) -> IdSet {
    let mut s = IdSet::default();
    for i in 0..n {
        assert!(s.insert_tuple(Box::new([Datum::Bytes(format!("t{i}").into_bytes())])));
    }
    s
}

// ---------------------------------------------------------------- the two measured fixes ----

/// `Key::from_text` proved canonicity with `n.to_string()`, which allocates a `String` for every
/// key that parses as `i64`; the fix checks the text's shape instead. Measured on the unmodified
/// base (origin/main a9f03c1) with the scenario below: one allocation per call, none after.
const BASELINE_FROM_TEXT: usize = 1; // measured on origin/main a9f03c1: the `to_string` per key
const AFTER_FROM_TEXT: usize = 0;

/// `IdSet::take` moved the integers through a `Vec<u64>` from `IntSet::pop_smallest` and
/// re-inserted them one by one, so taking a whole space cost that `Vec` plus every hash insert of
/// `out.ints`. Baseline / after, for taking all `N` integers of one space.
const BASELINE_TAKE_INTS: usize = 8; // measured on origin/main a9f03c1: the pop_smallest Vec +
                                     // every hash insert of `out.ints`
const AFTER_TAKE_INTS: usize = 0;

/// `IdSet::take` cloned every tuple into an intermediate `Vec` before removing and re-inserting
/// it, so taking a whole space cost the `Vec` plus a `Box<[Datum]>` and the `Bytes` payload per
/// id. Baseline / after, for taking all `N` tuple ids of one space.
const BASELINE_TAKE_TUPLES: usize = 135; // measured on origin/main a9f03c1: the intermediate Vec
                                         // plus a `Box<[Datum]>` and a `Bytes` payload per id
const AFTER_TAKE_TUPLES: usize = 0;

/// The partial paths (`n` below the space's size): the integer one keeps its `pop_smallest` `Vec`
/// (7 allocations); the tuple one moved to `extract_if`, which drains the ids out without cloning
/// them — an `ExtractIf` dropped before it is exhausted retains the rest, so the set loses exactly
/// the taken ids. The tuple partial path now costs 1 allocation (the `out.keys.reserve(k)`), down
/// from 70: the intermediate `Vec<Tuple>` and the per-id clone + re-insert are gone. Pinned here
/// so that stays true.
const BASELINE_TAKE_PARTIAL_INTS: usize = 7; // measured on origin/main a9f03c1
const BASELINE_TAKE_PARTIAL_TUPLES: usize = 1; // extract_if: the reserve(k) only, was 70 (clone + re-insert per id)

// The reductions themselves, checked at compile time: a change that stops these paths from being
// cheaper than the unmodified code fails to build, not just to run.
const _: () = assert!(AFTER_FROM_TEXT < BASELINE_FROM_TEXT);
const _: () = assert!(AFTER_TAKE_INTS < BASELINE_TAKE_INTS);
const _: () = assert!(AFTER_TAKE_TUPLES < BASELINE_TAKE_TUPLES);

#[test]
fn from_text_numeric_path_allocates_nothing() {
    for s in ["42", "-7", "0"] {
        black_box(Key::from_text(s)); // warm-up: outside the counted window
        let (k, n) = count(|| black_box(Key::from_text(black_box(s))));
        assert!(matches!(k, Key::Int(_)), "{s:?} must stay an Int key");
        // The whole cost of the numeric path was the proof of canonicity; the same call must now
        // touch the allocator not at all.
        assert_eq!(
            n, AFTER_FROM_TEXT,
            "from_text({s:?}): {n} allocations (expected {AFTER_FROM_TEXT}, \
             unmodified baseline {BASELINE_FROM_TEXT})"
        );
        report(
            &format!("from_text({s:?}) numeric"),
            n,
            "1 (the `to_string`)",
        );
    }
    // The non-canonical arm keeps its `Vec` + `Box`: the counter must still see real work, or the
    // zero above would only prove the harness is deaf.
    let (k, n) = count(|| black_box(Key::from_text(black_box("A-1"))));
    assert!(matches!(k, Key::Tuple(_)), "\"A-1\" must stay a Tuple key");
    assert!(
        n >= 2,
        "the Bytes arm must still allocate its Vec + Box, got {n}"
    );
    report("from_text(\"A-1\") Bytes arm", n, "2 (the Vec + Box)");
}

#[test]
fn take_all_ints_allocates_less() {
    let mut set = ints(N);
    black_box(set.take(1)); // warm-up
    let mut set = ints(N);
    let (out, n) = count(|| black_box(set.take(N)));
    assert!(
        n < BASELINE_TAKE_INTS,
        "IdSet::take all {N} ints: {n} allocations, unmodified baseline {BASELINE_TAKE_INTS} \
         (the pop_smallest Vec plus a hash insert per id) — taking a whole space must move its set"
    );
    assert_eq!(
        n, AFTER_TAKE_INTS,
        "IdSet::take all {N} ints: {n} allocations, expected {AFTER_TAKE_INTS} (a move)"
    );
    report("IdSet::take all ints", n, "8");
    assert!(set.is_empty(), "a take-all leaves the space empty");
    assert_eq!(out.keys.len(), 0);
    assert_eq!(
        out.ints.to_sorted_vec(),
        ids(N),
        "the same integers, ascending"
    );
}

#[test]
fn take_all_tuples_allocates_less() {
    let mut set = tuples(N);
    black_box(set.take(1)); // warm-up
    let mut set = tuples(N);
    let (out, n) = count(|| black_box(set.take(N)));
    assert!(
        n < BASELINE_TAKE_TUPLES,
        "IdSet::take all {N} tuples: {n} allocations, unmodified baseline {BASELINE_TAKE_TUPLES} \
         (the intermediate Vec plus a boxed slice and a payload per id) — taking a whole space \
         must move its set"
    );
    assert_eq!(
        n, AFTER_TAKE_TUPLES,
        "IdSet::take all {N} tuples: {n} allocations, expected {AFTER_TAKE_TUPLES} (a move)"
    );
    report("IdSet::take all tuples", n, "135");
    assert!(set.is_empty(), "a take-all leaves the space empty");
    assert_eq!(out.ints.len(), 0);
    assert_eq!(out.keys.len(), N, "every tuple id moved out");
}

#[test]
fn take_partial_ints_keeps_its_cost() {
    let mut set = ints(N);
    let (out, n) = count(|| black_box(set.take(N / 2)));
    assert!(
        n >= 1,
        "the partial integer path still pays the pop_smallest Vec, got {n}"
    );
    assert!(
        n <= BASELINE_TAKE_PARTIAL_INTS,
        "IdSet::take {}/{} ints: {n} allocations regressed against the baseline {}",
        N / 2,
        N,
        BASELINE_TAKE_PARTIAL_INTS,
    );
    report("IdSet::take half of the ints", n, "7");
    assert_eq!(
        out.ints.to_sorted_vec(),
        ids(N / 2),
        "the smallest half, ascending"
    );
    assert_eq!(
        set.ints.to_sorted_vec(),
        ids(N)[N / 2..].to_vec(),
        "the rest stays pending for the next chunk"
    );
}

#[test]
fn take_partial_tuples_keeps_its_cost() {
    let mut set = tuples(N);
    let (out, n) = count(|| black_box(set.take(N / 2)));
    assert!(
        n <= BASELINE_TAKE_PARTIAL_TUPLES,
        "IdSet::take {}/{} tuples: {n} allocations regressed against the baseline {}",
        N / 2,
        N,
        BASELINE_TAKE_PARTIAL_TUPLES,
    );
    report(
        "IdSet::take half of the tuples",
        n,
        "1 (the reserve, was 70: clone + re-insert per id)",
    );
    assert_eq!(out.keys.len(), N / 2);
    assert_eq!(set.keys.len(), N / 2);
    let mut left = out.keys.clone();
    left.extend(set.keys.clone());
    assert_eq!(left, tuples(N).keys, "nothing lost and nothing duplicated");
}

/// The contract `Buffer::take` (and with it the worker's chunk drain at `Core::due`) relies on:
/// at most `n` ids, the integers ascending first, then tuples; a budget that covers only the
/// integers leaves the tuples for the next chunk. Pinned for both the moved and the copied paths.
#[test]
fn take_hands_out_the_same_ids_as_before() {
    let mut set = ints(N);
    for i in 0..N {
        assert!(set.insert_tuple(Box::new([Datum::Bytes(format!("u{i}").into_bytes())])));
    }
    assert_eq!(set.len(), 2 * N);

    assert!(set.take(0).is_empty(), "a zero budget takes nothing");

    // A budget of exactly the integers: they go, the tuples wait.
    let out = set.take(N);
    assert_eq!(out.ints.len() as usize, N);
    assert_eq!(out.keys.len(), 0, "no tuple id crosses the budget");
    let keys = out.to_keys();
    assert_eq!(
        keys.iter()
            .map(|k| match k {
                Key::Int(u) => crate::intset::to_i64(*u),
                Key::Tuple(_) => unreachable!("an integer id"),
            })
            .collect::<Vec<i64>>(),
        (1..=N as i64).collect::<Vec<i64>>(),
        "integers ascending"
    );

    // The next chunk takes the tuples.
    let out = set.take(N);
    assert_eq!(out.keys.len(), N);
    assert!(set.is_empty());
    assert!(set.take(N).is_empty(), "an empty space hands out nothing");

    // A mixed budget: half the integers, and the tuples only if the integers run out.
    let mut set = ints(N);
    for i in 0..N {
        set.insert_tuple(Box::new([Datum::Bytes(format!("u{i}").into_bytes())]));
    }
    let out = set.take(N / 2);
    assert_eq!(out.ints.len() as usize, N / 2);
    assert_eq!(out.keys.len(), 0);
    let out = set.take(2 * N);
    assert_eq!(out.len(), 3 * N / 2, "everything that is left");
    assert!(set.is_empty());
}

// ------------------------------------------------ S1b: the neutral row image costs nothing extra ----

/// The compare of two images the core did before S1b, kept here as the baseline:
/// [`crate::dedup::consumer::changed`]'s body of `origin/main`, over the two `&BinlogRow`s the core
/// took then instead of one [`RowImage`] each. A row event that reads `true` walks the whole mask,
/// which is the shape of an ordinary UPDATE.
fn changed_binlog_rows(before: &BinlogRow, after: &BinlogRow, mask: &[bool]) -> bool {
    mask.iter().enumerate().any(|(c, &m)| {
        m && (before.as_ref(c) != after.as_ref(c)
            || matches!(after.as_ref(c), Some(BinlogValue::JsonDiff(_))))
    })
}

/// The per-row compare of a full image over `COLS` columns: nothing on the unmodified code, and
/// nothing now — the neutral image borrows the row it replaced, so it has no work of its own.
/// Both numbers are zero, so the test's point is the equality of the two runs, asserted below,
/// rather than a reduction: a wrapper that started allocating would fail that, and so would a
/// baseline that measured nothing.
const BASELINE_CHANGED_ROW: usize = 0;
const AFTER_CHANGED_ROW: usize = 0;

/// What an UPDATE of one row costs the de-duplication core at the row boundary, before and after
/// S1b: the same compare, allocation for allocation, one run through the `&BinlogRow` pair the core
/// took and one through the [`RowImage`] it takes now. The layout half of the same claim — that an
/// image is no bigger to pass than the reference it wraps — is the compile-time check in
/// [`crate::datum::RowImage`].
#[test]
fn a_row_image_reads_a_binlog_row_at_the_same_cost() {
    const COLS: usize = 8;
    let row = |last: i64| {
        let values: Vec<Option<BinlogValue<'static>>> = (0..COLS)
            .map(|c| {
                Some(BinlogValue::Value(Value::Int(if c + 1 == COLS {
                    last
                } else {
                    c as i64
                })))
            })
            .collect();
        let columns = (0..COLS).map(|_| mysql_async::Column::new(ColumnType::MYSQL_TYPE_LONGLONG));
        BinlogRow::new(values, columns.collect())
    };
    let (before, after) = (row(1), row(2));
    let mask = [true; COLS];
    let (b, a) = (RowImage::Binlog(&before), RowImage::Binlog(&after));
    black_box(changed(b, a, &mask)); // warm-up: outside the counted window
    black_box(changed_binlog_rows(&before, &after, &mask));

    let (same_now, n_now) =
        count(|| black_box(changed(black_box(b), black_box(a), black_box(&mask))));
    let (same_then, n_then) = count(|| {
        black_box(changed_binlog_rows(
            black_box(&before),
            black_box(&after),
            black_box(&mask),
        ))
    });
    assert!(same_now && same_then, "a row that changed is a row");
    assert_eq!(
        n_now, n_then,
        "the neutral image costs {n_now} allocations where the binlog pair cost {n_then}: the \
         wrapper must add nothing to the row path"
    );
    assert_eq!(
        n_now, AFTER_CHANGED_ROW,
        "the row compare costs {n_now} allocations, expected {AFTER_CHANGED_ROW}"
    );
    report("changed() over one full 8-column image", n_now, "0");
    assert_eq!(
        n_then, BASELINE_CHANGED_ROW,
        "the baseline itself must measure {BASELINE_CHANGED_ROW}, or the equality above proves \
         nothing"
    );
}

// ------------------------------------- S2h: a PostgreSQL row costs nothing to read into an image --

/// The eight columns of the measured row, in the shape the catalog loader answers them for the
/// integers of the map (`data_type` and `column_type` as
/// [`crate::pgsrc::catalog::catalog_types`] gives them; the caps are the flavor's defaults and
/// enter no decode). Text columns are deliberately not in this row: their [`Datum`] allocates the
/// bytes it holds, which would measure the value rather than the read.
fn pg_columns() -> Vec<crate::catalog::Column> {
    (0..PG_COLS)
        .map(|c| {
            crate::catalog::Column::new(
                &format!("c{c}"),
                "integer",
                "integer",
                None,
                None,
                None,
                false,
            )
        })
        .collect()
}

const PG_COLS: usize = 8;

/// The record builders beside the decoder, so this measures the bytes a publisher writes.
use crate::pgoutput::build::new_tuple;

/// One pgoutput `'I'` record of eight integer cells, the last one `last`: the same row shape as
/// [`a_row_image_reads_a_binlog_row_at_the_same_cost`]'s, in the text a publisher prints.
fn pg_record(last: i64) -> Vec<u8> {
    let texts: Vec<String> = (0..PG_COLS)
        .map(|c| (if c + 1 == PG_COLS { last } else { c as i64 }).to_string())
        .collect();
    crate::pgoutput::build::insert(
        1,
        &texts
            .iter()
            .map(|t| crate::pgoutput::build::Cell::Text(t.as_str()))
            .collect::<Vec<_>>(),
    )
}

/// The shape the MySQL family decodes a row into, and the shape this family's row read refuses to
/// take: every cell converted to a [`Datum`] up front and kept in a vector per image, so the core
/// can index it. That vector is the cost the lazy [`crate::datum::PgRowImage`] replaces, asked of
/// the image's own public reader: one call is one image, which is what a row pays per side.
fn pg_value_row(tuple: crate::pgoutput::Tuple<'_>, cols: &[crate::catalog::Column]) -> Vec<Datum> {
    let img = crate::datum::PgRowImage::new(tuple);
    (0..img.len())
        .map(|slot| img.datum(slot, &cols[slot]))
        .collect()
}

/// The row read of a PostgreSQL row costs **nothing**: the image borrows the record's bytes, the
/// cells are parsed by the core's own asks, and the relation's layout is held by reference rather
/// than cloned per row (the hot-path rule of PR S2h's addendum, which the type enforces — see
/// [`crate::pgsrc::relation::RowRead`]). The baseline is the vector-per-image shape above, the one
/// this design refuses, so the pair says what the row read costs *and* what it does not.
const BASELINE_PG_ROW: usize = 2;
const AFTER_PG_ROW: usize = 0;

/// The PostgreSQL arm of the row boundary, measured the way the MySQL decode of #609/#611 was:
/// the same eight-column UPDATE read once through the lazy image and once through the eager value
/// vectors the design replaced, allocation for allocation.
#[test]
fn a_pg_row_image_reads_an_eight_column_row_at_no_cost() {
    let (old, new) = (pg_record(1), pg_record(2));
    let cols = pg_columns();
    let mask = [true; PG_COLS];
    let (b, a) = (
        RowImage::Pg(&crate::datum::PgRowImage::new(
            crate::pgoutput::build::new_tuple(&old),
        )),
        RowImage::Pg(&crate::datum::PgRowImage::new(
            crate::pgoutput::build::new_tuple(&new),
        )),
    );
    // Warm-up outside the counted window: the first call through a code path can pay a one-off.
    black_box(changed(black_box(b), black_box(a), black_box(&mask)));
    black_box(pg_value_row(black_box(new_tuple(&old)), black_box(&cols)));
    black_box(pg_value_row(black_box(new_tuple(&new)), black_box(&cols)));

    let (same_now, n_now) =
        count(|| black_box(changed(black_box(b), black_box(a), black_box(&mask))));
    // One UPDATE is both of its images read: the two vectors are the per-row cost of the shape the
    // lazy image replaced.
    let (eager, n_then) = count(|| {
        let before = black_box(pg_value_row(black_box(new_tuple(&old)), black_box(&cols)));
        let after = black_box(pg_value_row(black_box(new_tuple(&new)), black_box(&cols)));
        black_box((before.len(), after.len()))
    });
    assert!(same_now, "a row that changed is a row");
    assert_eq!(
        eager,
        (PG_COLS, PG_COLS),
        "the baseline really did build a row of values on each side"
    );
    assert_eq!(
        n_now, AFTER_PG_ROW,
        "reading both images of an 8-column PostgreSQL row costs {n_now} allocations, expected \
         {AFTER_PG_ROW} (the image holds the record's bytes and the layout by reference)"
    );
    assert_eq!(
        n_then, BASELINE_PG_ROW,
        "the eager shape must measure {BASELINE_PG_ROW} (the two value vectors), or the \
         comparison above proves nothing"
    );
    assert!(
        n_now < n_then,
        "the lazy image costs {n_now} where the value vectors cost {BASELINE_PG_ROW}"
    );
    report(
        "changed() over one full 8-column pgoutput image",
        n_now,
        "2 (the value vectors of the eager shape)",
    );
}
