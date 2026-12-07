//! The library's public surface, named from OUTSIDE the crate.
//!
//! Why this file exists (lv-super's request of 2026-12-07, on lwf-super's report of the same day):
//! lazy-wire-fire is replacing its vendored copies of the shared modules with a git dependency on
//! this crate, and the entire API gap that report found was **seven** items that were
//! `pub(crate)` — plus the trait impls its host code builds on, which a future "this is internal"
//! cleanup could delete. Neither is visible from inside the crate: a `pub(crate)` item compiles at
//! a `crate::` path exactly as a `pub` one does, and a trait impl compiles whether or not anybody
//! outside can call it. So this is a separate crate — `tests/` — that names every one of them the
//! way a dependent must: `lazyview::…`. If any of them stops being public, or an impl goes away,
//! this file stops compiling.
//!
//! Where it runs: the `nodefault` CI leg (`cargo test --no-default-features --features
//! roaring,testkit --test public_surface`) as well as the ordinary unit-test job. The `nodefault`
//! run is the one that means something — there, `pub` is "public to lazy-wire-fire", not "public to
//! the engine next door", which is the guarantee lazy-wire-fire is being given.
//!
//! The seven (lwf's per-use table: `tmp/…/uses.md`, 900 sites, built from rustc's own view):
//!
//! | item | what the host does with it |
//! |---|---|
//! | [`lazyview::catalog::HEX_PARAM`] | compares a rendered parameter against the crate's own marker for "bytes travel as `UNHEX` text" — a private copy in the host would be a second authority for a wire detail |
//! | [`lazyview::source::parse_set`] | reads the GTID set its status row saved, to resume from it |
//! | [`lazyview::source::merge_gtid`] | folds each transaction's GTID into the resumed set |
//! | [`lazyview::source::render_set`] | writes the resumed set back to the status row |
//! | [`lazyview::source::mysql::GtidSet`] | the type of the host's resumed-set field |
//! | [`lazyview::source::mysql::gtid_missing`] | what `/status` reports: the set one side is still missing |
//! | [`lazyview::source::Undecodable::tag`] | its `undecodable` unit test builds the crate's own log tag to assert what gets logged |
//!
//! `Undecodable::tag` is the one of the seven that is not `testkit`-only: the crate's own reader
//! calls it (`src/binlog/stream.rs`) on every event it cannot decode, so it is product code with a
//! test caller, not a test helper.
//!
//! A ninth item joined them on lv-super's ruling of 2026-12-07, after lwf-super reported that
//! lazy-wire-fire's #612 migration calls `binlog::ImageMap::of(&[u16] ordinals)` from the host:
//! [`the_image_map_a_dependent_builds_reads_back_both_ways`] pins the slot map a dependent builds
//! itself. `ImageMap` lives in a shared module, so it — its `of` constructor and the two readers it
//! reads back through (`slot_of`, `column_of`) — is `pub` and ungated, present in the library shape
//! and not only under `service`. See that test for what the host asserts of it.

use lazyview::catalog::HEX_PARAM;
use lazyview::dedup::buffer::{Buffer, IdSet};
use lazyview::dedup::key::SpaceId;
use lazyview::source::mysql::{gtid_missing, GtidSet};
use lazyview::source::{Flavor, Position, Undecodable};

/// `HEX_PARAM` is the marker a bytes column's parameter carries, and four host files compare
/// against that exact SQL text; pinning the text here is what keeps the host from needing its own
/// copy of it (a second authority for a wire detail is how #7 happened).
#[test]
fn the_hex_marker_is_the_text_the_host_compares_against() {
    assert_eq!(HEX_PARAM, "UNHEX(?)");
}

/// The resumed-set round trip, in the three calls the engine makes and with the set's own type
/// named: `parse_set` on what the status row holds, `merge_gtid` per committed transaction,
/// `render_set` back out. This is 29 of the 900 sites, and the whole reason the five `source`
/// items could not stay `pub(crate)`.
#[test]
fn the_resumed_gtid_set_round_trips_through_the_three_calls() {
    let sid = "3e11fa47-71ca-11e1-9e33-c80aa9429562";
    let mut set: GtidSet = lazyview::source::parse_set(Flavor::MySql, &format!("{sid}:1-3"));
    assert_eq!(set.get(sid).map(Vec::as_slice), Some(&[(1, 3)][..]));

    // The per-transaction merge, the engine's call per committed transaction: well-formed text of
    // this flavor's grammar is accepted (`true`), even when the number the set already covers — the
    // answer is "this is my grammar", not "this moved the set". Text that is NOT is `false` and
    // changes nothing: dropped, never guessed, so the caller keeps its older set.
    assert!(lazyview::source::merge_gtid(
        Flavor::MySql,
        &mut set,
        &format!("{sid}:4")
    ));
    assert!(lazyview::source::merge_gtid(
        Flavor::MySql,
        &mut set,
        &format!("{sid}:2")
    ));
    assert!(!lazyview::source::merge_gtid(
        Flavor::MySql,
        &mut set,
        "0-1-2"
    ));
    assert_eq!(
        lazyview::source::parse_set(Flavor::MySql, &format!("{sid}:1-4")),
        set,
        "the merge landed where the parse would put it"
    );

    // The other grammar behind the same three calls: MariaDB's `domain-server-seq`. The engine
    // picks the flavor at connect; the host's code is the same, which is the point of the seam.
    let mut maria: GtidSet = lazyview::source::parse_set(Flavor::MariaDb, "0-1-7");
    assert!(lazyview::source::merge_gtid(
        Flavor::MariaDb,
        &mut maria,
        "1-2-3"
    ));
    assert!(
        !lazyview::source::merge_gtid(Flavor::MariaDb, &mut maria, &format!("{sid}:9")),
        "a MySQL GTID is not MariaDB grammar"
    );
    let maria_text = lazyview::source::render_set(Flavor::MariaDb, &maria);
    assert_eq!(
        lazyview::source::parse_set(Flavor::MariaDb, &maria_text),
        maria
    );

    // The text is the `[g=…]` body a cursor carries: one `sid:lo-hi` per interval, comma-separated,
    // a single gno without a range.
    let text = lazyview::source::render_set(Flavor::MySql, &set);
    assert_eq!(text, format!("{sid}:1-4"));
    // …and it is what `parse_set` reads back, which is the status row's round trip.
    assert_eq!(lazyview::source::parse_set(Flavor::MySql, &text), set);
}

/// `gtid_missing` is the difference `/status` names — the part the first set has that the second
/// does not, with the bounds kept, and empty when the first is covered by the second. The safety
/// bar it serves is "name both sides, never a silent wrong resume".
#[test]
fn the_named_difference_is_what_the_other_side_lacks() {
    let sid = "3e11fa47-71ca-11e1-9e33-c80aa9429562";
    let saved = lazyview::source::parse_set(Flavor::MySql, &format!("{sid}:1-10"));
    let source = lazyview::source::parse_set(Flavor::MySql, &format!("{sid}:1-5,{sid}:8-9"));
    let missing = gtid_missing(&saved, &source);
    assert_eq!(
        missing.get(sid).map(Vec::as_slice),
        Some(&[(6, 7), (10, 10)][..])
    );
    assert!(
        gtid_missing(&source, &saved).is_empty(),
        "the covered side names nothing: an empty result means saved ⊆ source"
    );
}

/// The tag the reader puts on a decode failure — `Undecodable::tag` — is one line an operator of a
/// crashing instance gets, and lazywf's `engine_undecodable_tests` builds it to assert what the
/// engine logs. `kind`, position, table and the decoder's own words, in that order.
#[test]
fn the_undecodable_tag_is_the_one_line_the_log_gets() {
    let at = Position {
        file: "mysql-bin.000002".to_owned(),
        pos: 194,
    };
    let tagged = Undecodable::tag(
        anyhow::Error::new(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "short read",
        )),
        "rows(UPDATE_ROWS_V1)(31)".to_owned(),
        Some("shop.items".to_owned()),
        &at,
    );
    let line = tagged.to_string();
    assert_eq!(
        line,
        "cannot decode rows(UPDATE_ROWS_V1)(31) at mysql-bin.000002:194: table shop.items, short read",
        "the engine logs this line as it is, so its words and their order are the surface"
    );
    // The branch with no table named (a TABLE_MAP never seen for the id) still names kind and
    // position, which is the whole point of the tag.
    let notable = Undecodable::tag(
        anyhow::Error::new(std::io::Error::other("truncated")),
        "XID(16)".to_owned(),
        None,
        &at,
    )
    .to_string();
    assert!(
        notable.starts_with("cannot decode XID(16) at mysql-bin.000002:194:"),
        "{notable}"
    );
}

/// The `testkit` seam lazy-wire-fire's row tests build on (its issue #612), reached the way its
/// host tests
/// must. `ColumnMap::for_test_table` and `ImageColumns::from_ordinals` are `pub` only under the
/// `testkit` feature, so this file — a separate crate — is the only place that can prove a dependent
/// can name them: the crate's own unit test of the same pair cannot, because inside `src/` a private
/// item is reached exactly as a public one. And it builds the thing the host actually wants: a
/// [`lazyview::binlog::DecodedRows`] whose `after` image is short, the generated column left out
/// (lazyview #7), which is three `pub` fields and nothing else.
#[cfg(feature = "testkit")]
#[test]
fn the_testkit_seam_hands_a_short_image_to_a_dependent() {
    use lazyview::binlog::{ColumnMap, DecodedRows, ImageColumns};

    let map = ColumnMap::for_test_table(9, "shop", "items", &["id", "gen", "name"])
        .expect("a table of three named columns");
    assert_eq!(
        map.name(1),
        Some("gen"),
        "the name the map's own field carries"
    );

    let after = ImageColumns::from_ordinals(&map, [0, 2]).expect("the table's columns 0 and 2");
    let rows = DecodedRows {
        rows: Vec::new(),
        before: None,
        after: Some(after),
    };
    let after = rows.after.as_ref().expect("the image the host handed in");
    assert_eq!(after.ordinals(), [0, 2], "as they went in");
    assert_eq!(
        after.name(1),
        Some("name"),
        "by ordinal, through the map that came with it"
    );
    assert!(!after.is_full(), "two of three columns is a short image");
    assert!(
        rows.before.is_none(),
        "an insert has no before image, and none was given"
    );
}

/// The slot map a dependent builds itself (`binlog::ImageMap`), the ninth surface item — added on
/// lv-super's ruling of 2026-12-07 after lwf-super reported that its #612 migration calls
/// `ImageMap::of(&[u16] ordinals)` from the host. `ImageMap` lives in a shared module
/// (`src/binlog/stream.rs`), so it is `pub` and ungated: reachable from the library shape lazy-wire-fire
/// really builds, not only when `service` is on. This is the compile-and-call pin on that: it builds a
/// layout from the columns a rows event carries (`ImageMap::of`) and reads it back BOTH ways — the
/// catalog column at each image slot (`column_of`, the direction it is built in, which echoes the
/// ordinals handed in) and the slot that holds each catalog column (`slot_of`, what the row readers
/// use). A column the image leaves out (a generated value the server does not log) reads back as
/// `None`, never as its neighbour's — the whole reason this type exists.
#[test]
fn the_image_map_a_dependent_builds_reads_back_both_ways() {
    use lazyview::binlog::ImageMap;

    // The image carries the table's columns 0, 2 and 4 (1 and 3 left out): slot `s` holds
    // `ordinals[s]`, the layout the server logs for a table with two generated columns.
    let map = ImageMap::of(&[0, 2, 4]);

    // Read it back the way it was built: the catalog column at each slot, then `None` past the map.
    assert_eq!(map.column_of(0), Some(0), "slot 0 holds column 0");
    assert_eq!(
        map.column_of(1),
        Some(2),
        "slot 1 holds column 2 (column 1 is left out)"
    );
    assert_eq!(
        map.column_of(2),
        Some(4),
        "slot 2 holds column 4 (column 3 is left out)"
    );
    assert_eq!(
        map.column_of(3),
        None,
        "three slots, so slot 3 is past the map"
    );

    // Read it back the way a row reader does: the slot that holds each column, and `None` for a
    // column the image left out — read as no value, never its neighbour's.
    assert_eq!(map.slot_of(0), Some(0));
    assert_eq!(map.slot_of(1), None, "column 1 is left out of the image");
    assert_eq!(map.slot_of(2), Some(1));
    assert_eq!(map.slot_of(3), None, "column 3 is left out of the image");
    assert_eq!(map.slot_of(4), Some(2));

    // The degenerate case a host can hand in: no present columns, so nothing is held and every
    // column reads as absent (an image narrower than this is not this map's to answer).
    let empty = ImageMap::of(&[]);
    assert_eq!(empty.column_of(0), None, "an empty map names no slot");
    assert_eq!(empty.slot_of(0), None, "an empty map holds no column");
}

/// The trait impls lazywf builds on (named in the PR body so nobody removes them as internal):
/// `Display`/`Ord`/`PartialOrd` for [`Position`], `Ord` for [`SpaceId`], `Clone`/`Debug`/`Default`
/// for [`IdSet`], and the `P`/`U` bounds of `Buffer<Position, String>` — the last named by naming
/// the type at all, since its methods live in `impl<P: Ord + Clone, U: Hash + Eq + Clone>`.
#[test]
fn the_impls_the_host_builds_on_are_the_ones_it_calls() {
    // `Position`: ordered (file first, then offset — the rule the metadata tables' text orders by)
    // and `Display`-able (that text, `file:pos`, is what those tables store).
    let mut v = [
        Position {
            file: "mysql-bin.000002".to_owned(),
            pos: 4,
        },
        Position {
            file: "mysql-bin.000010".to_owned(),
            pos: 4,
        },
        Position {
            file: "mysql-bin.000002".to_owned(),
            pos: 194,
        },
    ];
    v.sort();
    assert_eq!(
        v.iter().map(ToString::to_string).collect::<Vec<_>>(),
        [
            "mysql-bin.000002:4",
            "mysql-bin.000002:194",
            "mysql-bin.000010:4",
        ],
        "Ord orders by the file name and then the offset, and Display is the cursor's text"
    );
    assert!(
        v[0] < v[1] && v[1] < v[2],
        "PartialOrd agrees with Ord (it is the same rule)"
    );

    // `SpaceId`: `Ord`, because the host keeps a sorted set of them.
    let mut spaces = vec![SpaceId(10), SpaceId(2), SpaceId(1)];
    spaces.sort();
    assert_eq!(spaces, vec![SpaceId(1), SpaceId(2), SpaceId(10)]);

    // `IdSet`: `Default`, `Clone`, `Debug` — the host holds one per space and copies it into its
    // own retry bookkeeping.
    let mut ids = IdSet::default();
    assert!(ids.insert_int(7));
    assert!(
        !ids.insert_int(7),
        "the second mark of the same id says nothing moved"
    );
    let copy = ids.clone();
    assert_eq!(copy.len(), 1);
    assert_eq!(format!("{ids:?}"), format!("{copy:?}"));

    // `Buffer<Position, String>`: the two bounds the host satisfies with the crate's own `Position`
    // and its own key text.
    let origin = Position {
        file: "mysql-bin.000002".to_owned(),
        pos: 4,
    };
    let mut buf: Buffer<Position, String> = Buffer::new(2, false);
    assert!(buf.mark_int(SpaceId(0), 5, &origin));
    assert_eq!(buf.pending_len(), 1);
    assert!(
        buf.bytes() > 0,
        "the byte bound the read loop asks for is kept as ids move"
    );
    let (sets, items) = buf.drain();
    assert_eq!(sets[0].len(), 1);
    assert!(items.is_empty());
}
