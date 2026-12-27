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
//! | [`lazyview::source::Undecodable::tag`] | its `undecodable` unit test builds the crate's own log tag to assert what gets logged; the reader uses `tag_with_metadata` |
//!
//! `Undecodable::tag` is the one of the seven that is not `testkit`-only: lazywf builds it to
//! assert what the engine logs. The crate's own reader uses `tag_with_metadata` on every event it
//! cannot decode (`src/binlog/stream.rs`); both entry points are product API, not test helpers.
//! Lazyview's own refusals use the additive `DecodeRefusal` type: its fixed reason and optional
//! action survive downcasting, while arbitrary third-party error text does not. `tag` keeps its
//! original signature; `tag_with_metadata` and `DecodeRefusal` are additive.
//!
//! A ninth item joined them on lv-super's ruling of 2026-12-07, after lwf-super reported that
//! lazy-wire-fire's #612 migration calls `binlog::ImageMap::of(&[u16] ordinals)` from the host:
//! [`the_image_map_a_dependent_builds_reads_back_both_ways`] pins the slot map a dependent builds
//! itself. `ImageMap` lives in a shared module, so it — its `of` constructor and the two readers it
//! reads back through (`slot_of`, `column_of`) — is `pub` and ungated, present in the library shape
//! and not only under `service`. See that test for what the host asserts of it.
//!
//! The crate switch resolved 182 items at 879 sites except two that were still `pub(crate)` on
//! main, and both joined the surface on lv-super's ruling of 2026-12-08 (lwf-super's report of
//! the same day): the tenth is [`lazyview::binlog::gtid_state`], the network edge lazywf's engine
//! calls for its GTID resume and consumed-set decision (`GtidState`, its answer's type, was
//! already `pub`) — pinned ungated, in both shapes, by
//! [`the_gtid_state_edge_is_public_at_the_binlog_edge`]. The eleventh is the pair
//! `source::mysql::{decode_twin, decode_twin_bare}`: only lazywf's `#[ignore]`d
//! allocation-measurement test uses them, so they are `pub` behind `testkit` only — the
//! `ColumnMap::for_test_table` shape, not the default surface — and
//! [`the_decode_twin_constructors_are_public_under_testkit`] pins them, together with what
//! [`lazyview::source::mysql::DecodeTwin`] hands back (`tme()` to decode with, `fix()` to apply).
//!
//! A twelfth item joined the surface on 2026-12-15, at lwf-super's request: the dead-stream
//! detector of the #669 fix, [`lazyview::source::liveness::Liveness`]. lazy-wire-fire's own stream
//! loop has the bug #669 fixed here — its silence arm resets only on whole items, so one large
//! event over a slow link reconnects forever — and this counting waker is the cure. It moved out of
//! `engine` into `source` because `engine` is compiled only under `service`, which lazy-wire-fire
//! leaves off (`default-features = false`), so `pub` inside `engine` never reached it; here it is in
//! the library shape that host really builds. `pub` on exactly `new`, `read`, `proved`, `deadline`
//! and `receiving`; the counting `Tap` and its `poll` stay private.
//! [`the_dead_stream_detector_reads_a_host_stream_the_way_a_host_does`] pins it from outside the
//! crate the way a host uses it: a tokio duplex read through `live.read(...)`, whose `receiving()`
//! is true while a slow sender dribbles a frame in (the re-arm case) and false when the peer is
//! silent (the half-open case). The read future is polled by hand and the duplex written directly,
//! so the test waits on no timer and sleeps nowhere, and it checks the host's own task waker too:
//! an arrival's wake must reach it, a silent loop's must not.

use lazyview::catalog::HEX_PARAM;
use lazyview::dedup::buffer::{Buffer, IdSet};
use lazyview::dedup::key::SpaceId;
use lazyview::source::mysql::{gtid_missing, GtidSet};
use lazyview::source::{DecodeRefusal, Flavor, GtidState, Position, Undecodable};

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

/// Host-built sets use the same invariant as parser-built sets: empty interval lists are dropped
/// by every public construction path, rather than becoming entries that a render must walk.
#[test]
fn host_built_gtid_sets_drop_empty_interval_lists() {
    let mut set = GtidSet::new();
    set.insert("empty".to_string(), Vec::new());
    assert!(set.is_empty());
    set.insert("full".to_string(), vec![(3, 3), (1, 2), (2, 2), (8, 7)]);
    assert_eq!(set.get("full").map(Vec::as_slice), Some(&[(1, 3)][..]));

    let mut map = std::collections::BTreeMap::new();
    map.insert("empty".to_string(), Vec::new());
    map.insert("full".to_string(), vec![(1, 1)]);
    let from_map = GtidSet::from(map);
    assert_eq!(from_map.len(), 1);
    assert!(!from_map.contains_key("empty"));

    let collected = vec![
        ("empty".to_string(), Vec::new()),
        ("full".to_string(), vec![(2, 2)]),
    ]
    .into_iter()
    .collect::<GtidSet>();
    assert_eq!(collected.len(), 1);
    assert!(!collected.contains_key("empty"));

    let mut extended = GtidSet::new();
    extended.extend(vec![("empty".to_string(), Vec::new())]);
    assert!(extended.is_empty());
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
/// engine logs. `kind`, position, table and typed event metadata, in that order; the error's own
/// text is not part of the line.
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
        "cannot decode rows(UPDATE_ROWS_V1)(31) at mysql-bin.000002:194: table shop.items, no additional metadata",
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

/// A dependent can author a fixed refusal without changing the original `tag` signature. The
/// downcast crosses an outer context, but that context and any other error text stay out of the
/// operator line; only the typed reason and its remediation are retained.
#[test]
fn the_undecodable_tag_accepts_a_typed_refusal() {
    let at = Position {
        file: "mysql-bin.000002".to_owned(),
        pos: 194,
    };
    let refusal = anyhow::Error::new(DecodeRefusal::new(
        "unsupported event",
        Some("replace lazyview with a build that supports it"),
    ))
    .context("outer decoder context");
    let tagged = Undecodable::tag(refusal, "rows(WRITE_ROWS_V1)(23)".to_owned(), None, &at);
    let line = tagged.to_string();
    assert!(line.contains("unsupported event"), "{line}");
    assert!(
        line.contains("replace lazyview with a build that supports it"),
        "{line}"
    );
    assert!(!line.contains("outer decoder context"), "{line}");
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

/// The network edge `binlog::gtid_state` reads the source's GTID state through — the tenth item,
/// the first of the two the crate switch left over (lwf-super's report, lv-super's ruling of
/// 2026-12-08): lazy-wire-fire's engine asks the same GTID-resume and consumed-set questions
/// lazyview's engine asks, and it cannot while the `binlog` edge is `pub(crate)`. The read is
/// four `SELECT @@GLOBAL.x` round trips on a live connection, so it is not run here (no server,
/// none needed): the pin is the host's own call expression — `g(conn).await`, the server's
/// connection by mutable reference in, the crate's own `GtidState` out — type-checked at the
/// `lazyview::` path, plus the answer's public fields, which are what the host reads. A
/// `pub(crate)` slip of the re-export, or a signature drift, is a compile error in BOTH shapes.
#[test]
fn the_gtid_state_edge_is_public_at_the_binlog_edge() {
    // Compile-only: this is the expression lazy-wire-fire's engine runs at connect, named but
    // never called. It type-checks only while the edge is `pub` at this path, takes the host's
    // own `Conn` by `&mut`, and hands back the crate's `GtidState`.
    #[allow(dead_code)] // the compile is the point; nothing here talks to a server
    async fn the_read_the_host_makes(conn: &mut mysql_async::Conn) -> anyhow::Result<GtidState> {
        lazyview::binlog::gtid_state(conn).await
    }
    let _ = the_read_the_host_makes;

    // The four `@@GLOBAL` variables the edge reports and the shape of its answer: `None` is
    // "this server has no such variable" (the type's own contract), never a silent empty set —
    // the distinction the consumed-set decision turns on.
    let st = GtidState {
        mode: Some("ON".to_owned()),
        executed: Some("3e11fa47-71ca-11e1-9e33-c80aa9429562:1-3".to_owned()),
        purged: None,
        binlog_state: None,
    };
    assert_eq!(st.mode.as_deref(), Some("ON"));
    assert!(
        st.executed.is_some() && st.purged.is_none() && st.binlog_state.is_none(),
        "every field is public and every one can answer `None`"
    );
    assert!(GtidState::default().mode.is_none());
}

/// The event builder the twin pin below needs, the crate's own fixtures' shape: a 19-byte common
/// header and the body, read by the same parser the reader uses. The plain `Version4` format
/// description answers `get_event_type_header_length(TABLE_MAP_EVENT)` with the real post-header
/// length (8), which is what `decode_twin` parses the body at — the same FDE the reader holds for
/// a v4 stream.
#[cfg(feature = "testkit")]
fn read_event(et: u8, body: &[u8]) -> mysql_async::binlog::events::Event {
    use mysql_async::binlog::events::{Event, FormatDescriptionEvent};
    use mysql_async::binlog::BinlogVersion;
    let mut b = Vec::with_capacity(19 + body.len());
    b.extend_from_slice(&0u32.to_le_bytes()); // timestamp
    b.push(et);
    b.extend_from_slice(&7u32.to_le_bytes()); // server_id
    b.extend_from_slice(&u32::try_from(19 + body.len()).unwrap().to_le_bytes()); // event size
    b.extend_from_slice(&194u32.to_le_bytes()); // log_pos
    b.extend_from_slice(&0u16.to_le_bytes()); // flags
    b.extend_from_slice(body);
    Event::read(
        &FormatDescriptionEvent::new(BinlogVersion::Version4),
        b.as_slice(),
    )
    .expect("a well-formed event")
}

/// The eleventh item (lwf-super's crate-switch report, lv-super's ruling of 2026-12-08): the
/// decode-twin constructors, `pub` behind `testkit` only — the `ColumnMap::for_test_table` shape,
/// since only lazy-wire-fire's `#[ignore]`d allocation-measurement test uses them. It reaches
/// them exactly the way that test must: hand one a TABLE_MAP event and its parsed layout, decode
/// rows through what comes back. This table's body lines up with its layout, so neither call
/// answers `None` (`None` is the reader's own contract: the rows decode with the table map
/// itself). What is asserted is the twins' promise (see `src/source/mysql.rs`): no schema or
/// table name to copy per column, the plain twin keeping every column's name and the bare twin
/// carrying no name at all — and both decoding every value exactly as the table map does. The
/// `fix()` calls are no-ops here (no TIME(1)/(2) column on this table), but the host must be
/// able to make them.
#[cfg(feature = "testkit")]
#[test]
fn the_decode_twin_constructors_are_public_under_testkit() {
    use lazyview::source::mysql::{decode_twin, decode_twin_bare};
    use mysql_async::binlog::events::EventData;
    use mysql_async::binlog::EventType;

    // `db.tn (a INT, b VARCHAR(10))`, both columns nullable, the names through the COLUMN_NAME
    // optional metadata field (`binlog_row_metadata=FULL`): a TABLE_MAP the caller wrote, no
    // server behind it — the shape `for_test_table` established.
    let mut body = 9u64.to_le_bytes()[..6].to_vec(); // table id 9, the fixtures' own
    body.extend_from_slice(&0u16.to_le_bytes()); // no flags
    body.push(2);
    body.extend_from_slice(b"db");
    body.push(0);
    body.push(2);
    body.extend_from_slice(b"tn");
    body.push(0);
    body.push(2); // two columns
    body.extend_from_slice(&[0x03, 0x0f]); // LONG, VARCHAR
    body.extend_from_slice(&[2, 40, 0]); // metadata block: the VARCHAR's max length, u16
    body.push(0x03); // NULL-bitmap: both nullable
    body.extend_from_slice(&[4, 4, 1, b'a', 1, b'b']); // COLUMN_NAME "a", "b"
    let ev = read_event(EventType::TABLE_MAP_EVENT as u8, &body);
    let tme: mysql_async::binlog::events::TableMapEvent<'_> =
        ev.read_event().expect("the TABLE_MAP parses");

    let twin = decode_twin(&ev, &tme)
        .expect("the body lines up with the parsed layout")
        .expect("a body that lines up has a twin");
    let bare = decode_twin_bare(&ev, &tme)
        .expect("and so does the bare one")
        .expect("a body that lines up has a twin");
    assert_eq!(
        twin.tme().database_name(),
        "",
        "the twin copies no schema name per row"
    );
    assert_eq!(twin.tme().table_name(), "", "nor a table name");
    assert_eq!(bare.tme().database_name(), "");
    assert_eq!(bare.tme().table_name(), "");
    assert_eq!(
        twin.tme().columns_count(),
        tme.columns_count(),
        "the same layout, cheaper columns"
    );

    // The row decode goes through both twins, the way the host's measurement test does: one row
    // `(7, 'xy')`. Each decoded row is the `(before, after)` pair the row path hands the applier.
    let mut body = 9u64.to_le_bytes()[..6].to_vec();
    body.extend_from_slice(&1u16.to_le_bytes()); // STMT_END
    body.extend_from_slice(&[2, 0x03, 0x00]); // two columns, both present, neither NULL
    body.extend_from_slice(&7i32.to_le_bytes());
    body.extend_from_slice(&[2, b'x', b'y']);
    let rows_ev = read_event(EventType::WRITE_ROWS_EVENT_V1 as u8, &body);
    let Some(EventData::RowsEvent(re)) = rows_ev.read_data().unwrap() else {
        panic!("a rows event");
    };
    let plain: Vec<(Option<mysql_async::binlog::row::BinlogRow>, _)> = re
        .rows(&tme)
        .collect::<std::io::Result<_>>()
        .expect("the table map decodes the row");
    assert_eq!(plain.len(), 1, "one row");
    assert!(plain[0].0.is_none(), "a WRITE_ROWS image has no before row");
    let plain_after = plain[0].1.as_ref().expect("the after image");

    let mut twin_rows: Vec<(Option<mysql_async::binlog::row::BinlogRow>, _)> = re
        .rows(twin.tme())
        .collect::<std::io::Result<_>>()
        .expect("the twin decodes the same row");
    assert_eq!(twin_rows.len(), 1);
    assert!(twin_rows[0].0.is_none());
    let mut ta = twin_rows[0].1.take().expect("the after image");
    twin.fix(&mut ta); // no TIME(1)/(2) columns: the fix runs and changes nothing

    let mut bare_rows: Vec<(Option<mysql_async::binlog::row::BinlogRow>, _)> = re
        .rows(bare.tme())
        .collect::<std::io::Result<_>>()
        .expect("and so does the bare twin");
    assert_eq!(bare_rows.len(), 1);
    assert!(bare_rows[0].0.is_none());
    let mut ba = bare_rows[0].1.take().expect("the after image");
    bare.fix(&mut ba);

    assert_eq!(
        ta.as_ref(0),
        plain_after.as_ref(0),
        "the INT reads the same through the twin"
    );
    assert_eq!(
        ta.as_ref(1),
        plain_after.as_ref(1),
        "the VARCHAR reads the same through the twin"
    );
    assert_eq!(ba.as_ref(0), plain_after.as_ref(0));
    assert_eq!(ba.as_ref(1), plain_after.as_ref(1));
    assert_eq!(
        ta.as_ref(0),
        Some(&mysql_async::binlog::value::BinlogValue::Value(
            mysql_async::Value::Int(7)
        )),
        "the value the host measures its allocations on"
    );

    // Where the twins differ, which is the whole reason there are two: the plain one keeps every
    // column's name (embedders pair image columns by them) with no schema or table copy, and the
    // bare one carries no name at all — the reader's positional path, whose names live once per
    // table map in its column map.
    let names: Vec<_> = ta
        .columns_ref()
        .iter()
        .map(|c| c.name_ref().to_vec())
        .collect();
    assert_eq!(
        names,
        vec![b"a".to_vec(), b"b".to_vec()],
        "the plain twin keeps the names"
    );
    for c in ta.columns_ref() {
        assert!(
            c.schema_ref().is_empty() && c.table_ref().is_empty(),
            "and copies neither schema nor table"
        );
    }
    for c in ba.columns_ref() {
        assert!(
            c.name_ref().is_empty() && c.schema_ref().is_empty() && c.table_ref().is_empty(),
            "the bare twin carries no name at all"
        );
    }
}

/// The dead-stream detector of the #669 fix (`source::liveness::Liveness`), the twelfth surface
/// item — added on 2026-12-15 at lwf-super's request, when lazy-wire-fire reported that its own
/// stream loop has the same bug: a silence arm that resets only on whole items reconnects forever on
/// one large event over a slow link. It reaches the detector exactly the way a host must, from
/// OUTSIDE the crate and naming only the public surface — `new`, `read`, `proved`, `deadline`,
/// `receiving` (the counting `Tap` and its `poll` are private, so this test cannot reach them, which
/// is the point: a `pub(crate)` slip is a compile error here, in both shapes). A tokio duplex stands
/// in for the replication socket, driven by polling the `read` future and writing the duplex
/// directly — the way the host's `select!` arms interleave — so no timer sleeps and nothing is
/// waited on: the read answers as bytes arrive, and the two `receiving()` answers are the contract.
///
/// (a) A slow sender that writes only part of a frame keeps the socket waking, so `receiving()` is
/// true at the deadline (re-arm — this is #669: one large event over a slow link must not read as a
/// half-open connection) and false again once nothing further arrives. (b) A silent peer wakes
/// nothing, so `receiving()` is false — the half-open connection #669 still has to catch, at the same
/// instant it always did, and it moves the deadline nothing.
#[tokio::test]
async fn the_dead_stream_detector_reads_a_host_stream_the_way_a_host_does() {
    use lazyview::source::liveness::Liveness;
    use std::future::Future;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::task::{Context, Poll, Wake, Waker};
    use std::time::Duration;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    /// The host's own task waker — the one a `select!` hands the read branch. The detector's
    /// counting `Tap` forwards to it, and a host needs those wakes: they are what re-polls its read
    /// branch. This test drives readiness itself (it writes the duplex and polls by hand) so it
    /// never waits on this waker; it only counts, which lets it pin that an arrival reaches the
    /// host's task as well as the detector. One waker per case, so the detector keeps (does not
    /// rebuild) its counting tap across that case's polls.
    struct Host(AtomicUsize);

    impl Wake for Host {
        fn wake(self: Arc<Self>) {
            self.wake_by_ref();
        }
        fn wake_by_ref(self: &Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    fn host_task() -> (Arc<Host>, Waker) {
        let h = Arc::new(Host(AtomicUsize::new(0)));
        (Arc::clone(&h), Waker::from(h))
    }

    let bound = Duration::from_secs(15);

    // (a) A slow sender writing PART of a frame: bytes are arriving, so the connection is not dead.
    let mut live = Liveness::new();
    let (mut tx, mut rx) = tokio::io::duplex(64);
    let (host, waker) = host_task();
    live.proved();
    let at = live.deadline(bound);
    {
        let mut buf = [0u8; 4];
        // The read branch: the reader awaited under the detector's counting waker. It is held alive
        // across the write below (the socket must stay registered to count the arrival), then dropped
        // at this block's end before the deadline question — exactly as `select!` cancels it before
        // its handler runs, which is what frees `live` for `receiving()` below.
        let mut read = std::pin::pin!(live.read(rx.read(&mut buf)));
        let mut cx = Context::from_waker(&waker);
        assert!(
            matches!(read.as_mut().poll(&mut cx), Poll::Pending),
            "no byte of the frame has arrived yet"
        );
        assert_eq!(
            host.0.load(Ordering::SeqCst),
            0,
            "nothing has woken the host's task yet"
        );
        tx.write_all(b"ab").await.unwrap(); // part of the frame arrives: the socket wakes, counted
        assert_eq!(
            host.0.load(Ordering::SeqCst),
            1,
            "the arrival's wake reaches the host's task too, through the detector"
        );
    }
    assert!(
        live.receiving(),
        "bytes still arriving at the deadline: re-arm, not dead"
    );
    assert!(
        live.deadline(bound) >= at,
        "re-armed: the deadline moved out from now"
    );
    assert!(
        !live.receiving(),
        "and nothing since that wake: dead at the next deadline"
    );

    // (b) A silent peer: a read that receives nothing wakes nothing, so at the deadline the
    // connection is dead — the exact half-open case #669 must still catch, and it moves nothing.
    let mut live = Liveness::new();
    let (_peer, mut rx) = tokio::io::duplex(64); // `_peer` held, so the stream never closes (no EOF)
    let (host, waker) = host_task();
    live.proved();
    let at = live.deadline(bound);
    {
        let mut buf = [0u8; 1];
        let mut read = std::pin::pin!(live.read(rx.read(&mut buf)));
        let mut cx = Context::from_waker(&waker);
        // One poll each time the stream loop wakes for something else (a flush, a timer, a beat):
        // none is a byte, so none may count as receiving.
        for _ in 0..1000 {
            assert!(
                matches!(read.as_mut().poll(&mut cx), Poll::Pending),
                "the peer is silent"
            );
        }
        assert_eq!(
            host.0.load(Ordering::SeqCst),
            0,
            "a loop that wakes for other reasons must not look like a receiving socket, \
             not even to the host's own task"
        );
    }
    assert!(!live.receiving(), "nothing ever received: dead");
    assert_eq!(
        live.deadline(bound),
        at,
        "a dead answer moves the deadline nothing"
    );
}
