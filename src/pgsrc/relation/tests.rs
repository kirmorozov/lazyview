//! The `Relation` messages, resolved against the catalog, on bytes captured from real servers:
//! pg17.12 (a `REPLICA IDENTITY FULL` table, a table whose identity is its primary key, and a table
//! with a STORED generated column), pg18.7 (a STORED column published on request, a VIRTUAL one
//! never) and pg19.0 (a VIRTUAL column, which 19's default spelling makes). Every set is one table
//! plus the messages of its own transactions, captured with `pg_logical_slot_peek_binary_changes`
//! over `wal_level=logical` (`lv_s2f_full`, `lv_s2f_key`, `lv_s2f_gen`, `lv_s2f_pubgen`,
//! `lv_s2f_nogen`, `lv_s2f_virt`); the ALTER set is the same `lv_s2f_full` table after
//! `ALTER TABLE … ADD COLUMN c int`, which is what makes pgoutput re-send its `Relation` message.
//!
//! The catalog side of every test is `pgsrc::catalog`'s own fixture spelling — the `pg_attribute`
//! rows the live read assembles — so a test that passes here passes on the server's answer shape,
//! not on a shape invented here.

use super::*;
use crate::pgoutput::{self, Column as Cell, Message, OldTuple};
use crate::pgsrc::catalog::{attribute_row, columns_from_pg_rows, AttributeRow};

fn unhex(s: &str) -> Vec<u8> {
    (0..s.len() / 2)
        .map(|i| u8::from_str_radix(&s[2 * i..2 * i + 2], 16).unwrap())
        .collect()
}

/// `pgoutput::parse` of a captured message.
fn parsed(bytes: &[u8]) -> Message<'_> {
    pgoutput::parse(bytes).expect("a captured message parses")
}

/// The layout of a `width`-cell image, **copied** out of the cache for the compares below.
///
/// `RelationMaps::image` answers by reference — that is S2h's hot-path rule, no reference-count
/// bump per row (`RowRead::read` is a `&ImageRead` for the same reason) — and a test comparing a
/// layout is a test's convenience, not a cost the stream pays.
fn image_of(maps: &RelationMaps, rel_id: u32, width: usize) -> ImageRead {
    maps.image(rel_id, width).unwrap().clone()
}

/// The old-image answer of the standalone rule, unwrapped for the compares (the rule itself is
/// `row`'s too, so a test of the per-row question below needs no second spelling of it).
fn old_image_of<'a>(
    maps: &'a RelationMaps,
    rel_id: u32,
    old: Option<(OldTuple, Tuple<'_>)>,
) -> OldImage<'a> {
    maps.old_image(rel_id, old).unwrap()
}

/// The catalog answer for a table: `rows` are its `pg_attribute` rows in `attnum` order, and its
/// primary key is its first column, which is what every captured fixture table has.
fn table(schema: &str, name: &str, rows: Vec<AttributeRow>) -> Arc<TableInfo> {
    Arc::new(TableInfo {
        schema: schema.into(),
        name: name.into(),
        columns: columns_from_pg_rows(rows),
        pk: vec![0],
        unique_keys: Vec::new(),
        cascades: Vec::new(),
        is_view: false,
        view_bases: Vec::new(),
    })
}

fn plain(name: &str, pg_type: &str) -> AttributeRow {
    attribute_row(name, pg_type, true, "", "", None)
}

fn stored(name: &str, expr: &str) -> AttributeRow {
    attribute_row(name, "integer", true, "", "s", Some(expr))
}

fn virtual_column(name: &str, expr: &str) -> AttributeRow {
    attribute_row(name, "integer", true, "", "v", Some(expr))
}

/// The three columns of `lv_s2f_full` and `lv_s2f_key`, as `pg_attribute` answers them.
fn items_rows() -> Vec<AttributeRow> {
    vec![
        plain("id", "integer"),
        plain("v", "text"),
        plain("n", "numeric(10,2)"),
    ]
}

/// Installs one captured `Relation` message against `info`.
fn install(maps: &mut RelationMaps, hex: &str, info: Arc<TableInfo>) -> Result<()> {
    let bytes = unhex(hex);
    match parsed(&bytes) {
        Message::Relation(r) => maps.install(&r, info),
        m => panic!("expected a Relation message, got {m:?}"),
    }
}

// ---- the captured bytes -------------------------------------------------------------------------

// pg17.12, `lv_s2f_full`: (id int primary key, v text, n numeric), REPLICA IDENTITY FULL.
const REL_FULL: &str = "52000040057075626c6963006c765f7332665f66756c6c006600030169640000000017ffffffff01760000000019ffffffff016e00000006a4ffffffff";
const INSERT_FULL: &str = "49000040054e0003740000000131740000000568656c6c6f740000000431302e35";
const UPDATE_FULL: &str = "55000040054f0003740000000131740000000568656c6c6f740000000431302e354e0003740000000131740000000568656c6c6f740000000432302e35";
const DELETE_FULL: &str = "44000040054f0003740000000131740000000568656c6c6f740000000432302e35";
// the same table after `ALTER TABLE lv_s2f_full ADD COLUMN c int`: pgoutput re-sends the Relation.
const REL_FULL_ADDED: &str = "52000040057075626c6963006c765f7332665f66756c6c006600040169640000000017ffffffff01760000000019ffffffff016e00000006a4ffffffff01630000000017ffffffff";
const INSERT_FULL_ADDED: &str =
    "49000040054e00047400000001377400000005736576656e7400000003372e3574000000023730";
const UPDATE_FULL_ADDED: &str = "55000040054f00047400000001377400000005736576656e7400000003372e35740000000237304e00047400000001377400000005736576656e7400000003372e3574000000023737";

// pg17.12, `lv_s2f_key`: the same three columns, identity DEFAULT (its primary key).
const REL_KEY: &str = "520000400e7075626c6963006c765f7332665f6b6579006400030169640000000017ffffffff00760000000019ffffffff006e00000006a4ffffffff";
const UPDATE_KEY_NO_OLD: &str =
    "550000400e4e0003740000000131740000000568656c6c6f740000000432302e35";
const DELETE_KEY_OLD: &str = "440000400e4b00037400000001316e6e";

// pg17.12, `lv_s2f_gen`: (id, a, g GENERATED ALWAYS AS (a * 2) STORED, b), identity FULL. The
// Relation and both tuples carry id, a and b: pgoutput publishes no generated column on 17.
const REL_GEN17: &str = "52000040177075626c6963006c765f7332665f67656e006600030169640000000017ffffffff01610000000017ffffffff01620000000017ffffffff";
const INSERT_GEN17: &str = "49000040174e00037400000001317400000002313074000000023330";
const UPDATE_GEN17: &str = "55000040174f000374000000013174000000023130740000000233304e00037400000001317400000002313174000000023331";
const DELETE_GEN17: &str = "44000040174f00037400000001317400000002313174000000023331";

// pg18.7, `lv_s2f_pubgen`: (id, a, g_stored STORED, b, g_virtual VIRTUAL) published with
// `publish_generated_columns = stored`: the STORED column is on the wire, the VIRTUAL one is not.
const REL_PUBGEN18: &str = "52000040337075626c6963006c765f7332665f70756267656e006400040169640000000017ffffffff00610000000017ffffffff00675f73746f7265640000000017ffffffff00620000000017ffffffff";
const INSERT_PUBGEN18: &str =
    "49000040334e0004740000000131740000000231307400000002323074000000023330";
const DELETE_PUBGEN18: &str = "44000040334b00047400000001316e6e6e";

// pg18.7, `lv_s2f_nogen`: the same table, default publication (`publish_generated_columns = none`):
// neither generated column is published.
const REL_NOGEN18: &str = "520000403d7075626c6963006c765f7332665f6e6f67656e006400030169640000000017ffffffff00610000000017ffffffff00620000000017ffffffff";
const INSERT_NOGEN18: &str = "490000403d4e00037400000001317400000002313074000000023330";

// pg19.0, `lv_s2f_virt`: (id, a, g_virtual GENERATED ALWAYS AS (b + 1), b) — 19's default spelling
// makes that column VIRTUAL, and a VIRTUAL column is never published.
const REL_VIRT19: &str = "520000401b7075626c6963006c765f7332665f76697274006400030169640000000017ffffffff00610000000017ffffffff00620000000017ffffffff";
const INSERT_VIRT19: &str = "490000401b4e00037400000001317400000002313074000000023330";

/// The `pg_class` OID each captured table got on its server, which is the relation id its stream
/// messages carry.
const FULL: u32 = 16389;
const KEY: u32 = 16398;
const GEN17: u32 = 16407;
const PUBGEN18: u32 = 16435;
const NOGEN18: u32 = 16445;
const VIRT19: u32 = 16411;

/// 1 — The `Relation` message, not the catalog, is what every row image after it is mapped by: for a
/// table that publishes all of its columns the image *is* the catalog, and `I`, `U` and `D` are all
/// read by positions — with the whole old row of the `U` and the `D`.
#[test]
fn the_relation_message_maps_every_row_image_that_follows_it() {
    let mut maps = RelationMaps::default();
    install(
        &mut maps,
        REL_FULL,
        table("public", "lv_s2f_full", items_rows()),
    )
    .unwrap();

    // The cache knows the table by the OID the stream named, and one probe answers every row of it.
    let bytes = unhex(INSERT_FULL);
    let Message::Insert { rel_id, new } = parsed(&bytes) else {
        panic!("the fixture is an INSERT")
    };
    assert_eq!(rel_id, FULL);
    assert_eq!(new.len(), 3);
    assert_eq!(image_of(&maps, rel_id, new.len()), ImageRead::Positional);
    assert_eq!(maps.table(rel_id).unwrap().name, "lv_s2f_full");

    // The `U`: its old tuple is the whole old row, and it reads by the same positions.
    let bytes = unhex(UPDATE_FULL);
    let Message::Update { rel_id, old, new } = parsed(&bytes) else {
        panic!("the fixture is an UPDATE")
    };
    let (kind, old_tuple) = old.expect("REPLICA IDENTITY FULL sends the whole old row");
    assert_eq!(kind, OldTuple::Full);
    assert_eq!(old_tuple.len(), 3, "(1, 'hello', 10.5)");
    assert_eq!(
        old_image_of(&maps, rel_id, Some((kind, old_tuple))),
        OldImage::Full(&ImageRead::Positional)
    );
    assert_eq!(image_of(&maps, rel_id, new.len()), ImageRead::Positional);

    // The `D` is the same question, and the same answer.
    let bytes = unhex(DELETE_FULL);
    let Message::Delete { rel_id, old } = parsed(&bytes) else {
        panic!("the fixture is a DELETE")
    };
    assert_eq!(
        old_image_of(&maps, rel_id, Some(old)),
        OldImage::Full(&ImageRead::Positional)
    );
}

/// 1b — The per-row question, in one probe of the cache. [`RelationMaps::row`] is what
/// `PgReader::decoded_row` asks of every record: the width check and the old-image rule of one
/// record, from one entry, answered either as a whole row to read (both sides, and the layout
/// **by reference** — the row path clones nothing) or as a fence with the reason. A caller can never
/// see half of that: there is no answer that says "the new image is fine", because applying the new
/// image of a record whose old image is unreadable is the wrong view the fence exists to prevent.
#[test]
fn one_probe_answers_both_images_of_a_record_or_fences_the_record() {
    let mut maps = RelationMaps::default();
    install(
        &mut maps,
        REL_FULL,
        table("public", "lv_s2f_full", items_rows()),
    )
    .unwrap();

    let update = unhex(UPDATE_FULL);
    let Message::Update { rel_id, old, new } = parsed(&update) else {
        panic!("the fixture is an UPDATE")
    };

    // The whole old row of a FULL table: one answer, both sides, read by positions over the three
    // catalog columns.
    let answer = maps.row(rel_id, true, Some(new), old).unwrap();
    let RowAnswer::Readable(r) = &answer else {
        panic!("a record with the whole old row is a row to read, not {answer:?}")
    };
    assert_eq!(r.columns.len(), 3, "the columns the slots decode by");
    assert_eq!(*r.read, ImageRead::Positional);
    assert_eq!(
        r.old,
        Some(OldImage::Full(&ImageRead::Positional)),
        "the old side is answered against the same entry as the new one"
    );

    // An insert carries no old tuple by design, and that is not a fence.
    let insert = unhex(INSERT_FULL);
    let Message::Insert { new, .. } = parsed(&insert) else {
        panic!("the fixture is an INSERT")
    };
    let answer = maps.row(rel_id, false, Some(new), None).unwrap();
    let RowAnswer::Readable(r) = &answer else {
        panic!("an insert is a row to read, not {answer:?}")
    };
    assert_eq!(r.old, None, "and nothing to read on its old side");

    // The same record with the old row missing is a different record: fenced, and the caller applies
    // none of it (`a_u_with_a_short_old_image_never_reaches_a_partial_row` is the captured shape).
    assert_eq!(
        maps.row(rel_id, true, Some(new), None).unwrap(),
        RowAnswer::Fenced(why::NO_OLD_IMAGE)
    );

    // A tuple whose width no layout of the relation has — the mid-ALTER case test 4 captures — is
    // fenced the same way, rather than read positionally over a column list it does not match.
    install(
        &mut maps,
        REL_FULL_ADDED,
        table(
            "public",
            "lv_s2f_full",
            vec![
                plain("id", "integer"),
                plain("v", "text"),
                plain("n", "numeric(10,2)"),
                plain("c", "integer"),
            ],
        ),
    )
    .unwrap();
    assert_eq!(
        maps.row(rel_id, false, Some(new), None).unwrap(),
        RowAnswer::Fenced(why::UNREADABLE_IMAGE),
        "three cells are no image of a relation the stream just described with four"
    );

    // And a relation no `Relation` message described is the loud answer it has always been: an
    // error naming what probably happened, never a row skipped.
    assert!(maps
        .row(FULL + 1, false, Some(new), None)
        .unwrap_err()
        .to_string()
        .contains("no `Relation` message described"));
}

/// 2 — A `U` with a short old image never reaches a partial row. Both shapes of a table whose
/// identity is not FULL are captured on pg17: the `UPDATE` carries **no** old tuple at all, and the
/// `DELETE` carries a `'K'` one that is as wide as the row and NULL wherever the WAL has nothing.
/// Neither is a row: each is fenced with the reason the caller reports, and only a full old image
/// (test 1) is ever applied.
#[test]
fn a_u_with_a_short_old_image_never_reaches_a_partial_row() {
    let mut maps = RelationMaps::default();
    install(
        &mut maps,
        REL_KEY,
        table("public", "lv_s2f_key", items_rows()),
    )
    .unwrap();

    // The `UPDATE` of a primary-key-identity table: no old tuple, so no before-image to apply.
    let bytes = unhex(UPDATE_KEY_NO_OLD);
    let Message::Update { rel_id, old, new } = parsed(&bytes) else {
        panic!("the fixture is an UPDATE")
    };
    assert!(old.is_none(), "pg17 sends no old tuple here");
    // The new row is still a row of this relation, and is read by positions.
    assert_eq!(image_of(&maps, rel_id, new.len()), ImageRead::Positional);
    assert_eq!(
        old_image_of(&maps, rel_id, old),
        OldImage::Unknown(why::NO_OLD_IMAGE)
    );

    // The `DELETE`: a `'K'` old tuple. Its cell count is the published width, so only the tag says
    // it is not the whole row — which is why the rule reads the tag.
    let bytes = unhex(DELETE_KEY_OLD);
    let Message::Delete { rel_id, old } = parsed(&bytes) else {
        panic!("the fixture is a DELETE")
    };
    let (kind, old_tuple) = old;
    assert_eq!(kind, OldTuple::Key);
    assert_eq!(
        old_tuple.len(),
        3,
        "the 'K' tuple is as wide as the row: pgoutput fills the columns the WAL does not carry \
         with NULL, so a width check alone would read it as a full old row"
    );
    assert_eq!(
        old_image_of(&maps, rel_id, Some((kind, old_tuple))),
        OldImage::Unknown(why::KEY_ONLY_OLD_IMAGE)
    );
}

/// 3 — A row of a relation no `Relation` message described is an error, not a skip — for all three
/// row kinds, since each of them asks the cache the same question.
#[test]
fn a_row_of_a_relation_no_message_described_is_a_loud_error() {
    let mut maps = RelationMaps::default();
    install(
        &mut maps,
        REL_FULL,
        table("public", "lv_s2f_full", items_rows()),
    )
    .unwrap();

    let bytes = unhex(DELETE_KEY_OLD);
    let Message::Delete { old, .. } = parsed(&bytes) else {
        panic!("the fixture is a DELETE")
    };
    // Every question about an OID the stream never described: the same loud answer.
    for rel_id in [KEY, GEN17, FULL ^ 1] {
        let err = maps.image(rel_id, 3).unwrap_err().to_string();
        assert!(
            err.contains(&rel_id.to_string()) && err.contains("no `Relation` message"),
            "the refusal names the relation and what is missing: {err}"
        );
        assert!(maps.old_image(rel_id, Some(old)).is_err());
        assert!(maps.table(rel_id).is_err());
    }
    // And the described relation is still answerable afterwards: the error asked for nothing.
    assert_eq!(image_of(&maps, FULL, 3), ImageRead::Positional);
}

/// 4 — A `Relation` message that describes a changed definition invalidates the cached entry: the
/// caller has to ask the catalog again, and the rows of the old width are refused rather than read
/// by the old layout — and so is an old tuple of the *new* width that reaches the reader before its
/// message does. A message that describes what the cache already has costs no catalog read.
#[test]
fn a_changed_relation_invalidates_the_cached_entry() {
    let mut maps = RelationMaps::default();
    install(
        &mut maps,
        REL_FULL,
        table("public", "lv_s2f_full", items_rows()),
    )
    .unwrap();

    // The unchanged re-send of the same definition (pgoutput re-sends a Relation for the first
    // change of each relation in each transaction) asks the catalog nothing.
    let bytes = unhex(REL_FULL);
    let Message::Relation(r) = parsed(&bytes) else {
        panic!("the fixture is a Relation")
    };
    assert_eq!(maps.needs(&r), None, "the cached entry already matches");

    // `ALTER TABLE … ADD COLUMN c int`: the re-sent Relation carries four columns, and so do the
    // tuples that follow it. The cache sees a definition it does not have.
    let added = unhex(REL_FULL_ADDED);
    let Message::Relation(r_added) = parsed(&added) else {
        panic!("the fixture is a Relation")
    };
    assert_eq!(
        maps.needs(&r_added),
        Some(("public".into(), "lv_s2f_full".into())),
        "the new column list is a definition the cache does not have"
    );

    // A tuple of the NEW width that reaches the reader before its `Relation` message is not the
    // whole old row of the definition the cache has either: the old-image rule checks its width
    // against the declared one and fences it, rather than reading four cells by three positions.
    let added_update = unhex(UPDATE_FULL_ADDED);
    let Message::Update {
        rel_id,
        old,
        new: _,
    } = parsed(&added_update)
    else {
        panic!("the fixture is an UPDATE")
    };
    let (kind, old_tuple) = old.expect("the identity is FULL in both definitions");
    assert_eq!(old_tuple.len(), 4, "four cells, three columns in the cache");
    assert_eq!(
        old_image_of(&maps, rel_id, Some((kind, old_tuple))),
        OldImage::Unknown(why::SHORT_OLD_IMAGE)
    );

    let four = table(
        "public",
        "lv_s2f_full",
        vec![
            plain("id", "integer"),
            plain("v", "text"),
            plain("n", "numeric(10,2)"),
            plain("c", "integer"),
        ],
    );
    install(&mut maps, REL_FULL_ADDED, four).unwrap();

    // The new rows are four cells wide and read by positions over the four catalog columns; an
    // image of the OLD width is no longer an image of this relation — refused, not guessed.
    let bytes = unhex(INSERT_FULL_ADDED);
    let Message::Insert { rel_id, new } = parsed(&bytes) else {
        panic!("the fixture is an INSERT")
    };
    assert_eq!(image_of(&maps, rel_id, new.len()), ImageRead::Positional);
    assert_eq!(image_of(&maps, rel_id, 3), ImageRead::Refused);

    // The new UPDATE's old image is the four-column row, and the catalog answer is the new one.
    let bytes = unhex(UPDATE_FULL_ADDED);
    let Message::Update { rel_id, old, .. } = parsed(&bytes) else {
        panic!("the fixture is an UPDATE")
    };
    let (kind, old_tuple) = old.expect("the identity is still FULL");
    assert_eq!(
        old_image_of(&maps, rel_id, Some((kind, old_tuple))),
        OldImage::Full(&ImageRead::Positional)
    );
    assert_eq!(maps.table(rel_id).unwrap().columns.len(), 4);
    // The new definition matches itself, so the next re-send asks the catalog nothing either.
    assert_eq!(maps.needs(&r_added), None);
}

/// 5 — (the generated-column fold) pg17 publishes no generated column: the `Relation` message names
/// `id`, `a`, `b` while the catalog has `id`, `a`, `g`, `b`. The image lands on the right catalog
/// columns — `b` is catalog column 3, not the 2 a positional read would give it — and the whole old
/// row of the `U` and the `D` is still the whole published row.
#[test]
fn pg17_publishes_no_generated_column_and_the_image_lands_on_the_right_columns() {
    let mut maps = RelationMaps::default();
    install(
        &mut maps,
        REL_GEN17,
        table(
            "public",
            "lv_s2f_gen",
            vec![
                plain("id", "integer"),
                plain("a", "integer"),
                stored("g", "a * 2"),
                plain("b", "integer"),
            ],
        ),
    )
    .unwrap();

    let bytes = unhex(INSERT_GEN17);
    let Message::Insert { rel_id, new } = parsed(&bytes) else {
        panic!("the fixture is an INSERT")
    };
    assert_eq!(rel_id, GEN17);
    assert_eq!(
        new.len(),
        3,
        "id, a, b — the STORED column is not on the wire"
    );
    let ImageRead::Mapped(map) = image_of(&maps, rel_id, new.len()) else {
        panic!("an image with a column left out is read through a map")
    };
    // Slot 2 is `b`, the catalog's fourth column; the generated column has no slot at all.
    assert_eq!(map.column_of(0), Some(0));
    assert_eq!(map.column_of(1), Some(1));
    assert_eq!(map.column_of(2), Some(3));
    assert_eq!(map.slot_of(3), Some(2));
    assert_eq!(
        map.slot_of(2),
        None,
        "the generated value has no slot to read"
    );
    assert_eq!(map.len(), 3);

    // The whole old row of the `U` is the same three columns, and usable. So is the `D`'s.
    let bytes = unhex(UPDATE_GEN17);
    let Message::Update { rel_id, old, .. } = parsed(&bytes) else {
        panic!("the fixture is an UPDATE")
    };
    let (kind, old_tuple) = old.expect("REPLICA IDENTITY FULL");
    assert_eq!(
        old_image_of(&maps, rel_id, Some((kind, old_tuple))),
        OldImage::Full(&ImageRead::Mapped(map.clone()))
    );
    let bytes = unhex(DELETE_GEN17);
    let Message::Delete { rel_id, old } = parsed(&bytes) else {
        panic!("the fixture is a DELETE")
    };
    assert_eq!(
        old_image_of(&maps, rel_id, Some(old)),
        OldImage::Full(&ImageRead::Mapped(map))
    );
}

/// 6 — (the generated-column fold) pg18 with `publish_generated_columns = stored` publishes the
/// STORED column and still no VIRTUAL one: the `Relation` message names four of the table's five
/// columns, and the published STORED value sits on the catalog column it belongs to.
#[test]
fn pg18_publishes_the_stored_generated_column_and_never_the_virtual_one() {
    let mut maps = RelationMaps::default();
    install(
        &mut maps,
        REL_PUBGEN18,
        table(
            "public",
            "lv_s2f_pubgen",
            vec![
                plain("id", "integer"),
                plain("a", "integer"),
                stored("g_stored", "a * 2"),
                plain("b", "integer"),
                virtual_column("g_virtual", "b + 1"),
            ],
        ),
    )
    .unwrap();

    let bytes = unhex(INSERT_PUBGEN18);
    let Message::Insert { rel_id, new } = parsed(&bytes) else {
        panic!("the fixture is an INSERT")
    };
    assert_eq!(rel_id, PUBGEN18);
    assert_eq!(new.len(), 4, "id, a, g_stored, b");
    let ImageRead::Mapped(map) = image_of(&maps, rel_id, new.len()) else {
        panic!("the VIRTUAL column is left out, so the image is mapped")
    };
    assert_eq!(
        map.column_of(2),
        Some(2),
        "the STORED value is its column's"
    );
    assert_eq!(map.column_of(3), Some(3), "and `b` is still `b` after it");
    assert_eq!(
        map.slot_of(4),
        None,
        "the VIRTUAL value is never on the wire"
    );

    // Its `DELETE` is the primary-key identity's `'K'` tuple: fenced, whatever its four cells say.
    let bytes = unhex(DELETE_PUBGEN18);
    let Message::Delete { rel_id, old } = parsed(&bytes) else {
        panic!("the fixture is a DELETE")
    };
    assert_eq!(old.1.len(), 4);
    assert_eq!(
        old_image_of(&maps, rel_id, Some(old)),
        OldImage::Unknown(why::KEY_ONLY_OLD_IMAGE)
    );
}

/// 7 — (the generated-column fold) pg19: `GENERATED ALWAYS AS (…)` alone is a VIRTUAL column there,
/// and a VIRTUAL column is never published — the image of this table is its three plain columns,
/// mapped so that `b` lands on the catalog's fourth column. And pg18's default publication of the
/// same shape omits a STORED column too: one rule, one code path for the three majors.
#[test]
fn pg19_leaves_the_virtual_generated_column_the_default_makes_out_of_every_image() {
    let mut maps = RelationMaps::default();
    install(
        &mut maps,
        REL_VIRT19,
        table(
            "public",
            "lv_s2f_virt",
            vec![
                plain("id", "integer"),
                plain("a", "integer"),
                virtual_column("g_virtual", "b + 1"),
                plain("b", "integer"),
            ],
        ),
    )
    .unwrap();

    let bytes = unhex(INSERT_VIRT19);
    let Message::Insert { rel_id, new } = parsed(&bytes) else {
        panic!("the fixture is an INSERT")
    };
    assert_eq!(rel_id, VIRT19);
    assert_eq!(new.len(), 3);
    let ImageRead::Mapped(map) = image_of(&maps, rel_id, new.len()) else {
        panic!("an image with a column left out is read through a map")
    };
    assert_eq!(map.column_of(0), Some(0));
    assert_eq!(map.column_of(1), Some(1));
    assert_eq!(map.column_of(2), Some(3));
    assert_eq!(map.slot_of(2), None);

    let mut maps18 = RelationMaps::default();
    install(
        &mut maps18,
        REL_NOGEN18,
        table(
            "public",
            "lv_s2f_nogen",
            vec![
                plain("id", "integer"),
                plain("a", "integer"),
                stored("g_stored", "a * 2"),
                plain("b", "integer"),
                virtual_column("g_virtual", "b + 1"),
            ],
        ),
    )
    .unwrap();
    let bytes = unhex(INSERT_NOGEN18);
    let Message::Insert { rel_id, new } = parsed(&bytes) else {
        panic!("the fixture is an INSERT")
    };
    assert_eq!(rel_id, NOGEN18);
    let ImageRead::Mapped(map) = image_of(&maps18, rel_id, new.len()) else {
        panic!("both generated columns are left out")
    };
    assert_eq!(map.column_of(2), Some(3));
    assert_eq!(
        map.slot_of(2),
        None,
        "the unpublished STORED column has no slot"
    );
    assert_eq!(map.slot_of(4), None);
}

/// The safety net under the mapping rule: a `Relation` message that hides a *plain* column is a
/// publication the views cannot be maintained from, and it is refused at the message — with its rows
/// refused after it — rather than read as a row with a hole in it.
#[test]
fn a_publication_that_hides_a_plain_column_is_refused_not_guessed() {
    let mut maps = RelationMaps::default();
    // The captured `lv_s2f_full` Relation (id, v, n) against a catalog with a fourth plain column:
    // what a `CREATE PUBLICATION … FOR TABLE … (id, v, n)` column list leaves the stream with.
    let err = install(
        &mut maps,
        REL_FULL,
        table(
            "public",
            "lv_s2f_full",
            vec![
                plain("id", "integer"),
                plain("v", "text"),
                plain("n", "numeric(10,2)"),
                plain("c", "integer"),
            ],
        ),
    )
    .unwrap_err()
    .to_string();
    assert!(
        err.contains("`public`.`lv_s2f_full`") && err.contains("leaves out a plain column"),
        "the refusal names the table and the reason: {err}"
    );

    // The rows of that relation are refused, and an old image of it is fenced rather than applied.
    assert_eq!(image_of(&maps, FULL, 3), ImageRead::Refused);
    let bytes = unhex(DELETE_FULL);
    let Message::Delete { rel_id, old } = parsed(&bytes) else {
        panic!("the fixture is a DELETE")
    };
    assert_eq!(
        old_image_of(&maps, rel_id, Some(old)),
        OldImage::Unknown(why::UNRECONCILED_RELATION)
    );
}

/// An `'u'` cell — a toasted value this statement did not change — needs no re-read of the source,
/// because the whole value is in the full old image. PostgreSQL de-TOASTs both tuples of an update
/// under `REPLICA IDENTITY FULL` before pgoutput sees them, measured for pg16 by `pgoutput`'s own
/// `update_toasted_unchanged_real_bytes` and again for pg17 by `UPDATE_FULL` above, so the cell only
/// reaches the wire with a narrower identity; these bytes are built to the layout of the captured
/// `lv_s2f_full` messages, which is the shape the rule has to answer for.
#[test]
fn a_full_old_image_answers_an_unchanged_toast_cell() {
    let mut maps = RelationMaps::default();
    install(
        &mut maps,
        REL_FULL,
        table("public", "lv_s2f_full", items_rows()),
    )
    .unwrap();

    // 'U' rel: the old tuple is the whole row (1, 'txt', 10.5) and the new tuple leaves `v` as an
    // unchanged toasted value while it changes `n`.
    let mut b = vec![b'U'];
    b.extend_from_slice(&FULL.to_be_bytes());
    b.push(b'O');
    b.extend_from_slice(&[0x00, 0x03]);
    b.extend_from_slice(b"t");
    b.extend_from_slice(&1_u32.to_be_bytes());
    b.extend_from_slice(b"1");
    b.extend_from_slice(b"t");
    b.extend_from_slice(&3_u32.to_be_bytes());
    b.extend_from_slice(b"txt");
    b.extend_from_slice(b"t");
    b.extend_from_slice(&4_u32.to_be_bytes());
    b.extend_from_slice(b"10.5");
    b.push(b'N');
    b.extend_from_slice(&[0x00, 0x03]);
    b.extend_from_slice(b"t");
    b.extend_from_slice(&1_u32.to_be_bytes());
    b.extend_from_slice(b"1");
    b.push(b'u');
    b.extend_from_slice(b"t");
    b.extend_from_slice(&4_u32.to_be_bytes());
    b.extend_from_slice(b"20.5");
    let Message::Update { rel_id, old, new } = pgoutput::parse(&b).expect("the tuple pair parses")
    else {
        panic!("the fixture is an UPDATE")
    };
    let (kind, old_tuple) = old.expect("the identity is FULL");
    assert_eq!(
        old_image_of(&maps, rel_id, Some((kind, old_tuple))),
        OldImage::Full(&ImageRead::Positional),
        "the old image is the whole row, unchanged-toasted cells in the new tuple included"
    );
    // The value the 'u' stands for is in the old image, so whoever reads that column reads the old
    // tuple: no query to the source, and no code path here that would make one.
    let old_cells: Vec<Cell<'_>> = old_tuple.columns().map(|c| c.unwrap()).collect();
    let new_cells: Vec<Cell<'_>> = new.columns().map(|c| c.unwrap()).collect();
    assert_eq!(old_cells[1], Cell::Text(b"txt"));
    assert_eq!(new_cells[1], Cell::Unchanged);
}

/// The set the per-flush catalog re-check of S3d asks `pg_catalog` about is exactly the set whose
/// rows this session decodes — and nothing more.
///
/// Three things follow, and the test asserts all three, because each is one of the ways the re-check
/// could quietly cost more than the owner was told, or quietly check nothing:
///
/// - a relation no `Relation` message described is **not** in it. A publication's other tables, or a
///   table this slot has never seen a row of, must not join the flush's statement: the promised cost
///   is one statement per flush for the definitions the stream actually decodes rows under;
/// - every described relation **is** in it, with the `(schema, name)` the message carried — the
///   relation that is missing from the set is the one whose DDL nothing notices, which is #57's silent
///   wrong result back again;
/// - a relation `pgoutput` re-describes stays in it once, from the fresh description. An `ALTER`
///   mid-stream must not grow the set (a growing set is a per-flush cost that grows with uptime), and
///   the entry that answers rows afterwards is the new one, so a re-described relation is re-fingerprinted
///   from what the server now says rather than from what it said before the `ALTER`.
#[test]
fn the_recheck_asks_about_exactly_the_relations_whose_rows_this_session_decodes() {
    let mut maps = RelationMaps::default();
    assert!(
        maps.described().is_empty(),
        "a stream that has described nothing asks the server nothing"
    );

    install(
        &mut maps,
        REL_FULL,
        table("public", "lv_s2f_full", items_rows()),
    )
    .unwrap();
    install(
        &mut maps,
        REL_KEY,
        table("public", "lv_s2f_key", items_rows()),
    )
    .unwrap();

    let mut described = maps.described();
    described.sort();
    assert_eq!(
        described,
        vec![
            (FULL, ("public".to_string(), "lv_s2f_full".to_string())),
            (KEY, ("public".to_string(), "lv_s2f_key".to_string())),
        ],
        "the re-check's set is not the set this session decodes rows of"
    );

    // `pgoutput` re-describes `lv_s2f_full` after its `ALTER … ADD COLUMN`: the same relation, the
    // same OID, one entry — and the rows afterwards answer the four columns the new description has.
    install(
        &mut maps,
        REL_FULL_ADDED,
        table(
            "public",
            "lv_s2f_full",
            vec![
                plain("id", "integer"),
                plain("v", "text"),
                plain("n", "numeric(10,2)"),
                plain("c", "integer"),
            ],
        ),
    )
    .unwrap();

    let mut after = maps.described();
    after.sort();
    assert_eq!(
        after, described,
        "a re-described relation joined the re-check's set a second time"
    );
    assert!(
        maps.image(FULL, 4).is_ok(),
        "the entry a re-describe installed does not answer the definition it described"
    );
    assert_eq!(
        maps.table(FULL).unwrap().columns.len(),
        4,
        "the metadata a row is decoded against is the one from before the ALTER"
    );
    let old_width = maps.image(FULL, 3);
    assert!(
        !matches!(
            old_width,
            Ok(ImageRead::Mapped(_)) | Ok(ImageRead::Positional)
        ),
        "a row of the pre-ALTER width still decodes against the image of the new definition: \
         {old_width:?}"
    );
}
