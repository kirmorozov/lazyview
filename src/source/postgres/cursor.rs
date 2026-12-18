//! The order and text rules of a PostgreSQL cursor — the flavor sibling of
//! [`crate::source::mysql::cursor_key`].
//!
//! A PostgreSQL source's position is an LSN: the server prints it as two uppercase hex halves
//! over a slash (`0/1C298628`, `pg_lsn`'s own output) and orders it as the 64-bit number those
//! halves spell. Both facts shape this file, and the second is its whole reason to exist: text
//! order is not LSN order (`0/10` sorts before `0/9` as text, after it as a number), so the
//! ordering of a `Cursor` goes through [`cursor_key`], never through the text. The live proof of
//! both against the server itself is the `pgsrc_cursor` suite (it reads the server's own words
//! and its own `pg_lsn` operators and compares).
//!
//! Why this module: `Cursor` is a shared type, and the arms of its `Ord`, `Display` and parse run
//! through these rules (D5). What reaches the
//! server — reading `confirmed_flush_lsn` out of `pg_replication_slots`, creating the slot — is
//! host code in [`crate::pgsrc::slot`]; the drift test there (`the_copy_set_and_the_slot_agree_on
//! _one_lsn`) pins that the two grammars never split, because one parses the text the metadata
//! tables store and the other parses the text the server prints.

use crate::source::mysql;
use crate::source::{Cursor, Position};

/// The canonical text of the LSN `at`: two uppercase hex halves over a slash, no leading zeros —
/// the spelling `pgwire_replication::Lsn` renders and the slot module stores (its drift test pins
/// the pair), and the spelling the metadata tables hold. It is a text `pg_lsn` accepts on every
/// major; what the majors *print* differs (pg17 and pg18 print this unchanged, pg19 pads the low
/// half to eight digits — found by the `pgsrc_cursor` suite, which therefore pins the relation
/// that holds across all of them: one number, one server spelling, and our canonical text the
/// fixed point of parse-then-display).
pub(crate) fn lsn_text(at: u64) -> String {
    format!("{:X}/{:X}", at >> 32, at & 0xFFFF_FFFF)
}

/// One half of an LSN text: 1 to 8 ASCII hex digits, nothing else. The length ceiling is the
/// `pg_lsn` fact (a 9th digit would be a value the type cannot hold, and a shift past 32 bits
/// would silently drop it — the same refusal `crate::pgsrc::slot::parse_cursor` makes); a leading
/// `+` is refused with the byte check, and the empty half has no value to name.
fn hex_half(half: &str) -> Option<u32> {
    if half.is_empty() || half.len() > 8 || !half.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    u32::from_str_radix(half, 16).ok()
}

/// The number an LSN text spells, or `None` when it is not one: exactly one `/`, two
/// [`hex_half`]s. Case is accepted on the way in (a text a human typed or a log printed) and
/// canonical on the way out through [`lsn_text`], the way the server's own input function works.
pub(crate) fn lsn_value(text: &str) -> Option<u64> {
    let (hi, lo) = text.split_once('/')?;
    let (hi, lo) = (hex_half(hi)? as u64, hex_half(lo)? as u64);
    Some((hi << 32) | lo)
}

/// A cursor's text as this flavor spells it: the canonical LSN, and the optional `[g=…]` carried
/// field after it — never a `file:pos`. The carried text of this flavor is not a GTID set but the
/// cluster identity (`system_identifier:database:timeline=N`, the ha plan §3, written by
/// [`crate::pgsrc::resume::ClusterIdentity::cursor_text`] and compared by
/// [`crate::pgsrc::resume::verdict`], never ordered), which is why the payload is left exactly as
/// it came: the timeline rides at the end because the verdict reads it there, and a field the
/// order never looks at cannot make a promote a false stop. The container is split with the shared
/// [`mysql::split_gtid`].
pub(crate) fn parse(text: &str) -> Option<(Position, Option<String>)> {
    let (at, g) = mysql::split_gtid(text.trim());
    // A text with a colon outside the carried field is a binlog coordinate: a cursor stored under
    // another family's rules. Refusing it is not politeness — a `file:pos` read as an LSN would
    // resume a slot from a position that means nothing there (the same refusal
    // `crate::pgsrc::slot::parse_cursor` makes, with the same reason).
    if at.contains(':') {
        return None;
    }
    let at = lsn_value(at)?;
    Some((
        Position {
            file: lsn_text(at),
            pos: at,
        },
        g.map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string),
    ))
}

/// A coordinate as this flavor stores it: no text is no position; an LSN text is stored canonical
/// (uppercase, no leading zeros) with `pos` set to its number — that pair is the invariant
/// [`cursor_key`] orders on, and every `Cursor` passes through this function, because the
/// constructors are the only way a `Position` becomes a `Cursor`.
///
/// A text that does not parse becomes **no position**, not a position with a guessed number: the
/// caller had no PostgreSQL position to give (a text from another family, a hand-built
/// coordinate), and the safe direction of that mistake is the one `is_some` refuses to resume
/// from — the other direction, ordering garbage as some number, is exactly the silent gap the
/// failover plan is written against.
pub(crate) fn normalize(at: &Position) -> Position {
    match lsn_value(at.file.trim()) {
        Some(at) => Position {
            file: lsn_text(at),
            pos: at,
        },
        None => Position {
            file: String::new(),
            pos: 0,
        },
    }
}

/// The cursor's order for this flavor — the numeric LSN, reached from `Cursor`'s `Ord` so the
/// rule lives here and not on the generic side (the shape [`crate::source::mysql::cursor_key`]
/// established). There is no file, so the key's first slot is a constant and the second carries
/// the number; `pos` is that number by the invariant of [`normalize`]. Text order — which the
/// server does not use and which flips on `0/9` against `0/10` — never decides anything here.
pub(crate) fn cursor_key(at: &Position) -> (u64, u64) {
    (0, at.pos)
}

/// The text the metadata tables hold for a PostgreSQL cursor: the canonical LSN (the `file` half
/// of the coordinate, which is all of it) and the optional carried field in the `[g=…]` container.
/// `Cursor::Display` hands its PostgreSQL arm here, the way it takes `file:pos` grammar from the
/// MySQL family's shape.
pub(crate) fn fmt_text(
    at: &Position,
    gtid: Option<&str>,
    f: &mut std::fmt::Formatter<'_>,
) -> std::fmt::Result {
    match gtid {
        Some(g) => write!(f, "{}[g={}]", at.file, g),
        None => write!(f, "{}", at.file),
    }
}

/// The refusal `can_resume` and `gtid_covers` answer with for this flavor.
///
/// Both questions are MySQL-shaped: *does this source still serve this binlog file* and *has this
/// server executed every transaction of this GTID set*. Neither has a PostgreSQL answer that
/// could be read off a cursor text: the honest verdict reads the slot row
/// (`confirmed_flush_lsn`, `wal_status`, `invalidated`) and the carried cluster identity, and
/// belongs to `pgsrc::resume::verdict` (the ha plan, PR H3). A `false` here would stop a
/// resumable stream and a `true` would resume an unprovable gap — both are the MySQL-shaped lie
/// the explicit arm exists to refuse — so the question comes back as an error naming who answers
/// it, never as an answer.
pub(crate) fn resume_bails(question: &str, cursor: &Cursor) -> anyhow::Result<bool> {
    anyhow::bail!(
        "`{cursor}`: {question} is not a question the generic cursor side asks a PostgreSQL \
         source — the slot row and the cluster identity answer it, in pgsrc::resume::verdict \
         (the ha plan, PR H3), never a MySQL-shaped rule over the cursor text"
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::source::Flavor;
    use std::cmp::Ordering;
    use std::collections::hash_map::DefaultHasher;
    use std::hash::{Hash, Hasher};

    fn hash_of(c: &Cursor) -> u64 {
        let mut h = DefaultHasher::new();
        c.hash(&mut h);
        h.finish()
    }

    /// The rule this module exists for: `Cursor`'s order is the numeric LSN, not its text.
    /// Pinned both ways — every sample compares to every other by its number, and the pair where
    /// the two orders disagree (`0/9` against `0/10`) is named outright: as text `0/10` sorts
    /// first, as LSNs it is second. The live twin of this asserts the same against the server's
    /// own `pg_lsn` operators (`pgsrc_cursor_orders_as_the_server_orders`).
    #[test]
    fn lsn_ordering_is_numeric() {
        let samples: [(&str, u64); 6] = [
            ("0/0", 0),
            ("0/9", 9),
            ("0/10", 16),
            ("0/1C298628", 0x1C29_8628),
            ("F/FFFFFFFF", 0xFF_FFFF_FFFF),
            ("10/0", 0x100_0000_0000),
        ];
        let cursors: Vec<Cursor> = samples
            .iter()
            .map(|(text, _)| Flavor::Postgres.parse_cursor(text).expect("an LSN"))
            .collect();
        for (i, a) in cursors.iter().enumerate() {
            for (j, b) in cursors.iter().enumerate() {
                let want = samples[i].1.cmp(&samples[j].1);
                assert_eq!(a.cmp(b), want, "{} vs {}", samples[i].0, samples[j].0);
            }
        }
        // The text order flips exactly where this test says it does.
        assert!(
            samples[2].0 < samples[1].0,
            "as text, `0/10` sorts before `0/9`"
        );
        assert_eq!(
            cursors[1].cmp(&cursors[2]),
            Ordering::Less,
            "as LSNs, after it"
        );
        // The number is what `cursor_key` answers with, and `normalize` guarantees it: a
        // hand-built coordinate is re-derived from its text, never trusted as given.
        assert_eq!(cursor_key(&cursors[3].to_position()), (0, 0x1C29_8628));
        let hand_built = Cursor::from_parts(Flavor::Postgres, "0/1c298628".into(), 42);
        assert_eq!(cursor_key(&hand_built.to_position()), (0, 0x1C29_8628));
    }

    /// The carried field survives a promote: a failover advances the timeline, and the plan
    /// (ha §3.2) keeps the timeline out of the identity precisely because an identity that
    /// changes on switchover turns every switchover into a false stop. This pins the host-neutral
    /// half of that guarantee: whatever the carried text says — even a different text after a
    /// promote — `Ord`, `Eq` and `Hash` never look at it, so a cursor still compares Equal to
    /// itself at the same LSN, while `Display` keeps the two identities byte-distinct for the
    /// verdict (H3) to compare.
    #[test]
    fn identity_survives_a_timeline_change() {
        let at = "0/1C298628";
        let before = Flavor::Postgres
            .parse_cursor(&format!("{at}[g=7001234567890123456:lvtest]"))
            .expect("an LSN with an identity");
        let after = Flavor::Postgres
            .parse_cursor(&format!("{at}[g=7001234567890123456:lvtest:timeline=3]"))
            .expect("the same LSN, the identity changed by a promote");
        assert_eq!(before.cmp(&after), Ordering::Equal);
        assert_eq!(before, after, "Eq ignores the carried field");
        assert_eq!(hash_of(&before), hash_of(&after), "and so does Hash");
        assert_ne!(
            before.to_string(),
            after.to_string(),
            "the texts stay distinct — the verdict compares them, the order never does"
        );
        // And the order still comes from the position alone: an identity on either side of a
        // real gap cannot mask it or fake one.
        let ahead = Flavor::Postgres
            .parse_cursor("0/1C298629[g=7001234567890123456:lvtest]")
            .expect("one byte past");
        assert_eq!(before.cmp(&ahead), Ordering::Less);
        assert_eq!(after.cmp(&ahead), Ordering::Less);
    }

    /// The text the metadata tables store round-trips byte-for-byte through `Display` and
    /// `Flavor::parse_cursor` — with the carried field (colons and all), from a lowercase input
    /// (which canonicalizes), and with the refusals that make a wrong-family text impossible:
    /// a binlog coordinate, a half over 8 hex digits, an unterminated bracket, the empty text.
    #[test]
    fn cursor_text_round_trip() {
        for canonical in [
            "0/0",
            "0/9",
            "0/1C298628",
            "FFFF/FFFFFFFF",
            "0/1C298628[g=7001234567890123456:lvtest]",
        ] {
            let c = Flavor::Postgres
                .parse_cursor(canonical)
                .unwrap_or_else(|| panic!("`{canonical}` is this flavor's text"));
            assert_eq!(c.to_string(), canonical, "byte-for-byte");
            assert_eq!(c.flavor(), Flavor::Postgres);
        }
        // Lowercase in, canonical out — and the canonical text is then a fixed point.
        let lowered = Flavor::Postgres
            .parse_cursor("0/1c298628")
            .expect("case is accepted on the way in");
        assert_eq!(lowered.to_string(), "0/1C298628");
        // An empty carried text carries nothing.
        assert_eq!(
            Flavor::Postgres
                .parse_cursor("0/9[g=]")
                .expect("an LSN with an empty bracket")
                .gtid(),
            None
        );
        // Refusals, each a text that must never become a position: a binlog coordinate (a cursor
        // written by another family), a digit overflow (a value `pg_lsn` cannot hold), an
        // unterminated container, a sign, and the empty text — no position has one spelling
        // (`Cursor::none`), and it is not this text.
        for not_a_cursor in [
            "binlog.000004:228",
            "0/100000000",
            "100000000/0",
            "0/1C298628[g=unterminated",
            "+0/9",
            "",
            "09",
            "/9",
            "0/",
        ] {
            assert!(
                Flavor::Postgres.parse_cursor(not_a_cursor).is_none(),
                "`{not_a_cursor}` is not a PostgreSQL cursor"
            );
        }
        // `0/0` is a position (the start of the WAL); `Cursor::none` is not — the two spellings
        // stay apart the way `is_some` requires.
        let zero = Flavor::Postgres
            .parse_cursor("0/0")
            .expect("start of the WAL");
        assert!(zero.is_some());
        let none = Cursor::none(Flavor::Postgres);
        assert!(!none.is_some());
        assert_ne!(zero, none);
        // A text that does not parse can also never *become* a position: `normalize` turns a
        // hand-built foreign coordinate into no position, ordering-wise nothing.
        let foreign = Cursor::from_parts(Flavor::Postgres, "binlog.000004:228".into(), 99);
        assert!(!foreign.is_some());
        assert_eq!(foreign.cmp(&none), Ordering::Equal);
    }

    /// One engine has one source, but the `Ord` must stay total and consistent with `Eq` anyway:
    /// cursors of different flavors compare by the flavor first and are **never** `Equal` — a
    /// MySQL cursor that happens to look like an LSN, or an LSN that happens to sit beside a
    /// `file:pos`, cannot be mistaken for the same resume point.
    #[test]
    fn flavor_mismatch_never_orders_equal() {
        let pg = Flavor::Postgres
            .parse_cursor("0/4")
            .expect("a PostgreSQL cursor");
        let mysql = Flavor::MySql
            .parse_cursor("0:4")
            .expect("a MySQL cursor at the same-looking coordinate");
        assert_ne!(pg, mysql, "different flavors are never the same cursor");
        assert_ne!(pg.cmp(&mysql), Ordering::Equal, "and never order Equal");
        assert_eq!(
            pg.cmp(&mysql),
            mysql.cmp(&pg).reverse(),
            "the order stays total"
        );
        // Even two flavors that share every rule are not the same cursor: the flavor comes first
        // in both `Eq` and `Ord`, so a MySQL cursor and a Percona one at the same coordinate are
        // distinct, ordered by the flavor — a saved position can never cross families by
        // accident, and the PostgreSQL text against either is distinct whatever it looks like.
        let percona = Flavor::Percona.parse_cursor("0:4").expect("same rules");
        assert_ne!(mysql, percona);
        assert_ne!(mysql.cmp(&percona), Ordering::Equal);
        assert_eq!(mysql.cmp(&percona), percona.cmp(&mysql).reverse());
        assert_ne!(pg.cmp(&percona), Ordering::Equal);
        // Consistency with `Eq`, the direction that matters for a resume comparison: Equal by
        // order only when equal by value.
        let pg2 = Flavor::Postgres.parse_cursor("0/4").expect("same LSN");
        assert_eq!(pg.cmp(&pg2), Ordering::Equal);
        assert_eq!(pg, pg2);
        assert_eq!(hash_of(&pg), hash_of(&pg2));
    }

    /// The generic resume path refuses the PostgreSQL arm instead of answering it: the explicit
    /// `can_resume` and `gtid_covers` arms route here, and what comes back is an error naming
    /// `pgsrc::resume::verdict` — the place the slot row and the carried identity decide. A
    /// `true` here would resume an unprovable gap and a `false` would stop a provable resume;
    /// only the refusal is honest until H3 wires the verdict, and after it, this stays the gate
    /// that keeps the generic side from answering a PostgreSQL question.
    #[test]
    fn can_resume_postgres_bails() {
        let c = Flavor::Postgres
            .parse_cursor("0/1C298628[g=7001234567890123456:lvtest]")
            .expect("an LSN with an identity");
        for question in ["can_resume", "gtid_covers"] {
            let err = resume_bails(question, &c)
                .expect_err("the PostgreSQL arm answers nothing, it refuses");
            let msg = err.to_string();
            assert!(msg.contains("pgsrc::resume::verdict"), "{msg}");
            assert!(
                msg.contains(question),
                "{msg} names the question it refuses"
            );
            assert!(
                msg.contains("0/1C298628"),
                "{msg} names the cursor it was asked about"
            );
        }
    }
}
