//! #331 — a chunk's rows and keys go out in the order the target's index keeps them in.
//!
//! A chunk is written as autocommit statements (owner, #331: no transaction), so two writers of one
//! table deadlock (ERROR 1213) only when two of their statements cross: one holds a row the other
//! wants while it wants a row the other holds. A multi-row upsert takes its row locks in the order
//! of its VALUES, which is lazyview's sort; a delete or an update by key takes them as its scan
//! meets them, which is the index's order. Statements that agree on one order queue instead of
//! crossing. [`Datum`]'s own order is not the index's: it compares text by its bytes (`'B' < 'a'`,
//! where a case-insensitive collation says `'a' < 'B'`), a float by its bit pattern (every negative
//! after every positive), a DECIMAL by its digits as text (`'10.50' < '9.50'`), a TIME sign first
//! (the negatives after the positives), and an ENUM or a SET by its label, where the server stores
//! and indexes a position or a bit mask.
//!
//! [`cmp`] compares two values of one column the way the MySQL family's index does. Text by the
//! collation's weights: the UCA collations with the DUCET order of the ASCII characters
//! (whitespace, punctuation, digits, then letters, case folded; control characters ignored) of
//! their UCA version (`_0900_` and `uca1400`; `_unicode_` and `_520_`, whose older tables put the
//! grave accent and the circumflex before the other punctuation), the other case-insensitive ones (`general`, the 8-bit `_ci` ones)
//! by their upper-case fold, a `_bin` one by code point; a Latin-1 letter with an accent as its base
//! letter (`é` as `e`); PAD SPACE (every collation but the `_0900_` and `_nopad_` ones) pads the
//! shorter value with spaces. Numbers by their value, a TIME by its signed duration, an ENUM by its
//! position and a SET by its bit mask. Values the index holds as one entry (collation-equal text,
//! `-0.0` and `0.0`) are then ordered by their `Datum` order, so the order is total and two values
//! compare equal only when they are equal.
//!
//! What this does not see: text beyond Latin-1 compares by its folded code point, after all ASCII,
//! which is not the collation's order for every script; a case-sensitive non-UCA collation
//! compares by code point; a PostgreSQL target's text takes the database's collation, which
//! lazyview does not know (D2), and gets this order too. Two keys that the two orders put the other
//! way round can still cross there, and the statement retry (`supervisor::retrying`) absorbs that
//! 1213 as it absorbed every one before this order.
//!
//! The equality counterpart, for a declared UNIQUE, is [`super::order`]'s `fold` (#650).
//!
//! Cost (owner rule: nothing per event): no allocation. One call per comparison of a chunk's sorts,
//! which compared with `Datum`'s order before: a text value is walked once per comparison, an ENUM
//! or SET label is looked up in the column's type.

use std::cmp::Ordering;

use super::MvCol;
use crate::datum::Datum;

/// Compares `a` and `b`, values of `col`, in the order of the target's index (see the module
/// docs). A total order: equal only for equal values.
pub(super) fn cmp(col: &MvCol, a: &Datum, b: &Datum) -> Ordering {
    index_cmp(col, a, b).then_with(|| a.cmp(b))
}

/// [`cmp`] over the columns `at` of two whole rows, in that order.
pub(super) fn cmp_rows(cols: &[MvCol], at: &[usize], a: &[Datum], b: &[Datum]) -> Ordering {
    at.iter()
        .map(|&p| cmp(&cols[p], &a[p], &b[p]))
        .find(|o| o.is_ne())
        .unwrap_or(Ordering::Equal)
}

/// [`cmp`] over two keys whose `i`-th value is a value of column `at[i]` (a row key or a unit).
pub(super) fn cmp_keys(cols: &[MvCol], at: &[usize], a: &[Datum], b: &[Datum]) -> Ordering {
    at.iter()
        .zip(a.iter().zip(b))
        .map(|(&p, (x, y))| cmp(&cols[p], x, y))
        .find(|o| o.is_ne())
        .unwrap_or_else(|| a.len().cmp(&b.len()))
}

/// The index's own comparison; `Equal` where it holds the two as one entry, or where `Datum`'s
/// order is already the index's (NULL first, integers, dates, binary strings).
fn index_cmp(col: &MvCol, a: &Datum, b: &Datum) -> Ordering {
    match (a, b) {
        (Datum::Float(x), Datum::Float(y)) => f64::from_bits(*x).total_cmp(&f64::from_bits(*y)),
        // A TIME the last hour of the range holds with a fraction is text (`datum::time_param`).
        (Datum::Time(..) | Datum::Bytes(_), Datum::Time(..) | Datum::Bytes(_))
            if col.data_type == "time" =>
        {
            match (time_us(a), time_us(b)) {
                (Some(x), Some(y)) => x.cmp(&y),
                _ => Ordering::Equal,
            }
        }
        (Datum::Bytes(x), Datum::Bytes(y)) => match col.data_type.as_str() {
            "decimal" => decimal_cmp(x, y).unwrap_or(Ordering::Equal),
            "enum" => match (label(&col.column_type, x), label(&col.column_type, y)) {
                (Some(x), Some(y)) => x.cmp(&y),
                _ => Ordering::Equal,
            },
            "set" => match (set_mask(&col.column_type, x), set_mask(&col.column_type, y)) {
                (Some(x), Some(y)) => x.cmp(&y),
                _ => Ordering::Equal,
            },
            t if super::is_text_type(t) => text_cmp(col, x, y),
            _ => Ordering::Equal,
        },
        _ => Ordering::Equal,
    }
}

/// How a collation weighs a character (see the module docs).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Weights {
    /// The UCA collations: the DUCET order of ASCII of their UCA version (a weight per ASCII
    /// code), letters case folded.
    Uca(&'static [u8; 128]),
    /// The other case-insensitive collations: the upper-case fold.
    Upper,
    /// `_bin`, and the case-sensitive collations outside the UCA.
    CodePoint,
}

/// The weights and the PAD SPACE rule of a text column; `None` for the binary character set,
/// whose bytes are the order.
fn rule(col: &MvCol) -> Option<(Weights, bool)> {
    if col.charset.as_deref() == Some("binary") {
        return None;
    }
    // No collation probed: the table default's, which is `utf8mb4_0900_ai_ci` on every MySQL ≥ 8.
    let c = col.collation.as_deref().unwrap_or("utf8mb4_0900_ai_ci");
    let has = |names: &[&str]| names.iter().any(|u| c.contains(u));
    let weights = if c.ends_with("_bin") {
        Weights::CodePoint
    } else if has(&["_0900_", "uca1400"]) {
        Weights::Uca(&UCA_ASCII)
    } else if has(&["_unicode_", "_520_"]) {
        Weights::Uca(&UCA_4_ASCII)
    } else if c.contains("_cs") {
        Weights::CodePoint
    } else {
        Weights::Upper
    };
    Some((weights, !c.contains("_0900_") && !c.contains("_nopad_")))
}

/// The ASCII characters in their DUCET order (non-ignorable) since UCA 9.0.0 (`_0900_`,
/// `uca1400`): whitespace, punctuation and symbols, digits, letters. A control character not
/// listed is ignorable.
const UCA_ORDER: &[u8] =
    b"\t\n\x0b\x0c\r _-,;:!?.'\"()[]{}@*/\\&#%`^+<=>|~$0123456789abcdefghijklmnopqrstuvwxyz";

/// [`UCA_ORDER`] in UCA 4.0.0 and 5.2.0 (`_unicode_`, `_520_`): the grave accent and the circumflex
/// weigh as the accents they are, before the other punctuation.
const UCA_4_ORDER: &[u8] =
    b"\t\n\x0b\x0c\r `^_-,;:!?.'\"()[]{}@*/\\&#%+<=>|~$0123456789abcdefghijklmnopqrstuvwxyz";

const UCA_ASCII: [u8; 128] = ascii_weights(UCA_ORDER);
const UCA_4_ASCII: [u8; 128] = ascii_weights(UCA_4_ORDER);

/// `order` as a weight per ASCII code, upper-case letters as their lower case; 0 ignorable.
const fn ascii_weights(order: &[u8]) -> [u8; 128] {
    let mut t = [0u8; 128];
    let mut i = 0;
    while i < order.len() {
        let c = order[i];
        t[c as usize] = i as u8 + 1;
        if c.is_ascii_lowercase() {
            t[c.to_ascii_uppercase() as usize] = i as u8 + 1;
        }
        i += 1;
    }
    t
}

/// A Latin-1 letter with an accent as its base letter (`é` as `e`), as the case- and
/// accent-insensitive collations of the family compare it; `None` for any other character.
fn base(c: char) -> Option<char> {
    // U+00C0..U+00DF; a NUL marks a letter of its own (Æ, Ð, Ø, Þ, ß) or a sign (×).
    const UPPER: &[u8; 32] = b"AAAAAA\0CEEEEIIII\0NOOOOO\0\0UUUUY\0\0";
    let (i, lower) = match c as u32 {
        0xFF => return Some('y'),
        i @ 0xC0..=0xDF => (i - 0xC0, false),
        i @ 0xE0..=0xFE => (i - 0xE0, true),
        _ => return None,
    };
    match UPPER[i as usize] {
        0 => None,
        b if lower => Some(b.to_ascii_lowercase() as char),
        b => Some(b as char),
    }
}

/// The weight of `c`; 0 for an ignorable character (UCA only).
fn weight(c: char, w: Weights) -> u32 {
    if w == Weights::CodePoint {
        return c as u32;
    }
    let c = base(c).unwrap_or(c);
    match w {
        Weights::Uca(t) if c.is_ascii() => u32::from(t[c as usize]),
        // After every ASCII weight.
        Weights::Uca(_) => 0x1_0000 + c.to_lowercase().next().unwrap_or(c) as u32,
        _ if c.is_ascii() => c.to_ascii_uppercase() as u32,
        _ => c.to_uppercase().next().unwrap_or(c) as u32,
    }
}

/// Two text values by `col`'s collation (see [`rule`]); `Equal` for bytes that are no UTF-8 or a
/// binary character set, whose `Datum` order is then the order.
fn text_cmp(col: &MvCol, a: &[u8], b: &[u8]) -> Ordering {
    let Some((w, pad)) = rule(col) else {
        return Ordering::Equal;
    };
    let (Ok(a), Ok(b)) = (std::str::from_utf8(a), std::str::from_utf8(b)) else {
        return Ordering::Equal;
    };
    let space = weight(' ', w);
    let (mut x, mut y) = (weights(a, w), weights(b, w));
    loop {
        match (x.next(), y.next()) {
            (Some(p), Some(q)) if p != q => return p.cmp(&q),
            (Some(_), Some(_)) => {}
            (None, None) => return Ordering::Equal,
            // PAD SPACE: the shorter value goes on as spaces; NO PAD: the shorter first.
            (None, Some(q)) if pad => return padded(space, q, y),
            (Some(p), None) if pad => return padded(space, p, x).reverse(),
            (None, Some(_)) => return Ordering::Less,
            (Some(_), None) => return Ordering::Greater,
        }
    }
}

/// The weights of `s`, ignorable characters left out.
fn weights(s: &str, w: Weights) -> impl Iterator<Item = u32> + '_ {
    s.chars()
        .map(move |c| weight(c, w))
        .filter(move |&x| x != 0 || !matches!(w, Weights::Uca(_)))
}

/// A value padded with spaces against the rest (`first`, then `rest`) of a longer one.
fn padded(space: u32, first: u32, rest: impl Iterator<Item = u32>) -> Ordering {
    std::iter::once(first)
        .chain(rest)
        .map(|q| space.cmp(&q))
        .find(|o| o.is_ne())
        .unwrap_or(Ordering::Equal)
}

/// Two DECIMAL values as the server gives them (`-12.50`), by their value; `None` when one is not
/// such a text.
fn decimal_cmp(a: &[u8], b: &[u8]) -> Option<Ordering> {
    let (na, ia, fa) = decimal(a)?;
    let (nb, ib, fb) = decimal(b)?;
    let magnitude = ia
        .len()
        .cmp(&ib.len())
        .then_with(|| ia.cmp(ib))
        .then_with(|| {
            (0..fa.len().max(fb.len()))
                .map(|i| fa.get(i).unwrap_or(&b'0').cmp(fb.get(i).unwrap_or(&b'0')))
                .find(|o| o.is_ne())
                .unwrap_or(Ordering::Equal)
        });
    Some(match (na, nb) {
        (false, false) => magnitude,
        (true, true) => magnitude.reverse(),
        (true, false) => Ordering::Less,
        (false, true) => Ordering::Greater,
    })
}

/// A DECIMAL text as (negative and not zero, integer digits without leading zeros, fraction
/// digits).
fn decimal(s: &[u8]) -> Option<(bool, &[u8], &[u8])> {
    let (neg, s) = match s.split_first() {
        Some((b'-', r)) => (true, r),
        _ => (false, s),
    };
    let (int, frac) = match s.iter().position(|&c| c == b'.') {
        Some(p) => (&s[..p], &s[p + 1..]),
        None => (s, &s[s.len()..]),
    };
    if (int.is_empty() && frac.is_empty()) || !int.iter().chain(frac).all(u8::is_ascii_digit) {
        return None;
    }
    let int = &int[int.iter().position(|&c| c != b'0').unwrap_or(int.len())..];
    let zero = int.is_empty() && frac.iter().all(|&c| c == b'0');
    Some((neg && !zero, int, frac))
}

/// A TIME value as signed microseconds: a `Datum::Time`, or the text form of
/// [`crate::datum::time_param`] (`[-]H:MM:SS[.ffffff]`).
fn time_us(d: &Datum) -> Option<i64> {
    let (neg, us) = match d {
        Datum::Time(neg, days, h, i, s, us) => {
            let secs =
                (i64::from(*days) * 24 + i64::from(*h)) * 3600 + i64::from(*i) * 60 + i64::from(*s);
            (*neg, secs * 1_000_000 + i64::from(*us))
        }
        Datum::Bytes(b) => {
            let (neg, b) = match b.split_first() {
                Some((b'-', r)) => (true, r),
                _ => (false, &b[..]),
            };
            let mut parts = b.splitn(3, |&c| c == b':');
            let (h, i, rest) = (parts.next()?, parts.next()?, parts.next()?);
            let (s, frac) = match rest.iter().position(|&c| c == b'.') {
                Some(p) => (&rest[..p], &rest[p + 1..]),
                None => (rest, &rest[rest.len()..]),
            };
            if frac.len() > 6 || !frac.iter().all(u8::is_ascii_digit) {
                return None;
            }
            let us = (0..6).fold(0i64, |acc, k| {
                acc * 10 + frac.get(k).map_or(0, |&c| i64::from(c - b'0'))
            });
            let secs = (number(h)? * 60 + number(i)?) * 60 + number(s)?;
            (neg, secs * 1_000_000 + us)
        }
        _ => return None,
    };
    Some(if neg { -us } else { us })
}

/// A run of at most 9 ASCII digits.
fn number(b: &[u8]) -> Option<i64> {
    if b.is_empty() || b.len() > 9 || !b.iter().all(u8::is_ascii_digit) {
        return None;
    }
    Some(
        b.iter()
            .fold(0i64, |acc, &c| acc * 10 + i64::from(c - b'0')),
    )
}

/// The 1-based position of `v` among the labels of `column_type` (`enum('a','b''c')`, or a
/// `set(...)`); 0 for the empty value (an ENUM's error value); `None` when no label is `v`.
fn label(column_type: &str, v: &[u8]) -> Option<u64> {
    if v.is_empty() {
        return Some(0);
    }
    let t = column_type.as_bytes();
    let mut i = t.iter().position(|&c| c == b'(')? + 1;
    let mut n = 0;
    while t.get(i) == Some(&b'\'') {
        n += 1;
        i += 1;
        // The label, unescaped as it is read ('' is a quote, \x is x), against `v`.
        let (mut j, mut same) = (0, true);
        loop {
            let c = match *t.get(i)? {
                b'\'' if t.get(i + 1) == Some(&b'\'') => {
                    i += 1;
                    b'\''
                }
                b'\'' => break,
                b'\\' => {
                    i += 1;
                    *t.get(i)?
                }
                c => c,
            };
            same &= v.get(j) == Some(&c);
            j += 1;
            i += 1;
        }
        if same && j == v.len() {
            return Some(n);
        }
        i += 1;
        if t.get(i) == Some(&b',') {
            i += 1;
        }
    }
    None
}

/// A SET value (`a,c`) as the bit mask the server stores; `None` when a member is not a label.
fn set_mask(column_type: &str, v: &[u8]) -> Option<u64> {
    if v.is_empty() {
        return Some(0);
    }
    v.split(|&c| c == b',').try_fold(0u64, |mask, member| {
        let p = label(column_type, member).filter(|&p| (1..=64).contains(&p))?;
        Some(mask | 1u64 << (p - 1))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn col(data_type: &str, column_type: &str, collation: Option<&str>) -> MvCol {
        MvCol {
            name: "k".into(),
            src_name: "k".into(),
            column_type: column_type.into(),
            data_type: data_type.into(),
            charset: collation.map(|_| "utf8mb4".into()),
            collation: collation.map(Into::into),
            nullable: false,
        }
    }

    fn text(s: &str) -> Datum {
        Datum::Bytes(s.as_bytes().to_vec())
    }

    /// `values` sorted by [`cmp`] under `c`.
    fn sorted(c: &MvCol, values: &[Datum]) -> Vec<Datum> {
        let mut v = values.to_vec();
        v.sort_by(|a, b| cmp(c, a, b));
        v
    }

    /// #661: one accent-insensitive collation, two spellings, the product's rules answer the same.
    ///
    /// MariaDB 10.10/10.11 list a collation under its short name (`uca1400_ai_ci`) in
    /// `information_schema.COLLATIONS` — the table `tests/indexes.rs`'s `ai_collation` probes and the
    /// corpus is built with — but report that same column under the full, charset-prefixed name
    /// (`utf8mb4_uca1400_ai_ci`) in `information_schema.COLUMNS`; 11.4+ and MySQL use the short name in
    /// both. lazyview reads both facts out of the one string it is handed — `is_accent_insensitive` for
    /// the equality a declared UNIQUE makes, [`rule`] for the order of a chunk's sorts — so a column
    /// whose spelling came back prefixed must order and refuse a hand-over EXACTLY as the same collation
    /// spelled short. If this test is red, a `utf8mb4_…` column and a `uca1400…` column of the same
    /// index are ordered by different rules: that is a product bug, not a test one.
    #[test]
    fn accent_insensitive_spellings_answer_the_same() {
        // The `_ci` name and its `_as_cs` sibling, each in the two spellings one MariaDB version uses.
        for (short, full) in [
            ("uca1400_ai_ci", "utf8mb4_uca1400_ai_ci"),
            ("uca1400_ai_as_cs", "utf8mb4_uca1400_ai_as_cs"),
        ] {
            // The equality the plan claims: both spellings say accents do not matter, as the servers
            // answer under them (the leg in `tests/indexes.rs` holds each name to that on the server).
            assert!(crate::mv::is_accent_insensitive(Some(short)), "{short}");
            assert!(crate::mv::is_accent_insensitive(Some(full)), "{full}");
            // The order [`rule`] reads out of the same name: the accented value and its plain letter are
            // ONE entry under both spellings (`Equal`), so a chunk handed `'cafe'` while another row still
            // holds `'café'` is ordered the same whichever spelling COLUMNS gave the column.
            let (c_short, c_full) = (
                col("varchar", "varchar(16)", Some(short)),
                col("varchar", "varchar(16)", Some(full)),
            );
            let (cafe, cafe_accent) = (text("cafe"), text("café"));
            assert_eq!(
                cmp(&c_short, &cafe, &cafe_accent),
                cmp(&c_full, &cafe, &cafe_accent),
                "{short} vs {full}: the accent-equal pair must order the same",
            );
            // And the whole sort — weights and the PAD rule together — is identical for the two spellings.
            let probe = [text("b"), text("A_"), text("cafe"), text("a"), text("café")];
            assert_eq!(
                sorted(&c_short, &probe),
                sorted(&c_full, &probe),
                "{short} vs {full}: a chunk's order must not depend on the spelling",
            );
        }
    }

    /// The four classes `Datum`'s order puts the other way round, each in the index's order.
    #[test]
    fn values_sort_as_the_index_compares_them() {
        let ci = col("varchar", "varchar(10)", Some("utf8mb4_0900_ai_ci"));
        assert_eq!(
            sorted(&ci, &[text("b"), text("B2"), text("a"), text("C")]),
            [text("a"), text("b"), text("B2"), text("C")],
            "case folded"
        );
        let general = col("varchar", "varchar(10)", Some("utf8mb4_general_ci"));
        // `_` weighs after the letters under `general`, before them under the UCA.
        assert_eq!(
            sorted(&general, &[text("a_"), text("aB")]),
            [text("aB"), text("a_")]
        );
        assert_eq!(
            sorted(&ci, &[text("aB"), text("a_")]),
            [text("a_"), text("aB")]
        );
        // The grave accent after `_` since UCA 9.0.0, before it in 4.0.0 and 5.2.0.
        assert_eq!(
            sorted(&ci, &[text("a`"), text("a_")]),
            [text("a_"), text("a`")]
        );
        for older in ["utf8mb4_unicode_ci", "utf8mb4_unicode_520_ci"] {
            let c = col("varchar", "varchar(10)", Some(older));
            assert_eq!(
                sorted(&c, &[text("a_"), text("a^"), text("a`"), text("a-")]),
                [text("a`"), text("a^"), text("a_"), text("a-")],
                "{older}"
            );
        }
        assert_eq!(
            sorted(
                &ci,
                &[
                    text("a.b"),
                    text("a-b"),
                    text("a_b"),
                    text("a1"),
                    text("a~")
                ]
            ),
            [
                text("a_b"),
                text("a-b"),
                text("a.b"),
                text("a~"),
                text("a1")
            ],
            "DUCET punctuation, then digits"
        );
        assert_eq!(
            sorted(&ci, &[text("f"), text("é"), text("Z")]),
            [text("é"), text("f"), text("Z")],
            "an accent on a Latin-1 letter weighs as its base letter"
        );
        let bin = col("varchar", "varchar(10)", Some("utf8mb4_bin"));
        assert_eq!(
            sorted(&bin, &[text("a"), text("B")]),
            [text("B"), text("a")]
        );

        let float = col("double", "double", None);
        let f = |x: f64| Datum::Float(x.to_bits());
        assert_eq!(
            sorted(&float, &[f(2.5), f(-1.5), f(-10.0), f(0.0)]),
            [f(-10.0), f(-1.5), f(0.0), f(2.5)]
        );
        let dec = col("decimal", "decimal(10,2)", None);
        assert_eq!(
            sorted(
                &dec,
                &[
                    text("10.50"),
                    text("9.50"),
                    text("-2.00"),
                    text("-10.00"),
                    text("0.00")
                ]
            ),
            [
                text("-10.00"),
                text("-2.00"),
                text("0.00"),
                text("9.50"),
                text("10.50")
            ]
        );
        let time = col("time", "time", None);
        let t = |neg: bool, h: u8| Datum::Time(neg, 0, h, 0, 0, 0);
        assert_eq!(
            sorted(&time, &[t(false, 2), t(true, 1), t(true, 3), t(false, 0)]),
            [t(true, 3), t(true, 1), t(false, 0), t(false, 2)]
        );
        // The text form of the range's last hour (`time_param`) sorts by its duration too.
        assert_eq!(
            sorted(
                &time,
                &[
                    text("838:00:00.500000"),
                    t(false, 2),
                    text("-838:00:00.500000")
                ]
            ),
            [
                text("-838:00:00.500000"),
                t(false, 2),
                text("838:00:00.500000")
            ]
        );
        let e = col("enum", "enum('small','it''s','large')", None);
        assert_eq!(
            sorted(&e, &[text("large"), text("it's"), text("small"), text("")]),
            [text(""), text("small"), text("it's"), text("large")]
        );
        let s = col("set", "set('b','a','c')", None);
        assert_eq!(
            sorted(
                &s,
                &[text("a,c"), text("a"), text("b,a"), text("b"), text("")]
            ),
            [text(""), text("b"), text("a"), text("b,a"), text("a,c")]
        );
    }

    /// PAD SPACE compares the shorter value as if padded with spaces; NO PAD puts a prefix first.
    /// Equal under the collation, two values still have one order (their bytes).
    #[test]
    fn pad_space_and_collation_equal_values() {
        let pad = col("varchar", "varchar(10)", Some("utf8mb4_general_ci"));
        let nopad = col("varchar", "varchar(10)", Some("utf8mb4_0900_ai_ci"));
        assert_eq!(index_cmp(&pad, &text("a "), &text("a")), Ordering::Equal);
        assert_eq!(index_cmp(&pad, &text("a\t"), &text("a")), Ordering::Less);
        assert_eq!(index_cmp(&nopad, &text("a"), &text("a ")), Ordering::Less);
        assert_eq!(index_cmp(&nopad, &text("a"), &text("A")), Ordering::Equal);
        assert_eq!(
            cmp(&nopad, &text("A"), &text("a")),
            Ordering::Less,
            "then by bytes"
        );
        assert_eq!(cmp(&nopad, &text("a"), &text("a")), Ordering::Equal);
        let f = col("double", "double", None);
        assert_ne!(
            cmp(
                &f,
                &Datum::Float((-0.0f64).to_bits()),
                &Datum::Float(0.0f64.to_bits())
            ),
            Ordering::Equal
        );
    }
}
