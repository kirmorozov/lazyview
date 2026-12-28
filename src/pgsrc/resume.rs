//! The server-identity half of resuming a PostgreSQL stream (issue #57, PR H3).
//!
//! A saved cursor is a promise about a *server*: "this stream had applied everything up to this
//! LSN on the cluster that answered `system_identifier` N". The slot half of the resume question —
//! is the slot still there, still behind or at the saved position, never ahead of it — is
//! [`super::slot`]'s [`super::slot::ResumeVerdict`] (PR #781), and a slot can look perfectly
//! usable and still be the wrong slot: a promoted standby carries the same slot row (that is what
//! the failover flag buys — H2's recipe), the same name, and a `confirmed_flush_lsn` that still
//! matches the saved cursor, while the WAL that made those changes arrived only on the primary it
//! left behind. Only the server itself can answer the identity question, and this module asks it
//! two commands on the replication connection and reads the saved cursor's carried field:
//!
//! * `IDENTIFY_SYSTEM` → `systemid`, `timeline`, `xlogpos` — the server's own words for *who*
//!   answers and *where* its WAL stands; a replication session must answer this before anything
//!   else, so an unauthenticated or half-open session fails the read rather than the verdict.
//! * `TIMELINE_HISTORY <timeline>` → the history file of the current timeline, the server's own
//!   words for *when* it branched off which older timeline: the file `pg_wal/0000000T.history`
//!   that a real promote writes lists exactly timeline T's ancestors, each once, one line per
//!   ancestor `<left> <LSN> <reason...>` — the LSN being the point where T's chain left that
//!   ancestor. Ancestors are numbered in the order PostgreSQL allocated them (the next free id
//!   above every file on disk), so the numbers name the ancestry rather than forming a
//!   contiguous run: a single line `1 <lsn> …` in `00000003.history` is a real, complete file
//!   (the promote that would have made 2 was abandoned, and 3 forked from 1). Timeline 1 has no
//!   history and gets no query.
//!
//! The saved side is the `[g=…]` carried field of the cursor text (PR H1's grammar,
//! [`crate::source::postgres::cursor`]): `system_identifier:database:timeline=<N>`. A stream writes
//! all three: [`crate::pgsrc::stream::PgReader::connect`] reads them once per stream start on the
//! session that will stream ([`facts_of`], so one `IDENTIFY_SYSTEM` round trip and no more), and
//! [`ClusterIdentity::cursor_text`] renders every position that stream confirms into the text the meta
//! store holds (`_lazyview_status.binlog_cursor`, the `TEXT` column
//! [`crate::meta::postgres::save_position_sql`] writes). The first build's cursor is spelled the
//! same way, from the facts of the session that exported its snapshot
//! ([`crate::pgsrc::build::ExportedSnapshot::cursor`]).
//!
//! Carrying the timeline is what makes the branch rule fire at all, and it is safe to carry: the
//! field is never ordered and never hashed (`Cursor`'s `Ord`, `Eq` and `Hash` ignore the carried
//! text, pinned by `identity_survives_a_timeline_change`), and a newer timeline is not a stop by
//! itself — the [verdict] judges it by its branch point, so the promote that inherited the saved
//! position's WAL goes ON. A cursor that carries no identity at all is the other case: nothing can
//! be judged from it, so it stops ([`ServerIdentity::Unproven`]) rather than resuming on the
//! operator's trust.
//!
//! The decision (each line has its own lib test):
//!
//! * another cluster (`system_identifier` differs): **stop** — this server is not the one the
//!   position came from, whatever its slot row looks like;
//! * same cluster, same timeline: **go on** — [super::slot]'s slot check decides the rest;
//! * same cluster, saved timeline below the answer's, saved position at or before the point
//!   where this server's history left that timeline (the file's line naming it): **go on** —
//!   that WAL is shared history, the promote inherited it;
//! * same cluster, saved position *after* that point — or on a timeline the file does not name
//!   as an ancestor at all: **stop** — we applied changes this timeline never had, and they
//!   cannot be replayed from here.
//!
//! A stop is a clean stop, in #781's shape: [ServerIdentity::message] says what happened, names
//! the position and the point that makes it unreplayable, and points at the operator's one way
//! out (`LAZYVIEW_START_MODE=rebuild`, started by hand once). It never says `mark_unusable` and
//! the module has no hand that could: views and the saved cursor stay exactly as they were, and
//! there is no `Metrics` here at all — the counter a rebuild would move
//! ([`crate::metrics::Metrics::full_rebuilds`]) has no caller on this path.
//!
//! The name is deliberately *not* a second `ResumeVerdict`: [`super::slot::ResumeVerdict`]
//! answers "is this slot alive", which is a different question asked of a different row.

use anyhow::{bail, Context, Result};

use crate::pgsrc::{transport, walsender};
use crate::source::Cursor;

/// What the saved cursor promises, read out of a `Cursor` of this flavor: the position, and the
/// cluster identity the carried field held when it was stored. The pieces are `Option`s because
/// the [verdict] must be able to tell "the cursor says it" from "the cursor never said it" —
/// H1's grammar stores what the writer had and refuses to invent the rest
/// ([`crate::source::postgres::cursor::parse`]).
///
/// This is also what [`crate::pgsrc::stream::ResumeFrom::Saved`] carries: a resume asks the guard
/// with the whole claim, not with the LSN alone, so the two checks at
/// [`crate::pgsrc::stream::PgReader::connect`] see the same text the meta store holds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Saved {
    /// The saved LSN — the position the stream had confirmed before it stopped.
    pub at: u64,
    /// The `system_identifier` half of the carried field: digits as the server printed them, or
    /// `None` when the cursor carries no identity (an early cursor, or a hand-edited status row).
    pub system_identifier: Option<String>,
    /// The database half of the carried field. Kept for the operator's line, not compared: the
    /// slot is per-database, so a wrong database shows up as a missing slot — a question of
    /// [`super::slot`], not of this module.
    pub database: Option<String>,
    /// The `timeline=` part of the carried field: the branch this position was written on, as the
    /// streaming session's `IDENTIFY_SYSTEM` answered it. A stream writes it (every persisted
    /// position of a stream comes from [`ClusterIdentity::cursor_text`]); `None` is a cursor written
    /// before the field existed, or one edited by hand — and the branch rule then has no timeline to
    /// judge, which [verdict] answers by going on (the identity has been
    /// compared) rather than by inventing one.
    pub timeline: Option<u32>,
}

/// What the saved cursor says, or `None` when it holds no position at all — a cursor with no
/// position has nothing to resume and nothing to verify (the fresh-build path, not this one).
///
/// The carried field splits at the FIRST colon, the way H1's writer joined it
/// ([`crate::source::postgres::cursor::fmt_text`] through `Cursor`'s `Display`): the
/// `system_identifier` is a run of digits with no colon in it, so the split is unambiguous even
/// for a database name that contains colons. A first part that is not digits is not an identity
/// (it becomes `None`, never a string that could "differ" from the server's and stop a stream on a
/// typo in some other field), and the trailing `timeline=<digits>` part counts as a timeline only
/// spelled exactly that way — a `timeline=three` stays part of the database name, because
/// inventing a timeline is exactly the guessing this module exists to refuse.
pub fn saved(cursor: &Cursor) -> Option<Saved> {
    if !cursor.is_some() {
        return None;
    }
    let carried = cursor.gtid().map(str::trim).filter(|s| !s.is_empty());
    let (system_identifier, database, timeline) = match carried {
        Some(text) => match text.split_once(':') {
            Some((sysid, rest))
                if !sysid.is_empty() && sysid.bytes().all(|b| b.is_ascii_digit()) =>
            {
                let (database, timeline) = split_timeline(rest);
                (Some(sysid.to_string()), Some(database), timeline)
            }
            // Carried text with no usable identity in it: the verdict's `Unproven` arm names the
            // row that must save one. The whole text stays the "database" so the message can
            // print what the cursor actually carried.
            _ => (None, Some(text.to_string()), None),
        },
        None => (None, None, None),
    };
    Some(Saved {
        at: cursor.to_position().pos,
        system_identifier,
        database,
        timeline,
    })
}

/// Peel a trailing `timeline=<digits>` off the database part of the carried field, H1's promoted
/// shape `sysid:db:timeline=3` — H1's own `identity_survives_a_timeline_change` test pins that
/// text survives `Ord`/`Eq`/`Hash` untouched; this is where it is *read*. The suffix is only
/// peeled when the digits parse: a database legitimately named `x:timeline=abc` keeps its name
/// whole.
fn split_timeline(rest: &str) -> (String, Option<u32>) {
    if let Some((db, digits)) = rest.rsplit_once(':') {
        if let Some(tail) = digits.strip_prefix("timeline=") {
            if let Ok(tl) = tail.parse::<u32>() {
                return (db.to_string(), Some(tl));
            }
        }
    }
    (rest.to_string(), None)
}

/// One line of a timeline history file: the `TIMELINE_HISTORY` answer (and the file
/// `pg_wal/0000000T.history` behind it) is exactly these lines, written by a real promote.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HistoryLine {
    /// The timeline that was left at this entry (the file's first field). The file of timeline T
    /// names exactly T's ancestors with this field, each once; a timeline the file does not name
    /// is not an ancestor of T, whatever files elsewhere on the server's disk say.
    pub from: u32,
    /// The LSN where it branched (the file's second field): WAL below this is the same history
    /// on both timelines, WAL at or after it on `from` exists on `from` only.
    pub at: u64,
    /// Why it branched, the server's own words (a promote to an immediate target writes
    /// `reached consistency`) — kept for the operator's line; the verdict does not read it.
    pub reason: String,
}

/// Parse the text a `TIMELINE_HISTORY` answered with, the file's own grammar — recorded
/// byte-for-byte from a promoted pg17.12 (the lib test embeds that file): one line per ancestor,
/// whitespace-separated `<left> <lsn> <reason...>`, empty and blank lines ignored (the file ends
/// with a newline). The lines are the ancestors of the timeline the file belongs to, each once,
/// oldest first, each with the point where that ancestor was left; the numbers name the ancestry
/// without forming a contiguous run, because PostgreSQL allocates the next timeline id from the
/// files on disk and an abandoned promote leaves its number behind. Every line that is not whole
/// is an error rather than a skipped line: a half-parsed history is a guessed branch point, and a
/// guard that guesses is the thing the whole failover plan is written against. The LSN half goes
/// through the crate's one LSN codec ([`super::slot::parse_cursor`]), the same refusal
/// `pg_lsn` itself makes.
pub fn parse_history(text: &str) -> Result<Vec<HistoryLine>> {
    let mut lines = Vec::new();
    for (no, raw) in text.lines().enumerate() {
        let line = raw.trim();
        if line.is_empty() {
            continue;
        }
        let mut fields = line.split_whitespace();
        let missing = |what: &str| {
            anyhow::anyhow!(
                "history line {}: `{line}` has no {what} (the file's lines are \
                 `<left> <lsn> <reason>` — the recorded pg17.12 file says so)",
                no + 1
            )
        };
        let from: u32 = fields
            .next()
            .ok_or_else(|| missing("left timeline"))?
            .parse()
            .with_context(|| {
                format!("history line {}: the left timeline is not a number", no + 1)
            })?;
        let at = super::slot::parse_cursor(fields.next().ok_or_else(|| missing("branch LSN"))?)
            .with_context(|| format!("history line {}", no + 1))?;
        let reason: Vec<&str> = fields.collect();
        if reason.is_empty() {
            // A line without a reason is not a line a promote wrote: every real history line ends
            // with the server's own words for why it branched.
            return Err(missing("reason"));
        }
        lines.push(HistoryLine {
            from,
            at,
            reason: reason.join(" "),
        });
    }
    Ok(lines)
}

/// The facts the identity verdict needs, as the server itself answered them on the replication
/// connection. Built by [`server_facts`] and by [`facts_of`] on a session the caller already holds;
/// an async read of this data is the only way into a verdict, so the pure [`verdict`] can be — and
/// in the lib tests, is — driven from fixtures.
///
/// The same facts are the SAVE side: a stream reads them once at connect ([`facts_of`], called by
/// [`transport::ReplicationStream::open_at`] on the session it will stream on) and renders every
/// position it confirms through [`ClusterIdentity::cursor_text`], so the cursor the meta store
/// holds says which cluster, which database and which timeline wrote it. One read per stream start,
/// never per transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerFacts {
    /// `IDENTIFY_SYSTEM`'s `systemid`: the cluster's own name, the same digits
    /// `pg_catalog.pg_control_system()` prints (the two sessions' readings of it must agree —
    /// the live leg pins that against H2's catalog reading, because a guard cannot work off a
    /// fact no second source confirms).
    pub system_identifier: String,
    /// `IDENTIFY_SYSTEM`'s `database`: the database this replication session reads, which for
    /// `replication=database` is the database the session connected to. Saved beside the id (the
    /// slot is per-database), and read back by the [verdict] only to be printed: a wrong database
    /// shows up as a missing slot, which is [`super::slot`]'s question.
    pub database: String,
    /// `IDENTIFY_SYSTEM`'s `timeline`: which branch of history the server is writing now.
    pub timeline: u32,
    /// `IDENTIFY_SYSTEM`'s `xlogpos`: the server's current WAL end. Not a gate — the slot's own
    /// flush position is the resume boundary (PR #781's question) — but the leg prints it, and a
    /// saved position *ahead* of the live WAL end on the same timeline is the picture an
    /// operator wants to see named before anything else surprises them.
    pub xlogpos: u64,
    /// `TIMELINE_HISTORY <timeline>`'s file parsed: the ancestors of the server's current
    /// timeline, each once with the point where it was left, oldest first. Empty for timeline 1 —
    /// the original timeline has no history, and the server is asked for none (no command is
    /// sent, not a failed one).
    pub history: Vec<HistoryLine>,
}

impl ServerFacts {
    /// The carried half of these facts — the three the `[g=…]` field holds and the stream keeps
    /// for the rest of its life to render its cursors with ([`ClusterIdentity::cursor_text`]).
    /// The WAL end and the history file answer the connect-time question and are not saved: the
    /// guard re-reads them at every start, which is the only way a promote can be noticed.
    pub fn identity(&self) -> ClusterIdentity {
        ClusterIdentity {
            system_identifier: self.system_identifier.clone(),
            database: self.database.clone(),
            timeline: self.timeline,
        }
    }
}

/// The three facts a saved PostgreSQL cursor carries: what [`ServerFacts::identity`] selects out
/// of the server's answer, and the whole of what a stream writes beside each position it confirms.
/// Kept apart from [`ServerFacts`] because that is what the save side needs — a stream holds this
/// from `START_REPLICATION` to its last commit, while the history file and WAL end behind it are
/// read once, to answer the gates, and then belong to no one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClusterIdentity {
    /// `IDENTIFY_SYSTEM`'s `systemid` — the cluster that wrote the position.
    pub system_identifier: String,
    /// `IDENTIFY_SYSTEM`'s `database` — the database the session read (see
    /// [`ServerFacts::database`]: saved, never compared).
    pub database: String,
    /// `IDENTIFY_SYSTEM`'s `timeline` — the branch the position was written on.
    pub timeline: u32,
}

impl ClusterIdentity {
    /// The `[g=…]` text this identity is saved as: the cluster id, the database the session reads,
    /// and the timeline it was read on — exactly the three facts H1's grammar has room for
    /// (`sysid:db:timeline=N`) and the three [`verdict`] judges. Written by the server's own words:
    /// every part of it came from one `IDENTIFY_SYSTEM` answer, and no part is filled in here.
    pub fn carried(&self) -> String {
        format!(
            "{}:{}:timeline={}",
            self.system_identifier, self.database, self.timeline
        )
    }

    /// The cursor text a stream of this cluster saves for the position `at`: [`super::slot::cursor_text`]'s
    /// LSN (the one rendering of a position, shared with the server's own `pg_lsn` output) with the
    /// [`carried`](Self::carried) field in the container the flavor owns. Rendered through
    /// [`Cursor`]'s `Display` rather than formatted here, so the text this returns is by
    /// construction the text [`crate::source::postgres::cursor::parse`] reads back and [`saved`]
    /// reads out — the round trip is a lib test, not a hope.
    pub fn cursor_text(&self, at: u64) -> String {
        crate::source::Cursor::from_position(
            crate::source::Flavor::Postgres,
            &crate::source::Position {
                file: super::slot::cursor_text(at),
                pos: at,
            },
        )
        .with_gtid(Some(self.carried()))
        .to_string()
    }

    /// The claim a stream of this cluster has made about the position `at`: what [`saved`] reads
    /// back out of [`cursor_text`](Self::cursor_text)(at), built directly. The two are pinned equal
    /// by a lib test, because a save the check cannot read back is a resume that stops on its own
    /// cursor.
    pub fn saved_at(&self, at: u64) -> Saved {
        Saved {
            at,
            system_identifier: Some(self.system_identifier.clone()),
            database: Some(self.database.clone()),
            timeline: Some(self.timeline),
        }
    }
}

/// Read the facts on a fresh `replication=database` session: the transport's own DSN reading and
/// walsender client ([`transport::replication_config`], [`walsender::Walsender::connect`], the
/// same code path a stream takes, including the server-floor refusal and TLS), then
/// `IDENTIFY_SYSTEM`, then `TIMELINE_HISTORY <timeline>` when the timeline is above 1. The
/// `slot`/`publication` names ride the session's startup parameters exactly as a stream's do;
/// neither is touched — the session only ever issues reads, and it ends when this call returns
/// ([`walsender::Walsender`]'s `Drop` closes the session it owns).
///
/// A stream that already holds its session does NOT call this: [`transport::ReplicationStream`]
/// read the same facts on the session it opened ([`facts_of`]), and a second session would be a
/// second answer of the same question.
pub async fn server_facts(
    dsn: &str,
    slot: &str,
    publication: &str,
    options: &transport::Options,
) -> Result<ServerFacts> {
    let (cfg, tls) = transport::replication_config(dsn, slot, publication, options)?;
    let mut ws = walsender::Walsender::connect(cfg, tls)
        .await
        .context("opening the walsender session for the identity read")?;
    // The floor, on this session and before any fact is read from it: `TIMELINE_HISTORY`'s answer
    // and the failover slots this plan rides are 17+ facts, so a server below the floor is refused
    // rather than answered with a verdict built from what it cannot say. The same two calls a
    // stream's own connect makes (`transport::ReplicationStream::open_at`), so the leg that checks
    // these facts against the catalog checks a server the stream would have accepted.
    let version = transport::read_server_version(&mut ws).await?;
    transport::check_server_version(version)?;
    facts_of(&mut ws).await
}

/// [`server_facts`] on a session the caller already holds, so the resume path can ask the
/// identity question on the very connection it will stream on.
///
/// The source floor is NOT asked here: it is the connect proof of whoever opens the session
/// ([`transport::ReplicationStream::open_at`] asks it on the session before calling this, and so
/// does [`server_facts`] after dialing), because `TIMELINE_HISTORY`'s answer and the failover slots
/// this whole plan rides are 17+ facts and a server below the floor must be refused before any
/// verdict is read from it.
///
/// This is the ONE identity read of a stream start: [`transport::ReplicationStream::open_at`] calls
/// it on the session it opens, the caller takes the answer with
/// [`transport::ReplicationStream::take_facts`], asks both resume gates with it
/// ([`crate::pgsrc::stream::PgReader::connect`]), and keeps its
/// [`ClusterIdentity`] for the rest of the stream's life to render its cursors with
/// ([`ClusterIdentity::cursor_text`]) — so the guard and the saved text can never disagree about
/// which server they came from, and the cost is one round trip per stream start, never per
/// transaction.
pub(crate) async fn facts_of(ws: &mut walsender::Walsender) -> Result<ServerFacts> {
    let identify = ws
        .simple_query("IDENTIFY_SYSTEM")
        .await
        .context("IDENTIFY_SYSTEM on the identity session")?;
    let (identity, xlogpos) = identify_system(&identify)?;
    let timeline = identity.timeline;
    // Timeline 1 has no history file; asking for it would be a command the server answers with
    // nothing, and "nothing" belongs written here, not read off a round trip.
    let history = if timeline == 1 {
        Vec::new()
    } else {
        let rows = ws
            .simple_query(&format!("TIMELINE_HISTORY {timeline}"))
            .await
            .with_context(|| format!("TIMELINE_HISTORY {timeline} on the identity session"))?;
        parse_history(&history_text(&rows)?)?
    };
    Ok(ServerFacts {
        system_identifier: identity.system_identifier,
        database: identity.database,
        timeline,
        xlogpos,
        history,
    })
}

/// `IDENTIFY_SYSTEM`'s one row — `systemid`, `timeline`, `xlogpos`, `database` — read as the
/// text it is (simple-query answers arrive as bytes of the text format, the same reading
/// [`transport`]'s version check does): each cell present, UTF-8, and the two that must be
/// numbers actually are. A row that answers less than that is an error naming the command, never
/// a fact filled in by hand.
///
/// The three carried facts come back as a [`ClusterIdentity`] — the same type a stream saves with —
/// because the read that answers the guard is the read the save side is built from.
fn identify_system(rows: &[pgwire_replication::QueryRow]) -> Result<(ClusterIdentity, u64)> {
    // `QueryRow` is pgwire-replication's alias for `Vec<Option<Bytes>>`, so the reads below are
    // `Vec::get` — an `Option` for a column out of range, and an inner `None` for a NULL cell. That
    // is why they are written on `cells`: the same expression on a `tokio_postgres::Row` would be the
    // panicking `Row::get` guard PGR exists to stop (#667's two reads), and here neither a missing
    // column nor a NULL can panic — both are named as the error the reader makes.
    let cells = rows.first();
    let cell = |col: usize, what: &str| -> Result<String> {
        let raw = cells
            .and_then(|cells| cells.get(col))
            .and_then(|c| c.as_ref())
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "IDENTIFY_SYSTEM: the server answered with {} row(s) and no {what} in \
                     column {}",
                    rows.len(),
                    col + 1
                )
            })?;
        let text = std::str::from_utf8(raw)
            .with_context(|| format!("IDENTIFY_SYSTEM's {what} is not UTF-8"))?
            .trim();
        if text.is_empty() {
            bail!("IDENTIFY_SYSTEM's {what} came back empty");
        }
        Ok(text.to_string())
    };
    let system_identifier = cell(0, "systemid")?;
    let timeline: u32 = cell(1, "timeline")?
        .parse()
        .context("IDENTIFY_SYSTEM's timeline is not a number")?;
    let xlogpos = super::slot::parse_cursor(&cell(2, "xlogpos")?)
        .context("IDENTIFY_SYSTEM's xlogpos is not an LSN")?;
    // The fourth column is the database this replication session reads. It answers NULL on a
    // `replication=true` (physical) session, which this crate never opens: on the
    // `replication=database` session the transport dials (`transport::replication_config` sends that
    // parameter) it is the session's own database, and the cursor the stream saves carries it whole
    // — a NULL here is a session that is not the one the guard speaks to, so it is the error the
    // `cell` helper makes, never an empty name written into a saved cursor.
    let database = cell(3, "database")?;
    Ok((
        ClusterIdentity {
            system_identifier,
            database,
            timeline,
        },
        xlogpos,
    ))
}

/// The one row `TIMELINE_HISTORY <t>` answers with: `<filename> <content>` — the file's text as
/// the server's own bytes, second column. No row is an error: a timeline above 1 has a history
/// file (the promote that created the timeline wrote it), and an answer without one is a server
/// that lost a file, which is the last thing to resume a stream past.
fn history_text(rows: &[pgwire_replication::QueryRow]) -> Result<String> {
    // The same `Vec::get` as [`identify_system`]'s reads, for the same reason: no panic path, and a
    // missing or NULL cell becomes the error below rather than a fact filled in by hand.
    let raw = rows
        .first()
        .and_then(|cells| cells.get(1))
        .and_then(|c| c.as_ref())
        .ok_or_else(|| {
            anyhow::anyhow!(
                "TIMELINE_HISTORY answered with {} row(s) and no file content — a timeline above \
                 1 has a history file, and a server missing it is not a server to resume onto",
                rows.len()
            )
        })?;
    std::str::from_utf8(raw)
        .context("TIMELINE_HISTORY's file content is not UTF-8")
        .map(str::to_string)
}

/// The verdict of the identity half — the four answers of the module doc, and nothing else.
/// This type never says what happens to the slot or the views; it says whether the server that
/// answered is allowed to have the WAL the saved position names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ServerIdentity {
    /// The identity half raises no objection: the cluster matches and (where the cursor carried
    /// one) the saved position lies on history this server's timeline inherited. The slot check
    /// ([`super::slot`]'s [`super::slot::ResumeVerdict`]) decides the rest, as it does whenever
    /// this module is quiet.
    GoOn,
    /// The `system_identifier` we saved is not the one that answered: a different cluster. The
    /// id survives every copy of the same cluster — a physical standby, a base backup and a
    /// point-in-time restore all KEEP it — so it differs after a fresh `initdb`, a dump restored
    /// into a new cluster, a `pg_upgrade` (which starts the new cluster on its own WAL history,
    /// so a saved position does not carry over), or a connection string that reaches another
    /// server. Whatever the slot row looks like, the WAL after the saved position was written on
    /// the other cluster and never arrived here.
    AnotherCluster {
        /// The digits the saved cursor carried.
        saved: String,
        /// The digits the server answered with (`IDENTIFY_SYSTEM`'s `systemid`).
        answered: String,
        /// The saved position — the one whose WAL is not here.
        at: u64,
    },
    /// Same cluster, but the saved position lies on a branch this server's timeline never carried:
    /// we applied changes this timeline does not contain, and no slot state makes them exist.
    BranchBeyond {
        /// The timeline the position was saved on, from the carried field.
        saved_timeline: u32,
        /// The timeline the server is on now.
        answered_timeline: u32,
        /// The saved LSN — the position that is beyond the branch.
        at: u64,
        /// Where this server's history left the saved timeline — the `at` of the history line
        /// whose `from` is the saved timeline — when the file has such a line: the position being
        /// *at or before* this point is what turns the same question into a `GoOn`. `None` when
        /// the file never names the saved timeline as an ancestor (a sibling branch, a timeline
        /// above the server's) — then there is no shared point to name, only the absence.
        branch_point: Option<u64>,
    },
    /// The saved cursor carries no cluster identity, so there is nothing to compare: this is
    /// *not* an "another cluster" stop (the server said nothing about that, we did), and it is
    /// not a go-on either — the guard cannot let a position whose cluster was never recorded
    /// resume as if it had been. The message names the row that has to save it.
    Unproven {
        /// What the carried field lacked, in the words the message prints.
        why: String,
    },
}

impl ServerIdentity {
    /// The one question the wiring asks: may the stream go on to the slot check. Anything else
    /// is a clean stop, and every stop's whole recovery path is in [`Self::message`].
    pub fn is_go_on(&self) -> bool {
        matches!(self, ServerIdentity::GoOn)
    }

    /// The operator's whole line, in #781's shape (`super::slot::ResumeVerdict::message`): what
    /// happened, what cannot be replayed and why, and the one way out — start ONCE by hand with
    /// `LAZYVIEW_START_MODE=rebuild`. Each of the three once, so the line stays readable in a
    /// log. Nothing in these lines touches the views or the saved cursor, and nothing here can:
    /// this module's only statements are `IDENTIFY_SYSTEM` and `TIMELINE_HISTORY`.
    pub fn message(&self) -> String {
        match self {
            ServerIdentity::GoOn => "the server is the one the saved position names".to_string(),
            ServerIdentity::AnotherCluster {
                saved,
                answered,
                at,
            } => format!(
                "the source answered as cluster {answered}, but the saved cursor was written on \
                 cluster {saved}: a different cluster — a fresh initdb, a dump restored into a \
                 new cluster, a pg_upgrade, or a connection string that reaches another server \
                 (a physical standby, a base backup and a point-in-time restore of the same \
                 cluster all keep this id, so they are not it). The WAL holding the changes \
                 after {} was written on the other cluster, so those changes cannot be replayed \
                 from here — a slot row that still looks usable does not change that, and a \
                 pg_upgrade starts its new cluster on a new WAL history, so the saved position \
                 does not carry over there either. lazyview stops here; it does not rebuild the \
                 views or move the saved cursor. The operator's play: confirm which cluster this \
                 stream belongs on, and if this one is right (the old one is gone), start ONCE \
                 with LAZYVIEW_START_MODE=rebuild; lazyview never does that by itself",
                super::slot::cursor_text(*at)
            ),
            ServerIdentity::BranchBeyond {
                saved_timeline,
                answered_timeline,
                at,
                branch_point,
            } => {
                let where_it_split = match branch_point {
                    Some(point) => format!(
                        "the chain behind timeline {answered_timeline} left timeline \
                         {saved_timeline} at {} — the WAL from that point up to {} was written \
                         on timeline {saved_timeline} only",
                        super::slot::cursor_text(*point),
                        super::slot::cursor_text(*at)
                    ),
                    None => format!(
                        "timeline {answered_timeline}'s history never forked from timeline \
                         {saved_timeline}, so nothing at or after the saved position exists on \
                         this timeline"
                    ),
                };
                format!(
                    "the saved position {} was applied on timeline {saved_timeline} of this \
                     cluster, but the server answers as timeline {answered_timeline}: \
                     {where_it_split}. Those changes were consumed here and the new primary \
                     never had them, so they cannot be replayed — recreating the slot does not \
                     bring them back. lazyview stops here and touches nothing. The operator's \
                     play: confirm the topology (the timeline history file is the evidence), and \
                     if this timeline is the one to keep, start ONCE with \
                     LAZYVIEW_START_MODE=rebuild; lazyview never does that by itself",
                    super::slot::cursor_text(*at),
                )
            }
            ServerIdentity::Unproven { why } => format!(
                "the saved cursor carries no {why}, so the guard cannot prove the position's \
                 cluster matches the server that answered, and guessing would be resuming from \
                 an unverifiable position. The row that saves it is \
                 _lazyview_status.binlog_cursor, the cursor text \
                 crate::meta::postgres::save_position_sql writes (its [g=…] carried field is \
                 where the identity lives; the timeline rides beside it as :timeline=N), so what \
                 reaches this arm is a cursor written before a stream ever wrote that field, or \
                 one edited by hand. lazyview stops here and touches nothing. The operator's \
                 play: if the source is known-good (a fresh cluster this instance built once \
                 upon), start ONCE with LAZYVIEW_START_MODE=rebuild; lazyview never does that by \
                 itself"
            ),
        }
    }
}

/// The decision table, pure. `GoOn` means only what the module doc says it means — the identity
/// half raised no objection — and the slot check beside it still has to answer for the position.
///
/// * a saved identity that differs from the answer is [`ServerIdentity::AnotherCluster`], on any
///   timeline;
/// * a saved identity equal to the answer, and no saved timeline, is [`ServerIdentity::GoOn`]:
///   the identity has been compared and the branch rule has no timeline to judge, and inventing
///   one would fail every promoted server on a same-server restart (a stream always writes the
///   timeline, so this arm is the pre-field cursor or the hand-edited row);
/// * same cluster, saved timeline equal to the answer's: [`ServerIdentity::GoOn`];
/// * different timeline: the file of the answer's timeline T names exactly T's ancestors, each
///   once, so the branch point of the saved timeline S is **the line whose `from` is S** — the
///   point where T's chain left S. The saved position at or before it `GoOn`s (shared history),
///   after it [`ServerIdentity::BranchBeyond`];
/// * a saved timeline the file never names (a sibling branch, one abandoned before its WAL
///   mattered, or one *ahead* of the server's own timeline): no line, no ancestor, no branch
///   point to name — [`ServerIdentity::BranchBeyond`]; the WAL is not here, and the history file
///   is the server's proof of that.
///
/// Its one call site is [`crate::pgsrc::stream::gate`] (which
/// [`crate::pgsrc::stream::PgReader::connect`] asks), IN FRONT of [`super::slot::admission`], and it
/// is asked only of
/// [`crate::pgsrc::stream::ResumeFrom::Saved`]: a first stream claims no position, so there is
/// nothing to attribute to a cluster.
pub fn verdict(saved: &Saved, facts: &ServerFacts) -> ServerIdentity {
    let Some(saved_id) = saved.system_identifier.as_deref() else {
        return ServerIdentity::Unproven {
            why: match saved.database.as_deref() {
                Some(db) => format!("cluster identity (it carries database `{db}` only)"),
                None => "cluster identity or database at all".to_string(),
            },
        };
    };
    if saved_id != facts.system_identifier {
        return ServerIdentity::AnotherCluster {
            saved: saved_id.to_string(),
            answered: facts.system_identifier.clone(),
            at: saved.at,
        };
    }
    let Some(saved_timeline) = saved.timeline else {
        // No saved timeline to compare against: nothing saved today says where the position
        // was written, and the only fact that could still stop this (another cluster) has just
        // been checked against the server's own word. The slot check answers the position.
        return ServerIdentity::GoOn;
    };
    if saved_timeline == facts.timeline {
        return ServerIdentity::GoOn;
    }
    if saved_timeline > facts.timeline {
        // A timeline above the answer's cannot be among the ancestors the answer's file lists
        // (every ancestor was allocated before T was): its WAL is by construction not here, and
        // a file that named such a line would be no proof to read a GoOn from.
        return ServerIdentity::BranchBeyond {
            saved_timeline,
            answered_timeline: facts.timeline,
            at: saved.at,
            branch_point: None,
        };
    }
    // The answer's file is the server's own list of its ancestors. The line whose `from` is the
    // saved timeline names exactly where this server's history left it — the one point that turns
    // "the WAL after the saved position" into shared history or into a claim about a branch the
    // server never carried. No such line is not a gap to walk around: the file lists ALL of T's
    // ancestors, so an unlisted timeline is simply not one of them (timeline numbers may skip —
    // PostgreSQL allocates the next free id and an abandoned promote leaves its number behind —
    // and that must never read as a hole in the file).
    match facts
        .history
        .iter()
        .find(|line| line.from == saved_timeline)
    {
        Some(line) if saved.at <= line.at => ServerIdentity::GoOn,
        Some(line) => ServerIdentity::BranchBeyond {
            saved_timeline,
            answered_timeline: facts.timeline,
            at: saved.at,
            branch_point: Some(line.at),
        },
        None => ServerIdentity::BranchBeyond {
            saved_timeline,
            answered_timeline: facts.timeline,
            at: saved.at,
            branch_point: None,
        },
    }
}

/// What this instance's own meta store says before a PostgreSQL stream is admitted (#57, E3c): the
/// facts [`start_admission`] decides on, all read from the meta store and none from the source — the
/// source's half of the question is [`crate::pgsrc::stream::gate`]'s.
#[derive(Debug, Clone, Copy)]
pub struct Prior<'a> {
    /// The saved cursor (`_lazyview_status.binlog_cursor` of this instance), `None` when the row
    /// holds none.
    pub cursor: Option<&'a Cursor>,
    /// `_lazyview` holds at least one definition.
    pub defined: bool,
    /// At least one view's `_lazyview_state` row reads `ready`: that view applied changes up to the
    /// saved cursor and resumes from it, so the cursor is the only record of where it stands.
    pub applied: bool,
}

/// How a PostgreSQL run starts (#57, E3c): the instance's first start, a resume, the operator's
/// rebuild, or a start that must not happen. The point of the type is the line between the first two
/// and the last: "no saved cursor" means a first start only for an instance that never applied
/// anything, and for one that did it means the record of where its views stand is missing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StartAdmission {
    /// Nothing defined, nothing applied, no saved cursor: the first start of an instance with no
    /// view — E2's zero-view stream, [`crate::pgsrc::stream::ResumeFrom::FirstStream`], whose slot is
    /// made at the server's point (or taken when it is there).
    FirstStream,
    /// Definitions wait, nothing was ever applied, no saved cursor: the first build, from ONE exported
    /// snapshot whose consistent point the stream then starts at (`crate::pgsrc::build`). Never
    /// [`Self::FirstStream`]: a slot made without a snapshot has no point a build could start from.
    FirstBuild,
    /// A saved position: [`crate::pgsrc::stream::ResumeFrom::Saved`], which the two gates of
    /// [`crate::pgsrc::stream::gate`] judge. A saved `0/0` is a claim too, and the slot gate stops it.
    Resume(Saved),
    /// The operator asked for every view to be built (`LAZYVIEW_START_MODE=rebuild`, or `once`, which
    /// builds every view and exits): a new exported snapshot. Never a resume from the saved cursor,
    /// and never [`Self::FirstStream`]'s reuse of whatever slot is there, which nobody examined.
    Rebuild,
    /// Views applied changes, but no saved cursor names where they stand: a clean stop that touches
    /// nothing ([`Self::stop_line`]). Not [`Self::FirstStream`] (a slot made now starts at the server's
    /// current point and skips everything in between) and not [`Self::FirstBuild`] (that is a rebuild
    /// of views that hold rows, which only the operator starts).
    MissingCursor,
}

impl StartAdmission {
    /// The operator's line when the start must not happen ([`Self::MissingCursor`]), in #781's shape:
    /// what happened, why no start can be proven safe, that lazyview touched nothing, and the one way
    /// out — start ONCE by hand with `LAZYVIEW_START_MODE=rebuild`. `None` for every start that may go
    /// on. `slot` is this instance's slot name ([`super::slot::slot_name`]).
    pub fn stop_line(&self, slot: &str) -> Option<String> {
        match self {
            StartAdmission::MissingCursor => Some(format!(
                "views of this instance applied changes (their _lazyview_state rows read ready), but \
                 _lazyview_status holds no saved cursor for it: the position those changes were \
                 applied up to is unknown, so no start can be proven to continue where the views \
                 are — the slot {slot}, if it is still there, cannot be compared with a position \
                 nobody saved (a slot recreated or advanced since would skip changes the views never \
                 applied), and a new slot would start at the server's current point and skip every \
                 change in between. lazyview stops here and touches nothing: no slot is created, \
                 advanced or dropped, no view is rebuilt or marked, and no position is written. The \
                 operator's play: find out what removed the saved cursor (a hand-edited status row, \
                 a meta store restored without it), then start ONCE with \
                 LAZYVIEW_START_MODE=rebuild, which rebuilds the views from a new snapshot; lazyview \
                 never does that by itself"
            )),
            _ => None,
        }
    }
}

/// The restart admission of a PostgreSQL run, pure (#57, E3c):
///
/// * `LAZYVIEW_START_MODE=rebuild` or `once`: [`StartAdmission::Rebuild`], whatever is saved;
/// * a saved cursor with a position: [`StartAdmission::Resume`] with what it claims, whether or not
///   views are defined — the gates judge the claim, not this function;
/// * no position saved, and a view applied changes: [`StartAdmission::MissingCursor`], the stop;
/// * no position saved, nothing applied, definitions waiting: [`StartAdmission::FirstBuild`];
/// * no position saved, nothing applied, nothing defined: [`StartAdmission::FirstStream`].
///
/// A cursor that holds no position ([`saved`] answers `None`) is no saved cursor. On main before this
/// function, every start without a saved position (and every rebuild) took the first-stream arm,
/// which is how a run whose saved cursor was deleted would have streamed on from wherever the slot
/// happened to stand.
///
/// Once per start, never per event; no allocation but the claim it returns.
pub fn start_admission(mode: crate::config::StartMode, prior: &Prior<'_>) -> StartAdmission {
    if mode != crate::config::StartMode::Resume {
        return StartAdmission::Rebuild;
    }
    if let Some(claim) = prior.cursor.and_then(saved) {
        return StartAdmission::Resume(claim);
    }
    match (prior.applied, prior.defined) {
        (true, _) => StartAdmission::MissingCursor,
        (false, true) => StartAdmission::FirstBuild,
        (false, false) => StartAdmission::FirstStream,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pgsrc::slot;
    use crate::source::Flavor;

    /// The bytes of `00000003.history` recorded from a real promoted server — a `postgres:17.12`
    /// container of the very image `docker-compose.test.yml` pins for pg17 (digest
    /// `sha256:97fb53376be3e4fb1a8a61421daa69dcc3bf2fa39bda3259f5245f9a455af1a9`), made once
    /// outside the repo: initdb, write, `pg_basebackup`, restore with
    /// `recovery_target=immediate, recovery_target_action=promote`, twice over — two REAL
    /// promotes. sha256 of the file
    /// `25de7cadbe021f3259ca918e930f82350b6b5bf1b3f5403fc2d86d6890231b57`; the cluster that wrote
    /// it reported `system_identifier` 7719574348750512156. Embedded rather than loaded because
    /// the fixture is the point: a promote has to be done once somewhere, and no flavor of
    /// `docker-compose.test.yml` can promote a server, so the parser is pinned on bytes a real
    /// promote wrote instead of on what the author believed the format to be. Note the real
    /// file's quirks this parser must survive: tab separators and a BLANK LINE between the two
    /// entries.
    const RECORDED_HISTORY: &str =
        "1\t0/2000190\treached consistency\n\n2\t0/3000120\treached consistency\n";

    /// The recorded cluster's facts as `IDENTIFY_SYSTEM`/`TIMELINE_HISTORY` answered them after
    /// the second promote: timeline 3, WAL past both branch points.
    fn recorded_facts() -> ServerFacts {
        ServerFacts {
            system_identifier: "7719574348750512156".to_string(),
            // The database of the cluster that wrote RECORDED_HISTORY: the same name `saved_on`
            // puts in the carried field, so a fixture saved by one stream passes the check of the
            // next one — and it is a name the verdict never compares.
            database: "lvsrc".to_string(),
            timeline: 3,
            xlogpos: 0x0300_0500,
            history: parse_history(RECORDED_HISTORY).expect("the recorded file parses"),
        }
    }

    /// A saved cursor of this flavor with the given LSN and carried field.
    fn saved_cursor(at: &str, carried: Option<&str>) -> Cursor {
        let text = match carried {
            Some(g) => format!("{at}[g={g}]"),
            None => at.to_string(),
        };
        Flavor::Postgres
            .parse_cursor(&text)
            .unwrap_or_else(|| panic!("`{text}` is this flavor's cursor text"))
    }

    /// A saved position on the recorded cluster with the given LSN and timeline.
    fn saved_on(at: u64, timeline: Option<u32>) -> Saved {
        let carried = format!(
            "7719574348750512156:lvsrc{}",
            timeline
                .map(|t| format!(":timeline={t}"))
                .unwrap_or_default()
        );
        let cursor = saved_cursor(&slot::cursor_text(at), Some(&carried));
        saved(&cursor).expect("this cursor carries a position")
    }

    // ---- the decision table, each line its own test ("lib truth table … each line, and the
    // ---- exact branch point"), driven on the RECORDED history.

    /// Table line 1: another cluster (`system_identifier` differs) stops — on any timeline, and
    /// the message is #781's shape: what happened, what cannot be replayed, the rebuild-once way
    /// out. And nothing in it can be read as a `mark_unusable` instruction: a stop leaves views
    /// and the saved cursor as they were.
    #[test]
    fn another_cluster_stops_and_names_both_sides() {
        let s = saved_on(0x0100_0000, None);
        let facts = ServerFacts {
            system_identifier: "9999999999999999999".to_string(),
            ..recorded_facts()
        };
        assert_eq!(
            verdict(&s, &facts),
            ServerIdentity::AnotherCluster {
                saved: "7719574348750512156".to_string(),
                answered: "9999999999999999999".to_string(),
                at: 0x0100_0000,
            }
        );
        assert!(!verdict(&s, &facts).is_go_on());
        let msg = verdict(&s, &facts).message();
        for want in [
            "7719574348750512156",         // the cluster the cursor names
            "9999999999999999999",         // the cluster that answered
            "0/1000000",                   // the position whose WAL is not here
            "cannot be replayed",          // #781's honest words
            "LAZYVIEW_START_MODE=rebuild", // the operator's one way out
            "does not rebuild the views",  // the clean stop, not a rebuild
        ] {
            assert!(msg.contains(want), "the line must contain `{want}`: {msg}");
        }
        assert!(
            !msg.contains("mark_unusable"),
            "a stop never unusables: {msg}"
        );
    }

    /// Table line 2: same cluster, same timeline — go on (the slot check decides the rest).
    #[test]
    fn same_cluster_same_timeline_goes_on() {
        let s = saved_on(0x0300_0400, Some(3));
        assert_eq!(verdict(&s, &recorded_facts()), ServerIdentity::GoOn);
        assert!(verdict(&s, &recorded_facts()).is_go_on());
    }

    /// Table line 3, the boundary itself: the saved position AT the point where the server's
    /// chain left the saved timeline is still shared WAL — at goes on, and so does one byte
    /// before it. (The recorded file's line for timeline 2 puts that point at `0/3000120`.)
    #[test]
    fn at_or_before_the_branch_point_goes_on() {
        let at = saved_on(0x0300_0120, Some(2));
        assert_eq!(verdict(&at, &recorded_facts()), ServerIdentity::GoOn);
        let before = saved_on(0x0300_011F, Some(2));
        assert_eq!(verdict(&before, &recorded_facts()), ServerIdentity::GoOn);
    }

    /// Table line 4, the other side of the same line: one byte past the branch point is WAL the
    /// new primary never had — stop, and name both the branch point and the gone position.
    #[test]
    fn one_byte_past_the_branch_point_stops() {
        let past = saved_on(0x0300_0121, Some(2));
        assert_eq!(
            verdict(&past, &recorded_facts()),
            ServerIdentity::BranchBeyond {
                saved_timeline: 2,
                answered_timeline: 3,
                at: 0x0300_0121,
                branch_point: Some(0x0300_0120),
            }
        );
        assert!(!verdict(&past, &recorded_facts()).is_go_on());
        let msg = verdict(&past, &recorded_facts()).message();
        for want in [
            "0/3000121", // the gone position
            "0/3000120", // the branch the new timeline took
            "cannot be replayed",
            "LAZYVIEW_START_MODE=rebuild",
        ] {
            assert!(msg.contains(want), "the line must contain `{want}`: {msg}");
        }
        assert!(
            !msg.contains("mark_unusable"),
            "a stop never unusables: {msg}"
        );
    }

    /// The exact branch point per entry: the recorded history names two ancestors (1 and 2), so
    /// a position saved on timeline 1 is judged against WHERE TIMELINE 1 WAS LEFT (`0/2000190`),
    /// not at the later fork into 3 — past the earlier point stops, at it goes on, and the
    /// message names the earlier point.
    #[test]
    fn the_branch_point_is_the_saved_timelines_own_fork() {
        let facts = recorded_facts();
        let past = saved_on(0x0200_0191, Some(1));
        assert_eq!(
            verdict(&past, &facts),
            ServerIdentity::BranchBeyond {
                saved_timeline: 1,
                answered_timeline: 3,
                at: 0x0200_0191,
                branch_point: Some(0x0200_0190),
            }
        );
        let at = saved_on(0x0200_0190, Some(1));
        assert_eq!(verdict(&at, &facts), ServerIdentity::GoOn);
        let msg = verdict(&past, &facts).message();
        assert!(
            msg.contains("0/2000190"),
            "the named branch is tl1's own fork: {msg}"
        );
    }

    /// A saved timeline *ahead* of the server's (we streamed a timeline this server predates):
    /// its WAL cannot be here, and there is no branch point in the file to name — stop, and say
    /// the absence.
    #[test]
    fn a_saved_timeline_ahead_of_the_server_stops_without_a_point() {
        let s = saved_on(0x0100_0000, Some(5));
        assert_eq!(
            verdict(&s, &recorded_facts()),
            ServerIdentity::BranchBeyond {
                saved_timeline: 5,
                answered_timeline: 3,
                at: 0x0100_0000,
                branch_point: None,
            }
        );
        let msg = verdict(&s, &recorded_facts()).message();
        assert!(msg.contains("never forked from"), "{msg}");
        assert!(msg.contains("LAZYVIEW_START_MODE=rebuild"), "{msg}");
    }

    /// Timeline numbers are allocated by `findNewestTimeLine` — the next free number above every
    /// `*.history` file on disk — WITHOUT a history file of their own, so an abandoned promote
    /// leaves its number behind: after a promote to 2 was abandoned, the next promote from
    /// timeline 1 is timeline 3, and `00000003.history` is the SINGLE line `1 <lsn> <reason>`.
    /// The file of timeline T lists exactly T's ancestors, each once, so this file must read as
    /// the branch of 3 being where timeline 1 was left — at goes on, one byte past stops naming
    /// `0/2000190` — and NOT as a hole in a `1 → 2 → 3` chain. A reader that assumes a promote
    /// always steps up by one stops here and asks the operator for a full rebuild on a healthy
    /// failover: this is the test that pins it not to.
    #[test]
    fn a_skipped_timeline_number_is_not_a_gap_in_the_history() {
        let facts = ServerFacts {
            history: parse_history("1\t0/2000190\treached consistency\n").expect("one whole line"),
            ..recorded_facts() // timeline 3: its chain left timeline 1 directly at 0/2000190
        };
        let at = saved_on(0x0200_0190, Some(1));
        assert_eq!(
            verdict(&at, &facts),
            ServerIdentity::GoOn,
            "at the fork is shared WAL"
        );
        let past = saved_on(0x0200_0191, Some(1));
        assert_eq!(
            verdict(&past, &facts),
            ServerIdentity::BranchBeyond {
                saved_timeline: 1,
                answered_timeline: 3,
                at: 0x0200_0191,
                branch_point: Some(0x0200_0190),
            },
            "one byte past where timeline 1 was left is tl1-only WAL, whatever the number is",
        );
    }

    /// The same single-line file, and a saved timeline it does not name: timeline 2 exists on
    /// this server's disk (the abandoned promote wrote `00000002.history`), but `00000003.history`
    /// lists only 1 — 3 branched from 1, not from 2 — so a position saved on 2 past the point
    /// where 1 was left lies on WAL this timeline never had, and there is no branch point of 2 in
    /// the file to name. Not listed as an ancestor = stop, never a guessed shared point.
    #[test]
    fn a_saved_timeline_the_history_does_not_name_stops() {
        let facts = ServerFacts {
            history: parse_history("1\t0/2000190\treached consistency\n").expect("one whole line"),
            ..recorded_facts()
        };
        let s = saved_on(0x0300_0121, Some(2));
        assert_eq!(
            verdict(&s, &facts),
            ServerIdentity::BranchBeyond {
                saved_timeline: 2,
                answered_timeline: 3,
                at: 0x0300_0121,
                branch_point: None,
            },
            "the file names 1 as the only ancestor of 3: 2 is not in this timeline's history",
        );
    }

    // ---- what the saved side holds today, and the honest verdicts when it holds less than the
    // ---- branch rule would need.

    /// A cursor with no `[g=…]` at all: no identity was ever recorded, so the module cannot say
    /// "another cluster" (the server said nothing about that — we did) and must not let the
    /// position resume as if it had been checked. The line names the row that has to save the
    /// identity — `_lazyview_status.binlog_cursor`, the column
    /// `crate::meta::postgres::save_position_sql` writes — and the rebuild-once way out.
    #[test]
    fn no_saved_identity_is_unproven_and_names_the_row_that_saves_it() {
        let cursor = saved_cursor("0/9", None);
        let s = saved(&cursor).expect("a position, an empty identity");
        assert_eq!(s.system_identifier, None);
        let v = verdict(&s, &recorded_facts());
        assert_eq!(
            v,
            ServerIdentity::Unproven {
                why: "cluster identity or database at all".to_string()
            }
        );
        assert!(
            !v.is_go_on(),
            "an unverifiable position never passes the guard"
        );
        let msg = v.message();
        for want in [
            "_lazyview_status.binlog_cursor",
            "save_position_sql",
            "LAZYVIEW_START_MODE=rebuild",
            "touches nothing",
        ] {
            assert!(msg.contains(want), "the line must contain `{want}`: {msg}");
        }
        assert!(
            !msg.contains("mark_unusable"),
            "a stop never unusables: {msg}"
        );
    }

    /// A carried identity with a non-digit where the `system_identifier` must be is not an
    /// identity either — it must not become a string that "differs" from the server's and stops
    /// a stream over what may be a writer's mistake elsewhere in the field.
    #[test]
    fn a_carried_field_that_is_not_an_identity_is_unproven_too() {
        let cursor = saved_cursor("0/9", Some("abc123:lvsrc"));
        let s = saved(&cursor).expect("a position");
        assert_eq!(s.system_identifier, None, "digits only, or nothing");
        assert_eq!(
            s.database.as_deref(),
            Some("abc123:lvsrc"),
            "printed as carried"
        );
        assert!(matches!(
            verdict(&s, &recorded_facts()),
            ServerIdentity::Unproven { .. }
        ));
    }

    /// A cursor that carries the identity but no `timeline=` goes on whatever position it holds:
    /// the identity check has been made, and the branch rule has no timeline to judge, so there is
    /// nothing left to compare and a restart of a promoted server must not stop for the absence of
    /// a fact the guard never needed. Streams write the timeline today
    /// ([`ClusterIdentity::cursor_text`]); what this pins is the arm for a cursor written before any
    /// did, or edited by hand.
    #[test]
    fn no_saved_timeline_goes_on_because_the_identity_was_checked() {
        let s = saved_on(0x0F00_0000, None); // far past both recorded forks
        assert_eq!(s.timeline, None);
        assert_eq!(verdict(&s, &recorded_facts()), ServerIdentity::GoOn);
    }

    /// The save side and the check side are the one text: the cursor a stream of the recorded
    /// server saves for a position is the cursor `saved` reads back as exactly the claim
    /// [`ClusterIdentity::saved_at`] builds, and the verdict on it is `GoOn` on that same server. If
    /// this ever breaks, a stream stops on its OWN last saved cursor at the next restart — the
    /// reason the render goes through [`Cursor`]'s `Display` and not through a format string here.
    #[test]
    fn what_a_stream_saves_its_own_check_reads() {
        let facts = recorded_facts();
        let save = facts.identity();
        let at = 0x0300_0400;
        let text = save.cursor_text(at);
        assert_eq!(
            text, "0/3000400[g=7719574348750512156:lvsrc:timeline=3]",
            "the saved text is the position plus the three facts, in the flavor's grammar"
        );
        let cursor = Flavor::Postgres
            .parse_cursor(&text)
            .expect("a stream's own cursor text parses");
        assert_eq!(
            saved(&cursor).expect("it carries a position"),
            save.saved_at(at),
            "the claim read back is the claim the stream made"
        );
        assert_eq!(verdict(&save.saved_at(at), &facts), ServerIdentity::GoOn);
    }

    /// H1's grammar, read: the identity, the database (colons intact) and the promoted
    /// `:timeline=N` suffix all come back as they were written; a `timeline=` part whose digits
    /// are not digits stays part of the database name rather than becoming a guessed timeline.
    #[test]
    fn the_saved_side_reads_the_h1_carried_field() {
        let cursor = saved_cursor("0/1C298628", Some("7719574348750512156:lv:test:timeline=3"));
        let s = saved(&cursor).expect("a position");
        assert_eq!(s.at, 0x1C29_8628, "the position is the cursor's LSN number");
        assert_eq!(s.system_identifier.as_deref(), Some("7719574348750512156"));
        assert_eq!(s.database.as_deref(), Some("lv:test"));
        assert_eq!(s.timeline, Some(3));

        let odd = saved_cursor("0/1", Some("77:lv:timeline=x")).to_string();
        let s = saved(&Flavor::Postgres.parse_cursor(&odd).expect("parses")).unwrap();
        assert_eq!(s.timeline, None, "not digits, not a timeline");
        assert_eq!(s.database.as_deref(), Some("lv:timeline=x"));
    }

    /// A cursor with no position has nothing to resume and nothing to verify: `saved` says so
    /// with `None` — the fresh-build path never consults a verdict about a position that was
    /// never taken.
    #[test]
    fn a_cursor_without_a_position_has_nothing_to_verify() {
        assert_eq!(saved(&Cursor::none(Flavor::Postgres)), None);
    }

    // ---- the history file's grammar, on bytes a real server wrote.

    /// The recorded pg17.12 file, parsed to the digit: the two ancestors a two-promote history
    /// names (1 and 2), tab separators, the blank line between them ignored, the reasons kept
    /// whole — and nothing else: the line names the ancestor and the point where it was left,
    /// which is all the file holds and all the guard may read from it.
    #[test]
    fn the_recorded_real_history_file_parses() {
        let h = parse_history(RECORDED_HISTORY).expect("a real file parses");
        assert_eq!(
            h,
            vec![
                HistoryLine {
                    from: 1,
                    at: 0x0200_0190,
                    reason: "reached consistency".to_string(),
                },
                HistoryLine {
                    from: 2,
                    at: 0x0300_0120,
                    reason: "reached consistency".to_string(),
                },
            ],
            "the bytes recorded from the promoted pg17.12"
        );
    }

    /// A line that is not whole is an error naming its number and the shape, never a quietly
    /// skipped line: the guard's branch points come from this file or they come from nowhere.
    #[test]
    fn a_malformed_history_line_is_an_error_not_a_skipped_line() {
        for bad in [
            "2\tnot-an-lsn\treached consistency\n",
            "x\t0/2000190\treached consistency\n",
            "2\t0/3000120\n", // whole shape minus the reason is legal; minus the LSN is not —
            "2\n",            // the line above has the LSN slot as its only field
        ] {
            let err = match parse_history(bad) {
                Ok(lines) if lines.is_empty() => panic!("`{bad}` is not a history line at all"),
                Ok(lines) => panic!("`{bad}` must not parse, parsed {lines:?}"),
                Err(e) => format!("{e:#}"),
            };
            assert!(err.contains("history line 1"), "{err}");
        }
        // A reason with spaces in it is one reason, and a file may end without a newline.
        let h =
            parse_history("1\t0/9\tsome promoted for a reason").expect("whole line, no newline");
        assert_eq!(h.len(), 1);
        assert_eq!(h[0].reason, "some promoted for a reason");
    }

    /// The database names the slot, not the cluster: a different database is left to the slot
    /// gate and must not turn an otherwise identical cluster/timeline identity into a stop.
    #[test]
    fn database_is_not_part_of_the_identity_verdict() {
        let saved = saved_on(0x0300_0400, Some(3));
        let facts = ServerFacts {
            database: "another_database".to_string(),
            ..recorded_facts()
        };
        assert_eq!(verdict(&saved, &facts), ServerIdentity::GoOn);
    }

    /// `GoOn` is not silence: it says which server it just blessed, so a log line always names
    /// what the guard answered.
    #[test]
    fn go_on_says_so_in_one_line() {
        let s = saved_on(0x0300_0120, Some(2));
        let msg = verdict(&s, &recorded_facts()).message();
        assert!(msg.contains("saved position"), "{msg}");
    }

    // ---- E3c: the restart admission, one test per line that changed from the first-stream arm.

    /// What the meta store holds, for [`start_admission`].
    fn prior(cursor: Option<&Cursor>, defined: bool, applied: bool) -> Prior<'_> {
        Prior {
            cursor,
            defined,
            applied,
        }
    }

    /// A first start is the first stream only when nothing is defined; with definitions waiting it
    /// is the first build, from an exported snapshot — never the first stream's bare slot.
    #[test]
    fn a_first_start_streams_with_no_view_and_builds_with_definitions() {
        use crate::config::StartMode::Resume;
        assert_eq!(
            start_admission(Resume, &prior(None, false, false)),
            StartAdmission::FirstStream
        );
        assert_eq!(
            start_admission(Resume, &prior(None, true, false)),
            StartAdmission::FirstBuild
        );
        for first in [StartAdmission::FirstStream, StartAdmission::FirstBuild] {
            assert_eq!(first.stop_line("lv_x"), None, "{first:?} goes on");
        }
    }

    /// Views that applied changes and no saved cursor — no status row, or a row whose cursor names
    /// no position — is a stop, defined or not, and its line says lazyview touched nothing and names
    /// the operator's one way out. It never says `mark_unusable`: nothing proves the views stale.
    #[test]
    fn views_that_applied_changes_without_a_saved_cursor_stop_and_touch_nothing() {
        use crate::config::StartMode::Resume;
        let no_position = Cursor::none(Flavor::Postgres);
        for cursor in [None, Some(&no_position)] {
            for defined in [false, true] {
                let start = start_admission(Resume, &prior(cursor, defined, true));
                assert_eq!(start, StartAdmission::MissingCursor, "{cursor:?} {defined}");
                let line = start
                    .stop_line("lv_orders_eu_1")
                    .expect("a stop has a line");
                for part in [
                    "_lazyview_state rows read ready",
                    "_lazyview_status holds no saved cursor",
                    "the slot lv_orders_eu_1",
                    "lazyview stops here and touches nothing",
                    "start ONCE with LAZYVIEW_START_MODE=rebuild",
                    "lazyview never does that by itself",
                ] {
                    assert!(line.contains(part), "missing `{part}`: {line}");
                }
                assert!(!line.contains("mark_unusable"), "{line}");
            }
        }
    }

    /// A saved position resumes with exactly what it claims, whatever is defined or applied, and the
    /// operator's `rebuild` or `once` is a rebuild whatever is saved — never a resume, never the first
    /// stream's reuse of the slot that is there.
    #[test]
    fn a_saved_cursor_resumes_and_the_operators_rebuild_never_does() {
        use crate::config::StartMode::{Once, Rebuild, Resume};
        let cursor = saved_cursor("0/3000120", Some("7719574348750512156:lvsrc:timeline=2"));
        let claim = saved(&cursor).expect("a position");
        for (defined, applied) in [(false, false), (true, false), (true, true), (false, true)] {
            assert_eq!(
                start_admission(Resume, &prior(Some(&cursor), defined, applied)),
                StartAdmission::Resume(claim.clone()),
                "{defined} {applied}"
            );
            for mode in [Rebuild, Once] {
                for c in [None, Some(&cursor)] {
                    let start = start_admission(mode, &prior(c, defined, applied));
                    assert_eq!(start, StartAdmission::Rebuild, "{mode:?} {c:?}");
                    assert_eq!(start.stop_line("lv_x"), None);
                }
            }
        }
    }
}
