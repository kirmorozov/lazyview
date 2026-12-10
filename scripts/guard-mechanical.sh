#!/usr/bin/env bash
# ===================================================================================================
# scripts/guard-mechanical.sh — the MECHANICAL half of lazyview's generic guard, as a CI step.
#
# Why (the owner and lv-super, 2026-12-09: "can guard sit in ci?" / "mechanical does not need anything,
# right?"): the generic guard (.claude/agents/generic-guard.md) is an LLM agent, and two reviews of the
# same code disagreed twice on 12-09. Every check below is a grep with one fixed answer, so it does not
# belong in a brief that can read it two ways. It runs here, as ONE step of the existing
# `lint (fmt + clippy)` job: no model call, no secret, no new job, no new required check. `lint` is a
# check scripts/ci-cells.sh --required names for every code diff, so a FAIL here is a red `ci ok` and
# the PR cannot land. The LLM guard stays exactly as it is (owner): it keeps every check that needs
# reading the code (R1 rebuild paths, R3 hot-path cost verification, R4 structure, R5 executor hooks,
# the magic-literal half of H1, the "may be JSON" half of R2, the metadata-table half of H2).
#
#   scripts/guard-mechanical.sh                    check the range the event names (CI: merge-base..HEAD)
#   scripts/guard-mechanical.sh BASE [HEAD]         check an explicit range (HEAD defaults to HEAD)
#   scripts/guard-mechanical.sh --self-test         the fixtures: every check RED on a planted violation,
#                                                   GREEN on a clean diff and on the definition's allowed
#                                                   exceptions. `lint` runs it like the other CI-script
#                                                   self-tests. No cargo, no servers, no network: it
#                                                   builds a throwaway git repo in a temp dir.
#
#   --repo <dir> | GUARD_REPO   the checkout to read (default: the git root of the cwd). Every input is
#       read with `git show HEAD:<path>` and `git diff`, never from the working tree, so the step can
#       run in a checkout that has another branch checked out (the main checkout is shared).
#   GUARD_BASE / GUARD_HEAD     the range, when the event does not name one.
#   GUARD_ALLOW_NO_RANGE=1      do not fail when no base commit can be found (never set in CI).
#
# THE CHECKS — severity FAIL fails the step with one ::error:: per finding; LIST never fails.
#
#  H1  FAIL  application names and literals in added `src/` lines: generic-guard.md S2, its grep copied
#            verbatim. The definition's exceptions are kept: `entity_id` is neutral (it is not in the
#            list at all), `product` alone is fine where it means a database product (MySQL vs MariaDB)
#            or Iterator::product, and a hit inside a comment is a note, not a finding. A hit whose
#            only matched terms are the `product` family is therefore a NOTE when the line names a
#            database product; every other hit fails. "Magic literals that select behaviour" needs
#            reading the code around the literal and stays with the LLM guard.
#  H2  FAIL  copyable layering: S3's grep verbatim, over the COPY SET files the change touches (the
#            definition's list). Added lines only: main carries one pre-existing doc-comment hit
#            (src/catalog.rs names `crate::engine::without_collate` in prose), and a step that fails a
#            PR for a line it did not add is a step people will mute. Also fails a copy-set file that
#            starts reading a LAZYVIEW_* variable (S3's second sentence; the copy set reads none on
#            main). Comment hits are notes.
#  H3  FAIL  names are opaque: S3b's grep verbatim, over added non-test `src/` lines (the definition's
#            own exclusion of `#[cfg(test)]` modules and `#[test]` functions, which is also what keeps
#            a fixture from being read as behaviour). Its exceptions (a)-(e) are the VOCAB below:
#            lazyview's reserved names, SQL keywords and function names, catalog TYPE strings,
#            information_schema column names, identifier-vs-identifier (a comparison with no literal).
#            `Regex::new` always fails (the definition grants it no exception); a prefix / suffix test
#            is allowed only over a reserved or server-computed name; `contains` / `find` / `split`
#            only over a reserved name or a separator character. VOCAB is data in the diff: adding a
#            word is a one-line change the reviewer and the guard brief both see.
#  R2  FAIL  the SQL shapes of S5: `<=> ?`, a ONE-row derived table of parameters `(SELECT ? AS` (no
#            UNION ALL on the line), and a multi-tuple row IN whose key part is JSON. The three rules
#            themselves (NULL is never bound through `<=> ?`; no multi-tuple row IN when a key part may
#            be JSON; never a ONE-row derived table) are about what the caller binds and stay with the
#            LLM guard. What fails here is the SHAPE appearing outside the modules that own it: on main
#            these renderings live in src/accumulate.rs, the analyzer, the dialects and the two target
#            drivers, so a hit there is a note and anywhere else is a finding. Fixture and comment hits
#            are notes.
#  RM  LIST  every removed assertion / refusal line (assert*!, debug_assert*!, prop_assert*!, ensure!,
#            bail!) with its file:line, in the job summary. Never a failure: the honesty record of the
#            PR accounts for it — but a reviewer must not be able to miss it, which is why it is here.
#  PIN FAIL  every `<mod>::...::<test>` path that .github/ or scripts/ NAMES — an `--exact` / `--skip`
#            argument, a `for t in` list, the test column of ci-cells.sh's LEGS table — must still
#            answer at HEAD, in whichever of the three shapes CI uses it: a NAME (`a::b::tests::the_fn`,
#            from `--exact` and from a log grep) resolves to a test fn with a test attribute; a NAME
#            PREFIX (`a::b::tests::verify_full_`, a `--skip` or a LEGS filter) matches at least one such
#            fn; a MODULE (`a::b::tests::`) holds at least one test. This is #664: a unit test moved
#            module, ci.yml kept the old path, and the step that greps its own log for
#            `^test <path> ... ok$` failed the run hours later — and its silent twin, a filter whose
#            name no longer matches anything, which runs NO test and reports ok. A path that appears
#            only in prose (a comment, a ::error:: message) is LISTED, not failed: it misleads a
#            reviewer, it does not break a job.
#  PGR FAIL  a PostgreSQL row read that can panic: the two #667 panics were `row.get(i)` on an int vs
#            int8 mismatch and on an unexpected NULL. Over added lines in the PostgreSQL paths
#            (src/pgsrc, src/meta, src/target/postgres*, src/pgoutput.rs, src/pgwalsender.rs), a
#            `.get(`/`.get::<` whose receiver is a row binding must be `try_get` (an Err, never a
#            panic) or read into an `Option<T>`; anything else fails with its file:line. A map or a DSN
#            (`params.get("user")`, `self.by_rel.get(&k)`) and `rows.get(i)` (a Vec::get, which returns
#            an Option and cannot panic) are not row reads and are not reported.
#
# Exit: 0 clean · 1 at least one FAIL-severity finding · 2 usage or an unreadable repository.
# A pull_request event that yields no base commit FAILS (the step refuses to pass vacuously on a diff it
# cannot see); any other event, where there is nothing to compare against, says so and passes.
#
# CALIBRATION (main at 16934e3, the 60 most recent merged commits, every one graded over its own
# merge-base..HEAD): H1, H2, R2, PIN and PGR reported nothing except the line below, and RM listed the
# removed assertions of 12 of them — which is exactly the point of RM. The one finding was PGR at
# src/target/postgres.rs:1056-1060 in 29dbf50 ("engine: one index model"): five `r.get(i)` reads of a
# `client.query(...)` row, the same shape as #667's two panics, so a true positive rather than a false
# one. It matters for how PGR is read: it grades ADDED lines only, like every other check here, so those
# eleven reads on main are not reported today — a PR that touches them has to convert what it touches.
# The other two numbers a maintainer needs: the whole-tree PIN run (every path .github/ and scripts/
# names, 48 of them) takes ~8 s and lists 14 prose-only paths, and the two greps S2 and S3 have on main
# are one doc comment (src/catalog.rs:253, H2) and the reserved names of H3's VOCAB — which is why the
# checks read ADDED lines: a step that fails a PR for a line it did not add is a step people will mute.
#
# Output: one `::error file=<path>,line=<n>,title=guard <CHECK>::<file>:<line>: <what and the fix>`
# annotation per finding (GitHub shows it inline on the diff), the same lines plain on stdout, and a
# job-summary section (GITHUB_STEP_SUMMARY) with the per-check table, the removed assertions and the
# notes. With no GITHUB_STEP_SUMMARY (a local run) that section is printed instead.
# ===================================================================================================
set -uo pipefail

US=$(printf '\037')                     # field separator of the record stream (never in Rust source)
REPO=${GUARD_REPO:-}
BASE=${GUARD_BASE:-}
HEAD_REF=${GUARD_HEAD:-HEAD}
SELFTEST=0

die() { echo "guard-mechanical: $*" >&2; exit 2; }

# ---- the data each check reads --------------------------------------------------------------------
# H1: generic-guard.md S2 verbatim. `entity_id` is absent on purpose (the definition rules it neutral,
# owner 2026-11-23). H1_STRICT is the same without the two `product` terms: a line STRICT matches can
# never be the definition's database-product exception, so it fails without further reading.
H1_PAT='magento|lvm2|m2cdc|catalog_product|catalog_category|cataloginventory|inventory_(source|stock|reservation)|sales_order|customer_(entity|grid_flat|address_entity)|\beav_|attribute_id|store_id|super_link|product_[a-z]|\bproducts\b|category_[a-z]|\bcategories\b'
H1_STRICT='magento|lvm2|m2cdc|catalog_product|catalog_category|cataloginventory|inventory_(source|stock|reservation)|sales_order|customer_(entity|grid_flat|address_entity)|\beav_|attribute_id|store_id|super_link|category_[a-z]|\bcategories\b'
H1_PRODUCT_OK='Product|product_name|product_of_dsn|product_from|product_of|mysql|mariadb|percona|\.product\(\)|Iterator'
# H2: S3 verbatim, plus the environment clause of S3's second sentence.
H2_PAT='crate::(engine|mv|meta|config|health|coord|supervisor|metrics|accumulate|lookback|ddl|stats|plan_swap|lib)\b'
H2_ENV='env::var(_os)?\([[:space:]]*"LAZYVIEW_'
# H3: S3b verbatim.
H3_PAT='(name|alias|table|column|col|ident)[a-z_]*\)?\.(ends_with|starts_with|contains|strip_suffix|strip_prefix|find|split)\(|(name|alias|table|column|col)[a-z_]*[[:space:]]*==[[:space:]]*"|eq_ignore_ascii_case\("[a-z]|Regex::new'
# H3's VOCAB. V_RESERVED is exception (a) — lazyview's own reserved names — and is allowed for every
# call kind. V_PREFIX adds the server's own name conventions ({table}_pkey, the swap's _lv_new), which
# are what a prefix / suffix test may look for. V_EQUAL is exceptions (b), (c) and (d) — SQL keywords
# and function names, catalog type strings, information_schema column names — plus the keys of a DSN,
# a driver config or a wire protocol, which are keys of a connection, never of a database object; only
# an equality comparison may use it. V_SEPARATOR allows splitting / searching on a separator character.
V_RESERVED='^(_lv_|__lv_|_lazyview|lazyview)'
V_PREFIX_OK='^(_lv_|__lv_|_lazyview|lazyview)|_lv_(new|old)$|_pkey$|\.rs$|^mod$'
V_SEPARATOR='^([[:space:],.:;()/\[\]<>='"'"'`+*-]|\\[nt])$'
V_EQUAL='^(primary|unique|index|indexes|constraint|table|column|columns|select|from|where|join|on|as|and|or|not|null|is|in|exists|union|all|order|by|group|having|limit|offset|inner|left|right|outer|cross|natural|using|force|ignore|straight_join|distinct|btree|hash|gin|gist|brin|spgist|inplace|nocopy|copy|instant|generated|stored|virtual|always|cascade|restrict|foreign|references|check|default|auto_increment|sql_mode|binary|ascii|utf8|utf8mb4|utf8mb3|latin1|utf16|utf32|gbk|big5|var?char|var?binary|(tiny|small|medium|big)?int(eger)?(unsigned)?|unsigned|zerofill|decimal|numeric|fixed|float|double(precision)?|bool(ean)?|json|enum|set|bit|(tiny|medium|long)?(text|blob)|datetime[0-9]?|timestamp[0-9]?|date|time[0-9]?|year|geometry|point|linestring|polygon|multipoint|uuid|serial|interval|character|varying|information_schema|performance_schema|mysql|table_schema|table_name|table_type|table_catalog|column_name|ordinal_position|column_default|is_nullable|data_type|character_maximum_length|character_octet_length|column_type|column_key|extra|privileges|column_comment|generation_expression|non_unique|index_name|seq_in_index|collation_name|cardinality|sub_part|nullable|index_type|comment|index_schema|constraint_name|constraint_schema|referenced_table_name|referenced_column_name|engine|table_rows|host|port|user|password|dbname|db|sslmode|sslrootcert|sslcert|sslkey|sslpassword|sslcompression|sslinitservice|application_name|options|client_encoding|replication|target_session_attrs|connect_timeout|keepalives|keepalives_idle|keepalives_interval|keepalives_count|search_path|timezone|datestyle|charset|unix_socket|read_only|autocommit|pool|statement_timeout|load_data|local_infile|gtid_mode|enforce_gtid_consistency|log_bin|binlog_format|binlog_row_image|binlog_row_metadata|server_id|wait_timeout|interactive_timeout|max_allowed_packet|required|optional|disable|enable|enabled|disabled|strict|lax|on|off|active|true|false|yes|no|yaml|toml|plain|md5|scram-sha-256|trust|require|prefer|verify-ca|verify-full|pid|version|catalog|schema|relation|relname|attname|nspname|indkey|indrelid|indexrelid|contype|conname|attnum|typname|oid|lsn|slot_name|plugin|active|failover|sent_lsn|write_lsn|flush_lsn|replay_lsn|confirmed_flush_lsn|in_recovery|timeline_id|xmin|state|backend_type|application_name|postgres|postgresql|mysql|mariadb|percona|galera|redshift|aurora|oracle|sqlserver|sqlite)$'
# R2: the three shapes of S5, and the modules that own them (where main renders them today). A prefix
# entry (a directory) is not anchored at the end, so its subtree counts too.
R2_NULLSAFE='<=>[[:space:]]*\?'
R2_ONEROW='\([[:space:]]*SELECT[[:space:]]+\?[[:space:]]+AS'
R2_ROWIN='IN[[:space:]]*\([[:space:]]*\('
R2_JSON='json|->>|->'
RENDERER='(^src/(accumulate|mv|exec|analyze)\.rs$)|(^src/(analyze|analyzer|dialect|target/postgres|target/mysql|pgoutput)/)|(^src/engine/read\.rs$)|(^src/target/(mysql|postgres)\.rs$)|(^src/pgsrc/(catalog|relation|transport|walsender|slot)\.rs$)|(^src/pgsrc/(catalog|relation)\.rs$)'
# The COPY SET of the definition ("Another tool copies these files VERBATIM"), dedup core included.
COPY_SET='(^src/(binlog|datum|catalog|analyze|access|fence|intset|cascade|otel|dedup)\.rs$)|(^src/(analyzer|otel|dedup|source)/)|(^src/source/mod\.rs$)'
# The PostgreSQL paths of the #667 rule (the brief's list, kept as the brief writes it).
PG_PATHS='(^src/(pgsrc|meta)/)|(^src/(pgsrc|meta|pgoutput|pgwalsender)\.rs$)|(^src/target/postgres/)|(^src/target/postgres\.rs$)'
# A row read: `.get(` / `.get::<` on a bare identifier that IS a row name. `rows.get(i)` is Vec::get
# (returns an Option, cannot panic) and `params.get("user")` / `self.by_rel.get(&k)` are a DSN or a
# map, so only these receivers count; the receiver test is what keeps the check from flagging every
# HashMap in the file.
ROW_GET='(^|[^A-Za-z0-9_.`])[A-Za-z_][A-Za-z0-9_]*(\[[^]]*\])?\.get(::<?[^();]*>)?\('
ROW_RECV='(^|[^A-Za-z0-9_.`])([A-Za-z_][A-Za-z0-9_]*(\[[^]]*\])?)\.get(::<?[^();]*>)?\('
ROW_NAME='^(r|row|rec|rr|rowi|rowref|record|one_row|first_row)$|_row[0-9]*$'
# Removed assertions and refusals (RM).
RM_PAT='(^|[^A-Za-z0-9_])(assert|debug_assert|prop_assert|ensure|bail)[a-z0-9_]*!'
COMMENT_RE='^[[:space:]]*(//|/\*|\*|#)'

# ---- small helpers --------------------------------------------------------------------------------
# A comment line, as the definition reads "inside a comment" (S2's note case).
is_comment() { [[ $1 =~ $COMMENT_RE ]]; }
# A file that is test code as a whole: an integration suite, or a tests module of its own
# (src/catalog/tests.rs, src/analyzer/tests_rename.rs).
is_test_file() {
  [[ $1 == tests/* ]] && return 0
  [[ $1 =~ (^|/)tests(_[a-z0-9_]+)?\.rs$ ]] && return 0
  return 1
}

declare -A RANGES_SEEN=()                    # file -> 1 once its region map is loaded
declare -A RANGES=()                         # file -> "start-end start-end ..." (1-based, HEAD)

# The #[cfg(test)] modules and #[test] fn bodies of one file at HEAD, as line ranges: a brace walk of
# the file with its strings and comments stripped (a raw string of SQL is full of braces).
load_ranges() {                              # load_ranges <path>
  local f=$1
  [ -n "${RANGES_SEEN[$f]:-}" ] && return 0
  RANGES_SEEN[$f]=1
  local r
  r=$(git -C "$REPO" show "$HEAD_REF:$f" 2>/dev/null | awk -v US="$US" '
    BEGIN { depth = 0; top = 0; inblk = 0; instr = 0; inraw = 0; rawclose = ""; cfg = 0; tst = 0 }
    function strip(s,   out, i, n, c, d, k, tail) {
      out = ""; n = length(s)
      for (i = 1; i <= n; i++) {
        tail = substr(s, i)
        if (inblk)    { if (substr(s, i, 2) == "*/") { inblk = 0; i++ }; continue }
        if (inraw)    { if (index(tail, rawclose) == 1) { i += length(rawclose) - 1; inraw = 0 }; continue }
        if (instr)    { c = substr(s, i, 1)
                        if (c == "\\") { i++; continue }
                        if (c == "\"") instr = 0
                        continue }
        c = substr(s, i, 1); d = substr(s, i, 2)
        if (d == "//") break
        if (d == "/*") { inblk = 1; i++; continue }
        if (tail ~ /^r#*"/) { k = index(tail, "\""); rawclose = "\""
                              while (substr(s, i + k, 1) == "#") { rawclose = rawclose "#"; k++ }
                              rawclose = "\"" substr(tail, 2, index(tail, "\"") - 2) "#"
                              i += index(tail, "\""); inraw = 1
                              if (substr(tail, 2, 1) != "#") { rawclose = "\"" }
                              continue }
        if (c == "\"") { instr = 1; continue }
        if (substr(s, i) ~ /^'"'"'\\?[^'"'"']'"'"'/) { i += (substr(s, i + 1, 1) == "\\") ? 3 : 2; continue }
        out = out c
      }
      return out
    }
    function close_regions(after,   t) {
      while (top > 0 && base[top] > depth) { printf "%d%s%d\n", start[top], US, after; top-- }
    }
    {
      src = $0
      code = strip(src)
      if (code ~ /^[[:space:]]*$/) next
      if (code ~ /#\[[ \t]*cfg\([^)]*test/)   cfg = 1
      if (code ~ /#\[[ \t]*(tokio::)?test(_case)?([^a-z_]|$)/) tst = 1
      if (code ~ /(^|[^A-Za-z0-9_])mod[ \t]+[A-Za-z_][A-Za-z0-9_]*[ \t]*\{/ && cfg) {
        top++; start[top] = NR; base[top] = depth; cfg = 0; tst = 0
      } else if (tst && code ~ /(^|[^A-Za-z0-9_])fn[ \t]+[A-Za-z_][A-Za-z0-9_]*[ \t]*\(/) {
        top++; start[top] = NR; base[top] = depth; tst = 0
      }
      if (code !~ /^[ \t]*#/ && code !~ /^[ \t]*\/\//) { cfg = 0 }
      if (code !~ /^[ \t]*#/ && code !~ /^[ \t]*\/\// && code !~ /#\[/) { tst = 0 }
      for (i = 1; i <= length(code); i++) {
        c = substr(code, i, 1)
        if (c == "{") depth++
        else if (c == "}") { depth--; close_regions(NR) }
      }
    }
    END { while (top > 0) { printf "%d%s%d\n", start[top], US, NR; top-- } }
  ' | tr "$US" '-')
  RANGES[$f]=$r
}

# is <line> of <file> inside a test region at HEAD?
in_code_test() {                             # in_code_test <path> <line>
  is_test_file "$1" && return 0
  load_ranges "$1"
  local r span s e
  for r in ${RANGES[$1]:-}; do
    s=${r%%-*}; e=${r##*-}
    [ "$2" -ge "$s" ] && [ "$2" -le "$e" ] && return 0
  done
  return 1
}

# ---- the diff record stream -----------------------------------------------------------------------
# One pass over `git diff --unified=0`, emitting `kind US file US line US content` per added (+) and
# removed (-) line, with the line number from the hunk header (the + side is HEAD, the - side is BASE).
diff_records() {                             # diff_records <base> <head> [paths...]
  git -C "$REPO" diff --no-color --no-ext-diff --no-prefix --unified=0 "$1" "$2" -- "${@:3}" \
    | awk -v US="$US" '
      /^diff --git / { oldf = ""; newf = ""; next }
      /^--- /    { oldf = substr($0, 5); if (oldf != "/dev/null") sub(/^[ab]\//, "", oldf); next }
      /^\+\+\+ / { newf = substr($0, 5); if (newf != "/dev/null") sub(/^[ab]\//, "", newf); next }
      /^@@/ {
        curf = (newf != "" && newf != "/dev/null") ? newf : oldf
        s = substr($0, index($0, "@@ ") + 3); split(s, h, " ")
        # "@@ -l,s +l,s @@" -> keep the START line of each side, drop the count
        o = h[1]; sub(/^-/, "", o); sub(/,.*/, "", o)
        n = h[2]; sub(/^\+/, "", n); sub(/,.*/, "", n)
        oline = (o == "" ? 1 : o + 0); nline = (n == "" ? 1 : n + 0); next
      }
      /^\\ / { next }
      /^\+/ { printf "%s%s%s%s%d%s%s\n", "+", US, curf, US, nline++, US, substr($0, 2); next }
      /^-/  { printf "%s%s%s%s%d%s%s\n", "-", US, curf, US, oline++, US, substr($0, 2); next }
      /^ /  { oline++; nline++; next }
    '
}

# ---- the per-line checks --------------------------------------------------------------------------
declare -A FAILS=() NOTES_N=()
declare -a FINDINGS=() NOTES=() REMOVED=()

finding() {                                  # finding <check> <file> <line> <msg>
  FAILS[$1]=$(( ${FAILS[$1]:-0} + 1 ))
  FINDINGS+=("::error file=$2,line=$3,title=guard $1::$2:$3: $4")
  printf 'guard %s: %s:%s: %s\n' "$1" "$2" "$3" "$4"
}
note() {                                     # note <check> <file> <line> <msg>
  NOTES_N[$1]=$(( ${NOTES_N[$1]:-0} + 1 ))
  NOTES+=("**$1** \`$2:$3\` $4")
}

# The string and character literals of a line, one per line on stdout (the H3 vocabulary reads them).
line_literals() {
  local s=$1 whole re_dq='"([^"\\]|\\.)*"' re_sq="'([^'\\]|\\.)'"
  while [[ $s =~ $re_dq ]]; do
    whole=${BASH_REMATCH[0]}
    printf '%s\n' "${whole:1:${#whole}-2}"
    s=${s#*"$whole"}
  done
  while [[ $s =~ $re_sq ]]; do
    whole=${BASH_REMATCH[0]}
    printf '%s\n' "${whole:1:${#whole}-2}"
    s=${s#*"$whole"}
  done
}

check_h1() {                                 # check_h1  (added src lines)
  local rec kind file line content
  while IFS="$US" read -r kind file line content; do
    [ -n "${file:-}" ] || continue
    if is_comment "$content"; then
      note H1 "$file" "$line" "application term inside a comment (S2 lists it as a note): ${content:0:150}"
      continue
    fi
    if ! grep -qE -- "$H1_STRICT" <<<"$content" && grep -qiE -- "$H1_PRODUCT_OK" <<<"$content"; then
      note H1 "$file" "$line" "the \`product\` exception of S2 (a database product, not a domain term): ${content:0:150}"
      continue
    fi
    finding H1 "$file" "$line" "an application name or literal in an added src line (S2): ${content:0:150} -> keep the code generic: no application table / column names, no literal that picks behaviour by name"
  done < <(records_add src/ | grep -iE -- "$H1_PAT" || true)
}

check_h2() {                                 # check_h2  (added lines of COPY SET files)
  local rec kind file line content
  while IFS="$US" read -r kind file line content; do
    [ -n "${file:-}" ] || continue
    if grep -qE -- "$H2_PAT" <<<"$content"; then
      if is_comment "$content"; then
        note H2 "$file" "$line" "a service module named in a copy-set comment: ${content:0:150}"
      else
        finding H2 "$file" "$line" "a COPY SET file reaching a service module (S3): ${content:0:150} -> the copy set may use only copy-set modules, std and external crates: take the value as a parameter or a setter"
      fi
    fi
    if grep -qE -- "$H2_ENV" <<<"$content"; then
      finding H2 "$file" "$line" "a COPY SET file reading a LAZYVIEW_* variable (S3): ${content:0:150} -> the copy set reads no lazyview variable: take it as a parameter of the setter"
    fi
  done < <(records_add | COPY_SET="$COPY_SET" awk -F"$US" '$2 ~ ENVIRON["COPY_SET"]' | grep -E -- "$H2_PAT|$H2_ENV" || true)
}

check_h3() {                                 # check_h3  (added non-test src lines)
  local kind file line content kinds lit ok hit
  while IFS="$US" read -r kind file line content; do
    [ -n "${file:-}" ] || continue
    in_code_test "$file" "$line" && continue
    if grep -qE -- 'Regex::new' <<<"$content"; then
      finding H3 "$file" "$line" "a regex over a name (S3b): ${content:0:150} -> names are opaque: take the fact from the catalog structure or the query semantics"
      continue
    fi
    kinds=""
    grep -qE -- '\.(ends_with|starts_with|strip_suffix|strip_prefix)\(' <<<"$content" && kinds="${kinds}p"
    grep -qE -- '\.(contains|find|split)\(' <<<"$content" && kinds="${kinds}c"
    grep -qE -- '[[:space:]]==[[:space:]]*"|eq_ignore_ascii_case\(' <<<"$content" && kinds="${kinds}e"
    [ -n "$kinds" ] || kinds="e"
    hit=0; ok=1
    while IFS= read -r lit; do
      [ -n "$lit" ] || continue
      hit=1
      lit=$(printf '%s' "$lit" | tr '[:upper:]' '[:lower:]')
      [[ $lit =~ $V_RESERVED ]] && continue
      if [[ $kinds == *p* && $lit =~ $V_PREFIX_OK ]]; then continue; fi
      if [[ $kinds == *e* && $lit =~ $V_EQUAL ]]; then continue; fi
      if [[ $kinds == *c* && ( $lit =~ $V_RESERVED || $lit =~ $V_SEPARATOR ) ]]; then continue; fi
      # contains / find / split over one or two characters is a delimiter (a prefix character), never
      # an application name: the shortest real domain marker (`_sku`, `sku`) is longer than this.
      if [[ $kinds == *c* && ${#lit} -le 2 ]]; then continue; fi
      ok=0; break
    done < <(line_literals "$content")
    if [ "$hit" = 0 ]; then
      note H3 "$file" "$line" "identifier compared with identifier, no literal (exception (e) of S3b): ${content:0:150}"
    elif [ "$ok" = 1 ]; then
      note H3 "$file" "$line" "an allowed name-text comparison (the VOCAB of S3b exceptions (a)-(d)): ${content:0:150}"
    else
      finding H3 "$file" "$line" "behaviour taken from the text of a name (S3b): ${content:0:150} -> the fact must come from the catalog structure (keys, nullability, types) or the query semantics, never from what something is called"
    fi
  done < <(records_add src/ | awk -F"$US" '$2 !~ /(^|\/)tests(_[a-z0-9_]+)?\.rs$/ && $2 !~ /^tests\//' | grep -E -- "$H3_PAT" || true)
}

check_r2() {                                 # check_r2  (added lines, any path)
  local kind file line content shape
  while IFS="$US" read -r kind file line content; do
    [ -n "${file:-}" ] || continue
    shape=""
    grep -qE -- "$R2_NULLSAFE" <<<"$content" && shape="$shape \`<=> ?\`"
    grep -qE -- "$R2_ONEROW" <<<"$content" && ! grep -qiE -- 'UNION[[:space:]]+ALL' <<<"$content" \
      && shape="$shape one-row derived table \`(SELECT ? AS\`"
    grep -qE -- "$R2_ROWIN" <<<"$content" && grep -qE -- '\),[[:space:]]*\(' <<<"$content" \
      && grep -qiE -- "$R2_JSON" <<<"$content" && shape="$shape multi-tuple row IN over a JSON key part"
    [ -n "$shape" ] || continue
    if grep -qE -- "$RENDERER" <<<"$file"; then
      note R2 "$file" "$line" "server-rule shape in the module that owns the rendering (its three rules are the guard brief's):$shape: ${content:0:150}"
    elif is_comment "$content" || is_test_file "$file" || in_code_test "$file" "$line"; then
      note R2 "$file" "$line" "server-rule shape in a fixture or a comment:$shape: ${content:0:150}"
    else
      finding R2 "$file" "$line" "a SQL shape with a known server rule outside the renderer (S5):$shape: ${content:0:150} -> never bind NULL through \`<=> ?\` (render a literal IS NULL), never a ONE-row derived table of parameters (repeat the row), no multi-tuple row IN when a key part may be JSON"
    fi
  done < <(records_add | grep -E -- "$R2_NULLSAFE|$R2_ONEROW|$R2_ROWIN" || true)
}

check_rm() {                                 # check_rm  (removed assertion / refusal lines)
  local kind file line content
  while IFS="$US" read -r kind file line content; do
    [ -n "${file:-}" ] || continue
    is_comment "$content" && continue
    NOTES_N[RM]=$(( ${NOTES_N[RM]:-0} + 1 ))
    REMOVED+=("\`$file:$line\` ${content#"${content%%[![:space:]]*}"}")
  done < <(printf '%s\n' "$RECORDS" | awk -F"$US" '$1 == "-"' | grep -E -- "$RM_PAT" || true)
}

check_pgr() {                                # check_pgr (added PostgreSQL row reads)
  local kind file line content recv
  while IFS="$US" read -r kind file line content; do
    [ -n "${file:-}" ] || continue
    if grep -qE -- 'try_get' <<<"$content" || grep -qiE -- 'Option[[:space:]]*<' <<<"$content"; then
      note PGR "$file" "$line" "row read that cannot panic (try_get / Option<T>): ${content:0:150}"
      continue
    fi
    recv=""
    if [[ $content =~ $ROW_RECV ]]; then
      recv=${BASH_REMATCH[2]}
      recv=${recv%\[*\]}
    fi
    [ -n "$recv" ] || continue
    [[ $recv =~ $ROW_NAME ]] || continue
    finding PGR "$file" "$line" "a tokio_postgres row read that can panic on a type mismatch or an unexpected NULL: ${content:0:150} -> use try_get (an Err, never a panic) or read into an Option<T> that matches the column's real SQL type and nullability"
  done < <(records_add | PG_PATHS="$PG_PATHS" awk -F"$US" '$2 ~ ENVIRON["PG_PATHS"]' | grep -E -- "$ROW_GET" || true)
}

# record selectors over the parsed diff
records_add() {                              # records_add [path-regex]
  printf '%s\n' "$RECORDS" | awk -F"$US" -v k="${1:-}" '$1 == "+" && (k == "" || $2 ~ k)'
}

# ---- the pinned-path check (PIN) ------------------------------------------------------------------
# The test paths .github/ and scripts/ name, with their file and line: only the positions that NAME a
# test (an --exact / --skip argument, a for-t-in list, the test column of ci-cells.sh's LEGS table, or a
# path of the unambiguous `<mod>::tests::<fn>` shape) are gated; anything else is prose and is listed.
# GitHub's own command lines (::error title=x::text) are stripped first, or their titles read as paths.
pin_tokens() {
  local f
  for f in $(git -C "$REPO" ls-tree -r --name-only "$HEAD_REF" -- .github scripts 2>/dev/null \
               | grep -E '\.(yml|yaml|sh|tsv|txt|md|py|json|toml)$'); do
    # The gate's own file is the one CI text that quotes test paths it does not run: its --self-test
    # fixtures name `pgsrc::transport::tests::the_fixture_test_runs`, a `pgsrc::transport::tests::gone_`
    # prefix and a dead module, all of them living in the throwaway repo the fixtures build (self_test
    # proves each one RED there and GREEN on a clean diff). Read as CI text they would be five findings
    # against a tree that runs none of them, and a gate that reports its own fixtures cannot be trusted
    # to report anybody else's. No other path is exempt, and the fixtures stay inside the file, where a
    # reviewer reads them beside the checks they pin.
    [ "$f" = "scripts/guard-mechanical.sh" ] && continue
    git -C "$REPO" show "$HEAD_REF:$f" | awk -v F="$f" -v US="$US" '
      function stripcmds(s,   out, p, q) {
        out = ""
        while (1) {
          if (match(s, /::(error|warning|notice|debug|group|endgroup|stop-commands)[^\n]*::/)) {
            out = out substr(s, 1, RSTART - 1); s = substr(s, RSTART + RLENGTH); continue
          }
          return out s
        }
      }
      {
        line = stripcmds($0)
        ctx = cont
        if (line ~ /--(exact|skip)([= \t]|$)/) ctx = 1
        if (line ~ /(^|[;&| \t])for[ \t]+[A-Za-z_][A-Za-z0-9_]*[ \t]+in[ \t]/) ctx = 1
        if (F ~ /ci-cells\.sh$/ && line ~ /^[a-z][a-z0-9_]*[ \t]+[a-z][a-z0-9_]*(::[a-z][a-z0-9_]+)+[ \t]/) ctx = 1
        s = line
        while (match(s, /[a-z][a-z0-9_]*(::[a-z][a-z0-9_]+)+/)) {
          t = substr(s, RSTART, RLENGTH)
          pre = (RSTART > 1) ? substr(s, RSTART - 1, 1) : " "
          s = substr(s, RSTART + RLENGTH)
          post = substr(s, 1, 1)
          if (pre ~ /[A-Za-z0-9_.\/:-]/) continue
          # a `::` right after the match is a filter (a whole module), not part of a name; any other
          # character that could make the token part of a longer word (`::error`, `a.b`, `x/y`) rejects it
          if (post != "" && post !~ /[:A-Za-z0-9_.\/-]/) post = " "
          fmode = "exact"
          if (post == ":") fmode = "module"
          else if (post != " ") continue
          # the LEGS column of ci-cells.sh and a --skip argument take a FILTER: `a::b::tests::x_` selects
          # every test whose name starts with that, `a::b::tests::` every test of the module. A trailing
          # underscore or a `::` after the match says so, and then the path is a prefix, not a name.
          if (fmode == "exact" && t ~ /_$/) fmode = "prefix"
          if (ctx || t ~ /(^|::)(tests|tests_[a-z0-9_]+|[a-z0-9_]+_tests)(::|$)/) print "N" US F US NR US t US fmode
          else print "P" US F US NR US t US fmode
        }
        cont = (line ~ /\\[ \t]*$/ || (line ~ /(^|[;&| \t])for[ \t]+[A-Za-z_][A-Za-z0-9_]*[ \t]+in[ \t]/ && line !~ /;/)) ? 1 : 0
      }'
  done
}

# The directory module files of <file> live in: src/pgsrc/transport.rs owns src/pgsrc/transport/, and a
# crate root (lib.rs / main.rs / mod.rs) owns its own directory.
mod_dir() {
  local d b
  d=${1%/*}
  b=${1##*/}
  b=${b%.rs}
  case $b in
    lib | main | mod) printf '%s' "$d" ;;
    *) printf '%s/%s' "$d" "$b" ;;
  esac
}

# Does <token> name a test at that module path at HEAD, from a crate root? <mode> is what CI uses the
# path as: an exact --exact / log-grep name, a name PREFIX (`a::b::tests::verify_full_` in a --skip or
# a LEGS filter), or a whole MODULE (`a::b::tests::`), which must hold at least one test.
pin_resolves() {
  local token=$1 mode=${2:-exact} first root
  first=${token%%::*}
  [ "$first" != "$token" ] || return 1                      # a single segment names nothing here
  for root in $(git -C "$REPO" ls-tree -r --name-only "$HEAD_REF" -- src tests 2>/dev/null \
                  | grep -E '^(src/(lib|main)\.rs|src/bin/[^/]+\.rs|tests/[^/]+\.rs)$'); do
    declares_mod "$root" "$first" && resolve_chain "$root" "$token" "$mode" && return 0
  done
  return 1
}

declares_mod() {
  local body
  body=$(git -C "$REPO" show "$HEAD_REF:$1" 2>/dev/null) || return 1
  grep -qE "(^|[^A-Za-z0-9_])mod[[:space:]]+$2[[:space:]]*[;{]" <<<"$body"
}

# Walks `mod` declarations (file or inline, honouring #[path]) from a crate root, then looks for the
# test below the last module. Everything is read from HEAD, never from the working tree.
resolve_chain() {
  local file=$1 token=$2 mode=${3:-exact} segs=() want seg body from i found
  IFS='|' read -r -a segs <<<"$(printf '%s' "$token" | sed 's/::/|/g')"
  local nsegs=${#segs[@]} nmods
  case $mode in
    module) nmods=$nsegs ;;                                    # every segment is a module
    *)      nmods=$(( nsegs - 1 )); want=${segs[$nmods]} ;;    # the last one is the test fn
  esac
  from=1
  local s
  for (( s = 0; s < nmods; s++ )); do
    seg=${segs[$s]}
    body=$(git -C "$REPO" show "$HEAD_REF:$file" 2>/dev/null | sed -n "$from,\$p") || return 1
    found=$(printf '%s\n' "$body" | grep -nE "(^|[^A-Za-z0-9_])mod[[:space:]]+$seg[[:space:]]*[;{]" | head -1)
    [ -n "$found" ] || return 1
    local lineno=${found%%:*} decl=${found#*:}
    from=$(( from + lineno ))
    if [[ $decl == *"{"* ]]; then continue; fi              # inline module: same file, below it
    local d pathattr=""
    d=$(mod_dir "$file")
    pathattr=$(printf '%s\n' "$body" | sed -n "$((lineno - 1))p" | grep -oE '#\[path[[:space:]]*=[[:space:]]*"[^"]*"' | grep -oE '"[^"]*"' | tr -d '"')
    if [ -n "$pathattr" ]; then
      file="${file%/*}/$pathattr"
      [ -n "$(git -C "$REPO" ls-tree -r --name-only "$HEAD_REF" -- "$file" 2>/dev/null)" ] || return 1
    else
      local c1="$d/$seg.rs" c2="$d/$seg/mod.rs"
      if [ -n "$(git -C "$REPO" ls-tree -r --name-only "$HEAD_REF" -- "$c1" 2>/dev/null)" ]; then file=$c1
      elif [ -n "$(git -C "$REPO" ls-tree -r --name-only "$HEAD_REF" -- "$c2" 2>/dev/null)" ]; then file=$c2
      else return 1; fi
    fi
    from=1
  done
  body=$(git -C "$REPO" show "$HEAD_REF:$file" 2>/dev/null | sed -n "$from,\$p") || return 1
  # a module filter only asks that the module still holds a test; a name (or a name prefix) asks that
  # the fn is still there and still carries a test attribute
  if [ "$mode" = module ]; then
    grep -qE '#\[[[:space:]]*(tokio::)?test(_case)?([^a-z_]|$)' <<<"$body" || return 1
    grep -qE "(^|[^A-Za-z0-9_])fn[[:space:]]+[a-z_][A-Za-z0-9_]*[[:space:]]*\(" <<<"$body"
    return
  fi
  local re
  case $mode in
    prefix) re="(^|[^A-Za-z0-9_])fn[[:space:]]+$want[A-Za-z0-9_]*[[:space:]]*[\(<]" ;;
    *)      re="(^|[^A-Za-z0-9_])fn[[:space:]]+$want[[:space:]]*[\(<]" ;;
  esac
  local hits h start back
  hits=$(printf '%s\n' "$body" | grep -nE "$re" | cut -d: -f1)
  for h in $hits; do
    start=$(( h - 15 < 1 ? 1 : h - 15 ))
    back=$(printf '%s\n' "$body" | sed -n "${start},${h}p")
    if grep -qE '#\[[[:space:]]*(tokio::)?test(_case)?([^a-z_]|$)' <<<"$back"; then return 0; fi
  done
  return 1
}

check_pin() {
  local kind file line token mode
  while IFS="$US" read -r kind file line token mode; do
    [ -n "${token:-}" ] || continue
    if [ "$kind" = P ]; then
      NOTES_N[PIN]=$(( ${NOTES_N[PIN]:-0} + 1 ))
      NOTES+=("**PIN** \`$file:$line\` names \`$token\` in prose only (listed, not gated)")
      continue
    fi
    pin_resolves "$token" "${mode:-exact}" && continue
    case $mode in
      module) what="no test of any kind lives at that module path at $(git -C "$REPO" rev-parse --short "$HEAD_REF"): the filter matches nothing, so the leg runs no test and still reports ok" ;;
      prefix) what="no test whose name starts with that prefix lives at that module path at $(git -C "$REPO" rev-parse --short "$HEAD_REF") (renamed, moved or deleted): the filter matches nothing" ;;
      *)      what="no test fn answers to that path at $(git -C "$REPO" rev-parse --short "$HEAD_REF") (renamed, moved or deleted): the step that greps its own log for \`^test $token ... ok\$\` cannot pass" ;;
    esac
    finding PIN "$file" "$line" "the test path \`$token\` that CI names: $what"
  done < <(pin_tokens)
}

# ---- the range and the run ------------------------------------------------------------------------
BASE_DISPLAY="" HEAD_DISPLAY=""

# The base is the merge base of HEAD with the branch the event targets. No FETCH_HEAD: actions/checkout
# leaves it pointing at the ref it just fetched, which on a pull_request event is the PR's own merge
# commit, whose merge base with HEAD is HEAD — the step would then read an empty diff and PASS. An
# unresolvable base on a pull_request is a FAIL (the step cannot grade what it cannot see); on any other
# event there is nothing to compare against and the step says so.
resolve_range() {
  local cand b head_sha
  head_sha=$(git -C "$REPO" rev-parse "$HEAD_REF" 2>/dev/null) || return 1
  for cand in "${BASE:-}" "origin/${GUARD_BASE_REF:-${GITHUB_BASE_REF:-}}" origin/main; do
    [ -n "$cand" ] || continue
    git -C "$REPO" rev-parse -q --verify "$cand^{commit}" >/dev/null 2>&1 || continue
    b=$(git -C "$REPO" merge-base "$HEAD_REF" "$cand" 2>/dev/null) || continue
    [ -n "$b" ] || continue
    if [ "$b" = "$head_sha" ] && [ "${GITHUB_EVENT_NAME:-}" = pull_request ]; then
      echo "guard-mechanical: $cand is not behind HEAD (merge base is HEAD itself), so it cannot be this pull request's base" >&2
      continue
    fi
    BASE=$b
    return 0
  done
  BASE=""
  return 1
}

# The job summary (or stdout, so a local run sees the same table). GUARD_QUIET=1 sends it nowhere: the
# self-test reads stdout itself and does not want the table in the middle of its own output.
emit_summary() {
  local c to=${GITHUB_STEP_SUMMARY:-}
  [ -n "$to" ] || to=/dev/stdout
  [ "${GUARD_QUIET:-0}" = 1 ] && to=/dev/null
  {
    printf '## Guard (mechanical) `%s..%s`\n\n' "$BASE_DISPLAY" "$HEAD_DISPLAY"
    printf '| check | result | findings | listed |\n|---|---|---:|---:|\n'
    for c in H1 H2 H3 R2 RM PIN PGR; do
      printf '| %s | %s | %d | %d |\n' "$c" \
        "$( [ "${FAILS[$c]:-0}" != 0 ] && echo '**FAIL**' || echo ok )" \
        "${FAILS[$c]:-0}" "${NOTES_N[$c]:-0}"
    done
    if [ ${#REMOVED[@]} -gt 0 ]; then
      printf '\n### Removed assertions and refusals (%d) — not a failure: the honesty record accounts for them\n\n' "${#REMOVED[@]}"
      local r; for r in "${REMOVED[@]}"; do printf -- '- %s\n' "$r"; done
    fi
    if [ ${#NOTES[@]} -gt 0 ]; then
      printf '\n### Listed exceptions (%d)\n\n' "${#NOTES[@]}"
      local n; for n in "${NOTES[@]}"; do printf -- '- %s\n' "$n"; done
    fi
  } >>"$to" 2>/dev/null || true
}

run_checks() {
  REPO=${REPO:-$(git rev-parse --show-toplevel 2>/dev/null)}
  [ -n "$REPO" ] && [ -d "$REPO" ] || die "no repository: pass --repo or run inside a git checkout"
  git -C "$REPO" rev-parse --git-dir >/dev/null 2>&1 || die "$REPO is not a git repository"
  if ! resolve_range; then
    if [ "${GITHUB_EVENT_NAME:-}" = pull_request ] && [ "${GUARD_ALLOW_NO_RANGE:-0}" != 1 ]; then
      echo "::error title=guard mechanical::no base commit for this pull request: the step sees no diff, so it refuses to pass vacuously (fetch the base ref, or pass GUARD_BASE)"
      return 1
    fi
    echo "::notice title=guard mechanical::no base commit (event ${GITHUB_EVENT_NAME:-local}): nothing to check"
    return 0
  fi
  BASE_DISPLAY=$(git -C "$REPO" rev-parse --short "$BASE")
  HEAD_DISPLAY=$(git -C "$REPO" rev-parse --short "$HEAD_REF")
  # PIN is a property of HEAD alone (the CI files against the sources at HEAD), so it runs whatever
  # the diff is: a PR that renames a test in src/ and forgets ci.yml can have an empty src/tests diff
  # on the second commit and still be broken.
  check_pin
  RECORDS=$(diff_records "$BASE" "$HEAD_REF" src tests)
  if [ -z "$RECORDS" ]; then
    echo "::notice title=guard mechanical::\`$BASE_DISPLAY..$HEAD_DISPLAY\` adds and removes no src/ or tests/ line"
    finish
    return $?
  fi
  check_h1
  check_h2
  check_h3
  check_r2
  check_rm
  check_pgr
  finish
}

# the exit code and the job summary, shared by every way out of run_checks
finish() {
  local rc=0 f
  for f in ${FINDINGS[@]+"${FINDINGS[@]}"}; do rc=1; done
  if [ "$rc" = 0 ]; then
    echo "guard-mechanical: ok ($BASE_DISPLAY..$HEAD_DISPLAY, ${#NOTES[@]} listed, ${#REMOVED[@]} removed assertion(s))"
  else
    echo "guard-mechanical: FAIL (${#FINDINGS[@]} finding(s))" >&2
  fi
  emit_summary
  return $rc
}

# ---- the self-test --------------------------------------------------------------------------------
if [ "${1:-}" = --self-test ]; then
  # The fixtures build a throwaway git repo in a temp dir and run THIS script over a range of it, the
  # way CI does: no cargo, no servers, no network. Every check must be RED on its planted violation and
  # GREEN on a clean diff and on the definition's allowed exceptions (a check that is only ever red is
  # as useless as one that is only ever green, and the pair is what pins the VOCAB).
  GATE=$(cd "$(dirname "$0")" && pwd)/guard-mechanical.sh
  work=$(mktemp -d "${TMPDIR:-/tmp}/guard-mechanical-selftest.XXXXXX")
  trap 'rm -rf "$work"' EXIT
  export GIT_CONFIG_NOSYSTEM=1 GIT_AUTHOR_NAME=fixture GIT_AUTHOR_EMAIL=fixture@lazyview.invalid \
         GIT_COMMITTER_NAME=fixture GIT_COMMITTER_EMAIL=fixture@lazyview.invalid
  n_pass=0 n_fail=0

  # ---- the clean tree every case branches from ----------------------------------------------------
  FIX=$work/repo
  mkdir -p "$FIX/.github/workflows" "$FIX/scripts" "$FIX/src/pgsrc" "$FIX/src/target" "$FIX/src/dialect" "$FIX/tests"
  (
    cd "$FIX" || exit 1
    git init -q && git checkout -q -b base
    # the copy set, the PostgreSQL paths, the renderer and a non-renderer, and CI files whose every
    # pinned test path resolves at this head
    cat >src/lib.rs <<'EOF'
pub mod accumulate;
pub mod binlog;
pub mod dialect;
pub mod engine;
pub mod pgsrc;
pub mod render;
pub mod store;
EOF
    cat >src/engine.rs <<'EOF'
pub fn apply(rows: u64) -> u64 { rows * 2 }

pub fn guarded(n: u64) -> u64 {
    debug_assert!(n != 0, "the refusal a later PR removes");
    assert!(n < 1000, "an upper bound the fixture carries");
    n
}
EOF
    cat >src/binlog.rs <<'EOF'
pub fn decode(bytes: &[u8]) -> usize { bytes.len() }
EOF
    cat >src/store.rs <<'EOF'
use std::collections::HashMap;
pub struct Cache { by_rel: HashMap<u64, String> }
impl Cache {
    pub fn lookup(&self, rel: &u64) -> Option<&String> { self.by_rel.get(rel) }
}
EOF
    # a file a later case DELETES: an assertion for the removed-assertion record and an application
    # name for the case to prove that removals are never graded (only added lines are)
    cat >src/legacy.rs <<'EOF'
pub fn old_check(n: u64) -> u64 {
    assert!(n != 0, "the legacy refusal a later PR removes");
    let _legacy_label = "cataloginventory";
    n
}
EOF
    cat >src/render.rs <<'EOF'
pub fn where_clause(cols: &[String]) -> String { cols.join(", ") }
EOF
    cat >src/accumulate.rs <<'EOF'
// The renderer that owns the null-safe-equal and the row-IN shapes, as main's accumulate.rs does.
pub fn null_key(name: &str) -> String { format!("({name} <=> ?)") }
EOF
    cat >src/dialect/mod.rs <<'EOF'
pub mod postgres;
EOF
    cat >src/dialect/postgres.rs <<'EOF'
pub fn quote(name: &str) -> String { format!("\"{name}\"") }
EOF
    cat >src/pgsrc/mod.rs <<'EOF'
pub mod catalog;
pub mod transport;
EOF
    cat >src/pgsrc/catalog.rs <<'EOF'
pub struct Row { pub cols: Vec<String> }
impl Row {
    pub fn get<T>(&self, _i: usize) -> T { unimplemented!() }
    pub fn try_get<T>(&self, _i: usize) -> Result<T, ()> { Err(()) }
}
pub fn read(r: &Row) -> usize { r.cols.len() }
EOF
    cat >src/pgsrc/transport.rs <<'EOF'
pub fn parse(b: &[u8]) -> usize { b.len() }

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn the_fixture_test_runs() { assert_eq!(parse(&[0, 1]), 2); }
}
EOF
    cat >src/target/postgres.rs <<'EOF'
pub fn dsn_hint() -> &'static str { "host=127.0.0.1" }
EOF
    cat >tests/plain.rs <<'EOF'
#[test]
fn a_suite_test() { assert!(true); }
EOF
    cat >.github/workflows/ci.yml <<'EOF'
# the fixture's CI file: a step that names its tests by path and greps its own log for them
      - name: pgsrc tests
        run: |
          cargo test --lib -- --color never --exact \
            pgsrc::transport::tests::the_fixture_test_runs \
            2>&1 | tee log.txt
          for t in pgsrc::transport::tests::the_fixture_test_runs; do
            grep -q "^test $t ... ok$" log.txt || { echo "::error::$t did not run"; exit 1; }
          done
          echo "::error title=guard mechanical::cargo reported nothing at all"
EOF
    cat >scripts/ci-thing.sh <<'EOF'
#!/usr/bin/env bash
# a script CI runs, with a ci-cells-style table that names the fixture test by its module path
LEGS='
lib    pgsrc::transport::tests::the_fixture_test_runs    base
'
echo "$LEGS"
EOF
    cat >scripts/ci-noise.sh <<'EOF'
#!/usr/bin/env bash
# Prose that must NOT read as a test path: binlog::gtid_state and dedup::testkit are module paths a
# comment mentions, and the GitHub annotations below carry titles a naive grep would take for paths.
echo "::error title=test runner::no manifest at x: the run job did not get the artifact"
echo "::error title=coverage source mismatch::category unit: these binaries were built earlier"
echo "::warning title=one proof per commit::the run list for this head sha could not be read"
echo "::group::exclusive mysql84"
EOF
    git add -A && git -c commit.gpgsign=false commit -qm base
  ) || die "the fixture repo could not be built"
  FIXBASE=$(git -C "$FIX" rev-parse base)

  # ---- one setup function per case: each edits the working tree, the runner commits and runs the gate
  s_clean() {
    cat >>src/engine.rs <<'EOF'
pub fn batch(n: u64) -> u64 { n + 1 }
// A user report (magento cataloginventory_stock_row) drove this case; nothing here reads the name,
// the fact comes from the catalog.
pub fn product_of_dsn(dsn: &str) -> Option<&str> {
    // the `product` exception of S2: this is the database product, MySQL vs MariaDB
    if dsn.contains("mariadb") { Some("mariadb") } else { Some("mysql") }
}
EOF
    cat >>src/store.rs <<'EOF'
impl Cache {
    pub fn is_reserved(&self, name: &str) -> bool {
        name.starts_with("_lv_") || name.starts_with("_lazyview")
    }
    pub fn is_primary(&self, name: &str) -> bool { name == "PRIMARY" || name.ends_with("_pkey") }
    pub fn param_is(&self, k: &str) -> bool { k.eq_ignore_ascii_case("sslmode") }
    pub fn is_pg(&self, scheme: &str) -> bool { scheme.eq_ignore_ascii_case("postgres") }
    pub fn split_key(name: &str) -> impl Iterator<Item = &str> { name.split('_') }
}
EOF
    cat >>tests/plain.rs <<'EOF'
#[test]
fn a_fixture_asserts_a_sql_shape() {
    let f = format!("(((a), (b)) IN ((?,?),(?,?)) OR ((a) <=> ?))");
    let one = "SELECT id FROM (SELECT ? AS id) t";
    assert!(f.contains("IN (") && !one.is_empty());
}
EOF
  }
  s_row_safe_two_forms() {
    cat >>src/pgsrc/catalog.rs <<'EOF'
pub fn safe(r: &Row) -> Result<String, ()> {
    let one: String = r.try_get::<String>(0)?;
    let two: Option<String> = r.get(1);
    Ok(format!("{one}{}", two.unwrap_or_default()))
}
EOF
  }
  s_rm_assertions() {
    sed -i '/the refusal a later PR removes/d; /an upper bound the fixture carries/d' src/engine.rs
  }
  # src/legacy.rs exists in base (an assert! and an application name) and is deleted here; a binary is
  # added so the record stream is exercised on a file whose diff carries no lines at all
  s_deleted_file_and_binary() {
    git rm -q src/legacy.rs
    printf 'PK\000\001\002\003binary\000bytes' >src/blob.bin
    printf '\n' >>src/lib.rs
  }
  s_h1_table_name() {
    printf '%s\n' 'pub fn stock_table() -> &'"'"'static str { "cataloginventory_stock_item" }' >>src/engine.rs
  }
  s_h1_store_id() {
    printf '%s\n' 'pub fn scope(store_id: u64) -> bool { store_id == 0 }' >>src/engine.rs
  }
  s_h1_product_note() {
    printf '%s\n' 'pub fn product_name(p: u8) -> &'"'"'static str { if p == 0 { "mysql" } else { "mariadb" } }' >>src/engine.rs
  }
  s_h2_import() {
    printf '%s\n' 'use crate::engine::apply;' 'pub fn x(v: u64) -> u64 { apply(v) }' >>src/binlog.rs
  }
  s_h2_env() {
    printf '%s\n' 'pub fn flag() -> bool { std::env::var("LAZYVIEW_FENCE").is_ok() }' >>src/binlog.rs
  }
  s_h2_comment() {
    printf '%s\n' '/// (crate::engine::without_collate) recognizes a bound string by this prefix.' >>src/binlog.rs
  }
  s_h3_suffix() {
    printf '%s\n' 'pub fn is_sku(name: &str) -> bool { name.ends_with("_sku") }' >>src/engine.rs
  }
  s_h3_regex() {
    printf '%s\n' 'pub fn looks_link(table: &str) -> bool { table.contains("_link") }' >>src/engine.rs
  }
  s_h3_regex_new() {
    printf '%s\n' 'pub fn looks_link(table: &str) -> bool { regex::Regex::new("_link$").unwrap().is_match(table) }' >>src/engine.rs
  }
  s_h3_equality() {
    printf '%s\n' 'pub fn is_refused(name: &str) -> bool { name == "ft_17" }' >>src/engine.rs
  }
  s_h3_in_tests() {
    cat >>src/pgsrc/transport.rs <<'EOF'
#[cfg(test)]
mod more_tests {
    use super::*;
    #[test]
    fn a_fixture_names_its_column() {
        let name = "sku";
        assert!(name.ends_with("sku"));
    }
}
EOF
  }
  s_r2_nullsafe() {
    printf '%s\n' 'pub fn key_is(a: &str) -> String { format!("({a} <=> ?)") }' >>src/render.rs
  }
  s_r2_one_row() {
    printf '%s\n' 'pub fn params_sql() -> String { "SELECT id FROM (SELECT ? AS id) t".into() }' >>src/render.rs
  }
  s_r2_row_in_json() {
    printf '%s\n' 'pub fn rows_in() -> String { "((g), (doc)) IN ((?,CAST(? AS JSON)),(?,CAST(? AS JSON)))".into() }' >>src/render.rs
  }
  s_r2_in_renderer() {
    printf '%s\n' 'pub fn rows_in() -> String { "((g), (doc)) IN ((?,CAST(? AS JSON)),(?,CAST(? AS JSON))) OR ((g) <=> ?)".into() }' >>src/accumulate.rs
  }
  s_pin_missing() {
    sed -i 's/the_fixture_test_runs/no_such_test_moved_away/g' .github/workflows/ci.yml scripts/ci-thing.sh
  }
  s_pin_moved_out_of_module() {            # the #664 shape: the fn exists, its module path no longer does
    cat >src/pgsrc/transport.rs <<'EOF'
pub fn parse(b: &[u8]) -> usize { b.len() }

#[test]
fn the_fixture_test_runs() { assert_eq!(parse(&[0, 1]), 2); }

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn another_fixture_test() { assert_eq!(parse(&[]), 0); }
}
EOF
  }
  s_pin_prose() {
    printf '%s\n' '# and this comment mentions binlog::a_module_that_never_existed, which prose may do' >>.github/workflows/ci.yml
  }
  s_pin_filters_ok() {                     # ci-cells' LEGS takes FILTERS: a module and a name prefix
    printf '%s\n' 'lib    pgsrc::transport::tests::    base' 'lib    pgsrc::transport::tests::the_fixture_  base' >>scripts/ci-thing.sh
  }
  s_pin_filter_gone() {                    # a filter that matches nothing runs no test and stays green
    printf '%s\n' 'lib    pgsrc::transport::tests::gone_prefix_    base' >>scripts/ci-thing.sh
  }
  s_pgr_panics() {
    printf '%s\n' 'pub fn risky(r: &Row) -> i64 { r.get(0) }' >>src/pgsrc/catalog.rs
  }
  s_pgr_typed_panics() {
    printf '%s\n' 'pub fn risky(r: &Row) -> i64 { r.get::<_, i64>(0) }' >>src/pgsrc/catalog.rs
  }
  s_pgr_try_get() {
    printf '%s\n' 'pub fn safe(r: &Row) -> Result<i64, ()> { r.try_get::<i64>(0) }' >>src/pgsrc/catalog.rs
  }
  s_pgr_map() {
    printf '%s\n' 'pub fn params(p: &std::collections::HashMap<String, String>) -> Option<&String> { p.get("user") }' >>src/pgsrc/catalog.rs
  }
  s_nothing() { :; }

  # ---- the runners --------------------------------------------------------------------------------
  # expect <name> <want-rc> [must-contain | !must-not-contain ...] -- <setup function>
  expect() {
    local name=$1 want=$2; shift 2
    local -a wants=()
    while [ $# -gt 0 ] && [ "$1" != -- ]; do wants+=("$1"); shift; done
    [ "${1:-}" = -- ] && shift
    local setup=$1 out rc
    out=$(cd "$FIX" \
          && git checkout -q -B case base \
          && "$setup" \
          && git add -A && git -c commit.gpgsign=false commit -q --allow-empty -m "$name" \
          && GUARD_QUIET=0 GITHUB_EVENT_NAME=pull_request GITHUB_STEP_SUMMARY= \
             bash "$GATE" --repo "$FIX" "$FIXBASE" HEAD 2>&1)
    rc=$?
    if [ "$rc" != "$want" ]; then
      printf 'FAIL  %s: exit %s, wanted %s\n----\n%s\n----\n' "$name" "$rc" "$want" "$out"
      n_fail=$((n_fail + 1)); return
    fi
    local w neg hay
    for w in "${wants[@]}"; do
      neg=0; hay=$w
      case $w in '!'*) neg=1; hay=${w#!} ;; esac
      if [ "$neg" = 1 ]; then
        if grep -qF -- "$hay" <<<"$out"; then
          printf 'FAIL  %s: must NOT contain: %s\n----\n%s\n----\n' "$name" "$hay" "$out"
          n_fail=$((n_fail + 1)); return
        fi
      elif ! grep -qF -- "$hay" <<<"$out"; then
        printf 'FAIL  %s: missing: %s\n----\n%s\n----\n' "$name" "$hay" "$out"
        n_fail=$((n_fail + 1)); return
      fi
    done
    printf 'ok    %s\n' "$name"; n_pass=$((n_pass + 1))
  }
  # expect_env <name> <want-rc> <must-contain> -- <extra env assignments...>
  expect_env() {
    local name=$1 want=$2 want_out=$3; shift 3
    [ "${1:-}" = -- ] && shift
    local out rc
    out=$(cd "$FIX" && git checkout -q base && env GITHUB_EVENT_NAME=pull_request GITHUB_STEP_SUMMARY= \
            GUARD_QUIET=0 "$@" bash "$GATE" --repo "$FIX" 2>&1)
    rc=$?
    if [ "$rc" != "$want" ] || ! grep -qF -- "$want_out" <<<"$out"; then
      printf 'FAIL  %s: exit %s (wanted %s), output:\n%s\n' "$name" "$rc" "$want" "$out"
      n_fail=$((n_fail + 1)); return
    fi
    printf 'ok    %s\n' "$name"; n_pass=$((n_pass + 1))
  }

  # ---- GREEN: the clean diff, carrying the definitions exceptions
  expect "a clean diff (comment citation, product exception, VOCAB comparisons, fixtures)" 0 \
    'guard-mechanical: ok' '!guard H1' '!guard H2' '!guard H3' '!guard R2' '!guard PGR' '!guard PIN' \
    -- s_clean
  expect "the two safe spellings of a PostgreSQL row read" 0 'guard-mechanical: ok' '!guard PGR' -- s_row_safe_two_forms
  expect "a removed assertion is listed, never a failure" 0 \
    'Removed assertions and refusals' 'debug_assert!' 'src/engine.rs:4' '!guard RM' -- s_rm_assertions
  # a whole file going away, plus a binary the record stream must shrug off: what is deleted is
  # recorded (RM), never graded — grading a deletion against HEAD would read a file HEAD does not have
  expect "a deleted file and a binary: removals are recorded, never graded" 0 \
    'guard-mechanical: ok' 'Removed assertions and refusals' 'src/legacy.rs' '!guard H1' \
    -- s_deleted_file_and_binary
  # ---- RED / GREEN: H1
  expect "H1 red: an application table name in added code" 1 'guard H1:' 'cataloginventory' -- s_h1_table_name
  expect "H1 red: a store_id that selects behaviour" 1 'guard H1:' 'store_id' -- s_h1_store_id
  expect "H1 note: the definition's database-product exception" 0 'guard-mechanical: ok' '!guard H1' -- s_h1_product_note
  # ---- RED / GREEN: H2
  expect "H2 red: a copy-set file importing a service module" 1 'guard H2:' 'crate::engine' -- s_h2_import
  expect "H2 red: a copy-set file reading a LAZYVIEW_* variable" 1 'guard H2:' 'LAZYVIEW_' -- s_h2_env
  expect "H2 note: a service module named in a copy-set comment" 0 'guard-mechanical: ok' '!guard H2' -- s_h2_comment
  # ---- RED / GREEN: H3
  expect "H3 red: behaviour from a name suffix" 1 'guard H3:' 'ends_with' -- s_h3_suffix
  expect "H3 red: a substring of a name choosing behaviour" 1 'guard H3:' '_link' -- s_h3_regex
  expect "H3 red: a regex over a name" 1 'guard H3:' 'Regex::new' -- s_h3_regex_new
  expect "H3 red: a name equality outside the VOCAB" 1 'guard H3:' 'ft_17' -- s_h3_equality
  expect "H3 note: the same comparison inside a #[cfg(test)] module" 0 'guard-mechanical: ok' '!guard H3' -- s_h3_in_tests
  # ---- RED / GREEN: R2
  expect "R2 red: \`<=> ?\` built outside the renderer" 1 'guard R2:' '<=>' -- s_r2_nullsafe
  expect "R2 red: a ONE-row derived table of parameters" 1 'guard R2:' 'derived table' -- s_r2_one_row
  expect "R2 red: a multi-tuple row IN over a JSON key part" 1 'guard R2:' 'row IN' -- s_r2_row_in_json
  expect "R2 note: the same shapes in the module that owns them" 0 'guard-mechanical: ok' '!guard R2' -- s_r2_in_renderer
  # ---- RED / GREEN: PIN
  expect "PIN red: a pinned test path that no longer exists" 1 'guard PIN:' 'no_such_test_moved_away' -- s_pin_missing
  expect "PIN red: the test moved out of its module (the #664 shape)" 1 'guard PIN:' 'the_fixture_test_runs' -- s_pin_moved_out_of_module
  expect "PIN note: a path only prose names is listed" 0 'guard-mechanical: ok' '!guard PIN' -- s_pin_prose
  expect "PIN note: a module and a name-prefix filter that still match" 0 'guard-mechanical: ok' '!guard PIN' -- s_pin_filters_ok
  expect "PIN red: a filter that matches no test runs nothing and stays green" 1 'guard PIN:' 'gone_prefix_' -- s_pin_filter_gone
  # ---- RED / GREEN: PGR
  expect "PGR red: a row read that can panic" 1 'guard PGR:' 'src/pgsrc/catalog.rs:' -- s_pgr_panics
  expect "PGR red: the same read with an explicit type argument" 1 'guard PGR:' 'get::<_, i64>' -- s_pgr_typed_panics
  expect "PGR note: the same read through try_get" 0 'guard-mechanical: ok' '!guard PGR' -- s_pgr_try_get
  expect "PGR note: a map read in the same file is not a row read" 0 'guard-mechanical: ok' '!guard PGR' -- s_pgr_map
  # ---- the range itself
  expect "an empty diff is clean" 0 'adds and removes no src/' -- s_nothing
  expect_env "no base commit fails closed on a pull_request" 1 'no base commit' -- GUARD_BASE=refs/heads/no-such-base

  echo
  if [ "$n_fail" = 0 ]; then
    echo "guard-mechanical --self-test: PASS ($n_pass cases)"
    exit 0
  fi
  echo "guard-mechanical --self-test: FAIL ($n_fail failing of $((n_pass + n_fail)))"
  exit 1
fi

# ---- options --------------------------------------------------------------------------------------
while [ $# -gt 0 ]; do
  case $1 in
    --repo) REPO=${2:?--repo needs a directory}; shift 2 ;;
    -h | --help) sed -n '2,110p' "$0"; exit 0 ;;
    -*) die "unknown option $1 (see --help)" ;;
    *) if [ -z "$BASE" ]; then BASE=$1; elif [ "$HEAD_REF" = "${GUARD_HEAD:-HEAD}" ]; then HEAD_REF=$1; fi; shift ;;
  esac
done

run_checks
