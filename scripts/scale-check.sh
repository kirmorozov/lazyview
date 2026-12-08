#!/usr/bin/env bash
# The nightly report of the dedup core's per-unique-id cost (src/scale_check.rs, run by
# .github/workflows/nightly.yml's `scale` job): turns the check's `SCALE_CORE` lines into a table on
# the run's job summary and applies the nightly's ONE rule.
#
#   usage: scripts/scale-check.sh [--summary FILE] LOG
#
# LOG is the test's tee'd output. The check reports COUNTED work per unique id (the allocation count
# of #607's model: the same number on every runner) and wall time beside it as context, so the ONLY
# thing this script judges is the counted work: a shape's per-id count at n = 100k more than
# SCALE_MAX_RATIO (2) times its n = 1k value means work per id that grows with the window — a
# super-constant term — and gets a `::warning::` naming the step of the window that grew (`feed`,
# the read loop's per-item path, or `flush`, the generation's drain).
#
# ADVISORY by design: a super-constant term is a warning, never a red run, and no pull request runs
# this at all (the nightly and a manual run are its only triggers). What DOES fail here, as an
# `::error::`, is a report that cannot be trusted: no `SCALE_CORE` line at all (the test never ran),
# or a shape of `src/scale_check.rs`'s `all_cases()` missing (a case renamed or dropped, which would
# otherwise turn the nightly green over a report that quietly stopped measuring it).
#
# Keep the required shapes below in step with `all_cases()` in src/scale_check.rs: that list is the
# one the check measures, this one is the one the nightly requires, and the point of the pair is that
# they can disagree.
set -uo pipefail

summary=""
log=""
while [ $# -gt 0 ]; do
  case $1 in
    --summary) summary=${2:-}; shift 2;;
    -h|--help) sed -n '2,20p' "$0"; exit 0;;
    -*) echo "scale-check: unknown argument $1" >&2; exit 2;;
    *) log=$1; shift;;
  esac
done
[ -n "$log" ] || { echo "scale-check: usage: scripts/scale-check.sh [--summary FILE] LOG" >&2; exit 2; }
[ -f "$log" ] || { echo "::error::no scale check log at $log: the run step produced nothing to report" >&2; exit 1; }

# The shapes the nightly requires (key/n/views), and the two ends of each id sweep it compares.
REQUIRED="int/1000/1 int/10000/1 int/100000/1 tuple/1000/1 tuple/10000/1 tuple/100000/1 tuple/10000/10 tuple/10000/100"
SWEEPS="int tuple"
RATIO_MAX=${SCALE_MAX_RATIO:-2}

out=$(awk -v required="$REQUIRED" -v sweeps="$SWEEPS" -v rmax="$RATIO_MAX" -v logname="$log" '
  BEGIN { rc = 0 }
  # One `SCALE_CORE key=k n=N views=V ...` line per shape: the check'"'"'s own contract, one key=value
  # token each. Parsed by substring, because libtest can print the line behind the test name.
  {
    p = index($0, "SCALE_CORE ")
    if (p == 0) next
    delete val
    ntok = split(substr($0, p + 11), tk, " ")
    key = ""; n = ""; views = ""
    for (i = 1; i <= ntok; i++) {
      e = index(tk[i], "=")
      if (e < 2) continue
      k = substr(tk[i], 1, e - 1); v = substr(tk[i], e + 1)
      if (k == "key") key = v; else if (k == "n") n = v + 0; else if (k == "views") views = v + 0
      else val[k] = v + 0
    }
    if (key == "" || n == "" || views == "") { bad++; next }
    s = key "/" n "/" views
    if (s in seen) { next }
    seen[s] = 1; order[++shapes] = s
    feed[s]   = val["feed_allocs_per_id"]
    flush[s]  = val["flush_allocs_per_id"]
    total[s]  = val["total_allocs_per_id"]
    fns[s]    = val["feed_ns_per_id"]
    lns[s]    = val["flush_ns_per_id"]
    jobs[s]   = val["flush_jobs"]
    bts[s]    = val["pending_bytes_per_id"]
  }
  END {
    if (bad) printf "::error::%s: %d SCALE_CORE line(s) without a key/n/views shape: the report format changed\n", logname, bad
    if (!shapes) {
      printf "::error::%s holds no SCALE_CORE line: the nightly scale check never ran (the test renamed, filtered out of the run step, or the binary built without it)\n", logname
      rc = 1
    }
    missing = ""
    nreq = split(required, rq, " ")
    for (i = 1; i <= nreq; i++) if (!(rq[i] in seen)) missing = missing " " rq[i]
    if (missing != "") {
      printf "::error::the scale report is missing the shape(s)%s: src/scale_check.rs measures them, so a case was renamed or dropped and the table below no longer says what the nightly claims to watch\n", missing
      rc = 1
    }

    # The report: counted work first, wall time beside it as context.
    print "## Dedup core: work per unique id of one flush window"
    print ""
    print "In-process (`src/scale_check.rs`, median of the rounds). **Counted work** is the"
    print "allocations of the core'"'"'s own thread per unique id (#607'"'"'s counter model: the same"
    print "number on every runner), so the verdict below cannot depend on the machine; ns per id is"
    print "context only. A per-id count that grows with the window is a super-constant term."
    print ""
    printf "| key | n | views | counted work / id | feed / id | flush / id | feed ns / id | flush ns / id | flush jobs | pending bytes / id |\n"
    printf "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|\n"
    for (i = 1; i <= shapes; i++) {
      s = order[i]; split(s, a, "/")
      printf "| %s | %s | %s | %.2f | %.2f | %.2f | %.0f | %.0f | %d | %.0f |\n", \
        a[1], a[2], a[3], total[s], feed[s], flush[s], fns[s], lns[s], jobs[s], bts[s]
    }
    if (rc) exit rc

    # The one verdict: 100k over 2x the 1k of the same shape, per counted column.
    nsweep = split(sweeps, sk, " ")
    for (i = 1; i <= nsweep; i++) {
      lo = sk[i] "/1000/1"; hi = sk[i] "/100000/1"
      if (!(lo in seen) || !(hi in seen) || total[lo] <= 0) continue
      r = total[hi] / total[lo]
      if (r <= rmax) continue
      fr = (feed[lo] > 0) ? feed[hi] / feed[lo] : 0
      lr = (flush[lo] > 0) ? flush[hi] / flush[lo] : 0
      step = "feed and flush"
      if (fr > rmax && lr <= rmax) step = "feed"
      if (lr > rmax && fr <= rmax) step = "flush"
      warned++
      printf "::warning title=Nightly scale check::scale report: %s ids at n=100000 cost %.2f counted work per unique id, over %sx the n=1000 value %.2f — a super-constant term, and the step of the window that grew is %s (feed %.2f -> %.2f, %.1fx; flush %.2f -> %.2f, %.1fx). Wall context: %.0f -> %.0f ns per id.\n", \
        sk[i], total[hi], rmax, total[lo], step, feed[lo], feed[hi], fr, flush[lo], flush[hi], lr, fns[lo] + lns[lo], fns[hi] + lns[hi]
    }
    if (warned)
      printf "scale check: %d shape(s), %d id sweep(s) over the %sx bound: see the warning(s) above\n", shapes, warned, rmax
    else
      printf "scale check: %d shape(s), counted work per unique id at 100k within %sx of the 1k value in every sweep\n", shapes, rmax
    exit rc
  }
' "$log")
rc=$?

# The table goes to the job summary as well as the log; the run step's own echo keeps the log copy.
printf '%s\n' "$out"
if [ -n "$summary" ]; then printf '%s\n' "$out" >> "$summary"; fi
exit "$rc"
