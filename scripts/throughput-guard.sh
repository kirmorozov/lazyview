#!/usr/bin/env bash
# The regression half of the nightly throughput report. `throughput-check.sh` publishes a table and
# refuses to publish a run that cannot be trusted; it holds no rate and so cannot see a build that got
# slower. This script can: it compares every cell of the run's table against what the last green
# nightlies MEASURED for that cell, and a cell that lands below the band they measured reports a
# regression (the owner's ask of 2026-12-13: "make sure mysql-like does not get any degradation" while
# the PostgreSQL source work lands).
#
#   usage: scripts/throughput-guard.sh --cells FILE [--baseline FILE] [--legs LIST] [--min-nights N]
#                [--rounds N] [--psi-max PCT] [--verdict FILE] [--issue-body FILE] [--summary FILE]
#                [--remeasure-cmd CMD] [--check-script FILE] [--flavor NAME] [--leg source|pg]
#       scripts/throughput-guard.sh --make-baseline FILE... [--out FILE] [--keep-last N]
#       scripts/throughput-guard.sh --validate-baseline [FILE]
#       scripts/throughput-guard.sh --self-test
#
# A CELL is one (leg, flavor, shape) x one rate (`events_s` or `rows_s`) — the two columns
# tests/bench_throughput.rs publishes and the two that a slow build moves. The input is not this
# script's to invent: it is `throughput-check.sh --cells`, the machine-readable twin of the table the
# nightly already publishes, written only when that script found the run publishable. So the log is
# parsed once, the trust gate lives once (in that script), and what is left here is the judgement.
#
# THE BAND (why a number below it is evidence, and why one above it is not). Nothing here is a percentage
# somebody picked: every bound is measured out of the nights of that cell the committed file marks as green
# references - its K lines, the (leg, flavor, shape) x rate the nightly measured, per group of nights of
# the same runner type and the same recipe - and out of NOTHING ELSE. In band(), over that one kept set:
#
#   C  the median of the nightly medians          the centre the cell is expected near
#   F  the LOWEST median a green reference night of it published
#                                                the floor. Below it, the run is slower than anything this
#                                                cell has ever had a green nightly publish, which is the
#                                                only claim about the engine this data supports - and a
#                                                rate a green reference produced can never be a red, because
#                                                the floor is one of those rates. A night reject() excluded
#                                                is not a green reference: its number stays in the file as
#                                                what a contended host measured, and it moves no part of the
#                                                band. Measured on a55ae2b4, where the floor was the minimum
#                                                of every C line of the cell instead: the nights
#                                                1000/1100/900 plus one stranger at 420 gave a floor of 420
#                                                and a run at 500 - half the centre - printed "no confirmed
#                                                regression", exit 0. A guard that passes a halving fails
#                                                its one job, so the floor is the kept nights' minimum.
#   W  the median of the per-night minima         the watch line: not a red, a "look at this" warning
#   T  the widest relative spread of its nights   reported, and used for one thing only: a cell whose own
#                                                nights disagree by more than their own value (T >= 1) is
#                                                blind, because a red there would be indistinguishable
#                                                from the noise the cell itself measures
#
# Why the floor is a minimum and not centre-minus-spread: this nightly is measured on a shared four-core
# host, and the measured spread between nights of ONE build of ONE commit is 25-67% (the four nights of
# source/mysql97/simple events_s are 7318, 7611, 10082 and 13238 events/s). A band wide enough to contain
# that spread is a band a halved engine walks through - measured, before this rule was chosen, a 50% drop
# of a real nightly came in "not below the floor". Centre-minus-nothing is the other failure: the nightly
# of 2026-12-12 came in ~40% down on all 30 cell-metrics at once, a contended host rather than an engine
# change. So the centre is the robust median, the floor is the worst rate a green night of the cell ever
# published, and the two draws below decide which of the two it was.
#
# GREEN NIGHTS (the reference is measured from green nights only). A night that sits below the floor its
# OWN cell-mates derive is not a reference of green: it is that cell's version of 2026-12-12. reject()
# leaves it out of every statistic above - C, F, W and T all come from the kept set and nothing else (the
# old code took F over every C line, which is the loophole the paragraph above measures). Which nights a
# cell gates on are its K lines, so what was excluded is in the committed file and not in a script, and
# --validate-baseline checks both halves of that: it names every night the file excludes, and it asks
# reject() - with no K line in scope, the way --make-baseline asks it - whether the file's marks are still
# its answer, because a night the file keeps while reject() calls it a stranger drags the floor down to
# itself. A disagreement there is an ERROR (exit 4), never a warning that exits 0: the nightly gates on
# this committed file and not on this script, so a reject() change committed without --make-baseline
# would otherwise keep gating on the dragged floor its stale marks carry - the bug class above, back
# quietly. A cell is never silently un-gated by the exclusion either: if fewer than two green nights
# would be left, they are all kept, the band stays as wide as its data, and the guard says so.
#
# NOISE (a red is two independent draws, never one). A value below F is a CANDIDATE: the guard exits 3
# and names the shapes, and the same command run again with a second, independent draw of those shapes
# (LAZYVIEW_TEST_BENCH_SHAPES, same binary, same servers, new windows - see --remeasure-cmd) decides.
# Two draws below the same floor is a RED; a second draw back above it is noise, and says so. Without a
# re-measure available the candidate stays advisory-with-a-warning: a guard that reds on one draw of a
# metric whose own rounds disagree by a third is a guard people mute.
#
# NOT COMPARED (a guard that quietly stopped comparing is worse than no guard, the #717 lesson). Each of
# these makes the cell a `::warning title=Throughput guard blind::` naming what was not compared and
# why, never a green: the leg is outside --legs; the baseline holds fewer than --min-nights nights for
# it; the run's runner TYPE (os/arch/image/cores, from the cells file) differs from the band's; the
# comparability controls (rows, writers, reps, full_ms, pin, governor) differ; the round count differs;
# the runner was stalled during the window (PSI `some avg300` over --psi-max, or loadavg over the cpu
# count); no number could ever be red in that cell (T >= 1 or F <= 0); or the run measured no such
# value at all. The verdict file carries every one of them, so the report job can tell an owner
# "nothing moved" from "half the cells were never looked at".
#
# Exit codes: 0 nothing confirmed; 1 at least one cell RED; 2 usage; 3 a candidate needs the second
# draw; 4 it could not judge at all (no cells file, no baseline), or --validate-baseline refused the
# committed band (a bad number, too thin a history, or K marks that are no longer reject()'s answer) —
# said as `::error::`, because a guard that cannot judge must never look like a guard that found nothing.
set -uo pipefail

BASELINE=${LV_GUARD_BASELINE:-scripts/throughput-baseline.tsv}
CHECK=${LV_GUARD_CHECK:-scripts/throughput-check.sh}
LEGS="source pg"
MIN_NIGHTS=3
ROUNDS=3
PSI_MAX=25
KEEP_LAST=10
CELLS="" REM_CMD="" VERDICT="" ISSUE="" SUMMARY="" FLAVOR="" LEG="" XCELLS=""
MAKE_FILES=() OUT="" REPORT_DIR="" VALIDATE="" SELF=$(cd "$(dirname "$0")" && pwd)/$(basename "$0")
# the one issue label the report job owns: one label, the one open issue with it, commented on rather
# than recreated nightly (the shape soak.yml's `report` already uses for the same reason).
LABEL=throughput-regression
TITLE="Nightly throughput guard: a confirmed drop below the measured band"

usage() {
  # the header of this file is the rule, so --help is the header: a fixed line range silently stops
  # showing the paragraph someone needed as the header grows (and the rule is what a caller reads)
  awk 'NR == 1 { next } /^#/ { print; next } { exit }' "$0" >&2
}

# ---- the band and the verdict ----------------------------------------------------------------------------
# One awk program, one flat layout, three modes (compare, --validate-baseline, and the fixtures of
# --self-test). The lines it reads are the ones throughput-check.sh writes, each prefixed by which file
# it came from:
#
#   B|M <night> <key> <value>      baseline meta of one night of one flavor
#   B|C <night> <leg> <flavor> <shape> <metric> <median> <min> <max> <rounds>
#   R|...                          the same, from the run being judged
#   X|...                          the same, from the second independent draw (the re-measure)
#
# Tabs, not whitespace: the values carry spaces (the controls string, the PSI line) and they are compared
# as written, so a parser that folded them would be comparing something nobody measured.
AWK_BAND='
BEGIN { FS = "\t" }
function isnum(v) { return v ~ /^-?[0-9]+([.][0-9]+)?([eE][-+]?[0-9]+)?$/ }
# The median of a[1..n], sorted in place (a cell holds a handful of nights, so an insertion sort is the
# whole cost, and mawk has no sort to lean on).
function med(a, n,   i, j, t) {
  if (n < 1) return 0
  for (i = 2; i <= n; i++) { t = a[i]; j = i - 1
    while (j >= 1 && a[j] + 0 > t + 0) { a[j + 1] = a[j]; j-- }
    a[j + 1] = t }
  return n % 2 ? a[(n + 1) / 2] + 0 : (a[n / 2] + a[n / 2 + 1]) / 2
}
function inlegs(leg,   i, n, a) { n = split(legs, a, /[ ,]+/); for (i = 1; i <= n; i++) if (a[i] == leg) return 1; return 0 }
# The worst `avg300` in a PSI line: the 5-minute figure, not the 10-second one, because the window being
# judged ended minutes before anyone read /proc/pressure. A runner that has been stalling for five
# minutes is a runner whose rates mean nothing, whatever the last ten seconds looked like.
function pmax(s,   mx, p) {
  mx = -1
  while (match(s, /avg300=[0-9.]+/)) {
    p = substr(s, RSTART + 8, RLENGTH - 8) + 0
    if (p > mx) mx = p
    s = substr(s, RSTART + RLENGTH)
  }
  return mx
}
function cellname(leg, flv, sh, mt) { return leg "/" flv "/" sh " " mt }
function fmt(v) { return isnum(v) ? sprintf("%g", v + 0) : (v == "" ? "none" : v) }
# The machine and the recipe of one night of a cell, looked up when asked rather than when seen: a
# committed band is a sorted file, and its C lines can (and do) arrive before the M lines that describe
# them.
function bmeta(g, k) { return mm["B" SUBSEP gnightB[g] SUBSEP k] }
function rmeta(g, k) { return mm["R" SUBSEP gnightR[g] SUBSEP k] }
# The blind side of the verdict: a cell nobody compared is never a green cell, so it is counted, warned
# about, and written into the verdict file for the report job to show an owner.
function blind(leg, flv, sh, mt, why,   k) {
  k = cellname(leg, flv, sh, mt)
  if (k in blindered) return
  blindered[k] = 1; blindn++
  printf "::warning title=Throughput guard blind::%s: %s\n", k, why
  if (verdict_file != "") printf "blind_cell=%s: %s\n", k, why > verdict_file
}
function vwarn(nm, why) {
  printf "  warn: %s: %s\n", nm, why
}
function verr(nm, why) {
  printf "::error title=Throughput baseline::%s: %s\n", nm, why
  verrs++
}
# The band of one cell, measured over the nights of it the committed file says are green references (the
# K lines; see reject()) AND OVER NOTHING ELSE: centre, floor, spread and watch line all come from that
# one kept set, so a night the cell excludes moves no part of its band. That is the false-alarm rule with
# its one loophole shut: the review lv-super ran on 2026-12-14 measured the floor being taken over every C line
# of the cell, which let one contended night define what "slower than anything this cell has published"
# means and so decide for itself what a red is. Pass the name of one night to leave it out, which is how
# reject() and --validate-baseline ask whether a night is a stranger in the cell that claims it. ignoreK
# asks that question the way --make-baseline does, before any K line exists (a committed file must never
# vouch for its own exclusions). Returns 0 when nothing is left to measure a band from; otherwise fills
# bj (the nights it gated on), bn (nights measured at all: the history --min-nights counts), bc (centre),
# bt (spread), bf (floor), bw (watch), br (rounds).
function band(kk, skip,   i, n, m, l, h, r, mn, mx, wn, d, al) {
  n = 0; mn = 0; mx = 0; wn = 0; al = 0
  for (i = 1; i <= nN; i++) {
    if (NL[i] == skip || !((kk SUBSEP NL[i]) in bmed)) continue
    al++                                    # its history: measured at all, kept or excluded
    if (!ignoreK && hasK[kk] && !((kk SUBSEP NL[i]) in keptn)) continue
    d = bmed[kk SUBSEP NL[i]] + 0
    n++; m[n] = d; l[n] = blo[kk SUBSEP NL[i]]
    h[n] = bhi[kk SUBSEP NL[i]]; r[n] = brnd[kk SUBSEP NL[i]]
    if (n == 1 || m[n] < mn) mn = m[n]
    if (n == 1 || m[n] > mx) mx = m[n]
    if (m[n] > 0) { d = (h[n] - l[n]) / m[n]; if (d > wn) wn = d }
  }
  bj = n; bn = al
  if (n < 1) return 0
  bc = med(m, n); br = int(med(r, n) + 0.5)
  bt = (bc > 0 ? (mx - mn) / bc : 1); if (wn > bt) bt = wn
  # The floor is the LOWEST median the green references of the cell have ever published: the kept set, the same
  # nights the centre above is the median of, so an excluded night moves neither. It used to be the minimum
  # of EVERY C line of the cell - "including the nights left out of the centre, because a rate a green
  # nightly produced is never a red" - and the review lv-super ran measured what that cost: a cell of
  # 1000/1100/900 plus one contended night at 420 has a floor of 420, and a run at 500, half the centre,
  # printed "no confirmed regression". A rate a GREEN nightly produced is still never a red, which is what
  # a minimum (and not centre-minus-spread) is for; a night reject() left out is not a green reference, so
  # its number stays in the file as what a contended host measures and is never a bound. Nothing chosen is
  # in it: no percentage, no sigma multiple, no ratchet a human can tune down. What it costs, measured: the
  # nights of source/mysql97/simple events_s run 7318 to 13238 for one build of one commit, so the centre
  # is the median (the robust half), the floor the worst green reference (the safe half), and the two-draw
  # rule in the header is what turns "below every green night" into a red. reject() keeps a contended night
  # out of the band entirely, so one bad host cannot drag the reference down with it, and the band tightens
  # by itself as green nights arrive.
  bf = mn
  bw = med(l, n)
  return 1
}
# A night the rest of its own cell calls a stranger goes out of the band of that cell - out of all of it,
# floor included. It is a measured fact that the nightly of 2026-12-12 ran ~40% down on every cell at once
# (a contended host, loadavg calm, no PSI in the artifact to say otherwise), and a band that carries such a
# night is so wide that a real halving of the engine walks through it: measured on the committed band, with
# the stranger kept, the floor of source/mysql97/simple events_s sat at 42% of the centre, and a 50% drop
# was "not below the floor". A green baseline is a reference of GREEN nights, so a night is judged against
# the others: below the floor they derive (with the spread they measure allowed to it), it is not one of
# them. No constant in it - the floor it is judged by is the one its cell-mates measure. And a cell is never
# silently un-gated by the exclusion: if too few nights would be left to gate anything, they are all kept,
# the band stays wide, and `wide` says so. --validate-baseline checks that the committed K lines are
# exactly the answer of this function (--make-baseline writes them from it), because the file, not this
# function, is what the nightly gates on.
function reject(kk,   j, kept) {
  if (kk in didrej) return
  didrej[kk] = 1; kept = 0
  for (j = 1; j <= nN; j++) {
    if (!((kk SUBSEP NL[j]) in bmed)) continue
    if (!band(kk, NL[j]) || bj < 2) continue
    if (bf > 0 && bmed[kk SUBSEP NL[j]] + 0 < bf * (1 - bt)) excl[kk SUBSEP NL[j]] = 1
    else kept++
  }
  if (kept < 2) {
    # two nights is the least a band can be measured from: one night gives a floor of exactly its own
    # median, and the first dip of any size would be a red. If even two cannot be had, keep them all: the
    # band stays as wide as its data and `wide` says so, which is honest, rather than silently un-gating.
    for (j = 1; j <= nN; j++) delete excl[kk SUBSEP NL[j]]
    wide[kk] = 1
  }
}
# (the history a cell has ever measured - what --min-nights counts - is the `bn` of band(), so there is no
# second count of it to drift out of agreement with the band a nightly is actually gated by)
{
  tag = $1; kind = $2; night = $3
  if (kind == "M") {
    mm[tag SUBSEP night SUBSEP $4] = $5
    if (tag == "B" && !(night in bnight)) { bnight[night] = 1; NL[++nN] = night }
    next
  }
  # the nights a cell actually gates on, written by --make-baseline after it excluded the stranger nights
  # of that cell: the committed file says which of its measured nights are the green reference, so the
  # band a nightly is judged by is the band that was reviewed in the diff.
  if (kind == "K") {
    kk = $4 SUBSEP $5 SUBSEP $6 SUBSEP $7
    keptn[kk SUBSEP night] = 1; hasK[kk] = 1
    next
  }
  if (kind != "C") next
  leg = tolower($4); flv = $5; sh = $6; mt = $7
  if (leg == "pgtarget") leg = "pg"
  kk = leg SUBSEP flv SUBSEP sh SUBSEP mt
  g = leg SUBSEP flv
  if (tag == "B") {
    bmed[kk SUBSEP night] = $8 + 0; blo[kk SUBSEP night] = $9 + 0
    bhi[kk SUBSEP night] = $10 + 0; brnd[kk SUBSEP night] = $11 + 0
    if (!(kk in bseen)) { bseen[kk] = 1; bkey[++bk] = kk }
    bleg[kk] = leg; bflv[kk] = flv; bsh[kk] = sh; bmt[kk] = mt
    if (!(g in gnightB)) gnightB[g] = night
    next
  }
  if (tag == "R") {
    if (!(kk in rseen)) { rseen[kk] = 1; rkey[++rn] = kk }
    rmed[kk] = $8 + 0; rnd[kk] = $11 + 0
    rleg[kk] = leg; rflv[kk] = flv; rsh[kk] = sh; rmt[kk] = mt; rg[kk] = g
    if (!(g in gnightR)) gnightR[g] = night
    if (firstg == "") firstg = g
    next
  }
  if (tag == "X") { xseen[kk] = 1; xmed[kk] = $8 + 0; next }
}
END {
  # the build the band was measured from: the newest night of it (a night id carries the run number, and
  # a nightly run number grows), because "the commits since the baseline" is what an owner reads first.
  for (i = 1; i <= nN; i++) {
    d = NL[i]; gsub(/[^0-9]/, "", d)
    if (d + 0 > newestd + 0 && mm["B" SUBSEP NL[i] SUBSEP "sha"] != "") { newestd = d + 0; newsha = mm["B" SUBSEP NL[i] SUBSEP "sha"] }
  }
  if (bk == 0) {
    printf "::error::throughput guard: the baseline holds no cell at all, so no rate can be red and nothing is gated. Regenerate it with --make-baseline from green nights\n"
    exit 4
  }
  if (!validate && !making && rn == 0) {
    printf "::error::throughput guard: the run published no cells (throughput-check.sh writes them only for a run it trusts), so this nightly has NO throughput verdict: read its check step\n"
    if (verdict_file != "") { printf "state=NOT_JUDGED\nred=0\ngated=0\ncandidate=0\nblind=0\nremeasure_shapes=\n" > verdict_file; close(verdict_file) }
    exit 4
  }

  # --validate-baseline: the committed file is the one thing that can stop gating anything without a
  # single test failing, so every way it could do that is an error here - the K marks included, because
  # marks that are no longer what reject() decides gate on the floor the OLD reject() measured. What stays
  # a warning with a name is a night the file EXCLUDES the way reject() excludes it: outside the band its
  # own cell-mates derive, which is the file honestly saying what it keeps out and why.
  # --make-baseline: the exclusions are decided here, in the same code that gates on them, and recorded in
  # the file as K lines, so the band a nightly is judged by is exactly the band a person reviewed.
  if (making) {
    for (i = 1; i <= bk; i++) {
      kk = bkey[i]
      reject(kk)
      if (wide[kk]) printf("  warn: %s/%s/%s %s keeps every night it holds: excluding the strangers of it" \
        " would leave fewer than two green nights to measure a band from, so its band stays as wide as its data\n", \
        bleg[kk], bflv[kk], bsh[kk], bmt[kk]) > "/dev/stderr"
      for (j = 1; j <= nN; j++)
        if (((kk SUBSEP NL[j]) in bmed) && !((kk SUBSEP NL[j]) in excl))
          printf "K\t%s\t%s\t%s\t%s\t%s\n", NL[j], bleg[kk], bflv[kk], bsh[kk], bmt[kk]
    }
    exit 0
  }
  if (validate) {
    for (i = 1; i <= bk; i++) {
      kk = bkey[i]
      nm = cellname(bleg[kk], bflv[kk], bsh[kk], bmt[kk])
      for (j = 1; j <= nN; j++) {
        if (!((kk SUBSEP NL[j]) in bmed)) continue
        v1 = bmed[kk SUBSEP NL[j]]; v2 = blo[kk SUBSEP NL[j]]
        v3 = bhi[kk SUBSEP NL[j]]; v4 = brnd[kk SUBSEP NL[j]]
        if (!isnum(v1) || !isnum(v2) || !isnum(v3) || !isnum(v4)) { verr(nm " @" NL[j], "a number is not a number (median=" v1 " min=" v2 " max=" v3 " rounds=" v4 ")"); continue }
        if (v1 + 0 <= 0) { verr(nm " @" NL[j], "the median is not a positive rate: nothing flowed, so this cell measures nothing"); continue }
        if (v2 + 0 > v1 + 0 || v3 + 0 < v1 + 0) { verr(nm " @" NL[j], "min..max does not contain the median (" v2 " .. " v3 " around " v1 ")"); continue }
        if (v4 + 0 < 1) { verr(nm " @" NL[j], "no measured round: a median of nothing is not a band"); continue }
      }
      if (!band(kk, "")) { verr(nm, "no night of it can be measured a band from"); continue }
      if (bn < min_nights) { verr(nm, "only " bn " night(s) in the band and --min-nights is " min_nights ": two nights give a centre but no shape, so the floor is the space between them"); continue }
      if (bj < 2) { verr(nm, "fewer than two of its " bn " night(s) are a green reference: every floor is measured against the others, and if the others are all strangers there is no band here, only noise"); continue }
      # The committed K lines ARE the band the nightly gates on, so they have to say exactly what reject()
      # decides. It is asked the way --make-baseline asks it - with no K line in scope, because the file
      # cannot be allowed to vouch for its own exclusions - and every disagreement is an ERROR naming the
      # cell and the night, never a warn that exits 0: the nightly gates on this file, so a band whose
      # marks are stale keeps gating on the band the OLD reject() wrote, and the only fix (regenerate) is
      # not optional. A cell with no K line at all is that failure in full: its band would be every night
      # it holds, the strangers of it included - the pre-K file, the dragged-floor bug class itself. The
      # dangerous direction is the file keeping a night reject() calls a stranger: that night is then the
      # floor of the cell, so a contended host decides for itself what a red is (measured on a55ae2b4: the
      # nights 1000/1100/900 plus a stranger at 420 all marked green, and a run at half the centre printed
      # "no confirmed regression" against a floor of 420). The other direction (an exclusion reject() no
      # longer makes) cannot drag a floor down, but it is still not the band the generator writes, so the
      # file is refused for it too.
      ignoreK = 1; reject(kk); ignoreK = 0
      cstale = 0
      if (!hasK[kk]) {
        verr(nm, "the committed file holds no K line for it, so its band is every night it holds, the strangers of it included: regenerate the file with --make-baseline")
        cstale = 1
      } else for (j = 1; j <= nN; j++) {
        if (!((kk SUBSEP NL[j]) in bmed)) continue
        want = ((kk SUBSEP NL[j]) in excl) ? "excluded" : "kept"
        got = ((kk SUBSEP NL[j]) in keptn) ? "kept" : "excluded"
        if (want == got) continue
        verr(nm, NL[j] " is marked " got " by the committed file while reject() decides it is " want ": the band of this cell is what its K lines say, so regenerate the file with --make-baseline")
        cstale = 1
      }
      if (cstale) stalecells++
      band(kk, "")                      # the globals again: what follows is about the committed band, not
                                        # about the leave-one-out band reject() measured on its last night
      if (bt >= 1 || bf <= 0 || bc <= 0) { unusable++; vwarn(nm, "no number can be red in this cell (centre " fmt(bc) ", spread " sprintf("%.0f%%", bt * 100) ", floor " fmt(bf) "): its own nights are that far apart, so it gates nothing and is reported blind every nightly until more green nights come in"); continue }
      usable++
      # One honest note about the FILE (not about any run): an excluded night says why the file excludes
      # it. Note what there is NO note for: the lowest green reference of a cell is, by the definition of a
      # floor, always the own rate of some night, and the check that used to fire there ("the band holds a
      # rate no green night can be red against - run --make-baseline") was wrong twice over: regenerating
      # the file changes nothing, and the rate is the floor precisely because a green night published it.
      # The K line of that night in the file is where that fact belongs.
      for (j = 1; j <= nN; j++) {
        if (!((kk SUBSEP NL[j]) in bmed)) continue
        if (hasK[kk] && !((kk SUBSEP NL[j]) in keptn)) {
          band(kk, NL[j])
          if (bj >= 2)
            printf "  warn: %s @ %s is not a green reference: it sits below the floor (%s) its own cell-mates derive, so the band of this cell excludes it (its number stays in the file as what a contended night measures, and it moves no part of the band)\n", nm, NL[j], fmt(bf)
        }
      }
    }
    # The stale-marks summary BEFORE the error exit: a band whose marks are stale is an error now, and
    # whoever reads it still has to be told, in one line, which file to regenerate and with what.
    if (stalecells) printf "throughput guard: %d cell-metric(s) of this file do not mark their nights the way reject() decides them: the band they gate on is not the band the generator would write - run --make-baseline\n", stalecells
    if (verrs) { printf "throughput guard: %d error(s) in the baseline - it would gate nothing, or gate the wrong thing\n", verrs; exit 4 }
    printf "throughput guard: the baseline holds %d cell-metric(s) over %d night(s): %d able to go red, %d reported blind because their own nights are too far apart\n", bk, nN, usable, unusable
    exit 0
  }

  # The judgement, one cell-metric at a time. The order is the order of "may I compare this at all":
  # every reason not to is a warning that names the cell, never a silent pass.
  for (i = 1; i <= rn; i++) {
    kk = rkey[i]; g = rg[kk]
    leg = rleg[kk]; flv = rflv[kk]; sh = rsh[kk]; mt = rmt[kk]
    if (!(kk in bseen)) { blind(leg, flv, sh, mt, "the committed baseline holds no such cell: a new shape, flavor or leg has no measured band yet and needs green nights of its own before it can be judged"); continue }
    if (!inlegs(leg)) { blind(leg, flv, sh, mt, "the " leg " leg is not in --legs (" legs "), so nothing here is gated against it"); continue }
    if (!band(kk, "")) { blind(leg, flv, sh, mt, "the baseline holds no reading for it"); continue }
    if (bn < min_nights) { blind(leg, flv, sh, mt, "the band holds only " bn " measured night(s) of it and --min-nights is " min_nights ": a band of two nights is the space between them, and a gate with no headroom is not a gate"); continue }
    if (bj < 2) { blind(leg, flv, sh, mt, "fewer than two of its " bn " night(s) are a green reference: the rest sit below the floor their cell-mates derive, and rates of a contended host are not a reference to gate against"); continue }
    if (rmeta(g, "type") == "" || bmeta(g, "type") == "") { blind(leg, flv, sh, mt, "neither this run nor the band names the machine its rates were taken on: a rate without its machine is an anecdote, not a comparison"); continue }
    if (rmeta(g, "type") != bmeta(g, "type")) { blind(leg, flv, sh, mt, "the runner type differs (this run " rmeta(g, "type") ", the band " bmeta(g, "type") "): numbers taken on another machine class are not these numbers"); continue }
    if (rmeta(g, "controls") != bmeta(g, "controls")) { blind(leg, flv, sh, mt, "the recipe differs (this run " rmeta(g, "controls") ", the band " bmeta(g, "controls") "): another row budget or writer count measures another thing"); continue }
    pm = pmax(rmeta(g, "psi"))
    if (pm > psi_max) { blind(leg, flv, sh, mt, "the runner was stalled during the window (PSI some avg300 up to " fmt(pm) "%, over the bound " psi_max "%): a starved runner is not a slower engine"); continue }
    if (rmeta(g, "loadavg") != "" && rmeta(g, "ncpu") != "" && rmeta(g, "loadavg") + 0 > rmeta(g, "ncpu") + 0) { blind(leg, flv, sh, mt, "the runner had loadavg " rmeta(g, "loadavg") " over " rmeta(g, "ncpu") " cpus when the window started: these rates are as the shared host allowed them, not as the engine allows them"); continue }
    if (rnd[kk] != br) { blind(leg, flv, sh, mt, "this run measured " rnd[kk] " round(s) where the band has " br ": a median over a different number of windows is a different statistic"); continue }
    if (bt >= 1 || bf <= 0 || bc <= 0) { blind(leg, flv, sh, mt, "no number can be red in this cell (centre " fmt(bc) ", spread " sprintf("%.0f%%", bt * 100) "): its own nights are too far apart for it to gate anything"); continue }
    gated++
    v = rmed[kk]
    if (v < bf) {
      why = fmt(v) " against a floor of " fmt(bf) " (centre " fmt(bc) ", spread " sprintf("%.0f%%", bt * 100) " over " bj " night(s), " br " rounds each)"
      if (havex == 1 && (kk in xseen)) {
        if (xmed[kk] < bf) {
          redn++
          printf "::error title=Throughput regression::%s: %s, and the independent re-measure of the same night came back at " fmt(xmed[kk]) " - below the same floor, so this is not one unlucky draw\n", cellname(leg, flv, sh, mt), why
          redbody = redbody "  * `" cellname(leg, flv, sh, mt) "`: measured " fmt(v) ", floor " fmt(bf) ", centre " fmt(bc) ", spread " sprintf("%.0f%%", bt * 100) ", nights " bj ", re-measure " fmt(xmed[kk]) "\n"
        } else {
          printf "::warning title=Throughput guard noise::%s: %s, but the independent re-measure came back at " fmt(xmed[kk]) " - back above the floor, so the night says nothing about the build\n", cellname(leg, flv, sh, mt), why
        }
      } else if (havex == 1) {
        printf "::warning title=Throughput guard noise::%s: %s, but the re-measure never measured it: no second draw, no red\n", cellname(leg, flv, sh, mt), why
      } else {
        cand++
        if (!(sh in candsh)) { candsh[sh] = 1; candlist = candlist (candlist == "" ? "" : ",") sh }
        printf "::warning title=Throughput guard candidate::%s: %s - one draw is not a regression, so nothing is red until an independent re-measure of " sh " agrees\n", cellname(leg, flv, sh, mt), why
      }
      continue
    }
    if (v < bw) printf "::warning title=Throughput guard watch::%s: %s is under the median of the per-night minima (" fmt(bw) ") though still above the floor (" fmt(bf) ") - not a regression, a thing to keep an eye on\n", cellname(leg, flv, sh, mt), fmt(v)
  }

  # A cell that stopped being measured is not a cell that held steady: the band gets a say too. Only
  # about the groups this run was the report for — the nightly measures one flavor per matrix job, and a
  # guard that called the cells of the other legs missing every single night would teach everyone to
  # ignore it.
  for (i = 1; i <= bk; i++) {
    kk = bkey[i]
    if (kk in rseen || !inlegs(bleg[kk])) continue
    if (!((bleg[kk] SUBSEP bflv[kk]) in gnightR)) continue
    if (!band(kk, "") || bj < min_nights) continue
    blind(bleg[kk], bflv[kk], bsh[kk], bmt[kk], "the run measured no value for it at all: a cell that stopped being measured is not a cell that held steady")
  }

  state = (redn > 0 ? "RED" : (cand > 0 && havex != 1 ? "NEEDS_REMEASURE" : "GREEN"))
  if (verdict_file != "") {
    printf "state=%s\nred=%d\ngated=%d\ncandidate=%d\nblind=%d\n", state, redn, gated, cand, blindn > verdict_file
    printf "remeasure_shapes=%s\nbaseline_sha=%s\nrunner=%s\npsi=%s\nloadavg=%s\n", candlist, (newsha == "" ? "unknown" : newsha), rmeta(firstg, "type"), rmeta(firstg, "psi"), rmeta(firstg, "loadavg") >> verdict_file
    close(verdict_file)
  }
  if (summary_file != "") {
    printf "### Throughput guard (legs %s)\n\n", (legs == "" ? "none" : legs) >> summary_file
    printf "%d cell-metric(s) compared against the measured band, %d blind, %d confirmed regression(s), %d waiting for a re-measure.\n\n", gated, blindn, redn, cand >> summary_file
    close(summary_file)
  }
  if (redn > 0) {
    if (issue_file != "") {
      printf "## Throughput below the measured band (legs %s)\n\n", (legs == "" ? "all" : legs) > issue_file
      printf "The guard found these cells outside everything the last green nightlies of this runner type\n" >> issue_file
      printf "published, and an independent re-measure of the same night put each one below the same floor\n" >> issue_file
      printf "again. The band is `scripts/throughput-baseline.tsv`; the rule is the header of\n" >> issue_file
      printf "`scripts/throughput-guard.sh`.\n\n" >> issue_file
      printf "* Runner type `%s`; PSI `%s`; loadavg when the window started `%s`.\n", rmeta(firstg, "type"), rmeta(firstg, "psi"), rmeta(firstg, "loadavg") >> issue_file
      printf "* Build measured `%s`; the newest night of the band is `%s` - the commits between them are what changed.\n\n", rmeta(firstg, "sha"), newsha >> issue_file
      printf "* Cells: " >> issue_file
      printf "%s", redbody >> issue_file
      close(issue_file)
    }
    printf "throughput guard: %d cell-metric(s) RED (%d compared, %d blind) - the issue body is written\n", redn, gated, blindn
    exit 1
  }
  if (cand > 0 && havex != 1) {
    printf "throughput guard: %d candidate(s) below the floor (%d compared, %d blind) - re-measure [%s] before believing any of it\n", cand, gated, blindn, candlist
    exit 3
  }
  printf "throughput guard: no confirmed regression - %d cell-metric(s) compared against the measured band, %d reported blind\n", gated, blindn
  exit 0
}
'

# ---- the three things it does --------------------------------------------------------------------------
# Every one of them reads the same tagged flat file: the baseline as B, the run as R, the re-measure as
# X. Nothing else is a source of numbers here, which is the point — parsing and trust are
# throughput-check.sh's, and this script only ever reads one layout.

flat_of() { # writes the tagged union of the files it was given
  awk '{ print "B\t" $0 }' "$BASELINE"
  awk '{ print "R\t" $0 }' "$CELLS"
  [ -n "$XCELLS" ] && awk '{ print "X\t" $0 }' "$XCELLS"
}

judge() { # <havex> -> the awk's exit code, having written --verdict/--issue-body/--summary
  local flat rc
  flat=$(mktemp "${TMPDIR:-/tmp}/tput-guard.XXXXXX") || return 2
  flat_of > "$flat"
  awk -v legs="$LEGS" -v min_nights="$MIN_NIGHTS" -v psi_max="$PSI_MAX" -v havex="$1" -v validate=0 \
      -v verdict_file="$VERDICT" -v issue_file="$ISSUE" -v summary_file="$SUMMARY" \
      "$AWK_BAND" "$flat"
  rc=$?
  rm -f "$flat"
  return $rc
}

mode_compare() {
  [ -n "$CELLS" ] || { echo "throughput-guard: --cells is required (scripts/throughput-check.sh --cells writes it)" >&2; usage; return 2; }
  [ -s "$CELLS" ] || { echo "::error::$CELLS is missing or empty: the check step published no cells. It refuses to publish a run it cannot trust, and this guard will not judge one either — read that step" >&2; return 4; }
  [ -s "$BASELINE" ] || { echo "::error::the band $BASELINE is missing or empty: no rate can be red without it (regenerate it with --make-baseline from green nights)" >&2; return 4; }

  judge 0
  local rc=$? shapes x
  [ $rc = 3 ] || return $rc

  # A candidate is not a finding. The measured history is why: one nightly came in ~40% down on all 30
  # cell-metrics at once on a calm-looking shared runner, and a guard that reds on one draw of a number
  # whose own rounds disagree by 58% is a guard people mute. So the shapes that fell below the floor are
  # measured again — same binary, same servers, new windows, and the guard's own controls check refuses
  # the second draw if the recipe drifted.
  shapes=$(sed -n 's/^remeasure_shapes=//p' "$VERDICT" 2>/dev/null | head -1)
  if [ -z "$REM_CMD" ] || [ -z "$shapes" ]; then
    echo "throughput guard: the candidate stands unconfirmed - no re-measure was asked for ($([ -n "$REM_CMD" ] && echo "the verdict named no shapes" || echo "no --remeasure-cmd given"), and exit 3 is the guard saying it never got to ask the second question)"
    return 3
  fi
  XCELLS="${CELLS%.tsv}-remeasure.tsv"
  local xlog="${CELLS%.tsv}-remeasure.log" xjson="${CELLS%.tsv}-remeasure.json"
  echo "throughput guard: re-measuring [$shapes] (the second, independent draw)"
  LAZYVIEW_TEST_BENCH_SHAPES=$shapes LAZYVIEW_TEST_BENCH_REPS=$ROUNDS \
  LAZYVIEW_TEST_BENCH_JSON=$xjson LV_GUARD_REMEASURE_LOG=$xlog \
    eval "$REM_CMD" || echo "throughput guard: the re-measure command did not succeed (its own output says why); the second draw simply did not happen"
  [ -n "$LEG" ] || LEG=$(awk -F'\t' '$1 == "M" && $3 == "leg"    { print $4; exit }' "$CELLS")
  [ -n "$FLAVOR" ] || FLAVOR=$(awk -F'\t' '$1 == "M" && $3 == "flavor" { print $4; exit }' "$CELLS")
  "$CHECK" --leg "$LEG" --flavor "$FLAVOR" --rounds "$ROUNDS" --night remeasure \
    --shapes "$(tr , ' ' <<<"$shapes")" --json "$xjson" --cells "$XCELLS" "$xlog" >/dev/null 2>&1
  judge 1
  return $?
}

# The band is generated and never hand-typed: a baseline someone typed is a budget with a filename. It is
# the cells files of the nights it covers, newest --keep-last nights kept, and the provenance of every
# number travels with it (the M lines: the runner type, the recipe, the PSI, the build) — so a band can
# be re-derived from the artifacts years later and still say which machine it was measured on.
mode_make() {
  local out=${OUT:-$BASELINE} f all keep
  [ ${#MAKE_FILES[@]} -gt 0 ] || { echo "throughput-guard: --make-baseline needs the cell files of the nights to build from" >&2; usage; return 2; }
  all=$(mktemp "${TMPDIR:-/tmp}/tput-make.XXXXXX") || return 2
  keep=$(mktemp "${TMPDIR:-/tmp}/tput-keep.XXXXXX") || { rm -f "$all"; return 2; }
  : > "$all"
  for f in "${MAKE_FILES[@]}"; do
    [ -s "$f" ] || { echo "::error::$f is missing or empty: a baseline built without one of its nights silently gates less than it claims" >&2; rm -f "$all" "$keep"; return 2; }
    awk -F'\t' '$1 == "M" || $1 == "C"' "$f" >> "$all"
  done
  # The newest --keep-last nights OF EACH GROUP (leg, flavor), ranked by the number in the night id (a
  # nightly run id grows), because a band of ten nights is a band measured last week, not one measured in
  # March. Per group, so that a flavor with more history than another cannot push the other one out of the
  # band: the nightly matrix runs the legs at different rates, and a keep-last over all night ids together
  # silently drops whichever cell was unlucky (measured: it dropped two mysql97 Source nights of twelve).
  awk -F'\t' '$1 == "C" { d = $2; gsub(/[^0-9]/, "", d); printf "%s\t%s\t%020d\t%s\n", $3, $4, (d == "" ? 0 : d), $2 }' "$all" \
    | sort -u | sort -t "$(printf '\t')" -k1,1 -k2,2 -k3,3r \
    | awk -F'\t' -v kl="$KEEP_LAST" '{ k = $1 SUBSEP $2; c[k]++; if (c[k] <= kl) print $4 }' | sort -u > "$keep"
  # The exclusions are decided by the same code that gates on them (band() and reject(), through the awk
  # with making=1), and what each cell does gate on is written into the file as K lines: a stranger night
  # is out of one cell's band and in another's, so that is a per-cell fact and not a list of nights.
  local filtered tags klines
  filtered=$(mktemp "${TMPDIR:-/tmp}/tput-filt.XXXXXX") || return 2
  tags=$(mktemp "${TMPDIR:-/tmp}/tput-tags.XXXXXX") || return 2
  klines=$(mktemp "${TMPDIR:-/tmp}/tput-k.XXXXXX") || return 2
  awk -F'\t' 'NR == FNR { keep[$1] = 1; next } ($1 == "M" || $1 == "C") && ($2 in keep)' "$keep" "$all" > "$filtered"
  awk '{ print "B\t" $0 }' "$filtered" > "$tags"
  awk -F'\t' -v legs="$LEGS" -v min_nights="$MIN_NIGHTS" -v making=1 "$AWK_BAND" "$tags" > "$klines" || \
    { echo "::error::the nights handed to --make-baseline hold no cell at all: nothing to build a band from" >&2; rm -f "$all" "$keep" "$filtered" "$tags" "$klines"; return 2; }
  {
    echo "# The band scripts/throughput-guard.sh gates the nightly throughput report against. Generated by"
    echo "#   scripts/throughput-guard.sh --make-baseline <night>.tsv... --out scripts/throughput-baseline.tsv"
    echo "# from the cells files throughput-check.sh published for those nights, and reviewed in the diff like"
    echo "# any other code: every number below is a number a green nightly measured, and where it came from is"
    echo "# in the line itself. Three line types, tab-separated:"
    echo "#   M <night> <key> <value>                    the machine and the recipe of a night"
    echo "#   C <night> <leg> <flavor> <shape> <metric> <median> <min> <max> <rounds>"
    echo "#   K <night> <leg> <flavor> <shape> <metric>  this night is part of what that cell gates on"
    echo "# A night a cell has but does not gate on is a night that cell measured while its runner was"
    echo "# contended: it sits below the floor the rest of its cell derives, so it is not a green reference"
    echo "# (see reject() in scripts/throughput-guard.sh - it is judged by its own cell-mates, no constant)."
    echo "# Such a night moves no part of that cell's band: centre, floor, spread and watch line are all"
    echo "# measured over its K nights and nothing else, so a contended number is kept here as what a"
    echo "# contended host measures, never as a bound a run has to clear."
    echo "# The floor each cell gates on is derived from these lines at check time, never stored here."
    sort -u "$filtered"
    sort -u "$klines"
  } > "$out" || { rm -f "$all" "$keep" "$filtered" "$tags" "$klines"; return 2; }
  rm -f "$all" "$keep" "$filtered" "$tags" "$klines"
  echo "throughput guard: wrote $out from ${#MAKE_FILES[@]} night file(s): $(awk -F'\t' '$1 == "C"' "$out" | wc -l) cell readings over $(awk -F'\t' '$1 == "C" { print $2 }' "$out" | sort -u | wc -l) night(s), $(awk -F'\t' '$1 == "K"' "$out" | wc -l) of them gating"
  return 0
}

mode_validate() {
  local f=${1:-$BASELINE} flat rc
  [ -s "$f" ] || { echo "::error::the band $f is missing or empty: nothing can be red, and a guard that gates nothing prints green" >&2; return 4; }
  flat=$(mktemp "${TMPDIR:-/tmp}/tput-valid.XXXXXX") || return 2
  awk '{ print "B\t" $0 }' "$f" > "$flat"
  awk -v legs="$LEGS" -v min_nights="$MIN_NIGHTS" -v psi_max="$PSI_MAX" -v validate=1 "$AWK_BAND" "$flat"
  rc=$?
  rm -f "$flat"
  return $rc
}

# Whether a night deserves an owner's issue is the same kind of judgement as the band, so it lives here,
# where --self-test pins it, and not in the workflow's bash: a step that quietly decided "nothing to
# report" is how a guard stops guarding. It reads the verdict files the legs uploaded, prints the plan as
# key=value for the job, and assembles one issue body out of the legs' own sections — including what the
# guard was blind to, so "nothing moved" is never mistaken for "half of it was never looked at".
mode_report() {
  local dir=$1 f leg r g b st body=${ISSUE:-} sum=${SUMMARY:-}
  local reds=0 gated=0 blind=0 states="" plans="" sha="" runner="" files
  [ -n "$dir" ] && [ -d "$dir" ] || { echo "throughput-guard: --report needs the directory the throughput-* artifacts were downloaded into" >&2; return 2; }
  files=$(find "$dir" -name 'guard-*.verdict' 2>/dev/null | sort)
  [ -n "$files" ] || { echo "::error::throughput guard: no guard-*.verdict file under $dir: this nightly has NO throughput verdict at all - read the throughput legs' guard steps, an exit 4 there is the reason" >&2; return 4; }
  while read -r f; do
    [ -s "$f" ] || continue
    leg=${f##*/}; leg=${leg#guard-}; leg=${leg%.verdict}
    r=$(sed -n 's/^red=//p' "$f" | head -1);       g=$(sed -n 's/^gated=//p' "$f" | head -1)
    b=$(sed -n 's/^blind=//p' "$f" | head -1);     st=$(sed -n 's/^state=//p' "$f" | head -1)
    reds=$((reds + ${r:-0})); gated=$((gated + ${g:-0})); blind=$((blind + ${b:-0}))
    states="$states $leg:${st:-NOT_JUDGED}(${r:-0} red/${g:-0} gated/${b:-0} blind)"
    [ -n "$sha" ]    || sha=$(sed -n 's/^baseline_sha=//p' "$f" | head -1)
    [ -n "$runner" ] || runner=$(sed -n 's/^runner=//p' "$f" | head -1)
    [ "${r:-0}" -gt 0 ] && plans="$plans $dir/guard-$leg-issue.md"
  done <<< "$files"

  if [ "$reds" -eq 0 ]; then
    echo "throughput guard: nothing confirmed - $gated cell-metric(s) compared against the measured band, $blind reported blind, across$states"
    printf 'report_needed=0\nreds=0\ngated=%d\nblind=%d\nlegs=%s\n' "$gated" "$blind" "${states# }"
    [ -n "$sum" ] && printf '## Nightly throughput guard\n\nNo confirmed regression: %d cell-metric(s) compared against the measured band, %d reported blind, across `%s`.\n' "$gated" "$blind" "${states# }" >> "$sum"
    [ -n "$body" ] && : > "$body"
    return 0
  fi
  {
    printf '# Nightly throughput regression on main\n\n'
    printf '**%d cell-metric(s) fell below the measured band and stayed there when measured again** (legs:%s).\n' "$reds" "$states"
    printf 'The band is what the last green nightlies of runner type `%s` measured, so every number below is\n' "$runner"
    printf 'outside everything those cells have ever published green. The rule is the header of\n'
    printf '`scripts/throughput-guard.sh`; the commits since the baseline build are at the bottom.\n'
    for f in $plans; do [ -s "$f" ] && { printf '\n'; sed -e 's/^## /### /' "$f"; }
    done
    printf '\n### Not compared (reported blind)\n\n'
    for f in $files; do sed -n 's/^blind_cell=/- /p' "$f"; done | sort -u | sed '/^- $/d'
  } > "${body:-/dev/stdout}"
  printf 'report_needed=1\nreds=%d\ngated=%d\nblind=%d\nbaseline_sha=%s\nissue_label=%s\nissue_title=%s\n' \
    "$reds" "$gated" "$blind" "${sha:-unknown}" "$LABEL" "$TITLE"
  echo "throughput guard: $reds RED cell-metric(s) - the issue body is in ${body:-stdout}; the report job opens or updates the one open issue labelled $LABEL"
  [ -n "$sum" ] && printf '## Nightly throughput guard: %d RED\n\nConfirmed regression - the owner issue labelled `%s` carries the numbers.\n' "$reds" "$LABEL" >> "$sum"
  return 0
}

# ---- the self-test -------------------------------------------------------------------------------------
# One fixture per decision the guard makes, and every fixture goes through the real path: a MEASURED log
# plus its JSON artifact in the line shapes of tests/bench_throughput.rs, then throughput-check.sh
# --cells, then the guard. A fixture that handed the guard its own idea of a cell would have proven the
# arithmetic and nothing about the contract, and the contract is what breaks in a nightly. Fixtures only:
# no cargo, no servers, no network. `lint` runs it.
self_test() {
  local rc=0 dir out rc2 f
  err() { echo "::error title=throughput-guard self-test::$*" >&2; rc=1; }
  say() { echo "  ok: $*"; }
  [ -f tests/bench_throughput.rs ] \
    || { echo "::error title=throughput-guard self-test::tests/bench_throughput.rs is not here: run it from the repo root (the fixtures are built from its line shapes)" >&2; return 1; }
  dir=$(mktemp -d "${TMPDIR:-/tmp}/throughput-guard-selftest.XXXXXX") || return 1
  # shellcheck disable=SC2064  # expand $dir now, so every exit path cleans its own fixtures
  trap "rm -rf '$dir'" EXIT
  mkdir -p "$dir/pressure"
  printf 'some avg10=1.20 avg60=1.10 avg300=1.05 total=1\n' > "$dir/pressure/cpu"
  printf 'some avg10=0.00 avg60=0.00 avg300=0.00 total=0\n' > "$dir/pressure/memory"
  printf 'some avg10=0.35 avg60=0.77 avg300=2.53 total=3\n' > "$dir/pressure/io"
  export PSI_ROOT="$dir/pressure"   # #694: the host's own pressure must never decide a case

  # One measured night of the fixture: two shapes, three rounds each, every round of a shape at the same
  # rate (so the within-night half of T is 0 and the night-to-night half is exactly what the three nights
  # differ by). The three band nights are simple at 1000/1100/900 and cascade at 500/550/450. Of those,
  # reject() calls the 900 night a stranger of its own cell (it sits below the floor the other two derive,
  # by more than the spread of two nights allows), so the band the fixture gates on is simple 1000/1100 and
  # cascade 500/550: centre 1050, floor 1000, watch line 1050 - and half of that for cascade. The excluded
  # night keeps its C line in the file, and case 10 is what pins that it moves nothing.
  night() { # <prefix> <night id> <ImageOS> <simple rate> <cascade rate>
    local p=$1 nid=$2 image=$3 ms=$4 mc=$5 shape m r first
    : > "$p.log"
    { printf 'running 1 test\n'
      printf 'test bench_throughput_shapes ... \n'
      printf 'MEASURED bench start test=bench_throughput leg=Source engine_bin=target/release/lazyview seed=7 rows=6000 reps=3 writers=2 full_ms=0 min_window_s=5 pin=off ncpu=4 loadavg=[1.10 1.05 0.58] governor=performance sha=cafe123\n'
      for shape in simple cascade; do
        m=$ms; [ "$shape" = cascade ] && m=$mc
        for r in 1 2 3; do
          printf 'MEASURED bench row shape=%s rep=%s events_s=%s rows_s=%s\n' "$shape" "$r" "$m" "$m"
        done
        printf 'MEASURED TABLE %-9s flavor=mysql97 leg=Source n=3 rebuilds=0 cascades=0 events_s=%s [%s..%s] rows_s=%s [%s..%s]\n' "$shape" "$m" "$m" "$m" "$m" "$m" "$m"
      done
      printf 'test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 1 filtered out; finished in 132.45s\n'
    } > "$p.log"
    : > "$p.json"
    first=1
    { printf '{ "test": "bench_throughput", "leg": "Source", "sha": "cafe123", "epoch": 1797180606, "windows": ['
      for shape in simple cascade; do
        m=$ms; [ "$shape" = cascade ] && m=$mc
        for r in 1 2 3; do
          printf '%s{"shape": "%s", "flavor": "mysql97", "leg": "source", "rep": %s, "events_s": %s, "rows_s": %s}' \
            "$([ $first = 1 ] || printf ',')" "$shape" "$r" "$m" "$m"
          first=0
        done
      done
      printf '] }\n'
    } > "$p.json"
    RUNNER_OS=Linux RUNNER_ARCH=x86_64 ImageOS=$image \
      "$CHECK" --leg source --flavor mysql97 --rounds 3 --shapes "simple cascade" \
               --json "$p.json" --cells "$p.tsv" --night "$nid" "$p.log" > "$p.check" 2>&1 \
      || { err "throughput-check.sh refused the fixture $p.log (its words: $(tr '\n' ' ' < "$p.check")): the line shapes of tests/bench_throughput.rs moved and this fixture did not move with them"; return 1; }
    [ -s "$p.tsv" ] || { err "throughput-check.sh trusted $p.log and wrote no cells: --cells is broken"; return 1; }
  }

  night "$dir/n1" run-1 ubuntu24.04 1000 500
  night "$dir/n2" run-2 ubuntu24.04 1100 550
  night "$dir/n3" run-3 ubuntu24.04 900 450
  MAKE_FILES=("$dir/n1.tsv" "$dir/n2.tsv" "$dir/n3.tsv"); OUT="$dir/baseline.tsv"
  mode_make > "$dir/make" 2>&1 \
    || { err "the band generator failed: $(cat "$dir/make")"; return 1; }
  [ "$(awk -F'\t' '$1 == "C"' "$dir/baseline.tsv" | wc -l)" = 12 ] \
    || err "the band holds $(awk -F'\t' '$1 == "C"' "$dir/baseline.tsv" | wc -l) cell readings where 3 nights x 2 shapes x 2 rates = 12 were written: --make-baseline is losing nights"
  say "the band is generated from the nights, with their provenance lines kept"

  # 1. Green, and the measured spread is what makes it green: 1050 is a rate this cell has never
  #    published, and the guard says nothing, because the spread it measured is wider than the difference.
  night "$dir/green" x-1 ubuntu24.04 1050 525
  out=$("$SELF" --cells "$dir/green.tsv" --baseline "$dir/baseline.tsv" --verdict "$dir/v1" 2>&1); rc2=$?
  [ $rc2 = 0 ] || err "a run at the band centre exited $rc2: $out"
  grep -q '^state=GREEN$' "$dir/v1" || err "the verdict of a quiet run is not GREEN: $(tr '\n' ' ' < "$dir/v1")"
  [ "$(sed -n 's/^gated=//p' "$dir/v1")" = 4 ] || err "a quiet run gated $(sed -n 's/^gated=//p' "$dir/v1") of 4 cell-metrics: a guard that compares less than it says is the dangerous kind"
  grep -q '::warning' <<< "$out" && err "a run above the watch line warned: $out"
  say "a run inside what the cell has always measured is green, and every cell-metric says it was compared"

  # 2. Inside the band, under the watch line: still green, with a warning. This is the case a chosen
  #    percentage would have gotten wrong in both directions. 1000 is the floor itself - a rate a green
  #    reference night of the cell published, which is the one thing that can never be a red - and it is
  #    under the watch line (the median of the per-night minima, 1050), so the guard says "look at this"
  #    without calling it a regression.
  night "$dir/inside" x-2 ubuntu24.04 1000 500
  out=$("$SELF" --cells "$dir/inside.tsv" --baseline "$dir/baseline.tsv" --verdict "$dir/v2" 2>&1); rc2=$?
  [ $rc2 = 0 ] || err "a drop inside the measured band exited $rc2 (it is not a regression): $out"
  grep -q 'title=Throughput guard watch' <<< "$out" || err "a value under the median of the per-night minima passed without a watch warning: $out"
  [ "$(sed -n 's/^red=//p' "$dir/v2")" = 0 ] || err "a drop inside the band was counted red"
  say "a drop inside the measured band stays green and says so out loud"

  # 2b. And the rate of the night the cell EXCLUDED is not inside the band any more. 900 is what the third
  #     night of this cell measured on a contended host, its C line is still in the file, and at a55ae2b4 a
  #     run at exactly that rate printed "no confirmed regression" (exit 0) because the floor was the
  #     minimum over every C line of the cell - the excluded night included. Now the floor is the minimum
  #     of the kept nights, 1000, so this draw is a candidate below it: a number a contended host produced
  #     cannot be the bound a run has to clear. (Case 10 is the same decision at the numbers lv-super
  #     measured, 1000/1100/900 kept plus a stranger at 420, taken all the way to the red.)
  night "$dir/strate" x-6 ubuntu24.04 900 450
  out=$("$SELF" --cells "$dir/strate.tsv" --baseline "$dir/baseline.tsv" --verdict "$dir/v2b" 2>&1); rc2=$?
  [ $rc2 = 3 ] || err "a run at the rate of the night the cell excludes exited $rc2, not 3: an excluded C line is moving the floor again: $out"
  grep -q 'against a floor of 1000' <<< "$out" \
    || err "the candidate was not measured against the kept nights floor of 1000 (the excluded night must not appear in the bound): $out"
  say "the rate of an excluded night is no longer the floor: the same draw is a candidate now"

  # 3. Below the floor with no second draw available: exit 3, never a red.
  night "$dir/low" x-3 ubuntu24.04 700 350
  out=$("$SELF" --cells "$dir/low.tsv" --baseline "$dir/baseline.tsv" --verdict "$dir/v3" 2>&1); rc2=$?
  [ $rc2 = 3 ] || err "a candidate with no way to take a second draw exited $rc2 (3 is the guard saying it never got to ask): $out"
  grep -q '^state=NEEDS_REMEASURE$' "$dir/v3" || err "the verdict of a candidate is not NEEDS_REMEASURE: $(tr '\n' ' ' < "$dir/v3")"
  grep -q '^remeasure_shapes=simple,cascade$' "$dir/v3" || err "the candidate did not name the shapes to measure again: $(tr '\n' ' ' < "$dir/v3")"
  say "one draw below the floor is a candidate that names its shapes, not a red"

  # 4. And the second draw says the same: two independent draws below the same floor is a red, and it has
  #    to name everything an owner needs before anyone opens the file.
  out=$("$SELF" --cells "$dir/low.tsv" --baseline "$dir/baseline.tsv" --verdict "$dir/v4" --issue-body "$dir/issue4.md" \
        --remeasure-cmd "cp $dir/low.log \"\$LV_GUARD_REMEASURE_LOG\"; cp $dir/low.json \"\$LAZYVIEW_TEST_BENCH_JSON\"" 2>&1); rc2=$?
  [ $rc2 = 1 ] || err "two draws below the floor did not go red (the re-measure was copied from the low run itself): $out"
  [ "$(sed -n 's/^red=//p' "$dir/v4")" = 4 ] || err "the red count of the confirmed drop is $(sed -n 's/^red=//p' "$dir/v4"), not 4"
  grep -q 'title=Throughput regression' <<< "$out" || err "a red printed no ::error:: line: $out"
  for f in simple cascade mysql97 floor centre 'Runner type' cafe123; do
    grep -q -- "$f" "$dir/issue4.md" || err "the issue body does not name $f: an owner cannot act on a red that does not say what moved, on what server, against what"
  done
  say "two draws below the floor are a red, and the issue body names the shape, the flavor, the numbers and the band"

  # 5. The other answer the second draw can give: back above the floor, so the night said nothing.
  rm -f "$dir/issue5.md"
  out=$("$SELF" --cells "$dir/low.tsv" --baseline "$dir/baseline.tsv" --verdict "$dir/v5" --issue-body "$dir/issue5.md" \
        --remeasure-cmd "cp $dir/green.log \"\$LV_GUARD_REMEASURE_LOG\"; cp $dir/green.json \"\$LAZYVIEW_TEST_BENCH_JSON\"" 2>&1); rc2=$?
  [ $rc2 = 0 ] || err "a candidate the re-measure cleared exited $rc2: $out"
  grep -q 'title=Throughput guard noise' <<< "$out" || err "a cleared candidate passed without saying it was noise: an owner reading silence cannot tell that from a cell that was never compared: $out"
  [ -s "$dir/issue5.md" ] && err "a cleared candidate still wrote an issue body: the report job would open an issue for a night that measured nothing"
  say "a second draw back above the floor is noise, said as such, with no issue"

  # 6. Like with like: another machine class is not a comparison at all.
  night "$dir/other" x-4 ubuntu22.04 700 350
  out=$("$SELF" --cells "$dir/other.tsv" --baseline "$dir/baseline.tsv" --verdict "$dir/v6" 2>&1); rc2=$?
  [ $rc2 = 0 ] || err "a run on another runner type exited $rc2 (nothing was comparable, so nothing is red): $out"
  grep -q 'runner type differs' <<< "$out" || err "a run on another machine class did not report why it was not compared: $out"
  [ "$(sed -n 's/^gated=//p' "$dir/v6")" = 0 ] || err "cells from another runner type were gated"
  [ "$(sed -n 's/^blind=//p' "$dir/v6")" = 4 ] || err "a wholly uncomparable run reported $(sed -n 's/^blind=//p' "$dir/v6") blind cell-metrics, not 4"
  say "numbers from another runner type are not compared, and the guard says so per cell"

  # 7. The two ways a guard can be told nothing: no numbers, and no band. Neither is a green.
  "$SELF" --cells "$dir/nope.tsv" --baseline "$dir/baseline.tsv" > "$dir/e1" 2>&1; rc2=$?
  [ $rc2 = 4 ] || err "a missing cells file exited $rc2 (4: it could not judge, which is not the same as nothing being wrong)"
  grep -q '::error::' "$dir/e1" || err "a guard that could not judge printed no ::error:: line: $(cat "$dir/e1")"
  : > "$dir/empty.tsv"
  "$SELF" --cells "$dir/green.tsv" --baseline "$dir/empty.tsv" > "$dir/e2" 2>&1; rc2=$?
  [ $rc2 = 4 ] || err "an empty band exited $rc2 (a guard with nothing to compare against must not print green)"
  grep -q 'unknown argument' <<< "$("$SELF" --nonsense 2>&1)" || err "an unknown argument is not a usage error"
  say "no numbers and no band are both an error an owner sees, never a green"

  # 8. The report job's decision, decided here where a case can pin it.
  mkdir -p "$dir/rep"
  cp "$dir/v4" "$dir/rep/guard-mysql97.verdict"; cp "$dir/issue4.md" "$dir/rep/guard-mysql97-issue.md"
  out=$("$SELF" --report "$dir/rep" --issue-body "$dir/body.md" --summary "$dir/sum.md" 2>&1); rc2=$?
  [ $rc2 = 0 ] || err "--report on a confirmed red exited $rc2 (a report is not a verdict): $out"
  grep -q '^report_needed=1$' <<< "$out" || err "--report did not ask for the issue on a red verdict: $out"
  grep -q '^issue_label=throughput-regression$' <<< "$out" || err "--report names no label: two labels would mean two open issues a night"
  grep -q '^baseline_sha=cafe123$' <<< "$out" || err "--report prints no baseline build: the job cannot name the commits since the band without it"
  grep -q 'simple' "$dir/body.md" || err "the assembled issue body lost the red cells"
  grep -q 'Nightly throughput guard' "$dir/sum.md" || err "--report wrote nothing to --summary: the run page would show no throughput section for a red night"
  rm -rf "${dir:?}/rep"/*; cp "$dir/v1" "$dir/rep/guard-mysql97.verdict"
  out=$("$SELF" --report "$dir/rep" --issue-body "$dir/body2.md" 2>&1); rc2=$?
  [ $rc2 = 0 ] && grep -q '^report_needed=0$' <<< "$out" || err "--report asked for an issue on a green night: $out"
  ! grep -qi 'regression' "$dir/body2.md" 2>/dev/null || err "--report left a body behind for a green night"
  rm -rf "${dir:?}/rep"/*
  "$SELF" --report "$dir/rep" > "$dir/e3" 2>&1; rc2=$?
  [ $rc2 = 4 ] && grep -q '::error::' "$dir/e3" || err "a nightly with no verdict file at all exited $rc2 quietly: that is a night with no throughput verdict, and it has to be loud"
  say "the red's route to an owner: one label, one body, silence when nothing moved, noise when nothing judged"

  # 9. The committed file this guard leans on, and a band that would gate nothing.
  if [ -s scripts/throughput-baseline.tsv ]; then
    "$SELF" --validate-baseline scripts/throughput-baseline.tsv > "$dir/e4" 2>&1 \
      || err "scripts/throughput-baseline.tsv does not gate what it claims: $(grep -m3 '::error' "$dir/e4" | tr '\n' ' ')"
    say "the committed band gates every cell it holds"
  else
    err "scripts/throughput-baseline.tsv is missing: the nightly guard has no band to gate on"
  fi
  awk -F'\t' '$1 == "C" { print $1 "\t" $2 "\t" $3 "\t" $4 "\t" $5 "\t" $6 "\t" $7 "\t" ($8 + 5) "\t" ($8 + 1) "\t" $10 "\t" $11 }
              $1 == "M"' "$dir/baseline.tsv" > "$dir/poison.tsv"
  "$SELF" --validate-baseline "$dir/poison.tsv" > "$dir/e5" 2>&1; rc2=$?
  [ $rc2 = 4 ] && grep -q 'min..max does not contain the median' "$dir/e5" \
    || err "a band whose min sits above its median passed validation (exit $rc2): one such line and a whole cell gates nothing"
  night "$dir/strange" run-9 ubuntu24.04 600 300
  MAKE_FILES=("$dir/n1.tsv" "$dir/n2.tsv" "$dir/n3.tsv" "$dir/strange.tsv"); OUT="$dir/b4.tsv"
  mode_make > /dev/null 2>&1
  out=$("$SELF" --validate-baseline "$dir/b4.tsv" 2>&1); rc2=$?
  [ $rc2 = 0 ] || err "a night that is a stranger in its cell made the band unusable (exit $rc2): $out"
  grep -q 'below the floor' <<< "$out" \
    || err "a night the rest of its cell calls a stranger was not named: the contended nightly of 2026-12-12 is exactly this, and whoever reads the band has to see which night carries its spread"
  say "a poisoned band is refused, and a stranger night is named rather than hidden"

  # 10. THE FLOOR IS THE KEPT NIGHTS' FLOOR, and nothing else. This is lv-super's measured case of
  #     2026-12-14: the three green nights of the fixture band (1000/1100/900) plus a fourth night of the
  #     SAME cell at 420 - a contended host, so reject() leaves it out of K, and --make-baseline keeps its
  #     C line in the file on purpose, so a person reviewing the band can see what a contended night
  #     measures. At a55ae2b4 the floor was the minimum over every C line of the cell, so this cell's floor
  #     was 420 and a run at 500 - half the centre - printed "no confirmed regression" with exit 0. A guard
  #     that passes a halving fails its one job, so this fixture is the halving: it must go RED after the
  #     second draw, and it must name the kept nights' floor of 900 while doing it.
  night "$dir/strange420" run-8 ubuntu24.04 420 210
  MAKE_FILES=("$dir/n1.tsv" "$dir/n2.tsv" "$dir/n3.tsv" "$dir/strange420.tsv"); OUT="$dir/b5.tsv"
  mode_make > /dev/null 2>&1 \
    || { err "the band generator failed on the fourth, contended night"; return 1; }
  [ "$(awk -F'\t' '$1 == "K" && $2 == "run-8"' "$dir/b5.tsv" | wc -l)" = 0 ] \
    || err "the contended night at 420 is marked a green reference: reject() has to leave it out of its cell's band"
  [ "$(awk -F'\t' '$1 == "K"' "$dir/b5.tsv" | wc -l)" = 12 ] \
    || err "the band gates on $(awk -F'\t' '$1 == "K"' "$dir/b5.tsv" | wc -l) night-marks where the three nights 1000/1100/900 x 2 shapes x 2 rates = 12 are the green reference: reject() has to keep the cell-mates and leave out only the stranger"
  [ "$(awk -F'\t' '$1 == "C"' "$dir/b5.tsv" | wc -l)" = 16 ] \
    || err "the band holds $(awk -F'\t' '$1 == "C"' "$dir/b5.tsv" | wc -l) cell readings where 4 nights x 2 shapes x 2 rates = 16 were measured: the excluded night has to keep its C line"
  # And --validate-baseline has to REFUSE, with a non-zero exit, the file that would have let that halving
  # through: hand it the same band with the contended night marked green, and the committed file no longer
  # says what reject() decides - which is the one way the committed band can stop guarding without a single
  # test failing. warn-plus-exit-0 was the round-2 hole this closes: the nightly gates on the committed
  # file, so a reject() change committed without --make-baseline would keep gating on the dragged floor
  # the stale marks carry, with nothing but a log line to say so. ci.yml's lint step
  # ("committed throughput baseline is self-consistent") runs exactly this command on the committed band,
  # so a stale committed band reds the PR from here.
  awk -F'\t' '$1 == "M" || $1 == "C" || $1 == "K" { print }
              $1 == "C" && $2 == "run-8" { printf "K\t%s\t%s\t%s\t%s\t%s\n", $2, tolower($3), $4, $5, $6 }' \
    "$dir/b5.tsv" > "$dir/b6.tsv"
  out=$("$SELF" --validate-baseline "$dir/b6.tsv" 2>&1); rc2=$?
  grep -q 'run-8 is marked kept by the committed file while reject() decides it is excluded' <<< "$out" \
    || err "--validate-baseline passed a band that keeps a night reject() calls a stranger: that file is exactly the one that turns a halving into a green, and it is the committed file, not the script, that says what a cell gates on ($out)"
  grep -q 'run --make-baseline' <<< "$out" \
    || err "--validate-baseline named the disagreement without telling anyone how to fix it: $out"
  [ $rc2 = 4 ] \
    || err "--validate-baseline exited $rc2 on a band with a stale K mark (run-8 is marked a green reference while reject() calls it a stranger) where it has to exit 4: a stale committed band has to red the lint step that gates on it - warn-and-exit-0 lets the dragged floor keep gating until someone regenerates the file by hand ($out)"
  grep -q '::error title=Throughput baseline::' <<< "$out" \
    || err "the stale K mark printed no ::error:: annotation naming the cell and the night: on the run page an owner reads the annotations, not the log tail ($out)"
  [ "$(awk -F'\t' '$1 == "C" && $2 == "run-8"' "$dir/b5.tsv" | wc -l)" = 4 ] \
    || err "the contended night is not in the file at all: its number is what a contended host measures, and whoever reviews the band has to see it"
  night "$dir/half" x-5 ubuntu24.04 500 250
  out=$("$SELF" --cells "$dir/half.tsv" --baseline "$dir/b5.tsv" --verdict "$dir/v7" --issue-body "$dir/issue7.md" \
        --remeasure-cmd "cp $dir/half.log \"\$LV_GUARD_REMEASURE_LOG\"; cp $dir/half.json \"\$LAZYVIEW_TEST_BENCH_JSON\"" 2>&1); rc2=$?
  [ $rc2 = 1 ] \
    || err "a run at HALF the centre exited $rc2 where a contended night at 420 sits in the band file: an excluded night moved the floor, and the guard walked a halving through (its words: $out)"
  [ "$(sed -n 's/^red=//p' "$dir/v7")" = 4 ] \
    || err "the confirmed halving counted $(sed -n 's/^red=//p' "$dir/v7") red of 4 cell-metrics: $(tr '\n' ' ' < "$dir/v7")"
  grep -q 'title=Throughput regression' <<< "$out" || err "the halving went red without an ::error:: line: $out"
  grep -q 'against a floor of 900' <<< "$out" \
    || err "the red did not measure itself against the kept nights' floor of 900 (the stranger at 420 must not appear in the bound at all): $out"
  for f in simple cascade mysql97 floor centre; do
    grep -q -- "$f" "$dir/issue7.md" || err "the issue body of the halving does not name $f"
  done
  say "a night the cell excludes moves no part of its band: 420 stays in the file, the floor stays 900, half the centre is red, and a file that marks 420 green is refused with exit 4"

  [ $rc = 0 ] && echo "throughput-guard self-test: ok (three measured nights of a fixture, a stranger night and the contended fourth night whose floor must not move: the four decisions, like with like, the noise rule with its re-measure, the report, and the committed band)"
  return $rc
}

# ---- the command ---------------------------------------------------------------------------------------
selftest=0
while [ $# -gt 0 ]; do
  case $1 in
    --cells) CELLS=${2:-}; shift 2;;
    --baseline) BASELINE=${2:-}; shift 2;;
    --check-script) CHECK=${2:-}; shift 2;;
    --legs) LEGS=${2:-}; shift 2;;
    --min-nights) MIN_NIGHTS=${2:-}; shift 2;;
    --rounds) ROUNDS=${2:-}; shift 2;;
    --psi-max) PSI_MAX=${2:-}; shift 2;;
    --keep-last) KEEP_LAST=${2:-}; shift 2;;
    --verdict) VERDICT=${2:-}; shift 2;;
    --issue-body) ISSUE=${2:-}; shift 2;;
    --summary) SUMMARY=${2:-}; shift 2;;
    --remeasure-cmd) REM_CMD=${2:-}; shift 2;;
    --flavor) FLAVOR=${2:-}; shift 2;;
    --leg) LEG=${2:-}; shift 2;;
    --out) OUT=${2:-}; shift 2;;
    --label) LABEL=${2:-}; shift 2;;
    --issue-title) TITLE=${2:-}; shift 2;;
    --report) REPORT_DIR=${2:-}; shift 2;;
    --make-baseline) shift; while [ $# -gt 0 ] && [ "${1#--}" = "$1" ]; do MAKE_FILES+=("$1"); shift; done;;
    --validate-baseline) if [ $# -gt 1 ] && [ "${2#--}" = "$2" ]; then VALIDATE=$2; shift 2; else VALIDATE=$BASELINE; shift; fi;;
    --self-test) selftest=1; shift;;
    -h|--help) awk 'NR == 1 { next } /^#/ { print; next } { exit }' "$0"; exit 0;;
    *) echo "throughput-guard: unknown argument $1" >&2; usage; exit 2;;
  esac
done

if [ $selftest = 1 ]; then self_test; exit $?; fi
if [ -n "$REPORT_DIR" ]; then mode_report "$REPORT_DIR"; exit $?; fi
if [ ${#MAKE_FILES[@]} -gt 0 ]; then mode_make; exit $?; fi
if [ -n "$VALIDATE" ]; then mode_validate "$VALIDATE"; exit $?; fi
if [ -z "$CELLS" ]; then
  echo "throughput-guard: nothing to do (a guard needs --cells, or --make-baseline, or --report, or --validate-baseline, or --self-test)" >&2
  usage; exit 2
fi
mode_compare
exit $?

