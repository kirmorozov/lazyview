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
# THE BAND (why a number below it is evidence, and why one above it is not). Nothing here is a
# percentage somebody picked: every bound is measured out of the same nights it gates. For a cell,
# over the nights the baseline holds for it:
#
#   C  the median of the nightly medians          the centre the cell is expected near
#   T  the widest relative spread the cell has ever shown, taking the worst of
#        * night to night: (max median - min median) / C   (the runner and the night differ)
#        * within a night: (max round - min round) / median (the rounds themselves differ)
#   F  min(C * (1 - T), min median)               the floor: below it, the value is outside everything
#                                                this cell has ever published green. The second term is
#                                                the one that keeps the guard honest: a floor above a
#                                                median that was itself published as green would red a
#                                                night the nightly already certified, so the floor can
#                                                never exceed the worst thing the cell really did.
#   W  the median of the per-night minima         the watch line: not a red, a "look at this" warning
#
# Why a measured envelope and not k*sigma: the measured nights are not a sample of one quiet
# distribution. The nightly of 2026-12-12 came in ~40% down on EVERY cell at once (30 cell-metrics, one
# runner, loadavg calm) — a contended host, not an engine change. Against a mean-and-sigma band that
# night was a 12.9-sigma outlier on several cells and would have been reported as a regression; against
# this envelope it is inside the floor its own quiet neighbours define. The spread of the 15 committed
# cells is 25-58% night to night, so the band is that wide, and it tightens by itself as green nights
# accumulate: it can never be tighter than the data says it may be.
#
# NOISE (a red is two independent draws, never one). A value below F is a CANDIDATE: the guard exits 3
# and names the shapes, and the same command run again with a second, independent draw of those shapes
# (LAZYVIEW_TEST_BENCH_SHAPES, same binary, same servers, new windows — see --remeasure-cmd) decides.
# Two draws below the same floor is a RED; a second draw back above it is noise, and says so. Without a
# re-measure available the candidate stays advisory-with-a-warning: a guard that reds on one draw of a
# metric whose own rounds disagree by 58% is a guard people mute.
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
# draw; 4 it could not judge at all (no cells file, no baseline) — said as `::error::`, because a guard
# that cannot judge must never look like a guard that found nothing.
set -uo pipefail

BASELINE=${LV_GUARD_BASELINE:-scripts/throughput-baseline.tsv}
CHECK=${LV_GUARD_CHECK:-scripts/throughput-check.sh}
LEGS="source pg"
MIN_NIGHTS=3
ROUNDS=3
PSI_MAX=25
KEEP_LAST=10
CELLS="" REM_CMD="" VERDICT="" ISSUE="" SUMMARY="" FLAVOR="" LEG=""
VALIDATE="" MAKE_DIR="" OUT="" REPORT_DIR=""

usage() {
  sed -n '2,60p' "$0" >&2
}
