#!/usr/bin/env bash
# RECORD A REAL TIMELINE HISTORY FILE — the fixture the resume guard's history parser is tested on.
#
# WHY A RECORDER EXISTS. src/pgsrc/resume.rs answers "is the WAL the saved position names on this
# server" from a timeline history file, so its parser is pinned on a file a real promote wrote, not
# on one this crate typed (lv-super's ruling of 2026-12-15, H3 point 7: "the history parser on a
# recorded real history file with more than one entry"). No service of docker-compose.test.yml is an
# HA flavor — nothing in the source matrix can promote a server, and no CI job may install
# Patroni — so the promotes are done ONCE, here, offline, and the bytes are embedded in the lib test
# (`RECORDED_HISTORY` in `src/pgsrc/resume.rs`, whose doc comment carries this file's sha256 and the
# cluster that wrote it). A file made by hand would pin the parser to what the author believed the
# format is; a promote writes `1\t0/2000190\treached consistency`, tab-separated, with a blank line
# between hops, and the parser has to survive that because the server hands it over verbatim.
#
# WHAT IT DOES. One `--rm`-lifecycle container of the pg17 image docker-compose.test.yml pins (read
# from that file, so the fixture's provenance is CI's own image), and inside it:
#
#   phase 0  initdb, write, switch WAL, pg_basebackup
#   phase 1  restore that backup + recovery.signal (recovery_target=immediate, action=promote) → a
#            REAL promote: timeline 2, and pg_wal/00000002.history appears. Write, switch, back up.
#   phase 2  restore the second backup + recovery.signal → a SECOND REAL promote: timeline 3, whose
#            00000003.history carries MORE THAN ONE entry (2 left 1, 3 left 2) — the multi-hop case
#            the branch rule has to walk.
#
# Output (default tmp/out/recorded-history/, git-ignored like the rest of tmp/out): the two history
# files, sha256.txt, image_digest.txt, server_version.txt, system_identifier.txt, timeline.txt,
# phase1.txt. The guards' word for a half-recorded fixture is "a fixture that lies", so a step that
# fails leaves the log tail on stdout and exits non-zero rather than printing a partial file.
#
# Usage:  scripts/record-timeline-history.sh [out-dir]
#         LVS_PG_IMAGE=postgres:17.12@sha256:… overrides the image (default: the pg17 pin of
#         docker-compose.test.yml, which is what CI pulls).
#
# Re-record after a PostgreSQL pin bump: if the bytes of 00000003.history change, update the
# embedded constant and its sha256 note in src/pgsrc/resume.rs in the same commit.
set -eo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.." || exit 2
OUT=${1:-tmp/out/recorded-history}
IMAGE=${LVS_PG_IMAGE:-$(awk '$1 == "image:" && $2 ~ /^postgres:17\./ {print $2; exit}' docker-compose.test.yml)}
[ -n "$IMAGE" ] || { echo "no postgres:17.* image pin found in docker-compose.test.yml (or pass LVS_PG_IMAGE=)" >&2; exit 1; }
NAME=lv-record-history
rm -rf "$OUT" && mkdir -p "$OUT"
docker rm -f "$NAME" >/dev/null 2>&1 || true
trap 'docker rm -f "$NAME" >/dev/null 2>&1 || true' EXIT

REC="$OUT/record.sh"
cat > "$REC" <<'REC_EOF'
set -e
mkdir -p /archive /var/run/postgresql /pgdata /tmp/b1 /tmp/b2
chown postgres:postgres /archive /var/run/postgresql /pgdata /tmp/b1 /tmp/b2
gosu postgres initdb -D /pgdata -A trust >/dev/null 2>&1
cat >> /pgdata/postgresql.conf <<'CONF'
wal_level = replica
archive_mode = on
archive_command = 'cp %p /archive/%f'
max_replication_slots = 10
CONF
start() { gosu postgres pg_ctl -D /pgdata -w -t 60 -l /tmp/pg.log start >/dev/null || { echo "START_FAIL"; tail -12 /tmp/pg.log; exit 1; }; }
stop()  { gosu postgres pg_ctl -D /pgdata -m fast -w stop >/dev/null || { echo "STOP_FAIL"; tail -6 /tmp/pg.log; exit 1; }; }
psql()  { gosu postgres psql -X -q -A -t -c "$1" postgres; }
# recovery_target_action=promote is what makes this a PROMOTE and not a pause: PostgreSQL 14+ stops
# at the end of recovery and waits for pg_wal_replay_resume(), and a server still in recovery has no
# new timeline and so no history file to record.
wait_promoted() { for _ in $(seq 1 120); do [ "$(psql "SELECT pg_is_in_recovery()")" = "f" ] && return 0; sleep 1; done; echo "NOT_PROMOTED"; tail -12 /tmp/pg.log; exit 1; }
restore() {  # $1: the backup's directory — a fresh PGDATA from its tarballs, plus the recovery signal
  rm -rf /pgdata && mkdir /pgdata && chown postgres:postgres /pgdata && chmod 700 /pgdata
  tar -C /pgdata -xf "$1/base.tar"
  tar -C /pgdata -xf "$1/pg_wal.tar"
  touch /pgdata/recovery.signal
  cat >> /pgdata/postgresql.auto.conf <<'CONF'
restore_command = 'cp /archive/%f %p'
recovery_target = 'immediate'
recovery_target_action = 'promote'
CONF
}

echo "phase 0: the primary"
start
psql "CREATE TABLE t(i int, txt text)"
psql "INSERT INTO t SELECT g, 'phase0 row '||g FROM generate_series(1,50000) g"
psql "SELECT pg_switch_wal()" >/dev/null; sleep 1
gosu postgres pg_basebackup -U postgres -D /tmp/b1 -Ft -Xs >/dev/null
psql "INSERT INTO t SELECT g, 'phase0 late '||g FROM generate_series(50001,55000) g"
psql "SELECT pg_switch_wal()" >/dev/null; sleep 2
stop

echo "phase 1: restore + promote to timeline 2"
restore /tmp/b1
start
wait_promoted
psql "SELECT 'phase1 tl='||timeline_id FROM pg_catalog.pg_control_checkpoint()" > /host/phase1.txt
psql "INSERT INTO t SELECT g, 'phase1 row '||g FROM generate_series(55001,60000) g"
psql "SELECT pg_switch_wal()" >/dev/null; sleep 1
gosu postgres pg_basebackup -U postgres -D /tmp/b2 -Ft -Xs >/dev/null
psql "SELECT pg_switch_wal()" >/dev/null; sleep 2
cp /pgdata/pg_wal/00000002.history /host/00000002.history
stop

echo "phase 2: restore + promote to timeline 3 (the two-entry history file)"
restore /tmp/b2
start
wait_promoted
psql "SELECT system_identifier FROM pg_catalog.pg_control_system()" > /host/system_identifier.txt
psql "SELECT timeline_id FROM pg_catalog.pg_control_checkpoint()" > /host/timeline.txt
psql "SHOW server_version" > /host/server_version.txt
cp /pgdata/pg_wal/00000003.history /host/00000003.history
stop
REC_EOF

docker run -d --name "$NAME" -v "$PWD/$OUT":/host "$IMAGE" sleep infinity >/dev/null
chmod 777 "$OUT"     # the container's postgres (uid 999) writes the recorded files through /host
docker exec "$NAME" bash /host/record.sh
docker exec "$NAME" bash -c 'cd /host && sha256sum 00000002.history 00000003.history' > "$OUT/sha256.txt"
docker image inspect "$IMAGE" --format '{{index .RepoDigests 0}}' > "$OUT/image_digest.txt" 2>/dev/null \
  || echo "$IMAGE" > "$OUT/image_digest.txt"
# The history files reach /host as root's copies of 0600 files inside pg_wal, so read them back (and
# the sha256 above) from inside the container: a host chmod on root's files would silently do nothing.
docker exec "$NAME" bash -c 'chmod 644 /host/*.history /host/*.txt'
docker rm -f "$NAME" >/dev/null 2>&1 || true
trap - EXIT

# The two guards against a fixture that lies: the second file must hold two hops, and the timeline
# the server reported must be 3. Anything else is recorded but never called a fixture.
lines=$(grep -c '[^[:space:]]' "$OUT/00000003.history")
[ "$lines" -eq 2 ] || { echo "$OUT/00000003.history holds $lines non-blank lines, not the two hops the fixture is for" >&2; exit 1; }
[ "$(cat "$OUT/timeline.txt")" = "3" ] || { echo "the recorded server is on timeline $(cat "$OUT/timeline.txt"), not 3" >&2; exit 1; }
echo "== recorded from $IMAGE into $OUT:"
echo "-- 00000002.history"; cat "$OUT/00000002.history"
echo "-- 00000003.history"; cat "$OUT/00000003.history"
cat "$OUT/sha256.txt"
