#!/usr/bin/env bash
# Runs the three-node failure tests (roadmap row 8.3) against a running
# cluster and a running hfs, one row after another, and writes the failure-test
# log Step 8's exit criterion asks for.
#
#   run-all.sh OUT_DIR [ROW ...]
#   run-all.sh --heal       only unpause, reconnect and start every node, and
#                           wait for three UN (after a run that was cut off)
#
# ROW is one of 4, 3, 9, 11-none, 11-stop, 11-kill, 12 (default: all, in that
# order: the row without a fault first; 11-none is row 11's load and checks
# with no fault, its control run). Each row writes OUT_DIR/<row>/ (timeline.log,
# requests.jsonl, result.json, result.md); between two rows every node is
# unpaused, reconnected and started, and the next row starts only from three
# nodes UN: when that heal fails, the rows left are not run. At the end,
# OUT_DIR/failure-test-log.md and OUT_DIR/summary.json, from this invocation's
# rows only: OUT_DIR/selected.tsv lists them, OUT_DIR/statuses.tsv how each
# ended, and a row with no result of its own is reported as not run.
#
# The cluster and hfs come first (README.md, "Run"): cluster.sh up and
# start-hfs.sh start, or the CI job's own steps. Settings: README.md.
#
# Exit status: 0 when every row passed and the log was written, 1 otherwise.
set -uo pipefail

here=$(cd "$(dirname "$0")" && pwd)

heal() {
  python3 -c 'import sys; sys.path.insert(0, sys.argv[1]); import ftlib; sys.exit(0 if ftlib.Cluster().heal_all() else 1)' "$here"
}

if [ "${1:-}" = --heal ]; then
  heal
  exit
fi
out=${1:?usage: run-all.sh OUT_DIR [ROW ...]}
shift
rows=("$@")
[ ${#rows[@]} -gt 0 ] || rows=(4 3 9 11-none 11-stop 11-kill 12)
mkdir -p "$out"
out=$(cd "$out" && pwd)
: > "$out/statuses.tsv"
: > "$out/selected.tsv"

# Sets script, dir and extra for a row name; fails for an unknown one.
row_spec() {
  case "$1" in
    3) script=row03_batch_coordinator_kill.py dir=row03 extra=() ;;
    4) script=row04_concurrent_updates.py dir=row04 extra=() ;;
    9) script=row09_revive_missed.py dir=row09 extra=() ;;
    11-none | 11-stop | 11-kill) script=row11_node_down.py dir=row$1 extra=(--how "${1#11-}") ;;
    12) script=row12_partition.py dir=row12 extra=() ;;
    *) return 1 ;;
  esac
}

status=0
# The invocation's manifest, written before any row runs: make_log.py reports
# these rows and no other, and one with no status yet, because a timeout cut
# the run off before it finished or started, as not run. An earlier run's
# result in OUT is removed for every selected row now, not when the row
# starts, so a row the cut never reached cannot be reported from it.
for row in "${rows[@]}"; do
  if row_spec "$row"; then
    printf '%s\t%s\n' "$row" "$dir" >> "$out/selected.tsv"
    rm -f "$out/$dir/result.json" "$out/$dir/result.md"
  else
    echo "unknown row $row" >&2
    status=1
  fi
done

healed=yes
for row in "${rows[@]}"; do
  row_spec "$row" || continue
  if [ "$healed" != yes ]; then
    printf '%s\tnot-run\t0\t%s\n' "$row" "$healed" >> "$out/statuses.tsv"
    continue
  fi
  cmd=("$here/$script" ${extra[@]+"${extra[@]}"} --out "$out/$dir")  # bash 3.2: an empty array is unbound under -u
  echo "=== row $row: ${cmd[*]}"
  started=$(date +%s)
  python3 "${cmd[@]}"
  rc=$?
  printf '%s\t%s\t%s\n' "$row" "$rc" "$(( $(date +%s) - started ))" >> "$out/statuses.tsv"
  [ "$rc" = 0 ] || status=1
  if ! heal; then
    echo "the cluster did not come back to three UN nodes after row $row; the rows left are not run" >&2
    healed="the cluster did not come back to three UN nodes after row $row"
    status=1
  fi
done

if python3 "$here/make_log.py" "$out" > "$out/failure-test-log.md"; then
  echo "failure-test log: $out/failure-test-log.md"
else
  echo "make_log.py failed: the failure-test log is incomplete" >&2
  status=1
fi
exit "$status"
