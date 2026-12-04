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
# nodes UN. At the end, OUT_DIR/failure-test-log.md and OUT_DIR/summary.json.
#
# The cluster and hfs come first (README.md, "Run"): cluster.sh up and
# start-hfs.sh start, or the CI job's own steps. Settings: README.md.
#
# Exit status: 0 when every row passed, 1 when a row failed or did not run.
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

status=0
for row in "${rows[@]}"; do
  case "$row" in
    3) cmd=("$here/row03_batch_coordinator_kill.py" --out "$out/row03") ;;
    4) cmd=("$here/row04_concurrent_updates.py" --out "$out/row04") ;;
    9) cmd=("$here/row09_revive_missed.py" --out "$out/row09") ;;
    11-none) cmd=("$here/row11_node_down.py" --how none --out "$out/row11-none") ;;
    11-stop) cmd=("$here/row11_node_down.py" --how stop --out "$out/row11-stop") ;;
    11-kill) cmd=("$here/row11_node_down.py" --how kill --out "$out/row11-kill") ;;
    12) cmd=("$here/row12_partition.py" --out "$out/row12") ;;
    *) echo "unknown row $row" >&2; status=1; continue ;;
  esac
  echo "=== row $row: ${cmd[*]}"
  started=$(date +%s)
  python3 "${cmd[@]}"
  rc=$?
  printf '%s\t%s\t%s\n' "$row" "$rc" "$(( $(date +%s) - started ))" >> "$out/statuses.tsv"
  [ "$rc" = 0 ] || status=1
  heal || { echo "the cluster did not come back to three UN nodes after row $row" >&2; status=1; }
done

python3 "$here/make_log.py" "$out" > "$out/failure-test-log.md"
echo "failure-test log: $out/failure-test-log.md"
exit "$status"
