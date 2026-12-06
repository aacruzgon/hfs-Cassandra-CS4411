#!/usr/bin/env bash
# Runs the demonstration script (docs/Cassandra/demo/demo.py) once against one
# backend, with the five checks of roadmap row 8.6 (development-roadmap.md,
# Step 8, "Demonstration script"; docs/Cassandra/demo/README.md, "What row
# 8.6's job must check"; ADR-aacruzgon-0074):
#
#   1. port      HFS's port is free before HFS starts: only curl's exit 7,
#                connection refused, counts as free;
#   2. log       a new HFS log for this run (the file must not exist yet);
#   3. confirmed --server-log, and "backend_confirmed": true in the summary;
#   4. process   the HFS this script started is still running when demo.py
#                ends;
#   5. rows      the backend holds this run's rows, counted per tenant in the
#                database itself.
#
# A run passes only when demo.py passes every step and all five checks hold.
#
#     run-demo.sh postgres|cassandra
#
# Inputs, from the environment (the workflow's slot step sets the ports and
# the project; run it by hand with your own):
#
#   DEMO_HFS_BIN      the hfs binary, built with the backend's feature
#   DEMO_HFS_PORT     the port HFS listens on, on 127.0.0.1
#   COMPOSE_PROJECT   the Compose project of the database container; this
#                     script removes it with down -v first, so it must be
#                     the caller's own
#   DB_HOST_PORT      the database's host port (CASSANDRA_HOST_PORT or
#                     PG_HOST_PORT for the Compose file)
#   RUN_DIR           a directory for this run's files; it must not hold an
#                     hfs.log yet
#
# It writes into RUN_DIR: hfs.log, demo.out (demo.py's output), report.jsonl
# (demo.py --report), rows.txt (the count's raw output) and result.json (the
# five checks, the counts and the timings, for the job's summary).
#
# It starts the database (down -v, then up --wait) and, on Cassandra, applies
# the keyspace and schema as docs/Cassandra/schema/README.md does. It stops
# HFS on every exit and leaves the database running: the caller stops it,
# with down -v, in a step that always runs.
#
# Exit status: 0 when the run passes, 1 when demo.py or a check fails, 2 when
# the run could not be done (bad inputs, the database did not start).
#
# Portable to the macOS bash 3.2, so the same script runs on a laptop.
set -uo pipefail

backend=${1:-}
case "$backend" in
postgres | cassandra) ;;
*)
	echo "usage: $0 postgres|cassandra" >&2
	exit 2
	;;
esac
for name in DEMO_HFS_BIN DEMO_HFS_PORT COMPOSE_PROJECT DB_HOST_PORT RUN_DIR; do
	if [ -z "${!name:-}" ]; then
		echo "$name is not set" >&2
		exit 2
	fi
done
if ! [ -x "$DEMO_HFS_BIN" ]; then
	echo "DEMO_HFS_BIN is not an executable: $DEMO_HFS_BIN" >&2
	exit 2
fi

# The rows a passing run leaves, per tenant, deleted resources included
# (HFS keeps their rows on both backends). PostgreSQL: 15 in tenant A and 1 in
# tenant B, 16 in all (docs/Cassandra/demo/README.md). Cassandra: the same less
# the transaction bundle's entry, which Cassandra refuses with 501 before
# applying it (schema/coverage.md section 6): 14 and 1, 15 in all, the number
# row 8.6 set from its runs on a fresh Cassandra 5.0.9 node on 2026-12-04. If
# a section of demo.py changes what it creates, change these and the README
# together.
case "$backend" in
postgres)
	compose_file=docker/postgres/docker-compose.yml
	service=postgres
	want_a=15 want_b=1
	export PG_HOST_PORT=$DB_HOST_PORT
	;;
cassandra)
	compose_file=docker/cassandra/docker-compose.yml
	service=cassandra
	want_a=14 want_b=1
	export CASSANDRA_HOST_PORT=$DB_HOST_PORT
	;;
esac
compose() { docker compose -p "$COMPOSE_PROJECT" -f "$compose_file" "$@"; }

base_url="http://127.0.0.1:$DEMO_HFS_PORT"
mkdir -p "$RUN_DIR" || exit 2
log=$RUN_DIR/hfs.log
report=$RUN_DIR/report.jsonl
result=$RUN_DIR/result.json

now() { python3 -c 'import time; print(f"{time.time():.3f}")'; }
elapsed() { python3 -c 'import sys; print(f"{float(sys.argv[2]) - float(sys.argv[1]):.1f}")' "$1" "$2"; }

# Check 2: a new log for each run. Refused before anything starts, so an old
# log can never be read as this run's.
if [ -e "$log" ]; then
	echo "$log already exists: give each run its own RUN_DIR" >&2
	exit 2
fi

# Filled in as the run goes; written to result.json on every exit.
port_free=null log_new=null backend_confirmed=null hfs_alive=null
rows_a=null rows_b=null rows_ok=null demo_status=null run_id=
db_start_s=null demo_s=null demo_steps_s=null status=2
hfs_pid=

write_result() {
	python3 - "$result" <<PY
import json, sys
def v(text):
    return None if text in ("", "null") else json.loads(text)
checks = {
    "port_free": v("$port_free"),
    "log_new": v("$log_new"),
    "backend_confirmed": v("$backend_confirmed"),
    "hfs_alive_at_end": v("$hfs_alive"),
    "rows": v("$rows_ok"),
}
json.dump({
    "backend": "$backend",
    "base_url": "$base_url",
    "run_id": "$run_id" or None,
    "status": $status,
    "passed": $status == 0,
    "demo_status": v("$demo_status"),
    "checks": checks,
    "rows": {"tenant_a": v("$rows_a"), "tenant_b": v("$rows_b"),
             "expected_a": $want_a, "expected_b": $want_b},
    "seconds": {"database_start": v("$db_start_s"), "hfs_start_and_demo": v("$demo_s"),
                "demo_steps": v("$demo_steps_s")},
}, open(sys.argv[1], "w"), indent=2)
PY
}

stop_hfs() {
	[ -n "$hfs_pid" ] || return 0
	kill "$hfs_pid" 2>/dev/null || return 0
	for _ in $(seq 30); do
		kill -0 "$hfs_pid" 2>/dev/null || return 0
		sleep 1
	done
	kill -9 "$hfs_pid" 2>/dev/null || true
}

finish() {
	stop_hfs
	write_result
	echo "result: $(cat "$result" 2>/dev/null | tr -d '\n' | tr -s ' ')"
}
trap finish EXIT

# The database, fresh for every run.
t0=$(now)
# A failed reset stops the run: up would reuse the old volume, and the
# per-tenant counts would still pass on a database that is not fresh.
if ! down_out=$(compose down -v --remove-orphans 2>&1); then
	echo "removing the $backend project's earlier containers and volume failed" >&2
	printf '%s\n' "$down_out" >&2
	exit 2
fi
if ! compose up -d --wait --wait-timeout 240; then
	echo "the $backend container did not become healthy" >&2
	compose logs --tail 100 >&2
	exit 2
fi
if [ "$backend" = cassandra ]; then
	# As docs/Cassandra/schema/README.md applies it; HFS only checks that the
	# ten tables exist and never creates them.
	compose cp docs/Cassandra/schema/keyspace-single-node.cql "$service:/tmp/" &&
		compose cp docs/Cassandra/schema/schema.cql "$service:/tmp/" &&
		compose exec -T "$service" cqlsh -f /tmp/keyspace-single-node.cql &&
		compose exec -T "$service" cqlsh -k helios -f /tmp/schema.cql || {
		echo "applying the Cassandra schema failed" >&2
		exit 2
	}
	tables=$(compose exec -T "$service" cqlsh -e \
		"SELECT count(*) FROM system_schema.tables WHERE keyspace_name = 'helios';" 2>/dev/null |
		awk '$1 ~ /^[0-9]+$/ {print $1; exit}')
	if [ "${tables:-0}" != 10 ]; then
		echo "the helios keyspace has ${tables:-no} tables, expected 10" >&2
		exit 2
	fi
fi
db_start_s=$(elapsed "$t0" "$(now)")
echo "$backend is up in $db_start_s s (Compose project $COMPOSE_PROJECT, host port $DB_HOST_PORT)"

# Check 1: the port is free. Only curl's exit 7, connection refused, counts:
# a server that stalls past the 2 s timeout is still there.
rc=0
curl -s -m 2 -o /dev/null "$base_url/metadata" || rc=$?
if [ "$rc" -ne 7 ]; then
	port_free=false
	echo "port $DEMO_HFS_PORT is not free (curl exit $rc): stop what holds it first" >&2
	status=1
	exit 1
fi
port_free=true

case "$backend" in
postgres)
	export HFS_STORAGE_BACKEND=postgres
	export HFS_DATABASE_URL="postgresql://helios:helios@127.0.0.1:$DB_HOST_PORT/helios"
	;;
cassandra)
	export HFS_STORAGE_BACKEND=cassandra
	export HFS_CASSANDRA_CONTACT_POINTS="127.0.0.1:$DB_HOST_PORT"
	;;
esac
t0=$(now)
HFS_SERVER_HOST=127.0.0.1 HFS_SERVER_PORT=$DEMO_HFS_PORT HFS_BASE_URL=$base_url HFS_LOG_LEVEL=info \
	"$DEMO_HFS_BIN" >"$log" 2>&1 &
hfs_pid=$!
log_new=true
echo "hfs started, pid $hfs_pid, log $log"

# demo.py waits for /metadata itself (--wait); its own steps then run.
demo_status=0
python3 docs/Cassandra/demo/demo.py --backend "$backend" --base-url "$base_url" \
	--wait 300 --report "$report" --server-log "$log" >"$RUN_DIR/demo.out" 2>&1 || demo_status=$?
demo_s=$(elapsed "$t0" "$(now)")
cat "$RUN_DIR/demo.out"
status=$demo_status

# Check 4: the HFS started above is still running. An HFS that cannot bind
# writes the startup line and exits 1, while whatever holds the port answers.
if kill -0 "$hfs_pid" 2>/dev/null; then
	hfs_alive=true
else
	hfs_alive=false
	wait "$hfs_pid" 2>/dev/null
	echo "the hfs this script started (pid $hfs_pid) is no longer running" >&2
	status=1
fi
stop_hfs

# Check 3, from the report's last line, and the run id the count needs.
summary=$(python3 - "$report" <<'PY'
import json, sys
try:
    rows = [json.loads(line) for line in open(sys.argv[1], encoding="utf-8")]
except (OSError, ValueError):
    rows = []
last = rows[-1] if rows else {}
if last.get("summary"):
    print(last["run_id"], "true" if last.get("backend_confirmed") else "false",
          last.get("seconds"))
PY
)
if [ -z "$summary" ]; then
	backend_confirmed=false
	echo "the report has no summary line" >&2
	status=1
else
	read -r run_id backend_confirmed demo_steps_s <<<"$summary"
	if [ "$backend_confirmed" != true ]; then
		echo "the report's summary does not have backend_confirmed true" >&2
		status=1
	fi
fi

# Check 5: the run's rows, counted in the database, deleted ones included.
# Counted whenever the run id is known, so a failed run still reports them.
if [ -n "$run_id" ]; then
	a="demo-$run_id-a" b="demo-$run_id-b"
	case "$backend" in
	postgres)
		count() {
			compose exec -T "$service" psql -U helios -d helios -Atc \
				"SELECT count(*) FROM resources WHERE tenant_id = '$1'"
		}
		;;
	cassandra)
		# ALLOW FILTERING scans the table: only this run's node holds it.
		count() {
			compose exec -T "$service" cqlsh -e \
				"SELECT count(*) FROM helios.resources WHERE tenant_id = '$1' ALLOW FILTERING;" |
				awk '$1 ~ /^[0-9]+$/ {print $1; exit}'
		}
		;;
	esac
	rows_a=$(count "$a" 2>>"$RUN_DIR/rows.txt") rows_b=$(count "$b" 2>>"$RUN_DIR/rows.txt")
	echo "$a $rows_a (expected $want_a); $b $rows_b (expected $want_b)" | tee -a "$RUN_DIR/rows.txt"
	[[ $rows_a =~ ^[0-9]+$ ]] || rows_a=null
	[[ $rows_b =~ ^[0-9]+$ ]] || rows_b=null
	if [ "$rows_a" = "$want_a" ] && [ "$rows_b" = "$want_b" ]; then
		rows_ok=true
	else
		rows_ok=false
		echo "$backend holds $rows_a and $rows_b rows for this run's tenants, expected $want_a and $want_b" >&2
		status=1
	fi
else
	rows_ok=false
	status=1
fi

exit "$status"
