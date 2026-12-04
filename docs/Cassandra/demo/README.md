# Demonstration script

`demo.py` is the demonstration from `docs/Cassandra/development-roadmap.md`: one HTTP session against a running HFS server (rows 0.9 and 8.6, Step 8). It needs Python 3.9 or later and nothing else, and it talks only to the URL it is given.

It covers create, read, vread, an update with an `If-Match` conflict, a batch bundle, a transaction bundle, token, date and URI searches with paging through `next` links, a rejected `:exact`, a delete followed by 410, and isolation between two tenants.

The script does not start anything. Start the database and HFS first, then run it. Run the commands below as a shell script, not in an interactive shell, because they use `exit`. They stop HFS and exit with the script's status under both `bash` and `bash -e`.

## Against PostgreSQL

```bash
docker compose -f docker/postgres/docker-compose.yml up -d --wait
cargo build -p helios-hfs --bin hfs --features postgres

rc=0
curl -s -m 2 -o /dev/null http://127.0.0.1:58080/metadata || rc=$?
if [ "$rc" -ne 7 ]; then
  echo "port 58080 is not free (curl exit $rc): stop what holds it first" >&2
  exit 1
fi

HFS_STORAGE_BACKEND=postgres \
HFS_DATABASE_URL=postgresql://helios:helios@127.0.0.1:55432/helios \
HFS_SERVER_PORT=58080 HFS_BASE_URL=http://127.0.0.1:58080 \
./target/debug/hfs > target/demo-hfs.log 2>&1 &
HFS_PID=$!

status=0
python3 docs/Cassandra/demo/demo.py --backend postgres --wait 120 --server-log target/demo-hfs.log || status=$?
kill "$HFS_PID" || status=1
exit "$status"
```

## Against Cassandra

Apply the schema once, as `docs/Cassandra/schema/README.md` says; HFS only checks that the ten tables exist and never creates them.

```bash
cargo build -p helios-hfs --bin hfs --features cassandra

rc=0
curl -s -m 2 -o /dev/null http://127.0.0.1:58080/metadata || rc=$?
if [ "$rc" -ne 7 ]; then
  echo "port 58080 is not free (curl exit $rc): stop what holds it first" >&2
  exit 1
fi

HFS_STORAGE_BACKEND=cassandra \
HFS_CASSANDRA_CONTACT_POINTS=127.0.0.1:59042 \
HFS_SERVER_PORT=58080 HFS_BASE_URL=http://127.0.0.1:58080 \
./target/debug/hfs > target/demo-hfs.log 2>&1 &
HFS_PID=$!

status=0
python3 docs/Cassandra/demo/demo.py --backend cassandra --wait 120 --server-log target/demo-hfs.log || status=$?
kill "$HFS_PID" || status=1
exit "$status"
```

The whole script passes there since Steps 6a to 6d landed: on `main` at `3681a42c8` (2026-12-04), 74 of 74 with `--server-log` and `backend_confirmed` true, on a fresh Cassandra 5.0.9 node from `docker/cassandra/`.

## Options

| Option | Meaning |
| --- | --- |
| `--backend postgres\|cassandra` | Required. Which backend's documented answers to expect. It does not verify the server: see "Confirming the backend". |
| `--base-url URL` | The HFS URL. Default `http://127.0.0.1:58080`. |
| `--wait SECONDS` | Retry `GET /metadata` for this long before starting. Default: no wait. |
| `--timeout SECONDS` | One request's timeout. Default 60. |
| `--report FILE` | Also write JSON Lines: one object per step, then a summary object with `"summary": true`. |
| `--server-log FILE` | HFS's log. Adds a step that checks the backend, URL and port it says HFS was started with. |

Set `HFS_BASE_URL` to the same URL as `--base-url`. HFS builds `next` links from it, and the script fails a paging step whose link points anywhere else, because it promises to talk only to the URL it was given.

Port 58080 is used by nothing in `.github/workflows/` or `docker/`.

## Confirming the backend

`--backend` only chooses which answers to expect. `/metadata` and `/health` do not name the storage backend, so a SQLite HFS passes every step of `--backend postgres`, and an HFS left running on the port answers in place of the one you meant to start.

`--server-log` covers the first gap as far as a log can. It reads the last `Starting Helios FHIR Server` line of HFS's log, which HFS writes at `info`, the default level, and adds a step that requires `storage_backend` to equal `--backend`, `public_base_url` to equal `--base-url`, and `port` to equal the port in `--base-url`. The report's summary then has `"backend_confirmed": true`. Without the option it is `false`, and the run says so. Because the ports must match, the option is for a server the script reaches directly: through a proxy on another port, the step fails and says so.

The log says what HFS was started with, not who answers on the port. HFS writes that line before it connects to its database and before it binds, so `backend_confirmed` means only that the log matches this run.

Two checks narrow the second gap, and the caller makes both: the script does not compare the log with anything the server reports.

- **Before starting HFS, refuse a port that is not free,** as the commands above do. Only curl's exit 7, connection refused, counts as free. A server that stalls past curl's 2 s timeout is still there, so any other failure refuses too. Otherwise an old HFS answers while the new one is still starting, and the script can finish with every step passed and `"backend_confirmed": true` before the new one tries to bind.
- **Once the script ends, check that the HFS you started is still running.** An HFS that cannot bind its port writes that same line and then exits 1, while whatever holds the port keeps answering. `kill "$HFS_PID"` in the commands above fails in that case, and they exit 1; a CI job must fail on it.

### What row 8.6's job must check

Row 8.6's job needs all five, and a run passes only with all five:

1. the refusal of a port that is not free;
2. a new log file for each run;
3. `--server-log`, with `"backend_confirmed": true` in the summary;
4. the process check;
5. the row count: the backend holds this run's rows.

The first four narrow the gap without closing it: a server that starts listening just after the refusal can still pass them. Only the database shows which backend stored a run. The script talks only to the URL it is given, so the job does this count itself.

Add `--report target/demo-report.jsonl` to the script's command and put this between the `kill` and the `exit`. It counts only when the script passed, so a failed run keeps its exit status.

```bash
if [ "$status" -eq 0 ]; then
  if run_id=$(python3 -c '
import json, sys
summary = [json.loads(line) for line in open(sys.argv[1])][-1]
assert summary["summary"] and summary["backend_confirmed"]
print(summary["run_id"])
' target/demo-report.jsonl); then
    rows=$(docker compose -f docker/postgres/docker-compose.yml exec -T postgres \
      psql -U helios -d helios -Atc "SELECT count(*) FROM resources WHERE tenant_id LIKE 'demo-$run_id-%'")
    if [ "$rows" != 16 ]; then
      echo "PostgreSQL holds $rows rows for this run, expected 16" >&2
      status=1
    fi
  else
    echo "the report's summary does not have backend_confirmed true" >&2
    status=1
  fi
fi
```

A run leaves 16 rows on PostgreSQL: 15 in tenant `demo-<run id>-a` and 1 in `demo-<run id>-b`, deleted resources included, because HFS keeps their rows. If a section changes what it creates, change the 16 here, the 15 below, and `want_a` and `want_b` in `.github/scripts/demo-ci/run-demo.sh`, which holds the per-tenant counts for both backends.

A run leaves 15 rows on Cassandra: 14 in tenant `demo-<run id>-a` and 1 in `demo-<run id>-b`, deleted resources included, because the backend never deletes a `resources` row (a delete writes a marker). That is PostgreSQL's 16 less the transaction bundle's entry, which Cassandra refuses with 501 before applying any entry. Row 8.6 set the 15 on 2026-12-04 from seven passing runs on fresh Cassandra 5.0.9 nodes, every one 14 and 1: one through the commands above and six through the CI job's script. A run on 2026-11-09 had left the same 15. The job counts each tenant with `SELECT count(*) FROM helios.resources WHERE tenant_id = 'demo-<run id>-a' ALLOW FILTERING;` and the same for `-b`; `ALLOW FILTERING` scans the table, which is cheap only because the job's node is fresh.

## In CI

Row 8.6's job is `Demonstration script on PostgreSQL and Cassandra (report only)`, in `.github/workflows/demo.yml`. It runs on every pull request to `main`, on every push to `main` and by hand, on `[self-hosted, hfs-cassandra-light]`. It is report only: not a required check, so a failure shows on the pull request but blocks nothing.

It builds one `hfs` with `--no-default-features --features R4,postgres,cassandra`, then runs `.github/scripts/demo-ci/run-demo.sh` once per backend, PostgreSQL first. Each run starts a fresh database (`down -v`, then `up --wait`; on Cassandra the keyspace and schema are applied as `docs/Cassandra/schema/README.md` says) and a fresh `hfs`, and makes the five checks above. It checks the row count per tenant: 15 and 1 on PostgreSQL, 14 and 1 on Cassandra. Its ports are its own and below Linux's ephemeral range, not 58080: 29942 for the Cassandra node, 29943 for PostgreSQL and 29944 for `hfs`, plus 10 for each runner slot (`docker/cassandra/README.md`, "CI host ports").

The run's page shows both runs: the five checks, the row counts, the steps passed, the timings, any failed step and the slowest requests. The artifact `ci-report-demo` holds each run's files under `inputs/demo/<backend>/`: `demo.out` (the script's output), `report.jsonl`, `hfs.log`, `rows.txt` and `result.json`.

The script runs on a laptop too, with your own Compose project and ports. Run it from the repository root: its paths (`docker/…`, `docs/…`) are relative to it, and from another directory Compose cannot find its file, so the run stops with "the postgres container did not become healthy" (or the cassandra one), which hides the real cause:

```bash
cargo build -p helios-hfs --bin hfs --no-default-features --features R4,postgres,cassandra
DEMO_HFS_BIN=target/debug/hfs DEMO_HFS_PORT=58080 \
COMPOSE_PROJECT=demo-pg DB_HOST_PORT=55432 RUN_DIR=target/demo/postgres-1 \
  bash .github/scripts/demo-ci/run-demo.sh postgres
docker compose -p demo-pg -f docker/postgres/docker-compose.yml down -v
```

Use `cassandra` and the Cassandra node's port for the other backend. `RUN_DIR` must be new for each run, and the script removes the named Compose project's volume before it starts, so name a project of your own.

## Output

Each step prints its name, the request, the expected and actual status, the time it took, and where the expected status is documented, followed by any problem. The last line counts the steps.

The exit status is 0 when every step passed, 1 when any failed, and 2 when the script could not start: bad arguments or, with `--wait`, no server answering in time. Without `--wait`, a server that does not answer is a run of failed steps, so 1.

Each section makes its own resources, so a failure in one does not stop the others. They do share tenant A, which is why only the search section's patients have a gender or a birth date: `Patient?gender=male` carries no run marker. Inside a section, a step whose result later steps need stops that section, and the run records this as a failed step.

Every run makes new tenant names (`demo-<run id>-a` and `-b`) and new resource ids and search values, so it depends on nothing an earlier run left, and two runs never clash.

## Where the backends differ

Three steps have a different documented answer on each backend. The script states both and checks the one for `--backend`.

| Step | PostgreSQL | Cassandra | Why |
| --- | --- | --- | --- |
| transaction bundle | 200, `transaction-response` | 501, `not-supported` | Cassandra has no atomic transaction across partitions, so the REST layer refuses the bundle before applying any entry: `schema/coverage.md` section 6, "Transaction Bundle"; `crates/rest/src/handlers/batch.rs`, `AtomicityUnsupported`. R4 says a server without transactions SHOULD answer 400 ([http.html#transaction](https://hl7.org/fhir/R4/http.html#transaction)); HFS answers 501, and the script checks what HFS documents. |
| reading the transaction's entry back | 200, it was applied | 404, nothing was applied | The refusal comes before any entry is applied (`schema/coverage.md` section 6), so a 501 that had applied the entry fails here. |
| `Patient?family:exact=Smith` | 200, whole-string match | 400 | R4 defines `:exact` for string parameters only. PostgreSQL implements it. Cassandra has no string search, so its type check refuses the parameter: `schema/coverage.md` section 6. |

`:exact` on a token parameter (`Patient?gender:exact=female`) is a 400 on both, from the REST layer, before any backend runs.
