# Failure tests

The failure tests of `docs/Cassandra/development-roadmap.md`, "## 6. Failure tests", as scripts with expected outputs (section 11, "Automated tests"). Roadmap row 8.1 runs them on the single node and row 8.3 on the three-node cluster. Step 8's exit criterion asks for a committed failure-test log, and [`single/run.py`](single/run.py) writes the single node's.

- **`single/`**: the single-node scripts (row 8.1), with their runner and `expected/` files.
- **[`cluster/`](cluster/README.md)**: the three-node scripts (row 8.3), with their own README, runner and `expected/` files.
- **`crates/persistence/src/backends/cassandra/crash_tests.rs`**: the in-process crash tests. They kill or pause Helios at a precise point of its write path with a checkpoint compiled into the test build (ADR-sam-michaels-0006, RV15, RV17). The required job `Cassandra schema (single node)` runs them in its `cargo test --lib backends::cassandra` step (`.github/workflows/fmt-clippy-cassandra.yml`), and `single/run.py --crash-tests` runs them again and writes them into the log.

## The 15 rows

Each section 6 row maps to the test or script that checks it.

| # | Section 6 row | Single node (8.1) | Three nodes (8.3) |
| --- | --- | --- | --- |
| 1 | Intent then crash | `crash_tests::intent_then_crash_is_swept_and_changes_nothing` (precise point); `single/kill9_hfs.py` (random point) | [`cluster/`](cluster/README.md) |
| 2 | CAS then crash | `crash_tests::cas_then_crash_on_create_is_readable_at_once_and_indexed_after_the_sweep` and `cas_then_crash_on_update_is_hidden_from_search_until_the_sweep` (precise point; search and `count` before and after the sweep); `sweeper.rs` `a_crash_after_the_cas_heals_within_poll_plus_grace` (the running sweeper's bound); `single/kill9_hfs.py` (random point) | [`cluster/`](cluster/README.md) |
| 3 | Batch partially applied | n/a: a cluster row | [`cluster/`](cluster/README.md) |
| 4 | Concurrent updates | `single/row04_concurrent_updates.py` (32 clients through `hfs`, with and without `If-Match`); `crash_tests::concurrent_updates_end_with_the_index_equal_to_a_fresh_extraction` (32 unconditional writers in process) | [`cluster/`](cluster/README.md) (accepts 504) |
| 5 | CAS then crash, then superseded | `crash_tests::cas_then_crash_then_superseded_loses_no_version_and_leaves_no_old_row`, `two_crashes_in_a_row_lose_nothing`; `single/kill9_hfs.py` | [`cluster/`](cluster/README.md) |
| 6 | Sweeper outage | `crash_tests::sweeper_outage_processes_two_hour_old_intents_on_startup` | [`cluster/`](cluster/README.md) |
| 7 | Stale batch ordering | `crash_tests::stale_batch_ordering_ignores_the_late_writer` | [`cluster/`](cluster/README.md) |
| 8 | Paused writer, then a crashed successor (G40) | `crash_tests::a_paused_writer_after_a_crashed_successor_leaves_no_row_of_its_version` | [`cluster/`](cluster/README.md) |
| 9 | Revive missed by one replica (G39) | n/a: a cluster row | [`cluster/`](cluster/README.md) |
| 10 | Stale batch ordering after a registry change | `crash_tests::stale_batch_ordering_after_a_registry_change_leaves_no_row_of_the_late_version` | [`cluster/`](cluster/README.md) |
| 11 | Node down, RF 3 | n/a: a cluster row | [`cluster/`](cluster/README.md) |
| 12 | Partition, RF 3 | n/a: a cluster row | [`cluster/`](cluster/README.md) |
| 13 | Restart | `single/row13_restart.py` | (single node only in section 6's table) |
| 14 | Node kill, RF 1 | `single/row14_node_kill.py` | n/a: RF 1 |
| 15 | Tombstone pressure | `single/row15_tombstone_pressure.py` | n/a |

**Why rows 1, 2 and 5 have two tests.** Section 6 says "Helios killed" at a named step of the write path. A real `hfs` process can be killed there only through a fault seam compiled into the binary, and none exists: the checkpoints are `#[cfg(test)]` (`cassandra/mod.rs`). So the precise points are the in-process tests, which RV17 accepted ("Step 5 owns in-process versions of the eight section 6 rows that kill or pause Helios"). `single/kill9_hfs.py` adds what a real process gives: `kill -9` of `hfs` at a random point under load, three times, each followed by the grace-0 sweep and the consistency check. It reports how many in-flight writes each kill caught after their CAS with no version row yet, which is row 2's state.

## The single-node scripts

Each script starts its own `hfs` and writes under its own `test-ft-<row>-<run id>` tenant through the REST API (`X-Tenant-ID`), the way a client does. Each one prints three kinds of line:

- `check: <name> ... PASS|FAIL`;
- `measure: <key>=<value>`;
- `verdict: PASS|FAIL`.

The check and verdict lines must equal `expected/<row>.txt`, whose comment lines quote the section 6 row. The measures are the numbers section 6 and section 7 ask to record. They are not compared, because they vary from run to run.

| Script | What it does | Time on an Apple-silicon Mac |
| --- | --- | --- |
| `row04_concurrent_updates.py` | 10 rounds of 32 `PUT`s with `If-Match` on one id, then a stale `If-Match` with no race as a control, then 3 rounds of 32 unconditional `PUT`s on another id. Then the history read by `vread` (Cassandra answers `_history` with 501), a token search, `count`, and the consistency check. | about 1 min |
| `row13_restart.py` | Loads 60 Patients with three versions each, and deletes one in ten. Records every read and vread, `count` and five searches. Then runs `nodetool drain`, `docker stop` and `docker start`, and compares. The same `hfs` process has to reconnect. | about 1.5 min |
| `kill9_hfs.py` | Three times: 16 writers create, update and delete; `kill -9` of `hfs` at a random point; the in-flight writes read before any sweep; the grace-0 sweep and the consistency check; then every acknowledged write, `vread` with no gap, search by the current version only, and `count`. | about 6 min |
| `row14_node_kill.py` | 8 writers through `hfs`, with each acknowledgement time logged. Then `docker kill -s KILL` of the node 12 to 25 s in, and `docker start`. Checks that the lost writes are a suffix of each client's acknowledged writes and fall within 10 s, and that no write sent after a lost acknowledgement survived, a clean cut. Then the bodies; before the sweep, `vread` (only a current version's row may be missing: a CAS that survived its version row, row 2's state) and search for the lost writes; then the sweep and consistency check, `vread` with no gap, search and `count`. Writes every operation to `row14-ops-<run>.jsonl`. | about 4 min |
| `row15_tombstone_pressure.py` | 1,000 Patients, then 8 clients updating random ones for 10 minutes. Runs `count` every minute, then `count` and a `birthdate` scan paged to its end, then `tablestats` of `resources_by_type`, `date_index` and `date_index_by_end`, and the node log's tombstone warnings. Runs last: its tenant holds so many tombstones that every later consistency check would scan them. | about 12 min |

`run.py` runs them in that order, after the crash tests if `--crash-tests` is given. It writes the log as Markdown, `--log`, with the JSON beside it. Its exit status is 1 if any row fails.

### Setup

You need Python 3.9 or later, Docker, a node of `docker/cassandra/docker-compose.yml` with its own Compose project and host port, and `hfs` built with the `cassandra` feature. Never use the shared node on 59042: the consistency check sweeps every `test-` tenant at grace 0 and refuses that port.

```bash
export CARGO_BUILD_JOBS=4 CARGO_PROFILE_DEV_DEBUG=line-tables-only
cargo build -p helios-hfs --no-default-features --features R4,cassandra --bin hfs
cargo test -p helios-persistence --features cassandra --lib --no-run   # the consistency check's binary

export FT_CONTAINER=ft-single-cassandra-1 FT_CQL=127.0.0.1:39042 \
       FT_HFS_BIN="$PWD/target/debug/hfs" FT_HFS_PORT=39080 FT_OUT="$PWD/target/failure-tests"
python3 docs/Cassandra/failure-tests/single/run.py --fresh-node --compose-project ft-single \
  --cql-port 39042 --crash-tests --log target/failure-tests/failure-test-log.md
```

`--fresh-node` runs `docker compose down -v` on that project, starts it again on that port, and applies `keyspace-single-node.cql` and `schema.cql` through `docker exec ... cqlsh`. One script can run alone with the same variables: `python3 docs/Cassandra/failure-tests/single/row13_restart.py`.

| Variable | Default | Meaning |
| --- | --- | --- |
| `FT_CONTAINER` | (required) | The node's container: `docker exec`, `kill`, `stop` and `start` act on it. |
| `FT_CQL` | (required) | `host:port` of its native port, as `hfs` and the consistency check reach it. |
| `FT_HFS_BIN` | (required) | The `hfs` binary. |
| `FT_HFS_PORT` | `39080` | The port each script starts `hfs` on. It must be free: a script refuses to start if anything answers there. |
| `FT_OUT` | `./ft-out` | Logs: `hfs` logs, the consistency-check logs, one JSON file per script, and row 14's operations. |
| `FT_RUN_ID` | the time | Suffix of every tenant name. |
| `FT_CHECK_CMD` | see below | The consistency check, run by the shell from the current directory. |
| `FT_SEED` | random | Seeds the kill times and row 15's updates. Each script prints the seed it used. |
| `FT_ROUNDS`, `FT_UNCOND_ROUNDS` | 10, 3 | Row 4's rounds. |
| `FT_RESOURCES` | 60 (row 13), 1000 (row 15) | Patients loaded. |
| `FT_WRITERS`, `FT_KILLS`, `FT_KILL_MIN`, `FT_KILL_MAX` | 8 / 16, 3, 12 / 3, 25 / 10 | Row 14's and `kill9_hfs.py`'s load and kill window, in seconds. |
| `FT_CLIENTS`, `FT_DURATION`, `FT_RATE`, `FT_PROBE` | 8, 600, 0 (no limit), 60 | Row 15's load. |

The `expected/` files assume the defaults: a different `FT_RESOURCES` changes row 15's check names, and a different `FT_KILLS` changes the number of `kill9` checks.

### The consistency check

Every script ends with RV22's post-suite check (ADR-sam-michaels-0006), as the required job runs it. It sweeps every `test-` tenant once at grace 0, then runs the index consistency check over them: the stored keys against a fresh extraction of every version, no intent left, and no failed scan. It runs only once no writer is left, so the script stops its `hfs` first. The default `FT_CHECK_CMD` is:

```bash
HFS_TEST_POST_SUITE_URL=$FT_CQL HFS_TEST_POST_SUITE_STRICT=1 \
cargo test -p helios-persistence --features cassandra --lib -- \
  --ignored --exact backends::cassandra::sweeper::post_suite::post_suite_sweep_and_check --nocapture
```

The script sets the two variables itself. A check passes only if that test ran once and printed `[post-suite-verdict pass=true]`.

## In CI

`.github/workflows/cassandra-failure-tests.yml` runs `single/run.py --crash-tests` on a fresh node. It is report only: it is not a required check. It runs nightly, by dispatch, and on a pull request that changes these scripts or the workflow, and uploads the log, the JSON and every script's output. Its Compose project is `hfs-cassandra-failure`. Its node's host port is 29342 and its `hfs` port 29343, plus 10 × `HFS_CI_SLOT` (`docker/cassandra/README.md`, "CI host ports").
