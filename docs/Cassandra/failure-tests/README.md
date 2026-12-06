# Failure tests

The failure tests of `docs/Cassandra/development-roadmap.md`, "## 6. Failure tests", as scripts with expected outputs (section 11, "Automated tests"). Roadmap row 8.1 runs them on the single node and row 8.3 on the three-node cluster. Step 8's exit criterion asks for a committed failure-test log, and [`single/run.py`](single/run.py) writes the single node's.

- **`single/`**: the single-node scripts (row 8.1), with their runner and `expected/` files.
- **`cluster/`**: the three-node scripts (row 8.3), with their own README (`cluster/README.md`), runner and `expected/` files, and section 7's sub-quorum `count` trigger (`row12_partition.py`).
- **`crates/persistence/src/backends/cassandra/crash_tests.rs`**: the in-process crash tests. They kill or pause Helios at a precise point of its write path with a checkpoint compiled into the test build (ADR-sam-michaels-0006, RV15, RV17). The required job `Cassandra schema (single node)` runs them in its `cargo test --lib backends::cassandra` step (`.github/workflows/fmt-clippy-cassandra.yml`), and `single/run.py --crash-tests` runs them again and writes them into the log.

## The 15 rows

Each section 6 row maps to the test or script that checks it.

| # | Section 6 row | Single node (8.1) | Three nodes (8.3) |
| --- | --- | --- | --- |
| 1 | Intent then crash | `crash_tests::intent_then_crash_is_swept_and_changes_nothing` (precise point); `single/kill9_hfs.py` (random point) | the same `crash_tests`, on three nodes by a dispatch of `cassandra-three-node.yml` with `lib_filter=crash_tests` (`cluster/README.md`) |
| 2 | CAS then crash | `crash_tests::cas_then_crash_on_create_is_readable_at_once_and_indexed_after_the_sweep` and `cas_then_crash_on_update_is_hidden_from_search_until_the_sweep` (precise point; search and `count` before and after the sweep); `a_writer_killed_between_its_version_row_and_its_index_rows_heals_after_the_sweep` (killed after step 4, before step 5); `an_applied_write_answered_504_is_finished_by_the_sweeper` (a CAS that applied but answered 504, issue #77); `sweeper.rs` `a_crash_after_the_cas_heals_within_poll_plus_grace` (the running sweeper's bound); `single/kill9_hfs.py` (random point) | the same `crash_tests`, on three nodes by a dispatch of `cassandra-three-node.yml` with `lib_filter=crash_tests` (`cluster/README.md`) |
| 3 | Batch partially applied | n/a: a cluster row | `cluster/row03_batch_coordinator_kill.py` |
| 4 | Concurrent updates | `single/row04_concurrent_updates.py` (32 clients through `hfs`, with and without `If-Match`); `crash_tests::concurrent_updates_end_with_the_index_equal_to_a_fresh_extraction` (32 unconditional writers in process) | `cluster/row04_concurrent_updates.py` (accepts 504) |
| 5 | CAS then crash, then superseded | `crash_tests::cas_then_crash_then_superseded_loses_no_version_and_leaves_no_old_row`, `two_crashes_in_a_row_lose_nothing`; `single/kill9_hfs.py` | the same `crash_tests`, on three nodes by a dispatch of `cassandra-three-node.yml` with `lib_filter=crash_tests` (`cluster/README.md`) |
| 6 | Sweeper outage | `crash_tests::sweeper_outage_processes_two_hour_old_intents_on_startup` | the same `crash_tests`, on three nodes by a dispatch of `cassandra-three-node.yml` with `lib_filter=crash_tests` (`cluster/README.md`) |
| 7 | Stale batch ordering | `crash_tests::stale_batch_ordering_ignores_the_late_writer` | the same `crash_tests`, on three nodes by a dispatch of `cassandra-three-node.yml` with `lib_filter=crash_tests` (`cluster/README.md`) |
| 8 | Paused writer, then a crashed successor (G40) | `crash_tests::a_paused_writer_after_a_crashed_successor_leaves_no_row_of_its_version` | the same `crash_tests`, on three nodes by a dispatch of `cassandra-three-node.yml` with `lib_filter=crash_tests` (`cluster/README.md`) |
| 9 | Revive missed by one replica (G39) | n/a: a cluster row | `cluster/row09_revive_missed.py` |
| 10 | Stale batch ordering after a registry change | `crash_tests::stale_batch_ordering_after_a_registry_change_leaves_no_row_of_the_late_version` | the same `crash_tests`, on three nodes by a dispatch of `cassandra-three-node.yml` with `lib_filter=crash_tests` (`cluster/README.md`) |
| 11 | Node down, RF 3 | n/a: a cluster row | `cluster/row11_node_down.py` (`stop`, `kill`, and `none`, the control) |
| 12 | Partition, RF 3 | n/a: a cluster row | `cluster/row12_partition.py` |
| 13 | Restart | `single/row13_restart.py` | (single node only in section 6's table) |
| 14 | Node kill, RF 1 | `single/row14_node_kill.py`: `row14` checks it under `commitlog_sync: batch`; `row14periodic` records it under `periodic` (see "Rows 14 and 15") | n/a: RF 1 |
| 15 | Tombstone pressure | `single/row15_tombstone_pressure.py`: `row15` at 100 updates/s; `row15limit` past the limit, a clean 503 (see "Rows 14 and 15") | n/a |

**Why rows 1, 2 and 5 have two tests.** Section 6 says "Helios killed" at a named step of the write path. A real `hfs` process can be killed there only through a fault seam compiled into the binary, and none exists: the checkpoints are `#[cfg(test)]` (`cassandra/mod.rs`). So the precise points are the in-process tests, which RV17 accepted ("Step 5 owns in-process versions of the eight section 6 rows that kill or pause Helios"). `single/kill9_hfs.py` adds what a real process gives: `kill -9` of `hfs` at a random point under load, three times, each followed by the grace-0 sweep and the consistency check. It reports how many in-flight writes each kill caught after their CAS with no version row yet, which is row 2's state.

## The single-node scripts

Each script starts its own `hfs` and writes under its own `test-ft-<row>-<run id>` tenant through the REST API (`X-Tenant-ID`), the way a client does. Each one prints three kinds of line:

- `check: <name> ... PASS|FAIL`;
- `record: <name> ... held|BROKEN`, a property observed and reported without failing on it (`row14periodic`, and whether `row15limit`'s 503 names the tombstone limit);
- `measure: <key>=<value>`;
- `verdict: PASS|FAIL`.

The check and verdict lines must equal `expected/<row>.txt`, whose comment lines quote the section 6 row. The measures are the numbers section 6 and section 7 ask to record. They are not compared, because they vary from run to run, and neither are the record lines. The log lists each row's record lines under its measures.

### Rows 14 and 15

Both rows found that section 6's expected outcome does not hold as written, on #193 (2026-12-04, Cassandra 5.0.9, an Apple-silicon Mac), and Alan decided how the scripts treat each.

**Row 14: `batch` is checked, `periodic` is recorded.** Section 6 expects a clean prefix of lost writes and "no index row for a resource whose CAS was lost ... (inferred from the shared commit log, to be measured here)". Under the shipped `commitlog_sync: periodic` the commit log is cut at its last sync, but a table flushed to an SSTable after that sync keeps its writes. After the kill the tables disagree: a resource can read at a version that `vread`, search and `count` do not have, and no intent is left for the sweeper to repair most of it. Forcing that flush 2 s before the kill, `periodic` lost 907 to 1,155 acknowledged writes in 3 of 3 runs, and the consistency check then found 542 to 8,191 defects. With the same flush, `batch` (2 runs) and `group` with a 10 ms window (5 runs) lost no acknowledged write and found no defect. Under `group` and `batch`, Cassandra 5.0.9's commit-log add waits for the sync before any memtable is written, so no flushed table can hold a write that the commit log lost. Alan's decision, option (b): a single node under `periodic` is not durable across tables after a `kill -9`. `batch` closed it in every run, and RF 3 is the production answer. So:

- `row14` runs the test node with `commitlog_sync: batch` and must pass. That is a setting on the test node only: `ftlib.set_commitlog_sync` edits the container's own `cassandra_latest.yaml` and restarts the node. Nothing in `docker/cassandra/` and no backend code changes.
- `row14periodic` runs the same scenario under `periodic` and records what it finds, lost writes and disagreements included, without failing the job.
- The benchmark stays on `periodic`, which ADR-aacruzgon-0001 took with the shipped `cassandra_latest.yaml` and ADR-aacruzgon-0005 kept over `group` and `batch`. On the Mac under this load, `batch` acknowledged about 195 writes/s at a p50 of 38 ms, against `periodic`'s 770 writes/s at 10 ms. Those figures are not benchmark numbers (ADR-aacruzgon-0002).

**Row 15: a clean 503 past the limit, success at 100 updates/s.** Every update leaves tombstones in its type's `resources_by_type` partition, which `count` reads, and they stay for `gc_grace_seconds`, 3 h. Once about 100,000 updates of one type fall within 3 h, `count` passes `tombstone_failure_threshold` and `hfs` answers 503 (`READ_TOO_MANY_TOMBSTONES`), as ADR-aacruzgon-0027 G8 predicts. At about 775 updates/s, in 4 runs with `count` a minute apart, the last 200 came after 93,222 to 98,458 updates and the first 503 after 139,744 to 147,680. At 100 updates/s, 10 minutes made 60,072 updates and every check passed; `tablestats` put the largest read of `resources_by_type` at 61,214 tombstones. So the limit depends on the volume within 3 h, not on the rate. Alan's decision: `row15` asserts success at 100 updates/s. `row15limit` asserts that past the limit the failure is clean: a 503 with an OperationOutcome and `Retry-After`, within a bounded time, never a hang or a 500, while `hfs` keeps answering other requests. It reports the update count and tombstones at which the 503 came, as a measured limit for section 7. The OperationOutcome does not name the tombstone limit: it says "Cassandra cannot serve the request right now" (`errors.rs`, `unavailable()`), and the script records that rather than failing on it. `row15limit` does check, on every 503 (the first `count` that fails, the two after it, and a date scan that ends in one), its issue code, `transient`, and its `Retry-After: 5`, because that is today's answer. Both mislead for a condition that lasts until the tombstones pass `gc_grace_seconds` (3 h): a retry 5 s later meets the same tombstones. Alan decided (2026-12-04) to report the gap in Step 8 and fix it after Step 8, with a distinct issue code and retry time carried through the shared error types, in a PR and ADR of its own; that check and `expected/row15limit.txt` change with the fix.

**Which variant runs where.** The nightly job runs all four: `row14`, `row14periodic`, `row15` (10 minutes at 100 updates/s) and `row15limit` (until the first 503, at most 10 minutes). Together they took 18.5 minutes of a 24-minute run on `acruzdebian`, the CI runners' host (2026-12-04). The 3 h case, the volume a slower rate needs to reach the limit, runs in neither the job nor the scripts' defaults. `FT_DURATION` and `FT_RATE` run it by hand.

| Script | What it does | Time on an Apple-silicon Mac |
| --- | --- | --- |
| `row04_concurrent_updates.py` | 10 rounds of 32 `PUT`s with `If-Match` on one id, then a stale `If-Match` with no race as a control, which must answer 412, then 3 rounds of 32 unconditional `PUT`s on another id, where each 409 must name, as the version it expected, one at least 3 past the round's start: four turns, each reading a newer version, so four definite misses. Then the history read by `vread` (Cassandra answers `_history` with 501), a token search, `count`, and the consistency check. | about 1 min |
| `row13_restart.py` | Loads 60 Patients with three versions each, and deletes one in ten. Records every read and vread, `count` and five searches. Then runs `nodetool drain`, `docker stop` and `docker start`, and compares. The same `hfs` process has to reconnect. | about 1.5 min |
| `kill9_hfs.py` | Three times: 16 writers create, update and delete; `kill -9` of `hfs` at a random point, with at least one write acknowledged before it and every writer still writing when it comes; the in-flight writes read before any sweep; the grace-0 sweep and the consistency check; then every acknowledged write, `vread` with no gap (a deleted id's too, up to its delete), search by the current version only, and `count`. | about 6 min |
| `row14_node_kill.py`, as `row14` | Switches the node to `commitlog_sync: batch` and restarts it. Then 8 writers through `hfs`, with each acknowledgement time logged; `nodetool flush helios resources` 2 s before the kill; `docker kill -s KILL` of the node 12 to 25 s in, and `docker start`. Checks that no acknowledged write was lost (and, if one was, that the lost ones are a suffix of each client's acknowledged writes within 10 s, with a clean cut across clients). Then the bodies; before the sweep, `vread` (only a current version's row may be missing: a CAS that survived its version row, row 2's state) and search for the lost writes; then the sweep and consistency check, every acknowledged write, `vread` with no gap, search and `count`. Writes every operation to `row14-ops-<run>.jsonl`. | about 3 min |
| `row14_node_kill.py`, as `row14periodic` | The same scenario under `periodic`, which it switches the node back to. The same properties are `record:` lines, which never fail the row; only the node's mode, `hfs` reconnecting and the load are checks. | about 4 min |
| `row15_tombstone_pressure.py`, as `row15` | 1,000 Patients, then 8 clients updating random ones at 100 updates/s in all for 10 minutes. Runs `count` every minute, then `count` and a `birthdate` scan paged to its end, then `tablestats` of `resources_by_type`, `date_index` and `date_index_by_end`, and the node log's tombstone warnings and aborts (a warning gives a read's exact tombstones, `tablestats` only a histogram bucket). | about 12 min |
| `row15_tombstone_pressure.py`, as `row15limit` | 1,000 Patients, then 8 clients updating as fast as they go, with `count` every 10 s until it fails (at most 10 minutes). Checks that the failure is a clean 503 within 30 s and stays one; that each 503 `count` has its own `READ_TOO_MANY_TOMBSTONES` line in the `hfs` log, stamped within that request, and the node logged the abort for this tenant; and that `hfs` keeps answering other requests. Then the date scan, `tablestats` and the logs. Runs last: its tenant is past `tombstone_failure_threshold` on purpose. | about 3 min |

`run.py` runs them in that order, whatever order `--rows` names them in, after the crash tests if `--crash-tests` is given. Each of the variants is a row of its own in `--rows` and in the log, with its own `expected/` file. It writes the log as Markdown, `--log`, with the JSON beside it. Its exit status is 1 if any row fails.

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
| `FT_CQL` | (required) | `host:port` of its native port, as `hfs` and the consistency check reach it. Every script exits unless it reaches `FT_CONTAINER`: a host port Docker publishes for the container's 9042, or the container's own address with 9042. A port published on any address (`0.0.0.0`, `::`) counts only with a host on this machine. |
| `FT_HFS_BIN` | (required) | The `hfs` binary. |
| `FT_HFS_PORT` | `39080` | The port each script starts `hfs` on. It must be free: a script refuses to start if anything answers there. |
| `FT_OUT` | `./ft-out` | Logs: `hfs` logs, the consistency-check logs, one JSON file per script, and row 14's operations. |
| `FT_RUN_ID` | the time | Suffix of every tenant name. |
| `FT_CHECK_CMD` | see below | The consistency check, run by the shell from the current directory. |
| `FT_SEED` | random | Seeds the kill times and row 15's updates. Each script prints the seed it used. |
| `FT_ROUNDS`, `FT_UNCOND_ROUNDS` | 10, 3 | Row 4's rounds. |
| `FT_RESOURCES` | 60 (row 13), 1000 (row 15) | Patients loaded. |
| `FT_WRITERS`, `FT_KILLS`, `FT_KILL_MIN`, `FT_KILL_MAX` | 8 / 16, 3, 12 / 3, 25 / 10 | Row 14's and `kill9_hfs.py`'s load and kill window, in seconds. |
| `FT_FLUSH_BEFORE_KILL`, `FT_FLUSH_LEAD` | `helios resources`, 2 | Row 14's `nodetool flush` arguments, and how many seconds before the kill it runs; `none` for no flush. |
| `FT_ROW14_RECORD`, `FT_ROW14_SYNC` | set by `run.py` | `1` makes row 14 the recorded variant. `FT_ROW14_SYNC` is the commit-log mode it runs the node with (`batch` or `periodic`); set it in the environment to override `run.py`'s, for a mutant run. |
| `FT_ROW15_LIMIT` | set by `run.py` | `1` makes row 15 the limit variant. |
| `FT_CLIENTS`, `FT_DURATION`, `FT_RATE`, `FT_PROBE` | 8, 600, 100 / 0 (no limit), 60 / 10 | Row 15's load: `row15` / `row15limit`. In `row15limit`, `FT_DURATION` is the most it waits for the limit. |
| `FT_COUNT_BOUND` | 30 | Seconds within which every `row15limit` `count` must answer. |

The `expected/` files assume the defaults: a different `FT_RESOURCES` changes row 15's check names, a different `FT_COUNT_BOUND` changes `row15limit`'s, and a different `FT_KILLS` changes the number of `kill9` checks. So `run.py` refuses to run those rows with another value, and says so; run the script directly for one. It also refuses a run with no row and no `--crash-tests`.

### The consistency check

Every script ends with RV22's post-suite check (ADR-sam-michaels-0006), as the required job runs it, and fails if it does, with three exceptions. `row14periodic` reports it as a `record:` line, which never fails the row, since under `periodic` the tables are expected to disagree. `row15` runs it and reports the result as a measure, without failing on it, since it scans this row's tombstones too. `row15limit` does not run it: its tenant is past `tombstone_failure_threshold` on purpose, and the check would fail on it by construction. The check sweeps every `test-` tenant once at grace 0, then runs the index consistency check over them: the stored keys against a fresh extraction of every version, no intent left, and no failed scan. It runs only once no writer is left, so the script stops its `hfs` first. The default `FT_CHECK_CMD` is:

```bash
HFS_TEST_POST_SUITE_URL=$FT_CQL HFS_TEST_POST_SUITE_STRICT=1 \
cargo test -p helios-persistence --features cassandra --lib -- \
  --ignored --exact backends::cassandra::sweeper::post_suite::post_suite_sweep_and_check --nocapture
```

The script sets the two variables itself. A check passes only if that test ran once and printed `[post-suite-verdict pass=true]`.

## In CI

`.github/workflows/cassandra-failure-tests.yml` runs `single/run.py --crash-tests` on a fresh node, every row and variant above. It is report only: it is not a required check, so it blocks no merge. It still goes red when a row fails: Alan decided so (2026-12-04), since a failure test that cannot fail checks nothing, and nothing waits on it. It is green while the backend behaves as measured on #193: `row14` passes under `batch`, `row15limit` finds a clean 503, and `row14periodic`'s record lines never fail it. It runs nightly, by dispatch, and on a pull request that changes these scripts or the workflow, and uploads the log, the JSON and every script's output. Its Compose project is `hfs-cassandra-failure`. Its node's host port is 29342 and its `hfs` port 29343, plus 10 × `HFS_CI_SLOT` (`docker/cassandra/README.md`, "CI host ports").
