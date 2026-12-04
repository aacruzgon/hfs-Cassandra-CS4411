# Failure tests on the three-node cluster (roadmap row 8.3)

These scripts run the cluster rows of section 6 of `docs/Cassandra/development-roadmap.md`, "Failure tests". They also run section 7's sub-quorum `count` trigger, which section 7 puts in row 8.3's RF 3 failure tests. Each script drives a real `hfs` through its REST API, and the cluster through `docker` and each node's own `nodetool` and `cqlsh`. It writes the row's checks and measurements, and `run-all.sh` turns them into the failure-test log that Step 8's exit criterion asks for.

The single-node rows, and the map of all 15 rows, are in `docs/Cassandra/failure-tests/README.md` (row 8.1). This folder holds the cluster rows only.

Every script is test code. None of them changes code that builds into `hfs`.

## The rows

The "Expected" column quotes section 6. Each row's own checks are listed in `expected/<row>.txt`, and `make_log.py` compares every run against that file.

| Row | Script | Fault | Expected (section 6) | How it is checked |
| --- | --- | --- | --- | --- |
| 3, batch partially applied | `row03_batch_coordinator_kill.py`, with `batch_client.py` | The coordinator node is killed (`docker kill`) while batches are in flight on it. Down for 20 s, then started. | "Batchlog replay completes the batch; tag check hides nothing wrong meanwhile" | **CQL:** a stream of logged two-partition batches (`resources_by_type`, Patient and Observation, the shape of a multi-partition index unit). Every batch is sent to the killed node (`WhiteListRoundRobinPolicy`), 64 in flight. The stream runs from node 2's container with the Python driver that ships with `cqlsh`. Once the node is back and 30 s have passed, both partitions are read at `ALL`, before any repair. Each batch must have both rows or neither, and every acknowledged batch both. The surviving nodes' `BatchlogManager` `TotalBatchesReplayed` is recorded. **hfs:** 8 writers update 16 Patients across the kill while 2 searchers search by old and current identifiers. No search may return a resource whose identifier is not the one searched for. After repair and the sweeper: REST equals `resources` at `ALL`, no acknowledged update is lost, and the final index checks (below) pass. |
| 4, concurrent updates (cluster leg) | `row04_concurrent_updates.py` | None: 32 clients on one id, released at once by a barrier | "With `If-Match`: exactly one 200 per version, and every other writer gets 409 or 412 … On the three-node cluster (row 8.3) a 504 is also an accepted answer to any writer, and the test then checks the invariants: no history gap, one winner per version, no lost write" | **With `If-Match`, 5 rounds:** at most one 200 per round; the version moves by at most one; the new version holds the winner's content, or a 504'd client's when nobody got 200; every other answer is 409, 412 or 504. **Unconditional, 2 rounds:** each 200 has its own version and holds its client's content; 409 or 504 are accepted; the versions added are the 200s plus the 504s that applied. **Every round:** a 412 only when the version moved ("If the version id given in the If-Match header does not match, the server returns a 412", R4, R4B and R5 `http.html#concurrency`), and a version added unless some answer was a 504; a round with no 200 is reported (INFO). A version that a 504'd write applied may answer 404 to `vread` until the sweeper writes its version row (section 6, "CAS then crash"), so the round's `vread`s retry a 404 until one deadline for the whole round, the sweeper's wait from its first 404 (and one for the final check), so a `vread` that never settles fails the row in minutes rather than stopping the run. **Afterwards:** `vread` of every version from 1 to the last (`_history` answers 501 on Cassandra), then the final index checks. `--no-accept-504` gives the single node's rule. |
| 9, revive missed by one replica (G39) | `row09_revive_missed.py` | Node 3 is stopped during a revive (`PUT` after `DELETE`). Hinted handoff is off on nodes 1 and 2 for the revive (`nodetool disablehandoff`), so no hint of it is kept for node 3. Any tombstone is purged on nodes 1 and 2: `gc_grace_seconds` 0 on `resources` for one major compaction, then restored. Node 3 is started without repair. Then node 2 is stopped, so every quorum includes node 3. | "`read` returns the live resource and its next update applies; no `resources` tombstone exists to purge" | **The fault itself is checked:** a probe written with handoff still on must raise `TotalHints` on node 1 and, once node 3 is back, be delivered (node 1's log) and be in node 3's own copy; with handoff off, `TotalHints` on nodes 1 and 2 must not move through the revive, and no hint file opened after that point may be delivered to node 3. Node 3's own copy, read on node 3 itself (a traced read at `ONE`, accepted only when the trace shows node 3 serving it), must still be the delete. **Then:** 10 reads through `hfs` answer 200, version 3; `If-Match` 3 answers 200, version 4; `vread` of versions 1 to 4 answers 200, 410, 200, 200; `sstabledump` on node 1 shows no deletion in the resource's partition; after repair, `resources` at `ALL` reads version 4, `deleted_at` 0. **Control:** a row of another tenant is revived the old way (`SET deleted_at = null`, ADR-aacruzgon-0024 before G39). It must show a tombstone in the sstable and read back as deleted at `QUORUM`, which reproduces G39's failure. |
| 11, node down, RF 3 | `row11_node_down.py --how stop`, `--how kill`, and `--how none` (the control) | Node 3 is stopped cleanly, or killed with `SIGKILL`, for 120 s, well under `max_hint_window` (3 h). It is then started and repaired at once. | "Reads and writes continue at `LOCAL_QUORUM`; LWTs continue; restart and repair at once, within 3 h of the stop; no data loss … the writes still answer success with their intents kept, and the sweeper finishes them (IW15)" | 4 workers run a mixed load throughout: create (by `PUT` with a client-chosen id), read, update with `If-Match`, delete then read (410), search and `count`. Every answer is checked in every phase, and the first 30 s after the fault are reported apart. A write that answers 504 is not counted as unexpected. Its outcome is unknown and can still change, since an accepted compare-and-swap is committed by the next Paxos round on the partition, the sweeper's `LOCAL_SERIAL` read included, so its id is retired: nothing more is written to it, and once the load has stopped and the sweeper has had its time it must read as applied or as not applied, and the invariants below judge it. Each acknowledged delete must leave its marker: a `DELETE` entry in the resource's `_history`, whose `vread` answers 410. If-Match updates must answer 200 while the node is down. After repair: every resource reads back as last acknowledged, `resources` at `ALL` equals REST, and every acknowledged write reads back by `vread` with its content. Then the final index checks. `kill` is the case with the gossip window that section 6 describes for IW15. |
| 12, partition, RF 3 | `row12_partition.py`, part A | Nodes 2 and 3 are taken off the cluster network (`docker network disconnect`) for 45 s, so `hfs` and node 1 are on one side. They are then reconnected at their own addresses and repaired. | "Writes fail rather than silently: `WriteTimeout` until the failure detector convicts the peers (about 20 s …), and a write that timed out may have applied; then `Unavailable` (503); heal; reconciliation verified" | No write sent once nodes 2 and 3 are isolated (both disconnects done) answers 2xx, and each answers 503 or 504. Among the writes answered after isolation, whenever sent, a 504 comes before the first 503: the writes in flight when the partition began are the ones that time out, and one of them may still answer 200, having reached a quorum first. The times are recorded. Writes succeed again after the heal. **Reconciliation:** every resource's versions have no gap; each holds a value its writer sent; no acknowledged write is lost; writes whose outcome was unknown and that applied are counted. `resources` at `ALL` equals REST. Then the final index checks, with one exception to "no intent row left": the known gap below. |
| Section 7, `count` after a sub-quorum write | `row12_partition.py`, part B | A resource's `resources_by_type` row is made to exist on node 1 only. It is removed at `ALL`, then written again at `ONE` through node 1 while nodes 2 and 3 are stopped and node 1 sees them down, with hinted handoff off on node 1, so node 1 sends them nothing and keeps no hint; then they are started again. Not paused: a paused node can apply the write on unpause (below). | "a `count` off from the live resource count, twice or not at all, in the window after a sub-quorum write … confirmed by re-running the case with `read_repair = 'NONE'`; how long and how often counts as too much is set when row 8.3 measures it" | The setup is checked: `TotalHints` on node 1 does not move through the write; right before the reads, the row is on node 1 only, from each node's own read in the query trace (`ftlib.own_live`); and node 1's log shows no hint file opened after handoff went off delivered to node 2 or 3. A setup that does not hold is redone up to three times, each attempt recorded, and the checks are on the last one. Then `count` through `hfs` is read 40 times, once with the table's `read_repair` as it is (`BLOCKING`) and once with `'NONE'`, then restored. Every read must answer 200; a failed read is reported apart, not counted as off. Hinted handoff, `read_repair` and `gc_grace_seconds` are put back even when the row stops early, `gc_grace_seconds` only once `read_repair` is back, and one not restored fails the row. In the `'NONE'` case, `hfs`'s prepared `count` is invalidated after the `ALTER` (below), and the row checks that the reads repaired nothing: nodes 2 and 3 still lack the row afterwards. The reads that were off, their values and which replicas hold the row afterwards are recorded as a measurement (INFO). After repair, `count` must equal the live count. |

**The final index checks** (`ftlib.check_index_final`) run after the sweeper's wait. No intent row is left for the row's tenant. Search by each live resource's current identifier returns exactly that resource. Search by an old value, or by a deleted resource's value, returns nothing. `count` equals the live resources five times in a row. This is section 6's "final index state equals a fresh extraction" as REST sees it. The raw comparison is the in-process test `crash_tests::concurrent_updates_end_with_the_index_equal_to_a_fresh_extraction`.

**No exact `count` right after a failed write.** Section 6's preamble says why. `count` is checked only after repair and the sweeper. Section 7's measurement is the one place where an off count is recorded on purpose, and it is never a failure.

**504 on RF 3.** Every row accepts a 504 where a write's outcome can be unknown, and then checks the invariants (issue #77, ADR-aacruzgon-0072 decision 4).

### How each row's fault point was chosen

Three of these choices depart from the wording of section 6 or `docker/cassandra/README.md`. ADR-aacruzgon-0119 records them, with the hint setup below.

- **Row 3 kills a node with batches in flight on it, not at a chosen statement.** No process outside `hfs` can stop a batch between its batchlog write and its mutations. The CQL stream keeps 64 batches in flight on the node, so the kill lands mid-batch for some of them. The atomicity check at `ALL` covers every batch, finished or not. The replay counter says whether any batch was left in a batchlog. When it is 0, the run did not exercise the replay path, and the log says so.
- **Row 12 isolates nodes 2 and 3, not node 1.** The README's "Coordinator isolated" disconnects node 1, which leaves a client with nodes 2 and 3, a quorum. Disconnecting nodes 2 and 3 puts `hfs` on the coordinator's side, which is what the row's expected answers are about. Nodes 2 and 3 also lose each other. Nothing writes on their side, so no observed answer depends on it.
- **Section 7's sub-quorum write is raw CQL.** A write through `hfs` reaches fewer than a quorum only when a fault lands between its compare-and-swap and its index batch. That needs a seam in the backend, and the backend is frozen at `69cb6b312`. Part A's partition can still leave such writes, and its reconciliation counts the unknown outcomes that applied.

### Making a replica miss a write: hinted handoff off, not `truncatehints`

Rows 9 and 12 (part B) need a replica to miss a write for good. `nodetool truncatehints` does not do that. In Cassandra 5.0.9 it deletes only the hint files already queued for dispatch (`HintsCatalog.deleteAllHints`: "Will not delete the files that are currently being dispatched, or written to"). A hint just written is still in the write buffer, flushed every `hints_flush_period` (10 s), or in the file still open for its target, and that file is closed and dispatched once the target is alive (`HintsDispatchTrigger`). PR #192's audit saw such hints delivered after the truncate, so the first version of these rows ran on a setup that a hint had healed. `listpendinghints` printed nothing while those files existed.

So the rows turn hinted handoff off on the coordinators before the write that must be missed (`nodetool disablehandoff`; Cassandra's `shouldHint` then refuses every hint, so none is written) and on again once the setup has been read. They show the miss three ways: `TotalHints` (`org.apache.cassandra.metrics:type=Storage,name=TotalHints`) does not move; no hint file opened after handoff went off is delivered (the node's "Finished hinted handoff of file <host id>-<created, ms>-<version>.hints" lines); and the replica's own copy, read on that node itself, lacks the write. Row 9 also writes a probe with handoff on, which must be hinted and delivered, so the evidence is shown to see a hint when there is one.

For node 1 in row 9, the delivery lines are blind: its probe's hint file stays open while node 3 is down (a file is closed for dispatch only once its target is live), so any later hint from node 1 for node 3 would go into that same file, named for a time before handoff went off. Node 1's miss is therefore shown two ways, `TotalHints` and node 3's own copy, which both catch it; the delivery check covers node 2. (Seen in the "handoff left on" mutant: node 1's `TotalHints` rose by 12, and its only delivered file was the probe's.)

**A node's own copy.** `cqlsh` on node *n* coordinates on node *n*, but at `ONE` the coordinator may still use another replica's answer: the rejected traces show node *n* executing the read and, about 2 ms later, sending a `READ_REQ` to another node, which looks like speculative retry (the table's `speculative_retry`, default `99p`) rather than the dynamic snitch. Such a read is traced, and it counts only when the trace shows node *n* executing it and no read sent elsewhere; otherwise it is retried (`ftlib.Cluster.own_copy`).

**Schema changes.** Rows 9 and 12 change `gc_grace_seconds` and `read_repair` with a node down or about to be. `cqlsh` then applies the change and exits 2 with only "Warning: schema version mismatch detected", so the rows judge an `ALTER` by `system_schema.tables`, not by the exit status. The restore is armed before the `ALTER`, so a row that stops anywhere puts the option back.

**Why the sub-quorum write is not made with paused nodes.** A paused node still receives the coordinator's mutation into its socket, and on unpause it can apply it instead of dropping it as expired. With the nodes paused for 3 s after the `INSERT`, 2 of 12 setups on acruzdebian left the row on a second node: the copy carried the `INSERT`'s own timestamp, and that node's dropped-mutation counter did not move while the other node's went up by one. CI run 47403353566 failed the same way, after about 5.4 s. Why the mutation was not judged expired is not shown. One reading of the source: `internode_timeout` is on, so expiry is judged against the sender's creation time, but with the node's approximate clock (`InboundMessageHandler`, `approxTime`), which stood still through the pause. With a 10 s hold, 0 of 12 setups did so, perhaps because node 1 had convicted the paused nodes and closed its connections to them by then; that is not shown either. So row 12 does not rely on timing: with nodes 2 and 3 stopped and seen down, node 1 sends them nothing.

**A node's own read, for row 12.** Right after a restart a node's reads are slow, so its coordinator often speculates and asks a second replica, and `own_copy`, which needs the whole session on node *n*, rejects most attempts. Row 12 only needs to know whether node *n* holds the row, and the trace gives that directly: node *n* logs "Read N live rows and M tombstone cells" for its own local read, from its own address, whatever else the coordinator asked (`ftlib.own_live`). Row 9 needs the row's content and keeps `own_copy`.

**A real `'NONE'`: the prepared `count` is invalidated.** A prepared statement keeps the table metadata it was prepared with, `read_repair` included, and an `ALTER` that changes only `read_repair` does not invalidate it. Cassandra 5.0.9 invalidates a table's prepared statements only when columns, indexes, the default TTL or `gc_grace_seconds` change (`QueryProcessor.onAlterTable`, `TableMetadata.changeAffectsPreparedStatements`). So before this, `hfs`'s `count`, prepared while the table was `BLOCKING`, still read-repaired the sub-quorum row onto nodes 2 and 3 under `'NONE'`, within two or three reads. Restarting `hfs` does not fix that: its `PREPARE` is answered from the node's cache, stale metadata and all (`QueryProcessor.prepare`). Row 12 therefore raises `gc_grace_seconds` by one second right after `read_repair = 'NONE'`, which drops the table's prepared statements on every node; the driver re-prepares on the `Unprepared` answer, now with `'NONE'`. Both options are restored, `read_repair` first and then `gc_grace_seconds`, whose `ALTER` drops the prepared statements again: `hfs` re-prepares with `read_repair` already back, and the result does not depend on when it does.

**The known gap: an intent left by a write whose intent `INSERT` timed out** (ADR-aacruzgon-0119, issue [#194](https://github.com/aacruzgon/hfs-Cassandra-CS4411/issues/194)). A write whose intent `INSERT` (I1) times out at a partition's start answers 504 and never sends its compare-and-swap. Its intent can still land on node 1 alone. After the heal, the running sweeper reads that time slice once, at `LOCAL_QUORUM`, and moves its mark past it whether or not rows came back, so a read that misses node 1 leaves the intent until its 24 h TTL or the next `hfs` restart's startup scan. Nothing a client reads depends on it. Row 12's "no intent row left" check excuses exactly that case, on its own INFO line, and only when all of these hold (`ftlib.classify_leftover_intents`):

- no stored version of the resource carries the intent's `write_id`, so its write never applied;
- exactly one of the row's own writes of that resource was in flight when the intent was stamped, and it answered 504 (each resource has one writer, so its writes never overlap);
- `hfs`'s log shows an I1 timeout (`Cassandra timed out operation="intent row"`) that ended that request: within 0.5 s before its answer and, for `hfs`'s own deadline, that many milliseconds after the stamp, within 0.25 s;
- `hfs`'s log shows no unknown compare-and-swap outcome (`compare-and-swap outcome unknown … id=<id>`) for that resource during that request;
- no other leftover could claim the same I1 timeout line. The line names no resource, and a round's writes start together, so one line excuses one leftover at most: two leftovers that could each claim it both fail.

The step comes from `hfs`'s log because REST never sends a 504's message. An intent whose I1 was acknowledged is on a quorum, and the sweeper must clear it whatever its compare-and-swap did: such a leftover is a sweeper defect, and fails the row, as does every leftover when `hfs`'s log cannot be read. One such leftover can still pass, because the I1 timeout line has no id: a write whose I1 was acknowledged and whose compare-and-swap `hfs`'s deadline cut before it was sent (a 504 with no unknown-outcome line), whose intent a sweeper defect then left, in the same round as another resource's I1 timeout whose own intent the sweeper did clear. That line then matches it by time. Only `hfs` logging the resource on an I1 failure can close it (#194). The row reads the log with `docker logs <project>-hfs`, the container `start-hfs.sh` starts, or from `FT_HFS_LOG`. Before this rule, the known gap came up in two of the first five row 12 runs, on acruzdebian (2026-12-04).

## Rows that are not here

- **Rows 1, 2, 5, 6, 7, 8 and 10** kill or pause Helios, not Cassandra. They are the in-process `crash_tests` (ADR-sam-michaels-0006, RV17). On three nodes, they run with a dispatch of `cassandra-three-node.yml` with `lib_filter=crash_tests`.
- **Rows 13, 14 and 15** (restart, node kill at RF 1, tombstone pressure) are single-node rows: `docs/Cassandra/failure-tests/single/` (row 8.1).
- **Row 4's single-node leg** is row 8.1's script, `docs/Cassandra/failure-tests/single/row04_concurrent_updates.py`.

## Run

The rows need the cluster at its CI profile, `docker-compose.cluster.heap512m.yml`: 1,700 MiB per node, 5,100 MiB in all, plus 2 GiB for `hfs` in container mode.

- **On the Mac,** add up the running limits first (`docker/cassandra/README.md`, "Three-node cluster", "Run"). At 1 GiB per node a node was OOM-killed by its own limit within a minute of `hfs` starting (2026-12-03), so these rows need the CI profile.
- **On a Linux host with rootless Docker** (the runners, `acruzdebian`), `hfs` has to run in a container on the cluster's network (`FT_HFS_MODE=container`, the default). The host has no route to the nodes' addresses.
- **On OrbStack and rootful Docker,** `FT_HFS_MODE=host` also works.

```bash
cargo build -p helios-hfs --bin hfs --features cassandra     # on Linux for container mode

ft=docs/Cassandra/failure-tests/cluster
$ft/cluster.sh up                                            # project hfs-ft-cluster, 10.59.143.0/24
$ft/start-hfs.sh start                                       # hfs on 127.0.0.1:29645
$ft/run-all.sh "$PWD/ft-out"                                 # every row, about 27 minutes
$ft/start-hfs.sh stop
$ft/cluster.sh down                                          # down -v of hfs-ft-cluster only
```

Pass row names to run some of them: `run-all.sh OUT 4 12`. Each row script also runs alone (`--help`); `row12_partition.py --skip-partition` runs only section 7's trigger. A row that stops in the middle can leave a node down, paused or off the network; `run-all.sh --heal` brings every node back.

Two rows change a table option for a while and set it back: row 9 changes `gc_grace_seconds` on `resources`, and row 12 changes `read_repair` and `gc_grace_seconds` on `resources_by_type`. Run them only on a cluster made for tests.

### In CI

`cassandra-three-node.yml` runs these scripts on dispatch, never on its nightly schedule:

- `failure_tests: also` runs them after the backend tests and the pause scenarios;
- `failure_tests: only` runs them without those;
- `failure_rows` picks rows, the same names as above.

The job builds `hfs` from the code under test. It runs the scripts from the workflow's own commit, `hfs` on port 29645 beside the cluster's 29642 to 29644, and the failure-test log in the step summary and in the artifact `ci-report-three-node` (`three-node/failure-tests/`). It is report only, like the rest of the job (ADR-aacruzgon-0083).

```bash
gh workflow run cassandra-three-node.yml --repo aacruzgon/hfs-Cassandra-CS4411 \
  --ref <branch> -f failure_tests=only
```

## Settings

| Variable | Default | Meaning |
| --- | --- | --- |
| `FT_PROJECT` | `THREE_NODE_PROJECT`, else `hfs-ft-cluster` | The cluster's Compose project. Containers are `<project>-cassandra-N-1`, the network `<project>_cluster`. |
| `FT_SUBNET_PREFIX` | `CASSANDRA_CLUSTER_SUBNET_PREFIX`, else `10.59.143` | The cluster network's `/24`. Nodes are `.11` to `.13`. |
| `HFS_URL` | `http://127.0.0.1:29645` | The `hfs` under test. |
| `FT_HFS_MODE` | `container` | `start-hfs.sh`: `container` or `host`. |
| `FT_HFS_BIN`, `FT_HFS_PORT`, `FT_HFS_DATA_DIR`, `FT_HFS_IMAGE`, `FT_CONTACT_POINTS`, `FT_HFS_CPUS` | `target/debug/hfs`, 29645, `<repo>/data`, node 1's image, the three nodes, 4 | `start-hfs.sh`. Without `data/`, `hfs` serves only `_id`, `_lastUpdated` and the common parameters, and ignores `identifier=` with a warning. Every row's preflight refuses to start then. |
| `FT_SWEEPER_WAIT_S` | 45 | The sweeper's poll (5 s) plus its grace (30 s) plus a margin. `hfs` runs with its own defaults. |
| `FT_OUT`, `FT_COMMIT`, `FT_RUN_ID` | | Where `start-hfs.sh` writes `hfs.log`; the commit named in the log; the tenant-name suffix. |
| `FT_HFS_LOG` | `docker logs <project>-hfs` | `hfs`'s log, which row 12 reads for the known gap. Set it to `FT_OUT/hfs.log` when `hfs` runs in `host` mode. |
| `FT_EXPECT_NODES` | 3 | Set it to 1 only for a dry run of a script's REST logic on one node at RF 1. No fault row means anything there. |

## What a run writes

`OUT/<row>/` holds four files:

- `timeline.log`: every step, event, check and measurement, with times;
- `requests.jsonl`: every HTTP request, its status, version and phase;
- `result.json`;
- `result.md`.

Each run starts these files afresh: a rerun into the same directory replaces them, and removes the earlier run's `result.json`, `result.md` and own-copy traces before it starts. Row 3 also writes the CQL stream's log and its read at `ALL`. Rows 9 and 12 write every traced read of a node's own copy (`*-own-copy-*.txt`).

`OUT/failure-test-log.md` and `OUT/summary.json` hold the result of every row this run selected, and whether it matches `expected/`; rows from an earlier run in the same `OUT` are not included (`OUT/selected.tsv` lists the run's rows). A row that exited without writing its result, or that a timeout cut off, is listed as not run. When the cluster does not come back to three UN nodes after a row, the rows after it are not run, and `run-all.sh` exits 1, as it does when the log cannot be written. In CI, a run cut off by its timeout, or one where `hfs` never started, still puts a log in the step summary.
