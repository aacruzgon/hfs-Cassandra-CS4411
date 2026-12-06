# Benchmark harness

The harness of roadmap row 0.6 (`docs/Cassandra/development-roadmap.md`): open-loop load from k6, a data reset per run, warm-up, three runs, per-request CSV, and a summary. Step 8 and row 0.8 use it. Everything it does is in these four files:

| File | What it is |
| --- | --- |
| `bench.py` | The driver: fetches k6, resets the database, loads the dataset, warms up, measures, records the environment, writes the CSVs. Python 3.9 or later, standard library only. |
| `load.js` | The k6 script: one operation at a time, open-loop or closed-loop. |
| `rates.json` | The calibrated arrival rates, one per dataset size, operation and concurrency. **Committed.** Holds Step 8's rates, from the calibration `overnight` ran on the benchmark machine on 2026-12-04 (UTC); `bench.py calibrate` rewrites it. |
| `test_bench.py` | Tests for the analysis (no Docker or server): `python3 -I docs/Cassandra/benchmark/test_bench.py` from the checkout root, or the script's absolute path from any other directory. |

## What a run does

Before each of the three measured runs, in this order (roadmap Step 8):

1. **Reset.** Restore the snapshot of the loaded, settled database (the default, see "Reset by snapshot"). Building that snapshot, once per size, and `--reset reload`, every run, do `docker compose down -v`, then `up -d --wait`, using `docker/cassandra/` or `docker/postgres/` unchanged, under the harness's own Compose project (`hfsbench-cassandra`, `hfsbench-postgres`) and ports (59542, 55632). On Cassandra it applies `docs/Cassandra/schema/` next. The harness refuses the shared `hfs-cassandra`/`hfs-postgres` projects and ports 59042 and 55432.
2. **Start HFS** on the freshly reset database. HFS is never restarted on a Cassandra node that has seen load (bug #74); a reset comes first. HFS gets the harness's settings and nothing exported in the shell (any `HFS_*`, `RUST_LOG` or `OTEL_*` there is dropped). On Cassandra they name Step 5's write path at today's defaults: the index sweeper on (`HFS_CASSANDRA_SWEEPER_ENABLED=true`, ADR-sam-michaels-0006, SW1), a 10,000 ms request timeout over a 5,000 ms connect timeout (hfs refuses to start unless the request timeout is the longer, ADR-aacruzgon-0100). The run fails unless hfs's log says `Cassandra index sweeper started`. Every setting is in `environment-<leg>.json` (`hfs_environment`).
3. **Probe,** for the search operations only. A 501 (which Cassandra answered before Step 6) or other refusal is written to `run.json` with `status: not_implemented` or `refused`, and the cell is skipped. It is not a failure.
4. **Load,** when building the snapshot or with `--reset reload`: the dataset goes through batch Bundles of `PUT` entries (`docs/Cassandra/datasets/ndjson_to_batches.py`, cached under the output directory) and each entry's status is checked, since a batch answers 200 even when an entry fails.
5. **Settle,** before the snapshot is taken, or after each reload. Cassandra: `nodetool flush`, then wait for `pending tasks: 0`. PostgreSQL: `CHECKPOINT` and `VACUUM (ANALYZE)`, its counterpart.
6. **JIT warm-up:** the same operation on the same schedule for `--warmup` seconds (60 by default), results thrown away. Then wait again for pending compactions to reach zero, so that compaction from the warm-up does not run into the measurement.
7. **Mark the window.** `pg_stat_statements` is reset, so its calls cover only the measured window. The `nodetool` readings are taken too (`*-before.txt`), but of those only `gcstats` covers just the window, because it restarts on being read. `tablestats` counts from the node's start, so the window is the file after the run less the one before (at each restore the node starts afresh, so the file after the run holds the warm-up as well). `proxyhistograms` holds percentiles, which can't be subtracted, so they include the warm-up.
8. **Measure** with `constant-arrival-rate`: `--duration` seconds (120 by default) at the calibrated rate, at most `concurrency` virtual users. Memory is sampled every 2 s throughout.

`--no-reset` keeps one data set across the three runs. Use it only for the LWT steady-state case below; it is the setting under which ADR-aacruzgon-0001 saw its decline.

**Host load.** Before each run the harness records the host's 1, 5 and 15 minute load average, its CPU count, the processes above 5% CPU without its own, any CI job (a GitHub runner's `Runner.Worker`), and the sum of the running containers' memory limits (`host` in `run.json`). A host is quiet when the other processes use at most 200% CPU together and no CI job runs. The host is also read every 10 s during the measured window, from 5 s in (`host-watch.json`), so a job that starts mid-run is seen: `host_busy_before` is the reading before, `host_busy_during` any reading during, and `host_busy` either; `host_foreign_cpu_max_pct` is the highest foreign CPU of the readings during the window, and `host_ci_jobs_during` lists any CI job they saw. `host_foreign_cpu_pct` and `host_foreign_cpu_max_pct` changed meaning on Linux in PR #76's fixes after 2026-11-28 (the reading before a run from `/proc/stat`, irq and softirq counted, steal not): runs from before then are not comparable with later ones on these two columns, and `harness_commit` in `environment-<leg>.json` tells them apart. On Linux the reading before a run is what each process used over 2 s, from `/proc`, since `ps` there gives a process's CPU over its whole life, and its foreign CPU is counted as the readings in the window count it, the host's busy CPU from `/proc/stat` less the harness's own over those 2 s, so processes that start or end inside them count too (the per-process figures only name those at 5 % or more; on macOS, only they are summed); the system Docker's own processes for the harness's container (`dockerd`, `containerd`, its `docker-proxy` and shim) count as the harness's, and a rootless Docker (a CI runner's) does not. What `dockerd` and `containerd` start is not adopted through them: a `docker build`'s steps run under `dockerd` and stay foreign, while the database's processes run under its shim and stay the harness's. The readings during the window are light: the harness's own processes are found once, before k6 starts, and each reading takes only `/proc/stat` (foreign CPU is the host's user, nice, system, irq and softirq CPU less the harness's own. irq and softirq are counted because a kernel with tick-based accounting, such as Debian's stock amd64 kernels, charges an interrupt to the interrupted process as well: the harness's own share of them is then in its own ticks, and leaving them out of the host's made the verdict depend on the harness's own request rate (a 216 % load read busy at 200/s and quiet at 1200/s). Counted, the reading still reads foreign CPU low on acruzdebian, by 5 to 48 % of one CPU, more as the harness's own request rate rises and most on Cassandra: a 215 % load read quiet in 5 of 10 readings of a Cassandra read cell at 23,317/s (busy-check-research, Part 3; PR #76's re-audit, F1, measured 5 to 44 %). The cause is that `/proc/stat`'s columns are sampled per tick, while the harness's own `utime + stime` is scaled to its precise run time, so the difference is not zero-mean. Reading the host's busy CPU as the sum of `usage_usec` over the top-level cgroup v2 groups is precise, and is future work. The benchmark's host is such a kernel: acruzdebian runs 6.12.118+deb13-amd64 with `# CONFIG_IRQ_TIME_ACCOUNTING is not set` and no `nohz_full=` on its command line (`CONFIG_VIRT_CPU_ACCOUNTING_GEN=y` and `CONFIG_NO_HZ_FULL=y` account by vtime only on `nohz_full=` CPUs), so every CPU accounts by tick, and an irq or softirq tick is counted both in `/proc/stat`'s irq or softirq column and as stime of the task it interrupted. On a kernel with irq time accounting, where no task is charged, counting them over-reads by the harness's own interrupt load, which grows with its request rate: check `host_irq_softirq_steal_max_pct` before trusting a busy flag on a high-rate cell there. Steal is another guest's time, not this host's load, so it is left out; on a VM, contention from other guests shows only in the column below. irq, softirq and steal are also recorded apart, the highest reading as `host_irq_softirq_steal_max_pct`; a reading where the harness's own share exceeds the host's would read below 0, which is recorded as 0 and, unclamped, as `foreign_cpu_raw_pct`, the lowest of a run as `host_foreign_cpu_raw_min_pct`: a value far below 0 means foreign load in that interval was hidden by as much), those processes' times, and the name of any process new since the last reading (a new `Runner.Worker` is a CI job); only a reading that finds the host busy scans every process, to name them. A first version that scanned every process every 10 s lifted the run's tail. Checked on acruzdebian: four busy loops started 18 s into a run read 385 to 414 % and were named, with the reading before that run quiet; in Step 8's three repetitions, with the runners stopped, no run read more than 22.9 % foreign CPU (`host_foreign_cpu_max_pct`). The idle Mac (18 GB, 11 cores, with a desktop session) read a median of 95% over 4 minutes, most of it WindowServer, and a compile uses 700% or more. The load average is recorded but doesn't decide: after a run it still holds the harness's own work (12.5 at 92% other-process CPU, measured). If the host isn't quiet, it waits up to `--host-wait-cap` seconds (default 120), then runs and records `host_busy`, which `runs.csv` and `summary.csv` carry. In Step 8, from repetition 2 on (and for the B2 and B3 runs and the named cases), an independent passive recorder of cgroup v2 `usage_usec` ran beside every run: per run, its median foreign CPU was 3.1 to 4.5 % of one CPU (about 4 % typically), and it found no run busy. Repetition 1 ran without it.

**Reset by snapshot (the default; `--reset reload` reloads every run).** Step 8's "load before each run" is read as "the loaded state before each run". Instead of reloading through HFS for every run, the harness loads each size once, settles it, stops the database and keeps a copy of the data volume, then restores that copy before each run. It is the same on both backends and needs no database command, and it is the state of a settled load, so HFS is never started on a node with tombstones (bug #74). `bench.py snapshot-check` measures it against a reload and proves it exact (row counts and checksums of every table, markers written by a dirty run gone).

**A fresh keyspace for every run (RW6).** ADR-sam-michaels-0006 (RW6): every keyspace written before Step 5.1 is dropped and reloaded before the next benchmark, since search misses a resource whose index rows were never written. The harness never measures one. A snapshot is built only from `down -v`, a new node, `docs/Cassandra/schema/` applied to an empty `helios`, and the dataset loaded through the `hfs` under test; a reload does the same every run. The snapshot's name carries the hfs commit, the first 12 hex digits of the `hfs` binary's SHA-256, a hash of every HFS setting the harness passes (`hfs_settings_sha256`) and the schema's checksum, so one built by another write path or schema is never restored: a build from an edited tree at the same commit, a binary with no commit in its version (recorded with `hfs_commit` blank, not the checkout's HEAD, and named `nocommit`), or the sweeper turned off each get their own (a leftover is only listed by `docker volume ls`). Before a Cassandra snapshot is kept, and after every reload, `token_code_index`, `token_system_code_index` (the token search's table), `date_index_by_end` (the date search `date=ge…&date=lt…` slices its first parameter, `ge`, there; the `lt` is a residual filter, `coverage.md:147`), `date_index` (every Observation writes to it) and `uri_index` must hold rows, or the run fails. The snapshot's marker records how it was built (`timing.snapshot` in `run.json`: when, by which leg and label, from which commit and schema).

**Ports.** 59542 and 55632 lie in Linux's ephemeral range (32768–60999), where a client socket in TIME-WAIT can hold a port for 60 s and refuse a listener (ADR-aacruzgon-0082, 0086). On Linux, before every bind of the database's port the harness waits until no socket holds it, up to 90 s (`timing.port_wait_s`).

| 100,000 resources, laptop, 3 GiB | Reload | Restore |
| --- | ---: | ---: |
| PostgreSQL, ready to measure | 123 s | 8 s |
| Cassandra, ready to measure | 98 s | 14 to 28 s |

**What the measurement is.** The arrival rate is fixed before the run and doesn't depend on how fast the server answers. "Concurrency N" is k6's `maxVUs = N`, all allocated before the run. `--max-vus-factor F` makes it `maxVUs = F × N` (default 1, row 0.6's rule); `max_vus` is in `runs.csv` and is part of the `summary.csv` key, so runs of two factors never average together. Step 8 ran its matrix at factor 1, and its saturated cells once more at 4 (B2; see "Saturated runs", ADR-aacruzgon-0120). A backend that can't keep up runs out of virtual users, and the iterations it couldn't start are counted as `dropped_iterations`: read them next to the latency. A closed loop understates p95, which is why row 0.6 rules it out.

**Dataset check.** Before every run the harness hashes the NDJSON and compares it with `docs/Cassandra/datasets/SHA256SUMS` (`--sha256sums` to point elsewhere), and refuses the run on a mismatch or a missing file or line, so every number names exactly the published bytes (`dataset_file`, `dataset_sha256` and `dataset_verified` in the CSVs). The Bundles and query lists derived from it are hashed too, and rebuilt if partial or changed. It only hashes the published file; regenerating that is `generate_datasets.py --verify`. `--unverified-dataset` is for development with a hand-cut file, requires `--profile 3g`, and marks its runs `dataset_verified False`: they never go in the report.

## The added metrics

Added on 2026-11-28 (PR #76, follow-up 1 of bench-checkpoint-prep). Each run records how it collected: `extra_metrics` (`on` or `off`, from `--extra-metrics`) and `skipped_collectors` (the collectors `--skip-collectors` left out, comma-separated). Every one is report-only: none changes a run's status, and a reading that fails is left out and logged. So are the files collected after the window (`proxyhistograms`, `tablestats`, `pg_stat_statements` and the rest, and `--extra-metrics`' files): a collector that fails or times out leaves its file out, the run keeps its status, and `collector_errors` in `runs.csv` names it. `--extra-metrics off` turns off the host watch and every reading taken before and after the window (the latency analysis below always runs, after k6 has exited). Measured on acruzdebian, on one Cassandra cell (read, concurrency 8, 8,000/s, 60 s), on and off interleaved: throughput and every percentile from p50 to p99.99 stayed within the run-to-run spread. The one figure still above it is `max`, by 0.9 to 1.4 ms, and only in the first 1.5 s of a run, when every VU opens its connection at once (9.41 and 9.49 ms on, 8.04 and 8.60 off). `--skip-collectors window` removes it (8.28 against 8.30), at the cost of the window's counters. Two earlier versions cost more and were changed: a host watch that scanned every process lifted the tail beyond the first 3 s, and `tpstats` and a cgroup `docker exec` at the window's edge lifted the start-up max by about 2.2 ms (bench-checkpoint-prep's result.md has every round). The new columns come after every earlier one in `runs.csv` and `summary.csv`, so nothing that reads the older columns, by name or by position, changes.

**Latency, from k6's per-request rows (ms, the measured window).** In `runs.csv`, over every response and over 2xx only (`_ok`): `n`, `min_ms`, `mean_ms`, `stddev_ms` (population), `p90_ms`, `p999_ms` (p99.9) and `p9999_ms` (p99.99), beside the existing p50, p95, p99 and max (whose 2xx-only twin, `max_ok_ms`, is new). Percentiles are nearest rank. `p999_reliable` and `p9999_reliable` are false when fewer than 10 requests lie beyond the percentile (n below 10,000 for p99.9, 100,000 for p99.99); the value stays, flagged. `p95_ci_low_ms`, `p95_ci_high_ms`, `p99_ci_low_ms` and `p99_ci_high_ms` are a 95 % interval: a bootstrap of 200 resamples with seed 4411 up to 20,000 requests, and above that the distribution-free order-statistic interval (ranks n·q ± 1.96·√(n·q·(1−q))), which the bootstrap converges to and which costs nothing; `ci_method` says which. `s2xx_p50_ms`, `s2xx_p99_ms`, `s2xx_max_ms` and the same for `s409`, `s412`, `s4xx_other` and `s5xx_other` show a slow 409 apart from a slow 201 (blank when there were none). `k6_<phase>_p50_ms` and `_p99_ms` for `blocked` (waiting for a free connection), `connecting`, `sending`, `waiting` (time to first byte, the server's time) and `receiving`, and `k6_data_sent_bytes` and `k6_data_received_bytes`, show whether time is in the server or the client.

**Over a cell's runs (`summary.csv`).** For p50, p90, p95, p99, p99.9, p99.99 and max, over every response and 2xx only: `<metric>_mean`, `_min`, `_max` and `_cv_pct` (coefficient of variation in %, blank under two runs), for example `p99_ok_ms_cv_pct`. Also `max_vus`, `host_busy_during_runs`, `db_cpu_s_mean`, `hfs_cpu_s_mean`, `db_throttled_s_mean`, `db_io_write_mib_mean`, `cassandra_dropped_messages_total`, `pg_wal_mib_mean` and `pg_deadlocks_total`.

**The window's counters (`runs.csv`; `window` in `run.json` keeps every reading).** Read just before k6 starts and just after it exits, so they cover the measured window and k6's graceful stop (at most 10 s), and never the warm-up. The container's cgroup figures are the exception: the memory sampler reads them during the window, so they run from its first sample (at k6's start) to its last (at most 2 s before k6 exits), and Cassandra's `tpstats` is read before the warm-up (see its row): both stay off the window's edge, where an extra `docker exec` or `nodetool` just before k6 started lifted the run's start-up max. Each is after less before, unless it says "after":

| Column | Unit | Source |
| --- | --- | --- |
| `db_cpu_s`, `db_throttled_s`, `db_nr_throttled` | s, s, count | the database container's cgroup `cpu.stat` (`usage_usec`, `throttled_usec`, `nr_throttled`) |
| `db_io_read_mib`, `db_io_write_mib`, `db_io_read_ops`, `db_io_write_ops` | MiB, MiB, count | its cgroup `io.stat`, summed over devices |
| `hfs_cpu_s` | s | hfs's user and system CPU time (`/proc/<pid>/stat` on Linux, `ps` on macOS) |
| `host_ctxt_switches`, `host_steal_s`, `host_iowait_s` | count, s, s | Linux `/proc/stat`, all CPUs together. The kernel warns that iowait "will decrease in certain conditions" and "is not reliable" (`Documentation/filesystems/proc.rst`): a window where it went down is written blank, and a positive one is only a rough figure |
| `host_cpu_mhz_mean` (after) | MHz | the mean of every core's `scaling_cur_freq`, Linux |
| `cassandra_dropped_messages` | count | `nodetool tpstats`, dropped messages of every type. Its reading before is taken before the warm-up, so it covers the warm-up and the window: `tpstats` just before the window lifted the run's start-up max |
| `cassandra_pending_after` (after), `cassandra_blocked` | count | `tpstats`: tasks pending over every pool when the window ends; all-time-blocked tasks during it |
| `pg_xact_commit`, `pg_xact_rollback`, `pg_blks_read`, `pg_blks_hit`, `pg_deadlocks`, `pg_temp_files`, `pg_conflicts` | count | `pg_stat_database` for `helios` |
| `pg_wal_records`, `pg_wal_mib` | count, MiB | `pg_stat_wal` |
| `pg_checkpoints` | count | `pg_stat_checkpointer.num_done` |
| `pg_autovacuum_runs`, `pg_dead_tuples_after` (after) | count | `pg_stat_user_tables`, summed |
| `pg_lock_waits_after` (after) | count | `pg_locks` not granted |

**Files read after the window.** `tpstats.txt` (counters since the node started; the window's part is the difference from the reading before, in `run.json`), `tablehistograms.txt` for `resources`, `resource_versions`, `pending_index_writes`, `token_system_code_index` (the token query's table), `date_index`, `date_index_by_end` and `uri_index`, one `nodetool` call each (partition sizes, SSTables per read and cells per read, roadmap row 8.4; Cassandra's histograms decay over the node's life, so they include the warm-up and the load). 5.0.9's `tablehistograms` has no tombstone column (its columns are Read Latency, Write Latency, SSTables, Partition Size and Cell Count); tombstones come from `tablestats.txt`, each table's average and maximum tombstones per slice over the last five minutes. `compactionhistory.txt` lists every compaction since the node started. On PostgreSQL, `pg_stat_user_tables`, `pg_stat_wal`, `pg_stat_bgwriter`, `pg_stat_checkpointer` and `pg_locks_waiting` (since the server started, the warm-up and load included). `metrics-before.txt` and `metrics-after.txt` are hfs's own Prometheus counters as served; the window is their difference. The memory samples and RSS figures are as before.

## The operations

| Name | Request | Input |
| --- | --- | --- |
| `create` | `POST /<type>`, one resource | The dataset's own bodies, without their id. So 99.8% Observations, as in the dataset. |
| `read` | `GET /<type>/<id>` | Every id of the dataset, in a fixed scattered order. |
| `update` | `PUT /<type>/<id>`, with new narrative text | The same. Narrative is not a search parameter here, so the indexed values stay the same; on Cassandra the token and URI rows still move to the new `last_updated` and leave tombstones, as `resources_by_type`'s does. |
| `token` | `Observation?code=<system|code>&_count=20` | The 20 most frequent codes in the dataset. |
| `date` | `Observation?date=ge<month>&date=lt<next month>&_count=20` | The 12 busiest months. |
| `uri` | `Observation?_profile=<url>&_count=20` | The 19 profiles in the dataset (the fewer-than-20 is the dataset's own count). |
| `hotkey` | Unconditional `PUT /Patient/<one id>` | Not in the Step 8 matrix and has no calibrated rate: run it with `--ops hotkey --rate N`, or closed-loop as a named case (below). It shows the 409s. |
| `hotkey-marker` | Unconditional `PUT /Patient/<marker>`, every client on the same deleted id at the same instant | A named case, closed-loop only (below). |
| `has` | `Patient?_has:Observation:patient:code=<token's first code>&_count=20` | A named case (below). |

Search queries come from the dataset by rule (most frequent first, ties by value), so every machine and backend runs the same list. Only the first page of each query is fetched.

## What it writes

Under `--out`:

```text
environment-<leg>.json          the HFS commit and build profile, k6, machine, container image and limits, Compose files
runs.csv                        one row per run
summary.csv                     one row per cell, over its runs
<leg>/<size>/<op>/c<N>/run<K>/
    run.json                    every metric, the container's limits and the status of this run
    requests.csv.gz             one row per request: end_ms, op, status, duration_ms, error_code
    bins.csv                    10 s bins: throughput, percentiles, each status class, drops
    memory.csv                  2 s samples: cgroup current, used, anon, file; hfs and k6 RSS
    db-settings.json            nodetool version/info/status and the config, or pg_settings
    proxyhistograms.txt, tablestats.txt, compactionstats.txt, gcstats.txt
    pg_stat_statements.txt, pg_stat_database.txt
    <name>-before.txt           the same readings just before the measured window (see step 7: only gcstats is the window itself)
    host-watch.json             the host's load every 10 s during the measured window
    histogram.csv               latency in log-spaced buckets, 10 per decade from 0.1 ms to 63 s, per status class
    metrics-before.txt, metrics-after.txt   hfs's Prometheus /metrics, just before and just after the window
    tpstats.txt, tablehistograms.txt, compactionhistory.txt                  Cassandra, after the window
    pg_stat_user_tables.txt, pg_stat_wal.txt, pg_stat_bgwriter.txt, pg_stat_checkpointer.txt, pg_locks_waiting.txt   PostgreSQL, after
    k6.log, hfs.log
```

`overnight` also writes `matrix/comparisons.csv`: one row per cell and repetition measured on more than one leg, with how far apart the legs started (`span_min`) and whether one leg met a busy host and another a quiet one (`host_busy_differs`). It reads each run's `measure_started_utc`, the wall-clock time (UTC) its measured window began, which `runs.csv` carries.

`<leg>` is `cassandra`, `postgres-sync-on` or `postgres-sync-off`, so every number carries its baseline (ADR-aacruzgon-0005).

**Run status.** `ok` is a measured run. `not_implemented` (501) and `refused` (other 4xx) mean the server declined the search, so no load ran. `no_success` means no request got a 2xx, `failed` means the run could not finish (the reason is in `run.json`), and `host_slept` means the host slept during the measurement (more than 2 s between the wall clock and the monotonic clock, `host_slept_s` in `run.json` and `runs.csv`, `host_slept_runs` in `summary.csv`): its bins hold a gap, so it is not a measurement, and `--resume` measures it again. All three make the command exit 1.

**Saturated runs.** A dropped iteration never got a virtual user, so its latency is in no percentile, and the more a backend sheds the better what is left looks. A run that dropped more than 1% of its schedule (`drop_pct`, of `offered` = completed + dropped) is marked `latency_reading saturated` in `runs.csv` and `summary.csv`, and counted in `morning-summary.md`. Read its percentiles as what the requests that got a VU saw, never as the backend's latency at that rate. In Step 8's matrix (252 runs), the 103 runs not marked saturated dropped 0 to 0.89%, and the 149 saturated ones 1.05 to 74.5%. At 120 s, PostgreSQL at 80% of its own closed-loop capacity dropped more than 1% in most cells, so a `saturated` run may not mean the backend fell behind. Step 8 kept `maxVUs = concurrency` and ran the 49 cells whose mean drop over its three repetitions was above 1% once more at `--max-vus-factor 4` (B2, ADR-aacruzgon-0120): the drop was lower in all 49, and 35 were at or below 1%.

**Requests cut off at the end.** A request still in flight 10 s after the window closes is cancelled by k6 (`gracefulStop` in `load.js`) and is in neither `requests.csv.gz` nor `offered`; k6 logs nothing for it (#203). In Step 8 the slowest request of any run took 1.6 s.

**Percentiles.** `p50_ms`, `p95_ms` and `p99_ms` cover every response, and `p50_ok_ms`, `p95_ok_ms` and `p99_ok_ms` only the 2xx ones, so a fast 503 or 409 can't pull the figure down.

**Status classes.** `runs.csv` and `summary.csv` count `s2xx`, `s409`, `s412`, `s4xx_other`, `s501`, `s5xx_other` and `s_other` (network errors, 3xx), so a 409 is never lost in `5xx` (roadmap Step 0, Spec). `statuses` carries the full histogram.

**Steady state.** `bins.csv` has one row per 10 s for every run. `steady_change_pct` compares the first and last third of its full bins; a negative value is a decline. On an open-loop run below capacity the rate holds by construction, and the decline shows only as latency and drops. To see a decline in throughput, use the case in the next section.

**Peak container memory.** `memory.peak` counts page cache and reads the limit on any database that has read that much, so it is recorded but is not the headline. `mem_peak_used_mib` is `memory.current` less `inactive_file`, which is what `docker stats` shows, and `mem_peak_anon_mib` is the anonymous memory alone. `oom_killed` is recorded for each run. **The reset method sits beside every memory figure** (`reset` in both CSVs, and they never average together): a restored database starts cold, so it reads low (PostgreSQL at 100,000: 360 MiB used after a restore against 960 after a reload, with the same latency). **ADR-aacruzgon-0002's memory confirmation uses `--reset reload`.** Samples are 2 s apart, so a spike shorter than that can be missed; `memory.peak` still has it, page cache included. A sample that fails or comes back cut short is counted, not guessed: `memory_samples_missed` in `runs.csv` and `summary.csv`, and the morning summary's Missed memory samples column. A run with missed samples has its peaks from part of its samples.

## Running the full matrix

On one Linux machine for every reported number, with each database container held to the reporting profile, 4 CPUs and 5 GiB (ADR-aacruzgon-0002). Roadmap section 1 names a designated 32 GB machine; Step 8 ran on acruzdebian (62.7 GiB, 16 threads) instead (ADR-aacruzgon-0120). Laptop numbers never go in the report. Needs Docker with Compose, Python 3.9 or later, a release `hfs`, and nothing else running in Docker.

```bash
# Build HFS with both backends, once.
cargo build --release -p helios-hfs --features cassandra,postgres

# Pin k6 and verify its checksum. Prints the path of the binary.
python3 docs/Cassandra/benchmark/bench.py fetch-k6 --dest ~/hfs-bench/tools
K6=~/hfs-bench/tools/k6-v2.3.0-macos-arm64/k6   # or k6-v2.3.0-linux-amd64

# The datasets, from row 0.7 (docs/Cassandra/datasets/README.md).
python3 docs/Cassandra/datasets/generate_datasets.py --out-dir ~/hfs-bench/datasets
OUT=~/hfs-bench/report DATA=~/hfs-bench/datasets

# 1. Calibrate on PostgreSQL. Writes docs/Cassandra/benchmark/rates.json: commit it.
python3 docs/Cassandra/benchmark/bench.py calibrate --k6 $K6 --dataset-dir $DATA --out $OUT/calibration

# 2. The three legs of the matrix, on the same schedule.
python3 docs/Cassandra/benchmark/bench.py run --backend cassandra --k6 $K6 --dataset-dir $DATA --out $OUT/matrix
python3 docs/Cassandra/benchmark/bench.py run --backend postgres --baseline on --k6 $K6 --dataset-dir $DATA --out $OUT/matrix
python3 docs/Cassandra/benchmark/bench.py run --backend postgres --baseline off --ops create,update --k6 $K6 --dataset-dir $DATA --out $OUT/matrix

# 3. LWT steady state, closed-loop: three 600 s runs on one data set, on both backends.
#    ADR-aacruzgon-0001's decline showed up in consecutive runs without a reset.
python3 docs/Cassandra/benchmark/bench.py run --backend cassandra --ops create --sizes 10000 --concurrency 32 --mode closed --duration 600 --warmup 60 --no-reset --label lwt-steady --k6 $K6 --dataset-dir $DATA --out $OUT/lwt-steady
python3 docs/Cassandra/benchmark/bench.py run --backend postgres --baseline on --ops create --sizes 10000 --concurrency 32 --mode closed --duration 600 --warmup 60 --no-reset --label lwt-steady --k6 $K6 --dataset-dir $DATA --out $OUT/lwt-steady
```

The defaults are three runs, 120 s measured, 60 s warm-up, the 5 GiB profile, both sizes, all six operations, concurrency 1, 8 and 32. Add `--resume` to continue a matrix that stopped; recorded runs are skipped. A run recorded with another duration, warm-up, rate, mode, profile or max VUs (`--max-vus-factor`), or by another `hfs` (its commit, or the binary's SHA-256, recorded per run as `hfs_binary_sha256`), is not skipped: the resume stops and names the difference, so one cell doesn't mix them. A record made before a key existed is compared on the others. Ctrl-C, `kill <pid>` or a closed terminal stops `run`, `calibrate` and `snapshot-check` cleanly: HFS and k6 are stopped and the database container taken down, so `--resume` can start at once. A second Ctrl-C during that cleanup is ignored, and a stop that arrives while a cleanup is under way waits for it. A terminal may kill the harness before its cleanup is done: Rex kills a closed pane's processes about a second after the hang-up, and Cassandra's `compose down` alone takes about 5 s. So the first signal also starts a reaper in a session of its own, which waits for the harness to exit and, if it was killed first, takes the database down, removes the snapshots a `run` built and writes the CSVs (and, for `overnight`, the state and the morning summary; `overnight` keeps its snapshots, as its own stop does, for `--resume`). Its log is `hfsbench-cleanup-<pid>.log` in the temporary directory (`$TMPDIR` on macOS). While a stop of the same Compose project or results folder is being cleaned up, by the stopped harness or by its reaper, `run`, `calibrate`, `snapshot-check` and `overnight` refuse to start and name its log: start again once the log says the cleanup is done or the log is gone, a few seconds later. Another project's stop (another worker's `--project`, another results folder) doesn't refuse. `kill -9` starts no reaper: HFS, k6 and the database container keep running. Stop HFS and k6 by hand (the next run refuses to start while HFS holds its port, and names it); the next run's reset then takes the container over.

**On a shared machine** add `--docker-budget-gib N` to wait until the sum of the running containers' memory limits plus this leg's fits. On the 18 GB Macs, use `--profile 3g` and never report those numbers.

**Roughly how long.** About 17 hours in total, on timings measured on a laptop:

| Part | Runs | Roughly |
| --- | --- | --- |
| Calibration | 36 cells, 1 run, 60 s each | 1.4 h |
| PostgreSQL `on` | 108 | 6 h |
| PostgreSQL `off`, create and update only | 36 | 2 h |
| Cassandra | 108 | 6.3 h |
| LWT steady state, both backends | 3 runs of 600 s, one load | 1.1 h |

A restore and boot takes about 10 s on PostgreSQL and 21 s on Cassandra. With `--reset reload` the matrix takes about 27 hours.

Per run with reloading, on top of 60 s of warm-up and 120 s measured: PostgreSQL 40 s of reset and settle at 10,000 resources and 3 to 6 minutes at 100,000, where loading dominates; Cassandra about 70 s of reset and boot, and 45 s of load at 100,000. Add `--resume` to continue a part that stopped, and split the parts over several nights if the machine's window needs it.

## An overnight dry run on a laptop

**Two blocks, from the root of a checkout that has `docs/Cassandra/datasets/` (PR #75).** The first takes about 15 minutes, 8 of them the build. Run it any time before bed:

```bash
cargo build --release -p helios-hfs --features cassandra,postgres
python3 docs/Cassandra/benchmark/bench.py fetch-k6 --dest ~/hfs-bench/tools
python3 docs/Cassandra/datasets/generate_datasets.py --out-dir ~/hfs-bench/datasets
```

The second, at bedtime, on mains power with the lid open (or closed only with an external display):

```bash
python3 docs/Cassandra/benchmark/bench.py overnight --hours 8 --dataset-dir ~/hfs-bench/datasets --k6 ~/hfs-bench/tools/k6-v2.3.0-macos-arm64/k6
```

`bench.py overnight` runs the matrix unattended within a time budget. **These are laptop numbers, for timings and bugs, and never go in the report** (ADR-aacruzgon-0002): every run is labelled `laptop-dry-run`, and the output folder holds `NOT-FOR-REPORT.txt`.

`caffeinate -dimsu -w <pid>` keeps the Mac awake while the run lasts (`-d` keeps the display on too; it's harmless, and dimming the screen by hand does not stop the run). It does not stop a closed lid: the Mac sleeps anyway, and a run measured across that sleep is recorded as `host_slept`, not `ok` (see Run status); `--resume` measures it again. The harness uses the 3 GiB profile, the only one that fits an 8.8 GiB Docker VM, and counts the shared dev node's 3 GiB without touching it.

Before starting it checks the datasets against `SHA256SUMS`, the release `hfs`, the pinned k6, the Docker budget and that the HFS port is free, and refuses if any fails. It runs these parts in order, one run at a time. It starts a run only if that run can finish inside the budget, and a steady-state part only if all its runs can:

1. Calibration (PostgreSQL, closed-loop, 60 s per cell, written to `rates-<purpose>.json` in the output folder, never to `rates.json`).
2. The matrix, one part per repetition (`matrix-run1` to `matrix-run3`). Inside each, cell by cell (size, then operation, then concurrency), the legs of that cell run back to back: PostgreSQL `on`, Cassandra, and PostgreSQL `off` for create and update. Their order turns by one place each repetition, so in three repetitions each leg of a create or update cell goes first once; a cell with two legs (read and the searches) has PostgreSQL `on` first in repetitions 1 and 3, and Cassandra first in 2.
3. LWT steady state, on each backend (three no-reset runs of `--lwt-duration`, 600 s by default).

**Why interleaved.** On 2026-11-11 the laptop night measured each leg as one block, hours apart, and the host ran 2 to 3 times slower during the `off` block than during the `on` one, which looked like an effect of `synchronous_commit` (pg-off-oddity). Now the legs of a cell are minutes apart, and each leg's three runs are spread across the night, so a host that changes speed shows as spread between a leg's own runs (`throughput_cv_pct`, `p95_cv_pct`) rather than as a difference between legs. The morning summary's "Host drift between legs" section gives the longest gap between the legs of a cell and lists every cell where one leg met a busy host and another didn't; `matrix/comparisons.csv` has every row. `--order blocks` keeps the old order.

Results go to `~/hfs-bench/<date>/` (`--out` to change it) and nothing is committed.

**To stop it:** Ctrl-C, `kill <pid>`, or closing the terminal. Each stops HFS and k6, takes the database container down, saves the state and writes the morning summary; continue with the summary's `--resume` command. If the terminal kills the harness before that is done (Rex does within about a second), the reaper finishes it and says so in `overnight.log` and under "Stopped by" (see the run section above). `--resume` refuses to start while something else holds the HFS port, and names it. The progress is also in `overnight.log` in the output folder.

**When it has ended,** however it ended, the output folder holds `FINISHED` (the time and why it stopped), and `COMPLETE` too if nothing is left to resume. A new start or `--resume` removes both first.

**In the morning,** read `morning-summary.md`: what ran, how long each part took (awake time: a sleep isn't counted, so the parts can add up to less than the night), when and why it stopped against the budget, failed, busy-host and saturated runs, missed memory samples, and the exact `--resume` command for what's left. Snapshots stay in Docker until the matrix completes; a `run` removes only those it built. To remove them from a matrix you won't finish (2.6 GB for PostgreSQL at 100,000), use the project names, `hfsbench-postgres` and `hfsbench-cassandra` unless you passed `--project`:

```bash
for project in hfsbench-postgres hfsbench-cassandra; do
  docker volume ls -q --filter label=hfsbench.project=$project | xargs -r docker volume rm
done
```

The summary's Host slept column counts runs measured across a sleep; on a Mac, `pmset -g log | grep 'Entering Sleep'` says when it slept, why, and for how long.

## An overnight checkpoint run on a Linux machine

`overnight` on Linux is a checkpoint run: every run is labelled `checkpoint`, and `NOT-FOR-REPORT.txt` and the summary say it is not the Step 8 report run (`--purpose` overrides). Step 8 took its numbers from such runs all the same: the checkpoint-labelled night of 2026-12-03 is its repetition 1 (ADR-aacruzgon-0120). It uses the 5 GiB profile (`--profile 3g` to change it) and no Docker budget unless `--docker-budget-gib` is given, needs the Linux k6 (`fetch-k6` picks `k6-v2.3.0-linux-amd64` there) and the system Docker, and records the machine (CPU model, RAM, kernel, OS) in each `environment-<leg>.json`. The night plan for acruzdebian, with its exact commands, is kept outside the repository with the run's report. Step 8's results, three such repetitions plus B2, B3 and the named cases, are in [`results/step8-2026-12-05/`](results/step8-2026-12-05/README.md), whose README says why they are the report's numbers despite the label (ADR-aacruzgon-0122).

## Reading a smoke run

To try it on a laptop, use a fixed rate and short runs. Numbers from this are for checking that the harness works and go nowhere:

```bash
python3 docs/Cassandra/benchmark/bench.py run --backend postgres --profile 3g --ops create,read --concurrency 8 --sizes 10000 --runs 2 --duration 20 --warmup 5 --rate 50 --k6 $K6 --dataset-dir $DATA --out /tmp/smoke
```

## Named cases (roadmap row 8.4)

Step 8 names four cases beside the matrix: a hot key, a mass update, a broad `_has`, and a check that both backends return the same search results. They are new operations (`hotkey-marker` and `has`, with `hotkey`'s closed-loop runs) and two new commands (`massupdate` and `equivalence`). The matrix's operations, columns, defaults, `rates.json` and `overnight` plan are as they were, and none of the named readings runs for a matrix operation. Give each case its own `--out`.

Three options serve them:

- `--require-hfs-sha256 HEX` refuses to start unless the `hfs` binary's SHA-256 begins with HEX (12 hex digits or more). It is checked before any container starts. It is off unless given.
- `--keep-snapshots` keeps the snapshot volumes a `run` built, so the next case on the same size and backend restores them instead of building its own. Remove them afterwards with `docker volume ls -q --filter label=hfsbench.project=<project> | xargs -r docker volume rm`.
- `--round-ms` sets `hotkey-marker`'s round (default 250).

### What a named run reads from the node

Each run of `hotkey`, `hotkey-marker` or `has` reads the node just before and just after its measured window. The readings are written to `named-before.json` and `named-after.json`, and each is report-only: what fails is named in `named_errors` and the run goes on. On Cassandra a reading has four parts:

- **The settings the cases name,** from `system_views.settings`: `paxos_variant`, `cas_contention_timeout`, `batch_size_warn_threshold`, `batch_size_fail_threshold`, `unlogged_batch_across_partitions_warn_threshold`, `tombstone_warn_threshold` and `tombstone_failure_threshold`.
- **The coordinator's `ClientRequest` metrics** over JMX (`nodetool sjk mxdump`), since the node started. 5.0.9 has no virtual table for them.
- **Counts of the node's warnings in `system.log`,** one per kind, with the last matching lines in `named-<when>-log.txt`. The texts come from the 5.0.9 jar:
  - `BatchStatement`'s "Batch for [<tables>] is of size …", a WARN above `batch_size_warn_threshold` and an ERROR, with the batch refused, above `batch_size_fail_threshold`;
  - "Unlogged batch covering <n> partitions …";
  - `ReadCommand`'s "Read <n> live rows and <m> tombstone cells …" above `tombstone_warn_threshold`;
  - `TombstoneOverwhelmingException`'s "Scanned over <n> tombstones …; query aborted".

  The container lives across restores, so a run's count is the difference between its two readings.

  Four of the five are logged every time they happen, so their counts are exact. The unlogged-batch warning is not: 5.0.9 logs it through `NoSpamLogger` at most once a minute (`BatchStatement.java:390` at `cassandra-5.0.9`). A non-zero `unlogged_batch_warnings` is a lower bound; zero still means none.
- **The `batch_metrics` and `tombstones_per_read` virtual tables,** as text in `named-<when>-batch_metrics.txt` and `named-<when>-tombstones_per_read.txt`.

PostgreSQL has none of these, and its readings are empty.

On a fresh 5.0.9 node, each pattern counted its own line once, and its near-miss control counted nothing:

| Pattern | Line that counted once | Control that counted nothing |
| --- | --- | --- |
| Tombstone warning | a read of 1,500 tombstones | a read of 500 tombstones |
| Batch-size warning | a logged batch of 7 KiB across two partitions | a 1 KiB batch |
| Batch-size failure | a 52 KiB batch | (no separate control) |
| Unlogged-batch warning | an unlogged batch over 11 partitions | (no separate control) |

That node's startup line naming `tombstone_warn_threshold` counted nothing. A batch of one mutation is never checked: a 6 KiB batch to one partition logged nothing.

`bench.py run` writes `named-cases.csv` beside `runs.csv`, one row per named run; `bench.py named-summary OUT` rewrites it. A run's own figures keep their `runs.csv` names. Its other columns are:

- **Settings:** `round_ms` (`hotkey-marker`'s round, empty otherwise), `paxos_variant`, `cas_contention_timeout` and `batch_size_warn_threshold`, as the node reports them.
- **Whether `hotkey-marker`'s clients stayed in step:**
  - `late_puts` counts the PUTs that started more than `--round-ms` after their round's scheduled start;
  - `round_start_lag_max_ms` is the largest lag of any PUT behind its round's start.

  Both come from k6's summary at the end of the run (load.js's `late_puts` and `round_start_lag_ms`), and both are empty for the other operations.
- **Status counts and success rate:** `success_rate_pct` is 2xx over completed requests. `s200`, `s201`, `s409`, `s412`, `s503` and `s504` count each status, and `s_other` the rest (`runs.csv`'s `statuses` has them all).
- **Compare-and-swap counters,** the window's differences in the coordinator's metrics:
  - `cas_write_requests`: compare-and-swaps coordinated, whether their condition held or not (`CASWrite` `Latency`'s count);
  - `cas_write_condition_not_met`: conditions that failed, each one a definite miss;
  - `cas_write_contention`: compare-and-swaps that met contention (the count of `ContentionHistogram`);
  - `cas_write_timeouts`, `cas_write_unknown_result`, `cas_write_failures` and `cas_write_unavailables`;
  - `cas_read_requests` and `cas_read_timeouts`, for `SERIAL` reads;
  - `cas_writes_per_request` = `cas_write_requests` / completed requests, and `extra_cas_writes_per_request`, the same less one;
  - `serial_reads_per_request` = `cas_read_requests` / completed requests.

  A counter is empty if the node restarted between the readings.
- **Point reads per request,** from `tablestats`' "Local read count" before and after the window: `resources_reads` and `token_index_reads` are the reads of `resources` and of `token_system_code_index`, and `resources_reads_per_request` and `token_index_reads_per_request` are those over completed requests.
- **Warnings counted in `system.log` during the window:** `batch_size_warnings`, `batch_size_failures`, `unlogged_batch_warnings`, `tombstone_warnings` and `tombstone_failures`.
- **Errors:** `named_errors` names any part of a reading that failed.

### Hot key (ADR-aacruzgon-0024)

```bash
python3 docs/Cassandra/benchmark/bench.py run --backend cassandra --ops hotkey,hotkey-marker --mode closed \
  --concurrency 2,4,8,16 --sizes 10000 --runs 3 --round-ms 500 --keep-snapshots --dataset-dir $DATA --k6 $K6 --out $OUT/hotkey
```

Run it again with `--backend postgres`, into the same `--out`.

- **`hotkey`, the live variant.** Every client PUTs the same live Patient, back to back. Each request is answered 200, 409 for a definite miss, or 503 or 504 when a compare-and-swap's outcome stayed unknown.
- **`hotkey-marker`, the delete-marker variant.** For the measured run, `bench.py` makes one marker per round: one round every `--round-ms` over `--duration`, plus two more. Each marker is a Patient created and then deleted, made in sequence before the window's readings, so those writes are not in the window's counters. Their ids go to `markers.json`.

  `load.js` paces the clients in rounds. At each round's start, every client PUTs that round's marker, so all of them race to revive one deleted id, the race of ADR-aacruzgon-0024. One revive per round answers 201 and the rest answer 200, unless they miss.

  The warm-up makes its own markers in `setup()`.

  A PUT slower than what is left of its round delays only that client's next PUT. That PUT may then land on a Patient another client has already revived: an update, not a race onto the marker. So choose a round above the p99. `late_puts` and `round_start_lag_max_ms` show whether every client stayed in step. On the Mac at 16 clients and a 500 ms round, no PUT was late and the largest lag was 4 ms.

  `hotkey-marker`'s `throughput_rps` and `ok_rps` are not capacity. The pacing sets them: the clients over `--round-ms`. The window also opens about a second before round 0. The hot key's capacity figures are `hotkey`'s.

**Retries per request.** At `69cb6b312` they are not observable through `hfs`. Its compare-and-swap counters (`CasStats`) are reachable only from Rust, not over HTTP or `/metrics`.

The case records a database-side proxy instead: `cas_writes_per_request`, the node's compare-and-swaps over the requests completed. Nothing else writes to the node during the window. On the Mac's control (one client, 1,000 resources), both variants gave exactly 1.000 compare-and-swaps per PUT. So `extra_cas_writes_per_request` is the mean retries per request. With it come:

- `cas_write_condition_not_met`, the definite misses;
- `cas_write_unknown_result` and `cas_write_timeouts`, the unknown outcomes;
- `cas_write_contention`.

What the proxy cannot give is the distribution of retries per request, or which retry ended in a 409, 503 or 504.

### Broad `_has` (`coverage.md` C7)

```bash
python3 docs/Cassandra/benchmark/bench.py run --backend cassandra --ops has --mode closed --concurrency 1 \
  --sizes 10000,100000 --runs 3 --keep-snapshots --dataset-dir $DATA --k6 $K6 --out $OUT/has
```

Run it again with `--backend postgres`.

The query is `Patient?_has:Observation:patient:code=<code>&_count=20`. `<code>` is the code of the `token` operation's first query, the dataset's most frequent Observation code, so both backends and every machine run the same request. It is written to `named-search.json` beside the derived files, outside their manifest.

Latency is in `runs.csv`, and peak `hfs` memory is `hfs_peak_rss_mib`, sampled every 2 s into `memory.csv`.

Pages read and candidates point-read are not observable through `hfs` at `69cb6b312`. The resolver drains the terminal search's pages inside the process. On Cassandra two figures stand in for them, and neither is exactly what the roadmap names:

- `resources_reads_per_request` counts the point reads of both hops:
  - the terminal search's candidates, the Observations with the code;
  - the outer `_id` search's Patients, the distinct Patients those Observations name.

  audit-196 matched it to the dataset: 591 + 18 = 609 per request at 10,000. On the 1,000-resource file it was 95 + 2 = 97. The terminal hop's candidates alone are this figure less the distinct Patients.
- `token_index_reads_per_request` counts the token engine's slices of its index, not the resolver's pages. At 10,000 it was 7 per request, for what the resolver read as one page of up to 1,000.

### Mass update (walkthrough G8, ADR-aacruzgon-0027)

```bash
python3 docs/Cassandra/benchmark/bench.py massupdate --backend cassandra --sizes 10000,100000 --keep-snapshots \
  --dataset-dir $DATA --k6 $K6 --out $OUT/massupdate
```

Run it again with `--backend postgres`; it costs a few minutes.

For each size, `massupdate` does six things:

1. It restores the loaded, settled snapshot.
2. It PUTs every Observation once, through k6 on `--update-vus` clients (32 by default). Each Observation gets new narrative text. Its indexed values stay the same, but on Cassandra its `resources_by_type`, token and URI rows move to the new `last_updated` and leave tombstones. The count and the scan read only `resources_by_type`.
3. It sends `GET Observation?_summary=count`.
4. It pages `Observation?_count=<--page-count>` (100 by default), unfiltered, to its last page, following `next`. All of this happens well inside `gc_grace_seconds`.
5. Between the steps, it reads `tablestats` (`tablestats-<phase>.txt`) and takes the named reading.
6. It runs the usual collectors at the end.

An error page is recorded, and the scan stops there. The run still counts as measured: at 100,000 the scan nears the failure threshold by construction (roadmap Step 8). A read that crosses `tombstone_failure_threshold` (100,000 per read) is aborted by the node, and `hfs` answers 503; `tombstone_failures` tells that from a node that is down. At 100,000, Step 8's largest read logged 99,789 tombstones, and none failed.

Each run writes these files to `<leg>/<size>/massupdate/run<k>/`:

- `massupdate.json`;
- `pages.csv`, one row per page with its status, time, entries and URL;
- the PUTs' `requests.csv.gz`, `bins.csv` and `histogram.csv`;
- `memory.csv`.

`massupdate.csv` has one row per run, with these columns:

- **The run:**
  - `failure` names what failed;
  - `observations` is the number of Observations, the dataset's own count;
  - `update_vus` is the number of clients.
- **The PUTs:**
  - `update_seconds` and `update_completed`;
  - `update_s2xx` and `update_statuses`;
  - `update_rps`;
  - `update_p50_ms`, `update_p99_ms` and `update_max_ms`.
- **The `count`:** `count_status`, `count_ms`, `count_total` and `count_error`.
- **The scan:**
  - `scan_page_size`, `scan_pages` and `scan_entries`;
  - `scan_complete`, which is true when it reached a page with no `next`;
  - `scan_statuses` and `scan_first_error`;
  - `scan_total_ms`;
  - `scan_page_p50_ms`, `scan_page_p99_ms`, `scan_page_max_ms` and `scan_last_page_ms`;
  - not in the CSV: `scan_distinct_ids`, the scan's distinct ids, is in each run's `massupdate.json` only, and nothing checks it against `scan_entries`, `observations` and `count_total` (#207). In all four of Step 8's runs, the four figures were equal.
- **The time window:** `seconds_update_start_to_scan_end`, against `gc_grace_seconds` (10,800 on `resources_by_type`).
- **`resources_by_type`'s tombstones per slice,** from `tablestats`' last-five-minutes histograms. These are histogram bucket bounds: 1,109 means 925 to 1,109.
  - after the PUTs: `rbt_tombstones_avg_after_update` and `rbt_tombstones_max_after_update`;
  - after the `count`: `rbt_tombstones_avg_after_count` and `rbt_tombstones_max_after_count`;
  - after the scan: `rbt_tombstones_avg_after_scan` and `rbt_tombstones_max_after_scan`.
- **Reads of `resources_by_type`:**
  - `rbt_reads_count`, the reads that the `count` made;
  - `rbt_reads_scan`, the reads that the scan made;
  - `rbt_tombstones_per_read_max` and `rbt_tombstones_per_read_p99`, from the `tombstones_per_read` virtual table.
- **The thresholds and what the node logged:**
  - `tombstone_warn_threshold` and `tombstone_failure_threshold`;
  - `tombstone_warnings` and `tombstone_failures`;
  - `max_tombstones_logged`, the largest count a logged line names, which is exact where the histograms are not;
  - `batch_size_warn_threshold`, `batch_size_warnings`, `batch_size_failures` and `unlogged_batch_warnings`.
- **Memory:** `hfs_peak_rss_mib`.
- **PostgreSQL:** `pg_dead_tuples_after_scan`, the sum of `n_dead_tup`.
- **Provenance:** `started_utc`, and the run's provenance as in `runs.csv`.

### Search-result equivalence (B1)

```bash
python3 docs/Cassandra/benchmark/bench.py equivalence --sizes 10000,100000 --keep-snapshots \
  --dataset-dir $DATA --k6 $K6 --out $OUT/equivalence
```

It runs untimed, on PostgreSQL (synchronous commit on) and then on Cassandra, from the same snapshots. For each size it runs every search the matrix runs (every `token`, `date` and `uri` query in `search.json`) and the `has` query, and follows every page to the last. Each backend's ids go to `ids.json`.

`equivalence.csv` has one row per query and size (`size`, `op`, `query`):

- `same` is true only when both sets are equal, both scans completed, and neither returned an id twice;
- `count_postgres` and `count_cassandra` count distinct ids;
- `only_in_postgres` and `only_in_cassandra` count the ids one backend returned and the other didn't, and `only_in_postgres_sample` and `only_in_cassandra_sample` list up to 10 of them;
- `duplicates_postgres` and `duplicates_cassandra` count the ids returned more than once;
- `pages_postgres` and `pages_cassandra` count pages;
- `complete_postgres` and `complete_cassandra` say whether each scan reached its last page;
- `statuses_postgres` and `statuses_cassandra` give the status counts;
- `first_error_postgres` and `first_error_cassandra` give each scan's first error.

`equivalence-differences.json` holds every row that isn't `same`, with its request and every id found by one backend only. A difference is a finding. A row with `complete_postgres` or `complete_cassandra` false is a scan that failed (see `first_error_*`), not a difference in results, though it is listed there too and its `same` is false (#207). In Step 8 every row completed on both backends.

### Batch sizes

Every named run records `batch_size_warn_threshold` and counts the node's batch-size warnings (`batch_size_warnings`, `batch_size_failures` and `unlogged_batch_warnings`) in `named-cases.csv` and `massupdate.csv`. The node logs only batches over the threshold that span more than one mutation (`BatchStatement.java:333-335`, "We only warn for batch spanning multiple mutations"), so a count of zero says no batch went over. `unlogged_batch_warnings` is a lower bound, as above. It does not give their sizes. The `batch_metrics` virtual table's text, in `named-<when>-batch_metrics.txt`, has the node's partitions-per-batch percentiles.

### Not observable at `69cb6b312`

| Not observable | What the cases record instead |
| --- | --- |
| Retries per request | The node's compare-and-swaps per request (above). |
| The pages the `_has` resolver reads, and the candidates it point-reads | The index slices of `token_system_code_index` per request, which are not pages, and the reads of `resources` per request, which cover both hops (above). |
| The exact number of tombstones each read scanned | Histogram bounds, and the exact count on each read that crossed `tombstone_warn_threshold`, which the node logs. |
| The size of a batch under 5 KiB | Nothing: the node logs only batches over the threshold. |

The AND-driver case (C5) and `count` across versions are not measured.

## Not in this harness

- The AND-driver case (C5) and `count` across versions: Step 8 leaves them unmeasured.
- Tombstones scanned per slice are in `tablestats.txt` (`Average tombstones per slice`). The matrix records no batch sizes; the named cases count the node's batch-size warnings (below).
- Comparison with upstream's published numbers. Upstream's `fhir-benchmark.yml` stays disabled (ADR-aacruzgon-0120).
