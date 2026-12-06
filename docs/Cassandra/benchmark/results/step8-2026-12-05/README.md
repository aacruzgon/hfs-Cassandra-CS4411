# Step 8 benchmark results (2026-12-03 to 05)

These are the CSVs and environment records of the Step 8 benchmarks: the Cassandra backend against PostgreSQL, on one Linux machine. The rest of the results are in the release [`benchmark-results-2026-12-05`](https://github.com/aacruzgon/hfs-Cassandra-CS4411/releases/tag/benchmark-results-2026-12-05). There, `benchmark-results-step8-2026-12-05.tar.gz` holds the same CSVs and environment records, with its own README, but not the two tables made here (`nodetool-summary.csv`, `matrix/cells-by-repetition.csv`) or `tools/`; it adds:
- the full `nodetool` readings of every Cassandra run;
- the logs;
- the passive host recorder's data;
- the scripts that drove B2 and the named cases;
- a README with the exact command for each part.

The method and every column are described in [`../../README.md`](../../README.md).

## What is here

| Folder | What it is | Runs | Harness |
| --- | --- | ---: | --- |
| `matrix/` | 10,000 and 100,000 resources × create, read, update, token, date and uri × concurrency 1, 8 and 32. Three legs: Cassandra, PostgreSQL with `synchronous_commit` on, and PostgreSQL `off` (create and update only). Three repetitions (`run` 1–3). Open loop at 80 % of PostgreSQL's calibrated capacity, `max_vus` = concurrency, 120 s measured after a 60 s warm-up, from a restored snapshot. | 252 | `69cb6b312` |
| `calibration/` | PostgreSQL `on`, closed loop, 60 s per cell. These are the capacities the matrix's rates come from (`rates-checkpoint.json`; the same 36 rates are the harness's [`rates.json`](../../rates.json)). | 36 | `69cb6b312` |
| `lwt-steady/` | Create at 10,000, concurrency 32, closed loop, three 600 s runs without a reset in between, on each backend. | 6 | `69cb6b312` |
| `b2/` | The 49 matrix cells whose mean `drop_pct` was above 1 %, run again at `--max-vus-factor 4`. | 49 | `69cb6b312` |
| `b3/` | Cassandra's closed-loop capacity per cell, with the calibration's settings. | 36 | `69cb6b312` |
| `named/massupdate/`, `named/equivalence/`, `named/has/`, `named/hotkey/` | The named cases of roadmap row 8.4: mass update (G8), search-result equivalence (B1, 101 queries, all `same`), broad `_has` (C7), and the hot key (ADR-aacruzgon-0024). | 60 timed | `57c316ec3` |

**Files:**
- **Every part except the mass update and equivalence cases** has `runs.csv` (one row per run), `summary.csv` (one row per cell) and `environment-<leg>.json`. The environment record holds the HFS commit and binary SHA-256, HFS's settings, k6, the machine, the container image digest and limits, and the Compose files.
- **The named cases:** `named/has/` and `named/hotkey/` add `named-cases.csv`. `named/massupdate/` and `named/equivalence/` hold only their own CSV (`massupdate.csv`, `equivalence.csv`) and two environment records, which have no container block, so no image digest or limits.
- **`matrix/comparisons.csv`** gives, for each cell and repetition, how far apart the legs started.
- **`matrix/cells-by-repetition.csv`** gives, for each cell, the three repetitions side by side and their mean (see Averaging).

**`nodetool-summary.csv`** has one row per Cassandra run and table, 1,990 rows.
- **Tombstones per read:** the average and maximum tombstones per slice from `tablestats`.
- **Read and write latency percentiles** from `tablehistograms`.
- **Also:** read and write counts before and after the window, SSTables per read, partition size and cell count.
- **How it was made:** [`tools/nodetool_summary.py`](tools/nodetool_summary.py) built it from the release's `nodetool` files. Every value is the file's own text. The script's docstring says what each column covers: `tablehistograms` decays over the node's life and includes the warm-up, and 5.0.9's `tablehistograms` has no tombstone column.
- **Why a summary:** the full files (10.4 MB) stay in the release.

## How it was run

**The harness and the binary:**
- **`69cb6b31249b4e33fadcd13200901e1ae9b61d5c`** (PR #76) ran everything except the named cases. `57c316ec33e78d8e796ccbb931a1ea8bcbf5daa1` (PR #196) ran the named cases.
- **One `hfs` binary for every part:** `hfs 0.2.11 (git 69cb6b312)`, a release build, SHA-256 `3e27f6387fed050160b9c7b60aa4b9403527fcdb074446edfc0c08ab3854de07`.

**What the three repetitions share:** harness, binary, datasets, k6, images, Compose files, profile and rates. `bench.py overnight --resume` refuses a cell whose settings differ.

**The host during every run:**
- `host_busy` is `False` in every row;
- no CI job ran (`host_ci_jobs_during` is empty);
- no container was killed for memory (`oom_killed` is `False`);
- the machine's CI runners and timers were stopped by hand.

**The machine:**
- **CPU:** AMD Ryzen 7 5800X, 8 cores, 16 threads, `amd-pstate-epp` with governor `powersave`.
- **Memory and disk:** about 62.7 GiB RAM, an NVMe SSD with ext4.
- **Software:** Debian 13 (trixie), kernel `6.12.118+deb13-amd64`, Docker 26.1.5.
- **Each database container:** 4 CPUs and a 5 GiB memory limit with no swap. That is the reporting profile of ADR-aacruzgon-0002: Cassandra 5.0.9 with a 2 GiB heap, PostgreSQL 18.6.
- **k6:** v2.3.0.
- **Datasets:** those of the release `benchmark-datasets-2026-11-09`, checked before every run.

## Averaging

**A cell's figure is the mean of three per-run p95 values, not a pooled percentile.** A cell is (`backend`, `size`, `op`, `concurrency`).
- **How:** over the rows of `matrix/runs.csv` with `status == ok`, each of `p95_ok_ms`, `ok_rps` and `drop_pct` is averaged (arithmetic mean) across the cell's three runs. The presentation's slides use these means.
- **Each repetition is shown:** [`matrix/cells-by-repetition.csv`](matrix/cells-by-repetition.csv) has one row per cell (84). For each metric it has the three runs' own values, `<metric>_run1` to `_run3` as `runs.csv` has them, beside `<metric>_mean_of_per_run_values`, the mean written in full as Python prints the float (so it rounds as the slides do). [`tools/cells_by_repetition.py`](tools/cells_by_repetition.py) makes it from `matrix/runs.csv` (standard library only: `python3 tools/cells_by_repetition.py`).
- **Why a mean of p95s is not a pooled p95:** the 95th percentile of all three runs' requests together would need the per-request data, which is in no CSV here. It can lie anywhere between the smallest and largest run's p95, and need not equal their mean. Read the spread of the three runs beside the mean.
- **Against `summary.csv`:** `matrix/summary.csv` has the same means (`p95_ok_ms_mean`, `ok_rps_mean`, `drop_pct_mean`), within the last digit of rounding.
- **Which latency to use:** `p95_ok_ms` counts only 2xx responses.
- **Saturated runs.** A run with `drop_pct` above 1 is marked `latency_reading saturated`. Its percentiles are those of the requests that got a virtual user, not the backend's latency at that rate.

## Why the overnight files say "CHECKPOINT RUN, NOT THE STEP 8 REPORT RUN"

**Where the label appears:**
- the `operating_note` in the environment records of `matrix/`, `calibration/` and `lwt-steady/`;
- `run_note` in `rates-checkpoint.json`;
- the run labels `checkpoint…`.

**Where it comes from:** at `69cb6b312`, `bench.py overnight` writes that label on Linux for every run. `checkpoint` is one of its only two purposes; the other is `laptop-dry-run`, on macOS.

**Why these are the Step 8 numbers anyway:** the project lead decided to use these runs as the Step 8 numbers. They ran on the benchmark machine (not the roadmap's designated 32 GB machine: ADR-aacruzgon-0120, decision 6, records the deviation), with the reporting profile, the published datasets and three repetitions. B2, B3 and the named cases ran through `bench.py run`, which writes no such label.

## Private details

**What was replaced** in these files, by neutral placeholders:
- the machine's host name (`bench-host`);
- the user's home and working paths (`/home/user`, `/home/user/bench`).

The release's recorder data had more replaced; its README lists them.

**What did not change:** every number, boolean and null, and every other byte. This was checked file by file, column by column.
