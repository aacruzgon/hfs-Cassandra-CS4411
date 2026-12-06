# ADR-aacruzgon-0121: Row 0.8: both PostgreSQL baselines ran, `synchronous_commit` `on` for every cell and `off` for create and update, and every number names its leg

- **Date:** 2026-12-05
- **Status:** accepted
- **Context:**
    - Roadmap row 0.8: "PostgreSQL baseline CSVs for both dataset sizes; decide whether the `synchronous_commit = off` baseline (`docker/postgres/docker-compose.async.yml`) is run too, and label every number with its baseline (ADR-aacruzgon-0005)". ADR-aacruzgon-0005 left to row 0.8 "whether the report uses one baseline or both".
    - **The durability windows** (ADR-aacruzgon-0001, 0005): Cassandra `commitlog_sync: periodic`, 10 s, can lose about 10 s of acknowledged writes; PostgreSQL `on` loses none; PostgreSQL `off` loses at most "three times wal_writer_delay", and "Unlike fsync, setting this parameter to off does not create any risk of database inconsistency" (PostgreSQL 18, `runtime-config-wal.html`, `synchronous_commit`; `wal-async-commit.html` gives the same bound: "The actual maximum duration of the risk window is three times wal_writer_delay". Both quotes checked verbatim on postgresql.org on 2026-12-06; see Links).
    - **What ran** (harness #76 at `69cb6b312`, `hfs` `3e27f6387fed…` = `0.2.11 (git 69cb6b312)`, acruzdebian, 2026-12-03 to 05): the matrix's three legs, interleaved per cell, at the same target rate (80 % of PostgreSQL `on`'s capacity): PostgreSQL `on` 36 cells, Cassandra 36, PostgreSQL `off` 12 (create and update, both sizes, c1, c8, c32). Three repetitions: `matrix/runs.csv` has 252 rows, 84 `ok` per repetition (108 `postgres-sync-on`, 108 `cassandra`, 36 `postgres-sync-off`). Calibration (36 cells) and the LWT steady state ran on `on`.
    - **Write cells, mean of the three repetitions** (`matrix/summary.csv`, `p95_ok_ms_mean` in ms; achieved `ok_rps_mean` and `drop_pct_mean` beside):

      | Cell | Cassandra | PostgreSQL `off` | PostgreSQL `on` |
      | --- | ---: | ---: | ---: |
      | create, 10,000, c32 | 2.02 (1182 ok/s, 0.0 %) | 3.67 (1181, 0.1 %) | 8.52† (1160, 1.9 %) |
      | update, 10,000, c32 | 3.45 (1134, 0.0 %) | 4.14 (1134, 0.0 %) | 4.80 (1134, 0.0 %) |
      | create, 100,000, c32 | 2.11 (1139, 0.0 %) | 3.93 (1137, 0.1 %) | 12.57† (1105, 3.0 %) |
      | update, 100,000, c32 | 3.44 (890, 0.0 %) | 4.50 (887, 0.4 %) | 14.94† (856, 3.8 %) |

      † Saturated: the mean drop is above 1 %, so this p95 is what the requests that got a virtual user saw, not PostgreSQL `on`'s latency at that rate (ADR-aacruzgon-0122, decision 4). Compare these three cells on `ok/s`, or by their B2 run at 4× the virtual users (`b2/runs.csv`):
      - create, 10,000: p95 12.85 ms, 1177.3 ok/s, 0.4 % dropped;
      - create, 100,000: p95 32.54 ms, 1127.7 ok/s, 0.99 % dropped;
      - update, 100,000: p95 68.22 ms, 859.8 ok/s, 3.4 % dropped, still saturated.

      Cassandra and `off` dropped under 1 % in all four cells and had no B2 run.

      In the write cells at c1, `on` dropped 27–37 % of its schedule, `off` 6–20 %, Cassandra 1.9–2.4 %.
- **Decision:**
    - **Both baselines are run and reported.** `on`, PostgreSQL's default, for all 36 cells: the report's main comparison. `off` for create and update only, at both sizes and every concurrency: `synchronous_commit` decides when a commit waits for its WAL flush, and reads and searches write no WAL to wait for. *(Inferred from the docs; no read cell ran with `off`.)*
    - **Labelling.** Every number names its leg: `cassandra`, `postgres-sync-on` or `postgres-sync-off`, the harness's `<leg>` (`README.md`, "What it writes"; ADR-aacruzgon-0005), carried by the `backend` and `synchronous_commit` columns of `runs.csv` and `summary.csv`, and by `environment-<leg>.json`. The report writes them "Cassandra (periodic, 10 s)", "PostgreSQL `on`", "PostgreSQL `off`".
    - **The caveat beside every write table:** Cassandra's acknowledged writes are less durable than either PostgreSQL baseline. `off` is the closer like-for-like on acknowledgement; `on` is the like-for-like on what a FHIR client is promised. The caveat also cites row 8.1's finding: a single node under `periodic` is not durable across tables after a `kill -9` (ADR-aacruzgon-0118, decision 4; first observed in #182), while the benchmark stays on `periodic` (ADR-aacruzgon-0001, 0005).
    - **The CSVs:** every leg's cleaned `runs.csv`, `summary.csv` and `environment-<leg>.json` are committed under `docs/Cassandra/benchmark/results/step8-2026-12-05/`, as Step 8's exit criterion asks ("Raw CSVs for every configuration committed with the commit hash and environment record"). The rest of the evidence goes in the release `benchmark-results-2026-12-05`, published with PR #198's merge (ADR-aacruzgon-0122).
- **Alternatives considered:**
    - **`on` only:** lost. The write comparison would mix durability with speed, and couldn't say how much of the gap is the flush.
    - **`off` only:** lost. It understates PostgreSQL's normal durability.
    - **`off` for every cell:** lost. 24 more cells, about 1.5 h per repetition (24 runs at the matrix's median of 217 s between run starts, the same in all three repetitions), to measure a setting that changes only writes.
    - **Cassandra with `commitlog_sync: batch` or `group`:** not this entry's choice. It would change the benchmark after repetition 1 and reopen ADR-aacruzgon-0001.
- **Consequences:**
    - The report's write tables have three columns, the read and search tables two.
    - Every published latency row carries its achieved `ok/s` and `Dropped %` (re-audit question 2): a saturated cell's percentiles leave out its dropped arrivals. Cells above 1 % dropped are shown apart or compared on throughput, or by B2's 4× run (ADR-aacruzgon-0122).
    - PostgreSQL's LWT steady state is reported from 2026-12-03 (1237.9 ok/s, CV 5.3 %); the 2026-11-28 figure (631.7) is not compared with it. The re-audit reran the 11-28 binary on 2026-12-04 (1338.6 ok/s, against 1304.6 for `69cb6b312`): not a code difference; the 11-28 host was waiting on I/O.
    - Row 0.8 is ticked.
- **AI involvement:**
    - **Tools:** Claude Code (Opus 5.5): the orchestrating session wrote the first draft; `bench-night-06` and `bench-reps23` ran the legs; `pr76-final` updated the draft.
    - **What the AI proposed:** both baselines, `off` for writes only, `on` as the main comparison, the durability caveat.
    - **What the human changed** (Alan's recorded decisions):
        - 2026-10-13, ADR-aacruzgon-0005: `on` as the default with an `off` override, "every reported number states which baseline it comes from", and whether the report uses one baseline or both "deferred to item 0.8".
        - 2026-11-09, among the ten W0 recommendations he accepted: "`synchronous_commit = off` for create and update only, both sizes, every number labelled".
        - 2026-12-04, about 10:25, on #193's row 14: a `batch` strict test, a `periodic` variant recorded without failing, and the docs' option (b) (ADR-aacruzgon-0118), which the caveat above cites.
        - 2026-12-05 late: commit the cleaned CSVs and environment records under `docs/Cassandra/benchmark/results/` and release the rest; add the `nodetool` files to both; approve this entry as drafted, to go in the results PR with row 0.8.
    - **Verified:** the leg counts, statuses and the table recomputed by this worker from `bench-reps23/evidence/matrix/runs.csv` and `summary.csv` (252 rows, all `ok`, 0 busy, 0 OOM), and again from the committed `results/step8-2026-12-05/matrix/summary.csv` and `runs.csv` (the same figures; c1's drops are those of the write cells). The PostgreSQL quotes, read verbatim on the two postgresql.org pages in Links on 2026-12-06. Not verified here: that reads are unaffected by `off` (inferred).
- **Links:**
    - **PRs:** #198 (this entry and the results), #76 (the harness).
    - **Files:** `docker/postgres/docker-compose.yml`, `docker-compose.async.yml`, `docs/Cassandra/benchmark/` (PR #76), `docs/Cassandra/benchmark/results/step8-2026-12-05/`.
    - **Docs:** roadmap rows 0.6, 0.8, 8.4; ADR-aacruzgon-0001, 0002, 0005, 0120, 0122.
    - **External:** https://www.postgresql.org/docs/18/runtime-config-wal.html#GUC-SYNCHRONOUS-COMMIT, https://www.postgresql.org/docs/18/wal-async-commit.html
