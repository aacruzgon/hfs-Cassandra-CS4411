# ADR-aacruzgon-0122: Step 8's benchmark numbers are the three overnight repetitions of 2026-12-03 to 05 plus B2, B3 and the named cases, despite the "CHECKPOINT RUN" banner; each repetition's p95 is shown, with the mean of the three beside it, labelled

- **Date:** 2026-12-05 (repetition 1 accepted as part of the report run on 2026-12-03, about 22:45 EST, per the earlier draft)
- **Status:** accepted
- **Context:**
    - **What Step 8 asks.** Roadmap Step 8: "Benchmarks per the proposal: 10,000 and 100,000 resources; create, read-by-ID, update, token, date and URI searches; concurrency 1, 8, 32; warm-up then three runs", plus the hot-key, mass-update and broad `_has` named cases; exit criterion "Raw CSVs for every configuration committed with the commit hash and environment record". Row 8.4: "Benchmarks on both backends: raw CSVs, environment record, `nodetool` histograms, tombstones per read".
    - **The banner.** `bench.py overnight` has two purposes, `laptop-dry-run` (macOS) and `checkpoint` (Linux), and no report purpose. On Linux every run is labelled `checkpoint` and `NOT-FOR-REPORT.txt` reads "CHECKPOINT RUN, NOT THE STEP 8 REPORT RUN. … the report's numbers come from Step 8's own run (roadmap row 8.4)" (`PURPOSES`, `bench.py` at `69cb6b312`). The harness was written expecting a separate report run.
    - **What ran**, all on acruzdebian (not the roadmap's designated 32 GB machine: ADR-aacruzgon-0120, decision 6) with every runner and timer stopped, harness `69cb6b312` and `hfs` `3e27f6387fed…` (`0.2.11 (git 69cb6b312)`) unless named:

      | Part | When | How | Runs |
      | --- | --- | --- | ---: |
      | Calibration (PostgreSQL `on`, closed loop, 60 s) | 2026-12-03 night | `overnight --runs 1` | 36 |
      | Matrix, repetition 1 | 2026-12-03 night | same | 84 |
      | LWT steady state, both backends | 2026-12-03 night | same | 6 |
      | Matrix, repetitions 2 and 3 | 2026-12-04 21:37 to 12-05 08:00 EST | `overnight --runs 3 --resume`, same output folder; `--resume` compares every `RESUME_KEYS` value with repetition 1's runs | 168 |
      | B2: the 49 cells whose mean `drop_pct` over repetitions 1–3 was above 1 %, at `--max-vus-factor 4` | 2026-12-05 10:40–14:20 EST | `bench.py run`, 1 run, the matrix's rates | 49 |
      | B3: Cassandra's closed-loop capacity per cell, the calibration's settings | 2026-12-05 14:23–16:13 EST | `bench.py run --mode closed` (`calibrate` measures PostgreSQL only) | 36 |
      | Named cases: mass update, equivalence, broad `_has`, hot key | 2026-12-05 16:18–20:12 EST | `named-night.sh`, harness #196 at `57c316ec3`, the same `hfs` binary | 60 timed, plus 2 untimed |

      Every run is `ok`: 0 failed, 0 busy by the harness, 0 OOM, no CI job (`bench-reps23/night-status.md`, `b2b3-results.md`, `named-results.md`).
    - **Quietness.** The harness's busy check under-reads foreign CPU on this host (ADR-aacruzgon-0120). From repetition 2 on, and for B2, B3 and the named cases, a passive cgroup v2 recorder ran beside every run: per run, median foreign CPU 3.1 to 4.5 % of one CPU over 313 runs, none at or above 200 %. Repetition 1, the calibration and the LWT steady state ran without it.
- **Decision:**
    1. **These are row 8.4's numbers.** The matrix's three repetitions, the calibration, the LWT steady state, B2, B3 and the named cases are Step 8's benchmark results.
    2. **The banner stays.** No file the harness wrote is edited. `NOT-FOR-REPORT.txt`, the morning summary's banner and the `checkpoint` labels are explained by this entry and by the results README, and the report cites this entry where it cites the data. Only the `overnight` parts carry the banner; B2, B3 and the named cases ran through `bench.py run` and don't.
    3. **Averaging: both, labelled** (Alan, 2026-12-05 late).
        - **Per repetition.** The committed results show each repetition's p95 per cell (`backend`, `size`, `op`, `concurrency`) separately, from `runs.csv`'s `ok` rows: `matrix/cells-by-repetition.csv` has `_run1` to `_run3` for `p95_ok_ms`, `ok_rps` and `drop_pct`, and `tools/cells_by_repetition.py` makes it.
        - **The mean.** Beside them is the mean of the three, as `summary.csv`'s `_mean` columns give it (`p95_ok_ms_mean`, `ok_rps_mean`, `drop_pct_mean`). It is labelled "mean of three per-run p95 values, not a pooled percentile". The video's slides 15–17 use this mean, for brevity.
        - **Why the mean is acceptable here.** Each run's p95 is a complete measurement of one repetition: a fresh reset, the same rate and the same settings, with run 1 to 3 differing only in the time of night and the leg order. Their mean gives the three repetitions equal weight, and the per-repetition values and `_cv_pct` beside it show the spread it summarises.
        - **What the mean is not.** It is not a pooled p95 over all the requests of the three runs, and not the p95 any single run had. Percentiles are never pooled across runs.
        - **B2 and B3** are single runs and are never averaged with the matrix (`max_vus` is part of `summary.csv`'s key).
    4. **Saturated cells.** Every latency figure carries its achieved `ok/s` and `Dropped %`. A cell above 1 % dropped is shown apart, compared on throughput, or by its B2 run at 4× the virtual users.
    5. **Publication.**
        - **Committed:** the cleaned CSVs and environment records of every part, under `docs/Cassandra/benchmark/results/step8-2026-12-05/`, as Step 8's exit criterion asks ("committed").
        - **Released:** the rest of the cleaned evidence (the full `nodetool` files, the logs, the recorder's files, the drivers) as `benchmark-results-step8-2026-12-05.tar.gz` (SHA-256 `95811242ece8…3521`) in the release `benchmark-results-2026-12-05`, published with the merge of this entry's pull request, after #76 and #196.
        - **The `nodetool` readings are in both**, fetched read-only from the benchmark machine. The release has each Cassandra run's `tablestats.txt`, `tablestats-before.txt` and `tablehistograms.txt` (199 runs). The committed `nodetool-summary.csv` has one row per Cassandra run and table (1,990 rows): tombstones per read as `tablestats`' average and maximum tombstones per slice (5.0.9's `tablehistograms` has no tombstone column), and `tablehistograms`' latency, SSTable and partition percentiles. `tools/nodetool_summary.py` makes it from the release, copying each value as the file's text.
        - **Private details are replaced:** in the committed files, the host name and the home paths; in the release, also other projects' cgroups and services, the VPN and two disk UUIDs. Every number stays byte-identical to the evidence. The "paused by Alan" notes are kept, and the per-run folders are left out.
- **Alternatives considered:**
    - **Add a `report` purpose and run again:** lost. A new run with its own calibration, about 12 more machine hours, for the same harness, binary and settings, which did not fit before Milestone C (2026-12-06).
    - **Edit the banner out of the files:** lost. The files would no longer be what the harness wrote; the record belongs in the log.
    - **Report one repetition:** lost. Step 8 and row 0.6 ask for three runs and their variation.
    - **The mean alone (the first draft of this entry):** lost. It hides the repetitions, which the 2026-12-04 decision asks to show.
    - **The repetitions alone, with no mean (the 2026-12-04 line read strictly):** lost. The slides needed one figure per cell, and the mean, labelled, gives it without hiding the three.
    - **Median of three instead of the mean:** not chosen. With n = 3 the median is the middle run, and the three values are shown anyway.
    - **Pool the three runs' requests into one percentile:** lost. It weights a run by its request count and hides run-to-run variation.
- **Consequences:**
    - A reader of the raw files sees "NOT THE STEP 8 REPORT RUN" next to the numbers the report uses; the results README and this entry explain it.
    - Repetition 1's quiet-host claim rests on the tick formula alone (ADR-aacruzgon-0120); repetitions 2–3, B2, B3 and the named cases have the recorder too.
    - The harness README in the repository still names the benchmark host (`README.md`'s host-load note); Alan decided to leave it (2026-12-05).
    - The report states `paxos_variant: v2` beside the numbers, as the design requires ("We run `paxos_variant: v2` … and say so in every benchmark report", `cassandra-discussion.md:228`).
    - Row 8.4 is ticked.
- **AI involvement:**
    - **Tools:** Claude Code (Opus 5.5): the orchestrating session; workers `step8-plan` (proposed keeping the label), `bench-night-06` (repetition 1), `bench-reps23` (repetitions 2–3, B2, B3, named cases), `results-release` (the cleaned archive), `pr76-final` (this draft).
    - **What the AI proposed:** keep the banner and record the decision here; the mean of three per cell with the spread; drop and ok/s beside every latency. It also pointed out (worker `pr76-final`, 2026-12-05) that the mean conflicted with the 2026-12-04 line.
    - **What the human changed** (Alan's recorded decisions):
        - 2026-11-09, on #76: raw CSVs as a release asset, `summary.csv` and `runs.csv` committed. Replaced on 2026-12-05 late (below).
        - 2026-12-03, about 22:45, accepting `step8-plan`'s recommendations: "keep tonight's checkpoint label, ADR records night-2026-12-03 output as report run rep 1"; the named cases on `69cb6b312`; "no p95 budget set in advance, report measured p95 with PostgreSQL beside".
        - 2026-12-04, from `bench-method-research`: add B1 (search-result equivalence), B2 (the saturated cells at `--max-vus-factor 4`) and B3 (Cassandra's closed-loop capacity); B5, a 2 h LWT run, becomes a stated limitation ("first 30 min, still declining"). For the report: "CI on backend difference, no averaging of percentiles across runs, reps shown separately, steady_change_pct per cell, bins.csv plots, \"equal offered load, not equal utilisation\", checkpoint frequency noted".
        - 2026-12-04, about 10:50: the recorder beside repetitions 2–3, noted as a difference from repetition 1. 13:56: repetitions 2–3 start only once every PR is merged (they started at 21:37 EST).
        - 2026-12-05, 10:38: go for B2 and B3 on `69cb6b312`, B3 as `run --backend cassandra --mode closed`; the named cases written by a worker on the Mac and run that night.
        - 2026-12-05 night: keep the "paused by Alan" notes; leave the per-run folders out of the release; publish after #76 and #196 merge; leave the host name in #76's README.
        - 2026-12-05 late: commit the cleaned CSVs and environment records under `docs/Cassandra/benchmark/results/` and release the rest; add the `nodetool` files to both; approve this entry as drafted, to go in the results PR with row 8.4.
        - 2026-12-05 late, on averaging: "both, labelled". The committed results show each repetition's p95 separately, as the 2026-12-04 line says ("no averaging of percentiles across runs, reps shown separately"), and the mean beside it, labelled "mean of three per-run p95 values, not a pooled percentile". This refines the 2026-12-04 line: the mean is kept because the slides (15–17) used it for brevity, and it is acceptable because it gives each complete repetition equal weight with the three values beside it. It is not a pooled p95 over all requests (decision 3).
    - **Verified:** by this worker, from `bench-reps23/evidence/`: `matrix/runs.csv` 252 rows, 84 `ok` per repetition, all labelled `checkpoint`; `b2/runs.csv` 49 `ok` at 4× max VUs; `b3/runs.csv` 36 `ok`; `calibration` 36 and `lwt-steady` 6 `ok`; 0 busy, 0 OOM in each; `NOT-FOR-REPORT.txt`'s text; the recorder's per-run medians from `per-run-*.csv`. In the repository: the committed folder's 43 files were byte-identical (SHA-256) to the `results-release` worker's cleaned tree when copied (`214b16f0f`), and since then only its README has changed, in two sentences (the machine, and the rates now in the harness's `rates.json`); its two scripts, run from the repository, regenerate `matrix/cells-by-repetition.csv` and `nodetool-summary.csv` byte for byte (the latter from the archive, which matches its `SHA256SUMS` and holds the three `nodetool` files of all 199 Cassandra runs); the release's private-detail scan finds nothing unexplained in the folder. Not verified here: the named cases' CSVs beyond `named-results.md`, and the archive's cleaning (the `results-release` worker's `verify.py`).
- **Links:**
    - **PRs:** #76 (harness), #196 (named cases).
    - **Docs:** roadmap Step 8 and rows 0.6, 0.8, 8.4, 8.12, section 11; ADR-aacruzgon-0001, 0002, 0005, 0024, 0027, 0120, 0121.
    - **Files:** `docs/Cassandra/benchmark/results/step8-2026-12-05/` and its README.
    - **Release:** `benchmark-results-2026-12-05`, published with this entry's pull request's merge.
