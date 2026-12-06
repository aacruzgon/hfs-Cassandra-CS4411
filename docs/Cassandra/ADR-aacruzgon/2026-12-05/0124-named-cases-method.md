# ADR-aacruzgon-0124: How the harness measures Step 8's named cases (PR #196): separate operations and commands beside the frozen matrix, node-side proxies for what `hfs` doesn't report at `69cb6b312`

- **Date:** 2026-12-05
- **Status:** accepted
- **Context:**
    - **What Step 8 asks.** Roadmap Step 8, row 8.4, names cases beside the matrix:
        - the hot key of ADR-aacruzgon-0024, live and delete-marker;
        - the mass update of walkthrough G8 (ADR-aacruzgon-0027);
        - the broad `_has` of `coverage.md` C7;
        - the batch sizes, from Step 8's first task.

      Alan added B1, a check that both backends return the same search results, on 2026-12-04.
    - **What the harness had.** At `69cb6b312` (#76, ADR-aacruzgon-0120) it had only `hotkey`, an open-loop live PUT.
    - **Four constraints** made these decisions rather than routine changes:
        - **The matrix was frozen.** Its operations, columns, defaults, `rates.json` and `overnight` plan could not change, because repetitions 2 and 3 and B2 ran on `69cb6b312` that same day.
        - **The cases had to run on the matrix's own `hfs` binary,** `3e27f6387fed…` (`git 69cb6b312`). The backend was frozen at `69cb6b312` for Step 8.
        - **Some of what the roadmap asks for can't be seen through `hfs` at `69cb6b312`** (table below).
        - **A delete-marker race needs every client on the same deleted id at once.** A single marker made in `setup()` would race only on the first wave.
- **Decision:**
    1. **Separate entry points.**
        - The cases are new k6 operations, `hotkey-marker` and `has`, run through `run`, and new commands, `massupdate` and `equivalence`, each with its own `--out`.
        - The node readings run only for named operations.
        - `--require-hfs-sha256` refuses any binary but the matrix's, and `--keep-snapshots` lets the cases share snapshot volumes.
        - Every matrix path is unchanged (Verified).
    2. **Paced rounds for the delete marker.**
        - For the measured run, `bench.py` makes one marker per round: a Patient created, then deleted, before the window's readings. The warm-up makes its own markers in k6's `setup()`.
        - Rounds come every `--round-ms` (default 250; 500 on the night). At each round's start, every client PUTs that round's marker, so all of them race to revive one deleted id.
        - `late_puts` and `round_start_lag_max_ms` record whether the clients stayed in step.
    3. **A node-side proxy for retries per request.** It is the coordinator's `ClientRequest` `CASWrite` count (JMX, `nodetool sjk mxdump`) divided by the requests completed, reported beside `ConditionNotMet`, `UnknownResult`, `Timeouts` and `ContentionHistogram`.
    4. **Proxies for `_has`.** Over the window, per request:
        - the local reads of `resources`, which count both hops' candidates;
        - the index slices of `token_system_code_index`, which are the token engine's slices, not the resolver's pages.
    5. **Mass update.**
        - k6 PUTs every Observation once, with a new narrative, on 32 clients (shared iterations).
        - Then come `_summary=count` and an unfiltered `_count=100` scan followed to its last page.
        - `tablestats` and the node reading are taken between the steps. An error page is recorded and does not fail the run.
    6. **Tombstones and batch sizes from the node's log.**
        - They are counted as before/after differences of `system.log` lines, matched by patterns taken from the 5.0.9 source.
        - The thresholds come from `system_views.settings`.
        - `tablestats`' per-slice histogram bounds are reported beside them, labelled as bounds.
    7. **B1.**
        - Every `token`, `date` and `uri` query of the matrix, and the `has` query, run untimed: on PostgreSQL (`on`) first, then on Cassandra, from the same snapshots.
        - Every page is followed, and the sets of ids are compared. A duplicate or an unfinished scan counts as a difference.

    **Not observable at `69cb6b312`,** and what the cases record instead (`README.md`, "Not observable at `69cb6b312`"):

    | Not observable | Recorded instead |
    | --- | --- |
    | Retries per request | The node's compare-and-swaps per request: a per-run mean, not a distribution, and not tied to the 409, 503 or 504 that ended a request |
    | The pages the `_has` resolver reads, and the candidates it point-reads | The index slices per request, and the `resources` reads per request, which cover both hops |
    | The exact number of tombstones each read scanned | Histogram bounds, and the exact count on each read that crossed `tombstone_warn_threshold` (1,000), which the node logs |
    | The size of a batch under 5 KiB | Nothing: the node logs only batches over `batch_size_warn_threshold`. `unlogged_batch_warnings` is rate-limited to one line a minute, so a nonzero count is a lower bound |

    The AND-driver case (C5) and `count` across versions are not measured.
- **Alternatives considered:**
    - **One marker made in `setup()`, PUT by every client for the whole window:** lost. Only the first wave meets a delete marker, and every later PUT updates a live resource, which is the live variant again.
    - **Markers made by `load.js` in `setup()` for the measured run:** lost. On the first Mac run, `setup()`'s 82 PUTs and 82 DELETEs landed in the run's analysed requests, and a filter on k6's group column didn't remove them. Leaving them out inside `analyse()` would have changed a part of the matrix. Making them in `bench.py` keeps `analyse()` unchanged, and their writes stay out of the window's counters.
    - **Retries from `hfs`'s logs or metrics:** lost for Step 8. At `69cb6b312` nothing reports them (`CasStats` is internal), and adding that changes `crates/`, which was frozen.
    - **`system_views.batch_metrics` or a capture of the wire for batch sizes:** lost. The table gives partitions per batch, not bytes; it is still recorded as text, report only. A wire capture was out of scope for one night.
    - **`tablestats` histograms alone for tombstones:** lost. They are bucketed: 998 tombstones read as 1,109. The log lines name the exact count above the threshold.
    - **B1 against a fresh load instead of the snapshot:** lost. The snapshot is the state the timed runs measure, and `snapshot-check` shows it equals a reload.
- **Consequences:**
    - **What ran.**
        - **Where and when:** on acruzdebian, 2026-12-05 21:18:42Z to 2026-12-06 01:12:16Z (16:18–20:12 EST), with every runner and timer stopped and the recorder beside it.
        - **The harness:** #196 at `57c316ec3` in its own worktree, while `repo/` stayed at `69cb6b312`.
        - **The binary:** the matrix's `hfs`, `3e27f6387fed…`.
        - **The script:** `named-night.sh` (SHA-256 `4179585e…ab57a`), launched with `EXPECT_HARNESS=57c316ec3`, `RUNS=3` and `ROUND_MS=500`. It ran massupdate first, then equivalence, `has` and the hot key.
        - **Every case exited 0.** The script removed only the 4 snapshot volumes it built, and nothing `hfsbench` was left (`bench-reps23/night-status.md`, `named-results.md`). The figures are ADR-aacruzgon-0122's and are committed in #198 under `results/step8-2026-12-05/named/`. In brief:
            - **Mass update:** 9,982 and 99,789 PUTs, all 2xx, on both backends; every scan complete (100 and 998 pages); 3 tombstone warnings and no failure on Cassandra at each size.
            - **B1:** 101 queries, all `same`, every scan complete, no duplicate, up to 3,115 pages.
            - **`has`:** 12 runs `ok`. `resources` reads per request were 609 at 10,000 and about 5,744 at 100,000; index slices 7 and 64.
            - **Hot key:** 48 runs `ok`, with 0 503 and 0 504. Compare-and-swaps per PUT were 1.98 to 3.55 (live) and 1.49 to 3.49 (marker). `late_puts` was 0 in every marker run, and the largest round lag 2 ms.
            - **The host:** `host_busy` false in all 60 timed runs; no CI job, no OOM.
    - **Gained:**
        - Row 8.4's named cases ran on the matrix's binary and snapshot method without changing a matrix run.
        - Each reading is report only, so a failed JMX or log read never stops a run.
    - **Harder:**
        - Retries per request are a per-run mean.
        - `_has`'s pages are a read-count proxy.
        - The batch figures say only whether a batch crossed 5 KiB. A batch of one mutation is never checked by the node.
        - `hotkey-marker`'s `throughput_rps` and `ok_rps` are set by the pacing, not capacity.
    - **Known and left as is:**
        - **R1 (re-audit 1):** a rerun of the night with the same `--out` replaces finished massupdate and equivalence results. The night ran once, so it didn't arise; the operator was told.
        - **S2:** the script's default launch line sets no `EXPECT_HARNESS`. The night set it.
    - **To revisit:**
        - If the report needs retry distributions or exact batch sizes, `hfs` must expose `CasStats` and batch byte counts (`/metrics`). That is a `crates/` change after Step 8.
        - `--round-ms` must stay above the hot key's p99, or rounds start late (`late_puts`).
    - **Roadmap:** none. Row 8.4 is ticked in #198 (ADR-aacruzgon-0122), which already names #196 as the named cases' harness.
- **AI involvement:**
    - **Tools:** Claude Code (Opus 5.5).
        - The orchestrating session.
        - Worker `named-cases` wrote the code, tests, README sections and night script on the Mac (`44ac38ff8`, then `621b2bbd8` and `57c316ec3`).
        - `audit-196` audited the PR independently, twice.
        - `bench-reps23` ran the night.
        - `pr76-final` merged `main` into #196 after #76 merged, and drafted this entry from `named-cases`' draft.
    - **What the AI proposed:**
        - **Decisions 1 to 7, and the alternatives,** from `named-cases`' draft.
        - **The night's order, massupdate and equivalence first:** audit N5, so that a morning CI stop could cost only the resumable timed cases.
        - **The late-PUT columns:** audit N3.
        - **Skipping C5 and `count` across versions:** the orchestrating session's brief to `named-cases` skipped them, "stated as not measured".
    - **What the human changed** (Alan's recorded decisions, `decisions.md`):
        - **2026-12-03, about 22:45,** accepting `step8-plan`'s recommendation 3: "named cases Sat night on 69cb6b312, backend fixes Sunday".
        - **2026-12-04:** "Saturday named cases add B1 (search-result equivalence, untimed: run in daytime)".
        - **2026-12-05, 10:38:** "Named-case code (hotkey variants, tombstone, _has, B1) to a worker on the Mac for tonight."
        - **2026-12-05 night,** for the results release: "publish Sunday after #76 and #196 merge".
        - **2026-12-06:** Alan approved this entry as drafted.
    - **Verified:**
        - **The matrix is unchanged by #196,** by `audit-196`:
            - against `69cb6b312`, `k6_command` is identical for 42 cases;
            - `overnight_parts`, `RESUME_KEYS`, `RUN_FIELDS`, `OPS` and `expand_ops("all")` are equal;
            - k6 2.3.0 sent identical request streams for all 7 matrix ops, open and closed, and `k6 inspect` printed identical output;
            - every new path is gated on a named op.
        - **The audit's own runs,** on the Mac at 10,000:
            - one CAS per request at c1, so the proxy is exact there;
            - 59 rounds of 16 within 3.3 ms, each with one 201;
            - 591 + 18 = 609 `resources` reads per `has` request, counted from the dataset;
            - B1 reports `same=False` for a missing, extra or swapped id, a duplicate, a 500, a `next` cycle and a scan cut short, with an identical control `same=True`;
            - the log patterns match the `cassandra-5.0.9` source.
        - **The audit's findings:** no blocker. S1 (a failed `docker volume ls` let the exit trap remove snapshots that existed before) and N1 to N5 (README wording, the late-PUT columns, the night's order) were fixed in `621b2bbd8` and `57c316ec3`. Re-audit 1 was clean, with R1 and S2 left as above.
        - **After #76 merged** (`pr76-final`, 2026-12-06):
            - `main` was merged into #196, and the one conflict was in the README's "Not in this harness".
            - With docstrings removed, `bench.py` and `test_bench.py` equal `57c316ec3`'s on Python 3.9.6 and 3.15.2, and `load.js` and `test_bench.py` are byte-identical.
            - `test_bench.py`: 179 tests OK (2 Linux-only skipped) on both.
        - **The night's figures,** from `bench-reps23/evidence/named/` (`named-tables.py`).
- **Links:**
    - **PRs:** #196 (the named cases), #76 (the harness, ADR-aacruzgon-0120), #198 (the results, ADR-aacruzgon-0122).
    - **Docs:** roadmap Step 8, "Tasks" (the hot key, mass update and broad `_has` bullets) and row 8.4; ADR-aacruzgon-0024, 0027; walkthrough G8; `coverage.md` C7; `docs/Cassandra/benchmark/README.md`, "Named cases" and "Not observable at `69cb6b312`".
