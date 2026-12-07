# Reproducing the case study and the demonstration

`reproduce.sh` is one entry point that reproduces, from a clone of this repository, what the final report shows: the demonstration on both backends, the Inferno test kit, the Cassandra test suites, the failure tests, the datasets, a short run of the benchmark harness, and the committed benchmark results. It runs the recipes the CI workflows already run and calls the scripts that already exist; it adds no test of its own.

```bash
git clone https://github.com/aacruzgon/hfs-Cassandra-CS4411
cd hfs-Cassandra-CS4411
git checkout <commit>                         # the commit the report names
docs/Cassandra/reproduce/reproduce.sh         # the demonstration (--demo), about 5 minutes from a fresh clone
docs/Cassandra/reproduce/reproduce.sh --all   # every stage, about 1 to 1.5 hours
```

Run it from anywhere: it changes to the repository's root itself. `--help` prints the options.

## Prerequisites

The script checks them before it starts anything, and lists everything that is missing with how to install it. Nothing is started while one is missing.

| Needed for | What | Install |
| --- | --- | --- |
| every stage | bash (3.2 or later; the macOS one works), git, curl, `sha256sum` or `shasum`, Python 3.9 or later (standard library only) | the OS's package manager |
| `--demo`, `--tests`, `--failure`, `--bench-smoke` | Docker with Compose v2, its daemon running, allowed at least 3.5 GiB of memory | [Docker](https://docs.docker.com/get-docker/); on a Mac, OrbStack or Docker Desktop |
| `--inferno` | the same, with 4 GiB, and a Docker whose `--network host` reaches the host's 127.0.0.1: OrbStack or Docker Engine on Linux. Docker Desktop gives it only with its opt-in host networking (version 4.34 or later, Settings › Resources › Network), so the script refuses `--inferno` on Docker Desktop. | [OrbStack](https://orbstack.dev) on a Mac |
| the stages that build `hfs` | the Rust toolchain at the workspace's `rust-version` (1.95) or later; on Linux a C toolchain, `pkg-config` and the OpenSSL headers (checked with `pkg-config --exists openssl`) | [rustup](https://rustup.rs); `apt install build-essential pkg-config libssl-dev` |
| `--datasets-regenerate` | Java 17 or later, for Synthea | [Adoptium](https://adoptium.net) |
| `--failure` with the three-node rows | Docker allowed 12 GiB or more (the cluster's limits are 5,100 MiB, plus 2 GiB for `hfs`), and OrbStack or Linux: on a Mac `hfs` runs on the host, and only OrbStack routes the host to the nodes' addresses, so the rows are skipped on Docker Desktop for Mac (refused with `--cluster`). With `--cluster` the rows run whatever Docker has, so the prerequisite check asks for at least 7,200 MiB, the room they take, both in all and free of running containers' limits | |

k6 is not a prerequisite: the benchmark harness downloads its pinned version (v2.3.0) and checks the archive's SHA-256 (`bench.py fetch-k6`); the script records the binary's SHA-256 then and checks it on every later use. Ruby is not one either: the Inferno kit runs in its own pinned Docker image.

## The stages

Each stage prints a `>>` line per check, then `PASS` or `FAIL`; the run ends with a summary of every stage and its time. The order is fixed whatever order the options are given in.

| Option | What it does | What it reproduces (report section) | Recipe it follows |
| --- | --- | --- | --- |
| `--demo` (default) | Builds `hfs` (debug, R4, both backends). Runs `docs/Cassandra/demo/demo.py` on a fresh PostgreSQL 18.6 and then on a fresh Cassandra 5.0.9 node through `.github/scripts/demo-ci/run-demo.sh`, with its five checks (free port, new log, `backend_confirmed`, the process still alive, the rows per tenant in the database). On the same node, checks the schema: re-applying `schema.cql` prints nothing, the keyspace holds ten tables, and `system_schema` equals `docs/Cassandra/schema/expected-schema.txt`. | The demonstration (Section 3) and the schema (Section 2) | `demo.yml`; the schema steps of the required job `Cassandra schema (single node)` |
| `--inferno` | Builds `hfs` (release, both backends, as the recorded runs). Builds the kit's image, runs the kit headless against `hfs` on Cassandra and then on PostgreSQL, and compares every test's result with `utils/inferno-test-kit/results/cassandra.json` (43 of 43 pass) and `postgres.json` (25 of 43, by design). | The conformance kit (Section 3) | `inferno-kit.yml`, `utils/inferno-test-kit/results/README.md` |
| `--tests` | On a fresh node: the schema check, `tests/cassandra_tests.rs` and `backend_capability_contract.rs`, the backend's `--lib` tests, the 65,535-statement batch alone, the REST tests through the real `hfs` (Milestone A, Step 3 CRUD, Step 6 rejections, scopes and tenant discovery), the job's two report-only steps (the boot-time report, and the latency report through the backend and through REST; report only, but a failed test fails them), the post-suite sweep and consistency check, the CQL audit log (on before the tests, then checked for a `DELETE` on `resources` or `resource_versions` with `.github/scripts/ci-report.py cql-audit --check`), and the readiness test last (it stops and starts the node). Also the harness's own tests (`test_bench.py`). | Correctness testing (Section 3) | the required job `Cassandra schema (single node)` in `fmt-clippy-cassandra.yml` |
| `--failure` | `docs/Cassandra/failure-tests/single/run.py --fresh-node --crash-tests`: the 12 in-process crash tests and rows 4, 13, the random-point `kill -9`, 14 (two variants) and 15 (two variants). Then, with room in Docker, the three-node rows 3, 4, 9, 11 (three variants) and 12 (`cluster/`). | The failure tests (Section 3) | `cassandra-failure-tests.yml`; `cassandra-three-node.yml` with `failure_tests: only` |
| `--datasets` | Downloads the release `benchmark-datasets-2026-11-09`, checks both NDJSON files against the committed `docs/Cassandra/datasets/SHA256SUMS`, and checks that the release's `SHA256SUMS` and `manifest.json` are the committed ones. | The benchmark data (Section 3) | `docs/Cassandra/datasets/README.md` |
| `--datasets-regenerate` | Regenerates both datasets from Synthea v4.0.0 with every input fixed (`generate_datasets.py --verify`) and compares them byte for byte with the committed checksums. | How the data was made | `benchmark-datasets.yml` |
| `--bench-smoke` | Builds `hfs` (release). On each backend: create and read at 10,000 resources, concurrency 8, 50 requests/s, two runs of 20 s after 5 s of warm-up, with the 3 GiB profile; checks that all 8 runs are `ok`. Shows the harness works end to end. Its numbers go nowhere. | The benchmark method (Section 3) | `docs/Cassandra/benchmark/README.md`, "Reading a smoke run" |
| `--bench-full` | Prints the commands of the full Step 8 benchmark, and runs nothing: the harness README estimates about 17 hours on one machine. | The benchmark results (Section 3) | `docs/Cassandra/benchmark/README.md`, "Running the full matrix" |
| `--results` | Downloads the release `benchmark-results-2026-12-05` and checks the archive against the SHA-256 pinned in `reproduce.sh` (`RESULTS_SHA256`, the digest ADR-aacruzgon-0122 records). Checks that every committed CSV and environment record under `docs/Cassandra/benchmark/results/step8-2026-12-05/` is byte-identical to the archive's. Regenerates the two tables made in the repository with that folder's `tools/` scripts, `matrix/cells-by-repetition.csv` and `nodetool-summary.csv` (from the archive's `nodetool` files), and checks they are byte-identical to the committed ones. Writes each cell's mean p95 and throughput to `results/cell-means.md`. | The benchmark results (Section 3) | `docs/Cassandra/benchmark/results/step8-2026-12-05/README.md` |
| `--all` | Every stage above; `--bench-full` only prints. | | |
| `--check` | Checks the prerequisites of the selected stages, writes the environment record, and stops. | | |

## Time and resources

Measured on 2026-12-06 from fresh clones with nothing in `target/`, at commits `91af7beb7` to `8d0064bf7` (the rows re-measured after the audit's and the review's fixes are the latest runs), in the order below, so the first stage that needs `hfs` includes its build and later stages reuse it. The cold debug build took 1 min 50 s on the Mac and 2 min 16 s on Linux; the cold release build 5 min 33 s and 8 min 15 s. Added up, the stages measured took about 69 minutes on the Mac (without the three-node rows and the regeneration) and about 63 minutes on Linux (with the three-node rows, without the smoke benchmark).

| Stage | Apple-silicon Mac (M3 Pro, 18 GB, OrbStack with 8.8 GiB) | Linux (Ryzen 7 5800X, 62.7 GiB, Debian 13) | Container memory limits |
| --- | ---: | ---: | --- |
| `--demo` | 3 min 55 s | 4 min 27 s | 3 GiB, one database at a time |
| `--inferno` | 7 min 21 s (with the cold release build) | 3 min 25 s (release build already present; cold, the build alone took 8 min 15 s) | 3 GiB, and 768 MiB for the kit |
| `--tests` | 7 min 18 s (with the CQL audit check and the two report steps, at `8d0064bf7`) | 7 min 28 s (before both) | 3 GiB |
| `--failure`, single node | 41 min 49 s | about 23 min | 3 GiB |
| `--failure --cluster`, three nodes | not run (no room) | about 24 min (the stage with both: 46 min 55 s) | 3 × 1,700 MiB, and 2 GiB for `hfs` |
| `--datasets` | 13 s | 3 s | none |
| `--datasets-regenerate` | not run | 42 s | none |
| `--bench-smoke` | 8 min 15 s | not run | 3 GiB, one database at a time |
| `--results` | 3 s | 2 s | none |

Disk: `target/` grows to 11 to 13 GB (the debug, release and test builds), `target/reproduce/cache/` to about 0.2 GB, and the kit's image is 2 GB.

## What it leaves behind

- **Output:** `target/reproduce/<UTC time>/` (`--out` to change it): `summary.md` and `summary.json`, `environment.json` (the commit, whether tracked files were changed, the machine, the OS, the CPU, memory, Docker, Compose, Rust, Python and Java versions, the pinned image references, the `Cargo.lock` hash), `logs/<stage>.log`, the binaries it ran (`bin/`), and each stage's own files: the demo's `result.json`, `demo.out`, `report.jsonl` and `hfs.log` per backend; the Inferno results JSON per backend; each test's log, and the boot-time and latency reports; the failure-test logs; the smoke benchmark's CSVs; the regenerated tables.
- **One `--out` per run.** The default folder is named to the second, so two runs started in the same second share it, and `--check` given the `--out` of a run in progress rewrites that run's `environment.json`. When you start more than one run, give each its own `--out`. The lock below stops two runs with a Docker stage at once, whatever their `--out`.
- **Downloads:** `target/reproduce/cache/` (the datasets, the results archive, k6, the Synthea jar), reused by later runs and checked again each time: the datasets and the archive against their committed or pinned SHA-256, the Synthea jar by `generate_datasets.py`, k6 against the SHA-256 recorded when its verified archive was unpacked.
- **Builds:** cargo's target directory (`CARGO_TARGET_DIR` when set, `target/` otherwise), as `cargo build` leaves it. The binaries the stages run are copied to `bin/` with the commit they were built from; a reused `--out` rebuilds them when the commit differs or tracked files are changed.
- **Docker:** the databases run in Compose projects of the script's own (`hfs-repro-cassandra`, `hfs-repro-postgres`, `hfs-repro-ft`, `hfs-repro-cluster`, `hfs-repro-bench-*`), removed with `down -v` when their stage ends and again on exit (a project whose removal failed, because Docker was not answering, is tried again then, and named if it still fails). Two containers are plain `docker run` ones: the Inferno kit's run (`--rm`, removed when it ends) and the three-node rows' `hfs-repro-cluster-hfs` (removed by name). Ctrl-C stops the run, removes all of them, and exits with 130. The names are fixed, so only one run with a Docker stage runs at a time on a Docker host, whatever its `--out` and `--port-base`: it holds a lock on `/tmp/hfs-repro.lock` (`flock`, released by the kernel when the run exits, however it exits, so a killed run leaves none behind), and a second run exits with 2 before it starts, removes or writes anything (each run's clean-up records are its own, so even one given the same `--out` touches nothing of the first's). The images stay in Docker's cache; `--remove-images` removes the ones the stages use (the pinned Cassandra, PostgreSQL and Ruby images and `hfs-inferno-kit:local`) when they were not there before the run, and no other; only a run that held the lock below removes any, so `--check` and a refused run never do.
- **Ports:** 127.0.0.1, from `--port-base` (28042) to 28052, below Linux's ephemeral range and clear of the CI jobs' ports (`docker/cassandra/README.md`, "CI host ports").

It changes nothing else: no global configuration, no package, nothing outside the checkout and Docker. It unsets any `HFS_*`, `FT_*`, `RUST_LOG` or `OTEL_*` variable in its own environment, so a developer's shell cannot change what is reproduced, and it sets `CARGO_BUILD_JOBS=4` and line-tables-only debug info unless they are already set (the project's CI budget, ADR-aacruzgon-0088).

## What is pinned

| What | Pin | Where |
| --- | --- | --- |
| Cassandra | `cassandra:5.0.9-trixie` by digest | `docker/cassandra/docker-compose.yml` |
| PostgreSQL | `postgres:18.6-trixie` by digest | `docker/postgres/docker-compose.yml` |
| Rust crates | `Cargo.lock`, built with `--locked` | |
| Rust toolchain | the workspace's `rust-version` (1.95) as the minimum; CI builds with `stable`, and the version used is recorded | `Cargo.toml` |
| Inferno | Ruby 3.3.6 by digest, `inferno_core` 1.4.4 by `Gemfile.lock`, nginx and Redis by digest | `utils/inferno-test-kit/` |
| k6 | v2.3.0, by SHA-256 | `bench.py` (`fetch-k6`) |
| Synthea | v4.0.0, by SHA-256, with fixed seeds, dates and settings | `docs/Cassandra/datasets/generate_datasets.py` |
| Datasets | SHA-256 of both files | `docs/Cassandra/datasets/SHA256SUMS` |
| Results | SHA-256 of the archive | `RESULTS_SHA256` in `reproduce.sh`, also checked against the release's `SHA256SUMS` |

## What it cannot reproduce exactly

- **Benchmark numbers.** Latency and throughput depend on the machine. The report's numbers come from one Linux machine with nothing else in Docker and its CI runners stopped (ADR-aacruzgon-0120, 0122); `--bench-smoke` shows the harness works, and its numbers are not comparable with them. `--results` checks the committed raw data instead: every committed CSV and environment record is compared byte for byte with the release archive, and three files are regenerated from it (`matrix/cells-by-repetition.csv` and `nodetool-summary.csv`, compared with the committed ones, and `results/cell-means.md`). The other tables (`matrix/summary.csv` and `matrix/comparisons.csv`, and those of the calibration, B2, B3, LWT steady state and the named cases) are the harness's own CSVs, checked byte for byte with the archive and not regenerated.
- **Timing-dependent counts.** The failure tests record measurements that change from run to run (writes lost under `commitlog_sync: periodic`, the update count at which the tombstone limit answers 503); their checks are fixed and their expected outputs are compared, their measurements are not.
- **Three-node row 12's verdict.** In the first of two `--failure --cluster` runs on the Linux machine (2026-12-06), row 12 failed one check, "no intent row left": the intent of a write that answered 200 during the partition (`ft12-9`, version 18; `hfs` logged "index batches not confirmed; the intent is kept for the sweeper", then "a write applied but is unfinished, and its new intent row could not be written") was still there when the row checked. The rule of ADR-aacruzgon-0119 excuses only a leftover whose write never applied, so the row failed. The second run passed every check. The other six rows passed both times.
- **The full benchmark** is estimated at about 17 hours on one machine (the harness README) and is not run.

## In CI

There is no CI job for this script: each stage's recipe already runs in its own workflow (the table above). A job that ran `reproduce.sh --demo --datasets --results` on `[self-hosted, hfs-cassandra-light]` would check that the entry point itself keeps working; it is proposed, not added.
