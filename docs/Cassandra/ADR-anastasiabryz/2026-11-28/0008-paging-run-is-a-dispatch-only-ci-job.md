# ADR-anastasiabryz-0008: The 100,000-resource paging run is a report-only CI job started by hand, not a step of a required check

- **Date:** 2026-11-28
- **Status:** accepted; partly superseded by ADR-anastasiabryz-0012 (who writes the job)
- **Context:**
    - #129's exit criterion has two halves: "`search/pagination_tests.rs` adapted to the backend passes; paging through all 100,000 benchmark resources, with no writes during the run, yields exactly 100,000 distinct ids" (roadmap `development-roadmap.md:519`). #129 leaves where the second half runs to my ADR: "Whether it also runs in CI, as a report-only or dispatch-only job and on which tier, is a decision for your ADR. 'Done' means passing on CI (`development-roadmap.md:9`), and a workflow change goes through the workflow's owner, Sam (#127)."
    - **The run, on my node** (2026-11-28, `cassandra/step6-framework` at `dc473c279`; Apple M2, 16 GiB; the `docker/cassandra/` single node, Cassandra 5.0.9, 3 GiB, 1 GB heap):
        - `hfs` built in release with `--no-default-features --features R4,cassandra`, in 7 min 28 s from a clean target;
        - the release `benchmark-datasets-2026-11-09`'s `patient-observation-100000.ndjson` (211 Patients and 99,789 Observations), its checksum matching `docs/Cassandra/datasets/SHA256SUMS`;
        - loaded into a fresh `test-` tenant as 200 batch Bundles from `ndjson_to_batches.py`: 100,000 entries in 113.3 s, every `entry[].response.status` 200 or 201;
        - no writes during the run: `pending_index_writes` held 0 rows for the tenant before paging and after, read shard by shard, since a full scan fails with `READ_TOO_MANY_TOMBSTONES` on a node that older tests have used;
        - paged through REST by following `next`, at `_count=1000` (Observation in 100 pages, 7.8 s) and at `_count=37` (2,697 pages, 15.5 s): **exactly 100,000 distinct ids both times**, with no duplicate, no missing or unexpected id, no break in `(lastUpdated DESC, id DESC)`, and no `previous` link. At `_count=37`, 1,485 of the 2,696 page boundaries fell between two resources with the same millisecond `lastUpdated`, which the keyset splits by id.
    - **What CI has.** `fmt-clippy-cassandra.yml` (Sam's) holds the required checks, including `Cassandra schema (single node)`. The report-only workflows, `benchmark-datasets.yml` (by hand, `hfs-cassandra-light`) and `cassandra-three-node.yml` (nightly and by hand, heavy), are Alan's. CLAUDE.md's rules for any job:
        - the fork guard;
        - actions pinned to a full SHA;
        - a tier that fits 20G;
        - the Compose project and host port taken from `HFS_CI_SLOT`, below 32768;
        - never the three-node job's reserved names, nor a required check's name.
- **Decision:**
    - The paging half of #129's exit criterion runs in CI as **a report-only job started by hand (`workflow_dispatch`)**, not as a step of a required check. I ask Sam for it, as #129 says: a new job, or a new workflow file, whichever he prefers. It is modelled on `benchmark-datasets.yml`.
    - **The job:**
        1. start a single node from the runner's `HFS_CI_SLOT` and apply the schema, as the single-node job does;
        2. build `hfs` with `--no-default-features --features R4,cassandra`;
        3. download `patient-observation-100000.ndjson` from the release, and check it against the committed `SHA256SUMS`;
        4. convert it with `ndjson_to_batches.py`;
        5. start `hfs` from the repository root on a fresh `test-` tenant;
        6. load the batches, failing on any entry that isn't 200 or 201;
        7. check that `pending_index_writes` holds nothing for the tenant;
        8. page Patient and Observation at `_count=1000` and at `_count=37`;
        9. check `pending_index_writes` again;
        10. upload the reports as an artifact.

        It fails unless both pagings give exactly 100,000 distinct ids with no duplicates and no order break.
    - **The script** that loads, checks and pages is mine. It is Python with only the standard library, like `ndjson_to_batches.py`, at `docs/Cassandra/runs/paging_100k.py`: the two scripts of my run, merged into one file.
    - **#129's paging half counts as done when that job passes on CI.** Until then, my node's run above is the evidence.
- **Alternatives considered:**
    - **Only the run on my node, recorded here.** Lost because "done" means passing on CI (roadmap `:9`), and a laptop run can't be repeated by a reviewer or re-run after a change to paging.
    - **A step of the required single-node job.** Lost because it adds about three minutes to every pull request: a release build or a slower debug load, 113 s of load, and 25 s of paging. That buys a check that only paging changes need. It would also put more load on the required job's node, on which every other required step runs.
    - **A Rust test in `tests/cassandra/`, `#[ignore]`d and run with `--ignored`.** Lost because it would write through the backend rather than through `hfs`, so it would skip what a client sees: batch `PUT`s, REST's `next` links and its page-size limit. It would also need a mod line in Sara's `cassandra_tests.rs`.
    - **Nightly instead of by hand.** Not chosen now: the dataset and the paging code change rarely, and a nightly job takes a runner every night. Sam can add a schedule if he prefers one; the job is the same.
    - **The three-node job.** Lost because that job is Alan's, heavy and nightly, and the criterion needs only a single node.
- **Consequences:**
    - Easier: the evidence can be re-run by anyone with dispatch rights, after any change to paging or to the type scan, and its reports stay as artifacts.
    - Harder: one more job to keep working. It downloads 104 MB per run, from the fork's public release.
    - **Asked of Sam:** the job, its tier, and whether it builds `hfs` in release (as measured) or in debug, if a debug load fits the timeout. Its time on a CI runner isn't measured yet; the laptop figures are above.
    - **To revisit:** if Step 8's benchmark harness (#76) loads the same dataset in CI, this job can reuse that load instead of its own.
    - **A correction to ADR-anastasiabryz-0001**, which this log keeps append-only. Its line 24 says the interface PR has "one compile-only unit test". It has six: the trait check, the driver ranks, the budget and the stubs in `search.rs`, and two cursor tests in `paging.rs`. Alan pointed this out on #133 (2026-11-28, 18:05 UTC).
- **AI involvement:** Claude Code (Claude Opus 5.5) built and ran the load and paging scripts and drafted this entry; nothing was measured on a CI runner. Reviewed and accepted by me (Anastasia Bryzgalova) on 2026-11-28.
- **Links:** #129 (its exit criterion and ADR topics); #128; `development-roadmap.md:9`, `:519`; `docs/Cassandra/datasets/` (`ndjson_to_batches.py`, `SHA256SUMS`); release `benchmark-datasets-2026-11-09`; ADR-anastasiabryz-0001 (corrected), 0004, 0006; Alan's comment on #133 (2026-11-28); walkthrough G21; `.github/workflows/benchmark-datasets.yml` (the model).

*Update (2026-11-29): the script moved to .github/scripts/cassandra-paging-100k/paging_100k.py at Alan's request (7251896723).*
