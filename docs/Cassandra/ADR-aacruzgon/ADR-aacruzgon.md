# ADR log: aacruzgon (Alan Cruz)

This is Alan Cruz's personal Architecture Decision Record log for the Cassandra backend. One directory per collaborator, `ADR-<github username>/`, so that every design decision made while working with an AI assistant is attributed to the person who drove the session and can be reviewed later.

**Layout.** This file holds the rules, the template and the index. Each entry is its own file in a folder named for the day the decision was worked on:

```text
ADR-aacruzgon/
  ADR-aacruzgon.md                  rules, template, index (this file)
  2026-10-13/
    0001-image-pin-and-paxos-v2.md
    0002-container-resource-limits.md
  YYYY-MM-DD/
    NNNN-<short-slug>.md
```

**Rules**

- Append-only. A decision that is later reversed gets a new entry that supersedes the old one; the old entry's status changes to `superseded by ADR-aacruzgon-NNNN`, and nothing is deleted.
- One entry per decision, one file per entry. Numbers are sequential across the whole log, not per folder, so `ADR-aacruzgon-NNNN` stays a unique reference. The folder is the date the decision was worked on; a later entry that supersedes an earlier one goes in its own date folder.
- Written by the human, in their own words, at the end of the session in which the decision was made. The AI assistant may draft it, but the human confirms every line before it is committed.
- Only the owner of this log edits it. Another collaborator who disagrees with a decision opens an entry in their own log that references this one.
- The design document (`cassandra-discussion.md`) and the roadmap (`development-roadmap.md`) are updated in the same commit when a decision changes them. The ADR is the record of *why*; those documents are the record of *what*.

**What counts as a decision worth an entry**

A choice between two or more workable designs; a change to a trait surface, table, key, column type or consistency level; a change to the write path, failure handling or the sweeper; a dependency or driver choice; a benchmark methodology choice; anything that deviates from `cassandra-discussion.md` or `development-roadmap.md`; anything the AI proposed that the human rejected or materially altered.

**Entry template** (copy into `YYYY-MM-DD/NNNN-<short-slug>.md`, fill every field, delete none, and add a row to the index below):

```markdown
# ADR-aacruzgon-NNNN: <short title>

- **Date:** YYYY-MM-DD
- **Status:** proposed | accepted | superseded by ADR-<username>-NNNN
- **Context:** what question came up, and what constraint made it a decision rather than a routine change.
- **Decision:** what was decided, in one or two sentences.
- **Alternatives considered:** each alternative and the reason it lost.
- **Consequences:** what becomes easier, what becomes harder, what must be measured or revisited.
- **AI involvement:** tool and model used; what the AI proposed; what the human changed; what was verified and how (code read, test run, spec page, benchmark).
- **Links:** commit, pull request or issue; the section of the design document or roadmap affected.
```

## Index

| ADR | Date | Title | Status |
| --- | --- | --- | --- |
| [0001](2026-10-13/0001-image-pin-and-paxos-v2.md) | 2026-10-13 | Cassandra image, configuration file and `paxos_variant: v2` | accepted |
| [0002](2026-10-13/0002-container-resource-limits.md) | 2026-10-13 | Resource limits for the single-node container | accepted |
| [0003](2026-10-13/0003-snitch-and-dc-name.md) | 2026-10-13 | Snitch, data-centre, rack and cluster names | accepted |
| [0004](2026-10-13/0004-postgres-version.md) | 2026-10-13 | PostgreSQL version for the benchmark baseline | accepted |
| [0005](2026-10-13/0005-postgres-synchronous-commit.md) | 2026-10-13 | `synchronous_commit` for the PostgreSQL baseline | accepted |
| [0006](2026-10-13/0006-postgres-server-settings.md) | 2026-10-13 | PostgreSQL server settings inside the shared envelope | accepted |
| [0007](2026-10-13/0007-non-standard-host-ports.md) | 2026-10-13 | Non-standard host ports for the benchmark databases | accepted |
| [0008](2026-10-13/0008-keyspace-outside-schema-file.md) | 2026-10-13 | Keep the keyspace out of `schema.cql` | accepted |
| [0009](2026-10-13/0009-gc-grace-seconds.md) | 2026-10-13 | `gc_grace_seconds` per table | accepted |
| [0010](2026-10-13/0010-compaction-default.md) | 2026-10-13 | Compaction stays at the node default for every table | accepted |
| [0011](2026-10-13/0011-created-at.md) | 2026-10-13 | Where `created_at` lives and what revive does to it | accepted |
| [0012](2026-10-14/0012-rewrite-previous-version-row.md) | 2026-10-14 | Every write also rewrites the previous version's history row | accepted; partly superseded by [0027](2026-11-05/0027-step-1-open-items-decided.md) (G40: the rewrite runs before the CAS; [0060](2026-11-06/0060-step3-scope.md)); its source is R1, not `current` ([0061](2026-11-06/0061-update-v3-from-r1.md)) |
| [0013](2026-10-14/0013-sweeper-replays-versions.md) | 2026-10-14 | The sweeper replays the intent's version, even if superseded | accepted; see [0081](2026-11-18/0081-what-step5-design-changes.md); partly superseded by [0094](2026-11-25/0094-superseded-replay-keeps-shared-rows.md) (the superseded case deletes `K(V−1)` minus `K(V)`) |
| [0014](2026-10-14/0014-sweeper-startup-scan.md) | 2026-10-14 | The sweeper scans every live bucket when it starts | accepted; see [0081](2026-11-18/0081-what-step5-design-changes.md) |
| [0015](2026-10-14/0015-outbox-clustered-by-time.md) | 2026-10-14 | `pending_index_writes` is clustered by `enqueued_at` first | accepted |
| [0016](2026-10-14/0016-write-ts-from-last-updated.md) | 2026-10-14 | `write_ts` is derived from `last_updated` | accepted |
| [0017](2026-10-14/0017-repair-on-read-rule.md) | 2026-10-14 | Repair on read deletes only keys the current version does not produce | accepted; see [0081](2026-11-18/0081-what-step5-design-changes.md); amended by [0096](2026-11-26/0096-full-repair-moves-the-type-row.md) (a full repair also deletes the older versions' type rows) |
| [0018](2026-10-14/0018-ci-on-self-hosted-runner.md) | 2026-10-14 | CI runs on the team's self-hosted runner | accepted |
| [0019](2026-10-14/0019-required-check-no-skip-ci.md) | 2026-10-14 | The R4B compile check is required on `main`, and commits no longer use `[skip ci]` | accepted |
| [0020](2026-10-14/0020-cassandra-test-harness-rules.md) | 2026-10-14 | Cassandra tests connect to a running node and isolate their data by tenant | accepted |
| [0021](2026-10-15/0021-item-0.5-required-checks.md) | 2026-10-15 | Item 0.5's four checks are required on `main`, the Cassandra schema job included | accepted |
| [0022](2026-10-15/0022-require-sha-pinned-actions.md) | 2026-10-15 | Every action is pinned to a commit SHA, and the repository requires it | accepted |
| [0023](2026-11-04/0023-light-heavy-runners-acruzdebian.md) | 2026-11-04 | CI splits into light and heavy jobs, and `acruzdebian` joins as a second runner for light jobs only | accepted; amended by [0080](2026-11-18/0080-acruzdebian-64gb-heavy.md) (heavy jobs on `acruzdebian` too) and [0082](2026-11-20/0082-mutation-flakiness-medium-tier.md) (a medium tier; heavy on `acruzdebian` only) |
| [0024](2026-11-05/0024-create-or-update-race-loop.md) | 2026-11-05 | `create_or_update` is a bounded CAS loop on every branch, with one intent row per attempt and a fixed rule for unknown outcomes | accepted; partly superseded by [0027](2026-11-05/0027-step-1-open-items-decided.md) (G39: a revive writes `deleted_at = 0`, not null; [0060](2026-11-06/0060-step3-scope.md)) |
| [0025](2026-11-05/0025-readhistory-stays-true.md) | 2026-11-05 | `readHistory` stays `true` on Cassandra; only the history interactions are omitted | accepted |
| [0026](2026-11-05/0026-schema-audit-fixes.md) | 2026-11-05 | Schema audit fixes: compartment and FHIR-version residuals, a 2 KiB limit on indexed values, `write_id` on version rows, and intersected `_id` parameters | accepted; G35 amended by [0079](2026-11-17/0079-hash-oversized-index-values.md); the compartment rule's attribution superseded by [0105](2026-11-28/0105-2501-fixed-upstream-and-compartment-rule.md) (it is MongoDB's rule; SQLite also matches absolute URLs) |
| [0027](2026-11-05/0027-step-1-open-items-decided.md) | 2026-11-05 | The open items are decided: `count`, date-only paging, stored index keys, the cap, the unread rows, `_sort`, the rejections, the sweeper and the schema's setup | accepted; its `HFS_RETURN_GONE` note on `read` corrected by [0064](2026-11-06/0064-spec-tensions-accepted.md), and true again since HeliosSoftware/hfs#2583 ([0102](2026-11-26/0102-read-follows-return-gone.md)); G38 amended by [0079](2026-11-17/0079-hash-oversized-index-values.md); see [0081](2026-11-18/0081-what-step5-design-changes.md); G18/P5's premise on empty codes corrected by [0091](2026-11-25/0091-system-only-token-keeps-system-row.md); G7's repair timing changed by ADR-sam-michaels-0006 (RV5), see [0081](2026-11-18/0081-what-step5-design-changes.md); its #2501 plan amended by [0105](2026-11-28/0105-2501-fixed-upstream-and-compartment-rule.md) (#2501 is fixed upstream, so no fork patch) |
| [0028](2026-11-06/0028-schema-sign-off.md) | 2026-11-06 | Sign-off on `schema.cql` as merged at `67f9e0532` | accepted |
| [0029](2026-11-06/0029-cassandra-test-node.md) | 2026-11-06 | How the Cassandra test node is reached, started and shared | accepted |
| [0030](2026-11-06/0030-ci-cassandra-tests.md) | 2026-11-06 | The Cassandra job builds its tests before starting the node, and stays on the light runners | accepted |
| [0031](2026-11-06/0031-cassandra-config-names.md) | 2026-11-06 | `HFS_CASSANDRA_*` configuration names and defaults | accepted; see [0081](2026-11-18/0081-what-step5-design-changes.md); see [0100](2026-11-26/0100-request-timeout-longer-than-connect-timeout.md) (the request timeout must be longer than the connect timeout) |
| [0032](2026-11-06/0032-cassandra-driver-settings.md) | 2026-11-06 | `cdrs-tokio` session settings: protocol v5, local-DC routing, no driver re-send of a CAS, and a client deadline | accepted; see [0081](2026-11-18/0081-what-step5-design-changes.md) |
| [0033](2026-11-06/0033-create-writes-resources-by-type.md) | 2026-11-06 | Step 2's `create` writes the `resources_by_type` row, and `count` is real at Milestone A | accepted |
| [0034](2026-11-06/0034-create-details.md) | 2026-11-06 | The choices inside Step 2's `create`: post-CAS retries, every attempt's `write_id`, id and code checks | accepted; its code check retired by [0079](2026-11-17/0079-hash-oversized-index-values.md); see [0081](2026-11-18/0081-what-step5-design-changes.md) |
| [0035](2026-11-06/0035-write-timeout-simple.md) | 2026-11-06 | A CAS `WriteTimeout` with `write_type = SIMPLE` is confirmed by the serial read, not taken as applied | accepted |
| [0036](2026-11-06/0036-capability-instance-tests-skip.md) | 2026-11-06 | The capability contract's Cassandra instance tests skip without `HFS_TEST_CASSANDRA_URL` instead of starting the fallback container | accepted |
| [0037](2026-11-06/0037-declare-capabilities-as-they-land.md) | 2026-11-06 | Declare each Cassandra capability when its step lands, not at Step 2 | accepted; narrowed by [0085](2026-11-22/0085-step7-phased-capability-hooks.md) (`BasicSearch` in Step 6's last commit) and amended by [0104](2026-11-27/0104-declare-date-and-cursor-with-basic-search.md) (`DateSearch` and `CursorPagination` there too) |
| [0038](2026-11-06/0038-testable-reset-rotates-tenant.md) | 2026-11-06 | The Cassandra `TestableBackend` resets by rotating to fresh tenants | accepted |
| [0039](2026-11-06/0039-compile-shared-harness.md) | 2026-11-06 | `cassandra_tests` compiles the shared test harness as upstream wrote it, with one fix to `fixtures.rs` | accepted |
| [0040](2026-11-06/0040-cassandra-server-wiring.md) | 2026-11-06 | How the server selects and starts the Cassandra backend | accepted |
| [0041](2026-11-06/0041-stored-search-parameters-reload.md) | 2026-11-06 | Cassandra reloads every tenant's stored SearchParameters before it serves, listing the tenants from `resources_by_type`, and startup fails if the load fails | accepted |
| [0042](2026-11-06/0042-milestone-a-in-ci.md) | 2026-11-06 | Milestone A runs in the required Cassandra job, which stays on the light runners, and stops that job's own node | accepted |
| [0043](2026-11-06/0043-seeder-boot-time.md) | 2026-11-06 | The startup budget is 10 s of seeding per fresh tenant on the single node (provisional), and the conformance seed keeps the default `create_many` | accepted |
| [0044](2026-11-06/0044-upgrade-cdrs-tokio.md) | 2026-11-06 | Upgrade `cdrs-tokio` to 10.0.0, and drop the workarounds it makes unnecessary | accepted |
| [0045](2026-11-06/0045-ci-reports-and-boot-time.md) | 2026-11-06 | CI reports measured figures on every run, starting with the boot time; they never fail a job | accepted |
| [0046](2026-11-06/0046-more-ci-reports.md) | 2026-11-06 | More CI reports: latency, dependency freshness, advisories, sizes and step timings | accepted |
| [0047](2026-11-06/0047-coverage-report-in-ci.md) | 2026-11-06 | A Cassandra coverage report in CI, in its own workflow, not required and with no threshold | accepted; its clean and its scope amended by [0070](2026-11-07/0070-coverage-cachedir-tag.md) |
| [0048](2026-11-06/0048-more-ci-reports-node-and-build.md) | 2026-11-06 | More CI reports: the R4B build, cargo timings, the node's start, its JVM and container, hfs's memory, and the stored-SearchParameter load | accepted |
| [0049](2026-11-06/0049-backport-upstream-2518.md) | 2026-11-06 | Carry upstream's versioned-`Location` fix (HeliosSoftware/hfs#2518) in the fork ahead of upstream, as `-x` cherry-picks | accepted; the Milestone A vread flip came at Step 3, not Step 4 ([0060](2026-11-06/0060-step3-scope.md)) |
| [0050](2026-11-06/0050-one-cas-engine.md) | 2026-11-06 | Every compare-and-swap goes through one write engine, under the rules of ADR-aacruzgon-0034 and 0035 | accepted; R2/R3 error mapping amended by [0055](2026-11-06/0055-r2-r3-errors-503.md); its reason from the "Partition, RF 3" test amended by [0072](2026-11-09/0072-three-node-cluster.md) |
| [0051](2026-11-06/0051-late-earlier-attempt.md) | 2026-11-06 | After an unknown outcome, a later attempt checks every earlier attempt before it acts on what it sees | accepted |
| [0052](2026-11-06/0052-backport-upstream-2529.md) | 2026-11-06 | A delete with nothing to delete follows the spec (200/204), through upstream's fix (HeliosSoftware/hfs#2529) carried as a `-x` cherry-pick | accepted |
| [0053](2026-11-06/0053-cas-size-bound.md) | 2026-11-06 | An 8 MiB bound on what a compare-and-swap carries, refused with 400 before any write | accepted; the G35 and G38 refusals it cites hashed by [0079](2026-11-17/0079-hash-oversized-index-values.md) |
| [0054](2026-11-06/0054-required-job-lib-step.md) | 2026-11-06 | The required Cassandra job runs the backend's `--lib` tests | accepted; amended by [0095](2026-11-26/0095-at-limit-test-own-step.md) (the at-limit batch test runs alone, in the step after) |
| [0055](2026-11-06/0055-r2-r3-errors-503.md) | 2026-11-06 | After an unknown CAS outcome, an R2 or R3 error is 504 for a timeout and 503 for anything else | accepted; amended by [0067](2026-11-07/0067-errors-after-unknown-outcome-503.md) and [0077](2026-11-13/0077-every-503-that-may-have-applied-says-so.md) |
| [0056](2026-11-06/0056-backport-upstream-2530.md) | 2026-11-06 | A batch `ifMatch` PUT or DELETE is pinned to the version its gate checked, through upstream's fix (HeliosSoftware/hfs#2530) carried as a `-x` cherry-pick | accepted |
| [0057](2026-11-06/0057-crud-suite-adapted-copy.md) | 2026-11-06 | Upstream's CRUD suite runs on Cassandra as an adapted copy, with a parity test and four Cassandra-strict tests | accepted |
| [0058](2026-11-06/0058-cql-audit-check.md) | 2026-11-06 | The node's CQL audit log proves that no CQL `DELETE` reaches `resources` or `resource_versions`, as a check in the required Cassandra job | accepted; matching rules and known limits amended by [0066](2026-11-07/0066-cql-audit-check-after-pr62.md); see [0081](2026-11-18/0081-what-step5-design-changes.md) |
| [0059](2026-11-06/0059-step3-ci-reports.md) | 2026-11-06 | Step 3's CI reports: latency per operation, CAS outcomes, statements, intent rows, tombstones, DML and the HL7 rows | accepted |
| [0060](2026-11-06/0060-step3-scope.md) | 2026-11-06 | Step 3's scope: vread, list_versions and delete_with_match come forward from Step 4, PATCH is in, the multitenancy suites split, and four contradictions are realigned; Steps 4 to 8 left to the group (**X**) | accepted; its G38 bound retired by [0079](2026-11-17/0079-hash-oversized-index-values.md); decision 3 amended by [0107](2026-11-29/0107-row65-scope-discover-tenants.md) |
| [0061](2026-11-06/0061-update-v3-from-r1.md) | 2026-11-06 | Plain `update` builds its rewrite of row N from its own pre-read, so every rewrite carries a `write_id` | accepted |
| [0062](2026-11-06/0062-overlay-on-update-delete-revive.md) | 2026-11-06 | Stored SearchParameters stay current in the overlay on update, delete and revive, with removals ordered by `last_updated` | accepted; amended by [0068](2026-11-07/0068-overlay-follows-undecided-writes.md); see [0081](2026-11-18/0081-what-step5-design-changes.md) |
| [0063](2026-11-07/0063-create-or-update-loop.md) | 2026-11-07 | `create_or_update` is a four-turn loop that checks the id first and each branch's permission after its pre-read, and answers 409 after four definite misses | accepted |
| [0064](2026-11-06/0064-spec-tensions-accepted.md) | 2026-11-06 | The places where Step 3 departs from, or sits uneasily with, the FHIR specification, accepted on purpose | accepted; amended by [0074](2026-11-09/0074-demo-script.md) (the transaction 501); item 11 superseded by [0102](2026-11-26/0102-read-follows-return-gone.md) |
| [0065](2026-11-07/0065-fhir-versions-tested.md) | 2026-11-07 | The Cassandra backend is tested on R4, R4B, R5 and R6, with R4 as the required gate | accepted; its CI jobs amended by [0071](2026-11-08/0071-fhir-versions-ci-gate.md) |
| [0066](2026-11-07/0066-cql-audit-check-after-pr62.md) | 2026-11-07 | The CQL audit check after PR #62: each rule also reads the CQL text, across keyspaces, and the audit dump is read fail-closed | accepted; see [0081](2026-11-18/0081-what-step5-design-changes.md) |
| [0067](2026-11-07/0067-errors-after-unknown-outcome-503.md) | 2026-11-07 | After an unknown CAS outcome, every later statement's error is 504 for a timeout and 503 for anything else | accepted; amended by [0077](2026-11-13/0077-every-503-that-may-have-applied-says-so.md); its R1 path and logging updated by [0078](2026-11-15/0078-log-the-replaced-error.md) |
| [0068](2026-11-07/0068-overlay-follows-undecided-writes.md) | 2026-11-07 | A SearchParameter write whose outcome could not be decided reads its row back, and the overlay follows it | accepted |
| [0069](2026-11-07/0069-coderabbit-config.md) | 2026-11-07 | A `.coderabbit.yaml` that reviews against the fork's own rules, on the chill profile, with every pre-merge check at warning | accepted |
| [0070](2026-11-07/0070-coverage-cachedir-tag.md) | 2026-11-07 | The persistent target dirs carry cargo's `CACHEDIR.TAG`, so `cargo llvm-cov clean` really cleans the coverage dir; the coverage report also runs `step3_crud_through_rest` and gets a `crates/rest` section | accepted |
| [0071](2026-11-08/0071-fhir-versions-ci-gate.md) | 2026-11-08 | The all-versions job fails unless every version really ran its tests; the required fmt job runs the report's tests; the job's target-dir caps and its two builds are recorded | accepted |
| [0072](2026-11-09/0072-three-node-cluster.md) | 2026-11-09 | The three-node Compose cluster: RF 3 without touching the schema, two profiles, topology, and what RF 3 accepts | accepted; see [0081](2026-11-18/0081-what-step5-design-changes.md) |
| [0073](2026-11-09/0073-benchmark-datasets.md) | 2026-11-09 | Benchmark datasets come from our own Synthea run, checksummed as filtered NDJSON | accepted |
| [0074](2026-11-09/0074-demo-script.md) | 2026-11-09 | The demonstration script is a Python standard-library client under `docs/Cassandra/demo/`, against a server started separately on port 58080; a transaction's 501 on Cassandra is an accepted departure | accepted |
| [0075](2026-11-09/0075-tenant-scan-tombstones.md) | 2026-11-09 | The stored-SearchParameter reload falls back to `resources` when tombstones stop its reads | accepted |
| [0077](2026-11-13/0077-every-503-that-may-have-applied-says-so.md) | 2026-11-13 | Every 503 the backend returns while the write may have applied says the write may have been stored | accepted; see [0078](2026-11-15/0078-log-the-replaced-error.md) |
| [0078](2026-11-15/0078-log-the-replaced-error.md) | 2026-11-15 | The error a 503 replaces after an unknown outcome is logged once, and a later turn's R1 keeps its statement apart from its decoding | accepted |
| [0079](2026-11-17/0079-hash-oversized-index-values.md) | 2026-11-17 | Oversized index values are hashed, not refused (G35 amended) | accepted |
| [0080](2026-11-18/0080-acruzdebian-64gb-heavy.md) | 2026-11-18 | `acruzdebian` has 64 GB: its runner cap goes to 40G, it takes heavy jobs, and `cargo clippy (helios-fhir)` sets its cargo job count from the runner's cap | accepted; amended by [0082](2026-11-20/0082-mutation-flakiness-medium-tier.md) (its heavy jobs move to medium; heavy on `acruzdebian` only) |
| [0081](2026-11-18/0081-what-step5-design-changes.md) | 2026-11-18 | What ADR-sam-michaels-0006 changes in this log, Alan's acceptance of its six cross-team decisions, and `read_repair` on `resources_by_type` left to Step 8 | accepted |
| [0082](2026-11-20/0082-mutation-flakiness-medium-tier.md) | 2026-11-20 | CI gets report-only mutation testing and flakiness jobs, and the runners split into light, medium and heavy | accepted; amended by [0084](2026-11-20/0084-mutants-see-through-storageresult.md) (the mutation job spells `StorageResult<T>` as a `Result` and its report warns when a run tested little) |
| [0083](2026-11-20/0083-three-node-ci-job.md) | 2026-11-20 | A report-only nightly job runs the backend's tests and five pause scenarios on three nodes, with the tests in a container on the cluster's network | accepted |
| [0084](2026-11-20/0084-mutants-see-through-storageresult.md) | 2026-11-20 | The mutation job spells `StorageResult<T>` as a `Result` in its own checkout, so cargo-mutants tries `Ok(…)`, and its report warns when a run tested little | accepted |
| [0085](2026-11-22/0085-step7-phased-capability-hooks.md) | 2026-11-22 | Step 7 starts before Step 6, in phases and two pull requests (#105 the generic hooks, #104 Cassandra's overrides); Cassandra answers `supports_search() == false` until Step 6; the parameter hook is #2593's `serves_search_param` | accepted; phase 5 superseded by [0087](2026-11-24/0087-upstream-2593-and-sync-2026-11-24.md); its #2594 revisit item settled by [0106](2026-11-28/0106-unserved-params-400-unless-lenient.md) |
| [0086](2026-11-24/0086-acruzdebian-second-runner-instance.md) | 2026-11-24 | `acruzdebian` runs a second runner instance, each instance capped at 20G; each single-node job takes its Compose project and host port from the instance's `HFS_CI_SLOT`; and every CI host port moves below Linux's ephemeral range | accepted |
| [0087](2026-11-24/0087-upstream-2593-and-sync-2026-11-24.md) | 2026-11-24 | #2593 is fixed upstream-first as HeliosSoftware/hfs#2775 (merged unchanged, `3a99196d1`); the fork takes it with the sync of 2026-11-24, not a cherry-pick; the history hook stays fork-only | accepted |
| [0088](2026-11-25/0088-ci-hfs-slice-host-budget.md) | 2026-11-25 | This repository's CI on `acruzdebian` joins the host's CI budget: both runner instances run in `ci-hfs.slice` and `gh-runner`'s rootless Docker under an 8G cap of its own in `user-1005.slice`, one instance takes medium and heavy jobs, every build runs 4 cargo jobs with line-tables-only debug info, and a target-directory reset deletes in the background | accepted |
| [0089](2026-11-25/0089-index-unit-split-at-statement-limit.md) | 2026-11-25 | An index unit of more than the native protocol's 65,535 statements, or of more than 8 MiB of statements, is split into batches of whole rows at `ts(V)`; `resources_by_type`'s unit is never split; `MAX_BATCH_STATEMENTS` is pinned and `CassandraSession::batch` refuses a longer batch as permanent (amends ADR-sam-michaels-0006 IW11) | accepted |
| [0090](2026-11-25/0090-sweeper-retries-refused-writes.md) | 2026-11-25 | The sweeper retries a replay the node refuses (`WriteFailure::Permanent`) every 5 minutes until the intent's 24 hours, instead of giving up after three tries (amends ADR-sam-michaels-0006 IW17 for the sweeper, and how SW13 applies to `PermanentWrite`) | accepted |
| [0091](2026-11-25/0091-system-only-token-keeps-system-row.md) | 2026-11-25 | A token with a real system and an empty code keeps its `token_system_index` row and gets no code row (amends ADR-sam-michaels-0006 IW2 and the premise in ADR-aacruzgon-0027 G18/P5) | accepted |
| [0092](2026-11-25/0092-instant-indexed-as-point.md) | 2026-11-25 | An indexed `instant` is stored as the point `[t, t + 1 ms)`, as `_lastUpdated` already is; Cassandra follows the upstream converter fix (amends ADR-sam-michaels-0006 IW4) | accepted |
| [0093](2026-11-25/0093-token-case-rule-string-deviation.md) | 2026-11-25 | Token matching stays case-sensitive; for a token on a `string` element, a Coding or a `code` element whose system is not known to be case-sensitive, or an Identifier, that is a documented deviation from the spec, not "the spec default" | accepted; narrowed by [0110](2026-11-29/0110-identifier-exact-match-is-spec-default.md) (exact Identifier matching is the spec's default, not a deviation) |
| [0094](2026-11-25/0094-superseded-replay-keeps-shared-rows.md) | 2026-11-25 | A superseded replay deletes `K(V−1)` minus `K(V)` at `ts(V)`, not all of `K(V−1)`, since a delete wins a timestamp tie (supersedes ADR-sam-michaels-0006 SW11's superseded case, ADR-aacruzgon-0013's, and the design text that repeats it) | accepted |
| [0095](2026-11-26/0095-at-limit-test-own-step.md) | 2026-11-26 | The 65,535-statement batch test runs alone in a step of its own, skipped in the required job's `--lib` step and in the FHIR versions job's lib runs (amends ADR-aacruzgon-0054) | accepted; amended by [0101](2026-11-26/0101-at-limit-test-report-jobs.md) (the report-only jobs) |
| [0096](2026-11-26/0096-full-repair-moves-the-type-row.md) | 2026-11-26 | A full repair also deletes the older versions' `resources_by_type` rows, at each found row's `last_updated` and at each version's read from `resource_versions` (amends ADR-sam-michaels-0006 RV1 and ADR-aacruzgon-0017) | accepted |
| [0097](2026-11-26/0097-repair-reads-the-version-row-first.md) | 2026-11-26 | Repair on read reads the current version's row before it writes, and skips a version with no row or one vread cannot open (amends ADR-sam-michaels-0006 RV3 and RV4) | accepted |
| [0098](2026-11-26/0098-fresh-intent-before-a-late-cas.md) | 2026-11-26 | A request held up since its intent's stamp writes a fresh intent before its compare-and-swap, when the compare-and-swap could end past the sweeper's grace (refines ADR-sam-michaels-0006 SW6 = IW18) | accepted |
| [0099](2026-11-26/0099-follow-stamped-before-its-read.md) | 2026-11-26 | A SearchParameter follow is stamped before its read, and a reload of the tenant that began after the stamp wins over it, in either order, unless it read the id at an older version; the sweeper reads the row again after its replay for the follow (amends ADR-sam-michaels-0006 SW19 and ADR-aacruzgon-0068) | accepted |
| [0100](2026-11-26/0100-request-timeout-longer-than-connect-timeout.md) | 2026-11-26 | Startup refuses an `HFS_CASSANDRA_REQUEST_TIMEOUT_MS` that is not longer than `HFS_CASSANDRA_CONNECT_TIMEOUT_MS` | accepted |
| [0101](2026-11-26/0101-at-limit-test-report-jobs.md) | 2026-11-26 | In the report-only Cassandra jobs, coverage runs the 65,535-statement batch test alone in a step of its own, mutation testing skips it, and the flakiness and three-node jobs are unchanged (amends ADR-aacruzgon-0095) | accepted |
| [0102](2026-11-26/0102-read-follows-return-gone.md) | 2026-11-26 | A read, HEAD or batch GET of a deleted resource follows `HFS_RETURN_GONE`, as vread does, since upstream #2583 (supersedes ADR-aacruzgon-0064 item 11) | accepted |
| [0103](2026-11-26/0103-upstream-fixes-ahead-of-merge.md) | 2026-11-26 | Three unmerged upstream fixes (HeliosSoftware/hfs#3024, #3026, #3043, for #3015, #2965, #2962) run in the fork by merging their heads; a revised head is merged again, a rejected fix reverted; the Cassandra backend passes its configured FHIR version to the extractor (amends [0092](2026-11-25/0092-instant-indexed-as-point.md)'s "no code change") | accepted |
| [0104](2026-11-27/0104-declare-date-and-cursor-with-basic-search.md) | 2026-11-27 | `DateSearch` and `CursorPagination` are declared with `BasicSearch`, in Step 6's last commit (Step 7 phase 4), not at 6b and 6d (amends ADR-aacruzgon-0037; ADR-anastasiabryz-0003, #128) | accepted |
| [0105](2026-11-28/0105-2501-fixed-upstream-and-compartment-rule.md) | 2026-11-28 | HeliosSoftware/hfs#2501 is fixed upstream (#2666, `cc5297d02`), so the fork carries no REST patch and the four Step 6 scope rows test upstream's behaviour; Cassandra's compartment rule is MongoDB's, not SQLite's (supersedes one sentence of ADR-aacruzgon-0026; amends ADR-aacruzgon-0027) | accepted |
| [0106](2026-11-28/0106-unserved-params-400-unless-lenient.md) | 2026-11-28 | An unserved search parameter stays a `400` by default and under `Prefer: handling=strict`, and is ignored and reported only under `Prefer: handling=lenient`; HeliosSoftware/hfs#2594 narrowed to that (settles ADR-aacruzgon-0085's #2594 revisit item) | accepted |
| [0107](2026-11-29/0107-row65-scope-discover-tenants.md) | 2026-11-29 | Row 6.5 is Diya's: `count_by_tenant` plus `discover_tenants` in the Cassandra backend, with no REST or UI wiring; `GET /admin/tenants` stays 501 (amends ADR-aacruzgon-0060 decision 3) | accepted |
| [0110](2026-11-29/0110-identifier-exact-match-is-spec-default.md) | 2026-11-29 | Exact (case-sensitive) Identifier matching is the spec's default, not a documented deviation; a Coding or `code` element whose system has no known case rule stays a deviation (narrows ADR-aacruzgon-0093) | accepted |
