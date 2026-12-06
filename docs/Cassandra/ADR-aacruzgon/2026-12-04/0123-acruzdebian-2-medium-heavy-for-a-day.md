# ADR-aacruzgon-0123: For 2026-12-04 only, `acruzdebian-2` also took medium and heavy jobs, a temporary deviation from ADR-aacruzgon-0088

- **Date:** 2026-12-04
- **Status:** accepted
- **Context:**
    - **The rule.** ADR-aacruzgon-0088: "Only the first instance, `acruzdebian`, takes `hfs-cassandra-medium` and `hfs-cassandra-heavy`; `acruzdebian-2` keeps `hfs-cassandra-light` only. So one medium or heavy job runs on the PC at a time." Its 8G cap on `gh-runner`'s user manager was sized for "those of one job on `acruzdebian` and of one light job on `acruzdebian-2`".
    - **The day.** On 2026-12-04, PRs #192 (row 8.3's three-node failure tests) and #193 (row 8.1) were pushed and checked repeatedly. Row 8.3 needed its dispatches of the three-node job (`cassandra-three-node.yml`, `runs-on: [self-hosted, hfs-cassandra-heavy]`), about 26 to 33 minutes each, and while one ran on `acruzdebian`, every other medium or heavy job waited.
    - **The host at the time,** as logged at 13:51 EST: 53.5 GB available, CI anonymous memory 0.46 GB.
- **Decision:** For 2026-12-04 only, `acruzdebian-2` (runner id 23) also carried `hfs-cassandra-medium` and `hfs-cassandra-heavy`. The labels were removed before that night's benchmark, and ADR-aacruzgon-0088 holds again from then.
    - **When, in EST:**
        - Alan's go at 13:51.
        - Removed at 13:54, because the benchmark was to start then.
        - Re-added at 13:56 on his earlier yes, once he postponed the benchmark.
        - Removed at 21:36, before the benchmark started.

      In UTC, the labels were on from 18:51 to 18:54 and from 18:56 to 02:36 the next day.
- **Alternatives considered:**
    - **Keep ADR-aacruzgon-0088 that day:** every medium or heavy job, the clippy pair and the all-versions build among them, queues behind each three-node run. This is the rule as written. The log records no comparison by Alan; the cost is the queue.
    - **Make the second heavy instance permanent:** not proposed. ADR-aacruzgon-0088's 8G cap on the user manager holds one job's containers on `acruzdebian` and one light job's on `acruzdebian-2`. Two three-node jobs at once (3,478 MiB each, measured in run 45484827652) were not measured against it.
- **Consequences:**
    - **What ran under it:** 15 medium or heavy jobs ran on `acruzdebian-2` between 18:51Z and 02:36Z (table below). There were none before or after the window in the period queried.
        - 3 were heavy: the three-node job, all dispatches of #192.
        - 12 were medium: `cargo clippy` (helios-fhir and workspace), `Cassandra tests (all FHIR versions)` and `Cassandra flaky tests`.
        - 14 ended `success`. One, `cargo clippy (helios-fhir)` of run 47419276107, was cancelled when #192's next commit superseded the run.
    - **Never two heavy jobs at once.** No heavy job on `acruzdebian-2` overlapped one on `acruzdebian`. The seven heavy jobs on `acruzdebian` in the window all ran when no heavy job ran on `acruzdebian-2`.
    - **But not one medium-or-heavy job at a time.** 18 pairs overlapped across the two instances:
        - 16 were a medium job beside a heavy one;
        - 2 were two medium jobs, at 18:52–18:54Z.

      ADR-aacruzgon-0088's "one medium or heavy job runs on the PC at a time" did not hold that day.
    - **Not measured:** the memory of `ci-hfs.slice` and of `user-1005.slice` during the overlaps. No job failed for memory, as far as the conclusions show.
    - **Row 8.3's second run,** 47465601848 (02:07–02:33Z), is one of the three heavy jobs. Rows 8.3 and 8.2 are unaffected by where it ran: its result is the same seven rows passed.
    - **Restored:** the runners API lists `acruzdebian-2` (id 23) with `hfs-cassandra-light` only (and its own `hfs-runner-acruzdebian-2`), and `acruzdebian` (id 22) with light, medium and heavy (checked 2026-12-06).
- **AI involvement:**
    - **Tools:** Claude Code (Opus 5.5).
        - The orchestrating session changed the labels.
        - Worker `pr76-final` drafted this entry and built the job list.
        - The independent audit of PR #201 (`audit-198`, follow-up 2, P1) found that no entry existed.
    - **What the AI proposed:** the log does not record who first suggested the labels. The removals at 13:54 and 21:36, and the re-adding at 13:56, were made by the session. The 13:54 log line says "ADR-0088 state restored, no ADR needed"; the 13:56 line, "temp, ADR entry owed".
    - **What the human changed** (Alan's recorded decisions, `decisions.md`):
        - **2026-12-04, 13:51:** "acruzdebian-2 (runner id 23) gets hfs-cassandra-medium + hfs-cassandra-heavy for today only (temporary deviation from ADR-0088's one-heavy-at-a-time) … Remove before tonight's benchmark; ADR entry to record."
        - **13:54 and 13:56:** he first said to start the benchmark now, then not to start it until he says. The session took the labels off and put them back accordingly, "per Alan's earlier yes".
        - **21:36:** his go for the benchmark. The session removed the labels, "back to ADR-0088".
        - **2026-12-06:** Alan approved this entry as drafted.
    - **Verified:**
        - **The job list** comes from the Actions API. I took the 260 runs created from 2026-12-04T12:00Z to 2026-12-05T03:00Z and their 431 jobs, with each job's `labels`, `runner_name`, `started_at`, `completed_at` and `conclusion`, and computed the overlaps from those times.
        - **The label times** come from the log only. GitHub keeps no history of a runner's labels.
        - **The current labels** come from the runners API.
- **Links:**
    - **PRs:** #192 (row 8.3), #193 (row 8.1), #201 (rows 8.2 and 8.3).
    - **Runs:** 47403353566, 47462558491 and 47465601848 (the heavy jobs on `acruzdebian-2`).
    - **Docs:** ADR-aacruzgon-0086, 0088, 0119; roadmap row 8.3; `CLAUDE.md` ("Commits and CI": "only the first runner instance, `acruzdebian`, takes medium and heavy").

**The medium and heavy jobs on `acruzdebian-2`, 2026-12-04 18:51Z to 2026-12-05 02:36Z** (UTC):

| Run | Workflow, event | Branch, head | Job | Label | Ran | Conclusion |
| --- | --- | --- | --- | --- | --- | --- |
| 47398380053 | Cassandra flaky tests, pull_request | `cassandra/failure-tests-single-aacruzgon` `6c5fef4d4` | Cassandra flaky tests (report only) | medium | 18:52:04–18:56:25 | success |
| 47403353566 | Cassandra three nodes, workflow_dispatch | `cassandra/failure-tests-cluster-aacruzgon` `95e6084e4` | Cassandra three-node tests (report only) | heavy | 18:58:42–19:30:38 | success |
| 47403365126 | fmt, clippy and Cassandra schema, pull_request | `cassandra/failure-tests-cluster-aacruzgon` `95e6084e4` | cargo clippy (workspace) | medium | 19:30:39–19:36:27 | success |
| 47419511193 | Cassandra flaky tests, pull_request | `cassandra/failure-tests-single-aacruzgon` `de99e2b58` | Cassandra flaky tests (report only) | medium | 20:36:03–20:38:26 | success |
| 47419276154 | FHIR versions, pull_request | `cassandra/failure-tests-cluster-aacruzgon` `6a78bd36e` | Cassandra tests (all FHIR versions) | medium | 20:41:03–20:55:10 | success |
| 47419276107 | fmt, clippy and Cassandra schema, pull_request | `cassandra/failure-tests-cluster-aacruzgon` `6a78bd36e` | cargo clippy (helios-fhir) | medium | 21:01:47–21:06:11 | cancelled |
| 47425181091 | Cassandra flaky tests, pull_request | `cassandra/step8-cap-retry-anastasiabryz` `68b5c3b5d` | Cassandra flaky tests (report only) | medium | 21:06:32–21:09:53 | success |
| 47419510982 | fmt, clippy and Cassandra schema, pull_request | `cassandra/failure-tests-single-aacruzgon` `de99e2b58` | cargo clippy (workspace) | medium | 21:10:14–21:11:55 | success |
| 47425188444 | FHIR versions, pull_request | `cassandra/failure-tests-cluster-aacruzgon` `c7963e175` | Cassandra tests (all FHIR versions) | medium | 21:12:19–21:18:18 | success |
| 47427858761 | Cassandra flaky tests, pull_request | `cassandra/failure-tests-single-aacruzgon` `c54c87c34` | Cassandra flaky tests (report only) | medium | 21:25:12–21:28:18 | success |
| 47444001443 | fmt, clippy and Cassandra schema, pull_request | `cassandra/failure-tests-cluster-aacruzgon` `e9059d1d9` | cargo clippy (workspace) | medium | 23:15:48–23:17:37 | success |
| 47454014145 | fmt, clippy and Cassandra schema, pull_request | `cassandra/failure-tests-cluster-aacruzgon` `3de810c54` | cargo clippy (helios-fhir) | medium | 00:28:30–00:31:15 | success |
| 47454014145 | same run | same | cargo clippy (workspace) | medium | 00:32:42–00:32:51 | success |
| 47462558491 | Cassandra three nodes, workflow_dispatch | `cassandra/failure-tests-cluster-aacruzgon` `2780baef3` | Cassandra three-node tests (report only) | heavy | 01:37:48–02:02:38 | success |
| 47465601848 | Cassandra three nodes, workflow_dispatch | `cassandra/failure-tests-cluster-aacruzgon` `06067bedb` | Cassandra three-node tests (report only) | heavy | 02:07:21–02:33:35 | success |
