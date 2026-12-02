# ADR-sam-michaels-0009: Repair's queue scans up to 16 rows, then keeps a set

- **Date:** 2026-12-02
- **Status:** accepted
- **Context:**
  - `RepairContext::queue` (`C/repair.rs`) checked each row of a repeat call against a
    resource's queued rows with `stale.contains`, a scan per row. That is quadratic in one
    resource's rows. Anastasia flagged it on #149 (7294281983): since token search (#155),
    token and date search can queue several rows for one resource.
  - Alan's micro-benchmark of #149's `plan_from` (7261454063) found a set lookup slower than
    a scan at the usual one or two rows. So swapping the scan for a set, as #149 did in
    `plan_from`, has a cost in the common case. That made it a choice between designs rather
    than a routine fix.
- **Decision:** a repeat call scans while a resource's queued rows plus the call's rows are
  at most `QUEUE_SCAN_ROWS` (16). Past that, the resource gets a `HashSet` built once from its
  queued rows, and every later call checks against it. The order of `stale`, a first call's
  rows kept as given (duplicates included), and the first R1 are unchanged.
- **Alternatives considered:**
  - **Keep the scan.** Correct, but quadratic, with nothing capping a resource's rows.
  - **Always a set, built on a resource's first repeat call.** This was the first version.
    The review measured it 4 to 6 times slower for a repeat call with one or two rows: about
    213 ns against 50 ns at 1 + 1 rows, and 352 ns against 55 ns at 2 + 2. Building the set
    clones and hashes every queued row.
  - **A set from the first call.** It costs every resource that is queued only once, the
    most common case.
  - **A threshold of 32.** It fits the same numbers. 16 keeps a scan's worst case smaller,
    at about 16²/2 comparisons, with the scan as fast as the set or faster up to 8 + 8 rows.
- **Consequences:**
  - The common case costs the same as before, and a resource with many rows is checked in
    linear time.
  - `QueuedRepair` has one more field, `seen`, and `repair.rs` one more constant.
  - The threshold comes from a standalone micro-benchmark (`rustc -O`, with a stand-in key
    shaped like `IndexKey::TokenCode`), not from the backend under load. Revisit it only if
    `queue` shows up in a profile. Next to a repair's CQL round trips, these are nanoseconds.
  - Three node-free tests pin the behaviour: a first call's duplicates are kept, on the scan
    path and on the set path; many rows across repeat calls are deduped in order; and rows
    scanned in before the threshold are in the set built after it.
- **AI involvement:** Claude Code. Claude (Opus 5.5) wrote the spec, and a Claude (Sonnet 5.5)
  implementer built the always-a-set version. A separate Claude (Opus 5.5) review agent
  confirmed the behaviour matched the old `queue`, then benchmarked a standalone copy of the
  old and new loops and proposed the threshold. Claude made that change and added the
  threshold test. Sam approved the fix on 2 December 2026, and approved the threshold after
  reading this entry. Verified by clippy with CI's flags, `--lib backends::cassandra` (536
  passed, 2 ignored) and `--test cassandra_tests` (225 passed, 1 ignored) against a
  Cassandra 5.0.9 node. The benchmark source isn't committed.
- **Links:** #149 (7261454063, 7294281983); the pull request that adds `QUEUE_SCAN_ROWS`;
  ADR-sam-michaels-0006 (RV1 to RV9). No change to `cassandra-discussion.md` or
  `development-roadmap.md`.
