# ADR-anastasiabryz-0010: Sign-off on `schema.cql` as merged at `67f9e0532`

- **Date:** 2026-11-28
- **Status:** accepted
- **Context:**
    - **What the roadmap asks.** Step 1, item 1.4: every member records their sign-off on `schema.cql`, or their objection, in their own ADR log, against PR #33's merge, `67f9e0532` (`docs/Cassandra/schema/README.md`; ADR-aacruzgon-0028). Items 1.1 to 1.4 are done when all five are in. Alan's is the only one so far.
    - **What has changed since `67f9e0532`.** No table, key, column type or table option. Through `main` at `3c680b5ba`, `schema.cql` differs from `67f9e0532` only in comments, and `keyspace-single-node.cql` and `expected-schema.txt` don't differ at all. On that commit, the `Cassandra schema (single node)` check reports "schema matches docs/Cassandra/schema/expected-schema.txt (92 rows)" (run 46203729905), and `schema.cql` creates ten tables. The same check on this PR's merge of `main`, `fea6cd38b`, also matches 92 rows (job 141194660550). The walk-through and the coverage table have changed since, each change under its own ADR.
    - **What I've built on it.** Step 6's search framework (#128) and cursor paging (#129), on my own node:
        - the type scan and its keyset over `resources_by_type`, `(last_updated DESC, id DESC)`, paged through all 100,000 benchmark resources with no duplicate or gap (ADR-anastasiabryz-0008);
        - `_id` point reads on `resources`, and the tag check against `resources_by_type`'s `version_id`;
        - `pending_index_writes` read shard by shard, `(bucket, shard)`, after a load.
- **Decision:** I sign off, with no objection, on `schema.cql` and the documents that define it, as merged to `main` in PR #33 at commit `67f9e05327f70b05e755c2fafaccd666e89cd45d`, the same revision as ADR-aacruzgon-0028:
    - `schema.cql` (ten tables) and `keyspace-single-node.cql`;
    - `expected-schema.txt` (92 rows);
    - the walk-through (`walkthrough.md`) and the coverage table (`coverage.md`) at that commit;
    - the decisions they carry: ADR-aacruzgon-0008 to 0017 and 0024 to 0027.

  Their later changes are covered by their own ADRs, not by this entry. Any later change to a table, key, column type or table option needs a new sign-off entry from every member, as ADR-aacruzgon-0028 says.
- **Alternatives considered:**
    - **Sign off on `main` as it is today instead.** Rejected: the roadmap and the other sign-offs name `67f9e0532`, so every member signs the same revision. `main`'s tables are the same revision anyway, since nothing but comments has changed in them.
    - **Object to a point found in Step 6.** None found. A full scan of `pending_index_writes` on a long-used node fails with `READ_TOO_MANY_TOMBSTONES`, but nothing in the backend scans it whole (the sweeper reads it shard by shard, as the schema's key intends), so it isn't an objection to the schema.
- **Consequences:**
    - Roadmap item 1.4 has two of five sign-offs: Alan's and mine. Diya's, Sam's and Sara's are still to record, against `67f9e0532`.
    - The lines that say who has signed are updated in this PR: roadmap row 1.4, `schema.cql`'s header comment, `keyspace-single-node.cql`'s header comment (its only change since `67f9e0532`, comment-only), and the status lines of `schema/README.md`, `schema/walkthrough.md` and `schema/coverage.md`; `schema/README.md`'s title no longer calls the schema a draft.
- **AI involvement:** Claude Code (Claude Opus 5.5) drafted this entry, and checked that the tables are unchanged since `67f9e0532` (a diff of the non-comment lines) and that `main`'s schema check passes; I reviewed the schema and accepted it, and changed nothing in the draft. Reviewed and accepted by me (Anastasia Bryzgalova) on 2026-11-28.
- **Links:** PR #33 (merge commit `67f9e0532`); ADR-aacruzgon-0028; `docs/Cassandra/schema/`; roadmap Step 1, items 1.1 to 1.4; #128, #129.
