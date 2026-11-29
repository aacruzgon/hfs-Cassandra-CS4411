# ADR-anastasiabryz-0017: A full batch on `token_code_index` or `token_system_index` finishes its last resource before the read resumes past it

- **Date:** 2026-11-29
- **Status:** accepted
- **Context:**
    - `token_code_index` (T1) clusters on `(last_updated, id, system)` and `token_system_index` (T3) on `(last_updated, id, code)` (`docs/Cassandra/schema/schema.cql:249`, `:279`), so one resource can have several adjacent rows. `token_system_code_index` (T2) has one row per resource (`:264`).
    - Each read is `LIMIT batch_rows` (ADR-anastasiabryz-0007), and `LIMIT` counts rows, not resources (`cassandra-discussion.md:198`). Resuming a full batch with `(last_updated, id) < (?, ?)` skips every row of the last resource, including the ones the batch didn't reach, and the tag check needs them.
- **Decision:**
    - After a full batch on T1 or T3, `fill` (`C/search/token.rs:551-603`) reads `last_updated = ? AND id = ? AND <third> > ?` until that resource is done, then resumes with `(last_updated, id) < (?, ?)`.
    - The resume key is the raw clustering key, so an undecodable row still moves the read forward. A full batch with no key to resume from ends the partition rather than reading it again.
- **Alternatives considered:**
    - **Resume with `(last_updated, id) < (?, ?)` only.** Lost: with a batch of 1 and a code under two systems, the second row is never read.
- **Consequences:**
    - Tests: `a_code_under_two_systems_is_one_candidate_with_every_row` (`:1396`, batch sizes 100, 1 and 2) and `the_stream_pages_across_batches_and_resumes_after_each_candidate` (`:1497`, batch 1). Mutation M7 (no read of the rest) fails both.
    - A resource with many rows costs one extra read per full batch on it. The page cursor is unchanged: it still names a whole resource (ADR-anastasiabryz-0006).
    - `cassandra-discussion.md:198` describes the page cursor's resume, not this one; it's raised on the PR.
- **AI involvement:** Claude Code (Claude Opus 5.5) found the gap with a batch of 1, wrote the fix and its tests, and mutation-checked them; reviewed and accepted by me (Anastasia Bryzgalova) on 2026-11-29.
- **Links:** `7ed4b2306`; #130; #129; `C/search/token.rs:551-603`; `docs/Cassandra/schema/schema.cql:249`, `:264`, `:279`; `cassandra-discussion.md:198`; ADR-anastasiabryz-0006, 0007.
