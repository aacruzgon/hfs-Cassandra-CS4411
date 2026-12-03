# ADR log: diya-patel83 (Diya Subhashbhai Patel)

This is Diya Subhashbhai Patel's personal Architecture Decision Record log for the Cassandra backend. One directory per collaborator, `ADR-<github username>/`, so that every design decision made while working with an AI assistant is attributed to the person who drove the session and can be reviewed later.

**Layout.** This file holds the rules, the template and the index. Each entry is its own file in a folder named for the day the decision was worked on:

```text
ADR-diya-patel83/
  ADR-diya-patel83.md                  rules, template, index (this file)
  YYYY-MM-DD/
    NNNN-<short-slug>.md
```

**Rules**

- Append-only. A decision that is later reversed gets a new entry that supersedes the old one; the old entry's status changes to `superseded by ADR-diya-patel83-NNNN`, and nothing is deleted.
- One entry per decision, one file per entry. Numbers are sequential across the whole log, not per folder, so `ADR-diya-patel83-NNNN` stays a unique reference. The folder is the date the decision was worked on; a later entry that supersedes an earlier one goes in its own date folder.
- Written by the human, in their own words, at the end of the session in which the decision was made. The AI assistant may draft it, but the human confirms every line before it is committed.
- Only the owner of this log edits it. Another collaborator who disagrees with a decision opens an entry in their own log that references this one.
- The design document (`cassandra-discussion.md`) and the roadmap (`development-roadmap.md`) are updated in the same commit when a decision changes them. The ADR is the record of *why*; those documents are the record of *what*.

**What counts as a decision worth an entry**

A choice between two or more workable designs; a change to a trait surface, table, key, column type or consistency level; a change to the write path, failure handling or the sweeper; a dependency or driver choice; a benchmark methodology choice; anything that deviates from `cassandra-discussion.md` or `development-roadmap.md`; anything the AI proposed that the human rejected or materially altered.

**Entry template** (copy into `YYYY-MM-DD/NNNN-<short-slug>.md`, fill every field, delete none, and add a row to the index below):

```markdown
# ADR-diya-patel83-NNNN: <short title>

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
| [ADR-diya-patel83-0001](2026-11-27/0001-date-slice-bounds.md) | 2026-11-27 | Use bounded date-index slices with the shared predicate | proposed |
| [ADR-diya-patel83-0002](2026-11-27/0002-date-table-order.md) | 2026-11-27 | Read start slices before end slices | proposed |
| [ADR-diya-patel83-0003](2026-11-27/0003-date-first-matching-position.md) | 2026-11-27 | Use the first matching position after validation | proposed |
| [ADR-diya-patel83-0004](2026-11-27/0004-date-postgres-parity.md) | 2026-11-27 | Use the PostgreSQL date suites as the parity reference | proposed |
| [ADR-diya-patel83-0005](2026-11-27/0005-date-minute-precision.md) | 2026-11-27 | Keep the stored-minute indexing test in the parity suite | proposed |
| [ADR-diya-patel83-0006](2026-11-27/0006-date-raw-cursor.md) | 2026-11-27 | Separate raw row resume from the public cursor | proposed |
| [ADR-diya-patel83-0007](2026-11-27/0007-date-final-millisecond.md) | 2026-11-27 | Handle the final millisecond in Cassandra comparisons | proposed |
| [ADR-diya-patel83-0008](2026-11-28/0008-grouped-live-tenant-discovery.md) | 2026-11-28 | Use a paged grouped count for live tenant discovery | proposed |
| [ADR-diya-patel83-0009](2026-12-03/0009-schema-sign-off.md) | 2026-12-03 | Sign off on the Cassandra schema at `67f9e0532` | accepted |
