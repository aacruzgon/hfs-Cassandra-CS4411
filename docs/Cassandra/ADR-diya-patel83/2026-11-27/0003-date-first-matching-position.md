# ADR-diya-patel83-0003 — Use the first matching position after validation

- **Date** 2026-11-27
- **Status** Proposed.
- **Context** A resource with several dates can match in multiple places. Duplicate prevention must work on resumed pages without a set of all prior resource IDs.
- **Decision** Recompute the earliest matching position from the tag-checked resource's extracted dates. For a driving date plan, compare the position by table and time. A non-driving date residual checks only membership.
- **Alternatives considered** A page-local seen set cannot detect a match emitted on an earlier page. Comparing a secondary filter to the driver's cursor could drop a valid match.
- **Consequences** The dispatcher must supply the driving candidate position, group physical rows at one order key, and preserve version information before applying the residual.
- **AI involvement** Codex verified first-match selection with in-memory rows and both physical endpoints. Anna's interface supplies the optional logical position by table and time. The production residual and candidate grouping still need integration and live verification.
- **Links** [#128](https://github.com/aacruzgon/hfs-Cassandra-CS4411/issues/128), [#133](https://github.com/aacruzgon/hfs-Cassandra-CS4411/pull/133), schema walkthrough section 5.7.
