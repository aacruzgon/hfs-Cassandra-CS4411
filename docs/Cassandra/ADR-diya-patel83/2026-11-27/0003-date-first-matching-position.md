# ADR-diya-patel83-0003: Use the first matching position after validation

- **Date:** 2026-11-27
- **Status:** proposed
- **Context:** A resource with several dates can match in multiple places. Duplicate prevention must work on resumed pages without a set of all prior resource IDs.
- **Decision:** Recompute the earliest matching position from the tag-checked resource's extracted dates. For a driving date plan, compare the position by table and time. A non-driving date residual checks only membership.
- **Alternatives considered:** A page-local seen set cannot detect a match emitted on an earlier page. Comparing a secondary filter to the driver's cursor could drop a valid match.
- **Consequences:** The date stream groups physical rows at one logical position and retains distinct version tags. The dispatcher validates the tags against the current resource and passes the candidate position to the driving residual. A secondary residual checks the extracted values for membership.
- **AI involvement:** Codex (`gpt-6.2-sol`) drafted and revised this entry and tested candidate grouping and first-match selection with live Cassandra rows and unit fixtures. Diya requested an independent audit and required the implementation changes to stay within the date module. Alan requested a regression for a start and end match at the same timestamp. That regression passed with the other date-module tests. Paging and repeated-filter tests passed in isolated R4 builds at framework revisions `b288ded6e` and `9c9508c3c`, with the separate read-context adaptation in the latter.
- **Links:** [#128](https://github.com/aacruzgon/hfs-Cassandra-CS4411/issues/128), [#133](https://github.com/aacruzgon/hfs-Cassandra-CS4411/pull/133), [framework PR #143](https://github.com/aacruzgon/hfs-Cassandra-CS4411/pull/143), schema walkthrough section 5.7.
