# ADR-diya-patel83-0002: Read start slices before end slices

- **Date:** 2026-11-27
- **Status:** proposed
- **Context:** The ne prefix and some comma-separated OR queries use both date indexes, whose natural ordering keys differ.
- **Decision:** Read all applicable start-index slices before the end-index slices. Within each table, merge the slices in clustering order and group rows at the same timestamp and resource ID. Coalesce observations with the same physical key and version tag. Retain distinct tags even when they refer to the same physical key.
- **Alternatives considered:** Interleaving the tables by timestamp would change the cursor order specified in the walkthrough. Processing each overlapping slice independently can repeat rows.
- **Consequences:** Paging needs a table identifier and a stable transition. The date stream supplies the retained index rows for the dispatcher to validate and repair. PR #141 uses the date module's batch size. The separately saved patch for framework PR #143 uses `ReadCtx.batch_rows` and reports unreadable rows through `ReadCtx.undecodable`.
- **AI involvement:** Codex (`gpt-6.2-sol`) drafted and revised this entry and tested overlapping slices, one-row batches, and distinct observed tags on the same physical key. Diya asked for an explanation of overlapping-slice behavior and directed that the shared-interface adaptation be saved separately. Alan independently checked the ordering and deduplication.
- **Links:** [PR #141](https://github.com/aacruzgon/hfs-Cassandra-CS4411/pull/141), [framework PR #143](https://github.com/aacruzgon/hfs-Cassandra-CS4411/pull/143), schema walkthrough section 5.7.
