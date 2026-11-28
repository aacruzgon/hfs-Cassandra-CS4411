# ADR-diya-patel83-0002 — Read start slices before end slices

- **Date** 2026-11-27
- **Status** Proposed.
- **Context** The ne prefix and some comma-separated OR queries use both date indexes, whose natural ordering keys differ.
- **Decision** Read all applicable start-index slices before the end-index slices. Within each table, merge the slices in clustering order and group rows at the same timestamp and resource ID. Coalesce observations with the same physical key and version tag. Retain distinct tags even when they refer to the same physical key.
- **Alternatives considered** Interleaving the tables by timestamp would change the cursor order specified in the walkthrough. Processing each overlapping slice independently can repeat rows.
- **Consequences** Paging needs a table identifier and a stable transition. The date stream supplies the retained index rows. The dispatcher checks their tags against the current resource version and uses stale observations for repair. The isolated integration patch uses the shared `ReadCtx.batch_rows` limit and reports unreadable rows through `ReadCtx.undecodable`.
- **AI involvement** Codex tested the production stream on Cassandra with overlapping slices and one-row batches. A separate case in that test simulates overlapping reads that observe different tags on the same physical key. Alan confirmed the earlier prototype order and deduplication.
- **Links** [PR #141](https://github.com/aacruzgon/hfs-Cassandra-CS4411/pull/141), [framework PR #143](https://github.com/aacruzgon/hfs-Cassandra-CS4411/pull/143), schema walkthrough section 5.7.
