# ADR-diya-patel83-0002 — Read start slices before end slices

- **Date** 2026-11-27
- **Status** Proposed.
- **Context** The ne prefix and some comma-separated OR queries use both date indexes, whose natural ordering keys differ.
- **Decision** Read all applicable start-index slices before the end-index slices. Within each table, merge the slices in clustering order and coalesce repeated physical rows from overlaps.
- **Alternatives considered** Interleaving the tables by timestamp would change the cursor order specified in the walkthrough. Processing each overlapping slice independently can repeat rows.
- **Consequences** Paging needs a table identifier and a stable transition. The framework integration still needs to preserve row versions when overlapping reads observe different tags.
- **AI involvement** Codex added ordered tests with overlapping input streams and page sizes one and two. Alan confirmed the prototype order and deduplication.
- **Links** [PR #141](https://github.com/aacruzgon/hfs-Cassandra-CS4411/pull/141), schema walkthrough section 5.7.
