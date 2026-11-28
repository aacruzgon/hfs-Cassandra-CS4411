# ADR-diya-patel83-0001 — Use bounded date-index slices with the shared predicate

- **Date** 2026-11-27
- **Status** Proposed.
- **Context** Cassandra can slice one clustering range per query. FHIR R4 defines the date prefixes over ranges, and a single endpoint can only narrow the candidates for some prefixes.
- **Decision** Use the start or end index and bounds from the query coverage table, then evaluate the shared range predicate with the Cassandra boundary handling in ADR-diya-patel83-0007 before accepting a row.
- **Alternatives considered** A full partition scan preserves correctness but reads rows that cannot match. Treating the CQL bounds alone as exact would overmatch prefixes such as eq and ap.
- **Consequences** Bounded reads preserve native index order. The predicate still decides membership when an endpoint alone is insufficient. The live index tests cover the slice logic. The date module's compile entry point is still a stub pending dispatcher integration.
- **AI involvement** Codex drafted the plan and tested all nine prefixes at precision boundaries. Alan independently checked the slice coverage in his review.
- **Links** [#132](https://github.com/aacruzgon/hfs-Cassandra-CS4411/issues/132), [FHIR R4 date search](https://hl7.org/fhir/R4/search.html#date), schema coverage section 3.
