# ADR-diya-patel83-0001: Use bounded date-index slices with the shared predicate

- **Date:** 2026-11-27
- **Status:** proposed
- **Context:** Cassandra can slice one clustering range per query. FHIR R4 defines the date prefixes over ranges, and a single endpoint can only narrow the candidates for some prefixes.
- **Decision:** Use the start or end index and bounds from the query coverage table. Use the shared range predicate to narrow the candidate stream, then apply it to the extracted resource ranges after tag validation. ADR-diya-patel83-0007 describes the Cassandra comparison when an indexed end is clipped.
- **Alternatives considered:** A full partition scan preserves correctness but reads rows that cannot match. Treating the CQL bounds alone as exact would overmatch prefixes such as eq and ap.
- **Consequences:** Bounded reads preserve native index order. The predicate still decides membership when an endpoint alone is insufficient. The date module compiles parameters and streams candidates locally. The live tests cover both the index slices and the resource residual. Request-level checks still depend on dispatcher integration.
- **AI involvement:** Codex (`gpt-6.2-sol`) drafted and revised this entry and tested all nine prefixes at precision boundaries. Diya required FHIR conformance, PostgreSQL parity, and changes limited to #132. Alan independently checked the slice coverage in his review.
- **Links:** [#132](https://github.com/aacruzgon/hfs-Cassandra-CS4411/issues/132), [FHIR R4 date search](https://hl7.org/fhir/R4/search.html#date), schema coverage section 3.
