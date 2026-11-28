# ADR-diya-patel83-0007 — Handle the final millisecond in Cassandra comparisons

- **Date** 2026-11-27
- **Status** Proposed.
- **Context** At the last representable millisecond the shared encoder can store equal start and end timestamps. Strict raw slices then miss values that should match.
- **Decision** Widen only the affected Cassandra bounds, retain the final millisecond in half-open queries that reach it, and compare a clamped terminal point using one unit of Cassandra precision. Keep the raw endpoints for CQL keys and raw cursor positions. Future repair should use those same endpoints.
- **Alternatives considered** Changing the shared encoder would affect writers and other backends. Widening every query would add candidates at ordinary dates.
- **Consequences** The comparison fix requires no Cassandra schema change. FHIR R4 treats an absent Period end as unbounded. Cassandra can encode an open Period and a closed Period at the same terminal sentinel. As Alan reported, that can make an open Period miss a gt or ge query at the penultimate millisecond that PostgreSQL matches. This shared-encoding limitation remains outside the comparison fix.
- **AI involvement** Codex reproduced the miss with the real encoder and verified 22 boundary cases against Cassandra and PostgreSQL. That result covers the tested terminal-point fixtures and the year-wide and approximate queries in the matrix.
- **Links** [Boundary commit 7427410ae](https://github.com/aacruzgon/hfs-Cassandra-CS4411/commit/7427410ae), [Alan's review](https://github.com/aacruzgon/hfs-Cassandra-CS4411/pull/141#issuecomment-7232018935), [FHIR R4 date search](https://hl7.org/fhir/R4/search.html#date).
