# ADR-diya-patel83-0006 — Separate raw row resume from the public cursor

- **Date** 2026-11-27
- **Status** Proposed.
- **Context** Two raw rows for one resource can share an index time and ID while differing in their other endpoint. A raw LIMIT can split these rows.
- **Decision** Resume internal reads on the full three-column clustering key. The Step 6d public cursor is designed to identify the last emitted resource by table, time, and ID.
- **Alternatives considered** Resuming a raw read on the public two-column key can skip a second physical row that matches. Including the raw third endpoint in the public cursor would change the agreed cursor contract.
- **Consequences** Internal streams and public paging use different boundaries. The live test forces LIMIT 1 to split rows at the same time and ID.
- **AI involvement** Codex reproduced the risk identified in audit and ran the regression on Cassandra 5.0.9. The date plan now resumes from the two-column resource position supplied by the caller. Encoding and decoding the public token still depend on Step 6d. The audit found that the shared cursor must round-trip a raw end key in year 10000 when the encoder yields it for a terminal Period.
- **Links** [#129](https://github.com/aacruzgon/hfs-Cassandra-CS4411/issues/129), [cursor PR #142](https://github.com/aacruzgon/hfs-Cassandra-CS4411/pull/142), [date PR #141](https://github.com/aacruzgon/hfs-Cassandra-CS4411/pull/141), schema walkthrough section 5.7.
