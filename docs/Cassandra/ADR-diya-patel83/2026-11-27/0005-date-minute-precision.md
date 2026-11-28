# ADR-diya-patel83-0005: Keep the stored-minute indexing test in the parity suite

- **Date:** 2026-11-27
- **Status:** proposed
- **Context:** FHIR R4 allows a search date to omit seconds. A resource dateTime with a time requires seconds and a time zone. The stored-minute fixture exercises compatibility with stored values that omit seconds. Cassandra still stores timestamps at millisecond resolution.
- **Decision:** Include the shared stored-minute suite in the Cassandra parity tests.
- **Alternatives considered:** Omitting the suite based on Cassandra's storage resolution would leave the input grammar and the shared indexed range conversion untested.
- **Consequences:** The fixture's positive control uses a token status lookup, so running the full suite also requires the Step 6a token path.
- **AI involvement:** Codex (`gpt-6.2-sol`) drafted and revised this entry, ran the stored-minute PostgreSQL reference suite, and verified that the Cassandra wrapper compiled. Diya asked to verify the decision against FHIR and distinguish completed reference checks from pending integration tests.
- **Links:** [#132](https://github.com/aacruzgon/hfs-Cassandra-CS4411/issues/132), tests/search/date_minute_index_suite.rs, [FHIR R4 date search](https://hl7.org/fhir/R4/search.html#date), [FHIR R4 dateTime](https://hl7.org/fhir/R4/datatypes.html#dateTime).
