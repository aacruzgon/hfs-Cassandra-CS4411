# ADR-diya-patel83-0004: Use the PostgreSQL date suites as the parity reference

- **Date:** 2026-11-27
- **Status:** proposed
- **Context:** The Cassandra date module should match existing PostgreSQL results for the same FHIR fixtures while keeping the backend-specific integration tests maintainable.
- **Decision:** Run the existing PostgreSQL date suites as the reference. Keep the Cassandra Period prefix cases under the Cassandra test harness and reuse the other shared fixtures where they apply.
- **Alternatives considered:** Editing the shared Period suite to provide a partial entry point introduced an upstream file change. Re-running the same Period prefix cases in a second PostgreSQL test added no new coverage.
- **Consequences:** The copied Period cases should be kept aligned with their reference. Both shared test files match main. The PostgreSQL final-millisecond regression is preserved in the postgres_tests.rs diff of commit `7427410ae` for a separate upstream-shaped change.
- **AI involvement:** Codex (`gpt-6.2-sol`) drafted and revised this entry, ran the PostgreSQL reference suites, and verified the Cassandra Period copy against PostgreSQL with temporary registration. Diya required PostgreSQL parity and asked to confirm both shared files matched main. Alan requested the Cassandra-only Period copy and confirmed the existing Period suite passes on MongoDB.
- **Links:** [Alan's review](https://github.com/aacruzgon/hfs-Cassandra-CS4411/pull/141#issuecomment-7232018935), development roadmap section 5.
