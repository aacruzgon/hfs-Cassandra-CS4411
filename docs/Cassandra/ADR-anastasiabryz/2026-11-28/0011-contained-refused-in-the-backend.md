# ADR-anastasiabryz-0011: The Cassandra backend refuses `_contained=true` and `both` with REST's 501, and doesn't refuse `_containedType` alone

- **Date:** 2026-11-28
- **Status:** accepted
- **Context:**
    - Alan's review of #143 (comment 7246830875, note 1) found that `validate` didn't refuse `_contained`. REST refuses `_contained=true|both` before the backend for a backend without `supports_contained_search` (`crates/rest/src/handlers/search.rs:579-584`, `compartment.rs` `validate_out_of_band`), but a direct call to `search()` or `search_count()` would have searched as if `_contained` were absent.
    - **The spec,** R4 [search.html#contained](https://hl7.org/fhir/R4/search.html#contained) (3.1.1.5.5): `_contained` is "false (default): Do not return contained resources", "true: return only contained resources" or "both: return both contained and non-contained (normal) resources". `_containedType` applies "When contained resources are being returned".
    - Cassandra keeps no index of contained resources, so it can serve only the default.
- **Decision:**
    - `validate` refuses `query.contained != ContainedMode::Off` with `unsupported("_contained")` (`C/search.rs:386-388`), by name, right after `_text`, `_content` and `_filter` and before the type check (step 2 of the documented order, `:357`).
    - That is `BackendError::UnsupportedCapability`, which REST maps to `RestError::NotImplemented` (`crates/rest/src/error.rs:1296`): 501, issue `not-supported` (`:723-726`). It's the same answer REST gives first, for search and count.
    - `_containedType` alone is not refused: with `_contained=false` it changes nothing.
- **Alternatives considered:**
    - **Refuse `_containedType` too.** Lost because it has no effect when no contained resources are returned. SQLite, PostgreSQL and MongoDB also read `contained_return` only when `contained` isn't `Off`.
    - **Answer 400 `not-supported` (`RestError::NotSupported`).** Lost because a direct call would then get a different answer from the backend than a client gets from REST.
    - **Leave it to REST.** Lost because the backend refuses everything else it can't serve itself, by name, so it stays correct when called directly (`cassandra-discussion.md:380`).
- **Consequences:**
    - A direct call and a REST call get the same 501 for `_contained=true|both`. Tests: `contained_true_or_both_is_501_unsupported_capability_before_the_type_check` (`C/search.rs:1887`, no node) and `search_and_search_count_refuse_contained` (`:2232`); removing the check fails both.
    - `coverage.md` section 6 has no `_contained` row, and `cassandra-discussion.md:380` lists the backend's refusals without it. Both are Alan's; a row was offered on #143. Roadmap `:609` already says `_contained` is refused.
    - If Cassandra ever indexes contained resources, this check goes, together with `supports_contained_search`.
- **AI involvement:** Claude Code (Claude Opus 5.5) proposed the check and its scope, checked REST's mapping and the other backends, and mutation-checked the tests. Reviewed and accepted by me (Anastasia Bryzgalova) on 2026-11-28.
- **Links:** `977921aef`; #143 (Alan's review, 7246830875, note 1); #128 (row 6.1); `C/search.rs:357`, `:386-388`; `crates/rest/src/handlers/search.rs:579-584`; `crates/rest/src/error.rs:723-726`, `:1296`; `cassandra-discussion.md:380`; `development-roadmap.md:609`; R4 search.html#contained.

*Update (2026-11-29): the 501 mapping is crates/rest/src/error.rs:723-727, not 723-726.*
