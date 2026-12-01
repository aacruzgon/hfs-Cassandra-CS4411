# ADR-anastasiabryz-0019: `serves_search_param` also leaves out `_text`, `_content` and `_filter` by name, as `validate` refuses them

- **Date:** 2026-11-30
- **Status:** accepted
- **Context:**
    - Step 6's last commit (roadmap Step 7, phase 4, `development-roadmap.md:551`; ADR-aacruzgon-0085, decision 4; ADR-aacruzgon-0104) overrides `SearchProvider::serves_search_param` in `C/search.rs`, so that `/metadata` lists only the parameters Cassandra's `search()` serves. The roadmap and 0085 describe the override as `SUPPORTED_PARAM_TYPES.contains(&param_type)`: by type alone.
    - `validate` refuses `_text` and `_content` (501 `TextSearchNotAvailable`) and `_filter` (501 `UnsupportedCapability`) by name, before the type check (C10, C11, ADR-aacruzgon-0027), whatever type the registry gives them. R4's bundle types `_text` and `_content` as `string`, R5's types `_content` and `_filter` as `special`, and R4B's bundle types `_filter` as `token` (`data/search-parameters-r4b.json`, `Resource-filter`). `token` is a served type, so on type alone the hook would say R4B's `_filter` is served while `search()` answers 501.
    - This log counts "anything that deviates from `development-roadmap.md`" as a decision, and the audit of `a75282f19` flagged it.
- **Decision:**
    - `serves_search_param` answers `serves_param(code, param_type)`: `true` only when `refusal_by_name(code)` is `None` and `SUPPORTED_PARAM_TYPES` contains the type (`C/search.rs:455`, `:472`, `:532` on `cassandra/step6-declare-search-anastasiabryz`).
    - `refusal_by_name` is the one list of by-name refusals. `validate` uses it too, so the hook and `search()` can't drift apart.
- **Alternatives considered:**
    - **Type alone, as the roadmap words it.** Lost: it would answer `true` for a `_filter` typed `token`, which `search()` refuses. REST doesn't ask about `_filter` today (it starts with `_` and isn't in REST's common list), and it asks about `_text` and `_content` as `special`, which type alone already refuses. So `/metadata` comes out the same either way today, but the hook's answer would be wrong for any caller that asks.
    - **A second list in the hook.** Lost: two lists of the same three names can drift; one shared function can't.
- **Consequences:**
    - `/metadata` after the declaration lists token, date and URI parameters, less `_text`, `_content` and `_filter`, and no `searchInclude`/`searchRevInclude` (every reference parameter answers `false`), which matches the 501 for `_include`/`_revinclude`.
    - `serves_search_param_agrees_with_validate` checks the hook against `validate` for every `SearchParamType`, not against `search()`. A module that answers 501 (URI before 6c, #131) gets past it, so this commit must merge with or after 6c. An end-to-end check, like upstream's `crates/rest/tests/metadata_search_params_served.rs` (which has no Cassandra case), is proposed to Alan for the last commit.
    - The roadmap's `:551` could say "less `_text`, `_content` and `_filter`" in the last commit. That line is Alan's.
- **AI involvement:** Claude Code (Claude Opus 5.5) wrote the override, its tests and this entry, and an audit agent checked them against REST's callers, the R4/R4B/R5 bundles and R4 capabilitystatement.html; reviewed and accepted by me (Anastasia Bryzgalova) on 2026-11-30.
- **Links:** `a75282f19` (local, `cassandra/step6-declare-search-anastasiabryz`); #128; #131 (6c); #127 ("The order", item 3); `development-roadmap.md:551`; ADR-aacruzgon-0085 (decision 4), ADR-aacruzgon-0104, ADR-aacruzgon-0027; `crates/rest/src/handlers/capabilities.rs` (`build_search_params`); `crates/persistence/src/core/search.rs` (`serves_search_param`'s doc); R4 [capabilitystatement.html](https://hl7.org/fhir/R4/capabilitystatement.html) (`rest.resource.searchParam`, `searchInclude`).
