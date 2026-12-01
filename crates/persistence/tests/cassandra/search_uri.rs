//! Roadmap 6c (#131): URI search's exit criterion, "the URI cases from the
//! coverage table pass; a trailing-slash variant does not match"
//! (`development-roadmap.md:518`), through [`SearchProvider::search`].
//!
//! The rule is [R4 search.html#uri]: "By default, matches are precise (e.g.
//! case, accent, and escape) sensitive, and the entire URI must match". R4B
//! has the same text; [R5 #uri] drops "escape". Every test seeds under
//! [`test_fhir_version`] (ADR-aacruzgon-0065) in a fresh `test-` tenant
//! (ADR-aacruzgon-0020). What runs here:
//!
//! - **[`cassandra_uri_coverage_rows`]**: `coverage.md` section 4's four
//!   rows. `_profile` is matched whole and case-sensitively; the same URI
//!   with a trailing `/`, or in another case, does not match; `_source` is
//!   exact; and a comma OR of two URIs is their union, each resource once.
//! - **[`cassandra_source_and_profile_match_only_their_carrier`]**: the URI
//!   half of `search/meta_params_suite.rs`, with upstream's whole fixture:
//!   `_source` and `_profile`, a hit and a miss each, with its unfiltered
//!   control. The token half (`_tag`, `_security`) is 6a's
//!   (`search_token.rs`). Row 6.4 needs both.
//! - **[`cassandra_uri_through_the_framework`]**: an AND of two URI
//!   parameters (the plan's `contains`), an accent variant, an escaped `|`,
//!   the documented `|[version]` deviation, `search_count` and cursor paging.
//! - **[`cassandra_profile_stays_a_uri_on_every_version`]**: roadmap "Across
//!   versions" (`:534`). The R5 and R6 spec bundles type `_profile` as
//!   `reference`, but the embedded fallback registers first and wins, so it
//!   stays `uri` and URI search serves it. Run under
//!   `HFS_TEST_FHIR_VERSION=R5`, as the FHIR versions job does.
//! - **[`cassandra_by_name_refusals_hold_with_the_registrys_types`]**:
//!   roadmap `:534`'s other half. `_text`, `_content` and `_filter` still
//!   answer 501 with the type the loaded registry gives them, `special` on
//!   R5 included. The refusals are the framework's (#128); this checks them
//!   through the registry on each version.
//!
//! Every outcome is the found ids sorted, duplicates kept, so a resource
//! returned twice fails a row. No case gates on `BasicSearch`, `DateSearch`
//! or `CursorPagination` (roadmap Step 6, ADR-aacruzgon-0104).
//!
//! Not here: the plan's own reads, merge and rank, which `C/search/uri.rs`'s
//! tests cover (including a stale row, undecodable rows and paging).
//!
//! [`parity`] pins `meta_params_suite.rs`. `tests/cassandra_tests.rs`
//! includes this file by `#[path]`, so CI's `Cassandra schema (single node)`
//! job runs it.
//!
//! [R4 search.html#uri]: https://hl7.org/fhir/R4/search.html#uri
//! [R5 #uri]: https://hl7.org/fhir/R5/search.html#uri

use serde_json::{Value, json};

use helios_persistence::backends::cassandra::CassandraBackend;
use helios_persistence::core::SearchProvider;
use helios_persistence::error::StorageResult;
use helios_persistence::tenant::TenantContext;
use helios_persistence::types::{SearchParamType, SearchParameter, SearchQuery, SearchValue};

use crate::cassandra_node::{test_fhir_version, unique_tenant};
use crate::seeding::SeedingStorage;

const US_CORE: &str = "http://hl7.org/fhir/us/core/StructureDefinition/us-core-patient";
const OTHER: &str = "http://example.org/StructureDefinition/other";

/// Collects one line per row, so a failure reports the whole table.
#[derive(Default)]
struct Report {
    lines: Vec<String>,
    failures: usize,
}

impl Report {
    fn record(&mut self, scenario: &str, expected: &str, actual: String) {
        let ok = expected == actual;
        if !ok {
            self.failures += 1;
        }
        self.lines.push(format!(
            "{} | {scenario} | expected {expected} | actual {actual}",
            if ok { "ok  " } else { "FAIL" }
        ));
    }

    fn finish(self, what: &str) {
        assert!(
            self.failures == 0,
            "{what}: {} row(s) failed\n{}",
            self.failures,
            self.lines.join("\n")
        );
    }
}

/// The expected ids, sorted.
fn ids(expected: &[&str]) -> String {
    let mut sorted: Vec<&str> = expected.to_vec();
    sorted.sort_unstable();
    format!("{sorted:?}")
}

/// A search's outcome: the found ids sorted with duplicates kept, or the error.
fn outcome(result: StorageResult<helios_persistence::core::SearchResult>) -> String {
    match result {
        Ok(found) => {
            let mut sorted: Vec<&str> = found.resources.items.iter().map(|r| r.id()).collect();
            sorted.sort_unstable();
            format!("{sorted:?}")
        }
        Err(error) => format!("Err({error})"),
    }
}

/// One `uri` parameter; each entry of `values` is one OR value.
fn uri(resource_type: &str, param: &str, values: &[&str]) -> SearchQuery {
    SearchQuery::new(resource_type)
        .with_parameter(SearchParameter {
            name: param.to_string(),
            param_type: SearchParamType::Uri,
            modifier: None,
            values: values.iter().map(|value| SearchValue::eq(*value)).collect(),
            ..Default::default()
        })
        .with_count(100)
}

/// Seeds `(resource type, body)` pairs under `tenant`.
async fn seed(backend: &CassandraBackend, tenant: &TenantContext, resources: Vec<(&str, Value)>) {
    let version = test_fhir_version();
    for (resource_type, resource) in resources {
        let id = resource["id"].as_str().unwrap_or_default().to_string();
        backend
            .seed_create(tenant, resource_type, resource, version)
            .await
            .unwrap_or_else(|e| panic!("create {resource_type}/{id} failed: {e}"));
    }
}

/// Runs `(scenario, query, expected ids)` rows into one report.
async fn run_rows(
    backend: &CassandraBackend,
    tenant: &TenantContext,
    what: &str,
    rows: Vec<(String, SearchQuery, &[&str])>,
) {
    let mut report = Report::default();
    for (scenario, query, expected) in &rows {
        report.record(
            scenario,
            &ids(expected),
            outcome(backend.search(tenant, query).await),
        );
    }
    report.finish(what);
}

/// The Cassandra backend on the test node, or `None` (and a skip line) when
/// there is no node.
async fn backend_or_skip(test: &str) -> Option<CassandraBackend> {
    match crate::cassandra_node::node().await {
        Some(node) => Some(crate::backend_skeleton::backend(node).await),
        None => {
            eprintln!(
                "Skipping {test} ({} unset and no Docker)",
                crate::cassandra_node::URL_VAR
            );
            None
        }
    }
}

/// `coverage.md` section 4, through `search()`.
#[tokio::test]
async fn cassandra_uri_coverage_rows() {
    let Some(backend) = backend_or_skip("cassandra_uri_coverage_rows").await else {
        return;
    };
    let tenant = unique_tenant("uri-coverage");
    seed(
        &backend,
        &tenant,
        vec![
            (
                "Patient",
                json!({"id": "pt-us-core", "meta": {"profile": [US_CORE]}}),
            ),
            (
                "Patient",
                json!({"id": "pt-other", "meta": {"profile": [OTHER]}}),
            ),
            (
                "Patient",
                json!({"id": "pt-both", "meta": {"profile": [US_CORE, OTHER]}}),
            ),
            ("Patient", json!({"id": "pt-none", "active": true})),
            (
                "Observation",
                json!({
                    "id": "ob-sourced",
                    "status": "final",
                    "code": {"text": "x"},
                    "meta": {"source": "urn:uuid:7d2a7d2a-0000-4000-8000-000000000001"},
                }),
            ),
            (
                "Observation",
                json!({
                    "id": "ob-other-source",
                    "status": "final",
                    "code": {"text": "x"},
                    "meta": {"source": "urn:uuid:7d2a7d2a-0000-4000-8000-000000000002"},
                }),
            ),
        ],
    )
    .await;
    let slash = format!("{US_CORE}/");
    let upper = US_CORE.to_uppercase();
    run_rows(
        &backend,
        &tenant,
        "coverage.md section 4",
        vec![
            (
                "Patient?_profile=<us-core-patient>".into(),
                uri("Patient", "_profile", &[US_CORE]),
                &["pt-both", "pt-us-core"],
            ),
            (
                "Patient?_profile=<us-core-patient>/ (trailing slash)".into(),
                uri("Patient", "_profile", &[slash.as_str()]),
                &[],
            ),
            (
                "Patient?_profile=<US-CORE-PATIENT> (another case)".into(),
                uri("Patient", "_profile", &[upper.as_str()]),
                &[],
            ),
            (
                "Observation?_source=urn:uuid:…0001".into(),
                uri(
                    "Observation",
                    "_source",
                    &["urn:uuid:7d2a7d2a-0000-4000-8000-000000000001"],
                ),
                &["ob-sourced"],
            ),
            (
                "Patient?_profile=<us-core-patient>,<other> (comma OR)".into(),
                uri("Patient", "_profile", &[US_CORE, OTHER]),
                &["pt-both", "pt-other", "pt-us-core"],
            ),
        ],
    )
    .await;
}

/// The URI half of `meta_params_suite::meta_parameters_match_only_their_carrier`:
/// `_source` and `_profile` match the resource carrying the value, and only
/// it, so a dropped filter (which reads as "everything matched") fails too.
#[tokio::test]
async fn cassandra_source_and_profile_match_only_their_carrier() {
    const SOURCE: &str = "http://example.org/meta-suite/src";
    const PROFILE: &str = "http://example.org/meta-suite/StructureDefinition/tagged";
    const TAG_SYSTEM: &str = "http://example.org/meta-suite/tags";
    const SECURITY_SYSTEM: &str = "http://example.org/meta-suite/labels";

    let Some(backend) =
        backend_or_skip("cassandra_source_and_profile_match_only_their_carrier").await
    else {
        return;
    };
    let tenant = unique_tenant("uri-meta-params");
    // Upstream's carrier and bystander, unchanged.
    seed(
        &backend,
        &tenant,
        vec![
            (
                "Patient",
                json!({
                    "id": "meta-carrier",
                    "meta": {
                        "source": SOURCE,
                        "profile": [PROFILE],
                        "tag": [{"system": TAG_SYSTEM, "code": "carried"}],
                        "security": [{"system": SECURITY_SYSTEM, "code": "R"}]
                    },
                    "name": [{"family": "Carrier"}]
                }),
            ),
            (
                "Patient",
                json!({"id": "meta-bystander", "name": [{"family": "Bystander"}]}),
            ),
        ],
    )
    .await;
    // Upstream's positive control: both are there before any filter.
    assert_eq!(
        outcome(
            backend
                .search(&tenant, &SearchQuery::new("Patient").with_count(100))
                .await
        ),
        ids(&["meta-bystander", "meta-carrier"]),
        "both seeded Patients should be present before filtering"
    );
    let mut rows = Vec::new();
    for (param, hit, miss) in [
        ("_source", SOURCE, "http://example.org/meta-suite/other-src"),
        (
            "_profile",
            PROFILE,
            "http://example.org/meta-suite/StructureDefinition/other",
        ),
    ] {
        rows.push((
            format!("{param}={hit}"),
            uri("Patient", param, &[hit]),
            &["meta-carrier"][..],
        ));
        rows.push((
            format!("{param}={miss}"),
            uri("Patient", param, &[miss]),
            &[][..],
        ));
    }
    run_rows(&backend, &tenant, "_source and _profile", rows).await;
}

/// Roadmap "Across versions" (`:534`): `_profile` is a `uri` in the registry
/// on every version, so URI search serves it.
#[tokio::test]
async fn cassandra_profile_stays_a_uri_on_every_version() {
    let Some(backend) = backend_or_skip("cassandra_profile_stays_a_uri_on_every_version").await
    else {
        return;
    };
    let tenant = unique_tenant("uri-profile-type");
    let registered = backend
        .search_param_registry(&tenant)
        .read()
        .get_param("Resource", "_profile")
        .map(|definition| definition.param_type);
    assert_eq!(
        registered,
        Some(SearchParamType::Uri),
        "_profile on {}",
        test_fhir_version().as_str()
    );
    seed(
        &backend,
        &tenant,
        vec![(
            "Patient",
            json!({"id": "pt-profiled", "meta": {"profile": [US_CORE]}}),
        )],
    )
    .await;
    run_rows(
        &backend,
        &tenant,
        "_profile as a uri",
        vec![(
            format!(
                "Patient?_profile=<us-core-patient> on {}",
                test_fhir_version().as_str()
            ),
            uri("Patient", "_profile", &[US_CORE]),
            &["pt-profiled"],
        )],
    )
    .await;
}

/// Roadmap "Across versions" (`:534`): the by-name refusals of `_text`,
/// `_content` and `_filter` hold with the type the loaded registry gives
/// each one, as REST would look it up. R5 types `_content` and `_filter`
/// `special`, and `_text` `string` on `Resource` but `special` on
/// `DomainResource` (R5 `searchparameter-registry.html`), so the test runs
/// every type the registry has for the name, and `special` and `string`
/// when it has none. Each answers 501: `TextSearchNotAvailable` for `_text`
/// and `_content`, `UnsupportedCapability` for `_filter`
/// (`search.rs`'s `validate`).
#[tokio::test]
async fn cassandra_by_name_refusals_hold_with_the_registrys_types() {
    use helios_persistence::error::{BackendError, SearchError, StorageError};

    let Some(backend) =
        backend_or_skip("cassandra_by_name_refusals_hold_with_the_registrys_types").await
    else {
        return;
    };
    let tenant = unique_tenant("uri-by-name");
    let version = test_fhir_version();
    for name in ["_text", "_content", "_filter"] {
        let mut types: Vec<SearchParamType> = {
            let registry = backend.search_param_registry(&tenant);
            let registry = registry.read();
            ["Patient", "DomainResource", "Resource"]
                .iter()
                .filter_map(|base| registry.get_param(base, name))
                .map(|definition| definition.param_type)
                .collect()
        };
        println!("{name} on {}: registry types {types:?}", version.as_str());
        if version.as_str() == "R5" {
            // The case `:534` asks about: R5 types all three `special`
            // (`_text` on `DomainResource`).
            assert!(
                types.contains(&SearchParamType::Special),
                "{name} on R5: {types:?}"
            );
        }
        if types.is_empty() {
            types = vec![SearchParamType::Special, SearchParamType::String];
        }
        for param_type in types {
            let query = SearchQuery::new("Patient").with_parameter(SearchParameter {
                name: name.to_string(),
                param_type,
                values: vec![SearchValue::eq("x")],
                ..Default::default()
            });
            for result in [
                backend.search(&tenant, &query).await.map(|_| ()),
                backend.search_count(&tenant, &query).await.map(|_| ()),
            ] {
                let refused = match name {
                    "_filter" => matches!(
                        result,
                        Err(StorageError::Backend(
                            BackendError::UnsupportedCapability { .. }
                        ))
                    ),
                    _ => matches!(
                        result,
                        Err(StorageError::Search(SearchError::TextSearchNotAvailable))
                    ),
                };
                assert!(
                    refused,
                    "{name} typed {param_type} on {}: {result:?}",
                    version.as_str()
                );
            }
        }
    }
}

/// The paths through the framework that `coverage.md` section 4 does not
/// name:
/// - an AND of two URI parameters, where the second is checked by the plan's
///   `contains` (walkthrough 5.8);
/// - an accent variant ("accent-sensitive", roadmap `:518`);
/// - an escaped `|` ([#escaping]: "When any of these characters appear in an
///   actual parameter value, they must be prepended by the character `\`");
/// - the documented `|[version]` deviation (ADR-sara-lahourpour-0003);
/// - `search_count`;
/// - cursor paging over a comma OR, each resource once.
///
/// [#escaping]: https://hl7.org/fhir/R4/search.html#escaping
#[tokio::test]
async fn cassandra_uri_through_the_framework() {
    const VERSIONED: &str = "http://example.org/StructureDefinition/sd|1.0";
    let Some(backend) = backend_or_skip("cassandra_uri_through_the_framework").await else {
        return;
    };
    let tenant = unique_tenant("uri-framework");
    seed(
        &backend,
        &tenant,
        vec![
            (
                "Patient",
                json!({"id": "pt-a", "meta": {"profile": [US_CORE], "source": "urn:example:a"}}),
            ),
            (
                "Patient",
                json!({"id": "pt-b", "meta": {"profile": [US_CORE], "source": "urn:example:b"}}),
            ),
            (
                "Patient",
                json!({"id": "pt-c", "meta": {"profile": [OTHER]}}),
            ),
            (
                "Patient",
                json!({"id": "pt-accent", "meta": {"profile": ["http://example.org/caf\u{e9}"]}}),
            ),
            (
                "Patient",
                json!({"id": "pt-versioned", "meta": {"profile": [VERSIONED]}}),
            ),
        ],
    )
    .await;
    let and = uri("Patient", "_profile", &[US_CORE]).with_parameter(SearchParameter {
        name: "_source".to_string(),
        param_type: SearchParamType::Uri,
        modifier: None,
        values: vec![SearchValue::eq("urn:example:a")],
        ..Default::default()
    });
    run_rows(
        &backend,
        &tenant,
        "URI through the framework",
        vec![
            (
                "Patient?_profile=<us-core>&_source=urn:example:a (AND)".into(),
                and,
                &["pt-a"],
            ),
            (
                "Patient?_profile=http://example.org/caf\u{e9}".into(),
                uri("Patient", "_profile", &["http://example.org/caf\u{e9}"]),
                &["pt-accent"],
            ),
            (
                "Patient?_profile=http://example.org/cafe (accent variant)".into(),
                uri("Patient", "_profile", &["http://example.org/cafe"]),
                &[],
            ),
            (
                "Patient?_profile=…/sd\\|1.0 (escaped |)".into(),
                uri(
                    "Patient",
                    "_profile",
                    &["http://example.org/StructureDefinition/sd\\|1.0"],
                ),
                &["pt-versioned"],
            ),
            (
                "Patient?_profile=…/sd|1.0".into(),
                uri("Patient", "_profile", &[VERSIONED]),
                &["pt-versioned"],
            ),
            (
                "Patient?_profile=…/sd (no |version detection, documented)".into(),
                uri(
                    "Patient",
                    "_profile",
                    &["http://example.org/StructureDefinition/sd"],
                ),
                &[],
            ),
        ],
    )
    .await;

    let either = uri("Patient", "_profile", &[US_CORE, OTHER]);
    assert_eq!(
        backend.search_count(&tenant, &either).await.expect("count"),
        3,
        "search_count of a comma OR"
    );
    // One resource a page: every page that offers a next page has exactly
    // one entry (only a last page may be empty), and the pages together hold
    // the three resources once each.
    let mut seen: Vec<String> = Vec::new();
    let mut cursor: Option<String> = None;
    for _ in 0..10 {
        let mut page_query = uri("Patient", "_profile", &[US_CORE, OTHER]).with_count(1);
        page_query.cursor = cursor.clone();
        let page = backend.search(&tenant, &page_query).await.expect("page");
        assert!(
            page.resources.items.len() == 1
                || (page.resources.items.is_empty()
                    && page.resources.page_info.next_cursor.is_none()),
            "page of {}: {:?}",
            page.resources.items.len(),
            page.resources.page_info.next_cursor
        );
        seen.extend(page.resources.items.iter().map(|r| r.id().to_string()));
        match page.resources.page_info.next_cursor {
            Some(next) => cursor = Some(next),
            None => break,
        }
    }
    let mut sorted = seen.clone();
    sorted.sort_unstable();
    assert_eq!(sorted, ["pt-a", "pt-b", "pt-c"], "pages: {seen:?}");
}

pub mod parity {
    use std::path::Path;

    /// Upstream's file as a 64-bit FNV-1a hash of its text with `\r\n` read
    /// as `\n` (the same hash as `search_empty_values.rs`'s). A changed file
    /// fails here until this copy follows it: bring the change into the
    /// tests above (or check the scope still holds), then update the hash.
    /// Baseline: `main` at `bd1fcdf77`.
    const UPSTREAM_CONTENT: u64 = 0x2073_6bfd_5742_e647;

    fn fnv1a(text: &str) -> u64 {
        text.replace("\r\n", "\n")
            .bytes()
            .fold(0xcbf2_9ce4_8422_2325, |hash, byte| {
                (hash ^ u64::from(byte)).wrapping_mul(0x0000_0100_0000_01b3)
            })
    }

    #[test]
    fn upstreams_file_is_the_one_the_copy_follows() {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/search/meta_params_suite.rs");
        let text = std::fs::read_to_string(&path)
            .unwrap_or_else(|e| panic!("cannot read {}: {e}", path.display()));
        assert_eq!(
            fnv1a(&text),
            UPSTREAM_CONTENT,
            "tests/search/meta_params_suite.rs changed: bring the change into \
             search_uri.rs's tests, then update UPSTREAM_CONTENT"
        );
    }
}
