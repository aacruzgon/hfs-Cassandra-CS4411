//! Step 6's exit criterion (#128): "`tests/cassandra/` pins the rows of
//! section 5 that name Step 6's own tests (C2, C7, C11)", from
//! `docs/Cassandra/schema/coverage.md`'s decided rows, on the Cassandra node
//! under fresh `test-` tenants (ADR-aacruzgon-0020, rule 2).
//!
//! - **C2, `_id` forms:** the value is compared whole with the id, as SQLite
//!   and PostgreSQL do, so `_id=sys|abc` and `_id=|abc` match nothing (200,
//!   empty), even with a Patient `abc` present.
//! - **C7, the two 400s:**
//!   - a composite value with the wrong part count is 400 `InvalidComposite`
//!     from REST's shared gate, `validate_composite_values`. The backend never
//!     sees it through REST; handed the query directly, Cassandra refuses the
//!     composite type itself, 400 `UnsupportedParameterType` (#128, row 6.1).
//!     So it is a 400 on either layer, never a 200;
//!   - a `_has` whose terminal type Cassandra doesn't serve fails at that hop,
//!     400 `UnsupportedParameterType`, through the shared chain resolver.
//!
//!   And two of C7's rows that wait: a `_has` with a served terminal is
//!   answered (200), `#[ignore]`d until token search (6a, #130) answers; and
//!   the shared resolver misses a versioned or absolute source reference, a
//!   known upstream defect (HeliosSoftware/hfs#2499), `#[ignore]`d until it is
//!   fixed. C7's four scope rows are a gate that runs through a real `hfs`, in
//!   `crates/hfs/tests/cassandra_milestone_a.rs` (#127 row 4d).
//! - **C11, `_filter`:** refused by name in the backend with
//!   `BackendError::UnsupportedCapability`, which REST maps to 501, for search
//!   and for `search_count`.
//!
//! The HTTP status of each, as a client sees it, is pinned through REST in
//! `cassandra_milestone_a.rs` (Alan's file; #133, 2026-11-27).
//!
//! **Not compiled in CI yet:** `tests/cassandra_tests.rs` (Sara's file) has no
//! `#[path] mod` line for this file, which has been asked of her.

use std::collections::BTreeSet;

use serde_json::json;

use helios_persistence::backends::cassandra::CassandraBackend;
use helios_persistence::core::{ResourceStorage, SearchProvider};
use helios_persistence::error::{BackendError, SearchError, StorageError};
use helios_persistence::search::{resolve_chains, validate_composite_values};
use helios_persistence::types::{
    CompositeSearchComponent, ReverseChainedParameter, SearchParamType, SearchParameter,
    SearchQuery, SearchValue,
};

use crate::cassandra_node::{test_fhir_version, unique_tenant};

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

fn param(name: &str, param_type: SearchParamType, value: &str) -> SearchParameter {
    SearchParameter {
        name: name.to_string(),
        param_type,
        values: vec![SearchValue::eq(value)],
        ..Default::default()
    }
}

fn ids(result: &helios_persistence::core::SearchResult) -> BTreeSet<String> {
    result
        .resources
        .items
        .iter()
        .map(|resource| resource.id().to_string())
        .collect()
}

/// C2: `_id=sys|abc` and `_id=|abc` match nothing; `_id=abc` is the control.
#[tokio::test]
async fn c2_an_id_value_is_compared_whole() {
    let Some(backend) = backend_or_skip("c2_an_id_value_is_compared_whole").await else {
        return;
    };
    let tenant = unique_tenant("c2-id-forms");
    backend
        .create_or_update(
            &tenant,
            "Patient",
            "abc",
            json!({"resourceType": "Patient", "id": "abc"}),
            test_fhir_version(),
        )
        .await
        .expect("seed");

    let by_id = |value: &str| {
        SearchQuery::new("Patient").with_parameter(param("_id", SearchParamType::Token, value))
    };
    let found = backend.search(&tenant, &by_id("abc")).await.unwrap();
    assert_eq!(ids(&found), BTreeSet::from(["abc".to_string()]), "control");
    for value in ["sys|abc", "|abc"] {
        let found = backend.search(&tenant, &by_id(value)).await.unwrap();
        assert!(found.resources.items.is_empty(), "_id={value}: 200, empty");
        assert_eq!(
            backend.search_count(&tenant, &by_id(value)).await.unwrap(),
            0,
            "_id={value}: count 0"
        );
    }
}

/// C7: `Observation?code-value-quantity=8480-6`, one part where the
/// parameter takes two, is 400 on either layer.
#[tokio::test]
async fn c7_a_composite_with_the_wrong_part_count_is_400() {
    let Some(backend) = backend_or_skip("c7_a_composite_with_the_wrong_part_count_is_400").await
    else {
        return;
    };
    let query = SearchQuery::new("Observation").with_parameter(SearchParameter {
        name: "code-value-quantity".to_string(),
        param_type: SearchParamType::Composite,
        values: vec![SearchValue::eq("8480-6")],
        components: vec![
            CompositeSearchComponent {
                param_type: SearchParamType::Token,
                param_name: "code".to_string(),
            },
            CompositeSearchComponent {
                param_type: SearchParamType::Quantity,
                param_name: "value-quantity".to_string(),
            },
        ],
        ..Default::default()
    });

    // REST's gate, which runs before the backend.
    assert!(
        matches!(
            validate_composite_values(&query),
            Err(StorageError::Search(SearchError::InvalidComposite { .. }))
        ),
        "the shared gate: 400 InvalidComposite"
    );
    // The backend handed the same query: it serves no composite.
    let tenant = unique_tenant("c7-composite");
    for result in [
        backend.search(&tenant, &query).await.map(|_| ()),
        backend.search_count(&tenant, &query).await.map(|_| ()),
    ] {
        assert!(
            matches!(
                result,
                Err(StorageError::Search(
                    SearchError::UnsupportedParameterType { .. }
                ))
            ),
            "the backend: 400 UnsupportedParameterType, not {result:?}"
        );
    }
}

/// C7: `Patient?_has:Observation:patient:value-quantity=gt5`. The terminal
/// hop is a quantity search, which Cassandra refuses, so the whole search is
/// 400 `UnsupportedParameterType`.
#[tokio::test]
async fn c7_a_has_with_an_unserved_terminal_is_400() {
    let Some(backend) = backend_or_skip("c7_a_has_with_an_unserved_terminal_is_400").await else {
        return;
    };
    let tenant = unique_tenant("c7-has-unserved");
    let mut query = SearchQuery::new("Patient");
    query.reverse_chains = vec![ReverseChainedParameter::terminal(
        "Observation",
        "patient",
        "value-quantity",
        SearchValue::eq("gt5"),
    )];
    let result = resolve_chains(&backend, &tenant, &query).await;
    assert!(
        matches!(
            result,
            Err(StorageError::Search(
                SearchError::UnsupportedParameterType { .. }
            ))
        ),
        "400 UnsupportedParameterType from the terminal hop, not {result:?}"
    );
}

/// A Patient and an Observation about it with code `8867-4`, its subject
/// written as `reference`.
async fn seed_observed_patient(
    backend: &CassandraBackend,
    label: &str,
    reference: &str,
) -> helios_persistence::tenant::TenantContext {
    let tenant = unique_tenant(label);
    let version = test_fhir_version();
    backend
        .create_or_update(
            &tenant,
            "Patient",
            "p1",
            json!({"resourceType": "Patient", "id": "p1"}),
            version,
        )
        .await
        .expect("seed patient");
    backend
        .create_or_update(
            &tenant,
            "Observation",
            "o1",
            json!({
                "resourceType": "Observation",
                "id": "o1",
                "status": "final",
                "code": {"coding": [{"system": "http://loinc.org", "code": "8867-4"}]},
                "subject": {"reference": reference},
            }),
            version,
        )
        .await
        .expect("seed observation");
    tenant
}

/// `Patient?_has:Observation:patient:code=8867-4`, resolved and run.
async fn has_code(
    backend: &CassandraBackend,
    tenant: &helios_persistence::tenant::TenantContext,
) -> BTreeSet<String> {
    let mut query = SearchQuery::new("Patient");
    query.reverse_chains = vec![ReverseChainedParameter::terminal(
        "Observation",
        "patient",
        "code",
        SearchValue::eq("8867-4"),
    )];
    let rewritten = resolve_chains(backend, tenant, &query)
        .await
        .expect("resolve");
    ids(&backend.search(tenant, &rewritten).await.expect("search"))
}

/// C7: a `_has` whose terminal is served is answered, 200 with the patient.
#[tokio::test]
#[ignore = "token search answers 501 until 6a (#130)"]
async fn c7_a_has_with_a_served_terminal_is_answered() {
    let Some(backend) = backend_or_skip("c7_a_has_with_a_served_terminal_is_answered").await else {
        return;
    };
    let tenant = seed_observed_patient(&backend, "c7-has-served", "Patient/p1").await;
    assert_eq!(
        has_code(&backend, &tenant).await,
        BTreeSet::from(["p1".to_string()])
    );
}

/// C7: the shared resolver should follow a versioned source reference
/// (HeliosSoftware/hfs#2499); this row expects the fix.
#[tokio::test]
#[ignore = "token search answers 501 until 6a (#130); the resolver misses a versioned reference until HeliosSoftware/hfs#2499 is fixed"]
async fn c7_a_has_follows_a_versioned_source_reference() {
    let Some(backend) = backend_or_skip("c7_a_has_follows_a_versioned_source_reference").await
    else {
        return;
    };
    let tenant = seed_observed_patient(&backend, "c7-has-versioned", "Patient/p1/_history/1").await;
    assert_eq!(
        has_code(&backend, &tenant).await,
        BTreeSet::from(["p1".to_string()])
    );
}

/// C11: `_filter` is refused by name, for search and for count:
/// `UnsupportedCapability`, which REST maps to 501.
#[tokio::test]
async fn c11_filter_is_refused_as_unsupported() {
    let Some(backend) = backend_or_skip("c11_filter_is_refused_as_unsupported").await else {
        return;
    };
    let tenant = unique_tenant("c11-filter");
    let query = SearchQuery::new("Patient").with_parameter(param(
        "_filter",
        SearchParamType::String,
        "name eq smith",
    ));
    for result in [
        backend.search(&tenant, &query).await.map(|_| ()),
        backend.search_count(&tenant, &query).await.map(|_| ()),
    ] {
        assert!(
            matches!(
                result,
                Err(StorageError::Backend(
                    BackendError::UnsupportedCapability { .. }
                ))
            ),
            "501 UnsupportedCapability, not {result:?}"
        );
    }
}
