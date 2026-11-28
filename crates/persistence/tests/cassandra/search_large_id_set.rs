//! Roadmap row 6.4 (#128): `search/large_id_set_suite.rs::
//! large_id_set_search_count_cursor_not_and_tenant`, up to its `:not` block,
//! as a copy that runs on the Cassandra node.
//!
//! Upstream's test searches one `_id` parameter of 70,003 values (70,000
//! absent ids and 3 hits), the size application-side chain resolution
//! produces, and expects a count, two pages joined by a cursor, and the same
//! in a second tenant. On Cassandra each value is one R1 point read, so each
//! page and each count reads 70,003 candidates, under the 100,000 cap
//! (ADR-anastasiabryz-0002). The changes:
//!
//! - **Fresh tenants.** Upstream's second tenant is `{tenant}-other`, which
//!   would take a `test-` tenant past the 64-byte bound
//!   (`tenant::MAX_TENANT_ID_LEN`), so it is a second fresh tenant
//!   ([`unique_tenant`]), and both follow ADR-aacruzgon-0020's rule 2.
//! - **[`test_fhir_version`]** in place of `FhirVersion::default()`
//!   (ADR-aacruzgon-0065).
//! - **The `:not` block is replaced.** Upstream then searches
//!   `_id:not=<the same 70,003>`. Cassandra refuses every modifier with 400
//!   `UnsupportedModifier` (#128, row 6.1; search.html#modifiers: a server
//!   "SHALL reject any search request that contains … a modifier that the
//!   server does not support"), so this copy asserts that, for the search
//!   and for the count.
//!
//! [`parity`] pins upstream's file, so a change there fails until this copy
//! follows it.
//!
//! **Not compiled in CI yet:** `tests/cassandra_tests.rs` (Sara's file) has no
//! `#[path] mod` line for this file, which has been asked of her.

use std::collections::BTreeSet;

use serde_json::json;

use helios_persistence::backends::cassandra::CassandraBackend;
use helios_persistence::core::{ResourceStorage, SearchProvider};
use helios_persistence::error::{SearchError, StorageError};
use helios_persistence::types::{
    SearchModifier, SearchParamType, SearchParameter, SearchQuery, SearchValue,
};

use crate::cassandra_node::{test_fhir_version, unique_tenant};

fn result_ids(result: &helios_persistence::core::SearchResult) -> BTreeSet<String> {
    result
        .resources
        .items
        .iter()
        .map(|resource| resource.id().to_string())
        .collect()
}

/// Upstream's query: 70,000 absent ids and 3 hits, two to a page.
fn large_query(modifier: Option<SearchModifier>) -> SearchQuery {
    let mut values: Vec<SearchValue> = (0..70_000)
        .map(|i| SearchValue::eq(format!("absent-{i}")))
        .collect();
    values.extend(["hit-0", "hit-1", "hit-2"].map(SearchValue::eq));
    SearchQuery::new("Patient")
        .with_parameter(SearchParameter {
            name: "_id".to_string(),
            param_type: SearchParamType::Token,
            modifier,
            values,
            ..Default::default()
        })
        .with_count(2)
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

#[tokio::test]
async fn large_id_set_search_count_cursor_not_and_tenant() {
    let Some(backend) = backend_or_skip("large_id_set_search_count_cursor_not_and_tenant").await
    else {
        return;
    };
    let tenant = unique_tenant("large-ids");
    let other = unique_tenant("large-ids-other");
    let version = test_fhir_version();
    for id in ["hit-0", "hit-1", "hit-2", "outside"] {
        backend
            .create_or_update(
                &tenant,
                "Patient",
                id,
                json!({"resourceType": "Patient", "id": id}),
                version,
            )
            .await
            .unwrap();
    }
    backend
        .create_or_update(
            &other,
            "Patient",
            "hit-0",
            json!({"resourceType": "Patient", "id": "hit-0"}),
            version,
        )
        .await
        .unwrap();

    let query = large_query(None);
    assert_eq!(backend.search_count(&tenant, &query).await.unwrap(), 3);
    let first = backend.search(&tenant, &query).await.unwrap();
    assert_eq!(first.resources.items.len(), 2);
    let cursor = first.next_cursor().expect("first page has a cursor");
    let second = backend
        .search(&tenant, &query.clone().with_cursor(cursor.clone()))
        .await
        .unwrap();
    let mut ids = result_ids(&first);
    ids.extend(result_ids(&second));
    assert_eq!(
        ids,
        BTreeSet::from(["hit-0", "hit-1", "hit-2"].map(str::to_string))
    );
    assert_eq!(backend.search_count(&other, &query).await.unwrap(), 1);
    assert_eq!(
        result_ids(&backend.search(&other, &query).await.unwrap()),
        BTreeSet::from(["hit-0".to_string()]),
    );

    // In place of upstream's `:not` block: Cassandra refuses the modifier.
    let excluded = large_query(Some(SearchModifier::Not));
    let refused =
        |result: &str| format!("_id:not is 400 UnsupportedModifier (#128, row 6.1), not {result}");
    match backend.search(&tenant, &excluded).await {
        Err(StorageError::Search(SearchError::UnsupportedModifier { .. })) => {}
        other => panic!("{}", refused(&format!("{other:?}"))),
    }
    match backend.search_count(&tenant, &excluded).await {
        Err(StorageError::Search(SearchError::UnsupportedModifier { .. })) => {}
        other => panic!("{}", refused(&format!("{other:?}"))),
    }
}

pub mod parity {
    use std::path::Path;

    /// Upstream's file as a 64-bit FNV-1a hash of its text with `\r\n` read
    /// as `\n` (the same hash as `search_paging.rs`'s). A changed file fails
    /// here until this copy follows it: bring the change into the test above
    /// (or check the scope still holds), then update the hash. Baseline:
    /// `main` at `8fc87ca50`.
    const UPSTREAM_CONTENT: u64 = 0xd10d_d687_a0c1_f7cd;

    fn fnv1a(text: &str) -> u64 {
        text.replace("\r\n", "\n")
            .bytes()
            .fold(0xcbf2_9ce4_8422_2325, |hash, byte| {
                (hash ^ u64::from(byte)).wrapping_mul(0x0000_0100_0000_01b3)
            })
    }

    #[test]
    fn upstreams_file_is_the_one_the_copy_follows() {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/search/large_id_set_suite.rs");
        let text = std::fs::read_to_string(&path)
            .unwrap_or_else(|e| panic!("cannot read {}: {e}", path.display()));
        assert_eq!(
            fnv1a(&text),
            UPSTREAM_CONTENT,
            "tests/search/large_id_set_suite.rs changed: bring the change into \
             search_large_id_set.rs's test, then update UPSTREAM_CONTENT"
        );
    }
}
