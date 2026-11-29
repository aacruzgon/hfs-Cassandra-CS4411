//! Step 6's shared search suites on the Cassandra node (#128, the exit
//! criterion: "`search/total_mode_suite.rs` pass[es]").
//!
//! Each test runs one backend-agnostic suite from `tests/search/` on the test
//! node, under a fresh `test-` tenant (ADR-aacruzgon-0020, rule 2). The suites
//! are `#[path]`-included into `tests/cassandra_tests.rs` the way
//! `versioned_write_race_suite.rs` is, and a test skips when there is no node,
//! as every Cassandra test does.
//!
//! - `total_mode_suite.rs`: `_total` is reported only when `_total` asks for
//!   it (`accurate` or `estimate`), never otherwise, and paging does not
//!   depend on it (search.html#total).
//!
//! No test here gates on `BasicSearch`, `DateSearch` or `CursorPagination`,
//! which Step 6's last commit declares (ADR-aacruzgon-0104).
//!
//! **Not compiled in CI yet:** `tests/cassandra_tests.rs` (Sara's file) has no
//! `#[path] mod` line for this file or for the suites it calls, which has been
//! asked of her, so CI neither builds nor runs it until then.

#![cfg(feature = "R4")]

use helios_persistence::backends::cassandra::CassandraBackend;

use crate::cassandra_node::unique_tenant_id;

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

/// `total_mode_suite.rs`: a total only for `_total=accurate` or `estimate`,
/// none for no `_total` or `_total=none`, a next page without a total, and a
/// total of 0 for a type never stored.
#[tokio::test]
async fn cassandra_total_is_reported_only_when_requested() {
    let Some(backend) = backend_or_skip("cassandra_total_is_reported_only_when_requested").await
    else {
        return;
    };
    crate::total_mode_suite::total_is_reported_only_when_requested(
        &backend,
        unique_tenant_id("total-mode").as_str(),
    )
    .await;
}
