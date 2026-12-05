//! Step 6's shared search suites on the Cassandra node (#128, the exit
//! criterion: "`search/total_mode_suite.rs` pass[es]").
//!
//! Each test runs one backend-agnostic suite from `tests/search/` on the test
//! node, under a fresh `test-` tenant (ADR-aacruzgon-0020, rule 2).
//! `total_mode_suite.rs` is `#[path]`-included into `tests/cassandra_tests.rs`
//! the way `versioned_write_race_suite.rs` is, and `meta_params_suite.rs` into
//! this file (below). A test skips when there is no node, as every Cassandra
//! test does.
//!
//! - `total_mode_suite.rs`: `_total` is reported only when `_total` asks for
//!   it (`accurate` or `estimate`), never otherwise, and paging does not
//!   depend on it (search.html#total).
//! - `meta_params_suite.rs`: `_source`, `_profile`, `_tag` and `_security`
//!   each match the resource carrying the value and nothing else
//!   (search.html#all). Runs since URI search, #166 (`f97573dc5`).
//!
//! No test here gates on `BasicSearch`, `DateSearch` or `CursorPagination`,
//! which Step 6's last commit declares (ADR-aacruzgon-0104).
//!
//! `tests/cassandra_tests.rs` includes this file and `total_mode_suite.rs` by
//! `#[path]`, so CI's `Cassandra schema (single node)` job runs them. This
//! file includes `meta_params_suite.rs` itself, below.

#![cfg(feature = "R4")]

use helios_persistence::backends::cassandra::CassandraBackend;

use crate::cassandra_node::{unique_tenant, unique_tenant_id};

/// Upstream's suite, unchanged. Included here rather than by a line in
/// `tests/cassandra_tests.rs`, so this file builds on its own. The path is
/// relative to this file's directory, as this is a file module, not an
/// inline one.
#[path = "../search/meta_params_suite.rs"]
mod meta_params_suite;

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

/// `meta_params_suite.rs`, run whole: `_source` and `_profile` (URI, 6c) and
/// `_tag` and `_security` (token, 6a), a hit and a miss each, after an
/// unfiltered positive control.
///
/// The roadmap's exit criterion for Step 6 (`development-roadmap.md:509`)
/// and row 6.4 (`:99`) send the suite's token cases to 6a and its URI cases
/// to 6c (ADR-anastasiabryz-0016), and the suite table (`:608`) says it runs
/// on Cassandra. Its one function covers all four parameters, so it passes
/// only as a whole; this test runs it unchanged rather than split. 6a's copy
/// of the token half is `search_token.rs`; 6c's copy of the URI half is
/// `search_uri.rs` (`cassandra_source_and_profile_match_only_their_carrier`).
///
/// It runs since URI search, #166 (`f97573dc5`).
#[tokio::test]
async fn cassandra_meta_parameters_match_only_their_carrier() {
    let Some(backend) = backend_or_skip("cassandra_meta_parameters_match_only_their_carrier").await
    else {
        return;
    };
    meta_params_suite::meta_parameters_match_only_their_carrier(
        &backend,
        &unique_tenant("meta-params"),
    )
    .await;
}
