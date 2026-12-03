//! Capability matrix for backend testing.
//!
//! This module defines the [`CapabilityMatrix`] which maps backends to their
//! support levels for each capability. This drives test execution decisions.
//!
//! # This file is documentation only — it enforces nothing
//!
//! Cargo never compiles it. No test target declares `mod common;`, so this
//! entire directory is dead scaffolding (see `tests/backend_error_handling.rs`,
//! which records the same thing). Nothing here has ever been executed, which is
//! precisely why this matrix and the backends' own declarations were free to
//! drift apart until issue #369 caught it.
//!
//! The real, executed gate on what each backend advertises is
//! `tests/backend_capability_contract.rs`. Edits here are bookkeeping — do not
//! mistake them for reconciliation. Whether this matrix and the surrounding
//! harness get wired up or deleted is tracked in #306 / #361.

use std::collections::HashMap;

use helios_persistence::core::{BackendCapability, BackendKind};
use serde::{Deserialize, Serialize};

/// Support level for a capability on a specific backend.
///
/// This enum determines how tests should behave for each capability.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum SupportLevel {
    /// Fully implemented - run test and expect full compliance.
    Implemented,
    /// Partially implemented - run test but allow partial failures.
    Partial,
    /// Planned but not yet implemented - skip test.
    Planned,
    /// Not applicable to this backend - skip test.
    NotPlanned,
    /// Requires an external service (e.g., terminology server) - skip unless available.
    RequiresExternalService,
}

impl SupportLevel {
    /// Returns true if tests should be run for this support level.
    pub fn should_run(&self) -> bool {
        matches!(self, SupportLevel::Implemented | SupportLevel::Partial)
    }

    /// Returns true if partial failures should be allowed.
    pub fn allows_partial(&self) -> bool {
        matches!(self, SupportLevel::Partial)
    }

    /// Returns true if the test should be skipped.
    pub fn should_skip(&self) -> bool {
        !self.should_run()
    }
}

impl Default for SupportLevel {
    fn default() -> Self {
        SupportLevel::Planned
    }
}

impl std::fmt::Display for SupportLevel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let symbol = match self {
            SupportLevel::Implemented => "✓",
            SupportLevel::Partial => "◐",
            SupportLevel::Planned => "○",
            SupportLevel::NotPlanned => "✗",
            SupportLevel::RequiresExternalService => "†",
        };
        write!(f, "{}", symbol)
    }
}

/// Matrix mapping backends to capability support levels.
///
/// This is the source of truth for what each backend supports. Tests use this
/// to determine whether to run, skip, or expect partial results.
///
/// # Example
///
/// ```ignore
/// let matrix = CapabilityMatrix::default();
/// let level = matrix.support_level(BackendKind::Sqlite, BackendCapability::Crud);
/// assert_eq!(level, SupportLevel::Implemented);
/// ```
#[derive(Debug, Clone)]
pub struct CapabilityMatrix {
    /// Map of backend → capability → support level.
    matrix: HashMap<BackendKind, HashMap<BackendCapability, SupportLevel>>,
}

impl CapabilityMatrix {
    /// Creates a new empty capability matrix.
    pub fn new() -> Self {
        Self {
            matrix: HashMap::new(),
        }
    }

    /// Creates the default capability matrix based on the design document.
    ///
    /// This includes all known backends and their support levels as defined
    /// in the persistence layer README.  Keep this code in sync with the README!
    pub fn default() -> Self {
        let mut matrix = Self::new();

        // SQLite capabilities
        matrix.set_backend_capabilities(
            BackendKind::Sqlite,
            vec![
                (BackendCapability::Crud, SupportLevel::Implemented),
                (BackendCapability::Versioning, SupportLevel::Implemented),
                (BackendCapability::InstanceHistory, SupportLevel::Implemented),
                (BackendCapability::TypeHistory, SupportLevel::Implemented),
                (BackendCapability::SystemHistory, SupportLevel::Implemented),
                (BackendCapability::BasicSearch, SupportLevel::Implemented),
                (BackendCapability::DateSearch, SupportLevel::Implemented),
                (BackendCapability::ReferenceSearch, SupportLevel::Implemented),
                (BackendCapability::ChainedSearch, SupportLevel::Partial),
                (BackendCapability::ReverseChaining, SupportLevel::Partial),
                (BackendCapability::Include, SupportLevel::Implemented),
                (BackendCapability::Revinclude, SupportLevel::Implemented),
                (BackendCapability::FullTextSearch, SupportLevel::NotPlanned),
                (BackendCapability::TerminologySearch, SupportLevel::RequiresExternalService),
                (BackendCapability::Transactions, SupportLevel::Implemented),
                (BackendCapability::OptimisticLocking, SupportLevel::Implemented),
                (BackendCapability::CursorPagination, SupportLevel::Planned),
                (BackendCapability::OffsetPagination, SupportLevel::Implemented),
                (BackendCapability::Sorting, SupportLevel::Implemented),
                (BackendCapability::BulkExport, SupportLevel::Implemented),
                (BackendCapability::BulkSubmitIngest, SupportLevel::Implemented),
                (
                    BackendCapability::BulkSubmitRestWorker,
                    SupportLevel::Implemented,
                ),
                (BackendCapability::SharedSchema, SupportLevel::Implemented),
                (BackendCapability::SchemaPerTenant, SupportLevel::NotPlanned),
                (BackendCapability::DatabasePerTenant, SupportLevel::NotPlanned),
            ],
        );

        // PostgreSQL capabilities
        matrix.set_backend_capabilities(
            BackendKind::Postgres,
            vec![
                (BackendCapability::Crud, SupportLevel::Implemented),
                (BackendCapability::Versioning, SupportLevel::Implemented),
                (BackendCapability::InstanceHistory, SupportLevel::Implemented),
                (BackendCapability::TypeHistory, SupportLevel::Implemented),
                (BackendCapability::SystemHistory, SupportLevel::Implemented),
                (BackendCapability::BasicSearch, SupportLevel::Implemented),
                (BackendCapability::DateSearch, SupportLevel::Implemented),
                (BackendCapability::ReferenceSearch, SupportLevel::Implemented),
                (BackendCapability::ChainedSearch, SupportLevel::Partial),
                (BackendCapability::ReverseChaining, SupportLevel::Partial),
                (BackendCapability::Include, SupportLevel::Implemented),
                (BackendCapability::Revinclude, SupportLevel::Implemented),
                (BackendCapability::FullTextSearch, SupportLevel::Partial),
                (BackendCapability::TerminologySearch, SupportLevel::RequiresExternalService),
                (BackendCapability::Transactions, SupportLevel::Implemented),
                (BackendCapability::OptimisticLocking, SupportLevel::Implemented),
                (BackendCapability::CursorPagination, SupportLevel::Planned),
                (BackendCapability::OffsetPagination, SupportLevel::Implemented),
                (BackendCapability::Sorting, SupportLevel::Implemented),
                (BackendCapability::BulkExport, SupportLevel::Implemented),
                (BackendCapability::BulkSubmitIngest, SupportLevel::Implemented),
                (
                    BackendCapability::BulkSubmitRestWorker,
                    SupportLevel::Implemented,
                ),
                (BackendCapability::SharedSchema, SupportLevel::Implemented),
                // Not `Planned`: design discussion #28 chose shared-schema for
                // Postgres and declined these. See #369.
                (BackendCapability::SchemaPerTenant, SupportLevel::NotPlanned),
                (
                    BackendCapability::DatabasePerTenant,
                    SupportLevel::NotPlanned,
                ),
            ],
        );

        // MongoDB capabilities
        matrix.set_backend_capabilities(
            BackendKind::MongoDB,
            vec![
                (BackendCapability::Crud, SupportLevel::Implemented),
                (BackendCapability::Versioning, SupportLevel::Implemented),
                (BackendCapability::InstanceHistory, SupportLevel::Implemented),
                (BackendCapability::TypeHistory, SupportLevel::Implemented),
                (BackendCapability::SystemHistory, SupportLevel::Implemented),
                (BackendCapability::BasicSearch, SupportLevel::Implemented),
                (BackendCapability::DateSearch, SupportLevel::Implemented),
                (BackendCapability::ReferenceSearch, SupportLevel::Implemented),
                (BackendCapability::ChainedSearch, SupportLevel::Planned),
                (BackendCapability::ReverseChaining, SupportLevel::Planned),
                (BackendCapability::Include, SupportLevel::Planned),
                (BackendCapability::Revinclude, SupportLevel::Planned),
                (BackendCapability::FullTextSearch, SupportLevel::Planned),
                (BackendCapability::TerminologySearch, SupportLevel::Planned),
                (BackendCapability::Transactions, SupportLevel::Implemented),
                (BackendCapability::OptimisticLocking, SupportLevel::Implemented),
                (BackendCapability::CursorPagination, SupportLevel::Implemented),
                (BackendCapability::OffsetPagination, SupportLevel::Implemented),
                (BackendCapability::Sorting, SupportLevel::Implemented),
                (BackendCapability::BulkExport, SupportLevel::Planned),
                (BackendCapability::BulkSubmitIngest, SupportLevel::Implemented),
                (
                    BackendCapability::BulkSubmitRestWorker,
                    SupportLevel::Implemented,
                ),
                (BackendCapability::SharedSchema, SupportLevel::Implemented),
                (BackendCapability::SchemaPerTenant, SupportLevel::NotPlanned),
                (BackendCapability::DatabasePerTenant, SupportLevel::Planned),
            ],
        );

        // Cassandra capabilities: the design's scope, `docs/Cassandra/cassandra-discussion.md`
        // ("Scope: the Cassandra column of the capability matrix"; "Structs and enums",
        // the `BackendCapability` row). The seven of that row are `Implemented`, each
        // since the roadmap step that serves it: `SharedSchema` at Step 2, `Crud` and
        // `OptimisticLocking` at Step 3, `Versioning` at Step 4, and `BasicSearch`,
        // `DateSearch` and `CursorPagination` with Step 6's last commit; they are the
        // golden list in `tests/backend_capability_contract.rs` (ADR-aacruzgon-0037).
        // `ReverseChaining` is `Partial` (◐, below). The persistence README's Cassandra
        // column is kept by hand and is not read from here (roadmap item 8.10).
        // There is no `TokenSearch` or `UriSearch` variant; `BasicSearch` covers both. Everything else is
        // out of scope or ✗, so `NotPlanned`, including every variant listed here
        // explicitly, since `support_level` answers `Planned` for a missing one.
        matrix.set_backend_capabilities(
            BackendKind::Cassandra,
            vec![
                (BackendCapability::Crud, SupportLevel::Implemented),
                (BackendCapability::Versioning, SupportLevel::Implemented),
                (BackendCapability::InstanceHistory, SupportLevel::NotPlanned),
                (BackendCapability::TypeHistory, SupportLevel::NotPlanned),
                (BackendCapability::SystemHistory, SupportLevel::NotPlanned),
                (BackendCapability::BasicSearch, SupportLevel::Implemented),
                (BackendCapability::DateSearch, SupportLevel::Implemented),
                (BackendCapability::QuantitySearch, SupportLevel::NotPlanned),
                (BackendCapability::ReferenceSearch, SupportLevel::NotPlanned),
                (BackendCapability::ChainedSearch, SupportLevel::NotPlanned),
                // `_has` is ◐ in the design: REST's shared resolver answers it through
                // `search()` when its terminal parameter is token, date or URI, which
                // Step 6 serves (C7). The backend does not declare it, and a `_has`
                // passed to its own `search` answers 501; the README cell becomes ◐
                // at Step 8.
                (BackendCapability::ReverseChaining, SupportLevel::Partial),
                (BackendCapability::Include, SupportLevel::NotPlanned),
                (BackendCapability::Revinclude, SupportLevel::NotPlanned),
                (BackendCapability::FullTextSearch, SupportLevel::NotPlanned),
                // ✗ in the design. With `HFS_TERMINOLOGY_SERVER` set, the REST layer
                // expands `:in`, `:above` and `:below` on a token into a plain token
                // list before the backend is called; `:not-in` is always 501.
                (BackendCapability::TerminologySearch, SupportLevel::NotPlanned),
                (BackendCapability::Transactions, SupportLevel::NotPlanned),
                (BackendCapability::OptimisticLocking, SupportLevel::Implemented),
                (
                    BackendCapability::PessimisticLocking,
                    SupportLevel::NotPlanned,
                ),
                (BackendCapability::CursorPagination, SupportLevel::Implemented),
                (
                    BackendCapability::OffsetPagination,
                    SupportLevel::NotPlanned,
                ),
                (BackendCapability::Sorting, SupportLevel::NotPlanned),
                // Bulk export and bulk-submit ingest are ○ in the README but out of
                // scope for this project.
                (BackendCapability::BulkExport, SupportLevel::NotPlanned),
                (
                    BackendCapability::BulkSubmitIngest,
                    SupportLevel::NotPlanned,
                ),
                (
                    BackendCapability::BulkSubmitRestWorker,
                    SupportLevel::NotPlanned,
                ),
                (
                    BackendCapability::ConditionalCreate,
                    SupportLevel::NotPlanned,
                ),
                (
                    BackendCapability::ConditionalUpdate,
                    SupportLevel::NotPlanned,
                ),
                (
                    BackendCapability::ConditionalDelete,
                    SupportLevel::NotPlanned,
                ),
                (
                    BackendCapability::ConditionalPatch,
                    SupportLevel::NotPlanned,
                ),
                (BackendCapability::InDbSofRunner, SupportLevel::NotPlanned),
                (BackendCapability::RawSqlQuery, SupportLevel::NotPlanned),
                // One keyspace, `tenant_id` leading every partition key. The per-tenant
                // placements are `NotPlanned`, not `Planned`: the roadmap's Step 8 README
                // column is ✓ ✗ ✗ ✗, as for SQLite.
                (BackendCapability::SharedSchema, SupportLevel::Implemented),
                (BackendCapability::SchemaPerTenant, SupportLevel::NotPlanned),
                (
                    BackendCapability::DatabasePerTenant,
                    SupportLevel::NotPlanned,
                ),
            ],
        );

        // Neo4j capabilities
        matrix.set_backend_capabilities(
            BackendKind::Neo4j,
            vec![
                (BackendCapability::Crud, SupportLevel::Planned),
                (BackendCapability::Versioning, SupportLevel::Partial),
                (BackendCapability::InstanceHistory, SupportLevel::Partial),
                (BackendCapability::TypeHistory, SupportLevel::NotPlanned),
                (BackendCapability::SystemHistory, SupportLevel::NotPlanned),
                (BackendCapability::BasicSearch, SupportLevel::Planned),
                (BackendCapability::DateSearch, SupportLevel::Planned),
                (BackendCapability::ReferenceSearch, SupportLevel::Implemented),
                (BackendCapability::ChainedSearch, SupportLevel::Implemented),
                (BackendCapability::ReverseChaining, SupportLevel::Implemented),
                (BackendCapability::Include, SupportLevel::Implemented),
                (BackendCapability::Revinclude, SupportLevel::Implemented),
                (BackendCapability::FullTextSearch, SupportLevel::Partial),
                (BackendCapability::TerminologySearch, SupportLevel::Implemented),
                (BackendCapability::Transactions, SupportLevel::Planned),
                (BackendCapability::OptimisticLocking, SupportLevel::Partial),
                (BackendCapability::CursorPagination, SupportLevel::Planned),
                (BackendCapability::OffsetPagination, SupportLevel::Planned),
                (BackendCapability::Sorting, SupportLevel::Planned),
                (BackendCapability::BulkExport, SupportLevel::NotPlanned),
                (BackendCapability::SharedSchema, SupportLevel::Planned),
                (BackendCapability::SchemaPerTenant, SupportLevel::NotPlanned),
                (BackendCapability::DatabasePerTenant, SupportLevel::Planned),
            ],
        );

        // Elasticsearch capabilities
        matrix.set_backend_capabilities(
            BackendKind::Elasticsearch,
            vec![
                (BackendCapability::Crud, SupportLevel::Implemented),
                (BackendCapability::Versioning, SupportLevel::Partial),
                (BackendCapability::InstanceHistory, SupportLevel::NotPlanned),
                (BackendCapability::TypeHistory, SupportLevel::NotPlanned),
                (BackendCapability::SystemHistory, SupportLevel::NotPlanned),
                (BackendCapability::BasicSearch, SupportLevel::Implemented),
                (BackendCapability::DateSearch, SupportLevel::Implemented),
                (BackendCapability::ReferenceSearch, SupportLevel::Implemented),
                (BackendCapability::ChainedSearch, SupportLevel::NotPlanned),
                (BackendCapability::ReverseChaining, SupportLevel::NotPlanned),
                (BackendCapability::Include, SupportLevel::Implemented),
                (BackendCapability::Revinclude, SupportLevel::Implemented),
                (BackendCapability::FullTextSearch, SupportLevel::Implemented),
                (BackendCapability::TerminologySearch, SupportLevel::RequiresExternalService),
                (BackendCapability::Transactions, SupportLevel::NotPlanned),
                (BackendCapability::OptimisticLocking, SupportLevel::Implemented),
                (BackendCapability::CursorPagination, SupportLevel::Implemented),
                (BackendCapability::OffsetPagination, SupportLevel::Implemented),
                (BackendCapability::Sorting, SupportLevel::Implemented),
                (BackendCapability::BulkExport, SupportLevel::Implemented),
                (BackendCapability::SharedSchema, SupportLevel::Implemented),
                (BackendCapability::SchemaPerTenant, SupportLevel::NotPlanned),
                (BackendCapability::DatabasePerTenant, SupportLevel::Planned),
            ],
        );

        // S3 capabilities
        matrix.set_backend_capabilities(
            BackendKind::S3,
            vec![
                (BackendCapability::Crud, SupportLevel::Implemented),
                (BackendCapability::Versioning, SupportLevel::Implemented),
                (BackendCapability::InstanceHistory, SupportLevel::Implemented),
                (BackendCapability::TypeHistory, SupportLevel::Implemented),
                (BackendCapability::SystemHistory, SupportLevel::Implemented),
                (BackendCapability::BasicSearch, SupportLevel::NotPlanned),
                (BackendCapability::DateSearch, SupportLevel::NotPlanned),
                (BackendCapability::ReferenceSearch, SupportLevel::NotPlanned),
                (BackendCapability::ChainedSearch, SupportLevel::NotPlanned),
                (BackendCapability::ReverseChaining, SupportLevel::NotPlanned),
                (BackendCapability::Include, SupportLevel::NotPlanned),
                (BackendCapability::Revinclude, SupportLevel::NotPlanned),
                (BackendCapability::FullTextSearch, SupportLevel::NotPlanned),
                (BackendCapability::TerminologySearch, SupportLevel::NotPlanned),
                (BackendCapability::Transactions, SupportLevel::NotPlanned),
                (BackendCapability::OptimisticLocking, SupportLevel::Implemented),
                (BackendCapability::CursorPagination, SupportLevel::Implemented),
                (BackendCapability::OffsetPagination, SupportLevel::NotPlanned),
                (BackendCapability::Sorting, SupportLevel::NotPlanned),
                (BackendCapability::BulkExport, SupportLevel::Implemented),
                (BackendCapability::BulkSubmitIngest, SupportLevel::Implemented),
                // Also mode-dependent, on a different axis than tenancy: the
                // `$bulk-submit` job store needs somewhere cross-tenant for its
                // claim queue and poll-token index, which bucket-per-tenant
                // without a `default_system_bucket` does not have. See
                // `S3Backend::supports_bulk_submit_worker`.
                (
                    BackendCapability::BulkSubmitRestWorker,
                    SupportLevel::Implemented,
                ),
                // S3 tenancy is mode-dependent (`S3TenancyMode`): a
                // `PrefixPerTenant` instance is shared-schema, a
                // `BucketPerTenant` instance is database-per-tenant, and an
                // instance declares exactly one. This matrix is keyed by
                // `BackendKind`, so it structurally cannot express that — both
                // rows read `Implemented`, which is true of the backend and
                // false of every individual deployment. See #369 and
                // `S3Backend::declared_capabilities_for`.
                (BackendCapability::SharedSchema, SupportLevel::Implemented),
                (BackendCapability::SchemaPerTenant, SupportLevel::NotPlanned),
                (BackendCapability::DatabasePerTenant, SupportLevel::Implemented),
            ],
        );

        matrix
    }

    /// Sets capabilities for a backend.
    pub fn set_backend_capabilities(
        &mut self,
        backend: BackendKind,
        capabilities: Vec<(BackendCapability, SupportLevel)>,
    ) {
        let map = self.matrix.entry(backend).or_insert_with(HashMap::new);
        for (cap, level) in capabilities {
            map.insert(cap, level);
        }
    }

    /// Gets the support level for a capability on a backend.
    ///
    /// Returns `SupportLevel::Planned` if the combination is not explicitly set.
    pub fn support_level(&self, backend: BackendKind, capability: BackendCapability) -> SupportLevel {
        self.matrix
            .get(&backend)
            .and_then(|caps| caps.get(&capability))
            .copied()
            .unwrap_or(SupportLevel::Planned)
    }

    /// Checks if a backend supports a capability at any level that allows testing.
    pub fn can_test(&self, backend: BackendKind, capability: BackendCapability) -> bool {
        self.support_level(backend, capability).should_run()
    }

    /// Returns all capabilities that are implemented for a backend.
    pub fn implemented_capabilities(&self, backend: BackendKind) -> Vec<BackendCapability> {
        self.matrix
            .get(&backend)
            .map(|caps| {
                caps.iter()
                    .filter(|(_, level)| **level == SupportLevel::Implemented)
                    .map(|(cap, _)| *cap)
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Returns all capabilities that have any test coverage for a backend.
    pub fn testable_capabilities(&self, backend: BackendKind) -> Vec<BackendCapability> {
        self.matrix
            .get(&backend)
            .map(|caps| {
                caps.iter()
                    .filter(|(_, level)| level.should_run())
                    .map(|(cap, _)| *cap)
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Prints a summary of the capability matrix.
    pub fn print_summary(&self) {
        let all_capabilities = vec![
            BackendCapability::Crud,
            BackendCapability::Versioning,
            BackendCapability::InstanceHistory,
            BackendCapability::TypeHistory,
            BackendCapability::SystemHistory,
            BackendCapability::BasicSearch,
            BackendCapability::DateSearch,
            BackendCapability::ReferenceSearch,
            BackendCapability::ChainedSearch,
            BackendCapability::ReverseChaining,
            BackendCapability::Include,
            BackendCapability::Revinclude,
            BackendCapability::FullTextSearch,
            BackendCapability::TerminologySearch,
            BackendCapability::Transactions,
            BackendCapability::OptimisticLocking,
            BackendCapability::CursorPagination,
            BackendCapability::OffsetPagination,
            BackendCapability::Sorting,
            BackendCapability::BulkExport,
            BackendCapability::BulkSubmitIngest,
            BackendCapability::BulkSubmitRestWorker,
            BackendCapability::SharedSchema,
            BackendCapability::SchemaPerTenant,
            BackendCapability::DatabasePerTenant,
        ];

        let backends = vec![
            BackendKind::Sqlite,
            BackendKind::Postgres,
            BackendKind::MongoDB,
            BackendKind::Cassandra,
            BackendKind::Neo4j,
            BackendKind::Elasticsearch,
            BackendKind::S3,
        ];

        println!("\nCapability Matrix:");
        println!("Legend: {} Implemented, {} Partial, {} Planned, {} NotPlanned, {} RequiresExternalService\n",
            SupportLevel::Implemented,
            SupportLevel::Partial,
            SupportLevel::Planned,
            SupportLevel::NotPlanned,
            SupportLevel::RequiresExternalService,
        );

        // Header
        print!("{:<25}", "Capability");
        for backend in &backends {
            print!("{:>10}", format!("{}", backend));
        }
        println!();

        // Separator
        println!("{}", "-".repeat(25 + backends.len() * 10));

        // Rows
        for cap in &all_capabilities {
            print!("{:<25}", format!("{}", cap));
            for backend in &backends {
                let level = self.support_level(*backend, *cap);
                print!("{:>10}", format!("{}", level));
            }
            println!();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_support_level_should_run() {
        assert!(SupportLevel::Implemented.should_run());
        assert!(SupportLevel::Partial.should_run());
        assert!(!SupportLevel::Planned.should_run());
        assert!(!SupportLevel::NotPlanned.should_run());
        assert!(!SupportLevel::RequiresExternalService.should_run());
    }

    #[test]
    fn test_support_level_display() {
        assert_eq!(SupportLevel::Implemented.to_string(), "✓");
        assert_eq!(SupportLevel::Partial.to_string(), "◐");
        assert_eq!(SupportLevel::Planned.to_string(), "○");
        assert_eq!(SupportLevel::NotPlanned.to_string(), "✗");
        assert_eq!(SupportLevel::RequiresExternalService.to_string(), "†");
    }

    #[test]
    fn test_default_matrix() {
        let matrix = CapabilityMatrix::default();

        // SQLite should have CRUD implemented
        assert_eq!(
            matrix.support_level(BackendKind::Sqlite, BackendCapability::Crud),
            SupportLevel::Implemented
        );

        // SQLite should not have full-text search
        assert_eq!(
            matrix.support_level(BackendKind::Sqlite, BackendCapability::FullTextSearch),
            SupportLevel::NotPlanned
        );

        // Neo4j should have chained search
        assert_eq!(
            matrix.support_level(BackendKind::Neo4j, BackendCapability::ChainedSearch),
            SupportLevel::Implemented
        );
    }

    #[test]
    fn test_implemented_capabilities() {
        let matrix = CapabilityMatrix::default();
        let sqlite_caps = matrix.implemented_capabilities(BackendKind::Sqlite);

        assert!(sqlite_caps.contains(&BackendCapability::Crud));
        assert!(sqlite_caps.contains(&BackendCapability::Transactions));
        assert!(!sqlite_caps.contains(&BackendCapability::FullTextSearch));
    }

    #[test]
    fn test_testable_capabilities() {
        let matrix = CapabilityMatrix::default();
        let sqlite_caps = matrix.testable_capabilities(BackendKind::Sqlite);

        // Should include implemented
        assert!(sqlite_caps.contains(&BackendCapability::Crud));
        // Should include partial
        assert!(sqlite_caps.contains(&BackendCapability::ChainedSearch));
        // Should not include not planned
        assert!(!sqlite_caps.contains(&BackendCapability::FullTextSearch));
    }

    #[test]
    fn test_can_test() {
        let matrix = CapabilityMatrix::default();

        assert!(matrix.can_test(BackendKind::Sqlite, BackendCapability::Crud));
        assert!(!matrix.can_test(BackendKind::Sqlite, BackendCapability::FullTextSearch));
    }
}
