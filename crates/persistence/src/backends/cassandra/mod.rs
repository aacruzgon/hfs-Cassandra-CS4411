//! Apache Cassandra backend (`cassandra` feature).
//!
//! A standalone primary over the ten tables of
//! `docs/Cassandra/schema/schema.cql`, through the `cdrs-tokio` 10 driver. The
//! design is `docs/Cassandra/cassandra-discussion.md`; the order the work
//! lands in is `docs/Cassandra/development-roadmap.md`.
//!
//! # Status: Steps 3 to 5, Step 6's search and Step 7's hooks are merged
//!
//! The backend implements every trait the server's bound requires (the twelve
//! of `helios_rest::create_app`), plus [`Backend`](crate::core::Backend) and
//! [`SearchCapabilityProvider`](crate::core::SearchCapabilityProvider). Real
//! so far: the connection, the health and schema checks, the capability
//! declaration, the per-tenant search-parameter registries, the shared write
//! engine every compare-and-swap goes through (`write.rs`,
//! ADR-aacruzgon-0050), and, through it, `create`, `update`, `delete`,
//! `delete_versioned` and `create_or_update`; `read`, `count`, `exists`,
//! `read_batch`, `vread`, `list_versions` and `delete_with_match`;
//! `update_with_match` and `current_version` (`versions.rs`); and the
//! stored-SearchParameter overlay. `create_many` works through the trait
//! default's logic, on `create`. Three more `ResourceStorage` defaults are
//! overridden because they are wrong for a networked store
//! (`cassandra-discussion.md`, "Defaults we must override"; `storage.rs`):
//! `is_cluster_shared` answers `true`, `readiness_check` goes through
//! `health_check`, and `bulk_write_concurrency` is 8.
//!
//! Every write also maintains the index tables: the key set a version writes
//! (`index_keys.rs`) goes out in batches after the version row (`write.rs`,
//! `batch.rs`). The sweeper (`sweeper.rs`) finishes the intents a write leaves
//! behind, after a crash, a failure or a timeout. Repair on read (`repair.rs`)
//! lets a search fix the index rows it finds stale. The consistency check
//! (`consistency.rs`, tests only) compares every index table with a fresh
//! extraction.
//!
//! `search` and `search_count` (`search.rs` and `search/`) serve `_id`,
//! `_lastUpdated`, the unfiltered type search, and token, date and URI
//! parameters, with cursor paging.
//!
//! What refuses, with
//! [`BackendError::UnsupportedCapability`](crate::error::BackendError), which
//! the REST layer answers with 501: in `search` and `search_count`, `_filter`,
//! `_contained=true|both`, and a query with `_has` or `_list` from a direct
//! caller (over HTTP, REST resolves `_list`, `_in` (from R5) and `_has` into an
//! `_id` filter first, so they reach `search` only from a direct caller; for
//! `_has` because `supports_native_reverse_chains` stays `false`); `_text` and
//! `_content` with `SearchError::TextSearchNotAvailable`; and `_include` and
//! `_revinclude` with `SearchError::IncludeNotSupported`. A parameter of
//! another type, any modifier, `_offset`, and a `_sort` other than the native
//! order are refused with 400 (`validate` in `search.rs`;
//! `search_param_registry` is real). A page, or a filtered `_count=0` or
//! `_summary=count`, that point-reads more than
//! `HFS_CASSANDRA_SEARCH_MAX_CANDIDATES` candidates answers 422
//! `TooManyResults`, as does an `_id` list longer than the cap (a `_total`
//! count past the cap is left out instead, and the page served), a cursor
//! `search` did not mint 400 `InvalidCursor`, and a chain 400 at its reference
//! hop; `docs/Cassandra/schema/coverage.md` sections 5 and 6 list them all. The
//! traits in `stubs.rs` refuse for good, since none is planned: conditional
//! operations, `_include` and `_revinclude`, history, and bulk export; a
//! transaction Bundle is refused with `TransactionError::AtomicityUnsupported`
//! instead. All `VersionedStorage` methods are overridden. Among the
//! `ResourceStorage` defaults, `count_by_types` and `tenant_has_resources`
//! count through `count`, `count_by_day` and `list_tenants` answer empty, and
//! the tenant-registry writes refuse. `update` merges the current version's
//! tags and security labels (HeliosSoftware/hfs#2562), and `update_verbatim`,
//! which `$meta-delete` calls, stores the body as given (`update.rs`,
//! ADR-aacruzgon-0115).
//!
//! `/metadata` reads the declaration. `declared_capabilities()`
//! (`backend.rs`) names `BasicSearch`, `DateSearch` and `CursorPagination`.
//! `BasicSearch` turns `supports_search` on, so the CapabilityStatement lists
//! `search-type` and the parameters `serves_search_param` (`search.rs`)
//! answers `true` for, and Patient `$everything` (ADR-aacruzgon-0113); no REST
//! code reads the other two (ADR-aacruzgon-0104). `InstanceHistory` is not
//! declared, so `supports_history` is `false` and no history interaction is
//! listed.
//!
//! Roadmap row 6.5 groups live entries in `resources_by_type` by tenant and
//! resource type (`tenant_discovery.rs`). The grouped counts support
//! `count_by_tenant` and live-resource discovery for the Tenants UI and console
//! metrics.
//!
//! Besides the roadmap's other open rows, what comes next is Step 8: the
//! benchmarks, the failure tests on the single node and the three-node
//! cluster, the demo, and the Inferno and US Core runs (rows 8.1 to 8.12).
//!
//! [`CassandraBackend::cas_stats`] and [`CassandraBackend::statement_counts`]
//! count the engine's outcomes and the statements sent, for the CI reports.
//!
//! # What the backend assumes
//!
//! - The keyspace and tables already exist. The backend never applies the
//!   schema; [`Backend::initialize`](crate::core::Backend::initialize) only
//!   checks that the ten tables are there (P6, ADR-aacruzgon-0027).
//! - Every statement sets its consistency explicitly: `LOCAL_QUORUM` for
//!   reads and writes, `LOCAL_SERIAL` for the Paxos phase of a
//!   compare-and-swap. A compare-and-swap is never re-sent by the driver
//!   (ADR-aacruzgon-0024). See `session.rs`.
//! - Requests go to the replicas in one data centre, `local_dc` in
//!   [`CassandraConfig`], `helios-dc1` by default (ADR-aacruzgon-0003).
//!
//! # Example
//!
//! ```no_run
//! use helios_persistence::backends::cassandra::{CassandraBackend, CassandraConfig};
//! use helios_persistence::core::Backend;
//!
//! # async fn example() -> Result<(), Box<dyn std::error::Error>> {
//! let config = CassandraConfig::from_env()?;
//! let backend = CassandraBackend::connect(config).await?;
//! backend.initialize().await?; // fails unless the ten tables exist
//! # Ok(())
//! # }
//! ```

mod backend;
mod batch;
#[cfg(test)]
mod checkpoint;
mod config;
#[cfg(test)]
mod consistency;
#[cfg(test)]
mod crash_tests;
mod delete;
mod errors;
mod index_keys;
mod read;
mod repair;
mod schema;
mod search;
mod session;
mod stats;
mod storage;
mod stubs;
mod sweeper;
mod tenant_discovery;
#[cfg(test)]
mod test_support;
mod update;
mod upsert;
mod versions;
mod write;

pub use backend::{CassandraBackend, CassandraConnection, StoredSearchParameterReload};
pub use config::{
    CassandraConfig, CassandraConfigError, DEFAULT_CONNECT_TIMEOUT_MS, DEFAULT_CONTACT_POINT,
    DEFAULT_KEYSPACE, DEFAULT_LOCAL_DC, DEFAULT_POOL_SIZE, DEFAULT_REQUEST_TIMEOUT_MS,
    DEFAULT_SWEEPER_GRACE_MS, DEFAULT_SWEEPER_POLL_INTERVAL_MS,
};
pub use schema::TABLES;
pub use session::StatementCounts;
pub use stats::{CasStats, RepairStats};
pub use sweeper::SweeperStats;
#[doc(hidden)]
pub use sweeper::{SweepError, SweepOptions, SweepReport, SweepScope};
