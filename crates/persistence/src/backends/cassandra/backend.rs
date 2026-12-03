//! [`CassandraBackend`]: construction, the search-parameter registries and
//! the [`Backend`] implementation.

use std::collections::{BTreeSet, HashMap};
use std::fmt;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use async_trait::async_trait;
use cdrs_tokio::types::IntoRustByName;
use cdrs_tokio::types::rows::Row;
use cdrs_tokio::types::value::Value;
use futures::stream::{self, StreamExt};
use parking_lot::RwLock;

use super::config::CassandraConfig;
use super::errors::{BACKEND_NAME, is_too_many_tombstones, map_driver_error};
use super::schema;
use super::session::{CassandraSession, DriverError, PAGE_SIZE, StatementCounts, StatementKind};
use super::stats::{CasCounters, CasStats, RepairCounters, RepairStats};
use crate::core::{Backend, BackendCapability, BackendKind};
use crate::error::{BackendError, ResourceError, StorageError, StorageResult};
use crate::search::{
    SearchParameterDefinition, SearchParameterLoader, SearchParameterRegistry,
    TenantSearchRegistries,
};

/// The cheap health probe: one row of the coordinator's own `system.local`.
const HEALTH_CHECK: &str = "SELECT release_version FROM system.local";

/// Every SearchParameter id a tenant has stored, from its `resources_by_type`
/// partition, which every write keeps up to date (write.rs, X1).
const SELECT_STORED_SEARCH_PARAMETER_IDS: &str =
    "SELECT id FROM resources_by_type WHERE tenant_id = ? AND resource_type = ?";

/// Every partition key of `resources_by_type`, so every tenant that has
/// stored a resource of a type. `DISTINCT` on the whole partition key is a
/// key-range read that needs no `ALLOW FILTERING` (Cassandra 5.0
/// `SelectStatement.java`, `validateDistinctSelection`: a key range must
/// select every partition key column) and reads one row per partition
/// (`DataLimits.DISTINCT_NONE`). The `resource_type` filter is applied here,
/// because a key range cannot restrict half of a composite partition key.
const SELECT_TENANT_TYPES: &str = "SELECT DISTINCT tenant_id, resource_type FROM resources_by_type";

/// Every partition key of `resources`, read only when a read of
/// `resources_by_type` is refused for reading too many tombstones: the scan of
/// [`SELECT_TENANT_TYPES`] (issue #74) or a tenant's
/// [`SELECT_STORED_SEARCH_PARAMETER_IDS`] (issue #79), which reads the whole
/// partition, so updates count as much as deletes. It has one row per
/// resource, so it costs far more than either, but `resources` never holds a
/// tombstone (`schema.cql`, walkthrough G39), so nothing can stop it the same
/// way. It also lists soft-deleted SearchParameters, and so a tenant whose
/// SearchParameters are all deleted; the point reads of the reload drop them.
pub(super) const SELECT_RESOURCE_KEYS: &str =
    "SELECT DISTINCT tenant_id, resource_type, id FROM resources";

/// How many SearchParameter reads a reload runs at once.
const STORED_SEARCH_PARAMETER_READS: usize = 16;

/// Which stored SearchParameter is in force when two of a tenant's carry the
/// same `url`: the newest `last_updated`, then the higher `id`. Two stored
/// resources cannot share both, so the choice never depends on the order the
/// reads finish in.
type Precedence = (chrono::DateTime<chrono::Utc>, String);

/// One stored, `active` SearchParameter in the overlay.
#[derive(Clone)]
struct StoredDefinition {
    definition: SearchParameterDefinition,
    /// The stored resource's `last_updated` and `id` ([`Precedence`]). The
    /// `last_updated` is also the version it holds: a resource's versions
    /// have strictly increasing `last_updated` (ADR-aacruzgon-0016), so of
    /// two definitions of one id the later one is the newer version.
    precedence: Precedence,
    /// The [`CassandraBackend::note_seq`] value when this process stored it,
    /// or, for a definition a follow put in, the value taken before the read
    /// it follows ([`CassandraBackend::search_parameter_read_stamp`]); 0 when
    /// a reload read it. A reload keeps the definitions noted after it began
    /// (see [`CassandraBackend::load_stored_search_parameters`]), and a
    /// definition noted at or before a merged reload began is refused
    /// ([`TenantOverlay::reloaded_since`], ADR-aacruzgon-0099).
    noted_at: u64,
}

impl StoredDefinition {
    fn id(&self) -> &str {
        &self.precedence.1
    }

    fn last_updated(&self) -> chrono::DateTime<chrono::Utc> {
        self.precedence.0
    }
}

/// A stored SearchParameter this process deleted, or updated to a body the
/// overlay does not hold (not `active`, or a `url` the shared base has), at
/// `at` (Step 3 plan D9).
#[derive(Clone, Debug, PartialEq, Eq)]
struct Removal {
    id: String,
    /// The `last_updated` of the write that removed it. A definition of the
    /// same id with a `last_updated` at or before it is an older version, so
    /// it is not in force, whoever read it and whenever its note arrives: a
    /// reload that read before the removal, or a slow write's late note. A
    /// resource's versions have strictly increasing `last_updated`
    /// (ADR-aacruzgon-0016), so this orders a removal against any version of
    /// its id exactly, also one another instance wrote. The removal is kept
    /// until a newer version of the id replaces it (a revive, or an update
    /// back to a body the overlay holds), whether this process notes it or a
    /// reload reads it.
    at: chrono::DateTime<chrono::Utc>,
}

/// One tenant's overlay (Step 3 plan D9, option a′): every stored, `active`
/// SearchParameter the overlay holds, **one entry per id and every one kept
/// whatever its `url`**, and the removals a reload has to honour. Of the
/// definitions sharing a `url`, the one with the highest [`Precedence`] is in
/// force; [`Self::in_force`] picks it each time the registry is built, so
/// removing the one in force brings the next one back instead of losing it.
#[derive(Clone, Default)]
struct TenantOverlay {
    defs: Vec<StoredDefinition>,
    removals: Vec<Removal>,
    /// The latest `since` of a reload merged into this overlay (`None`
    /// before the first): the [`CassandraBackend::note_seq`] value it took
    /// before its id scan. A definition noted at or before it comes from a
    /// read that began before that reload, so it is refused ([`Self::put`])
    /// unless that reload read its id at an older version
    /// ([`Self::reload_read`]). That reload says nothing of an id it did not
    /// list (a delete removes the id's `resources_by_type` row), so this is
    /// the only thing that keeps a follow of an older read from putting a
    /// deleted SearchParameter back (ADR-aacruzgon-0099). Kept when the
    /// overlay holds nothing else, for a tenant whose SearchParameters are
    /// all gone.
    reloaded_since: Option<u64>,
    /// Each id the reload at [`Self::reloaded_since`] read, at the
    /// `last_updated` it read: a definition it holds, or a row it recorded
    /// as a removal (not `active`, a body the overlay does not take, or a
    /// delete marker). A follow noted at or before that reload's `since`
    /// whose version is newer than the one the reload read of its id was
    /// read after the reload read it, so it is not held back
    /// (ADR-aacruzgon-0099, audit F1).
    reload_read: Vec<(String, chrono::DateTime<chrono::Utc>)>,
}

impl TenantOverlay {
    /// The definitions in force: for each `url`, the one with the highest
    /// [`Precedence`], in the order they were added. The registry is built
    /// from these (`TenantSearchRegistries::build_and_cache` keeps the first
    /// definition of a `url` it is given).
    fn in_force(&self) -> Vec<&StoredDefinition> {
        self.defs
            .iter()
            .filter(|candidate| {
                !self.defs.iter().any(|other| {
                    other.definition.url == candidate.definition.url
                        && other.precedence > candidate.precedence
                })
            })
            .collect()
    }

    /// What the registry is built from: each in-force definition's `url` and
    /// [`Precedence`]. Two overlays with the same list build the same
    /// registry.
    fn in_force_keys(&self) -> Vec<(String, Precedence)> {
        self.in_force()
            .into_iter()
            .map(|d| (d.definition.url.clone(), d.precedence.clone()))
            .collect()
    }

    /// Whether a removal holds back `definition`: one of the same id, at or
    /// after its `last_updated`.
    fn removed(&self, definition: &StoredDefinition) -> bool {
        self.removals
            .iter()
            .any(|r| r.id == definition.id() && r.at >= definition.last_updated())
    }

    /// Whether the reload at [`Self::reloaded_since`] read `definition`'s
    /// id at an older version than `definition`'s ([`Self::reload_read`]).
    fn reload_read_older(&self, definition: &StoredDefinition) -> bool {
        self.reload_read
            .iter()
            .any(|(id, at)| id == definition.id() && *at < definition.last_updated())
    }

    /// Puts `candidate` in as its id's definition, replacing an older version
    /// of the same id. A candidate older than the id's definition, or than a
    /// removal of the id, is refused, and so is one noted at or before a
    /// merged reload began ([`Self::reloaded_since`]), unless that reload
    /// read the id at an older version than the candidate's: this process's
    /// own writes are noted when they are put, after any reload already
    /// merged, so only a follow of a read that began before that reload is
    /// held back, and only when the reload did not see its id, or saw it at
    /// the candidate's version or later. Returns whether the definitions in
    /// force changed, which is when the registry must be rebuilt.
    fn put(&mut self, candidate: StoredDefinition) -> bool {
        if (self
            .reloaded_since
            .is_some_and(|since| candidate.noted_at <= since)
            && !self.reload_read_older(&candidate))
            || self.removed(&candidate)
            || self
                .defs
                .iter()
                .any(|d| d.id() == candidate.id() && d.last_updated() > candidate.last_updated())
        {
            return false;
        }
        let before = self.in_force_keys();
        let (id, at) = (candidate.id().to_string(), candidate.last_updated());
        self.defs.retain(|d| d.id() != id);
        // A removal older than this version is superseded by it.
        self.removals.retain(|r| !(r.id == id && r.at < at));
        self.defs.push(candidate);
        self.in_force_keys() != before
    }

    /// Removes `id`'s definition, unless it is a version newer than `at`, and
    /// records the removal (the newest `at` per id).
    fn remove(&mut self, id: &str, at: chrono::DateTime<chrono::Utc>) {
        self.defs
            .retain(|d| !(d.id() == id && d.last_updated() <= at));
        match self.removals.iter_mut().find(|r| r.id == id) {
            Some(removal) => removal.at = removal.at.max(at),
            None => self.removals.push(Removal {
                id: id.to_string(),
                at,
            }),
        }
    }

    /// Replaces the definitions with what a reload read, given that it began
    /// at `since`:
    /// - each id the reload read but the overlay does not hold (`removed`: a
    ///   row not `active`, or one whose body the overlay does not take (a
    ///   base `url`, or one the loader cannot parse), at its `last_updated`,
    ///   or a delete marker the reload read because the
    ///   delete landed between its id scan and its read) is recorded as a
    ///   removal, so an older read of it, such as a replay's that began
    ///   before the change (SW19), is refused later as one of this process's
    ///   own removals is. A delete before the scan leaves no
    ///   `resources_by_type` row to list, so it is not recorded; a replay's
    ///   read of it that began before the reload is held back by `since`
    ///   instead (the last two items, ADR-aacruzgon-0099);
    /// - a definition read is dropped if a removal holds it back (it was read
    ///   before the delete or the update that removed it);
    /// - a removal is forgotten only when the reload read a newer version of
    ///   its id (another instance revived it);
    /// - a definition noted after `since` is kept, unless the reload read a
    ///   newer version of the same id, or a removal holds it back. A follow's
    ///   definition is noted when its read began, so one whose read began
    ///   before this reload is dropped, however late it was put, unless the
    ///   reload read its id at an older version: the follow's read then came
    ///   after the reload's read of that id (versions have strictly
    ///   increasing `last_updated`), so it is the newer of the two;
    /// - `since` becomes [`Self::reloaded_since`] (the later of the two), and
    ///   when it is this reload's, what it read becomes
    ///   [`Self::reload_read`], so a follow of a read that began before this
    ///   reload, put after it merged, is held back by the same rule.
    ///
    /// Returns how many definitions the overlay holds, in force or not.
    fn merge_reload(
        &mut self,
        read: Vec<StoredDefinition>,
        removed: Vec<(String, chrono::DateTime<chrono::Utc>)>,
        since: u64,
    ) -> usize {
        // What this reload read of each id, live or as a removal.
        let read_now: Vec<(String, chrono::DateTime<chrono::Utc>)> = read
            .iter()
            .map(|d| (d.id().to_string(), d.last_updated()))
            .chain(removed.iter().cloned())
            .collect();
        let read_older = |d: &StoredDefinition| {
            read_now
                .iter()
                .any(|(id, at)| id == d.id() && *at < d.last_updated())
        };
        for (id, at) in removed {
            match self.removals.iter_mut().find(|r| r.id == id) {
                Some(removal) => removal.at = removal.at.max(at),
                None => self.removals.push(Removal { id, at }),
            }
        }
        let mut merged: Vec<StoredDefinition> =
            read.into_iter().filter(|d| !self.removed(d)).collect();
        self.removals.retain(|r| {
            !merged
                .iter()
                .any(|d| d.id() == r.id && d.last_updated() > r.at)
        });
        for noted in self
            .defs
            .iter()
            .filter(|d| (d.noted_at > since || read_older(d)) && !self.removed(d))
        {
            match merged.iter().position(|m| m.id() == noted.id()) {
                Some(at) if merged[at].last_updated() > noted.last_updated() => {}
                Some(at) => merged[at] = noted.clone(),
                None => merged.push(noted.clone()),
            }
        }
        self.defs = merged;
        if self.reloaded_since.is_none_or(|was| since >= was) {
            self.reloaded_since = Some(since);
            self.reload_read = read_now;
        }
        self.defs.len()
    }

    /// Whether the overlay holds nothing at all, so its entry can go: no
    /// definition, no removal, and no merged reload to order a follow against.
    fn is_empty(&self) -> bool {
        self.defs.is_empty() && self.removals.is_empty() && self.reloaded_since.is_none()
    }
}

/// Each tenant's stored-SearchParameter overlay, read by the registry
/// loader. A map lookup cannot fail, so the loader always reports success.
type StoredByTenant = Arc<RwLock<HashMap<String, TenantOverlay>>>;

/// What a reload of one tenant read, before it is merged
/// ([`TenantOverlay::merge_reload`]).
struct ReloadRead {
    /// The definitions read that the overlay holds.
    loaded: Vec<StoredDefinition>,
    /// The ids read that the overlay does not hold, each at the
    /// `last_updated` read.
    removed: Vec<(String, chrono::DateTime<chrono::Utc>)>,
    /// The [`CassandraBackend::note_seq`] value taken before the id scan.
    since: u64,
}

/// What [`CassandraBackend::load_all_stored_search_parameters`] loaded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StoredSearchParameterReload {
    /// Tenants reloaded: those with a stored SearchParameter, plus those
    /// whose overlay held a definition.
    pub tenants: usize,
    /// Stored, `active`, non-spec definitions the overlay now holds across
    /// them, whether in force or kept behind a newer definition of the same
    /// `url` (D9).
    pub definitions: usize,
    /// Tenants whose reload failed and who keep their previous overlay. Only
    /// a refresh continues past a failure; the startup load stops at the
    /// first one, so it is always 0 there.
    pub failed: usize,
}

/// Reloads each of `tenants` with `load`, summing what it returns. With
/// `fail_fast` the first error is returned; otherwise each failure is logged
/// with its tenant, counted in [`StoredSearchParameterReload::failed`], and
/// the next tenant is loaded.
async fn reload_each<F, Fut>(
    tenants: &BTreeSet<String>,
    fail_fast: bool,
    mut load: F,
) -> StorageResult<StoredSearchParameterReload>
where
    F: FnMut(String) -> Fut,
    Fut: std::future::Future<Output = StorageResult<usize>>,
{
    let mut reload = StoredSearchParameterReload {
        tenants: tenants.len(),
        definitions: 0,
        failed: 0,
    };
    for tenant_id in tenants {
        match load(tenant_id.clone()).await {
            Ok(count) => reload.definitions += count,
            Err(error) if fail_fast => return Err(error),
            Err(error) => {
                reload.failed += 1;
                tracing::warn!(
                    tenant_id = %tenant_id,
                    "stored SearchParameter reload failed for this tenant; it keeps its \
                     previous overlay: {error}"
                );
            }
        }
    }
    Ok(reload)
}

/// The Cassandra backend: a `cdrs-tokio` 10 session over the ten tables of
/// `docs/Cassandra/schema/schema.cql`.
///
/// Built with [`CassandraBackend::connect`]. It implements the twelve traits
/// the server needs (`helios_rest::create_app`'s bound), plus [`Backend`] and
/// [`SearchCapabilityProvider`](crate::core::SearchCapabilityProvider). The
/// module docs say which methods are real, which refuse with
/// [`BackendError::UnsupportedCapability`] (501 through REST), and which keep
/// their trait defaults.
pub struct CassandraBackend {
    pub(super) config: CassandraConfig,
    pub(super) session: Arc<CassandraSession>,
    /// Per-tenant search-parameter registries: a shared base plus each
    /// tenant's stored overlay.
    pub(super) registries: Arc<TenantSearchRegistries>,
    /// The overlay the registry loader reads.
    stored_by_tenant: StoredByTenant,
    /// Counts the SearchParameters this process has noted in the overlay
    /// ([`StoredDefinition::noted_at`]).
    note_seq: AtomicU64,
    /// Held by each reload of a tenant's overlay from before it takes its
    /// `since` until it has merged ([`Self::load_stored_search_parameters`]),
    /// so two reloads in this process never overlap. The overlay orders a
    /// follow against the last reload merged (ADR-aacruzgon-0099); a reload
    /// that began first but merged last would put back what it read before a
    /// delete the other reload saw.
    reload_lock: tokio::sync::Mutex<()>,
    /// The write engine's outcome counters ([`Self::cas_stats`]).
    pub(super) cas_counters: Arc<CasCounters>,
    /// Repair on read's counters ([`Self::repair_stats`]).
    pub(super) repair_counters: Arc<RepairCounters>,
    /// The sweeper's counters and load limit (sweeper.rs).
    pub(super) sweeper: super::sweeper::SweeperShared,
    /// Crash checkpoints a test arms in the write path (ADR-sam-michaels-0006, RV15).
    #[cfg(test)]
    pub(super) checkpoints: super::checkpoint::Checkpoints,
}

impl fmt::Debug for CassandraBackend {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CassandraBackend")
            .field("config", &self.config)
            .field("session", &self.session)
            .field("base_registry_len", &self.registries.base().read().len())
            .finish()
    }
}

/// The handle [`Backend::acquire`] returns. The session pools and multiplexes
/// its own connections, so this is only a shared reference to it.
#[derive(Debug, Clone)]
pub struct CassandraConnection {
    _session: Arc<CassandraSession>,
}

impl CassandraBackend {
    /// Connects to the cluster `config` names.
    ///
    /// Opens the session (routing to `config.local_dc`, with `config.keyspace`
    /// as the session keyspace) and loads the base search-parameter registry
    /// for `config.fhir_version`. It does not check the schema; call
    /// [`Backend::initialize`] for that before serving.
    ///
    /// # Errors
    ///
    /// [`BackendError::Internal`] for an invalid configuration, and the
    /// mapped driver error (usually [`BackendError::ConnectionFailed`]) when
    /// no node accepts the session within `config.connect_timeout_ms`.
    pub async fn connect(config: CassandraConfig) -> StorageResult<Self> {
        config.validate().map_err(|error| {
            StorageError::Backend(BackendError::Internal {
                backend_name: BACKEND_NAME.to_string(),
                message: error.to_string(),
                source: None,
            })
        })?;

        let session = CassandraSession::connect(&config)
            .await
            .map_err(|error| StorageError::Backend(connect_error(&error, &config)))?;
        verify_local_dc(&session, &config.local_dc)
            .await
            .map_err(StorageError::Backend)?;

        let stored_by_tenant: StoredByTenant = Arc::new(RwLock::new(HashMap::new()));
        let loader_cache = stored_by_tenant.clone();
        let registries = Arc::new(TenantSearchRegistries::new(Arc::new(
            move |tenant_id: &str| {
                Some(
                    loader_cache
                        .read()
                        .get(tenant_id)
                        .map(|overlay| {
                            overlay
                                .in_force()
                                .into_iter()
                                .map(|d| d.definition.clone())
                                .collect()
                        })
                        .unwrap_or_default(),
                )
            },
        )));
        initialize_search_registry(registries.base(), &config);

        tracing::info!(
            contact_points = ?config.contact_points,
            keyspace = %config.keyspace,
            local_dc = %config.local_dc,
            pool_size = config.pool_size,
            "Connected to Cassandra"
        );

        Ok(Self {
            config,
            session: Arc::new(session),
            registries,
            stored_by_tenant,
            note_seq: AtomicU64::new(0),
            reload_lock: tokio::sync::Mutex::new(()),
            cas_counters: Arc::new(CasCounters::default()),
            repair_counters: Arc::new(RepairCounters::default()),
            sweeper: Default::default(),
            #[cfg(test)]
            checkpoints: Default::default(),
        })
    }

    /// The write engine's outcome counters since this backend was built:
    /// attempts, applied, definite misses by kind, unknown outcomes by
    /// trigger, serial and version reads, re-runs, undecidable outcomes and
    /// post-CAS failures (Step 3 CI reports R2, R3 and R8). Subtract two
    /// snapshots with [`CasStats::since`].
    pub fn cas_stats(&self) -> CasStats {
        self.cas_counters.snapshot()
    }

    /// Repair on read's counters since this backend was built: repairs, failures, the rows they planned and the skips by reason (ADR-sam-michaels-0006, RV9). Subtract two snapshots with [`RepairStats::since`].
    pub fn repair_stats(&self) -> RepairStats {
        self.repair_counters.snapshot()
    }

    /// How many statements of each kind this backend has sent since it was
    /// built (Step 3 CI report R5). Subtract two snapshots with
    /// [`StatementCounts::since`].
    pub fn statement_counts(&self) -> StatementCounts {
        self.session.statement_counts()
    }

    /// The configuration this backend was built with.
    pub fn config(&self) -> &CassandraConfig {
        &self.config
    }

    /// The per-tenant registry container, for the server's operations that
    /// take it directly (`$reindex`, the console).
    pub fn tenant_registries(&self) -> &Arc<TenantSearchRegistries> {
        &self.registries
    }

    /// The capabilities every Cassandra backend has, whatever its
    /// configuration.
    ///
    /// From Step 3 that is `SharedSchema`, the one placement (one keyspace,
    /// with the tenant in every partition key), plus `Crud` (create, read,
    /// update and delete; every write to `resources` a compare-and-swap, the
    /// delete soft) and `OptimisticLocking` (`If-Match` through `update`'s and
    /// `delete_versioned`'s compare-and-swap). Step 4 adds `Versioning`
    /// (`vread`, `list_versions`, `update_with_match` and `delete_with_match`;
    /// ADR-sara-lahourpour-0002). Step 6's last commit (Step 7, phase 4) adds
    /// `BasicSearch`, `DateSearch` and `CursorPagination`, together with the
    /// `serves_search_param` override in `search.rs`. `BasicSearch` waited for
    /// that override because `/metadata` reads it, and declared alone it would
    /// list every registered parameter (ADR-aacruzgon-0085); the other two
    /// came with it because 6b's and 6d's modules could merge before
    /// `search()` reached them (ADR-aacruzgon-0104). A capability must never
    /// be declared for behaviour that is planned or stubbed
    /// (`core/backend.rs`), and each one is pinned here and in the golden
    /// list in `tests/backend_capability_contract.rs`. These seven are the
    /// end state (design, "Structs and enums": `BackendCapability`;
    /// ADR-aacruzgon-0037); there is no `TokenSearch` or `UriSearch` variant,
    /// and `BasicSearch` covers both. The CapabilityStatement reads this list
    /// (ADR-aacruzgon-0085): `supports_search()` follows `BasicSearch`, so
    /// `/metadata` lists `search-type` and each parameter
    /// `serves_search_param` answers `true` for, and `supports_history()`
    /// follows `InstanceHistory`, which is not declared, so it lists no
    /// history interaction. No REST code reads `DateSearch` or
    /// `CursorPagination` (ADR-aacruzgon-0104).
    pub fn declared_capabilities() -> Vec<BackendCapability> {
        vec![
            BackendCapability::Crud,
            BackendCapability::Versioning,
            BackendCapability::OptimisticLocking,
            BackendCapability::SharedSchema,
            BackendCapability::BasicSearch,
            BackendCapability::DateSearch,
            BackendCapability::CursorPagination,
        ]
    }

    /// The TTL refresh for the stored SearchParameter overlay
    /// (`HFS_SEARCH_PARAM_CACHE_TTL`, as `spawn_mongodb_search_param_refresh`
    /// drives MongoDB's): the reload of
    /// [`Self::load_all_stored_search_parameters`], except that **a tenant
    /// whose reload fails does not stop the others**. Its failure is logged
    /// with the tenant, it keeps its previous overlay, and the tenants after
    /// it are still reloaded; a summary warning gives the count. Returns how
    /// many stored definitions the reloaded tenants hold.
    ///
    /// # Errors
    ///
    /// The tenant scan's error. Without it there is no list to continue
    /// through, so every overlay stays as it was.
    pub async fn refresh_stored_search_parameters(&self) -> StorageResult<usize> {
        let reload = self.reload_stored_search_parameters(false).await?;
        if reload.failed > 0 {
            tracing::warn!(
                failed = reload.failed,
                tenants = reload.tenants,
                "SearchParameter refresh: some tenants kept their previous overlay"
            );
        }
        Ok(reload.definitions)
    }

    /// Reloads the overlay of every tenant that has stored a SearchParameter,
    /// and of every tenant whose overlay holds a definition (so one whose
    /// SearchParameters are all gone is cleared), with
    /// [`Self::load_stored_search_parameters`]. The server runs it before it
    /// serves, so a tenant's stored SearchParameters are in its registry from
    /// its first request after a restart, whatever the tenant and even with
    /// the refresh off (TTL 0). The TTL refresh runs the same reload
    /// ([`Self::refresh_stored_search_parameters`]).
    ///
    /// Cassandra keeps no table of tenants (design, "Tenant registry"), so
    /// the tenants come from [`Self::stored_search_parameter_tenants`], a
    /// paged scan of `resources_by_type`'s partition keys, or of `resources`'s
    /// when too many tombstones stop that one.
    ///
    /// Then it drops every cached per-tenant registry.
    ///
    /// # Errors
    ///
    /// The first failed scan or reload: **the startup load is fail-fast**, as
    /// PostgreSQL's and MongoDB's `initialize` are. The tenants already
    /// reloaded keep their new overlay, the others their previous one.
    pub async fn load_all_stored_search_parameters(
        &self,
    ) -> StorageResult<StoredSearchParameterReload> {
        self.reload_stored_search_parameters(true).await
    }

    /// The reload behind [`Self::load_all_stored_search_parameters`]
    /// (`fail_fast`) and [`Self::refresh_stored_search_parameters`].
    async fn reload_stored_search_parameters(
        &self,
        fail_fast: bool,
    ) -> StorageResult<StoredSearchParameterReload> {
        let mut tenants = self.stored_search_parameter_tenants().await?;
        // Overlays holding a definition, so one whose SearchParameters are all
        // gone is cleared. An overlay holding only removals has nothing to
        // clear.
        tenants.extend(
            self.stored_by_tenant
                .read()
                .iter()
                .filter(|(_, overlay)| !overlay.defs.is_empty())
                .map(|(tenant_id, _)| tenant_id.clone()),
        );
        let reload = reload_each(&tenants, fail_fast, |tenant_id| async move {
            self.load_stored_search_parameters(&tenant_id).await
        })
        .await;
        // Every cached registry is rebuilt from the new overlay on its next
        // use, also a tenant's that has no stored definitions, and one cached
        // from an older overlay while this ran (`TenantSearchRegistries::
        // for_tenant` builds outside its lock).
        self.registries.invalidate_all();
        reload
    }

    /// Every tenant with a `SearchParameter` partition in `resources_by_type`,
    /// from a paged scan of the table's partition keys (one row per tenant
    /// and type that has a resource).
    ///
    /// **Past the tombstone limit.** `DISTINCT` reads each partition up to
    /// its first live row, and clustering is newest first, so deleted rows at
    /// the head of a partition are read and counted, per page and per replica
    /// (`ReadCommand.java:590-602` in `cassandra-5.0.9`), and no page size
    /// avoids a single partition over `tombstone_failure_threshold`. Until
    /// those tombstones are purgeable (`gc_grace_seconds`, 3 h on this table;
    /// no compaction is needed, `ReadCommand.java:460-461`) the node refuses
    /// the scan, so this falls back to [`SELECT_RESOURCE_KEYS`] (issue #74).
    ///
    /// # Errors
    ///
    /// The mapped driver error of any page. Any failure other than
    /// `READ_TOO_MANY_TOMBSTONES` is not retried, and a failed fallback is an
    /// error as well.
    pub async fn stored_search_parameter_tenants(&self) -> StorageResult<BTreeSet<String>> {
        let map_error = |error: &DriverError| {
            StorageError::Backend(map_driver_error(error, "SearchParameter tenants"))
        };
        let rows = match self
            .session
            .rows_paged(SELECT_TENANT_TYPES, Vec::new(), StatementKind::Read)
            .await
        {
            Ok(rows) => rows,
            Err(error) if is_too_many_tombstones(&error) => {
                tracing::warn!(
                    "the partition-key scan of resources_by_type read more tombstones than \
                     tombstone_failure_threshold allows; listing tenants from the keys of \
                     resources instead, which costs one row per resource"
                );
                self.search_parameter_resource_keys(None)
                    .await
                    .map_err(|error| map_error(&error))?
            }
            Err(error) => return Err(map_error(&error)),
        };
        let mut tenants = BTreeSet::new();
        for row in &rows {
            let column = |name: &str| -> StorageResult<String> {
                row.get_r_by_name(name).map_err(|error| {
                    StorageError::Backend(BackendError::Internal {
                        backend_name: BACKEND_NAME.to_string(),
                        message: format!("SearchParameter tenants: {name}: {error}"),
                        source: None,
                    })
                })
            };
            if column("resource_type")? == "SearchParameter" {
                tenants.insert(column("tenant_id")?);
            }
        }
        Ok(tenants)
    }

    /// The `resources` keys of every stored SearchParameter, or of
    /// `tenant_id`'s only: the fallback when tombstones refuse a read of
    /// `resources_by_type` ([`SELECT_RESOURCE_KEYS`]). One row per resource is
    /// scanned, and only these rows are held, page by page. An unreadable row
    /// is kept, so the caller reports it.
    async fn search_parameter_resource_keys(
        &self,
        tenant_id: Option<&str>,
    ) -> Result<Vec<Row>, DriverError> {
        self.session
            .rows_paged_keeping(
                SELECT_RESOURCE_KEYS,
                Vec::new(),
                StatementKind::Read,
                PAGE_SIZE,
                |row| {
                    let is = |name: &str, wanted: &str| {
                        row.get_r_by_name(name)
                            .map_or(true, |value: String| value == wanted)
                    };
                    is("resource_type", "SearchParameter")
                        && tenant_id.is_none_or(|tenant| is("tenant_id", tenant))
                },
            )
            .await
    }

    /// The id of every SearchParameter `tenant_id` has stored, from its
    /// `resources_by_type` partition.
    ///
    /// That read covers the whole partition, so every tombstone in it counts
    /// until `gc_grace_seconds` has passed, those of updates as much as those
    /// of deletes (101,120 updates of 32 SearchParameters refused it on a
    /// 5.0.9 node). When a replica refuses it for that, the ids come from
    /// [`Self::search_parameter_resource_keys`] instead (issue #79), soft-deleted
    /// ones included: the caller's point reads drop those.
    ///
    /// # Errors
    ///
    /// The mapped driver error of any page. Any failure other than
    /// `READ_TOO_MANY_TOMBSTONES` is not retried, and a failed fallback is an
    /// error as well.
    async fn stored_search_parameter_ids(
        &self,
        tenant_id: &str,
    ) -> StorageResult<BTreeSet<String>> {
        let map_error = |error: &DriverError| {
            StorageError::Backend(map_driver_error(error, "stored SearchParameters"))
        };
        let rows = match self
            .session
            .rows_paged(
                SELECT_STORED_SEARCH_PARAMETER_IDS,
                vec![Value::from(tenant_id), Value::from("SearchParameter")],
                StatementKind::Read,
            )
            .await
        {
            Ok(rows) => rows,
            Err(error) if is_too_many_tombstones(&error) => {
                tracing::warn!(
                    tenant_id,
                    "the read of this tenant's SearchParameter ids read more tombstones than \
                     tombstone_failure_threshold allows; taking them from the keys of resources \
                     instead, which costs one row per resource"
                );
                self.search_parameter_resource_keys(Some(tenant_id))
                    .await
                    .map_err(|error| map_error(&error))?
            }
            Err(error) => return Err(map_error(&error)),
        };
        let mut ids = BTreeSet::new();
        for row in &rows {
            let id: String = row.get_r_by_name("id").map_err(|error| {
                StorageError::Backend(BackendError::Internal {
                    backend_name: BACKEND_NAME.to_string(),
                    message: format!("stored SearchParameters: id: {error}"),
                    source: None,
                })
            })?;
            ids.insert(id);
        }
        Ok(ids)
    }

    /// Reads `tenant_id`'s stored, `active` SearchParameters from Cassandra
    /// into the overlay, replacing what it held, and drops that tenant's
    /// cached registry so the next access rebuilds it. Returns how many the
    /// overlay now holds for the tenant.
    ///
    /// [`Self::load_all_stored_search_parameters`] runs this for every tenant
    /// before the server serves, so a stored SearchParameter that changes the
    /// patient compartment applies from the first request after a restart,
    /// as PostgreSQL's and MongoDB's startup reloads do. A SearchParameter
    /// whose `url` the shared base
    /// already holds is skipped, as [`Self::note_stored_search_parameter`]
    /// skips it, so the spec definitions the conformance seed stores never
    /// enter the overlay. Every definition read is kept; of two with the same
    /// `url`, the one with the newest `last_updated`, then the higher `id`, is
    /// in force ([`Precedence`], [`TenantOverlay::in_force`]).
    ///
    /// **A concurrent write is kept.** A SearchParameter this process stores,
    /// updates or revives while the reload runs is noted after the reload
    /// took `since`, so the replacement keeps it, unless the reload read a
    /// newer version of the same id. One noted before `since` was noted after
    /// its write's `resources_by_type` row, so the id scan, sent after
    /// `since`, lists it.
    ///
    /// **A concurrent removal is honoured** (Step 3 plan D9). A delete, or an
    /// update to a body the overlay does not hold, records a removal; a
    /// definition the reload read at or before the removal's `last_updated`
    /// is an older version of a removed id, so it is dropped, whenever the
    /// reload read it. A removal is kept until a newer version of its id
    /// replaces it (a revive, or an update back to a body the overlay holds),
    /// whether this process notes it or a reload reads it ([`Removal::at`]).
    ///
    /// **Except when that row was not written.** `create` also notes a
    /// SearchParameter whose index row failed (it only warns, and the intent
    /// row is left for the sweeper) or was skipped because a later version
    /// exists. The id read cannot list it, so a reload drops it from the
    /// overlay until the sweeper (Step 5) writes the row. Only a reload that
    /// fell back to the keys of `resources` lists it, and keeps it.
    ///
    /// **One reload at a time.** A call waits for any reload already running
    /// in this process, of any tenant, before it takes `since`
    /// ([`Self::reload_lock`]). The server's startup load and TTL refresh
    /// already run one after another; the lock keeps it so for any other
    /// caller.
    ///
    /// # Errors
    ///
    /// The mapped driver error of the id scan or of any read. The overlay is
    /// unchanged then.
    pub async fn load_stored_search_parameters(&self, tenant_id: &str) -> StorageResult<usize> {
        let _reload = self.reload_lock.lock().await;
        let read = self.read_stored_search_parameters(tenant_id).await?;
        Ok(self.merge_into_overlay(tenant_id, read.loaded, read.removed, read.since))
    }

    /// The reads of a reload of `tenant_id` ([`Self::load_stored_search_parameters`]):
    /// `since`, taken before the id scan, then what each listed id's row
    /// holds, as a definition the overlay holds or as a removal. Changes
    /// nothing; the merge does.
    async fn read_stored_search_parameters(&self, tenant_id: &str) -> StorageResult<ReloadRead> {
        use crate::search::registry::{SearchParameterSource, SearchParameterStatus};
        use crate::tenant::{TenantContext, TenantId, TenantPermissions};

        let since = self.note_seq.load(Ordering::SeqCst);
        let ids = self.stored_search_parameter_ids(tenant_id).await?;

        let tenant = TenantContext::new(TenantId::new(tenant_id), TenantPermissions::full_access());
        let loader = SearchParameterLoader::new(self.config.fhir_version);
        let tenant = &tenant;
        let pending: Vec<_> = ids
            .into_iter()
            .map(|id| async move { self.read_resource(tenant, "SearchParameter", &id).await })
            .collect();
        let mut reads = stream::iter(pending).buffer_unordered(STORED_SEARCH_PARAMETER_READS);
        let mut loaded: Vec<StoredDefinition> = Vec::new();
        // Ids read that the overlay does not hold, each at the `last_updated`
        // read: a later, older read of one is not put back (SW19).
        let mut removed = Vec::new();
        while let Some(read) = reads.next().await {
            let stored = match read {
                Ok(Some(stored)) => stored,
                // Deleted between the id scan and this read: the marker's
                // `deleted_at` is its `last_updated`. A delete before the scan
                // left no `resources_by_type` row, so it is not listed and
                // not recorded here (see `TenantOverlay::merge_reload`).
                Err(StorageError::Resource(ResourceError::Gone {
                    id,
                    deleted_at: Some(at),
                    ..
                })) => {
                    removed.push((id, at));
                    continue;
                }
                // Never finished: not stored.
                Ok(None) | Err(StorageError::Resource(ResourceError::Gone { .. })) => continue,
                Err(error) => return Err(error),
            };
            if !self.registries.create_affects_overlay(stored.content()) {
                removed.push((stored.id().to_string(), stored.last_modified()));
                continue;
            }
            // A body the loader cannot parse is not held either, so it is a
            // removal at its `last_updated`, as an update or a follow to it
            // records one (`overlay_definition`): an older version is not put
            // back, and a follow of a newer one is kept (ADR-aacruzgon-0099).
            let Ok(mut definition) = loader.parse_resource(stored.content()) else {
                tracing::warn!(
                    tenant_id,
                    id = stored.id(),
                    "stored SearchParameter does not parse; leaving it out of the registry"
                );
                removed.push((stored.id().to_string(), stored.last_modified()));
                continue;
            };
            // Unreachable while `create_affects_overlay` requires
            // `"status": "active"`, which the loader maps to `Active`: a body
            // not active was recorded as a removal above. The branch stays a
            // guard, and records nothing.
            debug_assert_eq!(
                definition.status,
                SearchParameterStatus::Active,
                "create_affects_overlay takes only an active SearchParameter"
            );
            if definition.status != SearchParameterStatus::Active {
                continue;
            }
            definition.source = SearchParameterSource::Stored;
            let precedence = (stored.last_modified(), stored.id().to_string());
            loaded.push(StoredDefinition {
                definition,
                precedence,
                noted_at: 0,
            });
        }

        Ok(ReloadRead {
            loaded,
            removed,
            since,
        })
    }

    /// The end of a reload of `tenant_id` that began at `since`, read
    /// `loaded` and saw `removed` ([`TenantOverlay::merge_reload`]), then the
    /// tenant's cached registry is dropped. Returns how many definitions the
    /// overlay holds.
    fn merge_into_overlay(
        &self,
        tenant_id: &str,
        loaded: Vec<StoredDefinition>,
        removed: Vec<(String, chrono::DateTime<chrono::Utc>)>,
        since: u64,
    ) -> usize {
        let count = {
            let mut stored = self.stored_by_tenant.write();
            let overlay = stored.entry(tenant_id.to_string()).or_default();
            let count = overlay.merge_reload(loaded, removed, since);
            if overlay.is_empty() {
                stored.remove(tenant_id);
            }
            count
        };
        self.registries.invalidate(tenant_id);
        count
    }

    /// Records a SearchParameter `tenant_id` just created in the overlay, if it
    /// can change that tenant's registry, and only then drops the tenant's
    /// cached registry.
    ///
    /// `create_affects_overlay` skips anything that is not `active` and
    /// anything whose `url` the shared base already holds, so seeding the spec
    /// SearchParameters (R6 ships them `active`) does not rebuild the registry
    /// once per resource (#667). A definition that does not change which
    /// definition of its `url` is in force (an older one beside a newer one)
    /// is kept, and does not invalidate either.
    pub(super) fn note_stored_search_parameter(
        &self,
        tenant_id: &str,
        resource: &serde_json::Value,
        last_updated: chrono::DateTime<chrono::Utc>,
    ) {
        let Some(definition) = self.overlay_definition(resource) else {
            return;
        };
        let id = resource
            .get("id")
            .and_then(serde_json::Value::as_str)
            .unwrap_or_default();
        self.put_stored_search_parameter(tenant_id, id, definition, last_updated, None);
    }

    /// Records that the stored SearchParameter `id` of `tenant_id` now holds
    /// `resource`, written at `last_updated` by an update or a revive (Step 3
    /// plan D9, option a′):
    ///
    /// - a body the overlay holds (`active`, a `url` the shared base does not
    ///   have, and one that parses) replaces the definition this `id` held,
    ///   whatever its `url` was, and every other definition of either `url`
    ///   stays; the registry is dropped when that changes a definition in
    ///   force;
    /// - any other body (deactivated, or moved to a base `url`) is a removal
    ///   of `id`, as [`Self::forget_stored_search_parameter`] records it, and
    ///   always drops the registry.
    ///
    /// A version older than one this process already holds for `id`, or than
    /// a removal of it, changes nothing.
    pub(super) fn replace_stored_search_parameter(
        &self,
        tenant_id: &str,
        id: &str,
        resource: &serde_json::Value,
        last_updated: chrono::DateTime<chrono::Utc>,
    ) {
        match self.overlay_definition(resource) {
            Some(definition) => {
                self.put_stored_search_parameter(tenant_id, id, definition, last_updated, None);
            }
            None => self.remove_stored_search_parameter(tenant_id, id, last_updated),
        }
    }

    /// Records that the stored SearchParameter `id` of `tenant_id` was
    /// deleted at `deleted_at` (Step 3 plan D9): its definition leaves the
    /// overlay, so another definition of the same `url` comes back into
    /// force; the removal is kept, so that neither a reload begun before the
    /// delete nor a late note of an older version puts it back; and the
    /// tenant's cached registry is dropped.
    pub(super) fn forget_stored_search_parameter(
        &self,
        tenant_id: &str,
        id: &str,
        deleted_at: chrono::DateTime<chrono::Utc>,
    ) {
        self.remove_stored_search_parameter(tenant_id, id, deleted_at);
    }

    /// Makes `id`'s entry in `tenant_id`'s overlay follow `row`, the
    /// stored SearchParameter as read (ADR-aacruzgon-0068), with the same
    /// rules a write that knows what it wrote uses: a delete marker is a
    /// removal at its `last_updated`, as `delete` records it; a live row is
    /// put in or removed by its body, as `update` records it; no row changes
    /// nothing. A removal this overlay already holds, at or after the
    /// marker, with no older definition of `id` left, is not recorded again,
    /// so a repeated `delete` of a deleted SearchParameter does not drop the
    /// tenant's registry each time.
    ///
    /// `read_at` is [`Self::search_parameter_read_stamp`], taken before `row`
    /// was read. A definition put in is noted at it, not at the put, so a
    /// reload of the tenant that began after it wins over `row`, whether it
    /// merged before this follow or merges after it (ADR-aacruzgon-0099):
    /// that reload read storage later, and a deleted id it did not list,
    /// because the delete removed the id's `resources_by_type` row, is not
    /// put back from `row`. A removal needs no such guard: it is ordered
    /// against every version of the id by its `last_updated`.
    pub(super) fn follow_stored_search_parameter(
        &self,
        tenant_id: &str,
        id: &str,
        row: Option<&super::read::ResourceRow>,
        read_at: u64,
    ) {
        let Some(row) = row else {
            return;
        };
        if row.is_deleted() {
            let recorded = self
                .stored_by_tenant
                .read()
                .get(tenant_id)
                .is_some_and(|overlay| {
                    overlay
                        .removals
                        .iter()
                        .any(|r| r.id == id && r.at >= row.last_updated)
                        && !overlay
                            .defs
                            .iter()
                            .any(|d| d.id() == id && d.last_updated() <= row.last_updated)
                });
            if !recorded {
                self.forget_stored_search_parameter(tenant_id, id, row.last_updated);
            }
            return;
        }
        let Some(body) = row
            .data
            .as_deref()
            .and_then(|data| serde_json::from_str::<serde_json::Value>(data).ok())
        else {
            return;
        };
        match self.overlay_definition(&body) {
            Some(definition) => self.put_stored_search_parameter(
                tenant_id,
                id,
                definition,
                row.last_updated,
                Some(read_at),
            ),
            None => self.remove_stored_search_parameter(tenant_id, id, row.last_updated),
        }
    }

    /// The value a caller takes **before** it reads a SearchParameter row it
    /// will pass to [`Self::follow_stored_search_parameter`] (ADR-aacruzgon-0099).
    /// It is a [`Self::note_seq`] value of its own, so it orders the read
    /// against a reload's `since` as a note is ordered: it is above the
    /// `since` of every reload that began before it, and at or below the
    /// `since` of every reload that begins after it.
    pub(super) fn search_parameter_read_stamp(&self) -> u64 {
        self.note_seq.fetch_add(1, Ordering::SeqCst) + 1
    }

    /// After a SearchParameter write that answered an error once one of its
    /// attempts' outcome was unknown (`undecidable`, ADR-aacruzgon-0055 or
    /// 0067): the write may or may not be stored, so it could record nothing
    /// in the overlay, and a delete or deactivation that did apply would stay
    /// in force here until the TTL refresh. One serial read of the row tells
    /// which, and the overlay follows it ([`Self::follow_stored_search_parameter`],
    /// ADR-aacruzgon-0068). A failed read is logged and changes nothing: the
    /// refresh, or a later write of the same id, settles it then.
    pub(super) async fn settle_overlay_after_unknown<T>(
        &self,
        request: &super::write::CasRequest<'_>,
        result: &StorageResult<T>,
    ) {
        let key = request.key();
        if key.resource_type != "SearchParameter"
            || result.is_ok()
            || !request.had_unknown_outcome()
        {
            return;
        }
        let read_at = self.search_parameter_read_stamp();
        match self
            .serial_read_resource_row(key.tenant_id, key.resource_type, key.id)
            .await
        {
            Ok(row) => {
                self.follow_stored_search_parameter(key.tenant_id, key.id, row.as_ref(), read_at)
            }
            Err(error) => tracing::warn!(
                tenant_id = key.tenant_id,
                id = %key.id,
                error = %error,
                "a SearchParameter write's outcome is unknown and its row could not be read \
                 back; the overlay keeps its entry until the next refresh or write of it"
            ),
        }
    }

    /// The overlay definition of a stored SearchParameter `resource`, or
    /// `None` when the overlay does not hold it: not `active`, a `url` the
    /// shared base already holds (`create_affects_overlay`), or a body the
    /// loader cannot parse. The reload applies the same rules.
    fn overlay_definition(
        &self,
        resource: &serde_json::Value,
    ) -> Option<SearchParameterDefinition> {
        use crate::search::registry::{SearchParameterSource, SearchParameterStatus};

        if !self.registries.create_affects_overlay(resource) {
            return None;
        }
        let mut definition = SearchParameterLoader::new(self.config.fhir_version)
            .parse_resource(resource)
            .ok()?;
        if definition.status != SearchParameterStatus::Active {
            return None;
        }
        definition.source = SearchParameterSource::Stored;
        Some(definition)
    }

    /// Puts `definition` in `tenant_id`'s overlay as `id`'s, noted now, or at
    /// `read_at` for a follow ([`Self::follow_stored_search_parameter`]), and
    /// drops the tenant's cached registry if the definitions in force changed.
    fn put_stored_search_parameter(
        &self,
        tenant_id: &str,
        id: &str,
        definition: SearchParameterDefinition,
        last_updated: chrono::DateTime<chrono::Utc>,
        read_at: Option<u64>,
    ) {
        let changed = {
            let mut stored = self.stored_by_tenant.write();
            // Taken under the lock, so after any reload already merged: this
            // process's own write is never refused as older than a reload.
            let noted_at =
                read_at.unwrap_or_else(|| self.note_seq.fetch_add(1, Ordering::SeqCst) + 1);
            stored
                .entry(tenant_id.to_string())
                .or_default()
                .put(StoredDefinition {
                    definition,
                    precedence: (last_updated, id.to_string()),
                    noted_at,
                })
        };
        if changed {
            self.registries.invalidate(tenant_id);
        }
    }

    /// Removes `id` from `tenant_id`'s overlay as of `at`, records the
    /// removal (the newest `at` per id, [`TenantOverlay::remove`]), and drops
    /// the tenant's cached registry: every removal invalidates (D9).
    fn remove_stored_search_parameter(
        &self,
        tenant_id: &str,
        id: &str,
        at: chrono::DateTime<chrono::Utc>,
    ) {
        self.stored_by_tenant
            .write()
            .entry(tenant_id.to_string())
            .or_default()
            .remove(id, at);
        self.registries.invalidate(tenant_id);
    }

    /// Tests only: a reload of `tenant_id` that runs `between` after its
    /// reads and before its merge, as a follow put while the reload runs is.
    /// Returns how many definitions the overlay holds after the merge.
    #[cfg(test)]
    pub(super) async fn load_stored_search_parameters_around<
        F: std::future::Future<Output = ()>,
    >(
        &self,
        tenant_id: &str,
        between: F,
    ) -> StorageResult<usize> {
        let _reload = self.reload_lock.lock().await;
        let read = self.read_stored_search_parameters(tenant_id).await?;
        between.await;
        Ok(self.merge_into_overlay(tenant_id, read.loaded, read.removed, read.since))
    }

    /// Tests only: the `since` a reload beginning now takes, as
    /// [`Self::load_stored_search_parameters`] does before its id scan.
    #[cfg(test)]
    pub(super) fn reload_since_for_test(&self) -> u64 {
        self.note_seq.load(Ordering::SeqCst)
    }

    /// Tests only: finishes a reload begun at `since` as if its reads had
    /// returned `read`, the stored SearchParameter as it was when read,
    /// through the same merge as [`Self::load_stored_search_parameters`].
    #[cfg(test)]
    pub(super) fn merge_reload_for_test(
        &self,
        tenant_id: &str,
        read: &crate::types::StoredResource,
        since: u64,
    ) {
        let loaded: Vec<StoredDefinition> = self
            .overlay_definition(read.content())
            .map(|definition| StoredDefinition {
                definition,
                precedence: (read.last_modified(), read.id().to_string()),
                noted_at: 0,
            })
            .into_iter()
            .collect();
        self.merge_into_overlay(tenant_id, loaded, Vec::new(), since);
    }

    /// Lists the tables of the configured keyspace and fails unless all ten
    /// are there.
    async fn check_schema(&self) -> Result<(), BackendError> {
        let rows = self
            .session
            .rows(
                schema::SELECT_TABLES,
                vec![Value::from(self.config.keyspace.as_str())],
                StatementKind::Read,
            )
            .await
            .map_err(|error| map_driver_error(&error, "schema check"))?;
        let mut found = Vec::with_capacity(rows.len());
        for row in &rows {
            let name: String =
                row.get_r_by_name("table_name")
                    .map_err(|error| BackendError::Internal {
                        backend_name: BACKEND_NAME.to_string(),
                        message: format!("schema check: unreadable table_name: {error}"),
                        source: None,
                    })?;
            found.push(name);
        }
        let missing = schema::missing_tables(found.iter().map(String::as_str));
        if missing.is_empty() {
            Ok(())
        } else {
            Err(BackendError::MigrationError {
                message: schema::missing_tables_message(&self.config.keyspace, &missing),
            })
        }
    }
}

/// The error for a session that could not be opened.
///
/// The driver sends `USE "<keyspace>"` on every new connection, so a keyspace
/// that does not exist, or credentials the node refuses, fail the connection
/// like a closed port does: with
/// `cdrs-tokio` 10.0.0 the build ends at once with "Session control
/// connection died before completing initialization" when no contact point
/// connects (`cluster/control_connection.rs:170-176`; checked against the
/// shared 5.0.9 node, 2026-11-06), and the driver does not say why. A
/// deadline means a contact point connected but the session did not start
/// in time. Either is a startup failure, not a statement failure, so the
/// message names the likely causes.
fn connect_error(error: &DriverError, config: &CassandraConfig) -> BackendError {
    let opened_nothing = |why: String| BackendError::ConnectionFailed {
        backend_name: BACKEND_NAME.to_string(),
        message: format!(
            "no Cassandra session ({why}): no contact point answered, keyspace '{}' does not \
             exist (apply docs/Cassandra/schema/keyspace-single-node.cql), or the node refused \
             the credentials",
            config.keyspace
        ),
    };
    match error {
        // The only arm `map_driver_error` does not log.
        DriverError::Deadline { after, .. } => {
            tracing::warn!(
                contact_points = ?config.contact_points,
                keyspace = %config.keyspace,
                "Cassandra session not open after {} ms",
                after.as_millis()
            );
            opened_nothing(format!("not open within {} ms", after.as_millis()))
        }
        other => match map_driver_error(other, "connect") {
            BackendError::ConnectionFailed { .. } => {
                opened_nothing("no contact point accepted a session".to_string())
            }
            mapped => mapped,
        },
    }
}

/// Fails unless some node of the cluster is in `local_dc`.
///
/// Every node outside `local_dc` is ignored (`session.rs`, `LocalDcOnly`), so
/// a misspelt `HFS_CASSANDRA_LOCAL_DC` would otherwise surface later as "no
/// Cassandra node could be reached" from every request. `system.local` and
/// `system.peers_v2` are node-local tables, so this reads what the
/// coordinator knows of the whole cluster.
async fn verify_local_dc(session: &CassandraSession, local_dc: &str) -> Result<(), BackendError> {
    let mut datacenters = std::collections::BTreeSet::new();
    for cql in [
        "SELECT data_center FROM system.local",
        "SELECT data_center FROM system.peers_v2",
    ] {
        let rows = match session.rows(cql, Vec::new(), StatementKind::Read).await {
            Ok(rows) => rows,
            Err(error) => {
                let mapped = map_driver_error(&error, "local data centre check");
                return Err(match mapped {
                    BackendError::ConnectionFailed { backend_name, .. } => {
                        BackendError::ConnectionFailed {
                            backend_name,
                            message: format!(
                                "no Cassandra node in data centre '{local_dc}' could be reached; \
                                 check HFS_CASSANDRA_LOCAL_DC"
                            ),
                        }
                    }
                    other => other,
                });
            }
        };
        for row in &rows {
            if let Ok(Some(dc)) = IntoRustByName::<String>::get_by_name(row, "data_center") {
                datacenters.insert(dc);
            }
        }
    }
    if datacenters.contains(local_dc) {
        Ok(())
    } else {
        Err(BackendError::Internal {
            backend_name: BACKEND_NAME.to_string(),
            message: format!(
                "HFS_CASSANDRA_LOCAL_DC is '{local_dc}', but the cluster's data centres are {:?}",
                datacenters
            ),
            source: None,
        })
    }
}

/// Fills the shared base registry: the embedded fallbacks, the spec bundle for
/// `config.fhir_version`, and any custom SearchParameters in the data
/// directory, the order every other backend uses.
pub(super) fn initialize_search_registry(
    registry: &Arc<RwLock<SearchParameterRegistry>>,
    config: &CassandraConfig,
) {
    let loader = SearchParameterLoader::new(config.fhir_version);
    let mut reg = registry.write();

    let mut fallback_count = 0;
    match loader.load_embedded() {
        Ok(params) => {
            for param in params {
                if reg.register(param).is_ok() {
                    fallback_count += 1;
                }
            }
        }
        Err(e) => tracing::error!("Failed to load embedded SearchParameters: {e}"),
    }

    let data_dir = config
        .data_dir
        .clone()
        .unwrap_or_else(|| PathBuf::from("./data"));
    let mut spec_count = 0;
    match loader.load_from_spec_file(&data_dir) {
        Ok(params) => {
            for param in params {
                if reg.register(param).is_ok() {
                    spec_count += 1;
                }
            }
        }
        Err(e) => tracing::warn!(
            "Could not load spec SearchParameters from {}: {e}. Using minimal fallback.",
            data_dir.join(loader.spec_filename()).display()
        ),
    }

    let mut custom_count = 0;
    match loader.load_custom_from_directory_with_files(&data_dir) {
        Ok((params, _files)) => {
            for param in params {
                if reg.register(param).is_ok() {
                    custom_count += 1;
                }
            }
        }
        Err(e) => tracing::warn!(
            "Error loading custom SearchParameters from {}: {e}",
            data_dir.display()
        ),
    }

    tracing::info!(
        total = reg.len(),
        spec = spec_count,
        fallback = fallback_count,
        custom = custom_count,
        resource_types = reg.resource_types().len(),
        fhir_version = %config.fhir_version.as_str(),
        "Cassandra SearchParameter registry initialized"
    );
}

#[async_trait]
impl Backend for CassandraBackend {
    type Connection = CassandraConnection;

    fn kind(&self) -> BackendKind {
        BackendKind::Cassandra
    }

    fn name(&self) -> &'static str {
        BACKEND_NAME
    }

    fn supports(&self, capability: BackendCapability) -> bool {
        Self::declared_capabilities().contains(&capability)
    }

    fn capabilities(&self) -> Vec<BackendCapability> {
        Self::declared_capabilities()
    }

    async fn acquire(&self) -> Result<Self::Connection, BackendError> {
        Ok(CassandraConnection {
            _session: self.session.clone(),
        })
    }

    async fn release(&self, _conn: Self::Connection) {}

    /// One read of `system.local` on a local-DC node, at `LOCAL_QUORUM` like
    /// every statement. It answers only when a node accepts a request, so
    /// `/_readiness` reports down while Cassandra is stopped.
    async fn health_check(&self) -> Result<(), BackendError> {
        self.session
            .rows(HEALTH_CHECK, Vec::new(), StatementKind::Read)
            .await
            .map(|_| ())
            .map_err(|error| map_driver_error(&error, "health check"))
    }

    /// Checks that the configured keyspace holds the ten tables. It never
    /// creates or alters anything (P6, ADR-aacruzgon-0027).
    async fn initialize(&self) -> Result<(), BackendError> {
        self.check_schema().await
    }

    /// There are no migrations: the schema is applied outside the backend.
    /// This runs the same check as [`initialize`](Backend::initialize).
    async fn migrate(&self) -> Result<(), BackendError> {
        self.check_schema().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn declared_capabilities_are_exactly_those_implemented() {
        let declared = CassandraBackend::declared_capabilities();
        // Step 3's two, Step 4's `Versioning`, the placement, and Step 6's
        // three, declared in its last commit: the design's seven
        // (ADR-aacruzgon-0037, 0085, 0104).
        assert_eq!(
            declared,
            vec![
                BackendCapability::Crud,
                BackendCapability::Versioning,
                BackendCapability::OptimisticLocking,
                BackendCapability::SharedSchema,
                BackendCapability::BasicSearch,
                BackendCapability::DateSearch,
                BackendCapability::CursorPagination,
            ]
        );
        for absent in [
            BackendCapability::Transactions,
            BackendCapability::InstanceHistory,
            BackendCapability::ConditionalCreate,
            BackendCapability::ConditionalUpdate,
            BackendCapability::ConditionalDelete,
            BackendCapability::OffsetPagination,
            BackendCapability::Sorting,
            BackendCapability::Include,
        ] {
            assert!(!declared.contains(&absent), "{absent:?}");
        }
    }

    #[test]
    fn base_registry_loads_for_the_configured_version() {
        let registry = Arc::new(RwLock::new(SearchParameterRegistry::new()));
        let config = crate::backends::cassandra::test_support::test_config();
        initialize_search_registry(&registry, &config);
        let reg = registry.read();
        assert!(!reg.get_active_params("Patient").is_empty());
        assert!(!reg.get_active_params("Observation").is_empty());
    }
}

/// The driver's own recovery after a real restart (`session.rs`, "After a
/// restart"): `cdrs-tokio` 8.1.9 lost a single node for good there, 9.1.0 and
/// later must not. It stops and starts a Cassandra container, so it runs only on a
/// node of its own, never the shared one; it is skipped unless both of these
/// are set:
///
/// - `HFS_TEST_CASSANDRA_RESTART_URL`: the node's `host:port`, schema applied;
/// - `HFS_TEST_CASSANDRA_RESTART_CONTAINER`: its container name, for
///   `docker stop` and `docker start`.
///
/// ```text
/// CASSANDRA_HOST_PORT=59342 docker compose -p s2be-restart -f docker/cassandra/docker-compose.yml up -d
/// # apply keyspace-single-node.cql, then schema.cql
/// HFS_TEST_CASSANDRA_RESTART_URL=127.0.0.1:59342 \
/// HFS_TEST_CASSANDRA_RESTART_CONTAINER=s2be-restart-cassandra-1 \
///     cargo test -p helios-persistence --features cassandra --lib \
///     backends::cassandra::backend::restart_tests -- --nocapture
/// docker compose -p s2be-restart -f docker/cassandra/docker-compose.yml down -v
/// ```
#[cfg(test)]
mod restart_tests {
    use std::time::{Duration, Instant};

    use super::*;
    use cdrs_tokio::types::value::Value;

    const URL: &str = "HFS_TEST_CASSANDRA_RESTART_URL";
    const CONTAINER: &str = "HFS_TEST_CASSANDRA_RESTART_CONTAINER";

    /// How long the backend must stay healthy after the node returns.
    /// `cdrs-tokio` 8.1.9 lost the node 40 s after a restart when roadmap
    /// Step 2's test node layer reproduced its bug.
    const STAY_HEALTHY: Duration = Duration::from_secs(120);

    fn docker(args: &[&str]) {
        let status = std::process::Command::new("docker")
            .args(args)
            .stdout(std::process::Stdio::null())
            .status()
            .unwrap_or_else(|e| panic!("docker {args:?}: {e}"));
        assert!(status.success(), "docker {args:?}: {status}");
    }

    /// Reads one absent row under `tenant`, a `test-restart-<uuid>` tenant of
    /// the run's own (ADR-aacruzgon-0029); it writes nothing.
    async fn read_one(backend: &CassandraBackend, tenant: &str) -> Result<usize, String> {
        backend
            .session
            .rows(
                "SELECT id FROM resources WHERE tenant_id = ? AND resource_type = ? AND id = ?",
                vec![
                    Value::from(tenant),
                    Value::from("Patient"),
                    Value::from("p1"),
                ],
                StatementKind::Read,
            )
            .await
            .map(|rows| rows.len())
            .map_err(|e| map_driver_error(&e, "read").to_string())
    }

    /// Callers per poll in [`wait_for_health`]: a burst of probes and
    /// requests reaching the session together while the node comes back.
    const CALLERS: usize = 16;

    /// Every 500 ms, runs [`CALLERS`] `health_check`s at once until all
    /// return `want_ok`, or panics after `limit`. Returns how long that took
    /// and how many polls it made.
    async fn wait_for_health(
        backend: &CassandraBackend,
        want_ok: bool,
        limit: Duration,
    ) -> (Duration, usize) {
        let started = Instant::now();
        let mut polls = 0;
        loop {
            polls += 1;
            let results =
                futures::future::join_all((0..CALLERS).map(|_| backend.health_check())).await;
            if results.iter().all(|result| result.is_ok() == want_ok) {
                return (started.elapsed(), polls);
            }
            assert!(
                started.elapsed() < limit,
                "health_check still {:?} after {limit:?}",
                results.last()
            );
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn the_backend_recovers_after_its_node_restarts() {
        let (Ok(url), Ok(container)) = (std::env::var(URL), std::env::var(CONTAINER)) else {
            // Not "skipping": the required job runs --lib against its own
            // node, and ci-report.py's test report flags a live test that
            // skips there. This one needs a node it may stop, never that one.
            eprintln!("not run: set {URL} and {CONTAINER} to a node of the test's own");
            return;
        };
        let backend = CassandraBackend::connect(CassandraConfig {
            contact_points: vec![url.clone()],
            connect_timeout_ms: 2_000,
            request_timeout_ms: 3_000,
            ..crate::backends::cassandra::test_support::test_config()
        })
        .await
        .unwrap_or_else(|e| panic!("connect to {url}: {e}"));

        let tenant = format!("test-restart-{}", uuid::Uuid::new_v4().simple());
        backend.health_check().await.expect("health_check before");
        assert_eq!(read_one(&backend, &tenant).await, Ok(0), "read before");
        backend.check_schema().await.expect("schema check before");
        let prepared_before = backend.session.prepared_count();
        assert!(prepared_before >= 3, "{prepared_before} prepared");

        docker(&["stop", &container]);
        let (down_after, _) = wait_for_health(&backend, false, Duration::from_secs(60)).await;
        let failed = backend
            .health_check()
            .await
            .expect_err("health_check while down");
        eprintln!("down: health_check failed {down_after:?} after the stop: {failed}");
        assert!(
            read_one(&backend, &tenant).await.is_err(),
            "a read while down"
        );

        docker(&["start", &container]);
        // The readiness budget of the Milestone A test (`UP_TIMEOUT`).
        let (up_after, polls) = wait_for_health(&backend, true, Duration::from_secs(240)).await;
        eprintln!(
            "up: health_check passed {up_after:?} after the start, after {polls} polls of \
             {CALLERS} concurrent callers"
        );

        // 8.1.9 lost the node some seconds after recovering in L1's
        // reproduction; the backend must stay healthy through that.
        let started = Instant::now();
        let mut checks = 0;
        while started.elapsed() < STAY_HEALTHY {
            backend.health_check().await.unwrap_or_else(|e| {
                panic!("health_check {:?} after recovery: {e}", started.elapsed())
            });
            assert_eq!(
                read_one(&backend, &tenant).await,
                Ok(0),
                "read after recovery"
            );
            checks += 1;
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        eprintln!(
            "stayed healthy for {STAY_HEALTHY:?} ({checks} health checks and reads); \
             {} statements prepared now, {prepared_before} before",
            backend.session.prepared_count()
        );
        // The same driver session served throughout: nothing replaced it, so
        // its prepared statements survived.
        assert_eq!(backend.session.prepared_count(), prepared_before);
    }
}

/// The overlay's duplicate-`url` rule and the refresh's continue-on-error
/// loop, without a node.
#[cfg(test)]
mod reload_rules {
    use super::*;
    use chrono::{TimeZone, Utc};
    use std::cell::RefCell;

    fn stored(url: &str, id: &str, millis: i64) -> StoredDefinition {
        let resource = serde_json::json!({
            "resourceType": "SearchParameter",
            "id": id,
            "url": url,
            "name": "x",
            "status": "active",
            "description": "test",
            "code": format!("code-{id}"),
            "base": ["Patient"],
            "type": "token",
            "expression": "Patient.gender"
        });
        let definition = SearchParameterLoader::new(
            crate::backends::cassandra::test_support::test_fhir_version(),
        )
        .parse_resource(&resource)
        .expect("parse");
        StoredDefinition {
            definition,
            precedence: (
                Utc.timestamp_millis_opt(millis).single().expect("time"),
                id.to_string(),
            ),
            noted_at: 0,
        }
    }

    /// The ids in force after putting `order`, whatever order that is.
    fn winners(order: &[StoredDefinition]) -> Vec<String> {
        let mut overlay = TenantOverlay::default();
        for candidate in order {
            overlay.put(candidate.clone());
        }
        in_force(&overlay)
    }

    fn in_force(overlay: &TenantOverlay) -> Vec<String> {
        overlay
            .in_force()
            .into_iter()
            .map(|d| d.precedence.1.clone())
            .collect()
    }

    fn noted(mut definition: StoredDefinition, noted_at: u64) -> StoredDefinition {
        definition.noted_at = noted_at;
        definition
    }

    fn at(millis: i64) -> chrono::DateTime<Utc> {
        Utc.timestamp_millis_opt(millis).single().expect("time")
    }

    #[test]
    fn the_newest_last_updated_wins_in_any_order() {
        let old = stored("http://example.org/sp", "a-old", 1_000);
        let new = stored("http://example.org/sp", "b-new", 2_000);
        assert_eq!(winners(&[old.clone(), new.clone()]), ["b-new"]);
        assert_eq!(winners(&[new, old]), ["b-new"]);
    }

    #[test]
    fn the_higher_id_breaks_a_tie() {
        let low = stored("http://example.org/sp", "aaa", 1_000);
        let high = stored("http://example.org/sp", "zzz", 1_000);
        assert_eq!(winners(&[low.clone(), high.clone()]), ["zzz"]);
        assert_eq!(winners(&[high, low]), ["zzz"]);
    }

    #[test]
    fn different_urls_are_kept_side_by_side() {
        let one = stored("http://example.org/one", "x", 1_000);
        let two = stored("http://example.org/two", "y", 500);
        assert_eq!(winners(&[one, two]), ["x", "y"]);
    }

    /// An older definition of the same `url` under another id is kept, but
    /// is not in force, so the registry is unchanged.
    #[test]
    fn an_older_candidate_is_kept_but_not_in_force() {
        let mut overlay = TenantOverlay::default();
        assert!(overlay.put(stored("http://example.org/sp", "new", 2_000)));
        assert!(
            !overlay.put(stored("http://example.org/sp", "old", 1_000)),
            "the registry does not change"
        );
        assert_eq!(in_force(&overlay), ["new"]);
        assert_eq!(overlay.defs.len(), 2, "both are kept (D9 a')");
    }

    /// D9's first flaw of option (a): removing the definition in force must
    /// bring back the other definition of its `url`, not lose it.
    #[test]
    fn removing_the_one_in_force_brings_the_next_back() {
        let mut overlay = TenantOverlay::default();
        overlay.put(stored("http://example.org/sp", "older", 1_000));
        overlay.put(stored("http://example.org/sp", "newer", 2_000));
        assert_eq!(in_force(&overlay), ["newer"]);
        overlay.remove("newer", at(3_000));
        assert_eq!(in_force(&overlay), ["older"]);
    }

    /// An update replaces its id's definition, whatever the `url` was, and
    /// an older version of the id is refused.
    #[test]
    fn an_update_replaces_its_own_id_only() {
        let mut overlay = TenantOverlay::default();
        overlay.put(stored("http://example.org/a", "sp", 1_000));
        overlay.put(stored("http://example.org/b", "other", 1_500));
        assert!(overlay.put(stored("http://example.org/moved", "sp", 2_000)));
        let urls: Vec<&str> = overlay
            .in_force()
            .into_iter()
            .map(|d| d.definition.url.as_str())
            .collect();
        assert_eq!(urls, ["http://example.org/b", "http://example.org/moved"]);
        assert!(
            !overlay.put(stored("http://example.org/a", "sp", 1_000)),
            "a late note of an older version changes nothing"
        );
        assert_eq!(overlay.defs.len(), 2);
    }

    /// A removal holds back older versions of its id, however they arrive,
    /// and a newer version (a revive) supersedes it.
    #[test]
    fn a_removal_holds_back_older_versions_until_a_newer_one() {
        let mut overlay = TenantOverlay::default();
        overlay.put(stored("http://example.org/sp", "sp", 1_000));
        overlay.remove("sp", at(2_000));
        assert!(in_force(&overlay).is_empty());
        assert!(
            !overlay.put(stored("http://example.org/sp", "sp", 1_000)),
            "an older version noted late"
        );
        assert!(in_force(&overlay).is_empty());
        assert!(
            overlay.put(stored("http://example.org/sp", "sp", 3_000)),
            "revived"
        );
        assert_eq!(in_force(&overlay), ["sp"]);
        assert!(overlay.removals.is_empty(), "superseded by the revive");
    }

    /// D9's second flaw of option (a): a reload that read the parameter
    /// before its delete must not put it back, and the removal outlives the
    /// reload, so a late note of an older version arriving after it is still
    /// refused (audit F1).
    #[test]
    fn a_reload_that_read_before_a_delete_drops_it() {
        let mut overlay = TenantOverlay::default();
        overlay.put(noted(stored("http://example.org/sp", "sp", 1_000), 1));
        // The reload begins at since = 1, reads the parameter at 1_000, and
        // the delete (at 2_000) lands before it merges.
        overlay.remove("sp", at(2_000));
        let count = overlay.merge_reload(
            vec![stored("http://example.org/sp", "sp", 1_000)],
            Vec::new(),
            1,
        );
        assert_eq!(count, 0);
        assert!(in_force(&overlay).is_empty());
        overlay.merge_reload(Vec::new(), Vec::new(), 2);
        assert_eq!(overlay.removals.len(), 1, "a later reload keeps it");
        assert!(
            !overlay.put(noted(stored("http://example.org/sp", "sp", 1_500), 3)),
            "an older update's late note, after the reloads"
        );
        assert!(in_force(&overlay).is_empty());
    }

    /// A reload keeps what this process noted after it began, unless it read
    /// a newer version of the same id, and keeps every same-url definition.
    #[test]
    fn a_reload_keeps_later_notes_and_every_same_url_definition() {
        let mut overlay = TenantOverlay::default();
        overlay.put(noted(stored("http://example.org/sp", "fresh", 5_000), 7));
        overlay.put(noted(stored("http://example.org/x", "stale", 1_000), 3));
        let count = overlay.merge_reload(
            vec![
                stored("http://example.org/sp", "other", 4_000),
                stored("http://example.org/x", "stale", 2_000),
            ],
            Vec::new(),
            5,
        );
        assert_eq!(count, 3, "fresh (noted after 5), other and stale as read");
        assert_eq!(in_force(&overlay), ["stale", "fresh"]);
        let stale = overlay.defs.iter().find(|d| d.id() == "stale").unwrap();
        assert_eq!(
            stale.last_updated(),
            at(2_000),
            "the newer version read wins"
        );
    }

    /// SW19: a reload that read an id the overlay does not hold (retired by
    /// another instance, or deleted between the reload's id scan and its
    /// read) records it as a removal at the version it read, so a replay's
    /// older read of the id, noted after the reload or during it, is refused;
    /// a newer version still replaces the removal.
    #[test]
    fn a_reload_records_what_it_read_as_retired_against_an_older_read() {
        let mut overlay = TenantOverlay::default();
        overlay.put(stored("http://example.org/sp", "sp", 1_000));
        overlay.merge_reload(Vec::new(), vec![("sp".to_string(), at(2_000))], 0);
        assert!(in_force(&overlay).is_empty());
        assert!(
            !overlay.put(noted(stored("http://example.org/sp", "sp", 1_000), 1)),
            "the replay's read from before the retirement"
        );
        assert!(in_force(&overlay).is_empty());
        // Noted during a reload that then sees the retirement: dropped too.
        let mut during = TenantOverlay::default();
        during.put(noted(stored("http://example.org/sp", "sp", 1_000), 7));
        during.merge_reload(Vec::new(), vec![("sp".to_string(), at(2_000))], 5);
        assert!(in_force(&during).is_empty());
        assert!(
            overlay.put(noted(stored("http://example.org/sp", "sp", 3_000), 2)),
            "made active again"
        );
        assert_eq!(in_force(&overlay), ["sp"]);
    }

    /// SW19: a reload that read an id at a version older than a removal this
    /// process already holds keeps the newer removal, so a read between the
    /// two is still refused.
    #[test]
    fn a_reload_keeps_the_newer_of_two_removals() {
        let mut overlay = TenantOverlay::default();
        overlay.put(stored("http://example.org/sp", "sp", 1_000));
        overlay.remove("sp", at(3_000));
        overlay.merge_reload(Vec::new(), vec![("sp".to_string(), at(2_000))], 0);
        assert!(
            !overlay.put(noted(stored("http://example.org/sp", "sp", 2_500), 1)),
            "a read older than this process's own removal at 3_000"
        );
    }

    /// ADR-aacruzgon-0099: a follow of a read that began before a reload
    /// (noted at or below its `since`) of an id the reload did not list, as
    /// a deleted id is not, is dropped when the reload merges after the
    /// follow, and refused when it is put after the merge. A follow whose
    /// read began after the reload (the control) is kept in both orders, and
    /// so is a note of this process's own write.
    #[test]
    fn a_follow_of_a_read_older_than_a_reload_loses_to_it() {
        // The reload is in flight (since = 5) when the follows are put.
        let mut during = TenantOverlay::default();
        during.put(noted(stored("http://example.org/a", "stale", 1_000), 4));
        during.put(noted(stored("http://example.org/b", "fresh", 1_000), 6));
        let count = during.merge_reload(Vec::new(), Vec::new(), 5);
        assert_eq!(count, 1);
        assert_eq!(in_force(&during), ["fresh"], "the stale follow is dropped");
        assert_eq!(during.reloaded_since, Some(5));

        // The reload (since = 5) merged before the follows are put.
        let mut after = TenantOverlay::default();
        after.merge_reload(Vec::new(), Vec::new(), 5);
        assert!(
            !after.put(noted(stored("http://example.org/a", "stale", 1_000), 4)),
            "read before the reload began"
        );
        assert!(
            !after.put(noted(stored("http://example.org/a", "edge", 1_000), 5)),
            "a stamp equal to since was taken before the reload's load"
        );
        assert!(after.put(noted(stored("http://example.org/b", "fresh", 1_000), 6)));
        assert_eq!(in_force(&after), ["fresh"]);

        // A later reload with an older since never lowers it.
        after.merge_reload(after.defs.clone(), Vec::new(), 3);
        assert_eq!(after.reloaded_since, Some(5));
        assert!(!after.is_empty(), "kept for a tenant with nothing else");
        assert!(TenantOverlay::default().is_empty());
    }

    /// ADR-aacruzgon-0099 (audit F1): a follow noted before a reload began,
    /// of a version newer than the one that reload read of its id, was read
    /// after the reload read it, so it is kept, whether the reload merged
    /// first or merges after it. A follow of an id the reload did not see
    /// (a delete before its scan), or saw at the follow's version or later,
    /// is still held back, and a delete the reload read after the follow's
    /// version refuses it; a retirement it read before the follow's version
    /// does not.
    #[test]
    fn a_follow_newer_than_what_the_reload_read_of_its_id_is_kept() {
        let follow = |url: &str, id: &str, millis: i64| noted(stored(url, id, millis), 4);
        let reload = || {
            (
                vec![
                    stored("http://example.org/sp", "sp", 1_000),
                    stored("http://example.org/same", "same", 2_000),
                ],
                vec![
                    ("retired".to_string(), at(1_000)),
                    ("deleted".to_string(), at(3_000)),
                ],
            )
        };

        // The reload (since = 5) merged before the follows (stamped 4).
        let mut after = TenantOverlay::default();
        let (read, removed) = reload();
        after.merge_reload(read, removed, 5);
        assert!(
            after.put(follow("http://example.org/sp", "sp", 2_000)),
            "newer than the reload's read of sp"
        );
        assert!(
            !after.put(follow("http://example.org/same", "same", 2_000)),
            "the version the reload read"
        );
        assert!(
            !after.put(follow("http://example.org/unseen", "unseen", 2_000)),
            "an id the reload did not list"
        );
        assert!(
            after.put(follow("http://example.org/retired", "retired", 2_000)),
            "made active again after the retirement the reload read"
        );
        assert!(
            !after.put(follow("http://example.org/deleted", "deleted", 2_000)),
            "older than the delete the reload read"
        );
        let mut held = in_force(&after);
        held.sort();
        assert_eq!(held, ["retired", "same", "sp"]);
        let sp = after.defs.iter().find(|d| d.id() == "sp").unwrap();
        assert_eq!(sp.last_updated(), at(2_000), "the follow's version");

        // The follows put first, then the reload (since = 5) merges.
        let mut during = TenantOverlay::default();
        for (url, id) in [
            ("http://example.org/sp", "sp"),
            ("http://example.org/same", "same"),
            ("http://example.org/unseen", "unseen"),
            ("http://example.org/retired", "retired"),
            ("http://example.org/deleted", "deleted"),
        ] {
            during.put(follow(url, id, 2_000));
        }
        let (read, removed) = reload();
        during.merge_reload(read, removed, 5);
        let mut held = in_force(&during);
        held.sort();
        assert_eq!(held, ["retired", "same", "sp"], "the same outcome");
        let sp = during.defs.iter().find(|d| d.id() == "sp").unwrap();
        assert_eq!(sp.last_updated(), at(2_000), "the follow's version");
    }

    /// A removal is forgotten once a reload reads a newer version of its id
    /// (another instance revived it), and that version is in force.
    #[test]
    fn a_reload_of_a_newer_version_supersedes_a_removal() {
        let mut overlay = TenantOverlay::default();
        overlay.remove("sp", at(2_000));
        overlay.merge_reload(
            vec![stored("http://example.org/sp", "sp", 1_000)],
            Vec::new(),
            0,
        );
        assert!(in_force(&overlay).is_empty(), "older than the removal");
        assert_eq!(overlay.removals.len(), 1);
        overlay.merge_reload(
            vec![stored("http://example.org/sp", "sp", 3_000)],
            Vec::new(),
            0,
        );
        assert_eq!(in_force(&overlay), ["sp"]);
        assert!(overlay.removals.is_empty());
    }

    fn failing_on<'a>(
        bad: &'static str,
        loaded: &'a RefCell<Vec<String>>,
    ) -> impl FnMut(String) -> std::future::Ready<StorageResult<usize>> + 'a {
        move |tenant: String| {
            loaded.borrow_mut().push(tenant.clone());
            std::future::ready(if tenant == bad {
                Err(StorageError::Backend(BackendError::Internal {
                    backend_name: BACKEND_NAME.to_string(),
                    message: "injected".to_string(),
                    source: None,
                }))
            } else {
                Ok(2)
            })
        }
    }

    fn tenants() -> BTreeSet<String> {
        ["a", "b", "c"].map(String::from).into()
    }

    #[tokio::test]
    async fn a_refresh_continues_past_a_failed_tenant() {
        let loaded = RefCell::new(Vec::new());
        let reload = reload_each(&tenants(), false, failing_on("b", &loaded))
            .await
            .expect("a refresh does not fail on one tenant");
        assert_eq!(*loaded.borrow(), ["a", "b", "c"], "c is still reloaded");
        assert_eq!(
            reload,
            StoredSearchParameterReload {
                tenants: 3,
                definitions: 4,
                failed: 1,
            }
        );
    }

    #[tokio::test]
    async fn the_startup_load_stops_at_the_first_failure() {
        let loaded = RefCell::new(Vec::new());
        let result = reload_each(&tenants(), true, failing_on("b", &loaded)).await;
        assert!(result.is_err(), "startup is fail-fast");
        assert_eq!(*loaded.borrow(), ["a", "b"], "nothing after the failure");
    }
}

/// The partition-key scan's paging, against the node at
/// `HFS_TEST_CASSANDRA_URL` (skipped when unset).
#[cfg(test)]
mod node_tests {
    use super::*;
    use crate::backends::cassandra::session::Fault;
    use std::collections::BTreeSet;

    async fn backend() -> Option<CassandraBackend> {
        let url = std::env::var("HFS_TEST_CASSANDRA_URL")
            .ok()
            .filter(|url| !url.trim().is_empty())?;
        Some(
            CassandraBackend::connect(CassandraConfig {
                contact_points: vec![url],
                ..crate::backends::cassandra::test_support::test_config()
            })
            .await
            .expect("connect"),
        )
    }

    fn keys(rows: &[cdrs_tokio::types::rows::Row]) -> BTreeSet<(String, String)> {
        rows.iter()
            .map(|row| {
                (
                    row.get_r_by_name("tenant_id").expect("tenant_id"),
                    row.get_r_by_name("resource_type").expect("resource_type"),
                )
            })
            .collect()
    }

    /// Small pages return the same partition keys as one unpaged read, so
    /// the paging state is followed to the end.
    #[tokio::test]
    async fn the_partition_key_scan_follows_every_page() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let page_size = 7;
        // 16 partitions of its own (4 tenants by 4 types, one resource each),
        // so even an empty node gives more than two pages of 7.
        let version = crate::backends::cassandra::test_support::test_fhir_version();
        let types = ["Patient", "Observation", "Encounter", "Condition"];
        let run = uuid::Uuid::new_v4().simple().to_string();
        let tenants: Vec<crate::tenant::TenantContext> = (0..4)
            .map(|n| {
                crate::tenant::TenantContext::new(
                    crate::tenant::TenantId::new(format!("test-paging-{n}-{run}")),
                    crate::tenant::TenantPermissions::full_access(),
                )
            })
            .collect();
        for tenant in &tenants {
            for resource_type in types {
                crate::core::ResourceStorage::create(
                    &backend,
                    tenant,
                    resource_type,
                    serde_json::json!({ "resourceType": resource_type }),
                    version,
                )
                .await
                .expect("create");
            }
        }
        let whole = backend
            .session
            .rows(SELECT_TENANT_TYPES, Vec::new(), StatementKind::Read)
            .await
            .expect("unpaged");
        let paged = backend
            .session
            .rows_paged_by(
                SELECT_TENANT_TYPES,
                Vec::new(),
                StatementKind::Read,
                page_size,
            )
            .await
            .expect("paged");
        assert!(
            paged.len() > 2 * page_size as usize,
            "several pages: {} rows",
            paged.len()
        );
        assert_eq!(paged.len(), keys(&paged).len(), "no partition twice");
        // Only this test's own partitions are compared: other tests run at
        // the same time and both add partitions and, since Step 3's engine
        // deletes `resources_by_type` rows on update and delete, remove them
        // (a partition whose only row is deleted leaves `SELECT DISTINCT`,
        // checked on the 5.0.9 node). This test never removes its own.
        let ours = |set: BTreeSet<(String, String)>| -> BTreeSet<(String, String)> {
            set.into_iter()
                .filter(|(tenant, _)| {
                    tenant.starts_with("test-paging-") && tenant.ends_with(&format!("-{run}"))
                })
                .collect()
        };
        let (whole, paged) = (ours(keys(&whole)), ours(keys(&paged)));
        assert_eq!(whole.len(), 16, "this test's partitions, unpaged");
        assert_eq!(whole, paged, "a page was dropped");
        for tenant in &tenants {
            for resource_type in types {
                assert!(paged.contains(&(
                    tenant.tenant_id().as_str().to_string(),
                    resource_type.to_string()
                )));
            }
        }
    }

    fn tenant_context(case: &str) -> crate::tenant::TenantContext {
        crate::tenant::TenantContext::new(
            crate::tenant::TenantId::new(format!(
                "test-tombstone-{case}-{}",
                uuid::Uuid::new_v4().simple()
            )),
            crate::tenant::TenantPermissions::full_access(),
        )
    }

    fn search_parameter(code: &str) -> serde_json::Value {
        serde_json::json!({
            "resourceType": "SearchParameter",
            "url": format!("http://example.org/SearchParameter/{code}"),
            "name": code,
            "status": "active",
            "description": "A tenant-scan test",
            "code": code,
            "base": ["Patient"],
            "type": "token",
            "expression": "Patient.active",
        })
    }

    /// A refused scan (issue #74) lists the tenants from `resources`: a
    /// tenant with a SearchParameter, and one whose SearchParameter is
    /// deleted, since a soft delete leaves its row, but no tenant without
    /// one. One injected fault, so it writes no tombstones.
    #[tokio::test]
    async fn too_many_tombstones_list_the_tenants_from_resources() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let version = crate::backends::cassandra::test_support::test_fhir_version();
        let (with, deleted, without) = (
            tenant_context("with"),
            tenant_context("deleted"),
            tenant_context("without"),
        );
        let create = |tenant, resource_type, body| {
            crate::core::ResourceStorage::create(&backend, tenant, resource_type, body, version)
        };
        create(&with, "SearchParameter", search_parameter("a"))
            .await
            .expect("create");
        let gone = create(&deleted, "SearchParameter", search_parameter("b"))
            .await
            .expect("create");
        crate::core::ResourceStorage::delete(&backend, &deleted, "SearchParameter", gone.id())
            .await
            .expect("delete");
        create(
            &without,
            "Patient",
            serde_json::json!({ "resourceType": "Patient" }),
        )
        .await
        .expect("create");

        backend.session.inject_fault_on_first_page(
            StatementKind::Read,
            SELECT_TENANT_TYPES,
            Fault::FailWithTooManyTombstones,
        );
        let tenants = backend
            .stored_search_parameter_tenants()
            .await
            .expect("the fallback scan answers");
        assert!(tenants.contains(with.tenant_id().as_str()));
        assert!(tenants.contains(deleted.tenant_id().as_str()));
        assert!(!tenants.contains(without.tenant_id().as_str()));
    }

    /// Only the tombstone failure falls back, and a fallback that fails is
    /// an error too: startup must still stop then (ADR-aacruzgon-0041).
    #[tokio::test]
    async fn any_other_scan_failure_still_stops_the_load() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        backend.session.inject_fault_on_first_page(
            StatementKind::Read,
            SELECT_TENANT_TYPES,
            Fault::FailWithUnavailable,
        );
        // Armed before the first scan. If `Unavailable` wrongly fell back,
        // that scan would use up this fault and the second scan below, which
        // does fall back, would succeed.
        backend.session.inject_fault_on_first_page(
            StatementKind::Read,
            SELECT_RESOURCE_KEYS,
            Fault::FailWithUnavailable,
        );
        assert!(backend.stored_search_parameter_tenants().await.is_err());

        backend.session.inject_fault_on_first_page(
            StatementKind::Read,
            SELECT_TENANT_TYPES,
            Fault::FailWithTooManyTombstones,
        );
        assert!(backend.stored_search_parameter_tenants().await.is_err());
    }

    /// A refused id read (issue #79) takes the tenant's ids from `resources`:
    /// its own SearchParameter keys only, of which the point reads keep the
    /// live one. One injected fault, so it writes no tombstones.
    #[tokio::test]
    async fn too_many_tombstones_take_a_tenants_ids_from_resources() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let version = crate::backends::cassandra::test_support::test_fhir_version();
        let (tenant, other) = (tenant_context("ids"), tenant_context("ids-other"));
        let create = |tenant, code| {
            crate::core::ResourceStorage::create(
                &backend,
                tenant,
                "SearchParameter",
                search_parameter(code),
                version,
            )
        };
        let live = create(&tenant, "a").await.expect("create");
        let gone = create(&tenant, "b").await.expect("create");
        crate::core::ResourceStorage::delete(&backend, &tenant, "SearchParameter", gone.id())
            .await
            .expect("delete");
        create(&other, "c").await.expect("create");
        let tenant_id = tenant.tenant_id().as_str();

        let keys: BTreeSet<String> = backend
            .search_parameter_resource_keys(Some(tenant_id))
            .await
            .expect("the fallback scan answers")
            .iter()
            .map(|row| row.get_r_by_name("id").expect("id"))
            .collect();
        assert_eq!(
            keys,
            BTreeSet::from([live.id().to_string(), gone.id().to_string()]),
            "this tenant's keys, the soft-deleted one included, and no other tenant's"
        );

        backend.session.inject_fault_on_first_page(
            StatementKind::Read,
            SELECT_STORED_SEARCH_PARAMETER_IDS,
            Fault::FailWithTooManyTombstones,
        );
        let loaded = backend
            .load_stored_search_parameters(tenant_id)
            .await
            .expect("the load survives the refused id read");
        assert_eq!(loaded, 1, "the deleted one is dropped by its point read");
    }

    /// Only the tombstone failure falls back on the id read too, and a
    /// fallback that fails is an error (ADR-aacruzgon-0041).
    #[tokio::test]
    async fn any_other_id_read_failure_still_stops_the_load() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let tenant = tenant_context("ids-failure");
        let tenant_id = tenant.tenant_id().as_str();
        backend.session.inject_fault_on_first_page(
            StatementKind::Read,
            SELECT_STORED_SEARCH_PARAMETER_IDS,
            Fault::FailWithUnavailable,
        );
        // Armed before the first read. If `Unavailable` wrongly fell back,
        // that read would use up this fault and the second read below, which
        // does fall back, would succeed.
        backend.session.inject_fault_on_first_page(
            StatementKind::Read,
            SELECT_RESOURCE_KEYS,
            Fault::FailWithUnavailable,
        );
        assert!(
            backend
                .load_stored_search_parameters(tenant_id)
                .await
                .is_err()
        );

        backend.session.inject_fault_on_first_page(
            StatementKind::Read,
            SELECT_STORED_SEARCH_PARAMETER_IDS,
            Fault::FailWithTooManyTombstones,
        );
        assert!(
            backend
                .load_stored_search_parameters(tenant_id)
                .await
                .is_err()
        );
    }
}

/// Issues #74 and #79 against the real `tombstone_failure_threshold`: 101,000 row
/// tombstones in one partition, per test, in a keyspace of the test's own, so
/// no other test's scan and no later `hfs` boot on the node reads them. A test
/// that fails leaves that keyspace behind. They write that many tombstones, so
/// they never run by accident on a shared node;
/// they are skipped unless this is set, and fail if it names the shared dev
/// node's port:
///
/// - `HFS_TEST_CASSANDRA_TOMBSTONE_URL`: the node's `host:port`.
///
/// ```text
/// HFS_TEST_CASSANDRA_TOMBSTONE_URL=127.0.0.1:59142 \
///     cargo test -p helios-persistence --features cassandra --lib \
///     backends::cassandra::backend::tombstone_limit_tests -- --nocapture
/// ```
#[cfg(test)]
mod tombstone_limit_tests {
    use super::*;

    const URL: &str = "HFS_TEST_CASSANDRA_TOMBSTONE_URL";

    /// Tombstones to write: more than the node's default
    /// `tombstone_failure_threshold` by a margin, so that a few writes lost
    /// to a busy node (this runs beside the other tests) cannot fail the test.
    /// The check that the scan is refused shows the limit was still passed.
    const TOMBSTONES: usize = 101_000;

    /// How many of those writes may fail: still over the limit.
    const MAY_FAIL: usize = 999;

    /// The host port of the shared development node (`docker/cassandra`'s
    /// default), which these tests must never write to.
    const SHARED_DEV_NODE_PORT: &str = "59042";

    fn is_shared_dev_node(url: &str) -> bool {
        url.trim().rsplit(':').next() == Some(SHARED_DEV_NODE_PORT)
    }

    #[test]
    fn the_shared_dev_node_is_refused() {
        assert!(is_shared_dev_node("127.0.0.1:59042"));
        assert!(is_shared_dev_node(" localhost:59042 "));
        assert!(!is_shared_dev_node("127.0.0.1:59142"));
        assert!(!is_shared_dev_node("127.0.0.1"));
    }

    /// A keyspace of the test's own, holding the columns the reads under test
    /// use; the backend is only asked for tenants and ids, so it needs no
    /// other table.
    struct TestKeyspace {
        admin: CassandraBackend,
        backend: CassandraBackend,
        name: String,
    }

    impl TestKeyspace {
        async fn create() -> Option<Self> {
            let Some(url) = std::env::var(URL).ok().filter(|url| !url.trim().is_empty()) else {
                eprintln!("skipping: {URL} is not set");
                return None;
            };
            assert!(
                !is_shared_dev_node(&url),
                "{URL} is {url}, the shared dev node: these tests write {TOMBSTONES} tombstones \
                 each, so give them a node of their own"
            );
            let config = |keyspace: Option<&str>| {
                let mut config = CassandraConfig {
                    contact_points: vec![url.clone()],
                    ..crate::backends::cassandra::test_support::test_config()
                };
                if let Some(keyspace) = keyspace {
                    config.keyspace = keyspace.to_string();
                }
                config
            };
            let admin = CassandraBackend::connect(config(None))
                .await
                .expect("connect");
            let name = format!("test_tombstones_{}", uuid::Uuid::new_v4().simple());
            let ddl = |cql: String| {
                let session = &admin.session;
                async move {
                    session
                        .rows(&cql, Vec::new(), StatementKind::Write)
                        .await
                        .unwrap_or_else(|error| panic!("{cql}: {error:?}"));
                }
            };
            ddl(format!(
                "CREATE KEYSPACE {name} WITH replication = \
                 {{'class': 'NetworkTopologyStrategy', 'helios-dc1': 1}}"
            ))
            .await;
            ddl(format!(
                "CREATE TABLE {name}.resources_by_type (tenant_id text, resource_type text, \
                 last_updated timestamp, id text, PRIMARY KEY ((tenant_id, resource_type), \
                 last_updated, id)) WITH CLUSTERING ORDER BY (last_updated DESC, id DESC)"
            ))
            .await;
            ddl(format!(
                "CREATE TABLE {name}.resources (tenant_id text, resource_type text, id text, \
                 PRIMARY KEY ((tenant_id, resource_type, id)))"
            ))
            .await;
            let backend = CassandraBackend::connect(config(Some(&name)))
                .await
                .expect("connect to the test's keyspace");
            Some(Self {
                admin,
                backend,
                name,
            })
        }

        /// A `resources` row, and its `resources_by_type` row when
        /// `last_updated` is given.
        async fn insert(
            &self,
            tenant: &str,
            resource_type: &str,
            id: &str,
            last_updated: Option<i64>,
        ) {
            let session = &self.backend.session;
            session
                .rows(
                    "INSERT INTO resources (tenant_id, resource_type, id) VALUES (?, ?, ?)",
                    vec![
                        Value::from(tenant),
                        Value::from(resource_type),
                        Value::from(id),
                    ],
                    StatementKind::Write,
                )
                .await
                .expect("insert the resources row");
            if let Some(last_updated) = last_updated {
                session
                    .rows(
                        "INSERT INTO resources_by_type \
                         (tenant_id, resource_type, last_updated, id) VALUES (?, ?, ?, ?)",
                        vec![
                            Value::from(tenant),
                            Value::from(resource_type),
                            Value::from(last_updated),
                            Value::from(id),
                        ],
                        StatementKind::Write,
                    )
                    .await
                    .expect("insert the resources_by_type row");
            }
        }

        /// Row tombstones, as `write.rs`'s X1 delete writes them, at
        /// `last_updated` values below 2,000,000,000,000.
        async fn write_tombstones(&self, tenant: &str, resource_type: &str) {
            let delete = "DELETE FROM resources_by_type WHERE tenant_id = ? \
                          AND resource_type = ? AND last_updated = ? AND id = ?";
            let started = std::time::Instant::now();
            let failed = stream::iter(0..TOMBSTONES)
                .map(|n| {
                    let session = &self.backend.session;
                    async move {
                        session
                            .rows(
                                delete,
                                vec![
                                    Value::from(tenant),
                                    Value::from(resource_type),
                                    Value::from(2_000_000_000_000_i64 - n as i64),
                                    Value::from(format!("t{n}")),
                                ],
                                StatementKind::Write,
                            )
                            .await
                            .is_err()
                    }
                })
                .buffer_unordered(64)
                .filter(|failed| std::future::ready(*failed))
                .count()
                .await;
            assert!(failed <= MAY_FAIL, "{failed} tombstones were not written");
            eprintln!("{TOMBSTONES} tombstones in {:?}", started.elapsed());
        }

        /// Whether the node refuses `cql` for its tombstones: the check that
        /// makes each test not vacuous.
        async fn refuses(&self, cql: &str, values: Vec<Value>) -> bool {
            match self
                .backend
                .session
                .rows_paged(cql, values, StatementKind::Read)
                .await
            {
                Err(error) => {
                    assert!(
                        is_too_many_tombstones(&error),
                        "{cql} failed some other way: {error:?}"
                    );
                    true
                }
                Ok(_) => false,
            }
        }

        async fn remove(self) {
            self.admin
                .session
                .rows(
                    &format!("DROP KEYSPACE {}", self.name),
                    Vec::new(),
                    StatementKind::Write,
                )
                .await
                .expect("drop the test's keyspace");
        }
    }

    /// Issue #74's shape: a partition with no live row, as a type whose every
    /// resource was deleted is, so the tenant scan counts all its tombstones.
    #[tokio::test]
    async fn a_partition_over_the_limit_does_not_stop_the_tenant_scan() {
        let Some(keyspace) = TestKeyspace::create().await else {
            return;
        };
        let tenant = "test-tombstone-limit";
        keyspace
            .insert(tenant, "SearchParameter", "sp", Some(1000))
            .await;
        keyspace.write_tombstones(tenant, "Encounter").await;
        assert!(
            keyspace.refuses(SELECT_TENANT_TYPES, Vec::new()).await,
            "the partition-key scan passed, so the node's limit is not 100,000"
        );

        let tenants = keyspace
            .backend
            .stored_search_parameter_tenants()
            .await
            .expect("the tenant list survives the tombstones");
        assert_eq!(tenants.into_iter().collect::<Vec<_>>(), [tenant]);
        keyspace.remove().await;
    }

    /// Issue #79's shape: a live row at the head of the tenant's
    /// SearchParameter partition and the tombstones behind it, as updates
    /// leave them, so the tenant scan passes and only the id read is refused.
    #[tokio::test]
    async fn updates_over_the_limit_do_not_stop_a_tenants_id_read() {
        let Some(keyspace) = TestKeyspace::create().await else {
            return;
        };
        let tenant = "test-tombstone-updates";
        keyspace
            .insert(tenant, "SearchParameter", "sp", Some(3_000_000_000_000))
            .await;
        keyspace
            .insert("test-tombstone-other", "SearchParameter", "foreign", None)
            .await;
        // Another type of the same tenant: the scan must not keep it, or it
        // would hold, and point-read, every resource the tenant has.
        keyspace
            .insert(tenant, "Patient", "not-a-search-parameter", None)
            .await;
        keyspace.write_tombstones(tenant, "SearchParameter").await;
        assert!(
            !keyspace.refuses(SELECT_TENANT_TYPES, Vec::new()).await,
            "the live row at the head should stop the tenant scan there"
        );
        assert!(
            keyspace
                .refuses(
                    SELECT_STORED_SEARCH_PARAMETER_IDS,
                    vec![Value::from(tenant), Value::from("SearchParameter")],
                )
                .await,
            "the id read passed, so the node's limit is not 100,000"
        );

        let ids = keyspace
            .backend
            .stored_search_parameter_ids(tenant)
            .await
            .expect("the id read survives the tombstones");
        assert_eq!(ids.into_iter().collect::<Vec<_>>(), ["sp"]);
        keyspace.remove().await;
    }
}
