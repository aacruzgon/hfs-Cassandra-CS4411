//! [`SearchProvider`] and [`SearchCapabilityProvider`] for
//! [`CassandraBackend`].
//!
//! `search` and `search_count` validate the query (row 6.1), then serve
//! `_id`, `_lastUpdated`, the unfiltered type search and the date, token
//! and URI parameters, each through its module.
//! `supports_search` answers the declared `BasicSearch`, which Step 6's
//! last commit declares (roadmap Step 7, ADR-aacruzgon-0085, 0104), so
//! `/metadata` lists `search-type`, and `serves_search_param` picks the
//! parameters it lists: the token, date and URI ones, less those `validate`
//! refuses by name, plus `_list` (and `_in` from R5), which REST asks about
//! as `_id`.
//! `search_param_registry` is real from Step 2 on, because the
//! CapabilityStatement, batch, compartment, `$everything`, bulk export and
//! SQL-on-FHIR all call it, with or without search (roadmap Step 2, item 2.3).
//!
//! The capability declaration is the design's: token, date and URI
//! parameters with no modifiers, `_id`, `_lastUpdated`, `_tag`, `_profile` and
//! `_security`, `_count` and cursor paging, `_total`; no `_include`,
//! `_revinclude`, offset paging or sorting (`cassandra-discussion.md`,
//! "Structs and enums": `SearchParamFullCapability`, `PaginationCapability`).
//!
//! # The interface the per-type modules implement
//!
//! Step 6 is written by several people in parallel (#127): this file is the
//! framework (#128), and `search/token.rs` (6a, #130), `search/date.rs` (6b,
//! #132), `search/uri.rs` (6c, #131) and `search/paging.rs` (6d, #129) plug
//! into it. The contract is ADR-anastasiabryz-0001:
//!
//! - each module turns one [`SearchParameter`](crate::types::SearchParameter), with all its comma values,
//!   into a [`ParamPlan`] through its `compile` function;
//! - the framework picks the driving plan by [`Drive`] (C5's order), streams
//!   its [`Candidate`]s, checks the others with [`ParamPlan::contains`], runs
//!   the tag check, the residuals ([`ParamPlan::residual`]) and the candidate
//!   cap ([`CandidateBudget`]), and queues repair (walkthrough 5.1, 5.8);
//! - only `paging.rs` encodes or decodes a cursor.
//!
//! A change to this contract goes through #128 and is announced on every
//! module issue before it merges.

mod date;
mod engine;
mod last_updated;
mod paging;
mod planner;
mod residual;
mod token;
mod uri;

use std::collections::HashSet;
use std::sync::Arc;

use async_trait::async_trait;
use cdrs_tokio::types::IntoRustByName;
use cdrs_tokio::types::rows::Row;
use cdrs_tokio::types::value::Value;
use chrono::{DateTime, Utc};
use futures::future;
use futures::stream::{self, BoxStream, StreamExt, TryStreamExt};
use parking_lot::{Mutex, RwLock};

use super::backend::CassandraBackend;
use super::errors::{BACKEND_NAME, map_driver_error, unsupported};
use super::index_keys::IndexKey;
use super::read::ResourceRow;
use super::repair::{RepairContext, StaleIndexRow};
use super::session::{CassandraSession, StatementKind};
use crate::core::capabilities::{
    GlobalSearchCapabilities, ResourceSearchCapabilities, SearchCapabilityProvider,
};
use crate::core::{SearchProvider, SearchResult};
use crate::error::{BackendError, SearchError, StorageError, StorageResult};
use crate::search::{ExtractedValue, SearchParameterDefinition, SearchParameterRegistry};
use crate::tenant::TenantContext;
use crate::types::{
    ContainedMode, IncludeType, Page, PageInfo, PaginationCapability, ResultModeCapability,
    SearchParamFullCapability, SearchParamType, SearchQuery, SortDirection, SpecialSearchParam,
    StoredResource, SummaryMode,
};
use last_updated::{LastUpdatedFilter, Slice};
use paging::{Order, OrderKey, Position};
use planner::{Checks, Compiled, Driver};

/// One index row as read, for the tag check and for repair.
///
/// `key` is built from the stored columns, never passed through `index_text`
/// again: a stored value is already what `index_text` produced
/// (ADR-aacruzgon-0079). The fields are the arguments of
/// [`StaleIndexRow::new`](super::repair::StaleIndexRow::new).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct FoundRow {
    pub(crate) key: IndexKey,
    /// The row's `last_updated`; `None` for `date_index` and
    /// `date_index_by_end`, whose key has none.
    pub(crate) last_updated: Option<DateTime<Utc>>,
    /// The row's tag, checked against `resources.version_id`.
    pub(crate) version_id: i32,
}

/// One resource a plan's stream yields: where it sits in the stream's order,
/// its id, and every index row of it read at that order key (for example its
/// rows in both the named system's and the `IMPLICIT` partition).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Candidate {
    pub(crate) order: OrderKey,
    pub(crate) id: String,
    pub(crate) rows: Vec<FoundRow>,
}

/// A candidate after the tag check: its R1 row, and the values the framework
/// extracted from it once (under the resource's own `fhir_version` and the
/// tenant's registry, on the write path's large-stack thread in debug
/// builds), which the date and compartment residuals both read. `extracted`
/// is empty when no residual needs it.
#[derive(Debug, Clone)]
pub(crate) struct LoadedResource {
    pub(crate) row: ResourceRow,
    pub(crate) extracted: Vec<ExtractedValue>,
}

/// How strongly a plan can drive a search with several parameters: C5's
/// fixed order (walkthrough 5.8, ADR-aacruzgon-0027), most specific first.
/// The planner takes the lowest across the whole query; ties go by query
/// order.
// Outside tests the date, token (#130) and URI (#131) plans build
// `DateOnly`, `SystemCode`, `IdentityUri`, `Shared` and `SystemOnly`. `Id`
// and `LastUpdated` stay unbuilt: they record C5's order, and the planner
// serves `_id` and `_lastUpdated` itself (`planner::choose`).
#[allow(dead_code)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Drive {
    /// `_id`'s place in C5's order (walkthrough 5.4). No plan returns it:
    /// the planner drives `_id` itself (`Driver::Ids`).
    Id,
    /// Token `system|code` and `|code`.
    SystemCode,
    /// URI: a canonical resource's own `url` (walkthrough 5.8's list).
    IdentityUri,
    /// Token `code`; `_profile`, `_source` and every other URI.
    Shared,
    /// Token `system|`.
    SystemOnly,
    /// `_lastUpdated`'s place in C5's order (5.5): it drives only when
    /// nothing above is present. No plan returns it: the planner scans by
    /// type for it itself (`Driver::TypeScan`).
    LastUpdated,
    /// Date: drives only when every parameter is a date (G20); otherwise it
    /// is a residual.
    DateOnly,
}

/// Counts the distinct candidates a search point-reads (R1) for one page or
/// one `search_count`, against the candidate cap (G27, ADR-anastasiabryz-0002).
///
/// Only the framework charges it, at the one place R1 is read for a
/// candidate. Modules never do: neither their index reads nor their
/// `contains` point reads are candidates point-read. A search is of one
/// resource type, so the id alone tells candidates apart.
#[derive(Debug)]
pub(crate) struct CandidateBudget {
    max: usize,
    seen: Mutex<HashSet<String>>,
}

impl CandidateBudget {
    pub(crate) fn new(max: usize) -> Self {
        Self {
            max,
            seen: Mutex::new(HashSet::new()),
        }
    }

    /// Counts one R1 read of `id`; reading the same id again costs nothing.
    /// Past the cap it is `TooManyResults`, which REST answers with 422.
    pub(crate) fn charge(&self, id: &str) -> Result<(), SearchError> {
        let mut seen = self.seen.lock();
        seen.insert(id.to_string());
        if seen.len() > self.max {
            return Err(SearchError::TooManyResults {
                count: seen.len(),
                max: self.max,
            });
        }
        Ok(())
    }

    /// How many distinct candidates have been charged.
    #[allow(dead_code)] // Only tests read it.
    pub(crate) fn used(&self) -> usize {
        self.seen.lock().len()
    }
}

/// Index rows a plan read but could not decode. A plan skips such a row,
/// never returns it and never fails the search for it, and records it here;
/// the framework hands each one to the request's repair context, which logs
/// and counts it (`RepairContext::skip_undecodable`, `repair.rs`).
#[derive(Debug, Default)]
pub(crate) struct Undecodable(Mutex<Vec<(&'static str, String)>>);

impl Undecodable {
    /// Records one row of `table` that could not be decoded. `error` is
    /// logged as is, so it must name no indexed value: a token code or a URI
    /// can be an identifier.
    pub(crate) fn skip(&self, table: &'static str, error: impl Into<String>) {
        self.0.lock().push((table, error.into()));
    }

    /// Hands every recorded row to `repairs`.
    fn drain_into(&self, repairs: &mut RepairContext) {
        for (table, error) in self.0.lock().drain(..) {
            repairs.skip_undecodable(table, &error);
        }
    }

    /// Hands every recorded row to `repairs`; with none, as for a count,
    /// to a context that only logs them, since it never runs.
    fn drain_or_log(&self, repairs: Option<&mut RepairContext>, tenant_id: &str) {
        match repairs {
            Some(repairs) => self.drain_into(repairs),
            None => self.drain_into(&mut RepairContext::new(tenant_id)),
        }
    }
}

/// What every read of a search needs.
#[allow(dead_code)] // No plan reads `budget`: only the framework charges the cap.
pub(crate) struct ReadCtx<'a> {
    pub(crate) tenant: &'a TenantContext,
    pub(crate) resource_type: &'a str,
    pub(crate) session: &'a CassandraSession,
    pub(crate) budget: &'a CandidateBudget,
    /// Rows each index read asks for (`LIMIT`): a batch size, not the page
    /// size (walkthrough 5.1, step 6), the same for every plan.
    pub(crate) batch_rows: usize,
    /// Where a plan records an index row it could not decode.
    pub(crate) undecodable: &'a Undecodable,
}

/// What a module's `compile` gets besides the parameter itself.
pub(crate) struct CompileCtx<'a> {
    pub(crate) resource_type: &'a str,
    /// The parameter's registered definition, when the tenant's registry has
    /// one (an identity URI is recognised by its expression, walkthrough 5.8).
    pub(crate) definition: Option<&'a SearchParameterDefinition>,
}

/// One parameter of a search, compiled by its module (ADR-anastasiabryz-0001).
#[allow(dead_code)] // Only tests call `param` so far.
#[async_trait]
pub(crate) trait ParamPlan: Send + Sync {
    /// The parameter's name.
    fn param(&self) -> &str;

    /// Its rank as a driver.
    fn drive(&self) -> Drive;

    /// The order its stream is in, which the framework passes to
    /// `paging::decode` for the request's cursor and uses to start the first
    /// page (#128, item 4: "the plan says which"). Default:
    /// `(last_updated DESC, id DESC)`; a date plan returns its table's order.
    ///
    /// The framework reads it from the plan that drives the search only. A
    /// date plan beside a token, or a second date, still returns its date
    /// order, and the framework ignores it.
    fn order(&self) -> Order {
        Order::Default
    }

    /// Its candidates strictly after `from`, in `from`'s order, merged across
    /// its partitions and OR values and collapsed on the order key. Each CQL
    /// read asks for `ctx.batch_rows` rows (`LIMIT`, a batch size, not the
    /// page size) through [`CassandraSession::rows`]. An index row it cannot
    /// decode is skipped and recorded in `ctx.undecodable`.
    ///
    /// Only the driving plan streams. A date plan drives only in a search of
    /// dates alone (G20); beside any other parameter, it is a residual.
    fn stream<'a>(
        &'a self,
        ctx: &'a ReadCtx<'a>,
        from: &'a Position,
    ) -> BoxStream<'a, StorageResult<Candidate>>;

    /// Whether a candidate another plan drives matches this parameter: the
    /// clustering point reads at `last_updated = ? AND id = ?`, one per
    /// partition and per OR value, ORed (walkthrough 5.8).
    ///
    /// The framework calls it for token and URI plans only. A date plan
    /// beside another parameter is checked by its `residual(loaded, None)`
    /// alone, since the date tables have no `last_updated` to point-read, so
    /// its `contains` is never called and can return `true`.
    async fn contains(
        &self,
        ctx: &ReadCtx<'_>,
        last_updated: DateTime<Utc>,
        id: &str,
    ) -> StorageResult<bool>;

    /// The residual check on the loaded resource. Default: it matches.
    ///
    /// It decides from its arguments alone. A resumed page compiles a new
    /// plan, and the framework checks several candidates at once
    /// (ADR-anastasiabryz-0005), so state kept in the plan between calls is
    /// lost or raced.
    ///
    /// `loaded.extracted` holds the resource's values, extracted once per
    /// candidate after the tag check, and only when a residual reads values:
    /// a compartment, or a date parameter other than `_lastUpdated`.
    /// Otherwise it is empty.
    ///
    /// `at` is where the candidate sits in the stream's order: `Some` only
    /// for the plan that drives the search, and `None` for a plan checked
    /// beside another driver. Without it, two rows of one resource give a
    /// date plan identical inputs. With it, the driving date plan can apply
    /// walkthrough 5.7's "first matching row" rule (the design's,
    /// ADR-aacruzgon-0027) within a page, on a resumed page and across
    /// `ne`'s two tables. Whether the date plan's `residual` is where the
    /// rule is enforced stays Diya's call for 6b (#128, open choice 4).
    /// Within one page, the framework keeps a resource once whatever the
    /// residuals return, as the spec requires (bundle.html#bundle-unique and
    /// `bdl-7`, in R4, R4B and R5); across pages, the rule is the driving
    /// plan's. A check beside the driver gets `None`,
    /// not the driver's position: a second date judged by the first date's
    /// position would drop a real match.
    fn residual(&self, _loaded: &LoadedResource, _at: Option<&OrderKey>) -> bool {
        true
    }
}

/// The parameter types Cassandra serves (design, scope table).
pub(super) const SUPPORTED_PARAM_TYPES: [SearchParamType; 3] = [
    SearchParamType::Token,
    SearchParamType::Date,
    SearchParamType::Uri,
];

/// `_count`'s ceiling, which REST already applies (`HFS_MAX_PAGE_SIZE`,
/// default 1000); the backend adds none of its own (C6, ADR-aacruzgon-0027).
const MAX_PAGE_SIZE: u32 = 1000;
/// Page size when the request names none, as every other backend declares.
const DEFAULT_PAGE_SIZE: u32 = 20;

/// The special parameters Cassandra serves: `_id` and `_lastUpdated`, and the
/// token and URI metadata parameters (C1, ADR-aacruzgon-0027). `_source` is
/// served too but has no variant here.
fn special_params() -> Vec<SpecialSearchParam> {
    vec![
        SpecialSearchParam::Id,
        SpecialSearchParam::LastUpdated,
        SpecialSearchParam::Tag,
        SpecialSearchParam::Profile,
        SpecialSearchParam::Security,
    ]
}

/// Entry validation, which `search()` and `search_count()` both run before
/// anything is read (roadmap Step 6, "Entry validation in order";
/// `coverage.md` section 6). The first refusal wins, in this order:
///
/// 1. the shared gates, so a value is refused here as on every backend:
///    `validate_date_values` (400 `InvalidDateValue`),
///    `validate_value_presence` (400 `EmptyValue`) and
///    `reject_unsupported_metadata_modifier` (400 `UnsupportedModifier`);
/// 2. `_text` and `_content` (501 `TextSearchNotAvailable`), `_filter`, and
///    `_contained=true|both` (501 `UnsupportedCapability`), by name and
///    before the type check, which would otherwise answer 400 for R4's
///    string-typed `_text` and `_content` and R5's special-typed `_content`
///    and `_filter` (C10, C11). `_contained` gets the
///    501 and issue `not-supported` that REST gives first for a backend
///    without `supports_contained_search` (`rest/src/handlers/search.rs`,
///    and the compartment handler's `validate_out_of_band`). `_containedType`
///    only says what a contained match returns, so without `_contained` it
///    changes nothing and is not refused;
/// 3. a parameter type other than token, date and URI (400
///    `UnsupportedParameterType`);
/// 4. any modifier (400 `UnsupportedModifier`);
/// 5. `_include` or `_revinclude` (501 `IncludeNotSupported`);
/// 6. `_offset`, and a `_sort` other than the search's native order (400
///    `QueryParseError`; C9).
///
/// `query.compartment` and `query.fhir_version` are residual filters and are
/// never refused (ADR-aacruzgon-0026).
pub(super) fn validate(query: &SearchQuery) -> StorageResult<()> {
    crate::search::validate_date_values(query)?;
    crate::search::validate_value_presence(query)?;
    crate::search::reject_unsupported_metadata_modifier(query)?;

    if let Some(refusal) = query
        .parameters
        .iter()
        .find_map(|param| refusal_by_name(&param.name))
    {
        return Err(refusal);
    }
    if query.contained != ContainedMode::Off {
        return Err(unsupported("_contained"));
    }

    if let Some(param) = query
        .parameters
        .iter()
        .find(|param| !SUPPORTED_PARAM_TYPES.contains(&param.param_type))
    {
        return Err(SearchError::UnsupportedParameterType {
            param_type: param.param_type.to_string(),
        }
        .into());
    }

    if let Some((param, modifier)) = query
        .parameters
        .iter()
        .find_map(|param| param.modifier.as_ref().map(|modifier| (param, modifier)))
    {
        return Err(SearchError::UnsupportedModifier {
            modifier: modifier.to_string(),
            param_type: param.param_type.to_string(),
        }
        .into());
    }

    if let Some(include) = query.includes.first() {
        let operation = match include.include_type {
            IncludeType::Include => "_include",
            IncludeType::Revinclude => "_revinclude",
        };
        return Err(SearchError::IncludeNotSupported {
            operation: operation.to_string(),
        }
        .into());
    }

    if query.offset.is_some() {
        return Err(SearchError::QueryParseError {
            message: "_offset is not supported: Cassandra pages by cursor only".to_string(),
        }
        .into());
    }
    if !sort_is_native(query) {
        return Err(SearchError::QueryParseError {
            message: "_sort is not supported: Cassandra returns its native order only \
                      (none, or -_lastUpdated where that is the order)"
                .to_string(),
        }
        .into());
    }
    Ok(())
}

/// The refusal [`validate`] gives a parameter for its name alone, whatever
/// its type: `_text` and `_content` 501 `TextSearchNotAvailable`, `_filter`
/// 501 `UnsupportedCapability` (step 2 of `validate`). R4 types `_text` and
/// `_content` `string` and R4B's bundle types `_filter` `token`, so the type
/// alone does not say.
fn refusal_by_name(name: &str) -> Option<StorageError> {
    match name {
        "_text" | "_content" => Some(SearchError::TextSearchNotAvailable.into()),
        "_filter" => Some(unsupported("_filter")),
        _ => None,
    }
}

/// [`SearchProvider::serves_search_param`]'s answer, which `/metadata`
/// reads (`build_search_params`): a parameter is served when its type is
/// one of [`SUPPORTED_PARAM_TYPES`] and [`refusal_by_name`] has no refusal
/// for it. Every modifier is refused, but the hook is asked about a
/// parameter without one, and `modifiers_for_param_type` advertises none.
///
/// The answer follows [`validate`], not the modules. Since 6c (#166,
/// `f97573dc5`) every type it answers `true` for has a module, URI
/// included, so the two agree.
fn serves_param(code: &str, param_type: SearchParamType) -> bool {
    refusal_by_name(code).is_none() && SUPPORTED_PARAM_TYPES.contains(&param_type)
}

/// The `searchParam` list of `resource_search_capabilities`: each definition
/// [`serves_param`] serves, once per code, the first one kept. So it agrees
/// with `serves_search_param` and [`validate`], by-name refusals included
/// (R4B's bundle types `_filter` `token`). No modifiers: every one is
/// refused with 400 (design, rejection).
fn capability_params<'a>(
    definitions: impl IntoIterator<Item = &'a SearchParameterDefinition>,
) -> Vec<SearchParamFullCapability> {
    let mut search_params: Vec<SearchParamFullCapability> = Vec::new();
    for param in definitions {
        if !serves_param(&param.code, param.param_type)
            || search_params.iter().any(|p| p.name == param.code)
        {
            continue;
        }
        search_params.push(
            SearchParamFullCapability::new(&param.code, param.param_type)
                .with_definition(&param.url),
        );
    }
    search_params
}

/// Whether `query`'s `_sort` asks for the order the search returns anyway
/// (C9): no `_sort`, or exactly `-_lastUpdated` when the order is
/// `(last_updated DESC, id DESC)`. That is every search except a date-only
/// one sliced on a date table: one whose parameters are all dates, none of
/// them `_lastUpdated` (which, when present, is sliced instead; G20).
fn sort_is_native(query: &SearchQuery) -> bool {
    match query.sort.as_slice() {
        [] => true,
        [sort] => {
            let date_table = !query.parameters.is_empty()
                && query.parameters.iter().all(|param| {
                    param.param_type == SearchParamType::Date && param.name != "_lastUpdated"
                });
            sort.parameter == "_lastUpdated"
                && sort.direction == SortDirection::Descending
                && !date_table
        }
        _ => false,
    }
}

fn pagination() -> Vec<PaginationCapability> {
    vec![
        PaginationCapability::Count,
        PaginationCapability::Cursor,
        PaginationCapability::MaxPageSize(MAX_PAGE_SIZE),
        PaginationCapability::DefaultPageSize(DEFAULT_PAGE_SIZE),
    ]
}

#[async_trait]
impl SearchProvider for CassandraBackend {
    /// From the declared [`BackendCapability::BasicSearch`], as S3 answers
    /// (#514): one declaration, which `/metadata` reads. Cassandra declares
    /// it in Step 6's last commit (Step 7's phase 4, ADR-aacruzgon-0085,
    /// 0104), so this is `true`, and `/metadata` lists `search-type` and the
    /// parameters `serves_search_param` answers `true` for (roadmap row 7.2).
    /// It lists no `searchInclude` or `searchRevInclude`, since no reference
    /// parameter is served.
    ///
    /// [`BackendCapability::BasicSearch`]: crate::core::BackendCapability::BasicSearch
    fn supports_search(&self) -> bool {
        crate::core::Backend::supports(self, crate::core::BackendCapability::BasicSearch)
    }

    /// Token, date and URI parameters, less `_text`, `_content` and
    /// `_filter`, which [`validate`] refuses by name whatever their type
    /// ([`serves_param`]). So no reference parameter is in
    /// `searchInclude`/`searchRevInclude`, as `_include` and `_revinclude`
    /// are refused too, and none is in `searchParam` other than `_in`, which
    /// REST types `reference` and lists from R5. REST asks about `_in` and
    /// `_list` as `_id` (token), so both are listed
    /// (`crates/rest/src/handlers/capabilities.rs`, `build_search_params`
    /// and `build_common_search_params`). `_contained` and `_containedType`
    /// are never asked: `supports_contained_search` is `false`, so REST
    /// leaves them out. REST asks this only while
    /// [`supports_search`](Self::supports_search) is `true`.
    fn serves_search_param(
        &self,
        _resource_type: &str,
        code: &str,
        param_type: SearchParamType,
    ) -> bool {
        serves_param(code, param_type)
    }

    async fn search(
        &self,
        tenant: &TenantContext,
        query: &SearchQuery,
    ) -> StorageResult<SearchResult> {
        // The repair phase's deadline comes out of this search's time
        // (`repair.rs`, "Step 6's contract").
        let deadline = self.search_deadline();
        validate(query)?;
        let Some(plan) = Plan::of(query) else {
            return Err(unsupported("search"));
        };
        // `_count=0` behaves as `_summary=count` (`cassandra-discussion.md`,
        // "`_count=0` and `count`"): a total and no entries, so no page is
        // read. REST turns `_summary=count` into `_total=accurate`.
        let count_only = query.count == Some(0) || query.summary == Some(SummaryMode::Count);
        let mut result = if count_only {
            self.check_cursor(tenant, query, &plan)?;
            SearchResult::new(Page::new(Vec::new(), PageInfo::end()))
        } else {
            match &plan {
                Plan::Unfiltered | Plan::TypeScan => {
                    self.type_search(tenant, query, &Checks::none(), deadline)
                        .await?
                }
                Plan::Ids(ids) => self.id_search(tenant, query, ids, &Checks::none()).await?,
                Plan::Modules => {
                    let compiled = self.compile_modules(tenant, query)?;
                    let driver = choose_driver(query, &compiled);
                    let checks = Checks::besides(&compiled, driver);
                    match driver {
                        Driver::Plan(index) => {
                            let plan = compiled[index].plan.as_ref();
                            self.plan_search(tenant, query, plan, &checks, deadline)
                                .await?
                        }
                        Driver::Ids => {
                            self.id_search(tenant, query, &id_set(query), &checks)
                                .await?
                        }
                        Driver::TypeScan => {
                            self.type_search(tenant, query, &checks, deadline).await?
                        }
                    }
                }
            }
        };
        // The page as usual, plus one `search_count` of the same query
        // (walkthrough 5.9); `_total=none` or absent computes none. For
        // `_count=0` and `_summary=count` the count is the answer, so its
        // error is the search's; for `_total`, a count past the cap leaves
        // the total out (ADR-aacruzgon-0108).
        if count_only {
            result.total = Some(self.search_count(tenant, query).await?);
        } else if query.wants_total() {
            result.total = total_unless_past_the_cap(self.search_count(tenant, query).await)?;
        }
        Ok(result)
    }

    async fn search_count(
        &self,
        tenant: &TenantContext,
        query: &SearchQuery,
    ) -> StorageResult<u64> {
        validate(query)?;
        match Plan::of(query) {
            Some(Plan::Unfiltered) => match query.stored_fhir_version() {
                // `count(tenant, Some(type))`, no tag check (walkthrough 5.9, G7).
                None => {
                    self.count_resources(tenant, Some(&query.resource_type))
                        .await
                }
                Some(version) => {
                    self.count_type_version(tenant, &query.resource_type, version)
                        .await
                }
            },
            // The stream of 5.1 run to the end, with tag checks, under the
            // cap; a filtered `search_count` queues no repairs (5.9).
            Some(Plan::TypeScan) => self.type_count(tenant, query, &Checks::none()).await,
            Some(Plan::Ids(ids)) => self.id_count(tenant, query, &ids, &Checks::none()).await,
            Some(Plan::Modules) => {
                let compiled = self.compile_modules(tenant, query)?;
                let driver = choose_driver(query, &compiled);
                let checks = Checks::besides(&compiled, driver);
                match driver {
                    Driver::Plan(index) => {
                        let plan = compiled[index].plan.as_ref();
                        self.plan_count(tenant, query, plan, &checks).await
                    }
                    Driver::Ids => self.id_count(tenant, query, &id_set(query), &checks).await,
                    Driver::TypeScan => self.type_count(tenant, query, &checks).await,
                }
            }
            None => Err(unsupported("search_count")),
        }
    }

    /// The tenant's registry: the shared base plus that tenant's stored
    /// overlay, built on first use and cached.
    fn search_param_registry(
        &self,
        tenant: &TenantContext,
    ) -> Arc<RwLock<SearchParameterRegistry>> {
        self.registries.for_tenant(tenant.tenant_id().as_str())
    }
}

impl SearchCapabilityProvider for CassandraBackend {
    fn resource_search_capabilities(
        &self,
        resource_type: &str,
    ) -> Option<ResourceSearchCapabilities> {
        let (params, common_params) = {
            let registry = self.registries.base().read();
            (
                registry.get_active_params(resource_type),
                registry.get_active_params("Resource"),
            )
        };
        if params.is_empty() && common_params.is_empty() {
            return None;
        }

        let search_params = capability_params(
            params
                .iter()
                .chain(common_params.iter())
                .map(|param| param.as_ref()),
        );

        Some(
            ResourceSearchCapabilities::new(resource_type)
                .with_special_params(special_params())
                .with_pagination_capabilities(pagination())
                .with_result_mode_capabilities(vec![ResultModeCapability::Total])
                .with_param_list(search_params),
        )
    }

    fn global_search_capabilities(&self) -> GlobalSearchCapabilities {
        GlobalSearchCapabilities::new()
            .with_special_params(special_params())
            .with_pagination(pagination())
    }
}

#[cfg(test)]
mod tests {
    use futures::StreamExt;

    use super::*;
    use crate::error::BackendError;
    use crate::error::StorageError;
    use crate::types::SearchParameter;

    /// A plan that matches nothing: proves a module can implement
    /// [`ParamPlan`] as written (the interface PR's compile-only check).
    struct NoMatches;

    #[async_trait]
    impl ParamPlan for NoMatches {
        fn param(&self) -> &str {
            "status"
        }

        fn drive(&self) -> Drive {
            Drive::Shared
        }

        fn stream<'a>(
            &'a self,
            _ctx: &'a ReadCtx<'a>,
            _from: &'a Position,
        ) -> BoxStream<'a, StorageResult<Candidate>> {
            futures::stream::empty().boxed()
        }

        async fn contains(
            &self,
            _ctx: &ReadCtx<'_>,
            _last_updated: DateTime<Utc>,
            _id: &str,
        ) -> StorageResult<bool> {
            Ok(false)
        }
    }

    #[test]
    fn a_module_can_implement_the_plan_trait() {
        let plan: Box<dyn ParamPlan> = Box::new(NoMatches);
        assert_eq!(plan.param(), "status");
        assert_eq!(plan.drive(), Drive::Shared);
        assert_eq!(plan.order(), Order::Default);
        // `residual` takes the candidate's position, `None` beside a driver
        // (#133, Alan's audit point 2).
        let _residual: fn(&NoMatches, &LoadedResource, Option<&OrderKey>) -> bool =
            <NoMatches as ParamPlan>::residual;
        // The default residual matches, with a position or without.
        let loaded = LoadedResource {
            row: crate::backends::cassandra::read::ResourceRow {
                version_id: 1,
                data: None,
                last_updated: Utc::now(),
                created_at: None,
                deleted_at: None,
                fhir_version: crate::backends::cassandra::test_support::test_fhir_version(),
                stored_fhir_version: None,
                write_ts: None,
                write_id: None,
                index_keys: None,
            },
            extracted: Vec::new(),
        };
        let at = OrderKey {
            at: Utc::now(),
            table: None,
        };
        assert!(plan.residual(&loaded, None));
        assert!(plan.residual(&loaded, Some(&at)));
    }

    #[test]
    fn drive_ranks_in_c5_order() {
        let ranks = [
            Drive::Id,
            Drive::SystemCode,
            Drive::IdentityUri,
            Drive::Shared,
            Drive::SystemOnly,
            Drive::LastUpdated,
            Drive::DateOnly,
        ];
        assert!(ranks.windows(2).all(|pair| pair[0] < pair[1]));
        assert_eq!(ranks.iter().min(), Some(&Drive::Id));
    }

    #[test]
    fn the_budget_counts_distinct_candidates_and_stops_past_the_cap() {
        let budget = CandidateBudget::new(2);
        budget.charge("a").unwrap();
        budget.charge("a").unwrap();
        budget.charge("b").unwrap();
        assert_eq!(budget.used(), 2);
        let error = budget.charge("c").unwrap_err();
        assert!(matches!(
            error,
            SearchError::TooManyResults { count: 3, max: 2 }
        ));
    }

    /// Only the cap's error leaves the total out (ADR-aacruzgon-0108): a
    /// timeout, `Unavailable` (which `READ_TOO_MANY_TOMBSTONES` maps to,
    /// `errors.rs`) or any other error still fails the search.
    #[test]
    fn a_total_past_the_cap_is_left_out_and_other_errors_still_fail() {
        assert_eq!(total_unless_past_the_cap(Ok(7)).unwrap(), Some(7));
        let past = StorageError::Search(SearchError::TooManyResults { count: 4, max: 3 });
        assert_eq!(total_unless_past_the_cap(Err(past)).unwrap(), None);

        let timeout = StorageError::Backend(BackendError::Timeout {
            backend_name: BACKEND_NAME.to_string(),
            message: "read timed out".to_string(),
        });
        assert!(matches!(
            total_unless_past_the_cap(Err(timeout)),
            Err(StorageError::Backend(BackendError::Timeout { .. }))
        ));
        let unavailable = StorageError::Backend(BackendError::Unavailable {
            backend_name: BACKEND_NAME.to_string(),
            message: "too many tombstones".to_string(),
        });
        assert!(matches!(
            total_unless_past_the_cap(Err(unavailable)),
            Err(StorageError::Backend(BackendError::Unavailable { .. }))
        ));
        let cursor = StorageError::Search(SearchError::InvalidCursor {
            cursor: "x".to_string(),
        });
        assert!(matches!(
            total_unless_past_the_cap(Err(cursor)),
            Err(StorageError::Search(SearchError::InvalidCursor { .. }))
        ));
    }

    #[test]
    fn a_token_code_alone_compiles_as_shared() {
        let ctx = CompileCtx {
            resource_type: "Observation",
            definition: None,
        };
        // Token (#130) compiles, and `code` alone ranks as `Shared` (C5).
        let status = SearchParameter {
            name: "status".to_string(),
            param_type: SearchParamType::Token,
            values: vec![crate::types::SearchValue::eq("final")],
            ..Default::default()
        };
        let plan = token::compile(&status, &ctx).expect("token compiles");
        assert_eq!((plan.param(), plan.drive()), ("status", Drive::Shared));
    }
}

impl CassandraBackend {
    /// The cap a search runs under: `HFS_CASSANDRA_SEARCH_MAX_CANDIDATES`
    /// (`search_max_candidates` in `config.rs`, ADR-anastasiabryz-0002), or
    /// in a test the value `TEST_MAX_CANDIDATES` holds on the test's
    /// thread, which wins, so a test can reach the cap with a handful of
    /// resources on a shared backend.
    fn max_candidates(&self) -> usize {
        #[cfg(test)]
        if let Some(max) = TEST_MAX_CANDIDATES.with(std::cell::Cell::get) {
            return max;
        }
        self.config.search_max_candidates
    }

    /// When a search's repair phase must end: `request_timeout_ms` after the
    /// search began, so the phase gets only what the search left of it
    /// (`repair.rs`, "Step 6's contract"; [`RepairContext::run_by`] caps it
    /// at `request_timeout_ms` again). Read once, at `search`'s entry. In a
    /// test, `TEST_SEARCH_STARTED_AGO` moves the start back, as if the
    /// search had already run that long.
    fn search_deadline(&self) -> tokio::time::Instant {
        let started = tokio::time::Instant::now();
        #[cfg(test)]
        let started = started - TEST_SEARCH_STARTED_AGO.with(std::cell::Cell::get);
        started + std::time::Duration::from_millis(self.config.request_timeout_ms)
    }
}

#[cfg(test)]
thread_local! {
    /// A test's cap. A `#[tokio::test]` runs its future on its own thread,
    /// so this never leaks into another test.
    static TEST_MAX_CANDIDATES: std::cell::Cell<Option<usize>> = const { std::cell::Cell::new(None) };
    /// How long before `search` was called a test says it began. Thread-local,
    /// as `TEST_MAX_CANDIDATES` is.
    static TEST_SEARCH_STARTED_AGO: std::cell::Cell<std::time::Duration> = const { std::cell::Cell::new(std::time::Duration::ZERO) };
}

/// Test-only: the type scan's R1 reads the R1 stage holds on this thread,
/// and, while a test records, how many it held as each index batch read
/// started. A read counts from when `buffered` takes its row until
/// `buffered` hands the read on, whether or not Cassandra has answered it:
/// `buffered` yields in order, and Cassandra may answer a connection's
/// requests in any order (native protocol v5, section 2.4.1.3), so a read
/// can finish before the one ahead of it. A scan whose one stream crosses
/// batch boundaries reads the next batch while it still holds the batch
/// before's last reads (31 at `R1_CONCURRENCY` 32); one that drains at each
/// boundary holds none (ADR-anastasiabryz-0005). Thread-local, as
/// `TEST_MAX_CANDIDATES` is.
#[cfg(test)]
mod r1_probe {
    use std::cell::{Cell, RefCell};

    thread_local! {
        static HELD: Cell<usize> = const { Cell::new(0) };
        static AT_BATCHES: RefCell<Option<Vec<usize>>> = const { RefCell::new(None) };
    }

    /// `buffered` takes a row for an R1 read.
    pub(super) fn taken() {
        HELD.with(|n| n.set(n.get() + 1));
    }

    /// `buffered` hands a read on, in order.
    pub(super) fn handed_on() {
        HELD.with(|n| n.set(n.get().saturating_sub(1)));
    }

    pub(super) fn batch() {
        let held = HELD.with(Cell::get);
        AT_BATCHES.with(|at| {
            if let Some(at) = at.borrow_mut().as_mut() {
                at.push(held);
            }
        });
    }

    /// Starts recording. A search whose stream was dropped before it handed
    /// on every read leaves some held, so the count starts again at 0.
    pub(super) fn record() {
        HELD.with(|n| n.set(0));
        AT_BATCHES.with(|at| *at.borrow_mut() = Some(Vec::new()));
    }

    /// The R1 reads held at each batch read since [`record`], in order.
    pub(super) fn take() -> Vec<usize> {
        AT_BATCHES.with(|at| at.borrow_mut().take().unwrap_or_default())
    }
}
/// Rows one index read asks for: a batch size, not the page size
/// (walkthrough 5.1, step 6).
const BATCH_ROWS: usize = 100;
/// Reads in flight at once, for each stage of a search: the R1 point reads,
/// fed across batch and slice boundaries, and then the other parameters'
/// checks, whose `contains` are point reads too. Alan's measurements on #133
/// (2026-11-27) put 100,000 candidates past the 30 s request timeout at 8 in
/// flight on three nodes with a 1–2 ms network round trip; 32 in flight kept
/// a 2× margin at every level measured (ADR-anastasiabryz-0005).
const R1_CONCURRENCY: usize = 32;

/// Walkthrough 5.6's read of `resources_by_type`, without its keyset and
/// `LIMIT` (added per read).
const SELECT_TYPE_ROWS: &str = "SELECT last_updated, id, version_id, fhir_version \
     FROM resources_by_type WHERE tenant_id = ? AND resource_type = ?";

/// A search with no parameters, chains, `_has`, `_list` or compartment: the
/// unfiltered type search of walkthrough 5.6. A compartment (a compartment
/// search, or any search under a `patient/` scope) is a residual filter
/// (5.11, G33), so a search with one is never unfiltered: answering it from
/// `resources_by_type` alone would return the whole type.
fn is_unfiltered(query: &SearchQuery) -> bool {
    query.parameters.is_empty()
        && query.reverse_chains.is_empty()
        && query.list.is_empty()
        && query.compartment.is_none()
}

/// What the engine can answer so far, and how.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Plan {
    /// No parameters: walkthrough 5.6.
    Unfiltered,
    /// `resources_by_type` scanned with checks: `_lastUpdated` slices
    /// (walkthrough 5.5), a compartment (5.11), or both.
    TypeScan,
    /// `_id` parameters, and maybe `_lastUpdated`: point reads of these ids,
    /// the intersection of every `_id` parameter's values (walkthrough 5.4,
    /// G37), with `_lastUpdated` a residual on `resources.last_updated`.
    Ids(Vec<String>),
    /// Token, URI or date parameters: compiled by their modules, and the
    /// driver chosen by the planner (C5, G20).
    Modules,
}

impl Plan {
    /// `None` for a query the engine does not serve: chains, `_has` or
    /// `_list`. A compartment is a residual on any plan but `Unfiltered`,
    /// which has none.
    fn of(query: &SearchQuery) -> Option<Self> {
        if is_unfiltered(query) {
            return Some(Plan::Unfiltered);
        }
        if !query.reverse_chains.is_empty() || !query.list.is_empty() {
            return None;
        }
        if !query
            .parameters
            .iter()
            .all(|param| param.name == "_id" || param.name == last_updated::PARAM)
        {
            return Some(Plan::Modules);
        }
        if query.parameters.iter().all(|param| param.name != "_id") {
            return Some(Plan::TypeScan);
        }
        Some(Plan::Ids(id_set(query)))
    }
}

/// The ids an `_id` search reads: several `_id` parameters are ANDed, so
/// their sets are intersected before any read (G37). Each value is compared
/// whole with the id, so `_id=sys|abc` reads an id that cannot exist (C2).
fn id_set(query: &SearchQuery) -> Vec<String> {
    let mut sets = query
        .parameters
        .iter()
        .filter(|param| param.name == "_id")
        .map(|param| {
            param
                .values
                .iter()
                .map(|value| value.value.clone())
                .collect::<std::collections::BTreeSet<String>>()
        });
    let Some(first) = sets.next() else {
        return Vec::new();
    };
    sets.fold(first, |kept, set| {
        kept.intersection(&set).cloned().collect()
    })
    .into_iter()
    .collect()
}

/// `search_count` with no filters and a FHIR version named (G34): the whole
/// partition's `fhir_version` column, counted in Rust.
const SELECT_TYPE_VERSIONS: &str =
    "SELECT fhir_version FROM resources_by_type WHERE tenant_id = ? AND resource_type = ?";
/// Rows per page of that scan.
const VERSION_SCAN_PAGE: i32 = 5000;

fn internal(message: String) -> StorageError {
    StorageError::Backend(BackendError::Internal {
        backend_name: BACKEND_NAME.to_string(),
        message,
        source: None,
    })
}

/// What a `resources_by_type` scan found: the resources it kept, in order,
/// and how many rows passed every check.
#[derive(Debug, Default)]
struct TypeScan {
    kept: Vec<(DateTime<Utc>, StoredResource)>,
    matched: usize,
}

/// One row of `resources_by_type`.
#[derive(Debug, Clone)]
struct TypeRow {
    last_updated: DateTime<Utc>,
    id: String,
    /// The row's tag; `None` only for a row written without one.
    version_id: Option<i32>,
    /// The resource's `fhir_version`, as `resources` stores it (G34).
    fhir_version: Option<String>,
}

impl TypeRow {
    fn decode(row: &Row) -> StorageResult<Self> {
        let field = |name: &str, error: cdrs_tokio::error::Error| {
            internal(format!("search: resources_by_type.{name}: {error}"))
        };
        Ok(Self {
            last_updated: row
                .get_r_by_name("last_updated")
                .map_err(|error| field("last_updated", error))?,
            id: row
                .get_r_by_name("id")
                .map_err(|error| field("id", error))?,
            version_id: row
                .get_by_name("version_id")
                .map_err(|error| field("version_id", error))?,
            fhir_version: row
                .get_by_name("fhir_version")
                .map_err(|error| field("fhir_version", error))?,
        })
    }
}

/// The resource an R1 row holds, as a search returns it.
fn stored_resource(
    tenant: &TenantContext,
    resource_type: &str,
    id: &str,
    row: &ResourceRow,
) -> StorageResult<StoredResource> {
    let data = row
        .data
        .as_deref()
        .ok_or_else(|| internal("search: a live resources row has no data".to_string()))?;
    let content = serde_json::from_str(data)
        .map_err(|error| internal(format!("search: stored JSON: {error}")))?;
    Ok(StoredResource::from_storage(
        resource_type,
        id,
        row.version_id.to_string(),
        tenant.tenant_id().clone(),
        content,
        row.created_at.unwrap_or(row.last_updated),
        row.last_updated,
        None,
        row.fhir_version,
    ))
}

impl CassandraBackend {
    /// `GET /Patient`, or `_lastUpdated` alone: one partition of
    /// `resources_by_type`, keyset-paged from the cursor, each row
    /// tag-checked against R1 (walkthrough 5.1, 5.5, 5.6). One repair context
    /// for the response, run once at its end, on success and on
    /// `TooManyResults`, by the search's `deadline` (`repair.rs`, "Step 6's
    /// contract"; [`Self::search_deadline`]).
    async fn type_search(
        &self,
        tenant: &TenantContext,
        query: &SearchQuery,
        checks: &Checks<'_>,
        deadline: tokio::time::Instant,
    ) -> StorageResult<SearchResult> {
        let position = paging::decode(query.cursor.as_deref(), Order::Default)?;
        let filter = LastUpdatedFilter::of(query)?;
        let budget = CandidateBudget::new(self.max_candidates());
        let mut repairs = RepairContext::new(tenant.tenant_id().as_str());
        let page = self
            .type_page(
                tenant,
                query,
                checks,
                &filter,
                position,
                &budget,
                &mut repairs,
            )
            .await;
        if matches!(
            &page,
            Ok(_) | Err(StorageError::Search(SearchError::TooManyResults { .. }))
        ) {
            repairs.run_by(self, deadline).await;
        }
        page
    }

    /// The page itself: up to `_count + 1` kept resources; the extra one
    /// decides whether `next` exists.
    #[allow(clippy::too_many_arguments)]
    async fn type_page(
        &self,
        tenant: &TenantContext,
        query: &SearchQuery,
        checks: &Checks<'_>,
        filter: &LastUpdatedFilter,
        position: Position,
        budget: &CandidateBudget,
        repairs: &mut RepairContext,
    ) -> StorageResult<SearchResult> {
        let page_size = query.count.unwrap_or(DEFAULT_PAGE_SIZE) as usize;
        if page_size == 0 {
            return Ok(SearchResult::new(Page::new(Vec::new(), PageInfo::end())));
        }
        let scan = self
            .type_scan(
                tenant,
                query,
                checks,
                filter,
                position,
                budget,
                Some(repairs),
                Some(page_size + 1),
            )
            .await?;
        finish_page(scan.kept, page_size)
    }

    /// Reads `filter`'s slices of `resources_by_type`, newest first, in
    /// batches after `position`, and tag-checks each row that passes
    /// `filter` and the FHIR version (walkthrough 5.1). With `keep` set,
    /// returns the first `keep` kept resources; with `None`, reads to the
    /// end and only counts them (`search_count`, 5.9). `repairs` is `None`
    /// for a count, which queues none (`repair.rs`, "Step 6's contract").
    #[allow(clippy::too_many_arguments)]
    async fn type_scan(
        &self,
        tenant: &TenantContext,
        query: &SearchQuery,
        checks: &Checks<'_>,
        filter: &LastUpdatedFilter,
        position: Position,
        budget: &CandidateBudget,
        mut repairs: Option<&mut RepairContext>,
        keep: Option<usize>,
    ) -> StorageResult<TypeScan> {
        let tenant_id = tenant.tenant_id().as_str();
        let resource_type = query.resource_type.as_str();
        let wanted_version = query.stored_fhir_version();
        let undecodable = Undecodable::default();
        let ctx = ReadCtx {
            tenant,
            resource_type,
            session: &self.session,
            budget,
            batch_rows: BATCH_ROWS,
            undecodable: &undecodable,
        };

        // One stream of rows across every batch and slice, so up to
        // `R1_CONCURRENCY` R1 reads stay in flight across their boundaries
        // instead of draining at each one (ADR-anastasiabryz-0005).
        let candidates = self
            .type_row_stream(tenant_id, resource_type, filter.slices(), position)
            // Checks on the row's own columns, before any point read:
            // `_lastUpdated`'s exact predicate (5.5), and another FHIR
            // version dropped (G34).
            .filter(|row| {
                future::ready(row.as_ref().map_or(true, |row| {
                    filter.matches(row.last_updated)
                        && match wanted_version {
                            Some(wanted) => row
                                .fhir_version
                                .as_deref()
                                .is_none_or(|stored| stored == wanted),
                            None => true,
                        }
                }))
            });
        // R1, `R1_CONCURRENCY` in flight.
        let read = candidates
            .map(|row| {
                #[cfg(test)]
                r1_probe::taken();
                async move {
                    let row = row?;
                    budget.charge(&row.id)?;
                    let r1 = self
                        .read_resource_row(tenant_id, resource_type, &row.id)
                        .await?;
                    Ok::<_, StorageError>((row, r1))
                }
            })
            .buffered(R1_CONCURRENCY);
        #[cfg(test)]
        let read = read.inspect(|_| r1_probe::handed_on());
        // In order: the tag check, which queues what it hides for repair
        // (a page only), and the FHIR version on R1 (G34).
        let tagged = read.filter_map(|read| {
            let tagged = read.and_then(|(row, r1)| match r1 {
                Some(r1) if !r1.is_deleted() && Some(r1.version_id) == row.version_id => {
                    if !query.matches_fhir_version(r1.fhir_version) {
                        return Ok(None);
                    }
                    let resource = stored_resource(tenant, resource_type, &row.id, &r1)?;
                    Ok(Some((row, r1, resource)))
                }
                r1 => {
                    if let Some(repairs) = repairs.as_deref_mut() {
                        queue_hidden(repairs, resource_type, &row, r1);
                    }
                    Ok(None)
                }
            });
            future::ready(tagged.transpose())
        });
        // The other parameters' checks, whose `contains` are point reads,
        // also `R1_CONCURRENCY` in flight and in order (ADR-anastasiabryz-0005).
        let ctx = &ctx;
        let mut checked = tagged
            .map(|tagged| async move {
                let (row, r1, resource) = tagged?;
                let loaded = self.loaded(ctx, query, r1, &resource);
                let passes = self.passes(ctx, query, checks, &loaded, &row.id).await?;
                Ok::<_, StorageError>(passes.then_some((row, resource)))
            })
            .buffered(R1_CONCURRENCY);

        let mut scan = TypeScan::default();
        while let Some(checked_row) = checked.next().await {
            let Some((row, resource)) = checked_row? else {
                continue;
            };
            scan.matched += 1;
            if let Some(keep) = keep {
                scan.kept.push((row.last_updated, resource));
                if scan.kept.len() >= keep {
                    break;
                }
            }
        }
        drop(checked);
        undecodable.drain_or_log(repairs, tenant_id);
        Ok(scan)
    }

    /// `_id=a,b,c`: R1 for each id, concurrently, under the cap; no index
    /// table and no tag check, since the `resources` row is the truth. The
    /// live ones are sorted by `(last_updated DESC, id DESC)` and cut at the
    /// cursor (walkthrough 5.4). No repairs: nothing reads an index row.
    async fn id_search(
        &self,
        tenant: &TenantContext,
        query: &SearchQuery,
        ids: &[String],
        checks: &Checks<'_>,
    ) -> StorageResult<SearchResult> {
        let position = paging::decode(query.cursor.as_deref(), Order::Default)?;
        let page_size = query.count.unwrap_or(DEFAULT_PAGE_SIZE) as usize;
        if page_size == 0 {
            return Ok(SearchResult::new(Page::new(Vec::new(), PageInfo::end())));
        }
        let filter = LastUpdatedFilter::of(query)?;
        let budget = CandidateBudget::new(self.max_candidates());
        let mut found = self
            .live_by_id(tenant, query, ids, checks, &filter, &budget)
            .await?;
        if let Position::After { at, id, .. } = &position {
            found.retain(|(lu, resource)| (*lu, resource.id()) < (*at, id.as_str()));
        }
        found.truncate(page_size + 1);
        finish_page(found, page_size)
    }

    /// R1 for one candidate, charged to the cap first (G27).
    async fn charged_r1(
        &self,
        budget: &CandidateBudget,
        tenant_id: &str,
        resource_type: &str,
        id: &str,
    ) -> StorageResult<(String, Option<ResourceRow>)> {
        budget.charge(id)?;
        let r1 = self.read_resource_row(tenant_id, resource_type, id).await?;
        Ok((id.to_string(), r1))
    }

    /// The live resources among `ids`, in `(last_updated DESC, id DESC)`
    /// order, with `_lastUpdated` (a residual on `resources.last_updated`)
    /// and the query's FHIR version applied (G34). Every id read is a
    /// candidate point-read, charged to `budget` (G27).
    ///
    /// `ids` is deduplicated (`id_set`) and every id is charged whether or
    /// not it exists, so more ids than the cap is refused before any read,
    /// with the error the budget gives at the first id past it.
    async fn live_by_id(
        &self,
        tenant: &TenantContext,
        query: &SearchQuery,
        ids: &[String],
        checks: &Checks<'_>,
        filter: &LastUpdatedFilter,
        budget: &CandidateBudget,
    ) -> StorageResult<Vec<(DateTime<Utc>, StoredResource)>> {
        if ids.len() > budget.max {
            return Err(SearchError::TooManyResults {
                count: budget.max + 1,
                max: budget.max,
            }
            .into());
        }
        let tenant_id = tenant.tenant_id().as_str();
        let resource_type = query.resource_type.as_str();
        let undecodable = Undecodable::default();
        let ctx = ReadCtx {
            tenant,
            resource_type,
            session: &self.session,
            budget,
            batch_rows: BATCH_ROWS,
            undecodable: &undecodable,
        };
        // Futures do nothing until polled, so building them all first starts
        // no read; `buffered` polls `R1_CONCURRENCY` at a time.
        let reads: Vec<_> = ids
            .iter()
            .map(|id| self.charged_r1(budget, tenant_id, resource_type, id))
            .collect();
        let live = stream::iter(reads)
            .buffered(R1_CONCURRENCY)
            .filter_map(|read| {
                let live = read.and_then(|(id, r1)| {
                    let Some(r1) = r1.filter(|r1| {
                        !r1.is_deleted()
                            && filter.matches(r1.last_updated)
                            && query.matches_fhir_version(r1.fhir_version)
                    }) else {
                        return Ok(None);
                    };
                    let resource = stored_resource(tenant, resource_type, &id, &r1)?;
                    Ok(Some((id, r1, resource)))
                });
                future::ready(live.transpose())
            });
        // The other parameters' checks, `R1_CONCURRENCY` in flight
        // (ADR-anastasiabryz-0005).
        let ctx = &ctx;
        let mut checked = live
            .map(|live| async move {
                let (id, r1, resource) = live?;
                let last_updated = r1.last_updated;
                let loaded = self.loaded(ctx, query, r1, &resource);
                let passes = self.passes(ctx, query, checks, &loaded, &id).await?;
                Ok::<_, StorageError>(passes.then_some((last_updated, resource)))
            })
            .buffered(R1_CONCURRENCY);
        let mut found = Vec::new();
        while let Some(checked) = checked.next().await {
            if let Some(kept) = checked? {
                found.push(kept);
            }
        }
        drop(checked);
        // `_id` runs no repair phase; handing them over logs them.
        undecodable.drain_into(&mut RepairContext::new(tenant_id));
        found.sort_by(|(a_lu, a), (b_lu, b)| (b_lu, b.id()).cmp(&(a_lu, a.id())));
        Ok(found)
    }
}

impl CassandraBackend {
    /// `_count=0` and `_summary=count` read no page, but the cursor they carry
    /// is decoded all the same, against the order the page would be read in,
    /// so a cursor `mint` did not make is 400 `InvalidCursor` here as on any
    /// page (`coverage.md` section 5, "malformed cursor"; #129). A cursor that
    /// decodes changes nothing: the total counts the whole search.
    fn check_cursor(
        &self,
        tenant: &TenantContext,
        query: &SearchQuery,
        plan: &Plan,
    ) -> StorageResult<()> {
        if query.cursor.is_none() {
            return Ok(());
        }
        let order = match plan {
            Plan::Unfiltered | Plan::TypeScan | Plan::Ids(_) => Order::Default,
            Plan::Modules => {
                let compiled = self.compile_modules(tenant, query)?;
                match choose_driver(query, &compiled) {
                    Driver::Plan(index) => compiled[index].plan.order(),
                    Driver::Ids | Driver::TypeScan => Order::Default,
                }
            }
        };
        paging::decode(query.cursor.as_deref(), order)?;
        Ok(())
    }

    /// Each token, URI and date parameter of `query`, in query order,
    /// compiled by its module (ADR-anastasiabryz-0001) with its registered
    /// definition: the type's own, or a common parameter's under
    /// `Resource`.
    fn compile_modules(
        &self,
        tenant: &TenantContext,
        query: &SearchQuery,
    ) -> StorageResult<Vec<Compiled>> {
        let registry = self.registries.for_tenant(tenant.tenant_id().as_str());
        let registry = registry.read();
        let resource_type = query.resource_type.as_str();
        query
            .parameters
            .iter()
            .filter(|param| param.name != "_id" && param.name != last_updated::PARAM)
            .map(|param| {
                let definition = registry
                    .get_param(resource_type, &param.name)
                    .or_else(|| registry.get_param("Resource", &param.name));
                let ctx = CompileCtx {
                    resource_type,
                    definition: definition.as_deref(),
                };
                let plan = match param.param_type {
                    SearchParamType::Token => token::compile(param, &ctx),
                    SearchParamType::Uri => uri::compile(param, &ctx),
                    SearchParamType::Date => date::compile(param, &ctx),
                    // `validate` refused every other type first.
                    other => Err(SearchError::UnsupportedParameterType {
                        param_type: other.to_string(),
                    }
                    .into()),
                }?;
                Ok(Compiled {
                    plan,
                    is_date: param.param_type == SearchParamType::Date,
                })
            })
            .collect()
    }
}

/// The planner's driver for `query`'s compiled module parameters.
fn choose_driver(query: &SearchQuery, compiled: &[Compiled]) -> Driver {
    let has_ids = query.parameters.iter().any(|param| param.name == "_id");
    let has_last_updated = query
        .parameters
        .iter()
        .any(|param| param.name == last_updated::PARAM);
    planner::choose(compiled, has_ids, has_last_updated)
}

/// Whether a residual reads the loaded resource's values: a compartment, or
/// a date parameter (as a residual, or as the driver's own `residual`).
fn needs_values(query: &SearchQuery) -> bool {
    query.compartment.is_some()
        || query.parameters.iter().any(|param| {
            param.param_type == SearchParamType::Date && param.name != last_updated::PARAM
        })
}

impl CassandraBackend {
    /// A tag-checked R1 for the residuals: extracted once when a residual
    /// reads values ([`needs_values`]), and with no values otherwise.
    fn loaded(
        &self,
        ctx: &ReadCtx<'_>,
        query: &SearchQuery,
        r1: ResourceRow,
        resource: &StoredResource,
    ) -> LoadedResource {
        if needs_values(query) {
            self.load_for_residuals(
                ctx.tenant.tenant_id().as_str(),
                ctx.resource_type,
                r1,
                resource.content(),
            )
        } else {
            LoadedResource {
                row: r1,
                extracted: Vec::new(),
            }
        }
    }

    /// The checks every tag-checked candidate passes besides its driver
    /// (walkthrough 5.8): the compartment (5.11) and each date residual on
    /// the loaded resource first, then each other token or URI parameter's
    /// clustering point read at `resources.last_updated`, which is not a
    /// candidate point-read and so is not charged to the cap
    /// (ADR-anastasiabryz-0001).
    async fn passes(
        &self,
        ctx: &ReadCtx<'_>,
        query: &SearchQuery,
        checks: &Checks<'_>,
        loaded: &LoadedResource,
        id: &str,
    ) -> StorageResult<bool> {
        if let Some(compartment) = &query.compartment
            && !residual::in_compartment(loaded, compartment)
        {
            return Ok(false);
        }
        if !checks
            .residuals
            .iter()
            .all(|plan| plan.residual(loaded, None))
        {
            return Ok(false);
        }
        for plan in &checks.contains {
            if !plan.contains(ctx, loaded.row.last_updated, id).await? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// A filtered `search_count` on `resources_by_type`: the stream of 5.1
    /// run to the end, with tag checks, under the cap; it queues no repairs
    /// (walkthrough 5.9; `repair.rs`, "Step 6's contract").
    async fn type_count(
        &self,
        tenant: &TenantContext,
        query: &SearchQuery,
        checks: &Checks<'_>,
    ) -> StorageResult<u64> {
        let filter = LastUpdatedFilter::of(query)?;
        let budget = CandidateBudget::new(self.max_candidates());
        let scan = self
            .type_scan(
                tenant,
                query,
                checks,
                &filter,
                Position::First(Order::Default),
                &budget,
                None,
                None,
            )
            .await?;
        Ok(scan.matched as u64)
    }

    /// An `_id` count: every live id that passes, under the cap; no repairs
    /// (walkthrough 5.4, 5.9).
    async fn id_count(
        &self,
        tenant: &TenantContext,
        query: &SearchQuery,
        ids: &[String],
        checks: &Checks<'_>,
    ) -> StorageResult<u64> {
        let filter = LastUpdatedFilter::of(query)?;
        let budget = CandidateBudget::new(self.max_candidates());
        let found = self
            .live_by_id(tenant, query, ids, checks, &filter, &budget)
            .await?;
        Ok(found.len() as u64)
    }
}

/// The total behind `_total=accurate` or `estimate`: the count, or none when
/// the count passes the candidate cap, so the page is served without
/// `Bundle.total` (ADR-aacruzgon-0108). Every other error still fails the
/// search: a timeout or `Unavailable` is a fault a retry may clear.
fn total_unless_past_the_cap(count: StorageResult<u64>) -> StorageResult<Option<u64>> {
    match count {
        Ok(total) => Ok(Some(total)),
        Err(StorageError::Search(SearchError::TooManyResults { count, max })) => {
            tracing::debug!(
                count,
                max,
                "the count behind _total passed the candidate cap; no total"
            );
            Ok(None)
        }
        Err(error) => Err(error),
    }
}

/// A page from up to `page_size + 1` kept resources, in the default order:
/// the extra one decides whether `next` exists, and `next` is minted from
/// the last resource of the page (walkthrough 5.1, step 6; 5.10).
fn finish_page(
    kept: Vec<(DateTime<Utc>, StoredResource)>,
    page_size: usize,
) -> StorageResult<SearchResult> {
    let kept = kept
        .into_iter()
        .map(|(at, resource)| (OrderKey { at, table: None }, resource))
        .collect();
    finish_page_in(kept, page_size, Order::Default)
}

/// [`finish_page`] in any order: `next` is minted with the last resource's
/// own order key, so a date-order page's cursor names its table.
fn finish_page_in(
    mut kept: Vec<(OrderKey, StoredResource)>,
    page_size: usize,
    order: Order,
) -> StorageResult<SearchResult> {
    let has_next = kept.len() > page_size;
    kept.truncate(page_size);
    let next_cursor = match kept.last() {
        Some((key, resource)) if has_next => Some(paging::mint(
            &Candidate {
                order: key.clone(),
                id: resource.id().to_string(),
                rows: Vec::new(),
            },
            order,
        )?),
        _ => None,
    };
    let page_info = PageInfo {
        next_cursor,
        has_next,
        ..PageInfo::end()
    };
    let items = kept.into_iter().map(|(_, resource)| resource).collect();
    Ok(SearchResult::new(Page::new(items, page_info)))
}

impl CassandraBackend {
    /// `search_count` with no filters and `query.fhir_version` set: the rows
    /// of `(tenant, resource_type)` whose `fhir_version` is `version`, read
    /// from `resources_by_type` alone, with no point reads (walkthrough 5.9,
    /// G34). Like `count`, it has no tag check. It counts each page's
    /// matches as it reads them and keeps no row, so a type of any size is
    /// counted in the memory of one page.
    async fn count_type_version(
        &self,
        tenant: &TenantContext,
        resource_type: &str,
        version: &str,
    ) -> StorageResult<u64> {
        let matches = std::sync::atomic::AtomicU64::new(0);
        let kept = self
            .session
            .rows_paged_keeping(
                SELECT_TYPE_VERSIONS,
                vec![
                    Value::from(tenant.tenant_id().as_str()),
                    Value::from(resource_type),
                ],
                StatementKind::Read,
                VERSION_SCAN_PAGE,
                |row| {
                    let stored = IntoRustByName::<String>::get_by_name(row, "fhir_version")
                        .ok()
                        .flatten();
                    if stored.is_some_and(|stored| stored == version) {
                        matches.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    }
                    false
                },
            )
            .await
            .map_err(|error| StorageError::Backend(map_driver_error(&error, "count")))?;
        debug_assert!(kept.is_empty());
        Ok(matches.into_inner())
    }

    /// Every `resources_by_type` row of `slices`, in order, strictly after
    /// `position`: one stream across the batches of each slice and across
    /// the slices, each batch read with `type_rows`'s keyset. A slice wholly
    /// above the cursor is skipped, since it holds nothing after it.
    fn type_row_stream<'a>(
        &'a self,
        tenant_id: &'a str,
        resource_type: &'a str,
        slices: &'a [Slice],
        position: Position,
    ) -> BoxStream<'a, StorageResult<TypeRow>> {
        struct State<'s> {
            slices: std::slice::Iter<'s, Slice>,
            current: Option<Slice>,
            after: Position,
        }
        let state = State {
            slices: slices.iter(),
            current: None,
            after: position,
        };
        stream::try_unfold(state, move |mut state| async move {
            loop {
                let slice = match state.current {
                    Some(slice) => slice,
                    None => {
                        let Some(&slice) = state.slices.next() else {
                            return Ok::<_, StorageError>(None);
                        };
                        if let Position::After { at, .. } = &state.after
                            && slice.from.is_some_and(|from| from > *at)
                        {
                            continue;
                        }
                        state.current = Some(slice);
                        slice
                    }
                };
                #[cfg(test)]
                r1_probe::batch();
                let rows = self
                    .type_rows(tenant_id, resource_type, &slice, &state.after)
                    .await?;
                let Some(last) = rows.last() else {
                    state.current = None;
                    continue;
                };
                if rows.len() < BATCH_ROWS {
                    state.current = None;
                }
                state.after = Position::After {
                    order: Order::Default,
                    at: last.last_updated,
                    id: last.id.clone(),
                    table: None,
                };
                return Ok(Some((rows, state)));
            }
        })
        .map_ok(|rows| stream::iter(rows.into_iter().map(Ok)))
        .try_flatten()
        .boxed()
    }

    /// One batch of `slice`'s rows strictly after `after` (walkthrough 5.5,
    /// L1 and L2). The node takes one end bound per query (G19), so the
    /// slice's upper bound and the cursor are never sent together: the
    /// bound alone when it is at or below the cursor's `last_updated`
    /// (every row below it is then below the cursor too), the cursor alone
    /// otherwise. A lower bound goes with either.
    async fn type_rows(
        &self,
        tenant_id: &str,
        resource_type: &str,
        slice: &Slice,
        after: &Position,
    ) -> StorageResult<Vec<TypeRow>> {
        let mut values = vec![Value::from(tenant_id), Value::from(resource_type)];
        let mut cql = SELECT_TYPE_ROWS.to_string();
        if let Some(from) = slice.from {
            cql.push_str(" AND last_updated >= ?");
            values.push(Value::from(from));
        }
        match (slice.until, after) {
            (Some(until), Position::After { at, .. }) if until <= *at => {
                cql.push_str(" AND last_updated < ?");
                values.push(Value::from(until));
            }
            (_, Position::After { .. }) => {
                let (relation, bound) = paging::keyset(after).expect("a position after a row");
                cql.push_str(" AND ");
                cql.push_str(relation);
                values.extend(bound);
            }
            (Some(until), Position::First(_)) => {
                cql.push_str(" AND last_updated < ?");
                values.push(Value::from(until));
            }
            (None, Position::First(_)) => {}
        }
        cql.push_str(" LIMIT ?");
        values.push(Value::from(BATCH_ROWS as i32));
        let rows = self
            .session
            .rows(&cql, values, StatementKind::Read)
            .await
            .map_err(|error| StorageError::Backend(map_driver_error(&error, "search")))?;
        rows.iter().map(TypeRow::decode).collect()
    }
}

/// A `resources_by_type` row the tag check hid: queued for repair with the
/// tag check's own R1, or counted as undecodable when it has no tag
/// (`repair.rs`, "Step 6's contract").
fn queue_hidden(
    repairs: &mut RepairContext,
    resource_type: &str,
    row: &TypeRow,
    r1: Option<ResourceRow>,
) {
    let Some(tag) = row.version_id else {
        repairs.skip_undecodable("resources_by_type", "an index row with no version_id tag");
        return;
    };
    match StaleIndexRow::new(IndexKey::ResourcesByType, Some(row.last_updated), tag) {
        Ok(stale) => queue_repair(repairs, resource_type, &row.id, r1, vec![stale]),
        Err(error) => repairs.skip_undecodable("resources_by_type", &error),
    }
}

/// Queues one candidate's stale rows: the only way the search queues a
/// repair, so a test can see whether a count queued one.
fn queue_repair(
    repairs: &mut RepairContext,
    resource_type: &str,
    id: &str,
    r1: Option<ResourceRow>,
    stale: Vec<StaleIndexRow>,
) {
    #[cfg(test)]
    repair_probe::queued();
    repairs.queue(resource_type, id, r1, stale);
}

/// Test-only: how many times this thread's searches called
/// [`queue_repair`]. Thread-local, as `TEST_MAX_CANDIDATES` is.
#[cfg(test)]
mod repair_probe {
    use std::cell::Cell;

    thread_local! {
        static QUEUED: Cell<usize> = const { Cell::new(0) };
    }

    pub(super) fn queued() {
        QUEUED.with(|n| n.set(n.get() + 1));
    }

    /// The calls since the last `take`, and resets the count.
    pub(super) fn take() -> usize {
        QUEUED.with(|n| n.replace(0))
    }
}

/// Entry validation (roadmap row 6.1): each documented refusal, its error,
/// and the order the refusals run in (`coverage.md` section 6).
#[cfg(test)]
mod validation_tests {
    use super::*;
    use crate::error::{BackendError, StorageError};
    use crate::types::{
        CompartmentMembership, IncludeDirective, SearchModifier, SearchParameter, SearchValue,
        SortDirective,
    };

    fn param(name: &str, param_type: SearchParamType, value: &str) -> SearchParameter {
        SearchParameter {
            name: name.to_string(),
            param_type,
            values: vec![SearchValue::parse(value)],
            ..Default::default()
        }
    }

    fn with_modifier(mut param: SearchParameter, modifier: SearchModifier) -> SearchParameter {
        param.modifier = Some(modifier);
        param
    }

    fn query(params: Vec<SearchParameter>) -> SearchQuery {
        params
            .into_iter()
            .fold(SearchQuery::new("Patient"), SearchQuery::with_parameter)
    }

    fn gender() -> SearchParameter {
        param("gender", SearchParamType::Token, "female")
    }

    fn birthdate() -> SearchParameter {
        param("birthdate", SearchParamType::Date, "ge1980-01-01")
    }

    fn refusal(query: &SearchQuery) -> StorageError {
        validate(query).expect_err("validate should refuse this query")
    }

    fn include(include_type: IncludeType) -> IncludeDirective {
        IncludeDirective {
            include_type,
            source_type: "Observation".to_string(),
            search_param: "patient".to_string(),
            target_type: None,
            iterate: false,
        }
    }

    #[test]
    fn a_served_query_passes() {
        let mut served = query(vec![
            gender(),
            birthdate(),
            param("_profile", SearchParamType::Uri, "http://example.org/p"),
            param("_id", SearchParamType::Token, "abc"),
            param("_lastUpdated", SearchParamType::Date, "gt2020-01-01"),
        ]);
        // Residual filters, never refused (ADR-aacruzgon-0026).
        served.compartment = Some(CompartmentMembership {
            params: vec!["subject".to_string()],
            reference: "Patient/123".to_string(),
        });
        validate(&served).unwrap();
        validate(&SearchQuery::new("Patient")).unwrap();
    }

    #[test]
    fn the_shared_gates_refuse_first() {
        let bad_date = param("birthdate", SearchParamType::Date, "not-a-date");
        assert!(matches!(
            refusal(&query(vec![bad_date])),
            StorageError::Search(SearchError::InvalidDateValue { .. })
        ));
        let empty = param("gender", SearchParamType::Token, "");
        assert!(matches!(
            refusal(&query(vec![empty])),
            StorageError::Search(SearchError::EmptyValue { .. })
        ));
        let last_updated_not = with_modifier(
            param("_lastUpdated", SearchParamType::Date, "gt2020-01-01"),
            SearchModifier::Not,
        );
        assert!(matches!(
            refusal(&query(vec![last_updated_not])),
            StorageError::Search(SearchError::UnsupportedModifier { .. })
        ));
    }

    /// The types the refusals by name must hold for. R4 and R4B type `_text`
    /// and `_content` as string (search.html#table); R5 types `_content` and
    /// `_filter` as special, and `_text` as special on `DomainResource`
    /// (R5 searchparameter-registry.html). The type check refuses both with
    /// 400, so the name has to be matched first whichever the registry gives
    /// (C10; roadmap "Across versions", 6c).
    const TEXT_AND_FILTER_TYPES: [SearchParamType; 2] =
        [SearchParamType::String, SearchParamType::Special];

    #[test]
    fn text_and_content_are_501_by_name_before_the_type_check() {
        for name in ["_text", "_content"] {
            for param_type in TEXT_AND_FILTER_TYPES {
                let text = param(name, param_type, "fever");
                assert!(
                    matches!(
                        refusal(&query(vec![text])),
                        StorageError::Search(SearchError::TextSearchNotAvailable)
                    ),
                    "{name} typed {param_type:?}"
                );
            }
        }
    }

    #[test]
    fn filter_is_501_unsupported_capability_before_the_type_check() {
        // R4B's spec bundle (`data/search-parameters-r4b.json`,
        // `Resource-filter`) types `_filter` as token, which Cassandra
        // serves, so only the name check keeps it out of token search.
        let types = TEXT_AND_FILTER_TYPES
            .into_iter()
            .chain([SearchParamType::Token]);
        for param_type in types {
            let filter = param("_filter", param_type, "name eq smith");
            assert!(
                matches!(
                    refusal(&query(vec![filter])),
                    StorageError::Backend(BackendError::UnsupportedCapability { ref capability, .. })
                        if capability == "_filter"
                ),
                "_filter typed {param_type:?}"
            );
        }
    }

    /// `_contained=true|both` is 501 `UnsupportedCapability` by name, the
    /// status and issue REST gives a backend without contained search, and
    /// before the type check; `false`, the default, and `_containedType`
    /// alone are served (search.html#contained).
    #[test]
    fn contained_true_or_both_is_501_unsupported_capability_before_the_type_check() {
        for mode in [ContainedMode::On, ContainedMode::Both] {
            let mut contained = query(vec![param("name", SearchParamType::String, "smith")]);
            contained.contained = mode;
            assert!(
                matches!(
                    refusal(&contained),
                    StorageError::Backend(BackendError::UnsupportedCapability { ref capability, .. })
                        if capability == "_contained"
                ),
                "{mode:?}"
            );
        }
        let mut container_only = query(vec![gender()]);
        container_only.contained_return = crate::types::ContainedReturn::Contained;
        validate(&container_only).unwrap();
    }

    #[test]
    fn every_other_parameter_type_is_400() {
        for (name, param_type, value) in [
            ("name", SearchParamType::String, "smith"),
            (
                "general-practitioner",
                SearchParamType::Reference,
                "Practitioner/1",
            ),
            ("value-quantity", SearchParamType::Quantity, "5.4"),
            (
                "code-value-quantity",
                SearchParamType::Composite,
                "8480-6$100",
            ),
            ("probability", SearchParamType::Number, "0.8"),
            ("near", SearchParamType::Special, "1|2|3|km"),
        ] {
            match refusal(&query(vec![gender(), param(name, param_type, value)])) {
                StorageError::Search(SearchError::UnsupportedParameterType {
                    param_type: found,
                }) => {
                    assert_eq!(found, param_type.to_string(), "{name}");
                }
                other => panic!("{name}: expected UnsupportedParameterType, got {other:?}"),
            }
        }
    }

    #[test]
    fn every_modifier_is_400() {
        for (served, modifier) in [
            (gender(), SearchModifier::Missing),
            (gender(), SearchModifier::Not),
            (gender(), SearchModifier::Text),
            (gender(), SearchModifier::OfType),
            (gender(), SearchModifier::CodeText),
            (gender(), SearchModifier::TextAdvanced),
            (birthdate(), SearchModifier::Missing),
            (
                param("_profile", SearchParamType::Uri, "http://x"),
                SearchModifier::Below,
            ),
            (
                param("_profile", SearchParamType::Uri, "http://x"),
                SearchModifier::Above,
            ),
            (
                param("_profile", SearchParamType::Uri, "http://x"),
                SearchModifier::Contains,
            ),
            (
                param("_profile", SearchParamType::Uri, "true"),
                SearchModifier::Missing,
            ),
            (
                param("_id", SearchParamType::Token, "abc"),
                SearchModifier::Not,
            ),
            (
                param("_id", SearchParamType::Token, "abc"),
                SearchModifier::Missing,
            ),
        ] {
            let name = served.name.clone();
            match refusal(&query(vec![with_modifier(served, modifier.clone())])) {
                StorageError::Search(SearchError::UnsupportedModifier {
                    modifier: found, ..
                }) => {
                    assert_eq!(found, modifier.to_string(), "{name}");
                }
                other => panic!("{name}:{modifier}: expected UnsupportedModifier, got {other:?}"),
            }
        }
    }

    #[test]
    fn include_and_revinclude_are_501() {
        for (include_type, operation) in [
            (IncludeType::Include, "_include"),
            (IncludeType::Revinclude, "_revinclude"),
        ] {
            match refusal(&query(vec![gender()]).with_include(include(include_type))) {
                StorageError::Search(SearchError::IncludeNotSupported { operation: found }) => {
                    assert_eq!(found, operation);
                }
                other => panic!("{operation}: expected IncludeNotSupported, got {other:?}"),
            }
        }
    }

    #[test]
    fn offset_is_400() {
        let mut offset = query(vec![gender()]);
        offset.offset = Some(20);
        assert!(matches!(
            refusal(&offset),
            StorageError::Search(SearchError::QueryParseError { .. })
        ));
    }

    #[test]
    fn only_the_native_sort_is_accepted() {
        let sorted = |params: Vec<SearchParameter>, sorts: &[&str]| {
            sorts.iter().fold(query(params), |q, sort| {
                q.with_sort(SortDirective::parse(sort))
            })
        };
        // The default order is (last_updated DESC, id DESC).
        validate(&sorted(vec![gender()], &["-_lastUpdated"])).unwrap();
        validate(&sorted(vec![], &["-_lastUpdated"])).unwrap();
        // With _lastUpdated present, a date-only search slices it (G20).
        validate(&sorted(
            vec![
                birthdate(),
                param("_lastUpdated", SearchParamType::Date, "gt2020-01-01"),
            ],
            &["-_lastUpdated"],
        ))
        .unwrap();

        for (case, refused) in [
            ("_sort=birthdate", sorted(vec![gender()], &["birthdate"])),
            (
                "_sort=_lastUpdated",
                sorted(vec![gender()], &["_lastUpdated"]),
            ),
            (
                "two sorts",
                sorted(vec![gender()], &["-_lastUpdated", "_id"]),
            ),
            // A date-only search on a date table is in its table's order.
            ("date-only", sorted(vec![birthdate()], &["-_lastUpdated"])),
        ] {
            assert!(
                matches!(
                    refusal(&refused),
                    StorageError::Search(SearchError::QueryParseError { .. })
                ),
                "{case}"
            );
        }
    }

    #[test]
    fn the_refusals_run_in_the_documented_order() {
        let string = param("name", SearchParamType::String, "smith");
        let bad_date = param("birthdate", SearchParamType::Date, "not-a-date");
        let text = param("_text", SearchParamType::String, "fever");
        let modified = with_modifier(gender(), SearchModifier::Missing);

        // A date value, before a type.
        assert!(matches!(
            refusal(&query(vec![string.clone(), bad_date])),
            StorageError::Search(SearchError::InvalidDateValue { .. })
        ));
        // _text by name, before a type that comes earlier in the query.
        assert!(matches!(
            refusal(&query(vec![string.clone(), text])),
            StorageError::Search(SearchError::TextSearchNotAvailable)
        ));
        // A type, before a modifier that comes earlier in the query.
        assert!(matches!(
            refusal(&query(vec![modified.clone(), string])),
            StorageError::Search(SearchError::UnsupportedParameterType { .. })
        ));
        // A modifier, before an include.
        let modified_with_include =
            query(vec![modified]).with_include(include(IncludeType::Include));
        assert!(matches!(
            refusal(&modified_with_include),
            StorageError::Search(SearchError::UnsupportedModifier { .. })
        ));
        // An include, before _offset and _sort.
        let mut include_and_offset = query(vec![gender()])
            .with_include(include(IncludeType::Revinclude))
            .with_sort(SortDirective::parse("birthdate"));
        include_and_offset.offset = Some(5);
        assert!(matches!(
            refusal(&include_and_offset),
            StorageError::Search(SearchError::IncludeNotSupported { .. })
        ));
    }

    /// Every [`SearchParamType`]. The `match` stops compiling when a type is
    /// added, so the hook's tests cannot miss one.
    fn every_param_type() -> [SearchParamType; 9] {
        match SearchParamType::Token {
            SearchParamType::Number
            | SearchParamType::Date
            | SearchParamType::String
            | SearchParamType::Token
            | SearchParamType::Reference
            | SearchParamType::Composite
            | SearchParamType::Quantity
            | SearchParamType::Uri
            | SearchParamType::Special => {}
        }
        [
            SearchParamType::Number,
            SearchParamType::Date,
            SearchParamType::String,
            SearchParamType::Token,
            SearchParamType::Reference,
            SearchParamType::Composite,
            SearchParamType::Quantity,
            SearchParamType::Uri,
            SearchParamType::Special,
        ]
    }

    /// `serves_search_param` answers by type: token, date and URI are
    /// served, every other type is not, for a registry parameter and for a
    /// common one alike.
    #[test]
    fn serves_search_param_answers_by_type() {
        for param_type in every_param_type() {
            let served = SUPPORTED_PARAM_TYPES.contains(&param_type);
            for code in ["code", "_id", "_tag", "_profile", "near"] {
                assert_eq!(
                    serves_param(code, param_type),
                    served,
                    "{code} as {param_type}"
                );
            }
        }
        for param_type in [
            SearchParamType::Token,
            SearchParamType::Date,
            SearchParamType::Uri,
        ] {
            assert!(serves_param("x", param_type), "{param_type}");
        }
        // `/metadata`'s questions for a few real parameters.
        assert!(serves_param("code", SearchParamType::Token));
        assert!(serves_param("_lastUpdated", SearchParamType::Date));
        assert!(serves_param("_security", SearchParamType::Token));
        assert!(!serves_param("name", SearchParamType::String));
        assert!(!serves_param("subject", SearchParamType::Reference));
        assert!(!serves_param("value-quantity", SearchParamType::Quantity));
        assert!(!serves_param(
            "code-value-quantity",
            SearchParamType::Composite
        ));
        assert!(!serves_param("near", SearchParamType::Special));
    }

    /// `_text`, `_content` and `_filter` are not served under any type,
    /// `special`, `string` (R4's `_text` and `_content`) and `token` (R4B's
    /// `_filter`) included, because `validate` refuses them by name first.
    #[test]
    fn serves_search_param_refuses_text_content_and_filter_by_name() {
        for code in ["_text", "_content", "_filter"] {
            for param_type in every_param_type() {
                assert!(!serves_param(code, param_type), "{code} as {param_type}");
            }
        }
    }

    /// `resource_search_capabilities` lists what the hook serves. R4B's
    /// bundle types `_filter` `token`, which type alone would keep; under
    /// every type, `_text`, `_content` and `_filter` are left out by name,
    /// and a token, date and URI control is kept once.
    #[test]
    fn capability_params_leave_out_what_validate_refuses_by_name() {
        let definition = |code: &str, param_type| {
            SearchParameterDefinition::new(
                format!("http://example.org/SearchParameter/{code}"),
                code,
                param_type,
                format!("Resource.{code}"),
            )
            .with_base(["Resource"])
        };
        let mut definitions = vec![
            definition("gender", SearchParamType::Token),
            definition("birthdate", SearchParamType::Date),
            definition("_profile", SearchParamType::Uri),
        ];
        for code in ["_text", "_content", "_filter"] {
            for param_type in every_param_type() {
                definitions.push(definition(code, param_type));
            }
        }
        definitions.push(definition("gender", SearchParamType::Token));
        let listed: Vec<(String, SearchParamType)> = capability_params(&definitions)
            .into_iter()
            .map(|param| (param.name, param.param_type))
            .collect();
        assert_eq!(
            listed,
            [
                ("gender".to_string(), SearchParamType::Token),
                ("birthdate".to_string(), SearchParamType::Date),
                ("_profile".to_string(), SearchParamType::Uri),
            ]
        );
    }

    /// The hook answers what `validate` does: a query with one parameter,
    /// with no modifier and a value every gate accepts, is refused iff the
    /// hook answers `false`, for every type and for the names `validate`
    /// treats apart. Modifiers are left out: every one is refused, and the
    /// hook is asked about a parameter without one. A URI parameter passes
    /// both, and `uri::compile` serves it since #166 (`f97573dc5`).
    #[test]
    fn serves_search_param_agrees_with_validate() {
        // A date `validate_date_values` accepts, which is also a token,
        // URI and string value no gate refuses.
        let value = "2020-01-01";
        for param_type in every_param_type() {
            for code in [
                "code",
                "date",
                "url",
                "_id",
                "_lastUpdated",
                "_tag",
                "_profile",
                "_security",
                "_text",
                "_content",
                "_filter",
                "near",
            ] {
                let single = query(vec![param(code, param_type, value)]);
                assert_eq!(
                    validate(&single).is_ok(),
                    serves_param(code, param_type),
                    "{code} as {param_type}: {:?}",
                    validate(&single)
                );
            }
        }
    }
}

/// Which queries the engine answers so far, and the `_id` sets it reads.
#[cfg(test)]
mod plan_tests {
    use super::*;
    use crate::types::{SearchParameter, SearchValue};

    fn ids(values: &[&str]) -> SearchParameter {
        SearchParameter {
            name: "_id".to_string(),
            param_type: SearchParamType::Token,
            values: values.iter().map(|value| SearchValue::eq(*value)).collect(),
            ..Default::default()
        }
    }

    fn query(params: Vec<SearchParameter>) -> SearchQuery {
        params
            .into_iter()
            .fold(SearchQuery::new("Patient"), SearchQuery::with_parameter)
    }

    fn plan_ids(params: Vec<SearchParameter>) -> Vec<String> {
        match Plan::of(&query(params)) {
            Some(Plan::Ids(ids)) => ids,
            other => panic!("expected Plan::Ids, got {other:?}"),
        }
    }

    #[test]
    fn several_id_parameters_are_intersected_before_any_read() {
        // G37: `_id=a,b&_id=b` reads `b` only; disjoint sets read nothing.
        assert_eq!(plan_ids(vec![ids(&["a", "b", "a"])]), ["a", "b"]);
        assert_eq!(plan_ids(vec![ids(&["a", "b"]), ids(&["b"])]), ["b"]);
        assert!(plan_ids(vec![ids(&["a"]), ids(&["b"])]).is_empty());
        // C2: compared whole, so the pipe is part of the id read.
        assert_eq!(plan_ids(vec![ids(&["sys|abc"])]), ["sys|abc"]);
    }

    #[test]
    fn only_the_queries_the_engine_serves_are_planned() {
        assert_eq!(
            Plan::of(&SearchQuery::new("Patient")),
            Some(Plan::Unfiltered)
        );
        let gender = SearchParameter {
            name: "gender".to_string(),
            param_type: SearchParamType::Token,
            values: vec![SearchValue::eq("female")],
            ..Default::default()
        };
        assert_eq!(
            Plan::of(&query(vec![ids(&["a"]), gender])),
            Some(Plan::Modules)
        );
        let mut in_compartment = query(vec![ids(&["a"])]);
        in_compartment.compartment = Some(crate::types::CompartmentMembership {
            params: vec!["link".to_string()],
            reference: "Patient/p".to_string(),
        });
        assert_eq!(
            Plan::of(&in_compartment),
            Some(Plan::Ids(vec!["a".to_string()])),
            "a compartment is a residual on the _id plan"
        );
        let mut whole_type = SearchQuery::new("Patient");
        whole_type.compartment = in_compartment.compartment.clone();
        assert_eq!(
            Plan::of(&whole_type),
            Some(Plan::TypeScan),
            "never Unfiltered, whose count has no residuals"
        );
    }
}

/// `search()` and `search_count()` on a backend connected to the node at
/// `HFS_TEST_CASSANDRA_URL` (skipped when unset).
#[cfg(test)]
mod node_tests {
    use super::*;
    use crate::backends::cassandra::test_support::test_config;
    use crate::error::{BackendError, StorageError};
    use crate::tenant::{TenantId, TenantPermissions};

    async fn backend() -> Option<CassandraBackend> {
        backend_with(|_| {}).await
    }

    /// [`backend`] with `edit` applied to its configuration.
    async fn backend_with(
        edit: impl FnOnce(&mut crate::backends::cassandra::CassandraConfig),
    ) -> Option<CassandraBackend> {
        let url = std::env::var("HFS_TEST_CASSANDRA_URL")
            .ok()
            .filter(|url| !url.trim().is_empty())?;
        let mut config = crate::backends::cassandra::CassandraConfig {
            contact_points: vec![url],
            ..test_config()
        };
        edit(&mut config);
        Some(CassandraBackend::connect(config).await.expect("connect"))
    }

    /// Both validate first, so a refused query gets its own error, and a
    /// valid one is served.
    #[tokio::test]
    async fn search_and_search_count_validate_before_anything_else() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let tenant = TenantContext::new(
            TenantId::new(format!("test-validation-{}", uuid::Uuid::new_v4().simple())),
            TenantPermissions::full_access(),
        );
        let mut refused = SearchQuery::new("Patient");
        refused.offset = Some(20);
        // A URI parameter, served since 6c (#131); nothing carries it.
        let served = SearchQuery::new("Patient").with_parameter(crate::types::SearchParameter {
            name: "_profile".to_string(),
            param_type: SearchParamType::Uri,
            values: vec![crate::types::SearchValue::eq("http://example.org/p")],
            ..Default::default()
        });

        assert!(matches!(
            backend.search(&tenant, &refused).await,
            Err(StorageError::Search(SearchError::QueryParseError { .. }))
        ));
        assert!(matches!(
            backend.search_count(&tenant, &refused).await,
            Err(StorageError::Search(SearchError::QueryParseError { .. }))
        ));
        let page = backend.search(&tenant, &served).await.expect("served");
        assert!(page.resources.items.is_empty());
        assert_eq!(
            backend
                .search_count(&tenant, &served)
                .await
                .expect("served"),
            0
        );
    }

    /// The backend overrides `serves_search_param` (the trait's default
    /// answers `true` for everything): a token parameter is served, and a
    /// string one, and `_filter` typed token, are not.
    #[tokio::test]
    async fn the_backend_answers_serves_search_param_itself() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        assert!(backend.serves_search_param("Observation", "code", SearchParamType::Token));
        assert!(!backend.serves_search_param("Patient", "name", SearchParamType::String));
        assert!(!backend.serves_search_param("Patient", "_filter", SearchParamType::Token));
    }

    /// `_contained=true|both` is refused when the backend is called
    /// directly, for search and count. Without the check an unfiltered
    /// query answers as if `_contained` were absent, from top-level
    /// resources only, with no contained resource ever matched.
    #[tokio::test]
    async fn search_and_search_count_refuse_contained() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let tenant = fresh_tenant("test-validation-contained");
        create_patients(&backend, &tenant, 1).await;
        for mode in [ContainedMode::On, ContainedMode::Both] {
            let mut query = SearchQuery::new("Patient");
            query.contained = mode;
            let refused = |result: &StorageResult<_>| {
                matches!(
                    result,
                    Err(StorageError::Backend(BackendError::UnsupportedCapability { capability, .. }))
                        if capability == "_contained"
                )
            };
            let search = backend.search(&tenant, &query).await.map(|_| ());
            assert!(refused(&search), "search, {mode:?}: {search:?}");
            let count = backend.search_count(&tenant, &query).await.map(|_| ());
            assert!(refused(&count), "search_count, {mode:?}: {count:?}");
        }
    }

    fn fresh_tenant(label: &str) -> TenantContext {
        TenantContext::new(
            TenantId::new(format!("{label}-{}", uuid::Uuid::new_v4().simple())),
            TenantPermissions::full_access(),
        )
    }

    async fn create_patients(
        backend: &CassandraBackend,
        tenant: &TenantContext,
        n: usize,
    ) -> Vec<String> {
        let mut ids = Vec::new();
        for _ in 0..n {
            let stored = crate::core::ResourceStorage::create(
                backend,
                tenant,
                "Patient",
                serde_json::json!({ "resourceType": "Patient" }),
                crate::backends::cassandra::test_support::test_fhir_version(),
            )
            .await
            .expect("create");
            ids.push(stored.id().to_string());
        }
        ids
    }

    /// Every page of `query`, following `next` to the end.
    async fn every_page(
        backend: &CassandraBackend,
        tenant: &TenantContext,
        mut query: SearchQuery,
    ) -> Vec<SearchResult> {
        let mut pages = Vec::new();
        loop {
            let page = backend.search(tenant, &query).await.expect("search");
            let next = page.resources.page_info.next_cursor.clone();
            pages.push(page);
            match next {
                Some(cursor) => query.cursor = Some(cursor),
                None => break,
            }
        }
        pages
    }

    /// Step 6's exit criterion: "a search with no parameters pages through
    /// 1,000 fixtures with no duplicates and no gaps" (#128). The Patients
    /// are created 16 at a time, so several share a `last_updated`
    /// millisecond, and a page of 37 never ends on a batch boundary. Every
    /// page but the last has `next`, no page has `previous`
    /// (http.html#paging), and the order is `(last_updated DESC, id DESC)`
    /// throughout.
    #[tokio::test]
    async fn an_unfiltered_search_pages_through_1000_fixtures_with_no_duplicates_and_no_gaps() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let tenant = fresh_tenant("test-search-1000");
        let created: Vec<String> = stream::iter(0..1000)
            .map(|_| async {
                crate::core::ResourceStorage::create(
                    &backend,
                    &tenant,
                    "Patient",
                    serde_json::json!({ "resourceType": "Patient" }),
                    crate::backends::cassandra::test_support::test_fhir_version(),
                )
                .await
                .expect("create")
                .id()
                .to_string()
            })
            .buffer_unordered(16)
            .collect()
            .await;
        let created: std::collections::BTreeSet<String> = created.into_iter().collect();
        assert_eq!(created.len(), 1000);

        let pages = every_page(
            &backend,
            &tenant,
            SearchQuery::new("Patient").with_count(37),
        )
        .await;
        assert_eq!(pages.len(), 28, "27 pages of 37 and one of 1");
        for (n, page) in pages.iter().enumerate() {
            let info = &page.resources.page_info;
            let last = n + 1 == pages.len();
            assert_eq!(page.resources.len(), if last { 1 } else { 37 }, "page {n}");
            assert_eq!(info.next_cursor.is_some(), !last, "page {n}: next");
            assert!(info.previous_cursor.is_none(), "page {n}: no previous");
        }
        let found: Vec<&StoredResource> = pages
            .iter()
            .flat_map(|page| &page.resources.items)
            .collect();
        let distinct: std::collections::BTreeSet<String> = found
            .iter()
            .map(|resource| resource.id().to_string())
            .collect();
        assert_eq!(found.len(), 1000, "no duplicate");
        assert_eq!(distinct, created, "no gap");
        assert!(
            found
                .windows(2)
                .any(|pair| pair[0].last_modified() == pair[1].last_modified()),
            "some fixtures share a millisecond, so the cursor's ties are exercised"
        );
        assert!(
            found
                .windows(2)
                .all(|pair| (pair[0].last_modified(), pair[0].id())
                    > (pair[1].last_modified(), pair[1].id())),
            "strictly newest first: (last_updated DESC, id DESC)"
        );
    }

    /// More rows than one index read returns (`BATCH_ROWS`): the type scan's
    /// one stream crosses its batch boundaries, on one page and on pages
    /// that end mid-batch, and the count reads to the end
    /// (ADR-anastasiabryz-0005).
    #[tokio::test]
    async fn an_unfiltered_search_streams_across_batch_boundaries() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let tenant = fresh_tenant("test-search-batches");
        let n = 2 * BATCH_ROWS + 5;
        let ids: std::collections::BTreeSet<String> = create_patients(&backend, &tenant, n)
            .await
            .into_iter()
            .collect();

        super::r1_probe::record();
        let one = every_page(
            &backend,
            &tenant,
            SearchQuery::new("Patient").with_count(1000),
        )
        .await;
        let at_batches = super::r1_probe::take();
        assert_eq!(one.len(), 1, "one page");
        // Three batches (100, 100, 5). Each one after the first is read
        // while the R1 stage still holds the batch before's last reads: the
        // stream doesn't drain at the boundary.
        assert_eq!(at_batches.len(), 3, "three index batches: {at_batches:?}");
        assert!(
            at_batches[1..].iter().all(|&held| held > 0),
            "R1 reads held as each later batch is read: {at_batches:?}"
        );
        let found: std::collections::BTreeSet<String> = one[0]
            .resources
            .items
            .iter()
            .map(|resource| resource.id().to_string())
            .collect();
        assert_eq!(one[0].resources.items.len(), n, "no row read twice");
        assert_eq!(found, ids, "every Patient, across three batches");

        let pages = every_page(
            &backend,
            &tenant,
            SearchQuery::new("Patient").with_count(90),
        )
        .await;
        let sizes: Vec<usize> = pages.iter().map(|page| page.resources.len()).collect();
        assert_eq!(sizes, [90, 90, 25], "pages end mid-batch");
        let paged: Vec<String> = pages
            .iter()
            .flat_map(|page| &page.resources.items)
            .map(|resource| resource.id().to_string())
            .collect();
        assert_eq!(
            paged
                .iter()
                .cloned()
                .collect::<std::collections::BTreeSet<_>>(),
            ids,
            "no gap"
        );
        assert_eq!(paged.len(), n, "no duplicate");

        // A `_lastUpdated` count runs the type scan to the end (an
        // unfiltered count uses `count` instead).
        let since = last_updated(&[&["gt2000-01-01".to_string()]]);
        assert_eq!(
            backend.search_count(&tenant, &since).await.unwrap(),
            n as u64
        );
    }

    /// `GET /Patient?_count=10` over 25 Patients, 3 of them deleted: 10, 10
    /// and 2, newest first, each live one once; `next` on every page but
    /// the last; no `previous` (walkthrough 5.6, 5.10).
    #[tokio::test]
    async fn an_unfiltered_search_pages_every_live_resource_once() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let tenant = fresh_tenant("test-search-unfiltered");
        let ids = create_patients(&backend, &tenant, 25).await;
        for id in &ids[..3] {
            crate::core::ResourceStorage::delete(&backend, &tenant, "Patient", id)
                .await
                .expect("delete");
        }
        let live: std::collections::BTreeSet<String> = ids[3..].iter().cloned().collect();

        let pages = every_page(
            &backend,
            &tenant,
            SearchQuery::new("Patient").with_count(10),
        )
        .await;
        let sizes: Vec<usize> = pages.iter().map(|page| page.resources.len()).collect();
        assert_eq!(sizes, [10, 10, 2]);
        for (n, page) in pages.iter().enumerate() {
            let info = &page.resources.page_info;
            assert_eq!(info.has_next, n < 2, "page {n}: has_next");
            assert_eq!(info.next_cursor.is_some(), n < 2, "page {n}: next");
            assert!(info.previous_cursor.is_none(), "page {n}: no previous");
        }
        let found: Vec<&StoredResource> = pages
            .iter()
            .flat_map(|page| &page.resources.items)
            .collect();
        let distinct: std::collections::BTreeSet<String> = found
            .iter()
            .map(|resource| resource.id().to_string())
            .collect();
        assert_eq!(found.len(), distinct.len(), "no resource on two pages");
        assert_eq!(distinct, live, "every live Patient, no deleted one");
        assert!(
            found
                .windows(2)
                .all(|pair| (pair[0].last_modified(), pair[0].id())
                    >= (pair[1].last_modified(), pair[1].id())),
            "newest first: (last_updated DESC, id DESC)"
        );
    }

    /// An index row with no `resources` row is a candidate the tag check
    /// hides: it is never returned. Planted, so the tenant is
    /// `test-planted-` (#127).
    #[tokio::test]
    async fn an_orphan_index_row_is_hidden() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let tenant = fresh_tenant("test-planted-search-orphan");
        let ids = create_patients(&backend, &tenant, 3).await;
        backend
            .session
            .execute(
                "INSERT INTO resources_by_type \
                 (tenant_id, resource_type, last_updated, id, version_id, fhir_version) \
                 VALUES (?, ?, ?, ?, ?, ?)",
                vec![
                    Value::from(tenant.tenant_id().as_str()),
                    Value::from("Patient"),
                    Value::from(Utc::now() + chrono::Duration::hours(1)),
                    Value::from("orphan"),
                    Value::from(1_i32),
                    Value::from("4.0"),
                ],
                StatementKind::Write,
            )
            .await
            .expect("plant");

        let page = backend
            .search(&tenant, &SearchQuery::new("Patient"))
            .await
            .expect("search");
        let found: std::collections::BTreeSet<String> = page
            .resources
            .items
            .iter()
            .map(|resource| resource.id().to_string())
            .collect();
        assert_eq!(found, ids.into_iter().collect());
        assert!(page.resources.page_info.next_cursor.is_none());
    }

    /// A cursor `mint` did not make is 400 `InvalidCursor` (`coverage.md`
    /// section 5).
    #[tokio::test]
    async fn a_malformed_cursor_is_invalid() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let mut query = SearchQuery::new("Patient");
        query.cursor = Some("garbage".to_string());
        assert!(matches!(
            backend
                .search(&fresh_tenant("test-search-cursor"), &query)
                .await,
            Err(StorageError::Search(SearchError::InvalidCursor { .. }))
        ));
    }

    /// `_count=0` and `_summary=count` read no page, yet a malformed cursor
    /// is still 400 `InvalidCursor`, on each plan the count can take: the
    /// unfiltered search, a `_lastUpdated` scan and `_id`. A cursor a page
    /// minted is accepted, and the total still counts the whole search.
    #[tokio::test]
    async fn a_count_only_search_still_refuses_a_malformed_cursor() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let tenant = fresh_tenant("test-search-count-cursor");
        create_patients(&backend, &tenant, 3).await;
        let param =
            |name: &str, param_type: SearchParamType, value: &str| crate::types::SearchParameter {
                name: name.to_string(),
                param_type,
                values: vec![crate::types::SearchValue::parse(value)],
                ..Default::default()
            };
        let plans = [
            ("unfiltered", SearchQuery::new("Patient")),
            (
                "_lastUpdated",
                SearchQuery::new("Patient").with_parameter(param(
                    "_lastUpdated",
                    SearchParamType::Date,
                    "gt2000-01-01",
                )),
            ),
            (
                "_id",
                SearchQuery::new("Patient").with_parameter(param(
                    "_id",
                    SearchParamType::Token,
                    "absent",
                )),
            ),
        ];
        for (plan, base) in plans {
            let count_zero = base.clone().with_count(0);
            let mut summary_count = base.clone();
            summary_count.summary = Some(SummaryMode::Count);
            for (mode, mut query) in [("_count=0", count_zero), ("_summary=count", summary_count)] {
                query.cursor = Some("garbage".to_string());
                let result = backend.search(&tenant, &query).await;
                assert!(
                    matches!(
                        result,
                        Err(StorageError::Search(SearchError::InvalidCursor { .. }))
                    ),
                    "{plan}, {mode}: 400 InvalidCursor, not {result:?}"
                );
            }
        }

        // A cursor a page minted decodes, and the total ignores it.
        let first = backend
            .search(&tenant, &SearchQuery::new("Patient").with_count(1))
            .await
            .unwrap();
        let cursor = first.resources.page_info.next_cursor.clone().expect("next");
        let query = SearchQuery::new("Patient")
            .with_count(0)
            .with_cursor(cursor);
        let result = backend.search(&tenant, &query).await.unwrap();
        assert!(result.resources.is_empty());
        assert_eq!(
            result.total,
            Some(3),
            "the whole search, not after the cursor"
        );
    }

    /// Plants a `resources_by_type` row with no `resources` row behind it.
    async fn plant_type_row(
        backend: &CassandraBackend,
        tenant: &TenantContext,
        id: &str,
        fhir_version: &str,
    ) {
        backend
            .session
            .execute(
                "INSERT INTO resources_by_type \
                 (tenant_id, resource_type, last_updated, id, version_id, fhir_version) \
                 VALUES (?, ?, ?, ?, ?, ?)",
                vec![
                    Value::from(tenant.tenant_id().as_str()),
                    Value::from("Patient"),
                    Value::from(Utc::now()),
                    Value::from(id),
                    Value::from(1_i32),
                    Value::from(fhir_version),
                ],
                StatementKind::Write,
            )
            .await
            .expect("plant");
    }

    /// `search_count` with no filters is `count(tenant, Some(type))`: the
    /// live rows of `resources_by_type`, with no tag check, so a planted
    /// orphan row counts too (walkthrough 5.9, G7). With a FHIR version
    /// named, only that version's rows count (G34). Planted, so the tenant
    /// is `test-planted-` (#127).
    #[tokio::test]
    async fn an_unfiltered_count_counts_the_type_and_its_version() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let tenant = fresh_tenant("test-planted-search-count");
        let ids = create_patients(&backend, &tenant, 5).await;
        crate::core::ResourceStorage::delete(&backend, &tenant, "Patient", &ids[0])
            .await
            .expect("delete");
        // Two rows of a version no resource here has.
        plant_type_row(&backend, &tenant, "other-1", "0.0-planted").await;
        plant_type_row(&backend, &tenant, "other-2", "0.0-planted").await;

        let all = SearchQuery::new("Patient");
        assert_eq!(
            backend.search_count(&tenant, &all).await.unwrap(),
            6,
            "4 live + 2 planted"
        );

        let version = crate::backends::cassandra::test_support::test_fhir_version();
        let one_version = SearchQuery::new("Patient").with_fhir_version(version);
        assert_eq!(
            backend.search_count(&tenant, &one_version).await.unwrap(),
            4,
            "only the live rows of {version:?}"
        );
        assert_eq!(
            backend
                .search_count(&fresh_tenant("test-search-count-empty"), &all)
                .await
                .unwrap(),
            0
        );
    }

    /// A `resources_by_type` row of a live resource, tagged with a version
    /// it no longer has, is stale: the type scan's tag check hides it, so
    /// the resource comes back once, from its live row, and queues the stale
    /// row for repair (walkthrough 5.1, step 4). Planted, so the tenant is
    /// `test-planted-` (#127).
    #[tokio::test]
    async fn a_stale_type_row_of_a_live_resource_is_hidden_and_repaired() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let tenant = fresh_tenant("test-planted-search-stale-tag");
        let ids = create_patients(&backend, &tenant, 2).await;
        let version = crate::backends::cassandra::test_support::test_fhir_version();
        backend
            .session
            .execute(
                "INSERT INTO resources_by_type \
                 (tenant_id, resource_type, last_updated, id, version_id, fhir_version) \
                 VALUES (?, ?, ?, ?, ?, ?)",
                vec![
                    Value::from(tenant.tenant_id().as_str()),
                    Value::from("Patient"),
                    Value::from(Utc::now() + chrono::Duration::hours(1)),
                    Value::from(ids[0].as_str()),
                    Value::from(99_i32),
                    Value::from(version.as_mime_param()),
                ],
                StatementKind::Write,
            )
            .await
            .expect("plant");
        let before = backend.repair_stats();

        let page = backend
            .search(&tenant, &SearchQuery::new("Patient").with_count(10))
            .await
            .expect("search");
        let mut found: Vec<String> = page
            .resources
            .items
            .iter()
            .map(|resource| resource.id().to_string())
            .collect();
        found.sort();
        let mut expected = ids.clone();
        expected.sort();
        assert_eq!(found, expected, "each Patient once, the stale row hidden");
        let ran = backend.repair_stats().since(&before);
        assert_eq!(ran.queued, 1, "the stale row was queued: {ran:?}");
    }

    /// A filtered `search_count` hides a stale type row and queues no
    /// repair (`repair.rs`, "Step 6's contract"; walkthrough 5.9); a page
    /// of the same query queues it. Planted, so the tenant is
    /// `test-planted-` (#127).
    #[tokio::test]
    async fn a_filtered_count_queues_no_repair() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let tenant = fresh_tenant("test-planted-search-count-no-repair");
        let ids = create_patients(&backend, &tenant, 2).await;
        let version = crate::backends::cassandra::test_support::test_fhir_version();
        backend
            .session
            .execute(
                "INSERT INTO resources_by_type \
                 (tenant_id, resource_type, last_updated, id, version_id, fhir_version) \
                 VALUES (?, ?, ?, ?, ?, ?)",
                vec![
                    Value::from(tenant.tenant_id().as_str()),
                    Value::from("Patient"),
                    Value::from(Utc::now() + chrono::Duration::hours(1)),
                    Value::from(ids[0].as_str()),
                    Value::from(99_i32),
                    Value::from(version.as_mime_param()),
                ],
                StatementKind::Write,
            )
            .await
            .expect("plant");
        let filtered = last_updated(&[&["ge2000-01-01".to_string()]]);
        super::repair_probe::take();

        assert_eq!(backend.search_count(&tenant, &filtered).await.unwrap(), 2);
        assert_eq!(super::repair_probe::take(), 0, "a count queued a repair");

        backend
            .search(&tenant, &filtered.with_count(10))
            .await
            .unwrap();
        assert_eq!(
            super::repair_probe::take(),
            1,
            "a page queues the stale row"
        );
    }

    /// With a FHIR version named, the type scan drops another version's
    /// `resources_by_type` rows on the row's own column, before any point
    /// read (G34): a planted row of another version is never read, so it is
    /// not queued, while the same search without a version reads it.
    /// Planted, so the tenant is `test-planted-` (#127).
    #[tokio::test]
    async fn a_version_filter_drops_other_versions_rows_before_reading_them() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let tenant = fresh_tenant("test-planted-search-version-page");
        let ids = create_patients(&backend, &tenant, 2).await;
        plant_type_row(&backend, &tenant, "other-version", "0.0-planted").await;
        let version = crate::backends::cassandra::test_support::test_fhir_version();
        let page_ids = |page: &SearchResult| -> std::collections::BTreeSet<String> {
            page.resources
                .items
                .iter()
                .map(|resource| resource.id().to_string())
                .collect()
        };

        let before = backend.repair_stats();
        let one_version = SearchQuery::new("Patient")
            .with_fhir_version(version)
            .with_count(10);
        let page = backend.search(&tenant, &one_version).await.expect("search");
        assert_eq!(page_ids(&page), ids.iter().cloned().collect());
        assert_eq!(
            backend.repair_stats().since(&before).queued,
            0,
            "the other version's row was never read"
        );

        let before = backend.repair_stats();
        let any_version = SearchQuery::new("Patient").with_count(10);
        let page = backend.search(&tenant, &any_version).await.expect("search");
        assert_eq!(page_ids(&page), ids.iter().cloned().collect());
        assert_eq!(
            backend.repair_stats().since(&before).queued,
            1,
            "without a version, the row is read and hidden as an orphan"
        );
    }

    /// A FHIR version this build has besides the one the tests write. Only a
    /// build of two versions has one: with R4 alone, every R1 row decodes to
    /// R4 and the R1 check can never drop a resource.
    #[cfg(all(feature = "R4", feature = "R5"))]
    fn other_fhir_version() -> helios_fhir::FhirVersion {
        let written = crate::backends::cassandra::test_support::test_fhir_version();
        *helios_fhir::FhirVersion::enabled_versions()
            .iter()
            .find(|version| **version != written)
            .expect("R4 and R5 are both enabled")
    }

    /// A `resources_by_type` row with no `fhir_version` passes the type
    /// scan's row filter, so only the R1 check drops its resource when the
    /// query names another version (G34). With the resource's own version,
    /// it is found. Planted, so the tenant is `test-planted-` (#127). Needs
    /// two FHIR versions in the build: CI's all-versions job runs it.
    #[cfg(all(feature = "R4", feature = "R5"))]
    #[tokio::test]
    async fn the_type_scan_drops_another_version_at_r1_when_the_row_has_none() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let tenant = fresh_tenant("test-planted-search-version-r1");
        let ids = create_patients(&backend, &tenant, 2).await;
        let rows = backend
            .session
            .rows(
                "SELECT last_updated, id FROM resources_by_type \
                 WHERE tenant_id = ? AND resource_type = ?",
                vec![
                    Value::from(tenant.tenant_id().as_str()),
                    Value::from("Patient"),
                ],
                StatementKind::Read,
            )
            .await
            .expect("read the type rows");
        let at: DateTime<Utc> = rows
            .iter()
            .find(|row| IntoRustByName::<String>::get_r_by_name(*row, "id").unwrap() == ids[0])
            .expect("the first Patient's row")
            .get_r_by_name("last_updated")
            .unwrap();
        backend
            .session
            .execute(
                "UPDATE resources_by_type SET fhir_version = null \
                 WHERE tenant_id = ? AND resource_type = ? AND last_updated = ? AND id = ?",
                vec![
                    Value::from(tenant.tenant_id().as_str()),
                    Value::from("Patient"),
                    Value::from(at),
                    Value::from(ids[0].as_str()),
                ],
                StatementKind::Write,
            )
            .await
            .expect("plant");
        let page_ids = |page: &SearchResult| -> std::collections::BTreeSet<String> {
            page.resources
                .items
                .iter()
                .map(|resource| resource.id().to_string())
                .collect()
        };
        let other = other_fhir_version();
        let written = crate::backends::cassandra::test_support::test_fhir_version();

        let page = backend
            .search(
                &tenant,
                &SearchQuery::new("Patient")
                    .with_fhir_version(other)
                    .with_count(10),
            )
            .await
            .expect("search");
        assert!(
            page_ids(&page).is_empty(),
            "{other:?}: R1 says {written:?}, so the row with no version is dropped"
        );
        // A `_lastUpdated` count runs the same scan to the end.
        let since = last_updated(&[&["gt2000-01-01".to_string()]]).with_fhir_version(other);
        assert_eq!(backend.search_count(&tenant, &since).await.unwrap(), 0);

        let page = backend
            .search(
                &tenant,
                &SearchQuery::new("Patient")
                    .with_fhir_version(written)
                    .with_count(10),
            )
            .await
            .expect("search");
        assert_eq!(
            page_ids(&page),
            ids.iter().cloned().collect(),
            "{written:?}: the row with no version passes and R1 agrees"
        );
    }

    /// `_id` reads no index row, so the R1 check is its only FHIR version
    /// check (G34): another version finds nothing, the resource's own finds
    /// it, in the page and in the count. Needs two FHIR versions in the
    /// build: CI's all-versions job runs it.
    #[cfg(all(feature = "R4", feature = "R5"))]
    #[tokio::test]
    async fn an_id_search_drops_another_version_at_r1() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let tenant = fresh_tenant("test-search-id-version");
        let ids = create_patients(&backend, &tenant, 2).await;
        let by_id = SearchQuery::new("Patient")
            .with_parameter(crate::types::SearchParameter {
                name: "_id".to_string(),
                param_type: SearchParamType::Token,
                values: ids
                    .iter()
                    .map(|id| crate::types::SearchValue::parse(id))
                    .collect(),
                ..Default::default()
            })
            .with_count(10);
        let other = other_fhir_version();
        let written = crate::backends::cassandra::test_support::test_fhir_version();

        let query = by_id.clone().with_fhir_version(other);
        let page = backend.search(&tenant, &query).await.expect("search");
        assert!(
            page.resources.items.is_empty(),
            "{other:?}: R1 says {written:?}"
        );
        assert_eq!(backend.search_count(&tenant, &query).await.unwrap(), 0);

        let query = by_id.with_fhir_version(written);
        let page = backend.search(&tenant, &query).await.expect("search");
        let mut found: Vec<String> = page
            .resources
            .items
            .iter()
            .map(|resource| resource.id().to_string())
            .collect();
        found.sort();
        let mut expected = ids.clone();
        expected.sort();
        assert_eq!(found, expected);
        assert_eq!(backend.search_count(&tenant, &query).await.unwrap(), 2);
    }

    /// Observations of three kinds: members of `Patient/p1` through
    /// `subject`, through `performer` or through a versioned reference, and
    /// non-members (another patient, no reference). Oldest first.
    async fn create_observations(
        backend: &CassandraBackend,
        tenant: &TenantContext,
    ) -> Vec<(String, bool)> {
        let bodies = [
            (
                serde_json::json!({ "subject": { "reference": "Patient/p1" } }),
                true,
            ),
            (
                serde_json::json!({ "subject": { "reference": "Patient/p2" } }),
                false,
            ),
            (
                serde_json::json!({ "performer": [{ "reference": "Patient/p1" }] }),
                true,
            ),
            (serde_json::json!({}), false),
            (
                serde_json::json!({ "subject": { "reference": "Patient/p1/_history/3" } }),
                true,
            ),
            (
                serde_json::json!({ "subject": { "reference": "Patient/p11" } }),
                false,
            ),
        ];
        let mut made = Vec::new();
        for (mut body, member) in bodies {
            body["resourceType"] = serde_json::json!("Observation");
            body["status"] = serde_json::json!("final");
            let stored = crate::core::ResourceStorage::create(
                backend,
                tenant,
                "Observation",
                body,
                crate::backends::cassandra::test_support::test_fhir_version(),
            )
            .await
            .expect("create");
            made.push((stored.id().to_string(), member));
        }
        made
    }

    fn in_p1(mut query: SearchQuery) -> SearchQuery {
        query.compartment = Some(crate::types::CompartmentMembership {
            params: vec!["subject".to_string(), "performer".to_string()],
            reference: "Patient/p1".to_string(),
        });
        query
    }

    /// `GET /Patient/p1/Observation`, and any search under a `patient/`
    /// scope: only members, newest first, paged through the cursor and
    /// counted, never the whole type (walkthrough 5.11, G33).
    #[tokio::test]
    async fn a_compartment_search_returns_and_counts_only_members() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let tenant = fresh_tenant("test-search-compartment");
        let made = create_observations(&backend, &tenant).await;
        let members: Vec<&str> = made
            .iter()
            .filter(|(_, member)| *member)
            .map(|(id, _)| id.as_str())
            .collect();
        let mut expected = Vec::new();
        for id in &members {
            let resource = crate::core::ResourceStorage::read(&backend, &tenant, "Observation", id)
                .await
                .unwrap()
                .unwrap();
            expected.push((resource.last_modified(), id.to_string()));
        }
        expected.sort_by(|a, b| b.cmp(a));
        let expected: Vec<String> = expected.into_iter().map(|(_, id)| id).collect();

        let query = in_p1(SearchQuery::new("Observation"));
        let pages = every_page(&backend, &tenant, query.clone().with_count(1)).await;
        let found: Vec<String> = pages.iter().flat_map(ids_of).collect();
        assert_eq!(found, expected, "members only, newest first, one a page");
        assert_eq!(pages.len(), 3);

        assert_eq!(backend.search_count(&tenant, &query).await.unwrap(), 3);
        let mut total = query.clone();
        total.total = Some(crate::types::TotalMode::Accurate);
        assert_eq!(
            backend.search(&tenant, &total).await.unwrap().total,
            Some(3)
        );

        // A compartment with no params has no members.
        let mut no_params = query;
        no_params.compartment.as_mut().unwrap().params.clear();
        assert!(ids_of(&backend.search(&tenant, &no_params).await.unwrap()).is_empty());
        assert_eq!(backend.search_count(&tenant, &no_params).await.unwrap(), 0);
    }

    /// The compartment is a residual on the `_id` and `_lastUpdated` plans
    /// too: `_id` naming a member and a non-member returns the member.
    #[tokio::test]
    async fn a_compartment_filters_the_id_and_last_updated_plans() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let tenant = fresh_tenant("test-search-compartment-plans");
        let made = create_observations(&backend, &tenant).await;
        let (member, other) = (made[0].0.as_str(), made[1].0.as_str());

        let mut by_id = id_query(&[member, other]);
        by_id.resource_type = "Observation".to_string();
        assert_eq!(
            ids_of(&backend.search(&tenant, &in_p1(by_id)).await.unwrap()),
            [member]
        );

        let mut since = last_updated(&[&["ge2000-01-01".to_string()]]);
        since.resource_type = "Observation".to_string();
        assert_eq!(
            backend.search_count(&tenant, &in_p1(since)).await.unwrap(),
            3
        );
    }

    /// `_total=accurate` (and `estimate`) adds the count to the page;
    /// `_total=none` or absent adds none; `_count=0` and `_summary=count`
    /// give the total and no entries (walkthrough 5.9).
    #[tokio::test]
    async fn totals_and_count_zero_carry_the_count() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let tenant = fresh_tenant("test-search-total");
        create_patients(&backend, &tenant, 7).await;
        let page_of = |total: Option<crate::types::TotalMode>| {
            let mut query = SearchQuery::new("Patient").with_count(3);
            query.total = total;
            query
        };

        for total in [
            crate::types::TotalMode::Accurate,
            crate::types::TotalMode::Estimate,
        ] {
            let result = backend
                .search(&tenant, &page_of(Some(total)))
                .await
                .unwrap();
            assert_eq!(result.resources.len(), 3, "{total:?}: the page as usual");
            assert_eq!(result.total, Some(7), "{total:?}");
        }
        for total in [None, Some(crate::types::TotalMode::None)] {
            let result = backend.search(&tenant, &page_of(total)).await.unwrap();
            assert_eq!(result.resources.len(), 3);
            assert_eq!(result.total, None, "{total:?}: no total computed");
        }

        let count_zero = SearchQuery::new("Patient").with_count(0);
        let mut summary_count = SearchQuery::new("Patient");
        summary_count.summary = Some(SummaryMode::Count);
        summary_count.total = Some(crate::types::TotalMode::Accurate);
        for (case, query) in [("_count=0", count_zero), ("_summary=count", summary_count)] {
            let result = backend.search(&tenant, &query).await.unwrap();
            assert!(result.resources.is_empty(), "{case}: no entries");
            assert!(
                result.resources.page_info.next_cursor.is_none(),
                "{case}: no next"
            );
            assert_eq!(result.total, Some(7), "{case}");
        }
    }

    /// `ids` in the default order, `(last_updated DESC, id DESC)`, from
    /// their stored `last_updated` (two creates can share a millisecond).
    async fn newest_first(
        backend: &CassandraBackend,
        tenant: &TenantContext,
        ids: &[&str],
    ) -> Vec<String> {
        let mut keyed = Vec::new();
        for id in ids {
            let resource = crate::core::ResourceStorage::read(backend, tenant, "Patient", id)
                .await
                .expect("read")
                .expect("live");
            keyed.push((resource.last_modified(), id.to_string()));
        }
        keyed.sort_by(|a, b| b.cmp(a));
        keyed.into_iter().map(|(_, id)| id).collect()
    }

    fn id_query(values: &[&str]) -> SearchQuery {
        SearchQuery::new("Patient").with_parameter(crate::types::SearchParameter {
            name: "_id".to_string(),
            param_type: SearchParamType::Token,
            values: values
                .iter()
                .map(|value| crate::types::SearchValue::eq(*value))
                .collect(),
            ..Default::default()
        })
    }

    fn ids_of(result: &SearchResult) -> Vec<String> {
        result
            .resources
            .items
            .iter()
            .map(|resource| resource.id().to_string())
            .collect()
    }

    /// `_id=a,b,c`: live ids only (a deleted one, an unknown one and a
    /// piped value match nothing), newest first; several `_id` parameters
    /// are ANDed (walkthrough 5.4, G37, C2).
    #[tokio::test]
    async fn an_id_search_reads_each_id_and_returns_the_live_ones_newest_first() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let tenant = fresh_tenant("test-search-id");
        let created = create_patients(&backend, &tenant, 4).await;
        crate::core::ResourceStorage::delete(&backend, &tenant, "Patient", &created[3])
            .await
            .expect("delete");
        let [a, b, c, gone] =
            [&created[0], &created[1], &created[2], &created[3]].map(String::as_str);

        let result = backend
            .search(&tenant, &id_query(&[a, b, c, gone, "no-such-id"]))
            .await
            .unwrap();
        assert_eq!(
            ids_of(&result),
            newest_first(&backend, &tenant, &[a, b, c]).await
        );
        assert!(result.resources.page_info.next_cursor.is_none());

        let anded = id_query(&[a, b]).with_parameter(id_query(&[b]).parameters.remove(0));
        assert_eq!(ids_of(&backend.search(&tenant, &anded).await.unwrap()), [b]);
        let disjoint = id_query(&[a]).with_parameter(id_query(&[b]).parameters.remove(0));
        assert!(ids_of(&backend.search(&tenant, &disjoint).await.unwrap()).is_empty());

        let piped = format!("sys|{a}");
        assert!(ids_of(&backend.search(&tenant, &id_query(&[&piped])).await.unwrap()).is_empty());
    }

    /// `_id` with 5 ids, 2 a page: pages of 2, 2 and 1 through the cursor,
    /// each id once; `search_count` and `_total` count the live ones.
    #[tokio::test]
    async fn an_id_search_pages_and_counts() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let tenant = fresh_tenant("test-search-id-paging");
        let created = create_patients(&backend, &tenant, 5).await;
        let values: Vec<&str> = created.iter().map(String::as_str).collect();

        let pages = every_page(&backend, &tenant, id_query(&values).with_count(2)).await;
        let sizes: Vec<usize> = pages.iter().map(|page| page.resources.len()).collect();
        assert_eq!(sizes, [2, 2, 1]);
        let mut found: Vec<String> = pages.iter().flat_map(ids_of).collect();
        let expected = newest_first(&backend, &tenant, &values).await;
        assert_eq!(found, expected, "newest first, each once");
        found.sort();
        found.dedup();
        assert_eq!(found.len(), 5);

        let mut with_unknown = values.clone();
        with_unknown.push("no-such-id");
        let query = id_query(&with_unknown);
        assert_eq!(backend.search_count(&tenant, &query).await.unwrap(), 5);
        let mut total = query.with_count(2);
        total.total = Some(crate::types::TotalMode::Accurate);
        assert_eq!(
            backend.search(&tenant, &total).await.unwrap().total,
            Some(5)
        );
    }

    /// 5 Patients a few milliseconds apart, oldest first, with their stored
    /// `last_updated`.
    async fn create_spaced(
        backend: &CassandraBackend,
        tenant: &TenantContext,
    ) -> Vec<(String, String)> {
        let mut made = Vec::new();
        for _ in 0..5 {
            let stored = crate::core::ResourceStorage::create(
                backend,
                tenant,
                "Patient",
                serde_json::json!({ "resourceType": "Patient" }),
                crate::backends::cassandra::test_support::test_fhir_version(),
            )
            .await
            .expect("create");
            made.push((
                stored
                    .last_modified()
                    .to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
                stored.id().to_string(),
            ));
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        made
    }

    fn last_updated(values: &[&[String]]) -> SearchQuery {
        values
            .iter()
            .fold(SearchQuery::new("Patient"), |query, values| {
                query.with_parameter(crate::types::SearchParameter {
                    name: "_lastUpdated".to_string(),
                    param_type: SearchParamType::Date,
                    values: values
                        .iter()
                        .map(|value| crate::types::SearchValue::parse(value))
                        .collect(),
                    ..Default::default()
                })
            })
    }

    /// Each prefix on `resources_by_type` (walkthrough 5.5; `coverage.md`
    /// section 3), a comma list, two `_lastUpdated` ANDed, and `_id` with
    /// `_lastUpdated` as a residual: the right resources, newest first.
    #[tokio::test]
    async fn last_updated_slices_return_the_matching_resources_newest_first() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let tenant = fresh_tenant("test-search-last-updated");
        let made = create_spaced(&backend, &tenant).await;
        let t = |n: usize| made[n].0.clone();
        let ids = |ns: &[usize]| -> Vec<String> { ns.iter().map(|&n| made[n].1.clone()).collect() };
        let found = |query: SearchQuery| {
            let backend = &backend;
            let tenant = &tenant;
            async move { ids_of(&backend.search(tenant, &query.with_count(50)).await.unwrap()) }
        };

        for (prefix, expected) in [
            ("eq", vec![2]),
            ("ge", vec![4, 3, 2]),
            ("gt", vec![4, 3]),
            ("sa", vec![4, 3]),
            ("le", vec![2, 1, 0]),
            ("lt", vec![1, 0]),
            ("eb", vec![1, 0]),
            ("ne", vec![4, 3, 1, 0]),
        ] {
            assert_eq!(
                found(last_updated(&[&[format!("{prefix}{}", t(2))]])).await,
                ids(&expected),
                "_lastUpdated={prefix}t2"
            );
        }
        assert_eq!(
            found(last_updated(&[&[
                format!("eq{}", t(1)),
                format!("eq{}", t(3))
            ]]))
            .await,
            ids(&[3, 1]),
            "a comma list"
        );
        assert_eq!(
            found(last_updated(&[
                &[format!("ge{}", t(1))],
                &[format!("lt{}", t(3))]
            ]))
            .await,
            ids(&[2, 1]),
            "two parameters, ANDed"
        );
        let mut with_ids = last_updated(&[&[format!("ge{}", t(2))]]);
        with_ids.parameters.extend(
            id_query(&made.iter().map(|(_, id)| id.as_str()).collect::<Vec<_>>()).parameters,
        );
        assert_eq!(
            found(with_ids).await,
            ids(&[4, 3, 2]),
            "_id drives, _lastUpdated is a residual"
        );
    }

    /// `ne` read one resource a page: the cursor carries the read from the
    /// slice above the value into the slice below it, each resource once;
    /// `search_count` and `_total` count the matches.
    #[tokio::test]
    async fn last_updated_ne_pages_across_its_two_slices_and_counts() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let tenant = fresh_tenant("test-search-last-updated-ne");
        let made = create_spaced(&backend, &tenant).await;
        let ne = last_updated(&[&[format!("ne{}", made[2].0)]]);

        let pages = every_page(&backend, &tenant, ne.clone().with_count(1)).await;
        let found: Vec<String> = pages.iter().flat_map(ids_of).collect();
        let expected: Vec<String> = [4, 3, 1, 0].iter().map(|&n| made[n].1.clone()).collect();
        assert_eq!(found, expected);
        assert_eq!(pages.len(), 4, "one a page, no empty last page");

        assert_eq!(backend.search_count(&tenant, &ne).await.unwrap(), 4);
        let mut total = ne.with_count(2);
        total.total = Some(crate::types::TotalMode::Accurate);
        assert_eq!(
            backend.search(&tenant, &total).await.unwrap().total,
            Some(4)
        );
    }

    /// Sets this test's candidate cap until dropped.
    struct TestCap;

    impl TestCap {
        fn set(max: usize) -> Self {
            TEST_MAX_CANDIDATES.with(|cap| cap.set(Some(max)));
            TestCap
        }
    }

    impl Drop for TestCap {
        fn drop(&mut self) {
            TEST_MAX_CANDIDATES.with(|cap| cap.set(None));
        }
    }

    fn is_too_many(result: &StorageResult<impl std::fmt::Debug>, count: usize, max: usize) -> bool {
        matches!(
            result,
            Err(StorageError::Search(SearchError::TooManyResults { count: c, max: m }))
                if *c == count && *m == max
        )
    }

    /// Past the cap, a search or a filtered count fails with 422
    /// `TooManyResults`, never a partial page or count; a page that fills
    /// before the cap is returned. `count`'s path, an unfiltered
    /// `search_count`, has no point reads, so no cap (G7, G27).
    #[tokio::test]
    async fn past_the_cap_a_search_or_count_is_too_many_results() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let tenant = fresh_tenant("test-search-cap");
        let ids = create_patients(&backend, &tenant, 6).await;
        let _cap = TestCap::set(3);

        let whole = SearchQuery::new("Patient").with_count(10);
        assert!(
            is_too_many(&backend.search(&tenant, &whole).await, 4, 3),
            "the 4th point read is past 3"
        );
        // 2 kept and 1 more to decide `next`: 3 point reads, at the cap.
        let page = backend
            .search(&tenant, &SearchQuery::new("Patient").with_count(2))
            .await
            .unwrap();
        assert_eq!(page.resources.len(), 2);
        assert!(page.resources.page_info.next_cursor.is_some());

        let filtered = last_updated(&[&["ge2000-01-01".to_string()]]);
        assert!(is_too_many(
            &backend.search_count(&tenant, &filtered).await,
            4,
            3
        ));
        let values: Vec<&str> = ids.iter().map(String::as_str).collect();
        assert!(is_too_many(
            &backend.search(&tenant, &id_query(&values)).await,
            4,
            3
        ));
        assert!(is_too_many(
            &backend.search_count(&tenant, &id_query(&values)).await,
            4,
            3
        ));

        assert_eq!(
            backend
                .search_count(&tenant, &SearchQuery::new("Patient"))
                .await
                .unwrap(),
            6,
            "count reads no resources, so it runs under no cap"
        );
    }

    /// `HFS_CASSANDRA_SEARCH_MAX_CANDIDATES` is the search's cap: a backend
    /// built with `search_max_candidates` 3, and no `TestCap`, answers 422
    /// at the 4th point read, for a page, a filtered count and `_id`; one
    /// built with the default serves the same queries (ADR-anastasiabryz-0002).
    #[tokio::test]
    async fn the_configured_cap_is_the_search_cap() {
        let Some(capped) = backend_with(|config| config.search_max_candidates = 3).await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let backend = backend().await.expect("connect");
        let tenant = fresh_tenant("test-search-config-cap");
        let ids = create_patients(&backend, &tenant, 6).await;

        let whole = SearchQuery::new("Patient").with_count(10);
        assert!(
            is_too_many(&capped.search(&tenant, &whole).await, 4, 3),
            "the 4th point read is past 3"
        );
        let page = capped
            .search(&tenant, &SearchQuery::new("Patient").with_count(2))
            .await
            .unwrap();
        assert_eq!(page.resources.len(), 2, "3 point reads, at the cap");
        let filtered = last_updated(&[&["ge2000-01-01".to_string()]]);
        assert!(is_too_many(
            &capped.search_count(&tenant, &filtered).await,
            4,
            3
        ));
        let values: Vec<&str> = ids.iter().map(String::as_str).collect();
        assert!(is_too_many(
            &capped.search(&tenant, &id_query(&values)).await,
            4,
            3
        ));

        assert_eq!(
            backend
                .search(&tenant, &whole)
                .await
                .unwrap()
                .resources
                .len(),
            6
        );
        assert_eq!(backend.search_count(&tenant, &filtered).await.unwrap(), 6);
        assert_eq!(
            backend
                .search(&tenant, &id_query(&values))
                .await
                .unwrap()
                .resources
                .len(),
            6
        );
    }

    /// The identity drive under the cap (C5, walkthrough 5.8,
    /// ADR-sara-lahourpour-0003): four Libraries share one `_profile` and one
    /// of them has a `url`. `_profile=P&url=U` drives on `url`, so it reads
    /// one Library and finds it under a cap of 3, while `_profile` alone is
    /// `TooManyResults` at its 4th point read. `Library.url` is registered on
    /// every version (#158). From Alan's audit of #166 (7303662886).
    #[tokio::test]
    async fn a_canonical_url_drives_a_search_under_the_cap() {
        const PROFILE: &str = "http://example.org/StructureDefinition/library-profile";
        const URL: &str = "http://example.org/Library/identity";
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let tenant = fresh_tenant("test-search-identity-cap");
        let mut with_url = None;
        for n in 0..4 {
            let mut library = serde_json::json!({
                "resourceType": "Library",
                "meta": { "profile": [PROFILE] },
                "status": "active",
                "type": { "coding": [{
                    "system": "http://terminology.hl7.org/CodeSystem/library-type",
                    "code": "logic-library",
                }] },
            });
            if n == 0 {
                library["url"] = serde_json::json!(URL);
            }
            let stored = crate::core::ResourceStorage::create(
                &backend,
                &tenant,
                "Library",
                library,
                crate::backends::cassandra::test_support::test_fhir_version(),
            )
            .await
            .expect("create");
            if n == 0 {
                with_url = Some(stored.id().to_string());
            }
        }
        let uri = |name: &str, value: &str| crate::types::SearchParameter {
            name: name.to_string(),
            param_type: SearchParamType::Uri,
            values: vec![crate::types::SearchValue::eq(value)],
            ..Default::default()
        };
        let _cap = TestCap::set(3);

        // `_profile` first: with equal ranks it would drive, by position.
        let both = SearchQuery::new("Library")
            .with_count(10)
            .with_parameter(uri("_profile", PROFILE))
            .with_parameter(uri("url", URL));
        let found = backend.search(&tenant, &both).await.unwrap();
        assert_eq!(ids_of(&found), vec![with_url.unwrap()]);

        let profile = SearchQuery::new("Library")
            .with_count(10)
            .with_parameter(uri("_profile", PROFILE));
        assert!(
            is_too_many(&backend.search(&tenant, &profile).await, 4, 3),
            "the 4th point read is past 3"
        );
    }

    /// Moves this test's search start back until dropped.
    struct StartedAgo;

    impl StartedAgo {
        fn set(ago: std::time::Duration) -> Self {
            TEST_SEARCH_STARTED_AGO.with(|started| started.set(ago));
            StartedAgo
        }
    }

    impl Drop for StartedAgo {
        fn drop(&mut self) {
            TEST_SEARCH_STARTED_AGO.with(|started| started.set(std::time::Duration::ZERO));
        }
    }

    /// The repair phase gets what the search left of its time, capped at
    /// `request_timeout_ms` (`repair.rs`, "Step 6's contract"). A search
    /// that began `request_timeout_ms` ago still answers its page, and the
    /// repair it queued for a stale type row is cut and counted failed; the
    /// next search, in time, repairs it. Planted, so the tenant is
    /// `test-planted-` (#127).
    #[tokio::test]
    async fn a_search_out_of_time_answers_and_cuts_its_repairs() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let tenant = fresh_tenant("test-planted-search-deadline");
        let stored = crate::core::ResourceStorage::create(
            &backend,
            &tenant,
            "Patient",
            serde_json::json!({ "resourceType": "Patient" }),
            crate::backends::cassandra::test_support::test_fhir_version(),
        )
        .await
        .expect("create");
        let id = stored.id().to_string();
        crate::core::ResourceStorage::update(
            &backend,
            &tenant,
            &stored,
            serde_json::json!({ "resourceType": "Patient", "id": id, "active": true }),
        )
        .await
        .expect("update");
        // A type row of version 1, below R1's 2: stale, and repairable.
        let version = crate::backends::cassandra::test_support::test_fhir_version();
        backend
            .session
            .execute(
                "INSERT INTO resources_by_type \
                 (tenant_id, resource_type, last_updated, id, version_id, fhir_version) \
                 VALUES (?, ?, ?, ?, ?, ?)",
                vec![
                    Value::from(tenant.tenant_id().as_str()),
                    Value::from("Patient"),
                    Value::from(Utc::now() + chrono::Duration::hours(1)),
                    Value::from(id.as_str()),
                    Value::from(1_i32),
                    Value::from(version.as_mime_param()),
                ],
                StatementKind::Write,
            )
            .await
            .expect("plant");
        let query = SearchQuery::new("Patient").with_count(10);
        let ids_on = |result: &SearchResult| {
            result
                .resources
                .items
                .iter()
                .map(|resource| resource.id().to_string())
                .collect::<Vec<_>>()
        };

        let before = backend.repair_stats();
        let late = StartedAgo::set(std::time::Duration::from_millis(
            backend.config.request_timeout_ms,
        ));
        let page = backend.search(&tenant, &query).await.expect("search");
        drop(late);
        let ran = backend.repair_stats().since(&before);
        assert_eq!(
            ids_on(&page),
            std::slice::from_ref(&id),
            "the stale row hidden"
        );
        assert_eq!((ran.queued, ran.failed, ran.repaired), (1, 1, 0), "{ran:?}");

        let before = backend.repair_stats();
        let page = backend.search(&tenant, &query).await.expect("search");
        let ran = backend.repair_stats().since(&before);
        assert_eq!(ids_on(&page), [id]);
        assert_eq!((ran.queued, ran.failed, ran.repaired), (1, 0, 1), "{ran:?}");
    }

    /// An `_id` list longer than the cap is 422 before any read, for search
    /// and count, with the error the 4th read would give: the set is
    /// deduplicated first, so 5 values naming 3 ids are served (G27).
    #[tokio::test]
    async fn an_id_list_past_the_cap_is_refused_before_any_read() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let tenant = fresh_tenant("test-search-cap-ids");
        let _cap = TestCap::set(3);

        let past = id_query(&["a", "b", "c", "d", "a"]);
        let before = backend.statement_counts();
        assert!(is_too_many(&backend.search(&tenant, &past).await, 4, 3));
        assert!(is_too_many(
            &backend.search_count(&tenant, &past).await,
            4,
            3
        ));
        assert_eq!(
            backend.statement_counts().since(&before).read,
            0,
            "refused before any R1 read"
        );

        let at_cap = id_query(&["a", "b", "c", "a", "b"]);
        let before = backend.statement_counts();
        assert_eq!(backend.search_count(&tenant, &at_cap).await.unwrap(), 0);
        assert_eq!(
            backend.statement_counts().since(&before).read,
            3,
            "one read per distinct id"
        );
    }

    /// A compartment count past the cap is 422, never a count of the
    /// members found so far (walkthrough 5.11, "Cap").
    #[tokio::test]
    async fn a_compartment_count_past_the_cap_is_too_many_results() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let tenant = fresh_tenant("test-search-cap-compartment");
        create_observations(&backend, &tenant).await;
        let _cap = TestCap::set(2);
        let query = in_p1(SearchQuery::new("Observation"));
        assert!(is_too_many(
            &backend.search_count(&tenant, &query).await,
            3,
            2
        ));
        assert!(is_too_many(
            &backend.search(&tenant, &query.with_count(10)).await,
            3,
            2
        ));
    }

    /// With `_total=accurate` or `estimate`, a page that fits under the cap
    /// is served without `Bundle.total` when its count passes the cap
    /// (ADR-aacruzgon-0108; R4 search.html#total: `_total` is "just an
    /// optimization hint"). A page past the cap is still 422.
    #[tokio::test]
    async fn a_total_past_the_cap_serves_the_page_without_it() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let tenant = fresh_tenant("test-search-cap-total");
        create_patients(&backend, &tenant, 6).await;
        let with_total = |count: u32, total: crate::types::TotalMode| {
            let mut query = last_updated(&[&["ge2000-01-01".to_string()]]).with_count(count);
            query.total = Some(total);
            query
        };
        let cap = TestCap::set(3);

        for total in [
            crate::types::TotalMode::Accurate,
            crate::types::TotalMode::Estimate,
        ] {
            // 2 kept and 1 more to decide `next`: 3 point reads, at the cap;
            // the count's 4th is past it.
            let page = backend
                .search(&tenant, &with_total(2, total))
                .await
                .unwrap();
            assert_eq!(page.resources.len(), 2, "{total:?}: the page as usual");
            assert!(page.resources.page_info.next_cursor.is_some(), "{total:?}");
            assert_eq!(page.total, None, "{total:?}: no total past the cap");
        }
        assert!(
            is_too_many(
                &backend
                    .search(&tenant, &with_total(10, crate::types::TotalMode::Accurate))
                    .await,
                4,
                3
            ),
            "a page past the cap is still 422"
        );

        drop(cap);
        let _cap = TestCap::set(10);
        let page = backend
            .search(&tenant, &with_total(2, crate::types::TotalMode::Accurate))
            .await
            .unwrap();
        assert_eq!(page.total, Some(6), "under the cap the total is there");
    }

    /// The same in a compartment: `GET /Patient/p1/Observation?_total=accurate`
    /// gets its page and no total when the count passes the cap. Cap 5: the
    /// page keeps 1 member and reads 1 more to decide `next`, and with 3
    /// members among 6 Observations the 2nd member is at most the 5th read,
    /// whatever the order of creates in the same millisecond.
    #[tokio::test]
    async fn a_compartment_total_past_the_cap_serves_the_page_without_it() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let tenant = fresh_tenant("test-search-cap-compartment-total");
        create_observations(&backend, &tenant).await;
        let mut query = in_p1(SearchQuery::new("Observation")).with_count(1);
        query.total = Some(crate::types::TotalMode::Accurate);
        let cap = TestCap::set(5);

        let page = backend.search(&tenant, &query).await.unwrap();
        assert_eq!(page.resources.len(), 1);
        assert!(page.resources.page_info.next_cursor.is_some());
        assert_eq!(page.total, None, "the count reads all 6, past 5");

        drop(cap);
        let _cap = TestCap::set(10);
        let page = backend.search(&tenant, &query).await.unwrap();
        assert_eq!(page.total, Some(3), "under the cap: p1's 3 members");
    }

    /// The same through a token plan (`status=final`, #130), so the page is
    /// `plan_search`'s and the count `plan_count`'s (`search/engine.rs`).
    #[tokio::test]
    async fn a_token_total_past_the_cap_serves_the_page_without_it() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let tenant = fresh_tenant("test-search-cap-token-total");
        create_observations(&backend, &tenant).await;
        let final_with_total = |count: u32| {
            let mut query = status_final().with_count(count);
            query.total = Some(crate::types::TotalMode::Accurate);
            query
        };
        let cap = TestCap::set(3);

        let page = backend.search(&tenant, &final_with_total(2)).await.unwrap();
        assert_eq!(page.resources.len(), 2);
        assert!(page.resources.page_info.next_cursor.is_some());
        assert_eq!(page.total, None, "the count reads all 6, past 3");
        assert!(
            is_too_many(&backend.search(&tenant, &final_with_total(10)).await, 4, 3),
            "a page past the cap is still 422"
        );

        drop(cap);
        let _cap = TestCap::set(10);
        let page = backend.search(&tenant, &final_with_total(2)).await.unwrap();
        assert_eq!(page.total, Some(6), "under the cap: all 6 are final");
    }

    /// `_count=0` and `_summary=count` keep the 422 past the cap, with
    /// `_total=accurate` or `estimate` as well: there the count is the
    /// answer (ADR-aacruzgon-0108; R4 search.html#count). For the type scan,
    /// the compartment and the token plan.
    #[tokio::test]
    async fn a_count_only_search_past_the_cap_stays_too_many_results_with_total() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let patients = fresh_tenant("test-search-cap-count-only");
        create_patients(&backend, &patients, 6).await;
        let observations = fresh_tenant("test-search-cap-count-only-obs");
        create_observations(&backend, &observations).await;
        let _cap = TestCap::set(3);

        for (case, tenant, query) in [
            (
                "_lastUpdated",
                &patients,
                last_updated(&[&["ge2000-01-01".to_string()]]),
            ),
            (
                "compartment",
                &observations,
                in_p1(SearchQuery::new("Observation")),
            ),
            ("status=final", &observations, status_final()),
        ] {
            for total in [
                crate::types::TotalMode::Accurate,
                crate::types::TotalMode::Estimate,
            ] {
                let mut count_zero = query.clone().with_count(0);
                count_zero.total = Some(total);
                let mut summary_count = query.clone();
                summary_count.summary = Some(SummaryMode::Count);
                summary_count.total = Some(total);
                for (how, query) in [("_count=0", count_zero), ("_summary=count", summary_count)] {
                    let result = backend.search(tenant, &query).await;
                    assert!(
                        is_too_many(&result, 4, 3),
                        "{case}, {how}, {total:?}: {result:?}"
                    );
                }
            }
        }
    }

    fn status_final() -> SearchQuery {
        SearchQuery::new("Observation").with_parameter(crate::types::SearchParameter {
            name: "status".to_string(),
            param_type: SearchParamType::Token,
            values: vec![crate::types::SearchValue::eq("final")],
            ..Default::default()
        })
    }

    /// The repairs a search queued run on `TooManyResults` as on success
    /// (`repair.rs`, "Step 6's contract"): here an orphan row, read first,
    /// is queued and its repair skipped for having no `resources` row.
    /// Planted, so the tenant is `test-planted-` (#127).
    #[tokio::test]
    async fn repairs_still_run_when_the_cap_is_reached() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let tenant = fresh_tenant("test-planted-search-cap-repair");
        create_patients(&backend, &tenant, 3).await;
        backend
            .session
            .execute(
                "INSERT INTO resources_by_type \
                 (tenant_id, resource_type, last_updated, id, version_id, fhir_version) \
                 VALUES (?, ?, ?, ?, ?, ?)",
                vec![
                    Value::from(tenant.tenant_id().as_str()),
                    Value::from("Patient"),
                    Value::from(Utc::now() + chrono::Duration::hours(1)),
                    Value::from("orphan"),
                    Value::from(1_i32),
                    Value::from("4.0"),
                ],
                StatementKind::Write,
            )
            .await
            .expect("plant");
        let _cap = TestCap::set(2);
        let before = backend.repair_stats();

        let result = backend
            .search(&tenant, &SearchQuery::new("Patient").with_count(10))
            .await;
        assert!(is_too_many(&result, 3, 2), "{result:?}");
        let ran = backend.repair_stats().since(&before);
        assert_eq!(
            ran.queued, 1,
            "the orphan was queued and the repair phase ran"
        );
        assert_eq!(ran.skipped_no_row, 1);
    }

    /// `n` Patients, each created and updated once, so each is at version 2;
    /// returned in the type scan's order, newest first.
    async fn updated_patients(
        backend: &CassandraBackend,
        tenant: &TenantContext,
        n: usize,
    ) -> Vec<String> {
        stream::iter(0..n)
            .map(|_| async {
                let stored = crate::core::ResourceStorage::create(
                    backend,
                    tenant,
                    "Patient",
                    serde_json::json!({ "resourceType": "Patient" }),
                    crate::backends::cassandra::test_support::test_fhir_version(),
                )
                .await
                .expect("create");
                let id = stored.id().to_string();
                crate::core::ResourceStorage::update(
                    backend,
                    tenant,
                    &stored,
                    serde_json::json!({ "resourceType": "Patient", "id": id, "active": true }),
                )
                .await
                .expect("update");
            })
            .buffer_unordered(16)
            .collect::<Vec<()>>()
            .await;
        let order: Vec<String> =
            every_page(backend, tenant, SearchQuery::new("Patient").with_count(100))
                .await
                .iter()
                .flat_map(|page| &page.resources.items)
                .map(|resource| resource.id().to_string())
                .collect();
        assert_eq!(order.len(), n);
        order
    }

    /// Plants a `resources_by_type` row tagged version 1 for each of `ids`
    /// (all at version 2), an hour ahead, so the type scan reads them first:
    /// stale and repairable, as a resurrected row is (walkthrough G7). Its
    /// write timestamp is `written_before`'s, taken before the Patients were
    /// written, as a version-1 row's is below version 2's: repair deletes at
    /// version 2's `write_ts` (RW10), which would not shadow a row written now.
    async fn plant_stale_type_rows(
        backend: &CassandraBackend,
        tenant: &TenantContext,
        ids: &[String],
        written_before: DateTime<Utc>,
    ) {
        let version = crate::backends::cassandra::test_support::test_fhir_version();
        let ahead = Utc::now() + chrono::Duration::hours(1);
        for id in ids {
            backend
                .session
                .execute(
                    "INSERT INTO resources_by_type \
                     (tenant_id, resource_type, last_updated, id, version_id, fhir_version) \
                     VALUES (?, ?, ?, ?, ?, ?) USING TIMESTAMP ?",
                    vec![
                        Value::from(tenant.tenant_id().as_str()),
                        Value::from("Patient"),
                        Value::from(ahead),
                        Value::from(id.as_str()),
                        Value::from(1_i32),
                        Value::from(version.as_mime_param()),
                        Value::from(crate::backends::cassandra::write::write_ts_of(
                            written_before,
                        )),
                    ],
                    StatementKind::Write,
                )
                .await
                .expect("plant");
        }
    }

    /// The tenant's `resources_by_type` rows tagged version 1: the planted
    /// ones, since every live Patient is at version 2.
    async fn stale_type_rows(backend: &CassandraBackend, tenant: &TenantContext) -> usize {
        backend
            .session
            .rows(
                "SELECT version_id FROM resources_by_type \
                 WHERE tenant_id = ? AND resource_type = ?",
                vec![
                    Value::from(tenant.tenant_id().as_str()),
                    Value::from("Patient"),
                ],
                StatementKind::Read,
            )
            .await
            .expect("read the type rows")
            .iter()
            .filter(|row| IntoRustByName::<i32>::get_r_by_name(*row, "version_id").unwrap() == 1)
            .count()
    }

    /// Roadmap section 6, operations paragraph, and walkthrough G7 ("Search
    /// can fail, not only count"): stale rows ahead of the live matches
    /// count against the candidate cap, so a page can fail with 422
    /// `TooManyResults`; repair on read runs after that page as after a
    /// successful one and deletes them, for up to 32 resources and 512
    /// index rows per search (ADR-sam-michaels-0006, RV5; this test reaches
    /// the 32-resource limit, not the 512-row one), "so a retry gets
    /// further once those repairs succeed". The stale rows are type rows
    /// tagged version 1 of Patients at version 2, an hour ahead, for
    /// Patients past the first page, so each one costs a candidate of its
    /// own.
    ///
    /// First 4 such rows ahead of 8 Patients, cap 6, `_count=3`: the page
    /// reads the 4, then 3 live ones, and fails on the 7th; the 4 are
    /// repaired, and the retry answers the live Patients in order. Then 70
    /// rows ahead of 74 Patients, cap 40: each search repairs 32 and skips
    /// the rest for the budget, which leave their rows, so the first retry
    /// still fails and the second answers. Planted, so the tenants are
    /// `test-planted-` (#127).
    #[tokio::test]
    async fn a_retry_after_the_cap_gets_further_once_repairs_run() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let query = SearchQuery::new("Patient").with_count(3);

        // Within the budget: one repair phase clears the way.
        let tenant = fresh_tenant("test-planted-search-cap-retry");
        let written_before = Utc::now();
        let order = updated_patients(&backend, &tenant, 8).await;
        plant_stale_type_rows(&backend, &tenant, &order[4..], written_before).await;
        assert_eq!(stale_type_rows(&backend, &tenant).await, 4);
        let cap = TestCap::set(6);

        let before = backend.repair_stats();
        let result = backend.search(&tenant, &query).await;
        assert!(is_too_many(&result, 7, 6), "{result:?}");
        let ran = backend.repair_stats().since(&before);
        assert_eq!(
            (ran.queued, ran.repaired, ran.failed, ran.skipped_budget),
            (4, 4, 0, 0),
            "{ran:?}"
        );
        assert_eq!(stale_type_rows(&backend, &tenant).await, 0, "repaired");

        let before = backend.repair_stats();
        let page = backend.search(&tenant, &query).await.expect("the retry");
        assert_eq!(ids_of(&page), order[..3], "the live Patients, in order");
        assert!(page.resources.page_info.next_cursor.is_some());
        assert_eq!(backend.repair_stats().since(&before).queued, 0);
        let found: Vec<String> = every_page(&backend, &tenant, query.clone())
            .await
            .iter()
            .flat_map(ids_of)
            .collect();
        assert_eq!(found, order, "every page, under the cap");
        drop(cap);

        // Past the budget: a repair skipped for it leaves its row.
        let tenant = fresh_tenant("test-planted-search-cap-retry-budget");
        let written_before = Utc::now();
        let order = updated_patients(&backend, &tenant, 74).await;
        plant_stale_type_rows(&backend, &tenant, &order[4..], written_before).await;
        assert_eq!(stale_type_rows(&backend, &tenant).await, 70);
        let _cap = TestCap::set(40);

        for (left, queued) in [(38, 40), (6, 38)] {
            let before = backend.repair_stats();
            let result = backend.search(&tenant, &query).await;
            assert!(is_too_many(&result, 41, 40), "{left} left: {result:?}");
            let ran = backend.repair_stats().since(&before);
            assert_eq!(
                (ran.queued, ran.repaired, ran.failed, ran.skipped_budget),
                (queued, 32, 0, queued - 32),
                "{ran:?}"
            );
            assert_eq!(stale_type_rows(&backend, &tenant).await, left);
        }
        let before = backend.repair_stats();
        let page = backend
            .search(&tenant, &query)
            .await
            .expect("the last retry");
        assert_eq!(ids_of(&page), order[..3]);
        let ran = backend.repair_stats().since(&before);
        assert_eq!((ran.queued, ran.repaired), (6, 6), "{ran:?}");
        assert_eq!(stale_type_rows(&backend, &tenant).await, 0);
    }

    /// The planner compiles each parameter through its own module. Date
    /// (#132), token (#130) and URI (#131) have landed, so a search and a
    /// `search_count` on each answer from its index.
    #[tokio::test]
    async fn each_parameter_type_is_compiled_by_its_module() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let tenant = fresh_tenant("test-search-modules");
        let one = |name: &str, param_type: SearchParamType, value: &str| {
            SearchQuery::new("Patient").with_parameter(crate::types::SearchParameter {
                name: name.to_string(),
                param_type,
                values: vec![crate::types::SearchValue::parse(value)],
                ..Default::default()
            })
        };
        // R4 search.html#prefix: `ge` matches a value whose range reaches
        // 1980-01-01 or later, so 1985 matches and 1970 does not.
        let mut born = Vec::new();
        for birth_date in ["1985-06-01", "1970-06-01"] {
            let stored = crate::core::ResourceStorage::create(
                &backend,
                &tenant,
                "Patient",
                serde_json::json!({ "resourceType": "Patient", "birthDate": birth_date }),
                crate::backends::cassandra::test_support::test_fhir_version(),
            )
            .await
            .expect("create");
            born.push(stored.id().to_string());
        }
        let query = one("birthdate", SearchParamType::Date, "ge1980-01-01");
        let page = backend.search(&tenant, &query).await.expect("date search");
        let ids: Vec<_> = page.resources.items.iter().map(|r| r.id()).collect();
        assert_eq!(ids, [born[0].as_str()]);
        assert_eq!(
            backend.search_count(&tenant, &query).await.expect("count"),
            1
        );

        // R4 search.html#token: `gender=female` matches the code in any
        // system; `_tag` with a system nobody carries matches nothing.
        let female = crate::core::ResourceStorage::create(
            &backend,
            &tenant,
            "Patient",
            serde_json::json!({ "resourceType": "Patient", "gender": "female" }),
            crate::backends::cassandra::test_support::test_fhir_version(),
        )
        .await
        .expect("create");
        for (query, expected) in [
            (
                one("gender", SearchParamType::Token, "female"),
                vec![female.id()],
            ),
            (one("_tag", SearchParamType::Token, "http://x|y"), vec![]),
        ] {
            let page = backend.search(&tenant, &query).await.expect("token search");
            let ids: Vec<_> = page.resources.items.iter().map(|r| r.id()).collect();
            assert_eq!(ids, expected);
            assert_eq!(
                backend.search_count(&tenant, &query).await.expect("count"),
                expected.len() as u64
            );
        }

        // R4 search.html#uri: `_profile` matches a `meta.profile` with the
        // same whole URI, so the Patient claiming `/p` matches and the one
        // claiming `/q` does not.
        let mut profiled = Vec::new();
        for profile in ["http://example.org/p", "http://example.org/q"] {
            let stored = crate::core::ResourceStorage::create(
                &backend,
                &tenant,
                "Patient",
                serde_json::json!({ "resourceType": "Patient", "meta": { "profile": [profile] } }),
                crate::backends::cassandra::test_support::test_fhir_version(),
            )
            .await
            .expect("create");
            profiled.push(stored.id().to_string());
        }
        let query = one("_profile", SearchParamType::Uri, "http://example.org/p");
        let page = backend.search(&tenant, &query).await.expect("uri search");
        let ids: Vec<_> = page.resources.items.iter().map(|r| r.id()).collect();
        assert_eq!(ids, [profiled[0].as_str()]);
        assert_eq!(
            backend.search_count(&tenant, &query).await.expect("count"),
            1
        );
    }
}
