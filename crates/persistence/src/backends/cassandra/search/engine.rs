//! The search loop over a module's [`ParamPlan`] (roadmap row 6.3;
//! walkthrough 5.1; ADR-anastasiabryz-0001).
//!
//! The driving plan streams its candidates in its own order, already merged
//! and collapsed on the order key. For each one the framework:
//!
//! 1. charges the candidate cap and point-reads R1 (5.1, steps 4 and 7);
//! 2. runs the tag check: kept only if R1 exists, is live, and one of the
//!    candidate's index rows carries R1's `version_id`. On a page, every row
//!    tagged otherwise is stale and is queued for repair with this R1
//!    (`repair.rs`, "Step 6's contract"), so a hidden candidate and a kept
//!    one with a leftover row are both repaired; a count queues none;
//! 3. applies the residuals on R1's columns: the FHIR version (G34) and
//!    `_lastUpdated` on `resources.last_updated` (5.8);
//! 4. checks the candidate against the rest of the search: the driving
//!    plan's own `residual`, the compartment (5.11), and every other
//!    parameter (`planner::Checks`, walkthrough 5.8), from one extraction
//!    that is made only when a residual reads values (a compartment, or a
//!    date parameter);
//! 5. stops at `_count + 1` kept, and mints `next` in the plan's order.
//!
//! Steps 1 and 4 make reads, so each keeps up to `R1_CONCURRENCY` in flight;
//! steps 2 and 3 run in stream order between them, and the results stay in
//! that order (ADR-anastasiabryz-0005). A candidate repeated with the same
//! order key, or a resource already kept on this page, is kept once. The
//! planner (`planner.rs`) picks the driver and the checks.
//!
//! This is the framework's own file (ADR-anastasiabryz-0001; #128).

use std::collections::HashSet;

use futures::{StreamExt, future};

use super::last_updated::LastUpdatedFilter;
use super::paging::{self, OrderKey};
use super::planner::Checks;
use super::{
    BATCH_ROWS, CandidateBudget, DEFAULT_PAGE_SIZE, ParamPlan, R1_CONCURRENCY, ReadCtx,
    Undecodable, finish_page_in, queue_repair, stored_resource,
};
use crate::backends::cassandra::backend::CassandraBackend;
use crate::backends::cassandra::index_keys::IndexKey;
use crate::backends::cassandra::repair::{RepairContext, StaleIndexRow};
use crate::core::SearchResult;
use crate::error::{SearchError, StorageError, StorageResult};
use crate::tenant::TenantContext;
use crate::types::{Page, PageInfo, SearchQuery, StoredResource};

/// What a plan scan found: the resources it kept, in the plan's order, and
/// how many candidates passed every check.
#[derive(Debug, Default)]
pub(super) struct PlanScan {
    pub(super) kept: Vec<(OrderKey, StoredResource)>,
    pub(super) matched: usize,
}

impl CassandraBackend {
    /// One page of `driver`'s matches: the cursor decoded in the plan's
    /// order, the scan, and the repairs it queued, run once at the end, on
    /// success and on `TooManyResults`, by the search's `deadline`
    /// (`repair.rs`, "Step 6's contract"; `search_deadline`).
    pub(super) async fn plan_search(
        &self,
        tenant: &TenantContext,
        query: &SearchQuery,
        driver: &dyn ParamPlan,
        checks: &Checks<'_>,
        deadline: tokio::time::Instant,
    ) -> StorageResult<SearchResult> {
        let order = driver.order();
        let position = paging::decode(query.cursor.as_deref(), order)?;
        let page_size = query.count.unwrap_or(DEFAULT_PAGE_SIZE) as usize;
        if page_size == 0 {
            return Ok(SearchResult::new(Page::new(Vec::new(), PageInfo::end())));
        }
        let filter = LastUpdatedFilter::of(query)?;
        let budget = CandidateBudget::new(self.max_candidates());
        let mut repairs = RepairContext::new(tenant.tenant_id().as_str());
        let scan = self
            .plan_scan(
                tenant,
                query,
                driver,
                checks,
                &filter,
                &position,
                &budget,
                Some(&mut repairs),
                Some(page_size + 1),
            )
            .await;
        if matches!(
            &scan,
            Ok(_) | Err(StorageError::Search(SearchError::TooManyResults { .. }))
        ) {
            repairs.run_by(self, deadline).await;
        }
        finish_page_in(scan?.kept, page_size, order)
    }

    /// Every match of `driver`, counted: the stream run to the end, with
    /// tag checks, under the cap; a filtered `search_count` queues no
    /// repairs (walkthrough 5.9; `repair.rs`, "Step 6's contract").
    pub(super) async fn plan_count(
        &self,
        tenant: &TenantContext,
        query: &SearchQuery,
        driver: &dyn ParamPlan,
        checks: &Checks<'_>,
    ) -> StorageResult<u64> {
        let filter = LastUpdatedFilter::of(query)?;
        let budget = CandidateBudget::new(self.max_candidates());
        let first = paging::Position::First(driver.order());
        let scan = self
            .plan_scan(
                tenant, query, driver, checks, &filter, &first, &budget, None, None,
            )
            .await?;
        Ok(scan.matched as u64)
    }

    /// The loop of the module docs. With `keep` set, returns the first
    /// `keep` kept resources; with `None`, reads to the end and only counts.
    /// `repairs` is `None` for a count, which queues none (`repair.rs`,
    /// "Step 6's contract").
    #[allow(clippy::too_many_arguments)]
    async fn plan_scan(
        &self,
        tenant: &TenantContext,
        query: &SearchQuery,
        driver: &dyn ParamPlan,
        checks: &Checks<'_>,
        filter: &LastUpdatedFilter,
        position: &paging::Position,
        budget: &CandidateBudget,
        mut repairs: Option<&mut RepairContext>,
        keep: Option<usize>,
    ) -> StorageResult<PlanScan> {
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

        // R1, `R1_CONCURRENCY` in flight.
        let read = driver
            .stream(&ctx, position)
            .map(|candidate| async move {
                let candidate = candidate?;
                budget.charge(&candidate.id)?;
                let r1 = self
                    .read_resource_row(tenant_id, resource_type, &candidate.id)
                    .await?;
                Ok::<_, StorageError>((candidate, r1))
            })
            .buffered(R1_CONCURRENCY);
        // In order: a repeat of the previous candidate collapsed, the tag
        // check, which queues every stale row for repair, and the residuals
        // on R1's own columns.
        let mut previous: Option<(OrderKey, String)> = None;
        let tagged = read.filter_map(|read| {
            let tagged = read.and_then(|(candidate, r1)| {
                let key = (candidate.order.clone(), candidate.id.clone());
                if previous.as_ref() == Some(&key) {
                    return Ok(None);
                }
                previous = Some(key);

                // The tag check (5.1, step 4), which on a page queues every
                // stale row for repair.
                let live_version = r1
                    .as_ref()
                    .filter(|r1| !r1.is_deleted())
                    .map(|r1| r1.version_id);
                if let Some(repairs) = repairs.as_deref_mut() {
                    let stale: Vec<StaleIndexRow> = candidate
                        .rows
                        .iter()
                        .filter(|row| Some(row.version_id) != live_version)
                        .filter_map(|row| {
                            StaleIndexRow::new(row.key.clone(), row.last_updated, row.version_id)
                                .map_err(|error| {
                                    repairs.skip_undecodable(table_of(&row.key), &error)
                                })
                                .ok()
                        })
                        .collect();
                    if !stale.is_empty() {
                        queue_repair(repairs, resource_type, &candidate.id, r1.clone(), stale);
                    }
                }
                let tagged = candidate
                    .rows
                    .iter()
                    .any(|row| Some(row.version_id) == live_version);
                let Some(r1) = r1.filter(|_| tagged) else {
                    return Ok(None);
                };

                // The residuals on R1's columns (5.1, step 5).
                if !query.matches_fhir_version(r1.fhir_version) || !filter.matches(r1.last_updated)
                {
                    return Ok(None);
                }
                let resource = stored_resource(tenant, resource_type, &candidate.id, &r1)?;
                Ok(Some((candidate, r1, resource)))
            });
            future::ready(tagged.transpose())
        });
        // The driver's residual and every other parameter's check, whose
        // `contains` are point reads, also `R1_CONCURRENCY` in flight and in
        // order (ADR-anastasiabryz-0005). Only the driver gets the
        // candidate's position (ADR-anastasiabryz-0001); every other plan's
        // residual is a check.
        let ctx = &ctx;
        let mut checked = tagged
            .map(|tagged| async move {
                let (candidate, r1, resource) = tagged?;
                let loaded = self.loaded(ctx, query, r1, &resource);
                let passes = driver.residual(&loaded, Some(&candidate.order))
                    && self
                        .passes(ctx, query, checks, &loaded, &candidate.id)
                        .await?;
                Ok::<_, StorageError>(passes.then_some((candidate, resource)))
            })
            .buffered(R1_CONCURRENCY);

        let mut scan = PlanScan::default();
        let mut kept_ids: HashSet<String> = HashSet::new();
        while let Some(next) = checked.next().await {
            let Some((candidate, resource)) = next? else {
                continue;
            };
            // A resource the stream yields at several order keys is kept,
            // and counted, once.
            if !kept_ids.insert(candidate.id.clone()) {
                continue;
            }
            scan.matched += 1;
            if let Some(keep) = keep {
                scan.kept.push((candidate.order, resource));
                if scan.kept.len() >= keep {
                    break;
                }
            }
        }
        drop(checked);
        undecodable.drain_or_log(repairs, tenant_id);
        Ok(scan)
    }
}

/// The table an index key's row is in, for a log line.
fn table_of(key: &IndexKey) -> &'static str {
    match key {
        IndexKey::ResourcesByType => "resources_by_type",
        IndexKey::TokenCode { .. } => "token_code_index",
        IndexKey::TokenSystemCode { .. } => "token_system_code_index",
        IndexKey::TokenSystem { .. } => "token_system_index",
        IndexKey::Date { .. } => "date_index",
        IndexKey::DateByEnd { .. } => "date_index_by_end",
        IndexKey::Uri { .. } => "uri_index",
    }
}

/// The loop against the node at `HFS_TEST_CASSANDRA_URL` (skipped when
/// unset), driven by two fake plans until the modules land: one that streams
/// `resources_by_type` itself, in the default order, and one that streams a
/// fixed list in a date order.
#[cfg(test)]
mod node_tests {
    use super::*;
    use crate::backends::cassandra::search::node_tests::{plant_stale_type_rows, stale_type_rows};
    use crate::backends::cassandra::search::paging::{DateTable, Order, Position};
    use crate::backends::cassandra::search::{Candidate, FoundRow};
    use crate::backends::cassandra::session::StatementKind;
    use crate::backends::cassandra::test_support::{test_config, test_fhir_version};
    use crate::tenant::{TenantId, TenantPermissions};
    use crate::types::{CursorValue, PageCursor};
    use async_trait::async_trait;
    use cdrs_tokio::types::IntoRustByName;
    use cdrs_tokio::types::value::Value;
    use chrono::{DateTime, Utc};
    use futures::stream::{self, BoxStream};

    async fn backend() -> Option<CassandraBackend> {
        let url = std::env::var("HFS_TEST_CASSANDRA_URL")
            .ok()
            .filter(|url| !url.trim().is_empty())?;
        Some(
            CassandraBackend::connect(crate::backends::cassandra::CassandraConfig {
                contact_points: vec![url],
                ..test_config()
            })
            .await
            .expect("connect"),
        )
    }

    fn fresh_tenant(label: &str) -> TenantContext {
        TenantContext::new(
            TenantId::new(format!("{label}-{}", uuid::Uuid::new_v4().simple())),
            TenantPermissions::full_access(),
        )
    }

    /// Patients created one by one, with their stored `last_updated`.
    async fn create_patients(
        backend: &CassandraBackend,
        tenant: &TenantContext,
        n: usize,
    ) -> Vec<(DateTime<Utc>, String)> {
        let mut made = Vec::new();
        for _ in 0..n {
            let stored = crate::core::ResourceStorage::create(
                backend,
                tenant,
                "Patient",
                serde_json::json!({ "resourceType": "Patient" }),
                test_fhir_version(),
            )
            .await
            .expect("create");
            made.push((stored.last_modified(), stored.id().to_string()));
        }
        made
    }

    /// A plan streaming `resources_by_type` after `from`, newest first, one
    /// candidate per row, as a token or URI plan streams its own table.
    struct TypeRowsPlan;

    #[async_trait]
    impl ParamPlan for TypeRowsPlan {
        fn param(&self) -> &str {
            "fake-type-rows"
        }
        fn drive(&self) -> super::super::Drive {
            super::super::Drive::Shared
        }
        fn stream<'a>(
            &'a self,
            ctx: &'a ReadCtx<'a>,
            from: &'a Position,
        ) -> BoxStream<'a, StorageResult<super::super::Candidate>> {
            let read = async move {
                let mut values = vec![
                    Value::from(ctx.tenant.tenant_id().as_str()),
                    Value::from(ctx.resource_type),
                ];
                let mut cql = "SELECT last_updated, id, version_id FROM resources_by_type \
                               WHERE tenant_id = ? AND resource_type = ?"
                    .to_string();
                if let Some((relation, bound)) = paging::keyset(from) {
                    cql.push_str(" AND ");
                    cql.push_str(relation);
                    values.extend(bound);
                }
                let rows = ctx
                    .session
                    .rows(&cql, values, StatementKind::Read)
                    .await
                    .expect("fake plan read");
                rows.iter()
                    .map(|row| {
                        let at: DateTime<Utc> = row.get_r_by_name("last_updated").unwrap();
                        let id: String = row.get_r_by_name("id").unwrap();
                        let version_id: i32 = row.get_r_by_name("version_id").unwrap();
                        Ok(Candidate {
                            order: OrderKey { at, table: None },
                            id,
                            rows: vec![FoundRow {
                                key: IndexKey::ResourcesByType,
                                last_updated: Some(at),
                                version_id,
                            }],
                        })
                    })
                    .collect::<Vec<_>>()
            };
            stream::once(read).flat_map(stream::iter).boxed()
        }
        async fn contains(
            &self,
            _ctx: &ReadCtx<'_>,
            _last_updated: DateTime<Utc>,
            _id: &str,
        ) -> StorageResult<bool> {
            unreachable!("the fake plan only drives")
        }
    }

    /// A plan streaming a fixed list in `date_index`'s order, strictly after
    /// `from`, as a date plan streams its slice.
    struct ListPlan(Vec<Candidate>);

    #[async_trait]
    impl ParamPlan for ListPlan {
        fn param(&self) -> &str {
            "fake-list"
        }
        fn drive(&self) -> super::super::Drive {
            super::super::Drive::DateOnly
        }
        fn order(&self) -> Order {
            Order::DateStart
        }
        fn stream<'a>(
            &'a self,
            _ctx: &'a ReadCtx<'a>,
            from: &'a Position,
        ) -> BoxStream<'a, StorageResult<Candidate>> {
            let after = |candidate: &&Candidate| match from {
                Position::First(_) => true,
                Position::After { at, id, .. } => {
                    (candidate.order.at, candidate.id.as_str()) > (*at, id.as_str())
                }
            };
            stream::iter(
                self.0
                    .iter()
                    .filter(after)
                    .cloned()
                    .map(Ok)
                    .collect::<Vec<_>>(),
            )
            .boxed()
        }
        async fn contains(
            &self,
            _ctx: &ReadCtx<'_>,
            _last_updated: DateTime<Utc>,
            _id: &str,
        ) -> StorageResult<bool> {
            unreachable!("the fake plan only drives")
        }
        /// The driver gets the position of a candidate it streamed.
        fn residual(&self, _loaded: &super::super::LoadedResource, at: Option<&OrderKey>) -> bool {
            at.is_some_and(|at| self.0.iter().any(|candidate| &candidate.order == at))
        }
    }

    fn date_candidate(at: DateTime<Utc>, id: &str, version_id: i32) -> Candidate {
        Candidate {
            order: OrderKey {
                at,
                table: Some(DateTable::Start),
            },
            id: id.to_string(),
            rows: vec![FoundRow {
                key: IndexKey::Date {
                    param: "birthdate".to_string(),
                    start: at.timestamp_millis(),
                    end: at.timestamp_millis() + 86_400_000,
                },
                last_updated: None,
                version_id,
            }],
        }
    }

    /// Every page of `driver`'s search, following `next`.
    async fn every_page(
        backend: &CassandraBackend,
        tenant: &TenantContext,
        driver: &dyn ParamPlan,
        count: u32,
    ) -> Vec<SearchResult> {
        let mut query = SearchQuery::new("Patient").with_count(count);
        let mut pages = Vec::new();
        loop {
            let page = backend
                .plan_search(
                    tenant,
                    &query,
                    driver,
                    &Checks::none(),
                    backend.search_deadline(),
                )
                .await
                .expect("plan search");
            let next = page.resources.page_info.next_cursor.clone();
            pages.push(page);
            match next {
                Some(cursor) => query.cursor = Some(cursor),
                None => break,
            }
        }
        pages
    }

    fn ids(pages: &[SearchResult]) -> Vec<String> {
        pages
            .iter()
            .flat_map(|page| page.resources.items.iter().map(|r| r.id().to_string()))
            .collect()
    }

    /// The tenant's `birthdate` rows in `date_index`: the planted ones, since
    /// the Patients have no `birthDate`.
    async fn birthdate_rows(backend: &CassandraBackend, tenant: &TenantContext) -> usize {
        backend
            .session
            .rows(
                "SELECT id FROM date_index \
                 WHERE tenant_id = ? AND resource_type = ? AND param = ?",
                vec![
                    Value::from(tenant.tenant_id().as_str()),
                    Value::from("Patient"),
                    Value::from("birthdate"),
                ],
                StatementKind::Read,
            )
            .await
            .expect("read the date rows")
            .len()
    }

    /// A default-order plan: every live resource once, newest first, in
    /// pages of 3 through the cursor; counted to the end.
    #[tokio::test]
    async fn a_plan_pages_its_candidates_through_the_tag_check() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let tenant = fresh_tenant("test-engine-pages");
        let mut made = create_patients(&backend, &tenant, 7).await;
        made.sort_by(|a, b| b.cmp(a));
        let expected: Vec<String> = made.into_iter().map(|(_, id)| id).collect();

        let pages = every_page(&backend, &tenant, &TypeRowsPlan, 3).await;
        let sizes: Vec<usize> = pages.iter().map(|page| page.resources.len()).collect();
        assert_eq!(sizes, [3, 3, 1]);
        assert_eq!(ids(&pages), expected);
        assert_eq!(
            backend
                .plan_count(
                    &tenant,
                    &SearchQuery::new("Patient"),
                    &TypeRowsPlan,
                    &Checks::none()
                )
                .await
                .unwrap(),
            7
        );
    }

    /// A date-order plan: pages in its own ascending order; `next` names the
    /// table, as the design's cursor does; a candidate whose tag is not R1's
    /// is hidden and queued for repair; a repeated candidate is kept once.
    #[tokio::test]
    async fn a_date_order_plan_pages_in_its_order_and_hides_a_stale_row() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let tenant = fresh_tenant("test-engine-date-order");
        let made = create_patients(&backend, &tenant, 4).await;
        let day = |n: i64| {
            DateTime::<Utc>::from_timestamp(0, 0).unwrap() + chrono::Duration::days(10_000 + n)
        };
        let (a, b, c, d) = (&made[0].1, &made[1].1, &made[2].1, &made[3].1);
        let plan = ListPlan(vec![
            date_candidate(day(1), c, 1),
            date_candidate(day(1), c, 1), // a repeat
            date_candidate(day(2), a, 1),
            date_candidate(day(3), d, 99), // stale: R1 is at version 1
            date_candidate(day(4), b, 1),
        ]);
        let before = backend.repair_stats();

        let pages = every_page(&backend, &tenant, &plan, 2).await;
        assert_eq!(ids(&pages), [c.clone(), a.clone(), b.clone()]);
        assert_eq!(pages.len(), 2);

        let first_next = pages[0].resources.page_info.next_cursor.as_deref().unwrap();
        let cursor = PageCursor::decode(first_next).unwrap();
        assert!(matches!(
            cursor.sort_values(),
            [_, CursorValue::Null, CursorValue::String(table)] if table == "start"
        ));
        assert_eq!(cursor.resource_id(), a);

        let ran = backend.repair_stats().since(&before);
        // Page 1 reads past its end to decide `next`, so both pages read the
        // stale row, and each response runs its own repair phase.
        assert_eq!(
            ran.queued, 2,
            "the stale row was queued by each page that read it: {ran:?}"
        );
    }

    /// A plan's index rows carry no FHIR version, so the R1 check is the
    /// engine's only one (G34): with another version named, no candidate is
    /// kept or counted; with the resources' own, every one is. Needs two FHIR
    /// versions in the build (with R4 alone every R1 row decodes to R4): CI's
    /// all-versions job runs it.
    #[cfg(all(feature = "R4", feature = "R5"))]
    #[tokio::test]
    async fn a_plan_drops_another_version_at_r1() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let tenant = fresh_tenant("test-engine-version");
        let made = create_patients(&backend, &tenant, 3).await;
        let written = test_fhir_version();
        let other = *helios_fhir::FhirVersion::enabled_versions()
            .iter()
            .find(|version| **version != written)
            .expect("R4 and R5 are both enabled");

        let query = SearchQuery::new("Patient")
            .with_fhir_version(other)
            .with_count(10);
        let page = backend
            .plan_search(
                &tenant,
                &query,
                &TypeRowsPlan,
                &Checks::none(),
                backend.search_deadline(),
            )
            .await
            .expect("plan search");
        assert!(
            page.resources.items.is_empty(),
            "{other:?}: R1 says {written:?}"
        );
        assert_eq!(
            backend
                .plan_count(&tenant, &query, &TypeRowsPlan, &Checks::none())
                .await
                .unwrap(),
            0
        );

        let query = SearchQuery::new("Patient")
            .with_fhir_version(written)
            .with_count(10);
        let page = backend
            .plan_search(
                &tenant,
                &query,
                &TypeRowsPlan,
                &Checks::none(),
                backend.search_deadline(),
            )
            .await
            .expect("plan search");
        let mut found = ids(std::slice::from_ref(&page));
        found.sort();
        let mut expected: Vec<String> = made.into_iter().map(|(_, id)| id).collect();
        expected.sort();
        assert_eq!(found, expected);
        assert_eq!(
            backend
                .plan_count(&tenant, &query, &TypeRowsPlan, &Checks::none())
                .await
                .unwrap(),
            3
        );
    }

    /// A module plan's repairs run by the deadline the search gives
    /// (`repair.rs`, "Step 6's contract"): one already passed still answers
    /// the page and cuts the repair queued for a stale type row, counted
    /// failed, and leaves it; one in time repairs it, which deletes it.
    /// Planted, so the tenant is `test-planted-` (#127).
    #[tokio::test]
    async fn a_plan_runs_its_repairs_by_the_search_deadline() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let tenant = fresh_tenant("test-planted-engine-deadline");
        let written_before = Utc::now();
        let stored = crate::core::ResourceStorage::create(
            &backend,
            &tenant,
            "Patient",
            serde_json::json!({ "resourceType": "Patient" }),
            test_fhir_version(),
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
        // A type row of version 1, below R1's 2, written before R1: stale,
        // and repairable, so the in-time search's delete removes it.
        plant_stale_type_rows(&backend, &tenant, std::slice::from_ref(&id), written_before).await;
        assert_eq!(stale_type_rows(&backend, &tenant).await, 1);
        let query = SearchQuery::new("Patient").with_count(10);

        let before = backend.repair_stats();
        let passed = tokio::time::Instant::now();
        let page = backend
            .plan_search(&tenant, &query, &TypeRowsPlan, &Checks::none(), passed)
            .await
            .expect("plan search");
        let ran = backend.repair_stats().since(&before);
        assert_eq!(ids(std::slice::from_ref(&page)), std::slice::from_ref(&id));
        assert_eq!((ran.queued, ran.repaired, ran.failed), (1, 0, 1), "{ran:?}");
        // A cut repair is polled once before it is dropped (`drive_within`),
        // and `send_repair` awaits two reads before its delete, so one poll
        // can't reach the delete.
        assert_eq!(stale_type_rows(&backend, &tenant).await, 1, "cut: left");

        let before = backend.repair_stats();
        let page = backend
            .plan_search(
                &tenant,
                &query,
                &TypeRowsPlan,
                &Checks::none(),
                backend.search_deadline(),
            )
            .await
            .expect("plan search");
        let ran = backend.repair_stats().since(&before);
        assert_eq!(ids(std::slice::from_ref(&page)), [id]);
        assert_eq!((ran.queued, ran.repaired, ran.failed), (1, 1, 0), "{ran:?}");
        assert_eq!(stale_type_rows(&backend, &tenant).await, 0, "deleted");
    }

    /// `_lastUpdated` beside a module plan is applied on R1 only: the plan
    /// streams its own table, unsliced, so a candidate outside the slice
    /// passes the tag check and must be dropped there (5.8). The fake plan
    /// yields all five Patients; `gt` the third keeps the two newest, on the
    /// page and in the count.
    #[tokio::test]
    async fn a_plan_drops_a_candidate_outside_last_updated_at_r1() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let tenant = fresh_tenant("test-engine-last-updated");
        let mut made = Vec::new();
        for _ in 0..5 {
            made.extend(create_patients(&backend, &tenant, 1).await);
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        let after = made[2]
            .0
            .to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
        let query = SearchQuery::new("Patient")
            .with_parameter(crate::types::SearchParameter {
                name: "_lastUpdated".to_string(),
                param_type: crate::types::SearchParamType::Date,
                values: vec![crate::types::SearchValue::parse(&format!("gt{after}"))],
                ..Default::default()
            })
            .with_count(10);

        let page = backend
            .plan_search(
                &tenant,
                &query,
                &TypeRowsPlan,
                &Checks::none(),
                backend.search_deadline(),
            )
            .await
            .expect("plan search");
        assert_eq!(
            ids(std::slice::from_ref(&page)),
            [made[4].1.clone(), made[3].1.clone()],
            "only the two Patients after the third"
        );
        assert_eq!(
            backend
                .plan_count(&tenant, &query, &TypeRowsPlan, &Checks::none())
                .await
                .unwrap(),
            2
        );
    }

    /// A resource the plan streams at two order keys is kept once on a page
    /// (bundle.html#bundle-unique: "A given version of a resource SHALL only
    /// appear once in each Bundle"), and a kept candidate's leftover stale
    /// row, beside its live one, is still repaired (the module docs, step 2).
    /// The leftover is a real `date_index` row of b, tagged version 1 while b
    /// is at version 2, and written before b, so repair's delete at version
    /// 2's timestamp removes it (RW10). Planted, so the tenant is
    /// `test-planted-` (#127).
    #[tokio::test]
    async fn a_resource_is_kept_once_and_its_leftover_row_repaired() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let tenant = fresh_tenant("test-planted-engine-kept-once");
        let written_before = Utc::now();
        let made = create_patients(&backend, &tenant, 1).await;
        let stored = crate::core::ResourceStorage::create(
            &backend,
            &tenant,
            "Patient",
            serde_json::json!({ "resourceType": "Patient" }),
            test_fhir_version(),
        )
        .await
        .expect("create");
        let b = stored.id().to_string();
        crate::core::ResourceStorage::update(
            &backend,
            &tenant,
            &stored,
            serde_json::json!({ "resourceType": "Patient", "id": b, "active": true }),
        )
        .await
        .expect("update");
        let day = |n: i64| {
            DateTime::<Utc>::from_timestamp(0, 0).unwrap() + chrono::Duration::days(10_000 + n)
        };
        let (a, b) = (&made[0].1, &b);
        let (start, end) = (day(3).timestamp_millis(), day(3).timestamp_millis() + 1);
        backend
            .session
            .execute(
                "INSERT INTO date_index \
                 (tenant_id, resource_type, param, start, id, end, version_id) \
                 VALUES (?, ?, ?, ?, ?, ?, ?) USING TIMESTAMP ?",
                vec![
                    Value::from(tenant.tenant_id().as_str()),
                    Value::from("Patient"),
                    Value::from("birthdate"),
                    Value::from(start),
                    Value::from(b.as_str()),
                    Value::from(end),
                    Value::from(1_i32),
                    Value::from(crate::backends::cassandra::write::write_ts_of(
                        written_before,
                    )),
                ],
                StatementKind::Write,
            )
            .await
            .expect("plant");
        assert_eq!(birthdate_rows(&backend, &tenant).await, 1);
        let mut leftover = date_candidate(day(3), b, 2);
        leftover.rows.push(FoundRow {
            key: IndexKey::Date {
                param: "birthdate".to_string(),
                start,
                end,
            },
            last_updated: None,
            version_id: 1,
        });
        let plan = ListPlan(vec![
            date_candidate(day(1), a, 1),
            date_candidate(day(2), a, 1), // the same resource, another order key
            leftover,
        ]);
        let before = backend.repair_stats();

        let pages = every_page(&backend, &tenant, &plan, 10).await;
        assert_eq!(ids(&pages), [a.clone(), b.clone()], "each resource once");
        let ran = backend.repair_stats().since(&before);
        assert_eq!(
            (ran.queued, ran.repaired, ran.failed),
            (1, 1, 0),
            "b's leftover row was queued and repaired: {ran:?}"
        );
        assert_eq!(birthdate_rows(&backend, &tenant).await, 0, "deleted");
        assert_eq!(
            backend
                .plan_count(
                    &tenant,
                    &SearchQuery::new("Patient"),
                    &plan,
                    &Checks::none()
                )
                .await
                .unwrap(),
            2,
            "a count counts each resource once, as a page keeps it once"
        );
    }

    /// A filtered count queues no repair (`repair.rs`, "Step 6's contract";
    /// walkthrough 5.9), while a page of the same plan queues its stale row.
    #[tokio::test]
    async fn a_plan_count_queues_no_repair() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let tenant = fresh_tenant("test-engine-count-no-repair");
        let made = create_patients(&backend, &tenant, 2).await;
        let day = |n: i64| {
            DateTime::<Utc>::from_timestamp(0, 0).unwrap() + chrono::Duration::days(10_000 + n)
        };
        let plan = ListPlan(vec![
            date_candidate(day(1), &made[0].1, 1),
            date_candidate(day(2), &made[1].1, 99), // stale: R1 is at version 1
        ]);
        let query = SearchQuery::new("Patient");
        super::super::repair_probe::take();

        let count = backend
            .plan_count(&tenant, &query, &plan, &Checks::none())
            .await
            .unwrap();
        assert_eq!(count, 1, "the stale candidate is hidden");
        assert_eq!(
            super::super::repair_probe::take(),
            0,
            "a count queued a repair"
        );

        backend
            .plan_search(
                &tenant,
                &query.with_count(10),
                &plan,
                &Checks::none(),
                backend.search_deadline(),
            )
            .await
            .unwrap();
        assert_eq!(
            super::super::repair_probe::take(),
            1,
            "a page queues the stale row"
        );
    }

    /// A plan that records one undecodable index row, then streams like its
    /// inner plan.
    struct SkipsOne(ListPlan);

    #[async_trait]
    impl ParamPlan for SkipsOne {
        fn param(&self) -> &str {
            "fake-skips-one"
        }
        fn drive(&self) -> super::super::Drive {
            self.0.drive()
        }
        fn order(&self) -> Order {
            self.0.order()
        }
        fn stream<'a>(
            &'a self,
            ctx: &'a ReadCtx<'a>,
            from: &'a Position,
        ) -> BoxStream<'a, StorageResult<Candidate>> {
            ctx.undecodable.skip("date_index", "a planted test row");
            self.0.stream(ctx, from)
        }
        async fn contains(
            &self,
            _ctx: &ReadCtx<'_>,
            _last_updated: DateTime<Utc>,
            _id: &str,
        ) -> StorageResult<bool> {
            unreachable!("the fake plan only drives")
        }
        fn residual(&self, loaded: &super::super::LoadedResource, at: Option<&OrderKey>) -> bool {
            self.0.residual(loaded, at)
        }
    }

    /// An index row a plan could not decode reaches the request's repair
    /// phase, which counts it (`RepairContext::skip_undecodable`); the
    /// search still answers.
    #[tokio::test]
    async fn a_plans_undecodable_row_reaches_repair() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let tenant = fresh_tenant("test-engine-undecodable");
        let made = create_patients(&backend, &tenant, 1).await;
        let day = DateTime::<Utc>::from_timestamp(0, 0).unwrap() + chrono::Duration::days(10_001);
        let plan = SkipsOne(ListPlan(vec![date_candidate(day, &made[0].1, 1)]));
        let before = backend.repair_stats();

        let pages = every_page(&backend, &tenant, &plan, 10).await;
        assert_eq!(ids(&pages), [made[0].1.clone()]);
        let ran = backend.repair_stats().since(&before);
        assert_eq!(ran.undecodable_rows, 1, "{ran:?}");
    }

    /// A non-driving token or URI plan: `contains` is true for these ids,
    /// and only when asked at the resource's own `last_updated`, as the
    /// clustering point read is (walkthrough 5.8).
    struct MemberAt(std::collections::HashMap<String, DateTime<Utc>>);

    #[async_trait]
    impl ParamPlan for MemberAt {
        fn param(&self) -> &str {
            "fake-member"
        }
        fn drive(&self) -> super::super::Drive {
            super::super::Drive::Shared
        }
        fn stream<'a>(
            &'a self,
            _ctx: &'a ReadCtx<'a>,
            _from: &'a Position,
        ) -> BoxStream<'a, StorageResult<Candidate>> {
            unreachable!("the fake check never drives")
        }
        async fn contains(
            &self,
            _ctx: &ReadCtx<'_>,
            last_updated: DateTime<Utc>,
            id: &str,
        ) -> StorageResult<bool> {
            Ok(self.0.get(id) == Some(&last_updated))
        }
    }

    /// A non-driving date plan: its `residual` keeps a female Patient.
    struct Female;

    #[async_trait]
    impl ParamPlan for Female {
        fn param(&self) -> &str {
            "fake-female"
        }
        fn drive(&self) -> super::super::Drive {
            super::super::Drive::DateOnly
        }
        fn stream<'a>(
            &'a self,
            _ctx: &'a ReadCtx<'a>,
            _from: &'a Position,
        ) -> BoxStream<'a, StorageResult<Candidate>> {
            unreachable!("the fake residual never drives")
        }
        async fn contains(
            &self,
            _ctx: &ReadCtx<'_>,
            _last_updated: DateTime<Utc>,
            _id: &str,
        ) -> StorageResult<bool> {
            unreachable!("a date beside another parameter is a residual")
        }
        fn residual(&self, loaded: &super::super::LoadedResource, at: Option<&OrderKey>) -> bool {
            assert!(at.is_none(), "a check beside the driver gets no position");
            loaded
                .row
                .data
                .as_deref()
                .is_some_and(|data| data.contains("\"female\""))
        }
    }

    /// 6 Patients, alternately female and male, newest last; with their
    /// stored `last_updated`.
    async fn create_genders(
        backend: &CassandraBackend,
        tenant: &TenantContext,
    ) -> Vec<(DateTime<Utc>, String, bool)> {
        let mut made = Vec::new();
        for n in 0..6 {
            let female = n % 2 == 0;
            let stored = crate::core::ResourceStorage::create(
                backend,
                tenant,
                "Patient",
                serde_json::json!({
                    "resourceType": "Patient",
                    "gender": if female { "female" } else { "male" },
                }),
                test_fhir_version(),
            )
            .await
            .expect("create");
            made.push((stored.last_modified(), stored.id().to_string(), female));
        }
        made
    }

    /// The ids of `made` that `keep` accepts, newest first.
    fn newest_first(
        made: &[(DateTime<Utc>, String, bool)],
        keep: impl Fn(&(DateTime<Utc>, String, bool)) -> bool,
    ) -> Vec<String> {
        let mut kept: Vec<_> = made.iter().filter(|m| keep(m)).collect();
        kept.sort_by(|a, b| (b.0, &b.1).cmp(&(a.0, &a.1)));
        kept.into_iter().map(|(_, id, _)| id.clone()).collect()
    }

    fn page_ids(page: &SearchResult) -> Vec<String> {
        page.resources
            .items
            .iter()
            .map(|r| r.id().to_string())
            .collect()
    }

    /// AND, whichever path drives: a module plan, `_id`, or the type scan.
    /// Each candidate that passes the tag check is checked by every other
    /// token or URI plan's `contains`, at `resources.last_updated`, and by
    /// every date plan's `residual` (walkthrough 5.8).
    #[tokio::test]
    async fn and_checks_every_candidate_against_the_other_parameters() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let tenant = fresh_tenant("test-engine-and");
        let made = create_genders(&backend, &tenant).await;
        // Members: the first four created, at their real `last_updated`.
        let members: std::collections::HashMap<String, DateTime<Utc>> = made[..4]
            .iter()
            .map(|(at, id, _)| (id.clone(), *at))
            .collect();
        let member_ids: std::collections::HashSet<String> = members.keys().cloned().collect();
        let member = MemberAt(members);
        let both = Checks {
            contains: vec![&member],
            residuals: vec![&Female],
        };
        let expected = newest_first(&made, |(_, id, female)| *female && member_ids.contains(id));
        assert_eq!(expected.len(), 2);
        let query = SearchQuery::new("Patient").with_count(10);

        // A module plan drives.
        let page = backend
            .plan_search(
                &tenant,
                &query,
                &TypeRowsPlan,
                &both,
                backend.search_deadline(),
            )
            .await
            .unwrap();
        assert_eq!(page_ids(&page), expected, "a module plan drives");
        assert_eq!(
            backend
                .plan_count(&tenant, &query, &TypeRowsPlan, &both)
                .await
                .unwrap(),
            2
        );

        // `_id` drives.
        let ids: Vec<String> = made.iter().map(|(_, id, _)| id.clone()).collect();
        let page = backend
            .id_search(&tenant, &query, &ids, &both)
            .await
            .unwrap();
        assert_eq!(page_ids(&page), expected, "_id drives");
        assert_eq!(
            backend
                .id_count(&tenant, &query, &ids, &both)
                .await
                .unwrap(),
            2
        );

        // The type scan drives (a date-only search with `_lastUpdated`).
        let page = backend
            .type_search(&tenant, &query, &both, backend.search_deadline())
            .await
            .unwrap();
        assert_eq!(page_ids(&page), expected, "the type scan drives");
        assert_eq!(backend.type_count(&tenant, &query, &both).await.unwrap(), 2);

        // A `contains` asked at another `last_updated` does not match.
        let moved = MemberAt(
            made.iter()
                .map(|(at, id, _)| (id.clone(), *at + chrono::Duration::milliseconds(1)))
                .collect(),
        );
        let wrong_time = Checks {
            contains: vec![&moved],
            residuals: Vec::new(),
        };
        let page = backend
            .plan_search(
                &tenant,
                &query,
                &TypeRowsPlan,
                &wrong_time,
                backend.search_deadline(),
            )
            .await
            .unwrap();
        assert!(page_ids(&page).is_empty());
    }

    /// A check that counts how many of its `contains` reads are in flight
    /// at once; each takes a few milliseconds, like a point read.
    #[derive(Default)]
    struct Slow {
        in_flight: std::sync::atomic::AtomicUsize,
        most: std::sync::atomic::AtomicUsize,
    }

    impl Slow {
        fn most(&self) -> usize {
            self.most.swap(0, std::sync::atomic::Ordering::SeqCst)
        }
    }

    #[async_trait]
    impl ParamPlan for Slow {
        fn param(&self) -> &str {
            "fake-slow"
        }
        fn drive(&self) -> super::super::Drive {
            super::super::Drive::Shared
        }
        fn stream<'a>(
            &'a self,
            _ctx: &'a ReadCtx<'a>,
            _from: &'a Position,
        ) -> BoxStream<'a, StorageResult<Candidate>> {
            unreachable!("the fake check never drives")
        }
        async fn contains(
            &self,
            _ctx: &ReadCtx<'_>,
            _last_updated: DateTime<Utc>,
            _id: &str,
        ) -> StorageResult<bool> {
            use std::sync::atomic::Ordering::SeqCst;
            let now = self.in_flight.fetch_add(1, SeqCst) + 1;
            self.most.fetch_max(now, SeqCst);
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            self.in_flight.fetch_sub(1, SeqCst);
            Ok(true)
        }
    }

    /// The other parameters' checks are point reads too, so they run
    /// `R1_CONCURRENCY` at a time like R1, not one candidate at a time,
    /// whether a module plan or `_id` drives (ADR-anastasiabryz-0005). The
    /// page still comes out in order.
    #[tokio::test]
    async fn and_checks_run_concurrently() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let tenant = fresh_tenant("test-engine-and-concurrent");
        let ids: Vec<String> = create_patients(&backend, &tenant, 40)
            .await
            .into_iter()
            .map(|(_, id)| id)
            .collect();
        let slow = Slow::default();
        let checks = Checks {
            contains: vec![&slow],
            residuals: Vec::new(),
        };
        let query = SearchQuery::new("Patient").with_count(100);

        let page = backend
            .plan_search(
                &tenant,
                &query,
                &TypeRowsPlan,
                &checks,
                backend.search_deadline(),
            )
            .await
            .unwrap();
        assert_eq!(page.resources.items.len(), 40);
        let most = slow.most();
        assert!(
            (8..=R1_CONCURRENCY).contains(&most),
            "a module plan drives: {most} checks in flight at most"
        );

        let page = backend
            .id_search(&tenant, &query, &ids, &checks)
            .await
            .unwrap();
        assert_eq!(page.resources.items.len(), 40);
        let found: Vec<(DateTime<Utc>, String)> = page
            .resources
            .items
            .iter()
            .map(|resource| (resource.last_modified(), resource.id().to_string()))
            .collect();
        assert!(
            found.windows(2).all(|pair| pair[0] >= pair[1]),
            "newest first"
        );
        let most = slow.most();
        assert!(
            (8..=R1_CONCURRENCY).contains(&most),
            "_id drives: {most} checks in flight at most"
        );
    }

    /// AND pages through the cursor like any search: 2 a page over the 3
    /// females, each once, newest first.
    #[tokio::test]
    async fn and_pages_through_the_cursor() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let tenant = fresh_tenant("test-engine-and-paging");
        let made = create_genders(&backend, &tenant).await;
        let checks = Checks {
            contains: Vec::new(),
            residuals: vec![&Female],
        };
        let mut query = SearchQuery::new("Patient").with_count(2);
        let mut found = Vec::new();
        let mut pages = 0;
        loop {
            let page = backend
                .plan_search(
                    &tenant,
                    &query,
                    &TypeRowsPlan,
                    &checks,
                    backend.search_deadline(),
                )
                .await
                .unwrap();
            pages += 1;
            found.extend(page_ids(&page));
            match page.resources.page_info.next_cursor {
                Some(cursor) => query.cursor = Some(cursor),
                None => break,
            }
        }
        assert_eq!(found, newest_first(&made, |(_, _, female)| *female));
        assert_eq!(pages, 2);
    }

    /// Patients created one by one with these `birthDate`s, with their
    /// stored `last_updated`.
    async fn create_born(
        backend: &CassandraBackend,
        tenant: &TenantContext,
        birth_dates: &[&str],
    ) -> Vec<(DateTime<Utc>, String)> {
        let mut made = Vec::new();
        for birth_date in birth_dates {
            let stored = crate::core::ResourceStorage::create(
                backend,
                tenant,
                "Patient",
                serde_json::json!({ "resourceType": "Patient", "birthDate": birth_date }),
                test_fhir_version(),
            )
            .await
            .expect("create");
            made.push((stored.last_modified(), stored.id().to_string()));
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        made
    }

    fn birthdate(value: &str) -> crate::types::SearchParameter {
        crate::types::SearchParameter {
            name: "birthdate".to_string(),
            param_type: crate::types::SearchParamType::Date,
            values: vec![crate::types::SearchValue::parse(value)],
            ..Default::default()
        }
    }

    /// The date plan (#132) driving a page and a count, beside a planted
    /// `date_index` row with no version tag and a planted stale row of a
    /// live Patient. The page skips the first and counts it undecodable,
    /// and queues the second; the count finds the same two Patients and
    /// does neither: it only logs the undecodable row
    /// (`Undecodable::drain_or_log`, `queue_repair`; `repair.rs`, "Step 6's
    /// contract"). Planted, so the tenant is `test-planted-` (#127).
    #[tokio::test]
    async fn a_date_plan_skips_undecodable_rows_and_a_count_queues_nothing() {
        use crate::core::SearchProvider;

        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let tenant = fresh_tenant("test-planted-engine-date-plan");
        let made = create_born(&backend, &tenant, &["2020-03-10", "2020-03-13"]).await;
        let at = |raw: &str| {
            DateTime::parse_from_rfc3339(raw)
                .unwrap()
                .with_timezone(&Utc)
        };
        for (id, day, version) in [
            ("no-tag", "2020-03-11", None),
            (made[0].1.as_str(), "2020-03-20", Some(99_i32)),
        ] {
            backend
                .session
                .execute(
                    "INSERT INTO date_index \
                     (tenant_id, resource_type, param, start, id, end, version_id) \
                     VALUES (?, ?, ?, ?, ?, ?, ?)",
                    vec![
                        Value::from(tenant.tenant_id().as_str()),
                        Value::from("Patient"),
                        Value::from("birthdate"),
                        Value::from(at(&format!("{day}T00:00:00Z"))),
                        Value::from(id),
                        Value::from(at(&format!("{day}T23:59:59.999Z"))),
                        Value::from(version),
                    ],
                    StatementKind::Write,
                )
                .await
                .expect("plant");
        }
        let query = SearchQuery::new("Patient")
            .with_parameter(birthdate("2020-03"))
            .with_count(10);
        let repair_probe = super::super::repair_probe::take;
        repair_probe();

        let before = backend.repair_stats();
        assert_eq!(backend.search_count(&tenant, &query).await.unwrap(), 2);
        assert_eq!(repair_probe(), 0, "a count queued a repair");
        assert_eq!(
            backend.repair_stats().since(&before).undecodable_rows,
            0,
            "a count only logs the row"
        );

        let before = backend.repair_stats();
        let page = backend.search(&tenant, &query).await.expect("search");
        assert_eq!(
            ids(std::slice::from_ref(&page)),
            [made[0].1.clone(), made[1].1.clone()],
            "start order, the stale position dropped"
        );
        assert_eq!(repair_probe(), 1, "a page queues the stale row");
        let ran = backend.repair_stats().since(&before);
        assert_eq!(ran.undecodable_rows, 1, "{ran:?}");
    }

    /// `_lastUpdated` beside the date plan (#132) is applied on R1: the plan
    /// streams the date tables, which `_lastUpdated` does not slice, so the
    /// oldest Patient passes the tag check and must be dropped there (5.8).
    /// The planner gives this query to the type scan (G20), so the date plan
    /// is driven here directly; `search` and `search_count` must agree.
    #[tokio::test]
    async fn a_date_plan_drops_a_candidate_outside_last_updated_at_r1() {
        use crate::core::SearchProvider;

        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let tenant = fresh_tenant("test-engine-date-last-updated");
        let made = create_born(
            &backend,
            &tenant,
            &["2020-03-10", "2020-03-11", "2020-03-12"],
        )
        .await;
        let after = made[0]
            .0
            .to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
        let date = birthdate("2020-03");
        let query = SearchQuery::new("Patient")
            .with_parameter(date.clone())
            .with_parameter(crate::types::SearchParameter {
                name: "_lastUpdated".to_string(),
                param_type: crate::types::SearchParamType::Date,
                values: vec![crate::types::SearchValue::parse(&format!("gt{after}"))],
                ..Default::default()
            })
            .with_count(10);
        let plan = super::super::date::compile(
            &date,
            &super::super::CompileCtx {
                resource_type: "Patient",
                definition: None,
            },
        )
        .expect("compile");
        let newer = [made[1].1.clone(), made[2].1.clone()];

        let page = backend
            .plan_search(
                &tenant,
                &query,
                plan.as_ref(),
                &Checks::none(),
                backend.search_deadline(),
            )
            .await
            .expect("plan search");
        assert_eq!(ids(std::slice::from_ref(&page)), newer, "start order");
        assert_eq!(
            backend
                .plan_count(&tenant, &query, plan.as_ref(), &Checks::none())
                .await
                .unwrap(),
            2
        );

        let page = backend.search(&tenant, &query).await.expect("search");
        let mut found = ids(std::slice::from_ref(&page));
        found.sort();
        let mut expected = newer.to_vec();
        expected.sort();
        assert_eq!(found, expected);
        assert_eq!(backend.search_count(&tenant, &query).await.unwrap(), 2);
    }
}
