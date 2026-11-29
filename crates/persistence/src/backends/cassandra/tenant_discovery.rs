//! Cross-tenant resource counts for the console and Tenants UI (roadmap 6.5).

use std::collections::BTreeMap;

use cdrs_tokio::types::{IntoRustByName, rows::Row};

use super::CassandraBackend;
use super::errors::{BACKEND_NAME, map_driver_error};
use super::read::all_resource_type_names;
use super::session::StatementKind;
use crate::core::{CountBasis, TenantDiscovery};
use crate::error::{BackendError, StorageError, StorageResult};

const COUNT_BY_TENANT_AND_TYPE: &str = "SELECT tenant_id, resource_type, COUNT(*) \
    FROM resources_by_type GROUP BY tenant_id, resource_type";

impl CassandraBackend {
    /// The grouped scan reads the same index as `count`, without a tag check
    /// (G7), and counts the same types as `count(tenant, None)`. Each page uses
    /// the session's consistency and request deadline.
    pub(super) async fn count_resources_by_tenant(&self) -> StorageResult<Vec<(String, u64)>> {
        let rows = self
            .session
            .rows_paged(COUNT_BY_TENANT_AND_TYPE, Vec::new(), StatementKind::Read)
            .await
            .map_err(|error| StorageError::Backend(map_driver_error(&error, "count by tenant")))?;
        sum_tenant_counts(&rows)
    }

    pub(super) async fn discover_live_tenants(&self) -> StorageResult<TenantDiscovery> {
        Ok(TenantDiscovery::from_grouped_counts(
            self.count_resources_by_tenant().await?,
            CountBasis::LiveResources,
        ))
    }
}

fn sum_tenant_counts(rows: &[Row]) -> StorageResult<Vec<(String, u64)>> {
    let resource_types = all_resource_type_names();
    let mut totals = BTreeMap::new();
    for row in rows {
        let resource_type: String = row
            .get_r_by_name("resource_type")
            .map_err(|error| count_error(format!("resource_type: {error}")))?;
        if !resource_types.contains(resource_type.as_str()) {
            continue;
        }
        let tenant_id: String = row
            .get_r_by_name("tenant_id")
            .map_err(|error| count_error(format!("tenant_id: {error}")))?;
        let count: i64 = row
            .get_r_by_name("count")
            .map_err(|error| count_error(format!("count: {error}")))?;
        let count = u64::try_from(count).map_err(|_| count_error("negative count".to_string()))?;
        let total = totals.entry(tenant_id).or_insert(0u64);
        *total = total
            .checked_add(count)
            .ok_or_else(|| count_error("tenant count overflow".to_string()))?;
    }
    Ok(totals.into_iter().collect())
}

fn count_error(message: String) -> StorageError {
    StorageError::Backend(BackendError::Internal {
        backend_name: BACKEND_NAME.to_string(),
        message: format!("count by tenant: {message}"),
        source: None,
    })
}

#[cfg(test)]
mod node_tests {
    use cdrs_tokio::types::value::Value;
    use chrono::Utc;
    use serde_json::json;
    use uuid::Uuid;

    use super::*;
    use crate::backends::cassandra::{CassandraConfig, session::Fault, test_support};
    use crate::core::ResourceStorage;
    use crate::tenant::{TenantContext, TenantId, TenantPermissions};

    async fn backend() -> Option<CassandraBackend> {
        let contact_point = std::env::var("HFS_TEST_CASSANDRA_URL")
            .ok()
            .filter(|url| !url.trim().is_empty())?;
        Some(
            CassandraBackend::connect(CassandraConfig {
                contact_points: vec![contact_point],
                ..test_support::test_config()
            })
            .await
            .expect("connect to the Cassandra test node"),
        )
    }

    #[tokio::test]
    async fn grouped_count_reads_every_partition_once_and_matches_tenant_count() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let prefix = format!("test-tenant-count-{}", Uuid::new_v4());
        let tenants = ["a", "b"].map(|suffix| {
            TenantContext::new(
                TenantId::new(format!("{prefix}-{suffix}")),
                TenantPermissions::full_access(),
            )
        });
        for (tenant, resource_type) in [
            (&tenants[0], "Patient"),
            (&tenants[0], "Patient"),
            (&tenants[0], "Practitioner"),
            (&tenants[1], "Patient"),
        ] {
            backend
                .create(
                    tenant,
                    resource_type,
                    json!({"resourceType": resource_type}),
                    test_support::test_fhir_version(),
                )
                .await
                .expect("create count fixture");
        }

        let [a, b] = tenants.each_ref().map(|tenant| tenant.tenant_id().as_str());
        let rows = backend
            .session
            .rows_paged_by(COUNT_BY_TENANT_AND_TYPE, Vec::new(), StatementKind::Read, 1)
            .await
            .expect("read grouped counts with one row per page");
        let mut partitions = Vec::new();
        for row in &rows {
            let id: String = row.get_r_by_name("tenant_id").expect("tenant_id");
            if id == a || id == b {
                let resource_type: String =
                    row.get_r_by_name("resource_type").expect("resource_type");
                let count: i64 = row.get_r_by_name("count").expect("count");
                partitions.push((id, resource_type, count));
            }
        }
        partitions.sort_unstable();
        assert_eq!(
            partitions,
            [
                (a.to_string(), "Patient".to_string(), 2),
                (a.to_string(), "Practitioner".to_string(), 1),
                (b.to_string(), "Patient".to_string(), 1),
            ],
        );

        let small_page_totals: BTreeMap<_, _> = sum_tenant_counts(&rows)
            .expect("sum small pages")
            .into_iter()
            .collect();
        let totals: BTreeMap<_, _> = backend
            .count_resources_by_tenant()
            .await
            .expect("count resources grouped by tenant")
            .into_iter()
            .collect();
        for tenant in &tenants {
            let id = tenant.tenant_id().as_str();
            let expected = backend.count(tenant, None).await.expect("count tenant");
            assert_eq!(small_page_totals.get(id), Some(&expected));
            assert_eq!(totals.get(id), Some(&expected));
        }
    }

    #[tokio::test]
    async fn tenant_discovery_omits_types_outside_the_build() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let tenant = TenantContext::new(
            TenantId::new(format!("test-planted-tenant-type-{}", Uuid::new_v4())),
            TenantPermissions::full_access(),
        );
        let tenant_id = tenant.tenant_id().as_str();
        let resource_type = "InventedFixtureType";
        backend
            .session
            .execute(
                "INSERT INTO resources_by_type \
                 (tenant_id, resource_type, last_updated, id, version_id, fhir_version) \
                 VALUES (?, ?, ?, ?, ?, ?)",
                vec![
                    Value::from(tenant_id),
                    Value::from(resource_type),
                    Value::from(Utc::now()),
                    Value::from("fixture"),
                    Value::from(1_i32),
                    Value::from(test_support::test_fhir_version().as_mime_param()),
                ],
                StatementKind::Write,
            )
            .await
            .expect("plant row for a type outside the build");

        assert_eq!(
            backend
                .count(&tenant, Some(resource_type))
                .await
                .expect("count planted partition"),
            1
        );
        let discovery = backend
            .discover_tenants(&crate::core::DiscoveryRequest::default())
            .await
            .expect("discover tenants");
        assert!(discovery.tenants.iter().all(|found| found.id != tenant_id));
    }

    #[tokio::test]
    async fn tenant_discovery_propagates_grouped_count_failure() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        backend.session.inject_fault_on_first_page(
            StatementKind::Read,
            COUNT_BY_TENANT_AND_TYPE,
            Fault::FailWithTooManyTombstones,
        );
        assert!(backend.discover_live_tenants().await.is_err());
    }
}
