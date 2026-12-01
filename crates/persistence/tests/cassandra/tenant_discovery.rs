//! Roadmap item 6.5: grouped counts and discovery through `ResourceStorage`.

use helios_persistence::core::{
    CountBasis, DiscoveredTenant, DiscoveryCoverage, DiscoveryRequest, ResourceStorage,
    TenantDataEvidence,
};
use helios_persistence::tenant::{TenantContext, TenantId, TenantPermissions};
use serde_json::json;

use crate::backend_skeleton::backend;
use crate::cassandra_node::{self, URL_VAR, test_fhir_version, unique_tenant_id};

#[tokio::test]
async fn tenant_discovery_reports_live_counts_and_omits_empty_tenants() {
    let node = node_or_skip!("tenant discovery");
    let backend = backend(node).await;
    let base = unique_tenant_id("tenant-discovery");
    let [live, deleted, unseen, shorter, longer] = ["data", "deleted", "unseen", "dat", "data-x"]
        .map(|suffix| {
            TenantId::parse(&format!("{base}-{suffix}")).expect("valid fixture tenant id")
        });
    let live_context = TenantContext::new(live.clone(), TenantPermissions::full_access());
    let deleted_context = TenantContext::new(deleted.clone(), TenantPermissions::full_access());
    let version = test_fhir_version();

    for resource_type in ["Patient", "Practitioner"] {
        backend
            .create(
                &live_context,
                resource_type,
                json!({"resourceType": resource_type}),
                version,
            )
            .await
            .expect("create live fixture");
    }
    let former_patient = backend
        .create(
            &deleted_context,
            "Patient",
            json!({"resourceType": "Patient"}),
            version,
        )
        .await
        .expect("create fixture to delete");
    backend
        .delete(&deleted_context, "Patient", former_patient.id())
        .await
        .expect("delete the tenant's sole resource");

    let counts = backend.count_by_tenant().await.expect("grouped count");
    let discovery = backend
        .discover_tenants(&DiscoveryRequest::default())
        .await
        .expect("tenant discovery");
    assert_eq!(discovery.coverage, DiscoveryCoverage::Complete);

    // The node may hold other tests' data. Assert only against our fixture ids.
    let fixture_ids = [&live, &deleted, &unseen, &shorter, &longer].map(TenantId::as_str);
    let fixture_counts: Vec<_> = counts
        .into_iter()
        .filter(|(id, _)| fixture_ids.contains(&id.as_str()))
        .collect();
    assert_eq!(fixture_counts, [(live.as_str().to_owned(), 2)]);

    let discovered_fixtures: Vec<_> = discovery
        .tenants
        .into_iter()
        .filter(|tenant| fixture_ids.contains(&tenant.id.as_str()))
        .collect();
    assert_eq!(
        discovered_fixtures,
        [DiscoveredTenant {
            id: live.as_str().to_owned(),
            evidence: TenantDataEvidence::Counted {
                resources: 2,
                basis: CountBasis::LiveResources,
            },
        }]
    );
    assert!(
        backend
            .tenant_has_resources(&live_context)
            .await
            .expect("check live tenant")
    );
    assert!(
        !backend
            .tenant_has_resources(&deleted_context)
            .await
            .expect("check tenant with only a deleted resource")
    );
}
