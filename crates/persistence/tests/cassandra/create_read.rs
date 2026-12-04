//! Roadmap Step 2, item 2.1 (layer L3): `create`, `read` and `count`
//! against a running node.
//!
//! Included by `tests/cassandra_tests.rs`. The node comes from
//! [`cassandra_node::node`] (`HFS_TEST_CASSANDRA_URL`, or the harness's own
//! container). Every test writes under its own tenant ([`unique_tenant`]), so
//! tests in parallel and data left by earlier runs never meet
//! (ADR-aacruzgon-0020, rule 2). Where a test
//! must look at cells, it reads them with its own `cdrs-tokio` session, and
//! its one delete goes through the backend's own `delete`, a
//! compare-and-swap, as every write to `resources` must be.

use std::collections::BTreeSet;

use cdrs_tokio::cluster::NodeTcpConfigBuilder;
use cdrs_tokio::cluster::session::{SessionBuilder, TcpSessionBuilder};
use cdrs_tokio::consistency::Consistency;
use cdrs_tokio::frame::Version;
use cdrs_tokio::load_balancing::RoundRobinLoadBalancingStrategy;
use cdrs_tokio::query::QueryValues;
use cdrs_tokio::statement::StatementParamsBuilder;
use cdrs_tokio::types::IntoRustByName;
use cdrs_tokio::types::blob::Blob;
use cdrs_tokio::types::rows::Row;
use cdrs_tokio::types::value::Value;
use chrono::{DateTime, Utc};
use helios_persistence::backends::cassandra::CassandraBackend;
use helios_persistence::core::ResourceStorage;
use helios_persistence::error::{BackendError, ResourceError, StorageError, TenantError};
use helios_persistence::tenant::{TenantContext, TenantPermissions};
use serde_json::json;
use sha2::Digest;

use crate::backend_skeleton::backend;
use crate::cassandra_node::{
    self, CassandraNode, TestSession as CqlSession, URL_VAR, unique_tenant,
};

/// A non-null column, typed.
fn col<T>(row: &Row, name: &str) -> T
where
    Row: IntoRustByName<T>,
{
    IntoRustByName::<T>::get_r_by_name(row, name).unwrap_or_else(|e| panic!("{name}: {e}"))
}

/// A column that may be null, typed.
fn opt<T>(row: &Row, name: &str) -> Option<T>
where
    Row: IntoRustByName<T>,
{
    IntoRustByName::<T>::get_by_name(row, name).unwrap_or_else(|e| panic!("{name}: {e}"))
}

/// The backend and a raw CQL session on the same node, with the backend's
/// keyspace selected and protocol v5, for reading cells back.
async fn setup(node: &CassandraNode) -> (CassandraBackend, CqlSession) {
    let backend = backend(node).await;
    let config = NodeTcpConfigBuilder::new()
        .with_contact_point(node.contact_point().into())
        .with_version(Version::V5)
        .build()
        .await
        .expect("node config");
    let cql = TcpSessionBuilder::new(RoundRobinLoadBalancingStrategy::new(), config)
        .with_keyspace(backend.config().keyspace.clone())
        .build()
        .await
        .expect("CQL session");
    (backend, cql)
}

/// Runs `cql` at `consistency` and returns its rows.
async fn query(
    session: &CqlSession,
    cql: &str,
    values: Vec<Value>,
    consistency: Consistency,
) -> Vec<Row> {
    let params = StatementParamsBuilder::new()
        .with_consistency(consistency)
        .with_values(QueryValues::SimpleValues(values))
        .build();
    session
        .query_with_params(cql, params)
        .await
        .unwrap_or_else(|e| panic!("{cql}: {e}"))
        .response_body()
        .expect("body")
        .into_rows()
        .unwrap_or_default()
}

fn key(tenant: &TenantContext, resource_type: &str, id: &str) -> Vec<Value> {
    vec![
        Value::from(tenant.tenant_id().as_str()),
        Value::from(resource_type),
        Value::from(id),
    ]
}

fn patient(id: &str) -> serde_json::Value {
    json!({
        "resourceType": "Patient",
        "id": id,
        "gender": "male",
        "birthDate": "1980-05-01",
        "identifier": [{"system": "http://hospital.example/mrn", "value": "12345"}]
    })
}

#[tokio::test]
async fn cassandra_create_then_read_round_trips() {
    let node = node_or_skip!("cassandra_create_then_read_round_trips");
    let (backend, _cql) = setup(node).await;
    let tenant = unique_tenant("round-trip");
    let version = crate::cassandra_node::test_fhir_version();

    let created = backend
        .create(&tenant, "Patient", patient("p1"), version)
        .await
        .expect("create");
    assert_eq!(created.id(), "p1");
    assert_eq!(created.version_id(), "1");
    assert_eq!(created.etag(), "W/\"1\"");
    assert_eq!(created.fhir_version(), version);
    assert_eq!(
        created.last_modified().timestamp_subsec_nanos() % 1_000_000,
        0,
        "last_updated has millisecond precision"
    );

    let read = backend
        .read(&tenant, "Patient", "p1")
        .await
        .expect("read")
        .expect("found");
    assert_eq!(read.id(), "p1");
    assert_eq!(read.version_id(), "1");
    assert_eq!(read.etag(), "W/\"1\"");
    assert_eq!(read.fhir_version(), version);
    assert_eq!(read.last_modified(), created.last_modified());
    assert_eq!(read.content(), created.content());
    assert_eq!(read.content()["gender"], "male");
    assert!(read.deleted_at().is_none());
    // REST serves meta from the row, overriding any client value
    // (R4 http.html#create: the server SHALL ignore client meta.versionId).
    let served = read.content_with_meta();
    assert_eq!(served["meta"]["versionId"], "1");

    // Another tenant does not see it.
    let other = unique_tenant("round-trip-other");
    assert!(
        backend
            .read(&other, "Patient", "p1")
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn cassandra_create_assigns_an_id_when_the_resource_has_none() {
    let node = node_or_skip!("cassandra_create_assigns_an_id_when_the_resource_has_none");
    let (backend, _cql) = setup(node).await;
    let tenant = unique_tenant("assigned-id");
    let created = backend
        .create(
            &tenant,
            "Patient",
            json!({"resourceType": "Patient"}),
            crate::cassandra_node::test_fhir_version(),
        )
        .await
        .expect("create");
    assert!(!created.id().is_empty());
    assert_eq!(created.content()["id"], created.id());
    let read = backend
        .read(&tenant, "Patient", created.id())
        .await
        .unwrap()
        .expect("found");
    assert_eq!(read.id(), created.id());
}

#[tokio::test]
async fn cassandra_duplicate_create_is_already_exists() {
    let node = node_or_skip!("cassandra_duplicate_create_is_already_exists");
    let (backend, _cql) = setup(node).await;
    let tenant = unique_tenant("duplicate");
    let version = crate::cassandra_node::test_fhir_version();
    backend
        .create(&tenant, "Patient", patient("dup"), version)
        .await
        .expect("first create");
    match backend
        .create(&tenant, "Patient", patient("dup"), version)
        .await
    {
        Err(StorageError::Resource(ResourceError::AlreadyExists { resource_type, id })) => {
            assert_eq!((resource_type.as_str(), id.as_str()), ("Patient", "dup"));
        }
        other => panic!("expected AlreadyExists, got {other:?}"),
    }
    // The first version is untouched.
    let read = backend
        .read(&tenant, "Patient", "dup")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(read.version_id(), "1");
}

/// Eight creates of one id make one resource. At RF 2 or more a creator may be
/// answered 504 (issue #77), the winner included; then the live body names
/// the 504'd writer that landed (ADR-sara-lahourpour-0001). Once every creator
/// has returned, one scoped sweep at grace 0 finishes the pending write, and
/// `count` is then exactly 1 with no intent left (issue #89). If an attempt
/// ended on HFS's own deadline or a dropped connection, nothing is swept, and
/// `count` may still be 0 while that write's intent is pending.
#[tokio::test]
async fn cassandra_concurrent_creates_of_one_id_make_exactly_one_resource() {
    let node = node_or_skip!("cassandra_concurrent_creates_of_one_id_make_exactly_one_resource");
    let (backend, _cql) = setup(node).await;
    let session = node.session().await;
    let rf = cassandra_node::replication_factor(&session).await.unwrap();
    let accept_504 = cassandra_node::accepts_504_at(rf);
    eprintln!(
        "[race policy case=race:cassandra_concurrent_creates_of_one_id_make_exactly_one_resource \
         rf={rf} accept_504={accept_504} sweep=true]"
    );
    let tenant = unique_tenant("race");
    let version = crate::cassandra_node::test_fhir_version();
    let (since, before) = (Utc::now(), backend.cas_stats());
    let attempts = (0..8).map(|i| {
        let mut body = patient("race");
        body["gender"] = json!(if i % 2 == 0 { "male" } else { "female" });
        body["name"] = json!([{"family": format!("Writer{i}")}]);
        backend.create(&tenant, "Patient", body, version)
    });
    let results = futures::future::join_all(attempts).await;
    let settled = cassandra_node::settle_race(
        &backend,
        &session,
        &tenant,
        since,
        &before,
        "race:cassandra_concurrent_creates_of_one_id_make_exactly_one_resource",
    )
    .await
    .is_ok();
    let created = results.iter().filter(|r| r.is_ok()).count();
    let refused = results
        .iter()
        .filter(|r| {
            matches!(
                r,
                Err(StorageError::Resource(ResourceError::AlreadyExists { .. }))
            )
        })
        .count();
    if !accept_504 {
        assert_eq!((created, refused), (1, 7), "{results:?}");
        assert_eq!(backend.count(&tenant, Some("Patient")).await.unwrap(), 1);
        return;
    }

    let timed_out: Vec<String> = results
        .iter()
        .enumerate()
        .filter(|(_, r)| matches!(r, Err(StorageError::Backend(BackendError::Timeout { .. }))))
        .map(|(i, _)| format!("Writer{i}"))
        .collect();
    assert_eq!(
        created + refused + timed_out.len(),
        8,
        "only a success, AlreadyExists or a 504: {results:?}"
    );
    assert!(
        created == 1 || (created == 0 && !timed_out.is_empty()),
        "{results:?}"
    );
    // The pending version before `count`: a sweep finishes a write's index
    // before it drops the intent, so the write shows in one of the two.
    let pending = if settled {
        None
    } else {
        cassandra_node::pending_version(&session, &tenant, "Patient", "race")
            .await
            .unwrap()
    };
    let count = backend.count(&tenant, Some("Patient")).await.unwrap();
    let Some(stored) = backend.read(&tenant, "Patient", "race").await.unwrap() else {
        assert_eq!(
            (created, refused, count),
            (0, 0, 0),
            "nothing landed, so nobody was refused: {results:?}"
        );
        return;
    };
    let family = stored.content()["name"][0]["family"]
        .as_str()
        .unwrap()
        .to_string();
    match results.iter().find_map(|r| r.as_ref().ok()) {
        Some(winner) => assert_eq!(stored.content(), winner.content()),
        None => assert!(
            timed_out.contains(&family),
            "with no writer told it won, the body is a 504'd writer's: {family} after {results:?}"
        ),
    }
    if settled {
        assert_eq!(count, 1, "after the sweep, count is exact");
    } else {
        assert!(
            count == 1 || (count == 0 && pending == Some(1)),
            "count {count} with pending version {pending:?}"
        );
    }
}

#[tokio::test]
async fn cassandra_read_of_a_missing_id_is_none() {
    let node = node_or_skip!("cassandra_read_of_a_missing_id_is_none");
    let (backend, _cql) = setup(node).await;
    let tenant = unique_tenant("missing");
    assert!(
        backend
            .read(&tenant, "Patient", "never-created")
            .await
            .expect("read")
            .is_none()
    );
}

#[tokio::test]
async fn cassandra_read_of_a_deleted_resource_is_gone() {
    let node = node_or_skip!("cassandra_read_of_a_deleted_resource_is_gone");
    let (backend, cql) = setup(node).await;
    let tenant = unique_tenant("gone");
    backend
        .create(
            &tenant,
            "Patient",
            patient("gone"),
            crate::cassandra_node::test_fhir_version(),
        )
        .await
        .expect("create");

    // The real soft delete (C3, Step 3's L2b): `deleted_at` is the delete's
    // `last_updated`, `lu(2)`.
    backend
        .delete(&tenant, "Patient", "gone")
        .await
        .expect("delete");
    let rows = query(
        &cql,
        "SELECT version_id, last_updated FROM resources \
         WHERE tenant_id = ? AND resource_type = ? AND id = ?",
        key(&tenant, "Patient", "gone"),
        Consistency::LocalQuorum,
    )
    .await;
    assert_eq!(col::<i32>(&rows[0], "version_id"), 2);
    let deleted_at: DateTime<Utc> = col(&rows[0], "last_updated");

    match backend.read(&tenant, "Patient", "gone").await {
        Err(StorageError::Resource(ResourceError::Gone {
            resource_type,
            id,
            deleted_at: Some(at),
        })) => {
            assert_eq!((resource_type.as_str(), id.as_str()), ("Patient", "gone"));
            assert_eq!(at.timestamp_millis(), deleted_at.timestamp_millis());
        }
        other => panic!("expected Gone, got {other:?}"),
    }
    assert!(!backend.exists(&tenant, "Patient", "gone").await.unwrap());
}

#[tokio::test]
async fn cassandra_create_writes_every_cell_and_no_null() {
    let node = node_or_skip!("cassandra_create_writes_every_cell_and_no_null");
    let (backend, cql) = setup(node).await;
    let tenant = unique_tenant("cells");
    let version = crate::cassandra_node::test_fhir_version();
    let started = Utc::now() - chrono::Duration::seconds(5);
    let created = backend
        .create(&tenant, "Patient", patient("cells"), version)
        .await
        .expect("create");
    let lu_ms = created.last_modified().timestamp_millis();
    let ts = lu_ms * 1000;

    // `resources`: every column set; deleted_at is the live sentinel 0 (G39).
    let rows = query(
        &cql,
        "SELECT version_id, data, last_updated, created_at, deleted_at, fhir_version, \
         write_ts, write_id, index_keys \
         FROM resources WHERE tenant_id = ? AND resource_type = ? AND id = ?",
        key(&tenant, "Patient", "cells"),
        Consistency::LocalQuorum,
    )
    .await;
    let row = &rows[0];
    assert_eq!(col::<i32>(row, "version_id"), 1);
    assert!(opt::<String>(row, "data").is_some());
    let last_updated: DateTime<Utc> = row.get_r_by_name("last_updated").unwrap();
    assert_eq!(last_updated.timestamp_millis(), lu_ms);
    let created_at: DateTime<Utc> = row.get_r_by_name("created_at").unwrap();
    assert_eq!(created_at.timestamp_millis(), lu_ms);
    let deleted_at: DateTime<Utc> = row
        .get_by_name("deleted_at")
        .unwrap()
        .expect("deleted_at is written, never left unset");
    assert_eq!(deleted_at.timestamp_millis(), 0);
    assert_eq!(
        col::<String>(row, "fhir_version"),
        version.as_mime_param(),
        "fhir_version is stored as as_mime_param()"
    );
    assert_eq!(col::<i64>(row, "write_ts"), ts);
    let write_id: uuid::Uuid = row.get_r_by_name("write_id").unwrap();
    let index_keys = col::<Blob>(row, "index_keys").into_vec();
    // Format 1 (`schema.cql`): the format byte, a one-byte row count, then
    // rows each led by a table tag. The set holds the `resources_by_type`
    // key (tag 1, first as the set is sorted) and the extracted keys of the
    // body's `gender` and `birthDate`, so how many there are depends on the
    // FHIR version's search parameters.
    assert_eq!(index_keys[0], 0x01, "format 1");
    assert!(
        (2..0x80).contains(&index_keys[1]),
        "K(1) holds more than the resources_by_type key: {index_keys:?}"
    );
    assert_eq!(index_keys[2], 0x01, "K(1) holds the resources_by_type key");
    // The body's `gender` and `birthDate` are read from their own tables,
    // since the blob is private to the crate.
    let tenant_id = tenant.tenant_id().as_str();
    let rows = query(
        &cql,
        "SELECT id, version_id FROM token_code_index \
         WHERE tenant_id = ? AND resource_type = 'Patient' AND param = 'gender' AND code = 'male'",
        vec![Value::from(tenant_id)],
        Consistency::LocalQuorum,
    )
    .await;
    assert_eq!(rows.len(), 1, "the gender token row");
    assert_eq!(col::<String>(&rows[0], "id"), "cells");
    assert_eq!(col::<i32>(&rows[0], "version_id"), 1);
    // `gender` is a `code` element, so its row in the `system|code` table
    // carries the implicit system (IW2).
    let rows = query(
        &cql,
        "SELECT id, version_id FROM token_system_code_index \
         WHERE tenant_id = ? AND resource_type = 'Patient' AND param = 'gender' \
         AND system = ? AND code = 'male'",
        vec![
            Value::from(tenant_id),
            Value::from(helios_persistence::search::IMPLICIT_TOKEN_SYSTEM),
        ],
        Consistency::LocalQuorum,
    )
    .await;
    assert_eq!(rows.len(), 1, "the gender system|code token row");
    assert_eq!(col::<String>(&rows[0], "id"), "cells");
    assert_eq!(col::<i32>(&rows[0], "version_id"), 1);
    let rows = query(
        &cql,
        "SELECT id, start, end, version_id FROM date_index \
         WHERE tenant_id = ? AND resource_type = 'Patient' AND param = 'birthdate'",
        vec![Value::from(tenant_id)],
        Consistency::LocalQuorum,
    )
    .await;
    assert_eq!(rows.len(), 1, "the birthdate date row");
    assert_eq!(col::<String>(&rows[0], "id"), "cells");
    let start: DateTime<Utc> = col(&rows[0], "start");
    let end: DateTime<Utc> = col(&rows[0], "end");
    assert_eq!(start.timestamp_millis(), 325_987_200_000, "1980-05-01Z");
    assert_eq!(
        end.timestamp_millis(),
        start.timestamp_millis() + 86_400_000
    );
    assert_eq!(col::<i32>(&rows[0], "version_id"), 1);

    // `resource_versions` row 1: V1 at ts(1), deleted_at unset (not null).
    let mut version_key = key(&tenant, "Patient", "cells");
    version_key.push(Value::from(1_i32));
    let rows = query(
        &cql,
        "SELECT data, last_updated, deleted_at, fhir_version, write_ts, write_id, index_keys, \
         writetime(data) AS data_ts, writetime(index_keys) AS keys_ts \
         FROM resource_versions \
         WHERE tenant_id = ? AND resource_type = ? AND id = ? AND version_id = ?",
        version_key,
        Consistency::LocalQuorum,
    )
    .await;
    let row = &rows[0];
    assert_eq!(
        col::<String>(row, "data"),
        serde_json::to_string(created.content()).unwrap()
    );
    let version_lu: DateTime<Utc> = row.get_r_by_name("last_updated").unwrap();
    assert_eq!(version_lu.timestamp_millis(), lu_ms);
    assert!(
        opt::<DateTime<Utc>>(row, "deleted_at").is_none(),
        "a content row leaves deleted_at unset"
    );
    assert_eq!(col::<String>(row, "fhir_version"), version.as_mime_param());
    assert_eq!(col::<i64>(row, "write_ts"), ts);
    assert_eq!(col::<uuid::Uuid>(row, "write_id"), write_id);
    assert_eq!(col::<Blob>(row, "index_keys").into_vec(), index_keys);
    assert_eq!(col::<i64>(row, "data_ts"), ts, "USING TIMESTAMP ts(1)");
    assert_eq!(col::<i64>(row, "keys_ts"), ts);

    // `resources_by_type`: X1 at ts(1), tag 1, the resource's fhir_version.
    let rows = query(
        &cql,
        "SELECT id, last_updated, version_id, fhir_version, writetime(version_id) AS row_ts \
         FROM resources_by_type WHERE tenant_id = ? AND resource_type = ?",
        vec![
            Value::from(tenant.tenant_id().as_str()),
            Value::from("Patient"),
        ],
        Consistency::LocalQuorum,
    )
    .await;
    assert_eq!(rows.len(), 1);
    let row = &rows[0];
    assert_eq!(col::<String>(row, "id"), "cells");
    let row_lu: DateTime<Utc> = row.get_r_by_name("last_updated").unwrap();
    assert_eq!(row_lu.timestamp_millis(), lu_ms);
    assert_eq!(col::<i32>(row, "version_id"), 1);
    assert_eq!(col::<String>(row, "fhir_version"), version.as_mime_param());
    assert_eq!(col::<i64>(row, "row_ts"), ts);

    // The intent row is gone: no row of this tenant in any shard of the
    // create's hour bucket (or the previous one, across an hour boundary),
    // reading only the time slice since the test started, as the sweeper
    // reads, so the scan skips older intents' tombstones.
    let now = Utc::now();
    let mut buckets = BTreeSet::new();
    for at in [now, started] {
        buckets.insert(at.format("%Y-%m-%dT%H").to_string());
    }
    for bucket in &buckets {
        for shard in 0..16_i16 {
            let rows = query(
                &cql,
                "SELECT tenant_id FROM pending_index_writes \
                 WHERE bucket = ? AND shard = ? AND enqueued_at > minTimeuuid(?)",
                vec![
                    Value::from(bucket.as_str()),
                    Value::from(shard),
                    Value::from(started),
                ],
                Consistency::LocalQuorum,
            )
            .await;
            assert!(
                rows.iter()
                    .all(|row| { col::<String>(row, "tenant_id") != tenant.tenant_id().as_str() }),
                "an intent row of this tenant is left in ({bucket}, {shard})"
            );
        }
    }
}

#[tokio::test]
async fn cassandra_count_scans_resources_by_type() {
    let node = node_or_skip!("cassandra_count_scans_resources_by_type");
    let (backend, _cql) = setup(node).await;
    let tenant = unique_tenant("count");
    let version = crate::cassandra_node::test_fhir_version();
    assert_eq!(backend.count(&tenant, Some("Patient")).await.unwrap(), 0);
    assert_eq!(backend.count(&tenant, None).await.unwrap(), 0);
    for id in ["c1", "c2", "c3"] {
        backend
            .create(&tenant, "Patient", patient(id), version)
            .await
            .expect("create");
    }
    backend
        .create(
            &tenant,
            "Observation",
            json!({"resourceType": "Observation", "status": "final",
                   "code": {"coding": [{"system": "http://loinc.org", "code": "8867-4"}]}}),
            version,
        )
        .await
        .expect("create");
    assert_eq!(backend.count(&tenant, Some("Patient")).await.unwrap(), 3);
    assert_eq!(
        backend.count(&tenant, Some("Observation")).await.unwrap(),
        1
    );
    assert_eq!(backend.count(&tenant, Some("Encounter")).await.unwrap(), 0);
    assert_eq!(backend.count(&tenant, None).await.unwrap(), 4);
}

#[tokio::test]
async fn cassandra_create_many_seeds_through_create() {
    let node = node_or_skip!("cassandra_create_many_seeds_through_create");
    let (backend, _cql) = setup(node).await;
    let tenant = unique_tenant("many");
    let bodies: Vec<_> = (0..20).map(|i| patient(&format!("m{i}"))).collect();
    let results = backend
        .create_many(
            &tenant,
            "Patient",
            bodies,
            crate::cassandra_node::test_fhir_version(),
        )
        .await;
    assert!(results.iter().all(Result::is_ok), "{results:?}");
    assert_eq!(backend.count(&tenant, Some("Patient")).await.unwrap(), 20);
}

#[tokio::test]
async fn cassandra_create_checks_permission_before_writing() {
    let node = node_or_skip!("cassandra_create_checks_permission_before_writing");
    let (backend, _cql) = setup(node).await;
    let writer = unique_tenant("permission");
    let reader = TenantContext::new(writer.tenant_id().clone(), TenantPermissions::read_only());
    match backend
        .create(
            &reader,
            "Patient",
            patient("ro"),
            crate::cassandra_node::test_fhir_version(),
        )
        .await
    {
        Err(StorageError::Tenant(TenantError::OperationNotPermitted { .. })) => {}
        other => panic!("expected OperationNotPermitted, got {other:?}"),
    }
    assert!(
        backend
            .read(&writer, "Patient", "ro")
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(backend.count(&writer, Some("Patient")).await.unwrap(), 0);
}

#[tokio::test]
async fn cassandra_search_parameter_code_is_not_refused_for_its_length() {
    let node = node_or_skip!("cassandra_search_parameter_code_is_not_refused_for_its_length");
    let (backend, cql) = setup(node).await;
    let tenant = unique_tenant("sp-code");
    let search_parameter = |id: &str, code: String| {
        json!({
            "resourceType": "SearchParameter",
            "id": id,
            "url": format!("http://example.org/SearchParameter/{id}"),
            "name": id,
            "status": "active",
            "description": "test",
            "code": code,
            "base": ["Patient"],
            "type": "token",
            "expression": "Patient.gender"
        })
    };
    let version = crate::cassandra_node::test_fhir_version();
    for (id, length) in [("c129", 129), ("c2000", 2_000)] {
        let code = "c".repeat(length);
        backend
            .create(
                &tenant,
                "SearchParameter",
                search_parameter(id, code.clone()),
                version,
            )
            .await
            .unwrap_or_else(|error| panic!("a {length}-byte code is stored: {error:?}"));
        let stored = backend
            .read(&tenant, "SearchParameter", id)
            .await
            .unwrap()
            .expect("the SearchParameter is stored");
        assert_eq!(stored.content()["code"], code, "{length} bytes, unchanged");
    }

    // The 2,000-byte code is the `code` parameter's value in its own index
    // row, stored as `sha256:` and the hex of its SHA-256 (ADR-aacruzgon-0079).
    let hex: String = sha2::Sha256::digest("c".repeat(2_000).as_bytes())
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    let rows = query(
        &cql,
        "SELECT id FROM token_code_index \
         WHERE tenant_id = ? AND resource_type = ? AND param = ? AND code = ?",
        vec![
            Value::from(tenant.tenant_id().as_str()),
            Value::from("SearchParameter"),
            Value::from("code"),
            Value::from(format!("sha256:{hex}")),
        ],
        Consistency::LocalQuorum,
    )
    .await;
    assert_eq!(rows.len(), 1, "the hashed code's own index row");
    assert_eq!(col::<String>(&rows[0], "id"), "c2000");
}
