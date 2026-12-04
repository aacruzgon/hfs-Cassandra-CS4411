//! Tags and security labels across an update, and `update_verbatim`
//! (HeliosSoftware/hfs#2562).
//!
//! `ResourceStorage::update`'s contract (`core/storage.rs`): the
//! `meta.tag` and `meta.security` that `current` holds are merged into the
//! new body before it is stored (`merge_update_meta`), so an update cannot
//! remove one, and [`update_verbatim`](ResourceStorage::update_verbatim)
//! stores the body as given, which is how `$meta-delete` removes one. Profiles
//! are not merged: the update's own `meta.profile` replaces them. The rule is
//! [R4 resource.html#tag-updates]'s pattern ("Merge existing and new tags /
//! Replace existing profile tags with new profile tags / Merge existing and
//! new security labels"; R4B and R5 the same), and the `tag` and `security`
//! rows of the Meta table, where "the server SHOULD preserve the labels
//! unless applicable business rules dictate otherwise" ([R4 resource.html#Meta],
//! R4B the same; R5 names "a create, update, patch, or other FHIR operation
//! that impacts meta").
//!
//! Every storage path that writes a new version of a live Cassandra resource
//! runs here: `update`, `create_or_update`'s live branch, and
//! `update_with_match`. After each, `_tag` and `_security` search answers
//! from the merged labels, beside a tagged resource no test updates and an
//! untagged one, the controls. A merge inside `create_or_update` after a lost
//! race, against the row that turn read, needs the fault seam, so it is the
//! in-crate test `merge_follows_the_row_each_turn_read` in `C/upsert.rs`.
//!
//! Each test writes under its own tenant
//! ([`unique_tenant`](crate::cassandra_node::unique_tenant),
//! ADR-aacruzgon-0020).
//!
//! [R4 resource.html#tag-updates]: https://hl7.org/fhir/R4/resource.html#tag-updates
//! [R4 resource.html#Meta]: https://hl7.org/fhir/R4/resource.html#Meta

use serde_json::{Value, json};

use helios_persistence::backends::cassandra::CassandraBackend;
use helios_persistence::core::{ResourceStorage, SearchProvider, VersionedStorage};
use helios_persistence::error::{ConcurrencyError, StorageError};
use helios_persistence::tenant::TenantContext;
use helios_persistence::types::{
    SearchParamType, SearchParameter, SearchQuery, SearchValue, StoredResource,
};

use crate::cassandra_node::{test_fhir_version, unique_tenant};

const TAGS: &str = "http://example.org/update-meta/tags";
const SEC: &str = "http://terminology.hl7.org/CodeSystem/v3-Confidentiality";
const PROFILE_OLD: &str = "http://example.org/update-meta/StructureDefinition/old";
const PROFILE_NEW: &str = "http://example.org/update-meta/StructureDefinition/new";

/// The Cassandra backend on the test node, or a skip (`return`) when there is
/// no node.
macro_rules! cassandra_backend {
    ($test:literal) => {{
        match crate::cassandra_node::node().await {
            Some(node) => crate::backend_skeleton::backend(node).await,
            None => {
                eprintln!(
                    "Skipping {} ({} unset and no Docker)",
                    $test,
                    crate::cassandra_node::URL_VAR
                );
                return;
            }
        }
    }};
}

fn tag(code: &str) -> Value {
    json!({"system": TAGS, "code": code})
}

fn label(code: &str) -> Value {
    json!({"system": SEC, "code": code})
}

fn patient(id: &str, meta: Option<Value>) -> Value {
    let mut body = json!({"resourceType": "Patient", "id": id, "name": [{"family": id}]});
    if let Some(meta) = meta {
        body["meta"] = meta;
    }
    body
}

/// Tag `t1`, security label `R` and the old profile: what each resource
/// starts with.
fn labelled() -> Value {
    json!({"tag": [tag("t1")], "security": [label("R")], "profile": [PROFILE_OLD]})
}

/// The `code`s of a `meta` list, in order; empty when the list is absent.
fn codes(list: &Value) -> Vec<String> {
    list.as_array()
        .map(|codings| {
            codings
                .iter()
                .map(|c| c["code"].as_str().unwrap_or("-").to_string())
                .collect()
        })
        .unwrap_or_default()
}

/// `(tags, security labels, profiles)` of a stored resource.
fn labels_of(stored: &StoredResource) -> (Vec<String>, Vec<String>, Value) {
    let meta = &stored.content()["meta"];
    (
        codes(&meta["tag"]),
        codes(&meta["security"]),
        meta["profile"].clone(),
    )
}

async fn create(backend: &CassandraBackend, tenant: &TenantContext, body: Value) -> StoredResource {
    backend
        .create(tenant, "Patient", body, test_fhir_version())
        .await
        .expect("create")
}

async fn read(backend: &CassandraBackend, tenant: &TenantContext, id: &str) -> StoredResource {
    backend
        .read(tenant, "Patient", id)
        .await
        .expect("read")
        .expect("a live Patient")
}

/// The ids `Patient?<param>=<system>|<code>` finds, sorted, duplicates kept.
async fn found(
    backend: &CassandraBackend,
    tenant: &TenantContext,
    param: &str,
    system: &str,
    code: &str,
) -> Vec<String> {
    let query = SearchQuery::new("Patient")
        .with_parameter(SearchParameter {
            name: param.to_string(),
            param_type: SearchParamType::Token,
            modifier: None,
            values: vec![SearchValue::eq(format!("{system}|{code}"))],
            ..Default::default()
        })
        .with_count(100);
    let result = backend
        .search(tenant, &query)
        .await
        .unwrap_or_else(|e| panic!("{param}={system}|{code}: {e}"));
    let mut ids: Vec<String> = result
        .resources
        .items
        .iter()
        .map(|r| r.id().to_string())
        .collect();
    ids.sort_unstable();
    ids
}

/// The control resources: `ctl`, labelled and never updated, and
/// `bystander`, with no labels.
async fn controls(backend: &CassandraBackend, tenant: &TenantContext) {
    create(backend, tenant, patient("ctl", Some(labelled()))).await;
    create(backend, tenant, patient("bystander", None)).await;
}

/// An update whose body has no `meta` keeps the current version's tags and
/// security labels, on each path, and drops its profile (replaced by none).
/// The version it replaced is unchanged, and `_tag` and `_security` still
/// find all three, the control too, and not the bystander.
#[tokio::test]
async fn cassandra_update_without_labels_keeps_them() {
    let backend = cassandra_backend!("cassandra_update_without_labels_keeps_them");
    let tenant = unique_tenant("update-meta-keep");
    controls(&backend, &tenant).await;
    for id in ["by-update", "by-upsert", "by-match"] {
        create(&backend, &tenant, patient(id, Some(labelled()))).await;
    }

    let current = read(&backend, &tenant, "by-update").await;
    let updated = backend
        .update(&tenant, &current, patient("by-update", None))
        .await
        .expect("update");
    let (upserted, created) = backend
        .create_or_update(
            &tenant,
            "Patient",
            "by-upsert",
            patient("by-upsert", None),
            test_fhir_version(),
        )
        .await
        .expect("create_or_update");
    assert!(!created, "the live branch");
    let matched = backend
        .update_with_match(
            &tenant,
            "Patient",
            "by-match",
            "1",
            patient("by-match", None),
        )
        .await
        .expect("update_with_match");

    for (path, answer) in [
        ("update", updated),
        ("create_or_update", upserted),
        ("update_with_match", matched),
    ] {
        let id = answer.id().to_string();
        let expected = (vec!["t1".to_string()], vec!["R".to_string()], Value::Null);
        assert_eq!(answer.version_id(), "2", "{path}");
        assert_eq!(labels_of(&answer), expected, "{path}: the answer");
        assert_eq!(
            labels_of(&read(&backend, &tenant, &id).await),
            expected,
            "{path}: read"
        );
        let v1 = backend
            .vread(&tenant, "Patient", &id, "1")
            .await
            .expect("vread 1")
            .expect("version 1");
        assert_eq!(
            labels_of(&v1),
            (
                vec!["t1".to_string()],
                vec!["R".to_string()],
                json!([PROFILE_OLD])
            ),
            "{path}: version 1 is unchanged"
        );
    }

    let all = ["by-match", "by-update", "by-upsert", "ctl"];
    assert_eq!(found(&backend, &tenant, "_tag", TAGS, "t1").await, all);
    assert_eq!(found(&backend, &tenant, "_security", SEC, "R").await, all);
}

/// A body with labels of its own: they are added after the current ones, a
/// label with the same `system` and `code` replaces the stored one (its
/// `display`) and is not duplicated, and the profiles are the body's. Sending
/// the same body again changes no list. Search finds the new labels and the
/// kept ones.
#[tokio::test]
async fn cassandra_update_merges_new_labels_and_replaces_profiles() {
    let backend = cassandra_backend!("cassandra_update_merges_new_labels_and_replaces_profiles");
    let tenant = unique_tenant("update-meta-merge");
    controls(&backend, &tenant).await;
    create(&backend, &tenant, patient("p", Some(labelled()))).await;

    let mut renamed = tag("t1");
    renamed["display"] = json!("One");
    let body = patient(
        "p",
        Some(json!({
            "tag": [tag("t2"), renamed],
            "security": [label("N")],
            "profile": [PROFILE_NEW]
        })),
    );
    let current = read(&backend, &tenant, "p").await;
    let v2 = backend
        .update(&tenant, &current, body.clone())
        .await
        .expect("update");
    let expected = (
        vec!["t1".to_string(), "t2".to_string()],
        vec!["R".to_string(), "N".to_string()],
        json!([PROFILE_NEW]),
    );
    assert_eq!(labels_of(&v2), expected, "merged, profile replaced");
    assert_eq!(
        v2.content()["meta"]["tag"][0]["display"],
        "One",
        "the incoming coding replaces the stored one with its identity"
    );

    let v3 = backend
        .update(&tenant, &v2, body)
        .await
        .expect("update again");
    assert_eq!(v3.version_id(), "3");
    assert_eq!(labels_of(&v3), expected, "resending adds no duplicate");
    assert_eq!(labels_of(&read(&backend, &tenant, "p").await), expected);

    assert_eq!(
        found(&backend, &tenant, "_tag", TAGS, "t1").await,
        ["ctl", "p"]
    );
    assert_eq!(found(&backend, &tenant, "_tag", TAGS, "t2").await, ["p"]);
    assert_eq!(
        found(&backend, &tenant, "_security", SEC, "R").await,
        ["ctl", "p"]
    );
    assert_eq!(found(&backend, &tenant, "_security", SEC, "N").await, ["p"]);
}

/// `update_verbatim` stores the body as given: a tag, a security label and a
/// profile it leaves out are gone, and the index forgets them. A plain update
/// afterwards has nothing to merge back. It writes through the same
/// compare-and-swap, so a stale `current` is a version conflict.
#[tokio::test]
async fn cassandra_update_verbatim_removes_labels() {
    let backend = cassandra_backend!("cassandra_update_verbatim_removes_labels");
    let tenant = unique_tenant("update-meta-verbatim");
    controls(&backend, &tenant).await;
    let v1 = create(
        &backend,
        &tenant,
        patient(
            "p",
            Some(json!({
                "tag": [tag("t1"), tag("t2")],
                "security": [label("R")],
                "profile": [PROFILE_OLD]
            })),
        ),
    )
    .await;

    let v2 = backend
        .update_verbatim(
            &tenant,
            &v1,
            patient("p", Some(json!({"tag": [tag("t2")]}))),
        )
        .await
        .expect("update_verbatim");
    let expected = (vec!["t2".to_string()], Vec::<String>::new(), Value::Null);
    assert_eq!(v2.version_id(), "2");
    assert_eq!(labels_of(&v2), expected);
    assert_eq!(labels_of(&read(&backend, &tenant, "p").await), expected);
    assert_eq!(found(&backend, &tenant, "_tag", TAGS, "t1").await, ["ctl"]);
    assert_eq!(found(&backend, &tenant, "_tag", TAGS, "t2").await, ["p"]);
    assert_eq!(
        found(&backend, &tenant, "_security", SEC, "R").await,
        ["ctl"]
    );

    let v3 = backend
        .update(&tenant, &v2, patient("p", None))
        .await
        .expect("update");
    assert_eq!(labels_of(&v3), expected, "nothing removed comes back");

    match backend
        .update_verbatim(&tenant, &v1, patient("p", None))
        .await
    {
        Err(StorageError::Concurrency(ConcurrencyError::VersionConflict {
            expected_version,
            actual_version,
            ..
        })) => assert_eq!(
            (expected_version.as_str(), actual_version.as_str()),
            ("1", "3")
        ),
        other => panic!("a stale update_verbatim: expected a version conflict, got {other:?}"),
    }
    assert_eq!(read(&backend, &tenant, "p").await.version_id(), "3");
}
