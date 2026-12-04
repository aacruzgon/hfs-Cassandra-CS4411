//! Roadmap 6a (#130): token search's exit criterion, as copies of upstream's
//! shared suites and cases of our own. `C/search/token.rs` and its in-crate
//! tests are Anna's (#155); this file reaches token search only through
//! [`SearchProvider::search`], the split agreed on #130 (variant A).
//!
//! The rules come from [R4 search.html#token]: the four forms (`[code]`,
//! `[system]|[code]`, `|[code]`, `[system]|`), matching that is case
//! sensitive unless the context's semantics say otherwise, and the
//! [#escaping] of `|` and `$` inside a value. R4B and R5 state the same
//! rules for everything tested here; R5 changes the `string` row of the
//! token table, which ADR-aacruzgon-0093 records. Every test seeds under
//! [`test_fhir_version`] (ADR-aacruzgon-0065). The partitions each form
//! reads are `coverage.md` section 2 and walkthrough 5.2: T1
//! `token_code_index` for `code`, T2 `token_system_code_index` at the named
//! system (or `''`) and at `IMPLICIT` for `system|code` and `|code`, T3
//! `token_system_index` for `system|`.
//!
//! What runs here, and how each copy differs from upstream:
//!
//! - **[`cassandra_system_qualified_tokens_match_code_elements`]**, from
//!   `search/token_code_system_suite.rs`'s
//!   `system_qualified_tokens_match_code_elements`: its fixture, its three
//!   positive controls and 14 of its 19 rows. The five `:not` rows are left
//!   out, because Cassandra refuses every modifier with 400 (#128, row 6.1;
//!   roadmap `:516`, `:601`). Each value is narrowed by
//!   `narrow_parameter_implied_code_systems` first, as upstream does, since
//!   every entry point does that before a backend sees it.
//! - **[`cassandra_unmarked_rows_keep_their_old_behaviour`]**, from the same
//!   suite: its three rows without a modifier, not the `gender:not` one. The
//!   marker-stripping step its seeding helper asks for is written in CQL: the
//!   `gender` rows stored under `IMPLICIT` in T1 and T2 are rewritten with
//!   system `''`, which is what a row indexed before upstream #1379 holds
//!   (upstream's MongoDB and PostgreSQL tests unset the system). As upstream
//!   asserts the strip changed exactly one row, this test asserts each
//!   table's rows before and after it. The index then disagrees with the
//!   resource's `index_keys` on purpose, so the tenant is a `test-planted-`
//!   one, which the post-suite check (RV22, ADR-sam-michaels-0006 decision 7)
//!   skips by prefix (ADR-sam-michaels-0008, pull request 8).
//! - **[`cassandra_system_only_tokens_match_system_pipe`]**, from
//!   `search/token_system_only_suite.rs` (in the fork since #136,
//!   ADR-aacruzgon-0103; its ContactPoint, `:text` and Condition cases came
//!   with the 2026-11-30 upstream sync, #160, ADR-aacruzgon-0111): its
//!   fixture, its six controls and the 12 of its 25 rows Cassandra serves.
//!   Not its `:not` (lines 110-123), `:missing` (125-138, 154-160, 200-206,
//!   230-236), `:text` (208-229) and composite (449-485) rows, which
//!   Cassandra refuses (row 6.1). `ob-tag-empty`'s `"code": ""` reaches the
//!   index as ADR-aacruzgon-0091's system-only row.
//! - **[`cassandra_tag_and_security_match_only_their_carrier`]**, the token
//!   half of `search/meta_params_suite.rs`, with upstream's whole fixture:
//!   `_tag` and `_security`, a hit and a miss each, with its unfiltered
//!   control. `_source` and `_profile` are URI searches, so their half is
//!   6c's (#131); row 6.4 needs both halves.
//! - Cases of our own, each named in roadmap 6a or the design: a code under
//!   two systems comes back once ([`cassandra_a_code_under_two_systems_comes_back_once`]);
//!   ADR-aacruzgon-0093's case rule ([`cassandra_token_case_rule`]); long
//!   values mapped by `index_text`, roadmap `:616` and ADR-aacruzgon-0079
//!   ([`cassandra_long_token_values_are_hashed_and_found`]); the rows of
//!   `coverage.md` sections 2 and 5 not covered above
//!   ([`cassandra_coverage_token_rows`]); and escaped `|` and `$`
//!   ([`cassandra_escaped_separators_are_part_of_the_value`], ADR-anastasiabryz-0013).
//!
//! Every outcome is the found ids sorted, duplicates kept, so a resource
//! returned twice fails a row (upstream compares sets). Upstream polls each
//! control for Elasticsearch; Cassandra reads at `LOCAL_QUORUM`, so one read
//! is enough. No case gates on `BasicSearch`, `DateSearch` or
//! `CursorPagination` (roadmap Step 6, ADR-aacruzgon-0104).
//!
//! Not here:
//! - `system_qualified_tokens_in_chains`, chains over a reference parameter
//!   (roadmap `:516`);
//! - the REST-level test that ADR-aacruzgon-0091 asks for once Step 6
//!   serves `system|`, which needs a real `hfs`, so it belongs in
//!   `crates/hfs/tests/cassandra_milestone_a.rs` (asked on #130);
//! - a stored SearchParameter with a 2,000-byte `code` (roadmap `:616`),
//!   which `create_read.rs`'s
//!   `cassandra_search_parameter_code_is_not_refused_for_its_length` tests
//!   with its hashed index row;
//! - the AND rows of `coverage.md` section 5, which are the framework's
//!   (#128, row 6.3).
//!
//! [`parity`] pins the three upstream files, so a change there fails until
//! this copy follows it. `tests/cassandra_tests.rs` includes this file by
//! `#[path]`, so CI's `Cassandra schema (single node)` job runs it.
//!
//! [R4 search.html#token]: https://hl7.org/fhir/R4/search.html#token
//! [#escaping]: https://hl7.org/fhir/R4/search.html#escaping

use cdrs_tokio::types::IntoRustByName;
use cdrs_tokio::types::rows::Row;
use cdrs_tokio::types::value::Value as Cql;
use serde_json::{Value, json};
use sha2::Digest;

use helios_persistence::backends::cassandra::CassandraBackend;
use helios_persistence::core::SearchProvider;
use helios_persistence::error::StorageResult;
use helios_persistence::search::{IMPLICIT_TOKEN_SYSTEM, narrow_parameter_implied_code_systems};
use helios_persistence::tenant::TenantContext;
use helios_persistence::types::{SearchParamType, SearchParameter, SearchQuery, SearchValue};

use crate::cassandra_node::{
    KEYSPACE, TestSession, select_values, test_fhir_version, unique_tenant,
};
use crate::seeding::SeedingStorage;

const GENDER: &str = "http://hl7.org/fhir/administrative-gender";
const OBS_STATUS: &str = "http://hl7.org/fhir/observation-status";
const LOINC: &str = "http://loinc.org";
const SNOMED: &str = "http://snomed.info/sct";

/// Collects one line per row, so a failure reports the whole table.
#[derive(Default)]
struct Report {
    lines: Vec<String>,
    failures: usize,
}

impl Report {
    fn record(&mut self, scenario: &str, expected: &str, actual: String) {
        let ok = expected == actual;
        if !ok {
            self.failures += 1;
        }
        self.lines.push(format!(
            "{} | {scenario} | expected {expected} | actual {actual}",
            if ok { "ok  " } else { "FAIL" }
        ));
    }

    fn finish(self, what: &str) {
        assert!(
            self.failures == 0,
            "{what}: {} row(s) failed\n{}",
            self.failures,
            self.lines.join("\n")
        );
    }
}

/// The expected ids, sorted.
fn ids(expected: &[&str]) -> String {
    let mut sorted: Vec<&str> = expected.to_vec();
    sorted.sort_unstable();
    format!("{sorted:?}")
}

/// A search's outcome: the found ids sorted with duplicates kept, or the error.
fn outcome(result: StorageResult<helios_persistence::core::SearchResult>) -> String {
    match result {
        Ok(found) => {
            let mut sorted: Vec<&str> = found.resources.items.iter().map(|r| r.id()).collect();
            sorted.sort_unstable();
            format!("{sorted:?}")
        }
        Err(error) => format!("Err({error})"),
    }
}

/// One token parameter; a comma in `value` makes an OR list, as the REST
/// layer splits it (#combining).
fn token(resource_type: &str, param: &str, value: &str) -> SearchQuery {
    SearchQuery::new(resource_type)
        .with_parameter(SearchParameter {
            name: param.to_string(),
            param_type: SearchParamType::Token,
            modifier: None,
            values: value.split(',').map(SearchValue::eq).collect(),
            ..Default::default()
        })
        .with_count(100)
}

/// [`token`] with one value, never split: for a value that holds a comma.
fn token_one(resource_type: &str, param: &str, value: &str) -> SearchQuery {
    SearchQuery::new(resource_type)
        .with_parameter(SearchParameter {
            name: param.to_string(),
            param_type: SearchParamType::Token,
            modifier: None,
            values: vec![SearchValue::eq(value)],
            ..Default::default()
        })
        .with_count(100)
}

/// Seeds `(resource type, body)` pairs under `tenant`.
async fn seed(backend: &CassandraBackend, tenant: &TenantContext, resources: Vec<(&str, Value)>) {
    let version = test_fhir_version();
    for (resource_type, resource) in resources {
        let id = resource["id"].as_str().unwrap_or_default().to_string();
        backend
            .seed_create(tenant, resource_type, resource, version)
            .await
            .unwrap_or_else(|e| panic!("create {resource_type}/{id} failed: {e}"));
    }
}

/// Runs `(scenario, query, expected ids)` rows into one report.
async fn run_rows(
    backend: &CassandraBackend,
    tenant: &TenantContext,
    what: &str,
    rows: Vec<(String, SearchQuery, &[&str])>,
) {
    let mut report = Report::default();
    for (scenario, query, expected) in &rows {
        report.record(
            scenario,
            &ids(expected),
            outcome(backend.search(tenant, query).await),
        );
    }
    report.finish(what);
}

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

/// A non-null column, typed.
fn col<T>(row: &Row, name: &str) -> T
where
    Row: IntoRustByName<T>,
{
    IntoRustByName::<T>::get_r_by_name(row, name).unwrap_or_else(|e| panic!("{name}: {e}"))
}

/// `index_text`'s mapped form of a value (ADR-aacruzgon-0079): `sha256:` and
/// the lowercase hex SHA-256 of its UTF-8 bytes.
fn digest(value: &str) -> String {
    let hex: String = sha2::Sha256::digest(value.as_bytes())
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    format!("sha256:{hex}")
}

/// Upstream's `cases()` without its five `:not` rows (`token_code_system_suite.rs`
/// lines 108-114, 124-130, 143-149, 181-187, 205-211), in its order.
fn code_system_cases() -> Vec<(&'static str, &'static str, String, &'static [&'static str])> {
    vec![
        // `code` element, Patient.gender.
        ("Patient", "gender", "female".into(), &["pt-f"]),
        ("Patient", "gender", format!("{GENDER}|female"), &["pt-f"]),
        // A `code` element has no system property, so `|code` keeps matching.
        ("Patient", "gender", "|female".into(), &["pt-f"]),
        // Another system than the one implied by the element's required
        // binding is another code (#1395).
        (
            "Patient",
            "gender",
            "http://wrong.example|female".into(),
            &[],
        ),
        // ...which drops out of an OR-list.
        (
            "Patient",
            "gender",
            format!("http://wrong.example|male,{GENDER}|female"),
            &["pt-f"],
        ),
        (
            "Patient",
            "gender",
            format!("{GENDER}|male,{GENDER}|other"),
            &["pt-m"],
        ),
        // `system|` names every code OF a system. The index cannot tell which
        // system a `code` element draws from, so this stays a non-match.
        ("Patient", "gender", format!("{GENDER}|"), &[]),
        // `code` element, Observation.status.
        (
            "Observation",
            "status",
            format!("{OBS_STATUS}|final"),
            &["ob-loinc", "ob-nosys"],
        ),
        ("Observation", "status", format!("{GENDER}|final"), &[]),
        // CodeableConcept element, Observation.code: real systems are still
        // compared exactly.
        (
            "Observation",
            "code",
            "1234-5".into(),
            &["ob-loinc", "ob-nosys"],
        ),
        // NEGATIVE CONTROL: not `ob-nosys`, whose Coding has no system.
        (
            "Observation",
            "code",
            format!("{LOINC}|1234-5"),
            &["ob-loinc"],
        ),
        (
            "Observation",
            "code",
            "http://wrong.example|1234-5".into(),
            &[],
        ),
        (
            "Observation",
            "code",
            format!("{LOINC}|"),
            &["ob-loinc", "ob-prelim"],
        ),
        // `|code` on an element that does carry systems means "has no
        // system", on every backend (#1388): not `ob-loinc`.
        ("Observation", "code", "|1234-5".into(), &["ob-nosys"]),
    ]
}

/// `token_code_system_suite::system_qualified_tokens_match_code_elements`
/// without its `:not` rows. A `code` element carries no system of its own
/// (#token's table: for a `code`, the system is defined by its value set),
/// so its rows are stored under `IMPLICIT`, which `system|code` reads
/// whatever system is named once narrowing has passed it (`coverage.md`
/// section 2, "`system|code` on a code element").
#[tokio::test]
async fn cassandra_system_qualified_tokens_match_code_elements() {
    let Some(backend) =
        backend_or_skip("cassandra_system_qualified_tokens_match_code_elements").await
    else {
        return;
    };
    let tenant = unique_tenant("token-code-system");
    seed(
        &backend,
        &tenant,
        vec![
            ("Patient", json!({"id": "pt-f", "gender": "female"})),
            ("Patient", json!({"id": "pt-m", "gender": "male"})),
            ("Patient", json!({"id": "pt-none", "active": true})),
            (
                "Observation",
                json!({
                    "id": "ob-loinc",
                    "status": "final",
                    "code": {"coding": [{"system": LOINC, "code": "1234-5"}]},
                }),
            ),
            (
                "Observation",
                json!({
                    "id": "ob-nosys",
                    "status": "final",
                    "code": {"coding": [{"code": "1234-5"}]},
                }),
            ),
            (
                "Observation",
                json!({
                    "id": "ob-prelim",
                    "status": "preliminary",
                    "code": {"coding": [{"system": LOINC, "code": "9999-9"}]},
                }),
            ),
        ],
    )
    .await;

    // Upstream's positive controls: a failure here means the parameter did
    // not index, not that a row below is wrong.
    for (resource_type, param, value, expected) in [
        ("Patient", "gender", "female", &["pt-f"][..]),
        ("Observation", "status", "preliminary", &["ob-prelim"][..]),
        ("Observation", "code", "9999-9", &["ob-prelim"][..]),
    ] {
        assert_eq!(
            outcome(
                backend
                    .search(&tenant, &token(resource_type, param, value))
                    .await
            ),
            ids(expected),
            "positive control {resource_type}?{param}={value}"
        );
    }

    let mut report = Report::default();
    for (resource_type, param, value, expected) in code_system_cases() {
        let mut query = token(resource_type, param, &value);
        // What every entry point does to a parameter before a backend sees it.
        narrow_parameter_implied_code_systems(
            &backend.search_param_registry(&tenant).read(),
            resource_type,
            &mut query.parameters[0],
        );
        report.record(
            &format!("{resource_type}?{param}={value}"),
            &ids(expected),
            outcome(backend.search(&tenant, &query).await),
        );
    }
    report.finish("system|code on code elements");
}

/// pt-old's `gender` rows in T1 and T2 as `(system, last_updated ms,
/// version_id)`, read at `LOCAL_QUORUM`.
async fn gender_rows(
    session: &TestSession,
    tenant_id: &str,
) -> (Vec<(String, i64, i32)>, Vec<(String, i64, i32)>) {
    let t1 = select_values(
        session,
        &format!(
            "SELECT system, toUnixTimestamp(last_updated) AS lu_ms, version_id \
             FROM {KEYSPACE}.token_code_index \
             WHERE tenant_id = ? AND resource_type = 'Patient' AND param = 'gender' \
             AND code = 'female'"
        ),
        vec![Cql::from(tenant_id)],
    )
    .await
    .expect("read T1");
    let mut t2 = Vec::new();
    for system in [IMPLICIT_TOKEN_SYSTEM, ""] {
        let rows = select_values(
            session,
            &format!(
                "SELECT toUnixTimestamp(last_updated) AS lu_ms, version_id \
                 FROM {KEYSPACE}.token_system_code_index \
                 WHERE tenant_id = ? AND resource_type = 'Patient' AND param = 'gender' \
                 AND system = ? AND code = 'female'"
            ),
            vec![Cql::from(tenant_id), Cql::from(system)],
        )
        .await
        .expect("read T2");
        t2.extend(rows.iter().map(|row| {
            (
                system.to_string(),
                col(row, "lu_ms"),
                col(row, "version_id"),
            )
        }));
    }
    let t1 = t1
        .iter()
        .map(|row| {
            (
                col(row, "system"),
                col(row, "lu_ms"),
                col(row, "version_id"),
            )
        })
        .collect();
    (t1, t2)
}

/// `token_code_system_suite::unmarked_rows_keep_their_old_behaviour` without
/// its `:not` row. A row without the marker cannot be told from a
/// system-less Coding, so it never over-matches: `code` and `|code` still
/// find it, `system|code` no longer does.
#[tokio::test]
async fn cassandra_unmarked_rows_keep_their_old_behaviour() {
    let Some(node) = crate::cassandra_node::node().await else {
        eprintln!(
            "Skipping cassandra_unmarked_rows_keep_their_old_behaviour ({} unset and no Docker)",
            crate::cassandra_node::URL_VAR
        );
        return;
    };
    let backend = crate::backend_skeleton::backend(node).await;
    // Planted: the CQL below makes the index disagree with `index_keys`.
    let tenant = unique_tenant("planted-token-unmarked");
    seed(
        &backend,
        &tenant,
        vec![("Patient", json!({"id": "pt-old", "gender": "female"}))],
    )
    .await;
    // Indexed as today: the qualified form matches (upstream's
    // `seed_for_unmarked_rows`).
    assert_eq!(
        outcome(
            backend
                .search(
                    &tenant,
                    &token("Patient", "gender", &format!("{GENDER}|female"))
                )
                .await
        ),
        ids(&["pt-old"]),
        "marked row matches system|code"
    );

    // Before the strip: one row in T1 and one in T2, both under `IMPLICIT`.
    let session = node.session().await;
    let tenant_id = tenant.tenant_id().as_str();
    let (t1, t2) = gender_rows(&session, tenant_id).await;
    assert_eq!(t1.len(), 1, "one T1 gender row for pt-old: {t1:?}");
    let (_, last_updated, version_id) = t1[0].clone();
    let marked = vec![(IMPLICIT_TOKEN_SYSTEM.to_string(), last_updated, version_id)];
    assert_eq!(t1, marked, "T1's row is under IMPLICIT");
    assert_eq!(t2, marked, "T2's row is under IMPLICIT");

    // The marker strip, in CQL: each row moves to system `''`, at the same
    // `last_updated`, `id` and version, so no tag check sees it as stale.
    let key = |system: &str| {
        vec![
            Cql::from(tenant_id),
            Cql::from(system),
            Cql::from(last_updated),
        ]
    };
    for (statement, values) in [
        (
            format!(
                "DELETE FROM {KEYSPACE}.token_code_index WHERE tenant_id = ? \
                 AND resource_type = 'Patient' AND param = 'gender' AND code = 'female' \
                 AND system = ? AND last_updated = ? AND id = 'pt-old'"
            ),
            key(IMPLICIT_TOKEN_SYSTEM),
        ),
        (
            format!(
                "INSERT INTO {KEYSPACE}.token_code_index \
                 (tenant_id, resource_type, param, code, system, last_updated, id, version_id) \
                 VALUES (?, 'Patient', 'gender', 'female', ?, ?, 'pt-old', {version_id})"
            ),
            key(""),
        ),
        (
            format!(
                "DELETE FROM {KEYSPACE}.token_system_code_index WHERE tenant_id = ? \
                 AND resource_type = 'Patient' AND param = 'gender' AND system = ? \
                 AND code = 'female' AND last_updated = ? AND id = 'pt-old'"
            ),
            key(IMPLICIT_TOKEN_SYSTEM),
        ),
        (
            format!(
                "INSERT INTO {KEYSPACE}.token_system_code_index \
                 (tenant_id, resource_type, param, system, code, last_updated, id, version_id) \
                 VALUES (?, 'Patient', 'gender', ?, 'female', ?, 'pt-old', {version_id})"
            ),
            key(""),
        ),
    ] {
        select_values(&session, &statement, values)
            .await
            .unwrap_or_else(|e| panic!("strip the marker: {e}"));
    }
    // After it: exactly one row in each table, under `''`.
    let unmarked = vec![(String::new(), last_updated, version_id)];
    assert_eq!(
        gender_rows(&session, tenant_id).await,
        (unmarked.clone(), unmarked),
        "the strip moved exactly one row in each table"
    );

    run_rows(
        &backend,
        &tenant,
        "unmarked rows",
        vec![
            // Positive control: the row is still there.
            (
                "gender=female".into(),
                token("Patient", "gender", "female"),
                &["pt-old"],
            ),
            (
                "gender=|female".into(),
                token("Patient", "gender", "|female"),
                &["pt-old"],
            ),
            (
                format!("gender={GENDER}|female"),
                token("Patient", "gender", &format!("{GENDER}|female")),
                &[],
            ),
        ],
    )
    .await;
}

/// `token_system_only_suite::system_only_tokens_match_system_pipe`, the rows
/// Cassandra serves: `[system]|` is "any element where the value of [system]
/// matches the system property of the Identifier or Coding" (#token, R4,
/// R4B and R5), and `Identifier.value` and `Coding.code` are optional.
#[tokio::test]
async fn cassandra_system_only_tokens_match_system_pipe() {
    const MRN: &str = "http://hospital.example/mrn";
    const OTHER: &str = "http://other.example/id";
    const TAGS: &str = "http://example.org/tags";
    const COMPOSITE: &str = "http://composite.example";

    let Some(backend) = backend_or_skip("cassandra_system_only_tokens_match_system_pipe").await
    else {
        return;
    };
    let tenant = unique_tenant("token-system-only");
    let tagged =
        |id: &str, tag: Value| json!({"id": id, "status": "final", "meta": {"tag": [tag]}});
    let quantified = |id: &str, coding: Value| {
        json!({
            "id": id,
            "status": "final",
            "code": {"coding": [coding]},
            "valueQuantity": {
                "value": 6,
                "unit": "mg",
                "system": "http://unitsofmeasure.org",
                "code": "mg"
            },
        })
    };
    // Upstream's whole fixture, the composite pair included as decoys.
    seed(
        &backend,
        &tenant,
        vec![
            (
                "Patient",
                json!({"id": "pt-sysonly", "identifier": [{"system": MRN}]}),
            ),
            (
                "Patient",
                json!({"id": "pt-sysvalue", "identifier": [{"system": MRN, "value": "123"}]}),
            ),
            (
                "Patient",
                json!({"id": "pt-other", "identifier": [{"system": OTHER, "value": "123"}]}),
            ),
            ("Patient", json!({"id": "pt-none", "active": true})),
            (
                "Observation",
                json!({
                    "id": "ob-sysonly",
                    "status": "final",
                    "code": {"coding": [{"system": LOINC}]},
                }),
            ),
            (
                "Observation",
                json!({
                    "id": "ob-coded",
                    "status": "final",
                    "code": {"coding": [{"system": LOINC, "code": "1234-5"}]},
                }),
            ),
            (
                "Observation",
                tagged("ob-tag-sysonly", json!({"system": TAGS})),
            ),
            (
                "Observation",
                tagged("ob-tag-empty", json!({"system": TAGS, "code": ""})),
            ),
            (
                "Observation",
                tagged("ob-tag-coded", json!({"system": TAGS, "code": "t1"})),
            ),
            (
                "Observation",
                quantified("ob-cq-sysonly", json!({"system": COMPOSITE})),
            ),
            (
                "Observation",
                quantified("ob-cq-coded", json!({"system": COMPOSITE, "code": "c1"})),
            ),
            (
                "Practitioner",
                json!({
                    "id": "pr-phone",
                    "telecom": [{"system": "phone", "value": "555-0100"}],
                    "identifier": [{
                        "type": {
                            "coding": [{
                                "system": "http://terminology.hl7.org/CodeSystem/v2-0203",
                                "code": "MR"
                            }],
                            "text": "Medical record number"
                        },
                        "system": MRN,
                        "value": "77"
                    }],
                }),
            ),
            (
                "Practitioner",
                json!({"id": "pr-phone-empty", "telecom": [{"system": "phone"}]}),
            ),
            (
                "Practitioner",
                json!({
                    "id": "pr-typed-sysonly",
                    "identifier": [{"type": {"text": "Employee badge"}, "system": OTHER}],
                }),
            ),
            (
                "Condition",
                json!({"id": "cd-display", "code": {"coding": [{"display": "Heart murmur"}]}}),
            ),
            (
                "Condition",
                json!({"id": "cd-coded", "code": {"coding": [{"system": LOINC, "code": "c-coded"}]}}),
            ),
        ],
    )
    .await;

    // Upstream's positive controls.
    let tag_control = format!("{TAGS}|t1");
    for (resource_type, param, value, expected) in [
        (
            "Patient",
            "identifier",
            "123",
            &["pt-other", "pt-sysvalue"][..],
        ),
        ("Observation", "code", "1234-5", &["ob-coded"][..]),
        ("Observation", "code", "c1", &["ob-cq-coded"][..]),
        ("Practitioner", "identifier", "77", &["pr-phone"][..]),
        ("Condition", "code", "c-coded", &["cd-coded"][..]),
        (
            "Observation",
            "_tag",
            tag_control.as_str(),
            &["ob-tag-coded"][..],
        ),
    ] {
        assert_eq!(
            outcome(
                backend
                    .search(&tenant, &token_one(resource_type, param, value))
                    .await
            ),
            ids(expected),
            "positive control {resource_type}?{param}={value}"
        );
    }

    // Upstream's `cases()` without its `:not` (lines 110-123), `:missing`
    // (125-138, 154-160, 200-206, 230-236) and `:text` (208-229) rows, in its
    // order; its composite rows (449-485) are left out too.
    let rows: Vec<(&str, &str, String, &[&str])> = vec![
        // Identifier.
        (
            "Patient",
            "identifier",
            format!("{MRN}|"),
            &["pt-sysonly", "pt-sysvalue"],
        ),
        (
            "Patient",
            "identifier",
            format!("{MRN}|123"),
            &["pt-sysvalue"],
        ),
        (
            "Patient",
            "identifier",
            "123".into(),
            &["pt-other", "pt-sysvalue"],
        ),
        ("Patient", "identifier", format!("{OTHER}|"), &["pt-other"]),
        // `|code` means "no system": the system-only row has a system.
        ("Patient", "identifier", "|123".into(), &[]),
        // Coding inside a CodeableConcept.
        (
            "Observation",
            "code",
            format!("{LOINC}|"),
            &["ob-coded", "ob-sysonly"],
        ),
        (
            "Observation",
            "code",
            format!("{LOINC}|1234-5"),
            &["ob-coded"],
        ),
        // A bare Coding, `meta.tag`.
        (
            "Observation",
            "_tag",
            format!("{TAGS}|"),
            &["ob-tag-coded", "ob-tag-empty", "ob-tag-sysonly"],
        ),
        (
            "Observation",
            "_tag",
            format!("{TAGS}|t1"),
            &["ob-tag-coded"],
        ),
        // A ContactPoint: the `[system]|` portion is not used, so it is
        // matched by its value whatever system the search names, and never by
        // `phone|` alone. One with no value has nothing to match.
        ("Practitioner", "telecom", "555-0100".into(), &["pr-phone"]),
        (
            "Practitioner",
            "telecom",
            "phone|555-0100".into(),
            &["pr-phone"],
        ),
        ("Practitioner", "telecom", "phone|".into(), &[]),
    ];
    run_rows(
        &backend,
        &tenant,
        "system| on system-only values",
        rows.into_iter()
            .map(|(resource_type, param, value, expected)| {
                (
                    format!("{resource_type}?{param}={value}"),
                    token_one(resource_type, param, &value),
                    expected,
                )
            })
            .collect(),
    )
    .await;
}

/// The token half of `meta_params_suite::meta_parameters_match_only_their_carrier`:
/// `_tag` and `_security` match the resource carrying the value, and only it,
/// so a dropped filter (which reads as "everything matched") fails too.
#[tokio::test]
async fn cassandra_tag_and_security_match_only_their_carrier() {
    const SOURCE: &str = "http://example.org/meta-suite/src";
    const PROFILE: &str = "http://example.org/meta-suite/StructureDefinition/tagged";
    const TAG_SYSTEM: &str = "http://example.org/meta-suite/tags";
    const SECURITY_SYSTEM: &str = "http://example.org/meta-suite/labels";

    let Some(backend) =
        backend_or_skip("cassandra_tag_and_security_match_only_their_carrier").await
    else {
        return;
    };
    let tenant = unique_tenant("token-meta-params");
    // Upstream's carrier and bystander, unchanged; `_source` and `_profile`
    // are searched by 6c's half (#131).
    seed(
        &backend,
        &tenant,
        vec![
            (
                "Patient",
                json!({
                    "id": "meta-carrier",
                    "meta": {
                        "source": SOURCE,
                        "profile": [PROFILE],
                        "tag": [{"system": TAG_SYSTEM, "code": "carried"}],
                        "security": [{"system": SECURITY_SYSTEM, "code": "R"}]
                    },
                    "name": [{"family": "Carrier"}]
                }),
            ),
            (
                "Patient",
                json!({"id": "meta-bystander", "name": [{"family": "Bystander"}]}),
            ),
        ],
    )
    .await;
    // Upstream's positive control: both are there before any filter.
    assert_eq!(
        outcome(
            backend
                .search(&tenant, &SearchQuery::new("Patient").with_count(100))
                .await
        ),
        ids(&["meta-bystander", "meta-carrier"]),
        "both seeded Patients should be present before filtering"
    );
    let mut rows = Vec::new();
    for (param, hit, miss) in [
        (
            "_tag",
            format!("{TAG_SYSTEM}|carried"),
            format!("{TAG_SYSTEM}|absent"),
        ),
        (
            "_security",
            format!("{SECURITY_SYSTEM}|R"),
            format!("{SECURITY_SYSTEM}|V"),
        ),
    ] {
        rows.push((
            format!("{param}={hit}"),
            token_one("Patient", param, &hit),
            &["meta-carrier"][..],
        ));
        rows.push((
            format!("{param}={miss}"),
            token_one("Patient", param, &miss),
            &[][..],
        ));
    }
    run_rows(&backend, &tenant, "_tag and _security", rows).await;
}

/// Roadmap 6a: "a token search for a code present under two systems returns
/// each resource once". T1's clustering key holds `system`, so the two
/// codings are two rows of one partition (`cassandra-discussion.md`,
/// "Clustering keys keep distinct values apart"), collapsed on
/// `(last_updated, id)` (walkthrough 5.1, step 3).
#[tokio::test]
async fn cassandra_a_code_under_two_systems_comes_back_once() {
    let Some(backend) = backend_or_skip("cassandra_a_code_under_two_systems_comes_back_once").await
    else {
        return;
    };
    let tenant = unique_tenant("token-two-systems");
    seed(
        &backend,
        &tenant,
        vec![
            (
                "Observation",
                json!({
                    "id": "ob-both",
                    "status": "final",
                    "code": {"coding": [
                        {"system": LOINC, "code": "8867-4"},
                        {"system": SNOMED, "code": "8867-4"},
                        {"system": LOINC, "code": "8310-5"},
                    ]},
                }),
            ),
            (
                "Observation",
                json!({
                    "id": "ob-one",
                    "status": "final",
                    "code": {"coding": [{"system": LOINC, "code": "8867-4"}]},
                }),
            ),
        ],
    )
    .await;
    run_rows(
        &backend,
        &tenant,
        "a code under two systems",
        vec![
            (
                "code=8867-4".into(),
                token("Observation", "code", "8867-4"),
                &["ob-both", "ob-one"],
            ),
            (
                "code=8867-4,8310-5".into(),
                token("Observation", "code", "8867-4,8310-5"),
                &["ob-both", "ob-one"],
            ),
            (
                format!("code={LOINC}|8867-4,{SNOMED}|8867-4"),
                token(
                    "Observation",
                    "code",
                    &format!("{LOINC}|8867-4,{SNOMED}|8867-4"),
                ),
                &["ob-both", "ob-one"],
            ),
        ],
    )
    .await;
}

/// ADR-aacruzgon-0093 and `coverage.md` section 2's case rows. #token:
/// "Match is case sensitive unless the underlying semantics for the context
/// indicate that the token should be interpreted case-insensitively", and
/// "If the underlying data type is string then the search is not case
/// sensitive". `gender` follows the first (a code system with a case rule).
/// The others are exact too: `lot-number` (`Medication.batch.lotNumber`, or
/// `Medication.instance.lotNumber` in R6, a `string`), an Identifier, a
/// Coding of a system not known to be case-sensitive, and a ContactPoint
/// (left to the server). For `lot-number` and the Coding that is the
/// documented deviation, as on every Helios backend; for the Identifier it is
/// the spec's default: `Identifier.value` "is to be treated as case
/// sensitive unless knowledge of the Identifier.system allows the processer
/// to be confident that non-case-sensitive processing is safe"
/// (datatypes.html#Identifier, R4, R4B and R5; ADR-aacruzgon-0110).
#[tokio::test]
async fn cassandra_token_case_rule() {
    let Some(backend) = backend_or_skip("cassandra_token_case_rule").await else {
        return;
    };
    let tenant = unique_tenant("token-case");
    let lot_element = if test_fhir_version().as_str() == "R6" {
        "instance"
    } else {
        "batch"
    };
    seed(
        &backend,
        &tenant,
        vec![
            (
                "Patient",
                json!({
                    "id": "pt-case",
                    "gender": "female",
                    "identifier": [{"system": "http://example.org/ids", "value": "Ab1"}],
                    "telecom": [{"system": "email", "value": "A@example.org"}],
                }),
            ),
            (
                "Medication",
                // `lot-number` is `Medication.batch.lotNumber` in R4, R4B and
                // R5, and `Medication.instance.lotNumber` in R6, which renames
                // the element (`data/search-parameters-r6.json`).
                json!({"id": "med-lot", lot_element: {"lotNumber": "AB12c"}}),
            ),
            (
                "Observation",
                json!({
                    "id": "ob-case",
                    "status": "final",
                    "code": {"coding": [{"system": "http://example.org/no-case-rule", "code": "Abc"}]},
                }),
            ),
        ],
    )
    .await;
    run_rows(
        &backend,
        &tenant,
        "the token case rule",
        vec![
            (
                "gender=female (control)".into(),
                token("Patient", "gender", "female"),
                &["pt-case"],
            ),
            (
                "gender=Female".into(),
                token("Patient", "gender", "Female"),
                &[],
            ),
            (
                "lot-number=AB12c (control)".into(),
                token("Medication", "lot-number", "AB12c"),
                &["med-lot"],
            ),
            (
                "lot-number=ab12C (documented deviation)".into(),
                token("Medication", "lot-number", "ab12C"),
                &[],
            ),
            (
                "identifier=Ab1 (control)".into(),
                token("Patient", "identifier", "Ab1"),
                &["pt-case"],
            ),
            (
                "identifier=ab1 (exact, the Identifier default)".into(),
                token("Patient", "identifier", "ab1"),
                &[],
            ),
            (
                "code=Abc (control)".into(),
                token("Observation", "code", "Abc"),
                &["ob-case"],
            ),
            (
                "code=abc, a system with no known case rule (documented deviation)".into(),
                token("Observation", "code", "abc"),
                &[],
            ),
            (
                "email=A@example.org (control)".into(),
                token("Patient", "email", "A@example.org"),
                &["pt-case"],
            ),
            (
                "email=a@example.org (ContactPoint, exact)".into(),
                token("Patient", "email", "a@example.org"),
                &[],
            ),
        ],
    )
    .await;
}

/// Roadmap `:616` and ADR-aacruzgon-0079 (`cassandra-discussion.md`, "Long
/// values are hashed, not refused"): a `system` or `code` over 1,024 bytes,
/// or one that starts with `sha256:`, is stored as its `sha256:` digest, the
/// query value is mapped the same way once, and nothing is refused for its
/// length. The stored row is read back by CQL, since a 3,000-byte key would
/// also match unmapped; the collision row is the reason a value starting
/// with `sha256:` is mapped too (`cassandra-discussion.md:238`).
#[tokio::test]
async fn cassandra_long_token_values_are_hashed_and_found() {
    const SYSTEM: &str = "http://example.org/long-ids";
    let Some(node) = crate::cassandra_node::node().await else {
        eprintln!(
            "Skipping cassandra_long_token_values_are_hashed_and_found ({} unset and no Docker)",
            crate::cassandra_node::URL_VAR
        );
        return;
    };
    let backend = crate::backend_skeleton::backend(node).await;
    let tenant = unique_tenant("token-long");
    let long_value = "v".repeat(3_000);
    // A stored value that is literally the long value's digest: mapped
    // again, so it never shares a key with the long value.
    let collision = digest(&long_value);
    let long_system = format!("http://example.org/{}", "s".repeat(1_500));
    seed(
        &backend,
        &tenant,
        vec![
            (
                "Patient",
                json!({"id": "pt-long", "identifier": [{"system": SYSTEM, "value": long_value}]}),
            ),
            (
                "Patient",
                json!({"id": "pt-collision", "identifier": [{"system": SYSTEM, "value": collision}]}),
            ),
            (
                "Patient",
                json!({"id": "pt-long-system", "identifier": [{"system": long_system, "value": "w"}]}),
            ),
            (
                "Patient",
                json!({"id": "pt-short", "identifier": [{"system": SYSTEM, "value": "v"}]}),
            ),
        ],
    )
    .await;

    // The stored keys: T1 holds the long value as its digest, and the
    // digest-like value as the digest of the digest.
    let session = node.session().await;
    let tenant_id = tenant.tenant_id().as_str();
    for (id, stored) in [
        ("pt-long", digest(&long_value)),
        ("pt-collision", digest(&collision)),
    ] {
        let rows = select_values(
            &session,
            &format!(
                "SELECT id FROM {KEYSPACE}.token_code_index WHERE tenant_id = ? \
                 AND resource_type = 'Patient' AND param = 'identifier' AND code = ?"
            ),
            vec![Cql::from(tenant_id), Cql::from(stored.as_str())],
        )
        .await
        .expect("read T1");
        let found: Vec<String> = rows.iter().map(|row| col(row, "id")).collect();
        assert_eq!(found, [id], "{id}'s identifier is stored as {stored}");
    }

    run_rows(
        &backend,
        &tenant,
        "long token values",
        vec![
            (
                "identifier=<3,000 bytes>".into(),
                token_one("Patient", "identifier", &long_value),
                &["pt-long"],
            ),
            (
                "identifier=<system>|<3,000 bytes>".into(),
                token_one("Patient", "identifier", &format!("{SYSTEM}|{long_value}")),
                &["pt-long"],
            ),
            (
                "identifier=<the long value's digest>".into(),
                token_one("Patient", "identifier", &collision),
                &["pt-collision"],
            ),
            (
                "identifier=<1,519-byte system>|w".into(),
                token_one("Patient", "identifier", &format!("{long_system}|w")),
                &["pt-long-system"],
            ),
            (
                "identifier=<1,519-byte system>|".into(),
                token_one("Patient", "identifier", &format!("{long_system}|")),
                &["pt-long-system"],
            ),
            (
                "identifier=v (control)".into(),
                token_one("Patient", "identifier", "v"),
                &["pt-short"],
            ),
        ],
    )
    .await;
}

/// The token rows of `coverage.md` sections 2 and 5 that the tests above do
/// not cover: boolean and ContactPoint (#token's table), the pipe on them,
/// which the spec says clients SHALL NOT send (C4): a ContactPoint is
/// indexed by its value alone, so "the URI portion is not used" (#token,
/// R4 and R4B) and any system, or none, matches it by value, while `system|` alone
/// finds nothing (upstream's rule since the 2026-11-30 sync, #160,
/// ADR-aacruzgon-0111), `|code` on an Identifier
/// with no system (the `''` partition), and OR within a parameter
/// (#combining: a comma list is OR, each resource once).
#[tokio::test]
async fn cassandra_coverage_token_rows() {
    let Some(backend) = backend_or_skip("cassandra_coverage_token_rows").await else {
        return;
    };
    let tenant = unique_tenant("token-coverage");
    seed(
        &backend,
        &tenant,
        vec![
            (
                "Patient",
                json!({
                    "id": "pt-a",
                    "active": true,
                    "telecom": [
                        {"system": "phone", "value": "555-0100"},
                        {"system": "email", "value": "a@example.org"},
                    ],
                }),
            ),
            (
                "Patient",
                json!({
                    "id": "pt-b",
                    "active": false,
                    "telecom": [{"system": "phone", "value": "555-0199"}],
                }),
            ),
            (
                "Patient",
                json!({"id": "pt-nosys", "identifier": [{"value": "456"}]}),
            ),
            (
                "Patient",
                json!({"id": "pt-sys", "identifier": [{"system": "http://example.org/ids", "value": "456"}]}),
            ),
            (
                "Observation",
                json!({
                    "id": "ob-hr",
                    "status": "final",
                    "code": {"coding": [{"system": LOINC, "code": "8867-4"}]},
                }),
            ),
            (
                "Observation",
                json!({
                    "id": "ob-temp",
                    "status": "final",
                    "code": {"coding": [{"system": LOINC, "code": "8310-5"}]},
                }),
            ),
            (
                "Observation",
                json!({
                    "id": "ob-other",
                    "status": "final",
                    "code": {"coding": [{"system": LOINC, "code": "1234-5"}]},
                }),
            ),
        ],
    )
    .await;
    run_rows(
        &backend,
        &tenant,
        "coverage.md token rows",
        vec![
            // Section 2, boolean and ContactPoint.
            (
                "Patient?active=true".into(),
                token("Patient", "active", "true"),
                &["pt-a"],
            ),
            (
                "Patient?phone=555-0100".into(),
                token("Patient", "phone", "555-0100"),
                &["pt-a"],
            ),
            // Section 2, the pipe on ContactPoint or boolean (C4).
            (
                "Patient?phone=phone|555-0100".into(),
                token("Patient", "phone", "phone|555-0100"),
                &["pt-a"],
            ),
            (
                "Patient?phone=email|555-0100 (the URI portion is not used)".into(),
                token("Patient", "phone", "email|555-0100"),
                &["pt-a"],
            ),
            (
                "Patient?phone=|555-0100 (the URI portion is not used)".into(),
                token("Patient", "phone", "|555-0100"),
                &["pt-a"],
            ),
            (
                "Patient?active=|true".into(),
                token("Patient", "active", "|true"),
                &["pt-a"],
            ),
            (
                "Patient?email=email| (no system-only row for a ContactPoint)".into(),
                token("Patient", "email", "email|"),
                &[],
            ),
            // Section 2, `|code` on an Identifier: no system only.
            (
                "Patient?identifier=|456".into(),
                token("Patient", "identifier", "|456"),
                &["pt-nosys"],
            ),
            (
                "Patient?identifier=456 (control)".into(),
                token("Patient", "identifier", "456"),
                &["pt-nosys", "pt-sys"],
            ),
            // Section 5, comma OR and OR across forms.
            (
                "Observation?code=8867-4,8310-5".into(),
                token("Observation", "code", "8867-4,8310-5"),
                &["ob-hr", "ob-temp"],
            ),
            (
                format!("Observation?code={LOINC}|8867-4,8310-5"),
                token("Observation", "code", &format!("{LOINC}|8867-4,8310-5")),
                &["ob-hr", "ob-temp"],
            ),
        ],
    )
    .await;
}

/// #escaping: `$`, `,` and `|` separate parts of a value, and "When any of
/// these characters appear in an actual parameter value, they must be
/// prepended by the character `\`". As ADR-anastasiabryz-0013 records, the
/// first unescaped `|` splits system from code, `\|` and `\$` are part of
/// the value, and a later unescaped `|` stays in the code (the shared parser
/// has already unescaped `\,`).
#[tokio::test]
async fn cassandra_escaped_separators_are_part_of_the_value() {
    const SYSTEM: &str = "http://example.org/piped";
    let Some(backend) = backend_or_skip("cassandra_escaped_separators_are_part_of_the_value").await
    else {
        return;
    };
    let tenant = unique_tenant("token-escaping");
    seed(
        &backend,
        &tenant,
        vec![
            (
                "Patient",
                json!({"id": "pt-piped", "identifier": [{"system": SYSTEM, "value": "a|b"}]}),
            ),
            (
                "Patient",
                json!({"id": "pt-plain", "identifier": [{"system": SYSTEM, "value": "a"}]}),
            ),
            (
                "Patient",
                json!({"id": "pt-dollar", "identifier": [{"system": SYSTEM, "value": "a$b"}]}),
            ),
            (
                "Patient",
                json!({"id": "pt-piped-system", "identifier": [{"system": format!("{SYSTEM}|x"), "value": "c"}]}),
            ),
        ],
    )
    .await;
    run_rows(
        &backend,
        &tenant,
        "escaped separators",
        vec![
            (
                format!("identifier={SYSTEM}|a\\|b"),
                token_one("Patient", "identifier", &format!("{SYSTEM}|a\\|b")),
                &["pt-piped"],
            ),
            (
                "identifier=a\\|b".into(),
                token_one("Patient", "identifier", "a\\|b"),
                &["pt-piped"],
            ),
            (
                format!("identifier={SYSTEM}|a|b (a later | stays in the code)"),
                token_one("Patient", "identifier", &format!("{SYSTEM}|a|b")),
                &["pt-piped"],
            ),
            (
                format!("identifier={SYSTEM}|a\\$b"),
                token_one("Patient", "identifier", &format!("{SYSTEM}|a\\$b")),
                &["pt-dollar"],
            ),
            (
                format!("identifier={SYSTEM}\\|x|c (an escaped | in the system)"),
                token_one("Patient", "identifier", &format!("{SYSTEM}\\|x|c")),
                &["pt-piped-system"],
            ),
            (
                format!("identifier={SYSTEM}|a (control)"),
                token_one("Patient", "identifier", &format!("{SYSTEM}|a")),
                &["pt-plain"],
            ),
        ],
    )
    .await;
}

pub mod parity {
    use std::path::Path;

    /// Upstream's files as 64-bit FNV-1a hashes of their text with `\r\n`
    /// read as `\n` (the same hash as `search_empty_values.rs`'s). A changed
    /// file fails here until this copy follows it: bring the change into the
    /// tests above (or check the scope still holds), then update the hash.
    /// Baseline: the three files as of `main` at `820ce0ee3`;
    /// `token_system_only_suite.rs` changed in the 2026-11-30 upstream sync
    /// (#160), the other two are as at `3fb4f2712`.
    const UPSTREAM: [(&str, u64); 3] = [
        (
            "tests/search/token_code_system_suite.rs",
            0x65bc_e5cf_9eb1_8e37,
        ),
        (
            "tests/search/token_system_only_suite.rs",
            0xc6d5_8abe_9a57_fd42,
        ),
        ("tests/search/meta_params_suite.rs", 0x2073_6bfd_5742_e647),
    ];

    fn fnv1a(text: &str) -> u64 {
        text.replace("\r\n", "\n")
            .bytes()
            .fold(0xcbf2_9ce4_8422_2325, |hash, byte| {
                (hash ^ u64::from(byte)).wrapping_mul(0x0000_0100_0000_01b3)
            })
    }

    #[test]
    fn upstreams_files_are_the_ones_the_copy_follows() {
        for (file, expected) in UPSTREAM {
            let path = Path::new(env!("CARGO_MANIFEST_DIR")).join(file);
            let text = std::fs::read_to_string(&path)
                .unwrap_or_else(|e| panic!("cannot read {}: {e}", path.display()));
            assert_eq!(
                fnv1a(&text),
                expected,
                "{file} changed: bring the change into search_token.rs's tests, \
                 then update its hash in UPSTREAM"
            );
        }
    }
}
