//! Step 6's exit criterion (#128): "the token, date and URI cases of
//! `search/empty_value_suite.rs` pass as a copy in `tests/cassandra/`".
//!
//! Upstream's suite (issue #1380) checks that a value that is empty, or has
//! an empty alternative in its OR-list, is an error on every search path,
//! never a search that matches everything. This file copies its fixture, its
//! empty shapes and its token and URI cases, and runs them on the Cassandra
//! node under a fresh `test-` tenant (ADR-aacruzgon-0020, rule 2), seeded
//! under [`test_fhir_version`] in place of `FhirVersion::default()`
//! (ADR-aacruzgon-0065). The changes:
//!
//! - **Only the token and URI rows of the direct table.** Cassandra refuses
//!   string, reference, composite and number parameters with 400 (#128, row
//!   6.1), and chains and `_has` with 501, so their rows aren't Cassandra's
//!   cases.
//! - **Date rows of our own.** Upstream's suite has no date case. An empty
//!   date value never reaches the empty-value gate: validation runs
//!   `validate_date_values` first (#128, row 6.1, step 1), and `""` is not a
//!   date, so it is 400 `InvalidDateValue`. That is still a rejection, never
//!   a match-all, which is what the suite guards against. These rows pin it,
//!   for `birthdate` and `_lastUpdated`.
//! - **The positive controls are split.** Upstream waits until every control
//!   matches before it trusts a rejection. Here `_id=ev-zzz` runs at once (the
//!   framework serves it). The token and URI controls are their own test,
//!   which runs since URI search (6c, #131) answers; its token controls
//!   match since 6a (#130). On R5 and R6 its `url` control finds nothing
//!   until #158 (upstream HeliosSoftware/hfs#3390) is fixed, and pins that.
//!   A rejection here means the value, either way:
//!   `EmptyValue` and `InvalidDateValue` come from the gate, before any
//!   module is reached.
//!   Upstream's modifier controls (`gender:not`, `url:below` and the string
//!   ones) are not copied: Cassandra refuses every modifier with 400 (#128,
//!   row 6.1). Their empty-value rows stay, because the gate refuses an empty
//!   value before the modifier check.
//!
//! [`parity`] pins upstream's file, so a change there fails until this copy
//! follows it.
//!
//! `tests/cassandra_tests.rs` includes this file by `#[path]`, so CI's
//! `Cassandra schema (single node)` job runs it.

use std::collections::BTreeSet;

use serde_json::json;

use helios_persistence::backends::cassandra::CassandraBackend;
use helios_persistence::core::{ResourceStorage, SearchProvider};
use helios_persistence::error::{SearchError, StorageError, StorageResult};
use helios_persistence::tenant::TenantContext;
use helios_persistence::types::{
    SearchModifier, SearchParamType, SearchParameter, SearchQuery, SearchValue,
};

use crate::cassandra_node::{test_fhir_version, unique_tenant};
use crate::seeding::SeedingStorage;

/// What every empty token or URI value must come back as.
const REJECTED: &str = "EmptyValue";

/// What an empty date value comes back as: refused by the date gate first.
const INVALID_DATE: &str = "InvalidDateValue";

/// Upstream's OR-lists no backend may run, as the REST layer splits them.
/// Each stands for a request: `Zzz,` / `,Zzz` / `Zzz,,Abc` / `` / `,` /
/// `Zzz, ` (the splitter trims) / a whitespace-only value built by hand.
const EMPTY_SHAPES: &[&[&str]] = &[
    &["Zzz", ""],
    &["", "Zzz"],
    &["Zzz", "", "Abc"],
    &[""],
    &["", ""],
    &["  "],
];

/// The same shapes for a date: a real date where upstream has `Zzz`, so the
/// empty alternative is what the gate refuses.
const EMPTY_DATE_SHAPES: &[&[&str]] = &[
    &["2020-01-01", ""],
    &["", "2020-01-01"],
    &["2020-01-01", "", "2021-01-01"],
    &[""],
    &["", ""],
    &["  "],
];

/// Collects one line per scenario, so a failure reports the whole table.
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
            "{what}: {} scenario(s) failed\n{}",
            self.failures,
            self.lines.join("\n")
        );
    }
}

fn ids(expected: &[&str]) -> String {
    let sorted: BTreeSet<&str> = expected.iter().copied().collect();
    format!("{sorted:?}")
}

/// A search's outcome as one comparable string: the sorted ids it found,
/// [`REJECTED`], [`INVALID_DATE`], or the unexpected error.
fn outcome(result: StorageResult<helios_persistence::core::SearchResult>) -> String {
    match result {
        Ok(found) => {
            let sorted: BTreeSet<&str> = found.resources.items.iter().map(|r| r.id()).collect();
            format!("{sorted:?}")
        }
        Err(StorageError::Search(SearchError::EmptyValue { .. })) => REJECTED.to_string(),
        Err(StorageError::Search(SearchError::InvalidDateValue { .. })) => INVALID_DATE.to_string(),
        Err(other) => format!("Err({other})"),
    }
}

fn direct(
    resource_type: &str,
    name: &str,
    param_type: SearchParamType,
    modifier: Option<SearchModifier>,
    values: &[&str],
) -> SearchQuery {
    SearchQuery::new(resource_type)
        .with_parameter(SearchParameter {
            name: name.to_string(),
            param_type,
            modifier,
            values: values.iter().map(|v| SearchValue::eq(*v)).collect(),
            ..Default::default()
        })
        .with_count(100)
}

/// Upstream's fixture: four Patients (`ev-zzz` with an MR identifier, a
/// gender and a practitioner; `ev-abc`; `ev-comma`; `ev-bare` with none of
/// it), the Practitioner, two Observations and two ValueSets. With a filter
/// dropped or matching `""`, a search returns the decoys.
async fn seed<S: ResourceStorage>(backend: &S, tenant: &TenantContext) {
    let version = test_fhir_version();
    let resources = [
        json!({"resourceType": "Practitioner", "id": "ev-doc", "name": [{"family": "Doc"}]}),
        json!({
            "resourceType": "Patient",
            "id": "ev-zzz",
            "identifier": [{
                "system": "http://example.org/mrn",
                "value": "111",
                "type": {"coding": [{
                    "system": "http://terminology.hl7.org/CodeSystem/v2-0203",
                    "code": "MR",
                }]},
            }],
            "name": [{"family": "Zzz"}],
            "gender": "female",
            "generalPractitioner": [{"reference": "Practitioner/ev-doc"}],
        }),
        json!({
            "resourceType": "Patient",
            "id": "ev-abc",
            "name": [{"family": "Abc, Jr"}],
            "gender": "male",
        }),
        json!({"resourceType": "Patient", "id": "ev-comma", "name": [{"family": "Comma, J"}]}),
        json!({"resourceType": "Patient", "id": "ev-bare"}),
        json!({
            "resourceType": "Observation",
            "id": "ev-obs-a",
            "status": "final",
            "code": {"coding": [{"system": "http://loinc.org", "code": "8480-6"}], "text": "alpha"},
            "subject": {"reference": "Patient/ev-zzz"},
            "valueQuantity": {
                "value": 5.4,
                "unit": "mg",
                "system": "http://unitsofmeasure.org",
                "code": "mg",
            },
        }),
        json!({
            "resourceType": "Observation",
            "id": "ev-obs-b",
            "status": "final",
            "code": {"coding": [{"system": "http://loinc.org", "code": "9999-9"}]},
            "subject": {"reference": "Patient/ev-abc"},
        }),
        json!({
            "resourceType": "ValueSet",
            "id": "ev-vs-one",
            "url": "http://example.org/vs/one",
            "status": "active",
        }),
        json!({
            "resourceType": "ValueSet",
            "id": "ev-vs-two",
            "url": "http://example.org/vs/two",
            "status": "active",
        }),
    ];
    for resource in resources {
        let resource_type = resource["resourceType"]
            .as_str()
            .expect("typed")
            .to_string();
        backend
            .seed_create(tenant, &resource_type, resource, version)
            .await
            .expect("seed resource");
    }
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

/// Upstream's token and URI rows of the direct table, every shape, plus the
/// date rows of our own; `_id=ev-zzz` is the control that runs now.
#[tokio::test]
async fn cassandra_empty_token_date_and_uri_values_are_rejected() {
    use SearchModifier as M;
    use SearchParamType::{Date, Token, Uri};

    let Some(backend) =
        backend_or_skip("cassandra_empty_token_date_and_uri_values_are_rejected").await
    else {
        return;
    };
    let tenant = unique_tenant("empty-values");
    seed(&backend, &tenant).await;
    assert_eq!(
        outcome(
            backend
                .search(&tenant, &direct("Patient", "_id", Token, None, &["ev-zzz"]))
                .await
        ),
        ids(&["ev-zzz"]),
        "the control: the fixture is there"
    );

    let mut report = Report::default();
    // Upstream's token and URI rows, in its order.
    let direct_params: &[(&str, &str, SearchParamType, Option<SearchModifier>)] = &[
        ("Patient", "gender", Token, None),
        ("Patient", "gender", Token, Some(M::Not)),
        ("Patient", "gender", Token, Some(M::Text)),
        ("Patient", "identifier", Token, Some(M::OfType)),
        ("Patient", "_id", Token, None),
        ("Patient", "_tag", Token, None),
        ("ValueSet", "url", Uri, None),
        ("ValueSet", "url", Uri, Some(M::Below)),
        ("ValueSet", "url", Uri, Some(M::Above)),
        ("ValueSet", "url", Uri, Some(M::Contains)),
    ];
    for (resource_type, name, param_type, modifier) in direct_params {
        for shape in EMPTY_SHAPES {
            let suffix = modifier
                .as_ref()
                .map(|m| format!(":{m}"))
                .unwrap_or_default();
            report.record(
                &format!("{resource_type}?{name}{suffix}={shape:?}"),
                REJECTED,
                outcome(
                    backend
                        .search(
                            &tenant,
                            &direct(resource_type, name, *param_type, modifier.clone(), shape),
                        )
                        .await,
                ),
            );
        }
    }
    // Our own date rows.
    for name in ["birthdate", "_lastUpdated"] {
        for shape in EMPTY_DATE_SHAPES {
            report.record(
                &format!("Patient?{name}={shape:?}"),
                INVALID_DATE,
                outcome(
                    backend
                        .search(&tenant, &direct("Patient", name, Date, None, shape))
                        .await,
                ),
            );
        }
    }
    report.finish("empty token, date and URI values");
}

/// Upstream's token and URI positive controls: a value that is there is
/// found, so a rejection above is the value's.
///
/// On R5 and R6 the `url` control finds nothing: the shared registry
/// refuses `CanonicalResource-url` at load, so `ValueSet.url` is never
/// indexed (#158, upstream HeliosSoftware/hfs#3390). The row pins that, so
/// it fails once that is fixed; then it expects `ev-vs-one` on every version
/// again.
#[tokio::test]
async fn cassandra_token_and_uri_controls_match() {
    use SearchParamType::{Token, Uri};

    let Some(backend) = backend_or_skip("cassandra_token_and_uri_controls_match").await else {
        return;
    };
    let tenant = unique_tenant("empty-controls");
    seed(&backend, &tenant).await;
    let vs_one: &[&str] = match test_fhir_version().as_str() {
        "R5" | "R6" => &[],
        _ => &["ev-vs-one"],
    };
    let controls: Vec<(&str, SearchQuery, &[&str])> = vec![
        (
            "gender=female",
            direct("Patient", "gender", Token, None, &["female"]),
            &["ev-zzz"],
        ),
        (
            "identifier=111",
            direct("Patient", "identifier", Token, None, &["111"]),
            &["ev-zzz"],
        ),
        (
            "url=http://example.org/vs/one",
            direct("ValueSet", "url", Uri, None, &["http://example.org/vs/one"]),
            vs_one,
        ),
    ];
    let mut report = Report::default();
    for (scenario, query, expected) in &controls {
        report.record(
            scenario,
            &ids(expected),
            outcome(backend.search(&tenant, query).await),
        );
    }
    report.finish("token and URI controls");
}

pub mod parity {
    use std::path::Path;

    /// Upstream's file as a 64-bit FNV-1a hash of its text with `\r\n` read
    /// as `\n` (the same hash as `search_paging.rs`'s). A changed file fails
    /// here until this copy follows it: bring the change into the tests above
    /// (or check the scope still holds), then update the hash. Baseline:
    /// `main` at `8fc87ca50`.
    const UPSTREAM_CONTENT: u64 = 0x91ef_8b5b_6c27_c622;

    fn fnv1a(text: &str) -> u64 {
        text.replace("\r\n", "\n")
            .bytes()
            .fold(0xcbf2_9ce4_8422_2325, |hash, byte| {
                (hash ^ u64::from(byte)).wrapping_mul(0x0000_0100_0000_01b3)
            })
    }

    #[test]
    fn upstreams_file_is_the_one_the_copy_follows() {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/search/empty_value_suite.rs");
        let text = std::fs::read_to_string(&path)
            .unwrap_or_else(|e| panic!("cannot read {}: {e}", path.display()));
        assert_eq!(
            fnv1a(&text),
            UPSTREAM_CONTENT,
            "tests/search/empty_value_suite.rs changed: bring the change into \
             search_empty_values.rs's tests, then update UPSTREAM_CONTENT"
        );
    }
}
