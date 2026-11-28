//! R4 date-only Period prefix cases adapted from tests/search/date_period_suite.rs.
//!
//! The PostgreSQL suite provides the reference answers. This copy exercises
//! Cassandra's date search without requiring sort or chained searches.

use std::collections::BTreeSet;

use helios_fhir::FhirVersion;
use helios_persistence::core::{ResourceStorage, SearchProvider};
use helios_persistence::tenant::{TenantContext, TenantId, TenantPermissions};
use helios_persistence::types::{
    CursorValue, PageCursor, SearchParamType, SearchParameter, SearchQuery, SearchValue,
};
use serde_json::{Value, json};

use crate::seeding::SeedingStorage;

/// (id, `period`, subject). The ranges they are indexed as are in the
/// comments, `-∞`/`+∞` for an open side.
const ENCOUNTERS: &[(&str, Period, &str)] = &[
    // [2019-06-01, 2020-04-01): starts before 2020 and ends inside it.
    (
        "enc-straddle",
        (Some("2019-06-01"), Some("2020-03-31")),
        "pp-other",
    ),
    // [2020-02-01, 2020-12-01): wholly inside 2020.
    (
        "enc-within",
        (Some("2020-02-01"), Some("2020-11-30")),
        "pp-other",
    ),
    // [2020-10-01, 2021-03-02): starts in 2020 and only ends in 2021.
    (
        "enc-into-2021",
        (Some("2020-10-01"), Some("2021-03-01")),
        "pp-other",
    ),
    // [2021-01-10, 2021-02-11): after 2020.
    (
        "enc-after",
        (Some("2021-01-10"), Some("2021-02-10")),
        "pp-late",
    ),
    // [2018-01-01, 2019-01-01): before 2020.
    (
        "enc-before",
        (Some("2018-01-01"), Some("2018-12-31")),
        "pp-other",
    ),
    // [2019-03-01, +∞): still going.
    ("enc-open-end", (Some("2019-03-01"), None), "pp-ongoing"),
    // [-∞, 2019-01-16): no known start.
    ("enc-open-start", (None, Some("2019-01-15")), "pp-other"),
    // [2020-01-01, 2020-06-15T10:00:01Z): a year start and a second end.
    (
        "enc-mixed",
        (Some("2020"), Some("2020-06-15T10:00:00Z")),
        "pp-other",
    ),
];

/// A `Period` as its `start` and `end`, either absent.
type Period = (Option<&'static str>, Option<&'static str>);

fn period_json((start, end): Period) -> Value {
    let mut period = serde_json::Map::new();
    if let Some(start) = start {
        period.insert("start".into(), json!(start));
    }
    if let Some(end) = end {
        period.insert("end".into(), json!(end));
    }
    Value::Object(period)
}

/// `Encounter?date=` value → the seeded Encounters it must match.
const ENCOUNTER_CASES: &[(&str, &[&str])] = &[
    // eq: the search range has to contain the whole Period. The Periods that
    // only start or end in 2020 used to match; they must not.
    ("2020", &["enc-mixed", "enc-within"]),
    ("eq2020", &["enc-mixed", "enc-within"]),
    // A day a Period starts or ends on does not contain it.
    ("2020-02-01", &[]),
    ("2020-11-30", &[]),
    // ne is the complement of eq, open Periods included.
    (
        "ne2020",
        &[
            "enc-after",
            "enc-before",
            "enc-into-2021",
            "enc-open-end",
            "enc-open-start",
            "enc-straddle",
        ],
    ),
    // gt: the Period runs past the search range.
    ("gt2020", &["enc-after", "enc-into-2021", "enc-open-end"]),
    // lt: the Period starts before the search range.
    (
        "lt2020",
        &[
            "enc-before",
            "enc-open-end",
            "enc-open-start",
            "enc-straddle",
        ],
    ),
    (
        "ge2020",
        &[
            "enc-after",
            "enc-into-2021",
            "enc-mixed",
            "enc-open-end",
            "enc-within",
        ],
    ),
    (
        "le2020",
        &[
            "enc-before",
            "enc-mixed",
            "enc-open-end",
            "enc-open-start",
            "enc-straddle",
            "enc-within",
        ],
    ),
    // sa: the Period starts after the search range. A Period that only
    // *ends* after 2020 does not.
    ("sa2020", &["enc-after"]),
    (
        "sa2019-06-01",
        &["enc-after", "enc-into-2021", "enc-mixed", "enc-within"],
    ),
    // eb: the Period ends before the search range starts. The end is the
    // end of the range of the stored `end`, so `2020-03-31` ends on April 1st.
    ("eb2020", &["enc-before", "enc-open-start"]),
    (
        "eb2020-04-01",
        &["enc-before", "enc-open-start", "enc-straddle"],
    ),
    // An end at second precision covers that second, and no more.
    (
        "eb2020-06-15T10:00:01Z",
        &["enc-before", "enc-mixed", "enc-open-start", "enc-straddle"],
    ),
    (
        "eb2020-06-15T10:00:00Z",
        &["enc-before", "enc-open-start", "enc-straddle"],
    ),
    (
        "gt2020-06-15T10:00:00Z",
        &["enc-after", "enc-into-2021", "enc-open-end", "enc-within"],
    ),
    // Open ends are unbounded, not instants.
    ("gt2030", &["enc-open-end"]),
    ("lt1900", &["enc-open-start"]),
    ("sa2030", &[]),
    ("eb1900", &[]),
    // ap: the ranges overlap once the search range is widened by a day
    // (day precision) or a month (month precision) on each side.
    (
        "ap2020-03-15",
        &["enc-mixed", "enc-open-end", "enc-straddle", "enc-within"],
    ),
    ("ap2018-06", &["enc-before", "enc-open-start"]),
];

/// (id, `performedPeriod`): the same shapes on `Procedure.performed[x]`.
const PROCEDURES: &[(&str, Period)] = &[
    ("proc-straddle", (Some("2019-06-01"), Some("2020-03-31"))),
    ("proc-within", (Some("2020-02-01"), Some("2020-11-30"))),
    ("proc-open-end", (Some("2019-03-01"), None)),
];

const PROCEDURE_CASES: &[(&str, &[&str])] = &[
    ("2020", &["proc-within"]),
    ("lt2020", &["proc-open-end", "proc-straddle"]),
    ("gt2020", &["proc-open-end"]),
    ("sa2020", &[]),
    ("gt2030", &["proc-open-end"]),
];

/// (id, `occurrenceTiming.repeat.boundsPeriod`): a Timing used to index only
/// the start of its bounds.
const SERVICE_REQUESTS: &[(&str, Period)] = &[
    ("sr-straddle", (Some("2019-06-01"), Some("2020-03-31"))),
    ("sr-within", (Some("2020-02-01"), Some("2020-11-30"))),
    ("sr-open-end", (Some("2019-03-01"), None)),
];

const SERVICE_REQUEST_CASES: &[(&str, &[&str])] = &[
    ("2020", &["sr-within"]),
    ("lt2020", &["sr-open-end", "sr-straddle"]),
    ("gt2020", &["sr-open-end"]),
    ("eb2020", &[]),
    ("gt2030", &["sr-open-end"]),
];

async fn create<S: ResourceStorage>(
    backend: &S,
    tenant: &TenantContext,
    resource_type: &str,
    resource: Value,
) {
    backend
        .seed_create(tenant, resource_type, resource, FhirVersion::R4)
        .await
        .expect("seed Period fixture");
}

async fn seed_encounters<S: ResourceStorage>(backend: &S, tenant: &TenantContext) {
    for (id, period, subject) in ENCOUNTERS {
        create(
            backend,
            tenant,
            "Encounter",
            json!({
                "id": id,
                "status": "finished",
                "class": {
                    "system": "http://terminology.hl7.org/CodeSystem/v3-ActCode",
                    "code": "AMB"
                },
                "subject": {"reference": format!("Patient/{subject}")},
                "period": period_json(*period),
            }),
        )
        .await;
    }
}

async fn seed_periods<S: ResourceStorage>(backend: &S, tenant: &TenantContext) {
    seed_encounters(backend, tenant).await;
    for (id, period) in PROCEDURES {
        create(
            backend,
            tenant,
            "Procedure",
            json!({
                "id": id,
                "status": "completed",
                "subject": {"reference": "Patient/pp-other"},
                "performedPeriod": period_json(*period),
            }),
        )
        .await;
    }
    for (id, bounds) in SERVICE_REQUESTS {
        create(
            backend,
            tenant,
            "ServiceRequest",
            json!({
                "id": id,
                "status": "active",
                "intent": "order",
                "subject": {"reference": "Patient/pp-other"},
                "occurrenceTiming": {"repeat": {"boundsPeriod": period_json(*bounds)}},
            }),
        )
        .await;
    }
}

fn date_parameter(name: &str, value: &str) -> SearchParameter {
    SearchParameter {
        name: name.to_string(),
        param_type: SearchParamType::Date,
        values: vec![SearchValue::parse(value)],
        ..Default::default()
    }
}

pub(super) async fn date_period_prefixes<S>(backend: &S, tenant_base: &str)
where
    S: ResourceStorage + SearchProvider,
{
    let tenant = TenantContext::new(TenantId::new(tenant_base), TenantPermissions::full_access());
    seed_periods(backend, &tenant).await;

    // Check that every Encounter has a date index entry, including open Periods.
    let all_encounters: Vec<_> = ENCOUNTERS.iter().map(|(id, _, _)| *id).collect();
    let positive_control: &[(&str, &[&str])] = &[("ne1800", &all_encounters)];
    for (resource_type, param, cases) in [
        ("Encounter", "date", positive_control),
        ("Encounter", "date", ENCOUNTER_CASES),
        ("Procedure", "date", PROCEDURE_CASES),
        ("ServiceRequest", "occurrence", SERVICE_REQUEST_CASES),
    ] {
        for &(value, expected) in cases {
            let query =
                SearchQuery::new(resource_type).with_parameter(date_parameter(param, value));
            let result = backend
                .search(&tenant, &query)
                .await
                .unwrap_or_else(|e| panic!("{resource_type}?{param}={value}: {e}"));
            let actual: BTreeSet<_> = result
                .resources
                .items
                .iter()
                .map(|item| item.id())
                .collect();
            assert_eq!(
                actual,
                expected.iter().copied().collect(),
                "{resource_type}?{param}={value}"
            );
            assert_eq!(
                result.resources.items.len(),
                expected.len(),
                "{resource_type}?{param}={value} returned duplicate ids"
            );
        }
    }
}

pub(super) async fn date_pages_across_start_and_end_indexes<S: SearchProvider>(
    backend: &S,
    tenant_base: &str,
) {
    let tenant = TenantContext::new(TenantId::new(tenant_base), TenantPermissions::full_access());
    seed_encounters(backend, &tenant).await;
    let mut query = SearchQuery::new("Encounter")
        .with_parameter(date_parameter("date", "ne2020"))
        .with_count(1);

    // The open-end Encounter matches both slices. Its first position is in
    // the start table, so scanning to the end of the other table must not
    // return it again or leave a next cursor after the last unique match.
    for (id, next_table) in [
        ("enc-open-start", Some("start")),
        ("enc-before", Some("start")),
        ("enc-open-end", Some("start")),
        ("enc-straddle", Some("start")),
        ("enc-after", Some("end")),
        ("enc-into-2021", None),
    ] {
        let page = backend
            .search(&tenant, &query)
            .await
            .unwrap_or_else(|error| panic!("page for {id}: {error}"))
            .resources;
        assert_eq!(page.items.len(), 1, "page for {id}");
        assert_eq!(page.items[0].id(), id);
        assert_eq!(
            page.page_info.has_next,
            next_table.is_some(),
            "page for {id}"
        );
        if let Some(table) = next_table {
            let next = page.page_info.next_cursor.expect("cursor for another page");
            let decoded = PageCursor::decode(&next).expect("decode date cursor");
            assert_eq!(decoded.resource_id(), id);
            let [
                CursorValue::String(_),
                CursorValue::Null,
                CursorValue::String(actual_table),
            ] = decoded.sort_values()
            else {
                panic!(
                    "unexpected date cursor fields for {id}: {:?}",
                    decoded.sort_values()
                );
            };
            assert_eq!(actual_table, table, "cursor table for {id}");
            query = query.with_cursor(next);
        } else {
            assert!(page.page_info.next_cursor.is_none(), "last page for {id}");
        }
    }
}

pub(super) async fn date_applies_repeated_parameter_as_a_secondary_filter<S: SearchProvider>(
    backend: &S,
    tenant_base: &str,
) {
    let tenant = TenantContext::new(TenantId::new(tenant_base), TenantPermissions::full_access());
    seed_encounters(backend, &tenant).await;

    // ge drives from the end table. The secondary lt filter is a match
    // against the loaded start, independent of the driver's end position.
    // enc-before passes only lt, while enc-after passes only ge.
    let query = SearchQuery::new("Encounter")
        .with_parameter(date_parameter("date", "ge2020"))
        .with_parameter(date_parameter("date", "lt2021"));
    let page = backend.search(&tenant, &query).await.unwrap().resources;
    let actual: Vec<_> = page.items.iter().map(|item| item.id()).collect();
    assert_eq!(
        actual,
        ["enc-mixed", "enc-within", "enc-into-2021", "enc-open-end"]
    );
    assert!(!page.page_info.has_next);
    assert_eq!(backend.search_count(&tenant, &query).await.unwrap(), 4);
}
