//! Step 6b parity and integration checks using the R4 reference fixtures.

#![cfg(feature = "R4")]

#[path = "../search/date_boundary_suite.rs"]
mod date_boundary_suite;
#[path = "../search/date_instant_suite.rs"]
mod date_instant_suite;
#[path = "../search/date_minute_index_suite.rs"]
mod date_minute_index_suite;
#[path = "../search/date_precision_suite.rs"]
mod date_precision_suite;
#[path = "search_date/period_cases.rs"]
mod period_cases;

use helios_fhir::FhirVersion;

use crate::cassandra_node::{self, URL_VAR, test_fhir_version, unique_tenant_id};

macro_rules! r4_date_test {
    ($(#[$attr:meta])* $test:ident, $suite:path) => {
        #[tokio::test]
        $(#[$attr])*
        async fn $test() {
            if test_fhir_version() != FhirVersion::R4 {
                eprintln!("Skipping R4 date search fixtures on another FHIR version");
                return;
            }
            let node = node_or_skip!("date search");
            let backend = crate::backend_skeleton::backend(node).await;
            let tenant = unique_tenant_id("date-search");
            $suite(&backend, tenant.as_str()).await;
        }
    };
}

r4_date_test!(
    #[ignore = "requires Cassandra's Step 6 search framework (#128)"]
    date_parity_day_boundaries,
    date_boundary_suite::day_precision_boundaries
);
r4_date_test!(
    #[ignore = "requires Cassandra's Step 6 search framework (#128)"]
    date_parity_sub_day_precision,
    date_precision_suite::sub_day_precision_and_validation
);
r4_date_test!(
    #[ignore = "requires Cassandra's date dispatcher (#128) and token search (#130)"]
    date_parity_stored_minutes,
    date_minute_index_suite::minute_precision_stored_values_are_indexed
);
r4_date_test!(
    #[ignore = "requires Cassandra's Step 6 search framework (#128)"]
    date_parity_periods,
    period_cases::date_period_prefixes
);

// The date plan's instant regression in date.rs runs in the node job.
r4_date_test!(
    #[ignore = "requires Cassandra's date dispatcher (#128) and token search (#130)"]
    date_parity_instants,
    date_instant_suite::instant_targets_are_points
);

r4_date_test!(
    #[ignore = "requires the Cassandra search dispatcher (#128) and cursor (#129)"]
    date_pages_across_start_and_end_indexes,
    period_cases::date_pages_across_start_and_end_indexes
);
r4_date_test!(
    #[ignore = "requires the Cassandra search dispatcher (#128)"]
    date_applies_repeated_parameter_as_a_secondary_filter,
    period_cases::date_applies_repeated_parameter_as_a_secondary_filter
);
