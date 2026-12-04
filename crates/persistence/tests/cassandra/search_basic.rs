//! Step 6, section 5's `search_suite.rs` row: the in-scope tests of
//! upstream's `tests/search/date_tests.rs`, `token_tests.rs` and
//! `meta_params_tests.rs` as adapted copies that run on the Cassandra node,
//! the way `search_paging.rs` copies `pagination_tests.rs`
//! (ADR-aacruzgon-0057).
//!
//! `tests/search_suite.rs` is the SQLite test binary for `tests/search/`:
//! every test in those files is `#[cfg(feature = "sqlite")]`, builds its own
//! in-memory `SqliteBackend`, and reads no capability flag, so the binary
//! cannot be included and gated. This file holds the same test names and
//! bodies, in [`date_tests`], [`token_tests`] and [`meta_params_tests`], with
//! these changes only:
//!
//! - **the backend** is a [`CassandraBackend`](helios_persistence::backends::cassandra::CassandraBackend)
//!   on the test node ([`crate::backend_skeleton::backend`]), and a test skips
//!   when there is no node, as every Cassandra test does;
//! - **every tenant is fresh** ([`unique_tenant`](crate::cassandra_node::unique_tenant),
//!   a `test-` tenant the post-suite check accepts), in place of upstream's
//!   fixed `test-tenant`, which would collide across tests and runs on one
//!   node (ADR-aacruzgon-0020, rule 2);
//! - **[`test_fhir_version`](crate::cassandra_node::test_fhir_version)** in
//!   place of upstream's `FhirVersion::default()` (ADR-aacruzgon-0065).
//!
//! Every assertion is upstream's, unchanged. Like upstream's, the `lt`,
//! `gt`, `le`, `ge`, range, year-precision and `status` tests check only the
//! resources they get back, and pass on an empty page, and
//! `test_token_search_no_results` and `test_tag_with_no_match_returns_empty`
//! expect one; `test_date_search_eq` and the other token and meta-parameter
//! tests check a count or a non-empty page.
//! The prefixes themselves are pinned by `search_date.rs`'s
//! `date_parity_day_boundaries` and `date_parity_periods`.
//!
//! Not copied, with the reasons on [`parity`]'s `EXCLUDED`: the tests that
//! need `_filter`, the `ap` prefix on number, quantity or composite, `:not`
//! or a chain, which Step 6 refuses; and the four that call a shared suite
//! already run on Cassandra under its own name.
//!
//! `tests/cassandra_tests.rs` includes this file by `#[path]`, so CI's
//! `Cassandra schema (single node)` job runs it. [`parity`] reads the three
//! upstream files when it runs, so an upstream sync that adds, renames or
//! removes a test there, or changes a file, fails it until this copy follows.

/// The Cassandra backend on the test node, or a skip (`return`) when there is
/// no node. Stands in for upstream's `create_sqlite_backend()`.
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

pub mod date_tests {
    //! Tests for date search parameters.
    //!
    //! This module tests date-type search parameters including
    //! eq, ne, lt, le, gt, ge prefixes and date precision handling.

    use serde_json::json;

    use helios_persistence::backends::cassandra::CassandraBackend;
    use helios_persistence::core::{ResourceStorage, SearchProvider};
    use helios_persistence::tenant::TenantContext;
    use helios_persistence::types::{
        SearchParamType, SearchParameter, SearchPrefix, SearchQuery, SearchValue,
    };

    use crate::cassandra_node::{test_fhir_version, unique_tenant};

    fn create_tenant() -> TenantContext {
        unique_tenant("basic-date")
    }

    async fn seed_test_patients(backend: &CassandraBackend, tenant: &TenantContext) {
        let patients = vec![
            json!({"resourceType": "Patient", "birthDate": "1980-01-15"}),
            json!({"resourceType": "Patient", "birthDate": "1990-06-30"}),
            json!({"resourceType": "Patient", "birthDate": "2000-12-25"}),
            json!({"resourceType": "Patient", "birthDate": "1975-03-10"}),
            json!({"resourceType": "Patient", "birthDate": "2010-08-05"}),
        ];

        for patient in patients {
            backend
                .create(tenant, "Patient", patient, test_fhir_version())
                .await
                .unwrap();
        }
    }

    /// Test date search with exact date.
    #[tokio::test]
    async fn test_date_search_eq() {
        let backend = cassandra_backend!("test_date_search_eq");
        let tenant = create_tenant();
        seed_test_patients(&backend, &tenant).await;

        let query = SearchQuery::new("Patient").with_parameter(SearchParameter {
            name: "birthdate".to_string(),
            param_type: SearchParamType::Date,
            modifier: None,
            values: vec![SearchValue::new(SearchPrefix::Eq, "1980-01-15")],
            chain: vec![],
            components: vec![],
        });

        let result = backend
            .search(&tenant, &query.with_count(100))
            .await
            .unwrap();

        assert!(!result.resources.is_empty());
        for resource in &result.resources.items {
            assert_eq!(resource.content()["birthDate"], "1980-01-15");
        }
    }

    /// Test date search with less than.
    #[tokio::test]
    async fn test_date_search_lt() {
        let backend = cassandra_backend!("test_date_search_lt");
        let tenant = create_tenant();
        seed_test_patients(&backend, &tenant).await;

        let query = SearchQuery::new("Patient").with_parameter(SearchParameter {
            name: "birthdate".to_string(),
            param_type: SearchParamType::Date,
            modifier: None,
            values: vec![SearchValue::new(SearchPrefix::Lt, "1985-01-01")],
            chain: vec![],
            components: vec![],
        });

        let result = backend
            .search(&tenant, &query.with_count(100))
            .await
            .unwrap();

        // Should find patients born before 1985
        for resource in &result.resources.items {
            let birth_date = resource.content()["birthDate"].as_str().unwrap();
            assert!(
                birth_date < "1985-01-01",
                "Birth date {} should be < 1985-01-01",
                birth_date
            );
        }
    }

    /// Test date search with greater than.
    #[tokio::test]
    async fn test_date_search_gt() {
        let backend = cassandra_backend!("test_date_search_gt");
        let tenant = create_tenant();
        seed_test_patients(&backend, &tenant).await;

        let query = SearchQuery::new("Patient").with_parameter(SearchParameter {
            name: "birthdate".to_string(),
            param_type: SearchParamType::Date,
            modifier: None,
            values: vec![SearchValue::new(SearchPrefix::Gt, "2000-01-01")],
            chain: vec![],
            components: vec![],
        });

        let result = backend
            .search(&tenant, &query.with_count(100))
            .await
            .unwrap();

        for resource in &result.resources.items {
            let birth_date = resource.content()["birthDate"].as_str().unwrap();
            assert!(
                birth_date > "2000-01-01",
                "Birth date {} should be > 2000-01-01",
                birth_date
            );
        }
    }

    /// Test date search with less than or equal.
    #[tokio::test]
    async fn test_date_search_le() {
        let backend = cassandra_backend!("test_date_search_le");
        let tenant = create_tenant();
        seed_test_patients(&backend, &tenant).await;

        let query = SearchQuery::new("Patient").with_parameter(SearchParameter {
            name: "birthdate".to_string(),
            param_type: SearchParamType::Date,
            modifier: None,
            values: vec![SearchValue::new(SearchPrefix::Le, "1990-06-30")],
            chain: vec![],
            components: vec![],
        });

        let result = backend
            .search(&tenant, &query.with_count(100))
            .await
            .unwrap();

        for resource in &result.resources.items {
            let birth_date = resource.content()["birthDate"].as_str().unwrap();
            assert!(birth_date <= "1990-06-30");
        }
    }

    /// Test date search with greater than or equal.
    #[tokio::test]
    async fn test_date_search_ge() {
        let backend = cassandra_backend!("test_date_search_ge");
        let tenant = create_tenant();
        seed_test_patients(&backend, &tenant).await;

        let query = SearchQuery::new("Patient").with_parameter(SearchParameter {
            name: "birthdate".to_string(),
            param_type: SearchParamType::Date,
            modifier: None,
            values: vec![SearchValue::new(SearchPrefix::Ge, "2000-01-01")],
            chain: vec![],
            components: vec![],
        });

        let result = backend
            .search(&tenant, &query.with_count(100))
            .await
            .unwrap();

        for resource in &result.resources.items {
            let birth_date = resource.content()["birthDate"].as_str().unwrap();
            assert!(birth_date >= "2000-01-01");
        }
    }

    /// Test date search with range (between two dates).
    #[tokio::test]
    async fn test_date_search_range() {
        let backend = cassandra_backend!("test_date_search_range");
        let tenant = create_tenant();
        seed_test_patients(&backend, &tenant).await;

        // Find patients born between 1985 and 2005
        let query = SearchQuery::new("Patient")
            .with_parameter(SearchParameter {
                name: "birthdate".to_string(),
                param_type: SearchParamType::Date,
                modifier: None,
                values: vec![SearchValue::new(SearchPrefix::Ge, "1985-01-01")],
                chain: vec![],
                components: vec![],
            })
            .with_parameter(SearchParameter {
                name: "birthdate".to_string(),
                param_type: SearchParamType::Date,
                modifier: None,
                values: vec![SearchValue::new(SearchPrefix::Le, "2005-12-31")],
                chain: vec![],
                components: vec![],
            });

        let result = backend
            .search(&tenant, &query.with_count(100))
            .await
            .unwrap();

        for resource in &result.resources.items {
            let birth_date = resource.content()["birthDate"].as_str().unwrap();
            assert!(("1985-01-01"..="2005-12-31").contains(&birth_date));
        }
    }

    /// Test date search with year precision.
    #[tokio::test]
    async fn test_date_search_year_precision() {
        let backend = cassandra_backend!("test_date_search_year_precision");
        let tenant = create_tenant();
        seed_test_patients(&backend, &tenant).await;

        // Search for anyone born in 1990
        let query = SearchQuery::new("Patient").with_parameter(SearchParameter {
            name: "birthdate".to_string(),
            param_type: SearchParamType::Date,
            modifier: None,
            values: vec![SearchValue::new(SearchPrefix::Eq, "1990")],
            chain: vec![],
            components: vec![],
        });

        let result = backend
            .search(&tenant, &query.with_count(100))
            .await
            .unwrap();

        // Should find patient with birthDate 1990-06-30
        for resource in &result.resources.items {
            let birth_date = resource.content()["birthDate"].as_str().unwrap();
            assert!(birth_date.starts_with("1990"));
        }
    }
}

pub mod token_tests {
    //! Tests for token search parameters.
    //!
    //! This module tests token-type search parameters including
    //! system|code, code-only, system-only, :not, :of-type, and :text modifiers.

    use serde_json::json;

    use helios_persistence::backends::cassandra::CassandraBackend;
    use helios_persistence::core::{ResourceStorage, SearchProvider};
    use helios_persistence::tenant::TenantContext;
    use helios_persistence::types::{SearchParamType, SearchParameter, SearchQuery, SearchValue};

    use crate::cassandra_node::{test_fhir_version, unique_tenant};

    fn create_tenant() -> TenantContext {
        unique_tenant("basic-token")
    }

    async fn seed_test_patients(backend: &CassandraBackend, tenant: &TenantContext) {
        let patients = vec![
            json!({
                "resourceType": "Patient",
                "identifier": [
                    {"system": "http://example.org/mrn", "value": "MRN001"},
                    {"system": "http://hl7.org/fhir/sid/us-ssn", "value": "123-45-6789"}
                ],
                "gender": "male"
            }),
            json!({
                "resourceType": "Patient",
                "identifier": [
                    {"system": "http://example.org/mrn", "value": "MRN002"}
                ],
                "gender": "female"
            }),
            json!({
                "resourceType": "Patient",
                "identifier": [
                    {"system": "http://example.org/mrn", "value": "MRN003"},
                    {"value": "LOCAL123"}  // Identifier without system
                ],
                "gender": "male"
            }),
        ];

        for patient in patients {
            backend
                .create(tenant, "Patient", patient, test_fhir_version())
                .await
                .unwrap();
        }
    }

    async fn seed_test_observations(backend: &CassandraBackend, tenant: &TenantContext) {
        let observations = vec![
            json!({
                "resourceType": "Observation",
                "status": "final",
                "code": {
                    "coding": [
                        {"system": "http://loinc.org", "code": "8867-4", "display": "Heart rate"},
                        {"system": "http://snomed.info/sct", "code": "364075005"}
                    ]
                }
            }),
            json!({
                "resourceType": "Observation",
                "status": "preliminary",
                "code": {
                    "coding": [
                        {"system": "http://loinc.org", "code": "8310-5", "display": "Body temperature"}
                    ]
                }
            }),
            json!({
                "resourceType": "Observation",
                "status": "final",
                "code": {
                    "coding": [
                        {"system": "http://loinc.org", "code": "29463-7", "display": "Body weight"}
                    ]
                }
            }),
        ];

        for obs in observations {
            backend
                .create(tenant, "Observation", obs, test_fhir_version())
                .await
                .unwrap();
        }
    }

    /// Test token search with system|code format.
    #[tokio::test]
    async fn test_token_search_system_and_code() {
        let backend = cassandra_backend!("test_token_search_system_and_code");
        let tenant = create_tenant();
        seed_test_patients(&backend, &tenant).await;

        // Search for identifier with specific system and value
        let query = SearchQuery::new("Patient").with_parameter(SearchParameter {
            name: "identifier".to_string(),
            param_type: SearchParamType::Token,
            modifier: None,
            values: vec![SearchValue::token(Some("http://example.org/mrn"), "MRN001")],
            chain: vec![],
            components: vec![],
        });

        let result = backend
            .search(&tenant, &query.with_count(100))
            .await
            .unwrap();

        assert_eq!(result.resources.len(), 1);
        let identifiers = &result.resources.items[0].content()["identifier"];
        let has_match = identifiers
            .as_array()
            .unwrap()
            .iter()
            .any(|id| id["system"] == "http://example.org/mrn" && id["value"] == "MRN001");
        assert!(has_match);
    }

    /// Test token search with code only (matches any system).
    #[tokio::test]
    async fn test_token_search_code_only() {
        let backend = cassandra_backend!("test_token_search_code_only");
        let tenant = create_tenant();
        seed_test_observations(&backend, &tenant).await;

        // Search for LOINC code without specifying system
        let query = SearchQuery::new("Observation").with_parameter(SearchParameter {
            name: "code".to_string(),
            param_type: SearchParamType::Token,
            modifier: None,
            values: vec![SearchValue::token(None, "8867-4")],
            chain: vec![],
            components: vec![],
        });

        let result = backend
            .search(&tenant, &query.with_count(100))
            .await
            .unwrap();

        assert!(!result.resources.is_empty());
    }

    /// Test token search with system only (|).
    #[tokio::test]
    async fn test_token_search_system_only() {
        let backend = cassandra_backend!("test_token_search_system_only");
        let tenant = create_tenant();
        seed_test_patients(&backend, &tenant).await;

        // Search for any identifier from the MRN system
        let query = SearchQuery::new("Patient").with_parameter(SearchParameter {
            name: "identifier".to_string(),
            param_type: SearchParamType::Token,
            modifier: None,
            values: vec![SearchValue::token_system_only("http://example.org/mrn")],
            chain: vec![],
            components: vec![],
        });

        let result = backend
            .search(&tenant, &query.with_count(100))
            .await
            .unwrap();

        // Should find all patients with MRN identifiers
        assert!(result.resources.len() >= 2);
    }

    /// Test token search for gender.
    #[tokio::test]
    async fn test_token_search_gender() {
        let backend = cassandra_backend!("test_token_search_gender");
        let tenant = create_tenant();
        seed_test_patients(&backend, &tenant).await;

        // Search for male patients
        let query = SearchQuery::new("Patient").with_parameter(SearchParameter {
            name: "gender".to_string(),
            param_type: SearchParamType::Token,
            modifier: None,
            values: vec![SearchValue::token(None, "male")],
            chain: vec![],
            components: vec![],
        });

        let result = backend
            .search(&tenant, &query.with_count(100))
            .await
            .unwrap();

        assert!(!result.resources.is_empty());
        for resource in &result.resources.items {
            assert_eq!(resource.content()["gender"], "male");
        }
    }

    /// Test token search for female.
    #[tokio::test]
    async fn test_token_search_gender_female() {
        let backend = cassandra_backend!("test_token_search_gender_female");
        let tenant = create_tenant();
        seed_test_patients(&backend, &tenant).await;

        let query = SearchQuery::new("Patient").with_parameter(SearchParameter {
            name: "gender".to_string(),
            param_type: SearchParamType::Token,
            modifier: None,
            values: vec![SearchValue::token(None, "female")],
            chain: vec![],
            components: vec![],
        });

        let result = backend
            .search(&tenant, &query.with_count(100))
            .await
            .unwrap();

        assert_eq!(result.resources.len(), 1);
    }

    /// Test token search for observation status.
    #[tokio::test]
    async fn test_token_search_status() {
        let backend = cassandra_backend!("test_token_search_status");
        let tenant = create_tenant();
        seed_test_observations(&backend, &tenant).await;

        let query = SearchQuery::new("Observation").with_parameter(SearchParameter {
            name: "status".to_string(),
            param_type: SearchParamType::Token,
            modifier: None,
            values: vec![SearchValue::token(None, "final")],
            chain: vec![],
            components: vec![],
        });

        let result = backend
            .search(&tenant, &query.with_count(100))
            .await
            .unwrap();

        // Should find observations with status=final
        for resource in &result.resources.items {
            assert_eq!(resource.content()["status"], "final");
        }
    }

    /// Test token search with multiple OR values.
    #[tokio::test]
    async fn test_token_search_or_values() {
        let backend = cassandra_backend!("test_token_search_or_values");
        let tenant = create_tenant();
        seed_test_observations(&backend, &tenant).await;

        // Search for observations with code 8867-4 OR 8310-5
        let query = SearchQuery::new("Observation").with_parameter(SearchParameter {
            name: "code".to_string(),
            param_type: SearchParamType::Token,
            modifier: None,
            values: vec![
                SearchValue::token(Some("http://loinc.org"), "8867-4"),
                SearchValue::token(Some("http://loinc.org"), "8310-5"),
            ],
            chain: vec![],
            components: vec![],
        });

        let result = backend
            .search(&tenant, &query.with_count(100))
            .await
            .unwrap();

        // Should find observations with either code
        assert!(result.resources.len() >= 2);
    }

    /// Test searching for identifier without system.
    #[tokio::test]
    async fn test_token_search_identifier_no_system() {
        let backend = cassandra_backend!("test_token_search_identifier_no_system");
        let tenant = create_tenant();
        seed_test_patients(&backend, &tenant).await;

        // Search for LOCAL123 identifier (which has no system)
        let query = SearchQuery::new("Patient").with_parameter(SearchParameter {
            name: "identifier".to_string(),
            param_type: SearchParamType::Token,
            modifier: None,
            values: vec![SearchValue::token(None, "LOCAL123")],
            chain: vec![],
            components: vec![],
        });

        let result = backend
            .search(&tenant, &query.with_count(100))
            .await
            .unwrap();

        // Should find the patient with LOCAL123 identifier
        assert!(!result.resources.is_empty());
    }

    /// Test token search with no matching results.
    #[tokio::test]
    async fn test_token_search_no_results() {
        let backend = cassandra_backend!("test_token_search_no_results");
        let tenant = create_tenant();
        seed_test_patients(&backend, &tenant).await;

        // Search for nonexistent identifier
        let query = SearchQuery::new("Patient").with_parameter(SearchParameter {
            name: "identifier".to_string(),
            param_type: SearchParamType::Token,
            modifier: None,
            values: vec![SearchValue::token(
                Some("http://example.org/mrn"),
                "NONEXISTENT",
            )],
            chain: vec![],
            components: vec![],
        });

        let result = backend
            .search(&tenant, &query.with_count(100))
            .await
            .unwrap();

        assert!(result.resources.is_empty());
    }
}

pub mod meta_params_tests {
    //! Tests for the meta search parameters `_tag`, `_profile`, `_security`,
    //! and `_source` (#474).

    use serde_json::json;

    use helios_persistence::backends::cassandra::CassandraBackend;
    use helios_persistence::core::{ResourceStorage, SearchProvider};
    use helios_persistence::tenant::TenantContext;
    use helios_persistence::types::{SearchParamType, SearchParameter, SearchQuery, SearchValue};

    use crate::cassandra_node::{test_fhir_version, unique_tenant};

    fn create_tenant() -> TenantContext {
        unique_tenant("basic-meta")
    }

    async fn seed_meta_patients(backend: &CassandraBackend, tenant: &TenantContext) {
        let tagged = json!({
            "resourceType": "Patient",
            "meta": {
                "tag": [{"system": "http://example.org/tags", "code": "test-data"}],
                "profile": ["http://example.org/StructureDefinition/custom-patient"],
                "security": [{
                    "system": "http://terminology.hl7.org/CodeSystem/v3-ActCode",
                    "code": "HTEST"
                }]
            },
            "gender": "female"
        });
        let untagged = json!({"resourceType": "Patient", "gender": "male"});
        backend
            .create(tenant, "Patient", tagged, test_fhir_version())
            .await
            .unwrap();
        backend
            .create(tenant, "Patient", untagged, test_fhir_version())
            .await
            .unwrap();
    }

    fn token_param(name: &str, system: Option<&str>, code: &str) -> SearchParameter {
        SearchParameter {
            name: name.to_string(),
            param_type: SearchParamType::Token,
            modifier: None,
            values: vec![SearchValue::token(system, code)],
            chain: vec![],
            components: vec![],
        }
    }

    #[tokio::test]
    async fn test_tag_filters_to_tagged_resources() {
        let backend = cassandra_backend!("test_tag_filters_to_tagged_resources");
        let tenant = create_tenant();
        seed_meta_patients(&backend, &tenant).await;

        let query = SearchQuery::new("Patient").with_parameter(token_param(
            "_tag",
            Some("http://example.org/tags"),
            "test-data",
        ));
        let result = backend
            .search(&tenant, &query.with_count(100))
            .await
            .unwrap();

        assert_eq!(
            result.resources.len(),
            1,
            "_tag must filter, not fall through to the unfiltered set"
        );
        assert_eq!(result.resources.items[0].content()["gender"], "female");
    }

    #[tokio::test]
    async fn test_tag_with_no_match_returns_empty() {
        let backend = cassandra_backend!("test_tag_with_no_match_returns_empty");
        let tenant = create_tenant();
        seed_meta_patients(&backend, &tenant).await;

        let query = SearchQuery::new("Patient").with_parameter(token_param(
            "_tag",
            Some("http://example.org/tags"),
            "no-such-tag",
        ));
        let result = backend
            .search(&tenant, &query.with_count(100))
            .await
            .unwrap();

        assert_eq!(result.resources.len(), 0);
    }

    #[tokio::test]
    async fn test_security_filters_by_security_label() {
        let backend = cassandra_backend!("test_security_filters_by_security_label");
        let tenant = create_tenant();
        seed_meta_patients(&backend, &tenant).await;

        let query = SearchQuery::new("Patient").with_parameter(token_param(
            "_security",
            Some("http://terminology.hl7.org/CodeSystem/v3-ActCode"),
            "HTEST",
        ));
        let result = backend
            .search(&tenant, &query.with_count(100))
            .await
            .unwrap();

        assert_eq!(result.resources.len(), 1);
        assert_eq!(result.resources.items[0].content()["gender"], "female");
    }

    #[tokio::test]
    async fn test_profile_filters_by_canonical() {
        let backend = cassandra_backend!("test_profile_filters_by_canonical");
        let tenant = create_tenant();
        seed_meta_patients(&backend, &tenant).await;

        let query = SearchQuery::new("Patient").with_parameter(SearchParameter {
            name: "_profile".to_string(),
            param_type: SearchParamType::Uri,
            modifier: None,
            values: vec![SearchValue::string(
                "http://example.org/StructureDefinition/custom-patient",
            )],
            chain: vec![],
            components: vec![],
        });
        let result = backend
            .search(&tenant, &query.with_count(100))
            .await
            .unwrap();

        assert_eq!(result.resources.len(), 1);
        assert_eq!(result.resources.items[0].content()["gender"], "female");
    }
}

/// Keeps the copy in step with upstream's three files: the same tests, but
/// the excluded ones, and the same file text (FNV-1a hashes).
pub mod parity {
    use std::collections::BTreeSet;
    use std::path::Path;

    /// Each upstream file, the module of this file that copies it, the tests
    /// it does not copy with the reason, and the file's FNV-1a hash (with
    /// `\r\n` read as `\n`, as `search_paging.rs`'s). Baseline: `main` at
    /// `0c60af4f9`.
    struct Upstream {
        file: &'static str,
        module: &'static str,
        excluded: &'static [(&'static str, &'static str)],
        hash: u64,
    }

    const UPSTREAM: [Upstream; 3] = [
        Upstream {
            file: "date_tests.rs",
            module: "pub mod date_tests",
            excluded: &[
                (
                    "test_date_precision_and_validation_suite",
                    "calls date_precision_suite, run as search_date.rs's \
                     date_parity_sub_day_precision",
                ),
                (
                    "test_minute_precision_stored_dates_are_indexed",
                    "calls date_minute_index_suite, run as search_date.rs's \
                     date_parity_stored_minutes",
                ),
                (
                    "test_ap_prefix_suite",
                    "ap on number and quantity, parameter types Step 6 refuses",
                ),
                (
                    "test_ap_composite_suite",
                    "composite and quantity, parameter types Step 6 refuses",
                ),
                (
                    "test_fractional_date_filter_with_following_criterion",
                    "_filter, which Step 6 refuses",
                ),
                (
                    "test_filter_ap_quantity_uses_shared_range",
                    "_filter, which Step 6 refuses",
                ),
            ],
            hash: 0xe8c8_595b_9c7e_1eda,
        },
        Upstream {
            file: "token_tests.rs",
            module: "pub mod token_tests",
            excluded: &[
                (
                    "test_token_search_not_modifier",
                    ":not, which Step 6 refuses like every modifier",
                ),
                (
                    "test_system_qualified_tokens_match_code_elements",
                    "calls token_code_system_suite, run as search_token.rs's \
                     cassandra_system_qualified_tokens_match_code_elements",
                ),
                (
                    "test_system_qualified_tokens_in_chains",
                    "a chained search, which Step 6 refuses",
                ),
                (
                    "test_system_only_tokens_match_system_pipe",
                    "calls token_system_only_suite, run as search_token.rs's \
                     cassandra_system_only_tokens_match_system_pipe",
                ),
            ],
            hash: 0x2a9b_cc75_a33b_0b6f,
        },
        Upstream {
            file: "meta_params_tests.rs",
            module: "pub mod meta_params_tests",
            excluded: &[],
            hash: 0xa308_1f7b_67da_d7d3,
        },
    ];

    fn read(path: &Path) -> String {
        std::fs::read_to_string(path)
            .unwrap_or_else(|e| panic!("cannot read {}: {e}", path.display()))
    }

    fn fnv1a(text: &str) -> u64 {
        text.replace("\r\n", "\n")
            .bytes()
            .fold(0xcbf2_9ce4_8422_2325, |hash, byte| {
                (hash ^ u64::from(byte)).wrapping_mul(0x0000_0100_0000_01b3)
            })
    }

    /// The test functions of `source`: every `fn` whose nearest preceding
    /// line that is not a comment, an `#[ignore…]` or a `#[cfg(…)]` is a test
    /// attribute (as `search_paging.rs`'s `parity::tests` finds them).
    fn tests(source: &str) -> BTreeSet<String> {
        let lines: Vec<&str> = source.lines().map(str::trim_start).collect();
        let mut found = BTreeSet::new();
        for (i, line) in lines.iter().enumerate() {
            let Some(rest) = line
                .strip_prefix("async fn ")
                .or_else(|| line.strip_prefix("fn "))
            else {
                continue;
            };
            let name = rest.split(['(', '<']).next().unwrap_or("").to_owned();
            for above in lines[..i].iter().rev() {
                if above.starts_with("//")
                    || above.starts_with("#[ignore")
                    || above.starts_with("#[cfg(")
                {
                    continue;
                }
                if *above == "#[test]" || above.starts_with("#[tokio::test") {
                    found.insert(name.clone());
                }
                break;
            }
        }
        found
    }

    /// The text of this file's module `header` (`pub mod name`), up to the
    /// next module.
    fn module<'a>(copy: &'a str, header: &str) -> &'a str {
        let start = copy
            .find(header)
            .unwrap_or_else(|| panic!("search_basic.rs has no `{header}`"));
        let rest = &copy[start + header.len()..];
        let end = rest.find("\npub mod ").unwrap_or(rest.len());
        &rest[..end]
    }

    #[test]
    fn the_copy_has_every_upstream_test_but_the_excluded_ones() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests");
        let copy = read(&root.join("cassandra/search_basic.rs"));
        let mut copied = 0;
        for Upstream {
            file,
            module: header,
            excluded,
            ..
        } in UPSTREAM
        {
            let upstream_tests = tests(&read(&root.join("search").join(file)));
            let excluded: BTreeSet<String> =
                excluded.iter().map(|(name, _)| name.to_string()).collect();
            assert!(
                excluded.is_subset(&upstream_tests),
                "{file}: an excluded test is no longer upstream: {:?}",
                excluded.difference(&upstream_tests).collect::<Vec<_>>()
            );
            let expected: BTreeSet<String> =
                upstream_tests.difference(&excluded).cloned().collect();
            assert_eq!(tests(module(&copy, header)), expected, "{file}");
            copied += expected.len();
        }
        assert_eq!(
            copied, 20,
            "the 20 tests section 5's search_suite.rs row keeps"
        );
    }

    #[test]
    fn upstreams_files_are_the_ones_the_copy_follows() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/search");
        for Upstream {
            file,
            hash: expected,
            ..
        } in UPSTREAM
        {
            assert_eq!(
                fnv1a(&read(&root.join(file))),
                expected,
                "tests/search/{file} changed: bring the change into search_basic.rs, \
                 then update its hash in UPSTREAM"
            );
        }
    }
}
