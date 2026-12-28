//! Milestone A of the Cassandra backend (`docs/Cassandra/development-roadmap.md`,
//! Step 2, item 2.7): the real `hfs` binary, started with
//! `HFS_STORAGE_BACKEND=cassandra`, does one create/read round trip through
//! REST, and `/_readiness` reports down while Cassandra is stopped.
//!
//! - **The round trip** ([R4 http.html#create], [#read]): `POST /Patient` is
//!   `201 Created` with the versioned `Location`
//!   `[base]/Patient/[id]/_history/1`, `ETag: W/"1"`, `meta.versionId` "1"
//!   and a `meta.lastUpdated` instant; `GET /Patient/[id]` is `200 OK` with
//!   the same resource, version and ETag. A `GET` of the `Location` itself
//!   is a [#vread] of version 1, `200 OK` with the same resource (Step 3
//!   plan D1, D19), and a version past it is `404 Not Found`.
//! - **Readiness**: `/_readiness` is `200` with the node up, `503` once it is
//!   stopped, and `200` again once it is back, after which the round trip
//!   works again (the `cdrs-tokio` session recovers by itself once the node
//!   is back).
//!
//! # Step 3 through REST
//!
//! `step3_crud_through_rest` (roadmap Step 3, D24 of its plan) runs update,
//! delete, revive, PATCH, HEAD, `Prefer`, `If-Match`, the id check, one batch,
//! the batches with `ifMatch`, `/metadata`, Patient `$everything` and one
//! search of every parameter `/metadata` lists through the same `hfs`, each
//! check against its HL7 FHIR R4 rule, and prints one
//! `[spec row=… expected=… got=…]` line per check. A `DELETE` of an unknown
//! id, and of an already-deleted one, answers 204 and writes no version
//! (ADR-aacruzgon-0052). A batch `ifMatch` PUT goes through `update` and a
//! batch `ifMatch` DELETE through `delete_versioned`, pinned to the version
//! their gate checked (ADR-aacruzgon-0056). Every update path keeps the
//! current version's tags and security labels, and `$meta-delete` removes
//! them (`meta_through_rest`, HeliosSoftware/hfs#2562, ADR-aacruzgon-0115).
//! It needs every Step 3 method: roadmap Step 3's write path,
//! `create_or_update` and the versioned reads.
//!
//! # Step 6's rejections through REST
//!
//! `step6_search_rejections_through_rest` (roadmap Step 6, row 6.1; #128,
//! #145) sends each search Cassandra refuses through the same `hfs`, and
//! checks its status, its OperationOutcome issue code and a fragment of its
//! `details.text`. Alongside those, it checks the served controls (200
//! searchsets), an unknown parameter with and without
//! `Prefer: handling=strict`, `handling=lenient` (which follows today's REST:
//! ADR-anastasiabryz-0009), a cursor the backend did not mint, and the 422
//! over the candidate cap. It prints one `[spec row=… expected=… got=…]`
//! line per check, as the Step 3 test does, and writes nothing a later test
//! reads.
//!
//! # Step 6's scope rows through REST
//!
//! `step6_scope_rows_through_rest` (roadmap Step 6, section 5's scope rows;
//! #127 rows 4c and 4d; #128, C7) starts `hfs` with auth on, against a JWKS
//! this test serves on a thread of its own, and signs each token with
//! `helios-auth`'s test key ([SMART v2 scopes]). With a `user/Patient.rs`
//! token, a `_has` through Observation is 403 `forbidden` before any search
//! reaches the backend, while the same token still reads `Patient?_id=p1`; a
//! request without a token is 401. Under p1's `patient/*.rs` token, a
//! `_has` through an Observation that names p1 only as its `focus` (so it is
//! not in p1's compartment, [R4 Patient compartment]) is 200 and empty, the
//! `system/*.cruds` caller gets p1, and a chain through an identifier p2 has
//! answers the same as one no Patient has, 200 and empty. It writes `p1`,
//! `p2`, `o-leak` and `o-perf` under its own tenant, with the system token;
//! `o-perf` (subject p2, performer p1) is in p1's compartment, so case 4
//! finds it if the chain's Patient hop isn't pinned to p1.
//!
//! # Where the node comes from
//!
//! - The round trip, the Step 3 test and the Step 6 tests use
//!   `HFS_TEST_CASSANDRA_URL` (one `host:port`, the schema already applied;
//!   ADR-aacruzgon-0020) when it is set, and otherwise a container of its
//!   own.
//! - The readiness test stops the node, so it uses a container of its own,
//!   never the `HFS_TEST_CASSANDRA_URL` node, unless
//!   `HFS_TEST_CASSANDRA_STOPPABLE_CONTAINER` opts in: that names the container
//!   serving the URL node, which the test checks with `docker port` and then
//!   stops and starts. CI sets it to its Cassandra job's own node. The shared
//!   `docker/cassandra` node (`hfs-cassandra-cassandra-1`) is refused.
//!
//! A container of this file's runs the image `docker/cassandra` pins, through
//! that directory's `entrypoint.sh`, with a 512M heap and a 2 GiB limit. The
//! test applies `docs/Cassandra/schema/keyspace-single-node.cql` and
//! `schema.cql` with the container's own `cqlsh` (P6, ADR-aacruzgon-0027: a
//! test harness may apply the schema; `hfs` never does). Its CQL port is
//! published on a fixed host port, so it is the same after a restart, and the
//! container and its volume are removed when the test ends. Only one container
//! runs at a time. Without Docker, a test that needs a container skips.
//!
//! Each run writes under its own tenant (`HFS_DEFAULT_TENANT`, prefix `test-`),
//! so a reused node's earlier rows change nothing. Every `HFS_*`, `OTEL_*` and
//! `RUST_LOG` variable of the caller is removed from `hfs`'s environment, which
//! also keeps `HFS_SOF_ENABLED` unset (the Cassandra backend refuses it).
//!
//! Without Docker the readiness test skips, unless `HFS_TEST_CASSANDRA_URL` is
//! set: then it fails, so a run meant to check the exit criterion cannot pass
//! without stopping a node. The evidence of a real run is its
//! `/_readiness down …` and `/_readiness up …` lines on stderr.
//!
//! # The boot-time report
//!
//! `boot_time_report` (roadmap item 2.6) runs only when `HFS_TEST_BOOT_REPORT`
//! names a directory, and skips otherwise. It boots `hfs` with the conformance
//! seed three times, each on a fresh tenant, then once more on the third
//! tenant (the warm start), and writes `boot-time.json` and `boot-time.md`
//! there: each boot's spans, read from `hfs`'s own log lines, and the worst
//! fresh-tenant seed against the provisional budget of 10 s (roadmap section
//! 7). Over the budget is a warning in the report, never a failure; the test
//! fails only if `hfs` does not boot or a log line it needs is missing.
//!
//! # The REST latency report
//!
//! `rest_latency_report` runs only when `HFS_TEST_LATENCY_REPORT` names a
//! directory, and otherwise returns without a line. It boots `hfs` once on a
//! fresh tenant without the seed and times 50 `POST /Patient` + `GET` round
//! trips, one at a time: a smoke trend for CI, not the Step 8 benchmark.
//!
//! Run with:
//! `HFS_TEST_CASSANDRA_URL=127.0.0.1:59042 cargo test -p helios-hfs --features cassandra --test cassandra_milestone_a`
//!
//! and the Step 3 test alone with:
//! `HFS_TEST_CASSANDRA_URL=127.0.0.1:59042 cargo test -p helios-hfs --features cassandra --test cassandra_milestone_a -- --exact step3_crud_through_rest --show-output`
//!
//! and the Step 6 test alone with:
//! `HFS_TEST_CASSANDRA_URL=127.0.0.1:59042 cargo test -p helios-hfs --no-default-features --features R4,cassandra --test cassandra_milestone_a -- --exact step6_search_rejections_through_rest --show-output`
//!
//! and the Step 6 scope rows alone with:
//! `HFS_TEST_CASSANDRA_URL=127.0.0.1:59042 cargo test -p helios-hfs --no-default-features --features R4,cassandra --test cassandra_milestone_a -- --exact step6_scope_rows_through_rest --show-output`
//!
//! and the Row 6.5 tenant discovery test alone with:
//! `HFS_TEST_CASSANDRA_URL=127.0.0.1:59042 cargo test -p helios-hfs --no-default-features --features R4,cassandra --test cassandra_milestone_a -- --exact step6_tenant_discovery_through_rest --show-output`
//!
//! and the boot-time report with:
//! `HFS_TEST_CASSANDRA_URL=127.0.0.1:59042 HFS_TEST_BOOT_REPORT=target/boot-report cargo test -p helios-hfs --features cassandra --test cassandra_milestone_a -- --exact boot_time_report`
//!
//! [R4 http.html#create]: https://hl7.org/fhir/R4/http.html#create
//! [#read]: https://hl7.org/fhir/R4/http.html#read
//! [#vread]: https://hl7.org/fhir/R4/http.html#vread
//! [SMART v2 scopes]: https://hl7.org/fhir/smart-app-launch/scopes-and-launch-context.html
//! [R4 Patient compartment]: https://hl7.org/fhir/R4/compartmentdefinition-patient.html

#![cfg(feature = "cassandra")]

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use reqwest::StatusCode;
use reqwest::header::{CONTENT_TYPE, ETAG, LAST_MODIFIED, LOCATION};
use serde_json::{Value, json};
use testcontainers::core::{CmdWaitFor, ExecCommand, IntoContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, GenericImage, ImageExt, TestcontainersError};

/// The variable that names a running node (ADR-aacruzgon-0020, Rule 1).
const URL_VAR: &str = "HFS_TEST_CASSANDRA_URL";

/// The opt-in that lets the readiness test stop and start an existing
/// container instead of one of its own: the name of the container that
/// serves `URL_VAR`'s node. CI sets it to its job's own node, which no other
/// job uses.
const STOPPABLE_VAR: &str = "HFS_TEST_CASSANDRA_STOPPABLE_CONTAINER";

/// `docker/cassandra`'s default Compose project's container, the shared node
/// developers and other workers use; the readiness test refuses to stop it.
const SHARED_NODE_CONTAINER: &str = "hfs-cassandra-cassandra-1";

/// `docker/cassandra/docker-compose.yml`'s image, pinned by the same digest.
/// Change both together.
const IMAGE_NAME: &str = "cassandra";
const IMAGE_TAG: &str =
    "5.0.9-trixie@sha256:618a493bcf1f817ea2f07288a46fa76fb2d9c4dfd5a04c28227336405782889c";
const CQL_PORT: u16 = 9042;
const ENTRYPOINT_IN_CONTAINER: &str = "/usr/local/bin/hfs-entrypoint.sh";
/// The line Cassandra logs once the native transport listens.
const CQL_LISTENING: &str = "Starting listening for CQL clients";
/// Skips the 30 s ring delay and the gossip-settle waits a lone seed node does
/// not need, as `crates/persistence/tests/common/cassandra.rs` does.
const FAST_START: &str = "-Dcassandra.skip_wait_for_gossip_to_settle=0 -Dcassandra.ring_delay_ms=0";
const MEMORY_LIMIT_BYTES: i64 = 2 * 1024 * 1024 * 1024;
const NANO_CPUS: i64 = 4_000_000_000;

/// From `docker run` (or `docker start`) to the CQL log line, image pull
/// included.
const NODE_STARTUP_TIMEOUT: Duration = Duration::from_secs(240);
/// From launch to `/metadata` answering, the conformance seed included.
const HFS_STARTUP_TIMEOUT: Duration = Duration::from_secs(180);

/// The variable that chooses the tests' FHIR version (fhir-versions,
/// ADR-aacruzgon-0065), as `crates/persistence/tests/common/cassandra.rs`
/// reads it for the persistence tests.
const FHIR_VERSION_VAR: &str = "HFS_TEST_FHIR_VERSION";

/// The FHIR version every `hfs` this file starts serves as its default, or
/// `None` when [`FHIR_VERSION_VAR`] is unset: `hfs` then picks its own
/// default, exactly as before the variable existed. A set value this build
/// cannot parse, or a version it does not enable, panics, so a typo never
/// quietly runs R4. Decided once and printed once on stderr, which
/// `cargo test` shows with `--nocapture` or `--show-output`.
fn test_fhir_version() -> Option<helios_fhir::FhirVersion> {
    static CHOSEN: std::sync::OnceLock<Option<helios_fhir::FhirVersion>> =
        std::sync::OnceLock::new();
    *CHOSEN.get_or_init(|| {
        // Lossy: a value that is not UTF-8 keeps a U+FFFD, which no version
        // parses, so it panics like any other bad value.
        let value = std::env::var_os(FHIR_VERSION_VAR)?;
        let value = value.to_string_lossy();
        let version = helios_fhir::FhirVersion::from_storage(value.trim()).unwrap_or_else(|| {
            let enabled: Vec<&str> = helios_fhir::FhirVersion::enabled_versions()
                .iter()
                .map(helios_fhir::FhirVersion::as_str)
                .collect();
            panic!(
                "{FHIR_VERSION_VAR}={value:?} is not a FHIR version this build enables \
                 (enabled: {})",
                enabled.join(", ")
            )
        });
        // One finished line, printed in one write, as the persistence tests'
        // printer does: `eprintln!` writes each piece of its format on its
        // own, and libtest's stdout lines can land between them under
        // `--nocapture`.
        let line = format!(
            "fhir-versions: {FHIR_VERSION_VAR}={value} -> {version:?} ({}), \
             passed to hfs as HFS_DEFAULT_FHIR_VERSION={}\n",
            version.as_mime_param(),
            version.as_str()
        );
        eprint!("{line}");
        Some(version)
    })
}
/// From `docker stop` to `/_readiness` reporting down.
const DOWN_TIMEOUT: Duration = Duration::from_secs(60);
/// From `docker start` to `/_readiness` reporting up again.
const UP_TIMEOUT: Duration = Duration::from_secs(240);

/// One container of this file's at a time: each holds up to 2 GiB, and the
/// readiness test stops its own.
static CONTAINER_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[tokio::test]
async fn milestone_a_create_then_read_through_rest() {
    let _lock;
    let _container;
    let contact_point = match test_url() {
        Some(url) => url,
        None => {
            _lock = CONTAINER_LOCK.lock().await;
            let Some(node) = OwnNode::start().await else {
                return;
            };
            let contact_point = node.contact_point();
            _container = node;
            contact_point
        }
    };

    // No conformance seed: on a reused node every run would add about 1,400
    // rows under a new tenant. The readiness test, on its own node, boots with
    // the seed.
    let mut hfs = Hfs::start(&contact_point, &unique_tenant("milestone-a"), false);
    hfs.wait_until_serving().await;
    round_trip(&hfs).await;
}

#[tokio::test]
async fn readiness_reports_down_while_cassandra_is_stopped() {
    let _lock = CONTAINER_LOCK.lock().await;
    let node = match stoppable_container() {
        Some(name) => StoppableNode::named(name).await,
        None => match OwnNode::start().await {
            Some(node) => StoppableNode::Own(Box::new(node)),
            None => {
                // A skip must not pass for the exit criterion: a caller who
                // named a node meant the Cassandra tests to run, and this one
                // needs Docker (or STOPPABLE_VAR).
                assert!(
                    test_url().is_none(),
                    "{URL_VAR} is set, but Docker cannot be reached, and this test needs a node \
                     it may stop (a container of its own, or {STOPPABLE_VAR}); it cannot run"
                );
                return;
            }
        },
    };
    let mut hfs = Hfs::start(&node.contact_point(), &unique_tenant("readiness"), true);
    hfs.wait_until_serving().await;
    assert!(
        hfs.output()
            .contains("Seeded spec SearchParameters into storage"),
        "the conformance seed did not run; hfs output:\n{}",
        hfs.output()
    );
    let (status, body) = hfs.readiness().await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["checks"]["storage"], "ok", "{body}");

    // The bracketed `key=ms` pairs are read by `.github/scripts/ci-report.py
    // readiness`; keep their names.
    let stopping = Instant::now();
    node.stop().await;
    let stop_took = stopping.elapsed();
    let stopped = Instant::now();
    let body = hfs
        .wait_for_readiness(StatusCode::SERVICE_UNAVAILABLE, DOWN_TIMEOUT)
        .await;
    assert_eq!(body["status"], "not_ready", "{body}");
    assert_eq!(body["checks"]["storage"], "unavailable", "{body}");
    let down_after = stopped.elapsed();
    eprintln!(
        "/_readiness down {down_after:?} after the stop returned; the stop took {stop_took:?} \
         [stop_ms={} stopped_to_503_ms={}]",
        stop_took.as_millis(),
        down_after.as_millis()
    );

    let starting = Instant::now();
    node.start().await;
    let start_took = starting.elapsed();
    let started = Instant::now();
    let body = hfs.wait_for_readiness(StatusCode::OK, UP_TIMEOUT).await;
    assert_eq!(body["checks"]["storage"], "ok", "{body}");
    let up_after = started.elapsed();
    eprintln!(
        "/_readiness up {up_after:?} after the start returned; the start took {start_took:?} \
         [start_ms={} started_to_200_ms={}]",
        start_took.as_millis(),
        up_after.as_millis()
    );

    // The backend's session survived the outage for writes too, not only for
    // the readiness probe.
    round_trip(&hfs).await;
}

/// The node the readiness test stops and starts.
enum StoppableNode {
    /// A container of this test's.
    Own(Box<OwnNode>),
    /// The container `STOPPABLE_VAR` names, which serves `URL_VAR`'s node.
    Named { name: String, contact_point: String },
}

impl StoppableNode {
    /// Checks that `name` is the container publishing `URL_VAR`'s port, and
    /// that it is not the developer's shared node, before anything stops it.
    async fn named(name: String) -> Self {
        assert_ne!(
            name, SHARED_NODE_CONTAINER,
            "{STOPPABLE_VAR} names the shared docker/cassandra node, which no test may stop"
        );
        let contact_point = test_url()
            .unwrap_or_else(|| panic!("{STOPPABLE_VAR} is set, so {URL_VAR} must name its node"));
        let published = docker(&["port", &name, &format!("{CQL_PORT}/tcp")]).await;
        let url_port = contact_point.rsplit_once(':').map(|(_, port)| port);
        assert!(
            published
                .lines()
                .any(|line| line.rsplit_once(':').map(|(_, port)| port) == url_port),
            "{STOPPABLE_VAR}={name} publishes {published:?}, which is not {URL_VAR}={contact_point}"
        );
        Self::Named {
            name,
            contact_point,
        }
    }

    fn contact_point(&self) -> String {
        match self {
            Self::Own(node) => node.contact_point(),
            Self::Named { contact_point, .. } => contact_point.clone(),
        }
    }

    /// SIGTERM, then SIGKILL after 30 s: a node going away, as an operator's
    /// stop or a crash looks to the server.
    async fn stop(&self) {
        match self {
            Self::Own(node) => node
                .container
                .stop_with_timeout(Some(30))
                .await
                .expect("stop the test's Cassandra container"),
            Self::Named { name, .. } => {
                docker(&["stop", "--time", "30", name]).await;
            }
        }
    }

    async fn start(&self) {
        match self {
            Self::Own(node) => node
                .container
                .start()
                .await
                .expect("start the test's Cassandra container again"),
            Self::Named { name, .. } => {
                docker(&["start", name]).await;
            }
        }
    }
}

/// Runs the `docker` CLI and returns its stdout; panics if it fails.
async fn docker(args: &[&str]) -> String {
    let output = tokio::process::Command::new("docker")
        .args(args)
        .output()
        .await
        .unwrap_or_else(|e| panic!("docker {args:?}: {e}"));
    assert!(
        output.status.success(),
        "docker {args:?} failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout).into_owned()
}

/// `HFS_TEST_CASSANDRA_STOPPABLE_CONTAINER`, trimmed; empty counts as unset.
fn stoppable_container() -> Option<String> {
    std::env::var(STOPPABLE_VAR)
        .ok()
        .map(|name| name.trim().to_owned())
        .filter(|name| !name.is_empty())
}

/// `POST /Patient`, then `GET` of the id the response names, then `GET` of
/// its `Location`.
async fn round_trip(hfs: &Hfs) {
    let client = http();
    let family = format!("Milestone-{}", unique_suffix());
    let created = client
        .post(format!("{}/Patient", hfs.base))
        .header(CONTENT_TYPE, "application/fhir+json")
        .json(&json!({"resourceType": "Patient", "name": [{"family": family}]}))
        .send()
        .await
        .expect("POST /Patient");
    assert_eq!(
        created.status(),
        StatusCode::CREATED,
        "POST /Patient; hfs output:\n{}",
        hfs.output()
    );
    let location = header(&created, LOCATION);
    let etag = header(&created, ETAG);
    let body: Value = created.json().await.expect("the create's body is JSON");

    let id = body["id"].as_str().expect("the created resource has an id");
    assert!(!id.is_empty());
    // R4 http.html#create: the server "SHALL also return a Location header
    // which contains the new Logical Id and Version Id", that is
    // `[base]/Patient/[id]/_history/[vid]`. Upstream HFS sent
    // `[base]/Patient/[id]` (HeliosSoftware/hfs#2517) until
    // HeliosSoftware/hfs#2518 fixed it.
    assert_eq!(
        location,
        format!("{}/Patient/{id}/_history/1", hfs.base),
        "Location of the create"
    );
    assert_eq!(etag, "W/\"1\"", "ETag of the create");
    assert_eq!(body["meta"]["versionId"], "1", "{body}");
    let last_updated = body["meta"]["lastUpdated"]
        .as_str()
        .unwrap_or_else(|| panic!("the create has no meta.lastUpdated: {body}"));
    chrono::DateTime::parse_from_rfc3339(last_updated)
        .unwrap_or_else(|e| panic!("meta.lastUpdated {last_updated} is not an instant: {e}"));
    assert_eq!(body["name"][0]["family"], family.as_str(), "{body}");

    let read = client
        .get(format!("{}/Patient/{id}", hfs.base))
        .send()
        .await
        .expect("GET /Patient/{id}");
    assert_eq!(read.status(), StatusCode::OK, "GET /Patient/{id}");
    assert_serves_test_version(&header(&read, CONTENT_TYPE), hfs);
    assert_eq!(header(&read, ETAG), "W/\"1\"", "ETag of the read");
    // R4 http.html#read: the server SHOULD return `Last-Modified`; it is
    // `meta.lastUpdated` at HTTP-date (second) precision.
    let last_modified = header(&read, LAST_MODIFIED);
    let last_modified = chrono::DateTime::parse_from_rfc2822(&last_modified)
        .unwrap_or_else(|e| panic!("Last-Modified {last_modified} is not an HTTP date: {e}"));
    assert_eq!(
        last_modified.timestamp(),
        chrono::DateTime::parse_from_rfc3339(last_updated)
            .expect("checked above")
            .timestamp(),
        "Last-Modified of the read"
    );
    let read: Value = read.json().await.expect("the read's body is JSON");
    assert_eq!(read["resourceType"], "Patient", "{read}");
    assert_eq!(read["id"], id, "{read}");
    assert_eq!(read["meta"]["versionId"], "1", "{read}");
    assert_eq!(read["meta"]["lastUpdated"], last_updated, "{read}");
    assert_eq!(read["name"], body["name"], "{read}");

    // The `Location` is a vread (R4 http.html#vread), real from Step 3
    // (plan D1, D19): version 1, the resource as the read gave it. "The
    // returned resource SHALL have an id element with a value that is the
    // [id], and a meta.versionId element with a value of [vid]."
    let vread = client
        .get(&location)
        .send()
        .await
        .expect("GET of the create's Location");
    assert_eq!(vread.status(), StatusCode::OK, "GET {location} (vread)");
    assert_eq!(header(&vread, ETAG), "W/\"1\"", "ETag of the vread");
    let vread: Value = vread.json().await.expect("the vread's body is JSON");
    assert_eq!(vread, read, "GET {location} (vread)");

    // A version the resource never had is 404 (R4 http.html, the summary
    // table's vread row: 200, 404).
    let unknown = client
        .get(format!("{}/Patient/{id}/_history/2", hfs.base))
        .send()
        .await
        .expect("GET of version 2");
    assert_eq!(unknown.status(), StatusCode::NOT_FOUND, "GET _history/2");
}

// Roadmap Step 3 through REST (D24 of the Step 3 plan).

/// Roadmap Step 3 (CRUD core) through the real `hfs`: update, delete,
/// revive, PATCH, HEAD, `Prefer`, `If-Match`, the id check, one batch, the
/// batches with `ifMatch`, and what `/metadata` says, each against the HL7
/// FHIR R4 rule it checks (the Step 3 matrix's rows; R4B's text is the same).
///
/// Every check prints one `[spec row=<row> expected=<value> got=<value>]`
/// line before it asserts, for the CI report that tabulates them; keep the
/// shape. Values never contain a space.
///
/// It runs on the node `HFS_TEST_CASSANDRA_URL` names, or a container of its
/// own, under a fresh tenant and without the conformance seed, as
/// [`milestone_a_create_then_read_through_rest`] does.
#[tokio::test]
async fn step3_crud_through_rest() {
    let _lock;
    let _container;
    let contact_point = match test_url() {
        Some(url) => url,
        None => {
            _lock = CONTAINER_LOCK.lock().await;
            let Some(node) = OwnNode::start().await else {
                return;
            };
            let contact_point = node.contact_point();
            _container = node;
            contact_point
        }
    };
    let mut hfs = Hfs::start(&contact_point, &unique_tenant("step3-rest"), false);
    hfs.wait_until_serving().await;
    let rest = Rest::new(&hfs);
    let suffix = unique_suffix().replace('-', "");

    update_through_rest(&rest, &suffix).await;
    patch_through_rest(&rest, &suffix).await;
    meta_through_rest(&rest, &suffix).await;
    delete_and_revive_through_rest(&rest, &suffix).await;
    invalid_ids_through_rest(&rest).await;
    batch_through_rest(&rest, &suffix).await;
    batch_if_match_through_rest(&rest, &suffix).await;
    metadata_through_rest(&rest).await;
    everything_through_rest(&rest, &suffix).await;
    listed_searches_through_rest(&rest).await;
}

/// Step 6, row 6.1: each search Cassandra refuses answers its documented
/// status and issue code, as a client sees it through a real `hfs`
/// (`docs/Cassandra/schema/coverage.md`, section 6; #128). Several of these
/// are refused by REST before the backend runs: an invalid date and an empty
/// value (`InvalidParameter`, from the shared gates REST runs first, which
/// the backend's step 1 repeats when called directly), a composite value
/// with the wrong number of parts (`S6.1-composite-parts`, REST's composite
/// gate), `:exact` on a token (REST's `validate_modifier`), `:in` without a
/// terminology server, `_query` and `Prefer: handling=strict`. The rest are
/// refused by the backend's validation, in its order. The served
/// controls show that a query Cassandra can serve answers 200. Past
/// validation, a cursor the backend did not mint is 400 (#129), and a search
/// over the candidate cap is 422 (G27), on an `hfs` of its own with the cap at
/// 500. Its last rows start their own `hfs` with the cap at 5: with `_total`,
/// a count past the cap serves the page without `Bundle.total`
/// (ADR-aacruzgon-0108). Before both, row 6a's system-only token rows run on
/// the first `hfs` (ADR-aacruzgon-0091).
#[tokio::test]
async fn step6_search_rejections_through_rest() {
    let _lock;
    let _container;
    let contact_point = match test_url() {
        Some(url) => url,
        None => {
            _lock = CONTAINER_LOCK.lock().await;
            let Some(node) = OwnNode::start().await else {
                return;
            };
            let contact_point = node.contact_point();
            _container = node;
            contact_point
        }
    };
    let mut hfs = Hfs::start(&contact_point, &unique_tenant("step6-rejections"), false);
    hfs.wait_until_serving().await;
    let rest = Rest::new(&hfs);
    search_rejections_through_rest(&rest).await;
    system_only_tokens_through_rest(&rest).await;
    drop(rest);
    drop(hfs);
    id_list_over_the_cap_through_rest(&contact_point).await;
    total_past_the_cap_serves_the_page_through_rest(&contact_point).await;
}

/// The rows of [`step6_search_rejections_through_rest`]: `(row, path,
/// status, issue, details)`, where an issue of `-` means a body that is not an
/// OperationOutcome; every 200 is also checked to be a searchset Bundle.
/// `details` is a fragment `issue[0].details.text` must contain, so a 400
/// comes from the refusal the row names and not from another one.
async fn search_rejections_through_rest(rest: &Rest<'_>) {
    let hfs = rest.hfs;
    let rows: &[(&str, &str, u16, &str, &str)] = &[
        // REST's shared gates, before the backend: `InvalidParameter`
        // (`coverage.md` :203, :204). The backend's step 1 would refuse them
        // the same way if called directly.
        (
            "S6.1-invalid-date",
            "Patient?birthdate=1970-13",
            400,
            "invalid",
            "'1970-13' is not a valid FHIR date",
        ),
        (
            "S6.1-empty-value",
            "Patient?gender=male,",
            400,
            "invalid",
            "has an empty alternative",
        ),
        // Step 2: refused by name, before the type check.
        (
            "S6.1-text",
            "Patient?_text=fever",
            501,
            "not-supported",
            "full-text search not available",
        ),
        (
            "S6.1-content",
            "Patient?_content=fever",
            501,
            "not-supported",
            "full-text search not available",
        ),
        (
            "S6.1-filter",
            "Patient?_filter=name%20eq%20smith",
            501,
            "not-supported",
            "Feature '_filter'",
        ),
        // Step 3: a parameter type Cassandra doesn't serve.
        (
            "S6.1-string",
            "Patient?name=smith",
            400,
            "invalid",
            "unsupported search parameter type: string",
        ),
        (
            "S6.1-reference",
            "Observation?subject=Patient/1",
            400,
            "invalid",
            "unsupported search parameter type: reference",
        ),
        (
            "S6.1-quantity",
            "Observation?value-quantity=gt5.4",
            400,
            "invalid",
            "unsupported search parameter type: quantity",
        ),
        (
            "S6.1-composite",
            "Observation?code-value-quantity=8480-6%24gt100",
            400,
            "invalid",
            "unsupported search parameter type: composite",
        ),
        // REST's own composite gate, before the backend (C7).
        (
            "S6.1-composite-parts",
            "Observation?code-value-quantity=8480-6",
            400,
            "invalid",
            "invalid composite search parameter",
        ),
        (
            "S6.1-number",
            "RiskAssessment?probability=gt0.8",
            400,
            "invalid",
            "unsupported search parameter type: number",
        ),
        // Step 4: any modifier. `:exact` on a token is refused earlier, by
        // REST's `validate_modifier` (`coverage.md` :179), and `:in` by REST
        // when there is no terminology server.
        (
            "S6.1-missing",
            "Patient?gender:missing=true",
            400,
            "invalid",
            "unsupported modifier 'missing'",
        ),
        (
            "S6.1-not",
            "Patient?gender:not=male",
            400,
            "invalid",
            "unsupported modifier 'not'",
        ),
        (
            "S6.1-id-not",
            "Patient?_id:not=abc",
            400,
            "invalid",
            "unsupported modifier 'not'",
        ),
        (
            "S6.1-token-text",
            "Observation?code:text=glucose",
            400,
            "invalid",
            "unsupported modifier 'text'",
        ),
        (
            "S6.1-uri-below",
            "Patient?_profile:below=http://example.org/p",
            400,
            "invalid",
            "unsupported modifier 'below'",
        ),
        (
            "S6.1-exact-token",
            "Patient?gender:exact=female",
            400,
            "invalid",
            "search modifier ':exact' is not supported",
        ),
        (
            "S6.1-in-no-terminology",
            "Observation?code:in=http://example.org/vs",
            501,
            "not-supported",
            "requires a configured terminology server",
        ),
        // Step 5: includes.
        (
            "S6.1-include",
            "Observation?_include=Observation:patient",
            501,
            "not-supported",
            "_include not supported",
        ),
        (
            "S6.1-revinclude",
            "Patient?_revinclude=Provenance:target",
            501,
            "not-supported",
            "_revinclude not supported",
        ),
        // Step 6: offsets, and any sort but the native one (C9).
        (
            "S6.1-offset",
            "Patient?_offset=20",
            400,
            "invalid",
            "_offset is not supported",
        ),
        (
            "S6.1-sort",
            "Patient?_sort=birthdate",
            400,
            "invalid",
            "_sort is not supported",
        ),
        (
            "S6.1-sort-ascending",
            "Patient?_sort=_lastUpdated",
            400,
            "invalid",
            "_sort is not supported",
        ),
        // A `_has` whose terminal Cassandra doesn't serve (C7).
        (
            "S6.1-has-unserved",
            "Patient?_has:Observation:patient:value-quantity=gt5",
            400,
            "invalid",
            "unsupported search parameter type: quantity",
        ),
        (
            "S6.1-query",
            "Patient?_query=x",
            400,
            "invalid",
            "search parameter '_query' is not supported",
        ),
        // Served: the framework answers these.
        ("S6.1-served-id", "Patient?_id=absent", 200, "-", "-"),
        (
            "S6.1-served-last-updated",
            "Patient?_lastUpdated=gt2000-01-01",
            200,
            "-",
            "-",
        ),
        (
            "S6.1-served-native-sort",
            "Patient?_sort=-_lastUpdated",
            200,
            "-",
            "-",
        ),
        // A cursor the backend did not mint (#129, `InvalidCursor`).
        (
            "S6.1-invalid-cursor",
            "Patient?_cursor=not-a-cursor",
            400,
            "invalid",
            "invalid pagination cursor",
        ),
    ];
    for (row, path, status, issue, details) in rows {
        let answer = rest.get(path).await;
        spec(row, status, answer.code(), hfs);
        spec(&format!("{row}-issue"), issue, answer.issue(), hfs);
        if *details != "-" {
            spec(
                &format!("{row}-details"),
                details,
                answer.details_containing(details),
                hfs,
            );
        }
        if *status == 200 {
            spec(
                &format!("{row}-searchset"),
                "Bundle searchset",
                searchset(&answer),
                hfs,
            );
        }
    }

    // An unknown parameter is ignored (search.html#errors), and the self
    // link reports the search without it but with the parameters applied,
    // since a client reads that link to learn which were applied ...
    let ignored = rest.get("Patient?_id=absent&foo=bar").await;
    spec("S6.1-unknown-ignored", 200, ignored.code(), hfs);
    spec("S6.1-unknown-ignored-issue", "-", ignored.issue(), hfs);
    spec(
        "S6.1-unknown-ignored-searchset",
        "Bundle searchset",
        searchset(&ignored),
        hfs,
    );
    let self_link = ignored.body["link"]
        .as_array()
        .and_then(|links| links.iter().find(|link| link["relation"] == "self"))
        .and_then(|link| link["url"].as_str())
        .unwrap_or("-")
        .to_owned();
    spec(
        "S6.1-unknown-ignored-self-link-keeps-id",
        true,
        self_link.contains("_id=absent"),
        hfs,
    );
    spec(
        "S6.1-unknown-ignored-self-link-has-foo",
        false,
        self_link == "-" || self_link.contains("foo"),
        hfs,
    );
    // ... unless the client asks for strict handling.
    let strict = rest
        .send(
            rest.client
                .get(rest.url("Patient?foo=bar"))
                .header("Prefer", "handling=strict"),
        )
        .await;
    spec("S6.1-unknown-strict", 400, strict.code(), hfs);
    spec("S6.1-unknown-strict-issue", "invalid", strict.issue(), hfs);
    // `Prefer: handling=lenient` still answers 400 for a parameter type
    // Cassandra doesn't serve. That's today's upstream REST behaviour:
    // lenient is handled as no header (`crates/rest/src/middleware/prefer.rs:85`
    // checks only `strict`), and only unknown names are ignored.
    // search.html#errors says servers SHOULD ignore an unsupported parameter
    // under lenient, so this departs from a SHOULD (`coverage.md` section 6;
    // ADR-anastasiabryz-0009). HeliosSoftware/hfs#2594, open, would make this
    // a 200 that drops `name` from the query and the self link and reports
    // it, under lenient only (ADR-aacruzgon-0106). This row changes once
    // #2594 is in: #2594 reads `serves_search_param`, and Cassandra's
    // override, in since Step 6's last commit (#177), already answers `false`
    // for a string parameter. REST's search path doesn't ask the hook today.
    let lenient = rest
        .send(
            rest.client
                .get(rest.url("Patient?name=smith"))
                .header("Prefer", "handling=lenient"),
        )
        .await;
    spec("S6.1-lenient-string", 400, lenient.code(), hfs);
    spec("S6.1-lenient-string-issue", "invalid", lenient.issue(), hfs);
    spec(
        "S6.1-lenient-string-details",
        "unsupported search parameter type: string",
        lenient.details_containing("unsupported search parameter type: string"),
        hfs,
    );
}

/// Over the candidate cap: 422 `TooManyResults`, issue `processing`, never a
/// partial page (`coverage.md`, "candidate cap exceeded"; G27). Every distinct
/// `_id` value counts against the cap, and since #143's `a8272fb49` an `_id`
/// list over the cap is refused before any read, so these rows pin that early
/// refusal, with the budget's message. The budget itself is tested at backend
/// level (`past_the_cap_a_search_or_count_is_too_many_results`, `search.rs`).
///
/// REST refuses a search with more than 512 values with a 400 before the
/// backend runs (`MAX_SEARCH_VALUES`, HeliosSoftware/hfs#3287, in the fork
/// since the sync of 2026-12-28), so no `_id` list reaches the default cap of
/// 100,000 (ADR-anastasiabryz-0002). This `hfs` runs with the cap at 500, and
/// 501 absent ids exceed it.
async fn id_list_over_the_cap_through_rest(contact_point: &str) {
    let mut capped = Hfs::start_with(
        contact_point,
        &unique_tenant("step6-id-cap"),
        false,
        &[("HFS_CASSANDRA_SEARCH_MAX_CANDIDATES", "500".to_owned())],
    );
    capped.wait_until_serving().await;
    let rest = Rest::new(&capped);
    let hfs = rest.hfs;
    let over_cap = (0..501)
        .map(|i| format!("x{i}"))
        .collect::<Vec<_>>()
        .join(",");
    let too_many = rest
        .send(
            rest.client
                .post(rest.url("Patient/_search"))
                .header(CONTENT_TYPE, "application/x-www-form-urlencoded")
                .body(format!("_id={over_cap}")),
        )
        .await;
    spec("S6.1-over-the-cap", 422, too_many.code(), hfs);
    spec(
        "S6.1-over-the-cap-issue",
        "processing",
        too_many.issue(),
        hfs,
    );
    // REST puts the message in `issue[0].details.text`; it names the cap, so
    // the 422 is the cap's and not another refusal's.
    spec(
        "S6.1-over-the-cap-details",
        "Search returned 501 results, maximum is 500",
        too_many.body["issue"][0]["details"]["text"]
            .as_str()
            .unwrap_or("-"),
        hfs,
    );
}

/// Row 6a and ADR-aacruzgon-0091 through a real `hfs`: `[system]|` matches
/// "any element where the value of [system] matches the system property of
/// the Identifier or Coding" (search.html#token, the same in R4, R4B and R5),
/// and `Identifier.value` and `Coding.code` are optional, so an Identifier
/// with a system and no value, and a Coding with a system and no code, are
/// found by it. The index keeps a `token_system_index` row with code `''` for
/// each (ADR-aacruzgon-0091), and REST stores them as sent, since the shared
/// converter emits them (HeliosSoftware/hfs#3026, in the fork from #136 and
/// upstream's own code since the sync of 2026-11-30; ADR-aacruzgon-0103,
/// 0111). `[system]|[code]` and `[code]` are the
/// controls: they find only the resources that have a value or code. The
/// backend-level cases are `tests/cassandra/search_token.rs`'s
/// `cassandra_system_only_tokens_match_system_pipe`; these are the REST-level
/// test ADR-aacruzgon-0091 asks for once Step 6 serves `system|` (#130, #156).
async fn system_only_tokens_through_rest(rest: &Rest<'_>) {
    const MRN: &str = "http://hospital.example/mrn";
    const OTHER: &str = "http://hospital.example/other";
    const LOINC: &str = "http://loinc.org";
    let hfs = rest.hfs;
    let s = unique_suffix();
    let id = |name: &str| format!("so-{name}-{s}");
    let (sys_only, sys_value, other) = (id("a"), id("b"), id("c"));
    let (coding_sys_only, coding_coded) = (id("d"), id("e"));
    let seeds = [
        (
            format!("Patient/{sys_only}"),
            json!({"resourceType": "Patient", "id": sys_only,
                "identifier": [{"system": MRN}]}),
        ),
        (
            format!("Patient/{sys_value}"),
            json!({"resourceType": "Patient", "id": sys_value,
                "identifier": [{"system": MRN, "value": "123"}]}),
        ),
        (
            format!("Patient/{other}"),
            json!({"resourceType": "Patient", "id": other,
                "identifier": [{"system": OTHER, "value": "123"}]}),
        ),
        (
            format!("Observation/{coding_sys_only}"),
            json!({"resourceType": "Observation", "id": coding_sys_only, "status": "final",
                "code": {"coding": [{"system": LOINC}]}}),
        ),
        (
            format!("Observation/{coding_coded}"),
            json!({"resourceType": "Observation", "id": coding_coded, "status": "final",
                "code": {"coding": [{"system": LOINC, "code": "1234-5"}]}}),
        ),
    ];
    for ((path, body), name) in seeds.iter().zip(["a", "b", "c", "d", "e"]) {
        let answer = rest.put(path, body, &[]).await;
        spec(
            &format!("S6a-0091-seed-{name}"),
            true,
            answer.status.is_success(),
            hfs,
        );
    }

    // REST stored the system-only Identifier and Coding as sent.
    let stored = rest.get(&format!("Patient/{sys_only}")).await;
    spec(
        "S6a-0091-stored-identifier",
        json!([{"system": MRN}]),
        &stored.body["identifier"],
        hfs,
    );
    let stored = rest.get(&format!("Observation/{coding_sys_only}")).await;
    spec(
        "S6a-0091-stored-coding",
        json!([{"system": LOINC}]),
        &stored.body["code"]["coding"],
        hfs,
    );

    // `|` is sent as `%7C`, so the request names the separator exactly.
    let sorted = |ids: &[&String]| {
        let mut ids: Vec<&str> = ids.iter().map(|id| id.as_str()).collect();
        ids.sort_unstable();
        ids.join(",")
    };
    let rows = [
        (
            "S6a-0091-identifier-system-only",
            format!("Patient?identifier={MRN}%7C"),
            sorted(&[&sys_only, &sys_value]),
        ),
        (
            "S6a-0091-identifier-system-and-value",
            format!("Patient?identifier={MRN}%7C123"),
            sorted(&[&sys_value]),
        ),
        (
            "S6a-0091-identifier-other-system-only",
            format!("Patient?identifier={OTHER}%7C"),
            sorted(&[&other]),
        ),
        (
            "S6a-0091-identifier-value-control",
            "Patient?identifier=123".to_owned(),
            sorted(&[&sys_value, &other]),
        ),
        (
            "S6a-0091-code-system-only",
            format!("Observation?code={LOINC}%7C"),
            sorted(&[&coding_sys_only, &coding_coded]),
        ),
        (
            "S6a-0091-code-system-and-code-control",
            format!("Observation?code={LOINC}%7C1234-5"),
            sorted(&[&coding_coded]),
        ),
    ];
    for (row, path, expected) in rows {
        let answer = rest.get(&path).await;
        spec(row, 200, answer.code(), hfs);
        spec(
            &format!("{row}-searchset"),
            "Bundle searchset",
            searchset(&answer),
            hfs,
        );
        spec(&format!("{row}-ids"), expected, entry_ids(&answer), hfs);
    }
}

/// ADR-aacruzgon-0108 through a real `hfs`, with the candidate cap set to 5 by
/// `HFS_CASSANDRA_SEARCH_MAX_CANDIDATES` (#152) on a tenant of its own with six
/// `final` Observations, three for p2 and then three for p1. With
/// `_total=accurate` or `estimate`, a filtered search whose count passes the
/// cap gets its page, with `next` and no `Bundle.total`, on every page; so does
/// p1's compartment, whose page reads only p1's three, the newest, while its
/// count reads all six. The unfiltered type search keeps `total=6`, since its
/// count is never capped. `_count=0`, `_summary=count` and a page that itself
/// passes the cap stay 422 `processing` (ADR-aacruzgon-0112). A second `hfs` on
/// the same tenant with the cap at 10 gives each total, so the missing ones
/// come from the cap. The backend tests are in
/// `crates/persistence/src/backends/cassandra/search.rs`
/// (`a_total_past_the_cap_serves_the_page_without_it`).
async fn total_past_the_cap_serves_the_page_through_rest(contact_point: &str) {
    let tenant = unique_tenant("step6-total-cap");
    let cap = |max: &str| vec![("HFS_CASSANDRA_SEARCH_MAX_CANDIDATES", max.to_owned())];

    let mut capped = Hfs::start_with(contact_point, &tenant, false, &cap("5"));
    capped.wait_until_serving().await;
    let rest = Rest::new(&capped);
    let hfs = rest.hfs;
    // p1's ids sort after p2's, so p1's three are the newest even if two
    // writes share a millisecond (the order is `(last_updated, id)`, newest
    // first).
    let mut seeds = vec![
        (
            "Patient/p1".to_owned(),
            json!({"resourceType": "Patient", "id": "p1"}),
        ),
        (
            "Patient/p2".to_owned(),
            json!({"resourceType": "Patient", "id": "p2"}),
        ),
    ];
    for (patient, prefix) in [("p2", "cap-a"), ("p1", "cap-b")] {
        for n in 1..=3 {
            let id = format!("{prefix}{n}");
            seeds.push((
                format!("Observation/{id}"),
                json!({"resourceType": "Observation", "id": id, "status": "final",
                    "code": {"coding": [{"system": "http://loinc.org", "code": "CAP-1"}]},
                    "subject": {"reference": format!("Patient/{patient}")}}),
            ));
        }
    }
    for (path, body) in &seeds {
        let answer = rest.put(path, body, &[]).await;
        spec(
            &format!("S6.1-total-seed-{}", path.replace('/', "-")),
            true,
            answer.status.is_success(),
            hfs,
        );
    }

    let total = |answer: &Answer| {
        answer.body["total"]
            .as_u64()
            .map_or_else(|| "-".to_owned(), |total| total.to_string())
    };
    let entries = |answer: &Answer| {
        answer.body["entry"]
            .as_array()
            .map_or(0, |entries| entries.len())
    };
    let next = |answer: &Answer| {
        answer.body["link"]
            .as_array()
            .and_then(|links| links.iter().find(|link| link["relation"] == "next"))
            .and_then(|link| link["url"].as_str())
            .map(str::to_owned)
    };

    // The filtered search: the page and `next`, with no total, on both pages.
    for mode in ["accurate", "estimate"] {
        let row = format!("S6.1-total-{mode}-past-the-cap");
        let page = rest
            .get(&format!("Observation?status=final&_total={mode}&_count=2"))
            .await;
        spec(&row, 200, page.code(), hfs);
        spec(
            &format!("{row}-searchset"),
            "Bundle searchset",
            searchset(&page),
            hfs,
        );
        spec(&format!("{row}-entries"), 2, entries(&page), hfs);
        spec(&format!("{row}-total"), "-", total(&page), hfs);
        let next_url = next(&page);
        spec(&format!("{row}-next"), true, next_url.is_some(), hfs);
        let second = rest
            .send(rest.client.get(next_url.unwrap_or_default()))
            .await;
        spec(&format!("{row}-page-2"), 200, second.code(), hfs);
        spec(&format!("{row}-page-2-entries"), 2, entries(&second), hfs);
        spec(&format!("{row}-page-2-total"), "-", total(&second), hfs);
    }
    // The unfiltered type search's count is never capped.
    let unfiltered = rest.get("Observation?_total=accurate&_count=2").await;
    spec("S6.1-total-unfiltered", 200, unfiltered.code(), hfs);
    spec("S6.1-total-unfiltered-total", 6, total(&unfiltered), hfs);
    // p1's compartment: its page, the newest three, fits; its count does not.
    let compartment = rest
        .get("Patient/p1/Observation?_total=accurate&_count=2")
        .await;
    spec(
        "S6.1-total-compartment-past-the-cap",
        200,
        compartment.code(),
        hfs,
    );
    spec(
        "S6.1-total-compartment-past-the-cap-ids",
        "cap-b2,cap-b3",
        entry_ids(&compartment),
        hfs,
    );
    spec(
        "S6.1-total-compartment-past-the-cap-total",
        "-",
        total(&compartment),
        hfs,
    );
    // Where the count is the answer, or the page itself passes the cap: 422.
    for (row, path) in [
        (
            "S6.1-total-count-zero-past-the-cap",
            "Observation?status=final&_total=accurate&_count=0",
        ),
        (
            "S6.1-total-summary-count-past-the-cap",
            "Observation?status=final&_total=accurate&_summary=count",
        ),
        (
            "S6.1-total-page-past-the-cap",
            "Observation?status=final&_count=6",
        ),
    ] {
        let refused = rest.get(path).await;
        spec(row, 422, refused.code(), hfs);
        spec(&format!("{row}-issue"), "processing", refused.issue(), hfs);
    }
    drop(rest);
    drop(capped);

    // The control: the same tenant with the cap at 10.
    let mut wide = Hfs::start_with(contact_point, &tenant, false, &cap("10"));
    wide.wait_until_serving().await;
    let rest = Rest::new(&wide);
    let hfs = rest.hfs;
    for (row, path, expected) in [
        (
            "S6.1-total-under-the-cap",
            "Observation?status=final&_total=accurate&_count=2",
            "6",
        ),
        (
            "S6.1-total-compartment-under-the-cap",
            "Patient/p1/Observation?_total=accurate&_count=2",
            "3",
        ),
        (
            "S6.1-total-count-zero-under-the-cap",
            "Observation?status=final&_total=accurate&_count=0",
            "6",
        ),
        (
            "S6.1-total-summary-count-under-the-cap",
            "Observation?status=final&_total=accurate&_summary=count",
            "6",
        ),
    ] {
        let answer = rest.get(path).await;
        spec(row, 200, answer.code(), hfs);
        spec(&format!("{row}-total"), expected, total(&answer), hfs);
    }
    let page = rest.get("Observation?status=final&_count=6").await;
    spec("S6.1-total-page-under-the-cap", 200, page.code(), hfs);
    spec(
        "S6.1-total-page-under-the-cap-entries",
        6,
        entries(&page),
        hfs,
    );
}

// Step 6's scope rows (C7, HeliosSoftware/hfs#2501; #127 rows 4c and 4d).

/// The test tokens' issuer, audience and key id. The key is `helios-auth`'s
/// test key, `crates/auth/tests/data/test_rsa_key.pem`; [`JWK_N`] and
/// [`JWK_E`] are its public half, as `crates/auth/tests/jwks_bearer_e2e.rs:24-25`
/// has them.
const SCOPE_ISSUER: &str = "https://hfs-cassandra-scope.invalid";
const SCOPE_AUDIENCE: &str = "hfs-cassandra-scope";
const SCOPE_KID: &str = "hfs-cassandra-scope-key";
const JWK_N: &str = "zbeWVBfqrPsdF1phb2EB5hxjz1EMb5WT4MnhMatFnNFquEZIcgXG1DBAUICEZLQM8gRj9kZ83YA1cFhUtkgUx1qMio8YkKweLV6r8RAqnuxrS5Khm4a25M85qB5MhGoCLZgGtla9lJ79mjVN5XBqD7sPL0ENN1GPcnus1I6WF-E-5Uiih-QWsQVlGeUqMH81vTBLemDxvMQv-TiKZP3LHH_T41G1FfyF-rlbkj7WXGkbqG_WvR4FKeRm1X2_RRVw87h2j1lfK4AiUKs4h_DqwqZju3fgOH_0MHj2RKCu0wo0cTx8mQGbLCNSb-sRoWRnWGpGPphI9xVS8znuPB1JYQ";
const JWK_E: &str = "AQAB";

/// Serves the JWKS at `http://127.0.0.1:<port>/jwks` on a thread of its own,
/// for the rest of the test binary's life, and returns that URL. `hfs`
/// fetches it before it serves (`crates/hfs/src/main.rs:1944`), so it is up
/// before [`Hfs::start_with`]. Every request gets the key set.
fn serve_jwks() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind the JWKS port");
    let url = format!(
        "http://{}/jwks",
        listener.local_addr().expect("the JWKS address")
    );
    let body = json!({"keys": [{"kty": "RSA", "kid": SCOPE_KID, "use": "sig",
        "alg": "RS256", "n": JWK_N, "e": JWK_E}]})
    .to_string();
    thread::spawn(move || {
        for mut stream in listener.incoming().flatten() {
            let _ = stream.read(&mut [0u8; 4096]);
            let _ = write!(
                stream,
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n\
                 Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
        }
    });
    url
}

/// The variables that turn auth on, for [`Hfs::start_with`]. `hfs` refuses
/// an enabled config without the JWKS URL or the issuer
/// (`crates/auth/src/config.rs:284-299`); the audience is optional, and set
/// so every token is checked against it.
fn auth_env(jwks_url: &str) -> Vec<(&'static str, String)> {
    vec![
        ("HFS_AUTH_ENABLED", "true".into()),
        ("HFS_AUTH_JWKS_URL", jwks_url.into()),
        ("HFS_AUTH_ISSUER", SCOPE_ISSUER.into()),
        ("HFS_AUTH_AUDIENCE", SCOPE_AUDIENCE.into()),
    ]
}

/// An RS256 token granting `scope`, with `patient` as its launch patient
/// (`HFS_AUTH_PATIENT_CLAIM`'s default claim). No tenant claim: a claimless
/// token whose request names no tenant is served from `HFS_DEFAULT_TENANT`
/// (`crates/rest/src/extractors/tenant.rs:286-330`), the test's own.
fn token(scope: &str, patient: Option<&str>) -> String {
    let pem = include_bytes!("../../auth/tests/data/test_rsa_key.pem");
    let key = jsonwebtoken::EncodingKey::from_rsa_pem(pem).expect("an RSA PEM");
    let mut header = jsonwebtoken::Header::new(jsonwebtoken::Algorithm::RS256);
    header.kid = Some(SCOPE_KID.to_owned());
    let mut claims = json!({"sub": format!("scope-test {scope}"), "iss": SCOPE_ISSUER,
        "aud": SCOPE_AUDIENCE, "exp": jsonwebtoken::get_current_timestamp() + 3600,
        "scope": scope});
    if let Some(patient) = patient {
        claims["patient"] = json!(patient);
    }
    jsonwebtoken::encode(&header, &claims, &key).expect("sign the test token")
}

/// Upstream's three tokens for these rows
/// (`crates/rest/tests/common/patient_scope.rs:36-51`, `:67-74`).
struct Tokens {
    /// `system/*.cruds`: writes the fixtures, and stands for a caller no
    /// scope confines.
    system: String,
    /// `patient/*.rs` with `patient` p1: p1's app.
    p1_read: String,
    /// `user/Patient.rs` only: no scope for any other type.
    patient_only: String,
}

impl Tokens {
    fn new() -> Self {
        Self {
            system: token("system/*.cruds", None),
            p1_read: token("patient/*.rs", Some("p1")),
            patient_only: token("user/Patient.rs", None),
        }
    }
}

/// Serves the JWKS, starts `hfs` with auth on under a fresh tenant, and
/// waits until it serves. `/metadata` is exempt from auth
/// (`crates/rest/src/middleware/auth.rs:64`), so the wait is unchanged.
async fn start_with_auth(contact_point: &str, test: &str) -> Hfs {
    let jwks = serve_jwks();
    let mut hfs = Hfs::start_with(contact_point, &unique_tenant(test), false, &auth_env(&jwks));
    hfs.wait_until_serving().await;
    hfs
}

/// Step 6's scope rows (#127 rows 4c and 4d; `coverage.md` C7): a token
/// with only `user/Patient.rs` is refused a `_has` through Observation with
/// 403, before any search reaches the backend, and a request without a token
/// is 401 (case 3); under p1's token, the `focus` `_has` and the chain
/// through an identifier answer 200 and empty, and the system caller gets p1
/// (cases 1, 2 and 4). Its `hfs` runs with auth on, against a JWKS this test
/// serves.
#[tokio::test]
async fn step6_scope_rows_through_rest() {
    let _lock;
    let _container;
    let contact_point = match test_url() {
        Some(url) => url,
        None => {
            _lock = CONTAINER_LOCK.lock().await;
            let Some(node) = OwnNode::start().await else {
                return;
            };
            let contact_point = node.contact_point();
            _container = node;
            contact_point
        }
    };
    let hfs = start_with_auth(&contact_point, "step6-scope").await;
    let rest = Rest::new(&hfs);
    let tokens = Tokens::new();
    seed_scope_fixtures(&rest, &tokens).await;
    scope_wiring_through_rest(&rest, &tokens).await;
    scope_has_without_its_scope_through_rest(&rest, &tokens).await;
    scope_has_through_focus_through_rest(&rest, &tokens).await;
    scope_chain_through_identifier_through_rest(&rest, &tokens).await;
}

/// p1 and p2, each with an MRN; `o-leak`, p2's Observation, which names p1
/// only as its `focus`; and `o-perf`, whose subject is p2 and whose
/// `performer` is p1. R4's Patient CompartmentDefinition puts an Observation
/// in a patient's compartment through `subject` and `performer` only, so
/// `o-leak` is p2's, not p1's, and `o-perf` is in both. `o-perf` is the one
/// Observation in p1's compartment whose subject is p2, so case 4 finds it
/// if its Patient hop isn't pinned to p1. Written with the system token as
/// `PUT`s, as upstream's `seed` and `o-leak` are
/// (`crates/rest/tests/common/patient_scope.rs:342-380`, `:797-807`); the
/// MRNs and `o-perf` are new, for case 4.
async fn seed_scope_fixtures(rest: &Rest<'_>, tokens: &Tokens) {
    let mrn = |value: &str| json!([{"system": "http://example.org/mrn", "value": value}]);
    for (path, body) in [
        (
            "Patient/p1",
            json!({"resourceType": "Patient", "id": "p1",
                "name": [{"family": "One"}], "identifier": mrn("mrn-p1")}),
        ),
        (
            "Patient/p2",
            json!({"resourceType": "Patient", "id": "p2",
                "name": [{"family": "Two"}], "identifier": mrn("mrn-p2")}),
        ),
        (
            "Observation/o-leak",
            json!({"resourceType": "Observation", "id": "o-leak", "status": "final",
                "code": {"coding": [{"system": "http://loinc.org", "code": "LEAK-1"}]},
                "subject": {"reference": "Patient/p2"},
                "focus": [{"reference": "Patient/p1"}]}),
        ),
        (
            "Observation/o-perf",
            json!({"resourceType": "Observation", "id": "o-perf", "status": "final",
                "code": {"coding": [{"system": "http://loinc.org", "code": "PERF-1"}]},
                "subject": {"reference": "Patient/p2"},
                "performer": [{"reference": "Patient/p1"}]}),
        ),
    ] {
        let answer = rest.put_as(&tokens.system, path, &body).await;
        spec(
            &format!("S6-scope-seed-{}", path.replace('/', "-")),
            true,
            answer.status.is_success(),
            rest.hfs,
        );
    }
}

/// Auth is on: no token is 401 `login` (`crates/rest/src/middleware/auth.rs:161`),
/// and p1's token reaches the backend for p1's own `Patient?_id=p1`.
async fn scope_wiring_through_rest(rest: &Rest<'_>, tokens: &Tokens) {
    let hfs = rest.hfs;
    let none = rest.get("Patient?_id=p1").await;
    spec("S6-scope-no-token", 401, none.code(), hfs);
    spec("S6-scope-no-token-issue", "login", none.issue(), hfs);
    spec(
        "S6-scope-no-token-details",
        "Missing Authorization header",
        none.details_containing("Missing Authorization header"),
        hfs,
    );
    let own = rest.get_as(&tokens.p1_read, "Patient?_id=p1").await;
    spec("S6-scope-p1-own", 200, own.code(), hfs);
    spec(
        "S6-scope-p1-own-searchset",
        "Bundle searchset",
        searchset(&own),
        hfs,
    );
    spec("S6-scope-p1-own-ids", "p1", entry_ids(&own), hfs);
}

/// Case 3 (#127 row 4c, C7): a token with no Observation scope can't ask
/// about Observations through a `_has` either. REST's hop guard refuses it
/// (`crates/rest/src/chain_access.rs:93-113`), as `Forbidden`
/// (`crates/rest/src/error.rs:1191`): a search that fails answers 4xx with
/// an OperationOutcome (R4 search.html#errors). Upstream asserts the same
/// (`patient_scope.rs:842-852`).
async fn scope_has_without_its_scope_through_rest(rest: &Rest<'_>, tokens: &Tokens) {
    let hfs = rest.hfs;
    let refused = rest
        .get_as(
            &tokens.patient_only,
            "Patient?_has:Observation:subject:code=8867-4",
        )
        .await;
    spec("S6-scope-has-no-scope", 403, refused.code(), hfs);
    spec(
        "S6-scope-has-no-scope-outcome",
        "OperationOutcome",
        refused.body["resourceType"].as_str().unwrap_or("-"),
        hfs,
    );
    spec(
        "S6-scope-has-no-scope-issue",
        "forbidden",
        refused.issue(),
        hfs,
    );
    spec(
        "S6-scope-has-no-scope-details",
        "search through Observation is not permitted",
        refused.details_containing("search through Observation is not permitted"),
        hfs,
    );
    // The token itself works: only the hop is refused.
    let direct = rest.get_as(&tokens.patient_only, "Patient?_id=p1").await;
    spec("S6-scope-has-no-scope-direct", 200, direct.code(), hfs);
    spec(
        "S6-scope-has-no-scope-direct-searchset",
        "Bundle searchset",
        searchset(&direct),
        hfs,
    );
    spec(
        "S6-scope-has-no-scope-direct-ids",
        "p1",
        entry_ids(&direct),
        hfs,
    );
}

/// Cases 1 and 2 (#127 row 4c, C7): under p1's token, the `focus` `_has` is
/// confined like the direct search, so it doesn't find `o-leak`, which isn't
/// in p1's compartment; the system caller, whom no scope confines, gets p1
/// (`patient_scope.rs:808-819`).
async fn scope_has_through_focus_through_rest(rest: &Rest<'_>, tokens: &Tokens) {
    let hfs = rest.hfs;
    let direct = rest
        .get_as(&tokens.p1_read, "Observation?code=LEAK-1")
        .await;
    spec("S6-scope-focus-direct", 200, direct.code(), hfs);
    spec(
        "S6-scope-focus-direct-searchset",
        "Bundle searchset",
        searchset(&direct),
        hfs,
    );
    spec("S6-scope-focus-direct-ids", "-", entry_ids(&direct), hfs);
    let has = "Patient?_has:Observation:focus:code=LEAK-1";
    let confined = rest.get_as(&tokens.p1_read, has).await;
    spec("S6-scope-focus-p1", 200, confined.code(), hfs);
    spec(
        "S6-scope-focus-p1-searchset",
        "Bundle searchset",
        searchset(&confined),
        hfs,
    );
    spec("S6-scope-focus-p1-ids", "-", entry_ids(&confined), hfs);
    let unconfined = rest.get_as(&tokens.system, has).await;
    spec("S6-scope-focus-system", 200, unconfined.code(), hfs);
    spec(
        "S6-scope-focus-system-searchset",
        "Bundle searchset",
        searchset(&unconfined),
        hfs,
    );
    spec(
        "S6-scope-focus-system-ids",
        "p1",
        entry_ids(&unconfined),
        hfs,
    );
}

/// Case 4 (#127 row 4c, C7): under p1's token, a chain through an identifier
/// p2 has and one no Patient has answer the same, 200 and empty, so the
/// answer says nothing about p2. Each is checked whole: 501 twice would also
/// be "the same answer".
async fn scope_chain_through_identifier_through_rest(rest: &Rest<'_>, tokens: &Tokens) {
    let hfs = rest.hfs;
    for (row, mrn) in [("p2", "mrn-p2"), ("none", "mrn-none")] {
        let path = format!("Observation?subject:Patient.identifier=http://example.org/mrn%7C{mrn}");
        let answer = rest.get_as(&tokens.p1_read, &path).await;
        spec(&format!("S6-scope-chain-{row}"), 200, answer.code(), hfs);
        spec(
            &format!("S6-scope-chain-{row}-searchset"),
            "Bundle searchset",
            searchset(&answer),
            hfs,
        );
        spec(
            &format!("S6-scope-chain-{row}-ids"),
            "-",
            entry_ids(&answer),
            hfs,
        );
    }
}

/// Roadmap row 6.5: live tenant counts through the console and the admin
/// endpoint's tenant-registry gate.
#[tokio::test]
async fn step6_tenant_discovery_through_rest() {
    let _lock;
    let _container;
    let contact_point = match test_url() {
        Some(url) => url,
        None => {
            _lock = CONTAINER_LOCK.lock().await;
            let Some(node) = OwnNode::start().await else {
                return;
            };
            let contact_point = node.contact_point();
            _container = node;
            contact_point
        }
    };

    let base = unique_tenant("step6-tenant-discovery");
    let [data, b, c, short, long] =
        ["data", "b", "c", "dat", "data-x"].map(|suffix| format!("{base}-{suffix}"));
    let mut hfs = Hfs::start(&contact_point, &base, false);
    hfs.wait_until_serving().await;
    let rest = Rest::new(&hfs);

    for (tenant, id) in [
        (&data, "p1"),
        (&data, "p2"),
        (&data, "p3"),
        (&b, "p1"),
        (&c, "p1"),
    ] {
        let created = rest
            .put(
                &format!("Patient/{id}"),
                &patient(id, "Tenant discovery"),
                &[("X-Tenant-ID", tenant)],
            )
            .await;
        assert_eq!(
            created.status,
            StatusCode::CREATED,
            "{tenant}/{id}: {}",
            created.body
        );
    }
    let deleted = rest.delete("Patient/p1", &[("X-Tenant-ID", &c)]).await;
    assert_eq!(deleted.status, StatusCode::NO_CONTENT, "{}", deleted.body);

    let console = rest.get("console/metrics/tenants").await;
    assert_eq!(console.status, StatusCode::OK, "{}", console.body);
    assert!(console.body.get("resources_evidence").is_none());
    let rows = console.body["tenants"].as_array().expect("tenant rows");
    let resources_for = |id: &str| {
        let mut matching = rows.iter().filter(|row| row["tenant"].as_str() == Some(id));
        let row = matching.next();
        assert!(matching.next().is_none(), "duplicate rows for tenant {id}");
        row.map(|row| row["resources"].as_u64().expect("a live resource count"))
    };
    assert_eq!(resources_for(&data), Some(3), "tenant {data}");
    assert_eq!(resources_for(&b), Some(1), "tenant {b}");
    assert!(matches!(resources_for(&c), None | Some(0)), "tenant {c}");
    assert_eq!(resources_for(&short), None, "look-alike tenant {short}");
    assert_eq!(resources_for(&long), None, "look-alike tenant {long}");

    let admin = rest.get("admin/tenants").await;
    assert_eq!(admin.status, StatusCode::NOT_IMPLEMENTED, "{}", admin.body);
    assert_eq!(admin.issue(), "not-supported", "{}", admin.body);
}

/// The ids of a searchset's entries other than `include` and `outcome`
/// ones, sorted and comma-joined, or `-` when there are none.
fn entry_ids(answer: &Answer) -> String {
    let mut ids: Vec<&str> = answer.body["entry"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|e| e["search"]["mode"] != "include" && e["search"]["mode"] != "outcome")
        .filter_map(|e| e["resource"]["id"].as_str())
        .collect();
    ids.sort_unstable();
    if ids.is_empty() {
        "-".to_owned()
    } else {
        ids.join(",")
    }
}

/// A body's `resourceType` and `type`, as `"Bundle searchset"` for a search
/// result, so a 200 that is not a searchset fails its row.
fn searchset(answer: &Answer) -> String {
    format!(
        "{} {}",
        answer.body["resourceType"].as_str().unwrap_or("-"),
        answer.body["type"].as_str().unwrap_or("-")
    )
}

/// One printed, then asserted, spec check. The line is read back by
/// `.github/scripts/ci-report.py`'s `PAIR` regex, which takes a bare value
/// only up to whitespace, `"` or `]`, so `spec_value` quotes the values that
/// need it.
fn spec(row: &str, expected: impl std::fmt::Display, got: impl std::fmt::Display, hfs: &Hfs) {
    let (expected, got) = (expected.to_string(), got.to_string());
    println!(
        "[spec row={row} expected={} got={}]",
        spec_value(&expected),
        spec_value(&got)
    );
    assert_eq!(
        got,
        expected,
        "spec row {row}; hfs output:\n{}",
        hfs.output()
    );
}

/// A `[spec …]` value as `ci-report.py` reads it whole: JSON-quoted when it
/// is empty or holds whitespace or `]`, bare otherwise. A bare `"` is left
/// alone, so a weak ETag stays `W/"1"`, as the parser's own test pins it.
fn spec_value(value: &str) -> String {
    if value.is_empty() || value.contains(|c: char| c.is_whitespace() || c == ']') {
        serde_json::Value::from(value).to_string()
    } else {
        value.to_string()
    }
}

/// A response's status, headers and body, read once.
struct Answer {
    status: StatusCode,
    headers: reqwest::header::HeaderMap,
    body: Value,
    /// The body's length in bytes, before any JSON parse.
    len: usize,
}

impl Answer {
    async fn of(response: reqwest::Response) -> Self {
        let status = response.status();
        let headers = response.headers().clone();
        let bytes = response.bytes().await.expect("read the body");
        let body = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
        Self {
            status,
            headers,
            body,
            len: bytes.len(),
        }
    }

    fn code(&self) -> u16 {
        self.status.as_u16()
    }

    /// A header's value, or `-` when absent.
    fn header(&self, name: reqwest::header::HeaderName) -> String {
        self.headers
            .get(&name)
            .map(|v| v.to_str().expect("an ASCII header").to_owned())
            .unwrap_or_else(|| "-".to_owned())
    }

    /// `fragment` when the first issue's `details.text` contains it, and
    /// otherwise the whole text (or `-`), so a mismatch prints what came back.
    fn details_containing(&self, fragment: &str) -> String {
        let text = self.body["issue"][0]["details"]["text"]
            .as_str()
            .unwrap_or("-");
        if text.contains(fragment) {
            fragment.to_owned()
        } else {
            text.to_owned()
        }
    }

    /// The first issue's `code` of an OperationOutcome body, or `-`.
    fn issue(&self) -> String {
        self.body["issue"][0]["code"]
            .as_str()
            .unwrap_or("-")
            .to_owned()
    }
}

/// `hfs`'s REST surface for these checks.
struct Rest<'a> {
    hfs: &'a Hfs,
    client: reqwest::Client,
}

impl<'a> Rest<'a> {
    fn new(hfs: &'a Hfs) -> Self {
        Self {
            hfs,
            client: http(),
        }
    }

    fn url(&self, path: &str) -> String {
        format!("{}/{path}", self.hfs.base)
    }

    async fn send(&self, request: reqwest::RequestBuilder) -> Answer {
        Answer::of(request.send().await.expect("the request is answered")).await
    }

    async fn get(&self, path: &str) -> Answer {
        self.send(self.client.get(self.url(path))).await
    }

    /// `GET` of a whole URL, such as a bundle's `next` link.
    async fn get_url(&self, url: &str) -> Answer {
        self.send(self.client.get(url)).await
    }

    /// [`Rest::get`] with `token` as the bearer.
    async fn get_as(&self, token: &str, path: &str) -> Answer {
        self.send(self.client.get(self.url(path)).bearer_auth(token))
            .await
    }

    /// `PUT` with `token` as the bearer.
    async fn put_as(&self, token: &str, path: &str, body: &Value) -> Answer {
        self.send(
            self.client
                .put(self.url(path))
                .bearer_auth(token)
                .header(CONTENT_TYPE, "application/fhir+json")
                .json(body),
        )
        .await
    }

    async fn head(&self, path: &str) -> Answer {
        self.send(self.client.head(self.url(path))).await
    }

    async fn post(&self, path: &str, body: &Value) -> Answer {
        self.send(
            self.client
                .post(self.url(path))
                .header(CONTENT_TYPE, "application/fhir+json")
                .json(body),
        )
        .await
    }

    /// `PUT`, with each `(name, value)` of `headers` added.
    async fn put(&self, path: &str, body: &Value, headers: &[(&str, &str)]) -> Answer {
        let mut request = self
            .client
            .put(self.url(path))
            .header(CONTENT_TYPE, "application/fhir+json")
            .json(body);
        for (name, value) in headers {
            request = request.header(*name, *value);
        }
        self.send(request).await
    }

    async fn delete(&self, path: &str, headers: &[(&str, &str)]) -> Answer {
        let mut request = self.client.delete(self.url(path));
        for (name, value) in headers {
            request = request.header(*name, *value);
        }
        self.send(request).await
    }

    async fn patch(
        &self,
        path: &str,
        content_type: &str,
        body: &Value,
        headers: &[(&str, &str)],
    ) -> Answer {
        let mut request = self
            .client
            .patch(self.url(path))
            .header(CONTENT_TYPE, content_type)
            .body(body.to_string());
        for (name, value) in headers {
            request = request.header(*name, *value);
        }
        self.send(request).await
    }
}

/// A JSON value as a spec line shows it: a string without its quotes.
fn text(value: &Value) -> String {
    value
        .as_str()
        .map(str::to_owned)
        .unwrap_or_else(|| value.to_string())
}

fn patient(id: &str, family: &str) -> Value {
    json!({"resourceType": "Patient", "id": id, "name": [{"family": family}]})
}

/// `meta.lastUpdated` of a body, as Unix seconds.
fn last_updated_seconds(body: &Value) -> i64 {
    let instant = body["meta"]["lastUpdated"]
        .as_str()
        .unwrap_or_else(|| panic!("no meta.lastUpdated: {body}"));
    chrono::DateTime::parse_from_rfc3339(instant)
        .unwrap_or_else(|e| panic!("meta.lastUpdated {instant}: {e}"))
        .timestamp()
}

/// PUT as create and as update, client `meta` ignored, `Prefer`, a stale
/// `If-Match` on PUT and DELETE, HEAD (matrix rows U-7, U-8, U-3, C-2, G4,
/// CC-4, G13; T-5, T-6, T-7, T-12).
async fn update_through_rest(rest: &Rest<'_>, suffix: &str) {
    let hfs = rest.hfs;
    let id = format!("s3-put-{suffix}");
    let path = format!("Patient/{id}");

    // R4 #update: a PUT to an id that does not exist creates it: 201, with
    // the versioned Location (#create's "SHALL also return a Location") and
    // the ETag.
    let created = rest.put(&path, &patient(&id, "One"), &[]).await;
    spec("U-7:put-new", 201, created.code(), hfs);
    spec(
        "U-8:location",
        format!("{}/{path}/_history/1", hfs.base),
        created.header(LOCATION),
        hfs,
    );
    spec("CC-2:etag", "W/\"1\"", created.header(ETAG), hfs);
    assert_serves_test_version(&rest.get(&path).await.header(CONTENT_TYPE), hfs);
    // R4 #prefer: with no `Prefer`, the server may return the resource, but
    // never an OperationOutcome; Helios returns the resource.
    spec(
        "G4:default-body",
        "Patient",
        created.body["resourceType"].as_str().unwrap_or("-"),
        hfs,
    );

    // R4 #update: "200 OK HTTP status code if the resource was updated …
    // with a Last-Modified header, and an ETag header which contains the new
    // versionId". No Location on a 200 (R4: "If the resource was created").
    // The two `U-8` rows assert R4's `Location` rule under every FHIR version,
    // because the shared REST layer answers that way, although R5's and R6's
    // `#update` (https://hl7.org/fhir/R5/http.html#update) puts a `Location`
    // on every successful update and their `#upsert`
    // (https://hl7.org/fhir/R5/http.html#upsert) makes a created resource's
    // `Location` the URL of the PUT.
    let updated = rest.put(&path, &patient(&id, "Two"), &[]).await;
    spec("U-7:put-existing", 200, updated.code(), hfs);
    spec("U-7:etag", "W/\"2\"", updated.header(ETAG), hfs);
    spec("U-8:no-location", "-", updated.header(LOCATION), hfs);
    let last_modified = chrono::DateTime::parse_from_rfc2822(&updated.header(LAST_MODIFIED))
        .unwrap_or_else(|e| panic!("Last-Modified {}: {e}", updated.header(LAST_MODIFIED)))
        .timestamp();
    spec(
        "U-7:last-modified",
        last_updated_seconds(&updated.body),
        last_modified,
        hfs,
    );
    spec(
        "U-4:versionId",
        "2",
        text(&updated.body["meta"]["versionId"]),
        hfs,
    );

    // R4 #update and #create: "the server SHALL ignore the provided versionId
    // and lastUpdated values", on PUT and on POST.
    let mut with_meta = patient(&id, "Three");
    with_meta["meta"] = json!({"versionId": "99", "lastUpdated": "2001-01-01T00:00:00Z"});
    let put_meta = rest.put(&path, &with_meta, &[]).await;
    spec("U-3:put", 200, put_meta.code(), hfs);
    spec(
        "U-3:versionId",
        "3",
        text(&put_meta.body["meta"]["versionId"]),
        hfs,
    );
    spec(
        "U-3:lastUpdated-not-2001",
        true,
        last_updated_seconds(&put_meta.body) > 978_307_200,
        hfs,
    );
    let reread_put = rest.get(&path).await;
    spec(
        "U-3:read-versionId",
        "3",
        text(&reread_put.body["meta"]["versionId"]),
        hfs,
    );
    spec(
        "U-3:read-lastUpdated-not-2001",
        true,
        last_updated_seconds(&reread_put.body) > 978_307_200,
        hfs,
    );
    let mut post_meta = json!({"resourceType": "Patient", "name": [{"family": "Posted"}]});
    post_meta["meta"] = json!({"versionId": "99", "lastUpdated": "2001-01-01T00:00:00Z"});
    let posted = rest.post("Patient", &post_meta).await;
    spec("C-2:post", 201, posted.code(), hfs);
    spec(
        "C-2:versionId",
        "1",
        text(&posted.body["meta"]["versionId"]),
        hfs,
    );
    let posted_id = posted.body["id"]
        .as_str()
        .expect("the POST's id")
        .to_owned();
    let reread = rest.get(&format!("Patient/{posted_id}")).await;
    spec(
        "C-2:read-versionId",
        "1",
        text(&reread.body["meta"]["versionId"]),
        hfs,
    );
    spec(
        "C-2:read-lastUpdated-not-2001",
        true,
        last_updated_seconds(&reread.body) > 978_307_200,
        hfs,
    );

    // R4 #prefer: "Servers SHOULD honor this header": no body for minimal,
    // an OperationOutcome when asked for one.
    let minimal = rest
        .put(
            &path,
            &patient(&id, "Four"),
            &[("Prefer", "return=minimal")],
        )
        .await;
    spec("G4:minimal-status", 200, minimal.code(), hfs);
    spec("G4:minimal-body-bytes", 0, minimal.len, hfs);
    spec("G4:minimal-etag", "W/\"4\"", minimal.header(ETAG), hfs);
    let outcome = rest
        .put(
            &path,
            &patient(&id, "Five"),
            &[("Prefer", "return=OperationOutcome")],
        )
        .await;
    spec("G4:outcome-status", 200, outcome.code(), hfs);
    spec(
        "G4:outcome-body",
        "OperationOutcome",
        outcome.body["resourceType"].as_str().unwrap_or("-"),
        hfs,
    );
    spec("G4:outcome-etag", "W/\"5\"", outcome.header(ETAG), hfs);

    // R4 #concurrency: "If the version id given in the If-Match header does
    // not match, the server returns a 412 Precondition Failed status code
    // instead of updating the resource." DELETE honours it the same way.
    let stale_put = rest
        .put(&path, &patient(&id, "Stale"), &[("If-Match", "W/\"1\"")])
        .await;
    spec("CC-4:put-stale", 412, stale_put.code(), hfs);
    let stale_delete = rest.delete(&path, &[("If-Match", "W/\"1\"")]).await;
    spec("CC-4:delete-stale", 412, stale_delete.code(), hfs);
    let still = rest.get(&path).await;
    spec("CC-4:unchanged-status", 200, still.code(), hfs);
    spec("CC-4:unchanged-etag", "W/\"5\"", still.header(ETAG), hfs);
    spec(
        "CC-4:unchanged-body",
        "Five",
        still.body["name"][0]["family"].as_str().unwrap_or("-"),
        hfs,
    );
    let matching = rest
        .put(&path, &patient(&id, "Six"), &[("If-Match", "W/\"5\"")])
        .await;
    spec("CC-4:put-matching", 200, matching.code(), hfs);
    spec(
        "CC-4:put-matching-etag",
        "W/\"6\"",
        matching.header(ETAG),
        hfs,
    );

    // R4 #head: "same response as a GET, but with no body".
    let head = rest.head(&path).await;
    spec("G13:head-status", 200, head.code(), hfs);
    spec("G13:head-etag", "W/\"6\"", head.header(ETAG), hfs);
    spec("G13:head-body-bytes", 0, head.len, hfs);
}

/// PATCH goes through `update` (D17): JSON Patch and FHIRPath Patch, a stale
/// `If-Match`, and a PATCH of a deleted resource, which never revives it
/// (matrix row CC-11; T-11).
async fn patch_through_rest(rest: &Rest<'_>, suffix: &str) {
    let hfs = rest.hfs;
    let id = format!("s3-patch-{suffix}");
    let path = format!("Patient/{id}");
    let created = rest.put(&path, &patient(&id, "Original"), &[]).await;
    spec("CC-11:setup", 201, created.code(), hfs);

    let json_patch = json!([{"op": "replace", "path": "/name/0/family", "value": "JsonPatched"}]);
    let patched = rest
        .patch(&path, "application/json-patch+json", &json_patch, &[])
        .await;
    spec("CC-11:json-patch", 200, patched.code(), hfs);
    spec(
        "CC-11:json-patch-etag",
        "W/\"2\"",
        patched.header(ETAG),
        hfs,
    );
    spec(
        "CC-11:json-patch-body",
        "JsonPatched",
        patched.body["name"][0]["family"].as_str().unwrap_or("-"),
        hfs,
    );

    let fhirpath_patch = json!({"resourceType": "Parameters", "parameter": [{"name": "operation", "part": [
        {"name": "type", "valueCode": "replace"},
        {"name": "path", "valueString": "Patient.active"},
        {"name": "value", "valueBoolean": true}
    ]}]});
    let mut with_active = patient(&id, "JsonPatched");
    with_active["active"] = json!(false);
    let reset = rest
        .put(&path, &with_active, &[("If-Match", "W/\"2\"")])
        .await;
    spec("CC-11:setup-active", 200, reset.code(), hfs);
    let patched = rest
        .patch(&path, "application/fhir+json", &fhirpath_patch, &[])
        .await;
    spec("CC-11:fhirpath-patch", 200, patched.code(), hfs);
    spec(
        "CC-11:fhirpath-patch-etag",
        "W/\"4\"",
        patched.header(ETAG),
        hfs,
    );
    spec(
        "CC-11:fhirpath-patch-body",
        true,
        text(&patched.body["active"]),
        hfs,
    );

    // R4 #patch: "servers SHALL support conditional PATCH, which works exactly
    // the same as specified for update in Concurrency Management".
    let stale = rest
        .patch(
            &path,
            "application/json-patch+json",
            &json_patch,
            &[("If-Match", "W/\"1\"")],
        )
        .await;
    spec("CC-11:stale", 412, stale.code(), hfs);
    let still = rest.get(&path).await;
    spec("CC-11:stale-unchanged", "W/\"4\"", still.header(ETAG), hfs);

    // A deleted resource: its read is `Gone`, so the PATCH is 410, and it
    // writes nothing. A PATCH never brings a resource back.
    let deleted = rest.delete(&path, &[]).await;
    spec("CC-11:delete", 204, deleted.code(), hfs);
    let on_deleted = rest
        .patch(&path, "application/json-patch+json", &json_patch, &[])
        .await;
    spec("CC-11:patch-deleted", 410, on_deleted.code(), hfs);
    let after = rest.get(&path).await;
    spec("CC-11:patch-deleted-no-revive", 410, after.code(), hfs);
}

/// The tag and security-label system of [`meta_through_rest`]'s Tasks. Each
/// case uses its own codes, so a search in it finds only its own Task.
const MM_TAGS: &str = "http://example.org/cassandra-rest/tags";
const MM_LABELS: &str = "http://example.org/cassandra-rest/labels";
const MM_PROFILE_OLD: &str = "http://example.org/cassandra-rest/StructureDefinition/old";
const MM_PROFILE_NEW: &str = "http://example.org/cassandra-rest/StructureDefinition/new";

fn mm_tag(code: &str) -> Value {
    json!({"system": MM_TAGS, "code": code})
}

fn mm_label(code: &str) -> Value {
    json!({"system": MM_LABELS, "code": code})
}

/// A Task as upstream's `update_meta_merge.rs` writes one.
fn mm_task(id: &str, meta: Option<Value>) -> Value {
    let mut task =
        json!({"resourceType": "Task", "id": id, "status": "requested", "intent": "order"});
    if let Some(meta) = meta {
        task["meta"] = meta;
    }
    task
}

/// The `code`s of a `meta` list, comma-separated, or `-` when absent.
fn mm_codes(list: &Value) -> String {
    let codes: Vec<&str> = list
        .as_array()
        .into_iter()
        .flatten()
        .map(|coding| coding["code"].as_str().unwrap_or("?"))
        .collect();
    if codes.is_empty() {
        "-".to_owned()
    } else {
        codes.join(",")
    }
}

/// `meta.profile`, comma-separated, or `-` when absent.
fn mm_profiles(meta: &Value) -> String {
    let profiles: Vec<&str> = meta["profile"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .collect();
    if profiles.is_empty() {
        "-".to_owned()
    } else {
        profiles.join(",")
    }
}

/// A `$meta-add` or `$meta-delete` body.
fn mm_parameters(meta: Value) -> Value {
    json!({"resourceType": "Parameters", "parameter": [{"name": "meta", "valueMeta": meta}]})
}

/// The `return` Meta of a `$meta-*` answer, or `null`.
fn mm_returned(answer: &Answer) -> Value {
    if answer.body["resourceType"] == "Parameters"
        && answer.body["parameter"][0]["name"] == "return"
    {
        answer.body["parameter"][0]["valueMeta"].clone()
    } else {
        Value::Null
    }
}

/// The Task ids `Task?<param>=<system>|<code>` finds, as [`entry_ids`] gives
/// them, or the status when the search is not a 200.
async fn mm_found(rest: &Rest<'_>, param: &str, system: &str, code: &str) -> String {
    let answer = rest.get(&format!("Task?{param}={system}|{code}")).await;
    if answer.code() == 200 {
        entry_ids(&answer)
    } else {
        format!("status {}", answer.code())
    }
}

/// Tags and security labels across an update, and `$meta-delete`
/// (HeliosSoftware/hfs#2562, ADR-aacruzgon-0115). The `MM` rows are the
/// cases of upstream's `crates/rest/tests/update_meta_merge.rs` that reach
/// Cassandra (its conditional `PUT` and transaction cases answer 501 here),
/// a JSON Patch that removes the labels, and a revive, which keeps none of
/// the deleted version's labels (`MM-7`); the `MD` rows are
/// `meta_operations.rs`'s `$meta-delete` cases, one per kind of entry, then
/// upstream's own. After each, `_tag` and `_security` search answers from the
/// stored labels.
///
/// The rule: on update, "servers generally follow this pattern: Merge
/// existing and new tags / Replace existing profile tags with new profile
/// tags / Merge existing and new security labels"
/// (https://hl7.org/fhir/R4/resource.html#tag-updates; R4B and R5 the same),
/// and for `tag` and `security` "the server SHOULD preserve the labels
/// unless applicable business rules dictate otherwise"
/// (https://hl7.org/fhir/R4/resource.html#Meta). `$meta-delete` "deletes
/// the profiles, tags, and security labels found in it from the nominated
/// resource", and "It is not an error if these tags, profiles, and labels do
/// not exist" (https://hl7.org/fhir/R4/resource-operation-meta-delete.html;
/// R4B and R5 the same).
async fn meta_through_rest(rest: &Rest<'_>, suffix: &str) {
    let hfs = rest.hfs;
    let id = |case: &str| format!("mm{case}-{suffix}");
    let read_meta = |answer: &Answer| answer.body["meta"].clone();

    // update_meta_merge.rs `put_merges_tags_and_security_and_replaces_profiles`.
    let task = id("1");
    let path = format!("Task/{task}");
    let created = rest
        .put(
            &path,
            &mm_task(
                &task,
                Some(json!({"tag": [mm_tag("1a")], "security": [mm_label("1R")], "profile": [MM_PROFILE_OLD]})),
            ),
            &[],
        )
        .await;
    spec("MM-1:setup", 201, created.code(), hfs);
    let updated = rest
        .put(
            &path,
            &mm_task(
                &task,
                Some(json!({"tag": [mm_tag("1b")], "profile": [MM_PROFILE_NEW]})),
            ),
            &[],
        )
        .await;
    spec("MM-1:put", 200, updated.code(), hfs);
    let meta = read_meta(&rest.get(&path).await);
    spec("MM-1:tags-merged", "1a,1b", mm_codes(&meta["tag"]), hfs);
    spec("MM-1:security-kept", "1R", mm_codes(&meta["security"]), hfs);
    spec(
        "MM-1:profile-replaced",
        MM_PROFILE_NEW,
        mm_profiles(&meta),
        hfs,
    );
    spec("MM-1:versionId", "2", text(&meta["versionId"]), hfs);
    let v2 = read_meta(&rest.get(&format!("{path}/_history/2")).await);
    spec("MM-1:vread-2", "1a,1b", mm_codes(&v2["tag"]), hfs);
    let v1 = read_meta(&rest.get(&format!("{path}/_history/1")).await);
    spec("MM-1:vread-1-unchanged", "1a", mm_codes(&v1["tag"]), hfs);
    spec(
        "MM-1:search-tag",
        &task,
        mm_found(rest, "_tag", MM_TAGS, "1a").await,
        hfs,
    );
    spec(
        "MM-1:search-new-tag",
        &task,
        mm_found(rest, "_tag", MM_TAGS, "1b").await,
        hfs,
    );
    spec(
        "MM-1:search-security",
        &task,
        mm_found(rest, "_security", MM_LABELS, "1R").await,
        hfs,
    );

    // `put_without_meta_keeps_every_label`, as a plain PUT (create_or_update)
    // and with `If-Match` (update).
    let task = id("2");
    let path = format!("Task/{task}");
    let meta2 = json!({"tag": [mm_tag("2a")], "security": [mm_label("2R")]});
    let created = rest.put(&path, &mm_task(&task, Some(meta2)), &[]).await;
    spec("MM-2:setup", 201, created.code(), hfs);
    let plain = rest.put(&path, &mm_task(&task, None), &[]).await;
    spec("MM-2:put-no-meta", 200, plain.code(), hfs);
    spec(
        "MM-2:put-no-meta-tags",
        "2a",
        mm_codes(&read_meta(&plain)["tag"]),
        hfs,
    );
    spec(
        "MM-2:put-no-meta-security",
        "2R",
        mm_codes(&read_meta(&plain)["security"]),
        hfs,
    );
    let matched = rest
        .put(&path, &mm_task(&task, None), &[("If-Match", "W/\"2\"")])
        .await;
    spec("MM-2:if-match-no-meta", 200, matched.code(), hfs);
    spec("MM-2:if-match-etag", "W/\"3\"", matched.header(ETAG), hfs);
    let meta = read_meta(&rest.get(&path).await);
    spec("MM-2:if-match-tags", "2a", mm_codes(&meta["tag"]), hfs);
    spec(
        "MM-2:if-match-security",
        "2R",
        mm_codes(&meta["security"]),
        hfs,
    );
    spec(
        "MM-2:search-tag",
        &task,
        mm_found(rest, "_tag", MM_TAGS, "2a").await,
        hfs,
    );
    spec(
        "MM-2:search-security",
        &task,
        mm_found(rest, "_security", MM_LABELS, "2R").await,
        hfs,
    );

    // `resending_a_tag_does_not_duplicate_it`.
    let task = id("3");
    let path = format!("Task/{task}");
    let meta3 = json!({"tag": [mm_tag("3a")]});
    let created = rest
        .put(&path, &mm_task(&task, Some(meta3.clone())), &[])
        .await;
    spec("MM-3:setup", 201, created.code(), hfs);
    let again = rest.put(&path, &mm_task(&task, Some(meta3)), &[]).await;
    spec("MM-3:put-same", 200, again.code(), hfs);
    spec(
        "MM-3:no-duplicate",
        "3a",
        mm_codes(&read_meta(&rest.get(&path).await)["tag"]),
        hfs,
    );

    // `merged_tags_are_searchable`, with a security label the update leaves out.
    let task = id("4");
    let path = format!("Task/{task}");
    let created = rest
        .put(
            &path,
            &mm_task(
                &task,
                Some(json!({"tag": [mm_tag("4a")], "security": [mm_label("4R")]})),
            ),
            &[],
        )
        .await;
    spec("MM-4:setup", 201, created.code(), hfs);
    let updated = rest
        .put(
            &path,
            &mm_task(&task, Some(json!({"tag": [mm_tag("4b")]}))),
            &[],
        )
        .await;
    spec("MM-4:put", 200, updated.code(), hfs);
    for code in ["4a", "4b"] {
        spec(
            &format!("MM-4:search-tag-{code}"),
            &task,
            mm_found(rest, "_tag", MM_TAGS, code).await,
            hfs,
        );
    }
    spec(
        "MM-4:search-security",
        &task,
        mm_found(rest, "_security", MM_LABELS, "4R").await,
        hfs,
    );

    // `batch_put_merges_tags`, without `ifMatch` (create_or_update) and with
    // it (update).
    let task = id("5");
    let path = format!("Task/{task}");
    let created = rest
        .put(
            &path,
            &mm_task(&task, Some(json!({"tag": [mm_tag("5a")]}))),
            &[],
        )
        .await;
    spec("MM-5:setup", 201, created.code(), hfs);
    for (row, code, if_match) in [("plain", "5b", None), ("if-match", "5c", Some("W/\"2\""))] {
        let mut request = json!({"method": "PUT", "url": format!("Task/{task}")});
        if let Some(etag) = if_match {
            request["ifMatch"] = json!(etag);
        }
        let bundle = json!({
            "resourceType": "Bundle",
            "type": "batch",
            "entry": [{
                "resource": mm_task(&task, Some(json!({"tag": [mm_tag(code)]}))),
                "request": request
            }]
        });
        let answer = rest.post("", &bundle).await;
        spec(&format!("MM-5:batch-{row}"), 200, answer.code(), hfs);
        spec(
            &format!("MM-5:batch-{row}-entry"),
            "200",
            answer.body["entry"][0]["response"]["status"]
                .as_str()
                .unwrap_or("-")
                .split_whitespace()
                .next()
                .unwrap_or("-"),
            hfs,
        );
    }
    spec(
        "MM-5:batch-tags",
        "5a,5b,5c",
        mm_codes(&read_meta(&rest.get(&path).await)["tag"]),
        hfs,
    );
    spec(
        "MM-5:search-tag",
        &task,
        mm_found(rest, "_tag", MM_TAGS, "5a").await,
        hfs,
    );

    // A JSON Patch that removes both lists goes through `update`, so the
    // labels are merged back, as on every other backend.
    let task = id("6");
    let path = format!("Task/{task}");
    let created = rest
        .put(
            &path,
            &mm_task(
                &task,
                Some(json!({"tag": [mm_tag("6a")], "security": [mm_label("6R")]})),
            ),
            &[],
        )
        .await;
    spec("MM-6:setup", 201, created.code(), hfs);
    let remove = json!([
        {"op": "remove", "path": "/meta/tag"},
        {"op": "remove", "path": "/meta/security"}
    ]);
    let patched = rest
        .patch(&path, "application/json-patch+json", &remove, &[])
        .await;
    spec("MM-6:patch-remove", 200, patched.code(), hfs);
    let meta = read_meta(&rest.get(&path).await);
    spec("MM-6:patch-tags-kept", "6a", mm_codes(&meta["tag"]), hfs);
    spec(
        "MM-6:patch-security-kept",
        "6R",
        mm_codes(&meta["security"]),
        hfs,
    );
    spec(
        "MM-6:search-tag",
        &task,
        mm_found(rest, "_tag", MM_TAGS, "6a").await,
        hfs,
    );
    spec(
        "MM-6:search-security",
        &task,
        mm_found(rest, "_security", MM_LABELS, "6R").await,
        hfs,
    );

    // `$meta-delete`, one kind of entry at a time: a tag, a security label,
    // a profile, then nothing to remove. Each removal is a new version, and
    // the index forgets what it removed.
    let task = id("d1");
    let path = format!("Task/{task}");
    let created = rest
        .put(
            &path,
            &mm_task(
                &task,
                Some(json!({
                    "tag": [mm_tag("d1a"), mm_tag("d1b")],
                    "security": [mm_label("d1R")],
                    "profile": [MM_PROFILE_OLD]
                })),
            ),
            &[],
        )
        .await;
    spec("MD-1:setup", 201, created.code(), hfs);
    let delete = |meta: Value| {
        let body = mm_parameters(meta);
        let path = format!("{path}/$meta-delete");
        async move { rest.post(&path, &body).await }
    };
    let answer = delete(json!({"tag": [mm_tag("d1a")]})).await;
    spec("MD-1:tag", 200, answer.code(), hfs);
    let meta = mm_returned(&answer);
    spec("MD-1:tag-return", "d1b", mm_codes(&meta["tag"]), hfs);
    spec(
        "MD-1:tag-security-untouched",
        "d1R",
        mm_codes(&meta["security"]),
        hfs,
    );
    spec("MD-1:tag-versionId", "2", text(&meta["versionId"]), hfs);
    spec(
        "MD-1:tag-read",
        "d1b",
        mm_codes(&read_meta(&rest.get(&path).await)["tag"]),
        hfs,
    );
    spec(
        "MD-1:search-removed-tag",
        "-",
        mm_found(rest, "_tag", MM_TAGS, "d1a").await,
        hfs,
    );
    spec(
        "MD-1:search-kept-tag",
        &task,
        mm_found(rest, "_tag", MM_TAGS, "d1b").await,
        hfs,
    );

    let answer = delete(json!({"security": [mm_label("d1R")]})).await;
    spec("MD-2:security", 200, answer.code(), hfs);
    let meta = mm_returned(&answer);
    spec(
        "MD-2:security-return",
        "-",
        mm_codes(&meta["security"]),
        hfs,
    );
    spec(
        "MD-2:security-versionId",
        "3",
        text(&meta["versionId"]),
        hfs,
    );
    spec(
        "MD-2:search-removed-security",
        "-",
        mm_found(rest, "_security", MM_LABELS, "d1R").await,
        hfs,
    );

    let answer = delete(json!({"profile": [MM_PROFILE_OLD]})).await;
    spec("MD-3:profile", 200, answer.code(), hfs);
    let meta = mm_returned(&answer);
    spec("MD-3:profile-return", "-", mm_profiles(&meta), hfs);
    spec("MD-3:profile-versionId", "4", text(&meta["versionId"]), hfs);
    spec(
        "MD-3:profile-tags-untouched",
        "d1b",
        mm_codes(&meta["tag"]),
        hfs,
    );

    let answer = delete(json!({"tag": [mm_tag("d1-absent")]})).await;
    spec("MD-4:nothing-to-remove", 200, answer.code(), hfs);
    spec(
        "MD-4:nothing-written",
        "4",
        text(&mm_returned(&answer)["versionId"]),
        hfs,
    );

    let put = rest.put(&path, &mm_task(&task, None), &[]).await;
    spec("MD-5:put-after-delete", 200, put.code(), hfs);
    let meta = read_meta(&rest.get(&path).await);
    spec(
        "MD-5:nothing-merged-back",
        "d1b",
        mm_codes(&meta["tag"]),
        hfs,
    );
    spec(
        "MD-5:security-stays-removed",
        "-",
        mm_codes(&meta["security"]),
        hfs,
    );

    // meta_operations.rs `meta_delete_removes_labels_that_an_update_would_keep`.
    let task = id("d2");
    let path = format!("Task/{task}");
    let created = rest
        .put(
            &path,
            &mm_task(
                &task,
                Some(json!({
                    "tag": [mm_tag("d2a"), mm_tag("d2b")],
                    "security": [mm_label("d2R")],
                    "profile": [MM_PROFILE_OLD]
                })),
            ),
            &[],
        )
        .await;
    spec("MD-6:setup", 201, created.code(), hfs);
    let all = mm_parameters(json!({
        // `display` is ignored when matching.
        "tag": [{"system": MM_TAGS, "code": "d2a", "display": "Alpha"}, mm_tag("d2-absent")],
        "security": [mm_label("d2R")],
        "profile": [MM_PROFILE_OLD]
    }));
    let answer = rest.post(&format!("{path}/$meta-delete"), &all).await;
    spec("MD-6:delete-all", 200, answer.code(), hfs);
    let meta = mm_returned(&answer);
    spec("MD-6:tags", "d2b", mm_codes(&meta["tag"]), hfs);
    spec("MD-6:security", "-", mm_codes(&meta["security"]), hfs);
    spec("MD-6:profile", "-", mm_profiles(&meta), hfs);
    spec("MD-6:versionId", "2", text(&meta["versionId"]), hfs);
    spec(
        "MD-6:search-removed",
        "-",
        mm_found(rest, "_tag", MM_TAGS, "d2a").await,
        hfs,
    );
    spec(
        "MD-6:search-kept",
        &task,
        mm_found(rest, "_tag", MM_TAGS, "d2b").await,
        hfs,
    );
    let put = rest.put(&path, &mm_task(&task, None), &[]).await;
    spec("MD-6:put-after", 200, put.code(), hfs);
    spec(
        "MD-6:put-after-tags",
        "d2b",
        mm_codes(&read_meta(&rest.get(&path).await)["tag"]),
        hfs,
    );
    let again = rest
        .post(
            &format!("{path}/$meta-delete"),
            &mm_parameters(json!({"tag": [mm_tag("d2a")]})),
        )
        .await;
    spec("MD-6:delete-again", 200, again.code(), hfs);
    spec(
        "MD-6:delete-again-versionId",
        "3",
        text(&mm_returned(&again)["versionId"]),
        hfs,
    );

    // A revive merges nothing: the deleted version's labels, which its
    // `resources` row still holds (G29), stay behind, as with every other
    // backend's `restore_deleted`.
    let task = id("7");
    let path = format!("Task/{task}");
    let created = rest
        .put(
            &path,
            &mm_task(
                &task,
                Some(json!({"tag": [mm_tag("7a")], "security": [mm_label("7R")]})),
            ),
            &[],
        )
        .await;
    spec("MM-7:setup", 201, created.code(), hfs);
    let deleted = rest.delete(&path, &[]).await;
    spec("MM-7:delete", 204, deleted.code(), hfs);
    let revived = rest.put(&path, &mm_task(&task, None), &[]).await;
    spec("MM-7:revive", 201, revived.code(), hfs);
    let meta = read_meta(&rest.get(&path).await);
    spec("MM-7:revive-tags", "-", mm_codes(&meta["tag"]), hfs);
    spec(
        "MM-7:revive-security",
        "-",
        mm_codes(&meta["security"]),
        hfs,
    );
    spec(
        "MM-7:search-tag",
        "-",
        mm_found(rest, "_tag", MM_TAGS, "7a").await,
        hfs,
    );
}

/// DELETE, the 410 read, a second DELETE and a DELETE of an unknown id (each
/// a 204 no-op that writes no version, ADR-aacruzgon-0052), HEAD after the
/// delete, the revive's 201 at N+2, and vread of the marker (matrix rows
/// D-3, D-4, R-3, G11, G13, U-7, U-14, V-1; T-4, T-9, T-12).
async fn delete_and_revive_through_rest(rest: &Rest<'_>, suffix: &str) {
    let hfs = rest.hfs;
    let id = format!("s3-delete-{suffix}");
    let path = format!("Patient/{id}");
    let created = rest.put(&path, &patient(&id, "One"), &[]).await;
    spec("D-3:setup", 201, created.code(), hfs);
    let updated = rest.put(&path, &patient(&id, "Two"), &[]).await;
    spec("D-3:setup-update", "W/\"2\"", updated.header(ETAG), hfs);

    // R4 #delete: "Upon successful deletion … a 204 No Content".
    let deleted = rest.delete(&path, &[]).await;
    spec("D-3:delete", 204, deleted.code(), hfs);
    spec("D-3:delete-body-bytes", 0, deleted.len, hfs);

    // R4 #read: "a GET for a deleted resource returns a 410 status code";
    // issue type `deleted`.
    let gone = rest.get(&path).await;
    spec("R-3:read-deleted", 410, gone.code(), hfs);
    spec("G11:issue", "deleted", gone.issue(), hfs);
    let head = rest.head(&path).await;
    spec("G13:head-deleted", 410, head.code(), hfs);

    // R4 #delete: "Performing this interaction on a resource that is already
    // deleted has no effect, and the server should return either a 200 OK …
    // or a 204 No Content" (ADR-aacruzgon-0052).
    let again = rest.delete(&path, &[]).await;
    spec("D-4:delete-again", 204, again.code(), hfs);
    let no_new_version = rest.get(&format!("{path}/_history/4")).await;
    spec("D-4:no-new-version", 404, no_new_version.code(), hfs);
    let still_gone = rest.get(&path).await;
    spec("D-4:still-gone", 410, still_gone.code(), hfs);

    // R4 #delete: "if the resource does not exist at all, the server should
    // return either a 200 OK … or a 204 No Content"; nothing is written, so the
    // id stays unknown (404), not deleted (410).
    let unknown = format!("Patient/s3-unknown-{suffix}");
    let delete_unknown = rest.delete(&unknown, &[]).await;
    spec("D-3:delete-unknown", 204, delete_unknown.code(), hfs);
    let read_unknown = rest.get(&unknown).await;
    spec("D-3:unknown-stays-unknown", 404, read_unknown.code(), hfs);
    let vread_unknown = rest.get(&format!("{unknown}/_history/1")).await;
    spec("D-3:unknown-no-version", 404, vread_unknown.code(), hfs);

    // R4 #delete: "Resources that have been deleted may be "brought back to
    // life" by a subsequent update interaction using an HTTP PUT", and #update:
    // "201 Created … (or brought back to life/re-created)". N = 2, the marker
    // is 3, so the revive is 4: neither second DELETE wrote a version.
    let revived = rest.put(&path, &patient(&id, "Back"), &[]).await;
    spec("U-14:revive", 201, revived.code(), hfs);
    spec(
        "U-14:revive-location",
        format!("{}/{path}/_history/4", hfs.base),
        revived.header(LOCATION),
        hfs,
    );
    spec("U-14:revive-etag", "W/\"4\"", revived.header(ETAG), hfs);
    let read = rest.get(&path).await;
    spec("U-14:read-revived", 200, read.code(), hfs);
    spec(
        "U-14:read-revived-body",
        "Back",
        read.body["name"][0]["family"].as_str().unwrap_or("-"),
        hfs,
    );

    // R4 #vread: "If the version referred to is actually one where the
    // resource was deleted, the server should return a 410 status code."
    let marker = rest.get(&format!("{path}/_history/3")).await;
    spec("V-1:vread-marker", 410, marker.code(), hfs);
    let before = rest.get(&format!("{path}/_history/2")).await;
    spec("V-1:vread-before", 200, before.code(), hfs);
    spec(
        "V-1:vread-before-body",
        "Two",
        before.body["name"][0]["family"].as_str().unwrap_or("-"),
        hfs,
    );
}

/// The id check on PUT (D11): an id that is not a FHIR id is 400 `invalid`
/// (resource.html#id; #rejecting-updates "failed basic FHIR validation
/// rules"; matrix row RS1; T-3), where SQLite stores it.
async fn invalid_ids_through_rest(rest: &Rest<'_>) {
    let hfs = rest.hfs;
    for (row, id) in [
        ("RS1:underscore", "a_b".to_owned()),
        ("RS1:65-characters", "a".repeat(65)),
    ] {
        let answer = rest
            .put(&format!("Patient/{id}"), &patient(&id, "Invalid"), &[])
            .await;
        spec(row, 400, answer.code(), hfs);
        spec(&format!("{row}-issue"), "invalid", answer.issue(), hfs);
    }
}

/// One batch with each entry kind Step 3 serves (matrix rows B-4 to B-7;
/// T-15): PUT new 201, PUT existing 200 (both with a versioned `location`
/// and an `etag`), DELETE 204, DELETE of an unknown id 204
/// (ADR-aacruzgon-0052), GET of a deleted resource 410, and a stale `ifMatch`
/// 412. No two entries name the same resource (R4 #brules: "there SHALL be no
/// interdependencies between the different entries").
async fn batch_through_rest(rest: &Rest<'_>, suffix: &str) {
    let hfs = rest.hfs;
    let existing = format!("s3-batch-existing-{suffix}");
    let to_delete = format!("s3-batch-delete-{suffix}");
    let deleted = format!("s3-batch-deleted-{suffix}");
    let stale = format!("s3-batch-stale-{suffix}");
    let new = format!("s3-batch-new-{suffix}");
    let unknown = format!("s3-batch-unknown-{suffix}");
    for id in [&existing, &to_delete, &deleted, &stale] {
        let created = rest
            .put(&format!("Patient/{id}"), &patient(id, "Setup"), &[])
            .await;
        spec("B-7:setup", 201, created.code(), hfs);
    }
    let gone = rest.delete(&format!("Patient/{deleted}"), &[]).await;
    spec("B-7:setup-delete", 204, gone.code(), hfs);
    let bumped = rest
        .put(&format!("Patient/{stale}"), &patient(&stale, "Bumped"), &[])
        .await;
    spec("B-7:setup-bump", "W/\"2\"", bumped.header(ETAG), hfs);

    let bundle = json!({
        "resourceType": "Bundle",
        "type": "batch",
        "entry": [
            {"resource": patient(&new, "BatchNew"),
             "request": {"method": "PUT", "url": format!("Patient/{new}")}},
            {"resource": patient(&existing, "BatchUpdated"),
             "request": {"method": "PUT", "url": format!("Patient/{existing}")}},
            {"request": {"method": "DELETE", "url": format!("Patient/{to_delete}")}},
            {"request": {"method": "DELETE", "url": format!("Patient/{unknown}")}},
            {"request": {"method": "GET", "url": format!("Patient/{deleted}")}},
            {"resource": patient(&stale, "BatchStale"),
             "request": {"method": "PUT", "url": format!("Patient/{stale}"), "ifMatch": "W/\"1\""}}
        ]
    });
    let answer = rest.post("", &bundle).await;
    spec("B-4:batch", 200, answer.code(), hfs);
    spec(
        "B-5:type",
        "batch-response",
        answer.body["type"].as_str().unwrap_or("-"),
        hfs,
    );
    let entries = answer.body["entry"].as_array().cloned().unwrap_or_default();
    spec("B-5:entries", 6, entries.len(), hfs);
    let status = |n: usize| {
        entries[n]["response"]["status"]
            .as_str()
            .unwrap_or("-")
            .split_whitespace()
            .next()
            .unwrap_or("-")
            .to_owned()
    };
    spec("B-7:put-new", "201", status(0), hfs);
    spec("B-7:put-existing", "200", status(1), hfs);
    spec("B-7:delete", "204", status(2), hfs);
    spec("B-7:delete-unknown", "204", status(3), hfs);
    spec("B-7:get-deleted", "410", status(4), hfs);
    spec("B-7:stale-if-match", "412", status(5), hfs);
    for (n, (id, version)) in [(0, (&new, 1)), (1, (&existing, 2))] {
        let response = &entries[n]["response"];
        spec(
            "B-6:location",
            true,
            response["location"]
                .as_str()
                .is_some_and(|l| l.ends_with(&format!("Patient/{id}/_history/{version}"))),
            hfs,
        );
        spec(
            "B-6:etag",
            format!("W/\"{version}\""),
            response["etag"].as_str().unwrap_or("-"),
            hfs,
        );
    }

    // Each entry did what its status says, and the refused one nothing.
    let read = rest.get(&format!("Patient/{to_delete}")).await;
    spec("B-7:deleted-reads-410", 410, read.code(), hfs);
    // The DELETE of an id that never existed answered 204 and wrote nothing,
    // as the instance DELETE's D-3 rows check: the id stays unknown (404),
    // not deleted (410), and has no version.
    let read = rest.get(&format!("Patient/{unknown}")).await;
    spec("B-7:delete-unknown-stays-unknown", 404, read.code(), hfs);
    let vread = rest.get(&format!("Patient/{unknown}/_history/1")).await;
    spec("B-7:delete-unknown-no-version", 404, vread.code(), hfs);
    let read = rest.get(&format!("Patient/{stale}")).await;
    spec("B-7:stale-unchanged", "W/\"2\"", read.header(ETAG), hfs);
    let read = rest.get(&format!("Patient/{existing}")).await;
    spec(
        "B-7:existing-updated",
        "BatchUpdated",
        read.body["name"][0]["family"].as_str().unwrap_or("-"),
        hfs,
    );
}

/// A batch `ifMatch` is pinned to the version its gate checked (Step 3 plan
/// L6 and D22; HeliosSoftware/hfs#2530, ADR-aacruzgon-0056; matrix rows CC-9
/// and CC-10, checklist 13). One batch sends a satisfied `ifMatch` PUT, which
/// REST now routes to `update`, beside a PUT without one, which still goes to
/// `create_or_update`, and a satisfied `ifMatch` DELETE, which goes to
/// `delete_under_precondition` and so `delete_versioned`. A second batch holds
/// two `ifMatch: W/"1"` PUTs for one id. That is the client's error (R4
/// #brules), but `ifMatch` must still prevent the lost update: exactly one
/// writes, and the other answers 409 if it was checked before the winner
/// wrote, or 412 if after. A race inside one entry cannot be staged through
/// the binary; `crates/rest/tests/if_match_write_race.rs` covers it on SQLite.
async fn batch_if_match_through_rest(rest: &Rest<'_>, suffix: &str) {
    let hfs = rest.hfs;
    let held = format!("s3-batch-held-{suffix}");
    let plain = format!("s3-batch-plain-{suffix}");
    let held_delete = format!("s3-batch-held-delete-{suffix}");
    let twin = format!("s3-batch-twin-{suffix}");
    for id in [&held, &plain, &held_delete, &twin] {
        let created = rest
            .put(&format!("Patient/{id}"), &patient(id, "Setup"), &[])
            .await;
        spec("CC-9:setup", 201, created.code(), hfs);
    }
    let status = |entries: &[Value], n: usize| {
        entries[n]["response"]["status"]
            .as_str()
            .unwrap_or("-")
            .split_whitespace()
            .next()
            .unwrap_or("-")
            .to_owned()
    };

    let bundle = json!({
        "resourceType": "Bundle",
        "type": "batch",
        "entry": [
            {"resource": patient(&held, "BatchHeld"),
             "request": {"method": "PUT", "url": format!("Patient/{held}"), "ifMatch": "W/\"1\""}},
            {"resource": patient(&plain, "BatchPlain"),
             "request": {"method": "PUT", "url": format!("Patient/{plain}")}},
            {"request": {"method": "DELETE", "url": format!("Patient/{held_delete}"), "ifMatch": "W/\"1\""}}
        ]
    });
    let answer = rest.post("", &bundle).await;
    spec("CC-9:batch", 200, answer.code(), hfs);
    let entries = answer.body["entry"].as_array().cloned().unwrap_or_default();
    spec("CC-9:entries", 3, entries.len(), hfs);
    // `update` (with ifMatch) and `create_or_update` (without) answer alike.
    for (n, (row, id)) in [
        (0, ("CC-9:held-put", &held)),
        (1, ("CC-9:plain-put", &plain)),
    ] {
        spec(row, "200", status(&entries, n), hfs);
        let response = &entries[n]["response"];
        spec(
            &format!("{row}-etag"),
            "W/\"2\"",
            response["etag"].as_str().unwrap_or("-"),
            hfs,
        );
        spec(
            &format!("{row}-location"),
            true,
            response["location"]
                .as_str()
                .is_some_and(|l| l.ends_with(&format!("Patient/{id}/_history/2"))),
            hfs,
        );
    }
    spec("CC-10:held-delete", "204", status(&entries, 2), hfs);

    // Each entry did what its status says.
    for (row, id, family) in [
        ("CC-9:held-read", &held, "BatchHeld"),
        ("CC-9:plain-read", &plain, "BatchPlain"),
    ] {
        let read = rest.get(&format!("Patient/{id}")).await;
        spec(
            row,
            family,
            read.body["name"][0]["family"].as_str().unwrap_or("-"),
            hfs,
        );
        spec(&format!("{row}-etag"), "W/\"2\"", read.header(ETAG), hfs);
    }
    let read = rest.get(&format!("Patient/{held_delete}")).await;
    spec("CC-10:held-delete-reads-410", 410, read.code(), hfs);

    // Two `ifMatch: W/"1"` PUTs for one id: one write, never two.
    let twins = json!({
        "resourceType": "Bundle",
        "type": "batch",
        "entry": [
            {"resource": patient(&twin, "TwinA"),
             "request": {"method": "PUT", "url": format!("Patient/{twin}"), "ifMatch": "W/\"1\""}},
            {"resource": patient(&twin, "TwinB"),
             "request": {"method": "PUT", "url": format!("Patient/{twin}"), "ifMatch": "W/\"1\""}}
        ]
    });
    let answer = rest.post("", &twins).await;
    spec("CC-9:twins-batch", 200, answer.code(), hfs);
    let entries = answer.body["entry"].as_array().cloned().unwrap_or_default();
    spec("CC-9:twins-entries", 2, entries.len(), hfs);
    let codes: Vec<String> = (0..entries.len()).map(|n| status(&entries, n)).collect();
    spec(
        "CC-9:twins-one-write",
        1,
        codes.iter().filter(|c| *c == "200").count(),
        hfs,
    );
    spec(
        "CC-9:twins-loser-409-or-412",
        true,
        codes.iter().any(|c| c == "409" || c == "412"),
        hfs,
    );
    let read = rest.get(&format!("Patient/{twin}")).await;
    spec("CC-9:twins-version", "W/\"2\"", read.header(ETAG), hfs);
}

/// What `/metadata` says for Patient once Step 3 is in, where it is true
/// (the matrix's section 4): the six interactions Step 3 serves,
/// `updateCreate`, no conditional create, update or delete, and no
/// `transaction`. Step 7 (ADR-aacruzgon-0085): no history interaction on any
/// resource or at system level, since the backend refuses all three, while
/// `vread`, `readHistory: true` and `versioning: versioned` stay
/// (ADR-aacruzgon-0025; https://hl7.org/fhir/R4/http.html#capabilities).
///
/// The search rows are Step 7's exit criterion (roadmap row 7.2), since Step
/// 6's last commit, Step 7's phase 4, declares `BasicSearch`, `DateSearch` and
/// `CursorPagination` and overrides `serves_search_param` (ADR-aacruzgon-0085
/// and 0104). `supports_search()` is the declared `BasicSearch`, so every type
/// lists `search-type`. Each `searchParam` is token, date or uri, besides
/// `_list` (`special`) and, from R5, `_in` (`reference`): REST resolves both
/// into an `_id` filter before the backend runs, so `build_search_params`
/// asks about them as `_id` of type token. `_text` and `_content` are never
/// listed, though R4 types them `string`, since `search()` refuses them by
/// name (501). `_filter` is not checked: `/metadata` never lists a registry
/// code starting with `_` on any backend (`capabilities.rs:664`), and
/// `_filter` is not one of the common parameters, so a row could not fail. No
/// type lists `searchInclude` or `searchRevInclude`: each `Type:code` is
/// dropped when its reference parameter is not served (roadmap Step 7, task
/// 2), and Cassandra serves no reference parameter. No `searchParam` carries
/// the modifier extension, since Cassandra keeps the empty
/// `modifiers_for_param_type` default and refuses every modifier (400). A
/// statement "SHALL" say what the server supports ("Servers SHALL provide a
/// Capability Statement that specifies which interactions and resources are
/// supported", https://hl7.org/fhir/R4/http.html, the same in R4B and R5),
/// and `searchParam` lists the "Search parameters for implementations to
/// support and/or make use of"
/// (https://hl7.org/fhir/R4/capabilitystatement-definitions.html#CapabilityStatement.rest.resource.searchParam).
/// Whether R5's `_in` is expected is read from the statement's own
/// `fhirVersion`, so the rows hold on R4, R4B, R5 and R6 alike.
///
/// REST's own checks answer 400 before `search()` runs, whatever the
/// backend: a modifier the parameter's type does not allow, since a server
/// SHALL reject an unsupported modifier
/// (https://hl7.org/fhir/R4/search.html#modifiers), and an unknown parameter
/// under `Prefer: handling=strict`, which a server SHOULD honour
/// (https://hl7.org/fhir/R4/search.html#errors). R4B and R5 give both rules
/// too.
async fn metadata_through_rest(rest: &Rest<'_>) {
    let hfs = rest.hfs;
    let metadata = rest.get("metadata").await;
    spec("G1:metadata", 200, metadata.code(), hfs);
    let server = &metadata.body["rest"][0];
    let patient = server["resource"]
        .as_array()
        .and_then(|types| types.iter().find(|t| t["type"] == "Patient"))
        .unwrap_or_else(|| panic!("no Patient in /metadata: {}", metadata.body));
    let interactions: Vec<&str> = patient["interaction"]
        .as_array()
        .map(|list| list.iter().filter_map(|i| i["code"].as_str()).collect())
        .unwrap_or_default();
    for code in ["read", "vread", "create", "update", "patch", "delete"] {
        spec(
            &format!("CS-4:{code}"),
            true,
            interactions.contains(&code),
            hfs,
        );
    }
    for code in ["history-instance", "history-type"] {
        spec(
            &format!("CS-4:no-{code}"),
            false,
            interactions.contains(&code),
            hfs,
        );
    }
    let types = server["resource"].as_array().expect("rest.resource");
    let with_history: Vec<&str> = types
        .iter()
        .filter(|t| {
            t["interaction"].as_array().is_some_and(|list| {
                list.iter()
                    .any(|i| i["code"] == "history-instance" || i["code"] == "history-type")
            })
        })
        .filter_map(|t| t["type"].as_str())
        .collect();
    spec(
        "CS-4:no-history-on-any-type",
        "[]",
        format!("{with_history:?}"),
        hfs,
    );
    let without_vread = types
        .iter()
        .filter(|t| {
            !t["interaction"]
                .as_array()
                .is_some_and(|list| list.iter().any(|i| i["code"] == "vread"))
                || t["readHistory"] != true
                || t["versioning"] != "versioned"
        })
        .count();
    spec(
        "CS-2:vread-readHistory-versioned-on-every-type",
        0,
        without_vread,
        hfs,
    );
    spec("CS-2:readHistory", true, text(&patient["readHistory"]), hfs);
    search_statement_rows(&metadata.body, hfs);
    spec(
        "CS-3:updateCreate",
        true,
        text(&patient["updateCreate"]),
        hfs,
    );
    spec(
        "CS-1:versioning",
        "versioned",
        text(&patient["versioning"]),
        hfs,
    );
    spec(
        "R-6:conditionalRead",
        "full-support",
        text(&patient["conditionalRead"]),
        hfs,
    );
    spec(
        "CD-2:conditionalCreate",
        false,
        text(&patient["conditionalCreate"]),
        hfs,
    );
    spec(
        "CD-2:conditionalUpdate",
        false,
        text(&patient["conditionalUpdate"]),
        hfs,
    );
    spec(
        "CD-2:conditionalDelete",
        "not-supported",
        text(&patient["conditionalDelete"]),
        hfs,
    );
    let system: Vec<&str> = server["interaction"]
        .as_array()
        .map(|list| list.iter().filter_map(|i| i["code"].as_str()).collect())
        .unwrap_or_default();
    spec(
        "B-1:no-transaction",
        false,
        system.contains(&"transaction"),
        hfs,
    );
    spec("B-1:batch", true, system.contains(&"batch"), hfs);
    spec(
        "CS-4:no-history-system",
        false,
        system.contains(&"history-system"),
        hfs,
    );
}

/// Step 7's exit criterion on `statement`'s search lists (roadmap row 7.2),
/// as [`metadata_through_rest`]'s doc lays out. Each row's `got` is a sorted
/// list of what breaks it, expected `[]`, so the row count is the same on
/// every FHIR version and a failure prints what was listed.
fn search_statement_rows(statement: &Value, hfs: &Hfs) {
    let types = statement["rest"][0]["resource"]
        .as_array()
        .expect("rest.resource");
    let from_r5 = statement["fhirVersion"]
        .as_str()
        .is_some_and(|version| !version.starts_with("4."));
    let type_name = |t: &Value| t["type"].as_str().unwrap_or("-").to_owned();
    let params = |t: &Value| -> Vec<(String, String)> {
        t["searchParam"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|p| (text(&p["name"]), text(&p["type"])))
            .collect()
    };
    let without_search_type: Vec<String> = types
        .iter()
        .filter(|t| {
            !t["interaction"]
                .as_array()
                .is_some_and(|list| list.iter().any(|i| i["code"] == "search-type"))
        })
        .map(type_name)
        .collect();
    spec(
        "CS-4:search-type-on-every-type",
        "[]",
        format!("{without_search_type:?}"),
        hfs,
    );
    // Every listed parameter's `name:type` that is neither token, date nor
    // uri, nor `_list`, nor `_in` from R5, once each across the types. On R5
    // and R6 `_profile` is listed as `uri` because `/metadata` takes the
    // common parameters' types from REST's own list
    // (`build_common_search_params`, `capabilities.rs`), not from the
    // registry. Its search answers because the registry's embedded
    // `_profile` is `uri` on every version and wins over the R5 and R6 spec
    // bundles' `reference` (roadmap Step 6, 6c URI). That `uri` departs from
    // R5's own definition, which types `_profile` `reference` (R5
    // search.html#_profile), as R6's bundle does: `searchParam.type` "SHALL
    // be the same as the type in the search parameter definition" (R5
    // capabilitystatement-definitions.html, the same in R4 and R4B). So on R5
    // and R6 the control row below, `CS-4:patient-lists-token-date-uri`, pins
    // upstream's list (HeliosSoftware/hfs#3437), on every backend.
    let unserved: Vec<String> = types
        .iter()
        .flat_map(params)
        .filter(|(name, param_type)| {
            !matches!(param_type.as_str(), "token" | "date" | "uri")
                && name != "_list"
                && !(from_r5 && name == "_in")
        })
        .map(|(name, param_type)| format!("{name}:{param_type}"))
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .collect();
    spec(
        "CS-4:search-params-token-date-uri",
        "[]",
        format!("{unserved:?}"),
        hfs,
    );
    let refused_by_name: Vec<String> = types
        .iter()
        .flat_map(params)
        // `_filter` is left out: `/metadata` never lists a `_` registry code
        // (`capabilities.rs:664`) and it is not a common parameter.
        .filter(|(name, _)| matches!(name.as_str(), "_text" | "_content"))
        .map(|(name, _)| name)
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .collect();
    spec(
        "CS-4:no-text-or-content",
        "[]",
        format!("{refused_by_name:?}"),
        hfs,
    );
    let without_list: Vec<String> = types
        .iter()
        .filter(|t| !params(t).iter().any(|(name, _)| name == "_list"))
        .map(type_name)
        .collect();
    spec(
        "CS-4:_list-on-every-type",
        "[]",
        format!("{without_list:?}"),
        hfs,
    );
    // `_in` exists from R5 (https://hl7.org/fhir/R5/search.html#_in); R4 and
    // R4B have no such parameter.
    let in_mismatch: Vec<String> = types
        .iter()
        .filter(|t| params(t).iter().any(|(name, _)| name == "_in") != from_r5)
        .map(type_name)
        .collect();
    spec(
        "CS-4:_in-exactly-from-R5",
        "[]",
        format!("{in_mismatch:?}"),
        hfs,
    );
    let with_includes: Vec<String> = types
        .iter()
        .filter(|t| t.get("searchInclude").is_some() || t.get("searchRevInclude").is_some())
        .map(type_name)
        .collect();
    spec(
        "CS-4:no-searchInclude-or-searchRevInclude",
        "[]",
        format!("{with_includes:?}"),
        hfs,
    );
    let with_modifiers: Vec<String> = types
        .iter()
        .flat_map(|t| t["searchParam"].as_array().into_iter().flatten())
        .filter(|p| p.get("extension").is_some())
        .map(|p| text(&p["name"]))
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .collect();
    spec(
        "CS-4:no-modifier-extension",
        "[]",
        format!("{with_modifiers:?}"),
        hfs,
    );
    // The control: the lists are not empty. Patient's id and meta parameters
    // and a token and a date parameter of its own, each with its type, the
    // same in R4, R4B, R5 and R6.
    let patient = types
        .iter()
        .find(|t| t["type"] == "Patient")
        .expect("Patient in /metadata");
    let mut patient_params: Vec<String> = params(patient)
        .into_iter()
        .filter(|(name, _)| {
            matches!(
                name.as_str(),
                "_id" | "_lastUpdated" | "_profile" | "birthdate" | "identifier"
            )
        })
        .map(|(name, param_type)| format!("{name}:{param_type}"))
        .collect();
    patient_params.sort_unstable();
    spec(
        "CS-4:patient-lists-token-date-uri",
        "_id:token,_lastUpdated:date,_profile:uri,birthdate:date,identifier:token",
        patient_params.join(","),
        hfs,
    );
}

/// Patient `$everything`, which `/metadata` lists once the storage searches
/// (`capabilities.rs`, `build_resource_capability`; roadmap Step 7, "`$everything` is
/// listed only when the storage searches"). It is composed in REST over a
/// `read` of the Patient, a per-type `search` with the Patient compartment,
/// which Cassandra serves as a residual filter (ADR-aacruzgon-0026), and a
/// `read` of each resource the matches reference outside the compartment.
///
/// The rows are those of upstream's `crates/rest/tests/patient_everything.rs`
/// (`instance_level_returns_patient_members_and_supporting_resources`,
/// `paging_walks_to_exhaustion_without_gaps_or_duplicates`, over the seed of
/// `crates/rest/tests/common/everything.rs`), on fresh ids and only with
/// Patient, Observation, Practitioner and Organization, which R4 to R6 all
/// define. p1 has a `managingOrganization` and two Observations whose
/// `performer` is a Practitioner; p2 has one Observation; one Organization is
/// referenced by nothing. p1's `$everything` is 200, a searchset whose first
/// `match` is p1, whose matches are p1 and its Observations, and whose
/// `include` entries are the Practitioner and the referenced Organization;
/// p2, p2's Observation and the other Organization are absent; `total` is the
/// number of matches; and `?_count=1`, walked through each `next` link, has
/// at most one match on each page, so the three matches take at least three
/// pages, and gives the same matches and includes, each once. An unknown
/// Patient is 404.
///
/// The spec: "The response is a bundle of type "searchset"", "At a minimum,
/// the patient resource(s) itself is returned, along with any other resources
/// that the server has that are related to the patient(s), and that are
/// available for the given user", and "The server SHOULD return at least all
/// resources that it has that are in the patient compartment for the
/// identified patient(s), and any resource referenced from those, including
/// binaries and attachments"
/// (https://hl7.org/fhir/R4/patient-operation-everything.html, the same in
/// R4B and R5), and "Paging through the results is done the same as for
/// Searching, using the _count parameter, and Bundle links". That page says
/// nothing of `Bundle.total`: its row follows upstream's handler, which
/// gives the exact match count on an unpaged answer.
async fn everything_through_rest(rest: &Rest<'_>, suffix: &str) {
    let hfs = rest.hfs;
    let metadata = rest.get("metadata").await;
    let listed = metadata.body["rest"][0]["resource"]
        .as_array()
        .and_then(|types| types.iter().find(|t| t["type"] == "Patient"))
        .and_then(|patient| patient["operation"].as_array())
        .is_some_and(|operations| operations.iter().any(|o| o["name"] == "everything"));
    spec("PE-1:everything-listed", true, listed, hfs);

    let (p1, p2) = (format!("pe-a-{suffix}"), format!("pe-b-{suffix}"));
    let (org, other_org, dr) = (
        format!("pe-org-{suffix}"),
        format!("pe-org-x-{suffix}"),
        format!("pe-dr-{suffix}"),
    );
    let observation = |id: &str, patient: &str| {
        json!({"resourceType": "Observation", "id": id, "status": "final",
            "code": {"text": "everything"},
            "subject": {"reference": format!("Patient/{patient}")},
            "performer": [{"reference": format!("Practitioner/{dr}")}]})
    };
    let seeds = [
        json!({"resourceType": "Organization", "id": org, "name": "Everything"}),
        json!({"resourceType": "Organization", "id": other_org, "name": "Nobody's"}),
        json!({"resourceType": "Practitioner", "id": dr, "name": [{"family": "Who"}]}),
        json!({"resourceType": "Patient", "id": p1,
            "managingOrganization": {"reference": format!("Organization/{org}")}}),
        json!({"resourceType": "Patient", "id": p2}),
        observation(&format!("{p1}-o1"), &p1),
        observation(&format!("{p1}-o2"), &p1),
        observation(&format!("{p2}-o1"), &p2),
    ];
    let mut not_written = Vec::new();
    for seed in &seeds {
        let path = format!("{}/{}", text(&seed["resourceType"]), text(&seed["id"]));
        let answer = rest.put(&path, seed, &[]).await;
        if answer.code() != 201 {
            not_written.push(format!("{path}: {}", answer.code()));
        }
    }
    spec("PE-1:seed", "[]", format!("{not_written:?}"), hfs);

    let path = format!("Patient/{p1}/$everything");
    let everything = rest.get(&path).await;
    spec("PE-1:everything", 200, everything.code(), hfs);
    spec(
        "PE-1:everything-searchset",
        "Bundle searchset",
        searchset(&everything),
        hfs,
    );
    let matches = entries_in_mode(&everything.body, "match");
    spec(
        "PE-1:everything-patient-first",
        format!("Patient/{p1}"),
        matches.first().map_or("-", String::as_str),
        hfs,
    );
    let sorted = |mut list: Vec<String>| {
        list.sort_unstable();
        list.join(",")
    };
    let expected_matches = sorted(vec![
        format!("Observation/{p1}-o1"),
        format!("Observation/{p1}-o2"),
        format!("Patient/{p1}"),
    ]);
    spec(
        "PE-1:everything-matches",
        &expected_matches,
        sorted(matches.clone()),
        hfs,
    );
    let includes = entries_in_mode(&everything.body, "include");
    let expected_includes = sorted(vec![
        format!("Organization/{org}"),
        format!("Practitioner/{dr}"),
    ]);
    spec(
        "PE-1:everything-includes",
        &expected_includes,
        sorted(includes.clone()),
        hfs,
    );
    let strangers: Vec<&String> = matches
        .iter()
        .chain(&includes)
        .filter(|entry| entry.contains(&p2) || entry.ends_with(&other_org))
        .collect();
    spec(
        "PE-1:everything-no-other-patient-or-unreferenced",
        "[]",
        format!("{strangers:?}"),
        hfs,
    );
    spec(
        "PE-1:everything-total",
        matches.len(),
        text(&everything.body["total"]),
        hfs,
    );

    // `?_count=1`, walked through each `next` link: at most one match on each
    // page, so the three matches take at least three pages, and together the
    // pages give the same matches and includes, each match once.
    let mut url = rest.url(&format!("{path}?_count=1"));
    let (mut paged_matches, mut paged_includes, mut pages) = (Vec::new(), Vec::new(), 0);
    let mut over_count: Vec<String> = Vec::new();
    loop {
        let page = rest.get_url(&url).await;
        pages += 1;
        if page.code() != 200 || pages > 20 {
            paged_matches.push(format!("page {pages}: {}", page.code()));
            break;
        }
        let on_page = entries_in_mode(&page.body, "match");
        if on_page.len() > 1 {
            over_count.push(format!("page {pages}: {} matches", on_page.len()));
        }
        paged_matches.extend(on_page);
        paged_includes.extend(entries_in_mode(&page.body, "include"));
        match next_link(&page.body) {
            Some(next) => url = next,
            None => break,
        }
    }
    println!("everything-paged: {pages} pages at _count=1");
    spec(
        "PE-1:everything-paged-one-match-per-page",
        "[]",
        format!("{over_count:?}"),
        hfs,
    );
    spec(
        "PE-1:everything-paged-at-least-3-pages",
        true,
        pages >= 3,
        hfs,
    );
    spec(
        "PE-1:everything-paged-matches",
        &expected_matches,
        sorted(paged_matches),
        hfs,
    );
    paged_includes.sort_unstable();
    paged_includes.dedup();
    spec(
        "PE-1:everything-paged-includes",
        &expected_includes,
        paged_includes.join(","),
        hfs,
    );

    let unknown = rest
        .get(&format!("Patient/pe-none-{suffix}/$everything"))
        .await;
    spec("PE-1:everything-unknown-patient", 404, unknown.code(), hfs);
}

/// The `Type/id` of each entry of `bundle` whose `search.mode` is `mode`, in
/// bundle order.
fn entries_in_mode(bundle: &Value, mode: &str) -> Vec<String> {
    bundle["entry"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|entry| entry["search"]["mode"] == mode)
        .map(|entry| {
            format!(
                "{}/{}",
                text(&entry["resource"]["resourceType"]),
                text(&entry["resource"]["id"])
            )
        })
        .collect()
}

/// A bundle's `next` link, if it has one.
fn next_link(bundle: &Value) -> Option<String> {
    bundle["link"]
        .as_array()?
        .iter()
        .find(|link| link["relation"] == "next")?["url"]
        .as_str()
        .map(str::to_owned)
}

/// The fewest searches [`listed_searches_through_rest`] must have run, so a
/// statement that lists far fewer parameters than Cassandra serves fails
/// rather than passing on what little it lists.
const LISTED_SEARCHES_AT_LEAST: usize = 1000;

/// How many listed searches run at once, as upstream's
/// `crates/rest/tests/metadata_search_params_served.rs` sends them.
const LISTED_SEARCHES_AT_ONCE: usize = 8;

/// Every `searchParam` `/metadata` lists is one `search()` serves: each
/// listed `(type, name)` is searched once, as `GET [type]?[name]=2020&_count=1`,
/// and must answer 200. This is upstream's
/// `crates/rest/tests/metadata_search_params_served.rs` check (HeliosSoftware/hfs#2775),
/// which has no Cassandra case, run through this `hfs`: `serves_search_param`
/// is compared with what the search modules answer, not with `validate`
/// alone, so a listed parameter that a module answers 400 or 501 fails here.
/// `2020` parses as every type Cassandra lists: a code, a year and a relative
/// URI; `_list=2020` and `_in=2020` name a List that does not exist. Each
/// search sends `Prefer: handling=strict`, which upstream's check does not:
/// leniently, REST drops a parameter it does not know and answers 200
/// (`unknown_search_params`, `crates/rest/src/handlers/search.rs`), so a
/// listed name REST does not recognise would pass; strictly it is a 400 here.
/// The strict and lenient answers agree for every listed parameter on R4 to
/// R6, `_list` and R5's `_in` included, since REST resolves both. The
/// statement "SHALL" say what the server supports
/// (https://hl7.org/fhir/R4/http.html, the same in R4B and R5), and a client
/// is to consult it before relying on a parameter
/// (https://hl7.org/fhir/R4/search.html#errors).
///
/// One row's `got` is the sorted list of searches that did not answer 200,
/// expected `[]`, so the row count stays fixed on every FHIR version; another
/// checks that more than [`LISTED_SEARCHES_AT_LEAST`] searches ran. The count
/// and the wall time are printed as a `listed-searches:` line.
async fn listed_searches_through_rest(rest: &Rest<'_>) {
    let hfs = rest.hfs;
    let metadata = rest.get("metadata").await;
    let searches: Vec<(String, String)> = metadata.body["rest"][0]["resource"]
        .as_array()
        .into_iter()
        .flatten()
        .flat_map(|t| {
            let resource_type = text(&t["type"]);
            t["searchParam"]
                .as_array()
                .into_iter()
                .flatten()
                .map(move |p| (resource_type.clone(), text(&p["name"])))
        })
        .collect();
    let count = searches.len();
    let started = Instant::now();
    let permits = Arc::new(tokio::sync::Semaphore::new(LISTED_SEARCHES_AT_ONCE));
    let mut tasks = tokio::task::JoinSet::new();
    for (resource_type, name) in searches {
        let client = rest.client.clone();
        let url = rest.url(&resource_type);
        let permits = permits.clone();
        tasks.spawn(async move {
            let _permit = permits
                .acquire_owned()
                .await
                .expect("the semaphore stays open");
            let search = format!("{resource_type}?{name}=2020");
            match client
                .get(&url)
                .header("Prefer", "handling=strict")
                .query(&[(name.as_str(), "2020"), ("_count", "1")])
                .send()
                .await
            {
                Ok(response) if response.status() == StatusCode::OK => None,
                Ok(response) => {
                    let status = response.status().as_u16();
                    let body: Value = response.json().await.unwrap_or(Value::Null);
                    let details = body["issue"][0]["details"]["text"]
                        .as_str()
                        .or_else(|| body["issue"][0]["diagnostics"].as_str())
                        .unwrap_or("-")
                        .chars()
                        .take(120)
                        .collect::<String>();
                    Some(format!("{search}: {status} {details}"))
                }
                Err(error) => Some(format!("{search}: {error}")),
            }
        });
    }
    let mut refused = Vec::new();
    while let Some(answer) = tasks.join_next().await {
        if let Some(refusal) = answer.expect("a search task") {
            refused.push(refusal);
        }
    }
    refused.sort_unstable();
    println!(
        "listed-searches: {} searches, {} at a time, in {} ms",
        count,
        LISTED_SEARCHES_AT_ONCE,
        started.elapsed().as_millis()
    );
    spec(
        "CS-4:listed-searches-refused",
        "[]",
        format!("{refused:?}"),
        hfs,
    );
    spec(
        &format!("CS-4:listed-searches-more-than-{LISTED_SEARCHES_AT_LEAST}"),
        true,
        count > LISTED_SEARCHES_AT_LEAST,
        hfs,
    );
}

/// Whether `output` names `version` as a whole `fhir_version=` value, so
/// that `R4` is not satisfied by `fhir_version=R4B`.
fn reports_fhir_version(output: &str, version: &str) -> bool {
    let token = format!("fhir_version={version}");
    output
        .match_indices(&token)
        .any(|(at, _)| !output[at + token.len()..].starts_with(|c: char| c.is_ascii_alphanumeric()))
}

/// Fails unless a read's `Content-Type` names the FHIR version the test
/// selected, as `fhirVersion=5.0`. `hfs` takes that parameter from the stored
/// resource, so a backend that stored another version fails here, where the
/// startup line shows only what `hfs` was told. With [`FHIR_VERSION_VAR`]
/// unset there is no version to compare with.
fn assert_serves_test_version(content_type: &str, hfs: &Hfs) {
    if let Some(version) = test_fhir_version() {
        let expected = format!("fhirVersion={}", version.as_mime_param());
        assert!(
            content_type.split(';').any(|part| part.trim() == expected),
            "a read's Content-Type {content_type:?} does not name {expected}; hfs output:\n{}",
            hfs.output()
        );
    }
}

fn header(response: &reqwest::Response, name: reqwest::header::HeaderName) -> String {
    response
        .headers()
        .get(&name)
        .unwrap_or_else(|| panic!("no {name} header"))
        .to_str()
        .expect("an ASCII header")
        .to_owned()
}

/// A running `hfs`, killed on drop. Its output, stdout and stderr together,
/// is kept for failure messages.
struct Hfs {
    child: Child,
    base: String,
    output: Arc<Mutex<String>>,
    /// The threads copying stdout and stderr into `output`.
    readers: Vec<thread::JoinHandle<()>>,
}

impl Hfs {
    fn start(contact_point: &str, tenant: &str, seed: bool) -> Self {
        Self::start_with(contact_point, tenant, seed, &[])
    }

    /// [`Hfs::start`], then each `(name, value)` of `extra` set on top, such
    /// as the scope rows' [`auth_env`]. The caller's `HFS_*` are still
    /// removed first. `extra`'s entries are set after the fixed variables, so
    /// an entry may also replace one.
    fn start_with(
        contact_point: &str,
        tenant: &str,
        seed: bool,
        extra: &[(&'static str, String)],
    ) -> Self {
        let port = free_port();
        let base = format!("http://127.0.0.1:{port}");
        let mut command = Command::new(env!("CARGO_BIN_EXE_hfs"));
        // Nothing in the caller's environment decides how this `hfs` runs, as
        // in `elasticsearch_startup.rs`. That also keeps HFS_SOF_ENABLED unset:
        // the Cassandra backend refuses it when it is set.
        for (key, _) in std::env::vars_os() {
            if let Some(key) = key.to_str()
                && (key.starts_with("HFS_") || key.starts_with("OTEL_") || key == "RUST_LOG")
            {
                command.env_remove(key);
            }
        }
        let mut child = command
            .env("HFS_STORAGE_BACKEND", "cassandra")
            .env("HFS_CASSANDRA_CONTACT_POINTS", contact_point)
            .env("HFS_CASSANDRA_SWEEPER_ENABLED", "false")
            .env("HFS_DEFAULT_TENANT", tenant)
            .env("HFS_SEED_CONFORMANCE", seed.to_string())
            .env("HFS_SERVER_HOST", "127.0.0.1")
            .env("HFS_SERVER_PORT", port.to_string())
            .env("HFS_BASE_URL", &base)
            .env("HFS_LOG_LEVEL", "info")
            // The tests' FHIR version, in the `R5` form the server's
            // `value_enum` parses; unset, hfs keeps its own default.
            .envs(test_fhir_version().map(|version| ("HFS_DEFAULT_FHIR_VERSION", version.as_str())))
            .envs(extra.iter().map(|(name, value)| (*name, value.as_str())))
            .current_dir(repo_path(""))
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("start hfs");
        let output = Arc::new(Mutex::new(String::new()));
        let readers = vec![
            collect(child.stdout.take().expect("stdout"), output.clone()),
            collect(child.stderr.take().expect("stderr"), output.clone()),
        ];
        Self {
            child,
            base,
            output,
            readers,
        }
    }

    fn output(&self) -> String {
        self.output.lock().expect("output lock").clone()
    }

    /// `VmHWM` from `/proc/<pid>/status`, in KiB: the peak resident set so
    /// far. Linux only.
    fn peak_rss_kib(&self) -> Option<u64> {
        if !cfg!(target_os = "linux") {
            return None;
        }
        std::fs::read_to_string(format!("/proc/{}/status", self.child.id()))
            .ok()?
            .lines()
            .find_map(|line| line.strip_prefix("VmHWM:"))
            .and_then(|value| value.trim().trim_end_matches("kB").trim().parse().ok())
    }

    /// Kills `hfs` and returns its whole output, once both pipes are read to
    /// the end, so no line it wrote is still in a pipe.
    fn stop_and_output(mut self) -> String {
        let _ = self.child.kill();
        let _ = self.child.wait();
        for reader in std::mem::take(&mut self.readers) {
            let _ = reader.join();
        }
        self.output()
    }

    /// Waits until `/metadata` answers 200; fails if `hfs` exits first.
    async fn wait_until_serving(&mut self) {
        let deadline = Instant::now() + HFS_STARTUP_TIMEOUT;
        let client = http();
        loop {
            if let Ok(response) = client.get(format!("{}/metadata", self.base)).send().await
                && response.status() == StatusCode::OK
            {
                // The version reached hfs: its startup line names it.
                if let Some(version) = test_fhir_version() {
                    let output = self.output();
                    assert!(
                        reports_fhir_version(&output, version.as_str()),
                        "hfs does not report fhir_version={}; output:\n{output}",
                        version.as_str()
                    );
                }
                return;
            }
            if let Some(status) = self.child.try_wait().expect("poll hfs") {
                panic!(
                    "hfs exited ({status}) before serving; output:\n{}",
                    self.output()
                );
            }
            assert!(
                Instant::now() < deadline,
                "/metadata did not answer within {HFS_STARTUP_TIMEOUT:?}; hfs output:\n{}",
                self.output()
            );
            // Short, so the boot-time report's launch-to-`/metadata` span is
            // within 50 ms of the first answer.
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    async fn readiness(&self) -> (StatusCode, Value) {
        let response = http()
            .get(format!("{}/_readiness", self.base))
            .send()
            .await
            .expect("GET /_readiness");
        let status = response.status();
        let body = response.json().await.expect("/_readiness answers JSON");
        (status, body)
    }

    /// Polls `/_readiness` until it answers `status`, and returns that body.
    async fn wait_for_readiness(&self, status: StatusCode, timeout: Duration) -> Value {
        let deadline = Instant::now() + timeout;
        loop {
            let (now, body) = self.readiness().await;
            if now == status {
                return body;
            }
            assert!(
                Instant::now() < deadline,
                "/_readiness still {now} ({body}) after {timeout:?}, expected {status}; hfs \
                 output:\n{}",
                self.output()
            );
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }
}

impl Drop for Hfs {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn collect(
    stream: impl Read + Send + 'static,
    output: Arc<Mutex<String>>,
) -> thread::JoinHandle<()> {
    thread::spawn(move || {
        for line in BufReader::new(stream).lines().map_while(Result::ok) {
            let mut output = output.lock().expect("output lock");
            output.push_str(&line);
            output.push('\n');
        }
    })
}

/// A Cassandra container of this test's, with the schema applied. Dropping it
/// removes the container and its volume.
struct OwnNode {
    container: ContainerAsync<GenericImage>,
    host_port: u16,
}

impl OwnNode {
    /// `None` (the test skips) when Docker cannot be reached.
    async fn start() -> Option<Self> {
        // `with_mapped_port` publishes on every interface, so the port must be
        // free on all of them, not only on loopback.
        let host_port = free_port_on("0.0.0.0");
        let request = GenericImage::new(IMAGE_NAME, IMAGE_TAG)
            .with_exposed_port(CQL_PORT.tcp())
            .with_wait_for(WaitFor::message_on_stdout(CQL_LISTENING))
            .with_entrypoint("sh")
            .with_cmd([ENTRYPOINT_IN_CONTAINER, "cassandra", "-f"])
            .with_copy_to(
                ENTRYPOINT_IN_CONTAINER,
                repo_path("docker/cassandra/entrypoint.sh"),
            )
            .with_copy_to(
                "/tmp/keyspace-single-node.cql",
                repo_path("docs/Cassandra/schema/keyspace-single-node.cql"),
            )
            .with_copy_to(
                "/tmp/schema.cql",
                repo_path("docs/Cassandra/schema/schema.cql"),
            )
            // A fixed host port, so a restarted container is where hfs
            // already looks.
            .with_mapped_port(host_port, CQL_PORT.tcp())
            .with_env_var("CASSANDRA_CLUSTER_NAME", "helios")
            .with_env_var("CASSANDRA_ENDPOINT_SNITCH", "GossipingPropertyFileSnitch")
            .with_env_var("CASSANDRA_DC", "helios-dc1")
            .with_env_var("CASSANDRA_RACK", "helios-rack1")
            .with_env_var("MAX_HEAP_SIZE", "512M")
            .with_env_var("MAX_DIRECT_MEMORY_SIZE", "256M")
            .with_env_var(
                "JVM_EXTRA_OPTS",
                format!("-XX:ParallelGCThreads=4 -XX:ConcGCThreads=4 {FAST_START}"),
            )
            .with_host_config_modifier(|host_config| {
                host_config.memory = Some(MEMORY_LIMIT_BYTES);
                host_config.memory_swap = Some(MEMORY_LIMIT_BYTES);
                host_config.nano_cpus = Some(NANO_CPUS);
            })
            .with_startup_timeout(NODE_STARTUP_TIMEOUT);
        let container = match request.start().await {
            Ok(container) => container,
            Err(TestcontainersError::Client(error)) if !docker_answers().await => {
                eprintln!("Skipping: Docker cannot be reached ({error})");
                return None;
            }
            Err(error) => panic!("the test's Cassandra container did not start: {error}"),
        };
        apply_schema(&container).await;
        Some(Self {
            container,
            host_port,
        })
    }

    fn contact_point(&self) -> String {
        format!("127.0.0.1:{}", self.host_port)
    }
}

/// Applies the keyspace, then the schema, with the container's `cqlsh`. The
/// first statement is retried: the node logs that it listens a moment before
/// `cqlsh` can log in.
async fn apply_schema(container: &ContainerAsync<GenericImage>) {
    let deadline = Instant::now() + Duration::from_secs(120);
    loop {
        let keyspace = container
            .exec(
                ExecCommand::new(["cqlsh", "-f", "/tmp/keyspace-single-node.cql"])
                    .with_cmd_ready_condition(CmdWaitFor::exit_code(0)),
            )
            .await;
        match keyspace {
            Ok(_) => break,
            Err(error) if Instant::now() < deadline => {
                eprintln!("cqlsh not ready yet ({error}); retrying");
                tokio::time::sleep(Duration::from_secs(2)).await;
            }
            Err(error) => panic!("applying keyspace-single-node.cql failed: {error}"),
        }
    }
    container
        .exec(
            ExecCommand::new(["cqlsh", "-k", "helios", "-f", "/tmp/schema.cql"])
                .with_cmd_ready_condition(CmdWaitFor::exit_code(0)),
        )
        .await
        .expect("apply schema.cql");
}

/// Whether the Docker daemon answers a ping. Only asked after a client error,
/// to tell "no Docker" (skip) from a Docker that refused the request.
async fn docker_answers() -> bool {
    match testcontainers::bollard::Docker::connect_with_defaults() {
        Ok(docker) => tokio::time::timeout(Duration::from_secs(10), docker.ping())
            .await
            .is_ok_and(|ping| ping.is_ok()),
        Err(_) => false,
    }
}

/// A loopback port nothing is listening on.
fn free_port() -> u16 {
    free_port_on("127.0.0.1")
}

fn free_port_on(address: &str) -> u16 {
    TcpListener::bind(format!("{address}:0"))
        .and_then(|listener| listener.local_addr())
        .expect("reserve a local port")
        .port()
}

/// `relative` under the repository root (`hfs` reads `./data` from there).
fn repo_path(relative: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .join(relative)
}

fn unique_suffix() -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("a clock after 1970")
        .as_nanos();
    format!("{nanos:x}-{}", std::process::id())
}

/// A tenant no earlier run used, with the L1 harness's `test-` prefix so test
/// rows on a shared node can be told apart. Tenant ids allow letters, digits
/// and `-`.
fn unique_tenant(test: &str) -> String {
    format!("test-{test}-{}", unique_suffix())
}

/// `HFS_TEST_CASSANDRA_URL`, trimmed; empty counts as unset, as in the L1
/// harness.
fn test_url() -> Option<String> {
    std::env::var(URL_VAR)
        .ok()
        .map(|url| url.trim().to_owned())
        .filter(|url| !url.is_empty())
}

/// The client every request goes through: no proxy (a developer's
/// `HTTP_PROXY` must not route loopback requests), and a bound on each request.
fn http() -> reqwest::Client {
    reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(30))
        .build()
        .expect("HTTP client")
}

// The boot-time report (roadmap Step 2, item 2.6).

/// The directory `boot_time_report` writes to; unset, the test skips.
const BOOT_REPORT_VAR: &str = "HFS_TEST_BOOT_REPORT";

/// Seeding per fresh tenant on the single node: the startup budget of roadmap
/// section 7, adopted provisionally on 2026-11-06. A review threshold: over it
/// is a warning in the report, never a test failure.
const SEED_BUDGET: Duration = Duration::from_secs(10);

/// A warning, not a gate, when one boot's stored-SearchParameter load takes
/// longer. The load runs on every boot, warm ones included, and on every TTL
/// refresh. It scans `resources_by_type`'s partition keys (`SELECT DISTINCT`
/// over the whole table) for the tenants with a SearchParameter partition,
/// then reads each one: an id scan, then one point read per row. A seeded
/// tenant's partition holds 1,372 spec definitions, all read and then
/// skipped, so the seeded tenants are nearly all of the cost. 5 s is half the
/// 10 s seeding budget: the seed is paid once per tenant, the load on every
/// start, so it gets the stricter line. At the 0.2 s per seeded tenant
/// measured so far, that is about 25 seeded tenants on one node. CI's fresh
/// node only ever has three, so there the line catches a slowdown per tenant
/// (about 8×), not growth in their number.
const STORED_LOAD_WARN: Duration = Duration::from_secs(5);

/// Fresh-tenant boots; one warm boot follows, on the last fresh tenant.
const FRESH_BOOTS: usize = 3;

/// The log lines the report reads, all logged by `hfs` before it serves.
/// They are matched here only, so a reworded line is changed in one place.
mod startup_line {
    /// `start_cassandra` (`crates/hfs/src/main.rs`), before the session opens.
    pub const BACKEND_INIT: &str = "Initializing Cassandra backend";
    /// `CassandraBackend::connect`, once the session is open.
    pub const CONNECTED: &str = "Connected to Cassandra";
    /// `crates/persistence/src/search/seeder.rs`, after each set's creates.
    /// Neither is logged when the set's `count` finds it already stored.
    pub const SEEDED: [(&str, &str); 2] = [
        (
            "SearchParameter",
            "Seeded spec SearchParameters into storage",
        ),
        (
            "CompartmentDefinition",
            "Seeded spec CompartmentDefinitions into storage",
        ),
    ];
    /// `start_cassandra`, after the seed. Its `elapsed_ms` is the load's own
    /// time, so its start is the line's time minus `elapsed_ms`.
    pub const STORED_LOADED: &str = "Stored SearchParameters loaded";
    /// `serve`, once the listener is bound.
    pub const LISTENING: &str = "Server listening";
    /// In a `WARN` line: the seeder's failed create or failed set, or a
    /// failed tenant listing for the seed.
    pub const SEED_WARNING: &str = "seeding";
}

#[tokio::test]
async fn boot_time_report() {
    let Some(dir) = std::env::var_os(BOOT_REPORT_VAR)
        .map(PathBuf::from)
        .filter(|dir| !dir.as_os_str().is_empty())
    else {
        eprintln!("Skipping boot_time_report: {BOOT_REPORT_VAR} is unset");
        return;
    };
    let _lock;
    let _container;
    let (contact_point, node) = match test_url() {
        Some(url) => (url, "HFS_TEST_CASSANDRA_URL"),
        None => {
            _lock = CONTAINER_LOCK.lock().await;
            let Some(node) = OwnNode::start().await else {
                return;
            };
            let contact_point = node.contact_point();
            _container = node;
            (contact_point, "a container of this test's")
        }
    };

    let base = unique_tenant("boot");
    let mut runs = Vec::new();
    for run in 1..=FRESH_BOOTS {
        let tenant = format!("{base}-{run}");
        runs.push(Boot::measure(&contact_point, &tenant, format!("fresh {run}"), true).await);
    }
    let last = runs.last().expect("FRESH_BOOTS > 0").tenant.clone();
    runs.push(Boot::measure(&contact_point, &last, "warm".to_owned(), false).await);

    let report = boot_report(&runs, &contact_point, node).await;
    std::fs::create_dir_all(&dir).unwrap_or_else(|e| panic!("create {}: {e}", dir.display()));
    let json_path = dir.join("boot-time.json");
    let md_path = dir.join("boot-time.md");
    std::fs::write(
        &json_path,
        serde_json::to_string_pretty(&report).expect("the report serialises"),
    )
    .unwrap_or_else(|e| panic!("write {}: {e}", json_path.display()));
    for run in &runs {
        let path = dir.join(format!("hfs-{}.log", run.label.replace(' ', "-")));
        std::fs::write(&path, &run.log).unwrap_or_else(|e| panic!("write {}: {e}", path.display()));
    }
    let markdown = boot_markdown(&report, &runs);
    std::fs::write(&md_path, &markdown)
        .unwrap_or_else(|e| panic!("write {}: {e}", md_path.display()));
    eprintln!("{markdown}");
    eprintln!("Wrote {} and {}", json_path.display(), md_path.display());
}

/// What one boot measured. Times are in milliseconds from `hfs`'s launch, or
/// between two of its log lines.
struct Boot {
    label: String,
    tenant: String,
    fresh: bool,
    /// Launch to the first `/metadata` 200, as the client saw it.
    to_metadata_ms: f64,
    /// Launch to `BACKEND_INIT`: process start, configuration, logging.
    to_backend_init_ms: f64,
    /// `BACKEND_INIT` to `CONNECTED`: the driver session opening, the
    /// local-DC check, and the base search registry's load from the spec
    /// file (`CassandraBackend::connect` logs `CONNECTED` after all three).
    /// No line separates them; the parse is most of it.
    connect_ms: f64,
    /// `CONNECTED` to the start of the stored-SearchParameter load: the
    /// ten-table check (`initialize`, which logs no line of its own) and the
    /// seed. On a warm boot, the seed is one `count` per set.
    seed_ms: f64,
    /// How `seed_ms` ends, for the reader.
    seed_end: &'static str,
    /// `CONNECTED` to the last `SEEDED` line, the span of the earlier hand
    /// measurement (s2-wiring, roadmap item 2.6); `None` on a warm boot.
    connected_to_last_seeded_ms: Option<f64>,
    /// The stored-SearchParameter load: `elapsed_ms`, tenants, definitions.
    stored_load: Option<(f64, u64, u64)>,
    /// Launch to `LISTENING`.
    to_listening_ms: f64,
    /// Per seeded type: created, existing, failed.
    seeded: Vec<(&'static str, u64, u64, u64)>,
    /// The seed's `WARN` lines.
    seed_warnings: Vec<String>,
    /// `hfs`'s whole output, kept next to the report as the figures' source.
    log: String,
    /// The process's peak resident set (`VmHWM`) once it serves, in KiB, on
    /// Linux; `None` elsewhere.
    peak_rss_kib: Option<u64>,
}

impl Boot {
    /// Boots `hfs` with the seed on `tenant`, waits for `/metadata`, stops it,
    /// and reads the spans from its log. Panics if it does not boot, or if a
    /// line a span needs is missing.
    async fn measure(contact_point: &str, tenant: &str, label: String, fresh: bool) -> Self {
        let launched_at = chrono::Utc::now();
        let launched = Instant::now();
        let mut hfs = Hfs::start(contact_point, tenant, true);
        hfs.wait_until_serving().await;
        let to_metadata = launched.elapsed();
        // Read while the process is alive: the seed and the load are done by
        // the time it serves, so this is the boot's peak.
        let peak_rss_kib = hfs.peak_rss_kib();
        // Killed before the next boot, so two never share the node; the
        // output is read once both pipes are drained.
        let output = hfs.stop_and_output();

        let lines = log_lines(&output);
        let need = |marker: &str| -> &LogLine<'_> {
            lines
                .iter()
                .find(|line| line.text.contains(marker))
                .unwrap_or_else(|| {
                    panic!("{label}: no {marker:?} line in hfs's log; output:\n{output}")
                })
        };
        let backend_init = need(startup_line::BACKEND_INIT).at;
        let connected = need(startup_line::CONNECTED).at;
        let listening = need(startup_line::LISTENING).at;

        let mut seeded = Vec::new();
        let mut last_seeded = None;
        for (kind, marker) in startup_line::SEEDED {
            if let Some(line) = lines.iter().find(|line| line.text.contains(marker)) {
                seeded.push((
                    kind,
                    line.number("created"),
                    line.number("existing"),
                    line.number("failed"),
                ));
                last_seeded = last_seeded.max(Some(line.at));
            }
        }
        if fresh {
            let created: u64 = seeded.iter().map(|(_, created, ..)| created).sum();
            assert!(
                created > 0,
                "{label}: a fresh tenant's boot created nothing, so the seed did not run; \
                 output:\n{output}"
            );
        }

        let stored = lines
            .iter()
            .find(|line| line.text.contains(startup_line::STORED_LOADED));
        let (seed_end_at, seed_end, stored_load) = match stored {
            Some(line) => {
                let elapsed = line.number("elapsed_ms");
                let start = line.at
                    - chrono::Duration::milliseconds(
                        i64::try_from(elapsed).expect("elapsed_ms fits an i64"),
                    );
                (
                    start,
                    "the start of the stored-SearchParameter load",
                    Some((
                        elapsed as f64,
                        line.number("tenants"),
                        line.number("stored"),
                    )),
                )
            }
            // A base whose load logs no such line: a fresh boot's seed still
            // ends at its last `SEEDED` line; a warm boot's cannot be read.
            None => match last_seeded {
                Some(at) => (at, "the last \"Seeded spec …\" line", None),
                None => panic!(
                    "{label}: no {:?} line and no \"Seeded\" line, so the seed's end cannot be \
                     read from hfs's log; output:\n{output}",
                    startup_line::STORED_LOADED
                ),
            },
        };
        let seed_warnings = lines
            .iter()
            .filter(|line| line.level == "WARN" && line.text.contains(startup_line::SEED_WARNING))
            .map(|line| line.text.to_owned())
            .collect();

        Self {
            label,
            tenant: tenant.to_owned(),
            fresh,
            to_metadata_ms: to_metadata.as_secs_f64() * 1000.0,
            to_backend_init_ms: millis_between(launched_at, backend_init),
            connect_ms: millis_between(backend_init, connected),
            seed_ms: millis_between(connected, seed_end_at),
            seed_end,
            connected_to_last_seeded_ms: last_seeded.map(|at| millis_between(connected, at)),
            stored_load,
            to_listening_ms: millis_between(launched_at, listening),
            seeded,
            seed_warnings,
            log: output,
            peak_rss_kib,
        }
    }

    fn created(&self) -> u64 {
        self.seeded.iter().map(|(_, created, ..)| created).sum()
    }

    fn to_json(&self) -> Value {
        let seeded: serde_json::Map<String, Value> = self
            .seeded
            .iter()
            .map(|(kind, created, existing, failed)| {
                (
                    (*kind).to_owned(),
                    json!({"created": created, "existing": existing, "failed": failed}),
                )
            })
            .collect();
        json!({
            "run": self.label,
            "tenant": self.tenant,
            "fresh_tenant": self.fresh,
            "launch_to_metadata_200_ms": round(self.to_metadata_ms),
            "launch_to_backend_init_ms": round(self.to_backend_init_ms),
            "connect_ms": round(self.connect_ms),
            "initialize_and_seed_ms": round(self.seed_ms),
            "initialize_and_seed_ends_at": self.seed_end,
            "connected_to_last_seeded_line_ms": self.connected_to_last_seeded_ms.map(round),
            "stored_search_parameter_load": self.stored_load.map(|(ms, tenants, stored)| json!({
                "elapsed_ms": ms, "tenants": tenants, "stored": stored,
            })),
            "launch_to_listening_ms": round(self.to_listening_ms),
            "created": self.created(),
            "seeded": seeded,
            "seed_warnings": self.seed_warnings,
            "peak_rss_mib": self.peak_rss_kib.map(|kib| round(kib as f64 / 1024.0)),
        })
    }
}

/// One line of `hfs`'s log in tracing's default format:
/// `<RFC 3339 time> <LEVEL> <target>: <message> <key>=<value> …`.
struct LogLine<'a> {
    at: chrono::DateTime<chrono::Utc>,
    level: &'a str,
    text: &'a str,
}

impl LogLine<'_> {
    /// The unsigned field `key=<n>`; panics if it is missing, since a span
    /// would otherwise be guessed.
    fn number(&self, key: &str) -> u64 {
        let prefix = format!("{key}=");
        self.text
            .split_whitespace()
            .find_map(|token| token.strip_prefix(&prefix))
            .and_then(|value| value.parse().ok())
            .unwrap_or_else(|| panic!("no numeric {key}= in the log line {:?}", self.text))
    }
}

/// The lines of `output` that start with a timestamp; the rest (a panic,
/// a line split by the writer) are left out.
fn log_lines(output: &str) -> Vec<LogLine<'_>> {
    output
        .lines()
        .filter_map(|text| {
            let mut tokens = text.split_whitespace();
            let at = chrono::DateTime::parse_from_rfc3339(tokens.next()?).ok()?;
            Some(LogLine {
                at: at.with_timezone(&chrono::Utc),
                level: tokens.next()?,
                text,
            })
        })
        .collect()
}

fn millis_between(from: chrono::DateTime<chrono::Utc>, to: chrono::DateTime<chrono::Utc>) -> f64 {
    (to - from)
        .num_microseconds()
        .expect("a span under 292,000 years") as f64
        / 1000.0
}

/// To 0.1 ms, which is finer than any of the spans can be trusted to.
fn round(ms: f64) -> f64 {
    (ms * 10.0).round() / 10.0
}

/// The report: the runs, the budget, and where they were measured.
async fn boot_report(runs: &[Boot], contact_point: &str, node: &str) -> Value {
    let worst = runs
        .iter()
        .filter(|run| run.fresh)
        .map(|run| run.seed_ms)
        .fold(0.0_f64, f64::max);
    let budget_ms = SEED_BUDGET.as_secs_f64() * 1000.0;
    let mut warnings = Vec::new();
    if worst > budget_ms {
        warnings.push(format!(
            "Boot-time report: the worst fresh-tenant seed took {:.2} s, over the provisional \
             {} s budget (roadmap section 7)",
            worst / 1000.0,
            SEED_BUDGET.as_secs()
        ));
    }
    for run in runs {
        if !run.seed_warnings.is_empty() {
            warnings.push(format!(
                "Boot-time report: {} logged {} seed warning(s)",
                run.label,
                run.seed_warnings.len()
            ));
        }
        if !run.fresh && run.created() > 0 {
            warnings.push(format!(
                "Boot-time report: the warm boot created {} resources; the fresh boot before it \
                 did not seed the whole set",
                run.created()
            ));
        }
    }
    let worst_load = runs
        .iter()
        .filter_map(|run| run.stored_load.map(|(ms, ..)| ms))
        .fold(0.0_f64, f64::max);
    let load_warn_ms = STORED_LOAD_WARN.as_secs_f64() * 1000.0;
    if worst_load > load_warn_ms {
        warnings.push(format!(
            "Boot-time report: a boot's stored-SearchParameter load took {:.2} s, over the {} s \
             line proposed for it; it reads every seeded tenant's SearchParameter partition",
            worst_load / 1000.0,
            STORED_LOAD_WARN.as_secs()
        ));
    }
    let (cassandra_version, cassandra_version_source) = cassandra_version(contact_point).await;
    json!({
        "report": "boot-time",
        "roadmap_item": "2.6",
        "budget": {
            "seed_per_fresh_tenant_ms": budget_ms,
            "basis": "roadmap section 7, adopted provisionally on 2026-11-06; a review \
                      threshold, not a gate",
        },
        "worst_fresh_tenant_seed_ms": round(worst),
        "stored_load_warning": {
            "above_ms": load_warn_ms,
            "basis": "proposed: half the seeding budget, because the load runs on every boot \
                      and every TTL refresh",
        },
        "worst_stored_load_ms": round(worst_load),
        "within_budget": worst <= budget_ms,
        "context": {
            "commit": commit(),
            "runner": runner(),
            "build_profile": if cfg!(debug_assertions) { "debug" } else { "release" },
            "cpus": std::thread::available_parallelism().map(usize::from).ok(),
            "cassandra_version": cassandra_version,
            "cassandra_version_source": cassandra_version_source,
            "contact_point": contact_point,
            "node": node,
        },
        "spans": {
            "launch_to_metadata_200_ms": "hfs launched to the first GET /metadata 200, polled \
                                          every 50 ms",
            "launch_to_backend_init_ms": "launch to \"Initializing Cassandra backend\"",
            "connect_ms": "\"Initializing Cassandra backend\" to \"Connected to Cassandra\": the \
                           driver session, the local-DC check and the base search registry's \
                           load from the spec file, which no line separates",
            "initialize_and_seed_ms": "\"Connected to Cassandra\" to the start of the stored \
                                       SearchParameter load; includes initialize (the \
                                       ten-table check), which logs no line of its own",
            "connected_to_last_seeded_line_ms": "\"Connected to Cassandra\" to the last \
                                                 \"Seeded spec …\" line, the span of the \
                                                 earlier hand measurement; null on a warm boot",
            "stored_search_parameter_load": "the \"Stored SearchParameters loaded\" line's \
                                             elapsed_ms, tenants and stored",
            "launch_to_listening_ms": "launch to \"Server listening\"",
        },
        "runs": runs.iter().map(Boot::to_json).collect::<Vec<_>>(),
        "warnings": warnings,
    })
}

fn boot_markdown(report: &Value, runs: &[Boot]) -> String {
    let seconds = |ms: f64| format!("{:.2} s", ms / 1000.0);
    let context = &report["context"];
    let worst = report["worst_fresh_tenant_seed_ms"].as_f64().unwrap_or(0.0);
    let verdict = if report["within_budget"] == true {
        "within the budget"
    } else {
        "**over the budget**"
    };
    let mut md = format!(
        "Provisional budget (roadmap section 7): {} s of seeding per fresh tenant on the single \
         node. Worst fresh-tenant seed: **{}**, {verdict}. Report only: this never fails the job.\n\n",
        SEED_BUDGET.as_secs(),
        seconds(worst),
    );
    md.push_str(
        "| Run | Launch → `/metadata` 200 | Launch → backend init | Connect + base registry | `initialize` + seed \
         | Stored SearchParameter load | Launch → listening | Created | Peak RSS |\n\
         | --- | --- | --- | --- | --- | --- | --- | --- | --- |\n",
    );
    for run in runs {
        let load = run.stored_load.map_or_else(
            || "no line".to_owned(),
            |(ms, tenants, stored)| format!("{} ({tenants} tenants, {stored} stored)", seconds(ms)),
        );
        let created = if run.seeded.is_empty() {
            "0 (the seeder's count found the sets)".to_owned()
        } else {
            run.seeded
                .iter()
                .map(|(kind, created, _, failed)| {
                    let failed = if *failed > 0 {
                        format!(", {failed} failed")
                    } else {
                        String::new()
                    };
                    format!("{created} {kind}{failed}")
                })
                .collect::<Vec<_>>()
                .join(" + ")
        };
        let rss = run.peak_rss_kib.map_or_else(
            || "n/a".to_owned(),
            |kib| format!("{:.0} MiB", kib as f64 / 1024.0),
        );
        md.push_str(&format!(
            "| {} | {} | {} | {} | {} | {load} | {} | {created} | {rss} |\n",
            run.label,
            seconds(run.to_metadata_ms),
            seconds(run.to_backend_init_ms),
            seconds(run.connect_ms),
            seconds(run.seed_ms),
            seconds(run.to_listening_ms),
        ));
    }

    let worst_load = report["worst_stored_load_ms"].as_f64().unwrap_or(0.0);
    md.push_str(&format!(
        "\n**The stored-SearchParameter load against the node's tenants.** It runs on every boot \
         and every TTL refresh, and reads every seeded tenant's 1,372-row SearchParameter \
         partition: an id scan, then a point read per row, all spec definitions it then skips. \
         Each fresh run adds one seeded tenant, so the change from the run before is the cost \
         of one; tenants without the seed hold a few rows and cost little. Worst load: **{}**; \
         a load over {} s (half the seeding budget, a proposed line) is a warning.\n\n\
         | Run | Tenants with a SearchParameter | Stored (non-spec) | Load | Change from the run before |\n\
         | --- | --- | --- | --- | --- |\n",
        seconds(worst_load),
        STORED_LOAD_WARN.as_secs(),
    ));
    let mut previous: Option<(f64, u64)> = None;
    for run in runs {
        match run.stored_load {
            Some((ms, tenants, stored)) => {
                let change = match previous {
                    Some((before, before_tenants)) => format!(
                        "{:+.2} s for {:+} tenant(s)",
                        (ms - before) / 1000.0,
                        tenants as i64 - before_tenants as i64
                    ),
                    None => "–".to_owned(),
                };
                md.push_str(&format!(
                    "| {} | {tenants} | {stored} | {} | {change} |\n",
                    run.label,
                    seconds(ms)
                ));
                previous = Some((ms, tenants));
            }
            None => md.push_str(&format!("| {} | – | – | no line | – |\n", run.label)),
        }
    }
    let text = |value: &Value| match value {
        Value::String(s) => s.clone(),
        Value::Null => "unknown".to_owned(),
        other => other.to_string(),
    };
    md.push_str(&format!(
        "\nEach run is a new `hfs` process with the conformance seed on; `warm` boots again on \
         the last fresh tenant. `initialize` + seed ends at {}; it includes the ten-table check, \
         which logs no line of its own. Connect + base registry is the driver session, the \
         local-DC check and the spec file's SearchParameter parse, which no line separates. \
         The first run's launch includes the first start of a newly built binary. The \
         stored-SearchParameter load reads every tenant on the node, so it grows with each \
         fresh run. Peak RSS is `VmHWM` once `hfs` serves (Linux only). Each boot's `hfs` log is in the artifact (`hfs-<run>.log`). Commit `{}`, runner `{}`, `{}` build, {} \
         CPUs, Cassandra {} ({}), node {} at `{}`.\n",
        runs.first().map_or("?", |run| run.seed_end),
        text(&context["commit"]),
        text(&context["runner"]),
        text(&context["build_profile"]),
        text(&context["cpus"]),
        text(&context["cassandra_version"]),
        text(&context["cassandra_version_source"]),
        text(&context["node"]),
        text(&context["contact_point"]),
    ));
    md
}

/// `CI_REPORT_COMMIT` in CI (the pull request's head, not the merge commit
/// `GITHUB_SHA` names on a pull request), otherwise `git rev-parse HEAD`.
fn commit() -> Option<String> {
    std::env::var("CI_REPORT_COMMIT")
        .or_else(|_| std::env::var("GITHUB_SHA"))
        .ok()
        .filter(|sha| !sha.is_empty())
        .or_else(|| {
            Command::new("git")
                .args(["rev-parse", "HEAD"])
                .current_dir(repo_path(""))
                .output()
                .ok()
                .filter(|out| out.status.success())
                .map(|out| String::from_utf8_lossy(&out.stdout).trim().to_owned())
        })
}

/// `RUNNER_NAME` in CI, otherwise `local (<hostname>)`.
fn runner() -> String {
    std::env::var("RUNNER_NAME").unwrap_or_else(|_| {
        let host = Command::new("hostname")
            .output()
            .ok()
            .map(|out| String::from_utf8_lossy(&out.stdout).trim().to_owned())
            .unwrap_or_default();
        format!("local ({host})")
    })
}

/// The node's `ReleaseVersion`, from `nodetool version` in the container that
/// publishes the contact point's port, and how it was found. `None` when no
/// such container is visible to `docker`.
async fn cassandra_version(contact_point: &str) -> (Option<String>, String) {
    let Some((_, port)) = contact_point.rsplit_once(':') else {
        return (None, format!("{contact_point} has no port"));
    };
    let published = format!(":{port}->{CQL_PORT}/tcp");
    let Some(containers) = docker_output(&["ps", "--format", "{{.Names}}\t{{.Ports}}"]).await
    else {
        return (None, "docker ps failed".to_owned());
    };
    let Some(name) = containers
        .lines()
        .find(|line| line.contains(&published))
        .and_then(|line| line.split('\t').next())
    else {
        return (None, format!("no container publishes {published}"));
    };
    let version = docker_output(&["exec", name, "nodetool", "version"])
        .await
        .and_then(|out| {
            out.lines()
                .find_map(|line| line.strip_prefix("ReleaseVersion:"))
                .map(|version| version.trim().to_owned())
        });
    (version, format!("nodetool version in {name}"))
}

/// The `docker` CLI's stdout, or `None` if it cannot run or fails.
async fn docker_output(args: &[&str]) -> Option<String> {
    let output = tokio::process::Command::new("docker")
        .args(args)
        .output()
        .await
        .ok()?;
    output
        .status
        .success()
        .then(|| String::from_utf8_lossy(&output.stdout).into_owned())
}

// The REST latency report (CI's per-operation latency, layer L10).

/// The directory `rest_latency_report` writes to; unset, it returns at once.
/// The same variable as `helios-persistence`'s `cassandra_latency_report`, so
/// one CI setting asks for both.
const LATENCY_REPORT_VAR: &str = "HFS_TEST_LATENCY_REPORT";

/// Measured `POST /Patient` + `GET /Patient/{id}` round trips.
const REST_ROUND_TRIPS: usize = 50;
/// Unmeasured round trips first: the first of each statement prepares it.
const REST_WARM_UP: usize = 5;

/// Nearest-rank percentile of sorted samples, `p` in (0, 1].
fn percentile(sorted: &[Duration], p: f64) -> Duration {
    let rank = ((p * sorted.len() as f64).ceil() as usize).clamp(1, sorted.len());
    sorted[rank - 1]
}

fn ms(d: Duration) -> f64 {
    (d.as_secs_f64() * 1_000_000.0).round() / 1000.0
}

fn latency_row(operation: &str, samples: &[Duration]) -> Value {
    let mut sorted = samples.to_vec();
    sorted.sort_unstable();
    json!({
        "operation": operation,
        "n": sorted.len(),
        "p50_ms": ms(percentile(&sorted, 0.50)),
        "p95_ms": ms(percentile(&sorted, 0.95)),
        "p99_ms": ms(percentile(&sorted, 0.99)),
        "max_ms": ms(*sorted.last().expect("samples")),
    })
}

/// A smoke trend of REST latency through the real `hfs` binary, **not** the
/// Step 8 benchmark: on a fresh tenant, without the conformance seed,
/// [`REST_WARM_UP`] unmeasured round trips, then [`REST_ROUND_TRIPS`] of
/// `POST /Patient` then `GET /Patient/{id}`, one request at a time over
/// loopback. Writes `hfs-rest-latency.json` and `.md` into the directory
/// `HFS_TEST_LATENCY_REPORT` names. No figure fails it; a request that does not
/// answer 201 or 200 does, since that is a broken measurement.
#[tokio::test]
async fn rest_latency_report() {
    let Some(dir) = std::env::var_os(LATENCY_REPORT_VAR)
        .map(PathBuf::from)
        .filter(|dir| !dir.as_os_str().is_empty())
    else {
        // Not requested; deliberately no skip line, because this is a report,
        // not a live test the CI node should have run.
        return;
    };
    let _lock;
    let _container;
    let contact_point = match test_url() {
        Some(url) => url,
        None => {
            _lock = CONTAINER_LOCK.lock().await;
            let node = OwnNode::start().await.unwrap_or_else(|| {
                panic!("{LATENCY_REPORT_VAR} is set, but {URL_VAR} is unset and Docker cannot be reached")
            });
            let contact_point = node.contact_point();
            _container = node;
            contact_point
        }
    };

    let mut hfs = Hfs::start(&contact_point, &unique_tenant("rest-latency"), false);
    hfs.wait_until_serving().await;
    let client = http();
    let started = Instant::now();
    let mut posts = Vec::with_capacity(REST_ROUND_TRIPS);
    let mut gets = Vec::with_capacity(REST_ROUND_TRIPS);
    for i in 0..REST_WARM_UP + REST_ROUND_TRIPS {
        let t = Instant::now();
        let created = client
            .post(format!("{}/Patient", hfs.base))
            .header(CONTENT_TYPE, "application/fhir+json")
            .json(&json!({"resourceType": "Patient", "name": [{"family": format!("Latency-{i}")}]}))
            .send()
            .await
            .expect("POST /Patient");
        let status = created.status();
        let body: Value = created.json().await.expect("the create's body is JSON");
        let post = t.elapsed();
        assert_eq!(
            status,
            StatusCode::CREATED,
            "POST {i}: {body}; hfs output:\n{}",
            hfs.output()
        );
        let id = body["id"].as_str().expect("the created resource has an id");

        let t = Instant::now();
        let read = client
            .get(format!("{}/Patient/{id}", hfs.base))
            .send()
            .await
            .expect("GET /Patient/{id}");
        let status = read.status();
        let _ = read.bytes().await.expect("the read's body");
        let get = t.elapsed();
        assert_eq!(
            status,
            StatusCode::OK,
            "GET Patient/{id}; hfs output:\n{}",
            hfs.output()
        );

        if i >= REST_WARM_UP {
            posts.push(post);
            gets.push(get);
        }
    }
    let total = started.elapsed();
    drop(hfs);

    let rows = [
        latency_row("POST /Patient", &posts),
        latency_row("GET /Patient/{id}", &gets),
    ];
    let profile = if cfg!(debug_assertions) {
        "debug"
    } else {
        "release"
    };
    let report = json!({
        "report": "hfs-rest-latency",
        "caveat": "single node, debug build, not the Step 8 benchmark",
        "through": "the hfs binary over loopback HTTP, one request at a time",
        "build_profile": profile,
        "contact_point": contact_point,
        "warm_up_round_trips": REST_WARM_UP,
        "total_s": (total.as_secs_f64() * 10.0).round() / 10.0,
        "operations": rows,
    });
    let mut md = format!(
        "_Single node, {profile} build, not the Step 8 benchmark._ Through the `hfs` binary \
         over loopback, one request at a time, on a fresh tenant without the conformance \
         seed, after {REST_WARM_UP} unmeasured round trips. Total {:.1} s (boot not \
         included).\n\n\
         | Operation | n | p50 (ms) | p95 (ms) | p99 (ms) | max (ms) |\n\
         | --- | ---: | ---: | ---: | ---: | ---: |\n",
        total.as_secs_f64()
    );
    for row in &rows {
        md.push_str(&format!(
            "| `{}` | {} | {} | {} | {} | {} |\n",
            row["operation"].as_str().expect("operation"),
            row["n"],
            row["p50_ms"],
            row["p95_ms"],
            row["p99_ms"],
            row["max_ms"],
        ));
    }
    std::fs::create_dir_all(&dir).unwrap_or_else(|e| panic!("create {}: {e}", dir.display()));
    let json_path = dir.join("hfs-rest-latency.json");
    let md_path = dir.join("hfs-rest-latency.md");
    std::fs::write(
        &json_path,
        serde_json::to_string_pretty(&report).expect("the report serialises") + "\n",
    )
    .unwrap_or_else(|e| panic!("write {}: {e}", json_path.display()));
    std::fs::write(&md_path, &md).unwrap_or_else(|e| panic!("write {}: {e}", md_path.display()));
    eprintln!("{md}");
    eprintln!("Wrote {} and {}", json_path.display(), md_path.display());
}

#[test]
fn the_startup_check_matches_the_whole_version() {
    assert!(reports_fhir_version("a fhir_version=R4 b", "R4"));
    assert!(reports_fhir_version("a fhir_version=R4", "R4"));
    assert!(reports_fhir_version("a fhir_version=R4B b", "R4B"));
    assert!(!reports_fhir_version("a fhir_version=R4B b", "R4"));
    assert!(!reports_fhir_version("no version here", "R4"));
}

#[test]
fn percentile_is_nearest_rank() {
    let samples: Vec<Duration> = (1..=100).map(Duration::from_millis).collect();
    assert_eq!(percentile(&samples, 0.50), Duration::from_millis(50));
    assert_eq!(percentile(&samples, 0.99), Duration::from_millis(99));
    assert_eq!(percentile(&samples, 1.0), Duration::from_millis(100));
    assert_eq!(
        percentile(&[Duration::from_millis(7)], 0.5),
        Duration::from_millis(7)
    );
}
