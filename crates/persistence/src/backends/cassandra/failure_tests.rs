//! Roadmap row 8.1's two node rows of section 6, "Restart" and "Node kill, RF 1": the failure tests that stop or
//! kill Cassandra itself, which `crash_tests.rs` leaves here (ADR-sam-michaels-0006, RV17).
//!
//! Both stop the node, so neither may touch the shared dev node (`hfs-cassandra-cassandra-1`, 127.0.0.1:59042).
//! Each starts a disposable container of its own, as `crates/hfs/tests/cassandra_milestone_a.rs`'s `OwnNode`
//! does: the image `docker/cassandra` pins, through its `entrypoint.sh`, a 512M heap and a 2 GiB limit, the
//! schema applied with the container's own `cqlsh`, and the CQL port published on the fixed loopback port
//! [`HOST_PORT`], so a restarted node is where the next backend looks. Drain, stop, kill and start go through
//! the `docker` CLI on that container's id; only one such container runs at a time ([`NODE_LOCK`]), and it is
//! removed, with its volume, when the test ends, failed or not.
//!
//! Both are `#[ignore]`d: they need Docker and take minutes. Run them with
//! `cargo test -p helios-persistence --features cassandra --lib backends::cassandra::failure_tests -- --ignored --nocapture --test-threads=1`.
//! A run that cannot reach Docker fails rather than skips, since it was asked for by name. The evidence of a
//! run is its `[failure case=…]` line on stderr.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fmt::Debug;
use std::sync::Arc;
use std::time::{Duration, Instant};

use cdrs_tokio::types::IntoRustByName;
use cdrs_tokio::types::blob::Blob;
use cdrs_tokio::types::value::Value;
use chrono::{DateTime, Utc};
use futures::stream::{self, StreamExt};
use parking_lot::Mutex;
use serde_json::{Value as Json, json};
use testcontainers::core::{CmdWaitFor, ExecCommand, IntoContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, GenericImage, ImageExt};

use super::CassandraConfig;
use super::backend::CassandraBackend;
use super::consistency::harness::{context, tenant_id};
use super::consistency::{
    Defect, IndexScan, Registry, ScanMode, ScannedRow, Scope, assert_consistent, index_consistency,
    version_ids,
};
use super::index_keys::{self, IndexKey};
use super::session::StatementKind;
use super::sweeper::{Intent, Rank, SweepOptions, SweepReport, SweepScope, plan_slices};
use super::test_support::{test_config, test_fhir_version};
use super::write::INTENT_SHARDS;
use crate::core::search::SearchProvider;
use crate::core::{ResourceStorage, VersionedStorage};
use crate::error::{ResourceError, StorageError};
use crate::tenant::TenantContext;
use crate::types::{SearchParamType, SearchParameter, SearchQuery, SearchValue, StoredResource};

/// `docker/cassandra/docker-compose.yml`'s image, pinned by the same digest as `cassandra_milestone_a.rs`.
const IMAGE_NAME: &str = "cassandra";
const IMAGE_TAG: &str =
    "5.0.9-trixie@sha256:618a493bcf1f817ea2f07288a46fa76fb2d9c4dfd5a04c28227336405782889c";
const ENTRYPOINT_IN_CONTAINER: &str = "/usr/local/bin/hfs-entrypoint.sh";
/// The line Cassandra logs once the native transport listens (first boot only; a restart polls CQL instead).
const CQL_LISTENING: &str = "Starting listening for CQL clients";
const FAST_START: &str = "-Dcassandra.skip_wait_for_gossip_to_settle=0 -Dcassandra.ring_delay_ms=0";
const MEMORY_LIMIT_BYTES: i64 = 2 * 1024 * 1024 * 1024;
const NANO_CPUS: i64 = 4_000_000_000;
const CQL_PORT: u16 = 9042;
/// The fixed loopback port the container's CQL port is published on: 100 above the shared node's 59042, so
/// the two cannot be confused, and the same after `docker start`.
const HOST_PORT: u16 = 59142;
/// A fixed name: a container left behind by a run that was itself killed makes the next run fail on the name
/// instead of starting a second node beside it.
const CONTAINER_NAME: &str = "hfs-failure-tests-node";
/// The shared dev node, which nothing here may name.
const SHARED_NODE_CONTAINER: &str = "hfs-cassandra-cassandra-1";
/// From `docker run` to the CQL log line, image pull included.
const NODE_STARTUP_TIMEOUT: Duration = Duration::from_secs(240);
/// From `docker start` to a backend that connects and passes its health check (commit-log replay included).
const READY_TIMEOUT: Duration = Duration::from_secs(240);
/// `docker stop --time`: after `nodetool drain` the node exits on SIGTERM at once; a stop that needs the
/// SIGKILL after this long is not a clean stop, and the restart test fails on it.
const STOP_GRACE_SECONDS: &str = "60";

/// Concurrent reads of the checks (R1, histories).
const READ_CONCURRENCY: usize = 32;

/// One node container at a time: each holds up to 2 GiB, and both bind [`HOST_PORT`].
static NODE_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Runs the `docker` CLI and returns its stdout; panics if it fails, and refuses to name the shared node.
async fn docker(args: &[&str]) -> String {
    assert!(
        !args.contains(&SHARED_NODE_CONTAINER),
        "docker {args:?} names the shared dev node, which no test may touch"
    );
    let output = tokio::process::Command::new("docker")
        .args(args)
        .output()
        .await
        .unwrap_or_else(|error| panic!("docker {args:?}: {error}"));
    assert!(
        output.status.success(),
        "docker {args:?} failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout).into_owned()
}

/// `relative` under the repository root.
fn repo_path(relative: &str) -> std::path::PathBuf {
    std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .join(relative)
}

/// A disposable Cassandra node of this module's, with the schema applied. Dropping it removes the container
/// and its volume.
struct Node {
    container: ContainerAsync<GenericImage>,
}

impl Node {
    /// Starts the container on [`HOST_PORT`] (loopback only) and applies the schema. Panics when the port is
    /// taken or Docker cannot start it.
    async fn start() -> Self {
        std::net::TcpListener::bind(("127.0.0.1", HOST_PORT)).unwrap_or_else(|error| {
            panic!("127.0.0.1:{HOST_PORT} must be free for the test's node: {error}")
        });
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
            .with_mapped_port(HOST_PORT, CQL_PORT.tcp())
            .with_container_name(CONTAINER_NAME)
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
                // `with_mapped_port` publishes on every interface; keep it on loopback.
                for bindings in host_config
                    .port_bindings
                    .iter_mut()
                    .flat_map(|map| map.values_mut())
                {
                    for binding in bindings.iter_mut().flatten() {
                        binding.host_ip = Some("127.0.0.1".to_string());
                    }
                }
            })
            .with_startup_timeout(NODE_STARTUP_TIMEOUT);
        let container = request.start().await.unwrap_or_else(|error| {
            panic!("the test's Cassandra container did not start: {error}")
        });
        let node = Self { container };
        let name = docker(&["inspect", "-f", "{{.Name}}", node.id()]).await;
        assert_eq!(name.trim(), format!("/{CONTAINER_NAME}"));
        let published = docker(&["port", node.id(), &format!("{CQL_PORT}/tcp")]).await;
        assert_eq!(
            published.trim(),
            format!("127.0.0.1:{HOST_PORT}"),
            "the node's CQL port is published on loopback only"
        );
        node.apply_schema().await;
        node
    }

    fn id(&self) -> &str {
        self.container.id()
    }

    /// Applies the keyspace, then the schema, with the container's `cqlsh`; the first is retried, since the
    /// node logs that it listens a moment before `cqlsh` can log in.
    async fn apply_schema(&self) {
        let deadline = Instant::now() + Duration::from_secs(120);
        loop {
            let keyspace = self
                .container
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
        self.container
            .exec(
                ExecCommand::new(["cqlsh", "-k", "helios", "-f", "/tmp/schema.cql"])
                    .with_cmd_ready_condition(CmdWaitFor::exit_code(0)),
            )
            .await
            .expect("apply schema.cql");
    }

    /// A new backend on the node, once it connects and passes its health check: polled, since after
    /// `docker start` the old CQL log line is already in the log.
    async fn backend(&self) -> Arc<CassandraBackend> {
        let deadline = Instant::now() + READY_TIMEOUT;
        loop {
            let error = match CassandraBackend::connect(CassandraConfig {
                contact_points: vec![format!("127.0.0.1:{HOST_PORT}")],
                ..test_config()
            })
            .await
            {
                Ok(backend) => match backend.readiness_check().await {
                    Ok(()) => return Arc::new(backend),
                    Err(error) => error.to_string(),
                },
                Err(error) => error.to_string(),
            };
            assert!(
                Instant::now() < deadline,
                "the node did not answer within {READY_TIMEOUT:?}: {error}"
            );
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }

    /// `docker inspect`'s `State.ExitCode`.
    async fn exit_code(&self) -> String {
        docker(&["inspect", "-f", "{{.State.ExitCode}}", self.id()])
            .await
            .trim()
            .to_string()
    }
}

impl Drop for Node {
    /// A synchronous backstop to testcontainers' own removal on drop, which runs on a worker of its own:
    /// `docker rm -f -v`, so the container and its anonymous volume are gone even when the test panicked.
    /// testcontainers' removal then finds nothing left to remove.
    fn drop(&mut self) {
        let _ = std::process::Command::new("docker")
            .args(["rm", "-f", "-v", self.container.id()])
            .output();
    }
}

/// The one scoped sweep (SW28, RV19), as `crash_tests.rs` runs it: `Tenants([t])`, grace 0,
/// `allow_short_grace`, `now` one millisecond ahead. Unwraps.
async fn pass(backend: &CassandraBackend, t: &str, since: DateTime<Utc>) -> SweepReport {
    backend
        .sweep_pass(SweepOptions {
            scope: SweepScope::Tenants(vec![t.to_string()]),
            grace: Duration::ZERO,
            now: Utc::now() + chrono::Duration::milliseconds(1),
            since,
            allow_short_grace: true,
        })
        .await
        .expect("a grace-0 pass is allowed here")
}

/// Every intent of tenant `t` enqueued from `since`: each of the 16 shards, sliced by the UTC hour (I3,
/// `read_slice`). Panics on an intent row of the tenant that does not decode.
async fn intents_of(backend: &CassandraBackend, t: &str, since: DateTime<Utc>) -> Vec<Intent> {
    let to = Utc::now() + chrono::Duration::milliseconds(1);
    let mut found = Vec::new();
    for shard in 0..INTENT_SHARDS as i16 {
        for slice in plan_slices(shard, since, to, chrono::Duration::hours(1)) {
            let read = backend
                .read_slice(&slice, Rank::Normal)
                .await
                .expect("read an intent slice");
            for row in read.rows {
                match row {
                    Ok(intent) if intent.tenant_id == t => found.push(intent),
                    Ok(_) => {}
                    Err(tenant) => assert!(
                        tenant.as_deref().is_some_and(|other| other != t),
                        "an intent row of {t} (or of no readable tenant) does not decode"
                    ),
                }
            }
        }
    }
    found
}

const GENDERS: [&str; 4] = ["male", "female", "other", "unknown"];

/// `Patient/{id}` at `version`: `active`, `gender` and `birthDate` move with the version, so each version's
/// token and date rows differ from the last.
fn patient(id: &str, version: i32, salt: usize) -> Json {
    let v = version as usize;
    json!({
        "resourceType": "Patient",
        "id": id,
        "active": version % 2 == 1,
        "gender": GENDERS[(salt + v) % GENDERS.len()],
        "birthDate": format!(
            "{:04}-{:02}-{:02}",
            1940 + (salt * 7 + v * 13) % 70,
            1 + (salt + v) % 12,
            1 + (salt * 5 + v) % 28
        ),
    })
}

fn token(name: &str, value: &str) -> SearchParameter {
    SearchParameter {
        name: name.to_string(),
        param_type: SearchParamType::Token,
        values: vec![SearchValue::eq(value)],
        ..Default::default()
    }
}

fn date(name: &str, value: &str) -> SearchParameter {
    SearchParameter {
        name: name.to_string(),
        param_type: SearchParamType::Date,
        values: vec![SearchValue::parse(value)],
        ..Default::default()
    }
}

// --- Restart ---

/// Patients of the restart test, each written in three versions.
const RESTART_PATIENTS: usize = 200;
/// Writes in flight while seeding.
const SEED_CONCURRENCY: usize = 8;
/// `_count` of every search page, so the type search takes five pages.
const PAGE_SIZE: u32 = 50;

/// One search of the snapshot: the `(id, versionId)` of every page, in order, and `search_count`.
#[derive(Debug, PartialEq)]
struct SearchSnap {
    label: &'static str,
    pages: Vec<Vec<(String, String)>>,
    count: u64,
}

/// What a client can read of the tenant.
#[derive(Debug, PartialEq)]
struct Snapshot {
    /// `read` of each id: the stored resource as JSON, or `"gone"`.
    reads: BTreeMap<String, Json>,
    /// `list_versions` of each id.
    histories: BTreeMap<String, Vec<String>>,
    /// `vread` of each listed version.
    vreads: BTreeMap<(String, String), Json>,
    count: u64,
    searches: Vec<SearchSnap>,
}

/// Every page of `query`, following `next_cursor`.
async fn every_page(
    backend: &CassandraBackend,
    tenant: &TenantContext,
    query: &SearchQuery,
) -> Vec<Vec<(String, String)>> {
    let mut query = query.clone();
    let mut pages = Vec::new();
    loop {
        let page = backend.search(tenant, &query).await.expect("search");
        pages.push(
            page.resources
                .items
                .iter()
                .map(|r| (r.id().to_string(), r.version_id().to_string()))
                .collect(),
        );
        match page.resources.page_info.next_cursor {
            Some(cursor) => query.cursor = Some(cursor),
            None => break,
        }
        assert!(pages.len() <= 100, "a search that does not end");
    }
    pages
}

async fn snapshot(
    backend: &CassandraBackend,
    tenant: &TenantContext,
    ids: &[String],
    queries: &[(&'static str, SearchQuery)],
) -> Snapshot {
    let mut snap = Snapshot {
        reads: BTreeMap::new(),
        histories: BTreeMap::new(),
        vreads: BTreeMap::new(),
        count: backend.count(tenant, Some("Patient")).await.expect("count"),
        searches: Vec::new(),
    };
    for id in ids {
        let read = match backend.read(tenant, "Patient", id).await {
            Ok(Some(stored)) => serde_json::to_value(&stored).expect("serialize"),
            Ok(None) => json!("missing"),
            Err(StorageError::Resource(ResourceError::Gone { .. })) => json!("gone"),
            Err(error) => panic!("read {id}: {error}"),
        };
        snap.reads.insert(id.clone(), read);
        let history = backend
            .list_versions(tenant, "Patient", id)
            .await
            .expect("list_versions");
        for version in &history {
            let stored = backend
                .vread(tenant, "Patient", id, version)
                .await
                .expect("vread");
            let stored = match stored {
                Some(stored) => serde_json::to_value(&stored).expect("serialize"),
                None => json!("missing"),
            };
            snap.vreads.insert((id.clone(), version.clone()), stored);
        }
        snap.histories.insert(id.clone(), history);
    }
    for (label, query) in queries {
        snap.searches.push(SearchSnap {
            label,
            pages: every_page(backend, tenant, query).await,
            count: backend
                .search_count(tenant, query)
                .await
                .expect("search_count"),
        });
    }
    snap
}

/// Panics at the first key whose value differs, or when the key sets differ.
#[track_caller]
fn assert_same<K: Ord + Debug, V: PartialEq + Debug>(
    what: &str,
    before: &BTreeMap<K, V>,
    after: &BTreeMap<K, V>,
) {
    assert_eq!(
        before.keys().collect::<Vec<_>>(),
        after.keys().collect::<Vec<_>>(),
        "{what}: the keys differ across the restart"
    );
    for (key, value) in before {
        assert_eq!(
            &after[key], value,
            "{what} {key:?} changed across the restart"
        );
    }
}

/// Seeds the tenant: `RESTART_PATIENTS` Patients in three versions each, `deleted` (two versions and a
/// delete marker) and `revived` (a version, a delete marker, a revive). Returns every id and the
/// `last_updated` of each Patient's third version.
async fn seed(
    backend: &Arc<CassandraBackend>,
    tenant: &TenantContext,
) -> Vec<(String, DateTime<Utc>)> {
    let version = test_fhir_version();
    let mut made: Vec<(String, DateTime<Utc>)> = stream::iter(0..RESTART_PATIENTS)
        .map(|n| {
            let (backend, tenant) = (backend.clone(), tenant.clone());
            async move {
                let id = format!("p{n:03}");
                let mut stored = backend
                    .create(&tenant, "Patient", patient(&id, 1, n), version)
                    .await
                    .expect("create");
                for v in 2..=3 {
                    stored = backend
                        .update(&tenant, &stored, patient(&id, v, n))
                        .await
                        .expect("update");
                    assert_eq!(stored.version_id(), v.to_string());
                }
                (id, stored.last_modified())
            }
        })
        .buffer_unordered(SEED_CONCURRENCY)
        .collect()
        .await;
    made.sort();

    let deleted = backend
        .create(tenant, "Patient", patient("deleted", 1, 7), version)
        .await
        .expect("create deleted");
    let deleted = backend
        .update(tenant, &deleted, patient("deleted", 2, 7))
        .await
        .expect("update deleted");
    backend
        .delete(tenant, "Patient", "deleted")
        .await
        .expect("delete");
    let revived = backend
        .create(tenant, "Patient", patient("revived", 1, 8), version)
        .await
        .expect("create revived");
    backend
        .delete(tenant, "Patient", "revived")
        .await
        .expect("delete revived");
    let (back, created) = backend
        .create_or_update(
            tenant,
            "Patient",
            "revived",
            patient("revived", 3, 8),
            version,
        )
        .await
        .expect("revive");
    assert!(created, "a revive answers created");
    assert_eq!(back.version_id(), "3");
    for stored in [deleted, revived] {
        made.push((stored.id().to_string(), stored.last_modified()));
    }
    made
}

/// Row "Restart": `nodetool drain`, `docker stop`, `docker start`. Every read, vread, history, count and
/// search answers exactly as before, no intent is left and the index is consistent.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Docker; starts its own Cassandra node (row 8.1)"]
async fn a_clean_restart_keeps_every_resource_and_version() {
    let _lock = NODE_LOCK.lock().await;
    let began = Instant::now();
    let node = Node::start().await;
    let backend = node.backend().await;
    let t = tenant_id("restart");
    let tenant = context(&t);
    let since = Utc::now() - chrono::Duration::seconds(5);

    let made = seed(&backend, &tenant).await;
    let report = pass(&backend, &t, since).await;
    assert!(report.is_complete(), "{report}");
    let ids: Vec<String> = made.iter().map(|(id, _)| id.clone()).collect();
    // The median third-version `last_updated` of the Patients, so `_lastUpdated=gt…` finds about half.
    let mut thirds: Vec<DateTime<Utc>> =
        made[..RESTART_PATIENTS].iter().map(|(_, at)| *at).collect();
    thirds.sort();
    let middle = thirds[RESTART_PATIENTS / 2].to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
    let queries: Vec<(&'static str, SearchQuery)> = vec![
        ("type", SearchQuery::new("Patient").with_count(PAGE_SIZE)),
        (
            "gender=female",
            SearchQuery::new("Patient")
                .with_parameter(token("gender", "female"))
                .with_count(PAGE_SIZE),
        ),
        (
            "birthdate=ge1980-01-01",
            SearchQuery::new("Patient")
                .with_parameter(date("birthdate", "ge1980-01-01"))
                .with_count(PAGE_SIZE),
        ),
        (
            "_lastUpdated=gt<median>",
            SearchQuery::new("Patient")
                .with_parameter(date("_lastUpdated", &format!("gt{middle}")))
                .with_count(PAGE_SIZE),
        ),
        (
            "gender=male&birthdate=lt1975",
            SearchQuery::new("Patient")
                .with_parameter(token("gender", "male"))
                .with_parameter(date("birthdate", "lt1975"))
                .with_count(PAGE_SIZE),
        ),
    ];

    let before = snapshot(&backend, &tenant, &ids, &queries).await;
    // The snapshot is not vacuous: every id has three versions, one is gone, and every search finds some.
    let live = RESTART_PATIENTS as u64 + 1;
    assert_eq!(before.count, live);
    assert_eq!(before.reads.len(), RESTART_PATIENTS + 2);
    assert_eq!(
        before
            .reads
            .values()
            .filter(|read| **read == json!("gone"))
            .count(),
        1
    );
    assert!(before.reads.values().all(|read| *read != json!("missing")));
    for (id, history) in &before.histories {
        assert_eq!(history, &["1", "2", "3"], "{id}");
    }
    assert_eq!(before.vreads.len(), 3 * (RESTART_PATIENTS + 2));
    for search in &before.searches {
        let found: usize = search.pages.iter().map(Vec::len).sum();
        assert!(found > 0, "{} finds nothing", search.label);
        assert_eq!(found as u64, search.count, "{}", search.label);
    }
    assert_eq!(before.searches[0].count, live);
    drop(backend);

    let stopping = Instant::now();
    docker(&["exec", node.id(), "nodetool", "drain"]).await;
    let drain_ms = stopping.elapsed().as_millis();
    docker(&["stop", "--time", STOP_GRACE_SECONDS, node.id()]).await;
    let stop_ms = stopping.elapsed().as_millis() - drain_ms;
    let exit_code = node.exit_code().await;
    assert_ne!(
        exit_code, "137",
        "the drained node was killed after {STOP_GRACE_SECONDS} s instead of stopping"
    );
    let starting = Instant::now();
    docker(&["start", node.id()]).await;
    let backend = node.backend().await;
    let start_to_ready_ms = starting.elapsed().as_millis();

    let after = snapshot(&backend, &tenant, &ids, &queries).await;
    assert_eq!(
        after.count, before.count,
        "count changed across the restart"
    );
    assert_same("read", &before.reads, &after.reads);
    assert_same("list_versions", &before.histories, &after.histories);
    assert_same("vread", &before.vreads, &after.vreads);
    assert_eq!(
        after.searches, before.searches,
        "a search changed across the restart"
    );
    let left = intents_of(&backend, &t, since).await;
    assert!(left.is_empty(), "intents left: {left:?}");
    assert_consistent(
        &index_consistency(&backend, &t, Scope::Tenant, ScanMode::Full, Registry::Fixed).await,
    );
    let line = format!(
        "[failure case=restart resources={} versions={} live={} searches={} search_pages={} \
         drain_ms={drain_ms} stop_ms={stop_ms} exit_code={exit_code} start_to_ready_ms={start_to_ready_ms} \
         total_ms={}]\n",
        after.reads.len(),
        after.vreads.len(),
        after.count,
        after.searches.len(),
        after.searches.iter().map(|s| s.pages.len()).sum::<usize>(),
        began.elapsed().as_millis(),
    );
    eprint!("{line}");
}

// --- Node kill, RF 1 ---

const WRITERS: usize = 8;
/// Each writer's ids get a create and then updates up to this version, then the writer moves to its next id.
const VERSIONS_PER_ID: i32 = 5;
/// Write load before the kill.
const LOAD_BEFORE_KILL: Duration = Duration::from_secs(30);
/// How long the writers get, after the kill, for their in-flight calls to fail before they are aborted.
const WRITERS_STOP_TIMEOUT: Duration = Duration::from_secs(90);
/// Added to the node's `commitlog_sync_period` for the loss window's bound.
const WINDOW_SLACK: Duration = Duration::from_secs(1);
/// How long the restarted node gets to replay and empty its batchlog before the checks read the index.
const BATCHLOG_DRAIN_TIMEOUT: Duration = Duration::from_secs(120);

/// How one write of a writer ended.
#[derive(Debug, Clone)]
enum Outcome {
    /// Still running when its task was aborted, or never answered.
    InFlight,
    Acked(Instant),
    Failed(Instant, String),
}

/// One write of a writer's sequence: `id` to `version` (version 1 is the create).
#[derive(Debug, Clone)]
struct Op {
    seq: usize,
    id: String,
    version: i32,
    /// [`patient`]'s `salt` for the body this write sent, so a check can extract its keys again.
    salt: usize,
    outcome: Outcome,
}

/// One writer: creates `w{writer}-{k}` and updates it to [`VERSIONS_PER_ID`], then the next `k`, one write at
/// a time, logging each write before it starts and its outcome when it ends. Stops at its first error, or
/// at `stop_at`.
async fn run_writer(
    backend: Arc<CassandraBackend>,
    tenant: TenantContext,
    writer: usize,
    log: Arc<Mutex<Vec<Op>>>,
    stop_at: Instant,
) {
    let fhir_version = test_fhir_version();
    let mut seq = 0;
    for k in 0.. {
        let id = format!("w{writer}-{k:05}");
        let mut current: Option<StoredResource> = None;
        for version in 1..=VERSIONS_PER_ID {
            if Instant::now() >= stop_at {
                return;
            }
            let salt = writer * 100_000 + k;
            let body = patient(&id, version, salt);
            log.lock().push(Op {
                seq,
                id: id.clone(),
                version,
                salt,
                outcome: Outcome::InFlight,
            });
            let result = match &current {
                None => backend.create(&tenant, "Patient", body, fhir_version).await,
                Some(stored) => backend.update(&tenant, stored, body).await,
            };
            let at = Instant::now();
            let failed = {
                let mut ops = log.lock();
                let op = ops.last_mut().expect("the write just logged");
                match result {
                    Ok(stored) => {
                        assert_eq!(stored.version_id(), version.to_string(), "{id}");
                        op.outcome = Outcome::Acked(at);
                        current = Some(stored);
                        false
                    }
                    Err(error) => {
                        op.outcome = Outcome::Failed(at, error.to_string());
                        true
                    }
                }
            };
            if failed {
                return;
            }
            seq += 1;
        }
    }
}

/// R1 of each id: `Some(version)` of a live row, `None` when there is no row. Panics on a deleted row (no
/// writer deletes) or a read error.
async fn current_versions(
    backend: &CassandraBackend,
    t: &str,
    ids: impl IntoIterator<Item = String>,
) -> HashMap<String, Option<i32>> {
    stream::iter(ids)
        .map(|id| async move {
            let row = backend
                .read_resource_row(t, "Patient", &id)
                .await
                .unwrap_or_else(|error| panic!("R1 of {id}: {error}"));
            if let Some(row) = &row {
                assert!(!row.is_deleted(), "{id} is deleted, but no writer deletes");
            }
            let version = row.map(|row| row.version_id);
            (id, version)
        })
        .buffer_unordered(READ_CONCURRENCY)
        .collect()
        .await
}

/// What survived of one writer's sequence.
#[derive(Debug, Default)]
struct Survival {
    acked: usize,
    /// Ack times of the acknowledged writes that are not present.
    lost: Vec<Instant>,
    /// Ack times of the acknowledged writes that are present.
    kept: Vec<Instant>,
    /// The writer's one unacknowledged write, if it had one, and whether it is present.
    in_flight: Option<bool>,
}

/// Checks that the writes of `ops` still present (R1 at or above the write's version) are a prefix of the
/// sequence: every acknowledged write but the last few, and then possibly the one unacknowledged write after
/// them, whose Paxos round may have committed. `Err` names the first write that breaks the prefix.
fn survival(
    when: &str,
    writer: usize,
    ops: &[Op],
    current: &HashMap<String, Option<i32>>,
) -> Result<Survival, String> {
    let present: Vec<bool> = ops
        .iter()
        .map(|op| {
            current
                .get(&op.id)
                .unwrap_or_else(|| panic!("no R1 read for {}", op.id))
                .is_some_and(|v| v >= op.version)
        })
        .collect();
    let cut = present.iter().take_while(|p| **p).count();
    if let Some(after) = present[cut..].iter().position(|p| *p) {
        let (lost, kept) = (&ops[cut], &ops[cut + after]);
        return Err(format!(
            "{when}: writer {writer}'s writes are not a clean prefix: #{} {}/v{} ({:?}) is lost but #{} {}/v{} \
             ({:?}) is present",
            lost.seq,
            lost.id,
            lost.version,
            lost.outcome,
            kept.seq,
            kept.id,
            kept.version,
            kept.outcome
        ));
    }
    let mut survived = Survival::default();
    for (n, (op, present)) in ops.iter().zip(&present).enumerate() {
        match &op.outcome {
            Outcome::Acked(at) => {
                survived.acked += 1;
                if *present {
                    survived.kept.push(*at);
                } else {
                    survived.lost.push(*at);
                }
            }
            Outcome::InFlight | Outcome::Failed(..) => {
                assert_eq!(
                    n + 1,
                    ops.len(),
                    "writer {writer}: only its last write may be unacknowledged"
                );
                survived.in_flight = Some(*present);
            }
        }
    }
    Ok(survived)
}

/// The scanned index rows of `t` that are ahead of R1, with R1's version: rows naming an id with no
/// `resources` row (`None`), or carrying a tag above the current version. The test expects none: no index
/// row of a write whose CAS was lost.
fn index_rows_ahead_of_r1<'a>(
    scan: &'a IndexScan,
    t: &str,
    current: &HashMap<String, Option<i32>>,
) -> Vec<(&'a ScannedRow, Option<i32>)> {
    let mut ahead = Vec::new();
    for row in scan.rows_of(t) {
        assert_eq!(row.resource_type, "Patient", "{row:?}");
        let version = *current
            .get(&row.id)
            .unwrap_or_else(|| panic!("no R1 read for {}", row.id));
        if version.is_none_or(|v| row.version_id > v) {
            ahead.push((row, version));
        }
    }
    ahead
}

/// Prints what explains the pre-sweep problems (`(id, what)`, an index row ahead of R1 or a defect with no
/// pending intent): for a few of their ids, each write of the id with its outcome and its ack time before
/// the kill, R1, and the problems; then the node's flush and commit-log replay lines, and its SSTables with
/// their modification times (UTC), to compare with `kill_at`.
async fn explain(
    node: &Node,
    problems: &[(String, String)],
    logs: &[Vec<Op>],
    current: &HashMap<String, Option<i32>>,
    kill_returned: Instant,
    kill_at: DateTime<Utc>,
) {
    let mut ids: Vec<&str> = Vec::new();
    for (id, _) in problems {
        if !ids.contains(&id.as_str()) {
            ids.push(id);
        }
    }
    let mut out = format!(
        "{} problems before the sweep, of {} ids; kill at {kill_at:?}\n",
        problems.len(),
        ids.len()
    );
    for id in ids.iter().take(5) {
        out.push_str(&format!(
            "  {id}: R1 {:?}\n",
            current.get(*id).copied().flatten()
        ));
        for op in logs.iter().flatten().filter(|op| op.id == *id) {
            let outcome = match &op.outcome {
                Outcome::Acked(at) => {
                    format!("acked {} ms before the kill", signed_ms(kill_returned, *at))
                }
                Outcome::Failed(_, error) => format!("failed: {error}"),
                Outcome::InFlight => "in flight".to_string(),
            };
            out.push_str(&format!("    #{} v{}: {outcome}\n", op.seq, op.version));
        }
        for (_, what) in problems.iter().filter(|(of, _)| of == id) {
            out.push_str(&format!("    {what}\n"));
        }
    }
    let log = docker(&["logs", node.id()]).await;
    let lines: Vec<&str> = log
        .lines()
        .filter(|line| {
            ["helios.", "helios/", "system.batches", "system/batches"]
                .iter()
                .any(|table| line.contains(table))
                && line.contains("lush")
                || line.contains("eplay")
                || line.contains("atchlog")
        })
        .collect();
    out.push_str(&format!(
        "node log, {} flush (helios, system.batches), replay and batchlog lines:\n",
        lines.len()
    ));
    for line in lines.iter().take(150) {
        out.push_str(&format!("  {line}\n"));
    }
    let sstables = docker(&[
        "exec",
        node.id(),
        "sh",
        "-c",
        "ls -l --time-style=+%H:%M:%S.%N /var/lib/cassandra/data/helios/*/*Data.db",
    ])
    .await;
    out.push_str("helios SSTables:\n");
    out.push_str(&sstables);
    eprint!("{out}");
}

/// Polls `system.batches` once a second until it is empty. A restarted node replays the logged batches left
/// in its batchlog some seconds after it starts, which would change the index under a scan. Returns the rows
/// the first poll found and how long the batchlog took to empty; panics after [`BATCHLOG_DRAIN_TIMEOUT`].
async fn wait_for_empty_batchlog(backend: &CassandraBackend) -> (usize, Duration) {
    let started = Instant::now();
    let mut first = None;
    loop {
        let rows = backend
            .session
            .rows(
                "SELECT id FROM system.batches",
                Vec::new(),
                StatementKind::Read,
            )
            .await
            .expect("system.batches")
            .len();
        let first_rows = *first.get_or_insert(rows);
        if rows == 0 {
            return (first_rows, started.elapsed());
        }
        assert!(
            started.elapsed() < BATCHLOG_DRAIN_TIMEOUT,
            "system.batches still holds {rows} rows (of {first_rows}) after {:?}",
            started.elapsed()
        );
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

/// The index table a key's row lives in.
fn table_of(key: &IndexKey) -> &'static str {
    match key {
        IndexKey::ResourcesByType => "resources_by_type",
        IndexKey::TokenCode { .. } => "token_code_index",
        IndexKey::TokenSystemCode { .. } => "token_system_code_index",
        IndexKey::TokenSystem { .. } => "token_system_index",
        IndexKey::Date { .. } => "date_index",
        IndexKey::DateByEnd { .. } => "date_index_by_end",
        IndexKey::Uri { .. } => "uri_index",
    }
}

/// `resource_versions.index_keys` of `Patient/{id}` version `version`; `None` when unset or no row.
async fn version_index_keys(
    backend: &CassandraBackend,
    t: &str,
    id: &str,
    version: i32,
) -> Option<Vec<u8>> {
    let rows = backend
        .session
        .rows(
            "SELECT index_keys FROM resource_versions \
             WHERE tenant_id = ? AND resource_type = ? AND id = ? AND version_id = ?",
            vec![
                Value::from(t),
                Value::from("Patient"),
                Value::from(id),
                Value::from(version),
            ],
            StatementKind::Read,
        )
        .await
        .expect("resource_versions");
    let row = rows.first()?;
    IntoRustByName::<Blob>::get_by_name(row, "index_keys")
        .expect("index_keys")
        .map(Blob::into_vec)
}

/// An `(id, version)` whose index rows (tagged `version`) are in some of the tables its key set names but
/// not in others, or in a table it names none of: part of the version's index writes applied. `Display` is
/// written by hand, one line with every field (a field read only by a derived `Debug` warns as dead code).
struct HalfApplied {
    id: String,
    version: i32,
    /// Where the key set came from: R1, the version row, or the body the writer sent, extracted again.
    source: &'static str,
    found: BTreeSet<&'static str>,
    expected: BTreeSet<&'static str>,
    rows: usize,
    expected_rows: usize,
}

impl std::fmt::Display for HalfApplied {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{} v{}: {} rows in {:?}, but its key set ({}) has {} rows in {:?}",
            self.id,
            self.version,
            self.rows,
            self.found,
            self.source,
            self.expected_rows,
            self.expected
        )
    }
}

/// R1's `version_id` and `index_keys` blob.
type R1Keys = (i32, Option<Vec<u8>>);

/// The index rows of one `(id, version tag)` the scan found: their tables and how many there are.
#[derive(Default)]
struct Tagged {
    tables: BTreeSet<&'static str>,
    rows: usize,
}

/// The `(id, version)` pairs of the scan whose rows are half applied (a diagnostic). Every pair the scan
/// holds is compared with that version's `index_keys`: R1's when it is the current version, else the version
/// row's, else (both lost with the CAS) a fresh extraction of the body the writer logged. Returns the half
/// applied pairs and how many pairs were compared.
async fn half_applied(
    backend: &CassandraBackend,
    t: &str,
    scan: &IndexScan,
    logs: &[Vec<Op>],
) -> (Vec<HalfApplied>, usize) {
    let mut groups: BTreeMap<(&str, i32), Tagged> = BTreeMap::new();
    for row in scan.rows_of(t) {
        let group = groups.entry((row.id.as_str(), row.version_id)).or_default();
        group.tables.insert(row.table);
        group.rows += 1;
    }
    let ids: BTreeSet<&str> = groups.keys().map(|(id, _)| *id).collect();
    let r1: HashMap<&str, Option<R1Keys>> = stream::iter(ids)
        .map(|id| async move {
            let row = backend
                .read_resource_row(t, "Patient", id)
                .await
                .unwrap_or_else(|error| panic!("R1 of {id}: {error}"));
            (id, row.map(|row| (row.version_id, row.index_keys)))
        })
        .buffer_unordered(READ_CONCURRENCY)
        .collect()
        .await;
    let salts: HashMap<&str, usize> = logs
        .iter()
        .flatten()
        .map(|op| (op.id.as_str(), op.salt))
        .collect();
    let mut half = Vec::new();
    for (
        &(id, version),
        Tagged {
            tables: found,
            rows,
        },
    ) in &groups
    {
        let stored = match r1.get(id).and_then(Option::as_ref) {
            Some((current, Some(blob))) if *current == version => Some(("r1", blob.clone())),
            _ => version_index_keys(backend, t, id, version)
                .await
                .map(|blob| ("version_row", blob)),
        };
        let (source, keys) = match stored {
            Some((source, blob)) => (
                source,
                index_keys::decode(&blob).unwrap_or_else(|error| {
                    panic!("{id} v{version}: index_keys do not decode: {error:?}")
                }),
            ),
            None => {
                let salt = *salts
                    .get(id)
                    .unwrap_or_else(|| panic!("{id} is no writer's id"));
                (
                    "re-extracted",
                    backend.index_keys_of(t, "Patient", &patient(id, version, salt)),
                )
            }
        };
        let expected: BTreeSet<&'static str> = keys.iter().map(table_of).collect();
        if *found != expected {
            half.push(HalfApplied {
                id: id.to_string(),
                version,
                source,
                found: found.clone(),
                expected,
                rows: *rows,
                expected_rows: keys.len(),
            });
        }
    }
    (half, groups.len())
}

/// The resource a defect is about; `None` for a failed read, which names none.
fn defect_id(defect: &Defect) -> Option<&str> {
    match defect {
        Defect::MissingRow { id, .. }
        | Defect::StaleExtraction { id, .. }
        | Defect::VersionReextraction { id, .. }
        | Defect::MarkerNotEmpty { id, .. }
        | Defect::BlobMismatch { id, .. }
        | Defect::MissingVersionRow { id, .. }
        | Defect::Undecodable { id, .. }
        | Defect::NoTypeKey { id, .. }
        | Defect::WriteTsMismatch { id, .. } => Some(id.as_str()),
        Defect::StrayRow { row }
        | Defect::WrongTag { row, .. }
        | Defect::WrongWriteTime { row, .. } => Some(row.id.as_str()),
        Defect::ReadFailed { .. } => None,
    }
}

/// `commitlog_sync` and `commitlog_sync_period` from the node's `system_views.settings`.
async fn commitlog_settings(backend: &CassandraBackend) -> (String, String) {
    let rows = backend
        .session
        .rows(
            "SELECT name, value FROM system_views.settings \
             WHERE name IN ('commitlog_sync', 'commitlog_sync_period')",
            Vec::new(),
            StatementKind::Read,
        )
        .await
        .expect("system_views.settings");
    let mut found = HashMap::new();
    for row in &rows {
        let name: String = row.get_r_by_name("name").expect("name");
        let value: Option<String> = row.get_by_name("value").expect("value");
        found.insert(name, value.unwrap_or_default());
    }
    let mut take = |name: &str| {
        found
            .remove(name)
            .unwrap_or_else(|| panic!("system_views.settings has no {name}"))
    };
    (take("commitlog_sync"), take("commitlog_sync_period"))
}

/// A duration setting as the node prints it (`10000ms`, `10s`, a bare number of milliseconds).
fn duration_setting(value: &str) -> Option<Duration> {
    let value = value.trim();
    let split = value
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(value.len());
    let (number, unit) = value.split_at(split);
    let number: u64 = number.parse().ok()?;
    let millis = match unit.trim().to_ascii_lowercase().as_str() {
        "" | "ms" | "milliseconds" => number,
        "s" | "seconds" => number * 1_000,
        "m" | "minutes" => number * 60_000,
        "h" | "hours" => number * 3_600_000,
        "us" | "µs" | "microseconds" => number / 1_000,
        "ns" | "nanoseconds" => number / 1_000_000,
        _ => return None,
    };
    Some(Duration::from_millis(millis))
}

/// `later - earlier` in milliseconds, negative when `later` is earlier.
fn signed_ms(later: Instant, earlier: Instant) -> i128 {
    match later.checked_duration_since(earlier) {
        Some(gap) => gap.as_millis() as i128,
        None => -(earlier.duration_since(later).as_millis() as i128),
    }
}

/// Row "Node kill, RF 1": 8 writers under load, the node killed with SIGKILL, then started again. Per writer
/// the acknowledged writes that survive are a clean prefix, those lost were acknowledged at most one
/// `commitlog_sync_period` (plus 1 s) before the kill, no index row is ahead of its resource, any defect
/// before the sweep belongs to a resource with a pending intent, and a grace-0 sweep heals the tenant.
/// On a single node with periodic commit-log sync, the index assertions are known to fail: a table that
/// flushed keeps writes the commit log lost, and the batchlog can replay a logged index batch whose CAS was
/// lost, so this test records that gap (roadmap row 8.1; decision pending).
/// When the pre-sweep checks find a problem, the test prints, before it fails, the writes of a few of the
/// ids concerned with their ack times, the node's flush, replay and batchlog log lines, and its SSTables.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs Docker; starts its own Cassandra node (row 8.1)"]
async fn a_node_killed_under_write_load_loses_at_most_a_clean_prefix() {
    let _lock = NODE_LOCK.lock().await;
    let began = Instant::now();
    let node = Node::start().await;
    let backend = node.backend().await;
    let t = tenant_id("node-kill");
    let tenant = context(&t);
    let since = Utc::now() - chrono::Duration::seconds(5);

    let logs: Vec<Arc<Mutex<Vec<Op>>>> = (0..WRITERS).map(|_| Arc::default()).collect();
    let load_began = Instant::now();
    let stop_at = load_began + LOAD_BEFORE_KILL + Duration::from_secs(60);
    let tasks: Vec<_> = logs
        .iter()
        .enumerate()
        .map(|(n, log)| {
            tokio::spawn(run_writer(
                backend.clone(),
                tenant.clone(),
                n,
                log.clone(),
                stop_at,
            ))
        })
        .collect();
    tokio::time::sleep(LOAD_BEFORE_KILL).await;
    for (n, task) in tasks.iter().enumerate() {
        assert!(
            !task.is_finished(),
            "writer {n} stopped before the kill: {:?}",
            logs[n].lock().last()
        );
    }

    let kill_sent = Instant::now();
    docker(&["kill", "-s", "KILL", node.id()]).await;
    let kill_returned = Instant::now();
    let kill_at = Utc::now();
    let deadline = tokio::time::Instant::now() + WRITERS_STOP_TIMEOUT;
    let mut aborted = 0;
    for task in tasks {
        let abort = task.abort_handle();
        match tokio::time::timeout_at(deadline, task).await {
            Ok(joined) => joined.expect("a writer panicked"),
            Err(_) => {
                abort.abort();
                aborted += 1;
            }
        }
    }
    let writers_stopped_ms = kill_returned.elapsed().as_millis();
    let exit_code = node.exit_code().await;
    assert_eq!(exit_code, "137", "the node was not killed with SIGKILL");
    drop(backend);
    let logs: Vec<Vec<Op>> = logs.iter().map(|log| log.lock().clone()).collect();
    for (n, ops) in logs.iter().enumerate() {
        if let Some(Op {
            outcome: Outcome::Failed(at, error),
            ..
        }) = ops.last()
        {
            assert!(
                *at >= kill_sent,
                "writer {n} failed before the kill: {error}"
            );
        }
    }

    let starting = Instant::now();
    docker(&["start", node.id()]).await;
    let backend = node.backend().await;
    let start_to_ready_ms = starting.elapsed().as_millis();
    let (batchlog_rows, batchlog_wait) = wait_for_empty_batchlog(&backend).await;
    let (sync, period_text) = commitlog_settings(&backend).await;
    let period = duration_setting(&period_text)
        .unwrap_or_else(|| panic!("commitlog_sync_period {period_text:?} does not parse"));
    let bound = period + WINDOW_SLACK;

    // Before any sweep, once the batchlog is replayed: what the node kept.
    let ids: HashSet<String> = logs.iter().flatten().map(|op| op.id.clone()).collect();
    let pending = intents_of(&backend, &t, since).await;
    let pending_ids: HashSet<&str> = pending.iter().map(|intent| intent.id.as_str()).collect();
    let own = t.clone();
    let scan = IndexScan::take(&backend, move |tenant| tenant == own).await;
    assert!(scan.failed().is_none(), "{:?}", scan.failed());
    let scanned: HashSet<String> = scan.rows_of(&t).iter().map(|row| row.id.clone()).collect();
    let current = current_versions(&backend, &t, ids.union(&scanned).cloned()).await;
    let (before, not_prefix): (Vec<_>, Vec<_>) = logs
        .iter()
        .enumerate()
        .map(|(n, ops)| survival("before the sweep", n, ops, &current))
        .partition(Result::is_ok);
    let before: Vec<Survival> = before.into_iter().map(Result::unwrap).collect();
    let acked: usize = before.iter().map(|s| s.acked).sum();
    let lost: usize = before.iter().map(|s| s.lost.len()).sum();
    let in_flight = before.iter().filter(|s| s.in_flight.is_some()).count();
    let in_flight_present = before.iter().filter(|s| s.in_flight == Some(true)).count();
    let earliest_lost = before.iter().flat_map(|s| s.lost.iter()).min().copied();
    let latest_kept = before.iter().flat_map(|s| s.kept.iter()).max().copied();
    let window_ms = earliest_lost.map_or(0, |at| signed_ms(kill_returned, at));
    let kept_until_ms = latest_kept.map_or(0, |at| signed_ms(kill_returned, at));
    let line = format!(
        "[failure case=node-kill writers={WRITERS} acked={acked} lost={lost} in_flight={in_flight} \
         in_flight_present={in_flight_present} writers_not_prefix={} aborted={aborted} window_ms={window_ms} bound_ms={} \
         last_kept_ack_before_kill_ms={kept_until_ms} kill_ms={} commitlog_sync={sync} \
         commitlog_sync_period={period_text} exit_code={exit_code} load_ms={} writers_stopped_ms={writers_stopped_ms} \
         start_to_ready_ms={start_to_ready_ms} batchlog_rows_at_start={batchlog_rows} batchlog_wait_ms={} \
         pending_intents={}]\n",
        not_prefix.len(),
        bound.as_millis(),
        kill_returned.duration_since(kill_sent).as_millis(),
        kill_sent.duration_since(load_began).as_millis(),
        batchlog_wait.as_millis(),
        pending.len(),
    );
    eprint!("{line}");

    let ahead = index_rows_ahead_of_r1(&scan, &t, &current);
    let report =
        index_consistency(&backend, &t, Scope::Tenant, ScanMode::Full, Registry::Fixed).await;
    let unexplained: Vec<&Defect> = report
        .defects
        .iter()
        .filter(|defect| defect_id(defect).is_none_or(|id| !pending_ids.contains(id)))
        .collect();
    let (half, compared) = half_applied(&backend, &t, &scan, &logs).await;
    let half_with_intent = half
        .iter()
        .filter(|pair| pending_ids.contains(pair.id.as_str()))
        .count();
    let line = format!(
        "[failure case=node-kill before_sweep index_rows_without_r1={} index_rows_above_r1={} defects={} \
         defects_without_intent={} versions_compared={compared} half_applied={} \
         half_applied_with_intent={half_with_intent}]\n",
        ahead
            .iter()
            .filter(|(_, version)| version.is_none())
            .count(),
        ahead
            .iter()
            .filter(|(_, version)| version.is_some())
            .count(),
        report.defects.len(),
        unexplained.len(),
        half.len(),
    );
    eprint!("{line}");
    let mut out = String::new();
    for pair in half.iter().take(5) {
        out.push_str(&format!("  half applied: {pair}\n"));
    }
    eprint!("{out}");

    // A serial read of each id with a row ahead of R1 finishes any Paxos round left in progress: an id whose
    // R1 then reaches the row's version had its proposal accepted and only its commit lost; one still absent
    // or behind lost its CAS.
    let ahead_ids: BTreeSet<String> = ahead.iter().map(|(row, _)| row.id.clone()).collect();
    let serial_started = Instant::now();
    let serial: HashMap<String, Option<i32>> = stream::iter(ahead_ids.iter().cloned())
        .map(|id| {
            let (backend, t) = (&backend, &t);
            async move {
                let row = backend
                    .serial_read_resource_row(t, "Patient", &id)
                    .await
                    .unwrap_or_else(|error| panic!("serial R1 of {id}: {error}"));
                (id, row.map(|row| row.version_id))
            }
        })
        .buffer_unordered(READ_CONCURRENCY)
        .collect()
        .await;
    let serial_ms = serial_started.elapsed().as_millis();
    let (cas_lost, paxos_left): (Vec<_>, Vec<_>) = ahead
        .iter()
        .partition(|(row, _)| serial[&row.id].is_none_or(|version| version < row.version_id));
    let cas_lost_ids: BTreeSet<&str> = cas_lost.iter().map(|(row, _)| row.id.as_str()).collect();
    let line = format!(
        "[failure case=node-kill serial_read ahead_ids={} cas_lost_ids={} paxos_left_ids={} \
         cas_lost_rows={} paxos_left_rows={} serial_ms={serial_ms}]\n",
        ahead_ids.len(),
        cas_lost_ids.len(),
        ahead_ids.len() - cas_lost_ids.len(),
        cas_lost.len(),
        paxos_left.len(),
    );
    eprint!("{line}");
    let mut problems: Vec<(String, String)> = cas_lost
        .iter()
        .map(|(row, version)| {
            (
                row.id.clone(),
                format!(
                    "ahead of R1 {version:?} (serial read {:?}): {row:?}",
                    serial[&row.id]
                ),
            )
        })
        .collect();
    for defect in &unexplained {
        let id = defect_id(defect).unwrap_or("?").to_string();
        problems.push((id, format!("no pending intent: {defect}")));
    }
    if !problems.is_empty() {
        explain(&node, &problems, &logs, &current, kill_returned, kill_at).await;
    }

    if let Some(Err(error)) = not_prefix.first() {
        panic!("{error}");
    }
    assert!(acked > 0, "no write was acknowledged");
    assert!(
        window_ms <= bound.as_millis() as i128,
        "a write acknowledged {window_ms} ms before the kill was lost; the bound is {} ms",
        bound.as_millis()
    );
    if let Some((row, _)) = cas_lost.first() {
        panic!(
            "before the sweep: {} index rows of {} ids are ahead of R1 even after a serial read (CAS lost); \
             the first, of {} (R1 {:?}): {row:?}",
            cas_lost.len(),
            cas_lost_ids.len(),
            row.id,
            serial[&row.id]
        );
    }
    if let Some(defect) = unexplained.first() {
        panic!(
            "before the sweep: {} defects belong to no resource with a pending intent; the first: {defect}",
            unexplained.len()
        );
    }

    // After one grace-0 sweep: healed. The writers are gone and the node restarted, so no CAS of theirs can
    // still apply; an accepted Paxos proposal is finished by the sweep's own serial read (SW12).
    let report = pass(&backend, &t, since).await;
    assert!(report.is_complete(), "{report}");
    let line = format!("[failure case=node-kill sweep {report}]\n");
    eprint!("{line}");
    let current = current_versions(&backend, &t, ids.iter().cloned()).await;
    let after: Vec<Survival> = logs
        .iter()
        .enumerate()
        .map(|(n, ops)| {
            survival("after the sweep", n, ops, &current).unwrap_or_else(|e| panic!("{e}"))
        })
        .collect();
    for (n, (before, after)) in before.iter().zip(&after).enumerate() {
        assert!(
            after.lost.len() <= before.lost.len(),
            "writer {n}: the sweep lost writes ({} lost before, {} after)",
            before.lost.len(),
            after.lost.len()
        );
    }
    assert_consistent(
        &index_consistency(&backend, &t, Scope::Tenant, ScanMode::Full, Registry::Fixed).await,
    );
    let left = intents_of(&backend, &t, since).await;
    assert!(left.is_empty(), "intents left after the sweep: {left:?}");
    let present: Vec<(String, i32)> = current
        .iter()
        .filter_map(|(id, version)| version.map(|v| (id.clone(), v)))
        .collect();
    let histories: Vec<(String, i32, Vec<i32>)> = stream::iter(present.iter().cloned())
        .map(|(id, v)| {
            let backend = &backend;
            let t = &t;
            async move {
                let history = version_ids(backend, t, "Patient", &id).await;
                (id, v, history)
            }
        })
        .buffer_unordered(READ_CONCURRENCY)
        .collect()
        .await;
    for (id, v, history) in &histories {
        assert_eq!(
            history,
            &(1..=*v).collect::<Vec<i32>>(),
            "the history of {id}"
        );
    }
    assert_eq!(
        backend
            .count(&tenant, Some("Patient"))
            .await
            .expect("count"),
        present.len() as u64,
        "count after the sweep"
    );
    let lost_after: usize = after.iter().map(|s| s.lost.len()).sum();
    let line = format!(
        "[failure case=node-kill after_sweep lost={lost_after} resources={} total_ms={}]\n",
        present.len(),
        began.elapsed().as_millis()
    );
    eprint!("{line}");
}
