//! The write engine: every compare-and-swap on `resources` goes through it
//! (ADR-aacruzgon-0050), and `create` is its first user.
//!
//! The six steps of every write (`cassandra-discussion.md`, "Write path";
//! `docs/Cassandra/schema/walkthrough.md` 3.1). Each operation's own file
//! holds step 1 (its permission check, its pre-read, its key set) and its
//! loop; the engine, [`CassandraBackend::run_cas`], runs steps 2 to 6 for one
//! [`CasPlan`]:
//!
//! 1. The operation's own: `tenant.check_permission`; for a SearchParameter,
//!    `K(N+1)` from the shared extractor ([`CassandraBackend::index_keys_of`],
//!    IW1 to IW6), its long texts hashed once (ADR-aacruzgon-0079); `K(N)` from R1's
//!    `index_keys` (G22). The engine adds the size bound on what the CAS
//!    carries ([`MAX_CAS_PAYLOAD_BYTES`], ADR-aacruzgon-0053) before anything is written.
//! 2. On update, delete and revive, V3: row `N` rewritten at `ts(N) − 1`,
//!    before the CAS (G40). Then I1, the intent row, at `LOCAL_QUORUM`,
//!    carrying this attempt's `write_id` and target version. If the request
//!    has been held up since the intent's stamp so long that the CAS could
//!    end past the sweeper's grace, a fresh intent is written before the CAS
//!    ([`CassandraBackend::run_cas`], ADR-aacruzgon-0098).
//! 3. The CAS, at `LOCAL_SERIAL` / `LOCAL_QUORUM`, never re-sent by the
//!    driver: C1 `INSERT … IF NOT EXISTS` (create, version 1), C2 update and
//!    C3 soft delete `IF version_id = N AND deleted_at = 0`, C4 revive
//!    `IF version_id = N`, setting `deleted_at = 0` (G39).
//! 4. V1 (content) or V2 (delete marker) for the new version,
//!    `USING TIMESTAMP ts(N+1)`, acknowledged before step 5 starts (IW24).
//! 5. The index delta at `ts(N+1)` ([`index_delta`]): delete the rows of
//!    `K(N)` that `K(N+1)` does not have, compared by each table's primary
//!    key, so a date key both versions have is only re-inserted (IW7);
//!    insert `K(N+1)`. Every row of one partition goes as one unit; the
//!    units are packed into logged batches of at most 4,864 wire bytes,
//!    never splitting a unit for its bytes (a unit over the limit goes
//!    alone, as one batch). A unit of more than 65,535 statements, the
//!    native protocol's limit, or of more than 8 MiB of statements, half
//!    the node's default 16 MiB message limit (less on a heap under
//!    640 MiB), is split into pieces of whole rows, all at `ts(N+1)`; the
//!    `resources_by_type` unit is never split (ADR-aacruzgon-0089,
//!    amending IW11). The batches go at once, at most 8 in flight (IW9 B,
//!    IW11, IW12; [`CassandraBackend::write_index_delta`]).
//! 6. I2, the intent delete.
//!
//! Steps 4 and 5 take plain inputs ([`VersionRow`], [`VersionKeys`], a
//! timestamp and a number of tries), not the request's [`CasPlan`], so the
//! sweeper and repair write through the same code (IW17 = SW14). The Step 5
//! decisions cited here as IW… are recorded in ADR-sam-michaels-0006.
//!
//! **What `K(V)` holds in Step 3.** Only the `resources_by_type` row (X1),
//! pulled forward from Step 5 so that `count` works and the conformance
//! seeder can run at boot. Its key includes the version's `last_updated`, so
//! an update moves it from `(lu(N), id)` to `(lu(N+1), id)` and a delete
//! removes it. The token, date and URI rows of
//! `SearchParameterExtractor::extract` join `K(V)` in Step 5; nothing here
//! changes then except the key set.
//!
//! **Failure handling** (design, "When the LWT outcome is unknown";
//! ADR-aacruzgon-0024, 0026, 0034, 0035, 0050, 0051; walkthrough 3.1):
//!
//! - V3 or I1 fails: its error, by the table for plain statements; this
//!   attempt changed nothing (V3 only rewrites row `N` at an older
//!   timestamp). Once an earlier attempt's outcome was unknown, that attempt
//!   may have applied, so the error answers as R2's does, 504 for a timeout
//!   and 503 for anything else, and the earlier attempt is left for the
//!   sweeper (ADR-aacruzgon-0067). So does a later turn's R1, the decoding
//!   of its row included ([`CasRequest::pre_read_row`],
//!   [`CasRequest::after_unknown`]); a decoding error, which no statement
//!   logged, is logged before the 503 replaces its message (#84).
//! - The CAS is refused before it runs (the errors [`classify_cas_failure`]
//!   takes as not applied): its error, by the table for plain statements,
//!   with no retry (ADR-aacruzgon-0050); after an earlier attempt's unknown
//!   outcome, as R2's error, 504 or 503 (ADR-aacruzgon-0067).
//! - The CAS answers not applied: a definite miss. The attempt's intent row
//!   is deleted, and the miss is mapped from the returned columns
//!   ([`CasMiss::of`]): `[applied]` alone is "no row", `deleted_at > 0` is
//!   "deleted", another `version_id` is "another version", and `IF NOT
//!   EXISTS` returning a row is "exists". The operation decides what a miss
//!   means for it (an error, a retry, or its loop's next turn).
//! - The CAS's outcome is unknown (every error except those that prove it
//!   was not executed; see [`classify_cas_failure`]): R2 at `LOCAL_SERIAL`,
//!   then [`decide`](CassandraBackend::decide) against every `write_id` the
//!   request has used. "Unchanged" re-runs the attempt, with a fresh
//!   `write_id`, `last_updated` and intent, after a 5 to 25 ms pause, at most
//!   [`UNKNOWN_OUTCOME_RERUNS`] times per request. "Another writer" is a
//!   definite miss, mapped from R2's row as the CAS's own miss would be: a
//!   deleted row is "deleted", so a delete in the gap is `NotFound` on both
//!   paths. R2's and R3's own errors are never classified as a CAS
//!   (ADR-aacruzgon-0050): a timeout is 504, and every other error is 503,
//!   since the write may have applied ([`map_lookup_error`]; D3
//!   sub-decision 4, ADR-aacruzgon-0055).
//! - **Every 503 that may have applied says so** (ADR-aacruzgon-0077): R2's
//!   and R3's, every statement's after an unknown outcome, and the
//!   undecidable outcome's carry a message that the write may have been
//!   stored, never the plain table's "Cassandra cannot serve the request
//!   right now" or "no Cassandra node could be reached"
//!   ([`unavailable_unless_timeout`], [`undecidable`]). A 504's
//!   message is never sent to the client, so it is left as it is.
//! - **An earlier attempt may apply late** (ADR-aacruzgon-0051). Once any
//!   attempt's outcome was unknown, every later look at the row is first
//!   matched against it: a definite miss (C1's returned row, or an R2 after
//!   a C2, C3 or C4 miss), and the operation's next pre-read
//!   ([`CassandraBackend::check_earlier_attempts`]). A match is that
//!   attempt's success, and steps 4 to 6 use its values and its intent.
//! - Steps 4 and 5 fail: retried with the same timestamps, except a statement
//!   the node refuses as `Invalid`, which no retry changes; when the retries
//!   run out the write still succeeds and its intent row is left for the
//!   sweeper (G23), on every operation: a 5xx after an applied CAS would make
//!   a client's retried request write twice. When step 4 fails, step 5 is not
//!   sent at all (IW24), so search never finds a version whose row vread and
//!   `_history` cannot open; the sweeper writes both.
//! - Step 6 fails: ignored; the sweeper deletes the intent.

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use cdrs_tokio::error::Error as CdrsError;
use cdrs_tokio::frame::message_error::ErrorType;
use cdrs_tokio::types::IntoRustByName;
use cdrs_tokio::types::blob::Blob;
use cdrs_tokio::types::rows::Row;
use cdrs_tokio::types::value::Value;
use chrono::{DateTime, Timelike, Utc};
use futures::StreamExt;
use helios_fhir::FhirVersion;
use serde_json::Value as Json;
use uuid::Uuid;

use super::backend::CassandraBackend;
use super::batch::{
    BatchFailure, IndexCql, IndexStatement, MAX_BATCH_BYTES, classify_failure, pack, piece_len,
    wire_bytes,
};
#[cfg(test)]
use super::batch::{MAX_BATCH_STATEMENTS, MAX_PIECE_BYTES};
#[cfg(test)]
use super::checkpoint::Checkpoint;
use super::errors::{BACKEND_NAME, is_invalid, map_driver_error};
use super::index_keys::{self, IndexKey, Partition};
use super::read::{ResourceRow, SELECT_RESOURCE};
use super::session::{DriverError, NO_NODE_IN_PLAN, StatementKind};
use super::stats::{CasCounters, IndexWriteStats, MissKind};
use crate::error::{
    BackendError, ConcurrencyError, ResourceError, StorageError, StorageResult, ValidationDetail,
    ValidationError, ValidationSeverity,
};
use crate::search::SearchParameterExtractor;
use crate::tenant::{Operation, TenantContext};
use crate::types::StoredResource;

/// I1: the intent row. TTL from the table's `default_time_to_live`.
const INSERT_INTENT: &str = "INSERT INTO pending_index_writes \
     (bucket, shard, enqueued_at, tenant_id, resource_type, id, write_id, version_id) \
     VALUES (?, ?, ?, ?, ?, ?, ?, ?)";

/// I2: the intent delete, by I1's full key.
const DELETE_INTENT: &str = "DELETE FROM pending_index_writes \
     WHERE bucket = ? AND shard = ? AND enqueued_at = ? \
     AND tenant_id = ? AND resource_type = ? AND id = ?";

/// C1: create, version 1, `deleted_at = 0` (live; G39).
pub(super) const INSERT_RESOURCE_IF_NOT_EXISTS: &str = "INSERT INTO resources \
     (tenant_id, resource_type, id, version_id, data, last_updated, created_at, \
      fhir_version, write_ts, write_id, index_keys, deleted_at) \
     VALUES (?, ?, ?, 1, ?, ?, ?, ?, ?, ?, ?, 0) IF NOT EXISTS";

/// C2: update of a live row, `N → N+1`; `fhir_version` is the row's, fixed
/// at create (walkthrough `:104-109`).
pub(super) const UPDATE_RESOURCE_IF_VERSION: &str = "UPDATE resources \
     SET version_id = ?, data = ?, last_updated = ?, fhir_version = ?, \
         write_ts = ?, write_id = ?, index_keys = ? \
     WHERE tenant_id = ? AND resource_type = ? AND id = ? \
     IF version_id = ? AND deleted_at = 0";

/// C3: soft delete, `N → N+1`, never a CQL `DELETE`: `deleted_at = lu(N+1)`
/// and `index_keys` the empty set, `0x0100` (walkthrough `:111-116`).
pub(super) const SOFT_DELETE_RESOURCE_IF_VERSION: &str = "UPDATE resources \
     SET version_id = ?, deleted_at = ?, last_updated = ?, write_ts = ?, write_id = ?, \
         index_keys = 0x0100 \
     WHERE tenant_id = ? AND resource_type = ? AND id = ? \
     IF version_id = ? AND deleted_at = 0";

/// C4: revive a deleted row, `N → N+1`, with `deleted_at = 0`, an ordinary
/// cell newer than the delete's, so no tombstone (G39); `fhir_version` is
/// the original, from R1 (G13; walkthrough `:118-127`).
pub(super) const REVIVE_RESOURCE_IF_VERSION: &str = "UPDATE resources \
     SET version_id = ?, data = ?, last_updated = ?, fhir_version = ?, \
         write_ts = ?, write_id = ?, index_keys = ?, deleted_at = 0 \
     WHERE tenant_id = ? AND resource_type = ? AND id = ? \
     IF version_id = ?";

/// R3, reduced to what a superseded unknown outcome needs (G36).
const SELECT_VERSION_WRITE_ID: &str = "SELECT write_id FROM resource_versions \
     WHERE tenant_id = ? AND resource_type = ? AND id = ? AND version_id = ?";

/// V1: a content version row, `USING TIMESTAMP ts(V)`. V3 of a content row
/// uses the same text at `ts(N) − 1`, leaving `deleted_at` unset.
pub(super) const INSERT_VERSION: &str = "INSERT INTO resource_versions \
     (tenant_id, resource_type, id, version_id, data, last_updated, fhir_version, \
      write_ts, write_id, index_keys) \
     VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?) USING TIMESTAMP ?";

/// V2: a delete marker, `data` unset and `index_keys` the empty set,
/// `USING TIMESTAMP ts(V)`. V3 of a marker uses the same text at
/// `ts(N) − 1` (walkthrough `:145-158`).
pub(super) const INSERT_DELETE_MARKER: &str = "INSERT INTO resource_versions \
     (tenant_id, resource_type, id, version_id, last_updated, deleted_at, fhir_version, \
      write_ts, write_id, index_keys) \
     VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?) USING TIMESTAMP ?";

/// X1: the `resources_by_type` row, `USING TIMESTAMP ts(V)` (G34: it carries
/// the resource's `fhir_version`). An [`IndexCql`], so it may go in a batch.
const INSERT_RESOURCES_BY_TYPE: IndexCql = IndexCql::new(
    "INSERT INTO resources_by_type \
     (tenant_id, resource_type, last_updated, id, version_id, fhir_version) \
     VALUES (?, ?, ?, ?, ?, ?) USING TIMESTAMP ?",
);

/// X1's delete, of the row at the old version's `last_updated`,
/// `USING TIMESTAMP ts(N+1)` (walkthrough `:238-239`). `resources_by_type`
/// is an index table: a CQL `DELETE` there is expected (D6).
const DELETE_RESOURCES_BY_TYPE: IndexCql = IndexCql::new(
    "DELETE FROM resources_by_type USING TIMESTAMP ? \
     WHERE tenant_id = ? AND resource_type = ? AND last_updated = ? AND id = ?",
);

/// X2: the `token_code_index` row (`token_code_index` in `schema.cql`).
const INSERT_TOKEN_CODE: IndexCql = IndexCql::new(
    "INSERT INTO token_code_index \
     (tenant_id, resource_type, param, code, last_updated, id, system, version_id) \
     VALUES (?, ?, ?, ?, ?, ?, ?, ?) USING TIMESTAMP ?",
);

/// X2's delete, from `token_code_index`.
const DELETE_TOKEN_CODE: IndexCql = IndexCql::new(
    "DELETE FROM token_code_index USING TIMESTAMP ? \
     WHERE tenant_id = ? AND resource_type = ? AND param = ? AND code = ? \
     AND last_updated = ? AND id = ? AND system = ?",
);

/// X3: the `token_system_code_index` row.
const INSERT_TOKEN_SYSTEM_CODE: IndexCql = IndexCql::new(
    "INSERT INTO token_system_code_index \
     (tenant_id, resource_type, param, system, code, last_updated, id, version_id) \
     VALUES (?, ?, ?, ?, ?, ?, ?, ?) USING TIMESTAMP ?",
);

/// X3's delete, from `token_system_code_index`.
const DELETE_TOKEN_SYSTEM_CODE: IndexCql = IndexCql::new(
    "DELETE FROM token_system_code_index USING TIMESTAMP ? \
     WHERE tenant_id = ? AND resource_type = ? AND param = ? AND system = ? AND code = ? \
     AND last_updated = ? AND id = ?",
);

/// X4: the `token_system_index` row.
const INSERT_TOKEN_SYSTEM: IndexCql = IndexCql::new(
    "INSERT INTO token_system_index \
     (tenant_id, resource_type, param, system, last_updated, id, code, version_id) \
     VALUES (?, ?, ?, ?, ?, ?, ?, ?) USING TIMESTAMP ?",
);

/// X4's delete, from `token_system_index`.
const DELETE_TOKEN_SYSTEM: IndexCql = IndexCql::new(
    "DELETE FROM token_system_index USING TIMESTAMP ? \
     WHERE tenant_id = ? AND resource_type = ? AND param = ? AND system = ? \
     AND last_updated = ? AND id = ? AND code = ?",
);

/// X5: the `date_index` row. It has no `last_updated` column (IW7).
const INSERT_DATE: IndexCql = IndexCql::new(
    "INSERT INTO date_index \
     (tenant_id, resource_type, param, start, id, end, version_id) \
     VALUES (?, ?, ?, ?, ?, ?, ?) USING TIMESTAMP ?",
);

/// X5's delete, from `date_index`.
const DELETE_DATE: IndexCql = IndexCql::new(
    "DELETE FROM date_index USING TIMESTAMP ? \
     WHERE tenant_id = ? AND resource_type = ? AND param = ? AND start = ? AND id = ? AND end = ?",
);

/// X6: the `date_index_by_end` row, the same range keyed by its end.
const INSERT_DATE_BY_END: IndexCql = IndexCql::new(
    "INSERT INTO date_index_by_end \
     (tenant_id, resource_type, param, end, id, start, version_id) \
     VALUES (?, ?, ?, ?, ?, ?, ?) USING TIMESTAMP ?",
);

/// X6's delete, from `date_index_by_end`.
const DELETE_DATE_BY_END: IndexCql = IndexCql::new(
    "DELETE FROM date_index_by_end USING TIMESTAMP ? \
     WHERE tenant_id = ? AND resource_type = ? AND param = ? AND end = ? AND id = ? AND start = ?",
);

/// X7: the `uri_index` row.
const INSERT_URI: IndexCql = IndexCql::new(
    "INSERT INTO uri_index \
     (tenant_id, resource_type, param, uri, last_updated, id, version_id) \
     VALUES (?, ?, ?, ?, ?, ?, ?) USING TIMESTAMP ?",
);

/// X7's delete, from `uri_index`.
const DELETE_URI: IndexCql = IndexCql::new(
    "DELETE FROM uri_index USING TIMESTAMP ? \
     WHERE tenant_id = ? AND resource_type = ? AND param = ? AND uri = ? AND last_updated = ? AND id = ?",
);

/// Re-runs per request after an unknown outcome that the serial read showed
/// unchanged (ADR-aacruzgon-0024): separate from the retries after definite
/// misses.
pub(crate) const UNKNOWN_OUTCOME_RERUNS: usize = 2;
/// Retries of `create_or_update` after a definite miss, so 4 turns in all
/// (ADR-aacruzgon-0024; walkthrough 3.5).
pub(crate) const UPSERT_MISS_RETRIES: usize = 3;
/// Retries of a plain `delete` after a definite miss on a live row (G25;
/// walkthrough 3.4). `delete_versioned` never retries.
pub(crate) const PLAIN_DELETE_MISS_RETRIES: usize = 1;
/// Tries of each plain write after the CAS applied (steps 4 and 5): of each
/// version row, and of each index batch (IW16).
const POST_CAS_WRITE_TRIES: u32 = 3;
/// Index batches of one write in flight at once (IW12): futures inside the
/// request's task, never `tokio::spawn`.
pub(super) const INDEX_BATCHES_IN_FLIGHT: usize = 8;

/// The level a write the node refuses as `Invalid` is logged at (ADR-aacruzgon-0090). The request
/// path, and the sweeper's first three tries of an intent, log it at `error`. The sweeper's later
/// tries log it at `warn`: by then its retry list has logged the refusal once at `error`, and a node
/// set below what HFS needs refuses every try, every 5 minutes for 24 hours.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RefusalLog {
    Error,
    Warn,
}

/// Who writes an index delta, for the line logged when one of its batches is
/// not confirmed: a request leaves the intent for the sweeper. The sweeper's
/// line says only that the intent row stays in the outbox, since it is logged
/// before the sweeper knows whether it tries again (at the 24 hour horizon it
/// does not, and the row stays until its TTL). Repair on read writes no
/// intent (RV7), so its line says that nothing of its own retries the
/// batches: a later search's repair does, or the sweeper, if the write that
/// left the stale rows kept an intent. Each is logged at `warn`, and repair
/// also logs its own `warn` per failed repair (RV9).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DeltaWriter {
    Request,
    Sweeper,
    Repair,
}

/// A `tracing` event at a [`RefusalLog`]'s level: `log_refusal!(level, fields…, "message")`.
macro_rules! log_refusal {
    ($refusal:expr, $($arg:tt)+) => {
        match $refusal {
            $crate::backends::cassandra::write::RefusalLog::Error => tracing::error!($($arg)+),
            $crate::backends::cassandra::write::RefusalLog::Warn => tracing::warn!($($arg)+),
        }
    };
}
pub(crate) use log_refusal;
/// The most a CAS may carry, `data` plus `index_keys`, in bytes (ADR-aacruzgon-0053): half
/// of the node's default `max_mutation_size` (16 MiB, half of the default
/// 32 MiB `commitlog_segment_size`), which leaves room for the rest of the
/// row and for Paxos's own copy of the update. The CAS's message must also
/// fit the node's `native_transport_max_message_size`, 16 MiB by default on
/// a heap of 640 MiB or more (`crates/persistence/README.md`, "Node settings
/// HFS depends on").
pub(crate) const MAX_CAS_PAYLOAD_BYTES: usize = 8 * 1024 * 1024;
/// Longest FHIR id (`[A-Za-z0-9\-\.]{1,64}`, R4 datatypes.html#id).
const MAX_ID_LEN: usize = 64;
/// Number of intent shards (`schema.cql`, `pending_index_writes`).
pub(super) const INTENT_SHARDS: u32 = 16;

/// The full key of an intent row, kept by the request so I2 finds it even
/// after the hour rolls over.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct IntentKey {
    bucket: String,
    shard: i16,
    enqueued_at: Uuid,
}

impl IntentKey {
    /// The key for an intent enqueued at `now` for `(tenant_id, id)`.
    pub(super) fn new(tenant_id: &str, id: &str, now: DateTime<Utc>) -> Self {
        Self {
            bucket: bucket_of(now),
            shard: shard_of(tenant_id, id),
            enqueued_at: timeuuid(now),
        }
    }

    /// An intent's key as I3 read it: the slice's bucket and shard, the row's `enqueued_at`.
    pub(super) fn from_parts(bucket: String, shard: i16, enqueued_at: Uuid) -> Self {
        Self {
            bucket,
            shard,
            enqueued_at,
        }
    }

    pub(super) fn bucket(&self) -> &str {
        &self.bucket
    }

    pub(super) fn shard(&self) -> i16 {
        self.shard
    }

    pub(super) fn enqueued_at(&self) -> Uuid {
        self.enqueued_at
    }
}

/// `bucket`: the UTC hour of `enqueued_at`, `'YYYY-MM-DDTHH'`.
pub(super) fn bucket_of(at: DateTime<Utc>) -> String {
    at.format("%Y-%m-%dT%H").to_string()
}

/// `shard = hash(tenant_id, id) mod 16`, with 32-bit FNV-1a over the tenant
/// id, a zero byte and the id. Stable across processes and builds, so an
/// operator can find a resource's intents; the sweeper polls all 16 shards
/// and never recomputes it.
fn shard_of(tenant_id: &str, id: &str) -> i16 {
    const OFFSET: u32 = 0x811c_9dc5;
    const PRIME: u32 = 0x0100_0193;
    let mut hash = OFFSET;
    for byte in tenant_id
        .bytes()
        .chain(std::iter::once(0))
        .chain(id.bytes())
    {
        hash ^= u32::from(byte);
        hash = hash.wrapping_mul(PRIME);
    }
    (hash % INTENT_SHARDS) as i16
}

#[cfg(test)]
const SELECT_INTENTS_OF_SHARD: &str = "SELECT tenant_id, resource_type, id, version_id \
     FROM pending_index_writes WHERE bucket = ? AND shard = ?";

#[cfg(test)]
impl CassandraBackend {
    /// The `version_id` of every intent row of `(tenant_id, resource_type,
    /// id)` in the hour buckets from `since`'s UTC hour to now's (one or two
    /// single-partition reads of shard `shard_of(tenant_id, id)`), sorted
    /// ascending: what a test asserts about I1 and I2 (ADR-sam-michaels-0006,
    /// RV16). Panics on a read error.
    pub(crate) async fn intent_versions(
        &self,
        tenant_id: &str,
        resource_type: &str,
        id: &str,
        since: DateTime<Utc>,
    ) -> Vec<i32> {
        let shard = shard_of(tenant_id, id);
        let hour = |at: DateTime<Utc>| {
            at.with_minute(0)
                .unwrap()
                .with_second(0)
                .unwrap()
                .with_nanosecond(0)
                .unwrap()
        };
        let (mut at, end) = (hour(since), hour(Utc::now()));
        let mut versions = Vec::new();
        while at <= end {
            let rows = self
                .session
                .rows_paged(
                    SELECT_INTENTS_OF_SHARD,
                    vec![Value::from(bucket_of(at)), Value::from(shard)],
                    StatementKind::Read,
                )
                .await
                .expect("read the intents of a shard");
            for row in rows {
                let text =
                    |name: &str| -> String { row.get_r_by_name(name).expect("intent column") };
                if text("tenant_id") == tenant_id
                    && text("resource_type") == resource_type
                    && text("id") == id
                {
                    versions.push(row.get_r_by_name("version_id").expect("intent version"));
                }
            }
            at += chrono::Duration::hours(1);
        }
        versions.sort_unstable();
        versions
    }
}

/// A version-1 (time-based) UUID for `at`, as a `timeuuid` column needs.
/// The clock sequence and node are random, so two intents in the same 100 ns
/// tick still differ.
fn timeuuid(at: DateTime<Utc>) -> Uuid {
    // 100 ns intervals between 1582-10-15 and 1970-01-01.
    const GREGORIAN_OFFSET: u64 = 0x01b2_1dd2_1381_4000;
    let nanos = at.timestamp_nanos_opt().unwrap_or(0).max(0) as u64;
    let ticks = GREGORIAN_OFFSET + nanos / 100;
    let random = Uuid::new_v4().into_bytes();
    let counter = u16::from_be_bytes([random[0], random[1]]) & 0x3fff;
    // Multicast bit set: a random node id, never a MAC address (RFC 9562 6.10).
    let node = [
        random[2] | 0x01,
        random[3],
        random[4],
        random[5],
        random[6],
        random[7],
    ];
    uuid::Builder::from_gregorian_timestamp(ticks, counter, &node).into_uuid()
}

/// `now`, truncated to the millisecond: `last_updated` has millisecond
/// precision, and `write_ts` is derived from it (ADR-aacruzgon-0016). The
/// engine uses [`next_last_updated`], which truncates the same way.
#[cfg(test)]
fn now_millis() -> DateTime<Utc> {
    truncate_to_millis(Utc::now())
}

fn truncate_to_millis(at: DateTime<Utc>) -> DateTime<Utc> {
    at.with_nanosecond(at.nanosecond() / 1_000_000 * 1_000_000)
        .unwrap_or(at)
}

/// `lu(N+1) = max(now_ms, lu(N) + 1 ms)` (ADR-aacruzgon-0016): never behind
/// the version it replaces, even when this instance's clock is. `lu(1)` is
/// `now_ms`.
pub(crate) fn next_last_updated(
    now: DateTime<Utc>,
    previous: Option<DateTime<Utc>>,
) -> DateTime<Utc> {
    let now = truncate_to_millis(now);
    match previous {
        Some(previous) => now.max(truncate_to_millis(previous) + chrono::Duration::milliseconds(1)),
        None => now,
    }
}

/// `write_ts(V) = last_updated(V) × 1000`, in microseconds.
pub(super) fn write_ts_of(last_updated: DateTime<Utc>) -> i64 {
    last_updated.timestamp_millis() * 1000
}

/// How a compare-and-swap that did not answer `[applied]` ended.
#[derive(Debug)]
enum CasFailure {
    /// It may or may not have applied. `timed_out` decides the status of an
    /// undecidable outcome: 504 after a timeout, a dropped connection or the
    /// deadline; 503 after replicas or the node failed.
    Unknown { timed_out: bool, error: DriverError },
    /// It was never sent, or the coordinator refused it before acting.
    NotApplied(DriverError),
}

/// Classifies a CAS failure before anything maps it (`errors.rs`: a CAS must
/// not go through the generic table). Only the CAS's own error comes here:
/// an error of the serial read that follows is mapped as a plain
/// statement's (ADR-aacruzgon-0050).
///
/// Only errors that prove the CAS was not executed are `NotApplied`; every
/// other error goes to the `LOCAL_SERIAL` read, which costs one read in a
/// rare case and can never be wrong. In particular a `WriteTimeout` with
/// `write_type = SIMPLE`, which the design took as applied (the commit
/// timed out after consensus), is confirmed by that read too
/// (ADR-aacruzgon-0035): if it is ours, the read says so; if it was another
/// coordinator's proposal that our prepare completed, the read shows its
/// `write_id`, not ours. And a `Server` error or `Overloaded` can be raised
/// after the proposal was accepted, so they are unknown, not refusals.
fn classify_cas_failure(error: DriverError) -> CasFailure {
    let unknown = |timed_out, error| CasFailure::Unknown { timed_out, error };
    match &error {
        DriverError::Deadline { sent: true, .. } => unknown(true, error),
        DriverError::Deadline { sent: false, .. } => CasFailure::NotApplied(error),
        // Only an index batch is refused this way, never a CAS; nothing was
        // sent.
        DriverError::TooManyStatements { .. } => CasFailure::NotApplied(error),
        DriverError::Driver(inner) => match inner.as_ref() {
            CdrsError::Server { body, .. } => match &body.ty {
                // `CasWriteUnknown` (0x1700) is the protocol's own unknown
                // outcome; only the legacy Paxos v1 path sends it.
                ErrorType::WriteTimeout(_)
                | ErrorType::ReadTimeout(_)
                | ErrorType::CasWriteUnknown(_) => unknown(true, error),
                // Refused before execution: too few replicas alive, a
                // bootstrapping node, a statement the node rejected, or one
                // it no longer had prepared (the driver re-prepares and
                // re-sends it up to 5 times before giving up,
                // `cluster/session.rs:65-70`, `:331-377`).
                ErrorType::Unavailable(_)
                | ErrorType::IsBootstrapping
                | ErrorType::Syntax
                | ErrorType::Invalid
                | ErrorType::Unauthorized
                | ErrorType::Config
                | ErrorType::Authentication
                | ErrorType::Protocol
                | ErrorType::Unprepared(_) => CasFailure::NotApplied(error),
                // `WriteFailure`, `ReadFailure`, `CdcWriteFailure`, `Server`,
                // `Overloaded`, `Truncate`, `Unknown` (a code the driver
                // cannot name), and any variant a later driver adds.
                _ => unknown(false, error),
            },
            // Raised only while connecting (`connection_pool.rs:49-56`), so
            // before anything was sent. `InvalidProtocol` too: it comes from
            // opening the node's pool (`cluster/topology/node.rs:294-300`).
            CdrsError::Timeout(_) | CdrsError::InvalidProtocol(_) => CasFailure::NotApplied(error),
            // The plan held no node (`cluster/session.rs:892`, `:906`), or
            // the pool had no connection to the last node tried
            // (`cluster/connection_pool.rs:711-716`, returned by
            // `send_envelope.rs:66-69` before writing): the driver sent the
            // statement nowhere.
            CdrsError::General(message)
                if message == NO_NODE_IN_PLAN || message.contains("No active connections") =>
            {
                CasFailure::NotApplied(error)
            }
            // A closed connection (including one marked broken after a
            // missed heartbeat, `transport.rs:444-450`), "Write channel
            // failure!" and "Unmatched stream id" (sent to every request
            // pending on the connection, `transport.rs:531-537`, `:925-931`),
            // `Io`, and anything else after the request may have left,
            // including any variant a later driver adds: unknown.
            _ => unknown(true, error),
        },
    }
}

/// The client-facing text of the undecidable outcome's 503
/// (ADR-aacruzgon-0077). It names no operation, since REST sends it
/// verbatim and the internal names (`delete_versioned`, `create_or_update`)
/// mean nothing to a client. Every "may have been stored" 503 says "the
/// write", as ADR-aacruzgon-0055's R2 and R3 text does ([`map_lookup_error`],
/// [`MAY_HAVE_APPLIED_503`]).
const UNDECIDABLE_503: &str = "the write's outcome could not be decided; it may have been stored";

/// The client-facing text of the 503 for a statement that failed after an
/// earlier attempt's outcome was unknown ([`may_have_applied`],
/// ADR-aacruzgon-0067, 0077). It names neither the request's operation nor
/// the statement: REST sends it verbatim, and [`map_driver_error`] already
/// logs the statement's label with the driver's error, as
/// [`CasRequest::after_unknown`] logs an error the backend built itself.
const MAY_HAVE_APPLIED_503: &str =
    "the write's outcome is unknown and a later step failed; it may have been stored";

/// The undecidable outcome's error (design, "Which error, and why"). The
/// write may have applied, so the 503 says so, as every 503 after an
/// unknown outcome does ([`unavailable_unless_timeout`], ADR-aacruzgon-0077).
/// The 504's message, which REST logs and never sends, and the log line
/// below name the operation for the operator.
fn undecidable(timed_out: bool, operation: &str) -> StorageError {
    tracing::warn!(
        operation,
        timed_out,
        "compare-and-swap outcome could not be decided; the intent row is kept for the sweeper"
    );
    StorageError::Backend(if timed_out {
        BackendError::Timeout {
            backend_name: BACKEND_NAME.to_string(),
            message: format!("{operation}: the compare-and-swap's outcome is unknown"),
        }
    } else {
        BackendError::Unavailable {
            backend_name: BACKEND_NAME.to_string(),
            message: UNDECIDABLE_503.to_string(),
        }
    })
}

/// Reads the `[applied]` column of a CAS result; `None` when the answer has
/// none, which the caller treats as an unknown outcome.
fn applied(rows: &[Row]) -> Option<bool> {
    IntoRustByName::<bool>::get_by_name(rows.first()?, "[applied]")
        .ok()
        .flatten()
}

fn internal(message: String) -> StorageError {
    StorageError::Backend(BackendError::Internal {
        backend_name: BACKEND_NAME.to_string(),
        message,
        source: None,
    })
}

/// Validates a client-supplied id: a FHIR id is 1 to 64 of
/// `[A-Za-z0-9\-\.]`. The design bounds every key on it (64 bytes).
pub(super) fn check_id(id: &str) -> StorageResult<()> {
    let valid = !id.is_empty()
        && id.len() <= MAX_ID_LEN
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'.');
    if valid {
        Ok(())
    } else {
        Err(StorageError::Validation(ValidationError::InvalidResource {
            message: "the resource id is not a valid FHIR id".to_string(),
            details: vec![ValidationDetail {
                path: "Resource.id".to_string(),
                message: format!(
                    "a FHIR id is 1 to {MAX_ID_LEN} characters of A-Z, a-z, 0-9, '-' and '.'"
                ),
                severity: ValidationSeverity::Error,
            }],
        }))
    }
}

/// Sets `resourceType` and `id` on a resource about to be stored, and
/// serializes it: the content every version row and CAS carries.
pub(super) fn normalized_body(
    operation: &str,
    resource_type: &str,
    id: &str,
    mut resource: Json,
) -> StorageResult<(Json, String)> {
    if let Some(object) = resource.as_object_mut() {
        object.insert(
            "resourceType".to_string(),
            Json::String(resource_type.to_string()),
        );
        object.insert("id".to_string(), Json::String(id.to_string()));
    }
    let data = serde_json::to_string(&resource)
        .map_err(|error| internal(format!("{operation}: serialize resource: {error}")))?;
    Ok((resource, data))
}

impl CassandraBackend {
    /// `K(V)` for a live version whose normalized body is `body` (IW1 to
    /// IW6, IW8): the shared extractor with the tenant's registry, mapped by
    /// [`index_keys::extract_index_keys`], long texts hashed once
    /// ([`index_keys::index_text`], ADR-aacruzgon-0079). A parameter that
    /// fails is skipped; a resource that fails whole keeps only its
    /// `resources_by_type` row (D6). Both are logged at `warn` and counted,
    /// with the time it took (IW22). Called at the four plan sites and by the
    /// consistency check (RV13), never on a stored key set.
    pub(crate) fn index_keys_of(
        &self,
        tenant_id: &str,
        resource_type: &str,
        body: &Json,
    ) -> Vec<IndexKey> {
        let started = std::time::Instant::now();
        // The version decides which elements are `instant`s, indexed as points
        // (HeliosSoftware/hfs#2962): the one this backend's registry was
        // loaded for.
        let extractor = SearchParameterExtractor::new(
            self.registries.for_tenant(tenant_id),
            self.config.fhir_version,
        );
        let extraction = index_keys::extract_index_keys(&extractor, resource_type, body);
        self.cas_counters.extraction(
            started.elapsed(),
            extraction.failed_params.len() as u64,
            extraction.failed_resource.is_some(),
        );
        if let Some(error) = &extraction.failed_resource {
            tracing::warn!(
                tenant_id,
                resource_type,
                error = %error,
                "extraction failed for the whole resource; the version keeps only its \
                 resources_by_type row"
            );
        } else if !extraction.failed_params.is_empty() {
            tracing::warn!(
                tenant_id,
                resource_type,
                failed = ?extraction.failed_params,
                "search parameters skipped: their extraction failed; the write goes ahead \
                 without their index rows"
            );
        }
        extraction.keys
    }
}

/// Which compare-and-swap an attempt runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CasKind {
    /// C1: `INSERT … IF NOT EXISTS`, version 1.
    Create,
    /// C2: update of a live row.
    Update,
    /// C3: soft delete of a live row.
    Delete,
    /// C4: revive of a delete marker.
    Revive,
}

impl CasKind {
    /// The statement's CQL.
    pub(crate) fn cql(self) -> &'static str {
        match self {
            CasKind::Create => INSERT_RESOURCE_IF_NOT_EXISTS,
            CasKind::Update => UPDATE_RESOURCE_IF_VERSION,
            CasKind::Delete => SOFT_DELETE_RESOURCE_IF_VERSION,
            CasKind::Revive => REVIVE_RESOURCE_IF_VERSION,
        }
    }
}

/// Version `N`, as the operation's pre-read (R1) found it: the source of V3
/// and of `K(N)` (G22, G40).
#[derive(Debug, Clone)]
pub(crate) struct PreviousVersion {
    /// `N`, the version the CAS is conditioned on.
    pub(crate) version_id: i32,
    /// `N`'s content, the `resources` row's `data`. A delete marker's row
    /// still holds the deleted version's body there (G29); a marker's V3
    /// leaves it out ([`version_row`]).
    pub(crate) data: Option<Arc<str>>,
    /// `lu(N)`.
    pub(crate) last_updated: DateTime<Utc>,
    /// Set (`> 0`) when `N` is a delete marker.
    pub(crate) deleted_at: Option<DateTime<Utc>>,
    /// The FHIR version the resource was created with (G13).
    pub(crate) fhir_version: FhirVersion,
    /// `w(N)`, the `write_id` of the CAS that wrote `N`; V3 carries it.
    pub(crate) write_id: Option<Uuid>,
    /// `K(N)` as stored, which V3 writes back unchanged.
    pub(crate) keys_blob: Vec<u8>,
    /// `K(N)`, decoded, for the index delta.
    pub(crate) keys: Vec<IndexKey>,
}

impl PreviousVersion {
    /// Version `N` from an R1 row. The stored `index_keys` must decode: it is
    /// never left unset, and a key set that cannot be read would leave rows
    /// nobody deletes.
    pub(crate) fn from_row(row: &ResourceRow) -> StorageResult<Self> {
        let keys_blob = row
            .index_keys
            .clone()
            .ok_or_else(|| internal("pre-read: index_keys is unset".to_string()))?;
        let keys = index_keys::decode(&keys_blob)
            .map_err(|error| internal(format!("pre-read: {error}")))?;
        Ok(Self {
            version_id: row.version_id,
            data: row.data.as_deref().map(Arc::from),
            last_updated: row.last_updated,
            deleted_at: row.deleted_at,
            fhir_version: row.fhir_version,
            write_id: row.write_id,
            keys_blob,
            keys,
        })
    }
}

/// One operation's write, for the engine: which CAS, what the new version
/// holds, and the version it replaces. Built once per turn; every attempt of
/// the turn (re-runs included) shares it.
#[derive(Debug)]
pub(crate) struct CasPlan {
    kind: CasKind,
    /// The new version's content: the resource as returned, and serialized.
    /// `None` for a delete.
    body: Option<(Json, Arc<str>)>,
    /// The resource's FHIR version: the request's on create, the row's on
    /// every other CAS (G13).
    fhir_version: FhirVersion,
    /// `K(N+1)`, and its stored encoding.
    keys: Vec<IndexKey>,
    keys_blob: Vec<u8>,
    /// Version `N`; `None` for a create.
    previous: Option<PreviousVersion>,
}

impl CasPlan {
    /// C1: create version 1 with `body` (serialized as `data`).
    pub(crate) fn create(
        body: Json,
        data: String,
        fhir_version: FhirVersion,
        keys: Vec<IndexKey>,
    ) -> Self {
        Self::new(
            CasKind::Create,
            Some((body, data)),
            fhir_version,
            keys,
            None,
        )
    }

    /// C2: update the live version `previous` with `body`.
    pub(crate) fn update(
        previous: PreviousVersion,
        body: Json,
        data: String,
        keys: Vec<IndexKey>,
    ) -> Self {
        let fhir_version = previous.fhir_version;
        Self::new(
            CasKind::Update,
            Some((body, data)),
            fhir_version,
            keys,
            Some(previous),
        )
    }

    /// C3: delete the live version `previous`; `K(N+1)` is empty.
    pub(crate) fn delete(previous: PreviousVersion) -> Self {
        let fhir_version = previous.fhir_version;
        Self::new(
            CasKind::Delete,
            None,
            fhir_version,
            Vec::new(),
            Some(previous),
        )
    }

    /// C4: revive the delete marker `previous` with `body`.
    pub(crate) fn revive(
        previous: PreviousVersion,
        body: Json,
        data: String,
        keys: Vec<IndexKey>,
    ) -> Self {
        let fhir_version = previous.fhir_version;
        Self::new(
            CasKind::Revive,
            Some((body, data)),
            fhir_version,
            keys,
            Some(previous),
        )
    }

    fn new(
        kind: CasKind,
        body: Option<(Json, String)>,
        fhir_version: FhirVersion,
        keys: Vec<IndexKey>,
        previous: Option<PreviousVersion>,
    ) -> Self {
        let keys_blob = index_keys::encode(&keys);
        Self {
            kind,
            body: body.map(|(json, data)| (json, Arc::from(data))),
            fhir_version,
            keys,
            keys_blob,
            previous,
        }
    }

    /// Which CAS this plan runs.
    pub(crate) fn kind(&self) -> CasKind {
        self.kind
    }

    /// `N`, the version the CAS is conditioned on; 0 for a create.
    pub(crate) fn expected_version(&self) -> i32 {
        self.previous.as_ref().map_or(0, |p| p.version_id)
    }

    /// `V = N + 1`, the version the CAS creates.
    pub(crate) fn target_version(&self) -> i32 {
        self.expected_version() + 1
    }

    /// The new version's content as returned to the caller; `None` for a
    /// delete.
    pub(crate) fn body(&self) -> Option<&Json> {
        self.body.as_ref().map(|(json, _)| json)
    }

    /// The resource's FHIR version.
    pub(crate) fn fhir_version(&self) -> FhirVersion {
        self.fhir_version
    }

    fn data(&self) -> Option<&str> {
        self.body.as_ref().map(|(_, data)| data.as_ref())
    }

    /// What the CAS carries that the client controls: `data` and
    /// `index_keys` (D14).
    fn payload_bytes(&self) -> usize {
        self.data().map_or(0, str::len) + self.keys_blob.len()
    }

    /// The CAS's bind values for attempt `(write_id, lu)`, in statement
    /// order. Every value is set: absent columns are not in the statement.
    fn cas_values(
        &self,
        key: &RowKey<'_>,
        write_id: Uuid,
        last_updated: DateTime<Utc>,
    ) -> Vec<Value> {
        let write_ts = write_ts_of(last_updated);
        let data = Value::from(self.data().unwrap_or_default());
        let fhir_version = Value::from(self.fhir_version.as_mime_param());
        let keys_blob = Value::from(Blob::from(self.keys_blob.clone()));
        let condition = Value::from(self.expected_version());
        let version = Value::from(self.target_version());
        match self.kind {
            CasKind::Create => vec![
                Value::from(key.tenant_id),
                Value::from(key.resource_type),
                Value::from(key.id),
                data,
                Value::from(last_updated),
                Value::from(last_updated),
                fhir_version,
                Value::from(write_ts),
                Value::from(write_id),
                keys_blob,
            ],
            CasKind::Update | CasKind::Revive => vec![
                version,
                data,
                Value::from(last_updated),
                fhir_version,
                Value::from(write_ts),
                Value::from(write_id),
                keys_blob,
                Value::from(key.tenant_id),
                Value::from(key.resource_type),
                Value::from(key.id),
                condition,
            ],
            CasKind::Delete => vec![
                version,
                Value::from(last_updated),
                Value::from(last_updated),
                Value::from(write_ts),
                Value::from(write_id),
                Value::from(key.tenant_id),
                Value::from(key.resource_type),
                Value::from(key.id),
                condition,
            ],
        }
    }

    /// Step 4's row for the attempt `(write_id, last_updated)`: V2 for a
    /// delete, with the empty key set and `deleted_at = lu(N+1)`; V1
    /// otherwise.
    fn new_version(&self, write_id: Uuid, last_updated: DateTime<Utc>) -> VersionRow<'_> {
        let marker = self.kind == CasKind::Delete;
        VersionRow {
            version_id: self.target_version(),
            last_updated,
            deleted_at: marker.then_some(last_updated),
            data: self.data(),
            fhir_version: self.fhir_version.as_mime_param(),
            write_id: Some(write_id),
            keys_blob: if marker {
                &index_keys::EMPTY
            } else {
                &self.keys_blob
            },
        }
    }

    /// Step 4's statement and binds, at `ts(N+1)`: V2 for a delete, V1
    /// otherwise.
    #[cfg(test)]
    fn new_version_row(
        &self,
        key: &RowKey<'_>,
        write_id: Uuid,
        last_updated: DateTime<Utc>,
    ) -> Statement {
        version_row(
            key,
            &self.new_version(write_id, last_updated),
            write_ts_of(last_updated),
        )
    }

    /// `K(N+1)` for the index delta: the new version's keys at
    /// `last_updated`, the attempt's.
    fn version_keys(&self, last_updated: DateTime<Utc>) -> VersionKeys<'_> {
        VersionKeys {
            version_id: self.target_version(),
            last_updated,
            fhir_version: self.fhir_version.as_mime_param(),
            keys: &self.keys,
        }
    }

    /// `K(N)` for the index delta: every key of version `N` at `lu(N)`,
    /// which all of `N`'s rows carry; empty for a create.
    fn previous_rows(&self) -> Vec<IndexRow<'_>> {
        self.previous
            .as_ref()
            .map(|previous| {
                previous
                    .keys
                    .iter()
                    .map(|key| (key, previous.last_updated))
                    .collect()
            })
            .unwrap_or_default()
    }
}

/// One statement and its binds.
pub(crate) type Statement = (&'static str, Vec<Value>);

/// One `resource_versions` row, on plain inputs, so the request, the
/// sweeper and repair write it through the same code (IW17 = SW14,
/// ADR-sam-michaels-0006). [`version_row`] turns it into V1, V2 or V3.
#[derive(Debug, Clone, Copy)]
pub(crate) struct VersionRow<'a> {
    pub(crate) version_id: i32,
    pub(crate) last_updated: DateTime<Utc>,
    /// `Some` for a delete marker (V2), which has no `data`.
    pub(crate) deleted_at: Option<DateTime<Utc>>,
    /// The version's content; left unset when `None`, never null.
    pub(crate) data: Option<&'a str>,
    /// The `fhir_version` text written: the request's `FhirVersion::as_mime_param`, or a replay's stored text, verbatim (RW8).
    pub(crate) fhir_version: &'a str,
    /// The `write_id` of the CAS that wrote the version; left unset when
    /// `None` (a V3 whose `w(N)` R1 did not have), never null.
    pub(crate) write_id: Option<Uuid>,
    /// The version's key set as stored (`index_keys`, G22).
    pub(crate) keys_blob: &'a [u8],
}

/// The statement that writes `row`, `USING TIMESTAMP ts`: V2
/// ([`INSERT_DELETE_MARKER`]) for a marker, V1 ([`INSERT_VERSION`])
/// otherwise. Every caller computes `ts` from the version's `last_updated`
/// (RW10): `ts(V) = write_ts_of(lu(V))` for a version's own row (V1, V2),
/// `ts(N) − 1` for V3. The `write_ts` column is always
/// `write_ts_of(row.last_updated)` (ADR-aacruzgon-0016), so no caller can
/// store a `write_ts` that disagrees with the row's `last_updated`. Every
/// marker is bound to a value or left unset, never to null (a tombstone).
pub(crate) fn version_row(key: &RowKey<'_>, row: &VersionRow<'_>, ts: i64) -> Statement {
    let head = [
        Value::from(key.tenant_id),
        Value::from(key.resource_type),
        Value::from(key.id),
        Value::from(row.version_id),
    ];
    let tail = [
        Value::from(row.fhir_version),
        Value::from(write_ts_of(row.last_updated)),
        row.write_id.map_or(Value::NotSet, Value::from),
        Value::from(Blob::from(row.keys_blob.to_vec())),
        Value::from(ts),
    ];
    match row.deleted_at {
        Some(deleted_at) => (
            INSERT_DELETE_MARKER,
            head.into_iter()
                .chain([Value::from(row.last_updated), Value::from(deleted_at)])
                .chain(tail)
                .collect(),
        ),
        None => (
            INSERT_VERSION,
            head.into_iter()
                .chain([
                    row.data.map_or(Value::NotSet, Value::from),
                    Value::from(row.last_updated),
                ])
                .chain(tail)
                .collect(),
        ),
    }
}

/// V3's statement and binds: row `N` as `previous` holds it, at
/// `ts(N) − 1`, so an existing row wins every cell and a missing one is
/// restored (G40). A content row leaves `deleted_at` unset, a marker leaves
/// `data` unset, and an unknown `w(N)` is left unset, never null.
fn previous_version_row(key: &RowKey<'_>, previous: &PreviousVersion) -> Statement {
    let row = VersionRow {
        version_id: previous.version_id,
        last_updated: previous.last_updated,
        deleted_at: previous.deleted_at,
        data: previous.data.as_deref(),
        fhir_version: previous.fhir_version.as_mime_param(),
        write_id: previous.write_id,
        keys_blob: &previous.keys_blob,
    };
    version_row(key, &row, write_ts_of(previous.last_updated) - 1)
}

/// One version's key set, as the index writer needs it (IW17): the rows it
/// inserts are `keys` at `last_updated`, tagged `version_id`, and the
/// `resources_by_type` row carries `fhir_version` (G34). The sweeper's
/// superseded case passes `K(V)` and clears the inserts, so its delta deletes
/// only the rows of `K(V-1)` that `K(V)` does not hold (ADR-aacruzgon-0094).
#[derive(Debug, Clone, Copy)]
pub(crate) struct VersionKeys<'a> {
    pub(crate) version_id: i32,
    pub(crate) last_updated: DateTime<Utc>,
    /// The `fhir_version` text written: the request's `FhirVersion::as_mime_param`, or a replay's stored text, verbatim (RW8).
    pub(crate) fhir_version: &'a str,
    pub(crate) keys: &'a [IndexKey],
}

/// One index row of a delta: its key, and the `last_updated` of the version
/// that wrote it (a delete) or writes it (an insert).
pub(crate) type IndexRow<'a> = (&'a IndexKey, DateTime<Utc>);

/// Every row of a delta that lives in one partition ([`IndexKey::partition`]):
/// the inserts and the deletes of that partition together. The writer sends
/// a unit whole, except one of more than
/// [`MAX_BATCH_STATEMENTS`](super::batch::MAX_BATCH_STATEMENTS) statements
/// or [`MAX_PIECE_BYTES`](super::batch::MAX_PIECE_BYTES), which
/// [`index_batches`] splits into pieces within both; the `resources_by_type`
/// unit is never split (IW9 B, ADR-sam-michaels-0006; the split is
/// ADR-aacruzgon-0089's; see [`CassandraBackend::write_index_delta`]).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct IndexUnit<'a> {
    /// Rows of the new version, at its `last_updated`.
    pub(crate) inserts: Vec<IndexRow<'a>>,
    /// Rows of earlier versions that the new version does not have, each at
    /// its own `last_updated`.
    pub(crate) deletes: Vec<IndexRow<'a>>,
}

/// Step 5's delta for one version, in units by partition. Every statement
/// of it is written at the version's `ts` (`USING TIMESTAMP`).
#[derive(Debug, Clone)]
pub(crate) struct IndexDelta<'a> {
    /// The tag every inserted row carries.
    pub(crate) version_id: i32,
    /// The `resources_by_type` row carries it (G34). The `fhir_version` text written: the request's `FhirVersion::as_mime_param`, or a replay's stored text, verbatim (RW8).
    pub(crate) fhir_version: &'a str,
    /// One unit per partition the delta touches, in partition order.
    pub(crate) units: Vec<IndexUnit<'a>>,
}

/// Step 5's delta (IW7, IW9, IW17; ADR-sam-michaels-0006): insert every row
/// of `next`; delete every row of `previous` that `next` does not have.
///
/// Rows are compared by [`IndexKey::row_at`], each table's own primary key,
/// never by `(key, last_updated)` pairs: a date key that `previous` and
/// `next` both have is the same row, so it is only re-inserted (which
/// rewrites its `version_id` tag). Deleting it too, at the same timestamp,
/// would delete it for good, since Cassandra lets a delete win a tie (IW7).
/// The `resources_by_type`, token and URI rows carry `last_updated` in their
/// key, so an update moves them: the row at `lu(N)` is deleted and the row
/// at `lu(N+1)` inserted.
///
/// `previous` gives each row its own `last_updated`: the request passes
/// `K(N)` at `lu(N)`, the sweeper row `V−1`'s keys at `lu(V−1)`, and repair
/// the stale rows it found, which may come from several versions (RW9). A
/// row listed twice is deleted or inserted once.
///
/// The rows are grouped into units by [`IndexKey::partition`] (IW9 B), and
/// within a unit the inserts and the deletes keep the order of `next` and
/// `previous`.
pub(crate) fn index_delta<'a>(previous: &[IndexRow<'a>], next: VersionKeys<'a>) -> IndexDelta<'a> {
    let mut units: BTreeMap<Partition<'a>, IndexUnit<'a>> = BTreeMap::new();
    let mut inserted = HashSet::new();
    for key in next.keys {
        if inserted.insert(key.row_at(next.last_updated)) {
            units
                .entry(key.partition())
                .or_default()
                .inserts
                .push((key, next.last_updated));
        }
    }
    let mut deleted = HashSet::new();
    for &(key, last_updated) in previous {
        let row = key.row_at(last_updated);
        if !inserted.contains(&row) && deleted.insert(row) {
            units
                .entry(key.partition())
                .or_default()
                .deletes
                .push((key, last_updated));
        }
    }
    IndexDelta {
        version_id: next.version_id,
        fhir_version: next.fhir_version,
        units: units.into_values().collect(),
    }
}

/// The statements of one unit, every one `USING TIMESTAMP ts`: the inserts,
/// then the deletes.
fn unit_statements(
    key: &RowKey<'_>,
    delta: &IndexDelta<'_>,
    unit: &IndexUnit<'_>,
    ts: i64,
) -> Vec<IndexStatement> {
    let inserts = unit.inserts.iter().map(|row| (row, true));
    let deletes = unit.deletes.iter().map(|row| (row, false));
    inserts
        .chain(deletes)
        .map(|(&(index_key, at), insert)| index_statement(key, delta, index_key, at, ts, insert))
        .collect()
}

/// One row of a delta as a statement: an insert of `index_key` at
/// `last_updated`, tagged with the delta's version, or its delete. Every
/// statement binds `USING TIMESTAMP ts`; the bind order is each table's
/// column order in the `INSERT_…` and `DELETE_…` constants (walkthrough
/// section 2, "Index rows").
fn index_statement(
    key: &RowKey<'_>,
    delta: &IndexDelta<'_>,
    index_key: &IndexKey,
    last_updated: DateTime<Utc>,
    ts: i64,
    insert: bool,
) -> IndexStatement {
    let (t, r, i) = (key.tenant_id, key.resource_type, key.id);
    let (lu, v) = (last_updated, delta.version_id);
    let (cql, values) = match (index_key, insert) {
        (IndexKey::ResourcesByType, true) => (
            INSERT_RESOURCES_BY_TYPE,
            vec![
                Value::from(t),
                Value::from(r),
                Value::from(lu),
                Value::from(i),
                Value::from(v),
                Value::from(delta.fhir_version),
                Value::from(ts),
            ],
        ),
        (IndexKey::ResourcesByType, false) => (
            DELETE_RESOURCES_BY_TYPE,
            vec![
                Value::from(ts),
                Value::from(t),
                Value::from(r),
                Value::from(lu),
                Value::from(i),
            ],
        ),
        (
            IndexKey::TokenCode {
                param,
                code,
                system,
            },
            true,
        ) => (
            INSERT_TOKEN_CODE,
            vec![
                Value::from(t),
                Value::from(r),
                Value::from(param.as_str()),
                Value::from(code.as_str()),
                Value::from(lu),
                Value::from(i),
                Value::from(system.as_str()),
                Value::from(v),
                Value::from(ts),
            ],
        ),
        (
            IndexKey::TokenCode {
                param,
                code,
                system,
            },
            false,
        ) => (
            DELETE_TOKEN_CODE,
            vec![
                Value::from(ts),
                Value::from(t),
                Value::from(r),
                Value::from(param.as_str()),
                Value::from(code.as_str()),
                Value::from(lu),
                Value::from(i),
                Value::from(system.as_str()),
            ],
        ),
        (
            IndexKey::TokenSystemCode {
                param,
                system,
                code,
            },
            true,
        ) => (
            INSERT_TOKEN_SYSTEM_CODE,
            vec![
                Value::from(t),
                Value::from(r),
                Value::from(param.as_str()),
                Value::from(system.as_str()),
                Value::from(code.as_str()),
                Value::from(lu),
                Value::from(i),
                Value::from(v),
                Value::from(ts),
            ],
        ),
        (
            IndexKey::TokenSystemCode {
                param,
                system,
                code,
            },
            false,
        ) => (
            DELETE_TOKEN_SYSTEM_CODE,
            vec![
                Value::from(ts),
                Value::from(t),
                Value::from(r),
                Value::from(param.as_str()),
                Value::from(system.as_str()),
                Value::from(code.as_str()),
                Value::from(lu),
                Value::from(i),
            ],
        ),
        (
            IndexKey::TokenSystem {
                param,
                system,
                code,
            },
            true,
        ) => (
            INSERT_TOKEN_SYSTEM,
            vec![
                Value::from(t),
                Value::from(r),
                Value::from(param.as_str()),
                Value::from(system.as_str()),
                Value::from(lu),
                Value::from(i),
                Value::from(code.as_str()),
                Value::from(v),
                Value::from(ts),
            ],
        ),
        (
            IndexKey::TokenSystem {
                param,
                system,
                code,
            },
            false,
        ) => (
            DELETE_TOKEN_SYSTEM,
            vec![
                Value::from(ts),
                Value::from(t),
                Value::from(r),
                Value::from(param.as_str()),
                Value::from(system.as_str()),
                Value::from(lu),
                Value::from(i),
                Value::from(code.as_str()),
            ],
        ),
        // The date tables have no `last_updated` column (IW7), and the
        // bounds are bound as `i64` milliseconds, the bytes a `timestamp`
        // column holds.
        (IndexKey::Date { param, start, end }, true) => (
            INSERT_DATE,
            vec![
                Value::from(t),
                Value::from(r),
                Value::from(param.as_str()),
                Value::from(*start),
                Value::from(i),
                Value::from(*end),
                Value::from(v),
                Value::from(ts),
            ],
        ),
        (IndexKey::Date { param, start, end }, false) => (
            DELETE_DATE,
            vec![
                Value::from(ts),
                Value::from(t),
                Value::from(r),
                Value::from(param.as_str()),
                Value::from(*start),
                Value::from(i),
                Value::from(*end),
            ],
        ),
        (IndexKey::DateByEnd { param, end, start }, true) => (
            INSERT_DATE_BY_END,
            vec![
                Value::from(t),
                Value::from(r),
                Value::from(param.as_str()),
                Value::from(*end),
                Value::from(i),
                Value::from(*start),
                Value::from(v),
                Value::from(ts),
            ],
        ),
        (IndexKey::DateByEnd { param, end, start }, false) => (
            DELETE_DATE_BY_END,
            vec![
                Value::from(ts),
                Value::from(t),
                Value::from(r),
                Value::from(param.as_str()),
                Value::from(*end),
                Value::from(i),
                Value::from(*start),
            ],
        ),
        (IndexKey::Uri { param, uri }, true) => (
            INSERT_URI,
            vec![
                Value::from(t),
                Value::from(r),
                Value::from(param.as_str()),
                Value::from(uri.as_str()),
                Value::from(lu),
                Value::from(i),
                Value::from(v),
                Value::from(ts),
            ],
        ),
        (IndexKey::Uri { param, uri }, false) => (
            DELETE_URI,
            vec![
                Value::from(ts),
                Value::from(t),
                Value::from(r),
                Value::from(param.as_str()),
                Value::from(uri.as_str()),
                Value::from(lu),
                Value::from(i),
            ],
        ),
    };
    IndexStatement::new(cql, values)
}

/// The pause after try `attempt` of a plain write after the CAS: 10 ms after
/// the first, 20 ms after the second (ADR-aacruzgon-0034; IW16 for index
/// batches).
fn retry_pause(attempt: u32) -> Duration {
    Duration::from_millis(10 * u64::from(attempt))
}

/// A delta's units, packed into batches.
struct IndexBatches {
    /// Each batch's statements: whole units and pieces of units over
    /// [`MAX_BATCH_STATEMENTS`](super::batch::MAX_BATCH_STATEMENTS) or
    /// [`MAX_PIECE_BYTES`](super::batch::MAX_PIECE_BYTES), in the delta's
    /// order.
    batches: Vec<Vec<IndexStatement>>,
    /// What the batches hold (IW14).
    stats: IndexWriteStats,
}

/// Packs `delta`'s units into batches (IW11): each unit's statements at
/// `ts`, sized by [`wire_bytes`], then [`pack`]ed in order under
/// [`MAX_BATCH_BYTES`]. A unit is not split for its bytes, so one over that
/// limit on its own goes alone, as one batch over it.
///
/// A unit of more than
/// [`MAX_BATCH_STATEMENTS`](super::batch::MAX_BATCH_STATEMENTS) statements, or
/// of more than [`MAX_PIECE_BYTES`](super::batch::MAX_PIECE_BYTES) by
/// [`wire_bytes`], is split: the native protocol counts a batch's statements in
/// 16 bits, so a longer batch would wrap, and the node refuses a message over
/// its limit (16 MiB by default, less on a heap under 640 MiB). It becomes
/// consecutive pieces of whole rows, each as long as both limits allow
/// ([`piece_len`]), in the unit's statement order (inserts, then deletes). A
/// full piece is far over [`MAX_BATCH_BYTES`], so it is a batch of its own: one
/// partition, which the node runs without its batchlog, so a timeout is retried
/// ([`BatchFailure::Retry`]). The last piece, when small, is packed like any
/// unit, so it can share a batch with the next units: several partitions, which
/// go through the batchlog, so a timeout there is [`BatchFailure::InBatchlog`].
/// The stats count batches, so a packed last piece counts in the batch that
/// holds it. The `resources_by_type` unit holds one or two statements per
/// resource and is never split (IW9 B: `count` reads that partition). This
/// split amends IW11 (ADR-aacruzgon-0089): the pieces all carry `ts`, so their
/// order does not matter and a failed one keeps the intent, but one partition's
/// rows no longer apply as one mutation, so a reader can see some of them new
/// and some old until the last piece lands.
fn index_batches(key: &RowKey<'_>, delta: &IndexDelta<'_>, ts: i64) -> IndexBatches {
    // (inserts, deletes, statements) of each piece, in the delta's order.
    let mut pieces: Vec<(u64, u64, Vec<IndexStatement>)> = Vec::new();
    for unit in &delta.units {
        let statements = unit_statements(key, delta, unit, ts);
        debug_assert!(
            piece_len(&statements) == statements.len()
                || !unit
                    .inserts
                    .iter()
                    .chain(&unit.deletes)
                    .any(|(index_key, _)| matches!(index_key, IndexKey::ResourcesByType)),
            "the resources_by_type unit is never split"
        );
        let inserts = unit.inserts.len();
        let mut start = 0;
        let mut rest = statements;
        while !rest.is_empty() {
            let tail = rest.split_off(piece_len(&rest));
            let end = start + rest.len();
            let piece_inserts = inserts.clamp(start, end) - start;
            pieces.push((
                piece_inserts as u64,
                (rest.len() - piece_inserts) as u64,
                rest,
            ));
            start = end;
            rest = tail;
        }
    }
    let sizes: Vec<usize> = pieces
        .iter()
        .map(|(_, _, statements)| wire_bytes(statements))
        .collect();
    let mut stats = IndexWriteStats::default();
    let mut pieces = pieces.into_iter();
    let batches = pack(&sizes, MAX_BATCH_BYTES)
        .into_iter()
        .map(|range| {
            let bytes: usize = sizes[range.clone()].iter().sum();
            let packed: Vec<_> = pieces.by_ref().take(range.len()).collect();
            stats.batch(
                packed.iter().map(|(inserts, _, _)| inserts).sum(),
                packed.iter().map(|(_, deletes, _)| deletes).sum(),
                bytes as u64,
            );
            packed
                .into_iter()
                .flat_map(|(_, _, statements)| statements)
                .collect()
        })
        .collect();
    IndexBatches { batches, stats }
}

/// What [`CassandraBackend::write_index_delta`] reports as `stats` for
/// `delta` at `ts`: the rows and batches as packed, before anything is sent.
pub(crate) fn index_pack_stats(
    key: &RowKey<'_>,
    delta: &IndexDelta<'_>,
    ts: i64,
) -> IndexWriteStats {
    index_batches(key, delta, ts).stats
}

/// Why a plain write after the CAS (a version row or an index batch) was not
/// written. Either way the write still answers success and its intent is
/// left for the sweeper (G23); the kind tells a caller that retries on its
/// own, the sweeper, whether trying again can help (RW9).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WriteFailure {
    /// Every try failed with an error a later try may not have: a timeout,
    /// an unavailable replica, a lost connection.
    TriesExhausted,
    /// No try can succeed: the node refused the statement as `Invalid`
    /// (IW17: "an `Invalid` error is permanent"). Not retried.
    Permanent,
    /// An index batch timed out with write type `BATCH`: the coordinator had
    /// written it to the batchlog, which replays it, so it is not retried
    /// (IW15). It is not confirmed either, so the intent stays: if the
    /// batchlog's replicas die before the replay, the sweeper still writes
    /// the rows, and if the replay got there first, the sweeper's replay
    /// changes nothing.
    InBatchlog,
}

/// What [`CassandraBackend::write_index_delta`] did: whether every batch was
/// confirmed, and what it sent (IW14).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct IndexOutcome {
    /// `Ok` once every batch is confirmed.
    pub(crate) result: Result<(), WriteFailure>,
    /// The rows, the batches they were packed into and the largest batch,
    /// counted as packed, whether or not every batch was confirmed.
    pub(crate) stats: IndexWriteStats,
}

/// The partition key of the resource a request writes.
#[derive(Debug, Clone, Copy)]
pub(crate) struct RowKey<'a> {
    pub(crate) tenant_id: &'a str,
    pub(crate) resource_type: &'a str,
    pub(crate) id: &'a str,
}

impl RowKey<'_> {
    fn values(&self) -> Vec<Value> {
        vec![
            Value::from(self.tenant_id),
            Value::from(self.resource_type),
            Value::from(self.id),
        ]
    }
}

/// One attempt of a request: its `write_id`, its `last_updated`, its intent
/// row, the plan it ran, and whether its outcome was unknown. Every attempt
/// is kept, because an attempt whose outcome was unknown can still apply
/// after a later one started: after a dropped connection or the client
/// deadline the coordinator may still be running it (ADR-aacruzgon-0034).
#[derive(Debug, Clone)]
struct Attempt {
    write_id: Uuid,
    last_updated: DateTime<Utc>,
    intent: IntentKey,
    plan: Arc<CasPlan>,
    /// `Some(timed_out)` once its outcome was unknown.
    unknown: Option<bool>,
    /// Its target version has been decided for good: it applied, or another
    /// writer took that version. A later look skips it. "Unchanged" never
    /// settles an attempt, which can still apply later (ADR-aacruzgon-0051).
    settled: bool,
}

/// One storage call's attempts, across every turn of its loop: the engine
/// matches each look at the row against all of them (ADR-aacruzgon-0034,
/// 0051). Built by [`CassandraBackend::cas_request`].
pub(crate) struct CasRequest<'a> {
    operation: &'static str,
    key: RowKey<'a>,
    attempts: Vec<Attempt>,
    reruns: usize,
    stats: Arc<CasCounters>,
}

impl CasRequest<'_> {
    /// The partition this request writes.
    pub(crate) fn key(&self) -> RowKey<'_> {
        self.key
    }

    /// How many attempts this request has begun: each sent its CAS, unless
    /// its V3 or I1 failed first and ended the request. Only the engine's
    /// tests read it; the operations bound their own turns.
    #[cfg(test)]
    pub(crate) fn attempts(&self) -> usize {
        self.attempts.len()
    }

    /// Whether any attempt's outcome was unknown, so a later look at the row
    /// must be checked against it.
    pub(crate) fn had_unknown_outcome(&self) -> bool {
        self.attempts.iter().any(|a| a.unknown.is_some())
    }

    /// A statement's error, by the table for plain statements, until an
    /// attempt's outcome was unknown; from then on the write may have
    /// applied, so it answers as R2's error does: 504 for a timeout, 503 for
    /// anything else ([`may_have_applied`], ADR-aacruzgon-0067).
    fn statement_error(&self, error: &DriverError, operation: &str) -> StorageError {
        let mapped = map_driver_error(error, operation);
        StorageError::Backend(if self.had_unknown_outcome() {
            may_have_applied(mapped)
        } else {
            mapped
        })
    }

    /// Each turn's pre-read (R1) of `delete`, `delete_versioned` and
    /// `create_or_update`, the first turn's included, from the statement's
    /// rows: the statement's error goes through
    /// [`statement_error`](Self::statement_error), which logs it in
    /// [`map_driver_error`], and the row's decoding error through
    /// [`after_unknown`](Self::after_unknown), which logs it once an outcome
    /// was unknown (#84). Until then it is what `read_resource_row` returns.
    pub(crate) fn pre_read_row(
        &self,
        rows: Result<Vec<Row>, DriverError>,
    ) -> StorageResult<Option<ResourceRow>> {
        let rows = rows.map_err(|error| self.statement_error(&error, "pre-read"))?;
        self.after_unknown(rows.first().map(ResourceRow::decode).transpose())
    }

    /// R1's row `row`, decoded into the next plan's V3
    /// ([`PreviousVersion::from_row`]) through
    /// [`after_unknown`](Self::after_unknown): `delete`'s turns,
    /// `update_attempt` (which `create_or_update` also calls) and
    /// `create_or_update`'s revive.
    pub(crate) fn previous_version(&self, row: &ResourceRow) -> StorageResult<PreviousVersion> {
        self.after_unknown(PreviousVersion::from_row(row))
    }

    /// `N`'s stored content, parsed: what `update_attempt` merges the
    /// labels from (#2562). `None` only when the row has no `data`; a delete
    /// marker's `resources` row still holds the deleted version's body (G29),
    /// but no caller passes a marker: `update_attempt` runs only on a live
    /// row. A body that does not parse is a server fault, answered through
    /// [`after_unknown`](Self::after_unknown) as
    /// [`previous_version`](Self::previous_version) is.
    pub(crate) fn previous_content(
        &self,
        previous: &PreviousVersion,
    ) -> StorageResult<Option<Json>> {
        self.after_unknown(
            previous
                .data
                .as_deref()
                .map(|data| {
                    serde_json::from_str(data).map_err(|error| {
                        internal(format!("{}: stored JSON: {error}", self.operation))
                    })
                })
                .transpose(),
        )
    }

    /// The result of a step the backend runs itself between its turns:
    /// decoding a later turn's R1 row ([`pre_read_row`](Self::pre_read_row))
    /// and that row into the next plan
    /// ([`previous_version`](Self::previous_version), and the content an
    /// update merges from, [`previous_content`](Self::previous_content)).
    /// Unchanged until an attempt's outcome was unknown; from then on a
    /// backend error answers as R2's does (ADR-aacruzgon-0067). The 503 then
    /// replaces the error's message, and nothing else has logged it, so it is
    /// logged here, once (#84). A statement's driver error never comes here:
    /// this is private, and its only callers are those three, whose errors
    /// the backend built;
    /// [`statement_error`](Self::statement_error) maps a statement's error,
    /// and [`map_driver_error`] has logged it. Its other errors (a
    /// permission, a validation) are the request's own, so they are kept.
    fn after_unknown<T>(&self, result: StorageResult<T>) -> StorageResult<T> {
        match result {
            Err(StorageError::Backend(built)) if self.had_unknown_outcome() => {
                // `error`, as `map_driver_error` logs an `Internal` it maps:
                // a stored row that cannot be decoded is a server fault,
                // whatever status the client gets.
                tracing::error!(
                    operation = self.operation,
                    resource_type = self.key.resource_type,
                    id = %self.key.id,
                    error = %built,
                    "a later step failed after a compare-and-swap outcome was unknown; \
                     answering that the write may have been stored"
                );
                Err(StorageError::Backend(may_have_applied(built)))
            }
            other => other,
        }
    }

    /// Counts a retry the operation takes after a definite miss.
    pub(crate) fn note_miss_retry(&self) {
        self.stats.miss_retry();
    }

    /// Counts a request whose definite-miss budget ran out.
    pub(crate) fn note_miss_budget_exhausted(&self) {
        self.stats.miss_budget_exhausted();
    }

    /// Marks every attempt at `target` as decided for good.
    fn settle(&mut self, target: i32) {
        for attempt in &mut self.attempts {
            if attempt.plan.target_version() == target {
                attempt.settled = true;
            }
        }
    }

    fn timed_out(&self, attempt: usize) -> bool {
        self.attempts[attempt].unknown.unwrap_or(true)
    }
}

/// A write that applied.
#[derive(Debug)]
pub(crate) struct Applied {
    /// The version it created.
    pub(crate) version_id: i32,
    /// Its `last_updated`, `lu(V)`.
    pub(crate) last_updated: DateTime<Utc>,
    /// The `write_id` of the attempt that applied.
    #[allow(dead_code)] // No operation returns it; the engine's tests check it against row V.
    pub(crate) write_id: Uuid,
    /// A later version already superseded it, so steps 4 and 5 were skipped
    /// and the intent row is left for the sweeper.
    pub(crate) superseded: bool,
    /// Steps 4 and 5 all succeeded and the intent row was deleted. `false`
    /// leaves the intent row for the sweeper (G23); the write still
    /// succeeded.
    #[allow(dead_code)]
    // No operation reports it (`cas_stats` counts it); the engine's tests check it.
    pub(crate) post_cas_complete: bool,
    /// What step 5 packed (IW14), not what it sent; all zero when it was skipped.
    #[allow(dead_code)] // No operation reports it; the engine's tests check it.
    pub(crate) index: IndexWriteStats,
    /// The plan of the attempt that applied, whose values the operation
    /// returns.
    pub(crate) plan: Arc<CasPlan>,
}

/// A definite miss, mapped from the columns the CAS (or the serial read)
/// returned (walkthrough section 2, "How it maps"; D4).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CasMiss {
    /// `[applied]` alone: no row (C2 to C4). `NotFound`.
    NoRow,
    /// The row is deleted (`deleted_at > 0`; C2, C3). `NotFound`.
    Deleted,
    /// Another version holds the row (C2 to C4, or the serial read showed
    /// another writer's `write_id` at the target). `VersionConflict`.
    VersionMoved {
        /// The row's version, when it was readable.
        current: Option<i32>,
    },
    /// C1 found a row. `AlreadyExists`.
    Exists,
}

impl CasMiss {
    /// Maps a not-applied CAS result. `row` is its first row, holding
    /// `[applied]` and, unless the row is absent, the `IF` columns (spike
    /// A1). The node returns `[applied]` alone for a missing row
    /// (`ModificationStatement.java:624-627`), so "no row" is the condition
    /// columns being absent from the result, not a null `version_id`.
    pub(crate) fn of(kind: CasKind, row: Option<&Row>) -> Self {
        if kind == CasKind::Create {
            return CasMiss::Exists;
        }
        let Some(row) = row.filter(|row| row.contains_column("version_id")) else {
            return CasMiss::NoRow;
        };
        if row_is_deleted(row) {
            return CasMiss::Deleted;
        }
        CasMiss::VersionMoved {
            current: IntoRustByName::<i32>::get_by_name(row, "version_id")
                .ok()
                .flatten(),
        }
    }

    /// The storage error a miss is, for an operation that does not retry.
    /// `expected` is `N`, the version the CAS was conditioned on.
    pub(crate) fn into_error(self, resource_type: &str, id: &str, expected: i32) -> StorageError {
        match self {
            CasMiss::NoRow | CasMiss::Deleted => StorageError::Resource(ResourceError::NotFound {
                resource_type: resource_type.to_string(),
                id: id.to_string(),
            }),
            CasMiss::VersionMoved { current } => {
                StorageError::Concurrency(ConcurrencyError::VersionConflict {
                    resource_type: resource_type.to_string(),
                    id: id.to_string(),
                    expected_version: expected.to_string(),
                    actual_version: current
                        .map_or_else(|| "unknown".to_string(), |v| v.to_string()),
                })
            }
            CasMiss::Exists => already_exists(resource_type, id),
        }
    }

    fn counter(self) -> MissKind {
        match self {
            CasMiss::NoRow => MissKind::NoRow,
            CasMiss::Deleted => MissKind::Deleted,
            CasMiss::VersionMoved { .. } => MissKind::VersionConflict,
            CasMiss::Exists => MissKind::AlreadyExists,
        }
    }
}

/// `deleted_at > 0` in a row that returned the column: every reader that
/// decides "deleted" tests that (G39).
fn row_is_deleted(row: &Row) -> bool {
    row.contains_column("deleted_at")
        && IntoRustByName::<DateTime<Utc>>::get_by_name(row, "deleted_at")
            .ok()
            .flatten()
            .is_some_and(|at| at.timestamp_millis() > 0)
}

/// What one plan's attempts came to.
#[derive(Debug)]
pub(crate) enum CasOutcome {
    /// One of the request's attempts applied; steps 4 to 6 ran (or were
    /// skipped, when superseded).
    Applied(Applied),
    /// A definite miss: no attempt of the request applied.
    Missed(CasMiss),
}

/// What the row (and, when needed, row `V`) says about a request's attempts
/// at target version `V` (walkthrough 3.1's table).
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Decision {
    /// Attempt `n` of the request is version `V`.
    Applied(usize),
    /// Attempt `n` was version `V`, and a later version superseded it.
    AppliedSuperseded(usize),
    /// The row is still at `N` (no row, for `V = 1`): not applied when the
    /// read ran.
    Unchanged,
    /// Another request wrote `V`.
    AnotherWriter,
    /// Nothing tells the cases apart.
    Undecidable,
}

/// The two cells a decision reads, `None` when missing or undecodable
/// (which then decides nothing), and whether the row is deleted, which only
/// maps a miss that another writer's version caused: deleted in the gap is
/// `NotFound`, as a definite miss of C2 or C3 is ([`CasMiss::of`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct CurrentRow {
    pub(crate) version_id: Option<i32>,
    pub(crate) write_id: Option<Uuid>,
    pub(crate) deleted: bool,
}

impl CurrentRow {
    fn of(row: &Row) -> Self {
        Self {
            version_id: IntoRustByName::<i32>::get_by_name(row, "version_id")
                .ok()
                .flatten(),
            write_id: IntoRustByName::<Uuid>::get_by_name(row, "write_id")
                .ok()
                .flatten(),
            deleted: row_is_deleted(row),
        }
    }
}

impl From<&ResourceRow> for CurrentRow {
    fn from(row: &ResourceRow) -> Self {
        Self {
            version_id: Some(row.version_id),
            write_id: row.write_id,
            deleted: row.is_deleted(),
        }
    }
}

/// The first half of a decision, from the row alone: `None` means row `V`
/// must be read (the row is past `V`). Pure, so the whole table is unit
/// tested.
fn decide_from_row(
    target: i32,
    expected: i32,
    write_ids: &[Uuid],
    row: Option<CurrentRow>,
) -> Option<Decision> {
    let Some(row) = row else {
        // A create's "no row" is its `N = 0`; any other CAS's row exists
        // once it has been read at `N`, and nothing deletes it.
        return Some(if expected == 0 {
            Decision::Unchanged
        } else {
            Decision::Undecidable
        });
    };
    let Some(version) = row.version_id else {
        return Some(Decision::Undecidable);
    };
    Some(if version == target {
        by_write_id(write_ids, row.write_id, Decision::Applied)
    } else if version > target {
        return None;
    } else if version == expected {
        Decision::Unchanged
    } else {
        // Below `N`: versions only grow, so the cell is not what it seems.
        Decision::Undecidable
    })
}

/// The second half: row `V`'s `write_id` decides a superseded target (G36).
fn decide_from_version_row(write_ids: &[Uuid], row_v_write_id: Option<Uuid>) -> Decision {
    by_write_id(write_ids, row_v_write_id, Decision::AppliedSuperseded)
}

/// Ours, another writer's, or (missing or undecodable) undecidable: never
/// "another writer" for a cell that cannot be read, which would be a false
/// 409.
fn by_write_id(
    write_ids: &[Uuid],
    write_id: Option<Uuid>,
    ours: fn(usize) -> Decision,
) -> Decision {
    match write_id {
        Some(write_id) => match write_ids.iter().position(|w| *w == write_id) {
            Some(n) => ours(n),
            None => Decision::AnotherWriter,
        },
        None => Decision::Undecidable,
    }
}

/// The miss an unknown outcome is once R2 shows another writer's version:
/// mapped from the row R2 read, as a definite miss of the CAS would be from
/// its condition columns (step 3). So another request's delete in the gap
/// is `NotFound` (404) whether our CAS missed outright or its outcome was
/// unknown (walkthrough 3.3 and 3.4, G9), and only a live version is
/// `VersionConflict` (409).
fn another_writers_miss(kind: CasKind, row: Option<CurrentRow>, target: i32) -> CasMiss {
    match row {
        _ if kind == CasKind::Create => CasMiss::Exists,
        Some(row) if row.deleted => CasMiss::Deleted,
        row => CasMiss::VersionMoved {
            current: row.and_then(|r| r.version_id).or(Some(target)),
        },
    }
}

/// A random pause of 5 to 25 ms before a re-run (ADR-aacruzgon-0024).
fn rerun_pause() -> Duration {
    let random = Uuid::new_v4().as_u128() as u64;
    Duration::from_millis(5 + random % 21)
}

fn already_exists(resource_type: &str, id: &str) -> StorageError {
    StorageError::Resource(ResourceError::AlreadyExists {
        resource_type: resource_type.to_string(),
        id: id.to_string(),
    })
}

/// The error of R2 or R3, which run only after a CAS whose outcome is
/// unknown, so the write may have applied (D3 sub-decision 4,
/// ADR-aacruzgon-0055). A timeout keeps the plain table's 504, and an
/// unavailable node, a replica failure or a lost connection its 503.
/// Whatever the plain table would make 500 (`Internal` or `QueryError`: a
/// `Server` error, an unmatched stream id, a row that cannot be decoded) is
/// 503 too, never reported as a server bug for a write that may be stored.
/// Every one of those 503s carries this message, which says the write may
/// have been stored (ADR-aacruzgon-0077) and names no host;
/// [`map_driver_error`] logs the driver's detail.
fn map_lookup_error(error: &DriverError, operation: &str) -> StorageError {
    StorageError::Backend(unavailable_unless_timeout(
        map_driver_error(error, operation),
        || {
            format!(
                "the write's outcome could not be read back ({operation} failed); \
                 it may have been stored"
            )
        },
    ))
}

/// The rule of [`map_lookup_error`] for any statement a request sends once
/// an earlier attempt's outcome was unknown (ADR-aacruzgon-0067): that
/// attempt may have applied, so a 500 of the plain table is 503, and every
/// 503 says the write may have been stored, in [`MAY_HAVE_APPLIED_503`],
/// which names no operation or statement (ADR-aacruzgon-0077).
fn may_have_applied(mapped: BackendError) -> BackendError {
    unavailable_unless_timeout(mapped, || MAY_HAVE_APPLIED_503.to_string())
}

/// An error already mapped by the table for plain statements, for a write
/// that may have applied. A timeout (504) is kept as it is: REST never sends
/// its message. Everything else is 503 with `message`, which says the write
/// may have been stored and names no host, since REST sends a 503's message
/// to the client verbatim: a lost connection stays `ConnectionFailed`, and
/// any other error is `Unavailable` (ADR-aacruzgon-0055, 0067). The plain
/// table's own 503 texts ("Cassandra cannot serve the request right now",
/// "no Cassandra node could be reached") are replaced too, so the same state
/// never tells the client two different things (ADR-aacruzgon-0077, #77).
fn unavailable_unless_timeout(
    mapped: BackendError,
    message: impl FnOnce() -> String,
) -> BackendError {
    match mapped {
        BackendError::Timeout { .. } => mapped,
        BackendError::ConnectionFailed { backend_name, .. } => BackendError::ConnectionFailed {
            backend_name,
            message: message(),
        },
        _ => BackendError::Unavailable {
            backend_name: BACKEND_NAME.to_string(),
            message: message(),
        },
    }
}

/// ADR-aacruzgon-0053: refuses, before anything is written, a write whose CAS would carry
/// more than [`MAX_CAS_PAYLOAD_BYTES`]. A larger mutation cannot succeed,
/// and under Paxos v2 the node may refuse it only at the commit, after
/// consensus, which would read as an unknown outcome (503) for a request
/// that can never apply.
fn check_cas_size(plan: &CasPlan) -> StorageResult<()> {
    let bytes = plan.payload_bytes();
    if bytes <= MAX_CAS_PAYLOAD_BYTES {
        return Ok(());
    }
    Err(StorageError::Validation(ValidationError::InvalidResource {
        message: format!(
            "the resource is too large to store: {bytes} bytes, over this server's \
             {MAX_CAS_PAYLOAD_BYTES}"
        ),
        details: vec![ValidationDetail {
            path: "Resource".to_string(),
            message: format!(
                "the serialized resource and its index keys are {bytes} bytes; this server \
                 stores at most {MAX_CAS_PAYLOAD_BYTES} bytes per version"
            ),
            severity: ValidationSeverity::Error,
        }],
    }))
}

/// ADR-aacruzgon-0098: true when a CAS sent `held` after its intent's stamp could end, at HFS's own
/// `request_timeout`, at or past the sweeper's `grace` from that stamp, so the request must write a
/// fresh intent first. With `grace` at least twice `request_timeout` (SW4), a fresh intent written well
/// inside one `request_timeout` passes; at exactly twice, one that answers close to its deadline can
/// fail again and write one more. Each round's I1 answers within `request_timeout` or fails the
/// request, so `run_cas`'s loop needs no cap. Pure.
fn cas_may_outlive_grace(held: Duration, request_timeout: Duration, grace: Duration) -> bool {
    held.saturating_add(request_timeout) >= grace
}

/// ADR-aacruzgon-0098: when an attempt's intent was stamped, on both clocks.
#[derive(Debug, Clone, Copy)]
struct Stamp {
    /// Monotonic: counts a frozen thread, `SIGSTOP` and a starved runtime, whatever the wall clock does.
    monotonic: std::time::Instant,
    /// The intent's own `enqueued_at`, the time the sweeper compares with its own wall clock.
    wall: DateTime<Utc>,
}

impl Stamp {
    fn now() -> Self {
        Self {
            monotonic: std::time::Instant::now(),
            wall: Utc::now(),
        }
    }

    /// How long the request has been held since this stamp: see [`held_since`].
    fn held(&self) -> Duration {
        held_since(self.monotonic.elapsed(), Utc::now() - self.wall)
    }
}

/// ADR-aacruzgon-0098: the time held since an intent's stamp, the larger of the monotonic clock's
/// `monotonic` and the wall clock's `wall` (a negative `wall`, from a clock stepped back, counts as
/// 0). `std::time::Instant` does not count a system suspend on Linux (`CLOCK_MONOTONIC`) or macOS
/// (`CLOCK_UPTIME_RAW`), but the sweeper judges an intent's age by the wall clock, which does. A
/// wall clock stepped forward only adds a harmless fresh intent. Pure.
fn held_since(monotonic: Duration, wall: chrono::Duration) -> Duration {
    monotonic.max(wall.to_std().unwrap_or(Duration::ZERO))
}

impl CassandraBackend {
    /// A new request on the partition `key`; `operation` names it in errors
    /// and logs.
    pub(crate) fn cas_request<'a>(
        &self,
        operation: &'static str,
        key: RowKey<'a>,
    ) -> CasRequest<'a> {
        CasRequest {
            operation,
            key,
            attempts: Vec::new(),
            reruns: 0,
            stats: self.cas_counters.clone(),
        }
    }

    /// Steps 2 to 6 of one plan (see the module docs): V3, I1, the CAS, and
    /// on success V1/V2, the index delta and I2. An unknown outcome is
    /// settled here, re-runs included, and a definite miss is first checked
    /// against the request's earlier unknown attempts (ADR-aacruzgon-0051).
    pub(crate) async fn run_cas(
        &self,
        request: &mut CasRequest<'_>,
        plan: CasPlan,
    ) -> StorageResult<CasOutcome> {
        if let Err(error) = check_cas_size(&plan) {
            request.stats.too_large();
            return Err(error);
        }
        let plan = Arc::new(plan);
        let key = request.key;
        let operation = request.operation;
        loop {
            let lu_n = plan.previous.as_ref().map(|p| p.last_updated);
            let mut attempt = Attempt {
                write_id: Uuid::new_v4(),
                last_updated: next_last_updated(Utc::now(), lu_n),
                intent: IntentKey::new(key.tenant_id, key.id, Utc::now()),
                plan: plan.clone(),
                unknown: None,
                settled: false,
            };
            request.attempts.push(attempt.clone());
            let index = request.attempts.len() - 1;

            // Step 2.
            if let Some(previous) = &plan.previous {
                let (cql, values) = previous_version_row(&key, previous);
                self.session
                    .execute(cql, values, StatementKind::Write)
                    .await
                    .map_err(|error| request.statement_error(&error, "previous version row"))?;
            }
            // SW6 = IW18 (ADR-sam-michaels-0006): stamped after V3, just before I1, so the grace covers only I1's latency and clock skew.
            let mut stamped = Stamp::now();
            attempt.intent = IntentKey::new(key.tenant_id, key.id, stamped.wall);
            request.attempts[index].intent = attempt.intent.clone();
            // ADR-aacruzgon-0098: a test can hold the request between the stamp and I1.
            #[cfg(test)]
            self.checkpoint(Checkpoint::AfterStamp, &key, plan.target_version())
                .await;
            self.write_intent(
                &attempt.intent,
                &key,
                attempt.write_id,
                plan.target_version(),
            )
            .await
            .map_err(|error| request.statement_error(&error, "intent row"))?;
            // RV15/RV16 (ADR-sam-michaels-0006): a test can hold or crash the request here.
            #[cfg(test)]
            self.checkpoint(Checkpoint::AfterIntent, &key, plan.target_version())
                .await;
            // ADR-aacruzgon-0098, refining SW6: the CAS is sent only while it is sure to end, at
            // HFS's own deadline, within the grace of its intent's stamp. A request held up since
            // the stamp (a frozen thread or process, a starved runtime, a suspended host: there is
            // no await between the stamp and the statement's deadline but I1's own) could otherwise apply its CAS after a running
            // sweeper passed its intent by, or took it for one that never applied and deleted it;
            // a crash before `finish` would then leave the write for the next startup scan, or for
            // no one. So it writes a fresh intent, stamped now, first. The earlier intent stays:
            // a replay of a CAS that applied, or one that never did, is harmless (SW22).
            while cas_may_outlive_grace(
                stamped.held(),
                Duration::from_millis(self.config.request_timeout_ms),
                self.config.sweeper_grace(),
            ) {
                tracing::warn!(
                    operation,
                    resource_type = key.resource_type,
                    id = %key.id,
                    version_id = plan.target_version(),
                    held_ms = stamped.held().as_millis() as u64,
                    "request held up since its intent was stamped; writing a fresh intent before the compare-and-swap"
                );
                request.stats.intent_restamped();
                stamped = Stamp::now();
                attempt.intent = IntentKey::new(key.tenant_id, key.id, stamped.wall);
                request.attempts[index].intent = attempt.intent.clone();
                self.write_intent(
                    &attempt.intent,
                    &key,
                    attempt.write_id,
                    plan.target_version(),
                )
                .await
                .map_err(|error| request.statement_error(&error, "intent row"))?;
                // ADR-aacruzgon-0098: a test can hold the request after a fresh I1, before the check runs again.
                #[cfg(test)]
                self.checkpoint(Checkpoint::AfterFreshIntent, &key, plan.target_version())
                    .await;
            }

            // Step 3.
            request.stats.attempt();
            request.stats.cas_payload(plan.payload_bytes() as u64);
            let failure = match self
                .session
                .rows(
                    plan.kind.cql(),
                    plan.cas_values(&key, attempt.write_id, attempt.last_updated),
                    StatementKind::Cas,
                )
                .await
            {
                Ok(rows) => match applied(&rows) {
                    Some(true) => {
                        return Ok(CasOutcome::Applied(
                            self.finish(request, index, false).await,
                        ));
                    }
                    Some(false) => {
                        // This attempt missed, and its intent can go.
                        self.delete_intent(&attempt.intent, &key).await;
                        return self.definite_miss(request, rows.first()).await;
                    }
                    // An answer without a readable `[applied]`: as unknown.
                    None => {
                        request.stats.unknown_no_applied_column();
                        CasFailure::Unknown {
                            timed_out: true,
                            error: DriverError::from(CdrsError::General(
                                "compare-and-swap answer without [applied]".to_string(),
                            )),
                        }
                    }
                },
                Err(error) => {
                    let failure = classify_cas_failure(error);
                    if let CasFailure::Unknown { error, .. } = &failure {
                        request.stats.unknown(error);
                    }
                    failure
                }
            };

            let (timed_out, error) = match failure {
                CasFailure::NotApplied(error) => {
                    // Nothing was decided; the intent is harmless and the
                    // sweeper deletes it. No retry, `Unavailable` included
                    // (ADR-aacruzgon-0050). After an earlier attempt's
                    // unknown outcome, that attempt may have applied, so the
                    // error answers as R2's does (ADR-aacruzgon-0067).
                    request.stats.not_applied();
                    return Err(request.statement_error(&error, operation));
                }
                CasFailure::Unknown { timed_out, error } => (timed_out, error),
            };
            request.attempts[index].unknown = Some(timed_out);
            tracing::warn!(
                operation,
                resource_type = key.resource_type,
                id = %key.id,
                error = ?error,
                "compare-and-swap outcome unknown; reading it back at LOCAL_SERIAL"
            );
            let row = self.serial_read(request).await?;
            let target = plan.target_version();
            match self
                .decide(request, target, plan.expected_version(), row)
                .await?
            {
                Decision::Applied(n) => {
                    return Ok(CasOutcome::Applied(self.finish(request, n, false).await));
                }
                Decision::AppliedSuperseded(n) => {
                    return Ok(CasOutcome::Applied(self.finish(request, n, true).await));
                }
                Decision::Unchanged if request.reruns < UNKNOWN_OUTCOME_RERUNS => {
                    request.reruns += 1;
                    request.stats.rerun();
                    tokio::time::sleep(rerun_pause()).await;
                }
                Decision::Unchanged | Decision::Undecidable => {
                    request.stats.undecidable();
                    return Err(undecidable(timed_out, operation));
                }
                Decision::AnotherWriter => {
                    request.settle(target);
                    // An attempt of an earlier turn, at another target, may
                    // still be ours (ADR-aacruzgon-0051).
                    if let Some(applied) = self.late_attempt(request, row, Some(target)).await? {
                        return Ok(CasOutcome::Applied(applied));
                    }
                    let miss = another_writers_miss(plan.kind, row, target);
                    request.stats.miss(miss.counter());
                    return Ok(CasOutcome::Missed(miss));
                }
            }
        }
    }

    /// The operation's pre-read check (ADR-aacruzgon-0051): before acting on
    /// its R1 row (`None` for no row), an operation whose request already had
    /// an unknown outcome asks whether that row is in fact one of its own
    /// earlier attempts, applied late. `Some` is that attempt's success, with
    /// steps 4 to 6 already run with its values and intent; `None` means act
    /// on the row as usual. Costs nothing unless an outcome was unknown.
    pub(crate) async fn check_earlier_attempts(
        &self,
        request: &mut CasRequest<'_>,
        row: Option<&ResourceRow>,
    ) -> StorageResult<Option<Applied>> {
        if !request.had_unknown_outcome() {
            return Ok(None);
        }
        self.late_attempt(request, row.map(CurrentRow::from), None)
            .await
    }

    /// A definite miss of the request's last attempt. Before it is reported,
    /// it is checked against the request's earlier unknown attempts: C1's
    /// miss returns the whole row; a C2, C3 or C4 miss returns only the `IF`
    /// columns, so R2 reads the row's `write_id` (ADR-aacruzgon-0051).
    async fn definite_miss(
        &self,
        request: &mut CasRequest<'_>,
        row: Option<&Row>,
    ) -> StorageResult<CasOutcome> {
        let kind = request
            .attempts
            .last()
            .map_or(CasKind::Create, |a| a.plan.kind);
        let miss = CasMiss::of(kind, row);
        if request.had_unknown_outcome() {
            let look = if kind == CasKind::Create {
                row.map(CurrentRow::of)
            } else {
                self.serial_read(request).await?
            };
            if let Some(applied) = self.late_attempt(request, look, None).await? {
                return Ok(CasOutcome::Applied(applied));
            }
        }
        request.stats.miss(miss.counter());
        Ok(CasOutcome::Missed(miss))
    }

    /// Matches `row` against every earlier attempt of the request whose
    /// outcome was unknown and is not settled, one target version at a time
    /// (`skip` is a target already decided). A match finishes that attempt.
    /// An undecidable target fails the request only once every other target
    /// has been checked and none applied.
    async fn late_attempt(
        &self,
        request: &mut CasRequest<'_>,
        row: Option<CurrentRow>,
        skip: Option<i32>,
    ) -> StorageResult<Option<Applied>> {
        let mut decided: Vec<i32> = skip.into_iter().collect();
        let open: Vec<(usize, i32, i32)> = request
            .attempts
            .iter()
            .enumerate()
            .filter(|(_, a)| a.unknown.is_some() && !a.settled)
            .map(|(n, a)| (n, a.plan.target_version(), a.plan.expected_version()))
            .collect();
        let mut undecided: Option<usize> = None;
        for (n, target, expected) in open {
            if decided.contains(&target) {
                continue;
            }
            decided.push(target);
            match self.decide(request, target, expected, row).await? {
                Decision::Applied(k) => return Ok(Some(self.finish(request, k, false).await)),
                Decision::AppliedSuperseded(k) => {
                    return Ok(Some(self.finish(request, k, true).await));
                }
                Decision::AnotherWriter => request.settle(target),
                Decision::Undecidable => {
                    undecided.get_or_insert(n);
                }
                Decision::Unchanged => {}
            }
        }
        match undecided {
            Some(n) => {
                request.stats.undecidable();
                Err(undecidable(request.timed_out(n), request.operation))
            }
            None => Ok(None),
        }
    }

    /// `decide(V)` (walkthrough 3.1's table; D3): from the row, then, past
    /// `V`, from row `V` of `resource_versions` (R3).
    async fn decide(
        &self,
        request: &CasRequest<'_>,
        target: i32,
        expected: i32,
        row: Option<CurrentRow>,
    ) -> StorageResult<Decision> {
        let write_ids: Vec<Uuid> = request.attempts.iter().map(|a| a.write_id).collect();
        if let Some(decision) = decide_from_row(target, expected, &write_ids, row) {
            return Ok(decision);
        }
        request.stats.version_read();
        let mut values = request.key.values();
        values.push(Value::from(target));
        let rows = self
            .session
            .rows(SELECT_VERSION_WRITE_ID, values, StatementKind::Read)
            .await
            .map_err(|error| map_lookup_error(&error, "version read"))?;
        let row_v = rows.first().map(CurrentRow::of).and_then(|r| r.write_id);
        Ok(decide_from_version_row(&write_ids, row_v))
    }

    /// R2 at `LOCAL_SERIAL`. Its own error is never classified as a CAS
    /// (ADR-aacruzgon-0050): 504 for a timeout, `WriteTimeout`/CAS included,
    /// which Paxos v2's read can raise (`Paxos.java:893-901`), and 503 for
    /// anything else ([`map_lookup_error`]).
    async fn serial_read(&self, request: &CasRequest<'_>) -> StorageResult<Option<CurrentRow>> {
        let result = self
            .session
            .rows(
                SELECT_RESOURCE,
                request.key.values(),
                StatementKind::SerialRead,
            )
            .await;
        request.stats.serial_read(result.is_err());
        let rows = result.map_err(|error| map_lookup_error(&error, "serial read"))?;
        Ok(rows.first().map(CurrentRow::of))
    }

    /// Steps 4 to 6 for attempt `n`, which applied, with its own values and
    /// intent; skipped when superseded, leaving the intent for the sweeper,
    /// whose superseded case deletes `K(V-1)` minus `K(V)`.
    ///
    /// **A write left unfinished** (superseded, or its version row or index
    /// rows failed) writes one more intent, stamped now, before it returns:
    /// the intent from step 1 may be older than the grace by now, and a
    /// sweeper may have taken it for a CAS that never applied (SW6).
    ///
    /// **The version row first** (IW24, ADR-sam-michaels-0006): step 5 starts
    /// only once step 4's row is acknowledged, so any version a search finds
    /// through an index row is one vread and `_history` can open. When the
    /// version row fails all its tries, the index rows are not sent at all:
    /// the intent stays and the sweeper writes both. Until then the
    /// resource's index rows are still version V−1's, which search drops
    /// against the version-V `resources` row (the tag check,
    /// `cassandra-discussion.md`, "Index rows carry `version_id`"), so search
    /// omits the resource rather than finding a version vread answers 404
    /// for; `count` still counts its `resources_by_type` row.
    async fn finish(&self, request: &mut CasRequest<'_>, n: usize, superseded: bool) -> Applied {
        let target = request.attempts[n].plan.target_version();
        request.settle(target);
        let attempt = &request.attempts[n];
        let plan = attempt.plan.clone();
        let key = request.key;
        let version_id = plan.target_version();
        // RV15/RV16 (ADR-sam-michaels-0006): a test can hold or crash the request here.
        #[cfg(test)]
        self.checkpoint(Checkpoint::AfterCas, &key, version_id)
            .await;
        let mut index = IndexWriteStats::default();
        let complete = if superseded {
            false
        } else {
            let ts = write_ts_of(attempt.last_updated);
            let version_written = self
                .write_version_row(
                    &key,
                    &plan.new_version(attempt.write_id, attempt.last_updated),
                    ts,
                    POST_CAS_WRITE_TRIES,
                )
                .await;
            // RV15/RV16 (ADR-sam-michaels-0006): a test can hold or crash the request here.
            #[cfg(test)]
            self.checkpoint(Checkpoint::AfterVersionRow, &key, version_id)
                .await;
            // IW24 (ADR-sam-michaels-0006): no index row for a version whose row is missing.
            let indexed = match &version_written {
                Ok(()) => {
                    let previous = plan.previous_rows();
                    let delta = index_delta(&previous, plan.version_keys(attempt.last_updated));
                    let outcome = self
                        .write_index_delta(&key, &delta, ts, POST_CAS_WRITE_TRIES)
                        .await;
                    index = outcome.stats;
                    outcome.result
                }
                Err(failure) => Err(*failure),
            };
            // RV15/RV16 (ADR-sam-michaels-0006): a test can hold or crash the request here.
            #[cfg(test)]
            self.checkpoint(Checkpoint::AfterIndex, &key, version_id)
                .await;
            if indexed.is_ok() {
                self.delete_intent(&attempt.intent, &key).await;
                true
            } else {
                request.stats.post_cas_failure();
                tracing::warn!(
                    operation = request.operation,
                    resource_type = key.resource_type,
                    id = %key.id,
                    version_id,
                    index_rows_skipped = version_written.is_err(),
                    "write applied, but its version or index rows could not be written; \
                     the sweeper finishes it from the intent row"
                );
                false
            }
        };
        // SW6: a write left unfinished (its rows failed, or a newer version superseded it) always
        // leaves an intent younger than the grace, whatever the sweeper did to the first one while
        // this writer was stalled before its CAS. A second intent for a version is harmless (SW22).
        if !complete {
            self.restamp_intent(&key, attempt.write_id, version_id)
                .await;
        }
        request
            .stats
            .applied(n + 1 != request.attempts.len(), superseded);
        Applied {
            version_id,
            last_updated: attempt.last_updated,
            write_id: attempt.write_id,
            superseded,
            post_cas_complete: complete,
            index,
            plan,
        }
    }

    /// A fresh I1 for a write that applied and was left unfinished: one try, stamped now. A failure is
    /// logged; the intent the write started with is then all there is.
    async fn restamp_intent(&self, key: &RowKey<'_>, write_id: Uuid, version_id: i32) {
        let intent = IntentKey::new(key.tenant_id, key.id, Utc::now());
        if let Err(error) = self.write_intent(&intent, key, write_id, version_id).await {
            tracing::error!(
                resource_type = key.resource_type,
                id = %key.id,
                version_id,
                error = ?error,
                "a write applied but is unfinished, and its new intent row could not be written"
            );
        }
    }

    /// I1.
    pub(super) async fn write_intent(
        &self,
        intent: &IntentKey,
        key: &RowKey<'_>,
        write_id: Uuid,
        version_id: i32,
    ) -> Result<(), DriverError> {
        self.session
            .execute(
                INSERT_INTENT,
                vec![
                    Value::from(intent.bucket.as_str()),
                    Value::from(intent.shard),
                    Value::from(intent.enqueued_at),
                    Value::from(key.tenant_id),
                    Value::from(key.resource_type),
                    Value::from(key.id),
                    Value::from(write_id),
                    Value::from(version_id),
                ],
                StatementKind::Write,
            )
            .await
            .map(|_| ())
    }

    /// I2, best effort: a failure leaves the intent for the sweeper.
    pub(super) async fn delete_intent(&self, intent: &IntentKey, key: &RowKey<'_>) {
        if let Err(error) = self.try_delete_intent(intent, key).await {
            tracing::debug!(
                resource_type = key.resource_type,
                id = key.id,
                error = ?error,
                "intent delete failed; the sweeper deletes it"
            );
        }
    }

    /// I2 with its result, for the sweeper, which counts an intent as finished only once I2 is confirmed.
    /// It is a delete at the server's time, not at a fixed timestamp.
    pub(super) async fn try_delete_intent(
        &self,
        intent: &IntentKey,
        key: &RowKey<'_>,
    ) -> Result<(), DriverError> {
        self.session
            .execute(
                DELETE_INTENT,
                vec![
                    Value::from(intent.bucket.as_str()),
                    Value::from(intent.shard),
                    Value::from(intent.enqueued_at),
                    Value::from(key.tenant_id),
                    Value::from(key.resource_type),
                    Value::from(key.id),
                ],
                StatementKind::Write,
            )
            .await
            .map(|_| ())
    }

    /// Step 4 on plain inputs (IW17 = SW14, ADR-sam-michaels-0006): `row`
    /// `USING TIMESTAMP ts`, with up to `tries` tries. The request passes 3
    /// ([`POST_CAS_WRITE_TRIES`]); the sweeper, whose retry list already
    /// retries, passes 1 per pass. A refusal is logged at `error`.
    pub(crate) async fn write_version_row(
        &self,
        key: &RowKey<'_>,
        row: &VersionRow<'_>,
        ts: i64,
        tries: u32,
    ) -> Result<(), WriteFailure> {
        self.write_version_row_logged(key, row, ts, tries, RefusalLog::Error)
            .await
    }

    /// [`Self::write_version_row`], with a refusal logged at `refusal` (the
    /// sweeper's later tries, ADR-aacruzgon-0090).
    pub(crate) async fn write_version_row_logged(
        &self,
        key: &RowKey<'_>,
        row: &VersionRow<'_>,
        ts: i64,
        tries: u32,
        refusal: RefusalLog,
    ) -> Result<(), WriteFailure> {
        let (cql, values) = version_row(key, row, ts);
        self.write_with_retries(cql, values, "version row", tries, refusal)
            .await
    }

    /// Step 5 on plain inputs (IW17 = SW14, ADR-sam-michaels-0006): every
    /// unit of `delta`, `USING TIMESTAMP ts`, in logged batches, each with up
    /// to `tries` tries. The request passes 3 ([`POST_CAS_WRITE_TRIES`]), the
    /// sweeper 1 per pass and repair 1. Every caller computes
    /// `ts = write_ts_of(lu(V))` for the version `delta` writes.
    ///
    /// - **Packed, split only past the statement or byte limit** (IW9 B, IW11).
    ///   The units are packed in order into batches of at most
    ///   [`MAX_BATCH_BYTES`] by [`wire_bytes`] ([`index_batches`]). A unit is
    ///   every row of one partition, which Cassandra applies whole on each
    ///   replica; above all, once the batch has reached a quorum, an update
    ///   alone never lets `count` see an updated resource's `resources_by_type`
    ///   row twice. `count` can still be off (ADR-aacruzgon-0081, decision 2):
    ///   too high, by up to one per unfinished update or delete, and one too
    ///   low after an unfinished create or revive, until the sweeper or repair
    ///   finishes it; and on RF 3, twice or not at all through read repair
    ///   after a batch that reached fewer than a quorum. A unit over the byte
    ///   bound goes alone; one of more than
    ///   [`MAX_BATCH_STATEMENTS`](super::batch::MAX_BATCH_STATEMENTS)
    ///   statements or [`MAX_PIECE_BYTES`](super::batch::MAX_PIECE_BYTES),
    ///   never the `resources_by_type` unit, is split into consecutive pieces
    ///   of whole rows within both (ADR-aacruzgon-0089); a full piece is a
    ///   batch of its own, and a small last piece is packed like any unit. A
    ///   batch of one partition runs without the node's batchlog and one of
    ///   several goes through it, so a timeout is retried for the first and not
    ///   for the second ([`WriteFailure::InBatchlog`]); either way a batch not
    ///   confirmed keeps the intent.
    /// - **All at once, at most [`INDEX_BATCHES_IN_FLIGHT`] in flight**
    ///   (IW12), as futures inside the request's own task, never
    ///   `tokio::spawn`, so a request that is dropped, or a crash test that
    ///   aborts it, stops its writes with it.
    /// - **Within one deadline** (IW16): the whole phase, tries and pauses
    ///   included, gets `request_timeout_ms`. When it passes, the batches
    ///   still running are dropped and the delta fails as
    ///   [`WriteFailure::TriesExhausted`]: a hung connection then cannot hold
    ///   a client for three request deadlines after its write applied.
    ///
    /// A batch that fails is not confirmed: it may or may not have applied
    /// (after a `BATCH` timeout, or when the deadline dropped it after it was
    /// sent, it may well have). If it applied, the unit's new rows replaced
    /// the old; if not, the old rows, tagged with an older version, are
    /// still there for the tag check to hide. Either way the intent is
    /// kept; the other batches are written.
    /// The result is `Ok` once every batch is confirmed. A failure is
    /// [`WriteFailure::Permanent`] if any batch's was, then
    /// [`WriteFailure::TriesExhausted`], then [`WriteFailure::InBatchlog`];
    /// the caller keeps the intent whichever it is, and the sweeper replays
    /// the whole delta, which rewrites the batches that were written with the
    /// same cells (G23).
    pub(crate) async fn write_index_delta(
        &self,
        key: &RowKey<'_>,
        delta: &IndexDelta<'_>,
        ts: i64,
        tries: u32,
    ) -> IndexOutcome {
        let deadline = Duration::from_millis(self.config.request_timeout_ms);
        self.write_index_delta_within(
            key,
            delta,
            ts,
            tries,
            deadline,
            RefusalLog::Error,
            DeltaWriter::Request,
        )
        .await
    }

    /// [`Self::write_index_delta`] for the sweeper: a refused batch logged at
    /// `refusal` (its later tries, ADR-aacruzgon-0090), and a batch not
    /// confirmed logged as leaving the intent queued for its next try.
    pub(crate) async fn write_index_delta_logged(
        &self,
        key: &RowKey<'_>,
        delta: &IndexDelta<'_>,
        ts: i64,
        tries: u32,
        refusal: RefusalLog,
    ) -> IndexOutcome {
        let deadline = Duration::from_millis(self.config.request_timeout_ms);
        self.write_index_delta_within(
            key,
            delta,
            ts,
            tries,
            deadline,
            refusal,
            DeltaWriter::Sweeper,
        )
        .await
    }

    /// [`Self::write_index_delta`] for repair on read (RV7, IW17): the same
    /// writes, a refused batch logged at `error` as on the request path, and
    /// a batch not confirmed logged as repair's, which keeps no intent
    /// ([`DeltaWriter::Repair`]).
    pub(crate) async fn write_index_delta_repair(
        &self,
        key: &RowKey<'_>,
        delta: &IndexDelta<'_>,
        ts: i64,
        tries: u32,
    ) -> IndexOutcome {
        let deadline = Duration::from_millis(self.config.request_timeout_ms);
        self.write_index_delta_within(
            key,
            delta,
            ts,
            tries,
            deadline,
            RefusalLog::Error,
            DeltaWriter::Repair,
        )
        .await
    }

    /// [`Self::write_index_delta`] with the phase's deadline, the refusal's
    /// level and the writer given, so a test can make the deadline short.
    #[allow(clippy::too_many_arguments)]
    async fn write_index_delta_within(
        &self,
        key: &RowKey<'_>,
        delta: &IndexDelta<'_>,
        ts: i64,
        tries: u32,
        deadline: Duration,
        refusal: RefusalLog,
        writer: DeltaWriter,
    ) -> IndexOutcome {
        let IndexBatches { batches, stats } = index_batches(key, delta, ts);
        let mut failures = Vec::new();
        // The futures are built first and only then streamed: a stream holding
        // the closure that builds them is not `Send` for every lifetime, which
        // the storage traits' futures must be.
        // The phase's end, worked out once: each try checks it before it
        // starts (`send_index_batch`), which the timeout alone cannot do.
        let ends_at = tokio::time::Instant::now() + deadline;
        let sends: Vec<_> = batches
            .iter()
            .map(|batch| self.send_index_batch(batch, tries, ends_at, refusal, writer))
            .collect();
        let sends = futures::stream::iter(sends)
            .buffer_unordered(INDEX_BATCHES_IN_FLIGHT)
            .collect::<Vec<_>>();
        match tokio::time::timeout(deadline, sends).await {
            Ok(results) => failures.extend(results.into_iter().filter_map(Result::err)),
            Err(_) => {
                match writer {
                    DeltaWriter::Request | DeltaWriter::Sweeper => tracing::warn!(
                        resource_type = key.resource_type,
                        id = key.id,
                        version_id = delta.version_id,
                        deadline_ms = deadline.as_millis() as u64,
                        "the index phase passed its deadline; the batches still running are \
                         dropped and left for the sweeper"
                    ),
                    DeltaWriter::Repair => tracing::warn!(
                        resource_type = key.resource_type,
                        id = key.id,
                        version_id = delta.version_id,
                        deadline_ms = deadline.as_millis() as u64,
                        "the repair's index phase passed its deadline; the batches still \
                         running are dropped, and repair on read keeps no intent for them"
                    ),
                }
                failures.push(WriteFailure::TriesExhausted);
            }
        }
        let result = if failures.is_empty() {
            tracing::debug!(
                resource_type = key.resource_type,
                id = key.id,
                version_id = delta.version_id,
                index = %stats,
                "index rows written"
            );
            Ok(())
        } else {
            match writer {
                DeltaWriter::Request => tracing::warn!(
                    resource_type = key.resource_type,
                    id = key.id,
                    version_id = delta.version_id,
                    failed = failures.len(),
                    index = %stats,
                    "index batches not confirmed; the intent is kept for the sweeper"
                ),
                DeltaWriter::Sweeper => tracing::warn!(
                    resource_type = key.resource_type,
                    id = key.id,
                    version_id = delta.version_id,
                    failed = failures.len(),
                    index = %stats,
                    "index batches not confirmed; the intent row stays in the outbox"
                ),
                DeltaWriter::Repair => tracing::warn!(
                    resource_type = key.resource_type,
                    id = key.id,
                    version_id = delta.version_id,
                    failed = failures.len(),
                    index = %stats,
                    "index batches not confirmed; repair on read keeps no intent, so apart from \
                     the batchlog's replay of a batch it holds, only a later search's repair, or \
                     the sweeper replaying an intent the original write kept, tries them again"
                ),
            }
            Err([
                WriteFailure::Permanent,
                WriteFailure::TriesExhausted,
                WriteFailure::InBatchlog,
            ]
            .into_iter()
            .find(|kind| failures.contains(kind))
            .expect("a failure of a known kind"))
        };
        IndexOutcome { result, stats }
    }

    /// Sends one packed batch of an index delta, whole units of it and pieces
    /// of units over the statement or byte limit (IW9 B, ADR-aacruzgon-0089),
    /// through [`CassandraSession::batch`](super::session::CassandraSession::batch)
    /// (IW13): one logged batch at `LOCAL_QUORUM`, or a plain write for a
    /// lone statement; either way the driver never re-sends it, so one try is
    /// one send (apart from a re-prepare inside the driver, see
    /// [`StatementCounts`](super::StatementCounts)). Up to `tries` tries,
    /// 10 ms then 20 ms apart (IW16), each failure read by
    /// [`classify_failure`] (IW15):
    ///
    /// - `WriteTimeout`/`BATCH`: the batchlog holds the batch and replays it,
    ///   so no other try: [`WriteFailure::InBatchlog`];
    /// - `Invalid`: no try can succeed: [`WriteFailure::Permanent`];
    /// - anything else: another try, then [`WriteFailure::TriesExhausted`].
    ///   Every statement carries a fixed `USING TIMESTAMP`, so a batch
    ///   applied twice writes the same cells.
    ///
    /// `ends_at` is the index phase's absolute deadline. It is checked before
    /// each try, the first included: once it has passed, nothing is sent and
    /// the result is [`WriteFailure::TriesExhausted`]. The caller's
    /// `tokio::time::timeout` still bounds a try already in flight, but it
    /// polls its future before its timer, so on its own it would let a
    /// stalled writer start one more try after the deadline.
    ///
    /// A refusal is logged at `refusal`'s level ([`RefusalLog`]), and a
    /// batch in the batchlog with `writer`'s text: repair keeps no intent.
    async fn send_index_batch(
        &self,
        statements: &[IndexStatement],
        tries: u32,
        ends_at: tokio::time::Instant,
        refusal: RefusalLog,
        writer: DeltaWriter,
    ) -> Result<(), WriteFailure> {
        for attempt in 1..=tries {
            if tokio::time::Instant::now() >= ends_at {
                return Err(WriteFailure::TriesExhausted);
            }
            let Err(error) = self.session.batch(statements.to_vec()).await else {
                return Ok(());
            };
            match classify_failure(&error) {
                BatchFailure::InBatchlog => {
                    match writer {
                        DeltaWriter::Request | DeltaWriter::Sweeper => tracing::warn!(
                            attempt,
                            statements = statements.len(),
                            error = ?error,
                            "index batch timed out after the batchlog was written; the batchlog \
                             replays it, and the intent stays for the sweeper"
                        ),
                        DeltaWriter::Repair => tracing::warn!(
                            attempt,
                            statements = statements.len(),
                            error = ?error,
                            "index batch timed out after the batchlog was written; the batchlog \
                             replays it, and repair on read keeps no intent for it"
                        ),
                    }
                    return Err(WriteFailure::InBatchlog);
                }
                BatchFailure::Refused => {
                    log_refusal!(
                        refusal,
                        attempt,
                        statements = statements.len(),
                        error = ?error,
                        "index batch refused as invalid; not retried"
                    );
                    return Err(WriteFailure::Permanent);
                }
                BatchFailure::Retry => {
                    tracing::warn!(
                        attempt,
                        statements = statements.len(),
                        error = ?error,
                        "index batch failed"
                    );
                    if attempt < tries {
                        tokio::time::sleep(retry_pause(attempt)).await;
                    }
                }
            }
        }
        Err(WriteFailure::TriesExhausted)
    }

    /// A plain, idempotent write with a fixed timestamp, tried up to `tries`
    /// times, 10 ms then 20 ms apart. An `Invalid` refusal is not retried:
    /// the node refuses the same statement every time (IW17, RW9). It is
    /// logged at `refusal`'s level ([`RefusalLog`]).
    async fn write_with_retries(
        &self,
        cql: &str,
        values: Vec<Value>,
        what: &str,
        tries: u32,
        refusal: RefusalLog,
    ) -> Result<(), WriteFailure> {
        for attempt in 1..=tries {
            match self
                .session
                .execute(cql, values.clone(), StatementKind::Write)
                .await
            {
                Ok(_) => return Ok(()),
                Err(error) if is_invalid(&error) => {
                    log_refusal!(
                        refusal,
                        attempt,
                        what,
                        error = ?error,
                        "post-CAS write refused as invalid; not retried"
                    );
                    return Err(WriteFailure::Permanent);
                }
                Err(error) => {
                    tracing::warn!(attempt, what, error = ?error, "post-CAS write failed");
                    if attempt < tries {
                        tokio::time::sleep(retry_pause(attempt)).await;
                    }
                }
            }
        }
        Err(WriteFailure::TriesExhausted)
    }

    /// `ResourceStorage::create` (walkthrough 3.2): C1 through the engine.
    pub(super) async fn create_resource(
        &self,
        tenant: &TenantContext,
        resource_type: &str,
        resource: Json,
        fhir_version: FhirVersion,
    ) -> StorageResult<StoredResource> {
        // Step 1.
        tenant.check_permission(Operation::Create, resource_type)?;

        let id = match resource.get("id").and_then(Json::as_str) {
            Some(id) => {
                check_id(id)?;
                id.to_string()
            }
            None => crate::types::new_resource_id(),
        };
        let (resource, data) = normalized_body("create", resource_type, &id, resource)?;
        let tenant_id = tenant.tenant_id().as_str();
        let key = RowKey {
            tenant_id,
            resource_type,
            id: &id,
        };
        let keys = self.index_keys_of(tenant_id, resource_type, &resource);
        let plan = CasPlan::create(resource, data, fhir_version, keys);

        let mut request = self.cas_request("create", key);
        let outcome = match self.run_cas(&mut request, plan).await {
            Ok(CasOutcome::Applied(applied)) => Ok(applied),
            Ok(CasOutcome::Missed(miss)) => Err(miss.into_error(resource_type, &id, 0)),
            Err(error) => Err(error),
        };
        // An undecided SearchParameter create: the overlay follows the row
        // (ADR-aacruzgon-0068).
        self.settle_overlay_after_unknown(&request, &outcome).await;
        let applied = outcome?;

        let resource = applied.plan.body().cloned().unwrap_or(Json::Null);
        if resource_type == "SearchParameter" {
            self.note_stored_search_parameter(tenant_id, &resource, applied.last_updated);
        }
        Ok(StoredResource::from_storage(
            resource_type,
            &id,
            "1",
            tenant.tenant_id().clone(),
            resource,
            applied.last_updated,
            applied.last_updated,
            None,
            fhir_version,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::search::{ExtractedValue, IndexValue};
    use crate::types::SearchParamType;
    use cdrs_tokio::consistency::Consistency;
    use cdrs_tokio::frame::Version;
    use cdrs_tokio::frame::message_error::{
        CasWriteUnknownError, ErrorBody, FailureInfo, UnavailableError, WriteFailureError,
        WriteTimeoutError, WriteType,
    };
    use cdrs_tokio::frame::message_result::{
        BodyResResultRows, ColSpec, ColType, ColTypeOption, RowsMetadata, RowsMetadataFlags,
    };
    use cdrs_tokio::types::CBytes;

    /// ADR-aacruzgon-0098: a fresh intent once the time held since the stamp plus HFS's deadline
    /// reaches the grace, never before; at the defaults (10 s, 30 s) that is 20 s held.
    #[test]
    fn a_cas_that_could_end_past_the_grace_needs_a_fresh_intent() {
        let (timeout, grace) = (Duration::from_secs(10), Duration::from_secs(30));
        assert!(!cas_may_outlive_grace(Duration::ZERO, timeout, grace));
        assert!(!cas_may_outlive_grace(
            Duration::from_millis(19_999),
            timeout,
            grace
        ));
        assert!(cas_may_outlive_grace(
            Duration::from_secs(20),
            timeout,
            grace
        ));
        assert!(cas_may_outlive_grace(
            Duration::from_secs(45),
            timeout,
            grace
        ));
        assert!(cas_may_outlive_grace(Duration::MAX, timeout, grace));
        // SW4's least grace, twice the deadline: a fresh intent that took up to one deadline to
        // write leaves its CAS in time, so the loop in `run_cas` ends.
        let least = Duration::from_secs(20);
        assert!(!cas_may_outlive_grace(
            Duration::from_millis(9_999),
            timeout,
            least
        ));
    }

    /// ADR-aacruzgon-0098 (the audit of #123, F2): the time held is the larger of the two clocks, so
    /// a suspended host, whose wall clock moved on while `Instant` did not, still writes a fresh
    /// intent; a wall clock stepped back counts as 0 and leaves the monotonic time.
    #[test]
    fn the_time_held_counts_a_suspend_the_monotonic_clock_misses() {
        let (timeout, grace) = (Duration::from_secs(10), Duration::from_secs(30));
        let held = held_since(Duration::from_millis(5), chrono::Duration::seconds(25));
        assert_eq!(held, Duration::from_secs(25));
        assert!(cas_may_outlive_grace(held, timeout, grace));
        // Without the wall clock, the 5 ms the monotonic clock saw would not.
        assert!(!cas_may_outlive_grace(
            Duration::from_millis(5),
            timeout,
            grace
        ));
        assert_eq!(
            held_since(Duration::from_secs(21), chrono::Duration::seconds(-3600)),
            Duration::from_secs(21)
        );
        assert_eq!(
            held_since(
                Duration::from_secs(3),
                chrono::Duration::milliseconds(2_500)
            ),
            Duration::from_secs(3)
        );
        assert_eq!(
            held_since(Duration::ZERO, chrono::Duration::MIN),
            Duration::ZERO
        );
    }

    /// ADR-aacruzgon-0098 (the re-audit of #123, R1-1): `Stamp::held` feeds the wall clock's age to
    /// `held_since`. A stamp whose wall time is 25 s back, as after a suspend, and whose monotonic
    /// time is now, is held at least 25 s and needs a fresh intent.
    #[test]
    fn a_stamp_held_by_the_wall_clock_alone_needs_a_fresh_intent() {
        let stamp = Stamp {
            monotonic: std::time::Instant::now(),
            wall: Utc::now() - chrono::Duration::seconds(25),
        };
        let held = stamp.held();
        assert!(held >= Duration::from_secs(25), "{held:?}");
        assert!(cas_may_outlive_grace(
            held,
            Duration::from_secs(10),
            Duration::from_secs(30)
        ));
        // A fresh stamp is held for next to nothing.
        assert!(Stamp::now().held() < Duration::from_secs(1));
    }

    fn server(ty: ErrorType) -> DriverError {
        DriverError::from(CdrsError::Server {
            body: ErrorBody::new("x", ty),
            addr: "127.0.0.1:9042".parse().unwrap(),
        })
    }

    fn write_timeout(write_type: WriteType) -> ErrorType {
        ErrorType::WriteTimeout(WriteTimeoutError::new(
            Consistency::LocalQuorum,
            0,
            1,
            write_type,
            None,
        ))
    }

    fn write_failure(write_type: WriteType) -> ErrorType {
        ErrorType::WriteFailure(WriteFailureError::new(
            Consistency::LocalQuorum,
            0,
            1,
            FailureInfo::NumFailures(1),
            write_type,
        ))
    }

    fn at(rfc3339: &str) -> DateTime<Utc> {
        DateTime::parse_from_rfc3339(rfc3339)
            .unwrap()
            .with_timezone(&Utc)
    }

    /// A one-row result with these columns, as the node would send it.
    fn row(columns: &[(&str, ColType, Option<Vec<u8>>)]) -> Row {
        let metadata = RowsMetadata::new(
            RowsMetadataFlags::empty(),
            columns.len() as i32,
            None,
            None,
            None,
            columns
                .iter()
                .map(|(name, ty, _)| {
                    ColSpec::new(
                        None,
                        *name,
                        ColTypeOption {
                            id: *ty,
                            value: None,
                        },
                    )
                })
                .collect(),
        );
        let content = columns
            .iter()
            .map(|(_, _, value)| value.clone().map_or_else(CBytes::new_null, CBytes::new))
            .collect();
        Row::from_body(BodyResResultRows::new(
            metadata,
            1,
            vec![content],
            Version::V5,
        ))
        .remove(0)
    }

    fn applied_false() -> (&'static str, ColType, Option<Vec<u8>>) {
        ("[applied]", ColType::Boolean, Some(vec![0]))
    }

    fn int(value: i32) -> Option<Vec<u8>> {
        Some(value.to_be_bytes().to_vec())
    }

    fn timestamp(millis: i64) -> Option<Vec<u8>> {
        Some(millis.to_be_bytes().to_vec())
    }

    fn previous(version_id: i32, deleted: bool) -> PreviousVersion {
        let keys = if deleted {
            Vec::new()
        } else {
            vec![IndexKey::ResourcesByType]
        };
        PreviousVersion {
            version_id,
            data: (!deleted).then(|| Arc::from(r#"{"resourceType":"Patient","id":"p"}"#)),
            last_updated: at("2026-11-06T10:00:00.123Z"),
            deleted_at: deleted.then(|| at("2026-11-06T10:00:00.123Z")),
            fhir_version: crate::backends::cassandra::test_support::test_fhir_version(),
            write_id: Some(Uuid::new_v4()),
            keys_blob: index_keys::encode(&keys),
            keys,
        }
    }

    fn body() -> (Json, String) {
        normalized_body(
            "test",
            "Patient",
            "p",
            serde_json::json!({"resourceType": "Patient"}),
        )
        .unwrap()
    }

    fn key() -> RowKey<'static> {
        RowKey {
            tenant_id: "acme",
            resource_type: "Patient",
            id: "p",
        }
    }

    fn every_plan() -> Vec<CasPlan> {
        let (json, data) = body();
        vec![
            CasPlan::create(
                json.clone(),
                data.clone(),
                crate::backends::cassandra::test_support::test_fhir_version(),
                vec![IndexKey::ResourcesByType],
            ),
            CasPlan::update(
                previous(3, false),
                json.clone(),
                data.clone(),
                vec![IndexKey::ResourcesByType],
            ),
            CasPlan::delete(previous(3, false)),
            CasPlan::revive(
                previous(3, true),
                json,
                data,
                vec![IndexKey::ResourcesByType],
            ),
        ]
    }

    #[test]
    fn cas_failures_are_classified_as_the_design_says() {
        let unknown = |error, expect_timeout: bool| match classify_cas_failure(error) {
            CasFailure::Unknown { timed_out, .. } => assert_eq!(timed_out, expect_timeout),
            other => panic!("expected unknown, got {other:?}"),
        };
        unknown(server(write_timeout(WriteType::Cas)), true);
        unknown(
            server(ErrorType::WriteFailure(WriteFailureError::new(
                Consistency::LocalQuorum,
                0,
                1,
                FailureInfo::NumFailures(1),
                WriteType::Cas,
            ))),
            false,
        );
        unknown(
            DriverError::from(CdrsError::General(
                "Connection closed while waiting for response!".to_string(),
            )),
            true,
        );
        unknown(
            DriverError::from(CdrsError::Io(std::io::Error::other("reset"))),
            true,
        );
        unknown(
            server(ErrorType::CasWriteUnknown(CasWriteUnknownError::new(
                Consistency::LocalSerial,
                0,
                1,
            ))),
            true,
        );
        unknown(
            server(crate::backends::cassandra::errors::tests::undecoded_error_type()),
            false,
        );
        unknown(
            DriverError::from(CdrsError::General(
                "Transport processing task panicked!".to_string(),
            )),
            true,
        );
        unknown(
            DriverError::Deadline {
                after: Duration::from_secs(10),
                sent: true,
            },
            true,
        );

        // Confirmed by the serial read, never taken on trust.
        unknown(server(write_timeout(WriteType::Simple)), true);
        // Can be raised after the proposal was accepted.
        unknown(server(ErrorType::Server), false);
        unknown(server(ErrorType::Overloaded), false);
        // Paxos v2 raises only write-type errors for a CAS (`Paxos.java:551-567`),
        // and a read timeout comes only from the v1 path; but none of these
        // proves the CAS was not executed, and taking one as "not applied"
        // would skip the serial read for a write that may have applied.
        unknown(
            server(ErrorType::ReadTimeout(
                cdrs_tokio::frame::message_error::ReadTimeoutError::new(
                    Consistency::LocalSerial,
                    0,
                    1,
                    false,
                ),
            )),
            true,
        );
        unknown(
            server(ErrorType::ReadFailure(
                cdrs_tokio::frame::message_error::ReadFailureError::new(
                    Consistency::LocalSerial,
                    0,
                    1,
                    FailureInfo::NumFailures(1),
                    false,
                ),
            )),
            false,
        );
        unknown(server(ErrorType::Truncate), false);
        unknown(server(ErrorType::CdcWriteFailure), false);
        for not_sent in [
            DriverError::Deadline {
                after: Duration::from_secs(10),
                sent: false,
            },
            DriverError::from(CdrsError::Timeout("connect".to_string())),
            DriverError::from(CdrsError::InvalidProtocol(
                "127.0.0.1:9042".parse().unwrap(),
            )),
            DriverError::from(CdrsError::General(NO_NODE_IN_PLAN.to_string())),
            server(ErrorType::Unavailable(UnavailableError::new(
                Consistency::LocalSerial,
                1,
                0,
            ))),
            DriverError::from(CdrsError::General(
                "No active connections to: 127.0.0.1:9042".to_string(),
            )),
            server(ErrorType::IsBootstrapping),
            server(ErrorType::Invalid),
            server(ErrorType::Syntax),
            server(ErrorType::Unauthorized),
            server(ErrorType::Config),
            server(ErrorType::Authentication),
            server(ErrorType::Protocol),
            server(ErrorType::Unprepared(
                cdrs_tokio::frame::message_error::UnpreparedError::new(
                    cdrs_tokio::types::CBytesShort::new(vec![1]),
                ),
            )),
        ] {
            assert!(
                matches!(classify_cas_failure(not_sent), CasFailure::NotApplied(_)),
                "should be not applied"
            );
        }
    }

    /// The two `General` errors `cdrs-tokio` 10.0.0 sends to every request
    /// pending on a connection, some of them already on the wire
    /// (`transport.rs:531-537`, `:684`, `:769`, `:925-931`).
    #[test]
    fn a_failed_write_channel_and_an_unmatched_stream_are_unknown() {
        for message in ["Write channel failure!", "Unmatched stream id: 17"] {
            match classify_cas_failure(DriverError::from(CdrsError::General(message.to_string()))) {
                CasFailure::Unknown { timed_out, .. } => assert!(timed_out, "{message}"),
                other => panic!("{message}: expected unknown, got {other:?}"),
            }
        }
    }

    /// D3 sub-decision 4: the serial read's own error goes through the plain
    /// table, so a `WriteTimeout`/CAS there (Paxos v2's read can raise it) is
    /// the read timing out, 504, and a failure is 503; neither is an unknown
    /// write that would re-run the attempt.
    #[test]
    fn a_serial_read_error_is_mapped_as_a_read_never_as_a_cas() {
        assert!(matches!(
            map_driver_error(&server(write_timeout(WriteType::Cas)), "serial read"),
            BackendError::Timeout { .. }
        ));
        assert!(matches!(
            map_driver_error(
                &server(ErrorType::ReadFailure(
                    cdrs_tokio::frame::message_error::ReadFailureError::new(
                        Consistency::LocalSerial,
                        0,
                        1,
                        FailureInfo::NumFailures(1),
                        false,
                    )
                )),
                "serial read"
            ),
            BackendError::Unavailable { .. }
        ));
    }

    /// What every 503 for a write that may have applied says
    /// (ADR-aacruzgon-0077), and the plain table's 503s never do.
    const MAY_HAVE_BEEN_STORED: &str = "may have been stored";

    /// A 503's variant and the message the client gets; any other error
    /// panics, naming `what`.
    fn the_503(error: StorageError, what: &str) -> (&'static str, String) {
        match error {
            StorageError::Backend(BackendError::Unavailable { message, .. }) => {
                ("Unavailable", message)
            }
            StorageError::Backend(BackendError::ConnectionFailed { message, .. }) => {
                ("ConnectionFailed", message)
            }
            other => panic!("{what}: expected a 503, got {other:?}"),
        }
    }

    /// The errors the plain table already answers with 503, each with its
    /// variant there: an unavailable node, replica failures, an overloaded
    /// node, and a lost connection.
    fn plain_503s() -> Vec<(DriverError, &'static str)> {
        vec![
            (
                server(ErrorType::Unavailable(UnavailableError::new(
                    Consistency::LocalSerial,
                    2,
                    1,
                ))),
                "Unavailable",
            ),
            (server(write_failure(WriteType::Cas)), "Unavailable"),
            (
                server(ErrorType::ReadFailure(
                    cdrs_tokio::frame::message_error::ReadFailureError::new(
                        Consistency::LocalSerial,
                        0,
                        1,
                        FailureInfo::NumFailures(1),
                        false,
                    ),
                )),
                "Unavailable",
            ),
            (server(ErrorType::Overloaded), "Unavailable"),
            (
                DriverError::from(CdrsError::Io(std::io::Error::new(
                    std::io::ErrorKind::ConnectionReset,
                    "10.1.2.3:9042 reset",
                ))),
                "ConnectionFailed",
            ),
            (
                DriverError::from(CdrsError::General(
                    "Connection closed while waiting for response!".to_string(),
                )),
                "ConnectionFailed",
            ),
        ]
    }

    /// ADR-aacruzgon-0077 (#77): the plain table's 503 keeps its own text
    /// on a statement that cannot have stored the write, and R2's and R3's
    /// keep the variant (so the status and `Retry-After`) but say that the
    /// write may have been stored.
    #[test]
    fn a_genuine_503_on_r2_or_r3_says_the_write_may_have_been_stored() {
        for (error, variant) in plain_503s() {
            let (plain, message) = the_503(
                StorageError::Backend(map_driver_error(&error, "intent row")),
                "plain table",
            );
            assert_eq!(plain, variant, "{error:?}");
            assert!(
                message == "Cassandra cannot serve the request right now"
                    || message == "no Cassandra node could be reached",
                "the plain table's own text: {message}"
            );
            for operation in ["serial read", "version read"] {
                let (kept, message) = the_503(map_lookup_error(&error, operation), operation);
                assert_eq!(kept, variant, "{operation}: {error:?}");
                assert!(
                    message.contains(MAY_HAVE_BEEN_STORED) && message.contains(operation),
                    "{operation}: {error:?} gave {message}"
                );
                for host in ["127.0.0.1", "10.1.2.3"] {
                    assert!(!message.contains(host), "{message}");
                }
            }
        }
    }

    /// ADR-aacruzgon-0055: after an unknown outcome, R2's and R3's own
    /// errors are 504 for a timeout and 503 for everything else; what the
    /// plain table makes 500 (`Server`, `Invalid`, an unmatched stream id, a
    /// decode error) is 503, since the write may have applied.
    #[test]
    fn an_r2_or_r3_error_is_504_for_a_timeout_and_503_otherwise() {
        let read_timeout =
            ErrorType::ReadTimeout(cdrs_tokio::frame::message_error::ReadTimeoutError::new(
                Consistency::LocalSerial,
                0,
                1,
                false,
            ));
        let timeouts = [
            server(write_timeout(WriteType::Cas)),
            server(read_timeout),
            DriverError::Deadline {
                after: Duration::from_millis(12_000),
                sent: true,
            },
        ];
        let others = [
            server(ErrorType::Server),
            server(ErrorType::Invalid),
            server(ErrorType::Overloaded),
            DriverError::from(CdrsError::General("Unmatched stream id: 17".to_string())),
            DriverError::from(CdrsError::General(
                "Connection closed when writing data!".to_string(),
            )),
            DriverError::from(CdrsError::General("cannot decode column data".to_string())),
        ];
        for operation in ["serial read", "version read"] {
            for error in &timeouts {
                assert!(
                    matches!(
                        map_lookup_error(error, operation),
                        StorageError::Backend(BackendError::Timeout { .. })
                    ),
                    "{operation}: {error:?}"
                );
            }
            for error in &others {
                let (_, message) = the_503(map_lookup_error(error, operation), operation);
                assert!(!message.contains("127.0.0.1"), "{message}");
                assert!(message.contains(MAY_HAVE_BEEN_STORED), "{message}");
            }
        }
        // The plain table itself is unchanged: the same `Server` error on any
        // other statement is still 500.
        assert!(matches!(
            map_driver_error(&server(ErrorType::Server), "intent row"),
            BackendError::Internal { .. }
        ));
    }

    /// Every 503 that says the write may have been stored says it the same
    /// way, with "the write" (ADR-aacruzgon-0055's word): R2's and R3's,
    /// a later statement's and the undecidable outcome's (ADR-aacruzgon-0077).
    #[test]
    fn every_may_have_been_stored_503_says_the_write() {
        let unavailable = server(ErrorType::Unavailable(UnavailableError::new(
            Consistency::LocalSerial,
            2,
            1,
        )));
        let (_, r2) = the_503(map_lookup_error(&unavailable, "serial read"), "R2");
        for message in [r2.as_str(), MAY_HAVE_APPLIED_503, UNDECIDABLE_503] {
            assert!(
                message.starts_with("the write's outcome ")
                    && message.ends_with("; it may have been stored"),
                "{message}"
            );
            assert!(!message.contains("change"), "{message}");
        }
    }

    /// The 503 also says the write may have been stored, in one text that
    /// names no operation, since REST sends it to the client; the 504's
    /// message, which REST only logs, keeps the operation (ADR-aacruzgon-0077).
    #[test]
    fn undecidable_is_504_after_a_timeout_and_503_after_a_failure() {
        for operation in [
            "create",
            "update",
            "delete",
            "delete_versioned",
            "create_or_update",
        ] {
            match undecidable(true, operation) {
                StorageError::Backend(BackendError::Timeout { message, .. }) => {
                    assert!(message.starts_with(operation), "{message}")
                }
                other => panic!("{operation}: expected a 504, got {other:?}"),
            }
            let (variant, message) = the_503(undecidable(false, operation), operation);
            assert_eq!(variant, "Unavailable");
            assert_eq!(message, UNDECIDABLE_503, "{operation}");
            assert!(message.contains(MAY_HAVE_BEEN_STORED), "{message}");
            assert!(!message.contains(operation), "{operation}: {message}");
        }
    }

    #[test]
    fn intent_keys_follow_the_schema() {
        let at = at("2026-10-14T10:00:00.123Z");
        let key = IntentKey::new("acme", "p1", at);
        assert_eq!(key.bucket, "2026-10-14T10");
        assert!((0..16).contains(&key.shard));
        assert_eq!(key.shard, shard_of("acme", "p1"), "stable");
        assert_eq!(key.enqueued_at.get_version_num(), 1, "a timeuuid");
        let (seconds, nanos) = key
            .enqueued_at
            .get_timestamp()
            .expect("v1 has a timestamp")
            .to_unix();
        assert_eq!((seconds, nanos), (at.timestamp() as u64, 123_000_000));
        assert_ne!(
            IntentKey::new("acme", "p1", at).enqueued_at,
            key.enqueued_at,
            "same instant, different timeuuid"
        );
    }

    #[test]
    fn shards_spread_and_do_not_depend_on_concatenation() {
        let shards: std::collections::BTreeSet<i16> = (0..200)
            .map(|i| shard_of("acme", &format!("p{i}")))
            .collect();
        assert_eq!(shards.len(), 16);
        assert_ne!(shard_of("ab", "c"), shard_of("a", "bc"));
    }

    #[test]
    fn last_updated_is_whole_milliseconds_and_write_ts_is_derived() {
        let lu = now_millis();
        assert_eq!(lu.nanosecond() % 1_000_000, 0);
        assert_eq!(write_ts_of(lu), lu.timestamp_millis() * 1000);
    }

    /// `lu(N+1) = max(now_ms, lu(N) + 1 ms)` (ADR-aacruzgon-0016).
    #[test]
    fn the_next_last_updated_never_falls_behind_the_version_it_replaces() {
        let lu_n = at("2026-11-06T10:00:00.500Z");
        // A clock behind lu(N), as on another instance: 1 ms after lu(N).
        assert_eq!(
            next_last_updated(at("2026-11-06T09:59:59.000Z"), Some(lu_n)),
            at("2026-11-06T10:00:00.501Z")
        );
        // The same millisecond: still 1 ms later.
        assert_eq!(
            next_last_updated(at("2026-11-06T10:00:00.500900Z"), Some(lu_n)),
            at("2026-11-06T10:00:00.501Z")
        );
        // A clock ahead: now, truncated to the millisecond.
        assert_eq!(
            next_last_updated(at("2026-11-06T10:00:02.250777Z"), Some(lu_n)),
            at("2026-11-06T10:00:02.250Z")
        );
        // lu(1).
        assert_eq!(
            next_last_updated(at("2026-11-06T10:00:02.250777Z"), None),
            at("2026-11-06T10:00:02.250Z")
        );
    }

    #[test]
    fn ids_are_bounded() {
        assert!(check_id("p1").is_ok());
        assert!(check_id(&"a".repeat(64)).is_ok());
        for bad in ["", "a/b", "a b", "ä", &"a".repeat(65)] {
            assert!(check_id(bad).is_err(), "{bad:?}");
        }
    }

    /// ADR-aacruzgon-0053's value. The boundary test below computes its sizes from the
    /// constant, so it moves with a changed constant and cannot catch one.
    #[test]
    fn max_cas_payload_bytes_is_8_mib() {
        assert_eq!(MAX_CAS_PAYLOAD_BYTES, 8 * 1024 * 1024);
    }

    /// D14: what a CAS carries is bounded before anything is written.
    #[test]
    fn what_a_cas_carries_is_bounded_at_8_mib() {
        let keys = vec![IndexKey::ResourcesByType];
        let blob = index_keys::encode(&keys).len();
        let plan = |n: usize| {
            CasPlan::create(
                Json::Null,
                "x".repeat(n),
                crate::backends::cassandra::test_support::test_fhir_version(),
                keys.clone(),
            )
        };
        assert!(check_cas_size(&plan(MAX_CAS_PAYLOAD_BYTES - blob)).is_ok());
        assert!(matches!(
            check_cas_size(&plan(MAX_CAS_PAYLOAD_BYTES - blob + 1)),
            Err(StorageError::Validation(
                ValidationError::InvalidResource { .. }
            ))
        ));
        // A delete carries only its empty key set.
        assert!(check_cas_size(&CasPlan::delete(previous(1, false))).is_ok());
    }

    #[test]
    fn c1_binds_no_null_and_no_unset_value() {
        let plan = &every_plan()[0];
        let values = plan.cas_values(&key(), Uuid::new_v4(), now_millis());
        // Ten markers in C1; version_id and deleted_at are literals.
        assert_eq!(values.len(), 10);
        assert!(
            values.iter().all(|value| matches!(value, Value::Some(_))),
            "{values:?}"
        );
    }

    /// Every marker of C2 to C4 and of V1 and V2 is bound, to a value: no
    /// null (a tombstone) and no unset cell. The count matches the CQL's
    /// markers.
    #[test]
    fn every_cas_and_version_row_binds_every_marker_to_a_value() {
        for plan in every_plan() {
            let values = plan.cas_values(&key(), Uuid::new_v4(), now_millis());
            assert_eq!(
                values.len(),
                plan.kind().cql().matches('?').count(),
                "{:?}",
                plan.kind()
            );
            assert!(
                values.iter().all(|value| matches!(value, Value::Some(_))),
                "{:?}: {values:?}",
                plan.kind()
            );
            let (cql, values) = plan.new_version_row(&key(), Uuid::new_v4(), now_millis());
            assert_eq!(values.len(), cql.matches('?').count(), "{:?}", plan.kind());
            assert!(
                values.iter().all(|value| matches!(value, Value::Some(_))),
                "{:?}: {values:?}",
                plan.kind()
            );
        }
        let delete = CasPlan::delete(previous(3, false));
        assert_eq!(
            delete
                .new_version_row(&key(), Uuid::new_v4(), now_millis())
                .0,
            INSERT_DELETE_MARKER
        );
        assert_eq!((delete.expected_version(), delete.target_version()), (3, 4));
    }

    /// V3 rewrites row `N` one microsecond older than the original, from what
    /// R1 read, with its `write_id` (G40; D5). A marker is a V2 row, a
    /// content row a V1 row; neither binds a null.
    #[test]
    fn v3_rewrites_row_n_at_its_timestamp_minus_one() {
        for deleted in [false, true] {
            let previous = previous(3, deleted);
            let (cql, values) = previous_version_row(&key(), &previous);
            assert_eq!(
                cql,
                if deleted {
                    INSERT_DELETE_MARKER
                } else {
                    INSERT_VERSION
                }
            );
            assert_eq!(values.len(), cql.matches('?').count());
            let ts = write_ts_of(previous.last_updated);
            assert_eq!(
                values[values.len() - 1],
                Value::from(ts - 1),
                "USING TIMESTAMP"
            );
            assert_eq!(values[values.len() - 4], Value::from(ts), "write_ts column");
            assert_eq!(values[3], Value::from(3_i32), "row N");
            assert_eq!(
                values[values.len() - 3],
                Value::from(previous.write_id.unwrap())
            );
            assert!(
                values.iter().all(|value| matches!(value, Value::Some(_))),
                "{values:?}"
            );
        }
        // An unknown w(N) is left unset, never bound to null.
        let mut unknown = previous(3, false);
        unknown.write_id = None;
        let (_, values) = previous_version_row(&key(), &unknown);
        assert_eq!(values[values.len() - 3], Value::NotSet);
        assert!(!values.iter().any(|value| matches!(value, Value::Null)));
    }

    /// `index_delta` as the request calls it, `previous` all at one
    /// `last_updated` (`None` for a create), with the deletes and the
    /// inserts of every unit, in unit order.
    fn delta<'a>(
        previous: Option<(&'a [IndexKey], DateTime<Utc>)>,
        next: (&'a [IndexKey], DateTime<Utc>),
    ) -> (Vec<IndexRow<'a>>, Vec<IndexRow<'a>>) {
        let previous: Vec<IndexRow<'a>> = previous
            .map(|(keys, at)| keys.iter().map(|key| (key, at)).collect())
            .unwrap_or_default();
        let delta = index_delta(&previous, version_keys(next.0, next.1));
        let deletes = delta
            .units
            .iter()
            .flat_map(|unit| unit.deletes.iter().copied())
            .collect();
        let inserts = delta
            .units
            .iter()
            .flat_map(|unit| unit.inserts.iter().copied())
            .collect();
        (deletes, inserts)
    }

    fn version_keys(keys: &[IndexKey], last_updated: DateTime<Utc>) -> VersionKeys<'_> {
        VersionKeys {
            version_id: 2,
            last_updated,
            fhir_version: crate::backends::cassandra::test_support::test_fhir_version()
                .as_mime_param(),
            keys,
        }
    }

    /// Step 5's delta: an update moves the `resources_by_type` row from
    /// `(lu(N), id)` to `(lu(N+1), id)`; a delete removes every key of
    /// `K(N)`; a create only inserts.
    #[test]
    fn the_key_delta_deletes_what_the_old_version_wrote_and_inserts_the_new_set() {
        let x1 = [IndexKey::ResourcesByType];
        let lu_n = at("2026-11-06T10:00:00.000Z");
        let lu_v = at("2026-11-06T10:00:00.001Z");
        let (deletes, inserts) = delta(Some((&x1, lu_n)), (&x1, lu_v));
        assert_eq!(deletes, vec![(&x1[0], lu_n)]);
        assert_eq!(inserts, vec![(&x1[0], lu_v)]);

        let (deletes, inserts) = delta(Some((&x1, lu_n)), (&[], lu_v));
        assert_eq!(deletes, vec![(&x1[0], lu_n)]);
        assert!(inserts.is_empty());

        let (deletes, inserts) = delta(None, (&x1, lu_v));
        assert!(deletes.is_empty());
        assert_eq!(inserts, vec![(&x1[0], lu_v)]);

        // A row both versions hold is not deleted: the set difference is
        // exact. Every `resources_by_type` row has its version's
        // `last_updated` in its key, so this takes the same `lu` twice; a
        // date key is the real case (`an_unchanged_date_key_is_insert_only`).
        let (deletes, _) = delta(Some((&x1, lu_v)), (&x1, lu_v));
        assert!(deletes.is_empty());
    }

    const IMPLICIT: &str = "urn:x-helios:implicit code system";
    const MRN: &str = "http://hospital.example/mrn";
    const B0: i64 = 325_987_200_000; // 1980-05-01T00:00:00Z
    const B1: i64 = 326_073_600_000; // 1980-05-02T00:00:00Z
    const B2: i64 = 326_160_000_000; // 1980-05-03T00:00:00Z

    fn gender(code: &str) -> IndexKey {
        IndexKey::TokenCode {
            param: "gender".to_string(),
            code: code.to_string(),
            system: IMPLICIT.to_string(),
        }
    }

    fn identifier_system(code: &str) -> IndexKey {
        IndexKey::TokenSystem {
            param: "identifier".to_string(),
            system: MRN.to_string(),
            code: code.to_string(),
        }
    }

    fn birthdate(start: i64, end: i64) -> [IndexKey; 2] {
        [
            IndexKey::Date {
                param: "birthdate".to_string(),
                start,
                end,
            },
            IndexKey::DateByEnd {
                param: "birthdate".to_string(),
                end,
                start,
            },
        ]
    }

    fn set<'a>(rows: &[IndexRow<'a>]) -> std::collections::BTreeSet<IndexRow<'a>> {
        rows.iter().copied().collect()
    }

    /// IW7, the date-key fix (SW14's test): a birth date both versions have
    /// is only re-inserted, never deleted at the timestamp it is inserted
    /// at, which would leave no row (Cassandra lets the delete win the tie).
    /// The token and `resources_by_type` rows carry `last_updated` in their
    /// key, so they move.
    #[test]
    fn an_unchanged_date_key_is_insert_only() {
        let lu1 = at("2026-11-16T10:00:00.000Z");
        let lu2 = at("2026-11-16T10:00:00.001Z");
        let [d, d_end] = birthdate(B0, B1);
        let keys = [IndexKey::ResourcesByType, gender("male"), d, d_end];
        let (deletes, inserts) = delta(Some((&keys, lu1)), (&keys, lu2));
        assert_eq!(
            set(&deletes),
            set(&[(&keys[0], lu1), (&keys[1], lu1)]),
            "the date rows are not deleted"
        );
        assert_eq!(
            set(&inserts),
            set(&[
                (&keys[0], lu2),
                (&keys[1], lu2),
                (&keys[2], lu2),
                (&keys[3], lu2),
            ]),
            "every row of K(N+1) is inserted, the date rows to re-tag them"
        );
    }

    /// RW9, repair's case: `previous` holds stale rows from several versions,
    /// each at its own `last_updated`. A token row at two old versions is two
    /// rows to delete; a date row at two old versions is one row, kept
    /// because the current version has it; a value the current version
    /// dropped is deleted; a row listed twice is deleted once.
    #[test]
    fn previous_rows_from_two_versions() {
        let lu1 = at("2026-11-16T10:00:00.000Z");
        let lu2 = at("2026-11-16T10:00:00.001Z");
        let lu3 = at("2026-11-16T10:00:00.002Z");
        let [d, _] = birthdate(B0, B1);
        let (x1, t, dropped) = (
            IndexKey::ResourcesByType,
            gender("male"),
            identifier_system("12345"),
        );
        let previous = [
            (&t, lu1),
            (&t, lu2),
            (&t, lu1),
            (&d, lu1),
            (&d, lu2),
            (&dropped, lu1),
            (&x1, lu2),
        ];
        // `t` is listed twice: its row is inserted once.
        let next = [x1.clone(), t.clone(), d.clone(), t.clone()];
        let delta = index_delta(&previous, version_keys(&next, lu3));
        let deletes: Vec<IndexRow<'_>> = delta
            .units
            .iter()
            .flat_map(|unit| unit.deletes.iter().copied())
            .collect();
        let inserts: Vec<IndexRow<'_>> = delta
            .units
            .iter()
            .flat_map(|unit| unit.inserts.iter().copied())
            .collect();
        assert_eq!(deletes.len(), 4, "{deletes:?}");
        assert_eq!(
            set(&deletes),
            set(&[(&t, lu1), (&t, lu2), (&dropped, lu1), (&x1, lu2)])
        );
        assert_eq!(
            inserts.len(),
            3,
            "a row listed twice is inserted once: {inserts:?}"
        );
        assert_eq!(set(&inserts), set(&[(&x1, lu3), (&t, lu3), (&d, lu3)]));
        // The token's unit: its two stale rows and its current one.
        let unit = delta
            .units
            .iter()
            .find(|unit| unit.inserts.contains(&(&next[1], lu3)))
            .unwrap();
        assert_eq!(unit.deletes, vec![(&t, lu1), (&t, lu2)]);
        assert_eq!(unit.inserts, vec![(&next[1], lu3)]);
    }

    /// IW9 B: a unit is every row of one partition, inserts and deletes
    /// together, so an update's `resources_by_type` pair is one unit (once
    /// its batch has reached a quorum an update alone never lets `count` see
    /// both rows; the cases where `count` is still off are in
    /// ADR-aacruzgon-0081, decision 2). A changed value is one unit when it only
    /// changes clustering columns (a token's code in `token_system_index`, a
    /// date's range) and two when it changes the partition key (a token's
    /// code in `token_code_index`). `date_index` and `date_index_by_end` are
    /// two tables, so two units.
    #[test]
    fn a_unit_is_every_row_of_one_partition() {
        let lu1 = at("2026-11-16T10:00:00.000Z");
        let lu2 = at("2026-11-16T10:00:00.001Z");
        let [d_old, d_end_old] = birthdate(B0, B1);
        let [d_new, d_end_new] = birthdate(B1, B2);
        let old = [
            IndexKey::ResourcesByType,
            gender("male"),
            identifier_system("111"),
            d_old,
            d_end_old,
        ];
        let new = [
            IndexKey::ResourcesByType,
            gender("female"),
            identifier_system("222"),
            d_new,
            d_end_new,
        ];
        let previous: Vec<IndexRow<'_>> = old.iter().map(|key| (key, lu1)).collect();
        let delta = index_delta(&previous, version_keys(&new, lu2));
        let units: Vec<(Vec<IndexRow<'_>>, Vec<IndexRow<'_>>)> = delta
            .units
            .iter()
            .map(|unit| (unit.inserts.clone(), unit.deletes.clone()))
            .collect();
        assert_eq!(
            units,
            vec![
                // resources_by_type: the pair.
                (vec![(&new[0], lu2)], vec![(&old[0], lu1)]),
                // token_code_index: the code is in the partition key.
                (vec![(&new[1], lu2)], vec![]),
                (vec![], vec![(&old[1], lu1)]),
                // token_system_index: the code is a clustering column.
                (vec![(&new[2], lu2)], vec![(&old[2], lu1)]),
                // date_index, then date_index_by_end: one partition each.
                (vec![(&new[3], lu2)], vec![(&old[3], lu1)]),
                (vec![(&new[4], lu2)], vec![(&old[4], lu1)]),
            ]
        );
    }

    /// A unit's statements: its inserts, then its deletes, every one at the
    /// one timestamp `ts`, the insert tagged with the delta's version.
    #[test]
    fn a_unit_sends_its_inserts_then_its_deletes_at_one_timestamp() {
        let lu1 = at("2026-11-16T10:00:00.000Z");
        let lu2 = at("2026-11-16T10:00:00.001Z");
        let x1 = [IndexKey::ResourcesByType];
        let previous = [(&x1[0], lu1)];
        let delta = index_delta(&previous, version_keys(&x1, lu2));
        assert_eq!(delta.units.len(), 1);
        let ts = write_ts_of(lu2);
        let statements = unit_statements(&key(), &delta, &delta.units[0], ts);
        let (insert, delete) = (&statements[0], &statements[1]);
        assert_eq!(statements.len(), 2);
        assert_eq!(insert.cql(), INSERT_RESOURCES_BY_TYPE.as_str());
        assert_eq!(delete.cql(), DELETE_RESOURCES_BY_TYPE.as_str());
        for statement in [insert, delete] {
            let (cql, values) = (statement.cql(), statement.values());
            assert_eq!(values.len(), cql.matches('?').count(), "{cql}");
            assert!(values.iter().all(|value| matches!(value, Value::Some(_))));
        }
        assert_eq!(insert.values()[2], Value::from(lu2), "the new row");
        assert_eq!(insert.values()[4], Value::from(2_i32), "tagged with V");
        assert_eq!(insert.values()[6], Value::from(ts), "USING TIMESTAMP");
        assert_eq!(delete.values()[0], Value::from(ts), "USING TIMESTAMP");
        assert_eq!(delete.values()[3], Value::from(lu1), "the old row");

        let t = [gender("male")];
        let delta = index_delta(&[], version_keys(&t, lu2));
        let statements = unit_statements(&key(), &delta, &delta.units[0], ts);
        assert_eq!(statements.len(), 1);
        assert_eq!(statements[0].cql(), INSERT_TOKEN_CODE.as_str());
        assert_eq!(statements[0].values()[6], Value::from(IMPLICIT), "system");
        assert_eq!(
            statements[0].values()[7],
            Value::from(2_i32),
            "tagged with V"
        );
        assert_eq!(
            statements[0].values()[8],
            Value::from(ts),
            "USING TIMESTAMP"
        );
    }

    /// Roadmap 5.1: every index statement of an update, insert or delete, carries
    /// a fixed `USING TIMESTAMP`, and it is `ts(N+1)`, the new version's
    /// `write_ts_of(last_updated)` (the module doc, step 5; the same `ts` the
    /// write path passes `write_index_delta`). A delete is not at the old row's
    /// timestamp: it is at the new version's, so it wins over the old insert.
    #[test]
    fn every_index_statement_of_an_update_carries_the_new_versions_write_ts() {
        let lu1 = at("2026-11-16T10:00:00.000Z");
        let lu2 = at("2026-11-16T10:00:00.007Z");
        let ts = write_ts_of(lu2);
        assert_ne!(ts, write_ts_of(lu1));
        let old = [IndexKey::ResourcesByType, gender("male"), gender("other")];
        let new = [IndexKey::ResourcesByType, gender("female"), gender("other")];
        let previous: Vec<IndexRow<'_>> = old.iter().map(|k| (k, lu1)).collect();
        let delta = index_delta(&previous, version_keys(&new, lu2));
        let packed = index_batches(&key(), &delta, ts);
        let statements: Vec<&IndexStatement> = packed.batches.iter().flatten().collect();
        let (mut inserts, mut deletes) = (0, 0);
        for statement in statements {
            let (cql, values) = (statement.cql(), statement.values());
            assert!(cql.contains("USING TIMESTAMP ?"), "{cql}");
            if cql.starts_with("INSERT") {
                inserts += 1;
                assert_eq!(values.last(), Some(&Value::from(ts)), "{cql}");
            } else {
                deletes += 1;
                assert_eq!(values.first(), Some(&Value::from(ts)), "{cql}");
            }
        }
        assert!(
            inserts >= 3 && deletes >= 2,
            "{inserts} inserts, {deletes} deletes"
        );
    }

    /// IW11 and IW14: a delta's units become packed batches, whole units of
    /// them, with what they hold counted.
    #[test]
    fn a_delta_is_packed_into_batches_of_whole_units() {
        let lu1 = at("2026-11-16T10:00:00.000Z");
        let lu2 = at("2026-11-16T10:00:00.001Z");
        let ts = write_ts_of(lu2);
        let empty = index_batches(&key(), &index_delta(&[], version_keys(&[], lu2)), ts);
        assert!(empty.batches.is_empty());
        assert_eq!(empty.stats, IndexWriteStats::default());

        let next = [IndexKey::ResourcesByType, gender("female")];
        let previous = [(&next[0], lu1)];
        let delta = index_delta(&previous, version_keys(&next, lu2));
        assert_eq!(delta.units.len(), 2, "resources_by_type, and the token");
        let packed = index_batches(&key(), &delta, ts);
        assert_eq!(packed.batches.len(), 1);
        let batch = &packed.batches[0];
        assert_eq!(
            batch.iter().map(IndexStatement::cql).collect::<Vec<_>>(),
            vec![
                INSERT_RESOURCES_BY_TYPE.as_str(),
                DELETE_RESOURCES_BY_TYPE.as_str(),
                INSERT_TOKEN_CODE.as_str(),
            ],
            "the units whole in partition order, each insert first"
        );
        let stats = packed.stats;
        assert_eq!(
            (stats.rows_inserted, stats.rows_deleted, stats.batches),
            (2, 1, 1)
        );
        assert_eq!(stats.largest_batch_bytes, wire_bytes(batch) as u64);
    }

    /// IW11: a unit is every row of one partition and is never split for
    /// its bytes, even when it alone is over the byte limit: it goes as one
    /// batch. (Only a unit over the statement limit is split, see
    /// `a_unit_over_the_statement_limit_is_split_and_the_type_unit_never_is`.)
    #[test]
    fn an_oversized_unit_is_sent_as_one_batch() {
        let lu1 = at("2026-11-16T10:00:00.000Z");
        let lu2 = at("2026-11-16T10:00:00.001Z");
        let ts = write_ts_of(lu2);
        let tenant = format!("test-{}", "x".repeat(3_000));
        let big = RowKey {
            tenant_id: &tenant,
            resource_type: "Patient",
            id: "p",
        };
        let next = [IndexKey::ResourcesByType];
        let previous = [(&next[0], lu1)];
        let delta = index_delta(&previous, version_keys(&next, lu2));
        assert_eq!(
            delta.units.len(),
            1,
            "one partition, an insert and a delete"
        );
        let packed = index_batches(&big, &delta, ts);
        assert_eq!(packed.batches.len(), 1, "the unit is not split");
        let batch = &packed.batches[0];
        assert!(wire_bytes(batch) > MAX_BATCH_BYTES, "over the limit");
        assert_eq!(
            batch.iter().map(IndexStatement::cql).collect::<Vec<_>>(),
            vec![
                INSERT_RESOURCES_BY_TYPE.as_str(),
                DELETE_RESOURCES_BY_TYPE.as_str()
            ]
        );
    }

    /// IW11: a unit of more than `MAX_BATCH_STATEMENTS` statements is split
    /// into consecutive pieces, in statement order; the `resources_by_type`
    /// unit, which holds one or two statements per resource, is never split.
    /// Pure: nothing reaches a node.
    #[test]
    fn a_unit_over_the_statement_limit_is_split_and_the_type_unit_never_is() {
        let lu = at("2026-11-16T10:00:00.000Z");
        let ts = write_ts_of(lu);
        let mut next = vec![IndexKey::ResourcesByType];
        next.extend((0..70_000).map(|i| IndexKey::TokenSystem {
            param: "identifier".to_string(),
            system: "s".to_string(),
            code: i.to_string(),
        }));
        let delta = index_delta(&[], version_keys(&next, lu));
        assert_eq!(delta.units.len(), 2, "the type unit, and one token unit");
        let packed = index_batches(&key(), &delta, ts);
        let sizes: Vec<usize> = packed.batches.iter().map(Vec::len).collect();
        assert!(
            sizes.iter().all(|&n| n <= MAX_BATCH_STATEMENTS),
            "{sizes:?}"
        );
        assert_eq!(sizes.iter().sum::<usize>(), 70_001);
        let type_batches = packed
            .batches
            .iter()
            .filter(|batch| {
                batch
                    .iter()
                    .any(|s| s.cql() == INSERT_RESOURCES_BY_TYPE.as_str())
            })
            .count();
        assert_eq!(type_batches, 1, "the type key's insert is in one batch");
        let stats = packed.stats;
        assert_eq!(stats.rows_inserted, 70_001);
        assert_eq!(stats.rows_deleted, 0);
        assert_eq!(stats.batches as usize, packed.batches.len());

        // Pieces keep the statement order, and a delete lands in the piece
        // it falls in: 65,535 inserts, then the rest of them and a delete.
        let previous_key = IndexKey::TokenSystem {
            param: "identifier".to_string(),
            system: "s".to_string(),
            code: "old".to_string(),
        };
        let lu0 = at("2026-11-15T10:00:00.000Z");
        let delta = index_delta(&[(&previous_key, lu0)], version_keys(&next[1..], lu));
        let packed = index_batches(&key(), &delta, ts);
        assert_eq!(packed.batches.len(), 2);
        assert_eq!(packed.batches[1].len(), 70_001 - MAX_BATCH_STATEMENTS);
        assert_eq!(
            packed.batches[1].last().map(IndexStatement::cql),
            Some(DELETE_TOKEN_SYSTEM.as_str()),
            "the delete is the unit's last statement"
        );
        assert_eq!(
            (packed.stats.rows_inserted, packed.stats.rows_deleted),
            (70_000, 1)
        );
    }

    /// Every row kind has an insert and a delete, each with the statement's
    /// own bind order (walkthrough section 2, "Index rows"), every value set,
    /// and a date row binds no `last_updated` (IW7).
    #[test]
    fn every_row_kind_has_its_insert_and_delete() {
        let lu1 = at("2026-11-16T10:00:00.000Z");
        let lu2 = at("2026-11-16T10:00:00.001Z");
        let ts = write_ts_of(lu2);
        let s = |text: &str| Value::from(text);
        let tenant_row = || [s("acme"), s("Patient")];
        let fhir = Value::from(
            crate::backends::cassandra::test_support::test_fhir_version().as_mime_param(),
        );
        /// A key, its insert and delete statements, and their bound values.
        type Case = (IndexKey, IndexCql, IndexCql, Vec<Value>, Vec<Value>);
        let cases: Vec<Case> = vec![
            (
                IndexKey::ResourcesByType,
                INSERT_RESOURCES_BY_TYPE,
                DELETE_RESOURCES_BY_TYPE,
                [
                    &tenant_row()[..],
                    &[
                        Value::from(lu2),
                        s("p"),
                        Value::from(2_i32),
                        fhir,
                        Value::from(ts),
                    ],
                ]
                .concat(),
                [
                    &[Value::from(ts)][..],
                    &tenant_row()[..],
                    &[Value::from(lu1), s("p")],
                ]
                .concat(),
            ),
            (
                IndexKey::TokenCode {
                    param: "gender".into(),
                    code: "male".into(),
                    system: "sys".into(),
                },
                INSERT_TOKEN_CODE,
                DELETE_TOKEN_CODE,
                [
                    &tenant_row()[..],
                    &[
                        s("gender"),
                        s("male"),
                        Value::from(lu2),
                        s("p"),
                        s("sys"),
                        Value::from(2_i32),
                        Value::from(ts),
                    ],
                ]
                .concat(),
                [
                    &[Value::from(ts)][..],
                    &tenant_row()[..],
                    &[s("gender"), s("male"), Value::from(lu1), s("p"), s("sys")],
                ]
                .concat(),
            ),
            (
                IndexKey::TokenSystemCode {
                    param: "identifier".into(),
                    system: "sys".into(),
                    code: "c1".into(),
                },
                INSERT_TOKEN_SYSTEM_CODE,
                DELETE_TOKEN_SYSTEM_CODE,
                [
                    &tenant_row()[..],
                    &[
                        s("identifier"),
                        s("sys"),
                        s("c1"),
                        Value::from(lu2),
                        s("p"),
                        Value::from(2_i32),
                        Value::from(ts),
                    ],
                ]
                .concat(),
                [
                    &[Value::from(ts)][..],
                    &tenant_row()[..],
                    &[s("identifier"), s("sys"), s("c1"), Value::from(lu1), s("p")],
                ]
                .concat(),
            ),
            (
                IndexKey::TokenSystem {
                    param: "identifier".into(),
                    system: "sys".into(),
                    code: "c1".into(),
                },
                INSERT_TOKEN_SYSTEM,
                DELETE_TOKEN_SYSTEM,
                [
                    &tenant_row()[..],
                    &[
                        s("identifier"),
                        s("sys"),
                        Value::from(lu2),
                        s("p"),
                        s("c1"),
                        Value::from(2_i32),
                        Value::from(ts),
                    ],
                ]
                .concat(),
                [
                    &[Value::from(ts)][..],
                    &tenant_row()[..],
                    &[s("identifier"), s("sys"), Value::from(lu1), s("p"), s("c1")],
                ]
                .concat(),
            ),
            (
                IndexKey::Date {
                    param: "birthdate".into(),
                    start: B0,
                    end: B1,
                },
                INSERT_DATE,
                DELETE_DATE,
                [
                    &tenant_row()[..],
                    &[
                        s("birthdate"),
                        Value::from(B0),
                        s("p"),
                        Value::from(B1),
                        Value::from(2_i32),
                        Value::from(ts),
                    ],
                ]
                .concat(),
                [
                    &[Value::from(ts)][..],
                    &tenant_row()[..],
                    &[s("birthdate"), Value::from(B0), s("p"), Value::from(B1)],
                ]
                .concat(),
            ),
            (
                IndexKey::DateByEnd {
                    param: "birthdate".into(),
                    end: B1,
                    start: B0,
                },
                INSERT_DATE_BY_END,
                DELETE_DATE_BY_END,
                [
                    &tenant_row()[..],
                    &[
                        s("birthdate"),
                        Value::from(B1),
                        s("p"),
                        Value::from(B0),
                        Value::from(2_i32),
                        Value::from(ts),
                    ],
                ]
                .concat(),
                [
                    &[Value::from(ts)][..],
                    &tenant_row()[..],
                    &[s("birthdate"), Value::from(B1), s("p"), Value::from(B0)],
                ]
                .concat(),
            ),
            (
                IndexKey::Uri {
                    param: "_profile".into(),
                    uri: "http://example.org/profile".into(),
                },
                INSERT_URI,
                DELETE_URI,
                [
                    &tenant_row()[..],
                    &[
                        s("_profile"),
                        s("http://example.org/profile"),
                        Value::from(lu2),
                        s("p"),
                        Value::from(2_i32),
                        Value::from(ts),
                    ],
                ]
                .concat(),
                [
                    &[Value::from(ts)][..],
                    &tenant_row()[..],
                    &[
                        s("_profile"),
                        s("http://example.org/profile"),
                        Value::from(lu1),
                        s("p"),
                    ],
                ]
                .concat(),
            ),
        ];
        for (index_key, insert_cql, delete_cql, insert_values, delete_values) in cases {
            let keys = [index_key.clone()];
            let previous = [(&keys[0], lu1)];
            // The insert alone (a create), then the delete alone (a delete),
            // so each statement is built from its own delta.
            let created = index_delta(&[], version_keys(&keys, lu2));
            let insert = unit_statements(&key(), &created, &created.units[0], ts);
            let deleted = index_delta(&previous, version_keys(&[], lu2));
            let delete = unit_statements(&key(), &deleted, &deleted.units[0], ts);
            assert_eq!((insert.len(), delete.len()), (1, 1), "{index_key:?}");
            for (statement, cql, values) in [
                (&insert[0], insert_cql, &insert_values),
                (&delete[0], delete_cql, &delete_values),
            ] {
                assert_eq!(statement.cql(), cql.as_str(), "{index_key:?}");
                assert_eq!(
                    statement.values().len(),
                    cql.as_str().matches('?').count(),
                    "{index_key:?}"
                );
                assert!(
                    statement
                        .values()
                        .iter()
                        .all(|value| matches!(value, Value::Some(_)))
                );
                assert_eq!(statement.values(), values.as_slice(), "{index_key:?}");
            }
            if matches!(
                index_key,
                IndexKey::Date { .. } | IndexKey::DateByEnd { .. }
            ) {
                assert!(
                    !insert[0].values().contains(&Value::from(lu2)),
                    "a date row binds no last_updated"
                );
            }
        }
    }

    /// The units of a delta in a packed result: each batch is a run of whole
    /// units (no unit split, every unit packed), and a batch of several units
    /// is within [`MAX_BATCH_BYTES`]. Returns the batches that are over it.
    fn assert_packs_whole_units(key: &RowKey<'_>, delta: &IndexDelta<'_>) -> Vec<usize> {
        let packed = index_batches(key, delta, 1);
        let mut units = delta
            .units
            .iter()
            .map(|unit| unit.inserts.len() + unit.deletes.len())
            .peekable();
        let mut over = Vec::new();
        for batch in &packed.batches {
            let (mut taken, mut whole) = (0, 0);
            while taken < batch.len() {
                taken += units.next().expect("a unit left for this batch");
                whole += 1;
            }
            assert_eq!(taken, batch.len(), "a unit was split across batches");
            if wire_bytes(batch) > MAX_BATCH_BYTES {
                assert_eq!(whole, 1, "only a lone unit may be over the bound");
                over.push(wire_bytes(batch));
            }
        }
        assert!(units.peek().is_none(), "a unit was not packed");
        over
    }

    /// The create, the same-content update and the delete of `keys`, each
    /// packed by [`assert_packs_whole_units`]; the number of batches over the
    /// bound in each.
    fn packs_create_update_and_delete(key: &RowKey<'_>, keys: &[IndexKey]) -> [Vec<usize>; 3] {
        let lu1 = at("2026-11-16T10:00:00.000Z");
        let lu2 = at("2026-11-16T10:00:00.001Z");
        let previous: Vec<IndexRow<'_>> = keys.iter().map(|k| (k, lu1)).collect();
        [
            assert_packs_whole_units(key, &index_delta(&[], version_keys(keys, lu2))),
            assert_packs_whole_units(key, &index_delta(&previous, version_keys(keys, lu2))),
            assert_packs_whole_units(key, &index_delta(&previous, version_keys(&[], lu2))),
        ]
    }

    /// ADR-aacruzgon-0089: a unit under the statement limit but over
    /// `MAX_PIECE_BYTES` of statements is cut by bytes into pieces of whole
    /// rows, each as long as the budget allows, in statement order; the
    /// `resources_by_type` unit is never split. Pure: nothing reaches a node.
    #[test]
    fn a_unit_over_the_piece_bytes_is_split_by_bytes() {
        let lu = at("2026-11-16T10:00:00.000Z");
        let ts = write_ts_of(lu);
        let mut next = vec![IndexKey::ResourcesByType];
        next.extend((0..20_000).map(|i| IndexKey::TokenSystem {
            param: "identifier".to_string(),
            system: "s".to_string(),
            code: format!("{i:0>500}"),
        }));
        let delta = index_delta(&[], version_keys(&next, lu));
        assert_eq!(delta.units.len(), 2, "the type unit, and one token unit");
        let token_unit = delta
            .units
            .iter()
            .find(|unit| unit.inserts.len() == 20_000)
            .expect("the token unit");
        let whole = unit_statements(&key(), &delta, token_unit, ts);
        assert!(whole.len() < MAX_BATCH_STATEMENTS);
        assert!(wire_bytes(&whole) > MAX_PIECE_BYTES, "over the byte budget");

        let packed = index_batches(&key(), &delta, ts);
        let token_batches: Vec<&Vec<IndexStatement>> = packed
            .batches
            .iter()
            .filter(|batch| {
                batch
                    .iter()
                    .any(|s| s.cql() == INSERT_TOKEN_SYSTEM.as_str())
            })
            .collect();
        assert!(token_batches.len() >= 2, "cut by bytes");
        for batch in &token_batches {
            assert!(
                wire_bytes(batch) <= MAX_PIECE_BYTES,
                "{}",
                wire_bytes(batch)
            );
        }
        // Each full piece is as long as the budget allows: one more row would
        // pass it.
        let first = token_batches[0];
        let next_row = &token_batches[1][0];
        assert!(wire_bytes(first) + wire_bytes(std::slice::from_ref(next_row)) > MAX_PIECE_BYTES);
        // Whole rows, in the unit's order, none lost.
        let cut: Vec<&[Value]> = token_batches
            .iter()
            .flat_map(|batch| batch.iter())
            .filter(|s| s.cql() == INSERT_TOKEN_SYSTEM.as_str())
            .map(IndexStatement::values)
            .collect();
        let expected: Vec<&[Value]> = whole.iter().map(IndexStatement::values).collect();
        assert_eq!(cut, expected);
        let type_batches = packed
            .batches
            .iter()
            .filter(|batch| {
                batch
                    .iter()
                    .any(|s| s.cql() == INSERT_RESOURCES_BY_TYPE.as_str())
            })
            .count();
        assert_eq!(type_batches, 1, "the type key's insert is in one batch");
        assert_eq!(packed.stats.rows_inserted, 20_001);
    }

    /// IW11 (gate): the packer never splits a partition's rows for their
    /// bytes (none here is near the statement limit), and with the
    /// 1,024-byte mapping every batch of several units stays within the
    /// bound, in the worst case (a 64-byte tenant): six long identifiers, and
    /// one row whose param, system and code are each 1,024 bytes, which goes
    /// alone because its own delete and insert are over the bound.
    #[test]
    fn the_packer_never_splits_a_pair_and_stays_under_the_bound() {
        let tenant = format!("test-{}", "x".repeat(59));
        let key = RowKey {
            tenant_id: &tenant,
            resource_type: "Patient",
            id: "p",
        };
        let sys = "http://example.org/ids";
        let mut values: Vec<ExtractedValue> = (0..6)
            .map(|i| {
                ExtractedValue::new(
                    "identifier",
                    "http://hl7.org/fhir/SearchParameter/Patient-identifier",
                    SearchParamType::Token,
                    IndexValue::token(Some(sys.to_string()), format!("{i}{}", "v".repeat(999))),
                )
            })
            .collect();
        values.push(ExtractedValue::new(
            "birthdate",
            "http://hl7.org/fhir/SearchParameter/individual-birthdate",
            SearchParamType::Date,
            IndexValue::date("1980-05-01"),
        ));
        let keys = index_keys::index_keys_from(&values);
        // The six `token_system_index` rows share one partition (same param
        // and system), so that unit alone is over the bound and goes alone;
        // `assert_packs_whole_units` checks that no other batch is.
        let [create, update, delete] = packs_create_update_and_delete(&key, &keys);
        assert_eq!((create.len(), update.len(), delete.len()), (1, 1, 1));

        let widest = [
            IndexKey::ResourcesByType,
            IndexKey::TokenSystemCode {
                param: "p".repeat(1_024),
                system: "s".repeat(1_024),
                code: "c".repeat(1_024),
            },
        ];
        let [create, update, delete] = packs_create_update_and_delete(&key, &widest);
        assert!(create.is_empty(), "an insert alone fits");
        assert_eq!(update.len(), 1, "the delete and the insert of one row");
        assert_eq!(delete.len(), 0, "a delete alone fits");

        // Every fixture resource's create, same-content update and delete.
        for fixture in fixture_resources() {
            let extraction = fixture.extract();
            let [create, update, delete] = packs_create_update_and_delete(&key, &extraction.keys);
            assert!(
                create.is_empty() && update.is_empty() && delete.is_empty(),
                "{}: {create:?} {update:?} {delete:?}",
                fixture.name()
            );
        }
    }

    /// One resource of `tests/fixtures`, with its normalized body.
    struct Fixture {
        file: &'static str,
        resource_type: String,
        id: String,
        body: Json,
        data: String,
    }

    impl Fixture {
        fn name(&self) -> String {
            format!("{}/{}", self.file, self.id)
        }

        fn extract(&self) -> index_keys::Extraction {
            let extraction = index_keys::extract_index_keys(
                &crate::backends::cassandra::test_support::test_extractor(),
                &self.resource_type,
                &self.body,
            );
            assert!(extraction.failed_params.is_empty(), "{}", self.name());
            assert_eq!(extraction.failed_resource, None, "{}", self.name());
            extraction
        }
    }

    /// The 16 resources of `tests/fixtures/{patients,observations,organizations}.json`.
    fn fixture_resources() -> Vec<Fixture> {
        let mut all = Vec::new();
        for file in ["patients", "observations", "organizations"] {
            let path = format!("{}/tests/fixtures/{file}.json", env!("CARGO_MANIFEST_DIR"));
            let text = std::fs::read_to_string(&path).unwrap();
            let parsed: Json = serde_json::from_str(&text).unwrap();
            for resource in parsed[file].as_array().unwrap() {
                let resource_type = resource["resourceType"].as_str().unwrap().to_string();
                let id = resource["id"].as_str().unwrap().to_string();
                let (body, data) =
                    normalized_body("create", &resource_type, &id, resource.clone()).unwrap();
                all.push(Fixture {
                    file,
                    resource_type,
                    id,
                    body,
                    data,
                });
            }
        }
        assert_eq!(all.len(), 16);
        all
    }

    /// The texts a key holds, `param` included.
    fn key_texts(key: &IndexKey) -> Vec<&str> {
        match key {
            IndexKey::ResourcesByType => vec![],
            IndexKey::TokenCode {
                param,
                code,
                system,
            }
            | IndexKey::TokenSystemCode {
                param,
                system,
                code,
            }
            | IndexKey::TokenSystem {
                param,
                system,
                code,
            } => vec![param, code, system],
            IndexKey::Date { param, .. } | IndexKey::DateByEnd { param, .. } => vec![param],
            IndexKey::Uri { param, uri } => vec![param, uri],
        }
    }

    /// IW11 (gate, the size report): every fixture's batches, in the worst
    /// case (a 64-byte tenant), stay within the bound and none of their texts
    /// is hashed; prints the figures the report compares with the bench.
    #[test]
    fn largest_batch_and_index_keys_per_fixture() {
        let tenant = format!("test-{}", "x".repeat(59));
        let key = RowKey {
            tenant_id: &tenant,
            resource_type: "",
            id: "",
        };
        let lu1 = at("2026-11-16T10:00:00.000Z");
        let lu2 = at("2026-11-16T10:00:00.001Z");
        let (mut keys_max, mut blob_max, mut largest_all, mut hashed_all) = (0, 0, 0, 0);
        for fixture in fixture_resources() {
            let keys = fixture.extract().keys;
            let blob = index_keys::encode(&keys);
            let hashed = keys
                .iter()
                .flat_map(key_texts)
                .filter(|text| text.starts_with(index_keys::HASHED_TEXT_PREFIX))
                .count();
            let key = RowKey {
                resource_type: &fixture.resource_type,
                id: &fixture.id,
                ..key
            };
            let previous: Vec<IndexRow<'_>> = keys.iter().map(|k| (k, lu1)).collect();
            let deltas = [
                index_delta(&[], version_keys(&keys, lu2)),
                index_delta(&previous, version_keys(&keys, lu2)),
                index_delta(&previous, version_keys(&[], lu2)),
            ];
            let mut counts = [0; 3];
            let mut largest = 0;
            for (n, delta) in deltas.iter().enumerate() {
                assert_packs_whole_units(&key, delta);
                let packed = index_batches(&key, delta, 1);
                counts[n] = packed.batches.len();
                for batch in &packed.batches {
                    assert!(wire_bytes(batch) <= MAX_BATCH_BYTES, "{}", fixture.name());
                    largest = largest.max(wire_bytes(batch));
                }
            }
            assert_eq!(hashed, 0, "{}", fixture.name());
            println!(
                "[index-keys fixture={} type={} keys={} data_bytes={} index_keys_bytes={} \
                 hashed={hashed} create_batches={} update_batches={} delete_batches={} \
                 largest_batch_bytes={largest}]",
                fixture.name(),
                fixture.resource_type,
                keys.len(),
                fixture.data.len(),
                blob.len(),
                counts[0],
                counts[1],
                counts[2],
            );
            keys_max = keys_max.max(keys.len());
            blob_max = blob_max.max(blob.len());
            largest_all = largest_all.max(largest);
            hashed_all += hashed;
        }
        println!(
            "[index-keys fixtures=16 keys_max={keys_max} index_keys_bytes_max={blob_max} \
             largest_batch_bytes={largest_all} hashed={hashed_all}]"
        );
        assert_eq!(hashed_all, 0);
    }

    /// D4: the miss mapping from the returned columns (spike A1). A missing
    /// row returns `[applied]` alone, so "no row" is the condition columns
    /// being absent, not a null `version_id`.
    #[test]
    fn a_definite_miss_is_mapped_from_the_returned_columns() {
        let alone = row(&[applied_false()]);
        for kind in [CasKind::Update, CasKind::Delete, CasKind::Revive] {
            assert_eq!(CasMiss::of(kind, Some(&alone)), CasMiss::NoRow, "{kind:?}");
            assert_eq!(CasMiss::of(kind, None), CasMiss::NoRow, "{kind:?}");
        }

        let deleted = row(&[
            applied_false(),
            ("version_id", ColType::Int, int(4)),
            (
                "deleted_at",
                ColType::Timestamp,
                timestamp(1_762_400_000_000),
            ),
        ]);
        assert_eq!(
            CasMiss::of(CasKind::Update, Some(&deleted)),
            CasMiss::Deleted
        );
        assert_eq!(
            CasMiss::of(CasKind::Delete, Some(&deleted)),
            CasMiss::Deleted
        );

        let moved = row(&[
            applied_false(),
            ("version_id", ColType::Int, int(5)),
            ("deleted_at", ColType::Timestamp, timestamp(0)),
        ]);
        assert_eq!(
            CasMiss::of(CasKind::Update, Some(&moved)),
            CasMiss::VersionMoved { current: Some(5) }
        );
        // C4's IF has `version_id` only.
        let moved_revive = row(&[applied_false(), ("version_id", ColType::Int, int(5))]);
        assert_eq!(
            CasMiss::of(CasKind::Revive, Some(&moved_revive)),
            CasMiss::VersionMoved { current: Some(5) }
        );
        // A null version_id is not "no row": the column is there.
        let null_version = row(&[applied_false(), ("version_id", ColType::Int, None)]);
        assert_eq!(
            CasMiss::of(CasKind::Update, Some(&null_version)),
            CasMiss::VersionMoved { current: None }
        );
        // IF NOT EXISTS returned a row.
        assert_eq!(CasMiss::of(CasKind::Create, Some(&moved)), CasMiss::Exists);

        let not_found = |miss: CasMiss| {
            matches!(
                miss.into_error("Patient", "p", 3),
                StorageError::Resource(ResourceError::NotFound { .. })
            )
        };
        assert!(not_found(CasMiss::NoRow));
        assert!(not_found(CasMiss::Deleted));
        match (CasMiss::VersionMoved { current: Some(5) }).into_error("Patient", "p", 3) {
            StorageError::Concurrency(ConcurrencyError::VersionConflict {
                expected_version,
                actual_version,
                ..
            }) => assert_eq!(
                (expected_version.as_str(), actual_version.as_str()),
                ("3", "5")
            ),
            other => panic!("expected a version conflict, got {other:?}"),
        }
        assert!(matches!(
            CasMiss::Exists.into_error("Patient", "p", 0),
            StorageError::Resource(ResourceError::AlreadyExists { .. })
        ));
    }

    /// ADR-aacruzgon-0067: until an attempt's outcome is unknown, a
    /// statement's error is the plain table's, 500 included; from then on a
    /// timeout stays 504, and everything else is 503. A non-backend error of
    /// the request (here a permission) is kept as it is.
    #[test]
    fn after_an_unknown_outcome_no_statement_error_is_500() {
        let key = RowKey {
            tenant_id: "t",
            resource_type: "Patient",
            id: "p",
        };
        let mut request = CasRequest {
            operation: "update",
            key,
            attempts: Vec::new(),
            reruns: 0,
            stats: Arc::new(CasCounters::default()),
        };
        let server_error = server(ErrorType::Server);
        assert!(matches!(
            request.statement_error(&server_error, "intent row"),
            StorageError::Backend(BackendError::Internal { .. })
        ));
        assert!(matches!(
            request.pre_read_row(Err(server(ErrorType::Server))),
            Err(StorageError::Backend(BackendError::Internal { .. }))
        ));

        let mut attempt = Attempt {
            write_id: Uuid::new_v4(),
            last_updated: Utc::now(),
            intent: IntentKey::new("t", "p", Utc::now()),
            plan: Arc::new(CasPlan::create(
                Json::Null,
                "{}".to_string(),
                crate::backends::cassandra::test_support::test_fhir_version(),
                vec![IndexKey::ResourcesByType],
            )),
            unknown: None,
            settled: false,
        };
        attempt.unknown = Some(true);
        request.attempts.push(attempt);
        for error in [server(ErrorType::Server), server(ErrorType::Invalid)] {
            assert!(
                matches!(
                    request.statement_error(&error, "intent row"),
                    StorageError::Backend(BackendError::Unavailable { .. })
                ),
                "{error:?}"
            );
        }
        assert!(matches!(
            request.statement_error(&server(write_timeout(WriteType::Simple)), "intent row"),
            StorageError::Backend(BackendError::Timeout { .. })
        ));
        match request.pre_read_row(Err(server(ErrorType::Server))) {
            Err(StorageError::Backend(BackendError::Unavailable { message, .. })) => {
                assert_eq!(message, MAY_HAVE_APPLIED_503)
            }
            other => panic!("expected a 503, got {other:?}"),
        }
        let denied = Err::<(), _>(StorageError::Tenant(
            crate::error::TenantError::OperationNotPermitted {
                tenant_id: crate::tenant::TenantId::new("t"),
                operation: "delete".to_string(),
            },
        ));
        assert!(matches!(
            request.after_unknown(denied),
            Err(StorageError::Tenant(_))
        ));
    }

    /// ADR-aacruzgon-0077 (#77): before any outcome was unknown, a
    /// statement's 503 keeps the plain table's text; after one, the same
    /// error keeps its variant but says the write may have been stored, on
    /// a re-run's statements and on a later turn's R1 alike.
    #[test]
    fn after_an_unknown_outcome_every_503_says_the_write_may_have_been_stored() {
        let key = RowKey {
            tenant_id: "t",
            resource_type: "Patient",
            id: "p",
        };
        let mut request = CasRequest {
            operation: "update",
            key,
            attempts: Vec::new(),
            reruns: 0,
            stats: Arc::new(CasCounters::default()),
        };
        for (error, variant) in plain_503s() {
            let (kept, message) = the_503(request.statement_error(&error, "intent row"), "before");
            assert_eq!(kept, variant);
            assert!(!message.contains(MAY_HAVE_BEEN_STORED), "{message}");
            let (kept, message) = the_503(request.pre_read_row(Err(error)).unwrap_err(), "before");
            assert_eq!(kept, variant);
            assert!(!message.contains(MAY_HAVE_BEEN_STORED), "{message}");
        }

        request.attempts.push(Attempt {
            write_id: Uuid::new_v4(),
            last_updated: Utc::now(),
            intent: IntentKey::new("t", "p", Utc::now()),
            plan: Arc::new(CasPlan::create(
                Json::Null,
                "{}".to_string(),
                crate::backends::cassandra::test_support::test_fhir_version(),
                vec![IndexKey::ResourcesByType],
            )),
            unknown: Some(false),
            settled: false,
        });
        // The statement's label and the request's operation (the CAS a
        // re-run's node refuses passes the operation) go to the log only:
        // the client gets one text that names neither.
        for (error, variant) in plain_503s() {
            for operation in [
                "previous version row",
                "intent row",
                "update",
                "delete_versioned",
                "create_or_update",
            ] {
                let (kept, message) =
                    the_503(request.statement_error(&error, operation), operation);
                assert_eq!(kept, variant, "{operation}: {error:?}");
                assert_eq!(message, MAY_HAVE_APPLIED_503, "{operation}: {error:?}");
                assert!(message.contains(MAY_HAVE_BEEN_STORED), "{message}");
                assert!(!message.contains(operation), "{operation}: {message}");
            }
            let described = format!("{error:?}");
            let (kept, message) =
                the_503(request.pre_read_row(Err(error)).unwrap_err(), "pre-read");
            assert_eq!(kept, variant, "pre-read: {described}");
            assert_eq!(message, MAY_HAVE_APPLIED_503, "pre-read: {described}");
            assert!(!message.contains("pre-read"), "{message}");
        }
    }

    /// The text of the line [`CasRequest::after_unknown`] logs (#84).
    const REPLACED_LOG: &str = "a later step failed after a compare-and-swap outcome was unknown";

    /// A delete's request for `Patient/p`, with no attempt yet.
    fn delete_request() -> CasRequest<'static> {
        CasRequest {
            operation: "delete",
            key: RowKey {
                tenant_id: "t",
                resource_type: "Patient",
                id: "p",
            },
            attempts: Vec::new(),
            reruns: 0,
            stats: Arc::new(CasCounters::default()),
        }
    }

    /// An attempt whose outcome was unknown.
    fn unknown_attempt() -> Attempt {
        Attempt {
            write_id: Uuid::new_v4(),
            last_updated: Utc::now(),
            intent: IntentKey::new("t", "p", Utc::now()),
            plan: Arc::new(CasPlan::create(
                Json::Null,
                "{}".to_string(),
                crate::backends::cassandra::test_support::test_fhir_version(),
                vec![IndexKey::ResourcesByType],
            )),
            unknown: Some(true),
            settled: false,
        }
    }

    /// How many log lines the test has captured that contain `text`. A
    /// macro, since `#[traced_test]` defines `logs_assert` in the test's own
    /// body.
    macro_rules! logged {
        ($text:expr) => {{
            let count = std::cell::Cell::new(0);
            logs_assert(|lines: &[&str]| {
                count.set(lines.iter().filter(|line| line.contains($text)).count());
                Ok(())
            });
            count.get()
        }};
    }

    /// #84: a later turn's row that cannot be decoded is an error the backend
    /// builds itself, and nothing logs it: `ResourceRow::decode` (a null
    /// `version_id`, and a `data` cell of the wrong type that holds the
    /// body, through `pre_read_row` as a later turn's R1
    /// decodes it) and `PreviousVersion::from_row` (`index_keys` unset,
    /// through `previous_version`). Before any outcome was unknown it is
    /// still the 500 REST logs, and the backend logs nothing. After one, the
    /// 503 keeps ADR-aacruzgon-0077's variant and text, and the detail is
    /// logged once, with the operation, type and id, and never the row's
    /// body, though the body is the cell that failed.
    #[test]
    #[tracing_test::traced_test]
    fn after_an_unknown_outcome_a_row_that_cannot_be_decoded_is_logged_once() {
        let body = r#"{"resourceType":"Patient","name":[{"family":"Bodyonly"}]}"#;
        let null_version = || {
            row(&[
                ("version_id", ColType::Int, None),
                ("data", ColType::Varchar, Some(body.as_bytes().to_vec())),
                ("last_updated", ColType::Timestamp, timestamp(1)),
                ("created_at", ColType::Timestamp, None),
                ("deleted_at", ColType::Timestamp, timestamp(0)),
                ("fhir_version", ColType::Varchar, None),
                ("write_ts", ColType::Bigint, None),
                ("write_id", ColType::Uuid, None),
                ("index_keys", ColType::Blob, None),
            ])
        };
        // The body itself, in a `data` cell of the wrong type, so the cell
        // that fails to decode is the one that holds the body.
        let bad_data = || {
            row(&[
                ("version_id", ColType::Int, int(1)),
                ("data", ColType::Blob, Some(body.as_bytes().to_vec())),
                ("last_updated", ColType::Timestamp, timestamp(1)),
                ("created_at", ColType::Timestamp, None),
                ("deleted_at", ColType::Timestamp, timestamp(0)),
                ("fhir_version", ColType::Varchar, None),
                ("write_ts", ColType::Bigint, None),
                ("write_id", ColType::Uuid, None),
                ("index_keys", ColType::Blob, None),
            ])
        };
        let unset_keys = ResourceRow {
            version_id: 1,
            data: Some(body.to_string()),
            last_updated: Utc::now(),
            created_at: None,
            deleted_at: None,
            fhir_version: crate::backends::cassandra::test_support::test_fhir_version(),
            stored_fhir_version: None,
            write_ts: None,
            write_id: None,
            index_keys: None,
        };
        let decode_detail = "pre-read: version_id";
        let data_detail = "pre-read: data";
        let keys_detail = "pre-read: index_keys is unset";
        let mut request = delete_request();

        let plain = |result: StorageResult<()>, detail: &str| match result {
            Err(StorageError::Backend(BackendError::Internal { message, .. })) => {
                assert!(message.starts_with(detail), "{message}")
            }
            other => panic!("expected the plain 500, got {other:?}"),
        };
        plain(
            request.pre_read_row(Ok(vec![null_version()])).map(|_| ()),
            decode_detail,
        );
        plain(
            request.pre_read_row(Ok(vec![bad_data()])).map(|_| ()),
            data_detail,
        );
        plain(
            request.previous_version(&unset_keys).map(|_| ()),
            keys_detail,
        );
        assert_eq!(
            logged!(decode_detail),
            0,
            "REST logs the 500, not the backend"
        );
        assert_eq!(
            logged!(data_detail),
            0,
            "REST logs the 500, not the backend"
        );
        assert_eq!(
            logged!(keys_detail),
            0,
            "REST logs the 500, not the backend"
        );

        request.attempts.push(unknown_attempt());
        let replaced = |result: StorageResult<()>| match result {
            Err(StorageError::Backend(BackendError::Unavailable { message, .. })) => {
                assert_eq!(message, MAY_HAVE_APPLIED_503)
            }
            other => panic!("expected the 503, got {other:?}"),
        };
        replaced(request.pre_read_row(Ok(vec![null_version()])).map(|_| ()));
        assert_eq!(logged!(decode_detail), 1, "ResourceRow::decode's error");
        replaced(request.pre_read_row(Ok(vec![bad_data()])).map(|_| ()));
        assert_eq!(logged!(data_detail), 1, "the data cell's decoding error");
        replaced(request.previous_version(&unset_keys).map(|_| ()));
        assert_eq!(logged!(keys_detail), 1, "PreviousVersion::from_row's error");

        assert_eq!(logged!(REPLACED_LOG), 3);
        logs_assert(|lines: &[&str]| {
            for line in lines.iter().filter(|line| line.contains(REPLACED_LOG)) {
                for field in [
                    " ERROR ",
                    r#"operation="delete""#,
                    r#"resource_type="Patient""#,
                    "id=p",
                ] {
                    if !line.contains(field) {
                        return Err(format!("no {field} in {line}"));
                    }
                }
            }
            Ok(())
        });
        assert_eq!(logged!("Bodyonly"), 0, "the row's body is never logged");
    }

    /// #84: a statement's driver error after an unknown outcome is logged
    /// once, by `map_driver_error`, and never again where the 503 replaces
    /// it: a later turn's R1 (`pre_read_row`) and a re-run's statements
    /// (`statement_error`), for the plain table's 500s (`Internal`,
    /// `QueryError`) and its 503s alike.
    #[test]
    #[tracing_test::traced_test]
    fn after_an_unknown_outcome_a_statements_driver_error_is_logged_once() {
        let mut request = delete_request();
        request.attempts.push(unknown_attempt());
        let mut errors = vec![server(ErrorType::Server), server(ErrorType::Invalid)];
        errors.extend(plain_503s().into_iter().map(|(error, _)| error));
        let sent = errors.len();
        for error in errors {
            let described = format!("{error:?}");
            assert!(
                matches!(
                    request.statement_error(&error, "intent row"),
                    StorageError::Backend(
                        BackendError::Unavailable { .. } | BackendError::ConnectionFailed { .. }
                    )
                ),
                "{described}"
            );
            assert!(
                matches!(
                    request.pre_read_row(Err(error)),
                    Err(StorageError::Backend(
                        BackendError::Unavailable { .. } | BackendError::ConnectionFailed { .. }
                    ))
                ),
                "{described}"
            );
        }
        assert_eq!(
            logged!(REPLACED_LOG),
            0,
            "a driver error is not logged again"
        );
        assert_eq!(logged!(r#"operation="intent row""#), sent);
        assert_eq!(logged!(r#"operation="pre-read""#), sent);
        logs_assert(|lines: &[&str]| {
            if lines.len() == 2 * sent {
                Ok(())
            } else {
                Err(format!(
                    "{} lines for {} driver errors",
                    lines.len(),
                    2 * sent
                ))
            }
        });
    }

    /// "Another writer" after an unknown outcome maps from R2's row as a
    /// definite miss maps from the CAS's columns: deleted is `Deleted`
    /// (`NotFound`), a live version `VersionMoved`, and a create `Exists`.
    #[test]
    fn another_writers_miss_maps_from_the_row_as_a_definite_miss_does() {
        let row = |version_id, deleted| {
            Some(CurrentRow {
                version_id,
                write_id: Some(Uuid::new_v4()),
                deleted,
            })
        };
        for kind in [CasKind::Update, CasKind::Delete, CasKind::Revive] {
            assert_eq!(
                another_writers_miss(kind, row(Some(2), true), 2),
                CasMiss::Deleted,
                "{kind:?}: deleted in the gap"
            );
            assert_eq!(
                another_writers_miss(kind, row(Some(5), false), 2),
                CasMiss::VersionMoved { current: Some(5) },
                "{kind:?}"
            );
            assert_eq!(
                another_writers_miss(kind, row(None, false), 2),
                CasMiss::VersionMoved { current: Some(2) },
                "{kind:?}: an undecodable version is the target's"
            );
        }
        assert_eq!(
            another_writers_miss(CasKind::Create, row(Some(1), true), 1),
            CasMiss::Exists
        );
    }

    /// `decide(V)` from the row (walkthrough 3.1's table), for `V = 1`
    /// (create, `N = 0`) and `V = 4` (`N = 3`).
    #[test]
    fn decide_follows_the_walkthrough_table_for_version_1_and_later_versions() {
        let (ours, earlier, theirs) = (Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4());
        let tried = [earlier, ours];
        let at = |version: Option<i32>, write_id: Option<Uuid>| {
            Some(CurrentRow {
                version_id: version,
                write_id,
                deleted: false,
            })
        };
        for (target, expected) in [(1, 0), (4, 3)] {
            let decide = |row| decide_from_row(target, expected, &tried, row);
            assert_eq!(
                decide(at(Some(target), Some(ours))),
                Some(Decision::Applied(1))
            );
            assert_eq!(
                decide(at(Some(target), Some(earlier))),
                Some(Decision::Applied(0)),
                "an earlier attempt that applied late is still ours"
            );
            assert_eq!(
                decide(at(Some(target), Some(theirs))),
                Some(Decision::AnotherWriter)
            );
            // An undecodable cell decides nothing, never "another writer".
            assert_eq!(decide(at(Some(target), None)), Some(Decision::Undecidable));
            assert_eq!(decide(at(None, Some(ours))), Some(Decision::Undecidable));
            // Past V: row V decides.
            assert_eq!(decide(at(Some(target + 1), Some(theirs))), None);
            assert_eq!(decide(at(Some(target + 7), None)), None);
        }
        // Unchanged: no row for a create, version N for the rest.
        assert_eq!(
            decide_from_row(1, 0, &tried, None),
            Some(Decision::Unchanged)
        );
        assert_eq!(
            decide_from_row(4, 3, &tried, at(Some(3), Some(theirs))),
            Some(Decision::Unchanged)
        );
        // No row after a pre-read found one, or a version below N: neither
        // can happen, so neither is taken as "unchanged".
        assert_eq!(
            decide_from_row(4, 3, &tried, None),
            Some(Decision::Undecidable)
        );
        assert_eq!(
            decide_from_row(4, 3, &tried, at(Some(2), Some(theirs))),
            Some(Decision::Undecidable)
        );
        // Row V of resource_versions, for a superseded target.
        assert_eq!(
            decide_from_version_row(&tried, Some(earlier)),
            Decision::AppliedSuperseded(0)
        );
        assert_eq!(
            decide_from_version_row(&tried, Some(theirs)),
            Decision::AnotherWriter
        );
        assert_eq!(decide_from_version_row(&tried, None), Decision::Undecidable);
    }

    #[test]
    fn rerun_pauses_are_5_to_25_ms() {
        for _ in 0..200 {
            let pause = rerun_pause();
            assert!((5..=25).contains(&pause.as_millis()), "{pause:?}");
        }
    }

    /// The string literals of a Rust source file, with `\`-newline
    /// continuations folded as the compiler folds them. Comments are skipped.
    fn string_literals(source: &str) -> Vec<String> {
        let chars: Vec<char> = source.chars().collect();
        let mut literals = Vec::new();
        let mut i = 0;
        while i < chars.len() {
            match chars[i] {
                '/' if chars.get(i + 1) == Some(&'/') => {
                    while i < chars.len() && chars[i] != '\n' {
                        i += 1;
                    }
                }
                '/' if chars.get(i + 1) == Some(&'*') => {
                    i += 2;
                    while i + 1 < chars.len() && !(chars[i] == '*' && chars[i + 1] == '/') {
                        i += 1;
                    }
                    i += 2;
                }
                '\'' => {
                    // A char literal ('x', '\n', '"') or a lifetime ('a).
                    if chars.get(i + 1) == Some(&'\\') {
                        // Past the backslash and the escaped character,
                        // which may itself be a quote ('\'').
                        i += 3;
                        while i < chars.len() && chars[i] != '\'' {
                            i += 1;
                        }
                        i += 1;
                    } else if chars.get(i + 2) == Some(&'\'') {
                        i += 3;
                    } else {
                        i += 1;
                    }
                }
                'r' if matches!(chars.get(i + 1), Some('"') | Some('#'))
                    && (i == 0 || !(chars[i - 1].is_alphanumeric() || chars[i - 1] == '_')) =>
                {
                    let mut j = i + 1;
                    let mut hashes = 0;
                    while chars.get(j) == Some(&'#') {
                        hashes += 1;
                        j += 1;
                    }
                    if chars.get(j) != Some(&'"') {
                        i += 1;
                        continue;
                    }
                    j += 1;
                    let start = j;
                    let closing: String = std::iter::once('"')
                        .chain(std::iter::repeat_n('#', hashes))
                        .collect();
                    let rest: String = chars[start..].iter().collect();
                    let end = rest.find(&closing).unwrap_or(rest.len());
                    literals.push(rest[..end].to_string());
                    i = start + rest[..end].chars().count() + closing.chars().count();
                }
                '"' => {
                    let mut literal = String::new();
                    i += 1;
                    while i < chars.len() && chars[i] != '"' {
                        if chars[i] == '\\' {
                            match chars.get(i + 1) {
                                Some('\n') => {
                                    i += 2;
                                    while i < chars.len() && chars[i].is_whitespace() {
                                        i += 1;
                                    }
                                    continue;
                                }
                                Some(escaped) => literal.push(*escaped),
                                None => {}
                            }
                            i += 2;
                            continue;
                        }
                        literal.push(chars[i]);
                        i += 1;
                    }
                    literals.push(literal);
                    i += 1;
                }
                _ => i += 1,
            }
        }
        literals
    }

    /// The statements a scan of `literals` refuses: a CQL `DELETE` on
    /// `resources` or `resource_versions`, or a null written there. Deletes
    /// of index tables (`resources_by_type`) and intent rows are expected.
    fn forbidden_statements(literals: &[String]) -> Vec<String> {
        let delete = regex::Regex::new(
            r#"(?is)\bDELETE\b[^;]*?\bFROM\s+(\w+\.)?"?(resources|resource_versions)"?(\s|;|$)"#,
        )
        .unwrap();
        let writes_to = regex::Regex::new(
            r#"(?is)\b(INSERT\s+INTO|UPDATE)\s+(\w+\.)?"?(resources|resource_versions)"?(\s|\()"#,
        )
        .unwrap();
        let null = regex::Regex::new(r"(?i)\bnull\b").unwrap();
        literals
            .iter()
            .filter(|cql| delete.is_match(cql) || (writes_to.is_match(cql) && null.is_match(cql)))
            .cloned()
            .collect()
    }

    /// D6, layer 1: no CQL `DELETE` is ever written against `resources` or
    /// `resource_versions`, and no null either, in any file of this backend
    /// (`read_dir`, so a new file is never missed). A delete is a soft delete
    /// (C3) and a revive writes `deleted_at = 0` (G39), so these tables never
    /// hold a tombstone.
    #[test]
    fn no_statement_deletes_from_or_writes_null_to_resources_or_resource_versions() {
        let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src/backends/cassandra");
        let mut scanned = 0;
        let mut found = Vec::new();
        let mut pending = vec![dir.clone()];
        let mut files = Vec::new();
        while let Some(next) = pending.pop() {
            for entry in std::fs::read_dir(&next).expect("the backend's directory") {
                let path = entry.expect("a directory entry").path();
                if path.is_dir() {
                    pending.push(path);
                } else if path.extension().and_then(|e| e.to_str()) == Some("rs") {
                    files.push(path);
                }
            }
        }
        for path in files {
            let source = std::fs::read_to_string(&path).expect("a source file");
            scanned += 1;
            for statement in forbidden_statements(&string_literals(&source)) {
                found.push(format!("{}: {statement}", path.display()));
            }
        }
        assert!(scanned >= 15, "scanned only {scanned} files in {dir:?}");
        assert!(found.is_empty(), "{found:#?}");

        // The scan itself: what it refuses and what it lets through. Built
        // from pieces, so this file's own literals never match.
        let refused = |cql: &str| !forbidden_statements(&[cql.to_string()]).is_empty();
        let verb = ["DE", "LETE"].concat();
        assert!(refused(&format!("{verb} FROM resources WHERE id = ?")));
        assert!(refused(&format!(
            "{verb} data FROM resource_versions WHERE id = ?"
        )));
        assert!(refused(&format!(
            "UPDATE resources SET deleted_at = {} WHERE id = ?",
            ["nu", "ll"].concat()
        )));
        assert!(!refused(&format!(
            "{verb} FROM resources_by_type USING TIMESTAMP ? WHERE id = ?"
        )));
        assert!(!refused(&format!(
            "{verb} FROM pending_index_writes WHERE id = ?"
        )));
        assert!(!refused(SOFT_DELETE_RESOURCE_IF_VERSION));
        assert!(refused(&format!(
            "BEGIN BATCH {verb} FROM resources WHERE id = ?; APPLY BATCH"
        )));
        assert!(refused(&format!(
            "{verb} FROM helios.resources WHERE id = ?"
        )));
        assert!(refused(&format!(
            "{verb} FROM \"resource_versions\" WHERE id = ?"
        )));
        assert!(refused(&format!(
            "INSERT INTO helios.resources (id, data) VALUES (?, {})",
            ["NU", "LL"].concat()
        )));
        // A char literal holding an escaped quote opens no string.
        assert_eq!(
            string_literals("let q = ['\\'', '\"']; let s = \"x\";"),
            vec!["x".to_string()]
        );
        let folded = string_literals("const A: &str = \"DE\\\n     LETE\";");
        assert_eq!(folded, vec![verb.clone()], "a continuation folds");
    }
}

/// The decision table of an unknown outcome and the engine's paths, against
/// the node at `HFS_TEST_CASSANDRA_URL` (skipped when unset). Each case sets
/// up its own rows under its own tenant, every write to `resources` as a CAS.
#[cfg(test)]
mod node_tests {
    use super::*;
    use crate::backends::cassandra::CassandraConfig;
    use crate::backends::cassandra::consistency::harness::{check, expect};
    use crate::backends::cassandra::consistency::{
        Registry, ScanMode, Scope, assert_consistent, index_consistency,
    };
    use crate::backends::cassandra::session::{Fault, TimeoutWriteType};
    use crate::core::ResourceStorage;
    use crate::tenant::{TenantId, TenantPermissions};
    use serde_json::json;

    async fn backend() -> Option<CassandraBackend> {
        let url = std::env::var("HFS_TEST_CASSANDRA_URL")
            .ok()
            .filter(|url| !url.trim().is_empty())?;
        Some(
            CassandraBackend::connect(CassandraConfig {
                contact_points: vec![url],
                ..crate::backends::cassandra::test_support::test_config()
            })
            .await
            .expect("connect"),
        )
    }

    /// An attempt of a create with `write_id`, for the decision table.
    fn tried(write_id: Uuid) -> Attempt {
        Attempt {
            write_id,
            last_updated: now_millis(),
            intent: IntentKey::new("t", "p", Utc::now()),
            plan: Arc::new(CasPlan::create(
                Json::Null,
                "{}".to_string(),
                crate::backends::cassandra::test_support::test_fhir_version(),
                vec![IndexKey::ResourcesByType],
            )),
            unknown: Some(true),
            settled: false,
        }
    }

    /// A version-1 row whose `write_id` is `writer`, through C1.
    async fn create_row(backend: &CassandraBackend, tenant: &str, writer: Uuid) {
        let plan = CasPlan::create(
            Json::Null,
            r#"{"resourceType":"Patient","id":"p"}"#.to_string(),
            crate::backends::cassandra::test_support::test_fhir_version(),
            vec![IndexKey::ResourcesByType],
        );
        let key = RowKey {
            tenant_id: tenant,
            resource_type: "Patient",
            id: "p",
        };
        let rows = backend
            .session
            .rows(
                INSERT_RESOURCE_IF_NOT_EXISTS,
                plan.cas_values(&key, writer, now_millis()),
                StatementKind::Cas,
            )
            .await
            .expect("C1");
        assert_eq!(applied(&rows), Some(true));
    }

    /// Moves the row to version 2 (a CAS), as a later writer would.
    async fn supersede(backend: &CassandraBackend, tenant: &str) {
        let rows = backend
            .session
            .rows(
                "UPDATE resources SET version_id = 2, write_id = ? \
                 WHERE tenant_id = ? AND resource_type = ? AND id = ? IF version_id = 1",
                vec![
                    Value::from(Uuid::new_v4()),
                    Value::from(tenant),
                    Value::from("Patient"),
                    Value::from("p"),
                ],
                StatementKind::Cas,
            )
            .await
            .expect("supersede");
        assert_eq!(applied(&rows), Some(true));
    }

    /// Row 1 of `resource_versions` with `writer` as its `write_id`.
    async fn version_one(backend: &CassandraBackend, tenant: &str, writer: Uuid) {
        let lu = now_millis();
        backend
            .session
            .execute(
                INSERT_VERSION,
                vec![
                    Value::from(tenant),
                    Value::from("Patient"),
                    Value::from("p"),
                    Value::from(1_i32),
                    Value::from("{}"),
                    Value::from(lu),
                    Value::from(
                        crate::backends::cassandra::test_support::test_fhir_version()
                            .as_mime_param(),
                    ),
                    Value::from(write_ts_of(lu)),
                    Value::from(writer),
                    Value::from(Blob::from(index_keys::encode(&[IndexKey::ResourcesByType]))),
                    Value::from(write_ts_of(lu)),
                ],
                StatementKind::Write,
            )
            .await
            .expect("V1");
    }

    /// R2 then `decide(1)`, as a create's unknown outcome runs them.
    async fn resolve(backend: &CassandraBackend, tenant: &str, attempts: &[Uuid]) -> Decision {
        let key = RowKey {
            tenant_id: tenant,
            resource_type: "Patient",
            id: "p",
        };
        let mut request = backend.cas_request("create", key);
        request.attempts = attempts.iter().copied().map(tried).collect();
        let row = backend.serial_read(&request).await.expect("R2");
        backend.decide(&request, 1, 0, row).await.expect("decide")
    }

    fn tenant(case: &str) -> String {
        format!("test-planted-resolve-{case}-{}", Uuid::new_v4().simple())
    }

    fn tenant_context(case: &str) -> TenantContext {
        TenantContext::new(
            TenantId::new(format!("test-engine-{case}-{}", Uuid::new_v4().simple())),
            TenantPermissions::full_access(),
        )
    }

    #[tokio::test]
    async fn unknown_create_outcomes_follow_the_walkthrough_table() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let (ours, earlier, theirs) = (Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4());

        // No row: not applied when the serial read ran.
        let t = tenant("none");
        assert_eq!(resolve(&backend, &t, &[ours]).await, Decision::Unchanged);

        // Version 1 with one of our write_ids: applied, by that attempt.
        let t = tenant("v1-ours");
        create_row(&backend, &t, ours).await;
        assert_eq!(resolve(&backend, &t, &[ours]).await, Decision::Applied(0));
        assert_eq!(
            resolve(&backend, &t, &[earlier, ours]).await,
            Decision::Applied(1),
            "an earlier attempt that applied late is still ours"
        );
        assert_eq!(
            resolve(&backend, &t, &[theirs]).await,
            Decision::AnotherWriter
        );

        // Past version 1: row 1's write_id decides.
        let t = tenant("superseded-ours");
        create_row(&backend, &t, ours).await;
        version_one(&backend, &t, ours).await;
        supersede(&backend, &t).await;
        assert_eq!(
            resolve(&backend, &t, &[ours]).await,
            Decision::AppliedSuperseded(0)
        );
        assert_eq!(
            resolve(&backend, &t, &[theirs]).await,
            Decision::AnotherWriter
        );

        // Past version 1 with no row 1: nothing tells them apart.
        let t = tenant("superseded-unknown");
        create_row(&backend, &t, ours).await;
        supersede(&backend, &t).await;
        assert_eq!(resolve(&backend, &t, &[ours]).await, Decision::Undecidable);
    }

    fn patient() -> Json {
        serde_json::json!({"resourceType": "Patient", "id": "p", "active": true})
    }

    /// The row R1 reads, for a plan built from it.
    async fn current(backend: &CassandraBackend, tenant: &TenantContext) -> ResourceRow {
        backend
            .read_resource_row(tenant.tenant_id().as_str(), "Patient", "p")
            .await
            .expect("R1")
            .expect("a row")
    }

    async fn version_rows(
        backend: &CassandraBackend,
        tenant: &TenantContext,
    ) -> Vec<(i32, Option<Uuid>, bool)> {
        let rows = backend
            .session
            .rows(
                "SELECT version_id, write_id, deleted_at FROM resource_versions \
                 WHERE tenant_id = ? AND resource_type = ? AND id = ?",
                vec![
                    Value::from(tenant.tenant_id().as_str()),
                    Value::from("Patient"),
                    Value::from("p"),
                ],
                StatementKind::Read,
            )
            .await
            .expect("version rows");
        rows.iter()
            .map(|row| {
                (
                    row.get_r_by_name("version_id").unwrap(),
                    row.get_by_name("write_id").unwrap(),
                    IntoRustByName::<DateTime<Utc>>::get_by_name(row, "deleted_at")
                        .unwrap()
                        .is_some(),
                )
            })
            .collect()
    }

    fn key_of(tenant: &TenantContext) -> RowKey<'_> {
        RowKey {
            tenant_id: tenant.tenant_id().as_str(),
            resource_type: "Patient",
            id: "p",
        }
    }

    fn applied_of(outcome: CasOutcome) -> Applied {
        match outcome {
            CasOutcome::Applied(applied) => applied,
            other => panic!("expected applied, got {other:?}"),
        }
    }

    /// C2, C3 and C4 through the engine on one resource: V3 before each, the
    /// new version row, the `resources_by_type` row moved, removed and put
    /// back (so `count` follows), the miss mapping on the node, and the
    /// statements each costs.
    #[tokio::test]
    async fn the_engine_updates_deletes_and_revives_through_c2_c3_and_c4() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let tenant = tenant_context("cycle");
        backend
            .create(
                &tenant,
                "Patient",
                patient(),
                crate::backends::cassandra::test_support::test_fhir_version(),
            )
            .await
            .expect("create");
        let count = || backend.count(&tenant, Some("Patient"));
        assert_eq!(count().await.unwrap(), 1);

        // C2: 1 -> 2.
        let row1 = current(&backend, &tenant).await;
        let previous = PreviousVersion::from_row(&row1).unwrap();
        let (json, data) = normalized_body("update", "Patient", "p", patient()).unwrap();
        let t = tenant.tenant_id().as_str();
        let keys = backend.index_keys_of(t, "Patient", &json);
        let k = row1.keys().unwrap().len() as u64;
        assert!(k > 1, "the index rows go as a batch");
        assert_eq!(keys.len() as u64, k, "the same content, the same rows");
        let before = backend.statement_counts();
        let mut request = backend.cas_request("update", key_of(&tenant));
        let applied = applied_of(
            backend
                .run_cas(
                    &mut request,
                    CasPlan::update(previous.clone(), json.clone(), data.clone(), keys.clone()),
                )
                .await
                .unwrap(),
        );
        let spent = backend.statement_counts().since(&before);
        eprintln!("[statements op=c2 {spent}]");
        // V3, I1, V1, I2 sent alone; the `k` inserts and `k` deletes of the
        // moved rows in one batch (IW9 B, IW14); one CAS; no read.
        assert_eq!(
            (spent.write, spent.cas, spent.read, spent.serial_read),
            (4, 1, 0, 0)
        );
        assert_eq!((spent.batch, spent.batched), (1, 2 * k), "{spent}");
        assert_eq!(applied.version_id, 2);
        assert!(applied.post_cas_complete && !applied.superseded);
        // IW14: what step 5 sent, every row moved, in one batch.
        let index = applied.index;
        assert_eq!(
            (index.rows_inserted, index.rows_deleted, index.batches),
            (k, k, 1),
            "{index}"
        );
        assert!((1..=MAX_BATCH_BYTES as u64).contains(&index.largest_batch_bytes));
        assert!(applied.last_updated > row1.last_updated);
        let row2 = current(&backend, &tenant).await;
        assert_eq!(
            (row2.version_id, row2.write_id),
            (2, Some(applied.write_id))
        );
        assert_eq!(count().await.unwrap(), 1, "X1 moved, not duplicated");

        // A stale plan (still at 1) misses: another version.
        let mut stale = backend.cas_request("update", key_of(&tenant));
        match backend
            .run_cas(
                &mut stale,
                CasPlan::update(
                    previous,
                    json.clone(),
                    data.clone(),
                    vec![IndexKey::ResourcesByType],
                ),
            )
            .await
            .unwrap()
        {
            CasOutcome::Missed(CasMiss::VersionMoved { current: Some(2) }) => {}
            other => panic!("expected a version conflict, got {other:?}"),
        }

        // C3: 2 -> 3, a delete marker.
        let row2 = current(&backend, &tenant).await;
        let mut request = backend.cas_request("delete", key_of(&tenant));
        let deleted = applied_of(
            backend
                .run_cas(
                    &mut request,
                    CasPlan::delete(PreviousVersion::from_row(&row2).unwrap()),
                )
                .await
                .unwrap(),
        );
        assert_eq!(deleted.version_id, 3);
        let row3 = current(&backend, &tenant).await;
        assert!(row3.is_deleted());
        assert_eq!(row3.deleted_at, Some(deleted.last_updated));
        assert_eq!(row3.keys().unwrap(), Vec::<IndexKey>::new());
        assert_eq!(count().await.unwrap(), 0, "X1 removed");
        assert!(matches!(
            backend.read(&tenant, "Patient", "p").await,
            Err(StorageError::Resource(ResourceError::Gone { .. }))
        ));

        // C2 from a pre-read of version 2, after the delete: deleted in the
        // gap, which `deleted_at > 0` in the returned columns says.
        let mut in_the_gap = backend.cas_request("update", key_of(&tenant));
        match backend
            .run_cas(
                &mut in_the_gap,
                CasPlan::update(
                    PreviousVersion::from_row(&row2).unwrap(),
                    json.clone(),
                    data.clone(),
                    vec![IndexKey::ResourcesByType],
                ),
            )
            .await
            .unwrap()
        {
            CasOutcome::Missed(CasMiss::Deleted) => {}
            other => panic!("expected deleted, got {other:?}"),
        }

        // C4: 3 -> 4, live again.
        let mut request = backend.cas_request("create_or_update", key_of(&tenant));
        let revived = applied_of(
            backend
                .run_cas(
                    &mut request,
                    CasPlan::revive(
                        PreviousVersion::from_row(&row3).unwrap(),
                        json.clone(),
                        data.clone(),
                        backend.index_keys_of(t, "Patient", &json),
                    ),
                )
                .await
                .unwrap(),
        );
        assert_eq!(revived.version_id, 4);
        let row4 = current(&backend, &tenant).await;
        assert!(!row4.is_deleted());
        assert_eq!(row4.created_at, row1.created_at, "C4 keeps created_at");
        assert_eq!(count().await.unwrap(), 1, "X1 back");
        let read = backend
            .read(&tenant, "Patient", "p")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(read.version_id(), "4");

        // Every version row exists, each with the write_id of its CAS; row 3
        // is the marker.
        let mut rows = version_rows(&backend, &tenant).await;
        rows.sort_by_key(|(version, _, _)| *version); // stored newest first
        assert_eq!(
            rows.iter()
                .map(|(v, _, deleted)| (*v, *deleted))
                .collect::<Vec<_>>(),
            vec![(1, false), (2, false), (3, true), (4, false)]
        );
        assert_eq!(rows[0].1, row1.write_id, "V3 carried w(1) from R1");
        assert!(rows.iter().all(|(_, w, _)| w.is_some()));

        // C2 on a row that never existed: [applied] alone.
        let ghost = tenant_context("ghost");
        let mut request = backend.cas_request("update", key_of(&ghost));
        match backend
            .run_cas(
                &mut request,
                CasPlan::update(
                    PreviousVersion::from_row(&row4).unwrap(),
                    json,
                    data,
                    vec![IndexKey::ResourcesByType],
                ),
            )
            .await
            .unwrap()
        {
            CasOutcome::Missed(CasMiss::NoRow) => {}
            other => panic!("expected no row, got {other:?}"),
        }
    }

    /// The fault seam's three modes on C1, and the late apply
    /// (ADR-aacruzgon-0051): each ends as the walkthrough's table says.
    #[tokio::test]
    async fn unknown_create_outcomes_through_the_fault_seam() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let version = crate::backends::cassandra::test_support::test_fhir_version();

        // Applied, reply lost: R2 finds our write_id. One attempt.
        let tenant = tenant_context("lost-reply");
        let before = backend.cas_stats();
        backend.session.inject_fault(
            StatementKind::Cas,
            "INSERT INTO resources",
            Fault::ApplyThenTimeOut,
        );
        let created = backend
            .create(&tenant, "Patient", patient(), version)
            .await
            .unwrap();
        let stats = backend.cas_stats().since(&before);
        eprintln!("[cas case=lost-reply {stats}]");
        assert_eq!((stats.attempts, stats.applied, stats.reruns), (1, 1, 0));
        assert_eq!(stats.unknown_write_timeout_cas, 1);
        assert_eq!(created.version_id(), "1");
        assert_eq!(backend.count(&tenant, Some("Patient")).await.unwrap(), 1);

        // Not applied: R2 finds no row, one re-run applies.
        let tenant = tenant_context("rerun");
        let before = backend.cas_stats();
        backend.session.inject_fault(
            StatementKind::Cas,
            "INSERT INTO resources",
            Fault::TimeOutWithoutApplying,
        );
        backend
            .create(&tenant, "Patient", patient(), version)
            .await
            .unwrap();
        let stats = backend.cas_stats().since(&before);
        assert_eq!((stats.attempts, stats.applied, stats.reruns), (2, 1, 1));

        // The serial read itself times out with WriteTimeout/CAS: 504, no
        // re-run (D3 sub-decision 4).
        let tenant = tenant_context("r2-timeout");
        let before = backend.cas_stats();
        backend.session.inject_fault(
            StatementKind::Cas,
            "INSERT INTO resources",
            Fault::TimeOutWithoutApplying,
        );
        backend.session.inject_fault(
            StatementKind::SerialRead,
            "FROM resources",
            Fault::FailWithCasTimeout,
        );
        match backend.create(&tenant, "Patient", patient(), version).await {
            Err(StorageError::Backend(BackendError::Timeout { .. })) => {}
            other => panic!("expected 504, got {other:?}"),
        }
        let stats = backend.cas_stats().since(&before);
        assert_eq!(
            (stats.attempts, stats.reruns, stats.serial_read_failures),
            (1, 0, 1)
        );

        // Attempt 1 applies late, after R2 said "no row" and before the
        // re-run's C1: the re-run misses on attempt 1's row, which is ours.
        let tenant = tenant_context("late-c1");
        let before = backend.cas_stats();
        backend.session.inject_fault(
            StatementKind::Cas,
            "INSERT INTO resources",
            Fault::ApplyLate {
                before: StatementKind::Cas,
                write_type: TimeoutWriteType::Cas,
            },
        );
        let created = backend
            .create(&tenant, "Patient", patient(), version)
            .await
            .unwrap();
        let stats = backend.cas_stats().since(&before);
        eprintln!("[cas case=late-c1 {stats}]");
        assert_eq!(
            (stats.attempts, stats.applied, stats.applied_late),
            (2, 1, 1)
        );
        assert_eq!(stats.miss_already_exists, 0, "not a 409 against itself");
        let row = current(&backend, &tenant).await;
        assert_eq!(
            row.last_updated,
            created.last_modified(),
            "attempt 1's values"
        );
        assert_eq!(backend.count(&tenant, Some("Patient")).await.unwrap(), 1);
    }

    /// ADR-aacruzgon-0051 on C2: attempt 1 times out, R2 shows version 1,
    /// attempt 1 then applies late, and the re-run's C2 misses on it. The
    /// miss is followed by R2 and matched against attempt 1: success, with
    /// attempt 1's values, not a version conflict.
    #[tokio::test]
    async fn a_late_earlier_attempt_behind_a_c2_miss_is_our_success() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let tenant = tenant_context("late-c2");
        backend
            .create(
                &tenant,
                "Patient",
                patient(),
                crate::backends::cassandra::test_support::test_fhir_version(),
            )
            .await
            .unwrap();
        let row1 = current(&backend, &tenant).await;
        let (json, data) = normalized_body("update", "Patient", "p", patient()).unwrap();
        backend.session.inject_fault(
            StatementKind::Cas,
            "UPDATE resources",
            Fault::ApplyLate {
                before: StatementKind::Cas,
                write_type: TimeoutWriteType::Cas,
            },
        );
        let before = backend.cas_stats();
        let mut request = backend.cas_request("update", key_of(&tenant));
        let applied = applied_of(
            backend
                .run_cas(
                    &mut request,
                    CasPlan::update(
                        PreviousVersion::from_row(&row1).unwrap(),
                        json.clone(),
                        data,
                        backend.index_keys_of(tenant.tenant_id().as_str(), "Patient", &json),
                    ),
                )
                .await
                .unwrap(),
        );
        let stats = backend.cas_stats().since(&before);
        eprintln!("[cas case=late-c2 {stats}]");
        assert_eq!(request.attempts(), 2);
        assert_eq!(applied.write_id, request.attempts[0].write_id, "attempt 1");
        assert_eq!(
            (
                stats.applied,
                stats.applied_late,
                stats.miss_version_conflict
            ),
            (1, 1, 0)
        );
        assert_eq!(
            stats.serial_reads, 2,
            "after the timeout, and after the miss"
        );
        let row2 = current(&backend, &tenant).await;
        assert_eq!(
            (row2.version_id, row2.write_id),
            (2, Some(applied.write_id))
        );
        assert_eq!(backend.count(&tenant, Some("Patient")).await.unwrap(), 1);

        // Once applied, attempt 1 is settled: a later look neither finds it
        // again nor writes its rows twice.
        let before = backend.cas_stats();
        assert!(
            backend
                .check_earlier_attempts(&mut request, Some(&row2))
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(backend.cas_stats().since(&before).applied, 0);
    }

    /// The budgets and the statuses an unknown outcome ends in, through the
    /// fault seam: re-runs exhausted after timeouts is 504, after replica
    /// failures 503; `Unavailable` is not applied and never retried.
    #[tokio::test]
    async fn unknown_outcomes_end_in_504_or_503_and_unavailable_is_not_retried() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let version = crate::backends::cassandra::test_support::test_fhir_version();
        let c1 = "INSERT INTO resources";

        // Three timeouts, each "unchanged": two re-runs, then 504.
        let tenant = tenant_context("reruns-504");
        for _ in 0..3 {
            backend
                .session
                .inject_fault(StatementKind::Cas, c1, Fault::TimeOutWithoutApplying);
        }
        let before = backend.cas_stats();
        match backend.create(&tenant, "Patient", patient(), version).await {
            Err(StorageError::Backend(BackendError::Timeout { .. })) => {}
            other => panic!("expected 504, got {other:?}"),
        }
        let stats = backend.cas_stats().since(&before);
        assert_eq!((stats.attempts, stats.reruns, stats.undecidable), (3, 2, 1));
        assert!(
            backend
                .read(&tenant, "Patient", "p")
                .await
                .unwrap()
                .is_none()
        );

        // Three replica failures: the same budget, then 503.
        let tenant = tenant_context("reruns-503");
        for _ in 0..3 {
            backend
                .session
                .inject_fault(StatementKind::Cas, c1, Fault::FailWithWriteFailure);
        }
        let before = backend.cas_stats();
        // Undecidable after a `WriteFailure`: the write may have applied, so
        // the 503 says so, without naming the operation (ADR-aacruzgon-0077).
        match backend.create(&tenant, "Patient", patient(), version).await {
            Err(StorageError::Backend(BackendError::Unavailable { message, .. }))
                if message == super::UNDECIDABLE_503 => {}
            other => panic!("expected a 503 that may have stored the write, got {other:?}"),
        }
        let stats = backend.cas_stats().since(&before);
        assert_eq!((stats.attempts, stats.unknown_write_failure), (3, 3));

        // Unavailable: refused before anything, 503 at once, no serial read
        // and no retry (ADR-aacruzgon-0050).
        let tenant = tenant_context("unavailable");
        backend
            .session
            .inject_fault(StatementKind::Cas, c1, Fault::FailWithUnavailable);
        let before = backend.cas_stats();
        // Nothing can have been stored, so the plain table's text stays
        // (ADR-aacruzgon-0077).
        match backend.create(&tenant, "Patient", patient(), version).await {
            Err(StorageError::Backend(BackendError::Unavailable { message, .. }))
                if message == "Cassandra cannot serve the request right now" => {}
            other => panic!("expected the plain table's 503, got {other:?}"),
        }
        let stats = backend.cas_stats().since(&before);
        assert_eq!(
            (
                stats.attempts,
                stats.not_applied,
                stats.serial_reads,
                stats.reruns
            ),
            (1, 1, 0, 0)
        );
    }

    /// Issue #77 (ADR-aacruzgon-0077): the CAS applies and its reply is
    /// lost (`ApplyThenTimeOut`), then R2 fails with a genuine
    /// `Unavailable` or `WriteFailure`. The write is stored, and the 503
    /// says it may have been, on create, update and delete; before, it said
    /// "Cassandra cannot serve the request right now".
    #[tokio::test]
    async fn a_503_from_r2_after_an_applied_cas_says_the_write_may_have_been_stored() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let version = crate::backends::cassandra::test_support::test_fhir_version();
        for (r2_fault, label) in [
            (Fault::FailWithUnavailable, "unavailable"),
            (Fault::FailWithWriteFailure, "write-failure"),
        ] {
            for operation in ["create", "update", "delete"] {
                let case = format!("r2-503-{operation}-{label}");
                let tenant = tenant_context(&case);
                let stored = if operation == "create" {
                    None
                } else {
                    Some(
                        backend
                            .create(&tenant, "Patient", patient(), version)
                            .await
                            .unwrap(),
                    )
                };
                let cas = match operation {
                    "create" => "INSERT INTO resources",
                    "update" => "SET version_id = ?, data = ?",
                    _ => "deleted_at = ?, last_updated",
                };
                backend
                    .session
                    .inject_fault(StatementKind::Cas, cas, Fault::ApplyThenTimeOut);
                backend
                    .session
                    .inject_fault(StatementKind::SerialRead, "FROM resources", r2_fault);
                let before = backend.cas_stats();
                let result: StorageResult<()> = match &stored {
                    None => backend
                        .create(&tenant, "Patient", patient(), version)
                        .await
                        .map(|_| ()),
                    Some(stored) if operation == "update" => {
                        backend.update(&tenant, stored, patient()).await.map(|_| ())
                    }
                    Some(_) => backend.delete(&tenant, "Patient", "p").await,
                };
                let stats = backend.cas_stats().since(&before);
                let row = current(&backend, &tenant).await;
                eprintln!("[cas case={case} result={result:?} {stats}]");
                assert_eq!(
                    (stats.attempts, stats.reruns, stats.serial_read_failures),
                    (1, 0, 1),
                    "{case}: {stats}"
                );
                let target = if operation == "create" { 1 } else { 2 };
                assert_eq!(row.version_id, target, "{case}: the CAS applied");
                match result {
                    Err(StorageError::Backend(BackendError::Unavailable { message, .. })) => {
                        assert!(
                            message.contains("may have been stored")
                                && message.contains("serial read"),
                            "{case}: {message}"
                        );
                        assert!(!message.contains("127.0.0.1"), "{case}: {message}");
                    }
                    other => panic!("{case}: expected 503, got {other:?}"),
                }
            }
        }
    }

    /// G23 on every operation (ADR-aacruzgon-0034, 0050): the CAS applied,
    /// the version row fails all three tries, and the write still succeeds,
    /// with the intent row left for the sweeper (no I2). Its index rows are
    /// not sent (IW24, ADR-sam-michaels-0006), so the new resource is not
    /// counted until the sweeper writes its version row and its
    /// `resources_by_type` row together.
    #[tokio::test]
    async fn a_post_cas_failure_still_succeeds_and_leaves_the_intent() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let tenant = tenant_context("post-cas");
        for _ in 0..POST_CAS_WRITE_TRIES {
            backend.session.inject_fault(
                StatementKind::Write,
                "INSERT INTO resource_versions",
                Fault::TimeOutWithoutApplying,
            );
        }
        let (before, counted) = (backend.cas_stats(), backend.statement_counts());
        let created = backend
            .create(
                &tenant,
                "Patient",
                patient(),
                crate::backends::cassandra::test_support::test_fhir_version(),
            )
            .await
            .expect("success after an applied CAS");
        let stats = backend.cas_stats().since(&before);
        let spent = backend.statement_counts().since(&counted);
        assert_eq!(created.version_id(), "1");
        assert_eq!((stats.applied, stats.post_cas_failures), (1, 1));
        // I1, three tries of V1, the fresh intent; no index statement (IW24), no I2.
        assert_eq!((spent.write, spent.cas), (5, 1), "{spent}");
        assert_eq!((spent.batch, spent.batched), (0, 0), "{spent}");
        assert_eq!(
            backend.count(&tenant, Some("Patient")).await.unwrap(),
            0,
            "the resources_by_type row waits for the sweeper (IW24)"
        );
    }

    /// IW24, version row first (ADR-sam-michaels-0006): an update whose
    /// version row fails all three tries sends no index statement at all, so
    /// no index row points at a version that vread and `_history` cannot
    /// open. A tripwire on every `resources_by_type` write is still armed
    /// afterwards, so neither X1's insert nor its delete was sent: the old
    /// row stays, and `count` still sees the resource once. The intent is
    /// kept for the sweeper, and the write still answers success (G23).
    #[tokio::test]
    async fn a_failed_version_row_sends_no_index_row_and_keeps_the_intent() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let since = Utc::now();
        let tenant = tenant_context("version-row-first");
        backend
            .create(
                &tenant,
                "Patient",
                patient(),
                crate::backends::cassandra::test_support::test_fhir_version(),
            )
            .await
            .unwrap();
        let row1 = current(&backend, &tenant).await;
        let (json, data) = normalized_body("update", "Patient", "p", patient()).unwrap();
        let keys = backend.index_keys_of(tenant.tenant_id().as_str(), "Patient", &json);
        let plan = CasPlan::update(PreviousVersion::from_row(&row1).unwrap(), json, data, keys);
        // V3 (step 2) shares V1's text, so it passes; then V1 fails every try.
        backend.session.inject_fault(
            StatementKind::Write,
            "INSERT INTO resource_versions",
            Fault::PassThrough,
        );
        for _ in 0..POST_CAS_WRITE_TRIES {
            backend.session.inject_fault(
                StatementKind::Write,
                "INSERT INTO resource_versions",
                Fault::TimeOutWithoutApplying,
            );
        }
        backend.session.inject_fault(
            StatementKind::Write,
            "resources_by_type",
            Fault::TimeOutWithoutApplying,
        );

        let (before, counted) = (backend.cas_stats(), backend.statement_counts());
        let mut request = backend.cas_request("update", key_of(&tenant));
        let applied = applied_of(backend.run_cas(&mut request, plan).await.unwrap());
        assert_eq!(applied.version_id, 2);
        assert!(!applied.post_cas_complete && !applied.superseded);
        let stats = backend.cas_stats().since(&before);
        let spent = backend.statement_counts().since(&counted);
        assert_eq!((stats.applied, stats.post_cas_failures), (1, 1));
        // V3, I1, three tries of V1, and the fresh intent of the unfinished write; no index statement, no I2.
        assert_eq!((spent.write, spent.batch, spent.cas), (6, 0, 1), "{spent}");

        let error = backend
            .session
            .rows(
                "SELECT id FROM resources_by_type WHERE tenant_id = ? AND resource_type = ?",
                vec![
                    Value::from(tenant.tenant_id().as_str()),
                    Value::from("Patient"),
                ],
                StatementKind::Write,
            )
            .await
            .expect_err("the tripwire is still armed: no index statement was sent");
        assert!(format!("{error:?}").contains("injected fault"), "{error:?}");

        // The CAS applied; row 2 of resource_versions is the sweeper's to
        // write, and the index still shows version 1.
        assert_eq!(current(&backend, &tenant).await.version_id, 2);
        let versions: Vec<i32> = version_rows(&backend, &tenant)
            .await
            .into_iter()
            .map(|(version, _, _)| version)
            .collect();
        assert_eq!(versions, vec![1]);
        assert_eq!(by_type_versions(&backend, &tenant).await, vec![1]);
        assert_eq!(backend.count(&tenant, Some("Patient")).await.unwrap(), 1);

        // I1 and the fresh intent are left for the sweeper.
        assert_eq!(
            backend
                .intent_versions(tenant.tenant_id().as_str(), "Patient", "p", since)
                .await,
            vec![2, 2]
        );

        // The sweep writes the row and the index rows, and leaves no intent of its own. Its `now` is one
        // millisecond past now: the window's bound is in whole milliseconds (SW7).
        let report = backend
            .sweep_pass(crate::backends::cassandra::SweepOptions {
                scope: crate::backends::cassandra::SweepScope::Tenants(vec![
                    tenant.tenant_id().as_str().to_string(),
                ]),
                grace: Duration::ZERO,
                now: Utc::now() + chrono::Duration::milliseconds(1),
                since,
                allow_short_grace: true,
            })
            .await
            .unwrap();
        assert!(report.is_complete(), "{report}");
        assert!(
            backend
                .intent_versions(tenant.tenant_id().as_str(), "Patient", "p", since)
                .await
                .is_empty()
        );
        // The rows the sweep restored.
        let versions: Vec<i32> = version_rows(&backend, &tenant)
            .await
            .into_iter()
            .map(|(version, _, _)| version)
            .collect();
        assert_eq!(versions, vec![2, 1]);
        assert_eq!(by_type_versions(&backend, &tenant).await, vec![2]);
        assert_eq!(backend.count(&tenant, Some("Patient")).await.unwrap(), 1);
    }

    /// IW15, IW17: an index batch the node refuses as `Invalid` is tried
    /// once, not `tries` times. One unit (an insert and a delete of the
    /// `resources_by_type` partition) goes as one batch of two statements,
    /// and the fault seam refuses it as `Invalid` without sending it: a node
    /// that is sent a batch it refuses leaves its statements out of the audit
    /// log, which the CI audit of the schema job reads as a possible DELETE.
    /// Were the batch tried again, the seam would let the second try through
    /// to the node, which would apply it, so `batch == 1` and `Permanent`
    /// show a single try. The server's own `Invalid` is covered, for a single
    /// statement, by `an_invalid_index_unit_fails_the_delta_as_permanent`.
    #[tokio::test]
    async fn an_invalid_index_batch_is_tried_once() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let tenant = hardening_tenant("invalid-batch");
        let key = RowKey {
            tenant_id: tenant.tenant_id().as_str(),
            resource_type: "Patient",
            id: "p",
        };
        let lu1 = Utc::now();
        let lu2 = lu1 + chrono::Duration::milliseconds(1);
        let x1 = IndexKey::ResourcesByType;
        let delta = index_delta(
            &[(&x1, lu1)],
            VersionKeys {
                version_id: 2,
                last_updated: lu2,
                fhir_version: crate::backends::cassandra::test_support::test_fhir_version()
                    .as_mime_param(),
                keys: std::slice::from_ref(&x1),
            },
        );
        let batches = index_batches(&key, &delta, 1).batches;
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].len(), 2);
        backend.session.inject_fault(
            StatementKind::Write,
            "INSERT INTO resources_by_type",
            Fault::FailWithInvalid,
        );
        let counted = backend.statement_counts();
        let outcome = backend
            .send_index_batch(
                &batches[0],
                POST_CAS_WRITE_TRIES,
                tokio::time::Instant::now() + Duration::from_secs(60),
                RefusalLog::Error,
                DeltaWriter::Request,
            )
            .await;
        let spent = backend.statement_counts().since(&counted);
        assert_eq!(outcome, Err(WriteFailure::Permanent), "{spent}");
        assert_eq!(spent.batch, 1, "{spent}");
    }

    /// Opts in to the full-size node test of the byte cut, which writes about
    /// 98,000 rows (`the_largest_update_of_one_partition_is_cut_by_bytes_and_lands`).
    const LARGE: &str = "HFS_TEST_CASSANDRA_LARGE";

    /// ADR-aacruzgon-0089, in every run: the node refuses a message over its
    /// limit (16 MiB by default, less on a heap under 640 MiB), and the byte
    /// cut keeps every piece under it. One unit of 65,536 copies of one
    /// 269-byte insert (a 64-byte tenant, a 64-character id, a 46-character
    /// code: the audit's sizes), built by hand, since a real delta never
    /// repeats a key. Its first 65,535 statements, a piece cut by count
    /// alone, are a 17 MB message the node refuses as `Invalid`;
    /// `write_index_delta` cuts the unit by bytes and every piece lands. The
    /// node keeps one row, so later scans of the index tables pay nothing
    /// for it.
    #[tokio::test]
    async fn a_unit_over_the_piece_bytes_lands_and_a_count_cut_piece_is_refused() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        // Plants an index row with no resource: the post-suite check skips `test-planted-`.
        let mut tenant = format!("test-planted-piece-node-{}", Uuid::new_v4().simple());
        while tenant.len() < crate::tenant::MAX_TENANT_ID_LEN {
            tenant.push('x');
        }
        let id = "b".repeat(64);
        let key = RowKey {
            tenant_id: &tenant,
            resource_type: "Patient",
            id: &id,
        };
        let row = IndexKey::TokenSystem {
            param: "identifier".to_string(),
            system: "s".to_string(),
            code: "c".repeat(46),
        };
        let lu = Utc::now();
        let ts = write_ts_of(lu);
        let delta = IndexDelta {
            version_id: 1,
            fhir_version: crate::backends::cassandra::test_support::test_fhir_version()
                .as_mime_param(),
            units: vec![IndexUnit {
                inserts: vec![(&row, lu); MAX_BATCH_STATEMENTS + 1],
                deletes: Vec::new(),
            }],
        };
        let statements = unit_statements(&key, &delta, &delta.units[0], ts);
        let count_cut = &statements[..MAX_BATCH_STATEMENTS];
        assert!(
            wire_bytes(count_cut) > 16 * 1024 * 1024,
            "{} bytes",
            wire_bytes(count_cut)
        );

        // The node's limit: a piece cut by count alone is refused.
        let error = backend
            .session
            .batch(count_cut.to_vec())
            .await
            .expect_err("a message over 16 MiB");
        assert!(is_invalid(&error), "{error:?}");
        assert!(
            format!("{error:?}").contains("exceeds allowed maximum"),
            "{error:?}"
        );

        // The byte cut: every piece within 8 MiB, every one confirmed.
        let outcome = backend
            .write_index_delta(&key, &delta, ts, POST_CAS_WRITE_TRIES)
            .await;
        assert_eq!(outcome.result, Ok(()), "{}", outcome.stats);
        assert!(outcome.stats.batches >= 3, "{}", outcome.stats);
        assert!(
            outcome.stats.largest_batch_bytes <= MAX_PIECE_BYTES as u64,
            "{}",
            outcome.stats
        );
        let rows = backend
            .session
            .rows(
                "SELECT version_id FROM token_system_index \
                 WHERE tenant_id = ? AND resource_type = ? AND param = ? AND system = ?",
                vec![
                    Value::from(tenant.as_str()),
                    Value::from("Patient"),
                    Value::from("identifier"),
                    Value::from("s"),
                ],
                StatementKind::Read,
            )
            .await
            .expect("token_system_index");
        assert_eq!(rows.len(), 1, "one row, written 65,536 times");
    }

    /// ADR-aacruzgon-0089 (the audit's B1): the largest update a valid
    /// resource can make in one partition. A 64-byte tenant
    /// (`MAX_TENANT_ID_LEN`), a 64-character id and 32,768 identifiers of
    /// one system, with codes as long as the 8 MiB CAS bound accepts, then
    /// 32,768 new ones: a 65,536-statement `token_system_index` unit of over
    /// 16 MiB. Cut by count alone, its first 65,535-statement piece is a
    /// message the node refuses (`OversizedCQLMessageException`), so the
    /// update answers `Ok("2")` with its rows left at version 1 and the
    /// intent kept. Cut by `MAX_PIECE_BYTES` too, the create and the update
    /// both write every row at their version and clear the intent.
    ///
    /// **Opt in, with `HFS_TEST_CASSANDRA_LARGE=1`.** Each run leaves about
    /// 98,000 index rows and as many tombstones (every identifier has a row
    /// in three token tables), and the consistency and checkpoint tests scan
    /// whole index tables, so every later run on the same node would be
    /// slower. CI runs it once, in the FHIR versions job's last lib run, on
    /// that job's own node.
    /// `a_unit_over_the_piece_bytes_lands_and_a_count_cut_piece_is_refused`
    /// shows the same limit in every run, with one row.
    #[tokio::test]
    async fn the_largest_update_of_one_partition_is_cut_by_bytes_and_lands() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        if std::env::var(LARGE).ok().as_deref() != Some("1") {
            eprintln!(
                "not run: set {LARGE}=1 on a node of the run's own (it leaves about 98,000 \
                 rows and as many tombstones)"
            );
            return;
        }
        let mut name = format!("test-piece-bytes-{}", Uuid::new_v4().simple());
        while name.len() < crate::tenant::MAX_TENANT_ID_LEN {
            name.push('x');
        }
        let tenant = TenantContext::new(
            TenantId::new(name.clone()),
            TenantPermissions::full_access(),
        );
        let id = "b".repeat(64);
        let code = |tag: char, i: usize, len: usize| {
            let mut code = format!("{tag}{i}");
            while code.len() < len {
                code.push('c');
            }
            code
        };
        let identifiers = |tag: char, len: usize| -> Vec<serde_json::Value> {
            (0..32_768)
                .map(|i| json!({"system": "s", "value": code(tag, i, len)}))
                .collect()
        };
        let version = crate::backends::cassandra::test_support::test_fhir_version();
        // The longest code the CAS bound accepts (46 under R4).
        let mut chosen = None;
        for len in (40..=48).rev() {
            let body =
                json!({"resourceType": "Patient", "id": id, "identifier": identifiers('a', len)});
            let before = backend.cas_stats();
            match backend.create(&tenant, "Patient", body, version).await {
                Ok(created) => {
                    let stats = backend.cas_stats().since(&before);
                    assert_eq!(
                        stats.post_cas_failures, 0,
                        "the create's index rows: {stats}"
                    );
                    chosen = Some((len, created));
                    break;
                }
                Err(crate::error::StorageError::Validation(_)) => continue,
                Err(other) => panic!("a {len}-character code: {other:?}"),
            }
        }
        let (len, created) = chosen.expect("a code length the CAS bound accepts");

        // The update's unit is over the node's message limit (16 MiB by
        // default), so a 65,535-statement piece of it would be refused.
        let old_keys: Vec<IndexKey> = (0..32_768)
            .map(|i| IndexKey::TokenSystem {
                param: "identifier".to_string(),
                system: "s".to_string(),
                code: code('a', i, len),
            })
            .collect();
        let new_keys: Vec<IndexKey> = (0..32_768)
            .map(|i| IndexKey::TokenSystem {
                param: "identifier".to_string(),
                system: "s".to_string(),
                code: code('z', i, len),
            })
            .collect();
        let lu = Utc::now();
        let previous: Vec<(&IndexKey, DateTime<Utc>)> = old_keys.iter().map(|k| (k, lu)).collect();
        let delta = index_delta(
            &previous,
            VersionKeys {
                version_id: 2,
                last_updated: lu,
                fhir_version: version.as_mime_param(),
                keys: &new_keys,
            },
        );
        let row_key = RowKey {
            tenant_id: &name,
            resource_type: "Patient",
            id: &id,
        };
        let statements = unit_statements(&row_key, &delta, &delta.units[0], write_ts_of(lu));
        assert_eq!(statements.len(), 65_536);
        eprintln!(
            "[piece-bytes code_len={len} unit_bytes={} count_cut_piece_bytes={}]",
            wire_bytes(&statements),
            wire_bytes(&statements[..MAX_BATCH_STATEMENTS])
        );
        assert!(
            wire_bytes(&statements[..MAX_BATCH_STATEMENTS]) > 16 * 1024 * 1024,
            "a full count-cut piece is over the node's message limit"
        );

        let before = backend.cas_stats();
        let updated = backend
            .update(
                &tenant,
                &created,
                json!({"resourceType": "Patient", "id": id, "identifier": identifiers('z', len), "active": true}),
            )
            .await
            .expect("update");
        assert_eq!(updated.version_id(), "2");
        let stats = backend.cas_stats().since(&before);
        assert_eq!(
            stats.post_cas_failures, 0,
            "every index batch confirmed and the intent deleted: {stats}"
        );
        let rows = backend
            .session
            .rows(
                "SELECT version_id FROM token_system_index \
                 WHERE tenant_id = ? AND resource_type = ? AND param = ? AND system = ?",
                vec![
                    Value::from(name.as_str()),
                    Value::from("Patient"),
                    Value::from("identifier"),
                    Value::from("s"),
                ],
                StatementKind::Read,
            )
            .await
            .expect("token_system_index");
        let versions: Vec<i32> = rows
            .iter()
            .map(|row| row.get_r_by_name("version_id").unwrap())
            .collect();
        assert_eq!(
            versions.len(),
            32_768,
            "the old rows deleted, the new inserted"
        );
        assert!(versions.iter().all(|&v| v == 2), "every row at version 2");
    }

    /// ADR-aacruzgon-0089: a batch over the statement limit, which the
    /// session refuses before sending it, fails as `Permanent` after one try
    /// (the `Retry` path ends in `TriesExhausted`), with nothing counted, so
    /// a writer keeps the intent and never retries a send that cannot
    /// succeed. `index_batches` never builds such a batch, so the test hands
    /// `send_index_batch` one unit's statements directly.
    #[tokio::test]
    async fn a_batch_over_the_statement_limit_fails_as_permanent() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let lu = Utc::now();
        let next: Vec<IndexKey> = (0..=MAX_BATCH_STATEMENTS)
            .map(|i| IndexKey::TokenSystem {
                param: "identifier".to_string(),
                system: "s".to_string(),
                code: i.to_string(),
            })
            .collect();
        let delta = index_delta(
            &[],
            VersionKeys {
                version_id: 1,
                last_updated: lu,
                fhir_version: crate::backends::cassandra::test_support::test_fhir_version()
                    .as_mime_param(),
                keys: &next,
            },
        );
        assert_eq!(delta.units.len(), 1);
        let key = RowKey {
            tenant_id: "test-over-the-limit",
            resource_type: "Patient",
            id: "p",
        };
        let statements = unit_statements(&key, &delta, &delta.units[0], write_ts_of(lu));
        assert_eq!(statements.len(), 65_536);
        let counted = backend.statement_counts();
        let outcome = backend
            .send_index_batch(
                &statements,
                POST_CAS_WRITE_TRIES,
                tokio::time::Instant::now() + Duration::from_secs(60),
                RefusalLog::Error,
                DeltaWriter::Request,
            )
            .await;
        let spent = backend.statement_counts().since(&counted);
        assert_eq!(outcome, Err(WriteFailure::Permanent), "{spent}");
        assert_eq!(spent.total(), 0, "nothing sent: {spent}");
    }

    /// IW17, RW9: a post-CAS write the node refuses as `Invalid` is tried
    /// once, not `tries` times. A partition key over 65,535 bytes is refused
    /// at execute time, so nothing is written.
    #[tokio::test]
    async fn an_invalid_post_cas_write_is_tried_once() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let tenant = format!("test-invalid-{}", "x".repeat(70_000));
        let values = vec![
            Value::from(tenant),
            Value::from("Patient"),
            Value::from(Utc::now()),
            Value::from("p"),
            Value::from(1_i32),
            Value::from("4.0"),
            Value::from(1_i64),
        ];
        let counted = backend.statement_counts();
        let outcome = backend
            .write_with_retries(
                INSERT_RESOURCES_BY_TYPE.as_str(),
                values,
                "index row",
                POST_CAS_WRITE_TRIES,
                RefusalLog::Error,
            )
            .await;
        let spent = backend.statement_counts().since(&counted);
        assert_eq!(outcome, Err(WriteFailure::Permanent), "{spent}");
        assert_eq!(spent.write, 1, "{spent}");
    }

    /// IW17: `write_index_delta` passes an `Invalid` unit's `Permanent` up
    /// instead of folding it into `TriesExhausted`. One insert and no delete
    /// is one statement, never a batch (`CassandraSession::batch` sends a lone
    /// statement as a plain write), so the node refuses a single statement (a
    /// partition key over 65,535 bytes) and nothing is written.
    #[tokio::test]
    async fn an_invalid_index_unit_fails_the_delta_as_permanent() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let tenant = format!("test-invalid-{}", "x".repeat(70_000));
        let key = RowKey {
            tenant_id: &tenant,
            resource_type: "Patient",
            id: "p",
        };
        let keys = [IndexKey::ResourcesByType];
        let delta = index_delta(
            &[],
            VersionKeys {
                version_id: 1,
                last_updated: Utc::now(),
                fhir_version: crate::backends::cassandra::test_support::test_fhir_version()
                    .as_mime_param(),
                keys: &keys,
            },
        );
        let counted = backend.statement_counts();
        let outcome = backend
            .write_index_delta(&key, &delta, 1, POST_CAS_WRITE_TRIES)
            .await;
        let spent = backend.statement_counts().since(&counted);
        assert_eq!(outcome.result, Err(WriteFailure::Permanent), "{spent}");
        assert_eq!((spent.write, spent.batch), (1, 0), "{spent}");
    }

    /// An update whose new `resources_by_type` row fails all three tries
    /// keeps the old row: its delete travels in the same batch (IW9 B), so
    /// it is not applied either, the live resource stays counted, and the
    /// write succeeds with I1 left for the sweeper (G23). Reproduced first by
    /// W3 (L2b): before this, the delete still ran and the id vanished from
    /// `resources_by_type` at version 2. The fault names the insert and
    /// matches the batch that holds it; it reports a `BATCH_LOG` timeout,
    /// which IW15 retries.
    #[tokio::test]
    async fn a_failed_index_insert_keeps_the_old_row_and_the_intent() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let tenant = tenant_context("index-insert");
        backend
            .create(
                &tenant,
                "Patient",
                patient(),
                crate::backends::cassandra::test_support::test_fhir_version(),
            )
            .await
            .unwrap();
        let row1 = current(&backend, &tenant).await;
        let (json, data) = normalized_body("update", "Patient", "p", patient()).unwrap();
        let keys = backend.index_keys_of(tenant.tenant_id().as_str(), "Patient", &json);
        let k = row1.keys().unwrap().len() as u64;
        assert!(k > 1, "the index rows go as a batch");
        let plan = CasPlan::update(PreviousVersion::from_row(&row1).unwrap(), json, data, keys);
        for _ in 0..POST_CAS_WRITE_TRIES {
            backend.session.inject_fault(
                StatementKind::Write,
                "INSERT INTO resources_by_type",
                Fault::TimeOutWithoutApplying,
            );
        }
        let (before, counted) = (backend.cas_stats(), backend.statement_counts());
        let mut request = backend.cas_request("update", key_of(&tenant));
        let applied = applied_of(backend.run_cas(&mut request, plan).await.unwrap());
        assert_eq!(applied.version_id, 2);
        assert!(!applied.post_cas_complete && !applied.superseded);
        let stats = backend.cas_stats().since(&before);
        let spent = backend.statement_counts().since(&counted);
        assert_eq!((stats.applied, stats.post_cas_failures), (1, 1));
        // V3, I1, V1 sent alone; three tries of the one batch holding the
        // `k` inserts and `k` deletes, X1's among them, none applied (IW16);
        // the fresh intent in place of I2.
        assert_eq!((spent.write, spent.cas), (4, 1), "{spent}");
        assert_eq!((spent.batch, spent.batched), (3, 6 * k), "{spent}");

        // The old row is still there, at version 1's `last_updated`.
        let by_type = backend
            .session
            .rows(
                "SELECT last_updated, id, version_id FROM resources_by_type \
                 WHERE tenant_id = ? AND resource_type = ?",
                vec![
                    Value::from(tenant.tenant_id().as_str()),
                    Value::from("Patient"),
                ],
                StatementKind::Read,
            )
            .await
            .expect("resources_by_type");
        let by_type: Vec<(DateTime<Utc>, String, i32)> = by_type
            .iter()
            .map(|row| {
                (
                    row.get_r_by_name("last_updated").unwrap(),
                    row.get_r_by_name("id").unwrap(),
                    row.get_r_by_name("version_id").unwrap(),
                )
            })
            .collect();
        assert_eq!(by_type, vec![(row1.last_updated, "p".to_string(), 1)]);
        assert_eq!(backend.count(&tenant, Some("Patient")).await.unwrap(), 1);

        // I1 is left for the sweeper.
        let intent = &request.attempts[0].intent;
        let intents = backend
            .session
            .rows(
                "SELECT version_id FROM pending_index_writes \
                 WHERE bucket = ? AND shard = ? AND enqueued_at = ? \
                 AND tenant_id = ? AND resource_type = ? AND id = ?",
                vec![
                    Value::from(intent.bucket.as_str()),
                    Value::from(intent.shard),
                    Value::from(intent.enqueued_at),
                    Value::from(tenant.tenant_id().as_str()),
                    Value::from("Patient"),
                    Value::from("p"),
                ],
                StatementKind::Read,
            )
            .await
            .expect("pending_index_writes");
        let versions: Vec<i32> = intents
            .iter()
            .map(|row| row.get_r_by_name("version_id").unwrap())
            .collect();
        assert_eq!(versions, vec![2]);
    }

    /// The `version_id` of every `resources_by_type` row of the tenant's
    /// Patients, newest `last_updated` first.
    async fn by_type_versions(backend: &CassandraBackend, tenant: &TenantContext) -> Vec<i32> {
        backend
            .session
            .rows(
                "SELECT version_id FROM resources_by_type \
                 WHERE tenant_id = ? AND resource_type = ?",
                vec![
                    Value::from(tenant.tenant_id().as_str()),
                    Value::from("Patient"),
                ],
                StatementKind::Read,
            )
            .await
            .expect("resources_by_type")
            .iter()
            .map(|row| row.get_r_by_name("version_id").unwrap())
            .collect()
    }

    /// IW15: an index batch that times out with write type `BATCH` was
    /// written to the batchlog, which replays it, so it is not sent again;
    /// it is not taken as done either, so the write succeeds with its intent
    /// kept (G23). The fault applies the batch and then reports the timeout,
    /// as a node does when the replicas answer late: the row has moved, in
    /// one try.
    ///
    /// The update's batch spans `k` partitions (the type row's, and those of
    /// its token rows), so a real node can answer `BATCH` for it (see
    /// `Fault`, "On a batch").
    #[tokio::test]
    async fn a_batch_timeout_after_the_batchlog_is_not_retried_and_keeps_the_intent() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let tenant = tenant_context("in-batchlog");
        backend
            .create(
                &tenant,
                "Patient",
                patient(),
                crate::backends::cassandra::test_support::test_fhir_version(),
            )
            .await
            .unwrap();
        let row1 = current(&backend, &tenant).await;
        let (json, data) = normalized_body("update", "Patient", "p", patient()).unwrap();
        let keys = backend.index_keys_of(tenant.tenant_id().as_str(), "Patient", &json);
        let k = row1.keys().unwrap().len() as u64;
        assert!(k > 1, "the index rows go as a batch");
        let plan = CasPlan::update(PreviousVersion::from_row(&row1).unwrap(), json, data, keys);
        backend.session.inject_fault(
            StatementKind::Write,
            "INSERT INTO resources_by_type",
            Fault::ApplyThenTimeOut,
        );
        let (before, counted) = (backend.cas_stats(), backend.statement_counts());
        let mut request = backend.cas_request("update", key_of(&tenant));
        let applied = applied_of(backend.run_cas(&mut request, plan).await.unwrap());
        let stats = backend.cas_stats().since(&before);
        let spent = backend.statement_counts().since(&counted);
        assert_eq!(applied.version_id, 2);
        assert!(!applied.post_cas_complete, "not confirmed, so not complete");
        assert_eq!((stats.applied, stats.post_cas_failures), (1, 1));
        // V3, I1, V1 sent alone, the fresh intent; one try of the batch; no I2.
        assert_eq!((spent.write, spent.cas), (4, 1), "{spent}");
        assert_eq!((spent.batch, spent.batched), (1, 2 * k), "one try: {spent}");
        assert_eq!(
            by_type_versions(&backend, &tenant).await,
            vec![2],
            "applied"
        );
        assert_eq!(backend.count(&tenant, Some("Patient")).await.unwrap(), 1);
        let intent = &request.attempts[0].intent;
        let intents = backend
            .session
            .rows(
                "SELECT version_id FROM pending_index_writes \
                 WHERE bucket = ? AND shard = ? AND enqueued_at = ? \
                 AND tenant_id = ? AND resource_type = ? AND id = ?",
                vec![
                    Value::from(intent.bucket.as_str()),
                    Value::from(intent.shard),
                    Value::from(intent.enqueued_at),
                    Value::from(tenant.tenant_id().as_str()),
                    Value::from("Patient"),
                    Value::from("p"),
                ],
                StatementKind::Read,
            )
            .await
            .expect("pending_index_writes");
        assert_eq!(intents.len(), 1, "the intent is kept for the sweeper");
    }

    fn version() -> FhirVersion {
        crate::backends::cassandra::test_support::test_fhir_version()
    }

    const SYS: &str = "http://example.org/ids";
    const B0: i64 = 325_987_200_000; // 1980-05-01T00:00:00Z
    const B1: i64 = 326_073_600_000; // 1980-05-02T00:00:00Z

    /// `"sha256:"` and the lowercase hex of SHA-256 over `value`'s bytes.
    fn digest(value: &str) -> String {
        use sha2::{Digest, Sha256};
        let hex: String = Sha256::digest(value.as_bytes())
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect();
        format!("sha256:{hex}")
    }

    /// `n` bytes of `c`.
    fn long(n: usize, c: char) -> String {
        c.to_string().repeat(n)
    }

    /// Rows of `cql` for `(tenant, Patient, param, …)`, as `(id, version_id)`.
    async fn tag_rows(
        backend: &CassandraBackend,
        cql: &str,
        values: Vec<Value>,
    ) -> Vec<(String, i32)> {
        backend
            .session
            .rows(cql, values, StatementKind::Read)
            .await
            .expect("index rows")
            .iter()
            .map(|row| {
                (
                    row.get_r_by_name("id").unwrap(),
                    row.get_r_by_name("version_id").unwrap(),
                )
            })
            .collect()
    }

    /// IW7 with real keys (gate): an update that keeps the birth date leaves
    /// its `date_index` and `date_index_by_end` rows, re-tagged with the new
    /// version at the new write time, and moves the token rows.
    #[tokio::test]
    async fn a_kept_birth_date_survives_an_update() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let tenant = tenant_context("birthdate");
        let t = tenant.tenant_id().as_str();
        let created = backend
            .create(
                &tenant,
                "Patient",
                json!({"resourceType":"Patient","id":"p","gender":"male","birthDate":"1980-05-01"}),
                version(),
            )
            .await
            .unwrap();
        backend
            .update(
                &tenant,
                &created,
                json!({"resourceType":"Patient","id":"p","gender":"female","birthDate":"1980-05-01"}),
            )
            .await
            .unwrap();
        let r1 = current(&backend, &tenant).await;
        assert_eq!(r1.version_id, 2);
        let ts2 = write_ts_of(r1.last_updated);

        let date_rows = |table: &'static str, first: &'static str, second: &'static str| {
            let backend = &backend;
            async move {
                let rows = backend
                    .session
                    .rows(
                        &format!(
                            "SELECT id, {first}, {second}, version_id, \
                             WRITETIME(version_id) AS written FROM {table} \
                             WHERE tenant_id = ? AND resource_type = ? AND param = ?"
                        ),
                        vec![
                            Value::from(t),
                            Value::from("Patient"),
                            Value::from("birthdate"),
                        ],
                        StatementKind::Read,
                    )
                    .await
                    .expect("date rows");
                rows.iter()
                    .map(|row| {
                        let at = |name: &str| {
                            let at: DateTime<Utc> = row.get_r_by_name(name).unwrap();
                            at.timestamp_millis()
                        };
                        let id: String = row.get_r_by_name("id").unwrap();
                        let version_id: i32 = row.get_r_by_name("version_id").unwrap();
                        let written: i64 = row.get_r_by_name("written").unwrap();
                        (id, at(first), at(second), version_id, written)
                    })
                    .collect::<Vec<_>>()
            }
        };
        assert_eq!(
            date_rows("date_index", "start", "end").await,
            vec![("p".to_string(), B0, B1, 2, ts2)]
        );
        assert_eq!(
            date_rows("date_index_by_end", "end", "start").await,
            vec![("p".to_string(), B1, B0, 2, ts2)]
        );

        let token = |code: &'static str| {
            tag_rows(
                &backend,
                "SELECT id, version_id FROM token_code_index \
                 WHERE tenant_id = ? AND resource_type = ? AND param = ? AND code = ?",
                vec![
                    Value::from(t),
                    Value::from("Patient"),
                    Value::from("gender"),
                    Value::from(code),
                ],
            )
        };
        assert_eq!(token("male").await, vec![], "the old token row is gone");
        assert_eq!(token("female").await, vec![("p".to_string(), 2)]);
        assert_consistent(&check(&backend, t).await);
    }

    /// The `(code, id, version_id)` rows of one partition of an Observation
    /// `code` token table: `tenant_id`, `resource_type` and `param` plus
    /// `keys`, the rest of the table's partition key, so no read needs
    /// `ALLOW FILTERING` (`schema.cql`, the statement rules).
    async fn code_token_rows(
        backend: &CassandraBackend,
        t: &str,
        table: &str,
        keys: &[(&str, &str)],
    ) -> Vec<(String, String, i32)> {
        let mut cql = format!(
            "SELECT code, id, version_id FROM {table} \
             WHERE tenant_id = ? AND resource_type = ? AND param = ?"
        );
        let mut values = vec![
            Value::from(t),
            Value::from("Observation"),
            Value::from("code"),
        ];
        for (column, value) in keys {
            cql.push_str(&format!(" AND {column} = ?"));
            values.push(Value::from(*value));
        }
        let mut rows: Vec<(String, String, i32)> = backend
            .session
            .rows(&cql, values, StatementKind::Read)
            .await
            .expect("token rows")
            .iter()
            .map(|row| {
                (
                    row.get_r_by_name("code").unwrap(),
                    row.get_r_by_name("id").unwrap(),
                    row.get_r_by_name("version_id").unwrap(),
                )
            })
            .collect();
        rows.sort();
        rows
    }

    /// `token_system_index`'s `(code, http://loinc.org)` partition.
    async fn loinc_system_rows(backend: &CassandraBackend, t: &str) -> Vec<(String, String, i32)> {
        code_token_rows(backend, t, "token_system_index", &[("system", LOINC)]).await
    }

    /// `token_code_index`'s partition for `code`, then
    /// `token_system_code_index`'s for `(http://loinc.org, code)`.
    async fn loinc_code_rows(
        backend: &CassandraBackend,
        t: &str,
        code: &str,
    ) -> [Vec<(String, String, i32)>; 2] {
        [
            code_token_rows(backend, t, "token_code_index", &[("code", code)]).await,
            code_token_rows(
                backend,
                t,
                "token_system_code_index",
                &[("system", LOINC), ("code", code)],
            )
            .await,
        ]
    }

    const LOINC: &str = "http://loinc.org";

    /// ADR-aacruzgon-0091 on a node: a Coding with a system and an empty code
    /// writes its `token_system_index` row with code `''`, and no code row;
    /// an update to a real code deletes that row and writes the code's rows;
    /// a delete removes them. The REST layer removes `"code": ""` before a
    /// write (`drop_empty_elements`), so this goes through the storage API.
    #[tokio::test]
    async fn a_system_with_an_empty_code_keeps_its_system_row() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let tenant = tenant_context("system-only");
        let t = tenant.tenant_id().as_str();
        let observation = |code: &str| {
            json!({"resourceType":"Observation","id":"o","status":"final",
                   "code":{"coding":[{"system":LOINC,"code":code}]}})
        };
        let row = |code: &str, v: i32| vec![(code.to_string(), "o".to_string(), v)];
        let none = || [vec![], vec![]];

        let created = backend
            .create(&tenant, "Observation", observation(""), version())
            .await
            .unwrap();
        assert_eq!(loinc_system_rows(&backend, t).await, row("", 1), "v1");
        for code in ["", "8480-6"] {
            assert_eq!(
                loinc_code_rows(&backend, t, code).await,
                none(),
                "v1 {code:?}"
            );
        }
        assert_consistent(&check(&backend, t).await);

        let updated = backend
            .update(&tenant, &created, observation("8480-6"))
            .await
            .unwrap();
        assert_eq!(loinc_system_rows(&backend, t).await, row("8480-6", 2), "v2");
        assert_eq!(
            loinc_code_rows(&backend, t, "8480-6").await,
            [row("8480-6", 2), row("8480-6", 2)]
        );
        assert_eq!(loinc_code_rows(&backend, t, "").await, none(), "v2");
        assert_consistent(&check(&backend, t).await);

        backend
            .update(&tenant, &updated, observation(""))
            .await
            .unwrap();
        assert_eq!(loinc_system_rows(&backend, t).await, row("", 3), "v3");
        for code in ["", "8480-6"] {
            assert_eq!(
                loinc_code_rows(&backend, t, code).await,
                none(),
                "v3 {code:?}"
            );
        }
        assert_consistent(&check(&backend, t).await);

        backend.delete(&tenant, "Observation", "o").await.unwrap();
        assert_eq!(loinc_system_rows(&backend, t).await, vec![], "deleted");
        assert_consistent(&check(&backend, t).await);
    }

    /// ADR-aacruzgon-0091 next to a real code of the same system: a
    /// CodeableConcept with codings `''` and `8480-6` of LOINC writes both
    /// `token_system_index` rows into the one `(code, LOINC)` partition, told
    /// apart by `code`; when only `8480-6` is left, the `''` row is deleted
    /// and the `8480-6` rows move to the new version.
    #[tokio::test]
    async fn an_empty_code_beside_a_real_code_of_its_system_shares_its_partition() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let tenant = tenant_context("system-only-mixed");
        let t = tenant.tenant_id().as_str();
        let observation = |codes: &[&str]| {
            let coding: Vec<_> = codes
                .iter()
                .map(|code| json!({"system": LOINC, "code": code}))
                .collect();
            json!({"resourceType":"Observation","id":"m","status":"final",
                   "code":{"coding":coding}})
        };
        let rows = |codes: &[&str], v: i32| -> Vec<(String, String, i32)> {
            codes
                .iter()
                .map(|code| (code.to_string(), "m".to_string(), v))
                .collect()
        };

        let created = backend
            .create(
                &tenant,
                "Observation",
                observation(&["", "8480-6"]),
                version(),
            )
            .await
            .unwrap();
        assert_eq!(
            loinc_system_rows(&backend, t).await,
            rows(&["", "8480-6"], 1),
            "v1: both rows, in one partition"
        );
        assert_eq!(
            loinc_code_rows(&backend, t, "8480-6").await,
            [rows(&["8480-6"], 1), rows(&["8480-6"], 1)]
        );
        assert_eq!(loinc_code_rows(&backend, t, "").await, [vec![], vec![]]);
        assert_consistent(&check(&backend, t).await);

        let updated = backend
            .update(&tenant, &created, observation(&["8480-6"]))
            .await
            .unwrap();
        assert_eq!(
            loinc_system_rows(&backend, t).await,
            rows(&["8480-6"], 2),
            "v2: the '' row is deleted"
        );
        assert_eq!(
            loinc_code_rows(&backend, t, "8480-6").await,
            [rows(&["8480-6"], 2), rows(&["8480-6"], 2)]
        );
        assert_consistent(&check(&backend, t).await);

        backend
            .update(&tenant, &updated, observation(&["8480-6", ""]))
            .await
            .unwrap();
        assert_eq!(
            loinc_system_rows(&backend, t).await,
            rows(&["", "8480-6"], 3),
            "v3: both again, in either order"
        );
        assert_consistent(&check(&backend, t).await);
    }

    /// IW9 B (gate): when one index batch fails every try, only its units are
    /// missing; the old `resources_by_type` row is kept, the other batches are
    /// written, and the intent stays for the sweeper.
    #[tokio::test]
    async fn a_failed_pair_batch_keeps_the_old_row_and_the_intent() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let tenant = tenant_context("pair-batch");
        let t = tenant.tenant_id().as_str();
        let body = json!({
            "resourceType": "Patient", "id": "p", "active": true,
            "identifier": (0..4)
                .map(|i| json!({"system": SYS, "value": format!("{i}{}", long(999, 'v'))}))
                .collect::<Vec<_>>(),
        });
        backend
            .create(&tenant, "Patient", body.clone(), version())
            .await
            .unwrap();
        let row1 = current(&backend, &tenant).await;
        let (json, data) = normalized_body("update", "Patient", "p", body).unwrap();
        let keys = backend.index_keys_of(t, "Patient", &json);
        let plan = CasPlan::update(PreviousVersion::from_row(&row1).unwrap(), json, data, keys);
        // The packing the writer will use; byte sizes do not depend on the
        // timestamp's value.
        let packed = index_batches(
            &key_of(&tenant),
            &index_delta(
                &plan.previous_rows(),
                plan.version_keys(row1.last_updated + chrono::Duration::milliseconds(1)),
            ),
            1,
        );
        let batches = packed.batches.len() as u64;
        assert!(batches >= 2, "{batches} batches");
        let n1 = packed
            .batches
            .iter()
            .find(|batch| {
                batch
                    .iter()
                    .any(|statement| statement.cql() == INSERT_RESOURCES_BY_TYPE.as_str())
            })
            .expect("the batch holding X1")
            .iter()
            .filter(|statement| statement.cql().starts_with("INSERT"))
            .count();
        for _ in 0..POST_CAS_WRITE_TRIES {
            backend.session.inject_fault(
                StatementKind::Write,
                "INSERT INTO resources_by_type",
                Fault::FailWithUnavailable,
            );
        }
        let since = Utc::now();
        let (before, counted) = (backend.cas_stats(), backend.statement_counts());
        let mut request = backend.cas_request("update", key_of(&tenant));
        let applied = applied_of(backend.run_cas(&mut request, plan).await.unwrap());
        let stats = backend.cas_stats().since(&before);
        let spent = backend.statement_counts().since(&counted);
        assert_eq!(applied.version_id, 2);
        assert!(!applied.post_cas_complete);
        assert_eq!(applied.index.batches, batches);
        assert_eq!((stats.applied, stats.post_cas_failures), (1, 1));
        assert_eq!((spent.write, spent.cas), (4, 1), "{spent}");
        assert_eq!(
            spent.batch,
            batches - 1 + u64::from(POST_CAS_WRITE_TRIES),
            "{spent}"
        );
        assert_eq!(
            by_type_versions(&backend, &tenant).await,
            vec![1],
            "the old row is kept"
        );
        assert_eq!(
            check(&backend, t).await.kinds(),
            expect(&[("missing_row", n1), ("stray_row", n1)]),
            "only the failed batch's units"
        );
        assert_eq!(
            backend.intent_versions(t, "Patient", "p", since).await,
            [2, 2]
        );
    }

    /// IW6 on every write path (ADR-aacruzgon-0079): a long value is hashed
    /// once when a key set is made, and a later write deletes the stored
    /// digests as they are.
    #[tokio::test]
    async fn a_long_value_is_hashed_once_on_every_write_path() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let tenant = tenant_context("hashed-once");
        let t = tenant.tenant_id().as_str();
        let long_value = |n: usize| format!("{n:x<1025}");
        let body = |id: &str, n: usize| {
            json!({
                "resourceType": "Patient", "id": id, "active": true,
                "identifier": [
                    {"system": SYS, "value": long_value(n)},
                    {"system": SYS, "value": "sha256:short"},
                ],
            })
        };
        let hashed_ok = |keys: &[IndexKey], n: usize| {
            let raw = long_value(n);
            let id = |code: &str| {
                [
                    IndexKey::TokenCode {
                        param: "identifier".into(),
                        code: code.into(),
                        system: SYS.into(),
                    },
                    IndexKey::TokenSystemCode {
                        param: "identifier".into(),
                        system: SYS.into(),
                        code: code.into(),
                    },
                    IndexKey::TokenSystem {
                        param: "identifier".into(),
                        system: SYS.into(),
                        code: code.into(),
                    },
                ]
            };
            for expected in id(&digest(&raw))
                .into_iter()
                .chain(id(&digest("sha256:short")))
            {
                assert!(keys.contains(&expected), "{expected:?}");
            }
            for key in keys {
                let texts: Vec<&str> = match key {
                    IndexKey::TokenCode { code, system, .. }
                    | IndexKey::TokenSystemCode { code, system, .. }
                    | IndexKey::TokenSystem { code, system, .. } => vec![code, system],
                    _ => vec![],
                };
                assert!(
                    texts
                        .iter()
                        .all(|text| *text != raw && *text != "sha256:short"),
                    "{key:?}"
                );
            }
        };
        let row_of = |id: &'static str| {
            let (backend, t) = (&backend, t);
            async move {
                backend
                    .read_resource_row(t, "Patient", id)
                    .await
                    .expect("R1")
                    .expect("a row")
            }
        };

        // 1. create.
        let before = backend.cas_stats();
        let a = backend
            .create(&tenant, "Patient", body("a", 1), version())
            .await
            .unwrap();
        let stats = backend.cas_stats().since(&before);
        let r1 = row_of("a").await;
        assert_eq!(stats.extractions, 1);
        assert_eq!(
            stats.cas_payload_bytes as usize,
            r1.data.as_deref().map_or(0, str::len) + r1.index_keys.as_ref().map_or(0, Vec::len)
        );
        hashed_ok(&r1.keys().unwrap(), 1);

        // 2. update.
        let before = backend.cas_stats();
        backend.update(&tenant, &a, body("a", 2)).await.unwrap();
        assert_eq!(backend.cas_stats().since(&before).extractions, 1);
        hashed_ok(&row_of("a").await.keys().unwrap(), 2);

        // 3. create_or_update creates, 4. updates.
        let before = backend.cas_stats();
        let (_, created) = backend
            .create_or_update(&tenant, "Patient", "b", body("b", 3), version())
            .await
            .unwrap();
        assert!(created);
        assert_eq!(backend.cas_stats().since(&before).extractions, 1);
        hashed_ok(&row_of("b").await.keys().unwrap(), 3);
        let before = backend.cas_stats();
        let (_, created) = backend
            .create_or_update(&tenant, "Patient", "b", body("b", 4), version())
            .await
            .unwrap();
        assert!(!created);
        assert_eq!(backend.cas_stats().since(&before).extractions, 1);
        hashed_ok(&row_of("b").await.keys().unwrap(), 4);

        // 5. delete, then revive.
        backend.delete(&tenant, "Patient", "b").await.unwrap();
        let before = backend.cas_stats();
        let (_, created) = backend
            .create_or_update(&tenant, "Patient", "b", body("b", 5), version())
            .await
            .unwrap();
        assert!(created, "a revive reports a create");
        assert_eq!(backend.cas_stats().since(&before).extractions, 1);
        hashed_ok(&row_of("b").await.keys().unwrap(), 5);

        assert_consistent(&check(&backend, t).await);
    }

    /// IW15: a batch the batchlog replays after a `BATCH_LOG` timeout, applied
    /// late, is tried again and confirmed; the late apply is not counted.
    #[tokio::test]
    async fn a_batchlog_timeout_applied_late_is_retried_and_confirmed() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let tenant = tenant_context("batchlog-late");
        let t = tenant.tenant_id().as_str();
        backend
            .create(&tenant, "Patient", patient(), version())
            .await
            .unwrap();
        let row1 = current(&backend, &tenant).await;
        let k = row1.keys().unwrap().len() as u64;
        let (json, data) = normalized_body("update", "Patient", "p", patient()).unwrap();
        let keys = backend.index_keys_of(t, "Patient", &json);
        let plan = CasPlan::update(PreviousVersion::from_row(&row1).unwrap(), json, data, keys);
        backend.session.inject_fault(
            StatementKind::Write,
            "INSERT INTO resources_by_type",
            Fault::ApplyLate {
                before: StatementKind::Write,
                write_type: TimeoutWriteType::BatchLog,
            },
        );
        let since = Utc::now();
        let (before, counted) = (backend.cas_stats(), backend.statement_counts());
        let mut request = backend.cas_request("update", key_of(&tenant));
        let applied = applied_of(backend.run_cas(&mut request, plan).await.unwrap());
        let stats = backend.cas_stats().since(&before);
        let spent = backend.statement_counts().since(&counted);
        assert!(applied.post_cas_complete);
        assert_eq!(stats.post_cas_failures, 0);
        // V3, I1, V1, I2; two tries of the batch, the seam's late send not counted.
        assert_eq!((spent.write, spent.cas), (4, 1), "{spent}");
        assert_eq!((spent.batch, spent.batched), (2, 4 * k), "{spent}");
        assert_eq!(by_type_versions(&backend, &tenant).await, vec![2]);
        assert_eq!(
            backend.intent_versions(t, "Patient", "p", since).await,
            Vec::<i32>::new()
        );
        assert_consistent(&check(&backend, t).await);
    }

    /// IW12: a write's index batches are never more than
    /// [`INDEX_BATCHES_IN_FLIGHT`] at once.
    #[tokio::test]
    async fn index_batches_in_flight_never_exceed_eight() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let tenant = tenant_context("in-flight");
        let t = tenant.tenant_id().as_str();
        let body = json!({
            "resourceType": "Patient", "id": "p", "active": true,
            "identifier": (0..20)
                .map(|i| json!({"system": SYS, "value": format!("{i:02}{}", long(998, 'v'))}))
                .collect::<Vec<_>>(),
        });
        let counted = backend.statement_counts();
        backend
            .create(&tenant, "Patient", body, version())
            .await
            .unwrap();
        let spent = backend.statement_counts().since(&counted);
        eprintln!("[index-batches-in-flight batches={}]", spent.batch);
        assert!(spent.batch >= 9, "{spent}");
        assert_eq!(
            backend.session.max_batches_in_flight(),
            INDEX_BATCHES_IN_FLIGHT
        );
        assert_consistent(&check(&backend, t).await);
    }

    /// IW1: a stored SearchParameter whose expression fails at run time is
    /// skipped and counted; the write goes ahead without its rows.
    #[tokio::test]
    async fn a_failing_search_parameter_is_skipped_and_counted() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let tenant = tenant_context("failing-param");
        let t = tenant.tenant_id().as_str();
        let url = format!(
            "http://example.org/SearchParameter/broken-{}",
            Uuid::new_v4()
        );
        backend
            .create(
                &tenant,
                "SearchParameter",
                json!({
                    "resourceType": "SearchParameter", "id": "broken", "url": url,
                    "name": "broken", "status": "active", "description": "fails at run time",
                    "code": "broken", "base": ["Patient"], "type": "token",
                    "expression": "Patient.name.single()"
                }),
                version(),
            )
            .await
            .unwrap();
        let before = backend.cas_stats();
        backend
            .create(
                &tenant,
                "Patient",
                json!({
                    "resourceType": "Patient", "id": "p", "gender": "male",
                    "name": [{"family": "One"}, {"family": "Two"}]
                }),
                version(),
            )
            .await
            .unwrap();
        let stats = backend.cas_stats().since(&before);
        assert_eq!(
            (
                stats.extractions,
                stats.extraction_failures,
                stats.extraction_fallbacks
            ),
            (1, 1, 0),
            "{stats}"
        );
        let keys = backend
            .read_resource_row(t, "Patient", "p")
            .await
            .unwrap()
            .unwrap()
            .keys()
            .unwrap();
        assert!(keys.contains(&IndexKey::TokenCode {
            param: "gender".into(),
            code: "male".into(),
            system: crate::search::IMPLICIT_TOKEN_SYSTEM.into(),
        }));
        assert!(!keys.iter().any(|key| matches!(key,
            IndexKey::TokenCode { param, .. } if param == "broken")));
        assert_consistent(
            &index_consistency(
                &backend,
                t,
                Scope::Tenant,
                ScanMode::Full,
                Registry::Changed,
            )
            .await,
        );
    }

    /// D6: a resource that cannot be extracted keeps only its type key, and
    /// nothing is sent to the node.
    #[tokio::test]
    async fn a_resource_that_cannot_be_extracted_keeps_only_its_type_key() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let (before, counted) = (backend.cas_stats(), backend.statement_counts());
        for body in [
            json!(["x"]),
            json!({"resourceType": "Observation", "id": "p"}),
        ] {
            assert_eq!(
                backend.index_keys_of("test-engine-fallback", "Patient", &body),
                vec![IndexKey::ResourcesByType]
            );
        }
        let stats = backend.cas_stats().since(&before);
        assert_eq!(
            (
                stats.extractions,
                stats.extraction_fallbacks,
                stats.extraction_failures
            ),
            (2, 2, 0)
        );
        assert_eq!(backend.statement_counts().since(&counted).total(), 0);
    }

    /// IW16: the index phase has one deadline over its tries and pauses.
    /// Every try fails at once here, so the 10 ms and 20 ms pauses are what
    /// take the time, and a 15 ms deadline ends the phase during the second
    /// pause: fewer than three tries, and the delta fails as
    /// `TriesExhausted`, left to the sweeper.
    #[tokio::test]
    async fn the_index_phase_stops_at_its_deadline() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let tenant = tenant_context("deadline");
        let key = key_of(&tenant);
        let lu1 = Utc::now();
        let lu2 = lu1 + chrono::Duration::milliseconds(1);
        let x1 = [IndexKey::ResourcesByType];
        let previous = [(&x1[0], lu1)];
        let delta = index_delta(
            &previous,
            VersionKeys {
                version_id: 2,
                last_updated: lu2,
                fhir_version: crate::backends::cassandra::test_support::test_fhir_version()
                    .as_mime_param(),
                keys: &x1,
            },
        );
        for _ in 0..POST_CAS_WRITE_TRIES {
            backend.session.inject_fault(
                StatementKind::Write,
                "INSERT INTO resources_by_type",
                Fault::TimeOutWithoutApplying,
            );
        }
        let counted = backend.statement_counts();
        let started = std::time::Instant::now();
        let outcome = backend
            .write_index_delta_within(
                &key,
                &delta,
                write_ts_of(lu2),
                POST_CAS_WRITE_TRIES,
                Duration::from_millis(15),
                RefusalLog::Error,
                DeltaWriter::Request,
            )
            .await;
        let elapsed = started.elapsed();
        let spent = backend.statement_counts().since(&counted);
        assert_eq!(outcome.result, Err(WriteFailure::TriesExhausted));
        assert!(
            (1..u64::from(POST_CAS_WRITE_TRIES)).contains(&spent.batch),
            "{spent}"
        );
        assert!(elapsed < Duration::from_secs(1), "{elapsed:?}");
        assert_eq!(outcome.stats.batches, 1, "packed once, whatever its tries");
    }

    /// The test above for repair's writer, on a paused clock stepped by hand,
    /// so a busy runner cannot move the deadline out of the second pause
    /// (on a real clock, a runner that wakes the writer from its first 10 ms
    /// pause only after 15 ms takes the `Ok(results)` branch, and the line is
    /// not logged). Try 1 fails and the writer pauses 10 ms; at 12 ms try 2
    /// fails and it pauses 20 ms; at 18 ms, past the 15 ms deadline and inside
    /// that pause, the phase ends. The repair's deadline line is logged once,
    /// the request path's "dropped and left for the sweeper" never
    /// ([`DeltaWriter::Repair`]), and no third try is sent. Nothing waits on
    /// the node while the clock is paused, so no driver timeout fires. The
    /// line depends on the writer alone, so the three tries (repair uses one)
    /// change nothing.
    #[tokio::test]
    #[tracing_test::traced_test]
    async fn the_repair_writer_logs_its_own_deadline_line() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let tenant = tenant_context("repair-deadline");
        let key = key_of(&tenant);
        let lu1 = Utc::now();
        let lu2 = lu1 + chrono::Duration::milliseconds(1);
        let x1 = [IndexKey::ResourcesByType];
        let previous = [(&x1[0], lu1)];
        let delta = index_delta(
            &previous,
            VersionKeys {
                version_id: 2,
                last_updated: lu2,
                fhir_version: crate::backends::cassandra::test_support::test_fhir_version()
                    .as_mime_param(),
                keys: &x1,
            },
        );
        for _ in 0..POST_CAS_WRITE_TRIES {
            backend.session.inject_fault(
                StatementKind::Write,
                "INSERT INTO resources_by_type",
                Fault::TimeOutWithoutApplying,
            );
        }
        let counted = backend.statement_counts();
        tokio::time::pause();
        let phase = backend.write_index_delta_within(
            &key,
            &delta,
            write_ts_of(lu2),
            POST_CAS_WRITE_TRIES,
            Duration::from_millis(15),
            RefusalLog::Error,
            DeltaWriter::Repair,
        );
        let mut phase = std::pin::pin!(phase);
        assert!(
            futures::poll!(phase.as_mut()).is_pending(),
            "try 1 failed; in the 10 ms pause"
        );
        // 12 ms: past the 10 ms pause (timers round up to the next 1 ms
        // tick), before the 15 ms deadline.
        tokio::time::advance(Duration::from_millis(12)).await;
        assert!(
            futures::poll!(phase.as_mut()).is_pending(),
            "try 2 failed; in the 20 ms pause"
        );
        assert_eq!(backend.statement_counts().since(&counted).batch, 2);
        // 18 ms: past the deadline, inside the 20 ms pause (which ends at 32 ms).
        tokio::time::advance(Duration::from_millis(6)).await;
        let outcome = phase.await;
        assert_eq!(outcome.result, Err(WriteFailure::TriesExhausted));
        let count = |text: &str| -> usize {
            let n = std::cell::Cell::new(0);
            logs_assert(|lines: &[&str]| {
                n.set(lines.iter().filter(|line| line.contains(text)).count());
                Ok(())
            });
            n.get()
        };
        assert_eq!(count("the repair's index phase passed its deadline"), 1);
        assert_eq!(count("dropped and left for the sweeper"), 0);
        assert_eq!(
            backend.statement_counts().since(&counted).batch,
            2,
            "no third try"
        );
    }

    /// IW16: a stall past both the phase's deadline and the retry pause must
    /// not start another try. The tokio clock is paused after the backend is
    /// up, and the writer is polled by hand: try 1 fails at once (a fault, no
    /// node), the writer waits out its 10 ms pause, the clock then moves a
    /// whole second with the writer not polled (the stall), and it is polled
    /// again. `tokio::time::timeout` polls its future before its timer, so
    /// without a check of the deadline before each try, that poll sends try
    /// 2. Nothing here reaches the node, so the paused clock has no request
    /// timeout to fire.
    #[tokio::test]
    async fn a_stalled_index_phase_starts_no_try_after_its_deadline() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let tenant = tenant_context("stalled");
        let key = key_of(&tenant);
        let lu1 = Utc::now();
        let lu2 = lu1 + chrono::Duration::milliseconds(1);
        let x1 = [IndexKey::ResourcesByType];
        let previous = [(&x1[0], lu1)];
        let delta = index_delta(
            &previous,
            VersionKeys {
                version_id: 2,
                last_updated: lu2,
                fhir_version: crate::backends::cassandra::test_support::test_fhir_version()
                    .as_mime_param(),
                keys: &x1,
            },
        );
        for _ in 0..POST_CAS_WRITE_TRIES {
            backend.session.inject_fault(
                StatementKind::Write,
                "INSERT INTO resources_by_type",
                Fault::TimeOutWithoutApplying,
            );
        }
        let counted = backend.statement_counts();
        tokio::time::pause();
        let phase = backend.write_index_delta_within(
            &key,
            &delta,
            write_ts_of(lu2),
            POST_CAS_WRITE_TRIES,
            Duration::from_millis(15),
            RefusalLog::Error,
            DeltaWriter::Request,
        );
        let mut phase = std::pin::pin!(phase);
        assert!(
            futures::poll!(phase.as_mut()).is_pending(),
            "try 1 failed, and the writer waits out its pause"
        );
        assert_eq!(backend.statement_counts().since(&counted).batch, 1);
        // The stall: the deadline (15 ms) and the pause (10 ms) both pass
        // while the writer is not polled.
        tokio::time::advance(Duration::from_secs(1)).await;
        let outcome = phase.await;
        let spent = backend.statement_counts().since(&counted);
        assert_eq!(outcome.result, Err(WriteFailure::TriesExhausted));
        assert_eq!(spent.batch, 1, "no try starts past the deadline: {spent}");
    }

    /// A superseded attempt, found by the pre-read check: the row is past
    /// the attempt's target, and row `V` (R3) carries its `write_id`. The
    /// write is ours, with steps 4 and 5 skipped and the intent left.
    #[tokio::test]
    async fn a_superseded_earlier_attempt_is_ours_with_its_rows_left_to_the_sweeper() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let tenant = tenant_context("superseded");
        backend
            .create(
                &tenant,
                "Patient",
                patient(),
                crate::backends::cassandra::test_support::test_fhir_version(),
            )
            .await
            .unwrap();
        let (json, data) = normalized_body("update", "Patient", "p", patient()).unwrap();
        let keys = backend.index_keys_of(tenant.tenant_id().as_str(), "Patient", &json);
        let update = |row: &ResourceRow| {
            CasPlan::update(
                PreviousVersion::from_row(row).unwrap(),
                json.clone(),
                data.clone(),
                keys.clone(),
            )
        };
        // Version 2, written by the engine.
        let row1 = current(&backend, &tenant).await;
        let mut first = backend.cas_request("update", key_of(&tenant));
        let v2 = applied_of(backend.run_cas(&mut first, update(&row1)).await.unwrap());
        // Version 3 by another request; its V3 rewrites row 2 with w(2).
        let row2 = current(&backend, &tenant).await;
        let mut other = backend.cas_request("update", key_of(&tenant));
        applied_of(backend.run_cas(&mut other, update(&row2)).await.unwrap());
        let row3 = current(&backend, &tenant).await;

        // A request that sent version 2's CAS and never heard back.
        let mut request = backend.cas_request("update", key_of(&tenant));
        request.attempts.push(Attempt {
            write_id: v2.write_id,
            last_updated: v2.last_updated,
            intent: IntentKey::new(tenant.tenant_id().as_str(), "p", Utc::now()),
            plan: Arc::new(update(&row1)),
            unknown: Some(true),
            settled: false,
        });
        let before = backend.cas_stats();
        let found = backend
            .check_earlier_attempts(&mut request, Some(&row3))
            .await
            .unwrap()
            .expect("ours, superseded");
        assert_eq!((found.version_id, found.write_id), (2, v2.write_id));
        assert!(found.superseded && !found.post_cas_complete);
        let stats = backend.cas_stats().since(&before);
        assert_eq!((stats.version_reads, stats.applied_superseded), (1, 1));
    }

    /// An earlier attempt whose row cannot be decided answers by that
    /// attempt's trigger (ADR-aacruzgon-0051): 503 after a replica failure,
    /// 504 after a timeout. No statement is needed for a row at the target
    /// with no readable `write_id`.
    #[tokio::test]
    async fn an_undecidable_earlier_attempt_answers_by_its_own_trigger() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let key = RowKey {
            tenant_id: "test-engine-undecidable",
            resource_type: "Patient",
            id: "p",
        };
        let row = Some(CurrentRow {
            version_id: Some(1),
            write_id: None,
            deleted: false,
        });
        for (timed_out, want_timeout) in [(false, false), (true, true)] {
            let mut request = backend.cas_request("create", key);
            let mut attempt = tried(Uuid::new_v4());
            attempt.unknown = Some(timed_out);
            request.attempts.push(attempt);
            match backend.late_attempt(&mut request, row, None).await {
                Err(StorageError::Backend(BackendError::Timeout { .. })) if want_timeout => {}
                Err(StorageError::Backend(BackendError::Unavailable { .. })) if !want_timeout => {}
                other => panic!("timed_out={timed_out}: {other:?}"),
            }
        }
    }

    /// D14, measured on the node: what Cassandra answers to a C1 and to a
    /// plain V1 at 9 MiB and 17 MiB, against the backend's own 8 MiB bound,
    /// which refuses before writing anything.
    #[tokio::test]
    async fn the_size_bound_refuses_before_the_node_would() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let tenant = tenant_context("size");
        let big = |mib: usize| {
            serde_json::json!({
                "resourceType": "Patient",
                "id": "p",
                "text": {"status": "generated", "div": "x".repeat(mib * 1024 * 1024)}
            })
        };
        let before = backend.statement_counts();
        match backend
            .create(
                &tenant,
                "Patient",
                big(9),
                crate::backends::cassandra::test_support::test_fhir_version(),
            )
            .await
        {
            Err(StorageError::Validation(ValidationError::InvalidResource { .. })) => {}
            other => panic!("expected 400, got {other:?}"),
        }
        assert_eq!(
            backend.statement_counts().since(&before).total(),
            0,
            "refused before any statement"
        );

        // The node itself, past the bound: measured once for the ADR, and
        // only when asked, so the required job does not write 9 MiB rows on
        // every run.
        if std::env::var("HFS_TEST_CASSANDRA_SIZE_PROBE")
            .ok()
            .as_deref()
            != Some("1")
        {
            eprintln!("not run: the 9 and 17 MiB probe (set HFS_TEST_CASSANDRA_SIZE_PROBE=1)");
            return;
        }
        for mib in [9, 17] {
            let t = format!("{}-{mib}", tenant.tenant_id().as_str());
            let key = RowKey {
                tenant_id: &t,
                resource_type: "Patient",
                id: "p",
            };
            let plan = CasPlan::create(
                Json::Null,
                serde_json::to_string(&big(mib)).unwrap(),
                crate::backends::cassandra::test_support::test_fhir_version(),
                vec![IndexKey::ResourcesByType],
            );
            let lu = now_millis();
            let cas = backend
                .session
                .rows(
                    INSERT_RESOURCE_IF_NOT_EXISTS,
                    plan.cas_values(&key, Uuid::new_v4(), lu),
                    StatementKind::Cas,
                )
                .await;
            let after_cas = backend.read_resource_row(&t, "Patient", "p").await;
            let (cql, values) = plan.new_version_row(&key, Uuid::new_v4(), lu);
            let plain = backend
                .session
                .execute(cql, values, StatementKind::Write)
                .await;
            eprintln!(
                "[size mib={mib} cas={} row_after_cas={} plain_v1={}]",
                match &cas {
                    Ok(rows) => format!("applied={:?}", applied(rows)),
                    Err(error) => format!("{error:?}"),
                },
                match &after_cas {
                    Ok(row) => format!("{}", row.is_some()),
                    Err(error) => format!("{error:?}"),
                },
                match &plain {
                    Ok(_) => "ok".to_string(),
                    Err(error) => format!("{error:?}"),
                }
            );
        }
    }

    /// Fresh `test-` tenants for the hardening tests (ADR-aacruzgon-0020).
    fn hardening_tenant(case: &str) -> TenantContext {
        TenantContext::new(
            TenantId::new(format!(
                "test-s3-hardening-{case}-{}",
                Uuid::new_v4().simple()
            )),
            TenantPermissions::full_access(),
        )
    }

    /// Like `hardening_tenant`, for a case that plants another request's
    /// delete by raw CQL: its row ends deleted with no version row and no
    /// intent, which the sweep cannot finish (RV22).
    fn planted_hardening_tenant(case: &str) -> TenantContext {
        TenantContext::new(
            TenantId::new(format!(
                "test-planted-s3-hardening-{case}-{}",
                Uuid::new_v4().simple()
            )),
            TenantPermissions::full_access(),
        )
    }

    /// Another request's C3 of the current version, sent now but held back
    /// by the fault seam until just before the next statement of `before`:
    /// a delete that lands in a chosen gap of the request that follows.
    async fn hold_back_delete(
        backend: &CassandraBackend,
        tenant: &TenantContext,
        before: StatementKind,
    ) {
        let row = current(backend, tenant).await;
        let plan = CasPlan::delete(PreviousVersion::from_row(&row).unwrap());
        backend.session.inject_fault(
            StatementKind::Cas,
            "deleted_at = ?, last_updated",
            Fault::ApplyLate {
                before,
                write_type: TimeoutWriteType::Cas,
            },
        );
        let lu = next_last_updated(Utc::now(), Some(row.last_updated));
        let held = backend
            .session
            .rows(
                SOFT_DELETE_RESOURCE_IF_VERSION,
                plan.cas_values(&key_of(tenant), Uuid::new_v4(), lu),
                StatementKind::Cas,
            )
            .await;
        assert!(held.is_err(), "the other request's delete is held back");
    }

    /// Another request deletes v1 between our pre-read and our CAS's
    /// decision. That is `NotFound` (404) on every path, as walkthrough 3.3
    /// and 3.4 and the design's step 3 say ("deleted in the gap", G9):
    /// (a) and (c) when our C2 or C3 misses outright, and (b) and (d) when
    /// its outcome was unknown and R2 shows the delete. In every case the
    /// row ends deleted at v2, by the other request.
    #[tokio::test]
    async fn a_delete_in_the_gap_is_not_found_whether_or_not_our_outcome_was_unknown() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let version = crate::backends::cassandra::test_support::test_fhir_version();
        let not_found = |r: &StorageResult<StoredResource>| {
            matches!(
                r,
                Err(StorageError::Resource(ResourceError::NotFound { .. }))
            )
        };
        let not_found_unit = |r: &StorageResult<()>| {
            matches!(
                r,
                Err(StorageError::Resource(ResourceError::NotFound { .. }))
            )
        };

        // (a) update: the delete lands just before our C2, which misses.
        let tenant = planted_hardening_tenant("gap-update-c2");
        let stored = backend
            .create(&tenant, "Patient", patient(), version)
            .await
            .unwrap();
        hold_back_delete(&backend, &tenant, StatementKind::Cas).await;
        let a = backend.update(&tenant, &stored, patient()).await;
        let row = current(&backend, &tenant).await;
        assert!(row.is_deleted() && row.version_id == 2, "(a) row {row:?}");
        assert!(not_found(&a), "(a) a definite miss: {a:?}");

        // (b) update: our C2 times out without applying, and the same delete
        // lands before R2.
        let tenant = hardening_tenant("gap-update-r2");
        let stored = backend
            .create(&tenant, "Patient", patient(), version)
            .await
            .unwrap();
        hold_back_delete(&backend, &tenant, StatementKind::SerialRead).await;
        backend.session.inject_fault(
            StatementKind::Cas,
            "SET version_id = ?, data = ?",
            Fault::TimeOutWithoutApplying,
        );
        let before = backend.cas_stats();
        let b = backend.update(&tenant, &stored, patient()).await;
        let stats = backend.cas_stats().since(&before);
        let row = current(&backend, &tenant).await;
        assert!(row.is_deleted() && row.version_id == 2, "(b) row {row:?}");
        eprintln!("[gap case=update-r2 result={b:?} stats={stats}]");
        assert!(not_found(&b), "(b) after an unknown outcome: {b:?}");

        // (c) delete_versioned: the delete lands just before our C3.
        let tenant = planted_hardening_tenant("gap-delete-c3");
        backend
            .create(&tenant, "Patient", patient(), version)
            .await
            .unwrap();
        hold_back_delete(&backend, &tenant, StatementKind::Cas).await;
        let c = backend.delete_versioned(&tenant, "Patient", "p", "1").await;
        assert!(not_found_unit(&c), "(c) a definite miss: {c:?}");

        // (d) delete_versioned: our C3 times out without applying, and the
        // same delete lands before R2.
        let tenant = hardening_tenant("gap-delete-r2");
        backend
            .create(&tenant, "Patient", patient(), version)
            .await
            .unwrap();
        hold_back_delete(&backend, &tenant, StatementKind::SerialRead).await;
        backend.session.inject_fault(
            StatementKind::Cas,
            "deleted_at = ?, last_updated",
            Fault::TimeOutWithoutApplying,
        );
        let d = backend.delete_versioned(&tenant, "Patient", "p", "1").await;
        let row = current(&backend, &tenant).await;
        assert!(row.is_deleted() && row.version_id == 2, "(d) row {row:?}");
        assert!(not_found_unit(&d), "(d) after an unknown outcome: {d:?}");
    }

    /// After an unknown outcome, the write may be stored: an error of any
    /// later statement must answer 503 or 504, never 500 (ADR-aacruzgon-0067).
    fn is_503_or_504<T: std::fmt::Debug>(result: &StorageResult<T>) -> bool {
        matches!(
            result,
            Err(StorageError::Backend(
                BackendError::Unavailable { .. } | BackendError::Timeout { .. }
            ))
        )
    }

    /// Attempt 1's C1 is reported as timed out and applies late, after R2
    /// said "no row"; the re-run's I1 then fails with a node-side `Server`
    /// error. The resource is stored, by attempt 1, so the request answers
    /// 503, not the plain table's 500.
    #[tokio::test]
    async fn a_reruns_intent_error_after_an_unknown_outcome_is_503() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let tenant = hardening_tenant("rerun-i1");
        let intent = "INSERT INTO pending_index_writes";
        backend
            .session
            .inject_fault(StatementKind::Write, intent, Fault::PassThrough);
        backend
            .session
            .inject_fault(StatementKind::Write, intent, Fault::FailWithServerError);
        backend.session.inject_fault(
            StatementKind::Cas,
            "INSERT INTO resources",
            Fault::ApplyLate {
                before: StatementKind::Write,
                write_type: TimeoutWriteType::Cas,
            },
        );
        let before = backend.cas_stats();
        let result = backend
            .create(
                &tenant,
                "Patient",
                patient(),
                crate::backends::cassandra::test_support::test_fhir_version(),
            )
            .await;
        let stats = backend.cas_stats().since(&before);
        let row = backend
            .read_resource_row(tenant.tenant_id().as_str(), "Patient", "p")
            .await
            .unwrap();
        eprintln!("[e2 case=rerun-i1 result={result:?} stats={stats}]");
        assert_eq!(stats.reruns, 1, "{stats}");
        assert_eq!(row.map(|r| r.version_id), Some(1), "attempt 1 stored it");
        assert!(is_503_or_504(&result), "{result:?}");
    }

    /// An update's C2 times out without applying, R2 shows the row
    /// unchanged, and the re-run's V3 fails with a `Server` error. Attempt 1
    /// may still apply (it did not here), so the request answers 503.
    #[tokio::test]
    async fn a_reruns_previous_version_row_error_after_an_unknown_outcome_is_503() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let tenant = hardening_tenant("rerun-v3");
        let stored = backend
            .create(
                &tenant,
                "Patient",
                patient(),
                crate::backends::cassandra::test_support::test_fhir_version(),
            )
            .await
            .unwrap();
        let v3 = "INSERT INTO resource_versions";
        backend
            .session
            .inject_fault(StatementKind::Write, v3, Fault::PassThrough);
        backend
            .session
            .inject_fault(StatementKind::Write, v3, Fault::FailWithServerError);
        backend.session.inject_fault(
            StatementKind::Cas,
            "SET version_id = ?, data = ?",
            Fault::TimeOutWithoutApplying,
        );
        let before = backend.cas_stats();
        let result = backend.update(&tenant, &stored, patient()).await;
        let stats = backend.cas_stats().since(&before);
        eprintln!("[e2 case=rerun-v3 result={result:?} stats={stats}]");
        assert_eq!(stats.reruns, 1, "{stats}");
        assert_eq!(current(&backend, &tenant).await.version_id, 1);
        assert!(is_503_or_504(&result), "{result:?}");
    }

    /// A plain delete's C3 times out without applying, and R2 shows another
    /// request's update in the gap, so the delete takes its retry; that
    /// turn's R1 fails with a `Server` error. The first attempt's outcome was
    /// unknown, so the request answers 503.
    #[tokio::test]
    async fn a_later_turns_pre_read_error_after_an_unknown_outcome_is_503() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let tenant = hardening_tenant("later-r1");
        backend
            .create(
                &tenant,
                "Patient",
                patient(),
                crate::backends::cassandra::test_support::test_fhir_version(),
            )
            .await
            .unwrap();
        // Another request's C2 of v1, held back until just before our R2.
        let row = current(&backend, &tenant).await;
        let (body, data) = normalized_body("update", "Patient", "p", patient()).unwrap();
        let keys = backend.index_keys_of(tenant.tenant_id().as_str(), "Patient", &body);
        let plan = CasPlan::update(PreviousVersion::from_row(&row).unwrap(), body, data, keys);
        backend.session.inject_fault(
            StatementKind::Cas,
            "SET version_id = ?, data = ?",
            Fault::ApplyLate {
                before: StatementKind::SerialRead,
                write_type: TimeoutWriteType::Cas,
            },
        );
        let lu = next_last_updated(Utc::now(), Some(row.last_updated));
        let held = backend
            .session
            .rows(
                plan.kind.cql(),
                plan.cas_values(&key_of(&tenant), Uuid::new_v4(), lu),
                StatementKind::Cas,
            )
            .await;
        assert!(held.is_err(), "the other request's update is held back");
        backend.session.inject_fault(
            StatementKind::Cas,
            "deleted_at = ?, last_updated",
            Fault::TimeOutWithoutApplying,
        );
        let r1 = "SELECT version_id, data, last_updated";
        backend
            .session
            .inject_fault(StatementKind::Read, r1, Fault::PassThrough);
        backend
            .session
            .inject_fault(StatementKind::Read, r1, Fault::FailWithServerError);
        let before = backend.cas_stats();
        let result = backend.delete(&tenant, "Patient", "p").await;
        let stats = backend.cas_stats().since(&before);
        eprintln!("[e2 case=later-r1 result={result:?} stats={stats}]");
        assert_eq!(stats.miss_retries, 1, "the delete took its retry: {stats}");
        assert_eq!(current(&backend, &tenant).await.version_id, 2);
        assert!(is_503_or_504(&result), "{result:?}");
    }

    /// Attempt 1's C1 is reported as timed out and applies late, after R2
    /// said "no row"; the re-run's own C1 is then refused before it runs,
    /// with a node-side `Protocol` error, which the engine takes as not
    /// applied. The resource is stored, by attempt 1, so the request answers
    /// 503, not the plain table's 500 (ADR-aacruzgon-0067).
    #[tokio::test]
    async fn a_reruns_cas_refused_before_it_runs_after_an_unknown_outcome_is_503() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let tenant = hardening_tenant("rerun-cas-refused");
        backend.session.inject_fault(
            StatementKind::Cas,
            "INSERT INTO resources",
            Fault::ApplyLate {
                before: StatementKind::Cas,
                write_type: TimeoutWriteType::Cas,
            },
        );
        backend.session.inject_fault(
            StatementKind::Cas,
            "INSERT INTO resources",
            Fault::FailWithProtocolError,
        );
        let before = backend.cas_stats();
        let result = backend
            .create(
                &tenant,
                "Patient",
                patient(),
                crate::backends::cassandra::test_support::test_fhir_version(),
            )
            .await;
        let stats = backend.cas_stats().since(&before);
        let row = backend
            .read_resource_row(tenant.tenant_id().as_str(), "Patient", "p")
            .await
            .unwrap();
        eprintln!("[e2 case=rerun-cas-refused result={result:?} stats={stats}]");
        assert_eq!((stats.reruns, stats.not_applied), (1, 1), "{stats}");
        assert_eq!(row.map(|r| r.version_id), Some(1), "attempt 1 stored it");
        assert!(
            matches!(
                result,
                Err(StorageError::Backend(BackendError::Unavailable { .. }))
            ),
            "{result:?}"
        );
    }
}
