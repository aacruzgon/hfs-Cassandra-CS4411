//! Repair on read: a search that finds index rows the tag check hides writes
//! the current version's index rows, and deletes the stale ones, itself
//! (roadmap 5.3; ADR-sam-michaels-0006, RV1 to RV9).
//!
//! # What repair does
//!
//! An index row carries the `version_id` of the version that wrote it. A
//! search reads rows, then compares each row's tag with the resource's own
//! `version_id` (R1, a `LOCAL_QUORUM` read of `resources`); a row with
//! another tag is hidden. A row below R1's version is stale: a write that
//! crashed after its CAS left it, and the sweeper has not finished the
//! write yet; or the search read the row just before an update landed.
//! Repair finishes it, from R1's own `index_keys`, K(current). Its other
//! reads are of `resource_versions`, at `LOCAL_QUORUM`: R1's own version row,
//! read with vread's statement and decoded as vread decodes it, which must
//! open, so repair never publishes a version vread cannot open (IW24;
//! ADR-aacruzgon-0097); and, in a full repair, at the same time, one range
//! read of the older versions' `last_updated`, the type rows it deletes
//! (ADR-aacruzgon-0096).
//!
//! - **Full replay (RV1).** When K(current) has at most
//!   [`MAX_FULL_REPAIR_KEYS`] keys, repair inserts every key of it at R1's
//!   `last_updated` and deletes every found row below R1 that K(current)
//!   does not produce (compared by [`IndexKey::row_at`], IW7). It also
//!   deletes the `resources_by_type` row each older version may have left,
//!   as the writer deletes the previous version's type row in the same batch
//!   as it inserts the new one (step 5): at each found row's `last_updated`,
//!   and at the `last_updated` of every version from
//!   [`MAX_TYPE_ROW_VERSIONS`] below R1 (or version 1) up to R1, whatever
//!   the found tags, read from `resource_versions`. So a repair started from
//!   a token or a date row, after one or more unfinished type-row batches
//!   within those versions, leaves one type row (ADR-aacruzgon-0096). A type
//!   row that an unfinished type-row batch left more than
//!   `MAX_TYPE_ROW_VERSIONS` versions below R1 stays until the sweeper
//!   replays the next version's intent, or until a search that finds that
//!   row repairs it.
//! - **Partial replay (RV1).** Above that, repair only touches the rows the
//!   search found. A found row whose key K(current) still produces *moves*
//!   to R1's `last_updated`, as the update itself moves it: it is deleted at
//!   its old `last_updated` and inserted at R1's (a date row, whose key has
//!   no `last_updated`, is only re-tagged in place). A found row whose key
//!   K(current) no longer produces is deleted. So a resource never loses its
//!   `resources_by_type` row to a partial repair, and the writes stay
//!   bounded by the found rows.
//! - **Skips (RV3).** Nothing is written, and the checks run in this order,
//!   the first that applies deciding: no `resources` row
//!   ([`SkipReason::NoRow`]); a found row tagged above R1 (R1 lags behind a
//!   write: [`SkipReason::TagAhead`]); no found row below R1
//!   ([`SkipReason::NotStale`]); R1's `write_ts` is not
//!   `write_ts_of(last_updated)` ([`SkipReason::WriteTsMismatch`]); R1's key
//!   set cannot be decoded ([`SkipReason::UndecodableKeys`]); the search's
//!   budget is spent ([`SkipReason::Budget`], RV5). Once the budget's 32
//!   resources are used, an entry still runs every check up to
//!   `UndecodableKeys`, then is skipped as `Budget` without a delta built.
//!   An admitted repair then reads R1's version row, and in a full repair
//!   the older versions' `last_updated`, at `LOCAL_QUORUM` before it packs
//!   or sends anything. With no row for R1, the write that left the stale
//!   rows skipped its index step when its version row failed (IW24); with a
//!   row vread cannot open (no `data`, or `data` that does not parse), its
//!   version row reached fewer than a quorum and a read repair copied only
//!   part of it. Either way the resource is skipped
//!   ([`SkipReason::NoVersionRow`]) and left to the sweeper, which writes
//!   the whole version row and then the index rows. A failed read is
//!   [`WriteFailure::TriesExhausted`] with nothing sent
//!   (ADR-aacruzgon-0097).
//! - **A newer version wins.** Repair writes at `write_ts_of(R1.last_updated)`
//!   (RW10), so if the resource was updated after R1 was read, the newer
//!   version's rows carry a higher timestamp and win over this repair's:
//!   its writes are confirmed and change nothing visible (RV4).
//!
//! - **Concurrency.** Admitted repairs run up to [`REPAIR_CONCURRENCY`] at a
//!   time, none waiting behind another; each outcome is read from the
//!   repair's own slot, so a stalled repair holds up no other, and a skip's
//!   outcome never depends on a repair finishing.
//! - **One deadline.** The whole repair phase is bounded by one request
//!   deadline: what the search left of its own, given to
//!   [`RepairContext::run_by`] and capped at `request_timeout_ms` (or the
//!   whole `request_timeout_ms`, through the test-only `RepairContext::run`),
//!   so a search waits at most that long for its repairs. A repair unfinished
//!   by then is reported [`WriteFailure::TriesExhausted`] and counted as
//!   failed; a later search's repair repeats it, or the sweeper, if the write
//!   that left the stale rows kept an intent.
//!
//! Repair never writes `resources`, `resource_versions` or an intent row,
//! and never sends a CAS or a serial read. Its only statements are the
//! version-row reads (R1's row, and a full repair's range read of the older
//! versions) and the index writer's batches
//! ([`CassandraBackend::write_index_delta_repair`], one try, IW17).
//!
//! # Step 6's contract
//!
//! - Use one [`RepairContext`] per search request and call
//!   [`RepairContext::run_by`] once per response (not per page), on success
//!   and on `TooManyResults`, inside the request's task, never through
//!   `tokio::spawn`. Its result never fails the search. A filtered
//!   `search_count` does not queue repairs. The phase's deadline comes out of
//!   the search's remaining time, capped at `request_timeout_ms`: the search
//!   calls [`RepairContext::run_by`] with its own deadline.
//! - Queue every candidate the tag check hides for its tag: an index row
//!   whose `version_id` is not R1's, a deleted R1, or no R1. Pass the tag
//!   check's own R1. That R1 is `SELECT_RESOURCE`, which reads the row's
//!   `index_keys`, so repair reads only `resource_versions`: R1's version
//!   row, with vread's statement, to skip a version vread cannot open yet;
//!   and in a full repair the versions from [`MAX_TYPE_ROW_VERSIONS`] below
//!   R1 (or version 1) up to R1, to find the old type rows (RV4 as amended
//!   by ADR-aacruzgon-0097 and 0096).
//! - Build each [`StaleIndexRow`]'s key from the stored column values as
//!   they are, never through `index_text` again. Send a row the search
//!   cannot decode, or one [`StaleIndexRow::new`] refuses, to
//!   [`RepairContext::skip_undecodable`].
//! - The search calls this module, so the `allow(dead_code)` on
//!   `impl RepairCounters` in `stats.rs` is gone. Remove the inner attribute
//!   below once `StaleIndexRow::key` and `version_id`, `Admitted.rows`,
//!   `repair_index` and the test-only `run_is_send` are used.

#![allow(dead_code)] // Until `StaleIndexRow::key` and `version_id`, `Admitted.rows`, `repair_index` and `run_is_send` are used (RV6).

use std::collections::HashMap;
use std::collections::HashSet;
use std::collections::hash_map::Entry;
use std::future::Future;
use std::time::Duration;

use cdrs_tokio::types::value::Value;
use chrono::{DateTime, Utc};
use parking_lot::Mutex;

use super::backend::CassandraBackend;
use super::index_keys::{self, IndexKey};
use super::read::ResourceRow;
use super::session::StatementKind;
use super::stats::IndexWriteStats;
use super::versions::{SELECT_VERSION, decode_version};
use super::write::{
    IndexDelta, IndexRow, RowKey, VersionKeys, WriteFailure, index_delta, index_pack_stats,
    write_ts_of,
};

/// Resources one search repairs at most (RV5, RV8): a chosen budget, not a measurement.
pub(crate) const MAX_REPAIRS_PER_SEARCH: usize = 32;
/// Index rows, inserts plus deletes, one search's repairs write at most (RV5, RV8).
pub(crate) const MAX_REPAIR_ROWS_PER_SEARCH: usize = 512;
/// Repairs of one search in flight at once (RV5, RV8): futures in the search's own task.
pub(crate) const REPAIR_CONCURRENCY: usize = 4;
/// Above this many keys in K(current), repair writes only the rows found, and the keys of
/// K(current) that name them (RV1): a chosen budget.
pub(crate) const MAX_FULL_REPAIR_KEYS: usize = 64;
/// Tries of each batch of a repair (IW17, RV7).
const REPAIR_TRIES: u32 = 1;
/// Up to this many rows, a resource's queued rows plus a repeat call's, `queue` scans
/// for a row already queued: cheaper than a set, which clones and hashes every row.
/// Past it, the resource keeps a set, so the check stays linear (ADR-sam-michaels-0009).
const QUEUE_SCAN_ROWS: usize = 16;

/// Versions below R1 whose `last_updated` a full repair reads, to delete the
/// `resources_by_type` row each may have left (ADR-aacruzgon-0096): a chosen
/// cap, not a measurement. Below it, only the found rows' `last_updated` is
/// used.
pub(crate) const MAX_TYPE_ROW_VERSIONS: i32 = 8;

/// The `last_updated` of the version rows from `?` up to, not including,
/// R1's, read at `LOCAL_QUORUM` in a full repair before it sends anything:
/// the older versions' type rows it deletes (ADR-aacruzgon-0096). One
/// single-partition range read. R1's own row is read apart, with vread's
/// statement ([`SELECT_VERSION`]), since a read repair copies only the
/// cells a read selects (ADR-aacruzgon-0097).
const SELECT_OLDER_VERSION_TIMES: &str = "SELECT version_id, last_updated FROM resource_versions \
     WHERE tenant_id = ? AND resource_type = ? AND id = ? AND version_id >= ? AND version_id < ?";

/// `IndexKey::ResourcesByType`, for the type-row deletes a repair adds once it
/// has read the version rows.
static RESOURCES_BY_TYPE: IndexKey = IndexKey::ResourcesByType;

/// One index row a search found and the tag check hid.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct StaleIndexRow {
    key: IndexKey,
    /// The row's `last_updated` clustering column; `None` in the two date tables (IW7).
    last_updated: Option<DateTime<Utc>>,
    /// The row's `version_id` tag.
    version_id: i32,
}

impl StaleIndexRow {
    /// Err(message) for a non-date key without `last_updated`, which names no row.
    ///
    /// The caller builds `key` from the index row's stored column values as
    /// they are, never by passing them through `index_text` again: a stored
    /// value is already what `index_text` produced.
    pub(crate) fn new(
        key: IndexKey,
        last_updated: Option<DateTime<Utc>>,
        version_id: i32,
    ) -> Result<Self, String> {
        let is_date = matches!(key, IndexKey::Date { .. } | IndexKey::DateByEnd { .. });
        if last_updated.is_none() && !is_date {
            return Err(format!(
                "a {} row has no last_updated, so it names no row",
                key.table()
            ));
        }
        Ok(Self {
            key,
            last_updated,
            version_id,
        })
    }

    pub(crate) fn key(&self) -> &IndexKey {
        &self.key
    }

    pub(crate) fn version_id(&self) -> i32 {
        self.version_id
    }

    /// The `last_updated` this row is deleted at: its own, or the Unix epoch for a date row.
    fn delete_at(&self) -> DateTime<Utc> {
        self.last_updated.unwrap_or(DateTime::UNIX_EPOCH)
    }
}

impl IndexKey {
    /// The table of this key's rows. Names no indexed value, so it may be logged.
    fn table(&self) -> &'static str {
        match self {
            IndexKey::ResourcesByType => "resources_by_type",
            IndexKey::TokenCode { .. } => "token_code_index",
            IndexKey::TokenSystemCode { .. } => "token_system_code_index",
            IndexKey::TokenSystem { .. } => "token_system_index",
            IndexKey::Date { .. } => "date_index",
            IndexKey::DateByEnd { .. } => "date_index_by_end",
            IndexKey::Uri { .. } => "uri_index",
        }
    }
}

/// Why a repair wrote nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SkipReason {
    /// A found row's tag is above R1's version: R1 lags behind a write (RV3).
    TagAhead,
    /// The tag check found no `resources` row (RV3).
    NoRow,
    /// R1's `write_ts` is not `write_ts_of(R1.last_updated)` (RV3, RW10).
    WriteTsMismatch,
    /// R1's `index_keys` is unset or not format 1, so K(current) is unknown (G22).
    UndecodableKeys,
    /// No found row is below R1's version.
    NotStale,
    /// Past `MAX_REPAIRS_PER_SEARCH` or `MAX_REPAIR_ROWS_PER_SEARCH` (RV5).
    Budget,
    /// Admitted, but R1's version has no `resource_versions` row vread can
    /// open: none, because its write skipped the index step when the version
    /// row failed (IW24); or one without `data` that parses, because the
    /// version row reached fewer than a quorum and a read repair copied only
    /// the cells another read selected. The sweeper writes both. Repairing it
    /// would let search find a version vread cannot open
    /// (ADR-aacruzgon-0097).
    NoVersionRow,
}

impl SkipReason {
    /// "tag_ahead", "no_row", "write_ts", "undecodable_keys", "not_stale", "budget", "no_version_row".
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            SkipReason::TagAhead => "tag_ahead",
            SkipReason::NoRow => "no_row",
            SkipReason::WriteTsMismatch => "write_ts",
            SkipReason::UndecodableKeys => "undecodable_keys",
            SkipReason::NotStale => "not_stale",
            SkipReason::Budget => "budget",
            SkipReason::NoVersionRow => "no_version_row",
        }
    }
}

/// What one repair did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RepairOutcome {
    /// Every batch confirmed. `full`: K(current) whole (RV1), not only the found rows.
    Repaired { full: bool, index: IndexWriteStats },
    /// The writer's one try did not confirm every batch (RV7). Never the search's error (RV5).
    Failed {
        failure: WriteFailure,
        index: IndexWriteStats,
    },
    /// No write sent (a `NoVersionRow` skip has sent its version-row reads).
    Skipped(SkipReason),
}

/// What a repair writes, before anything is sent.
#[derive(Debug, Clone, PartialEq, Eq)]
struct RepairPlan {
    /// Keys inserted at R1's `last_updated`: K(current) whole, or only its keys equal to a found row's key.
    next: Vec<IndexKey>,
    /// The found rows below R1's version, each at `delete_at()`; in a full
    /// plan, also the type row at each found row's `last_updated`
    /// (ADR-aacruzgon-0096).
    previous: Vec<(IndexKey, DateTime<Utc>)>,
    full: bool,
    /// The lowest version the repair's range read of the older versions
    /// starts at: in a full plan, [`MAX_TYPE_ROW_VERSIONS`] below R1, or
    /// version 1, whatever the found tags; in a partial plan, R1's own
    /// version, so it sends no range read (R1's own row is read apart).
    reads_from: i32,
    /// In a full plan, the versions in `reads_from..R1` whose type row no
    /// found row names (none of them is a found row's tag with a
    /// `last_updated`): once read, the type row at each one's `last_updated`
    /// is deleted too. Its length is what admission reserves for them.
    type_row_versions: Vec<i32>,
}

impl RepairPlan {
    /// `index_delta(previous, VersionKeys { version_id: row.version_id, last_updated: row.last_updated, fhir_version: row.fhir_version_text(), keys: &next })`.
    fn delta<'a>(&'a self, row: &'a ResourceRow) -> IndexDelta<'a> {
        self.delta_with(row, &[])
    }

    /// [`Self::delta`], also deleting the `resources_by_type` row at each of
    /// `type_rows_at` (the `last_updated` of `type_row_versions`, once read).
    /// A time equal to R1's names the insert's own row, which `index_delta`
    /// upserts only (IW7).
    fn delta_with<'a>(
        &'a self,
        row: &'a ResourceRow,
        type_rows_at: &[DateTime<Utc>],
    ) -> IndexDelta<'a> {
        use std::collections::HashSet;

        let mut previous: Vec<IndexRow<'a>> = self
            .previous
            .iter()
            .map(|(key, last_updated)| (key, *last_updated))
            .collect();
        let mut type_rows: HashSet<DateTime<Utc>> = previous
            .iter()
            .filter(|(key, _)| matches!(key, IndexKey::ResourcesByType))
            .map(|(_, at)| *at)
            .collect();
        for at in type_rows_at {
            if type_rows.insert(*at) {
                previous.push((&RESOURCES_BY_TYPE, *at));
            }
        }
        index_delta(
            &previous,
            VersionKeys {
                version_id: row.version_id,
                last_updated: row.last_updated,
                fhir_version: row.fhir_version_text(),
                keys: &self.next,
            },
        )
    }

    /// Inserts plus deletes over the delta's units, plus one delete reserved
    /// for each of `type_row_versions`: what the repair writes at most.
    fn rows(&self, row: &ResourceRow) -> usize {
        delta_rows(&self.delta(row)) + self.type_row_versions.len()
    }
}

/// Inserts plus deletes over the delta's units.
fn delta_rows(delta: &IndexDelta<'_>) -> usize {
    delta
        .units
        .iter()
        .map(|unit| unit.inserts.len() + unit.deletes.len())
        .sum()
}

/// RV3's checks before the key set is decoded: TagAhead, NotStale, WriteTsMismatch, in that order.
/// Returns the found rows below R1's version.
fn check_stale<'a>(
    row: &ResourceRow,
    stale: &'a [StaleIndexRow],
) -> Result<Vec<&'a StaleIndexRow>, SkipReason> {
    if stale.iter().any(|s| s.version_id > row.version_id) {
        return Err(SkipReason::TagAhead);
    }
    let below: Vec<&StaleIndexRow> = stale
        .iter()
        .filter(|s| s.version_id < row.version_id)
        .collect();
    if below.is_empty() {
        return Err(SkipReason::NotStale);
    }
    if row.write_ts != Some(write_ts_of(row.last_updated)) {
        return Err(SkipReason::WriteTsMismatch);
    }
    Ok(below)
}

/// RV1's plan, after [`check_stale`]: decodes K(current).
///
/// With at most [`MAX_FULL_REPAIR_KEYS`] keys the plan is full. Above that,
/// `next` keeps the keys of K(current) that equal the key of a found row
/// below R1: that found row moves to R1's `last_updated`, or is re-tagged in
/// place if it is a date row. A found row K(current) does not produce is
/// deleted. Writes stay bounded by the found rows.
fn plan_below(row: &ResourceRow, below: &[&StaleIndexRow]) -> Result<RepairPlan, SkipReason> {
    Ok(plan_from(below, decode_current(row)?, row.version_id))
}

/// K(current), from R1's `index_keys`.
fn decode_current(row: &ResourceRow) -> Result<Vec<IndexKey>, SkipReason> {
    row.index_keys
        .as_deref()
        .and_then(|blob| index_keys::decode(blob).ok())
        .ok_or(SkipReason::UndecodableKeys)
}

fn plan_from(below: &[&StaleIndexRow], current: Vec<IndexKey>, r1_version: i32) -> RepairPlan {
    use std::collections::HashSet;

    let full = current.len() <= MAX_FULL_REPAIR_KEYS;
    let next = if full {
        current
    } else {
        let below_keys: HashSet<&IndexKey> = below.iter().map(|s| &s.key).collect();
        current
            .into_iter()
            .filter(|key| below_keys.contains(key))
            .collect()
    };
    let mut previous: Vec<(IndexKey, DateTime<Utc>)> = below
        .iter()
        .map(|s| (s.key.clone(), s.delete_at()))
        .collect();
    // A full plan inserts R1's `resources_by_type` row, so it also deletes
    // the type row each older version left, at each found row's
    // `last_updated`, as the writer deletes V−1's type row in V's batch
    // (step 5; ADR-aacruzgon-0096). Without it, a repair started from a
    // token row leaves the old type row beside the new one, and `count`
    // reads the resource twice. A found row is tagged below R1, so the type
    // row at its `last_updated` is stale or absent (a tombstone); one at
    // R1's own `last_updated` is the same row as the insert, which
    // `index_delta` upserts only (IW7). A partial plan writes no type row it
    // did not find, so it leaves the type rows as they are.
    if full {
        let mut type_rows: HashSet<DateTime<Utc>> = previous
            .iter()
            .filter(|(key, _)| matches!(key, IndexKey::ResourcesByType))
            .map(|(_, at)| *at)
            .collect();
        for at in below.iter().filter_map(|s| s.last_updated) {
            if type_rows.insert(at) {
                previous.push((IndexKey::ResourcesByType, at));
            }
        }
    }
    // A found date row has no `last_updated`, and an older version's type
    // row can sit at a `last_updated` no found row has: one unfinished
    // type-row batch leaves it, below or above the found tags. So a full plan
    // also reads the versions from `MAX_TYPE_ROW_VERSIONS` below R1 (or
    // version 1) up to R1, whatever the found tags, and deletes the type row
    // at each one's `last_updated` that no found row already names. An index
    // row tagged V is always at `lu(V)`, so a found tag with a
    // `last_updated` already names its version's type row.
    let (reads_from, type_row_versions) = if full {
        let reads_from = r1_version.saturating_sub(MAX_TYPE_ROW_VERSIONS).max(1);
        let named: HashSet<i32> = below
            .iter()
            .filter(|s| s.last_updated.is_some())
            .map(|s| s.version_id)
            .collect();
        let versions = (reads_from..r1_version)
            .filter(|v| !named.contains(v))
            .collect();
        (reads_from, versions)
    } else {
        (r1_version, Vec::new())
    };
    RepairPlan {
        next,
        previous,
        full,
        reads_from,
        type_row_versions,
    }
}

/// RV3's checks, then RV1's plan. Pure: sends, logs and counts nothing.
fn plan_repair(row: &ResourceRow, stale: &[StaleIndexRow]) -> Result<RepairPlan, SkipReason> {
    let below = check_stale(row, stale)?;
    plan_below(row, &below)
}

/// One search's budget (RV5, RV8).
#[derive(Debug, Default)]
struct Budget {
    resources: usize,
    rows: usize,
}

impl Budget {
    /// True once `MAX_REPAIRS_PER_SEARCH` repairs are admitted: nothing more can fit.
    fn full(&self) -> bool {
        self.resources >= MAX_REPAIRS_PER_SEARCH
    }

    /// True, and counted, if one more repair of `rows` rows fits both limits.
    fn admit(&mut self, rows: usize) -> bool {
        if self.resources + 1 > MAX_REPAIRS_PER_SEARCH
            || self.rows.saturating_add(rows) > MAX_REPAIR_ROWS_PER_SEARCH
        {
            return false;
        }
        self.resources += 1;
        self.rows += rows;
        true
    }
}

/// One search's repairs (RV5, RV6): queued during the page's tag checks, run once at its end.
///
/// One context per search request, and [`RepairContext::run_by`] called once per
/// response, not once per page, so the budget of 32 repairs and 512 index
/// rows is per response. A filtered `search_count` does not queue repairs.
#[derive(Debug)]
pub(crate) struct RepairContext {
    tenant_id: String,
    /// One entry per (resource_type, id), in first-queued order.
    queued: Vec<QueuedRepair>,
    /// Each queued (resource_type, id)'s position in `queued`, so `queue` finds it without a scan.
    positions: HashMap<(String, String), usize>,
    undecodable_rows: u64,
}

#[derive(Debug)]
struct QueuedRepair {
    resource_type: String,
    id: String,
    row: Option<ResourceRow>,
    stale: Vec<StaleIndexRow>,
    /// Built from `stale` once a repeat call passes [`QUEUE_SCAN_ROWS`], so `queue` skips an already queued row without a scan.
    seen: Option<HashSet<StaleIndexRow>>,
}

impl QueuedRepair {
    fn key<'a>(&'a self, tenant_id: &'a str) -> RowKey<'a> {
        RowKey {
            tenant_id,
            resource_type: &self.resource_type,
            id: &self.id,
        }
    }
}

impl RepairContext {
    pub(crate) fn new(tenant_id: &str) -> Self {
        Self {
            tenant_id: tenant_id.to_string(),
            queued: Vec::new(),
            positions: HashMap::new(),
            undecodable_rows: 0,
        }
    }

    /// A second call for the same (resource_type, id) appends the rows not already queued and keeps the first R1.
    pub(crate) fn queue(
        &mut self,
        resource_type: &str,
        id: &str,
        row: Option<ResourceRow>,
        stale: Vec<StaleIndexRow>,
    ) {
        match self
            .positions
            .entry((resource_type.to_string(), id.to_string()))
        {
            Entry::Occupied(at) => {
                let queued = &mut self.queued[*at.get()];
                if queued.seen.is_none() && queued.stale.len() + stale.len() <= QUEUE_SCAN_ROWS {
                    for s in stale {
                        if !queued.stale.contains(&s) {
                            queued.stale.push(s);
                        }
                    }
                    return;
                }
                let seen = queued
                    .seen
                    .get_or_insert_with(|| queued.stale.iter().cloned().collect());
                for s in stale {
                    if seen.insert(s.clone()) {
                        queued.stale.push(s);
                    }
                }
            }
            Entry::Vacant(at) => {
                at.insert(self.queued.len());
                self.queued.push(QueuedRepair {
                    resource_type: resource_type.to_string(),
                    id: id.to_string(),
                    row,
                    stale,
                    seen: None,
                });
            }
        }
    }

    /// An index row the search could not decode, or that `StaleIndexRow::new` refused: logs `error` now, counted by `run_by`.
    /// `error` is logged as is, so it must name no indexed value (a token code or a URI can be an identifier).
    pub(crate) fn skip_undecodable(&mut self, table: &str, error: &str) {
        tracing::error!(
            tenant_id = %self.tenant_id,
            table,
            error,
            "repair on read skipped an index row it could not decode"
        );
        self.undecodable_rows += 1;
    }

    /// Plans, admits, writes; outcomes in queue order. Never fails.
    ///
    /// Test-only: searches use [`Self::run_by`], which gives the phase what
    /// is left of the search's own time. `run` always gives it the whole
    /// `request_timeout_ms`.
    ///
    /// The whole phase gets one request deadline (`request_timeout_ms`, the
    /// budget a request's index phase gets), so a search waits at most that
    /// long for its repairs. A repair that has not finished by then is
    /// reported [`WriteFailure::TriesExhausted`]: safe, since every repair
    /// write has a fixed timestamp and a later search's repair repeats it,
    /// or the sweeper, if the write that left the stale rows kept an intent.
    #[cfg(test)]
    pub(crate) async fn run(self, backend: &CassandraBackend) -> Vec<RepairOutcome> {
        let deadline = phase_deadline(backend.config.request_timeout_ms);
        self.run_within(backend, deadline).await
    }

    /// Plans, admits, writes by `deadline`, the search's own: the phase gets
    /// what is left until it, capped at `request_timeout_ms` ("Step 6's
    /// contract"). A deadline already passed cuts every repair at its first
    /// poll, as a zero deadline does (`drive_within`).
    pub(crate) async fn run_by(
        self,
        backend: &CassandraBackend,
        deadline: tokio::time::Instant,
    ) -> Vec<RepairOutcome> {
        let left = phase_deadline_by(
            backend.config.request_timeout_ms,
            deadline,
            tokio::time::Instant::now(),
        );
        self.run_within(backend, left).await
    }

    /// The phase with its deadline given: [`Self::run_by`] gives what the
    /// search has left, and a test can make it short.
    async fn run_within(
        self,
        backend: &CassandraBackend,
        deadline: Duration,
    ) -> Vec<RepairOutcome> {
        let ends_at = tokio::time::Instant::now() + deadline;
        let counters = &backend.repair_counters;
        counters.queued(self.queued.len() as u64);
        counters.undecodable_rows(self.undecodable_rows);

        let tenant_id = self.tenant_id.as_str();
        let plans = plan_queue(&self.queued);
        let planned = admit_plans(&plans);
        for (queued, planned) in self.queued.iter().zip(&planned) {
            if let Err(reason) = planned {
                let version_id = queued.row.as_ref().map(|row| row.version_id);
                backend.note_repair_skip(&queued.key(tenant_id), version_id, *reason);
            }
        }

        // Only the admitted repairs run, up to `REPAIR_CONCURRENCY` at a
        // time, none waiting behind another. Each leaves what it packed
        // (before it sends) and its outcome (when it ends) in its slot, so
        // the outcomes come from the slots, by queue index, whatever the
        // order the repairs finished in or whether the deadline cut them.
        // Built into a Vec first, so `drive_within` is given plain futures
        // (the same `Send` reason as in `write_index_delta_within`).
        let slots: Vec<Slot> = self.queued.iter().map(|_| Slot::default()).collect();
        let futures: Vec<_> = self
            .queued
            .iter()
            .zip(&planned)
            .zip(&slots)
            .filter_map(|((queued, planned), slot)| match planned {
                Ok(admitted) => Some(async move {
                    let outcome = backend
                        .send_repair(
                            &queued.key(tenant_id),
                            admitted.row,
                            admitted.plan,
                            &slot.packed,
                        )
                        .await;
                    *slot.done.lock() = Some(outcome);
                }),
                Err(_) => None,
            })
            .collect();
        drive_within(futures, REPAIR_CONCURRENCY, ends_at).await;

        let entries = self
            .queued
            .iter()
            .zip(&planned)
            .zip(&slots)
            .map(|((queued, planned), slot)| (planned, *slot.done.lock(), (queued, slot)));
        outcomes_of(entries, |(queued, slot)| {
            let key = queued.key(tenant_id);
            tracing::warn!(
                tenant_id = %key.tenant_id,
                resource_type = key.resource_type,
                id = key.id,
                deadline_ms = deadline.as_millis() as u64,
                "repair on read passed its deadline; the repair is left for a later search, or for \
                 the sweeper if the original write kept an intent"
            );
            let outcome = cut_outcome(*slot.packed.lock());
            if let RepairOutcome::Failed { index, .. } = &outcome {
                counters.failed(index);
            }
            outcome
        })
    }
}

/// Each version row's `version_id` and `last_updated`, or None if a row
/// cannot be decoded.
fn version_times(rows: &[cdrs_tokio::types::rows::Row]) -> Option<Vec<(i32, DateTime<Utc>)>> {
    use cdrs_tokio::types::IntoRustByName;
    rows.iter()
        .map(|row| {
            let version_id: i32 = row.get_r_by_name("version_id").ok()?;
            let last_updated: DateTime<Utc> = row.get_r_by_name("last_updated").ok()?;
            Some((version_id, last_updated))
        })
        .collect()
}

/// The repair phase's one deadline: the request deadline (`request_timeout_ms`).
fn phase_deadline(request_timeout_ms: u64) -> Duration {
    Duration::from_millis(request_timeout_ms)
}

/// The repair phase's deadline by a search's `deadline`, at `now`: what is
/// left until it, never more than [`phase_deadline`], and zero once it has
/// passed.
fn phase_deadline_by(
    request_timeout_ms: u64,
    deadline: tokio::time::Instant,
    now: tokio::time::Instant,
) -> Duration {
    deadline
        .saturating_duration_since(now)
        .min(phase_deadline(request_timeout_ms))
}

/// The outcome of a repair the deadline cut: what it packed if it started
/// (its batches may have been sent), nothing if it never started.
fn cut_outcome(packed: Option<IndexWriteStats>) -> RepairOutcome {
    RepairOutcome::Failed {
        failure: WriteFailure::TriesExhausted,
        index: packed.unwrap_or_default(),
    }
}

/// One entry's plan, or why it is skipped.
type Planned<'a> = Result<(&'a ResourceRow, RepairPlan), SkipReason>;

/// An admitted repair: its plan, and the rows admission counted for it.
struct Admitted<'a> {
    row: &'a ResourceRow,
    plan: &'a RepairPlan,
    rows: usize,
}

/// What a repair leaves for `run_by` while it runs.
#[derive(Debug, Default)]
struct Slot {
    /// What it packed, set before its first send.
    packed: Mutex<Option<IndexWriteStats>>,
    /// Its outcome, set when it ends.
    done: Mutex<Option<RepairOutcome>>,
}

/// RV3's checks, in queue order, then RV1's plan (so up to
/// `UndecodableKeys`): NoRow, TagAhead, NotStale, WriteTsMismatch,
/// UndecodableKeys. Pure: sends, logs and counts nothing.
fn plan_queue(queued: &[QueuedRepair]) -> Vec<Planned<'_>> {
    queued
        .iter()
        .map(|queued| {
            let row = queued.row.as_ref().ok_or(SkipReason::NoRow)?;
            Ok((row, plan_repair(row, &queued.stale)?))
        })
        .collect()
}

/// RV5's admission, in queue order, over the plans. Once the resource limit
/// is full, an entry that planned is skipped as `Budget` without a delta
/// built; a repair that does not fit the row limit is skipped, and a later,
/// smaller one may still be admitted. A repair's size is its delta's rows
/// plus one delete reserved for each type row its version read may find
/// ([`RepairPlan::rows`]). Pure.
fn admit_plans<'a>(plans: &'a [Planned<'a>]) -> Vec<Result<Admitted<'a>, SkipReason>> {
    let mut budget = Budget::default();
    plans
        .iter()
        .map(|planned| {
            let (row, plan) = planned.as_ref().map_err(|reason| *reason)?;
            if budget.full() {
                return Err(SkipReason::Budget);
            }
            let rows = plan.rows(row);
            if budget.admit(rows) {
                Ok(Admitted { row, plan, rows })
            } else {
                Err(SkipReason::Budget)
            }
        })
        .collect()
}

/// One outcome per entry, in order: a skip's from its plan, an admitted
/// repair's from its slot, else `cut(context)`: the repair the deadline cut.
fn outcomes_of<'a, P: 'a, C>(
    entries: impl IntoIterator<Item = (&'a Result<P, SkipReason>, Option<RepairOutcome>, C)>,
    mut cut: impl FnMut(C) -> RepairOutcome,
) -> Vec<RepairOutcome> {
    entries
        .into_iter()
        .map(|(planned, done, context)| match planned {
            Err(reason) => RepairOutcome::Skipped(*reason),
            Ok(_) => done.unwrap_or_else(|| cut(context)),
        })
        .collect()
}

/// Runs `futures`, at most `concurrency` at once, until all finish or
/// `ends_at` passes; the ones unfinished then are dropped. None waits for
/// another to finish before it starts.
///
/// Each wake polls every started future once, and a future that finishes
/// makes room for the next one at once, but a future admitted after the
/// first fill is first polled only if the clock, read just before that poll,
/// is before `ends_at`; one that is not stays unstarted and is dropped with
/// the rest, so none is started only to be dropped. The futures are polled
/// once before the clock is looked at, which starts the first `concurrency`
/// of them: if every one is done, that is the end; if `ends_at` has already
/// passed, it returns at once. So a deadline in the past cuts every future
/// after its first poll, however fast the work behind it is (a timer's own
/// check can lag the clock by a tick, and `FuturesUnordered` may stop after
/// polling two futures that woke themselves, so neither can give that).
/// Otherwise the rest runs until `ends_at`.
async fn drive_within<F: Future<Output = ()>>(
    futures: Vec<F>,
    concurrency: usize,
    ends_at: tokio::time::Instant,
) {
    let mut waiting = futures.into_iter();
    // Each running future with whether it may be polled: the first fill may,
    // always; a replacement only once a check just before its first poll
    // finds the clock before `ends_at`.
    let mut running: Vec<(bool, std::pin::Pin<Box<F>>)> = Vec::new();
    let mut started = false;
    let all = futures::future::poll_fn(|cx| {
        loop {
            while running.len() < concurrency && (!started || tokio::time::Instant::now() < ends_at)
            {
                match waiting.next() {
                    Some(future) => running.push((!started, Box::pin(future))),
                    None => break,
                }
            }
            started = true;
            let before = running.len();
            running.retain_mut(|(may_poll, future)| {
                if !*may_poll {
                    if tokio::time::Instant::now() >= ends_at {
                        return true;
                    }
                    *may_poll = true;
                }
                future.as_mut().poll(cx).is_pending()
            });
            if running.is_empty() && waiting.len() == 0 {
                return std::task::Poll::Ready(());
            }
            // A finished future leaves room for another: start it now.
            if running.len() == before {
                return std::task::Poll::Pending;
            }
        }
    });
    let mut all = std::pin::pin!(all);
    if futures::poll!(all.as_mut()).is_ready() || tokio::time::Instant::now() >= ends_at {
        return;
    }
    let _ = tokio::time::timeout_at(ends_at, all).await;
}

impl CassandraBackend {
    /// RV6: one resource's repair. Plans (skip: log and count), else `send_repair`.
    pub(crate) async fn repair_index(
        &self,
        key: &RowKey<'_>,
        row: &ResourceRow,
        stale: &[StaleIndexRow],
    ) -> RepairOutcome {
        match plan_repair(row, stale) {
            Ok(plan) => self.send_repair(key, row, &plan, &Mutex::new(None)).await,
            Err(reason) => {
                self.note_repair_skip(key, Some(row.version_id), reason);
                RepairOutcome::Skipped(reason)
            }
        }
    }

    /// Reads R1's version row as vread reads it (IW24) and, in a full plan, the older versions'
    /// `last_updated` from `plan.reads_from`, the two at once; then writes `plan` through
    /// `write_index_delta_repair` at `write_ts_of(row.last_updated)`, `REPAIR_TRIES`; logs and
    /// counts. With no version row for R1, or one vread cannot open, it sends nothing and skips
    /// (`NoVersionRow`); a failed read is `Failed` with nothing packed. Sets `packed` to what the
    /// writer packs before it sends, so a repair cut by the deadline can report it.
    async fn send_repair(
        &self,
        key: &RowKey<'_>,
        row: &ResourceRow,
        plan: &RepairPlan,
        packed: &Mutex<Option<IndexWriteStats>>,
    ) -> RepairOutcome {
        // IW24: a write whose version row failed skips its index step, so R1
        // can name a version with no row yet. Writing that version's index
        // rows would let search find a version vread and `_history` cannot
        // open, so read the row first and leave such a resource to the
        // sweeper, which writes both (ADR-aacruzgon-0097). R1's row is read
        // with vread's own statement and decoded as vread decodes it: on RF 3
        // a version row that reached one replica can be seen by a quorum
        // read, and Cassandra's blocking read repair then copies only the
        // cells that read selects, so a read of fewer columns could leave a
        // quorum holding the row without its `data`, which vread answers
        // with a 500. A full plan's range read gives the older versions'
        // `last_updated`, whose type rows it deletes (ADR-aacruzgon-0096).
        let point = self.session.rows(
            SELECT_VERSION,
            vec![
                Value::from(key.tenant_id),
                Value::from(key.resource_type),
                Value::from(key.id),
                Value::from(row.version_id),
            ],
            StatementKind::Read,
        );
        let older = async {
            if plan.reads_from >= row.version_id {
                return Ok(Vec::new());
            }
            self.session
                .rows(
                    SELECT_OLDER_VERSION_TIMES,
                    vec![
                        Value::from(key.tenant_id),
                        Value::from(key.resource_type),
                        Value::from(key.id),
                        Value::from(plan.reads_from),
                        Value::from(row.version_id),
                    ],
                    StatementKind::Read,
                )
                .await
        };
        let (point, older) = futures::join!(point, older);
        let failed = |error: Option<&dyn std::fmt::Debug>, message: &'static str| {
            tracing::warn!(
                tenant_id = %key.tenant_id,
                resource_type = key.resource_type,
                id = key.id,
                version_id = row.version_id,
                error = ?error,
                "{message}"
            );
            let index = IndexWriteStats::default();
            self.repair_counters.failed(&index);
            RepairOutcome::Failed {
                failure: WriteFailure::TriesExhausted,
                index,
            }
        };
        match point {
            Err(error) => {
                return failed(
                    Some(&error),
                    "repair on read could not read the current version's row, so it sent nothing",
                );
            }
            Ok(rows) => {
                let opens = match rows.first() {
                    None => false,
                    Some(version_row) => match decode_version(version_row) {
                        Ok(_) => true,
                        Err(error) => {
                            tracing::warn!(
                                tenant_id = %key.tenant_id,
                                resource_type = key.resource_type,
                                id = key.id,
                                version_id = row.version_id,
                                error = %error,
                                "repair on read found the current version's row but vread cannot open it"
                            );
                            false
                        }
                    },
                };
                if !opens {
                    self.note_repair_skip(key, Some(row.version_id), SkipReason::NoVersionRow);
                    return RepairOutcome::Skipped(SkipReason::NoVersionRow);
                }
            }
        }
        let type_rows_at = match older.map(|rows| version_times(&rows)) {
            Ok(Some(versions)) => versions
                .iter()
                .filter(|(v, _)| plan.type_row_versions.contains(v))
                .map(|(_, at)| *at)
                .collect::<Vec<_>>(),
            Ok(None) => {
                return failed(
                    None,
                    "repair on read could not decode a version row, so it sent nothing",
                );
            }
            Err(error) => {
                return failed(
                    Some(&error),
                    "repair on read could not read the older versions' rows, so it sent nothing",
                );
            }
        };
        let full = plan.full;
        let delta = plan.delta_with(row, &type_rows_at);
        let ts = write_ts_of(row.last_updated);
        *packed.lock() = Some(index_pack_stats(key, &delta, ts));
        let outcome = self
            .write_index_delta_repair(key, &delta, ts, REPAIR_TRIES)
            .await;
        match outcome.result {
            Ok(()) => {
                tracing::info!(
                    tenant_id = %key.tenant_id,
                    resource_type = key.resource_type,
                    id = key.id,
                    version_id = row.version_id,
                    full,
                    index = %outcome.stats,
                    "repair on read wrote the current version's index rows"
                );
                self.repair_counters.repaired(full, &outcome.stats);
                RepairOutcome::Repaired {
                    full,
                    index: outcome.stats,
                }
            }
            Err(failure) => {
                tracing::warn!(
                    tenant_id = %key.tenant_id,
                    resource_type = key.resource_type,
                    id = key.id,
                    version_id = row.version_id,
                    failure = ?failure,
                    index = %outcome.stats,
                    "repair on read did not confirm every index batch"
                );
                self.repair_counters.failed(&outcome.stats);
                RepairOutcome::Failed {
                    failure,
                    index: outcome.stats,
                }
            }
        }
    }

    /// `error` log and the skip's counter.
    fn note_repair_skip(&self, key: &RowKey<'_>, version_id: Option<i32>, reason: SkipReason) {
        tracing::error!(
            tenant_id = %key.tenant_id,
            resource_type = key.resource_type,
            id = key.id,
            version_id = ?version_id,
            reason = reason.as_str(),
            "repair on read skipped a resource"
        );
        self.repair_counters.skipped(reason);
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::sync::Arc;

    use cdrs_tokio::types::IntoRustByName;
    use cdrs_tokio::types::blob::Blob;
    use cdrs_tokio::types::value::Value;
    use chrono::TimeZone;
    use serde_json::{Value as Json, json};

    use super::*;
    use crate::backends::cassandra::checkpoint::Checkpoint;
    use crate::backends::cassandra::consistency::harness::*;
    use crate::backends::cassandra::consistency::{
        Registry, ScanMode, Scope, assert_consistent, index_consistency, version_ids,
    };
    use crate::backends::cassandra::session::{Fault, StatementKind};
    use crate::backends::cassandra::test_support::test_fhir_version;
    use crate::core::ResourceStorage;
    use crate::tenant::TenantContext;
    use crate::types::StoredResource;

    fn lu(n: i64) -> DateTime<Utc> {
        Utc.timestamp_millis_opt(1_700_000_000_000 + n * 1000)
            .unwrap()
    }

    /// The only `ResourceRow` literal of these tests.
    fn r1(version_id: i32, last_updated: DateTime<Utc>, keys: &[IndexKey]) -> ResourceRow {
        ResourceRow {
            version_id,
            data: Some("{}".to_string()),
            last_updated,
            created_at: None,
            deleted_at: None,
            fhir_version: test_fhir_version(),
            stored_fhir_version: None,
            write_ts: Some(write_ts_of(last_updated)),
            write_id: None,
            index_keys: Some(index_keys::encode(keys)),
        }
    }

    fn token(param: &str, code: &str) -> IndexKey {
        IndexKey::TokenCode {
            param: param.to_string(),
            code: code.to_string(),
            system: String::new(),
        }
    }

    fn date(param: &str) -> IndexKey {
        IndexKey::Date {
            param: param.to_string(),
            start: 978_307_200_000,
            end: 978_393_600_000,
        }
    }

    fn s(key: IndexKey, at: Option<DateTime<Utc>>, tag: i32) -> StaleIndexRow {
        StaleIndexRow::new(key, at, tag).unwrap()
    }

    type Flat = Vec<(IndexKey, DateTime<Utc>)>;

    /// Every unit's inserts and deletes, each sorted.
    fn flat(delta: &IndexDelta<'_>) -> (Flat, Flat) {
        let mut inserts = Vec::new();
        let mut deletes = Vec::new();
        for unit in &delta.units {
            inserts.extend(unit.inserts.iter().map(|(k, t)| ((*k).clone(), *t)));
            deletes.extend(unit.deletes.iter().map(|(k, t)| ((*k).clone(), *t)));
        }
        inserts.sort();
        deletes.sort();
        (inserts, deletes)
    }

    fn sorted(mut rows: Flat) -> Flat {
        rows.sort();
        rows
    }

    #[test]
    fn the_plan_skips_as_rv3_says() {
        let rbt = IndexKey::ResourcesByType;
        let row = r1(2, lu(2), std::slice::from_ref(&rbt));
        let ahead = [
            s(rbt.clone(), Some(lu(1)), 1),
            s(rbt.clone(), Some(lu(3)), 3),
        ];
        assert_eq!(plan_repair(&row, &ahead), Err(SkipReason::TagAhead));
        let mut off = row.clone();
        off.write_ts = Some(write_ts_of(lu(2)) + 1);
        assert_eq!(plan_repair(&off, &ahead), Err(SkipReason::TagAhead));
        assert_eq!(
            plan_repair(&row, &[s(rbt.clone(), Some(lu(2)), 2)]),
            Err(SkipReason::NotStale)
        );
        assert_eq!(plan_repair(&row, &[]), Err(SkipReason::NotStale));
        let below = [s(rbt.clone(), Some(lu(1)), 1)];
        for write_ts in [Some(write_ts_of(lu(2)) + 1), None] {
            let mut bad = row.clone();
            bad.write_ts = write_ts;
            assert_eq!(plan_repair(&bad, &below), Err(SkipReason::WriteTsMismatch));
        }
        for blob in [None, Some(vec![0x02, 0x00])] {
            let mut bad = row.clone();
            bad.index_keys = blob;
            assert_eq!(plan_repair(&bad, &below), Err(SkipReason::UndecodableKeys));
        }
        assert!(plan_repair(&row, &below).is_ok());
    }

    #[test]
    fn a_full_repair_inserts_every_current_key_and_deletes_only_what_it_does_not_produce() {
        let rbt = IndexKey::ResourcesByType;
        let keys = [rbt.clone(), token("t", "a"), date("d")];
        let row = r1(2, lu(2), &keys);
        let stale = [
            s(rbt.clone(), Some(lu(1)), 1),
            s(token("t", "b"), Some(lu(1)), 1),
            s(date("d"), None, 1),
            s(token("t", "a"), Some(lu(2)), 2),
        ];
        let plan = plan_repair(&row, &stale).unwrap();
        assert!(plan.full);
        let delta = plan.delta(&row);
        assert_eq!(delta.version_id, 2);
        let (inserts, deletes) = flat(&delta);
        assert_eq!(
            inserts,
            sorted(vec![
                (rbt.clone(), lu(2)),
                (token("t", "a"), lu(2)),
                (date("d"), lu(2)),
            ])
        );
        assert_eq!(
            deletes,
            sorted(vec![(rbt, lu(1)), (token("t", "b"), lu(1))])
        );
        assert_eq!(plan.rows(&row), 5);
    }

    /// ADR-aacruzgon-0096: a full repair started from a token row also
    /// deletes the type row at that row's `last_updated`, once per distinct
    /// `last_updated`, so the resource keeps one `resources_by_type` row.
    #[test]
    fn a_full_repair_from_a_token_row_deletes_the_old_type_row() {
        let rbt = IndexKey::ResourcesByType;
        let row = r1(3, lu(3), &[rbt.clone(), token("t", "a")]);
        let stale = [
            s(token("t", "b"), Some(lu(1)), 1),
            s(token("t", "c"), Some(lu(1)), 1),
            s(token("t", "d"), Some(lu(2)), 2),
            s(date("d"), None, 2),
        ];
        let plan = plan_repair(&row, &stale).unwrap();
        assert!(plan.full);
        let (inserts, deletes) = flat(&plan.delta(&row));
        assert_eq!(
            inserts,
            sorted(vec![(rbt.clone(), lu(3)), (token("t", "a"), lu(3))])
        );
        assert_eq!(
            deletes,
            sorted(vec![
                (rbt.clone(), lu(1)),
                (rbt, lu(2)),
                (token("t", "b"), lu(1)),
                (token("t", "c"), lu(1)),
                (token("t", "d"), lu(2)),
                (date("d"), DateTime::UNIX_EPOCH),
            ])
        );
        assert_eq!(plan.rows(&row), 8);
    }

    /// A found row tagged below R1 at R1's own `last_updated` names the
    /// current type row: it is upserted, never deleted (IW7,
    /// ADR-aacruzgon-0017).
    #[test]
    fn a_found_row_at_r1s_last_updated_never_deletes_the_current_type_row() {
        let rbt = IndexKey::ResourcesByType;
        let row = r1(2, lu(2), std::slice::from_ref(&rbt));
        let stale = [s(token("t", "b"), Some(lu(2)), 1)];
        let plan = plan_repair(&row, &stale).unwrap();
        assert!(plan.full);
        let (inserts, deletes) = flat(&plan.delta(&row));
        assert_eq!(inserts, vec![(rbt, lu(2))]);
        assert_eq!(deletes, vec![(token("t", "b"), lu(2))]);
    }

    /// A partial plan writes no type row it did not find, so it adds no
    /// delete of one either.
    #[test]
    fn a_partial_repair_from_a_token_row_writes_no_type_row() {
        let row = r1(2, lu(2), &keys_of_len(65));
        let stale = [s(token("c", "00"), Some(lu(1)), 1)];
        let plan = plan_repair(&row, &stale).unwrap();
        assert!(!plan.full);
        let (inserts, deletes) = flat(&plan.delta(&row));
        assert_eq!(inserts, vec![(token("c", "00"), lu(2))]);
        assert_eq!(deletes, vec![(token("c", "00"), lu(1))]);
        assert_eq!((plan.reads_from, plan.type_row_versions.len()), (2, 0));
    }

    /// ADR-aacruzgon-0096: a full plan reads the versions from
    /// `MAX_TYPE_ROW_VERSIONS` below R1 (here version 1) up to R1, and
    /// reserves one delete for each version no found row with a
    /// `last_updated` names: a date row names none (G1), an older version
    /// between the found tag and R1 is named by no found row (G2), and
    /// neither is one below the lowest found tag (H1).
    #[test]
    fn a_full_plan_reads_back_eight_versions_and_reserves_the_unnamed_ones() {
        let rbt = IndexKey::ResourcesByType;
        let row = r1(3, lu(3), &[rbt.clone(), token("t", "a")]);
        // A token row at version 1's `last_updated` names version 1; version 2 is unnamed.
        let plan = plan_repair(&row, &[s(token("t", "b"), Some(lu(1)), 1)]).unwrap();
        assert_eq!(
            (plan.reads_from, plan.type_row_versions.clone()),
            (1, vec![2])
        );
        assert_eq!(
            plan.rows(&row),
            plan.delta(&row)
                .units
                .iter()
                .map(|u| u.inserts.len() + u.deletes.len())
                .sum::<usize>()
                + 1
        );
        // A token row of version 2 names version 2; version 1, below it, is unnamed.
        let plan = plan_repair(&row, &[s(token("t", "b"), Some(lu(2)), 2)]).unwrap();
        assert_eq!(
            (plan.reads_from, plan.type_row_versions.clone()),
            (1, vec![1])
        );
        // A date row names no version, so both 1 and 2 are read and reserved.
        let plan = plan_repair(&row, &[s(date("d"), None, 1)]).unwrap();
        assert_eq!(
            (plan.reads_from, plan.type_row_versions.clone()),
            (1, vec![1, 2])
        );
        // Once read, each one's type row is deleted.
        let (_, deletes) = flat(&plan.delta_with(&row, &[lu(1), lu(2)]));
        assert_eq!(
            deletes,
            sorted(vec![
                (rbt.clone(), lu(1)),
                (rbt, lu(2)),
                (date("d"), DateTime::UNIX_EPOCH),
            ])
        );
    }

    /// The version read reaches back at most `MAX_TYPE_ROW_VERSIONS` below
    /// R1. Below that, only the found rows' `last_updated` is deleted: a type
    /// row an older unfinished write left there stays for the sweeper.
    #[test]
    fn the_version_read_reaches_back_at_most_the_cap() {
        let rbt = IndexKey::ResourcesByType;
        let row = r1(20, lu(20), std::slice::from_ref(&rbt));
        let plan = plan_repair(&row, &[s(token("t", "b"), Some(lu(1)), 1)]).unwrap();
        assert_eq!(plan.reads_from, 20 - MAX_TYPE_ROW_VERSIONS);
        assert_eq!(plan.type_row_versions, (12..20).collect::<Vec<_>>());
        let read: Vec<_> = (12..20).map(lu).collect();
        let (_, deletes) = flat(&plan.delta_with(&row, &read));
        let mut expected: Flat = vec![(token("t", "b"), lu(1)), (rbt.clone(), lu(1))];
        expected.extend((12..20).map(|v| (rbt.clone(), lu(v))));
        assert_eq!(deletes, sorted(expected));
        assert!(!deletes.contains(&(rbt, lu(2))));
        // A found tag inside the cap still reads from the cap, and names only its own version.
        let plan = plan_repair(&row, &[s(token("t", "b"), Some(lu(15)), 15)]).unwrap();
        assert_eq!(
            (plan.reads_from, plan.type_row_versions.clone()),
            (12, (12..20).filter(|v| *v != 15).collect())
        );
    }

    fn keys_of_len(len: usize) -> Vec<IndexKey> {
        let mut keys = vec![IndexKey::ResourcesByType];
        keys.extend((0..len - 2).map(|i| token("c", &format!("{i:02}"))));
        keys.push(date("d"));
        assert_eq!(keys.len(), len);
        keys
    }

    #[test]
    fn over_64_keys_moves_the_found_rows_and_retags_their_date_rows() {
        let rbt = IndexKey::ResourcesByType;
        let keys = keys_of_len(66);
        let row = r1(2, lu(2), &keys);
        let stale = [
            s(date("d"), None, 1),
            s(rbt.clone(), Some(lu(1)), 1),
            s(token("c", "x"), Some(lu(1)), 1),
            s(token("c", "00"), Some(lu(1)), 1),
            // Tagged equal to R1: not below it, so never deleted.
            s(token("c", "y"), Some(lu(2)), 2),
        ];
        let plan = plan_repair(&row, &stale).unwrap();
        assert!(!plan.full);
        assert_eq!(plan.next, vec![rbt.clone(), token("c", "00"), date("d")]);
        let (inserts, deletes) = flat(&plan.delta(&row));
        assert_eq!(
            inserts,
            sorted(vec![
                (rbt.clone(), lu(2)),
                (token("c", "00"), lu(2)),
                (date("d"), lu(2)),
            ])
        );
        // A found row K(current) produces moves: deleted at its old
        // last_updated, inserted at R1's. The date row is only re-tagged.
        assert_eq!(
            deletes,
            sorted(vec![
                (rbt, lu(1)),
                (token("c", "00"), lu(1)),
                (token("c", "x"), lu(1)),
            ])
        );
        assert!(!deletes.contains(&(token("c", "y"), lu(2))));
        assert_eq!(plan.rows(&row), 6);
    }

    #[test]
    fn exactly_65_keys_is_partial_and_64_is_full() {
        let stale = [s(token("c", "x"), Some(lu(1)), 1)];
        let plan = plan_repair(&r1(2, lu(2), &keys_of_len(64)), &stale).unwrap();
        assert!(plan.full);
        assert_eq!(plan.next.len(), 64);
        let plan = plan_repair(&r1(2, lu(2), &keys_of_len(65)), &stale).unwrap();
        assert!(!plan.full);
        assert!(plan.next.is_empty());
    }

    #[test]
    fn a_deleted_resource_repair_only_deletes() {
        let mut row = r1(3, lu(3), &[]);
        row.deleted_at = Some(lu(3));
        row.data = None;
        let stale = [s(IndexKey::ResourcesByType, Some(lu(2)), 2)];
        let plan = plan_repair(&row, &stale).unwrap();
        assert!(plan.full);
        let (inserts, deletes) = flat(&plan.delta(&row));
        assert!(inserts.is_empty());
        assert_eq!(deletes, vec![(IndexKey::ResourcesByType, lu(2))]);
    }

    #[test]
    fn a_stale_index_row_keeps_its_version() {
        assert_eq!(s(token("t", "a"), Some(lu(1)), 7).version_id(), 7);
        assert_eq!(s(token("t", "a"), Some(lu(1)), 3).version_id(), 3);
    }

    #[test]
    fn skip_reasons_have_their_log_names() {
        // No wildcard: a new variant fails to compile here until it is listed.
        let all = |reason: SkipReason| match reason {
            SkipReason::TagAhead
            | SkipReason::NoRow
            | SkipReason::WriteTsMismatch
            | SkipReason::UndecodableKeys
            | SkipReason::NotStale
            | SkipReason::Budget
            | SkipReason::NoVersionRow => reason,
        };
        assert_eq!(all(SkipReason::TagAhead).as_str(), "tag_ahead");
        assert_eq!(all(SkipReason::NoRow).as_str(), "no_row");
        assert_eq!(all(SkipReason::WriteTsMismatch).as_str(), "write_ts");
        assert_eq!(
            all(SkipReason::UndecodableKeys).as_str(),
            "undecodable_keys"
        );
        assert_eq!(all(SkipReason::NotStale).as_str(), "not_stale");
        assert_eq!(all(SkipReason::Budget).as_str(), "budget");
        assert_eq!(all(SkipReason::NoVersionRow).as_str(), "no_version_row");
    }

    #[test]
    fn a_stale_row_must_name_a_row() {
        assert!(StaleIndexRow::new(token("t", "a"), None, 1).is_err());
        assert!(StaleIndexRow::new(date("d"), None, 1).is_ok());
        assert!(StaleIndexRow::new(IndexKey::ResourcesByType, Some(lu(1)), 1).is_ok());
    }

    #[test]
    fn the_budget_admits_32_repairs_and_512_rows() {
        let mut budget = Budget::default();
        for _ in 0..MAX_REPAIRS_PER_SEARCH {
            assert!(budget.admit(1));
        }
        assert!(!budget.admit(1));
        let mut budget = Budget::default();
        assert!(budget.admit(300));
        assert!(budget.admit(200));
        assert!(!budget.admit(13));
        assert!(budget.admit(12));
        assert!(!budget.admit(1));
        let mut budget = Budget::default();
        assert!(!budget.admit(513));
    }

    #[test]
    fn a_bad_write_ts_and_keys_skip_in_the_documented_order() {
        let rbt = IndexKey::ResourcesByType;
        let mut row = r1(2, lu(2), &[]);
        row.write_ts = None;
        assert_eq!(
            plan_repair(&row, &[s(rbt.clone(), Some(lu(2)), 2)]),
            Err(SkipReason::NotStale)
        );
        row.index_keys = Some(vec![0x02, 0x00]);
        assert_eq!(
            plan_repair(&row, &[s(rbt, Some(lu(1)), 1)]),
            Err(SkipReason::WriteTsMismatch)
        );
    }

    /// Compile-time: `run_by`'s future, the one the search awaits, is `Send`,
    /// as the storage traits' futures must be.
    fn run_is_send(context: RepairContext, backend: &CassandraBackend) {
        fn assert_send<T: Send>(_: T) {}
        assert_send(context.run_by(backend, tokio::time::Instant::now()));
    }

    #[test]
    fn queue_merges_the_rows_of_one_resource_and_keeps_its_first_row() {
        let rbt = IndexKey::ResourcesByType;
        let (s1, s2, s3) = (
            s(rbt.clone(), Some(lu(1)), 1),
            s(token("t", "a"), Some(lu(1)), 1),
            s(token("t", "b"), Some(lu(1)), 1),
        );
        let mut context = RepairContext::new("test-repair-queue");
        context.queue("Patient", "a", Some(r1(2, lu(2), &[])), vec![s1.clone()]);
        context.queue("Patient", "b", None, vec![s2]);
        context.queue(
            "Patient",
            "a",
            Some(r1(3, lu(3), &[])),
            vec![s1.clone(), s3.clone()],
        );
        context.skip_undecodable("date_index", "x");
        let ids: Vec<&str> = context.queued.iter().map(|q| q.id.as_str()).collect();
        assert_eq!(ids, ["a", "b"]);
        assert_eq!(context.queued[0].row.as_ref().unwrap().version_id, 2);
        assert_eq!(context.queued[0].stale, vec![s1, s3]);
        assert_eq!(context.undecodable_rows, 1);
    }

    #[test]
    fn queue_keeps_a_first_calls_duplicates_and_skips_them_on_a_repeat_call() {
        let (s1, s2, s3) = (
            s(token("t", "a"), Some(lu(1)), 1),
            s(token("t", "b"), Some(lu(1)), 1),
            s(token("t", "c"), Some(lu(1)), 1),
        );
        let mut context = RepairContext::new("test-repair-queue-dups");
        context.queue(
            "Patient",
            "a",
            None,
            vec![s1.clone(), s1.clone(), s2.clone()],
        );
        assert_eq!(
            context.queued[0].stale,
            vec![s1.clone(), s1.clone(), s2.clone()]
        );
        context.queue(
            "Patient",
            "a",
            None,
            vec![s2.clone(), s3.clone(), s1.clone(), s3.clone()],
        );
        assert_eq!(
            context.queued[0].stale,
            vec![s1.clone(), s1.clone(), s2.clone(), s3.clone()]
        );
        // Past QUEUE_SCAN_ROWS the set is built from those four rows, the duplicate included.
        let mut more = vec![s1.clone(), s3.clone()];
        more.extend(numbered_rows(0..20));
        context.queue("Patient", "a", None, more);
        assert!(context.queued[0].seen.is_some());
        let mut expected = vec![s1.clone(), s1, s2, s3];
        expected.extend(numbered_rows(0..20));
        assert_eq!(context.queued[0].stale, expected);
    }

    /// Distinct token rows, one per number.
    fn numbered_rows(numbers: impl Iterator<Item = usize>) -> Vec<StaleIndexRow> {
        numbers
            .map(|i| s(token("t", &format!("v{i}")), Some(lu(1)), 1))
            .collect()
    }

    #[test]
    fn queue_dedupes_many_rows_across_repeat_calls_in_order() {
        let mut context = RepairContext::new("test-repair-queue-many");
        context.queue(
            "Patient",
            "a",
            Some(r1(2, lu(2), &[])),
            numbered_rows(0..300),
        );
        context.queue(
            "Patient",
            "a",
            Some(r1(3, lu(3), &[])),
            numbered_rows((150..300).rev().chain(300..450)),
        );
        context.queue("Patient", "a", None, numbered_rows(0..450));
        assert_eq!(context.queued.len(), 1);
        assert_eq!(context.queued[0].stale.len(), 450);
        assert_eq!(context.queued[0].stale, numbered_rows(0..450));
        assert_eq!(context.queued[0].row.as_ref().unwrap().version_id, 2);
    }

    #[test]
    fn queue_scans_up_to_queue_scan_rows_then_keeps_a_set_with_the_rows_scanned_in() {
        let mut context = RepairContext::new("test-repair-queue-threshold");
        context.queue("Patient", "a", None, numbered_rows(0..6));
        // 6 queued plus 6 new: within QUEUE_SCAN_ROWS, so a scan appends 6..10.
        context.queue("Patient", "a", None, numbered_rows(4..10));
        assert!(context.queued[0].seen.is_none());
        assert_eq!(context.queued[0].stale, numbered_rows(0..10));
        // 10 queued plus 12 new: past it, so the set is built from 0..10.
        context.queue("Patient", "a", None, numbered_rows(8..20));
        assert!(context.queued[0].seen.is_some());
        assert_eq!(context.queued[0].stale, numbered_rows(0..20));
        // Every row again, including those the scan appended: nothing new.
        context.queue("Patient", "a", None, numbered_rows(0..20));
        assert_eq!(context.queued[0].stale, numbered_rows(0..20));
    }

    /// A call of only duplicates builds the set without growing `stale`; a later small call must still use it.
    #[test]
    fn queue_keeps_using_the_set_once_built_even_below_queue_scan_rows() {
        let mut context = RepairContext::new("test-repair-queue-set-kept");
        context.queue("Patient", "a", None, numbered_rows(0..10));
        assert!(context.queued[0].seen.is_none());
        // 10 queued plus 12 duplicates: past QUEUE_SCAN_ROWS, so the set is built and nothing is added.
        context.queue("Patient", "a", None, numbered_rows((0..10).chain(0..2)));
        assert!(context.queued[0].seen.is_some());
        assert_eq!(context.queued[0].stale, numbered_rows(0..10));
        // 10 queued plus 2 new is within QUEUE_SCAN_ROWS, but the set exists, so it must be the one updated.
        context.queue("Patient", "a", None, numbered_rows(10..12));
        context.queue("Patient", "a", None, numbered_rows((10..12).chain(0..10)));
        assert_eq!(context.queued[0].stale, numbered_rows(0..12));
    }

    #[test]
    fn queue_finds_each_resource_again_across_interleaved_calls() {
        let rbt = IndexKey::ResourcesByType;
        let (s1, s2, s3, s4) = (
            s(rbt.clone(), Some(lu(1)), 1),
            s(token("t", "a"), Some(lu(1)), 1),
            s(token("t", "b"), Some(lu(1)), 1),
            s(token("t", "c"), Some(lu(1)), 1),
        );
        let mut context = RepairContext::new("test-repair-queue-interleaved");
        context.queue(
            "Patient",
            "a",
            Some(r1(2, lu(2), &[])),
            vec![s1.clone(), s2.clone()],
        );
        context.queue("Patient", "b", Some(r1(5, lu(5), &[])), vec![s1.clone()]);
        context.queue("Observation", "a", None, vec![s3.clone()]);
        context.queue(
            "Patient",
            "a",
            Some(r1(3, lu(3), &[])),
            vec![s3.clone(), s2.clone(), s4.clone()],
        );
        context.queue("Patient", "b", None, vec![s2.clone(), s1.clone()]);
        context.queue("Patient", "a", None, vec![s1.clone(), s4.clone()]);
        let entries: Vec<(&str, &str)> = context
            .queued
            .iter()
            .map(|q| (q.resource_type.as_str(), q.id.as_str()))
            .collect();
        assert_eq!(
            entries,
            [("Patient", "a"), ("Patient", "b"), ("Observation", "a")]
        );
        let versions: Vec<Option<i32>> = context
            .queued
            .iter()
            .map(|q| q.row.as_ref().map(|row| row.version_id))
            .collect();
        assert_eq!(versions, [Some(2), Some(5), None]);
        assert_eq!(
            context.queued[0].stale,
            vec![s1.clone(), s2.clone(), s3.clone(), s4]
        );
        assert_eq!(context.queued[1].stale, vec![s1, s2]);
        assert_eq!(context.queued[2].stale, vec![s3]);
    }

    const PLANT_X5: &str = "INSERT INTO date_index (tenant_id, resource_type, param, start, id, end, version_id) VALUES (?, ?, ?, ?, ?, ?, ?) USING TIMESTAMP ?";
    const PLANT_X6: &str = "INSERT INTO date_index_by_end (tenant_id, resource_type, param, end, id, start, version_id) VALUES (?, ?, ?, ?, ?, ?, ?) USING TIMESTAMP ?";
    const PLANT_VERSION_KEYS: &str = "UPDATE resource_versions USING TIMESTAMP ? SET index_keys = ? WHERE tenant_id = ? AND resource_type = ? AND id = ? AND version_id = ?";
    /// A CAS: asserts `[applied]`.
    const PLANT_RESOURCE_KEYS: &str = "UPDATE resources SET index_keys = ? WHERE tenant_id = ? AND resource_type = ? AND id = ? IF version_id = ?";

    fn date_by_end(param: &str) -> IndexKey {
        IndexKey::DateByEnd {
            param: param.to_string(),
            end: 978_393_600_000,
            start: 978_307_200_000,
        }
    }

    async fn plant(backend: &CassandraBackend, cql: &str, values: Vec<Value>) {
        backend
            .session
            .execute(cql, values, StatementKind::Write)
            .await
            .expect("plant");
    }

    async fn plant_resource_keys(
        backend: &CassandraBackend,
        tenant: &str,
        blob: Vec<u8>,
        version_id: i32,
    ) {
        let rows = backend
            .session
            .rows(
                PLANT_RESOURCE_KEYS,
                vec![
                    Value::from(Blob::from(blob)),
                    Value::from(tenant),
                    Value::from("Patient"),
                    Value::from("p"),
                    Value::from(version_id),
                ],
                StatementKind::Cas,
            )
            .await
            .expect("plant the stored key set");
        let applied: bool = rows[0].get_r_by_name("[applied]").expect("[applied]");
        assert!(applied, "the CAS that plants resources.index_keys applied");
    }

    async fn plant_version_keys(
        backend: &CassandraBackend,
        tenant: &str,
        version_id: i32,
        blob: Vec<u8>,
        ts: i64,
    ) {
        plant(
            backend,
            PLANT_VERSION_KEYS,
            vec![
                Value::from(ts),
                Value::from(Blob::from(blob)),
                Value::from(tenant),
                Value::from("Patient"),
                Value::from("p"),
                Value::from(version_id),
            ],
        )
        .await;
    }

    /// A read of the `(tenant, Patient)` partition of `resources_by_type`:
    /// the unfiltered type search, as `(id, last_updated, version_id)`.
    async fn type_search(backend: &CassandraBackend, t: &str) -> Vec<(String, DateTime<Utc>, i32)> {
        let rows = backend
            .session
            .rows_paged(
                "SELECT last_updated, id, version_id FROM resources_by_type WHERE tenant_id = ? AND resource_type = ?",
                vec![Value::from(t), Value::from("Patient")],
                StatementKind::Read,
            )
            .await
            .expect("type search");
        rows.iter()
            .map(|row| {
                let id: String = row.get_r_by_name("id").expect("id");
                let at: DateTime<Utc> = row.get_r_by_name("last_updated").expect("last_updated");
                let tag: i32 = row.get_r_by_name("version_id").expect("version_id");
                (id, at, tag)
            })
            .collect()
    }

    /// The rows of `id` tagged below `below`, as the search hands them over.
    fn found(rows: &[(String, DateTime<Utc>, i32)], id: &str, below: i32) -> Vec<StaleIndexRow> {
        rows.iter()
            .filter(|(row_id, _, tag)| row_id == id && *tag < below)
            .map(|(_, at, tag)| {
                StaleIndexRow::new(IndexKey::ResourcesByType, Some(*at), *tag).unwrap()
            })
            .collect()
    }

    fn keys_of(row: &ResourceRow) -> Vec<IndexKey> {
        index_keys::decode(row.index_keys.as_deref().expect("index_keys")).expect("K")
    }

    /// The keys of `old` whose row is not the row of any key of `new`.
    fn not_produced(
        old: &[IndexKey],
        old_lu: DateTime<Utc>,
        new: &[IndexKey],
        new_lu: DateTime<Utc>,
    ) -> usize {
        old.iter()
            .filter(|k| {
                let row = k.row_at(old_lu);
                !new.iter().any(|n| n.row_at(new_lu) == row)
            })
            .count()
    }

    /// An update of `p` that stops after its version row: the CAS applied,
    /// the index rows were not written.
    async fn crash_update(
        backend: &Arc<CassandraBackend>,
        tenant: &TenantContext,
        t: &str,
        p: &StoredResource,
        body: Json,
    ) {
        let target: i32 = p.version_id().parse::<i32>().expect("a numeric version") + 1;
        let mut hold = backend.hold_at(Checkpoint::AfterVersionRow, t, "p", target);
        let task = tokio::spawn({
            let (backend, tenant, p) = (backend.clone(), tenant.clone(), p.clone());
            async move { backend.update(&tenant, &p, body).await }
        });
        hold.reached().await;
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
    }

    async fn r1_of(backend: &CassandraBackend, t: &str, id: &str) -> ResourceRow {
        backend
            .read_resource_row(t, "Patient", id)
            .await
            .expect("R1")
            .expect("a row")
    }

    fn key<'a>(t: &'a str, id: &'a str) -> RowKey<'a> {
        RowKey {
            tenant_id: t,
            resource_type: "Patient",
            id,
        }
    }

    #[tokio::test]
    async fn repair_heals_a_crashed_update_at_the_first_search() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let t = tenant_id("repair-heal");
        let tenant = context(&t);
        let p = backend
            .create(&tenant, "Patient", patient(), test_fhir_version())
            .await
            .expect("create p");
        let since = Utc::now();
        let r1_first = r1_of(&backend, &t, "p").await;
        let (lu1, k1) = (r1_first.last_updated, keys_of(&r1_first));
        crash_update(&backend, &tenant, &t, &p, changed()).await;
        let row = r1_of(&backend, &t, "p").await;
        assert_eq!(row.version_id, 2);
        let (lu2, k2) = (row.last_updated, keys_of(&row));

        let stale = found(&type_search(&backend, &t).await, "p", 2);
        assert_eq!(stale.len(), 1);
        let report = check(&backend, &t).await;
        assert_eq!(
            report.kinds(),
            expect(&[
                ("missing_row", k2.len()),
                ("stray_row", not_produced(&k1, lu1, &k2, lu2)),
            ]),
            "{report}"
        );

        let mut context = RepairContext::new(&t);
        context.queue("Patient", "p", Some(row.clone()), stale);
        let (before, at) = (backend.repair_stats(), backend.statement_counts());
        let outcomes = context.run(&backend).await;
        let stats = backend.repair_stats().since(&before);
        let spent = backend.statement_counts().since(&at);
        eprintln!("[repair case=heal {stats}]");

        let [RepairOutcome::Repaired { full: true, index }] = outcomes[..] else {
            panic!("{outcomes:?}");
        };
        assert_eq!(index.rows_inserted, k2.len() as u64);
        assert_eq!(index.rows_deleted, 1);
        assert_eq!(spent.batch + spent.write, index.batches);
        // Two reads per admitted full repair, sent together: R1's version row
        // and the older versions' range (ADR-aacruzgon-0097, 0096).
        assert_eq!((spent.read, spent.serial_read, spent.cas), (2, 0, 0));
        assert_eq!((stats.queued, stats.repaired, stats.failed), (1, 1, 0));
        assert_eq!(stats.repaired_partial, 0);
        assert_eq!(
            (stats.rows_inserted, stats.rows_deleted),
            (k2.len() as u64, 1)
        );
        let rows: Vec<_> = type_search(&backend, &t)
            .await
            .into_iter()
            .filter(|(id, ..)| id == "p")
            .map(|(_, at, tag)| (at, tag))
            .collect();
        assert_eq!(rows, [(lu2, 2)]);
        assert_eq!(r1_of(&backend, &t, "p").await, row);
        assert_eq!(version_ids(&backend, &t, "Patient", "p").await, [1, 2]);
        assert_eq!(
            backend.intent_versions(&t, "Patient", "p", since).await,
            [2]
        );
        let report = check(&backend, &t).await;
        assert_eq!(
            report.kinds(),
            expect(&[("stray_row", not_produced(&k1, lu1, &k2, lu2) - 1)]),
            "{report}"
        );
    }

    #[tokio::test]
    async fn repair_with_an_older_r1_loses_to_a_newer_version() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let t = tenant_id("repair-older-r1");
        let tenant = context(&t);
        let p = backend
            .create(&tenant, "Patient", patient(), test_fhir_version())
            .await
            .expect("create p");
        let since = Utc::now();
        let r1_first = r1_of(&backend, &t, "p").await;
        let (lu1, k1) = (r1_first.last_updated, keys_of(&r1_first));
        crash_update(&backend, &tenant, &t, &p, changed()).await;
        let r1_old = r1_of(&backend, &t, "p").await;
        assert_eq!(r1_old.version_id, 2);
        let k2 = keys_of(&r1_old);
        let stale = found(&type_search(&backend, &t).await, "p", 2);

        let v2 = backend
            .read(&tenant, "Patient", "p")
            .await
            .expect("read")
            .expect("p");
        let v3 = backend
            .update(&tenant, &v2, patient())
            .await
            .expect("update to 3");
        assert_eq!(v3.version_id(), "3");
        let r1_new = r1_of(&backend, &t, "p").await;
        let (lu3, k3) = (r1_new.last_updated, keys_of(&r1_new));

        let mut context = RepairContext::new(&t);
        context.queue("Patient", "p", Some(r1_old), stale);
        let (before, at) = (backend.repair_stats(), backend.statement_counts());
        let outcomes = context.run(&backend).await;
        let spent = backend.statement_counts().since(&at);
        // Two reads per admitted full repair, sent together: R1's version row
        // and the older versions' range (ADR-aacruzgon-0097, 0096).
        assert_eq!((spent.read, spent.serial_read, spent.cas), (2, 0, 0));
        eprintln!(
            "[repair case=older-r1 {}]",
            backend.repair_stats().since(&before)
        );

        let [RepairOutcome::Repaired { full: true, index }] = outcomes[..] else {
            panic!("{outcomes:?}");
        };
        assert_eq!(index.rows_inserted, k2.len() as u64);
        assert_eq!(index.rows_deleted, 1);
        let rows: Vec<_> = type_search(&backend, &t)
            .await
            .into_iter()
            .filter(|(id, ..)| id == "p")
            .map(|(_, at, tag)| (at, tag))
            .collect();
        assert_eq!(rows, [(lu3, 3)]);
        assert_eq!(r1_of(&backend, &t, "p").await, r1_new);
        assert_eq!(version_ids(&backend, &t, "Patient", "p").await, [1, 2, 3]);
        assert_eq!(
            backend.intent_versions(&t, "Patient", "p", since).await,
            [2]
        );
        let report = check(&backend, &t).await;
        assert_eq!(
            report.kinds(),
            expect(&[("stray_row", not_produced(&k1, lu1, &k3, lu3) - 1)]),
            "{report}"
        );
    }

    /// Creates and updates `id`, so that the old `resources_by_type` row is
    /// what a search that read just before the update would find. Returns
    /// R1 (version 2) and the found row.
    async fn updated(
        backend: &CassandraBackend,
        tenant: &TenantContext,
        t: &str,
        id: &str,
    ) -> (ResourceRow, Vec<StaleIndexRow>) {
        let body = |active: bool| json!({"resourceType": "Patient", "id": id, "active": active});
        let created = backend
            .create(tenant, "Patient", body(true), test_fhir_version())
            .await
            .expect("create");
        let lu1 = r1_of(backend, t, id).await.last_updated;
        backend
            .update(tenant, &created, body(false))
            .await
            .expect("update");
        let row = r1_of(backend, t, id).await;
        assert_eq!(row.version_id, 2);
        (
            row,
            vec![StaleIndexRow::new(IndexKey::ResourcesByType, Some(lu1), 1).unwrap()],
        )
    }

    #[tokio::test]
    async fn repairs_beyond_the_budget_are_skipped_not_failed() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let t = tenant_id("repair-budget");
        let tenant = context(&t);
        let mut context = RepairContext::new(&t);
        // Entries that are skipped before the budget: they use none of it.
        let current = r1(2, lu(2), &[]);
        context.queue(
            "Patient",
            "skip-not-stale",
            Some(current.clone()),
            vec![s(IndexKey::ResourcesByType, Some(lu(1)), 2)],
        );
        context.queue(
            "Patient",
            "skip-tag-ahead",
            Some(current),
            vec![s(IndexKey::ResourcesByType, Some(lu(1)), 3)],
        );
        let skipped = 2;
        let mut k2_len = 0;
        let mut deletes = Vec::new();
        for i in 0..34 {
            let id = format!("r{i:02}");
            let (row, mut stale) = updated(&backend, &tenant, &t, &id).await;
            // Made-up rows tagged 1 before the real one: deleting each only
            // writes a tombstone, and they make every repair's size differ.
            let lu1 = stale[0].last_updated.expect("lu1");
            let extra = i % 3;
            for k in 1..=extra {
                stale.push(
                    StaleIndexRow::new(
                        IndexKey::ResourcesByType,
                        Some(lu1 - chrono::Duration::milliseconds(k)),
                        1,
                    )
                    .unwrap(),
                );
            }
            k2_len = keys_of(&row).len();
            deletes.push(1 + extra as u64);
            context.queue("Patient", &id, Some(row), stale);
        }
        let n = MAX_REPAIRS_PER_SEARCH.min(MAX_REPAIR_ROWS_PER_SEARCH / (k2_len + 3));

        let (before, at) = (backend.repair_stats(), backend.statement_counts());
        let outcomes = context.run(&backend).await;
        let stats = backend.repair_stats().since(&before);
        let spent = backend.statement_counts().since(&at);
        eprintln!("[repair case=budget {stats}]");

        assert_eq!(outcomes.len(), skipped + 34);
        assert_eq!(
            outcomes[..skipped],
            [
                RepairOutcome::Skipped(SkipReason::NotStale),
                RepairOutcome::Skipped(SkipReason::TagAhead),
            ]
        );
        let mut batches = 0;
        for (at, outcome) in outcomes[skipped..skipped + n].iter().enumerate() {
            let RepairOutcome::Repaired { full: true, index } = outcome else {
                panic!("{outcome:?}");
            };
            assert_eq!(index.rows_inserted, k2_len as u64, "position {at}");
            assert_eq!(index.rows_deleted, deletes[at], "position {at}");
            batches += index.batches;
        }
        for outcome in &outcomes[skipped + n..] {
            assert_eq!(*outcome, RepairOutcome::Skipped(SkipReason::Budget));
        }
        assert_eq!(
            (
                stats.queued,
                stats.repaired,
                stats.skipped_budget,
                stats.skipped_not_stale,
                stats.skipped_tag_ahead,
                stats.failed
            ),
            (36, n as u64, 34 - n as u64, 1, 1, 0)
        );
        assert_eq!(spent.batch + spent.write, batches);
        // Two reads per admitted full repair, sent together: R1's version row
        // and the older versions' range (ADR-aacruzgon-0097, 0096).
        assert_eq!(
            (spent.read, spent.serial_read, spent.cas),
            (2 * n as u64, 0, 0)
        );
        assert_consistent(&check(&backend, &t).await);
    }

    #[tokio::test]
    async fn a_failed_repair_is_counted_and_never_fails_the_run() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let t = tenant_id("repair-failed");
        let tenant = context(&t);
        let mut context = RepairContext::new(&t);
        for id in ["p", "q"] {
            let (row, stale) = updated(&backend, &tenant, &t, id).await;
            context.queue("Patient", id, Some(row), stale);
        }
        backend.session.inject_fault(
            StatementKind::Write,
            "INSERT INTO resources_by_type",
            Fault::FailWithUnavailable,
        );

        let (before, at) = (backend.repair_stats(), backend.statement_counts());
        let outcomes = context.run(&backend).await;
        let stats = backend.repair_stats().since(&before);
        let spent = backend.statement_counts().since(&at);
        eprintln!("[repair case=failed {stats}]");

        assert_eq!(outcomes.len(), 2);
        let failed: Vec<_> = outcomes
            .iter()
            .filter(|o| {
                matches!(
                    o,
                    RepairOutcome::Failed {
                        failure: WriteFailure::TriesExhausted,
                        ..
                    }
                )
            })
            .collect();
        let repaired: Vec<_> = outcomes
            .iter()
            .filter(|o| matches!(o, RepairOutcome::Repaired { full: true, .. }))
            .collect();
        assert_eq!((failed.len(), repaired.len()), (1, 1), "{outcomes:?}");
        assert_eq!((stats.queued, stats.repaired, stats.failed), (2, 1, 1));
        let batches: u64 = outcomes
            .iter()
            .map(|o| match o {
                RepairOutcome::Repaired { index, .. } | RepairOutcome::Failed { index, .. } => {
                    index.batches
                }
                RepairOutcome::Skipped(_) => 0,
            })
            .sum();
        assert_eq!(spent.batch + spent.write, batches);
        let rows = outcomes.iter().fold((0, 0), |(i, d), o| match o {
            RepairOutcome::Repaired { index, .. } | RepairOutcome::Failed { index, .. } => {
                (i + index.rows_inserted, d + index.rows_deleted)
            }
            RepairOutcome::Skipped(_) => (i, d),
        });
        let RepairOutcome::Failed { index: lost, .. } = failed[0] else {
            unreachable!()
        };
        assert!(lost.rows_inserted + lost.rows_deleted > 0, "{lost:?}");
        assert_eq!((stats.rows_inserted, stats.rows_deleted), rows);
        assert_consistent(&check(&backend, &t).await);
    }

    /// The captured log lines that contain `text`. A macro, since
    /// `#[traced_test]` defines `logs_assert` in the test's own body.
    macro_rules! logged_lines {
        ($text:expr) => {{
            let found = std::cell::RefCell::new(Vec::<String>::new());
            logs_assert(|lines: &[&str]| {
                *found.borrow_mut() = lines
                    .iter()
                    .filter(|line| line.contains($text))
                    .map(|line| line.to_string())
                    .collect();
                Ok(())
            });
            found.into_inner()
        }};
    }

    /// A failed repair of a resource with no intent row logs the writer's
    /// repair line, at `warn`, and never the request path's "the intent is
    /// kept for the sweeper", which would be false here (repair writes no
    /// intent, RV7). The other repair, which succeeds, logs neither.
    #[tokio::test]
    #[tracing_test::traced_test]
    async fn a_failed_repair_logs_that_it_keeps_no_intent() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let t = tenant_id("repair-failed-log");
        let tenant = context(&t);
        let since = Utc::now() - chrono::Duration::hours(1);
        let mut context = RepairContext::new(&t);
        for id in ["p", "q"] {
            let (row, stale) = updated(&backend, &tenant, &t, id).await;
            context.queue("Patient", id, Some(row), stale);
        }
        for id in ["p", "q"] {
            assert_eq!(
                backend.intent_versions(&t, "Patient", id, since).await,
                Vec::<i32>::new(),
                "{id}: no intent before the repair"
            );
        }
        backend.session.inject_fault(
            StatementKind::Write,
            "INSERT INTO resources_by_type",
            Fault::FailWithUnavailable,
        );

        let outcomes = context.run(&backend).await;

        let failed = outcomes
            .iter()
            .filter(|o| matches!(o, RepairOutcome::Failed { .. }))
            .count();
        assert_eq!(failed, 1, "{outcomes:?}");
        for id in ["p", "q"] {
            assert_eq!(
                backend.intent_versions(&t, "Patient", id, since).await,
                Vec::<i32>::new(),
                "{id}: repair writes no intent"
            );
        }
        let request_line = logged_lines!("the intent is kept for the sweeper");
        let repair_line = logged_lines!("repair on read keeps no intent, so apart from");
        let repair_failed = logged_lines!("repair on read did not confirm every index batch");
        let repaired = logged_lines!("repair on read wrote the current version's index rows");
        assert!(request_line.is_empty(), "{request_line:?}");
        assert_eq!(repair_line.len(), 1, "{repair_line:?}");
        assert!(repair_line[0].contains("WARN"), "{repair_line:?}");
        assert_eq!(repair_failed.len(), 1, "{repair_failed:?}");
        assert!(repair_failed[0].contains("WARN"), "{repair_failed:?}");
        assert_eq!(repaired.len(), 1, "{repaired:?}");
    }

    /// A repair batch that times out after its batchlog write
    /// (`WriteTimeout`/`BATCH`) logs the writer's per-batch line with
    /// repair's text, at `warn`, and never "the intent stays for the
    /// sweeper": the resource has no intent row, before or after.
    #[tokio::test]
    #[tracing_test::traced_test]
    async fn a_repair_batch_in_the_batchlog_logs_that_repair_keeps_no_intent() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let t = tenant_id("repair-batchlog-log");
        let tenant = context(&t);
        let since = Utc::now() - chrono::Duration::hours(1);
        let (row, stale) = updated(&backend, &tenant, &t, "p").await;
        let mut context = RepairContext::new(&t);
        context.queue("Patient", "p", Some(row), stale);
        // The repair's batch spans partitions, so the fault answers it
        // `WriteTimeout`/`BATCH`.
        backend.session.inject_fault(
            StatementKind::Write,
            "INSERT INTO resources_by_type",
            Fault::ApplyThenTimeOut,
        );

        let outcomes = context.run(&backend).await;

        assert!(
            matches!(
                outcomes.as_slice(),
                [RepairOutcome::Failed {
                    failure: WriteFailure::InBatchlog,
                    ..
                }]
            ),
            "{outcomes:?}"
        );
        assert_eq!(
            backend.intent_versions(&t, "Patient", "p", since).await,
            Vec::<i32>::new(),
            "repair writes no intent"
        );
        let request_line = logged_lines!("the intent stays for the sweeper");
        let repair_line = logged_lines!("repair on read keeps no intent for it");
        assert!(request_line.is_empty(), "{request_line:?}");
        assert_eq!(repair_line.len(), 1, "{repair_line:?}");
        assert!(repair_line[0].contains("WARN"), "{repair_line:?}");
    }

    /// A repair batch the node refuses as invalid is logged at `error`, as on
    /// the request path (`write_index_delta_repair`'s `RefusalLog::Error`),
    /// not at the `warn` the sweeper's later tries use (ADR-aacruzgon-0090).
    #[tokio::test]
    #[tracing_test::traced_test]
    async fn a_refused_repair_batch_is_logged_at_error() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let t = tenant_id("repair-refused-log");
        let tenant = context(&t);
        let (row, stale) = updated(&backend, &tenant, &t, "p").await;
        let mut context = RepairContext::new(&t);
        context.queue("Patient", "p", Some(row), stale);
        backend.session.inject_fault(
            StatementKind::Write,
            "INSERT INTO resources_by_type",
            Fault::FailWithInvalid,
        );

        let outcomes = context.run(&backend).await;

        assert!(
            matches!(
                outcomes.as_slice(),
                [RepairOutcome::Failed {
                    failure: WriteFailure::Permanent,
                    ..
                }]
            ),
            "{outcomes:?}"
        );
        let refused = logged_lines!("index batch refused as invalid");
        assert_eq!(refused.len(), 1, "{refused:?}");
        assert!(refused[0].contains("ERROR"), "{refused:?}");
    }

    /// The control of the test above: the same fault on a request's update
    /// logs the request path's per-batch line, and there the intent really
    /// is kept.
    #[tokio::test]
    #[tracing_test::traced_test]
    async fn a_request_batch_in_the_batchlog_logs_that_its_intent_stays() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let t = tenant_id("repair-batchlog-request");
        let tenant = context(&t);
        let since = Utc::now() - chrono::Duration::hours(1);
        let created = backend
            .create(
                &tenant,
                "Patient",
                json!({"resourceType": "Patient", "id": "p", "active": true}),
                test_fhir_version(),
            )
            .await
            .expect("create");
        backend.session.inject_fault(
            StatementKind::Write,
            "INSERT INTO resources_by_type",
            Fault::ApplyThenTimeOut,
        );
        backend
            .update(
                &tenant,
                &created,
                json!({"resourceType": "Patient", "id": "p", "active": false}),
            )
            .await
            .expect("the update answers success (G23)");

        let intents = backend.intent_versions(&t, "Patient", "p", since).await;
        assert!(
            !intents.is_empty() && intents.iter().all(|v| *v == 2),
            "the request path keeps its intent: {intents:?}"
        );
        let request_line = logged_lines!("the intent stays for the sweeper");
        let repair_line = logged_lines!("repair on read keeps no intent");
        assert_eq!(request_line.len(), 1, "{request_line:?}");
        assert!(repair_line.is_empty(), "{repair_line:?}");
    }

    #[tokio::test]
    async fn skips_and_undecodable_rows_send_nothing_and_never_fail_the_run() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let t = tenant_id("repair-skips");
        let rbt = IndexKey::ResourcesByType;
        let stale = |tag: i32| vec![s(rbt.clone(), Some(lu(1)), tag)];
        let mut bad_keys = r1(2, lu(2), &[]);
        bad_keys.index_keys = Some(vec![0x02, 0x00]);
        let mut bad_ts = r1(2, lu(2), &[]);
        bad_ts.write_ts = Some(write_ts_of(lu(2)) + 1);

        let mut context = RepairContext::new(&t);
        context.queue("Patient", "none", None, stale(1));
        context.queue("Patient", "ahead", Some(r1(2, lu(2), &[])), stale(3));
        context.queue("Patient", "keys", Some(bad_keys), stale(1));
        context.queue("Patient", "write-ts", Some(bad_ts), stale(1));
        context.queue("Patient", "current", Some(r1(2, lu(2), &[])), stale(2));
        context.skip_undecodable("date_index", "version_id: unset");
        context.skip_undecodable(
            "token_code_index",
            &StaleIndexRow::new(token("t", "a"), None, 1).unwrap_err(),
        );

        let (before, at) = (backend.repair_stats(), backend.statement_counts());
        let outcomes = context.run(&backend).await;
        let stats = backend.repair_stats().since(&before);
        eprintln!("[repair case=skips {stats}]");

        assert_eq!(
            outcomes,
            [
                RepairOutcome::Skipped(SkipReason::NoRow),
                RepairOutcome::Skipped(SkipReason::TagAhead),
                RepairOutcome::Skipped(SkipReason::UndecodableKeys),
                RepairOutcome::Skipped(SkipReason::WriteTsMismatch),
                RepairOutcome::Skipped(SkipReason::NotStale),
            ]
        );
        assert_eq!(
            (
                stats.skipped_no_row,
                stats.skipped_tag_ahead,
                stats.skipped_undecodable_keys,
                stats.skipped_write_ts,
                stats.skipped_not_stale,
                stats.skipped_budget,
            ),
            (1, 1, 1, 1, 1, 0)
        );
        assert_eq!(
            (stats.queued, stats.undecodable_rows, stats.repaired),
            (5, 2, 0)
        );
        assert_eq!(backend.statement_counts().since(&at).total(), 0);
    }

    #[tokio::test]
    async fn repair_retags_a_date_row_the_current_version_still_produces() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let t = tenant_id("planted-repair-retag");
        let tenant = context(&t);
        let p = backend
            .create(&tenant, "Patient", patient(), test_fhir_version())
            .await
            .expect("create p");
        let ts1 = r1_of(&backend, &t, "p").await.write_ts.expect("write_ts");
        backend
            .update(&tenant, &p, changed())
            .await
            .expect("update p");
        let row = r1_of(&backend, &t, "p").await;
        assert_eq!(row.version_id, 2);
        let ts2 = row.write_ts.expect("write_ts");

        let (d, de) = (date("repair-date"), date_by_end("repair-date"));
        let head = |param: &str| {
            vec![
                Value::from(t.as_str()),
                Value::from("Patient"),
                Value::from(param),
            ]
        };
        let (start, end) = (
            DateTime::from_timestamp_millis(978_307_200_000).unwrap(),
            DateTime::from_timestamp_millis(978_393_600_000).unwrap(),
        );
        let mut x5 = head("repair-date");
        x5.extend([
            Value::from(start),
            Value::from("p"),
            Value::from(end),
            Value::from(1),
            Value::from(ts1),
        ]);
        plant(&backend, PLANT_X5, x5).await;
        let mut x6 = head("repair-date");
        x6.extend([
            Value::from(end),
            Value::from("p"),
            Value::from(start),
            Value::from(1),
            Value::from(ts1),
        ]);
        plant(&backend, PLANT_X6, x6).await;

        let mut planted: BTreeSet<IndexKey> = keys_of(&row).into_iter().collect();
        planted.insert(d.clone());
        planted.insert(de);
        let blob = index_keys::encode(&planted.iter().cloned().collect::<Vec<_>>());
        plant_resource_keys(&backend, &t, blob.clone(), 2).await;
        plant_version_keys(&backend, &t, 2, blob, ts2 + 1).await;

        let row = r1_of(&backend, &t, "p").await;
        let report = index_consistency(
            &backend,
            &t,
            Scope::Tenant,
            ScanMode::Full,
            Registry::Changed,
        )
        .await;
        assert_eq!(report.kinds(), expect(&[("wrong_tag", 2)]), "{report}");

        let (before, at) = (backend.repair_stats(), backend.statement_counts());
        let outcome = backend
            .repair_index(
                &key(&t, "p"),
                &row,
                &[StaleIndexRow::new(d, None, 1).unwrap()],
            )
            .await;
        let spent = backend.statement_counts().since(&at);
        // Two reads per admitted full repair, sent together: R1's version row
        // and the older versions' range (ADR-aacruzgon-0097, 0096).
        assert_eq!((spent.read, spent.serial_read, spent.cas), (2, 0, 0));
        eprintln!(
            "[repair case=retag {}]",
            backend.repair_stats().since(&before)
        );
        let RepairOutcome::Repaired { full: true, index } = outcome else {
            panic!("{outcome:?}");
        };
        assert_eq!(index.rows_inserted, planted.len() as u64);
        // The found date row has no `last_updated`, so the version read gives
        // version 1's and the type row there is deleted (ADR-aacruzgon-0096):
        // the update already moved it, so this delete is a tombstone.
        assert_eq!(index.rows_deleted, 1);
        for table in ["date_index", "date_index_by_end"] {
            let rows = backend
                .session
                .rows_paged(
                    &format!("SELECT id, version_id, WRITETIME(version_id) AS written FROM {table} WHERE tenant_id = ? AND resource_type = ? AND param = ?"),
                    vec![
                        Value::from(t.as_str()),
                        Value::from("Patient"),
                        Value::from("repair-date"),
                    ],
                    StatementKind::Read,
                )
                .await
                .expect("read the date rows");
            let got: Vec<(String, i32, i64)> = rows
                .iter()
                .map(|r| {
                    (
                        r.get_r_by_name("id").unwrap(),
                        r.get_r_by_name("version_id").unwrap(),
                        r.get_r_by_name("written").unwrap(),
                    )
                })
                .collect();
            assert_eq!(got, [("p".to_string(), 2, ts2)], "{table}");
        }
        let report = index_consistency(
            &backend,
            &t,
            Scope::Tenant,
            ScanMode::Full,
            Registry::Changed,
        )
        .await;
        assert_consistent(&report);
    }

    type Unit = std::pin::Pin<Box<dyn Future<Output = ()>>>;

    /// One stalled future at the head, and eight behind it that each run for 10 ms.
    #[tokio::test(start_paused = true)]
    async fn a_stalled_repair_holds_up_no_other_and_four_run_at_once() {
        use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
        let (in_flight, most, finished) = (
            Arc::new(AtomicUsize::new(0)),
            Arc::new(AtomicUsize::new(0)),
            Arc::new(AtomicUsize::new(0)),
        );
        let enter = |in_flight: &AtomicUsize, most: &AtomicUsize| {
            let now = in_flight.fetch_add(1, SeqCst) + 1;
            most.fetch_max(now, SeqCst);
        };
        let mut futures: Vec<Unit> = Vec::new();
        {
            let (in_flight, most) = (in_flight.clone(), most.clone());
            futures.push(Box::pin(async move {
                enter(&in_flight, &most);
                std::future::pending::<()>().await;
            }));
        }
        for _ in 0..8 {
            let (in_flight, most, finished) = (in_flight.clone(), most.clone(), finished.clone());
            futures.push(Box::pin(async move {
                enter(&in_flight, &most);
                tokio::time::sleep(Duration::from_millis(10)).await;
                in_flight.fetch_sub(1, SeqCst);
                finished.fetch_add(1, SeqCst);
            }));
        }
        let started = tokio::time::Instant::now();
        drive_within(
            futures,
            REPAIR_CONCURRENCY,
            started + Duration::from_secs(10),
        )
        .await;
        assert_eq!(finished.load(SeqCst), 8);
        assert_eq!(most.load(SeqCst), 4);
        assert_eq!(started.elapsed(), Duration::from_secs(10));
    }

    /// A deadline already past cuts every future after its first poll: the
    /// first `concurrency` are started (polled once, to their first yield),
    /// none gets to run on, and the rest are never polled.
    #[tokio::test]
    async fn a_deadline_already_past_cuts_every_future_after_its_first_poll() {
        use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
        let (polled, finished) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
        let futures: Vec<Unit> = (0..6)
            .map(|_| {
                let (polled, finished) = (polled.clone(), finished.clone());
                Box::pin(async move {
                    polled.fetch_add(1, SeqCst);
                    tokio::task::yield_now().await;
                    finished.fetch_add(1, SeqCst);
                }) as Unit
            })
            .collect();
        drive_within(futures, 4, tokio::time::Instant::now()).await;
        assert_eq!(polled.load(SeqCst), 4);
        assert_eq!(finished.load(SeqCst), 0);
    }

    /// A future that counts its polls.
    fn counted(polls: Arc<std::sync::atomic::AtomicUsize>, mut inner: Unit) -> Unit {
        Box::pin(futures::future::poll_fn(move |cx| {
            polls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            inner.as_mut().poll(cx)
        }))
    }

    /// No future is started at or past the deadline (CodeRabbit on #106):
    /// with the deadline already past and the first four ready at once, the
    /// fifth is never polled; with four running and the first finishing on
    /// the deadline's own tick, the fifth is never polled either. The
    /// controls: one finishing before the deadline starts the fifth, and one
    /// finishing after it does not.
    #[tokio::test(start_paused = true)]
    async fn no_future_is_started_at_or_past_the_deadline() {
        use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
        // Past the deadline, the first four ready at once.
        let fifth = Arc::new(AtomicUsize::new(0));
        let mut futures: Vec<Unit> = (0..4).map(|_| Box::pin(async {}) as Unit).collect();
        futures.push(counted(fifth.clone(), Box::pin(std::future::pending())));
        drive_within(futures, REPAIR_CONCURRENCY, tokio::time::Instant::now()).await;
        assert_eq!(fifth.load(SeqCst), 0, "past the deadline");

        // The first of four finishes on the deadline's tick (10 ms), and
        // controls finishing at 5 ms and at 20 ms.
        for (finish_ms, started) in [(10u64, false), (5, true), (20, false)] {
            let fifth = Arc::new(AtomicUsize::new(0));
            let ends_at = tokio::time::Instant::now() + Duration::from_millis(10);
            let mut futures: Vec<Unit> = vec![Box::pin(tokio::time::sleep_until(
                tokio::time::Instant::now() + Duration::from_millis(finish_ms),
            ))];
            for _ in 0..3 {
                futures.push(Box::pin(std::future::pending()));
            }
            futures.push(counted(fifth.clone(), Box::pin(std::future::pending())));
            drive_within(futures, REPAIR_CONCURRENCY, ends_at).await;
            assert_eq!(
                fifth.load(SeqCst) > 0,
                started,
                "the first finishing at {finish_ms} ms, the deadline at 10 ms"
            );
        }
    }

    /// A future that records the clock at its first poll, then stays pending.
    fn first_polled_at(at: Arc<Mutex<Option<tokio::time::Instant>>>) -> Unit {
        Box::pin(futures::future::poll_fn(move |_cx| {
            at.lock().get_or_insert_with(tokio::time::Instant::now);
            std::task::Poll::<()>::Pending
        }))
    }

    /// A future whose first poll moves the paused clock by `by` (an
    /// `advance` polled once inside it, which moves the clock before its
    /// first yield), standing in for a repair's synchronous first poll; then
    /// it stays pending.
    fn moves_the_clock_at_first_poll(by: Duration) -> Unit {
        let mut done = false;
        Box::pin(futures::future::poll_fn(move |cx| {
            if !done {
                done = true;
                let mut advance = std::pin::pin!(tokio::time::advance(by));
                let _ = advance.as_mut().poll(cx);
            }
            std::task::Poll::<()>::Pending
        }))
    }

    /// Four running, a 10 ms deadline; the first two finish together at
    /// 5 ms, so one pass admits two replacements before the deadline. The
    /// first one's first poll takes the clock to 5 ms + `first_takes`.
    /// Returns when the second was first polled, relative to the deadline
    /// (negative: before it), or `None` if it never was.
    async fn second_replacement_first_polled(first_takes: Duration) -> Option<i128> {
        let t0 = tokio::time::Instant::now();
        let ends_at = t0 + Duration::from_millis(10);
        let both = t0 + Duration::from_millis(5);
        let second = Arc::new(Mutex::new(None));
        let futures: Vec<Unit> = vec![
            Box::pin(tokio::time::sleep_until(both)),
            Box::pin(tokio::time::sleep_until(both)),
            Box::pin(std::future::pending()),
            Box::pin(std::future::pending()),
            moves_the_clock_at_first_poll(first_takes),
            first_polled_at(second.clone()),
        ];
        drive_within(futures, REPAIR_CONCURRENCY, ends_at).await;
        let at = *second.lock();
        at.map(|at| {
            if at >= ends_at {
                (at - ends_at).as_micros() as i128
            } else {
                -((ends_at - at).as_micros() as i128)
            }
        })
    }

    /// Two replacements admitted in one pass, before the deadline: the
    /// first one's first poll takes the clock past it, so the second, whose
    /// check then finds the deadline passed, is never started (CodeRabbit on
    /// #106).
    #[tokio::test(start_paused = true)]
    async fn a_replacement_reached_past_the_deadline_in_its_pass_stays_unstarted() {
        let second = second_replacement_first_polled(Duration::from_millis(10)).await;
        assert_eq!(second, None, "first polled {second:?} us from the deadline");
    }

    /// The control of the test above: the first replacement's first poll
    /// ends at 7 ms, so the second starts 3 ms before the deadline.
    #[tokio::test(start_paused = true)]
    async fn both_replacements_admitted_before_the_deadline_start_before_it() {
        let second = second_replacement_first_polled(Duration::from_millis(2)).await;
        assert_eq!(second, Some(-3_000));
    }

    /// The check's boundary: the first replacement's first poll ends exactly
    /// on the deadline (5 ms + 5 ms = 10 ms), so the second's check finds the
    /// clock at `ends_at`, which is not before it, and leaves it unstarted.
    #[tokio::test(start_paused = true)]
    async fn a_replacement_reached_exactly_on_the_deadline_stays_unstarted() {
        let second = second_replacement_first_polled(Duration::from_millis(5)).await;
        assert_eq!(second, None, "first polled {second:?} us from the deadline");
    }

    /// The control of the test above: reached 1 us before the deadline, the
    /// second replacement starts.
    #[tokio::test(start_paused = true)]
    async fn a_replacement_reached_just_before_the_deadline_starts() {
        let second =
            second_replacement_first_polled(Duration::from_millis(5) - Duration::from_micros(1))
                .await;
        assert_eq!(second, Some(-1));
    }

    #[test]
    fn outcomes_come_from_the_plan_for_a_skip_and_from_the_slot_for_a_repair() {
        let repaired = RepairOutcome::Repaired {
            full: true,
            index: IndexWriteStats::default(),
        };
        let failed = RepairOutcome::Failed {
            failure: WriteFailure::TriesExhausted,
            index: IndexWriteStats::default(),
        };
        let planned: Vec<Result<(), SkipReason>> = vec![
            Ok(()),
            Err(SkipReason::NoRow),
            Ok(()),
            Ok(()),
            Err(SkipReason::Budget),
            Err(SkipReason::NoRow),
            Err(SkipReason::TagAhead),
        ];
        // Repair 0 stalled, 2 finished behind it, 3 stalled.
        let done = [None, None, Some(repaired), None, None, None, None];
        let mut cut = Vec::new();
        let outcomes = outcomes_of(
            planned
                .iter()
                .zip(done)
                .enumerate()
                .map(|(i, (planned, done))| (planned, done, i)),
            |i| {
                cut.push(i);
                failed
            },
        );
        assert_eq!(
            outcomes,
            [
                failed,
                RepairOutcome::Skipped(SkipReason::NoRow),
                repaired,
                failed,
                RepairOutcome::Skipped(SkipReason::Budget),
                RepairOutcome::Skipped(SkipReason::NoRow),
                RepairOutcome::Skipped(SkipReason::TagAhead),
            ]
        );
        assert_eq!(cut, [0, 3]);
    }

    #[test]
    fn a_cut_repair_reports_what_it_packed_and_one_that_never_started_nothing() {
        let mut packed = IndexWriteStats::default();
        packed.batch(5, 1, 827);
        assert_eq!(
            cut_outcome(Some(packed)),
            RepairOutcome::Failed {
                failure: WriteFailure::TriesExhausted,
                index: packed,
            }
        );
        assert_eq!(
            cut_outcome(None),
            RepairOutcome::Failed {
                failure: WriteFailure::TriesExhausted,
                index: IndexWriteStats::default(),
            }
        );
    }

    #[test]
    fn the_phase_deadline_is_the_request_deadline() {
        assert_eq!(phase_deadline(1234), Duration::from_millis(1234));
        assert_eq!(phase_deadline(0), Duration::ZERO);
    }

    /// "Step 6's contract": by a search's deadline, the phase gets what is
    /// left of it, capped at `request_timeout_ms`, and nothing once it has
    /// passed.
    #[test]
    fn the_phase_deadline_by_a_search_is_what_is_left_capped_at_the_request_deadline() {
        let then = tokio::time::Instant::now();
        let now = then + Duration::from_secs(1);
        let ms = Duration::from_millis;
        for (deadline, expected) in [
            (now + Duration::from_secs(3600), ms(1234)),
            (now + ms(1235), ms(1234)),
            (now + ms(1234), ms(1234)),
            (now + ms(500), ms(500)),
            (now + ms(1), ms(1)),
            (now, Duration::ZERO),
            (then, Duration::ZERO),
        ] {
            assert_eq!(
                phase_deadline_by(1234, deadline, now),
                expected,
                "{:?} after now",
                deadline.checked_duration_since(now)
            );
        }
    }

    fn queued(id: &str, row: Option<ResourceRow>, stale: Vec<StaleIndexRow>) -> QueuedRepair {
        QueuedRepair {
            resource_type: "Patient".to_string(),
            id: id.to_string(),
            row,
            stale,
            seen: None,
        }
    }

    /// `run`'s planning and admission: each entry's repair size, or its skip.
    fn admitted_sizes(queue: &[QueuedRepair]) -> Vec<Result<usize, SkipReason>> {
        let plans = plan_queue(queue);
        admit_plans(&plans)
            .into_iter()
            .map(|admitted| admitted.map(|a| a.rows))
            .collect()
    }

    /// `n` found token rows tagged 1 at `lu(1)`, each its own row to delete.
    /// A full plan also deletes the type row at `lu(1)` (ADR-aacruzgon-0096),
    /// so a repair of `n` found rows over K(current) = {type row} is
    /// `n + 2` rows: one insert, `n` deletes and the old type row's delete.
    fn found_rows(n: usize) -> Vec<StaleIndexRow> {
        (0..n)
            .map(|i| s(token("s", &format!("{i}")), Some(lu(1)), 1))
            .collect()
    }

    #[test]
    fn a_repair_over_the_row_limit_is_skipped_and_a_later_smaller_one_is_admitted() {
        let rbt = IndexKey::ResourcesByType;
        let row = r1(2, lu(2), std::slice::from_ref(&rbt));
        let entry = |deletes: usize| queued("p", Some(row.clone()), found_rows(deletes));
        // Each repair is 1 insert, its found rows' deletes and the old type
        // row's delete: 501, then 601 (over the 512 limit), 3, 10 (504 + 10 =
        // 514, over), 8 (512 exactly), then 3 (over).
        let queue = [
            entry(499),
            entry(599),
            entry(1),
            entry(8),
            entry(6),
            entry(1),
        ];
        assert_eq!(
            admitted_sizes(&queue),
            [
                Ok(501),
                Err(SkipReason::Budget),
                Ok(3),
                Err(SkipReason::Budget),
                Ok(8),
                Err(SkipReason::Budget),
            ]
        );
    }

    /// The deletes reserved for the version read count against the 512-row
    /// limit at admission (ADR-aacruzgon-0096). A repair from one date row
    /// over K(current) = {type row} at version 9 is 2 rows of delta (the
    /// insert and the date row's delete) plus 8 reserved (versions 1 to 8):
    /// 10. After 504 rows it does not fit, though its delta alone would; a
    /// later repair of 8 rows does, filling the limit exactly.
    #[test]
    fn the_reserved_type_row_deletes_decide_whether_a_repair_fits() {
        let rbt = IndexKey::ResourcesByType;
        let row2 = r1(2, lu(2), std::slice::from_ref(&rbt));
        let row9 = r1(9, lu(9), std::slice::from_ref(&rbt));
        let date_only = queued("q", Some(row9), vec![s(date("d"), None, 1)]);
        let queue = [
            queued("p", Some(row2.clone()), found_rows(502)),
            date_only,
            queued("r", Some(row2), found_rows(6)),
        ];
        assert_eq!(
            admitted_sizes(&queue),
            [Ok(504), Err(SkipReason::Budget), Ok(8)]
        );
    }

    /// CodeRabbit on #124 (`PRRT_kwDOVAIJX868lMDw`): a later search retries a
    /// repair skipped as `Budget`, but a plan above 512 rows with its
    /// reservations never fits, even alone at the head of a fresh queue. R1 at
    /// version 9, K(current) = {type row}, 511 distinct found date rows tagged
    /// 1: one insert and 511 deletes make 512, and the 8 reserved type-row
    /// deletes (versions 1 to 8) make 520. The control, 503 date rows, makes
    /// 504 + 8 = 512 and fits.
    #[test]
    fn a_plan_over_the_row_budget_with_its_reservations_never_fits() {
        let rbt = IndexKey::ResourcesByType;
        let row9 = r1(9, lu(9), std::slice::from_ref(&rbt));
        let dates = |n: usize| -> Vec<StaleIndexRow> {
            (0..n).map(|i| s(date(&format!("d{i}")), None, 1)).collect()
        };
        let found = dates(511);
        let below: Vec<&StaleIndexRow> = found.iter().collect();
        let plan = plan_below(&row9, &below).unwrap();
        assert!(plan.full);
        assert_eq!(delta_rows(&plan.delta(&row9)), 512);
        assert_eq!(plan.type_row_versions.len(), 8);
        assert_eq!(plan.rows(&row9), 520);
        assert_eq!(
            admitted_sizes(&[queued("q", Some(row9.clone()), found)]),
            [Err(SkipReason::Budget)]
        );
        assert_eq!(
            admitted_sizes(&[queued("q", Some(row9), dates(503))]),
            [Ok(MAX_REPAIR_ROWS_PER_SEARCH)]
        );
    }

    /// CodeRabbit on #124 (`PRRT_kwDOVAIJX868lMD0`): 8 caps the type-row
    /// deletes the version read adds, not a repair's type-row deletes. A found
    /// row tagged below the versions read adds its own, which the 512-row
    /// budget counts with the rest. Each case is (type-row deletes, reserved,
    /// `reads_from`), once the range read returns every version it reads.
    #[test]
    fn found_rows_below_the_versions_read_add_type_row_deletes() {
        let rbt = IndexKey::ResourcesByType;
        let type_deletes = |r1_version: i32, found: &[StaleIndexRow]| {
            let row = r1(
                r1_version,
                lu(r1_version.into()),
                std::slice::from_ref(&rbt),
            );
            let below: Vec<&StaleIndexRow> = found.iter().collect();
            let plan = plan_below(&row, &below).unwrap();
            let read: Vec<DateTime<Utc>> = plan
                .type_row_versions
                .iter()
                .map(|v| lu((*v).into()))
                .collect();
            let delta = plan.delta_with(&row, &read);
            let (_, deletes) = flat(&delta);
            let count = deletes.iter().filter(|(k, _)| *k == rbt).count();
            assert!(count <= plan.rows(&row), "the budget counts every delete");
            (count, plan.type_row_versions.len(), plan.reads_from)
        };
        // R1 at 10, a found type row of version 1: below the versions read (2 to 9).
        assert_eq!(
            type_deletes(10, &[s(rbt.clone(), Some(lu(1)), 1)]),
            (9, 8, 2)
        );
        // R1 at 12, found token rows of versions 1, 2 and 3; the read starts at 4.
        assert_eq!(
            type_deletes(
                12,
                &[
                    s(token("s", "1"), Some(lu(1)), 1),
                    s(token("s", "2"), Some(lu(2)), 2),
                    s(token("s", "3"), Some(lu(3)), 3),
                ],
            ),
            (11, 8, 4)
        );
        // Control: a found row inside the versions read replaces that version's reservation.
        assert_eq!(
            type_deletes(10, &[s(rbt.clone(), Some(lu(5)), 5)]),
            (8, 7, 2)
        );
    }

    #[test]
    fn once_32_repairs_are_admitted_later_entries_still_run_the_checks_before_budget() {
        let rbt = IndexKey::ResourcesByType;
        let row = r1(2, lu(2), std::slice::from_ref(&rbt));
        let mut queue: Vec<QueuedRepair> = (0..MAX_REPAIRS_PER_SEARCH)
            .map(|_| queued("p", Some(row.clone()), found_rows(1)))
            .collect();
        let mut bad_keys = row.clone();
        bad_keys.index_keys = Some(vec![0x02, 0x00]);
        queue.push(queued("p", Some(row.clone()), found_rows(1)));
        queue.push(queued("p", Some(bad_keys), found_rows(1)));
        queue.push(queued(
            "p",
            Some(row.clone()),
            vec![s(rbt.clone(), Some(lu(3)), 3)],
        ));
        queue.push(queued(
            "p",
            Some(row.clone()),
            vec![s(rbt.clone(), Some(lu(2)), 2)],
        ));
        queue.push(queued("p", None, found_rows(1)));
        let sizes = admitted_sizes(&queue);
        assert!(sizes[..MAX_REPAIRS_PER_SEARCH].iter().all(|r| *r == Ok(3)));
        assert_eq!(
            sizes[MAX_REPAIRS_PER_SEARCH..],
            [
                Err(SkipReason::Budget),
                Err(SkipReason::UndecodableKeys),
                Err(SkipReason::TagAhead),
                Err(SkipReason::NotStale),
                Err(SkipReason::NoRow),
            ]
        );
    }

    #[test]
    fn the_message_of_a_refused_row_names_no_indexed_value() {
        let message =
            StaleIndexRow::new(token("identifier", "secret-mrn-42"), None, 1).unwrap_err();
        assert!(!message.contains("secret-mrn-42"), "{message}");
        assert!(message.contains("token_code_index"), "{message}");
    }

    /// The whole phase has one deadline. With a deadline of zero the driver
    /// polls each repair once, which sends its version-row read
    /// (ADR-aacruzgon-0097), then sees the deadline
    /// has passed and drops them, so no repair can finish: the cut does not
    /// depend on the node's speed or the clock. Every repair is `Failed`,
    /// counted, and `run` returns at once. A second, ordinary run repeats
    /// them and ends consistent.
    #[tokio::test]
    async fn repair_returns_at_its_deadline_with_the_unfinished_failed() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let t = tenant_id("repair-deadline");
        let tenant = context(&t);
        let rows = [
            ("p", updated(&backend, &tenant, &t, "p").await),
            ("q", updated(&backend, &tenant, &t, "q").await),
        ];
        let queue = || {
            let mut context = RepairContext::new(&t);
            for (id, (row, stale)) in &rows {
                context.queue("Patient", id, Some(row.clone()), stale.clone());
            }
            context
        };

        let before = backend.repair_stats();
        let outcomes = queue().run_within(&backend, Duration::ZERO).await;
        let stats = backend.repair_stats().since(&before);
        eprintln!("[repair case=deadline {stats}]");
        assert_eq!(outcomes.len(), 2);
        for outcome in &outcomes {
            assert!(
                matches!(
                    outcome,
                    RepairOutcome::Failed {
                        failure: WriteFailure::TriesExhausted,
                        ..
                    }
                ),
                "{outcomes:?}"
            );
        }
        assert_eq!((stats.queued, stats.failed, stats.repaired), (2, 2, 0));

        let outcomes = queue().run(&backend).await;
        assert!(
            outcomes
                .iter()
                .all(|o| matches!(o, RepairOutcome::Repaired { full: true, .. })),
            "{outcomes:?}"
        );
        assert_consistent(&check(&backend, &t).await);
    }

    /// `run_by` with the search's deadline already passed cuts every
    /// repair at its first poll, as a zero deadline does: `Failed`, counted.
    /// With one an hour away, capped at `request_timeout_ms`, the same queue
    /// is repaired ("Step 6's contract").
    #[tokio::test]
    async fn run_by_a_passed_deadline_cuts_every_repair() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let t = tenant_id("repair-run-by");
        let tenant = context(&t);
        let rows = [
            ("p", updated(&backend, &tenant, &t, "p").await),
            ("q", updated(&backend, &tenant, &t, "q").await),
        ];
        let queue = || {
            let mut context = RepairContext::new(&t);
            for (id, (row, stale)) in &rows {
                context.queue("Patient", id, Some(row.clone()), stale.clone());
            }
            context
        };

        let before = backend.repair_stats();
        let outcomes = queue().run_by(&backend, tokio::time::Instant::now()).await;
        let stats = backend.repair_stats().since(&before);
        assert_eq!(
            outcomes,
            [RepairOutcome::Failed {
                failure: WriteFailure::TriesExhausted,
                index: IndexWriteStats::default(),
            }; 2]
        );
        assert_eq!((stats.queued, stats.failed, stats.repaired), (2, 2, 0));

        let hour = tokio::time::Instant::now() + Duration::from_secs(3600);
        let outcomes = queue().run_by(&backend, hour).await;
        assert!(
            outcomes
                .iter()
                .all(|o| matches!(o, RepairOutcome::Repaired { full: true, .. })),
            "{outcomes:?}"
        );
        assert_consistent(&check(&backend, &t).await);
    }

    /// Five repairs and two skips with a deadline of zero. The driver polls
    /// the first four repairs once, which sends their version-row reads
    /// (ADR-aacruzgon-0097), then drops them; the fifth never starts. So all
    /// five are `Failed` with nothing packed, since none reached its batches,
    /// the skips behind them stay skips, and the counters equal the sum of
    /// the outcomes. What a repair cut after it packed reports is
    /// `a_cut_repair_reports_what_it_packed_and_one_that_never_started_nothing`'s.
    #[tokio::test]
    async fn skips_behind_cut_repairs_stay_skips_and_the_counters_add_up() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let t = tenant_id("repair-cut");
        let tenant = context(&t);
        let mut rows = Vec::new();
        for i in 0..5 {
            let id = format!("r{i}");
            rows.push((id.clone(), updated(&backend, &tenant, &t, &id).await));
        }
        let queue = || {
            let mut context = RepairContext::new(&t);
            for (id, (row, stale)) in &rows {
                context.queue("Patient", id, Some(row.clone()), stale.clone());
            }
            context.queue("Patient", "none0", None, Vec::new());
            context.queue("Patient", "none1", None, Vec::new());
            context
        };

        let before = backend.repair_stats();
        let outcomes = queue().run_within(&backend, Duration::ZERO).await;
        let stats = backend.repair_stats().since(&before);
        eprintln!("[repair case=cut {stats}]");
        assert_eq!(outcomes.len(), 7);
        assert_eq!(
            outcomes[..5],
            [RepairOutcome::Failed {
                failure: WriteFailure::TriesExhausted,
                index: IndexWriteStats::default(),
            }; 5]
        );
        assert_eq!(
            outcomes[5..],
            [RepairOutcome::Skipped(SkipReason::NoRow); 2]
        );
        assert_eq!(
            (
                stats.queued,
                stats.repaired,
                stats.failed,
                stats.skipped_no_row
            ),
            (7, 0, 5, 2)
        );
        assert_eq!((stats.rows_inserted, stats.rows_deleted), (0, 0));

        let outcomes = queue().run(&backend).await;
        assert!(
            outcomes[..5]
                .iter()
                .all(|o| matches!(o, RepairOutcome::Repaired { full: true, .. })),
            "{outcomes:?}"
        );
        assert_consistent(&check(&backend, &t).await);
    }

    /// A Patient with more than 64 keys whose update crashed after its
    /// version row: a partial repair moves the found `resources_by_type`
    /// row to the current version, so `count` never drops the resource.
    #[tokio::test]
    async fn a_partial_repair_moves_the_type_row_and_count_stays() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let t = tenant_id("repair-partial");
        let tenant = context(&t);
        let body = |active: bool| {
            let identifiers: Vec<Json> = (0..25)
                .map(|i| json!({"system": "urn:repair", "value": format!("v{i}")}))
                .collect();
            json!({"resourceType": "Patient", "id": "p", "active": active, "identifier": identifiers})
        };
        let p = backend
            .create(&tenant, "Patient", body(true), test_fhir_version())
            .await
            .expect("create p");
        let first = r1_of(&backend, &t, "p").await;
        let (lu1, k1) = (first.last_updated, keys_of(&first));
        crash_update(&backend, &tenant, &t, &p, body(false)).await;
        let row = r1_of(&backend, &t, "p").await;
        assert_eq!(row.version_id, 2);
        let (lu2, k2) = (row.last_updated, keys_of(&row));
        assert!(k2.len() > MAX_FULL_REPAIR_KEYS, "{} keys", k2.len());
        assert_eq!(backend.count(&tenant, Some("Patient")).await.unwrap(), 1);

        let stale = found(&type_search(&backend, &t).await, "p", 2);
        assert_eq!(stale.len(), 1);
        let mut context = RepairContext::new(&t);
        context.queue("Patient", "p", Some(row.clone()), stale);
        let (before, at) = (backend.repair_stats(), backend.statement_counts());
        let outcomes = context.run(&backend).await;
        let stats = backend.repair_stats().since(&before);
        let spent = backend.statement_counts().since(&at);
        let [RepairOutcome::Repaired { full: false, index }] = outcomes[..] else {
            panic!("{outcomes:?}");
        };
        // A partial plan reads only R1's version row: it deletes no type row
        // it did not find, so it needs no older version (ADR-aacruzgon-0097).
        assert_eq!((spent.read, spent.serial_read, spent.cas), (1, 0, 0));
        assert_eq!((index.rows_inserted, index.rows_deleted), (1, 1));
        assert_eq!((stats.repaired, stats.repaired_partial), (1, 1));
        assert_eq!(backend.count(&tenant, Some("Patient")).await.unwrap(), 1);
        let rows: Vec<_> = type_search(&backend, &t)
            .await
            .into_iter()
            .filter(|(id, ..)| id == "p")
            .map(|(_, at, tag)| (at, tag))
            .collect();
        assert_eq!(rows, [(lu2, 2)]);
        // Only the found row was written: the token rows wait for the sweeper.
        let report = check(&backend, &t).await;
        assert_eq!(
            report.kinds(),
            expect(&[
                ("missing_row", k2.len() - 1),
                ("stray_row", not_produced(&k1, lu1, &k2, lu2) - 1),
            ]),
            "{report}"
        );

        // The sweeper's full delta then leaves the tenant consistent.
        let previous: Vec<IndexRow<'_>> = k1.iter().map(|k| (k, lu1)).collect();
        let delta = index_delta(
            &previous,
            VersionKeys {
                version_id: 2,
                last_updated: lu2,
                fhir_version: row.fhir_version_text(),
                keys: &k2,
            },
        );
        let done = backend
            .write_index_delta(&key(&t, "p"), &delta, write_ts_of(lu2), 3)
            .await;
        assert_eq!(done.result, Ok(()));
        assert_eq!(backend.count(&tenant, Some("Patient")).await.unwrap(), 1);
        assert_consistent(&check(&backend, &t).await);
    }

    /// ADR-aacruzgon-0096. An update from `gender` male to female crashed
    /// after its version row, and the search found only the stale
    /// `gender=male` token row, not the type row. The full repair inserts
    /// version 2's type row and also deletes version 1's, so `count` stays
    /// 1 and the resource has one `resources_by_type` row. Before the rule,
    /// version 1's type row stayed and `count` read 2. The control finds the
    /// type row itself, which the repair moves as before.
    #[tokio::test]
    async fn a_full_repair_from_a_token_row_moves_the_type_row_and_count_stays() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        for found_type_row in [false, true] {
            let t = tenant_id(if found_type_row {
                "repair-type-row-found"
            } else {
                "repair-token-row-found"
            });
            let tenant = context(&t);
            let gender = |code: &str| json!({"resourceType": "Patient", "id": "p", "gender": code});
            let p = backend
                .create(&tenant, "Patient", gender("male"), test_fhir_version())
                .await
                .expect("create p");
            let first = r1_of(&backend, &t, "p").await;
            let lu1 = first.last_updated;
            let male = keys_of(&first)
                .into_iter()
                .find(|k| matches!(k, IndexKey::TokenCode { param, .. } if param == "gender"))
                .expect("the gender key");
            crash_update(&backend, &tenant, &t, &p, gender("female")).await;
            let row = r1_of(&backend, &t, "p").await;
            assert_eq!(row.version_id, 2);
            let (lu2, k2) = (row.last_updated, keys_of(&row));
            assert_eq!(backend.count(&tenant, Some("Patient")).await.unwrap(), 1);

            let stale = if found_type_row {
                found(&type_search(&backend, &t).await, "p", 2)
            } else {
                vec![StaleIndexRow::new(male, Some(lu1), 1).unwrap()]
            };
            assert_eq!(stale.len(), 1);
            let mut context = RepairContext::new(&t);
            context.queue("Patient", "p", Some(row.clone()), stale);
            let outcomes = context.run(&backend).await;
            let [RepairOutcome::Repaired { full: true, index }] = outcomes[..] else {
                panic!("{outcomes:?}");
            };
            assert_eq!(
                backend.count(&tenant, Some("Patient")).await.unwrap(),
                1,
                "found_type_row={found_type_row}"
            );
            // The found row, and version 1's type row: found, or deleted at
            // the found row's `last_updated`.
            assert_eq!(
                (index.rows_inserted, index.rows_deleted),
                (k2.len() as u64, if found_type_row { 1 } else { 2 }),
                "found_type_row={found_type_row}"
            );
            let rows: Vec<_> = type_search(&backend, &t)
                .await
                .into_iter()
                .filter(|(id, ..)| id == "p")
                .map(|(_, at, tag)| (at, tag))
                .collect();
            assert_eq!(rows, [(lu2, 2)], "found_type_row={found_type_row}");
        }
    }

    /// The type rows of `p`, by tag, in `type_search`'s order.
    async fn type_row_tags(backend: &CassandraBackend, t: &str) -> Vec<i32> {
        type_search(backend, t)
            .await
            .into_iter()
            .filter(|(id, ..)| id == "p")
            .map(|(_, _, tag)| tag)
            .collect()
    }

    /// ADR-aacruzgon-0097. An update whose version row fails all its tries
    /// answers success and skips its index step (IW24), so R1 names version
    /// 2 while only version 1's index rows and version row exist. The repair
    /// reads version 2's row first, finds none and sends nothing: the type
    /// rows stay at version 1, so search never finds a version vread cannot
    /// open. Before the rule it wrote version 2's rows, and vread of 2 found
    /// nothing. The control, a crash after the version row, is repaired.
    #[tokio::test]
    async fn repair_skips_a_version_with_no_version_row_and_sends_nothing() {
        use crate::core::VersionedStorage;
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        for version_row_fails in [true, false] {
            let t = tenant_id(if version_row_fails {
                "repair-no-version-row"
            } else {
                "repair-version-row"
            });
            let tenant = context(&t);
            let p = backend
                .create(&tenant, "Patient", patient(), test_fhir_version())
                .await
                .expect("create p");
            if version_row_fails {
                // V3 (step 2) shares V1's text, so let it through; then V1
                // fails every try.
                backend.session.inject_fault(
                    StatementKind::Write,
                    "INSERT INTO resource_versions",
                    Fault::PassThrough,
                );
                for _ in 0..3 {
                    backend.session.inject_fault(
                        StatementKind::Write,
                        "INSERT INTO resource_versions",
                        Fault::FailWithUnavailable,
                    );
                }
                backend
                    .update(&tenant, &p, changed())
                    .await
                    .expect("the update answers success (G23)");
            } else {
                crash_update(&backend, &tenant, &t, &p, changed()).await;
            }
            let row = r1_of(&backend, &t, "p").await;
            assert_eq!(row.version_id, 2);
            let versions = version_ids(&backend, &t, "Patient", "p").await;
            assert_eq!(
                versions,
                if version_row_fails {
                    vec![1]
                } else {
                    vec![1, 2]
                }
            );
            assert_eq!(type_row_tags(&backend, &t).await, [1]);

            let stale = found(&type_search(&backend, &t).await, "p", 2);
            let mut context = RepairContext::new(&t);
            context.queue("Patient", "p", Some(row.clone()), stale);
            let (before, at) = (backend.repair_stats(), backend.statement_counts());
            let outcomes = context.run(&backend).await;
            let stats = backend.repair_stats().since(&before);
            let spent = backend.statement_counts().since(&at);
            eprintln!("[repair case=no-version-row={version_row_fails} {stats}]");
            let vread = backend
                .vread(&tenant, "Patient", "p", "2")
                .await
                .expect("vread");
            if version_row_fails {
                assert!(vread.is_none(), "no version 2 to open");
                assert_eq!(
                    type_row_tags(&backend, &t).await,
                    [1],
                    "search must not find version 2"
                );
                assert_eq!(outcomes, [RepairOutcome::Skipped(SkipReason::NoVersionRow)]);
                assert_eq!(spent.batch + spent.write, 0, "nothing sent");
                assert_eq!(
                    (stats.skipped_no_version_row, stats.repaired, stats.failed),
                    (1, 0, 0)
                );
                assert_eq!((stats.rows_inserted, stats.rows_deleted), (0, 0));
            } else {
                assert!(
                    matches!(outcomes[..], [RepairOutcome::Repaired { full: true, .. }]),
                    "{outcomes:?}"
                );
                assert_eq!((stats.skipped_no_version_row, stats.repaired), (0, 1));
                assert_eq!(type_row_tags(&backend, &t).await, [2]);
                assert!(vread.is_some());
            }
            assert_eq!(
                spent.read, 2,
                "R1's version row and the older versions' range"
            );
            assert_eq!((spent.serial_read, spent.cas), (0, 0));
        }
    }

    /// A version-row read that fails, R1's row or the older versions' range,
    /// leaves the repair `Failed` with nothing packed or sent, and counted
    /// (ADR-aacruzgon-0097). The two are sent together, so both count.
    #[tokio::test]
    async fn a_failed_version_row_read_fails_the_repair_and_sends_nothing() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        for (name, failing) in [
            ("r1", SELECT_VERSION),
            ("older", SELECT_OLDER_VERSION_TIMES),
        ] {
            let t = tenant_id(&format!("repair-version-read-fails-{name}"));
            let tenant = context(&t);
            let p = backend
                .create(&tenant, "Patient", patient(), test_fhir_version())
                .await
                .expect("create p");
            crash_update(&backend, &tenant, &t, &p, changed()).await;
            let row = r1_of(&backend, &t, "p").await;
            let stale = found(&type_search(&backend, &t).await, "p", 2);
            backend
                .session
                .inject_fault(StatementKind::Read, failing, Fault::FailWithUnavailable);
            let mut context = RepairContext::new(&t);
            context.queue("Patient", "p", Some(row.clone()), stale.clone());
            let (before, at) = (backend.repair_stats(), backend.statement_counts());
            let outcomes = context.run(&backend).await;
            let stats = backend.repair_stats().since(&before);
            let spent = backend.statement_counts().since(&at);
            assert_eq!(
                outcomes,
                [RepairOutcome::Failed {
                    failure: WriteFailure::TriesExhausted,
                    index: IndexWriteStats::default(),
                }],
                "{name}"
            );
            assert_eq!((spent.read, spent.batch + spent.write), (2, 0), "{name}");
            assert_eq!((stats.failed, stats.repaired), (1, 0), "{name}");
            assert_eq!((stats.rows_inserted, stats.rows_deleted), (0, 0), "{name}");
            assert_eq!(type_row_tags(&backend, &t).await, [1], "{name}");

            // A later search's repair, with the reads answered, heals it.
            let mut context = RepairContext::new(&t);
            context.queue("Patient", "p", Some(row), stale);
            let outcomes = context.run(&backend).await;
            assert!(
                matches!(outcomes[..], [RepairOutcome::Repaired { full: true, .. }]),
                "{name}: {outcomes:?}"
            );
            assert_eq!(type_row_tags(&backend, &t).await, [2], "{name}");
        }
    }

    /// CodeRabbit on #124 (`PRRT_kwDOVAIJX868lMDq`): on RF 3 a version row
    /// that reached one replica can be seen by a `LOCAL_QUORUM` read, and
    /// Cassandra 5.0.9's blocking read repair copies only the row's liveness
    /// and the cells that read selects, so a read of `last_updated` alone
    /// leaves a second replica, and so a quorum, holding the row without
    /// `data`, and vread answers a 500. A single node models that state
    /// directly. `no-data`: an update whose version row failed every try
    /// (IW24), then what the read repair copies, an `INSERT` of the row's key
    /// and `last_updated` only. `not-json`: an update crashed after its
    /// version row, then `data` replaced by text that is not JSON. vread
    /// cannot open version 2, and repair, which reads R1's row as vread reads
    /// it, skips it as `NoVersionRow` and sends nothing: the type rows stay
    /// at version 1. The control, the whole row, is repaired. Each repair
    /// sends two reads, R1's row and the older versions' range.
    #[tokio::test]
    async fn a_version_row_vread_cannot_open_is_skipped_and_sends_nothing() {
        use crate::core::VersionedStorage;
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        for case in ["no-data", "not-json", "whole-row"] {
            // `not-json` plants non-JSON `data`: the post-suite check skips `test-planted-`.
            // Each id is at most `MAX_TENANT_ID_LEN` (64) bytes, as `TenantId::parse` requires.
            let t = if case == "not-json" {
                tenant_id("planted-repair-not-json")
            } else {
                tenant_id(&format!("repair-vrow-{case}"))
            };
            let tenant = context(&t);
            let p = backend
                .create(&tenant, "Patient", patient(), test_fhir_version())
                .await
                .expect("create p");
            if case == "no-data" {
                // V3 (step 2) shares V1's text, so let it through; then V1
                // fails every try.
                backend.session.inject_fault(
                    StatementKind::Write,
                    "INSERT INTO resource_versions",
                    Fault::PassThrough,
                );
                for _ in 0..3 {
                    backend.session.inject_fault(
                        StatementKind::Write,
                        "INSERT INTO resource_versions",
                        Fault::FailWithUnavailable,
                    );
                }
                backend
                    .update(&tenant, &p, changed())
                    .await
                    .expect("the update answers success (G23)");
                assert_eq!(version_ids(&backend, &t, "Patient", "p").await, [1]);
            } else {
                crash_update(&backend, &tenant, &t, &p, changed()).await;
            }
            let row = r1_of(&backend, &t, "p").await;
            assert_eq!(row.version_id, 2);
            let at_version_2 = || {
                vec![
                    Value::from(t.as_str()),
                    Value::from("Patient"),
                    Value::from("p"),
                    Value::from(2_i32),
                ]
            };
            match case {
                "no-data" => {
                    let mut values = at_version_2();
                    values.push(Value::from(row.last_updated));
                    backend
                        .session
                        .execute(
                            "INSERT INTO resource_versions \
                             (tenant_id, resource_type, id, version_id, last_updated) \
                             VALUES (?, ?, ?, ?, ?)",
                            values,
                            StatementKind::Write,
                        )
                        .await
                        .expect("the read repair's partial row");
                }
                "not-json" => {
                    let mut values = vec![Value::from("not json")];
                    values.extend(at_version_2());
                    backend
                        .session
                        .execute(
                            "UPDATE resource_versions SET data = ? \
                             WHERE tenant_id = ? AND resource_type = ? AND id = ? AND version_id = ?",
                            values,
                            StatementKind::Write,
                        )
                        .await
                        .expect("set data");
                }
                _ => {}
            }
            let opens = case == "whole-row";
            let vread = backend.vread(&tenant, "Patient", "p", "2").await;
            assert_eq!(vread.is_ok(), opens, "{case}: {vread:?}");
            assert_eq!(type_row_tags(&backend, &t).await, [1], "{case}");

            let stale = found(&type_search(&backend, &t).await, "p", 2);
            let mut context = RepairContext::new(&t);
            context.queue("Patient", "p", Some(row.clone()), stale);
            let (before, at) = (backend.repair_stats(), backend.statement_counts());
            let outcomes = context.run(&backend).await;
            let stats = backend.repair_stats().since(&before);
            let spent = backend.statement_counts().since(&at);
            eprintln!("[repair case=version-row-{case} {stats}]");
            assert_eq!(
                spent.read, 2,
                "{case}: R1's row and the older versions' range"
            );
            assert_eq!((spent.serial_read, spent.cas), (0, 0), "{case}");
            if opens {
                assert!(
                    matches!(outcomes[..], [RepairOutcome::Repaired { full: true, .. }]),
                    "{case}: {outcomes:?}"
                );
                assert_eq!((stats.skipped_no_version_row, stats.repaired), (0, 1));
                assert_eq!(type_row_tags(&backend, &t).await, [2], "{case}");
            } else {
                assert_eq!(
                    outcomes,
                    [RepairOutcome::Skipped(SkipReason::NoVersionRow)],
                    "{case}"
                );
                assert_eq!(spent.batch + spent.write, 0, "{case}: nothing sent");
                assert_eq!(
                    (stats.skipped_no_version_row, stats.repaired, stats.failed),
                    (1, 0, 0),
                    "{case}"
                );
                assert_eq!(
                    type_row_tags(&backend, &t).await,
                    [1],
                    "{case}: search must not find version 2"
                );
            }
        }
    }

    /// Patient `p` (`gender` male, `birthDate` 2001-01-01), then an update of
    /// its `birthDate` that crashed after its version row. Queued: R1 and
    /// version 1's stale `birthdate` date row, which has no `last_updated`;
    /// with `with_token`, also version 1's `gender` row (at lu1). Returns
    /// `count`, the type rows' tags and the outcome.
    async fn date_row_repair(
        backend: &Arc<CassandraBackend>,
        with_token: bool,
    ) -> (u64, Vec<i32>, RepairOutcome) {
        let t = tenant_id(if with_token {
            "repair-date-and-token"
        } else {
            "repair-date-only"
        });
        let tenant = context(&t);
        let body = |date: &str| json!({"resourceType": "Patient", "id": "p", "gender": "male", "birthDate": date});
        let p = backend
            .create(&tenant, "Patient", body("2001-01-01"), test_fhir_version())
            .await
            .expect("create p");
        let first = r1_of(backend, &t, "p").await;
        let k1 = keys_of(&first);
        let birthdate = k1
            .iter()
            .find(|k| matches!(k, IndexKey::Date { param, .. } if param == "birthdate"))
            .expect("the birthdate key")
            .clone();
        crash_update(backend, &tenant, &t, &p, body("2002-02-02")).await;
        let row = r1_of(backend, &t, "p").await;
        assert_eq!(row.version_id, 2);
        let mut stale = vec![StaleIndexRow::new(birthdate, None, 1).unwrap()];
        if with_token {
            let male = k1
                .iter()
                .find(|k| matches!(k, IndexKey::TokenCode { param, .. } if param == "gender"))
                .expect("the gender key")
                .clone();
            stale.push(StaleIndexRow::new(male, Some(first.last_updated), 1).unwrap());
        }
        let mut context = RepairContext::new(&t);
        context.queue("Patient", "p", Some(row), stale);
        let outcomes = context.run(backend).await;
        let count = backend.count(&tenant, Some("Patient")).await.unwrap();
        (count, type_row_tags(backend, &t).await, outcomes[0])
    }

    /// The audit of #124's G1: a full repair started only from a date row
    /// (a date search's found set) deletes version 1's type row too, read
    /// from version 1's row of `resource_versions`, so `count` stays 1. With
    /// the found rows' `last_updated` alone, `count` read 2. The control also
    /// finds version 1's `gender` row, whose `last_updated` names the type row.
    #[tokio::test]
    async fn a_full_repair_from_a_date_row_only_moves_the_type_row() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        for with_token in [false, true] {
            let (count, tags, outcome) = date_row_repair(&backend, with_token).await;
            eprintln!(
                "[repair case=date-row with_token={with_token} count={count} tags={tags:?} {outcome:?}]"
            );
            assert_eq!(count, 1, "with_token={with_token}");
            assert_eq!(tags, [2], "with_token={with_token}");
            assert!(
                matches!(outcome, RepairOutcome::Repaired { full: true, .. }),
                "{outcome:?}"
            );
        }
    }

    /// The audit of #124's G2: version 2's type-row batch applied but its
    /// token batches did not, then version 3 crashed after its version row.
    /// The stale type row is version 2's, at lu2, which no found row names:
    /// the search finds version 1's `gender=male` row (at lu1), or, in the
    /// control, version 2's type row itself. The repair reads versions 1 to
    /// 3 and deletes version 2's type row too, so `count` stays 1.
    #[tokio::test]
    async fn a_full_repair_deletes_a_type_row_no_found_row_names() {
        use crate::core::VersionedStorage;
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        for found_type_row in [false, true] {
            let t = tenant_id(if found_type_row {
                "repair-chain-type-row"
            } else {
                "repair-chain-token-row"
            });
            let tenant = context(&t);
            let gender = |code: &str| json!({"resourceType": "Patient", "id": "p", "gender": code});
            let p = backend
                .create(&tenant, "Patient", gender("male"), test_fhir_version())
                .await
                .expect("create p");
            let first = r1_of(&backend, &t, "p").await;
            let lu1 = first.last_updated;
            let male = keys_of(&first)
                .into_iter()
                .find(|k| matches!(k, IndexKey::TokenCode { param, .. } if param == "gender"))
                .expect("the gender key");
            crash_update(&backend, &tenant, &t, &p, gender("female")).await;
            let v2 = r1_of(&backend, &t, "p").await;
            assert_eq!(v2.version_id, 2);
            // Only version 2's type-row partition: delete lu1's type row, insert lu2's.
            let rbt = [IndexKey::ResourcesByType];
            let previous: Vec<IndexRow<'_>> = vec![(&rbt[0], lu1)];
            let delta = index_delta(
                &previous,
                VersionKeys {
                    version_id: 2,
                    last_updated: v2.last_updated,
                    fhir_version: v2.fhir_version_text(),
                    keys: &rbt,
                },
            );
            let done = backend
                .write_index_delta(&key(&t, "p"), &delta, write_ts_of(v2.last_updated), 3)
                .await;
            assert_eq!(done.result, Ok(()));
            assert_eq!(type_row_tags(&backend, &t).await, [2]);
            let p2 = backend
                .vread(&tenant, "Patient", "p", "2")
                .await
                .expect("vread 2")
                .expect("version 2");
            crash_update(&backend, &tenant, &t, &p2, gender("other")).await;
            let row = r1_of(&backend, &t, "p").await;
            assert_eq!(row.version_id, 3);
            assert_eq!(backend.count(&tenant, Some("Patient")).await.unwrap(), 1);

            let stale = if found_type_row {
                found(&type_search(&backend, &t).await, "p", 3)
            } else {
                vec![StaleIndexRow::new(male, Some(lu1), 1).unwrap()]
            };
            let mut context = RepairContext::new(&t);
            context.queue("Patient", "p", Some(row.clone()), stale);
            let outcomes = context.run(&backend).await;
            let count = backend.count(&tenant, Some("Patient")).await.unwrap();
            let tags = type_row_tags(&backend, &t).await;
            eprintln!(
                "[repair case=chain found_type_row={found_type_row} count={count} tags={tags:?} {outcomes:?}]"
            );
            assert_eq!(count, 1, "found_type_row={found_type_row}");
            assert_eq!(tags, [3], "found_type_row={found_type_row}");
            assert!(
                matches!(outcomes[..], [RepairOutcome::Repaired { full: true, .. }]),
                "{outcomes:?}"
            );
        }
    }

    /// The re-audit of #124's H1, the mirror of G2: version 2's token batch
    /// applied but its type-row batch did not, so the type row stays at lu1
    /// (tag 1); then version 3 crashed after its version row. A `gender`
    /// search finds version 2's `female` row (tag 2, at lu2), which names
    /// version 2 only. The repair reads back 8 versions below R1 whatever
    /// the found tags, so version 1's type row is deleted too and `count`
    /// stays 1. Reading only from the lowest found tag left it, and `count`
    /// read 2. The control also hands over the type search's rows (tag 1).
    #[tokio::test]
    async fn a_full_repair_deletes_a_type_row_below_the_lowest_found_tag() {
        use crate::core::VersionedStorage;
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        for found_type_row in [false, true] {
            let t = tenant_id(if found_type_row {
                "repair-below-tag-type-row"
            } else {
                "repair-below-tag-token-row"
            });
            let tenant = context(&t);
            let gender = |code: &str| json!({"resourceType": "Patient", "id": "p", "gender": code});
            let p = backend
                .create(&tenant, "Patient", gender("male"), test_fhir_version())
                .await
                .expect("create p");
            let first = r1_of(&backend, &t, "p").await;
            let lu1 = first.last_updated;
            let gender_key = |row: &ResourceRow| {
                keys_of(row)
                    .into_iter()
                    .find(|k| matches!(k, IndexKey::TokenCode { param, .. } if param == "gender"))
                    .expect("the gender key")
            };
            let male = gender_key(&first);
            crash_update(&backend, &tenant, &t, &p, gender("female")).await;
            let v2 = r1_of(&backend, &t, "p").await;
            assert_eq!(v2.version_id, 2);
            let female = gender_key(&v2);
            // Only version 2's token partition: delete male at lu1, insert female at lu2.
            let old = [male];
            let previous: Vec<IndexRow<'_>> = vec![(&old[0], lu1)];
            let next = [female.clone()];
            let delta = index_delta(
                &previous,
                VersionKeys {
                    version_id: 2,
                    last_updated: v2.last_updated,
                    fhir_version: v2.fhir_version_text(),
                    keys: &next,
                },
            );
            let done = backend
                .write_index_delta(&key(&t, "p"), &delta, write_ts_of(v2.last_updated), 3)
                .await;
            assert_eq!(done.result, Ok(()));
            assert_eq!(type_row_tags(&backend, &t).await, [1]);
            let p2 = backend
                .vread(&tenant, "Patient", "p", "2")
                .await
                .expect("vread 2")
                .expect("version 2");
            crash_update(&backend, &tenant, &t, &p2, gender("other")).await;
            let row = r1_of(&backend, &t, "p").await;
            assert_eq!(row.version_id, 3);
            assert_eq!(backend.count(&tenant, Some("Patient")).await.unwrap(), 1);

            let mut stale = vec![StaleIndexRow::new(female, Some(v2.last_updated), 2).unwrap()];
            if found_type_row {
                stale.extend(found(&type_search(&backend, &t).await, "p", 3));
            }
            let mut context = RepairContext::new(&t);
            context.queue("Patient", "p", Some(row.clone()), stale);
            let outcomes = context.run(&backend).await;
            let count = backend.count(&tenant, Some("Patient")).await.unwrap();
            let tags = type_row_tags(&backend, &t).await;
            eprintln!(
                "[repair case=below-tag found_type_row={found_type_row} count={count} tags={tags:?} {outcomes:?}]"
            );
            assert_eq!(count, 1, "found_type_row={found_type_row}");
            assert_eq!(tags, [3], "found_type_row={found_type_row}");
            assert!(
                matches!(outcomes[..], [RepairOutcome::Repaired { full: true, .. }]),
                "{outcomes:?}"
            );
        }
    }

    /// A repair the deadline cuts after it packed reports the rows it
    /// packed, and counts them (ADR-sam-michaels-0008, pull request 7, item
    /// 3). Its type-row batch is held, so the version read and the pack
    /// finish and the cut falls while that batch is pending.
    #[tokio::test]
    async fn a_repair_cut_after_it_packed_reports_its_packed_rows() {
        let Some(backend) = backend().await else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return;
        };
        let t = tenant_id("repair-cut-packed");
        let tenant = context(&t);
        let (row, stale) = updated(&backend, &tenant, &t, "p").await;
        let k2_len = keys_of(&row).len() as u64;
        backend.session.inject_fault(
            StatementKind::Write,
            "INSERT INTO resources_by_type",
            Fault::Hold,
        );
        let mut context = RepairContext::new(&t);
        context.queue("Patient", "p", Some(row.clone()), stale.clone());
        let before = backend.repair_stats();
        let outcomes = context
            .run_within(&backend, Duration::from_millis(1_000))
            .await;
        let stats = backend.repair_stats().since(&before);
        let [RepairOutcome::Failed { failure, index }] = outcomes[..] else {
            panic!("{outcomes:?}");
        };
        assert_eq!(failure, WriteFailure::TriesExhausted);
        assert_eq!((index.rows_inserted, index.rows_deleted), (k2_len, 1));
        assert_eq!((stats.failed, stats.repaired), (1, 0));
        assert_eq!((stats.rows_inserted, stats.rows_deleted), (k2_len, 1));

        let mut context = RepairContext::new(&t);
        context.queue("Patient", "p", Some(row), stale);
        let outcomes = context.run(&backend).await;
        assert!(
            matches!(outcomes[..], [RepairOutcome::Repaired { full: true, .. }]),
            "{outcomes:?}"
        );
        assert_consistent(&check(&backend, &t).await);
    }
}
