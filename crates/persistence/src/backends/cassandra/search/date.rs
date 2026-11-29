//! Date search (roadmap 6b, #132, Diya).
//!
//! Compiles one date parameter and its comma-separated alternatives into
//! bounded reads of the start and end indexes. The residual checks current
//! resource values after the framework validates the index row versions.

use std::borrow::Cow;
use std::collections::{HashSet, VecDeque};
use std::ops::Bound::{self, Excluded, Included, Unbounded};
use std::ops::RangeBounds;

use async_trait::async_trait;
use cdrs_tokio::types::{IntoRustByName, rows::Row, value::Value};
use chrono::{DateTime, TimeDelta, Utc};
use futures::stream::{self, BoxStream, StreamExt};

use super::super::errors::{map_driver_error, unsupported};
use super::super::index_keys::{IndexKey, index_text};
use super::super::session::{CassandraSession, DriverError, StatementKind};
use super::paging::{DateTable, Order, OrderKey, Position};
use super::{
    Candidate, CompileCtx, Drive, FoundRow, LoadedResource, ParamPlan, ReadCtx, Undecodable,
};
use crate::error::{SearchError, StorageResult};
use crate::search::date_value::{
    FhirDateValue, RangeCondition, RangePredicate, StorageResolution, indexed_range, open_end,
    parse_stored_date,
};
use crate::search::value_parser::has_empty_value;
use crate::search::{DateEnd, IndexValue};
use crate::types::{SearchParamType, SearchParameter, SearchPrefix};

/// Compiles one parameter into its plan. The dispatcher validates the
/// supported query shape before calling this module.
pub(crate) fn compile(
    param: &SearchParameter,
    _ctx: &CompileCtx<'_>,
) -> StorageResult<Box<dyn ParamPlan>> {
    if param.param_type != SearchParamType::Date {
        return Err(unsupported("date search (#132)"));
    }
    if param.values.is_empty() || has_empty_value(param) {
        return Err(SearchError::EmptyValue {
            param: param.name.clone(),
        }
        .into());
    }
    let values = param
        .values
        .iter()
        .map(|value| {
            FhirDateValue::parse(&value.value)
                .map(|parsed| (value.prefix, parsed))
                .map_err(|error| SearchError::InvalidDateValue {
                    param: param.name.clone(),
                    value: value.value.clone(),
                    reason: error.to_string(),
                })
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(Box::new(DatePlan::new(&param.name, &values)))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum DateIndex {
    Start,
    End,
}

impl DateIndex {
    fn table_name(self) -> &'static str {
        match self {
            Self::Start => "date_index",
            Self::End => "date_index_by_end",
        }
    }

    fn table(self) -> DateTable {
        match self {
            Self::Start => DateTable::Start,
            Self::End => DateTable::End,
        }
    }

    fn clustering_times(self, start: DateTime<Utc>, end: DateTime<Utc>) -> IndexedRange {
        match self {
            Self::Start => (start, end),
            Self::End => (end, start),
        }
    }
}

type DateBound = Bound<DateTime<Utc>>;

#[derive(Debug, PartialEq, Eq)]
struct DateSlice {
    index: DateIndex,
    lower: DateBound,
    upper: DateBound,
}

impl DateSlice {
    fn new(index: DateIndex, lower: DateBound, upper: DateBound) -> Self {
        Self {
            index,
            lower,
            upper,
        }
    }
}

/// A public position skips every row of its resource at that timestamp.
/// An internal position skips only through the last physical row read.
#[derive(Clone, Copy)]
enum DateAfter<'a> {
    Resource(DateTime<Utc>, &'a str),
    Row(i64, &'a str, i64),
}

impl DateAfter<'_> {
    fn time_millis(self) -> i64 {
        match self {
            Self::Resource(time, _) => time.timestamp_millis(),
            Self::Row(time, _, _) => time,
        }
    }
}

impl DateSlice {
    fn statement(
        &self,
        partition: [&str; 3],
        after: Option<DateAfter<'_>>,
        limit: i32,
    ) -> (String, Vec<Value>) {
        let table = self.index.table_name();
        let (column, other_column) = match self.index {
            DateIndex::Start => ("start", "end"),
            DateIndex::End => ("end", "start"),
        };
        let mut cql = format!(
            "SELECT start, id, end, version_id FROM {table} \
             WHERE tenant_id = ? AND resource_type = ? AND param = ?"
        );
        let mut values: Vec<Value> = partition.into_iter().map(Value::from).collect();

        // Cassandra accepts one lower clustering bound. Use the cursor only
        // once it reaches that bound.
        let cursor = after.filter(|after| match self.lower {
            Included(bound) => after.time_millis() >= bound.timestamp_millis(),
            Excluded(bound) => after.time_millis() > bound.timestamp_millis(),
            Unbounded => true,
        });
        match cursor {
            Some(DateAfter::Resource(time, id)) => {
                cql.push_str(&format!(" AND ({column}, id) > (?, ?)"));
                values.extend([Value::from(time), Value::from(id)]);
            }
            Some(DateAfter::Row(time, id, other_time)) => {
                cql.push_str(&format!(" AND ({column}, id, {other_column}) > (?, ?, ?)"));
                values.extend([Value::from(time), Value::from(id), Value::from(other_time)]);
            }
            None => match self.lower {
                Included(time) => {
                    cql.push_str(&format!(" AND {column} >= ?"));
                    values.push(Value::from(time));
                }
                Excluded(time) => {
                    cql.push_str(&format!(" AND {column} > ?"));
                    values.push(Value::from(time));
                }
                Unbounded => {}
            },
        }

        match self.upper {
            Included(time) => {
                cql.push_str(&format!(" AND {column} <= ?"));
                values.push(Value::from(time));
            }
            Excluded(time) => {
                cql.push_str(&format!(" AND {column} < ?"));
                values.push(Value::from(time));
            }
            Unbounded => {}
        }
        cql.push_str(" LIMIT ?");
        values.push(Value::from(limit));
        (cql, values)
    }

    async fn read(
        &self,
        session: &CassandraSession,
        partition: [&str; 3],
        after: Option<DateAfter<'_>>,
        limit: i32,
    ) -> Result<Vec<Row>, DriverError> {
        let (cql, values) = self.statement(partition, after, limit);
        session.rows(&cql, values, StatementKind::Read).await
    }
}

fn exclusive_date_limit() -> DateTime<Utc> {
    open_end(StorageResolution::Millis) + TimeDelta::milliseconds(1)
}

/// The parser clips queries reaching the end of year 9999 to its last
/// nanosecond. Keep the last millisecond in that half-open query range.
fn date_query(value: &FhirDateValue) -> Cow<'_, FhirDateValue> {
    let limit = exclusive_date_limit();
    if value.end == limit - TimeDelta::nanoseconds(1) {
        let mut adjusted = value.clone();
        adjusted.end = limit;
        Cow::Owned(adjusted)
    } else {
        Cow::Borrowed(value)
    }
}

/// Choose a superset of matching rows. The reader must still apply the shared
/// range predicate to every row. Slice order also sets the table order for ne.
fn date_slices(value: &FhirDateValue, prefix: SearchPrefix) -> Vec<DateSlice> {
    use DateIndex::{End, Start};
    use SearchPrefix::*;

    let value = date_query(value);
    let (start, end) = value.range_at(StorageResolution::Millis);
    // The encoder can clip the exclusive end of a range that covers the
    // final millisecond. Read rows at the sentinel for the residual check.
    let end_after = |bound| {
        if bound == open_end(StorageResolution::Millis) {
            Included(bound)
        } else {
            Excluded(bound)
        }
    };
    match prefix {
        Eq => vec![DateSlice::new(Start, Included(start), Excluded(end))],
        Ne => vec![
            DateSlice::new(Start, Unbounded, Excluded(start)),
            DateSlice::new(End, end_after(end), Unbounded),
        ],
        Gt => vec![DateSlice::new(End, end_after(end), Unbounded)],
        Lt => vec![DateSlice::new(Start, Unbounded, Excluded(start))],
        Ge => vec![DateSlice::new(End, end_after(start), Unbounded)],
        Le => vec![DateSlice::new(Start, Unbounded, Excluded(end))],
        Sa => vec![DateSlice::new(Start, Included(end), Unbounded)],
        Eb => vec![DateSlice::new(End, Unbounded, Included(start))],
        Ap => vec![DateSlice::new(
            Start,
            Unbounded,
            Excluded(approx_upper(&value, end)),
        )],
    }
}

/// Keep the shared approximation margin. Allow its exclusive upper bound
/// one millisecond beyond the last storable timestamp when the margin reaches
/// that far, so the window can cover the entire final millisecond.
fn approx_upper(value: &FhirDateValue, query_end: DateTime<Utc>) -> DateTime<Utc> {
    let limit = exclusive_date_limit();
    value
        .approx_margin()
        .after(query_end)
        .unwrap_or(limit)
        .min(limit)
}

#[derive(Clone)]
struct DateRangePredicate(RangePredicate);

impl DateRangePredicate {
    fn new(value: &FhirDateValue, prefix: SearchPrefix) -> Self {
        let value = date_query(value);
        let mut predicate = value.range_predicate(prefix, StorageResolution::Millis);
        if prefix == SearchPrefix::Ap {
            let (_, end) = value.range_at(StorageResolution::Millis);
            let upper = approx_upper(&value, end);
            for condition in predicate.any_of.iter_mut().flatten() {
                if let RangeCondition::StartBefore(high) = condition {
                    *high = upper;
                }
            }
        }
        Self(predicate)
    }

    fn matches(&self, start: DateTime<Utc>, end: DateTime<Utc>) -> bool {
        self.0.matches(start, end)
    }

    /// An indexed end at the sentinel may be the real exclusive end or a
    /// clipped end that includes the last millisecond. Keep a candidate if
    /// either is a match. Only the extracted value resolves the ambiguity.
    fn matches_row(&self, start: DateTime<Utc>, end: DateTime<Utc>) -> bool {
        if end == open_end(StorageResolution::Millis) {
            self.matches(start, exclusive_date_limit()) || (start < end && self.matches(start, end))
        } else {
            self.matches(start, end)
        }
    }
}

type IndexedRange = (DateTime<Utc>, DateTime<Utc>);

struct DateMatchRange {
    indexed: IndexedRange,
    comparison_end: DateTime<Utc>,
}

impl DateMatchRange {
    fn from_value(value: &IndexValue) -> Option<Self> {
        let IndexValue::Date {
            value: raw,
            end: kind,
            ..
        } = value
        else {
            return None;
        };
        let indexed @ (start, end) = indexed_range(value, StorageResolution::Millis)?;
        let comparison_end = if end != open_end(StorageResolution::Millis) {
            end
        } else if start == end {
            // A terminal point occupies the last unit of index precision.
            exclusive_date_limit()
        } else {
            let endpoint = match kind {
                DateEnd::Precision => Some(raw.as_str()),
                DateEnd::At(explicit) => Some(explicit.as_str()),
                DateEnd::Point => None,
                DateEnd::Open => {
                    // Compare through the final millisecond while keeping
                    // the stored endpoint for ordering and repair.
                    return Some(Self {
                        indexed,
                        comparison_end: exclusive_date_limit(),
                    });
                }
            };
            endpoint.and_then(parse_stored_date).map_or(end, |parsed| {
                // A closed range can reach the terminal millisecond even
                // when the stored exclusive end is clipped to its start.
                // Preserve the writer's minimum width for short Periods.
                date_query(&parsed)
                    .range_at(StorageResolution::Millis)
                    .1
                    .max(end)
            })
        };
        Some(Self {
            indexed,
            comparison_end,
        })
    }
}

struct DatePlan {
    param: String,
    partition_param: String,
    slices: Vec<(DateSlice, DateRangePredicate)>,
}

impl DatePlan {
    fn new(param: &str, values: &[(SearchPrefix, FhirDateValue)]) -> Self {
        let mut slices = Vec::new();
        for (prefix, value) in values {
            let predicate = DateRangePredicate::new(value, *prefix);
            slices.extend(
                date_slices(value, *prefix)
                    .into_iter()
                    .map(|slice| (slice, predicate.clone())),
            );
        }
        slices.sort_by_key(|(slice, _)| slice.index);
        Self {
            param: param.to_string(),
            partition_param: index_text(param),
            slices,
        }
    }

    fn matching_positions(
        &self,
        ranges: impl IntoIterator<Item = DateMatchRange>,
    ) -> impl Iterator<Item = (DateIndex, DateTime<Utc>)> {
        ranges.into_iter().flat_map(|range| {
            let (start, end) = range.indexed;
            self.slices.iter().filter_map(move |(slice, predicate)| {
                let (time, _) = slice.index.clustering_times(start, end);
                ((slice.lower, slice.upper).contains(&time)
                    && predicate.matches(start, range.comparison_end))
                .then_some((slice.index, time))
            })
        })
    }

    fn candidates<'a>(
        &'a self,
        ctx: &'a ReadCtx<'a>,
        from: &'a Position,
    ) -> BoxStream<'a, StorageResult<Candidate>> {
        let batch_size =
            i32::try_from(ctx.batch_rows).expect("framework batch size fits CQL LIMIT");
        stream::iter([DateIndex::Start, DateIndex::End])
            .flat_map(move |index| {
                let after = match from {
                    Position::After {
                        table: Some(DateTable::End),
                        ..
                    } if index == DateIndex::Start => return stream::empty().boxed(),
                    Position::After { at, id, table, .. } if *table == Some(index.table()) => {
                        Some(DateAfter::Resource(*at, id.as_str()))
                    }
                    _ => None,
                };
                let read = DateRead {
                    session: ctx.session,
                    partition: [
                        ctx.tenant.tenant_id().as_str(),
                        ctx.resource_type,
                        self.partition_param.as_str(),
                    ],
                    after,
                    batch_size,
                    undecodable: ctx.undecodable,
                };
                let slices: Vec<_> = self
                    .slices
                    .iter()
                    .filter(|(slice, _)| slice.index == index)
                    .map(|(slice, predicate)| SliceRead {
                        slice,
                        predicate,
                        rows: VecDeque::new(),
                        resume: None,
                        exhausted: false,
                    })
                    .collect();
                stream::try_unfold(slices, move |mut slices| async move {
                    let candidate = next_candidate(index, &read, &mut slices)
                        .await
                        .map_err(|error| map_driver_error(&error, "date search index read"))?;
                    Ok(candidate.map(|candidate| (candidate, slices)))
                })
                .boxed()
            })
            .boxed()
    }
}

#[async_trait]
impl ParamPlan for DatePlan {
    fn param(&self) -> &str {
        &self.param
    }

    fn drive(&self) -> Drive {
        Drive::DateOnly
    }

    fn order(&self) -> Order {
        let first = self.slices.first().map(|(slice, _)| slice.index);
        let last = self.slices.last().map(|(slice, _)| slice.index);
        match (first, last) {
            (Some(DateIndex::Start), Some(DateIndex::End)) => Order::DateStartThenEnd,
            (Some(DateIndex::End), _) => Order::DateEnd,
            _ => Order::DateStart,
        }
    }

    fn stream<'a>(
        &'a self,
        ctx: &'a ReadCtx<'a>,
        from: &'a Position,
    ) -> BoxStream<'a, StorageResult<Candidate>> {
        self.candidates(ctx, from)
    }

    async fn contains(
        &self,
        _ctx: &ReadCtx<'_>,
        _last_updated: DateTime<Utc>,
        _id: &str,
    ) -> StorageResult<bool> {
        // The date indexes have no last_updated key. The planner checks
        // secondary dates through residual after reading the resource.
        Ok(true)
    }

    fn residual(&self, loaded: &LoadedResource, at: Option<&OrderKey>) -> bool {
        let ranges = loaded
            .extracted
            .iter()
            .filter(|value| {
                value.param_name == self.param
                    && value.param_type == SearchParamType::Date
                    && value.composite_group.is_none()
            })
            .filter_map(|value| DateMatchRange::from_value(&value.value));
        let mut positions = self.matching_positions(ranges);
        match at {
            Some(key) => positions
                .min()
                .is_some_and(|(index, time)| key.table == Some(index.table()) && key.at == time),
            None => positions.next().is_some(),
        }
    }
}

/// The CQL clustering key, usable for raw resume even when an endpoint
/// cannot be represented as a Chrono timestamp or a version tag is missing.
struct DateRowKey {
    start: i64,
    end: i64,
    id: String,
}

impl DateRowKey {
    fn decode(row: &Row) -> Result<Self, &'static str> {
        Ok(Self {
            start: row
                .get_r_by_name("start")
                .map_err(|_| "unreadable start key")?,
            end: row.get_r_by_name("end").map_err(|_| "unreadable end key")?,
            id: row.get_r_by_name("id").map_err(|_| "unreadable id key")?,
        })
    }

    fn after(&self, index: DateIndex) -> DateAfter<'_> {
        match index {
            DateIndex::Start => DateAfter::Row(self.start, &self.id, self.end),
            DateIndex::End => DateAfter::Row(self.end, &self.id, self.start),
        }
    }
}

#[derive(Clone)]
struct DateRow {
    start: DateTime<Utc>,
    end: DateTime<Utc>,
    id: String,
    version_id: i32,
}

impl DateRow {
    fn decode(row: &Row, key: DateRowKey) -> Result<Self, &'static str> {
        Ok(Self {
            start: DateTime::from_timestamp_millis(key.start)
                .ok_or("start timestamp out of range")?,
            end: DateTime::from_timestamp_millis(key.end).ok_or("end timestamp out of range")?,
            id: key.id,
            version_id: row
                .get_r_by_name("version_id")
                .map_err(|_| "unreadable version tag")?,
        })
    }

    fn position(&self, index: DateIndex) -> (DateTime<Utc>, &str) {
        (index.clustering_times(self.start, self.end).0, &self.id)
    }

    fn index_key(&self, index: DateIndex, param: &str) -> IndexKey {
        let param = param.to_string();
        let start = self.start.timestamp_millis();
        let end = self.end.timestamp_millis();
        match index {
            DateIndex::Start => IndexKey::Date { param, start, end },
            DateIndex::End => IndexKey::DateByEnd { param, end, start },
        }
    }
}

#[derive(Clone, Copy)]
struct DateRead<'a> {
    session: &'a CassandraSession,
    partition: [&'a str; 3],
    after: Option<DateAfter<'a>>,
    batch_size: i32,
    undecodable: &'a Undecodable,
}

struct SliceRead<'a> {
    slice: &'a DateSlice,
    predicate: &'a DateRangePredicate,
    rows: VecDeque<DateRow>,
    resume: Option<DateRowKey>,
    exhausted: bool,
}

impl SliceRead<'_> {
    async fn fill(&mut self, read: &DateRead<'_>) -> Result<(), DriverError> {
        while !self.exhausted && self.rows.is_empty() {
            let after = self
                .resume
                .as_ref()
                .map_or(read.after, |key| Some(key.after(self.slice.index)));
            let rows = self
                .slice
                .read(read.session, read.partition, after, read.batch_size)
                .await?;
            // Advance from the last readable CQL key before filtering.
            // A full batch with no usable candidates can still have more
            // rows after it. End the slice if it has no key to resume from.
            self.resume = rows
                .iter()
                .rev()
                .find_map(|row| DateRowKey::decode(row).ok());
            self.exhausted = rows.len() < read.batch_size as usize || self.resume.is_none();
            let table = self.slice.index.table_name();
            self.rows = rows
                .iter()
                .filter_map(|row| {
                    match DateRowKey::decode(row).and_then(|key| DateRow::decode(row, key)) {
                        Ok(decoded) => Some(decoded),
                        Err(reason) => {
                            read.undecodable.skip(table, reason);
                            None
                        }
                    }
                })
                .collect();
        }
        Ok(())
    }
}

/// Merge a table's native streams one logical (timestamp, id) at a time.
/// The third clustering column can split a single candidate across batches.
async fn next_candidate(
    index: DateIndex,
    read: &DateRead<'_>,
    slices: &mut [SliceRead<'_>],
) -> Result<Option<Candidate>, DriverError> {
    loop {
        for slice in &mut *slices {
            slice.fill(read).await?;
        }
        let Some((at, id)) = slices
            .iter()
            .filter_map(|slice| slice.rows.front().map(|row| row.position(index)))
            .min()
        else {
            return Ok(None);
        };
        let id = id.to_string();
        let mut matched = false;
        let mut observed = HashSet::new();
        let mut rows = Vec::new();
        for slice in &mut *slices {
            while slice
                .rows
                .front()
                .is_some_and(|row| row.position(index) == (at, id.as_str()))
            {
                let row = slice.rows.pop_front().expect("front row matches");
                matched |= slice.predicate.matches_row(row.start, row.end);
                // At this position the other endpoint completes the key.
                // Keep different observed tags even for the same key.
                let (_, other) = index.clustering_times(row.start, row.end);
                if observed.insert((other, row.version_id)) {
                    rows.push(FoundRow {
                        key: row.index_key(index, read.partition[2]),
                        last_updated: None,
                        version_id: row.version_id,
                    });
                }
                slice.fill(read).await?;
            }
        }
        if matched {
            return Ok(Some(Candidate {
                order: OrderKey {
                    at,
                    table: Some(index.table()),
                },
                id,
                rows,
            }));
        }
    }
}

#[test]
fn date_prefixes_select_the_documented_slices() {
    use DateIndex::{End, Start};
    use SearchPrefix::*;

    let value = FhirDateValue::parse("2020-03").unwrap();
    let (start, end) = value.range_at(StorageResolution::Millis);
    let (_, high) = value.approx_window(StorageResolution::Millis);
    let cases = [
        (
            Eq,
            vec![DateSlice::new(Start, Included(start), Excluded(end))],
        ),
        (
            Ne,
            vec![
                DateSlice::new(Start, Unbounded, Excluded(start)),
                DateSlice::new(End, Excluded(end), Unbounded),
            ],
        ),
        (Gt, vec![DateSlice::new(End, Excluded(end), Unbounded)]),
        (Lt, vec![DateSlice::new(Start, Unbounded, Excluded(start))]),
        (Ge, vec![DateSlice::new(End, Excluded(start), Unbounded)]),
        (Le, vec![DateSlice::new(Start, Unbounded, Excluded(end))]),
        (Sa, vec![DateSlice::new(Start, Included(end), Unbounded)]),
        (Eb, vec![DateSlice::new(End, Unbounded, Included(start))]),
        (Ap, vec![DateSlice::new(Start, Unbounded, Excluded(high))]),
    ];

    for (prefix, expected) in cases {
        assert_eq!(date_slices(&value, prefix), expected, "{prefix:?}");
    }
}

#[test]
fn date_slices_cover_every_matching_range_at_precision_boundaries() {
    use crate::search::date_value::open_start;

    let resolution = StorageResolution::Millis;
    let millisecond = TimeDelta::milliseconds(1);
    let prefixes = [
        SearchPrefix::Eq,
        SearchPrefix::Ne,
        SearchPrefix::Gt,
        SearchPrefix::Lt,
        SearchPrefix::Ge,
        SearchPrefix::Le,
        SearchPrefix::Sa,
        SearchPrefix::Eb,
        SearchPrefix::Ap,
    ];
    let mut queries = [
        "2020",
        "2020-03",
        "2020-03-15",
        "2020-03-15T10:20Z",
        "2020-03-15T10:20:30Z",
    ]
    .map(str::to_owned)
    .to_vec();
    queries
        .extend((1..=9).map(|digits| format!("2020-03-15T10:20:30.{}Z", &"123456789"[..digits])));

    for raw in queries {
        let value = FhirDateValue::parse(&raw).unwrap();
        let (start, end) = value.range_at(resolution);
        let (low, high) = value.approx_window(resolution);
        let mut edges = vec![open_start(), open_end(resolution)];
        for point in [low, start, end, high] {
            edges.extend([point - millisecond, point, point + millisecond]);
        }
        edges.sort_unstable();
        edges.dedup();

        for prefix in prefixes {
            let predicate = value.range_predicate(prefix, resolution);
            let slices = date_slices(&value, prefix);
            for (i, &stored_start) in edges.iter().enumerate() {
                for &stored_end in &edges[i + 1..] {
                    if predicate.matches(stored_start, stored_end) {
                        assert!(
                            slices.iter().any(|slice| {
                                let key = match slice.index {
                                    DateIndex::Start => stored_start,
                                    DateIndex::End => stored_end,
                                };
                                (slice.lower, slice.upper).contains(&key)
                            }),
                            "{prefix:?}{raw} omitted [{stored_start}, {stored_end})"
                        );
                    }
                }
            }
        }
    }
}

#[cfg(test)]
const FINAL_MILLISECONDS: [&str; 2] = ["9999-12-31T23:59:59.998Z", "9999-12-31T23:59:59.999Z"];

#[cfg(test)]
const TERMINAL_PERIOD_START: &str = "9999-12-31T23:59:59.997Z";

#[cfg(test)]
fn final_millisecond_cases() -> impl Iterator<Item = (SearchPrefix, &'static str, &'static [usize])>
{
    use SearchPrefix::*;

    // The expected matches are fixture indices for a query at .998Z and .999Z.
    let cases: [(SearchPrefix, [&'static [usize]; 2]); 9] = [
        (Eq, [&[0], &[1]]),
        (Ne, [&[1], &[0]]),
        (Gt, [&[1], &[]]),
        (Lt, [&[], &[0]]),
        (Ge, [&[0, 1], &[1]]),
        (Le, [&[0], &[0, 1]]),
        (Sa, [&[1], &[]]),
        (Eb, [&[], &[0]]),
        (Ap, [&[0, 1], &[0, 1]]),
    ];
    cases
        .into_iter()
        .flat_map(|(prefix, expected)| {
            FINAL_MILLISECONDS
                .into_iter()
                .zip(expected)
                .map(move |(raw, matches)| (prefix, raw, matches))
        })
        .chain([
            (Ap, "9999-12-31T23:59:49.998Z", &[0][..]),
            (Eq, "9999", &[0, 1][..]),
            (Ne, "9999", &[][..]),
            (Sa, "9999", &[][..]),
        ])
}

#[test]
fn date_slice_keeps_the_final_indexed_millisecond() {
    let [previous, last] = FINAL_MILLISECONDS
        .map(|raw| indexed_range(&IndexValue::date(raw), StorageResolution::Millis).unwrap());
    assert_eq!(last.0, last.1);
    assert_eq!(previous.1, last.0);

    for (prefix, raw, expected) in final_millisecond_cases() {
        let value = FhirDateValue::parse(raw).unwrap();
        let predicate = DateRangePredicate::new(&value, prefix);
        let plan = DatePlan::new("date", &[(prefix, value)]);
        let found: Vec<_> = FINAL_MILLISECONDS
            .into_iter()
            .enumerate()
            .filter_map(|(i, raw)| {
                let range = DateMatchRange::from_value(&IndexValue::date(raw)).unwrap();
                plan.matching_positions([range]).next().map(|_| i)
            })
            .collect();
        assert_eq!(found, expected, "{prefix:?}{raw}");

        for &i in expected {
            let (start, end) = [previous, last][i];
            assert!(
                predicate.matches_row(start, end),
                "row filter missed {prefix:?}{raw} for fixture {i}"
            );
        }
    }
}

#[test]
fn date_plan_distinguishes_ranges_with_the_same_terminal_index_key() {
    use SearchPrefix::*;

    let [previous, last] = FINAL_MILLISECONDS;
    let fixtures = [
        IndexValue::date("9999-12-31T23:59:59Z"),
        IndexValue::date_range(Some(previous), Some(last)).unwrap(),
        IndexValue::date_range(Some(previous), Some(previous)).unwrap(),
        IndexValue::date_range(Some(TERMINAL_PERIOD_START), None).unwrap(),
        IndexValue::date_range(Some(TERMINAL_PERIOD_START), Some(previous)).unwrap(),
    ];
    let ranges = fixtures
        .each_ref()
        .map(|value| DateMatchRange::from_value(value).unwrap());
    assert_eq!(ranges[1].indexed, ranges[2].indexed);
    assert_eq!(ranges[1].comparison_end, exclusive_date_limit());
    assert_eq!(ranges[2].comparison_end, ranges[2].indexed.1);
    assert_eq!(ranges[3].indexed, ranges[4].indexed);

    for (prefix, raw) in [
        (Gt, previous),
        (Ge, previous),
        (Eq, previous),
        (Ne, previous),
        (Eb, last),
        (Gt, last),
        (Ge, last),
    ] {
        let query = FhirDateValue::parse(raw).unwrap();
        let reference = query.range_predicate(prefix, StorageResolution::Micros);
        let plan = DatePlan::new("date", &[(prefix, query)]);
        for fixture in &fixtures {
            let range = DateMatchRange::from_value(fixture).unwrap();
            let (start, end) = range.indexed;
            let (pg_start, pg_end) = indexed_range(fixture, StorageResolution::Micros).unwrap();
            let expected = reference.matches(pg_start, pg_end);
            let found = plan.matching_positions([range]).next();
            assert_eq!(found.is_some(), expected, "{prefix:?}{raw}: {fixture:?}");
            if let Some((index, at)) = found {
                assert_eq!(at, index.clustering_times(start, end).0);
                assert!(plan.slices.iter().any(|(slice, predicate)| {
                    slice.index == index
                        && (slice.lower, slice.upper).contains(&at)
                        && predicate.matches_row(start, end)
                }));
            }
        }
    }
}

#[cfg(test)]
async fn date_test_backend() -> Option<crate::backends::cassandra::CassandraBackend> {
    use crate::backends::cassandra::{CassandraBackend, CassandraConfig, test_support};

    let Ok(url) = std::env::var("HFS_TEST_CASSANDRA_URL") else {
        eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
        return None;
    };
    Some(
        CassandraBackend::connect(CassandraConfig {
            contact_points: vec![url],
            ..test_support::test_config()
        })
        .await
        .expect("connect to the Cassandra test node"),
    )
}

#[cfg(feature = "R4")]
#[cfg(test)]
async fn date_match_ids(
    backend: &crate::backends::cassandra::CassandraBackend,
    ctx: &ReadCtx<'_>,
    name: &str,
    prefix: SearchPrefix,
    value: &str,
) -> Vec<String> {
    use crate::backends::cassandra::test_support::test_extractor;
    use crate::types::SearchValue;
    use futures::TryStreamExt;

    let param = SearchParameter {
        name: name.to_string(),
        param_type: SearchParamType::Date,
        values: vec![SearchValue::new(prefix, value)],
        ..Default::default()
    };
    let compile_ctx = CompileCtx {
        resource_type: ctx.resource_type,
        definition: None,
    };
    let plan = compile(&param, &compile_ctx).unwrap();
    let position = Position::First(plan.order());
    let mut candidates = plan.stream(ctx, &position);
    let mut matched_ids = Vec::new();
    let extractor = test_extractor();
    while let Some(candidate) = candidates.try_next().await.unwrap() {
        let row = backend
            .read_resource_row(
                ctx.tenant.tenant_id().as_str(),
                ctx.resource_type,
                &candidate.id,
            )
            .await
            .unwrap()
            .unwrap();
        assert!(
            candidate
                .rows
                .iter()
                .any(|found| found.version_id == row.version_id)
        );
        let body = serde_json::from_str(row.data.as_deref().unwrap()).unwrap();
        let extracted = extractor.extract(&body, ctx.resource_type).unwrap();
        if plan.residual(&LoadedResource { row, extracted }, Some(&candidate.order)) {
            matched_ids.push(candidate.id);
        }
    }
    matched_ids
}

#[cfg(feature = "R4")]
#[tokio::test]
async fn date_plan_distinguishes_an_instant_from_same_text_datetime() {
    use helios_fhir::FhirVersion;
    use serde_json::json;
    use uuid::Uuid;

    use crate::backends::cassandra::search::CandidateBudget;
    use crate::backends::cassandra::test_support;
    use crate::core::ResourceStorage;
    use crate::tenant::{TenantContext, TenantId, TenantPermissions};

    if test_support::test_fhir_version() != FhirVersion::R4 {
        return;
    }
    let Some(backend) = date_test_backend().await else {
        return;
    };

    let tenant = TenantContext::new(
        TenantId::new(format!("test-date-instant-{}", Uuid::new_v4())),
        TenantPermissions::full_access(),
    );
    let ctx = ReadCtx {
        tenant: &tenant,
        resource_type: "DiagnosticReport",
        session: &backend.session,
        budget: &CandidateBudget::new(10),
        batch_rows: super::BATCH_ROWS,
        undecodable: &Undecodable::default(),
    };
    let resource = backend
        .create(
            &tenant,
            "DiagnosticReport",
            json!({
                "resourceType": "DiagnosticReport",
                "status": "final",
                "code": {"text": "date search regression"},
                "issued": "2020-01-01T10:00:00Z",
                "effectiveDateTime": "2020-01-01T10:00:00Z",
            }),
            FhirVersion::R4,
        )
        .await
        .expect("create DiagnosticReport with an instant and a dateTime");

    // FHIR R4 date search treats the instant as a point. The dateTime
    // control carries a one-second interval because it is written in seconds.
    for (param, prefix, raw, expected) in [
        ("issued", SearchPrefix::Eq, "2020-01-01T10:00:00.000Z", true),
        (
            "issued",
            SearchPrefix::Gt,
            "2020-01-01T10:00:00.500Z",
            false,
        ),
        ("date", SearchPrefix::Eq, "2020-01-01T10:00:00.000Z", false),
        ("date", SearchPrefix::Gt, "2020-01-01T10:00:00.500Z", true),
    ] {
        let matches = date_match_ids(&backend, &ctx, param, prefix, raw).await;
        let expected: Vec<_> = expected.then_some(resource.id()).into_iter().collect();
        assert_eq!(matches, expected, "{param}={prefix:?}{raw}");
    }
}

#[tokio::test]
async fn date_slices_read_written_rows_and_resume_on_both_tables() {
    use cdrs_tokio::types::IntoRustByName;
    use serde_json::json;
    use uuid::Uuid;

    use crate::backends::cassandra::test_support;
    use crate::core::ResourceStorage;
    use crate::tenant::{TenantContext, TenantId, TenantPermissions};

    let Some(backend) = date_test_backend().await else {
        return;
    };
    let tenant = TenantContext::new(
        TenantId::new(format!("test-date-slice-{}", Uuid::new_v4())),
        TenantPermissions::full_access(),
    );
    let mut march_ids = Vec::new();
    for birthdate in ["2020-03-10", "2020-03-10", "2020-04-01"] {
        let resource = backend
            .create(
                &tenant,
                "Patient",
                json!({"resourceType": "Patient", "birthDate": birthdate}),
                test_support::test_fhir_version(),
            )
            .await
            .expect("create patient");
        if birthdate == "2020-03-10" {
            march_ids.push(resource.id().to_string());
        }
    }
    march_ids.sort_unstable();
    let value = FhirDateValue::parse("2020-03").unwrap();
    let partition = [tenant.tenant_id().as_str(), "Patient", "birthdate"];
    for (prefix, field, other_field) in [
        (SearchPrefix::Eq, "start", "end"),
        (SearchPrefix::Eb, "end", "start"),
    ] {
        // The end-table upper bound is midnight following March 31.
        let end_value = FhirDateValue::parse("2020-04-01").unwrap();
        let query = if prefix == SearchPrefix::Eq {
            &value
        } else {
            &end_value
        };
        let slice = &date_slices(query, prefix)[0];
        let first = slice
            .read(&backend.session, partition, None, 1)
            .await
            .unwrap();
        assert_eq!(first.len(), 1);
        let id: String = first[0].get_r_by_name("id").unwrap();
        let time: DateTime<Utc> = first[0].get_r_by_name(field).unwrap();
        let other_time: DateTime<Utc> = first[0].get_r_by_name(other_field).unwrap();
        assert_eq!(id, march_ids[0]);
        let rest = slice
            .read(
                &backend.session,
                partition,
                Some(DateAfter::Row(
                    time.timestamp_millis(),
                    &id,
                    other_time.timestamp_millis(),
                )),
                10,
            )
            .await
            .unwrap();
        let ids: Vec<String> = rest
            .iter()
            .map(|row| row.get_r_by_name("id").unwrap())
            .collect();
        assert_eq!(ids, march_ids[1..]);
    }

    // Two physical rows for one resource share (end, id). LIMIT 1 returns
    // the February start first, which fails ge2020-03; the March start matches.
    let planted = format!("test-planted-date-cursor-{}", Uuid::new_v4());
    let partition = [planted.as_str(), "Encounter", "date"];
    let timestamp = |raw| {
        FhirDateValue::parse(raw)
            .unwrap()
            .range_at(StorageResolution::Millis)
            .0
    };
    let february = timestamp("2020-02-01");
    let march = timestamp("2020-03-10");
    let end = timestamp("2020-03-20");
    for start in [february, march] {
        backend.session.execute(
            "INSERT INTO date_index_by_end (tenant_id, resource_type, param, end, id, start, version_id) VALUES (?, ?, ?, ?, ?, ?, ?)",
            vec![planted.as_str().into(), "Encounter".into(), "date".into(), end.into(), "same-id".into(), start.into(), 1_i32.into()],
            StatementKind::Write,
        ).await.unwrap();
    }

    let slice = &date_slices(&value, SearchPrefix::Ge)[0];
    let predicate = DateRangePredicate::new(&value, SearchPrefix::Ge);
    let first = slice
        .read(&backend.session, partition, None, 1)
        .await
        .unwrap();
    assert_eq!(first.len(), 1);
    let first_start: DateTime<Utc> = first[0].get_r_by_name("start").unwrap();
    assert_eq!(first_start, february);
    assert!(!predicate.matches(first_start, end));
    let second = slice
        .read(
            &backend.session,
            partition,
            Some(DateAfter::Row(
                end.timestamp_millis(),
                "same-id",
                first_start.timestamp_millis(),
            )),
            1,
        )
        .await
        .unwrap();
    assert_eq!(second.len(), 1);
    let second_start: DateTime<Utc> = second[0].get_r_by_name("start").unwrap();
    assert_eq!(second_start, march);
    assert!(predicate.matches(second_start, end));

    #[cfg(feature = "R4")]
    if test_support::test_fhir_version() == helios_fhir::FhirVersion::R4 {
        use crate::backends::cassandra::search::CandidateBudget;

        let mut ctx = ReadCtx {
            tenant: &tenant,
            resource_type: "Procedure",
            session: &backend.session,
            budget: &CandidateBudget::new(10),
            batch_rows: super::BATCH_ROWS,
            undecodable: &Undecodable::default(),
        };
        let create_procedure = async |field: &str, performed: serde_json::Value| {
            let mut body = json!({
                "resourceType": "Procedure",
                "status": "completed",
                "subject": {"reference": "Patient/date-boundary"},
            });
            body[field] = performed;
            backend
                .create(
                    &tenant,
                    "Procedure",
                    body,
                    test_support::test_fhir_version(),
                )
                .await
                .expect("create boundary Procedure")
                .id()
                .to_string()
        };
        let mut procedure_ids = Vec::new();
        for performed in FINAL_MILLISECONDS {
            procedure_ids.push(create_procedure("performedDateTime", json!(performed)).await);
        }
        for (prefix, raw, expected) in final_millisecond_cases() {
            let mut found = date_match_ids(&backend, &ctx, "date", prefix, raw).await;
            let mut expected: Vec<_> = expected
                .iter()
                .map(|&i| procedure_ids[i].as_str())
                .collect();
            found.sort_unstable();
            expected.sort_unstable();
            assert_eq!(found, expected, "{prefix:?}{raw}");
        }

        let [previous, last] = FINAL_MILLISECONDS;
        procedure_ids
            .push(create_procedure("performedDateTime", json!("9999-12-31T23:59:59Z")).await);
        for end in [last, previous] {
            procedure_ids.push(
                create_procedure("performedPeriod", json!({"start": previous, "end": end})).await,
            );
        }
        for period in [
            json!({"start": TERMINAL_PERIOD_START}),
            json!({"start": TERMINAL_PERIOD_START, "end": previous}),
        ] {
            procedure_ids.push(create_procedure("performedPeriod", period).await);
        }
        let boundary_cases: [(SearchPrefix, &str, &[usize]); 6] = [
            (SearchPrefix::Gt, previous, &[1, 2, 3, 5]),
            (SearchPrefix::Ge, previous, &[0, 1, 2, 3, 4, 5]),
            (SearchPrefix::Eq, previous, &[0, 4]),
            (SearchPrefix::Eb, last, &[0, 4, 6]),
            (SearchPrefix::Gt, last, &[]),
            (SearchPrefix::Ge, last, &[1]),
        ];
        for (prefix, raw, expected) in boundary_cases {
            let found: std::collections::BTreeSet<_> =
                date_match_ids(&backend, &ctx, "date", prefix, raw)
                    .await
                    .into_iter()
                    .collect();
            assert_eq!(
                found,
                expected.iter().map(|&i| procedure_ids[i].clone()).collect(),
                "{prefix:?}{raw}"
            );
        }

        let mut encounter_ids = Vec::new();
        for period in [
            json!({"start": "2020-03-10", "end": "2020-03-20"}),
            json!({"start": "2020-03-10"}),
            json!({"start": "2020-04-01", "end": "2020-04-02"}),
        ] {
            let resource = backend
                .create(
                    &tenant,
                    "Encounter",
                    json!({
                        "resourceType": "Encounter",
                        "status": "finished",
                        "class": {"code": "AMB"},
                        "period": period
                    }),
                    test_support::test_fhir_version(),
                )
                .await
                .expect("create encounter");
            encounter_ids.push(resource.id().to_string());
        }

        use SearchPrefix::*;
        ctx.resource_type = "Encounter";
        let cases: [(SearchPrefix, &[usize]); 9] = [
            (Eq, &[0]),
            (Ne, &[1, 2]),
            (Gt, &[1, 2]),
            (Lt, &[]),
            (Ge, &[0, 1, 2]),
            (Le, &[0]),
            (Sa, &[2]),
            (Eb, &[]),
            (Ap, &[0, 1, 2]),
        ];
        for (prefix, expected) in cases {
            let found: std::collections::BTreeSet<_> =
                date_match_ids(&backend, &ctx, "date", prefix, "2020-03")
                    .await
                    .into_iter()
                    .collect();
            assert_eq!(
                found,
                expected.iter().map(|&i| encounter_ids[i].clone()).collect(),
                "{prefix:?}2020-03"
            );
        }
    }
}

#[test]
fn date_compile_reports_table_order_and_rejects_invalid_values() {
    use crate::error::StorageError;
    use crate::types::SearchValue;

    let ctx = CompileCtx {
        resource_type: "Encounter",
        definition: None,
    };
    let mut param = SearchParameter {
        name: "date".to_string(),
        param_type: SearchParamType::Date,
        ..Default::default()
    };
    for (values, order) in [
        ("2020-03,lt2020-05-01", Order::DateStart),
        ("ge2020-03,eb2020-05-01", Order::DateEnd),
        ("gt2020-03,lt2020-05-01", Order::DateStartThenEnd),
        ("ne2020-03", Order::DateStartThenEnd),
    ] {
        param.values = values.split(',').map(SearchValue::parse).collect();
        let plan = compile(&param, &ctx).unwrap();
        assert_eq!(plan.param(), "date");
        assert_eq!(plan.drive(), Drive::DateOnly);
        assert_eq!(plan.order(), order, "{values}");
    }
    param.values.push(SearchValue::eq("2020-02-30"));
    assert!(matches!(
        compile(&param, &ctx),
        Err(StorageError::Search(SearchError::InvalidDateValue { param, value, .. }))
            if param == "date" && value == "2020-02-30"
    ));
    param.values = vec![SearchValue::eq("  ")];
    assert!(matches!(
        compile(&param, &ctx),
        Err(StorageError::Search(SearchError::EmptyValue { param })) if param == "date"
    ));
}

#[test]
fn date_residual_uses_first_current_match_only_for_the_driver() {
    use crate::backends::cassandra::{read::ResourceRow, test_support};
    use crate::search::{ExtractedValue, IndexValue};

    let extract = |param: &str, raw: &str, composite_group| {
        let mut value =
            ExtractedValue::new(param, "", SearchParamType::Date, IndexValue::date(raw));
        value.composite_group = composite_group;
        value
    };
    let mut loaded = LoadedResource {
        row: ResourceRow {
            version_id: 2,
            data: None,
            last_updated: Utc::now(),
            created_at: None,
            deleted_at: None,
            fhir_version: test_support::test_fhir_version(),
            stored_fhir_version: None,
            write_ts: None,
            write_id: None,
            index_keys: None,
        },
        extracted: vec![
            extract("date", "2020-04-01", None),
            extract("date", "2020-02-01", None),
            extract("date", "2020-03-10", None),
            extract("date", "2020-01-01", Some(1)),
            extract("other-date", "2020-01-01", None),
        ],
    };
    let query = FhirDateValue::parse("2020-03").unwrap();
    let key = |table, raw| OrderKey {
        table: Some(table),
        at: FhirDateValue::parse(raw).unwrap().start,
    };
    let before = key(DateTable::Start, "2020-02-01");
    let after = key(DateTable::End, "2020-04-02");
    for values in [
        vec![(SearchPrefix::Ne, query.clone())],
        vec![
            (SearchPrefix::Gt, query.clone()),
            (SearchPrefix::Lt, query.clone()),
            (SearchPrefix::Eb, query.clone()),
        ],
    ] {
        let plan = DatePlan::new("date", &values);
        assert!(plan.residual(&loaded, Some(&before)));
        assert!(!plan.residual(&loaded, Some(&after)));
        assert!(plan.residual(&loaded, None));

        // Removing the first match changes the canonical position even
        // though the same resource still matches in the other table.
        let before_value = loaded.extracted.remove(1);
        assert!(!plan.residual(&loaded, Some(&before)));
        assert!(plan.residual(&loaded, Some(&after)));
        loaded.extracted.insert(1, before_value);
    }
    let plan = DatePlan::new("date", &[(SearchPrefix::Ne, query)]);
    loaded.extracted.drain(..2);
    assert!(!plan.residual(&loaded, None));

    // A matching end and a matching start can share a timestamp. The
    // start table is visited first, even when the two times are equal.
    loaded.extracted = vec![
        extract("date", "2020-03-15", None),
        extract("date", "2020-03-16", None),
    ];
    let plan = DatePlan::new(
        "date",
        &[
            (SearchPrefix::Ge, FhirDateValue::parse("2020-03").unwrap()),
            (
                SearchPrefix::Sa,
                FhirDateValue::parse("2020-03-15").unwrap(),
            ),
        ],
    );
    let start = key(DateTable::Start, "2020-03-16");
    let end = key(DateTable::End, "2020-03-16");
    assert!(plan.residual(&loaded, Some(&start)));
    assert!(!plan.residual(&loaded, Some(&end)));
}

#[tokio::test]
async fn date_candidate_stream_merges_batches_and_resumes_at_resource_positions() {
    use crate::backends::cassandra::search::CandidateBudget;
    use crate::tenant::{TenantContext, TenantId, TenantPermissions};
    use futures::TryStreamExt;
    use uuid::Uuid;

    let Some(backend) = date_test_backend().await else {
        return;
    };
    let tenant = TenantContext::new(
        TenantId::new(format!("test-planted-date-plan-{}", Uuid::new_v4())),
        TenantPermissions::full_access(),
    );
    let budget = CandidateBudget::new(10);
    let ctx = ReadCtx {
        tenant: &tenant,
        resource_type: "Encounter",
        session: &backend.session,
        budget: &budget,
        batch_rows: super::BATCH_ROWS,
        undecodable: &Undecodable::default(),
    };
    let at = |raw| FhirDateValue::parse(raw).unwrap().start;
    let end = at("2020-03-20");
    for (index, id, start, version_id) in [
        (DateIndex::Start, "a-before", "2020-01-01", 1_i32),
        (DateIndex::Start, "same-id", "2020-02-01", 2),
        (DateIndex::End, "a-false-positive", "2020-02-01", 1),
        (DateIndex::End, "same-id", "2020-02-01", 1),
        (DateIndex::End, "same-id", "2020-03-10", 2),
        (DateIndex::End, "z-next", "2020-03-11", 1),
    ] {
        let table = match index {
            DateIndex::Start => "date_index",
            DateIndex::End => "date_index_by_end",
        };
        let cql = format!(
            "INSERT INTO {table} (tenant_id, resource_type, param, start, id, end, version_id)
             VALUES (?, ?, ?, ?, ?, ?, ?)"
        );
        backend
            .session
            .execute(
                &cql,
                vec![
                    tenant.tenant_id().as_str().into(),
                    ctx.resource_type.into(),
                    "date".into(),
                    at(start).into(),
                    id.into(),
                    end.into(),
                    version_id.into(),
                ],
                StatementKind::Write,
            )
            .await
            .unwrap();
    }
    let plan = DatePlan::new(
        "date",
        &[
            (SearchPrefix::Ge, FhirDateValue::parse("2020-03").unwrap()),
            (SearchPrefix::Ge, FhirDateValue::parse("2020-03").unwrap()),
            (SearchPrefix::Lt, FhirDateValue::parse("2020-03").unwrap()),
        ],
    );
    let first = Position::First(plan.order());
    let candidates: Vec<_> = plan.stream(&ctx, &first).try_collect().await.unwrap();
    let summary: Vec<_> = candidates
        .iter()
        .map(|candidate| (candidate.order.table.unwrap(), candidate.id.as_str()))
        .collect();
    assert_eq!(
        summary,
        [
            (DateTable::Start, "a-before"),
            (DateTable::Start, "same-id"),
            (DateTable::End, "same-id"),
            (DateTable::End, "z-next"),
        ]
    );
    assert_eq!(
        candidates[2]
            .rows
            .iter()
            .map(|row| row.version_id)
            .collect::<Vec<_>>(),
        [1, 2]
    );
    assert!(candidates[2].rows.iter().all(|row| {
        row.last_updated.is_none()
            && matches!(&row.key, IndexKey::DateByEnd { param, end: key_end, .. }
                if param == "date" && *key_end == end.timestamp_millis())
    }));
    let small_ctx = ReadCtx {
        batch_rows: 1,
        ..ctx
    };
    let small_batches: Vec<_> = plan.stream(&small_ctx, &first).try_collect().await.unwrap();
    assert_eq!(small_batches, candidates);
    for index in 0..candidates.len() {
        let candidate = &candidates[index];
        let after = Position::After {
            order: plan.order(),
            at: candidate.order.at,
            id: candidate.id.clone(),
            table: candidate.order.table,
        };
        let resumed: Vec<_> = plan.stream(&small_ctx, &after).try_collect().await.unwrap();
        assert_eq!(resumed, candidates[index + 1..]);
    }
    assert_eq!(budget.used(), 0, "only the framework charges R1 reads");

    // Overlapping reads can observe a rewrite of the same physical key.
    let (slice, predicate) = &plan.slices[1];
    let stale = DateRow {
        start: at("2020-03-10"),
        end,
        id: "same-id".to_string(),
        version_id: 1,
    };
    let current = DateRow {
        version_id: 2,
        ..stale.clone()
    };
    let mut observations = [stale.clone(), current, stale].map(|row| SliceRead {
        slice,
        predicate,
        rows: VecDeque::from([row]),
        resume: None,
        exhausted: true,
    });
    let read = DateRead {
        session: ctx.session,
        partition: [tenant.tenant_id().as_str(), ctx.resource_type, "date"],
        after: None,
        batch_size: 1,
        undecodable: ctx.undecodable,
    };
    let observed = next_candidate(DateIndex::End, &read, &mut observations)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(observed.rows.len(), 2);
    assert_eq!(observed.rows[0].key, observed.rows[1].key);
    assert_eq!(observed.rows[0].version_id, 1);
    assert_eq!(observed.rows[1].version_id, 2);
}

#[tokio::test]
async fn date_stream_skips_undecodable_rows_and_advances_raw_resume() {
    use std::time::Duration;

    use crate::backends::cassandra::{
        repair::RepairContext, search::CandidateBudget, test_support,
    };
    use crate::core::{ResourceStorage, SearchProvider};
    use crate::tenant::{TenantContext, TenantId, TenantPermissions};
    use crate::types::{SearchQuery, SearchValue};
    use futures::TryStreamExt;
    use serde_json::json;
    use uuid::Uuid;

    let Some(backend) = date_test_backend().await else {
        return;
    };
    let tenant = TenantContext::new(
        TenantId::new(format!("test-planted-date-bad-{}", Uuid::new_v4())),
        TenantPermissions::full_access(),
    );
    let mut expected = Vec::new();
    for birth_date in ["2020-03-10", "2020-03-13"] {
        let resource = backend
            .create(
                &tenant,
                "Patient",
                json!({"resourceType": "Patient", "birthDate": birth_date}),
                test_support::test_fhir_version(),
            )
            .await
            .unwrap();
        expected.push(resource.id().to_string());
    }

    let tenant_id = tenant.tenant_id().as_str();
    let at = |raw| FhirDateValue::parse(raw).unwrap().start.timestamp_millis();
    for (id, start, end, version) in [
        ("missing-tag", at("2020-03-11"), at("2020-03-12"), None),
        ("unreadable-end", at("2020-03-12"), i64::MAX, Some(1_i32)),
    ] {
        backend
            .session
            .execute(
                "INSERT INTO date_index (tenant_id, resource_type, param, start, id, end, version_id)
                 VALUES (?, ?, ?, ?, ?, ?, ?)",
                vec![
                    tenant_id.into(), "Patient".into(), "birthdate".into(),
                    start.into(), id.into(), end.into(), version.into(),
                ],
                StatementKind::Write,
            )
            .await
            .unwrap();
    }

    let param = SearchParameter {
        name: "birthdate".to_string(),
        param_type: SearchParamType::Date,
        values: vec![SearchValue::eq("2020-03")],
        ..Default::default()
    };
    let plan = compile(
        &param,
        &CompileCtx {
            resource_type: "Patient",
            definition: None,
        },
    )
    .unwrap();
    let undecodable = Undecodable::default();
    let ctx = ReadCtx {
        tenant: &tenant,
        resource_type: "Patient",
        session: &backend.session,
        budget: &CandidateBudget::new(10),
        batch_rows: 1,
        undecodable: &undecodable,
    };
    let from = Position::First(plan.order());
    // Each unusable row is its own full batch. Resuming from a decoded
    // candidate instead of the raw key would stop early or repeat a batch.
    let ids: Vec<_> = tokio::time::timeout(
        Duration::from_secs(10),
        plan.stream(&ctx, &from)
            .map_ok(|candidate| candidate.id)
            .try_collect(),
    )
    .await
    .expect("raw resume keeps advancing")
    .unwrap();
    assert_eq!(ids, expected);

    let before = backend.repair_stats();
    let mut repairs = RepairContext::new(tenant_id);
    undecodable.drain_into(&mut repairs);
    repairs.run(&backend).await;
    assert_eq!(backend.repair_stats().since(&before).undecodable_rows, 2);

    let before = backend.repair_stats();
    let page = backend
        .search(&tenant, &SearchQuery::new("Patient").with_parameter(param))
        .await
        .unwrap()
        .resources;
    assert_eq!(
        page.items.iter().map(|item| item.id()).collect::<Vec<_>>(),
        expected
    );
    assert_eq!(backend.repair_stats().since(&before).undecodable_rows, 2);
}
