//! URI search (roadmap 6c, #131, Sara).
//!
//! One `uri` parameter, with all its comma values, as a [`ParamPlan`] over
//! `uri_index` (walkthrough 5.3; `coverage.md` section 4). The match is the
//! one [R4 search.html#uri] gives: "By default, matches are precise (e.g.
//! case, accent, and escape) sensitive, and the entire URI must match" (R4B
//! the same; [R5 #uri] drops "escape"). Each value is one partition
//! `(param, uri)`, so a trailing `/` or another case is another partition and
//! never matches. `:above` and `:below` are modifiers, which the framework
//! refuses with 400 before a plan is compiled (#128, row 6.1).
//!
//! - **Values.** [#escaping]: "When any of these characters appear in an
//!   actual parameter value, they must be prepended by the character `\`".
//!   The shared parser has already split on unescaped commas and unescaped
//!   `\,` and `\\`; it leaves `\|` and `\$` to the backend
//!   (`search/value_parser.rs:20-27`), so this module unescapes those two
//!   once, as `token.rs` does (ADR-anastasiabryz-0013), and leaves every
//!   other backslash as written. So it shares token's known limitation: the
//!   parser has already turned a raw `\\|` into `\|`, which this module
//!   then reads as an escaped `|`, giving `|` where #escaping gives `\|`
//!   (ADR-anastasiabryz-0013). SQLite matches the escaped text as it is
//!   (`backends/sqlite/search/parameter_handlers/uri.rs`), a parity
//!   difference ADR-sara-lahourpour-0003 records. Each value, and the
//!   parameter's code, then goes through [`index_text`] once, as the write
//!   path stores them (`cassandra-discussion.md:238`, ADR-aacruzgon-0079): a
//!   URI over 1,024 bytes, or one starting with `sha256:`, is read under its
//!   digest. No row exists for an empty URI (P5), and an empty value is
//!   refused (`EmptyValue`).
//! - **No `|[version]` detection.** [R4 search.html#uri] says that for the
//!   canonical URLs of conformance and knowledge resources servers "SHOULD
//!   support automatically detecting a |[version] portion". This module
//!   matches the whole value, so `_profile=<url>` does not find a stored
//!   `<url>|6.1.0`, nor `url=<url>|1.0` a resource whose `url` is `<url>`.
//!   That is a documented deviation from a SHOULD, as on SQLite
//!   (ADR-sara-lahourpour-0003).
//! - **Order and merge.** Every partition is read in the shared order
//!   `(last_updated DESC, id DESC)`, from the page's keyset bound, `LIMIT`
//!   `ctx.batch_rows` at a time. A comma list merges its partitions here,
//!   collapsing on `(last_updated, id)` (walkthrough 5.1, step 3): a resource
//!   found under two values is one [`Candidate`] carrying both rows, so the
//!   tag check and repair see each. `uri_index` has no third clustering
//!   column, so a partition holds at most one row per `(last_updated, id)`;
//!   a stale row of the same resource, at an older `last_updated`, is its
//!   own candidate. The merge stays here, as token's stays in `token.rs`
//!   (ADR-anastasiabryz-0014, ADR-sara-lahourpour-0003).
//! - **`contains`**: walkthrough 5.8's point read `… AND last_updated = ? AND
//!   id = ?`, one per value, true at the first row with a version tag.
//! - **Rank** (C5, ADR-aacruzgon-0027; ADR-sara-lahourpour-0003):
//!   [`Drive::IdentityUri`] when the searched type is a canonical resource
//!   ([`CANONICAL_TYPES`]) and the parameter's term for that type reads its
//!   `url`; [`Drive::Shared`] otherwise (`_profile`, `_source`, every other
//!   URI, and a parameter with no definition).
//!
//! [R4 search.html#uri]: https://hl7.org/fhir/R4/search.html#uri
//! [#escaping]: https://hl7.org/fhir/R4/search.html#escaping
//! [R5 #uri]: https://hl7.org/fhir/R5/search.html#uri

use std::collections::VecDeque;

use async_trait::async_trait;
use cdrs_tokio::types::{IntoRustByName, rows::Row, value::Value};
use chrono::{DateTime, Utc};
use futures::stream::{self, BoxStream, StreamExt};

use super::super::errors::{map_driver_error, unsupported};
use super::super::index_keys::{IndexKey, index_text};
use super::super::session::{DriverError, StatementKind};
use super::paging::{self, OrderKey, Position};
use super::{Candidate, CompileCtx, Drive, FoundRow, ParamPlan, ReadCtx};
use crate::error::{SearchError, StorageResult};
use crate::search::SearchParameterDefinition;
use crate::search::value_parser::has_empty_value;
use crate::types::{SearchParamType, SearchParameter};

/// The table every URI search reads.
const TABLE: &str = "uri_index";

/// The resource types the HL7 spec names canonical, in any version HFS
/// builds, 40 in all:
/// - R4's 29 ([resource.html#canonical], "The following resources have
///   canonical URLs:");
/// - R4B's 30: R4's, less EffectEvidenceSynthesis and RiskEvidenceSynthesis,
///   plus Citation, EvidenceReport and SubscriptionTopic;
/// - R5's 34, the implementers of [CanonicalResource]: R4B's, less
///   ResearchDefinition and ResearchElementDefinition, plus ActorDefinition,
///   ConditionDefinition, ObservationDefinition, Requirements,
///   SpecimenDefinition and TestPlan;
/// - the R6 build's: the 28 bases of its `CanonicalResource-url`
///   (`data/search-parameters-r6.json`), which add DeviceDefinition and Group.
///
/// `CompileCtx` carries no FHIR version, so one list serves every version.
/// For the spec's parameters that is the same as a list per version: a type
/// canonical only in another version has no `url` parameter in this build's
/// bundle, or does not exist in it. A tenant's own SearchParameter can differ:
/// on R4, a custom `DeviceDefinition.url` parameter would rank `IdentityUri`,
/// which changes only which parameter drives, never which resources match.
/// Composition, Contract, Device and Subscription are in no version's list,
/// though the first three have a `url` element, and neither is the embedded
/// `ViewDefinition.url` (SQL on FHIR), which ranks `Shared`
/// (ADR-sara-lahourpour-0003).
///
/// [resource.html#canonical]: https://hl7.org/fhir/R4/resource.html#canonical
/// [CanonicalResource]: https://hl7.org/fhir/R5/canonicalresource.html
const CANONICAL_TYPES: [&str; 40] = [
    "ActivityDefinition",
    "ActorDefinition",
    "CapabilityStatement",
    "ChargeItemDefinition",
    "Citation",
    "CodeSystem",
    "CompartmentDefinition",
    "ConceptMap",
    "ConditionDefinition",
    "DeviceDefinition",
    "EffectEvidenceSynthesis",
    "EventDefinition",
    "Evidence",
    "EvidenceReport",
    "EvidenceVariable",
    "ExampleScenario",
    "GraphDefinition",
    "Group",
    "ImplementationGuide",
    "Library",
    "Measure",
    "MessageDefinition",
    "NamingSystem",
    "ObservationDefinition",
    "OperationDefinition",
    "PlanDefinition",
    "Questionnaire",
    "Requirements",
    "ResearchDefinition",
    "ResearchElementDefinition",
    "RiskEvidenceSynthesis",
    "SearchParameter",
    "SpecimenDefinition",
    "StructureDefinition",
    "StructureMap",
    "SubscriptionTopic",
    "TerminologyCapabilities",
    "TestPlan",
    "TestScript",
    "ValueSet",
];

/// Compiles one parameter into its plan.
///
/// The framework's `validate` has already refused an empty value and any
/// modifier; the empty-value check is repeated here, as `date.rs` and
/// `token.rs` do, for a caller that skips it.
pub(crate) fn compile(
    param: &SearchParameter,
    ctx: &CompileCtx<'_>,
) -> StorageResult<Box<dyn ParamPlan>> {
    if param.param_type != SearchParamType::Uri {
        return Err(unsupported("a non-URI parameter in URI search"));
    }
    if param.values.is_empty() || has_empty_value(param) {
        return Err(SearchError::EmptyValue {
            param: param.name.clone(),
        }
        .into());
    }
    let partitions = partitions_of(param);
    let drive = if is_identity_uri(ctx.resource_type, ctx.definition) {
        Drive::IdentityUri
    } else {
        Drive::Shared
    };
    Ok(Box::new(UriPlan {
        param: param.name.clone(),
        drive,
        partitions,
    }))
}

/// One partition per distinct value, in query order, each value unescaped
/// and then mapped by [`index_text`].
fn partitions_of(param: &SearchParameter) -> Vec<UriPartition> {
    let mut partitions: Vec<UriPartition> = Vec::new();
    for value in &param.values {
        let partition = UriPartition::new(&param.name, &unescape(&value.value));
        if !partitions.contains(&partition) {
            partitions.push(partition);
        }
    }
    partitions
}

/// `value` with `\|` and `\$` unescaped, once; every other backslash stays
/// as written, since the shared parser has already unescaped `\,` and `\\`
/// ([#escaping](https://hl7.org/fhir/R4/search.html#escaping)).
fn unescape(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    let mut chars = value.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '\\' if matches!(chars.peek(), Some('|' | '$')) => out.extend(chars.next()),
            c => out.push(c),
        }
    }
    out
}

/// Whether `definition`, searched on `resource_type`, is an identity URI: a
/// `uri` parameter on a canonical resource ([`CANONICAL_TYPES`]) whose
/// expression reads that resource's own `url` (C5, walkthrough 5.8).
fn is_identity_uri(resource_type: &str, definition: Option<&SearchParameterDefinition>) -> bool {
    let Some(definition) = definition else {
        return false;
    };
    definition.param_type == SearchParamType::Uri
        && CANONICAL_TYPES.contains(&resource_type)
        && reads_own_url(&definition.expression, resource_type)
}

/// Whether `expression`'s terms for `resource_type` are exactly one, and it
/// is that type's `url`.
///
/// The terms are the expression's `|`-separated parts. A term for the type
/// starts with `<type>.`, or has no `.` at all: the embedded fallbacks write
/// `url`, resource-relative (`crates/fhir/src/search/loader.rs:766-776`).
/// Terms for other types are ignored, so the shared `url` parameter
/// (`CapabilityStatement.url | CodeSystem.url | …`) counts for each of its
/// types. `SubscriptionTopic.url | SubscriptionTopic.derivedFrom`
/// (`derived-or-self`) has two terms for its type, so it is not one.
fn reads_own_url(expression: &str, resource_type: &str) -> bool {
    let own_prefix = format!("{resource_type}.");
    let own_url = format!("{resource_type}.url");
    let mut own = expression
        .split('|')
        .map(str::trim)
        .filter(|term| term.starts_with(&own_prefix) || !term.contains('.'));
    matches!(
        (own.next(), own.next()),
        (Some(term), None) if term == own_url || term == "url"
    )
}

/// One value's partition of `uri_index`, as stored (after [`index_text`]).
#[derive(Debug, Clone, PartialEq, Eq)]
struct UriPartition {
    param: String,
    uri: String,
}

impl UriPartition {
    fn new(param: &str, uri: &str) -> Self {
        Self {
            param: index_text(param),
            uri: index_text(uri),
        }
    }

    /// `SELECT <columns> FROM uri_index WHERE <partition key>`, with its
    /// values; `scope` is `[tenant_id, resource_type]`.
    fn select(&self, columns: &str, scope: [&str; 2]) -> (String, Vec<Value>) {
        (
            format!(
                "SELECT {columns} FROM {TABLE} WHERE tenant_id = ? AND resource_type = ? \
                 AND param = ? AND uri = ?"
            ),
            vec![
                Value::from(scope[0]),
                Value::from(scope[1]),
                Value::from(self.param.as_str()),
                Value::from(self.uri.as_str()),
            ],
        )
    }

    /// Walkthrough 5.3's statement: rows after `after`, `limit` of them.
    fn statement(
        &self,
        scope: [&str; 2],
        after: Option<(String, Vec<Value>)>,
        limit: i32,
    ) -> (String, Vec<Value>) {
        let (mut cql, mut values) = self.select("last_updated, id, version_id", scope);
        if let Some((relation, bound)) = after {
            cql.push_str(" AND ");
            cql.push_str(&relation);
            values.extend(bound);
        }
        cql.push_str(" LIMIT ?");
        values.push(Value::from(limit));
        (cql, values)
    }

    /// Walkthrough 5.8's point read at `(last_updated, id)`: the whole
    /// clustering key, so at most one row.
    fn point_read(
        &self,
        scope: [&str; 2],
        last_updated: DateTime<Utc>,
        id: &str,
    ) -> (String, Vec<Value>) {
        let (mut cql, mut values) = self.select("version_id", scope);
        cql.push_str(" AND last_updated = ? AND id = ?");
        values.extend([Value::from(last_updated), Value::from(id)]);
        (cql, values)
    }

    /// The row's key, from the stored values only (never mapped again).
    fn index_key(&self) -> IndexKey {
        IndexKey::Uri {
            param: self.param.clone(),
            uri: self.uri.clone(),
        }
    }
}

/// One `uri` parameter, compiled.
struct UriPlan {
    param: String,
    drive: Drive,
    /// One per distinct value, in query order; never empty.
    partitions: Vec<UriPartition>,
}

#[async_trait]
impl ParamPlan for UriPlan {
    fn param(&self) -> &str {
        &self.param
    }

    fn drive(&self) -> Drive {
        self.drive
    }

    fn stream<'a>(
        &'a self,
        ctx: &'a ReadCtx<'a>,
        from: &'a Position,
    ) -> BoxStream<'a, StorageResult<Candidate>> {
        let batch = i32::try_from(ctx.batch_rows).expect("framework batch size fits CQL LIMIT");
        let read = UriRead {
            ctx,
            from: paging::keyset(from).map(|(relation, values)| (relation.to_string(), values)),
            batch,
        };
        let parts: Vec<PartitionRead<'a>> = self
            .partitions
            .iter()
            .map(|partition| PartitionRead {
                partition,
                rows: VecDeque::new(),
                resume: None,
                exhausted: false,
            })
            .collect();
        stream::try_unfold((read, parts), |(read, mut parts)| async move {
            let candidate = next_candidate(&read, &mut parts)
                .await
                .map_err(|error| map_driver_error(&error, "URI search index read"))?;
            Ok(candidate.map(|candidate| (candidate, (read, parts))))
        })
        .boxed()
    }

    /// Point-reads each value's partition at `last_updated = ? AND id = ?`
    /// and is true at the first row with a version tag; a row without one is
    /// recorded as undecodable. As in `token.rs`, a tag's presence is enough:
    /// the framework passes R1's `last_updated`, which strictly increases per
    /// version (ADR-aacruzgon-0016), so a row there was written by R1's
    /// version unless it was planted or is corrupt.
    async fn contains(
        &self,
        ctx: &ReadCtx<'_>,
        last_updated: DateTime<Utc>,
        id: &str,
    ) -> StorageResult<bool> {
        for partition in &self.partitions {
            let (cql, values) = partition.point_read(scope(ctx), last_updated, id);
            let rows = ctx
                .session
                .rows(&cql, values, StatementKind::Read)
                .await
                .map_err(|error| map_driver_error(&error, "URI search point read"))?;
            for row in &rows {
                let tag: Result<i32, _> = row.get_r_by_name("version_id");
                if tag.is_ok() {
                    return Ok(true);
                }
                ctx.undecodable.skip(TABLE, "unreadable version tag");
            }
        }
        Ok(false)
    }
}

/// `[tenant_id, resource_type]`, the start of every partition key.
fn scope<'a>(ctx: &'a ReadCtx<'_>) -> [&'a str; 2] {
    [ctx.tenant.tenant_id().as_str(), ctx.resource_type]
}

/// What every partition read of one stream shares.
struct UriRead<'a> {
    ctx: &'a ReadCtx<'a>,
    /// The page's keyset relation (`paging::keyset`); `None` on the first page.
    from: Option<(String, Vec<Value>)>,
    batch: i32,
}

/// A row's clustering key as stored, kept to resume after even when the row
/// itself cannot be decoded.
#[derive(Debug, Clone)]
struct RawKey {
    last_updated: i64,
    id: String,
}

impl RawKey {
    fn decode(row: &Row) -> Result<Self, &'static str> {
        Ok(Self {
            last_updated: row
                .get_r_by_name("last_updated")
                .map_err(|_| "unreadable last_updated key")?,
            id: row.get_r_by_name("id").map_err(|_| "unreadable id key")?,
        })
    }
}

/// One decoded index row.
#[derive(Debug, Clone)]
struct UriRow {
    last_updated: DateTime<Utc>,
    id: String,
    version_id: i32,
}

impl UriRow {
    fn decode(row: &Row, key: RawKey) -> Result<Self, &'static str> {
        Ok(Self {
            last_updated: DateTime::from_timestamp_millis(key.last_updated)
                .ok_or("last_updated out of range")?,
            id: key.id,
            version_id: row
                .get_r_by_name("version_id")
                .map_err(|_| "unreadable version tag")?,
        })
    }
}

/// The read state of one value's partition.
struct PartitionRead<'a> {
    partition: &'a UriPartition,
    /// Decoded rows not yet merged, in the table's order.
    rows: VecDeque<UriRow>,
    /// The last row read, decoded or not.
    resume: Option<RawKey>,
    exhausted: bool,
}

impl PartitionRead<'_> {
    /// Reads until a decoded row is buffered or the partition ends. Each
    /// read after the first resumes strictly after the last row read,
    /// `(last_updated, id) < (?, ?)`, which on this two-column clustering key
    /// skips exactly the rows already read.
    async fn fill(&mut self, read: &UriRead<'_>) -> Result<(), DriverError> {
        while !self.exhausted && self.rows.is_empty() {
            let after = match &self.resume {
                Some(key) => Some((
                    "(last_updated, id) < (?, ?)".to_string(),
                    vec![Value::from(key.last_updated), Value::from(key.id.as_str())],
                )),
                None => read.from.clone(),
            };
            let (cql, values) = self.partition.statement(scope(read.ctx), after, read.batch);
            let rows = read
                .ctx
                .session
                .rows(&cql, values, StatementKind::Read)
                .await?;
            let full = rows.len() >= read.batch as usize;
            let last = rows.iter().rev().find_map(|row| RawKey::decode(row).ok());
            match last {
                Some(last) => self.resume = Some(last),
                // A full batch with no key to resume from: stop rather than
                // read it again.
                None if full => self.exhausted = true,
                None => {}
            }
            if !full {
                self.exhausted = true;
            }
            for row in &rows {
                match RawKey::decode(row).and_then(|key| UriRow::decode(row, key)) {
                    Ok(decoded) => self.rows.push_back(decoded),
                    Err(reason) => read.ctx.undecodable.skip(TABLE, reason),
                }
            }
        }
        Ok(())
    }
}

/// The next candidate across `parts`, in `(last_updated DESC, id DESC)`,
/// with the row of every value's partition at its `(last_updated, id)`.
async fn next_candidate(
    read: &UriRead<'_>,
    parts: &mut [PartitionRead<'_>],
) -> Result<Option<Candidate>, DriverError> {
    for part in &mut *parts {
        part.fill(read).await?;
    }
    let Some((at, id)) = parts
        .iter()
        .filter_map(|part| part.rows.front().map(|row| (row.last_updated, &row.id)))
        .max()
        .map(|(at, id)| (at, id.clone()))
    else {
        return Ok(None);
    };
    let mut rows: Vec<FoundRow> = Vec::new();
    for part in &mut *parts {
        // At most one row per (last_updated, id) in a partition.
        if let Some(row) = part
            .rows
            .pop_front_if(|row| row.last_updated == at && row.id == id)
        {
            rows.push(FoundRow {
                key: part.partition.index_key(),
                last_updated: Some(at),
                version_id: row.version_id,
            });
        }
    }
    Ok(Some(Candidate {
        order: OrderKey { at, table: None },
        id,
        rows,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backends::cassandra::index_keys::{HASHED_TEXT_PREFIX, MAX_INDEX_TEXT_BYTES};
    use crate::backends::cassandra::test_support::{test_fhir_version, test_registry};
    use crate::types::SearchValue;

    fn uri(name: &str, values: &[&str]) -> SearchParameter {
        SearchParameter {
            name: name.to_string(),
            param_type: SearchParamType::Uri,
            values: values.iter().map(|value| SearchValue::eq(*value)).collect(),
            ..Default::default()
        }
    }

    fn definition(code: &str, base: &[&str], expression: &str) -> SearchParameterDefinition {
        SearchParameterDefinition::new(
            format!("http://example.org/SearchParameter/{code}"),
            code,
            SearchParamType::Uri,
            expression,
        )
        .with_base(base.to_vec())
    }

    #[test]
    fn the_canonical_list_is_sorted_and_whole() {
        let mut sorted = CANONICAL_TYPES.to_vec();
        sorted.sort_unstable();
        sorted.dedup();
        assert_eq!(sorted, CANONICAL_TYPES, "sorted, with no repeats");
        for absent in ["Composition", "Contract", "Device", "Subscription"] {
            assert!(!CANONICAL_TYPES.contains(&absent), "{absent}");
        }
        // Whole: every version's list is in it (the list's doc), and nothing
        // else is.
        let r4: Vec<&str> = R4_CANONICAL.to_vec();
        let mut r4b: Vec<&str> = r4
            .iter()
            .copied()
            .filter(|t| !["EffectEvidenceSynthesis", "RiskEvidenceSynthesis"].contains(t))
            .chain(["Citation", "EvidenceReport", "SubscriptionTopic"])
            .collect();
        r4b.sort_unstable();
        let mut r5: Vec<&str> = r4b
            .iter()
            .copied()
            .filter(|t| !["ResearchDefinition", "ResearchElementDefinition"].contains(t))
            .chain([
                "ActorDefinition",
                "ConditionDefinition",
                "ObservationDefinition",
                "Requirements",
                "SpecimenDefinition",
                "TestPlan",
            ])
            .collect();
        r5.sort_unstable();
        assert_eq!((r4.len(), r4b.len(), r5.len()), (29, 30, 34));
        let r6 = canonical_resource_url_bases("r6");
        assert_eq!(r6.len(), 28);
        // R5's list is exactly the bases of its bundle's `CanonicalResource-url`.
        let mut r5_bundle = canonical_resource_url_bases("r5");
        r5_bundle.sort_unstable();
        assert_eq!(r5_bundle, r5);
        let mut union: Vec<String> = r4
            .iter()
            .chain(&r4b)
            .chain(&r5)
            .map(|t| t.to_string())
            .chain(r6)
            .collect();
        union.sort_unstable();
        union.dedup();
        assert_eq!(union, CANONICAL_TYPES);
    }

    /// R4's canonical resources, as [resource.html#canonical] lists them.
    ///
    /// [resource.html#canonical]: https://hl7.org/fhir/R4/resource.html#canonical
    const R4_CANONICAL: [&str; 29] = [
        "ActivityDefinition",
        "CapabilityStatement",
        "ChargeItemDefinition",
        "CodeSystem",
        "CompartmentDefinition",
        "ConceptMap",
        "EffectEvidenceSynthesis",
        "EventDefinition",
        "Evidence",
        "EvidenceVariable",
        "ExampleScenario",
        "GraphDefinition",
        "ImplementationGuide",
        "Library",
        "Measure",
        "MessageDefinition",
        "NamingSystem",
        "OperationDefinition",
        "PlanDefinition",
        "Questionnaire",
        "ResearchDefinition",
        "ResearchElementDefinition",
        "RiskEvidenceSynthesis",
        "SearchParameter",
        "StructureDefinition",
        "StructureMap",
        "TerminologyCapabilities",
        "TestScript",
        "ValueSet",
    ];

    /// The `uri` SearchParameters of `data/search-parameters-{version}.json`
    /// as `(code, bases, expression)`, read from the file itself.
    fn bundle_uri_params(version: &str) -> Vec<(String, Vec<String>, String)> {
        let path = format!(
            "{}/../../data/search-parameters-{version}.json",
            env!("CARGO_MANIFEST_DIR")
        );
        let bundle: serde_json::Value = serde_json::from_str(
            &std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("{path}: {e}")),
        )
        .expect("bundle JSON");
        bundle["entry"]
            .as_array()
            .expect("entries")
            .iter()
            .map(|entry| &entry["resource"])
            .filter(|resource| resource["type"] == "uri")
            .map(|resource| {
                (
                    resource["code"].as_str().unwrap_or_default().to_string(),
                    resource["base"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter_map(|base| base.as_str().map(str::to_string))
                        .collect(),
                    resource["expression"]
                        .as_str()
                        .unwrap_or_default()
                        .to_string(),
                )
            })
            .collect()
    }

    /// The bases of the bundle's `CanonicalResource-url` (R5 and R6 only).
    fn canonical_resource_url_bases(version: &str) -> Vec<String> {
        let path = format!(
            "{}/../../data/search-parameters-{version}.json",
            env!("CARGO_MANIFEST_DIR")
        );
        let bundle: serde_json::Value = serde_json::from_str(
            &std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("{path}: {e}")),
        )
        .expect("bundle JSON");
        bundle["entry"]
            .as_array()
            .expect("entries")
            .iter()
            .map(|entry| &entry["resource"])
            .find(|resource| {
                resource["url"]
                    .as_str()
                    .is_some_and(|url| url.ends_with("/CanonicalResource-url"))
            })
            .and_then(|resource| resource["base"].as_array())
            .expect("CanonicalResource-url")
            .iter()
            .filter_map(|base| base.as_str().map(str::to_string))
            .collect()
    }

    /// The rule over each version's spec bundle, read as written: whatever
    /// the runtime registry loads (#158), the identity set is every canonical
    /// resource's own `url` parameter plus `CodeSystem.system`, and nothing
    /// else (`derived-or-self`, Device, Contract, Composition, Subscription).
    #[test]
    fn the_rule_on_each_spec_bundle() {
        for version in ["r4", "r4b", "r5", "r6"] {
            let mut found: Vec<(String, String)> = Vec::new();
            let mut url_on_canonical: Vec<(String, String)> = Vec::new();
            for (code, bases, expression) in bundle_uri_params(version) {
                let base_refs: Vec<&str> = bases.iter().map(String::as_str).collect();
                let def = definition(&code, &base_refs, &expression);
                for base in &bases {
                    if is_identity_uri(base, Some(&def)) {
                        found.push((base.clone(), code.clone()));
                    }
                    let own_url = format!("{base}.url");
                    if code == "url"
                        && CANONICAL_TYPES.contains(&base.as_str())
                        && expression.split('|').any(|term| term.trim() == own_url)
                    {
                        url_on_canonical.push((base.clone(), code.clone()));
                    }
                }
            }
            url_on_canonical.push(("CodeSystem".to_string(), "system".to_string()));
            found.sort();
            found.dedup();
            url_on_canonical.sort();
            url_on_canonical.dedup();
            assert_eq!(found, url_on_canonical, "{version}");
            for (resource_type, code) in &found {
                assert!(
                    !["Composition", "Contract", "Device", "Subscription"]
                        .contains(&resource_type.as_str())
                        && code != "derived-or-self",
                    "{version}: {resource_type}.{code}"
                );
            }
            let expected_len = match version {
                "r4" => 29,
                "r4b" => 30,
                "r5" => 35,
                _ => 29,
            };
            assert_eq!(found.len(), expected_len, "{version}: {found:?}");
        }
    }

    #[test]
    fn a_non_uri_parameter_is_refused_as_not_this_module() {
        let mut param = uri("_profile", &["http://example.org/p"]);
        param.param_type = SearchParamType::Token;
        let ctx = CompileCtx {
            resource_type: "Patient",
            definition: None,
        };
        assert!(matches!(
            compile(&param, &ctx),
            Err(crate::error::StorageError::Backend(
                crate::error::BackendError::UnsupportedCapability { .. }
            ))
        ));
    }

    #[test]
    fn an_empty_value_is_refused() {
        let ctx = CompileCtx {
            resource_type: "Patient",
            definition: None,
        };
        for values in [&[][..], &[""][..], &["http://a", ""][..]] {
            assert!(
                matches!(
                    compile(&uri("_profile", values), &ctx),
                    Err(crate::error::StorageError::Search(
                        SearchError::EmptyValue { .. }
                    ))
                ),
                "{values:?}"
            );
        }
    }

    /// `compile` ranks a canonical resource's own `url` above `_profile`,
    /// so `ValueSet?_profile=P&url=U` drives on `url` whatever the query
    /// order (C5, walkthrough 5.8, ADR-sara-lahourpour-0003).
    #[test]
    fn compile_ranks_a_canonical_url_above_profile() {
        let url = definition("url", &["ValueSet"], "ValueSet.url");
        let profile = definition("_profile", &["Resource"], "Resource.meta.profile");
        let compiled = |name: &str, definition: &SearchParameterDefinition| {
            compile(
                &uri(name, &["http://example.org/x"]),
                &CompileCtx {
                    resource_type: "ValueSet",
                    definition: Some(definition),
                },
            )
            .expect("compile")
            .drive()
        };
        assert_eq!(compiled("url", &url), Drive::IdentityUri);
        assert_eq!(compiled("_profile", &profile), Drive::Shared);
        assert!(Drive::IdentityUri < Drive::Shared);
    }

    #[test]
    fn values_become_one_partition_each_unescaped_and_mapped_once() {
        let long = format!("http://example.org/{}", "p".repeat(MAX_INDEX_TEXT_BYTES));
        let values = [
            "http://example.org/a",
            "http://example.org/a/",
            "http://example.org/a",
            long.as_str(),
            "http://example.org/sd\\|1.0",
            "http://example.org/sd|1.0",
            "http://example.org/x\\$y\\z",
        ];
        let ctx = CompileCtx {
            resource_type: "Patient",
            definition: None,
        };
        let param = uri("_profile", &values);
        let plan = compile(&param, &ctx).expect("compile");
        assert_eq!(plan.param(), "_profile");
        assert_eq!(plan.drive(), Drive::Shared);
        // The plan's own partitions: the trailing `/` is another partition,
        // the repeat is dropped, `\|` and `\$` are unescaped (so the escaped
        // and the plain `|` are one value), and any other backslash stays.
        let uris: Vec<String> = partitions_of(&param)
            .into_iter()
            .map(|partition| partition.uri)
            .collect();
        assert_eq!(
            uris,
            [
                "http://example.org/a".to_string(),
                "http://example.org/a/".to_string(),
                index_text(&long),
                "http://example.org/sd|1.0".to_string(),
                "http://example.org/x$y\\z".to_string(),
            ]
        );
        assert!(uris[2].starts_with(HASHED_TEXT_PREFIX));
        assert_eq!(
            UriPartition::new("_profile", &long).index_key(),
            IndexKey::Uri {
                param: "_profile".to_string(),
                uri: index_text(&long),
            }
        );
    }

    #[test]
    fn unescape_takes_only_pipe_and_dollar() {
        for (raw, unescaped) in [
            ("a\\|b", "a|b"),
            ("a\\$b", "a$b"),
            ("a\\b", "a\\b"),
            ("a\\", "a\\"),
            ("\\\\|", "\\|"),
            ("a|b", "a|b"),
        ] {
            assert_eq!(unescape(raw), unescaped, "{raw:?}");
        }
    }

    #[test]
    fn the_statements_are_walkthrough_5_3_and_5_8() {
        let partition = UriPartition::new("_source", "urn:uuid:1");
        let (cql, values) = partition.statement(["t", "Patient"], None, 10);
        assert_eq!(
            cql,
            "SELECT last_updated, id, version_id FROM uri_index WHERE tenant_id = ? \
             AND resource_type = ? AND param = ? AND uri = ? LIMIT ?"
        );
        assert_eq!(values.len(), 5);
        let (cql, values) = partition.statement(
            ["t", "Patient"],
            Some((
                "(last_updated, id) < (?, ?)".to_string(),
                vec![Value::from(1_i64), Value::from("x")],
            )),
            10,
        );
        assert!(cql.ends_with("AND uri = ? AND (last_updated, id) < (?, ?) LIMIT ?"));
        assert_eq!(values.len(), 7);
        let (cql, values) = partition.point_read(["t", "Patient"], DateTime::UNIX_EPOCH, "x");
        assert!(cql.starts_with("SELECT version_id FROM uri_index"));
        assert!(cql.ends_with("AND uri = ? AND last_updated = ? AND id = ?"));
        assert_eq!(values.len(), 6);
    }

    #[test]
    fn an_identity_uri_reads_a_canonical_resources_own_url() {
        let shared = definition(
            "url",
            &["CodeSystem", "ValueSet"],
            "CodeSystem.url | ValueSet.url",
        );
        for (resource_type, def, identity) in [
            // The shared, union-typed `url`: one term per type.
            ("ValueSet", shared.clone(), true),
            ("CodeSystem", shared, true),
            // CodeSystem's `system` reads `CodeSystem.url` (walkthrough 5.8).
            (
                "CodeSystem",
                definition("system", &["CodeSystem"], "CodeSystem.url"),
                true,
            ),
            // The embedded fallbacks' resource-relative form.
            ("Library", definition("url", &["Library"], "url"), true),
            // Two terms for its type: a topic's url or anything derived from it.
            (
                "SubscriptionTopic",
                definition(
                    "derived-or-self",
                    &["SubscriptionTopic"],
                    "SubscriptionTopic.url | SubscriptionTopic.derivedFrom",
                ),
                false,
            ),
            // Not canonical resources, though they have a `url` element.
            (
                "Device",
                definition("url", &["Device"], "Device.url"),
                false,
            ),
            (
                "Contract",
                definition("url", &["Contract"], "Contract.url"),
                false,
            ),
            (
                "Composition",
                definition("url", &["Composition"], "Composition.url"),
                false,
            ),
            // Subscription's `url` is its endpoint.
            (
                "Subscription",
                definition("url", &["Subscription"], "Subscription.channel.endpoint"),
                false,
            ),
            // Shared values, not identities.
            (
                "Patient",
                definition("_profile", &["Resource"], "Resource.meta.profile"),
                false,
            ),
            (
                "ValueSet",
                definition(
                    "reference",
                    &["ValueSet"],
                    "ValueSet.compose.include.system",
                ),
                false,
            ),
        ] {
            assert_eq!(
                is_identity_uri(resource_type, Some(&def)),
                identity,
                "{resource_type}.{} = {}",
                def.code,
                def.expression
            );
        }
        assert!(!is_identity_uri("ValueSet", None));
        let mut token = definition("url", &["ValueSet"], "ValueSet.url");
        token.param_type = SearchParamType::Token;
        assert!(!is_identity_uri("ValueSet", Some(&token)));
    }

    /// The rule against the registry a backend really loads
    /// (`initialize_search_registry`), not the spec files: on R4 it is
    /// walkthrough 5.8's 28 `url` parameters plus `CodeSystem.system`,
    /// `Library.url` included through its embedded `url` expression; on R4B
    /// the same for its own canonical list. On R5 and R6 the registry refuses
    /// `CanonicalResource-url` at load (#158, upstream
    /// HeliosSoftware/hfs#3390), so only `CodeSystem.system` and
    /// `Library.url` are left, and the test pins that: it fails once that is
    /// fixed, and then R5 and R6 get their own lists here.
    #[test]
    fn the_rule_on_the_loaded_registry() {
        let registry = test_registry();
        let registry = registry.read();
        let mut types: Vec<&str> = CANONICAL_TYPES.to_vec();
        types.extend([
            "Composition",
            "Contract",
            "Device",
            "Subscription",
            "Patient",
        ]);
        let mut found: Vec<(String, String)> = Vec::new();
        for resource_type in types {
            for def in registry.get_all_params(resource_type) {
                if def.param_type == SearchParamType::Uri
                    && is_identity_uri(resource_type, Some(&def))
                {
                    found.push((resource_type.to_string(), def.code.clone()));
                }
            }
        }
        found.sort();
        found.dedup();
        println!(
            "identity URIs on {}: {found:?}",
            test_fhir_version().as_str()
        );
        for (resource_type, _) in &found {
            assert!(
                ![
                    "Composition",
                    "Contract",
                    "Device",
                    "Subscription",
                    "Patient"
                ]
                .contains(&resource_type.as_str()),
                "{resource_type}"
            );
        }
        // R4: walkthrough 5.8's 28 (R4's canonical list less NamingSystem,
        // which has no `url` parameter) plus `CodeSystem.system`. R4B: its
        // 30 less NamingSystem, the same way. Each version's list is built as
        // in `the_canonical_list_is_sorted_and_whole`.
        let list: Option<Vec<&str>> = match test_fhir_version().as_str() {
            "R4" => Some(R4_CANONICAL.to_vec()),
            "R4B" => Some(
                R4_CANONICAL
                    .iter()
                    .copied()
                    .filter(|t| !["EffectEvidenceSynthesis", "RiskEvidenceSynthesis"].contains(t))
                    .chain(["Citation", "EvidenceReport", "SubscriptionTopic"])
                    .collect(),
            ),
            _ => None,
        };
        if list.is_none() {
            assert_eq!(
                found,
                [
                    ("CodeSystem".to_string(), "system".to_string()),
                    ("Library".to_string(), "url".to_string()),
                ],
                "{} (#158)",
                test_fhir_version().as_str()
            );
        }
        if let Some(list) = list {
            let mut expected: Vec<(String, String)> = list
                .iter()
                .filter(|t| **t != "NamingSystem")
                .map(|t| (t.to_string(), "url".to_string()))
                .collect();
            expected.push(("CodeSystem".to_string(), "system".to_string()));
            expected.sort();
            let want = if test_fhir_version().as_str() == "R4" {
                29
            } else {
                30
            };
            assert_eq!(expected.len(), want, "{}", test_fhir_version().as_str());
            assert_eq!(found, expected, "{}", test_fhir_version().as_str());
        }
    }
}

#[cfg(test)]
mod node_tests {
    use std::time::Duration;

    use futures::TryStreamExt;
    use serde_json::{Value as Json, json};

    use super::*;
    use crate::backends::cassandra::search::{CandidateBudget, Undecodable};
    use crate::backends::cassandra::test_support::{test_config, test_fhir_version};
    use crate::backends::cassandra::{CassandraBackend, CassandraConfig};
    use crate::core::ResourceStorage;
    use crate::tenant::{TenantContext, TenantId, TenantPermissions};
    use crate::types::SearchValue;

    const US_CORE: &str = "http://hl7.org/fhir/us/core/StructureDefinition/us-core-patient";
    const OTHER: &str = "http://example.org/StructureDefinition/other";

    async fn backend() -> Option<CassandraBackend> {
        let Some(url) = std::env::var("HFS_TEST_CASSANDRA_URL")
            .ok()
            .filter(|url| !url.trim().is_empty())
        else {
            eprintln!("skipping: HFS_TEST_CASSANDRA_URL is not set");
            return None;
        };
        Some(
            CassandraBackend::connect(CassandraConfig {
                contact_points: vec![url],
                ..test_config()
            })
            .await
            .expect("connect to the Cassandra test node"),
        )
    }

    /// A fresh tenant; `label` starts with `test-` (ADR-aacruzgon-0020).
    fn tenant(label: &str) -> TenantContext {
        TenantContext::new(
            TenantId::new(format!("{label}-{}", uuid::Uuid::new_v4().simple())),
            TenantPermissions::full_access(),
        )
    }

    fn plan(name: &str, values: &[&str]) -> Box<dyn ParamPlan> {
        compile(
            &SearchParameter {
                name: name.to_string(),
                param_type: SearchParamType::Uri,
                values: values.iter().map(|value| SearchValue::eq(*value)).collect(),
                ..Default::default()
            },
            &CompileCtx {
                resource_type: "Patient",
                definition: None,
            },
        )
        .expect("compile")
    }

    fn read_ctx<'a>(
        backend: &'a CassandraBackend,
        tenant: &'a TenantContext,
        budget: &'a CandidateBudget,
        undecodable: &'a Undecodable,
        batch_rows: usize,
    ) -> ReadCtx<'a> {
        ReadCtx {
            tenant,
            resource_type: "Patient",
            session: &backend.session,
            budget,
            batch_rows,
            undecodable,
        }
    }

    async fn create(backend: &CassandraBackend, tenant: &TenantContext, meta: Json) -> String {
        backend
            .create(
                tenant,
                "Patient",
                json!({"resourceType": "Patient", "meta": meta}),
                test_fhir_version(),
            )
            .await
            .expect("create")
            .id()
            .to_string()
    }

    async fn collect(plan: &dyn ParamPlan, ctx: &ReadCtx<'_>, from: &Position) -> Vec<Candidate> {
        tokio::time::timeout(
            Duration::from_secs(30),
            plan.stream(ctx, from).try_collect(),
        )
        .await
        .expect("the stream ends")
        .expect("stream")
    }

    fn ids(candidates: &[Candidate]) -> Vec<&str> {
        candidates.iter().map(|c| c.id.as_str()).collect()
    }

    /// Asserts the stream's order, `(last_updated DESC, id DESC)`, strictly.
    fn assert_ordered(candidates: &[Candidate]) {
        for pair in candidates.windows(2) {
            assert!(
                (pair[0].order.at, &pair[0].id) > (pair[1].order.at, &pair[1].id),
                "order: {pair:?}"
            );
        }
    }

    /// `coverage.md` section 4: a whole-URI, case-sensitive match; a
    /// trailing `/` or another case is another partition; `_source` is
    /// exact; a comma OR is the union, each resource once, newest first.
    #[tokio::test]
    async fn the_coverage_rows_through_the_plan() {
        let Some(backend) = backend().await else {
            return;
        };
        let tenant = tenant("test-uri-coverage");
        let us_core = create(&backend, &tenant, json!({"profile": [US_CORE]})).await;
        let other = create(&backend, &tenant, json!({"profile": [OTHER]})).await;
        let both = create(&backend, &tenant, json!({"profile": [US_CORE, OTHER]})).await;
        let sourced = create(&backend, &tenant, json!({"source": "urn:uuid:7d2a"})).await;
        let budget = CandidateBudget::new(100);
        let undecodable = Undecodable::default();
        let first = Position::First(paging::Order::Default);
        for batch_rows in [100, 1] {
            let ctx = read_ctx(&backend, &tenant, &budget, &undecodable, batch_rows);
            let slash = format!("{US_CORE}/");
            let upper = US_CORE.to_uppercase();
            for (name, values, expected) in [
                ("_profile", vec![US_CORE], vec![&both, &us_core]),
                ("_profile", vec![slash.as_str()], vec![]),
                ("_profile", vec![upper.as_str()], vec![]),
                ("_source", vec!["urn:uuid:7d2a"], vec![&sourced]),
                ("_source", vec!["urn:uuid:7D2A"], vec![]),
                (
                    "_profile",
                    vec![US_CORE, OTHER],
                    vec![&both, &other, &us_core],
                ),
            ] {
                let candidates = collect(plan(name, &values).as_ref(), &ctx, &first).await;
                assert_ordered(&candidates);
                let mut got = ids(&candidates);
                got.sort_unstable();
                let mut want: Vec<&str> = expected.iter().map(|id| id.as_str()).collect();
                want.sort_unstable();
                assert_eq!(got, want, "{name}={values:?}, batch {batch_rows}");
            }
            // The resource under both values is one candidate with both rows.
            let candidates =
                collect(plan("_profile", &[US_CORE, OTHER]).as_ref(), &ctx, &first).await;
            let merged = candidates
                .iter()
                .find(|candidate| candidate.id == both)
                .expect("both");
            assert_eq!(
                merged
                    .rows
                    .iter()
                    .map(|row| row.key.clone())
                    .collect::<Vec<_>>(),
                [
                    IndexKey::Uri {
                        param: "_profile".to_string(),
                        uri: US_CORE.to_string(),
                    },
                    IndexKey::Uri {
                        param: "_profile".to_string(),
                        uri: OTHER.to_string(),
                    },
                ]
            );
            for candidate in &candidates {
                let r1 = backend
                    .read_resource_row(tenant.tenant_id().as_str(), "Patient", &candidate.id)
                    .await
                    .unwrap()
                    .expect("R1");
                assert_eq!(candidate.order.at, r1.last_updated);
                for row in &candidate.rows {
                    assert_eq!(
                        (row.last_updated, row.version_id),
                        (Some(r1.last_updated), r1.version_id)
                    );
                }
            }
        }
        assert_eq!(budget.used(), 0, "only the framework charges R1 reads");
        assert!(undecodable.0.lock().is_empty());
    }

    /// `contains` is true for a resource whose row is at R1's
    /// `(last_updated, id)` under any value, and false otherwise.
    #[tokio::test]
    async fn contains_point_reads_each_value() {
        let Some(backend) = backend().await else {
            return;
        };
        let tenant = tenant("test-uri-contains");
        let us_core = create(&backend, &tenant, json!({"profile": [US_CORE]})).await;
        let other = create(&backend, &tenant, json!({"profile": [OTHER]})).await;
        let budget = CandidateBudget::new(100);
        let undecodable = Undecodable::default();
        let ctx = read_ctx(&backend, &tenant, &budget, &undecodable, 10);
        let r1 = backend
            .read_resource_row(tenant.tenant_id().as_str(), "Patient", &us_core)
            .await
            .unwrap()
            .unwrap();
        let only = plan("_profile", &[US_CORE]);
        let either = plan("_profile", &[OTHER, US_CORE]);
        let slash = format!("{US_CORE}/");
        let variant = plan("_profile", &[slash.as_str()]);
        assert!(
            only.contains(&ctx, r1.last_updated, &us_core)
                .await
                .unwrap()
        );
        assert!(
            either
                .contains(&ctx, r1.last_updated, &us_core)
                .await
                .unwrap()
        );
        assert!(
            !variant
                .contains(&ctx, r1.last_updated, &us_core)
                .await
                .unwrap()
        );
        assert!(!only.contains(&ctx, r1.last_updated, &other).await.unwrap());
        let earlier = r1.last_updated - chrono::TimeDelta::milliseconds(1);
        assert!(!only.contains(&ctx, earlier, &us_core).await.unwrap());
    }

    /// A `_source` over 1,024 bytes is stored as its digest and found by an
    /// exact search for the value (ADR-aacruzgon-0079).
    #[tokio::test]
    async fn a_long_uri_is_found_through_its_digest() {
        let Some(backend) = backend().await else {
            return;
        };
        let tenant = tenant("test-uri-long");
        let long = format!("urn:example:{}", "s".repeat(2_000));
        let found = create(&backend, &tenant, json!({"source": long})).await;
        create(&backend, &tenant, json!({"source": "urn:example:s"})).await;
        let budget = CandidateBudget::new(100);
        let undecodable = Undecodable::default();
        let ctx = read_ctx(&backend, &tenant, &budget, &undecodable, 10);
        let first = Position::First(paging::Order::Default);
        let candidates = collect(plan("_source", &[long.as_str()]).as_ref(), &ctx, &first).await;
        assert_eq!(ids(&candidates), [found.as_str()]);
        assert_eq!(
            candidates[0].rows[0].key,
            IndexKey::Uri {
                param: "_source".to_string(),
                uri: index_text(&long),
            }
        );
    }

    /// A stale row of the same resource, at an older `last_updated` in the
    /// same partition, is its own candidate: the tag check hides it and
    /// queues it for repair (walkthrough 5.1, step 4). The stale row is
    /// version 1's, written back after a real update to version 2 deleted it,
    /// as an unfinished write or a lost delete leaves it.
    #[tokio::test]
    async fn a_stale_row_of_the_same_resource_is_its_own_candidate() {
        let Some(backend) = backend().await else {
            return;
        };
        let tenant = tenant("test-planted-uri-stale");
        let body = |family: &str| {
            json!({
                "resourceType": "Patient",
                "meta": {"profile": [US_CORE]},
                "name": [{"family": family}],
            })
        };
        let first_version = backend
            .create(&tenant, "Patient", body("One"), test_fhir_version())
            .await
            .expect("create");
        let id = first_version.id().to_string();
        let v1 = backend
            .read_resource_row(tenant.tenant_id().as_str(), "Patient", &id)
            .await
            .unwrap()
            .unwrap();
        let mut second = body("Two");
        second["id"] = json!(id);
        backend
            .update(&tenant, &first_version, second)
            .await
            .expect("update");
        let v2 = backend
            .read_resource_row(tenant.tenant_id().as_str(), "Patient", &id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!((v1.version_id, v2.version_id), (1, 2));
        assert!(v2.last_updated > v1.last_updated);
        backend
            .session
            .execute(
                "INSERT INTO uri_index (tenant_id, resource_type, param, uri, last_updated, id, \
                 version_id) VALUES (?, ?, ?, ?, ?, ?, ?)",
                vec![
                    tenant.tenant_id().as_str().into(),
                    "Patient".into(),
                    "_profile".into(),
                    US_CORE.into(),
                    v1.last_updated.into(),
                    id.as_str().into(),
                    v1.version_id.into(),
                ],
                StatementKind::Write,
            )
            .await
            .unwrap();
        let budget = CandidateBudget::new(100);
        let undecodable = Undecodable::default();
        let first = Position::First(paging::Order::Default);
        for batch_rows in [100, 1] {
            let ctx = read_ctx(&backend, &tenant, &budget, &undecodable, batch_rows);
            let candidates = collect(plan("_profile", &[US_CORE]).as_ref(), &ctx, &first).await;
            assert_eq!(
                candidates
                    .iter()
                    .map(|c| (c.id.as_str(), c.order.at, c.rows[0].version_id))
                    .collect::<Vec<_>>(),
                [
                    (id.as_str(), v2.last_updated, v2.version_id),
                    (id.as_str(), v1.last_updated, v1.version_id)
                ],
                "batch {batch_rows}"
            );
        }

        // The same stale row under a second value, OTHER: across two
        // partitions the stale rows collapse with each other at v1's
        // `(last_updated, id)`, never into v2's live candidate.
        backend
            .session
            .execute(
                "INSERT INTO uri_index (tenant_id, resource_type, param, uri, last_updated, id, \
                 version_id) VALUES (?, ?, ?, ?, ?, ?, ?)",
                vec![
                    tenant.tenant_id().as_str().into(),
                    "Patient".into(),
                    "_profile".into(),
                    OTHER.into(),
                    v1.last_updated.into(),
                    id.as_str().into(),
                    v1.version_id.into(),
                ],
                StatementKind::Write,
            )
            .await
            .unwrap();
        // Each candidate's position, and its rows as (uri, version).
        type CandidateShape = (DateTime<Utc>, Vec<(String, i32)>);
        for batch_rows in [100, 1] {
            let ctx = read_ctx(&backend, &tenant, &budget, &undecodable, batch_rows);
            let candidates =
                collect(plan("_profile", &[US_CORE, OTHER]).as_ref(), &ctx, &first).await;
            let shape: Vec<CandidateShape> = candidates
                .iter()
                .map(|candidate| {
                    (
                        candidate.order.at,
                        candidate
                            .rows
                            .iter()
                            .map(|row| match &row.key {
                                IndexKey::Uri { uri, .. } => (uri.clone(), row.version_id),
                                other => panic!("{other:?}"),
                            })
                            .collect(),
                    )
                })
                .collect();
            assert_eq!(
                shape,
                [
                    (v2.last_updated, vec![(US_CORE.to_string(), 2)]),
                    (
                        v1.last_updated,
                        vec![(US_CORE.to_string(), 1), (OTHER.to_string(), 1)]
                    ),
                ],
                "batch {batch_rows}"
            );
        }
    }

    /// Rows that cannot be decoded (here: no version tag) are skipped and
    /// recorded once each, whatever the batch size, and a full batch of them
    /// resumes rather than ending the stream (`Undecodable`, ADR-anastasiabryz-0007).
    /// `contains` at such a row is false and records it.
    #[tokio::test]
    async fn undecodable_rows_are_skipped_and_recorded() {
        let Some(backend) = backend().await else {
            return;
        };
        let tenant = tenant("test-planted-uri-undecodable");
        let id = create(&backend, &tenant, json!({"profile": [US_CORE]})).await;
        let r1 = backend
            .read_resource_row(tenant.tenant_id().as_str(), "Patient", &id)
            .await
            .unwrap()
            .unwrap();
        // Three untagged rows newer than the live one under US_CORE, and one
        // at R1's own (last_updated, id) under OTHER.
        let mut planted = Vec::new();
        for offset in 1..=3 {
            planted.push((
                US_CORE,
                r1.last_updated + chrono::TimeDelta::seconds(offset),
                format!("bad-{offset}"),
            ));
        }
        planted.push((OTHER, r1.last_updated, id.clone()));
        for (profile, at, row_id) in &planted {
            backend
                .session
                .execute(
                    "INSERT INTO uri_index (tenant_id, resource_type, param, uri, last_updated, \
                     id) VALUES (?, ?, ?, ?, ?, ?)",
                    vec![
                        tenant.tenant_id().as_str().into(),
                        "Patient".into(),
                        "_profile".into(),
                        (*profile).into(),
                        (*at).into(),
                        row_id.as_str().into(),
                    ],
                    StatementKind::Write,
                )
                .await
                .unwrap();
        }
        let budget = CandidateBudget::new(100);
        let first = Position::First(paging::Order::Default);
        let compiled = plan("_profile", &[US_CORE, OTHER]);
        for batch_rows in [1, 2, 3, 100] {
            let undecodable = Undecodable::default();
            let ctx = read_ctx(&backend, &tenant, &budget, &undecodable, batch_rows);
            let candidates = collect(compiled.as_ref(), &ctx, &first).await;
            assert_eq!(ids(&candidates), [id.as_str()], "batch {batch_rows}");
            assert_eq!(candidates[0].rows.len(), 1, "only the decodable row");
            let skipped = undecodable.0.lock().clone();
            assert_eq!(skipped.len(), 4, "batch {batch_rows}: {skipped:?}");
            assert!(
                skipped
                    .iter()
                    .all(|(table, reason)| *table == TABLE && reason == "unreadable version tag")
            );
        }
        let undecodable = Undecodable::default();
        let ctx = read_ctx(&backend, &tenant, &budget, &undecodable, 10);
        assert!(
            !plan("_profile", &[OTHER])
                .contains(&ctx, r1.last_updated, &id)
                .await
                .unwrap()
        );
        assert_eq!(undecodable.0.lock().len(), 1);
    }

    /// The stream resumes strictly after a page's last candidate, across
    /// values and batch sizes, so pages neither repeat nor skip.
    #[tokio::test]
    async fn the_stream_resumes_after_each_candidate() {
        let Some(backend) = backend().await else {
            return;
        };
        let tenant = tenant("test-uri-paging");
        for index in 0..7 {
            let profiles = match index % 3 {
                0 => json!([US_CORE]),
                1 => json!([OTHER]),
                _ => json!([US_CORE, OTHER]),
            };
            create(&backend, &tenant, json!({"profile": profiles})).await;
        }
        let budget = CandidateBudget::new(100);
        let undecodable = Undecodable::default();
        let first = Position::First(paging::Order::Default);
        let compiled = plan("_profile", &[US_CORE, OTHER]);
        let whole_ctx = read_ctx(&backend, &tenant, &budget, &undecodable, 100);
        let whole = collect(compiled.as_ref(), &whole_ctx, &first).await;
        assert_eq!(whole.len(), 7);
        assert_ordered(&whole);
        for batch_rows in [1, 2, 3] {
            let ctx = read_ctx(&backend, &tenant, &budget, &undecodable, batch_rows);
            for (index, at) in whole.iter().enumerate() {
                let after = Position::After {
                    order: paging::Order::Default,
                    at: at.order.at,
                    id: at.id.clone(),
                    table: None,
                };
                let rest = collect(compiled.as_ref(), &ctx, &after).await;
                assert_eq!(
                    ids(&rest),
                    ids(&whole[index + 1..]),
                    "after #{index}, batch {batch_rows}"
                );
            }
        }
    }
}
