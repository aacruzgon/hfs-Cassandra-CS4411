//! Token search (roadmap 6a, #130).
//!
//! Compiles one token parameter, with all its comma values, into reads of
//! the three token tables (`schema.cql`; walkthrough 5.2 and 5.8;
//! `coverage.md` section 2):
//!
//! | Form | Table | Partitions |
//! | --- | --- | --- |
//! | `code` | `token_code_index` | `(param, code)`, any system |
//! | `system\|code` | `token_system_code_index` | `(param, system, code)` and `(param, IMPLICIT, code)` |
//! | `\|code` | `token_system_code_index` | `(param, '', code)` and `(param, IMPLICIT, code)` |
//! | `system\|` | `token_system_index` | `(param, system)`, never `IMPLICIT` (C3) |
//!
//! `IMPLICIT` is [`IMPLICIT_TOKEN_SYSTEM`], the system the shared converter
//! stores for `code`-typed elements, and `''` is "no system". Every
//! partition key also starts with `tenant_id` and `resource_type`.
//!
//! **Escaping** ([R4 search.html#escaping](https://hl7.org/fhir/R4/search.html#escaping)):
//! The shared parser has already split the comma list and unescaped `\,`
//! and `\\` (`split_unescaped_commas`), leaving `\|` and `\$` for the
//! backend. A value is split on its first `|` not written `\|`, and `\|` and
//! `\$` are unescaped in both halves. No other backslash is touched.
//!
//! **Known limitation** (ADR-anastasiabryz-0013): #escaping says `\` "also
//! must be used to prepend itself", but the shared parser has already turned
//! `\\` into `\`. So a raw `\\|` or `\\$` reaches `split_value` as `\|` or
//! `\$` and is read as an escaped `|` or `$`: raw `sys\\|code` is the code
//! `sys|code`, not system `sys\` and code `code`. The information is gone by
//! then, so the fix belongs upstream, in `split_unescaped_commas`; the shared
//! quantity parser has the same ambiguity (`numeric_value.rs`,
//! `split_unescaped`).
//!
//! **System, code and parameter go through [`index_text`] once**, as the
//! write path maps fresh extractions (ADR-aacruzgon-0079), so a value over
//! 1,024 bytes finds the `sha256:` row it was stored under. **Matching is
//! case-sensitive** (ADR-aacruzgon-0093): nothing is folded.
//!
//! **Reads.** Each partition is one query, in the shared order
//! `(last_updated DESC, id DESC)`, `ctx.batch_rows` rows at a time; the
//! partitions of every value are merged lazily in Rust, because a paged `IN`
//! on the partition key returns rows partition by partition (walkthrough
//! 5.2). A candidate carries every row read at its `(last_updated, id)`, from
//! every partition, for the tag check. `contains` is walkthrough 5.8's
//! clustering point reads, ORed.
//!
//! **Rank** (C5): `system|code` and `|code` rank [`Drive::SystemCode`],
//! `code` [`Drive::Shared`] and `system|` [`Drive::SystemOnly`]. A comma list
//! of several forms ranks as its weakest form, since its reads are the union
//! of every value's.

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
use crate::search::value_parser::has_empty_value;
use crate::search::{IMPLICIT_TOKEN_SYSTEM, implicit_system_candidates};
use crate::types::{SearchParamType, SearchParameter};

/// Compiles one parameter into its plan.
///
/// The framework's `validate` has already refused an empty value
/// (`validate_value_presence`, 400 `EmptyValue`) and any modifier; the
/// empty-value check is repeated here, as `date.rs` does, for a caller that
/// skips it.
pub(crate) fn compile(
    param: &SearchParameter,
    _ctx: &CompileCtx<'_>,
) -> StorageResult<Box<dyn ParamPlan>> {
    if param.param_type != SearchParamType::Token {
        return Err(unsupported("a non-token parameter in token search"));
    }
    if param.values.is_empty() || has_empty_value(param) {
        return Err(SearchError::EmptyValue {
            param: param.name.clone(),
        }
        .into());
    }
    let forms: Vec<TokenForm> = param
        .values
        .iter()
        .map(|value| TokenForm::parse(&value.value))
        .collect();
    Ok(Box::new(TokenPlan::new(&param.name, &forms)))
}

/// One token value, by the form the spec gives it
/// ([R4 search.html#token](https://hl7.org/fhir/R4/search.html#token)).
/// System and code are unescaped, before [`index_text`].
#[derive(Debug, Clone, PartialEq, Eq)]
enum TokenForm {
    /// `[code]`: the code in any system.
    Code { code: String },
    /// `[system]|[code]`: the code in that system, or in a `code` element,
    /// whose system is implicit.
    SystemCode { system: String, code: String },
    /// `|[code]`: the code with no system, or in a `code` element.
    NoSystemCode { code: String },
    /// `[system]|`: any value in that system.
    System { system: String },
}

impl TokenForm {
    /// The form of one OR term: split on the first `|` not written `\|`.
    fn parse(value: &str) -> Self {
        match split_value(value) {
            (None, code) => TokenForm::Code { code },
            (Some(system), code) if system.is_empty() => TokenForm::NoSystemCode { code },
            (Some(system), code) if code.is_empty() => TokenForm::System { system },
            (Some(system), code) => TokenForm::SystemCode { system, code },
        }
    }

    /// Its rank as a driver (C5, walkthrough 5.8).
    fn drive(&self) -> Drive {
        match self {
            TokenForm::SystemCode { .. } | TokenForm::NoSystemCode { .. } => Drive::SystemCode,
            TokenForm::Code { .. } => Drive::Shared,
            TokenForm::System { .. } => Drive::SystemOnly,
        }
    }
}

/// Splits `value` on its first `|` not written `\|`, into the system (`None`
/// with no such `|`) and the code, unescaping `\|` and `\$` in both
/// (search.html#escaping). Every other backslash stays as written: the
/// shared parser has already unescaped `\\` and `\,`. That also means a raw
/// `\\|` or `\\$` arrives here as `\|` or `\$` and is read as an escaped `|`
/// or `$`, the known limitation in the module doc. A later unescaped `|`
/// stays in the code.
fn split_value(value: &str) -> (Option<String>, String) {
    let mut system = None;
    let mut part = String::new();
    let mut chars = value.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '\\' if matches!(chars.peek(), Some('|' | '$')) => {
                part.extend(chars.next());
            }
            '|' if system.is_none() => system = Some(std::mem::take(&mut part)),
            c => part.push(c),
        }
    }
    (system, part)
}

/// The token index table a partition is in.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum TokenTable {
    /// `token_code_index`, partition `(…, param, code)`, clustering
    /// `(last_updated, id, system)`: T1.
    Code,
    /// `token_system_code_index`, partition `(…, param, system, code)`,
    /// clustering `(last_updated, id)`: T2.
    SystemCode,
    /// `token_system_index`, partition `(…, param, system)`, clustering
    /// `(last_updated, id, code)`: T3.
    System,
}

impl TokenTable {
    /// The table's name in `schema.cql`.
    fn name(self) -> &'static str {
        match self {
            TokenTable::Code => "token_code_index",
            TokenTable::SystemCode => "token_system_code_index",
            TokenTable::System => "token_system_index",
        }
    }

    /// The clustering column after `(last_updated, id)`, if the table has
    /// one: several rows of one resource can then share `(last_updated, id)`.
    fn third(self) -> Option<&'static str> {
        match self {
            TokenTable::Code => Some("system"),
            TokenTable::SystemCode => None,
            TokenTable::System => Some("code"),
        }
    }

    /// The partition-key columns after `tenant_id` and `resource_type`.
    fn key_columns(self) -> &'static [&'static str] {
        match self {
            TokenTable::Code => &["param", "code"],
            TokenTable::SystemCode => &["param", "system", "code"],
            TokenTable::System => &["param", "system"],
        }
    }
}

/// One partition to read, by the key columns after `tenant_id` and
/// `resource_type`, already mapped by [`index_text`]. `system` is unused for
/// [`TokenTable::Code`] and `code` for [`TokenTable::System`]; both are `''`
/// there.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct TokenPartition {
    table: TokenTable,
    param: String,
    system: String,
    code: String,
}

impl TokenPartition {
    fn new(table: TokenTable, param: &str, system: &str, code: &str) -> Self {
        Self {
            table,
            param: index_text(param),
            system: index_text(system),
            code: index_text(code),
        }
    }

    /// The values of [`TokenTable::key_columns`], in order.
    fn key_values(&self) -> Vec<&str> {
        match self.table {
            TokenTable::Code => vec![&self.param, &self.code],
            TokenTable::SystemCode => vec![&self.param, &self.system, &self.code],
            TokenTable::System => vec![&self.param, &self.system],
        }
    }

    /// `SELECT <columns> FROM <table> WHERE <partition key>`, with its values;
    /// `scope` is `[tenant_id, resource_type]`.
    fn select(&self, columns: &str, scope: [&str; 2]) -> (String, Vec<Value>) {
        let mut cql = format!(
            "SELECT {columns} FROM {} WHERE tenant_id = ? AND resource_type = ?",
            self.table.name()
        );
        for column in self.table.key_columns() {
            cql.push_str(&format!(" AND {column} = ?"));
        }
        let mut values: Vec<Value> = scope.into_iter().map(Value::from).collect();
        values.extend(self.key_values().into_iter().map(Value::from));
        (cql, values)
    }

    /// T1, T2 or T3 (walkthrough 5.2): rows after `after`, `limit` of them.
    fn statement(
        &self,
        scope: [&str; 2],
        after: Option<(String, Vec<Value>)>,
        limit: i32,
    ) -> (String, Vec<Value>) {
        let columns = match self.table.third() {
            Some(third) => format!("last_updated, id, {third}, version_id"),
            None => "last_updated, id, version_id".to_string(),
        };
        let (mut cql, mut values) = self.select(&columns, scope);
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
    /// clustering key on T2, a clustering prefix without the third column on
    /// T1 and T3.
    fn point_read(
        &self,
        scope: [&str; 2],
        last_updated: DateTime<Utc>,
        id: &str,
        limit: i32,
    ) -> (String, Vec<Value>) {
        let (mut cql, mut values) = self.select("version_id", scope);
        cql.push_str(" AND last_updated = ? AND id = ? LIMIT ?");
        values.extend([
            Value::from(last_updated),
            Value::from(id),
            Value::from(limit),
        ]);
        (cql, values)
    }

    /// The key of the row at `third` (its `system` on T1, its `code` on T3;
    /// unused on T2), from the stored columns only.
    fn index_key(&self, third: &str) -> IndexKey {
        let param = self.param.clone();
        match self.table {
            TokenTable::Code => IndexKey::TokenCode {
                param,
                code: self.code.clone(),
                system: third.to_string(),
            },
            TokenTable::SystemCode => IndexKey::TokenSystemCode {
                param,
                system: self.system.clone(),
                code: self.code.clone(),
            },
            TokenTable::System => IndexKey::TokenSystem {
                param,
                system: self.system.clone(),
                code: third.to_string(),
            },
        }
    }
}

/// The partitions `form` reads for the search parameter `param` (its code),
/// in a fixed order, without repeats.
///
/// A form whose code is empty (`|`) reads nothing: no write path stores a
/// code row with an empty code (P5, ADR-aacruzgon-0091). `[system]|` reads
/// only the named system, never [`IMPLICIT_TOKEN_SYSTEM`], as PostgreSQL and
/// MongoDB match (C3).
fn partitions(param: &str, form: &TokenForm) -> Vec<TokenPartition> {
    let mut out: Vec<TokenPartition> = Vec::new();
    let mut push = |partition: TokenPartition| {
        if !out.contains(&partition) {
            out.push(partition);
        }
    };
    match form {
        TokenForm::Code { code } => {
            if !code.is_empty() {
                push(TokenPartition::new(TokenTable::Code, param, "", code));
            }
        }
        TokenForm::SystemCode { system, code } => {
            for candidate in implicit_system_candidates(system) {
                push(TokenPartition::new(
                    TokenTable::SystemCode,
                    param,
                    candidate,
                    code,
                ));
            }
        }
        TokenForm::NoSystemCode { code } => {
            if !code.is_empty() {
                for system in ["", IMPLICIT_TOKEN_SYSTEM] {
                    push(TokenPartition::new(
                        TokenTable::SystemCode,
                        param,
                        system,
                        code,
                    ));
                }
            }
        }
        TokenForm::System { system } => {
            push(TokenPartition::new(TokenTable::System, param, system, ""));
        }
    }
    out
}

/// One token parameter, compiled: the partitions of all its values.
#[derive(Debug)]
struct TokenPlan {
    param: String,
    drive: Drive,
    partitions: Vec<TokenPartition>,
}

impl TokenPlan {
    /// `forms` is not empty: `compile` refuses a parameter with no value.
    fn new(param: &str, forms: &[TokenForm]) -> Self {
        let mut all: Vec<TokenPartition> = Vec::new();
        for form in forms {
            for partition in partitions(param, form) {
                if !all.contains(&partition) {
                    all.push(partition);
                }
            }
        }
        Self {
            param: param.to_string(),
            drive: forms
                .iter()
                .map(TokenForm::drive)
                .max()
                .unwrap_or(Drive::Shared),
            partitions: all,
        }
    }
}

#[async_trait]
impl ParamPlan for TokenPlan {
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
        let read = TokenRead {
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
                within: false,
                exhausted: false,
            })
            .collect();
        stream::try_unfold((read, parts), |(read, mut parts)| async move {
            let candidate = next_candidate(&read, &mut parts)
                .await
                .map_err(|error| map_driver_error(&error, "token search index read"))?;
            Ok(candidate.map(|candidate| (candidate, (read, parts))))
        })
        .boxed()
    }

    /// Point-reads each partition at `last_updated = ? AND id = ?` and is true
    /// at the first row with a version tag; a row without one is recorded as
    /// undecodable. It checks only that a tag is there, not that it is R1's.
    /// That is enough because the framework passes R1's `last_updated`
    /// (`search.rs:1481`), and a resource's `last_updated` strictly increases
    /// per version (ADR-aacruzgon-0016; `backend.rs:73`, `:106-107`), so a
    /// row there was written by R1's version and carries its tag, unless it
    /// was planted or is corrupt. Comparing the tag with R1's `version_id` would
    /// need #128's `ParamPlan::contains` to take it.
    async fn contains(
        &self,
        ctx: &ReadCtx<'_>,
        last_updated: DateTime<Utc>,
        id: &str,
    ) -> StorageResult<bool> {
        let limit = i32::try_from(ctx.batch_rows).expect("framework batch size fits CQL LIMIT");
        for partition in &self.partitions {
            let (cql, values) = partition.point_read(scope(ctx), last_updated, id, limit);
            let rows = ctx
                .session
                .rows(&cql, values, StatementKind::Read)
                .await
                .map_err(|error| map_driver_error(&error, "token search point read"))?;
            for row in &rows {
                let tag: Result<i32, _> = row.get_r_by_name("version_id");
                if tag.is_ok() {
                    return Ok(true);
                }
                ctx.undecodable
                    .skip(partition.table.name(), "unreadable version tag");
            }
        }
        Ok(false)
    }
}

/// `[tenant_id, resource_type]`, the start of every token partition key.
fn scope<'a>(ctx: &'a ReadCtx<'_>) -> [&'a str; 2] {
    [ctx.tenant.tenant_id().as_str(), ctx.resource_type]
}

/// What every partition read of one stream shares.
struct TokenRead<'a> {
    ctx: &'a ReadCtx<'a>,
    /// The page's keyset relation (`paging::keyset`); `None` on the first page.
    from: Option<(String, Vec<Value>)>,
    batch: i32,
}

/// A row's clustering key as stored, kept to resume after even when the
/// row itself cannot be decoded. `third` is `''` on T2, which has none.
#[derive(Debug, Clone)]
struct RawKey {
    last_updated: i64,
    id: String,
    third: String,
}

impl RawKey {
    fn decode(row: &Row, table: TokenTable) -> Result<Self, &'static str> {
        Ok(Self {
            last_updated: row
                .get_r_by_name("last_updated")
                .map_err(|_| "unreadable last_updated key")?,
            id: row.get_r_by_name("id").map_err(|_| "unreadable id key")?,
            third: match table.third() {
                Some(column) => row
                    .get_r_by_name(column)
                    .map_err(|_| "unreadable clustering key")?,
                None => String::new(),
            },
        })
    }
}

/// One decoded index row.
#[derive(Debug, Clone)]
struct TokenRow {
    last_updated: DateTime<Utc>,
    id: String,
    third: String,
    version_id: i32,
}

impl TokenRow {
    fn decode(row: &Row, key: RawKey) -> Result<Self, &'static str> {
        Ok(Self {
            last_updated: DateTime::from_timestamp_millis(key.last_updated)
                .ok_or("last_updated out of range")?,
            id: key.id,
            third: key.third,
            version_id: row
                .get_r_by_name("version_id")
                .map_err(|_| "unreadable version tag")?,
        })
    }
}

/// The read state of one partition.
struct PartitionRead<'a> {
    partition: &'a TokenPartition,
    /// Decoded rows not yet merged, in the table's order.
    rows: VecDeque<TokenRow>,
    /// The last row read, decoded or not.
    resume: Option<RawKey>,
    /// The last read was a full batch on a table with a third clustering
    /// column, so more rows of `resume`'s resource may follow: read them
    /// (`last_updated = ? AND id = ? AND <third> > ?`) before moving past it.
    within: bool,
    exhausted: bool,
}

impl PartitionRead<'_> {
    /// Reads until a decoded row is buffered or the partition ends.
    ///
    /// `(last_updated, id) < (?, ?)` skips every row of the resource it names
    /// (walkthrough 5.10), which is right for a page cursor but would drop
    /// the rest of a resource whose rows a full batch split. On T1 and T3 the
    /// rest is read first, by its third column, which is ascending.
    async fn fill(&mut self, read: &TokenRead<'_>) -> Result<(), DriverError> {
        while !self.exhausted && self.rows.is_empty() {
            let after = match (&self.resume, self.within, self.partition.table.third()) {
                (Some(key), true, Some(third)) => Some((
                    format!("last_updated = ? AND id = ? AND {third} > ?"),
                    vec![
                        Value::from(key.last_updated),
                        Value::from(key.id.as_str()),
                        Value::from(key.third.as_str()),
                    ],
                )),
                (Some(key), _, _) => Some((
                    "(last_updated, id) < (?, ?)".to_string(),
                    vec![Value::from(key.last_updated), Value::from(key.id.as_str())],
                )),
                (None, _, _) => read.from.clone(),
            };
            let (cql, values) = self.partition.statement(scope(read.ctx), after, read.batch);
            let rows = read
                .ctx
                .session
                .rows(&cql, values, StatementKind::Read)
                .await?;
            let full = rows.len() >= read.batch as usize;
            let table = self.partition.table;
            let last = rows
                .iter()
                .rev()
                .find_map(|row| RawKey::decode(row, table).ok());
            if let Some(last) = last {
                self.resume = Some(last);
            } else if full {
                // A full batch with no key to resume from: stop here rather
                // than read it again.
                self.exhausted = true;
            }
            if self.within {
                // The rest of one resource; past it, the main read resumes.
                self.within = full;
            } else if full {
                self.within = table.third().is_some();
            } else {
                self.exhausted = true;
            }
            for row in &rows {
                match RawKey::decode(row, table).and_then(|key| TokenRow::decode(row, key)) {
                    Ok(decoded) => self.rows.push_back(decoded),
                    Err(reason) => read.ctx.undecodable.skip(table.name(), reason),
                }
            }
        }
        Ok(())
    }
}

/// The next candidate across `parts`, in `(last_updated DESC, id DESC)`,
/// with every row of every partition at its `(last_updated, id)`.
async fn next_candidate(
    read: &TokenRead<'_>,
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
        while part
            .rows
            .front()
            .is_some_and(|row| row.last_updated == at && row.id == id)
        {
            let row = part.rows.pop_front().expect("front row matches");
            let found = FoundRow {
                key: part.partition.index_key(&row.third),
                last_updated: Some(at),
                version_id: row.version_id,
            };
            if !rows.contains(&found) {
                rows.push(found);
            }
            // The resource's next row may be in the next batch.
            part.fill(read).await?;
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
    use crate::backends::cassandra::search::planner::{self, Compiled, Driver};
    use crate::types::SearchValue;

    const LOINC: &str = "http://loinc.org";

    fn part(table: TokenTable, param: &str, system: &str, code: &str) -> TokenPartition {
        TokenPartition {
            table,
            param: param.to_string(),
            system: system.to_string(),
            code: code.to_string(),
        }
    }

    fn token(name: &str, values: &[&str]) -> SearchParameter {
        SearchParameter {
            name: name.to_string(),
            param_type: SearchParamType::Token,
            values: values.iter().map(|value| SearchValue::eq(*value)).collect(),
            ..Default::default()
        }
    }

    fn ctx() -> CompileCtx<'static> {
        CompileCtx {
            resource_type: "Observation",
            definition: None,
        }
    }

    // ── TokenForm::parse (the prototype's, `1a1e15ee1`) ────────────────

    #[test]
    fn a_value_with_no_pipe_is_a_bare_code() {
        assert_eq!(
            TokenForm::parse("8867-4"),
            TokenForm::Code {
                code: "8867-4".into()
            }
        );
    }

    #[test]
    fn system_and_code() {
        assert_eq!(
            TokenForm::parse("http://loinc.org|8867-4"),
            TokenForm::SystemCode {
                system: LOINC.into(),
                code: "8867-4".into()
            }
        );
    }

    #[test]
    fn a_leading_pipe_is_no_system() {
        assert_eq!(
            TokenForm::parse("|12345"),
            TokenForm::NoSystemCode {
                code: "12345".into()
            }
        );
    }

    #[test]
    fn a_trailing_pipe_is_system_only() {
        assert_eq!(
            TokenForm::parse("http://hospital.example/mrn|"),
            TokenForm::System {
                system: "http://hospital.example/mrn".into()
            }
        );
    }

    #[test]
    fn a_lone_pipe_is_no_system_and_an_empty_code() {
        assert_eq!(
            TokenForm::parse("|"),
            TokenForm::NoSystemCode { code: "".into() }
        );
    }

    #[test]
    fn only_the_first_pipe_splits() {
        assert_eq!(
            TokenForm::parse("sys|a|b"),
            TokenForm::SystemCode {
                system: "sys".into(),
                code: "a|b".into()
            }
        );
    }

    #[test]
    fn case_is_kept() {
        assert_eq!(
            TokenForm::parse("Female"),
            TokenForm::Code {
                code: "Female".into()
            }
        );
    }

    #[test]
    fn a_contact_point_or_boolean_pipe_parses_like_any_other() {
        // C4: accepted and matched by the general rules.
        assert_eq!(
            TokenForm::parse("phone|555-0100"),
            TokenForm::SystemCode {
                system: "phone".into(),
                code: "555-0100".into()
            }
        );
        assert_eq!(
            TokenForm::parse("|true"),
            TokenForm::NoSystemCode {
                code: "true".into()
            }
        );
    }

    // ── Escaping (search.html#escaping) ────────────────────────────────

    /// `\|` is a literal `|`, not the separator, and is unescaped. This
    /// replaces the prototype's `an_escaped_pipe_is_not_unescaped`.
    #[test]
    fn an_escaped_pipe_is_part_of_the_value() {
        assert_eq!(
            TokenForm::parse(r"a\|b"),
            TokenForm::Code { code: "a|b".into() }
        );
        assert_eq!(
            TokenForm::parse(r"sys|a\|b"),
            TokenForm::SystemCode {
                system: "sys".into(),
                code: "a|b".into()
            }
        );
        assert_eq!(
            TokenForm::parse(r"s\|x|c"),
            TokenForm::SystemCode {
                system: "s|x".into(),
                code: "c".into()
            }
        );
        assert_eq!(
            TokenForm::parse(r"\|c"),
            TokenForm::Code { code: "|c".into() }
        );
        assert_eq!(
            TokenForm::parse(r"s\||"),
            TokenForm::System {
                system: "s|".into()
            }
        );
    }

    #[test]
    fn an_escaped_dollar_is_unescaped() {
        assert_eq!(
            TokenForm::parse(r"a\$b"),
            TokenForm::Code { code: "a$b".into() }
        );
    }

    /// The shared parser already turned `\\` into `\` and `\,` into `,`: a
    /// backslash before anything but `|` or `$` stays as written.
    #[test]
    fn other_backslashes_stay_as_written() {
        for value in [r"a\b", r"a\,b", r"a\\b", "a\\"] {
            assert_eq!(
                TokenForm::parse(value),
                TokenForm::Code { code: value.into() },
                "{value:?}"
            );
        }
        assert_eq!(
            TokenForm::parse("sys|a\\"),
            TokenForm::SystemCode {
                system: "sys".into(),
                code: "a\\".into()
            }
        );
    }

    /// Known limitation (ADR-anastasiabryz-0013). The raw value goes through
    /// the shared parser first, as a query does. It turns `\\` into `\`, so a
    /// raw `\\|` or `\\$` reads as an escaped `|` or `$`. #escaping says raw
    /// `sys\\|code` is system `sys\` and code `code`, and raw `a\\$b` is the
    /// code `a\$b`. This pins today's answer until `split_unescaped_commas`
    /// keeps `\\` for the backend; the other four cases come out right.
    #[test]
    fn a_doubled_backslash_before_a_pipe_reads_as_an_escaped_pipe() {
        let parse = |raw: &str| {
            let values = crate::search::value_parser::split_unescaped_commas(raw);
            assert_eq!(values.len(), 1, "{raw:?}");
            TokenForm::parse(&values[0])
        };
        assert_eq!(
            parse(r"sys\\|code"),
            TokenForm::Code {
                code: "sys|code".into()
            }
        );
        assert_eq!(parse(r"a\\$b"), TokenForm::Code { code: "a$b".into() });
        assert_eq!(
            parse(r"a\\\|b"),
            TokenForm::Code {
                code: r"a\|b".into()
            }
        );
        assert_eq!(parse(r"x\\"), TokenForm::Code { code: r"x\".into() });
        assert_eq!(
            parse(r"s\|x|c"),
            TokenForm::SystemCode {
                system: "s|x".into(),
                code: "c".into()
            }
        );
        assert_eq!(parse(r"a\$b"), TokenForm::Code { code: "a$b".into() });
    }

    // ── partitions (the prototype's) ───────────────────────────────────

    #[test]
    fn a_bare_code_reads_one_code_partition() {
        assert_eq!(
            partitions("code", &TokenForm::parse("8867-4")),
            vec![part(TokenTable::Code, "code", "", "8867-4")]
        );
    }

    #[test]
    fn system_and_code_read_the_system_and_the_implicit_marker() {
        assert_eq!(
            partitions("code", &TokenForm::parse("http://loinc.org|8867-4")),
            vec![
                part(TokenTable::SystemCode, "code", LOINC, "8867-4"),
                part(
                    TokenTable::SystemCode,
                    "code",
                    IMPLICIT_TOKEN_SYSTEM,
                    "8867-4"
                ),
            ]
        );
    }

    #[test]
    fn no_system_reads_the_empty_system_and_the_implicit_marker() {
        assert_eq!(
            partitions("identifier", &TokenForm::parse("|12345")),
            vec![
                part(TokenTable::SystemCode, "identifier", "", "12345"),
                part(
                    TokenTable::SystemCode,
                    "identifier",
                    IMPLICIT_TOKEN_SYSTEM,
                    "12345"
                ),
            ]
        );
    }

    #[test]
    fn system_only_reads_that_system_and_never_the_marker() {
        assert_eq!(
            partitions(
                "gender",
                &TokenForm::parse("http://hl7.org/fhir/administrative-gender|")
            ),
            vec![part(
                TokenTable::System,
                "gender",
                "http://hl7.org/fhir/administrative-gender",
                ""
            )]
        );
    }

    #[test]
    fn naming_the_marker_itself_reads_it_once() {
        let value = format!("{IMPLICIT_TOKEN_SYSTEM}|female");
        assert_eq!(
            partitions("gender", &TokenForm::parse(&value)),
            vec![part(
                TokenTable::SystemCode,
                "gender",
                IMPLICIT_TOKEN_SYSTEM,
                "female"
            )]
        );
    }

    #[test]
    fn an_empty_code_reads_nothing() {
        for value in ["", "|", "sys|"] {
            let form = TokenForm::parse(value);
            let read = partitions("identifier", &form);
            match form {
                // `sys|` still reads its system: an Identifier with a system
                // and no value keeps that row (ADR-aacruzgon-0091).
                TokenForm::System { .. } => assert_eq!(read.len(), 1, "{value:?}"),
                _ => assert!(read.is_empty(), "{value:?}: {read:?}"),
            }
        }
    }

    #[test]
    fn long_parts_are_hashed_as_the_write_path_stores_them() {
        let long = "x".repeat(MAX_INDEX_TEXT_BYTES + 1);
        let read = partitions("code", &TokenForm::parse(&format!("{long}|{long}")));
        assert_eq!(read.len(), 2);
        assert!(read[0].system.starts_with(HASHED_TEXT_PREFIX));
        assert!(read[0].code.starts_with(HASHED_TEXT_PREFIX));
        assert_eq!(read[0].system, index_text(&long));
        assert_eq!(read[0].code, index_text(&long));
        // The marker is short and stays as it is.
        assert_eq!(read[1].system, IMPLICIT_TOKEN_SYSTEM);
        // The parameter code too (a stored SearchParameter's code can be
        // long), and a `sha256:`-prefixed value is hashed like a long one.
        let prefixed = format!("{HASHED_TEXT_PREFIX}abc");
        let read = partitions(&long, &TokenForm::parse(&prefixed));
        assert_eq!(read[0].param, index_text(&long));
        assert_eq!(read[0].code, index_text(&prefixed));
        assert_ne!(read[0].code, prefixed);
    }

    #[test]
    fn index_text_is_applied_once() {
        // A short value is stored as it is, so mapping it twice would still
        // pass; a long one shows the mapping ran exactly once.
        let long = "y".repeat(MAX_INDEX_TEXT_BYTES + 1);
        let read = partitions("code", &TokenForm::parse(&long));
        assert_eq!(read[0].code, index_text(&long));
        assert_ne!(read[0].code, index_text(&index_text(&long)));
    }

    #[test]
    fn table_names_match_the_schema() {
        assert_eq!(TokenTable::Code.name(), "token_code_index");
        assert_eq!(TokenTable::SystemCode.name(), "token_system_code_index");
        assert_eq!(TokenTable::System.name(), "token_system_index");
    }

    // ── compile and the plan ───────────────────────────────────────────

    #[test]
    fn compile_refuses_another_type_and_an_empty_value() {
        let mut date = token("date", &["2020"]);
        date.param_type = SearchParamType::Date;
        assert!(matches!(
            compile(&date, &ctx()),
            Err(crate::error::StorageError::Backend(
                crate::error::BackendError::UnsupportedCapability { .. }
            ))
        ));
        for empty in [
            token("code", &[]),
            token("code", &[""]),
            token("code", &["a", " "]),
        ] {
            assert!(
                matches!(
                    compile(&empty, &ctx()),
                    Err(crate::error::StorageError::Search(
                        SearchError::EmptyValue { .. }
                    ))
                ),
                "{:?}",
                empty.values
            );
        }
    }

    #[test]
    fn each_form_ranks_as_c5_says() {
        for (value, drive) in [
            ("female", Drive::Shared),
            ("http://loinc.org|8867-4", Drive::SystemCode),
            ("|12345", Drive::SystemCode),
            ("http://loinc.org|", Drive::SystemOnly),
        ] {
            let plan = compile(&token("code", &[value]), &ctx()).unwrap();
            assert_eq!(plan.drive(), drive, "{value}");
            assert_eq!(plan.param(), "code");
            assert_eq!(plan.order(), paging::Order::Default);
        }
    }

    /// A comma list of several forms ranks as its weakest form.
    #[test]
    fn a_mixed_list_ranks_as_its_weakest_form() {
        for (values, drive) in [
            (&["http://loinc.org|8867-4", "8310-5"][..], Drive::Shared),
            (&["8310-5", "|12345"][..], Drive::Shared),
            (
                &["http://loinc.org|", "http://loinc.org|8867-4"][..],
                Drive::SystemOnly,
            ),
            (&["female", "http://loinc.org|"][..], Drive::SystemOnly),
            (&["|1", "s|2"][..], Drive::SystemCode),
        ] {
            let plan = compile(&token("code", values), &ctx()).unwrap();
            assert_eq!(plan.drive(), drive, "{values:?}");
        }
    }

    /// coverage.md section 5's OR-across-forms row: three partitions in two
    /// tables; a repeated value is read once.
    #[test]
    fn a_comma_list_reads_every_values_partitions_once() {
        let plan = TokenPlan::new(
            "code",
            &[
                TokenForm::parse("http://loinc.org|8867-4"),
                TokenForm::parse("8310-5"),
                TokenForm::parse("8310-5"),
                TokenForm::parse("|8867-4"),
            ],
        );
        assert_eq!(
            plan.partitions,
            vec![
                part(TokenTable::SystemCode, "code", LOINC, "8867-4"),
                part(
                    TokenTable::SystemCode,
                    "code",
                    IMPLICIT_TOKEN_SYSTEM,
                    "8867-4"
                ),
                part(TokenTable::Code, "code", "", "8310-5"),
                part(TokenTable::SystemCode, "code", "", "8867-4"),
            ]
        );
    }

    /// The planner picks the token driver by its rank: `system|code` before
    /// `code` before `system|`, whatever the query order.
    #[test]
    fn the_planner_picks_the_most_specific_token() {
        let compiled = |values: &[(&str, &str)]| -> Vec<Compiled> {
            values
                .iter()
                .map(|(name, value)| Compiled {
                    plan: compile(&token(name, &[value]), &ctx()).unwrap(),
                    is_date: false,
                })
                .collect()
        };
        let query = compiled(&[
            ("category", "http://x|"),
            ("status", "final"),
            ("code", "http://loinc.org|8867-4"),
        ]);
        assert_eq!(planner::choose(&query, false, false), Driver::Plan(2));
        let query = compiled(&[("category", "http://x|"), ("status", "final")]);
        assert_eq!(planner::choose(&query, false, false), Driver::Plan(1));
    }

    /// The statements are walkthrough 5.2's T1 to T3 and 5.8's point reads.
    #[test]
    fn the_statements_are_the_walkthroughs() {
        let scope = ["t", "Observation"];
        let t1 = part(TokenTable::Code, "code", "", "c");
        let t2 = part(TokenTable::SystemCode, "code", "s", "c");
        let t3 = part(TokenTable::System, "code", "s", "");
        let where_ = "WHERE tenant_id = ? AND resource_type = ? AND param = ?";
        assert_eq!(
            t1.statement(scope, None, 7).0,
            format!(
                "SELECT last_updated, id, system, version_id FROM token_code_index \
                 {where_} AND code = ? LIMIT ?"
            )
        );
        let bound = Some(("(last_updated, id) < (?, ?)".to_string(), Vec::new()));
        assert_eq!(
            t2.statement(scope, bound, 7).0,
            format!(
                "SELECT last_updated, id, version_id FROM token_system_code_index \
                 {where_} AND system = ? AND code = ? AND (last_updated, id) < (?, ?) LIMIT ?"
            )
        );
        let (cql, values) = t3.statement(scope, None, 7);
        assert_eq!(
            cql,
            format!(
                "SELECT last_updated, id, code, version_id FROM token_system_index \
                 {where_} AND system = ? LIMIT ?"
            )
        );
        assert_eq!(values.len(), 5);
        let (cql, values) = t1.point_read(scope, Utc::now(), "o", 7);
        assert_eq!(
            cql,
            format!(
                "SELECT version_id FROM token_code_index {where_} AND code = ? \
                 AND last_updated = ? AND id = ? LIMIT ?"
            )
        );
        assert_eq!(values.len(), 7);
    }
}

/// The plan against the node at `HFS_TEST_CASSANDRA_URL` (skipped when
/// unset): resources written through `backend.create` under a fresh `test-`
/// tenant, and rows planted in CQL under a `test-planted-` one.
#[cfg(test)]
mod node_tests {
    use std::collections::BTreeSet;
    use std::time::Duration;

    use futures::TryStreamExt;
    use serde_json::{Value as Json, json};

    use super::*;
    use crate::backends::cassandra::repair::RepairContext;
    use crate::backends::cassandra::search::{CandidateBudget, Undecodable};
    use crate::backends::cassandra::test_support::{test_config, test_fhir_version};
    use crate::backends::cassandra::{CassandraBackend, CassandraConfig};
    use crate::core::{ResourceStorage, SearchProvider};
    use crate::tenant::{TenantContext, TenantId, TenantPermissions};
    use crate::types::{SearchQuery, SearchValue};

    const LOINC: &str = "http://loinc.org";
    const SNOMED: &str = "http://snomed.info/sct";
    const MRN: &str = "http://hospital.example/mrn";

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

    fn tenant(label: &str) -> TenantContext {
        TenantContext::new(
            TenantId::new(format!("{label}-{}", uuid::Uuid::new_v4().simple())),
            TenantPermissions::full_access(),
        )
    }

    fn token(name: &str, values: &[&str]) -> SearchParameter {
        SearchParameter {
            name: name.to_string(),
            param_type: SearchParamType::Token,
            values: values.iter().map(|value| SearchValue::eq(*value)).collect(),
            ..Default::default()
        }
    }

    fn plan(name: &str, values: &[&str]) -> Box<dyn ParamPlan> {
        compile(
            &token(name, values),
            &CompileCtx {
                resource_type: "Observation",
                definition: None,
            },
        )
        .expect("compile")
    }

    fn read_ctx<'a>(
        backend: &'a CassandraBackend,
        tenant: &'a TenantContext,
        resource_type: &'a str,
        budget: &'a CandidateBudget,
        undecodable: &'a Undecodable,
        batch_rows: usize,
    ) -> ReadCtx<'a> {
        ReadCtx {
            tenant,
            resource_type,
            session: &backend.session,
            budget,
            batch_rows,
            undecodable,
        }
    }

    async fn create(backend: &CassandraBackend, tenant: &TenantContext, resource: Json) -> String {
        let resource_type = resource["resourceType"].as_str().unwrap().to_string();
        backend
            .create(tenant, &resource_type, resource, test_fhir_version())
            .await
            .expect("create")
            .id()
            .to_string()
    }

    fn observation(codings: &[(Option<&str>, &str)]) -> Json {
        let coding: Vec<Json> = codings
            .iter()
            .map(|(system, code)| match system {
                Some(system) => json!({"system": system, "code": code}),
                None => json!({"code": code}),
            })
            .collect();
        json!({"resourceType": "Observation", "status": "final", "code": {"coding": coding}})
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

    /// Asserts the stream's order, `(last_updated DESC, id DESC)`, strictly,
    /// and that each candidate's rows all carry R1's tag; returns the ids.
    async fn checked_ids(
        backend: &CassandraBackend,
        ctx: &ReadCtx<'_>,
        candidates: &[Candidate],
    ) -> BTreeSet<String> {
        for pair in candidates.windows(2) {
            assert!(
                (pair[0].order.at, &pair[0].id) > (pair[1].order.at, &pair[1].id),
                "order: {pair:?}"
            );
        }
        for candidate in candidates {
            assert_eq!(candidate.order.table, None);
            let r1 = backend
                .read_resource_row(
                    ctx.tenant.tenant_id().as_str(),
                    ctx.resource_type,
                    &candidate.id,
                )
                .await
                .unwrap()
                .expect("R1");
            assert_eq!(candidate.order.at, r1.last_updated, "{}", candidate.id);
            assert!(!candidate.rows.is_empty());
            for row in &candidate.rows {
                assert_eq!(row.version_id, r1.version_id, "{}", candidate.id);
                assert_eq!(row.last_updated, Some(r1.last_updated));
            }
        }
        candidates.iter().map(|c| c.id.clone()).collect()
    }

    fn set(ids: &[&String]) -> BTreeSet<String> {
        ids.iter().map(|id| id.to_string()).collect()
    }

    /// Every form on a CodeableConcept and on a `code` element, through the
    /// plan's stream, each row's tag R1's.
    #[tokio::test]
    async fn every_form_reads_its_partitions() {
        let Some(backend) = backend().await else {
            return;
        };
        let tenant = tenant("test-token-forms");
        let loinc = create(&backend, &tenant, observation(&[(Some(LOINC), "8867-4")])).await;
        let bare = create(&backend, &tenant, observation(&[(None, "8867-4")])).await;
        let snomed = create(&backend, &tenant, observation(&[(Some(SNOMED), "8867-4")])).await;
        let other = create(&backend, &tenant, observation(&[(Some(LOINC), "8310-5")])).await;
        let mut amended = observation(&[(Some(LOINC), "1-1")]);
        amended["status"] = json!("amended");
        let amended = create(&backend, &tenant, amended).await;
        let budget = CandidateBudget::new(100);
        let undecodable = Undecodable::default();
        let ctx = read_ctx(&backend, &tenant, "Observation", &budget, &undecodable, 100);
        let first = Position::First(paging::Order::Default);
        let status_system_only = "http://hl7.org/fhir/observation-status|".to_string();

        for (name, values, expected) in [
            ("code", vec!["8867-4"], set(&[&loinc, &bare, &snomed])),
            ("code", vec!["http://loinc.org|8867-4"], set(&[&loinc])),
            ("code", vec!["|8867-4"], set(&[&bare])),
            (
                "code",
                vec!["http://loinc.org|"],
                set(&[&loinc, &other, &amended]),
            ),
            ("code", vec!["http://snomed.info/sct|"], set(&[&snomed])),
            ("code", vec!["http://loinc.org|8867"], set(&[])),
            ("code", vec!["8867-4X"], set(&[])),
            // A `code` element: the IMPLICIT partition answers `system|code`
            // and `|code`; `system|` never matches it (C3).
            (
                "status",
                vec!["final"],
                set(&[&loinc, &bare, &snomed, &other]),
            ),
            ("status", vec!["Final"], set(&[])),
            (
                "status",
                vec!["http://hl7.org/fhir/observation-status|final"],
                set(&[&loinc, &bare, &snomed, &other]),
            ),
            ("status", vec!["|amended"], set(&[&amended])),
            ("status", vec![status_system_only.as_str()], set(&[])),
            // A comma list over two forms, and over two tables.
            (
                "code",
                vec!["http://loinc.org|8310-5", "|8867-4"],
                set(&[&other, &bare]),
            ),
            (
                "code",
                vec!["http://snomed.info/sct|", "8310-5", "1-1"],
                set(&[&snomed, &other, &amended]),
            ),
            ("code", vec!["|", "8310-5"], set(&[&other])),
        ] {
            let compiled = plan(name, &values);
            let candidates = collect(compiled.as_ref(), &ctx, &first).await;
            assert_eq!(
                checked_ids(&backend, &ctx, &candidates).await,
                expected,
                "{name}={values:?}"
            );
            assert_eq!(
                candidates.len(),
                expected.len(),
                "{name}={values:?}: once each"
            );
        }
        assert_eq!(budget.used(), 0, "only the framework charges R1 reads");
        assert!(undecodable.0.lock().is_empty());
    }

    /// A code under two systems is one candidate carrying both rows, and
    /// stays one with a batch of one row, where its two `token_code_index`
    /// rows fall in two batches. `system|code` with the named system and
    /// IMPLICIT both matching gives one candidate with both partitions' rows.
    #[tokio::test]
    async fn a_code_under_two_systems_is_one_candidate_with_every_row() {
        let Some(backend) = backend().await else {
            return;
        };
        let tenant = tenant("test-planted-token-two-systems");
        let two = create(
            &backend,
            &tenant,
            observation(&[(Some(LOINC), "x-1"), (Some(SNOMED), "x-1"), (None, "x-1")]),
        )
        .await;
        let one = create(&backend, &tenant, observation(&[(Some(SNOMED), "x-1")])).await;
        let budget = CandidateBudget::new(100);
        let undecodable = Undecodable::default();
        let first = Position::First(paging::Order::Default);
        for batch_rows in [100, 1, 2] {
            let ctx = read_ctx(
                &backend,
                &tenant,
                "Observation",
                &budget,
                &undecodable,
                batch_rows,
            );
            let candidates = collect(plan("code", &["x-1"]).as_ref(), &ctx, &first).await;
            assert_eq!(
                candidates.iter().map(|c| &c.id).collect::<Vec<_>>(),
                [&one, &two],
                "batch {batch_rows}"
            );
            checked_ids(&backend, &ctx, &candidates).await;
            let systems: Vec<_> = candidates[1]
                .rows
                .iter()
                .map(|row| match &row.key {
                    IndexKey::TokenCode {
                        param,
                        code,
                        system,
                    } => {
                        assert_eq!((param.as_str(), code.as_str()), ("code", "x-1"));
                        system.as_str()
                    }
                    other => panic!("{other:?}"),
                })
                .collect();
            assert_eq!(systems, ["", LOINC, SNOMED], "batch {batch_rows}");
        }

        // `system|code` reads (code, SNOMED, x-1) and (code, IMPLICIT, x-1).
        // A planted IMPLICIT row of `two` at its own position is merged into
        // the same candidate.
        let r1 = backend
            .read_resource_row(tenant.tenant_id().as_str(), "Observation", &two)
            .await
            .unwrap()
            .unwrap();
        backend
            .session
            .execute(
                "INSERT INTO token_system_code_index (tenant_id, resource_type, param, system, \
                 code, last_updated, id, version_id) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                vec![
                    tenant.tenant_id().as_str().into(),
                    "Observation".into(),
                    "code".into(),
                    IMPLICIT_TOKEN_SYSTEM.into(),
                    "x-1".into(),
                    r1.last_updated.into(),
                    two.as_str().into(),
                    r1.version_id.into(),
                ],
                StatementKind::Write,
            )
            .await
            .unwrap();
        let ctx = read_ctx(&backend, &tenant, "Observation", &budget, &undecodable, 1);
        let candidates = collect(
            plan("code", &["http://snomed.info/sct|x-1"]).as_ref(),
            &ctx,
            &first,
        )
        .await;
        assert_eq!(candidates.len(), 2);
        assert_eq!(candidates[1].id, two);
        assert_eq!(
            candidates[1]
                .rows
                .iter()
                .map(|row| match &row.key {
                    IndexKey::TokenSystemCode { system, .. } => system.as_str(),
                    other => panic!("{other:?}"),
                })
                .collect::<Vec<_>>(),
            [SNOMED, IMPLICIT_TOKEN_SYSTEM]
        );
    }

    /// The stream is the same for every batch size, and resumes strictly
    /// after each candidate, on every form.
    #[tokio::test]
    async fn the_stream_pages_across_batches_and_resumes_after_each_candidate() {
        let Some(backend) = backend().await else {
            return;
        };
        let tenant = tenant("test-token-paging");
        for index in 0..7 {
            let mut codings = vec![(Some(LOINC), "p-1")];
            if index % 2 == 0 {
                codings.push((Some(SNOMED), "p-1"));
                codings.push((Some(LOINC), "p-2"));
            }
            create(&backend, &tenant, observation(&codings)).await;
        }
        let budget = CandidateBudget::new(100);
        let undecodable = Undecodable::default();
        let first = Position::First(paging::Order::Default);
        for values in [
            vec!["p-1"],
            vec!["http://loinc.org|p-1"],
            vec!["http://loinc.org|"],
            vec!["http://snomed.info/sct|p-1", "p-2"],
        ] {
            let compiled = plan("code", &values);
            let wide = read_ctx(&backend, &tenant, "Observation", &budget, &undecodable, 100);
            let all = collect(compiled.as_ref(), &wide, &first).await;
            checked_ids(&backend, &wide, &all).await;
            assert!(!all.is_empty(), "{values:?}");
            for batch_rows in [1, 2, 3] {
                let ctx = read_ctx(
                    &backend,
                    &tenant,
                    "Observation",
                    &budget,
                    &undecodable,
                    batch_rows,
                );
                assert_eq!(
                    collect(compiled.as_ref(), &ctx, &first).await,
                    all,
                    "{values:?}, batch {batch_rows}"
                );
                for (index, candidate) in all.iter().enumerate() {
                    let after = Position::After {
                        order: paging::Order::Default,
                        at: candidate.order.at,
                        id: candidate.id.clone(),
                        table: None,
                    };
                    assert_eq!(
                        collect(compiled.as_ref(), &ctx, &after).await,
                        all[index + 1..],
                        "{values:?}, batch {batch_rows}, after {index}"
                    );
                }
            }
        }
        assert!(undecodable.0.lock().is_empty());
    }

    /// A row with no tag, or a `last_updated` chrono can't hold, is skipped
    /// and recorded; the stream still advances past it with a batch of one,
    /// and `search` hands both to repair.
    #[tokio::test]
    async fn undecodable_rows_are_skipped_and_reported() {
        let Some(backend) = backend().await else {
            return;
        };
        let tenant = tenant("test-planted-token-bad");
        let tenant_id = tenant.tenant_id().as_str();
        let mut expected = Vec::new();
        for _ in 0..2 {
            expected.push(create(&backend, &tenant, observation(&[(Some(LOINC), "bad-1")])).await);
        }
        expected.reverse();
        let r1 = backend
            .read_resource_row(tenant_id, "Observation", &expected[1])
            .await
            .unwrap()
            .unwrap();
        let between = r1.last_updated.timestamp_millis();
        for (last_updated, id, version) in [
            (i64::MAX, "unreadable-time", Some(1_i32)),
            (between, "missing-tag", None),
        ] {
            backend
                .session
                .execute(
                    "INSERT INTO token_code_index (tenant_id, resource_type, param, code, \
                     last_updated, id, system, version_id) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                    vec![
                        tenant_id.into(),
                        "Observation".into(),
                        "code".into(),
                        "bad-1".into(),
                        last_updated.into(),
                        id.into(),
                        LOINC.into(),
                        version.into(),
                    ],
                    StatementKind::Write,
                )
                .await
                .unwrap();
        }
        let budget = CandidateBudget::new(100);
        let undecodable = Undecodable::default();
        let ctx = read_ctx(&backend, &tenant, "Observation", &budget, &undecodable, 1);
        let plan = plan("code", &["bad-1"]);
        let candidates = collect(
            plan.as_ref(),
            &ctx,
            &Position::First(paging::Order::Default),
        )
        .await;
        assert_eq!(
            candidates.iter().map(|c| c.id.clone()).collect::<Vec<_>>(),
            expected
        );
        // One guard: a second `lock()` inside the assert's message would
        // deadlock on a failure instead of reporting it.
        let recorded = undecodable.0.lock().clone();
        assert_eq!(recorded.len(), 2, "{recorded:?}");
        assert!(
            recorded
                .iter()
                .all(|(table, error)| *table == "token_code_index" && !error.contains("bad-1")),
            "{recorded:?}"
        );
        let before = backend.repair_stats();
        let mut repairs = RepairContext::new(tenant_id);
        undecodable.drain_into(&mut repairs);
        repairs.run(&backend).await;
        assert_eq!(backend.repair_stats().since(&before).undecodable_rows, 2);

        // A point read of the untagged row is not a match, and is recorded.
        let missing_at = DateTime::from_timestamp_millis(between).unwrap();
        assert!(
            !plan
                .contains(&ctx, missing_at, "missing-tag")
                .await
                .unwrap()
        );
        assert_eq!(undecodable.0.lock().len(), 1);

        let before = backend.repair_stats();
        let query = SearchQuery::new("Observation").with_parameter(token("code", &["bad-1"]));
        let page = backend.search(&tenant, &query).await.unwrap().resources;
        assert_eq!(
            page.items
                .iter()
                .map(|item| item.id().to_string())
                .collect::<Vec<_>>(),
            expected
        );
        assert_eq!(backend.repair_stats().since(&before).undecodable_rows, 2);
    }

    /// `contains`: the point reads at `resources.last_updated`, one per
    /// partition and value, ORed; another `last_updated` is no match.
    #[tokio::test]
    async fn contains_point_reads_each_partition() {
        let Some(backend) = backend().await else {
            return;
        };
        let tenant = tenant("test-token-contains");
        let loinc = create(&backend, &tenant, observation(&[(Some(LOINC), "c-1")])).await;
        let bare = create(&backend, &tenant, observation(&[(None, "c-2")])).await;
        let budget = CandidateBudget::new(100);
        let undecodable = Undecodable::default();
        let ctx = read_ctx(&backend, &tenant, "Observation", &budget, &undecodable, 100);
        let at = |id: &String| {
            let backend = &backend;
            let tenant = &tenant;
            let id = id.clone();
            async move {
                backend
                    .read_resource_row(tenant.tenant_id().as_str(), "Observation", &id)
                    .await
                    .unwrap()
                    .unwrap()
                    .last_updated
            }
        };
        let (loinc_at, bare_at) = (at(&loinc).await, at(&bare).await);
        for (name, values, id, at, expected) in [
            ("code", vec!["c-1"], &loinc, loinc_at, true),
            ("code", vec!["c-1"], &bare, bare_at, false),
            ("code", vec!["http://loinc.org|c-1"], &loinc, loinc_at, true),
            ("code", vec!["|c-1"], &loinc, loinc_at, false),
            ("code", vec!["|c-2"], &bare, bare_at, true),
            ("code", vec!["http://loinc.org|"], &loinc, loinc_at, true),
            ("code", vec!["http://loinc.org|"], &bare, bare_at, false),
            ("code", vec!["c-9", "|c-2"], &bare, bare_at, true),
            ("code", vec!["c-9", "c-8"], &bare, bare_at, false),
            (
                "status",
                vec!["http://wherever|final"],
                &bare,
                bare_at,
                true,
            ),
            ("status", vec!["final"], &loinc, loinc_at, true),
            ("status", vec!["amended"], &loinc, loinc_at, false),
            // Another last_updated: not the current version's row.
            ("code", vec!["c-1"], &loinc, bare_at, false),
        ] {
            let compiled = plan(name, &values);
            assert_eq!(
                compiled.contains(&ctx, at, id).await.unwrap(),
                expected,
                "{name}={values:?} on {id}"
            );
        }
        assert_eq!(budget.used(), 0);
    }

    /// ADR-aacruzgon-0091 on the read side: a Coding with a system and an
    /// empty code, and an Identifier with a system and no value, written
    /// through the storage API (REST would drop `"code": ""` first), are
    /// found by `system|` and by nothing else.
    #[tokio::test]
    async fn system_only_matches_a_system_with_no_code() {
        let Some(backend) = backend().await else {
            return;
        };
        let tenant = tenant("test-token-adr0091");
        let empty = create(&backend, &tenant, observation(&[(Some(LOINC), "")])).await;
        let coded = create(&backend, &tenant, observation(&[(Some(LOINC), "8480-6")])).await;
        let patient = create(
            &backend,
            &tenant,
            json!({"resourceType": "Patient", "identifier": [{"system": MRN}]}),
        )
        .await;
        let budget = CandidateBudget::new(100);
        let undecodable = Undecodable::default();
        let first = Position::First(paging::Order::Default);
        let ctx = read_ctx(&backend, &tenant, "Observation", &budget, &undecodable, 100);
        let found = collect(plan("code", &["http://loinc.org|"]).as_ref(), &ctx, &first).await;
        assert_eq!(
            checked_ids(&backend, &ctx, &found).await,
            set(&[&empty, &coded])
        );
        let rows: Vec<_> = found.iter().find(|c| c.id == empty).unwrap().rows.clone();
        assert!(matches!(
            &rows[..],
            [FoundRow { key: IndexKey::TokenSystem { code, .. }, .. }] if code.is_empty()
        ));
        // The empty code has no code row, so no other form finds it.
        for (values, expected) in [
            (vec!["http://loinc.org|8480-6"], set(&[&coded])),
            (vec!["8480-6"], set(&[&coded])),
            (vec!["|8480-6"], set(&[])),
        ] {
            let found = collect(plan("code", &values).as_ref(), &ctx, &first).await;
            assert_eq!(
                checked_ids(&backend, &ctx, &found).await,
                expected,
                "{values:?}"
            );
        }

        let patients = read_ctx(&backend, &tenant, "Patient", &budget, &undecodable, 100);
        let found = collect(
            plan("identifier", &["http://hospital.example/mrn|"]).as_ref(),
            &patients,
            &first,
        )
        .await;
        assert_eq!(
            checked_ids(&backend, &patients, &found).await,
            set(&[&patient])
        );
        // And through `search`.
        let query = SearchQuery::new("Patient")
            .with_parameter(token("identifier", &["http://hospital.example/mrn|"]));
        let page = backend.search(&tenant, &query).await.unwrap().resources;
        assert_eq!(
            page.items
                .iter()
                .map(|item| item.id().to_string())
                .collect::<Vec<_>>(),
            std::slice::from_ref(&patient)
        );
        for values in [&["|"][..], &["http://other.example|"][..]] {
            let query = SearchQuery::new("Patient").with_parameter(token("identifier", values));
            let page = backend.search(&tenant, &query).await.unwrap().resources;
            assert!(page.items.is_empty(), "{values:?}");
        }
    }

    /// Through `search` and `search_count`: a token driver checked by another
    /// token's `contains` (AND), a repeated parameter, a cursor page, and a
    /// long value found by its exact value.
    #[tokio::test]
    async fn search_and_count_serve_token_parameters() {
        let Some(backend) = backend().await else {
            return;
        };
        let tenant = tenant("test-token-search");
        let mut made = Vec::new();
        for index in 0..5 {
            let k = format!("k-{}", index % 2);
            let mut resource = observation(&[(Some(LOINC), "s-1"), (Some(SNOMED), k.as_str())]);
            if index == 4 {
                resource["status"] = json!("amended");
            }
            made.push(create(&backend, &tenant, resource).await);
        }
        let long = "v".repeat(3000);
        let long_patient = create(
            &backend,
            &tenant,
            json!({"resourceType": "Patient", "identifier": [{"system": MRN, "value": long}]}),
        )
        .await;
        let ids = |result: &crate::core::SearchResult| -> BTreeSet<String> {
            result
                .resources
                .items
                .iter()
                .map(|r| r.id().to_string())
                .collect()
        };
        let query = |params: Vec<SearchParameter>| {
            params
                .into_iter()
                .fold(SearchQuery::new("Observation"), SearchQuery::with_parameter)
        };

        // code=s-1 drives (system|code), status=final and code=k-0 are checks.
        let and = query(vec![
            token("status", &["final"]),
            token("code", &["http://loinc.org|s-1"]),
            token("code", &["k-0"]),
        ]);
        let expected = set(&[&made[0], &made[2]]);
        assert_eq!(ids(&backend.search(&tenant, &and).await.unwrap()), expected);
        assert_eq!(backend.search_count(&tenant, &and).await.unwrap(), 2);
        let both = query(vec![token("code", &["k-0"]), token("code", &["k-1"])]);
        assert!(ids(&backend.search(&tenant, &both).await.unwrap()).is_empty());

        // Pages of two, through the cursor, every resource once.
        let mut seen = Vec::new();
        let mut page_query = query(vec![token("code", &["s-1"])]).with_count(2);
        loop {
            let page = backend.search(&tenant, &page_query).await.unwrap();
            seen.extend(page.resources.items.iter().map(|r| r.id().to_string()));
            match page.resources.page_info.next_cursor.clone() {
                Some(cursor) => page_query.cursor = Some(cursor),
                None => break,
            }
        }
        let mut newest_first = made.clone();
        newest_first.reverse();
        assert_eq!(seen, newest_first);

        // A 3,000-byte Identifier.value, found by an exact search (ADR-aacruzgon-0079).
        let exact = SearchQuery::new("Patient")
            .with_parameter(token("identifier", &[&format!("{MRN}|{long}")]));
        let page = backend.search(&tenant, &exact).await.unwrap();
        assert_eq!(ids(&page), set(&[&long_patient]));
        let page = backend
            .search(
                &tenant,
                &SearchQuery::new("Patient").with_parameter(token("identifier", &[&long])),
            )
            .await
            .unwrap();
        assert_eq!(ids(&page), set(&[&long_patient]));
    }

    /// The merge collapses rows on `(last_updated, id)`, not on `id` alone. A
    /// stale v1 row of a resource, planted back at v1's `last_updated`, is
    /// its own candidate after the live v2 one, so the tag check drops it
    /// and repair gets its own key, and isn't folded into v2's candidate
    /// under v2's `last_updated` (ADR-anastasiabryz-0014).
    #[tokio::test]
    async fn a_stale_row_of_the_same_resource_is_its_own_candidate() {
        let Some(backend) = backend().await else {
            return;
        };
        let tenant = tenant("test-planted-token-stale-same-id");
        let tid = tenant.tenant_id().as_str().to_string();
        let v1 = backend
            .create(
                &tenant,
                "Observation",
                observation(&[(Some(LOINC), "n4-1")]),
                test_fhir_version(),
            )
            .await
            .unwrap();
        let id = v1.id().to_string();
        let r1v1 = backend
            .read_resource_row(&tid, "Observation", &id)
            .await
            .unwrap()
            .unwrap();
        tokio::time::sleep(Duration::from_millis(5)).await;
        let mut body = observation(&[(Some(LOINC), "n4-1")]);
        body["id"] = json!(id);
        body["status"] = json!("amended");
        backend.update(&tenant, &v1, body).await.unwrap();
        let r1v2 = backend
            .read_resource_row(&tid, "Observation", &id)
            .await
            .unwrap()
            .unwrap();
        assert!(r1v2.last_updated > r1v1.last_updated);
        backend
            .session
            .execute(
                "INSERT INTO token_code_index (tenant_id, resource_type, param, code, \
                 last_updated, id, system, version_id) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                vec![
                    tid.as_str().into(),
                    "Observation".into(),
                    "code".into(),
                    "n4-1".into(),
                    r1v1.last_updated.into(),
                    id.as_str().into(),
                    LOINC.into(),
                    r1v1.version_id.into(),
                ],
                StatementKind::Write,
            )
            .await
            .unwrap();
        let budget = CandidateBudget::new(100);
        let undecodable = Undecodable::default();
        let first = Position::First(paging::Order::Default);
        for batch_rows in [100, 1] {
            let ctx = read_ctx(
                &backend,
                &tenant,
                "Observation",
                &budget,
                &undecodable,
                batch_rows,
            );
            let candidates = collect(plan("code", &["n4-1"]).as_ref(), &ctx, &first).await;
            assert_eq!(
                candidates
                    .iter()
                    .map(|c| (c.order.at, c.id.clone()))
                    .collect::<Vec<_>>(),
                [
                    (r1v2.last_updated, id.clone()),
                    (r1v1.last_updated, id.clone())
                ],
                "batch {batch_rows}: one candidate per (last_updated, id)"
            );
            for (candidate, tag) in candidates.iter().zip([r1v2.version_id, r1v1.version_id]) {
                assert!(!candidate.rows.is_empty(), "{candidate:?}");
                for row in &candidate.rows {
                    assert_eq!(row.last_updated, Some(candidate.order.at), "{candidate:?}");
                    assert_eq!(row.version_id, tag, "{candidate:?}");
                }
            }
        }
    }

    /// Through `search` and `search_count`: a stale `token_code_index` row
    /// for v1's code, planted at v1's `last_updated` and tagged v1, is read
    /// by the plan but dropped by the engine's tag check, since R1 is v2. The
    /// stream test above checks the candidates, not what `search` returns.
    #[tokio::test]
    async fn a_stale_token_row_is_hidden_by_the_tag_check() {
        let Some(backend) = backend().await else {
            return;
        };
        let tenant = tenant("test-planted-token-stale-tag");
        let tid = tenant.tenant_id().as_str().to_string();
        let v1 = backend
            .create(
                &tenant,
                "Observation",
                observation(&[(Some(LOINC), "t1-old")]),
                test_fhir_version(),
            )
            .await
            .unwrap();
        let id = v1.id().to_string();
        let r1v1 = backend
            .read_resource_row(&tid, "Observation", &id)
            .await
            .unwrap()
            .unwrap();
        tokio::time::sleep(Duration::from_millis(5)).await;
        let mut body = observation(&[(Some(LOINC), "t1-new")]);
        body["id"] = json!(id);
        backend.update(&tenant, &v1, body).await.unwrap();
        let r1v2 = backend
            .read_resource_row(&tid, "Observation", &id)
            .await
            .unwrap()
            .unwrap();
        assert!(r1v2.version_id > r1v1.version_id);
        backend
            .session
            .execute(
                "INSERT INTO token_code_index (tenant_id, resource_type, param, code, \
                 last_updated, id, system, version_id) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                vec![
                    tid.as_str().into(),
                    "Observation".into(),
                    "code".into(),
                    "t1-old".into(),
                    r1v1.last_updated.into(),
                    id.as_str().into(),
                    LOINC.into(),
                    r1v1.version_id.into(),
                ],
                StatementKind::Write,
            )
            .await
            .unwrap();

        // The plan does read the planted row, so the check below is the
        // engine's.
        let budget = CandidateBudget::new(100);
        let undecodable = Undecodable::default();
        let ctx = read_ctx(&backend, &tenant, "Observation", &budget, &undecodable, 100);
        let first = Position::First(paging::Order::Default);
        let candidates = collect(plan("code", &["t1-old"]).as_ref(), &ctx, &first).await;
        assert_eq!(
            candidates
                .iter()
                .map(|c| (c.order.at, c.id.clone()))
                .collect::<Vec<_>>(),
            [(r1v1.last_updated, id.clone())]
        );

        let query =
            |code: &str| SearchQuery::new("Observation").with_parameter(token("code", &[code]));
        let old = query("t1-old");
        assert!(
            backend
                .search(&tenant, &old)
                .await
                .unwrap()
                .resources
                .items
                .is_empty()
        );
        assert_eq!(backend.search_count(&tenant, &old).await.unwrap(), 0);
        let new = query("t1-new");
        let found: Vec<String> = backend
            .search(&tenant, &new)
            .await
            .unwrap()
            .resources
            .items
            .iter()
            .map(|r| r.id().to_string())
            .collect();
        assert_eq!(found, [id]);
        assert_eq!(backend.search_count(&tenant, &new).await.unwrap(), 1);
    }
}
