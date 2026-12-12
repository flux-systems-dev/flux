//! Strict SQL-subset visibility filter parser & evaluator for `WorkflowExecutionInfo`
//! (`ListWorkflowExecutions` / `CountWorkflowExecutions`).
//!
//! Never silently treats unknown operators, syntax errors, or unmatched custom search attributes
//! as `true` (`claude 7.8`).
#![allow(clippy::result_large_err)]

use crate::temporal_proto::*;
use jiff::fmt::strtime;
use jiff::tz::TimeZone;
use jiff::Timestamp;
use tonic::Status;

#[derive(Clone, Debug)]
enum Expr {
    And(Vec<Expr>),
    Or(Vec<Expr>),
    Not(Box<Expr>),
    Pred(Predicate),
}

/// One key of an `ORDER BY` clause.
#[derive(Clone, Debug)]
struct OrderKey {
    field: String,
    descending: bool,
}

#[derive(Clone, Debug)]
enum CmpOp {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    StartsWith,
}

impl CmpOp {
    fn symbol(&self) -> &'static str {
        match self {
            Self::Eq => "=",
            Self::Ne => "!=",
            Self::Lt => "<",
            Self::Le => "<=",
            Self::Gt => ">",
            Self::Ge => ">=",
            Self::StartsWith => "STARTS_WITH",
        }
    }
}

#[derive(Clone, Debug)]
enum Predicate {
    Compare {
        field: String,
        op: CmpOp,
        value: SqlLiteral,
    },
    InList {
        field: String,
        negated: bool,
        values: Vec<SqlLiteral>,
    },
    Between {
        field: String,
        negated: bool,
        low: SqlLiteral,
        high: SqlLiteral,
    },
    IsNull {
        field: String,
        negated: bool,
    },
}

#[derive(Clone, Debug)]
enum SqlLiteral {
    Str(String),
    /// An unquoted word. Only an `ExecutionStatus` name may be written this way.
    Bare(String),
    Int(i64),
    Float(f64),
    Bool(bool),
}

impl SqlLiteral {
    fn as_str_cow(&self) -> String {
        match self {
            Self::Str(s) | Self::Bare(s) => s.clone(),
            Self::Int(n) => n.to_string(),
            Self::Float(f) => f.to_string(),
            Self::Bool(b) => b.to_string(),
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
enum Tok {
    Ident(String),
    Str(String),
    Num(String),
    LParen,
    RParen,
    Comma,
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}

fn tokenize_sql_spanned(input: &str) -> Result<Vec<(Tok, usize)>, Status> {
    if input.contains('\0') {
        return Err(malformed(
            "NUL byte is not allowed in visibility query",
        ));
    }
    let bytes = input.as_bytes();
    let mut i = 0usize;
    let mut out = Vec::new();
    while i < bytes.len() {
        let b = bytes[i];
        if b.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        let tok_start = i;
        match b {
            b'(' => {
                out.push((Tok::LParen, tok_start));
                i += 1;
            }
            b')' => {
                out.push((Tok::RParen, tok_start));
                i += 1;
            }
            b',' => {
                out.push((Tok::Comma, tok_start));
                i += 1;
            }
            b'=' => {
                out.push((Tok::Eq, tok_start));
                i += 1;
            }
            b'!' if i + 1 < bytes.len() && bytes[i + 1] == b'=' => {
                out.push((Tok::Ne, tok_start));
                i += 2;
            }
            b'<' if i + 1 < bytes.len() && bytes[i + 1] == b'>' => {
                out.push((Tok::Ne, tok_start));
                i += 2;
            }
            b'<' if i + 1 < bytes.len() && bytes[i + 1] == b'=' => {
                out.push((Tok::Le, tok_start));
                i += 2;
            }
            b'<' => {
                out.push((Tok::Lt, tok_start));
                i += 1;
            }
            b'>' if i + 1 < bytes.len() && bytes[i + 1] == b'=' => {
                out.push((Tok::Ge, tok_start));
                i += 2;
            }
            b'>' => {
                out.push((Tok::Gt, tok_start));
                i += 1;
            }
            b'\'' | b'"' => {
                let quote = b;
                i += 1;
                let mut s = String::new();
                let mut closed = false;
                while i < bytes.len() {
                    let ch_b = bytes[i];
                    if ch_b == b'\\' {
                        if i + 1 >= bytes.len() {
                            return Err(malformed(
                                "unterminated escape sequence in visibility query",
                            ));
                        }
                        i += 1;
                        let rest = &input[i..];
                        let Some(esc_ch) = rest.chars().next() else {
                            return Err(malformed(
                                "unterminated escape sequence in visibility query",
                            ));
                        };
                        match esc_ch {
                            'n' => s.push('\n'),
                            'r' => s.push('\r'),
                            't' => s.push('\t'),
                            other => s.push(other),
                        }
                        i += esc_ch.len_utf8();
                        continue;
                    }
                    if ch_b == quote {
                        if i + 1 < bytes.len() && bytes[i + 1] == quote {
                            s.push(quote as char);
                            i += 2;
                            continue;
                        }
                        i += 1;
                        closed = true;
                        break;
                    }
                    let rest = &input[i..];
                    let Some(ch) = rest.chars().next() else {
                        break;
                    };
                    s.push(ch);
                    i += ch.len_utf8();
                }
                if !closed {
                    return Err(malformed(
                        "unterminated string literal in visibility query",
                    ));
                }
                out.push((Tok::Str(s), tok_start));
            }
            b'`' => {
                i += 1;
                let start = i;
                while i < bytes.len() && bytes[i] != b'`' {
                    i += 1;
                }
                if i >= bytes.len() {
                    return Err(malformed(
                        "unterminated backtick identifier in visibility query",
                    ));
                }
                let ident = input[start..i].trim().to_string();
                if ident.is_empty() {
                    return Err(malformed(
                        "empty identifier in visibility query",
                    ));
                }
                out.push((Tok::Ident(ident), tok_start));
                i += 1;
            }
            b'-' | b'+' | b'0'..=b'9' => {
                let start = i;
                if b == b'-' || b == b'+' {
                    i += 1;
                    if i >= bytes.len() || !bytes[i].is_ascii_digit() {
                        return Err(malformed(
                            "unexpected sign in visibility query",
                        ));
                    }
                }
                while i < bytes.len()
                    && (bytes[i].is_ascii_digit() || bytes[i] == b'.')
                {
                    i += 1;
                }
                out.push((Tok::Num(input[start..i].to_string()), tok_start));
            }
            _ if b.is_ascii_alphabetic() || b == b'_' => {
                let start = i;
                while i < bytes.len()
                    && (bytes[i].is_ascii_alphanumeric()
                        || matches!(bytes[i], b'_' | b'.' | b'-' | b':'))
                {
                    i += 1;
                }
                out.push((Tok::Ident(input[start..i].to_string()), tok_start));
            }
            _ => {
                return Err(malformed(format!(
                    "unexpected character '{}' in visibility query",
                    input[i..].chars().next().unwrap_or('?')
                )));
            }
        }
        if out.len() > MAX_VIS_QUERY_TOKENS {
            return Err(malformed(
                "visibility query exceeds maximum token limit (2048)",
            ));
        }
    }
    Ok(out)
}

fn tokenize_sql(input: &str) -> Result<Vec<Tok>, Status> {
    tokenize_sql_spanned(input).map(|v| v.into_iter().map(|(tok, _)| tok).collect())
}

const MAX_VIS_QUERY_TOKENS: usize = 2048;
const MAX_VIS_QUERY_DEPTH: usize = 32;
const MAX_VIS_IN_ITEMS: usize = 256;

struct Parser {
    toks: Vec<Tok>,
    pos: usize,
    depth: usize,
}

impl Parser {
    fn peek(&self) -> Option<&Tok> {
        self.toks.get(self.pos)
    }

    fn peek_kw(&self, kw: &str) -> bool {
        matches!(self.peek(), Some(Tok::Ident(s)) if s.eq_ignore_ascii_case(kw))
    }

    fn eat_kw(&mut self, kw: &str) -> bool {
        if self.peek_kw(kw) {
            self.pos += 1;
            true
        } else {
            false
        }
    }

    fn parse_query(&mut self) -> Result<(Option<Expr>, Vec<OrderKey>), Status> {
        if self.toks.is_empty() {
            return Ok((None, Vec::new()));
        }
        let expr = if self.peek_kw("ORDER") {
            None
        } else {
            Some(self.parse_or()?)
        };
        let mut order = Vec::new();
        if self.eat_kw("ORDER") {
            if !self.eat_kw("BY") {
                return Err(malformed("expected BY after ORDER"));
            }
            loop {
                let field = self.parse_ident()?;
                let descending = self.eat_kw("DESC");
                if !descending {
                    self.eat_kw("ASC");
                }
                order.push(OrderKey { field, descending });
                if !matches!(self.peek(), Some(Tok::Comma)) {
                    break;
                }
                self.pos += 1;
            }
        }
        if self.peek_kw("LIMIT") {
            return Err(not_supported("'LIMIT' clause"));
        }
        if self.peek_kw("GROUP") {
            return Err(not_supported("'GROUP BY' clause"));
        }
        if self.pos < self.toks.len() {
            return Err(malformed(
                "unexpected trailing tokens in visibility query",
            ));
        }
        Ok((expr, order))
    }

    fn parse_or(&mut self) -> Result<Expr, Status> {
        let first = self.parse_and()?;
        let mut items = vec![first];
        while self.eat_kw("OR") {
            items.push(self.parse_and()?);
        }
        if items.len() == 1 {
            Ok(items.pop().unwrap())
        } else {
            Ok(Expr::Or(items))
        }
    }

    fn parse_and(&mut self) -> Result<Expr, Status> {
        let first = self.parse_not()?;
        let mut items = vec![first];
        while self.eat_kw("AND") {
            items.push(self.parse_not()?);
        }
        if items.len() == 1 {
            Ok(items.pop().unwrap())
        } else {
            Ok(Expr::And(items))
        }
    }

    fn parse_not(&mut self) -> Result<Expr, Status> {
        if self.eat_kw("NOT") {
            if self.depth >= MAX_VIS_QUERY_DEPTH {
                return Err(malformed(
                    "visibility query exceeds maximum expression nesting depth (32)",
                ));
            }
            self.depth += 1;
            let inner = self.parse_not();
            self.depth -= 1;
            Ok(Expr::Not(Box::new(inner?)))
        } else {
            self.parse_primary()
        }
    }

    fn parse_primary(&mut self) -> Result<Expr, Status> {
        if matches!(self.peek(), Some(Tok::LParen)) {
            if self.depth >= MAX_VIS_QUERY_DEPTH {
                return Err(malformed(
                    "visibility query exceeds maximum parenthesis nesting depth (32)",
                ));
            }
            self.pos += 1;
            self.depth += 1;
            let inner_res = self.parse_or();
            self.depth -= 1;
            let inner = inner_res?;
            if !matches!(self.peek(), Some(Tok::RParen)) {
                return Err(malformed(
                    "missing closing ')' in visibility query",
                ));
            }
            self.pos += 1;
            return Ok(inner);
        }
        let field = self.parse_ident()?;
        if self.eat_kw("IS") {
            let negated = self.eat_kw("NOT");
            if !self.eat_kw("NULL") {
                return Err(malformed("expected NULL after IS [NOT]"));
            }
            return Ok(Expr::Pred(Predicate::IsNull { field, negated }));
        }
        let not_prefix = self.eat_kw("NOT");
        if self.eat_kw("IN") {
            if !matches!(self.peek(), Some(Tok::LParen)) {
                return Err(malformed("expected '(' after IN"));
            }
            self.pos += 1;
            let mut values = Vec::new();
            if !matches!(self.peek(), Some(Tok::RParen)) {
                loop {
                    if values.len() >= MAX_VIS_IN_ITEMS {
                        return Err(malformed(
                            "IN (...) list exceeds maximum item count (256)",
                        ));
                    }
                    values.push(self.parse_literal()?);
                    if matches!(self.peek(), Some(Tok::Comma)) {
                        self.pos += 1;
                    } else {
                        break;
                    }
                }
            }
            if !matches!(self.peek(), Some(Tok::RParen)) {
                return Err(malformed("expected ')' after IN list"));
            }
            self.pos += 1;
            return Ok(Expr::Pred(Predicate::InList {
                field,
                negated: not_prefix,
                values,
            }));
        }
        if self.eat_kw("BETWEEN") {
            let low = self.parse_literal()?;
            if !self.eat_kw("AND") {
                return Err(malformed("expected AND in BETWEEN clause"));
            }
            let high = self.parse_literal()?;
            return Ok(Expr::Pred(Predicate::Between {
                field,
                negated: not_prefix,
                low,
                high,
            }));
        }
        if not_prefix {
            return Err(malformed(
                "expected IN or BETWEEN after NOT on field",
            ));
        }
        if self.eat_kw("STARTS_WITH") {
            let value = self.parse_literal()?;
            return Ok(Expr::Pred(Predicate::Compare {
                field,
                op: CmpOp::StartsWith,
                value,
            }));
        }
        if self.peek_kw("LIKE") {
            return Err(operator_not_supported("LIKE", &field));
        }
        let op = match self.peek() {
            Some(Tok::Eq) => CmpOp::Eq,
            Some(Tok::Ne) => CmpOp::Ne,
            Some(Tok::Lt) => CmpOp::Lt,
            Some(Tok::Le) => CmpOp::Le,
            Some(Tok::Gt) => CmpOp::Gt,
            Some(Tok::Ge) => CmpOp::Ge,
            _ => {
                return Err(malformed(format!(
                    "expected comparison operator after field '{field}'"
                )));
            }
        };
        self.pos += 1;
        let value = self.parse_literal()?;
        Ok(Expr::Pred(Predicate::Compare { field, op, value }))
    }

    fn parse_ident(&mut self) -> Result<String, Status> {
        match self.peek().cloned() {
            Some(Tok::Ident(s)) => {
                self.pos += 1;
                Ok(s)
            }
            _ => Err(malformed(
                "expected field identifier in visibility query",
            )),
        }
    }

    fn parse_literal(&mut self) -> Result<SqlLiteral, Status> {
        match self.peek().cloned() {
            Some(Tok::Str(s)) => {
                self.pos += 1;
                Ok(SqlLiteral::Str(s))
            }
            Some(Tok::Num(n)) => {
                self.pos += 1;
                if n.contains('.') {
                    match n.parse::<f64>() {
                        Ok(fv) if fv.is_finite() => Ok(SqlLiteral::Float(fv)),
                        _ => Err(malformed(format!(
                            "invalid floating-point literal '{n}'"
                        ))),
                    }
                } else {
                    n.parse::<i64>().map(SqlLiteral::Int).map_err(|_| {
                        malformed(format!(
                            "integer literal out of range '{n}'"
                        ))
                    })
                }
            }
            Some(Tok::Ident(id)) if id.eq_ignore_ascii_case("true") => {
                self.pos += 1;
                Ok(SqlLiteral::Bool(true))
            }
            Some(Tok::Ident(id)) if id.eq_ignore_ascii_case("false") => {
                self.pos += 1;
                Ok(SqlLiteral::Bool(false))
            }
            Some(Tok::Ident(id)) => {
                self.pos += 1;
                Ok(SqlLiteral::Bare(id))
            }
            _ => Err(malformed(
                "expected literal value in visibility query",
            )),
        }
    }
}

// ============================================================================
// Search-attribute schema and static type check
// ============================================================================

fn malformed(detail: impl std::fmt::Display) -> Status {
    Status::invalid_argument(format!("invalid query: malformed SQL query: {detail}"))
}

fn not_supported(detail: impl std::fmt::Display) -> Status {
    Status::invalid_argument(format!("invalid query: operation is not supported: {detail}"))
}

fn invalid_expression(detail: impl std::fmt::Display) -> Status {
    Status::invalid_argument(format!("invalid query: invalid expression: {detail}"))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum AttrType {
    Keyword,
    KeywordList,
    Int,
    Bool,
    Datetime,
}

impl AttrType {
    /// `temporal.api.enums.v1.IndexedValueType`.
    fn indexed_value_type(self) -> i32 {
        match self {
            Self::Keyword => 2,
            Self::Int => 3,
            Self::Bool => 5,
            Self::Datetime => 6,
            Self::KeywordList => 7,
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::Keyword => "Keyword",
            Self::KeywordList => "KeywordList",
            Self::Int => "Int",
            Self::Bool => "Bool",
            Self::Datetime => "Datetime",
        }
    }
}

/// Temporal's system and predefined search attributes (`common/searchattribute/sadefs`).
const SYSTEM_ATTRIBUTES: &[(&str, AttrType)] = &[
    ("WorkflowId", AttrType::Keyword),
    ("RunId", AttrType::Keyword),
    ("WorkflowType", AttrType::Keyword),
    ("StartTime", AttrType::Datetime),
    ("ExecutionTime", AttrType::Datetime),
    ("CloseTime", AttrType::Datetime),
    ("ExecutionStatus", AttrType::Keyword),
    ("TaskQueue", AttrType::Keyword),
    ("HistoryLength", AttrType::Int),
    ("ExecutionDuration", AttrType::Int),
    ("StateTransitionCount", AttrType::Int),
    ("HistorySizeBytes", AttrType::Int),
    ("ParentWorkflowId", AttrType::Keyword),
    ("ParentRunId", AttrType::Keyword),
    ("RootWorkflowId", AttrType::Keyword),
    ("RootRunId", AttrType::Keyword),
    ("TemporalChangeVersion", AttrType::KeywordList),
    ("BinaryChecksums", AttrType::KeywordList),
    ("BuildIds", AttrType::KeywordList),
    ("BatcherNamespace", AttrType::Keyword),
    ("BatcherUser", AttrType::Keyword),
    ("TemporalScheduledStartTime", AttrType::Datetime),
    ("TemporalScheduledById", AttrType::Keyword),
    ("TemporalSchedulePaused", AttrType::Bool),
    ("TemporalNamespaceDivision", AttrType::Keyword),
    ("TemporalPauseInfo", AttrType::KeywordList),
    ("TemporalReportedProblems", AttrType::KeywordList),
    ("TemporalWorkerDeploymentVersion", AttrType::Keyword),
    ("TemporalWorkflowVersioningBehavior", AttrType::Keyword),
    ("TemporalWorkerDeployment", AttrType::Keyword),
    ("TemporalUsedWorkerDeploymentVersions", AttrType::KeywordList),
    ("TemporalExternalPayloadCount", AttrType::Int),
    ("TemporalExternalPayloadSizeBytes", AttrType::Int),
];

/// The canonical name and type of a system attribute. Names match without regard to case, as
/// the evaluator reads them. A name that is not a system attribute is a custom one, and custom
/// attributes carry no declared type: a workflow may set any.
fn system_attribute(field: &str) -> Option<(&'static str, AttrType)> {
    SYSTEM_ATTRIBUTES
        .iter()
        .find(|(name, _)| name.eq_ignore_ascii_case(field))
        .copied()
}

/// Standard Temporal default custom search attributes pre-registered out of the box,
/// plus Flux-specific builtin visibility columns.
pub const DEFAULT_CUSTOM_SEARCH_ATTRIBUTES: &[&str] = &[
    "CustomKeywordField",
    "CustomStringField",
    "CustomTextField",
    "CustomIntField",
    "CustomDoubleField",
    "CustomBoolField",
    "CustomDatetimeField",
];

const FLUX_EXTRA_BUILTIN_ATTRIBUTES: &[&str] = &[
    "Status",
    "StepCount",
    "DurationMs",
    "Residency",
    "ShardId",
    "BranchId",
    "ParentNamespace",
];

/// Returns `true` if `field` is a Temporal system search attribute, one of Temporal's standard
/// pre-registered `Custom*Field` attributes, or a Flux builtin visibility column.
#[inline]
pub(crate) fn is_builtin_or_default_search_attribute(field: &str) -> bool {
    system_attribute(field).is_some()
        || DEFAULT_CUSTOM_SEARCH_ATTRIBUTES
            .iter()
            .any(|n| n.eq_ignore_ascii_case(field))
        || FLUX_EXTRA_BUILTIN_ATTRIBUTES
            .iter()
            .any(|n| n.eq_ignore_ascii_case(field))
}

/// Collects every non-system, non-default custom search attribute referenced in `raw_query`
/// (both `WHERE` predicates and `ORDER BY` clauses) after validating SQL syntax.
pub(crate) fn collect_custom_visibility_query_fields(raw_query: &str) -> Result<Vec<String>, Status> {
    let Some(compiled) = compile_visibility_query(raw_query)? else {
        return Ok(Vec::new());
    };
    let mut raw_fields = Vec::new();
    if let Some(ref expr) = compiled.filter {
        collect_fields(expr, &mut raw_fields);
    }
    raw_fields.extend(compiled.order.iter().map(|k| k.field.as_str()));
    let mut out = Vec::new();
    for f in raw_fields {
        if !is_builtin_or_default_search_attribute(f) && !out.iter().any(|x: &String| x == f) {
            out.push(f.to_string());
        }
    }
    Ok(out)
}

/// Every system attribute with its `IndexedValueType`, for the RPCs that report the schema.
pub(crate) fn system_search_attributes() -> impl Iterator<Item = (String, i32)> {
    SYSTEM_ATTRIBUTES
        .iter()
        .map(|(name, ty)| (name.to_string(), ty.indexed_value_type()))
}

/// System attributes whose value is kept on the execution and can therefore order a result.
const SORTABLE_SYSTEM_ATTRIBUTES: &[&str] = &[
    "WorkflowId",
    "RunId",
    "WorkflowType",
    "TaskQueue",
    "ExecutionStatus",
    "StartTime",
    "CloseTime",
    "ExecutionTime",
    "HistoryLength",
    "HistorySizeBytes",
    "StateTransitionCount",
    "ParentWorkflowId",
    "ParentRunId",
    "TemporalSchedulePaused",
];

/// An ordering is accepted only if it will be applied: ordering by an attribute whose value
/// is not kept would return the default order under a clause that asked for another.
fn check_order(order: &[OrderKey]) -> Result<(), Status> {
    for key in order {
        let Some((name, _)) = system_attribute(&key.field) else {
            continue;
        };
        if !SORTABLE_SYSTEM_ATTRIBUTES.contains(&name) {
            return Err(not_supported(format!(
                "'ORDER BY' clause on search attribute {name}"
            )));
        }
    }
    Ok(())
}

fn operator_not_supported(operator: &str, field: &str) -> Status {
    match system_attribute(field) {
        Some((name, ty)) => not_supported(format!(
            "operator '{operator}' not supported for {} type search attribute '{name}'",
            ty.name()
        )),
        None => not_supported(format!(
            "operator '{operator}' not supported for search attribute '{field}'"
        )),
    }
}

/// How Go prints the offending value and its type in Temporal's message.
fn value_type_error(name: &str, ty: AttrType, lit: &SqlLiteral) -> Status {
    let (shown, go_type) = match lit {
        SqlLiteral::Str(s) | SqlLiteral::Bare(s) => (format!("{s:?}"), "string"),
        SqlLiteral::Int(n) => (n.to_string(), "int64"),
        SqlLiteral::Float(f) => (f.to_string(), "float64"),
        SqlLiteral::Bool(b) => (b.to_string(), "bool"),
    };
    invalid_expression(format!(
        "invalid value type for search attribute {name} of type {}: {shown} (type: {go_type})",
        ty.name()
    ))
}

fn check_literal(field: &str, lit: &SqlLiteral) -> Result<(), Status> {
    let attribute = system_attribute(field);
    if let SqlLiteral::Bare(word) = lit {
        let is_status_name = attribute.is_some_and(|(name, _)| name == "ExecutionStatus")
            && parse_status_filter_strict(word).is_ok();
        if !is_status_name {
            return Err(not_supported(format!(
                "column name on the right side of comparison expression (did you forget to quote {word:?}?)"
            )));
        }
    }
    let Some((name, ty)) = attribute else {
        return Ok(());
    };
    if name == "ExecutionStatus" {
        return parse_status_filter_strict(&lit.as_str_cow()).map(|_| ());
    }
    if name == "ExecutionDuration" {
        return match lit {
            SqlLiteral::Int(_) => Ok(()),
            SqlLiteral::Str(s) if parse_duration_nanos(s).is_some() => Ok(()),
            SqlLiteral::Str(s) => Err(invalid_expression(format!(
                "invalid duration value for search attribute ExecutionDuration: {s}"
            ))),
            _ => Err(value_type_error(name, ty, lit)),
        };
    }
    match (ty, lit) {
        (AttrType::Int, SqlLiteral::Int(_) | SqlLiteral::Float(_)) => Ok(()),
        (AttrType::Bool, SqlLiteral::Bool(_)) => Ok(()),
        (AttrType::Keyword | AttrType::KeywordList, SqlLiteral::Str(_)) => Ok(()),
        (AttrType::Datetime, SqlLiteral::Int(_)) => Ok(()),
        (AttrType::Datetime, SqlLiteral::Str(_)) => parse_timestamp_nanos(lit).map(|_| ()),
        _ => Err(value_type_error(name, ty, lit)),
    }
}

fn check_predicate(pred: &Predicate) -> Result<(), Status> {
    match pred {
        Predicate::IsNull { .. } => Ok(()),
        Predicate::Compare { field, op, value } => {
            let ordered = matches!(op, CmpOp::Lt | CmpOp::Le | CmpOp::Gt | CmpOp::Ge);
            match (system_attribute(field), op) {
                (Some((name, _)), _) if name == "ExecutionStatus" && ordered => {
                    return Err(operator_not_supported(op.symbol(), field));
                }
                (Some((_, AttrType::Bool)), _) if ordered => {
                    return Err(operator_not_supported(op.symbol(), field));
                }
                (Some((_, AttrType::Int | AttrType::Bool | AttrType::Datetime)), CmpOp::StartsWith) => {
                    return Err(operator_not_supported(op.symbol(), field));
                }
                _ => {}
            }
            check_literal(field, value)
        }
        Predicate::InList { field, values, .. } => {
            values.iter().try_for_each(|v| check_literal(field, v))
        }
        Predicate::Between {
            field, low, high, ..
        } => {
            check_literal(field, low)?;
            check_literal(field, high)
        }
    }
}

/// Type-checks every predicate of a query against the schema. Evaluation stops at the first
/// operand that decides an `AND` or `OR`, so it cannot stand in for this.
fn check_expr(expr: &Expr) -> Result<(), Status> {
    match expr {
        Expr::And(items) | Expr::Or(items) => items.iter().try_for_each(check_expr),
        Expr::Not(inner) => check_expr(inner),
        Expr::Pred(pred) => check_predicate(pred),
    }
}

fn collect_fields<'a>(expr: &'a Expr, out: &mut Vec<&'a str>) {
    match expr {
        Expr::And(items) | Expr::Or(items) => items.iter().for_each(|e| collect_fields(e, out)),
        Expr::Not(inner) => collect_fields(inner, out),
        Expr::Pred(
            Predicate::Compare { field, .. }
            | Predicate::InList { field, .. }
            | Predicate::Between { field, .. }
            | Predicate::IsNull { field, .. },
        ) => out.push(field),
    }
}

/// `ListSchedules` and `CountSchedules` filter schedules, not workflows: of the system
/// attributes only `TemporalSchedulePaused` describes one (`scheduler.ValidateVisibilityQuery`).
pub(crate) fn validate_schedule_query(raw_query: &str) -> Result<(), Status> {
    let Some(compiled) = compile_visibility_query(raw_query)? else {
        return Ok(());
    };
    let mut fields = Vec::new();
    if let Some(ref expr) = compiled.filter {
        collect_fields(expr, &mut fields);
    }
    fields.extend(compiled.order.iter().map(|key| key.field.as_str()));
    for field in fields {
        let Some((name, _)) = system_attribute(field) else {
            continue;
        };
        if name != "TemporalSchedulePaused" {
            return Err(Status::invalid_argument(format!(
                "invalid query filter for schedules: cannot filter on {name:?}"
            )));
        }
    }
    Ok(())
}

/// `ExecutionDuration` accepts a Go duration string such as `'1s'` or `'1h30m'`.
fn parse_duration_nanos(text: &str) -> Option<i128> {
    const UNITS: &[(&str, i128)] = &[
        ("ns", 1),
        ("us", 1_000),
        ("ms", 1_000_000),
        ("s", 1_000_000_000),
        ("m", 60_000_000_000),
        ("h", 3_600_000_000_000),
        ("d", 86_400_000_000_000),
    ];
    let mut rest = text.trim();
    if rest.is_empty() {
        return None;
    }
    let mut total = 0f64;
    while !rest.is_empty() {
        let digits = rest
            .find(|c: char| !(c.is_ascii_digit() || c == '.'))
            .unwrap_or(rest.len());
        let amount: f64 = rest[..digits].parse().ok()?;
        rest = &rest[digits..];
        let (unit, scale) = UNITS.iter().find(|(unit, _)| rest.starts_with(unit))?;
        total += amount * *scale as f64;
        rest = &rest[unit.len()..];
    }
    Some(total as i128)
}

pub fn parse_status_filter_strict(val: &str) -> Result<i32, Status> {
    let v = val.trim();
    if let Ok(code) = v.parse::<i32>() {
        if (1..=8).contains(&code) {
            return Ok(code);
        }
    }
    match v.to_ascii_uppercase().as_str() {
        "RUNNING" | "WORKFLOW_EXECUTION_STATUS_RUNNING" => Ok(WORKFLOW_EXECUTION_STATUS_RUNNING),
        "COMPLETED" | "WORKFLOW_EXECUTION_STATUS_COMPLETED" => {
            Ok(WORKFLOW_EXECUTION_STATUS_COMPLETED)
        }
        "FAILED" | "WORKFLOW_EXECUTION_STATUS_FAILED" => Ok(WORKFLOW_EXECUTION_STATUS_FAILED),
        "CANCELED" | "CANCELLED" | "WORKFLOW_EXECUTION_STATUS_CANCELED" => {
            Ok(WORKFLOW_EXECUTION_STATUS_CANCELED)
        }
        "TERMINATED" | "WORKFLOW_EXECUTION_STATUS_TERMINATED" => {
            Ok(WORKFLOW_EXECUTION_STATUS_TERMINATED)
        }
        "CONTINUEDASNEW"
        | "CONTINUED_AS_NEW"
        | "WORKFLOW_EXECUTION_STATUS_CONTINUED_AS_NEW" => {
            Ok(WORKFLOW_EXECUTION_STATUS_CONTINUED_AS_NEW)
        }
        "TIMEDOUT" | "TIMED_OUT" | "WORKFLOW_EXECUTION_STATUS_TIMED_OUT" => {
            Ok(WORKFLOW_EXECUTION_STATUS_TIMED_OUT)
        }
        "PAUSED" | "WORKFLOW_EXECUTION_STATUS_PAUSED" => Ok(WORKFLOW_EXECUTION_STATUS_PAUSED),
        _ => Err(invalid_expression(format!(
            "invalid ExecutionStatus value '{val}'"
        ))),
    }
}

fn parse_timestamp_nanos(lit: &SqlLiteral) -> Result<i128, Status> {
    match lit {
        SqlLiteral::Int(v) => {
            // Temporal SQL accepts epoch nanos (`>= 1e16`), epoch micros (`>= 1e13`), epoch millis (`>= 1e10`), or seconds
            let n = *v as i128;
            if n.abs() >= 10_000_000_000_000_000 {
                Ok(n)
            } else if n.abs() >= 10_000_000_000_000 {
                Ok(n * 1_000)
            } else if n.abs() >= 10_000_000_000 {
                Ok(n * 1_000_000)
            } else {
                Ok(n * 1_000_000_000)
            }
        }
        SqlLiteral::Str(s) => {
            let trimmed = s.trim();
            if let Ok(ts) = trimmed.parse::<Timestamp>() {
                return Ok(ts.as_nanosecond());
            }
            for fmt in ["%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S"] {
                if let Ok(dt) = strtime::parse(fmt, trimmed).and_then(|tm| tm.to_datetime()) {
                    if let Ok(ts) = TimeZone::UTC.to_timestamp(dt) {
                        return Ok(ts.as_nanosecond());
                    }
                }
            }
            Err(invalid_expression(format!(
                "unable to parse datetime '{s}'"
            )))
        }
        _ => Err(Status::invalid_argument(
            "expected RFC3339 string or integer timestamp in visibility query",
        )),
    }
}

fn proto_ts_nanos(ts: Option<&ProtoTimestamp>) -> Option<i128> {
    ts.map(|t| (t.seconds as i128) * 1_000_000_000 + (t.nanos as i128))
}

#[derive(Clone, Debug)]
enum ExtractedAttr {
    Str(String),
    Int(i128),
    Float(f64),
    Bool(bool),
    List(Vec<ExtractedAttr>),
}

fn decode_search_attribute_payload(pl: &Payload) -> Option<ExtractedAttr> {
    let raw_str = std::str::from_utf8(&pl.data).ok()?.trim();
    if let Ok(val) = serde_json::from_str::<serde_json::Value>(raw_str) {
        return json_to_attr(&val);
    }
    Some(ExtractedAttr::Str(raw_str.trim_matches('"').to_string()))
}

fn json_to_attr(val: &serde_json::Value) -> Option<ExtractedAttr> {
    match val {
        serde_json::Value::Null => None,
        serde_json::Value::Bool(b) => Some(ExtractedAttr::Bool(*b)),
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Some(ExtractedAttr::Int(i as i128))
            } else {
                n.as_f64().map(ExtractedAttr::Float)
            }
        }
        serde_json::Value::String(s) => Some(ExtractedAttr::Str(s.clone())),
        serde_json::Value::Array(arr) => {
            let items: Vec<ExtractedAttr> = arr.iter().filter_map(json_to_attr).collect();
            Some(ExtractedAttr::List(items))
        }
        serde_json::Value::Object(_) => Some(ExtractedAttr::Str(val.to_string())),
    }
}

fn extract_field_value(info: &WorkflowExecutionInfo, field: &str) -> Result<Option<ExtractedAttr>, Status> {
    if field.eq_ignore_ascii_case("WorkflowId") {
        return Ok(Some(ExtractedAttr::Str(
            info.execution
                .as_ref()
                .map(|e| e.workflow_id.clone())
                .unwrap_or_default(),
        )));
    }
    if field.eq_ignore_ascii_case("RunId") {
        return Ok(Some(ExtractedAttr::Str(
            info.execution
                .as_ref()
                .map(|e| e.run_id.clone())
                .unwrap_or_default(),
        )));
    }
    if field.eq_ignore_ascii_case("WorkflowType") {
        return Ok(Some(ExtractedAttr::Str(
            info.r#type
                .as_ref()
                .map(|t| t.name.clone())
                .unwrap_or_default(),
        )));
    }
    if field.eq_ignore_ascii_case("TaskQueue") {
        return Ok(Some(ExtractedAttr::Str(info.task_queue.clone())));
    }
    if field.eq_ignore_ascii_case("ExecutionStatus") {
        return Ok(Some(ExtractedAttr::Int(info.status as i128)));
    }
    if field.eq_ignore_ascii_case("StartTime") {
        return Ok(proto_ts_nanos(info.start_time.as_ref()).map(ExtractedAttr::Int));
    }
    if field.eq_ignore_ascii_case("CloseTime") {
        return Ok(proto_ts_nanos(info.close_time.as_ref()).map(ExtractedAttr::Int));
    }
    if field.eq_ignore_ascii_case("ExecutionTime") {
        return Ok(proto_ts_nanos(info.execution_time.as_ref().or(info.start_time.as_ref()))
            .map(ExtractedAttr::Int));
    }
    if field.eq_ignore_ascii_case("HistoryLength") {
        return Ok(Some(ExtractedAttr::Int(info.history_length as i128)));
    }
    if field.eq_ignore_ascii_case("HistorySizeBytes") {
        return Ok(Some(ExtractedAttr::Int(info.history_size_bytes as i128)));
    }
    if field.eq_ignore_ascii_case("StateTransitionCount") {
        return Ok(Some(ExtractedAttr::Int(info.state_transition_count as i128)));
    }
    if field.eq_ignore_ascii_case("ParentWorkflowId") {
        return Ok(info
            .parent_execution
            .as_ref()
            .map(|p| ExtractedAttr::Str(p.workflow_id.clone())));
    }
    if field.eq_ignore_ascii_case("ParentRunId") {
        return Ok(info
            .parent_execution
            .as_ref()
            .map(|p| ExtractedAttr::Str(p.run_id.clone())));
    }
    if field.eq_ignore_ascii_case("RootWorkflowId") {
        return Ok(info
            .root_execution
            .as_ref()
            .or(info.execution.as_ref())
            .map(|r| ExtractedAttr::Str(r.workflow_id.clone())));
    }
    if field.eq_ignore_ascii_case("RootRunId") {
        return Ok(info
            .root_execution
            .as_ref()
            .or(info.execution.as_ref())
            .map(|r| ExtractedAttr::Str(r.run_id.clone())));
    }
    if field.eq_ignore_ascii_case("ExecutionDuration") {
        if let Some(ref dur) = info.execution_duration {
            let ns = (dur.seconds as i128)
                .saturating_mul(1_000_000_000)
                .saturating_add(dur.nanos as i128);
            return Ok(Some(ExtractedAttr::Int(ns)));
        }
        if let (Some(close_ns), Some(start_ns)) = (
            proto_ts_nanos(info.close_time.as_ref()),
            proto_ts_nanos(info.execution_time.as_ref().or(info.start_time.as_ref())),
        ) {
            return Ok(Some(ExtractedAttr::Int(close_ns.saturating_sub(start_ns))));
        }
        return Ok(None);
    }
    // Custom Search Attributes lookup (exact key first, then case-insensitive fallback)
    if let Some(ref sa) = info.search_attributes {
        if let Some(pl) = sa.indexed_fields.get(field) {
            return Ok(decode_search_attribute_payload(pl));
        }
        for (k, pl) in &sa.indexed_fields {
            if k.eq_ignore_ascii_case(field) {
                return Ok(decode_search_attribute_payload(pl));
            }
        }
    }
    Ok(None)
}

fn compare_attr_with_literal(
    field: &str,
    attr: &ExtractedAttr,
    op: &CmpOp,
    lit: &SqlLiteral,
) -> Result<bool, Status> {
    if let ExtractedAttr::List(items) = attr {
        return match op {
            CmpOp::Ne => {
                for item in items {
                    if compare_attr_with_literal(field, item, &CmpOp::Eq, lit)? {
                        return Ok(false);
                    }
                }
                Ok(true)
            }
            _ => {
                for item in items {
                    if compare_attr_with_literal(field, item, op, lit)? {
                        return Ok(true);
                    }
                }
                Ok(false)
            }
        };
    }

    if field.eq_ignore_ascii_case("ExecutionStatus") {
        let target_st = parse_status_filter_strict(&lit.as_str_cow())? as i128;
        let ExtractedAttr::Int(cur_st) = attr else {
            return Ok(false);
        };
        return match op {
            CmpOp::Eq => Ok(*cur_st == target_st),
            CmpOp::Ne => Ok(*cur_st != target_st),
            _ => Err(Status::invalid_argument(
                "ExecutionStatus only supports =, !=, and IN",
            )),
        };
    }

    if field.eq_ignore_ascii_case("StartTime")
        || field.eq_ignore_ascii_case("CloseTime")
        || field.eq_ignore_ascii_case("ExecutionTime")
    {
        let target_ns = parse_timestamp_nanos(lit)?;
        let ExtractedAttr::Int(cur_ns) = attr else {
            return Ok(false);
        };
        return match op {
            CmpOp::Eq => Ok(*cur_ns == target_ns),
            CmpOp::Ne => Ok(*cur_ns != target_ns),
            CmpOp::Lt => Ok(*cur_ns < target_ns),
            CmpOp::Le => Ok(*cur_ns <= target_ns),
            CmpOp::Gt => Ok(*cur_ns > target_ns),
            CmpOp::Ge => Ok(*cur_ns >= target_ns),
            CmpOp::StartsWith => Err(Status::invalid_argument(
                "STARTS_WITH is not supported on timestamp fields",
            )),
        };
    }

    match (attr, lit) {
        (ExtractedAttr::Str(a), _) => {
            let b = lit.as_str_cow();
            Ok(match op {
                CmpOp::Eq => a == &b,
                CmpOp::Ne => a != &b,
                CmpOp::Lt => a.as_str() < b.as_str(),
                CmpOp::Le => a.as_str() <= b.as_str(),
                CmpOp::Gt => a.as_str() > b.as_str(),
                CmpOp::Ge => a.as_str() >= b.as_str(),
                CmpOp::StartsWith => a.starts_with(b.as_str()),
            })
        }
        (ExtractedAttr::Int(a), SqlLiteral::Int(b)) => {
            let b128 = *b as i128;
            match op {
                CmpOp::Eq => Ok(*a == b128),
                CmpOp::Ne => Ok(*a != b128),
                CmpOp::Lt => Ok(*a < b128),
                CmpOp::Le => Ok(*a <= b128),
                CmpOp::Gt => Ok(*a > b128),
                CmpOp::Ge => Ok(*a >= b128),
                CmpOp::StartsWith => Err(Status::invalid_argument(
                    "STARTS_WITH is only valid on string fields",
                )),
            }
        }
        (ExtractedAttr::Int(a), SqlLiteral::Float(b)) => {
            let af = *a as f64;
            match op {
                CmpOp::Eq => Ok((af - *b).abs() < f64::EPSILON),
                CmpOp::Ne => Ok((af - *b).abs() >= f64::EPSILON),
                CmpOp::Lt => Ok(af < *b),
                CmpOp::Le => Ok(af <= *b),
                CmpOp::Gt => Ok(af > *b),
                CmpOp::Ge => Ok(af >= *b),
                CmpOp::StartsWith => Err(Status::invalid_argument(
                    "STARTS_WITH is only valid on string fields",
                )),
            }
        }
        (ExtractedAttr::Float(a), SqlLiteral::Int(b)) => {
            let bf = *b as f64;
            match op {
                CmpOp::Eq => Ok((*a - bf).abs() < f64::EPSILON),
                CmpOp::Ne => Ok((*a - bf).abs() >= f64::EPSILON),
                CmpOp::Lt => Ok(*a < bf),
                CmpOp::Le => Ok(*a <= bf),
                CmpOp::Gt => Ok(*a > bf),
                CmpOp::Ge => Ok(*a >= bf),
                CmpOp::StartsWith => Err(Status::invalid_argument(
                    "STARTS_WITH is only valid on string fields",
                )),
            }
        }
        (ExtractedAttr::Float(a), SqlLiteral::Float(b)) => match op {
            CmpOp::Eq => Ok((*a - *b).abs() < f64::EPSILON),
            CmpOp::Ne => Ok((*a - *b).abs() >= f64::EPSILON),
            CmpOp::Lt => Ok(*a < *b),
            CmpOp::Le => Ok(*a <= *b),
            CmpOp::Gt => Ok(*a > *b),
            CmpOp::Ge => Ok(*a >= *b),
            CmpOp::StartsWith => Err(Status::invalid_argument(
                "STARTS_WITH is only valid on string fields",
            )),
        },
        (ExtractedAttr::Bool(a), SqlLiteral::Bool(b)) => match op {
            CmpOp::Eq => Ok(a == b),
            CmpOp::Ne => Ok(a != b),
            _ => Err(Status::invalid_argument(
                "boolean search attributes only support = and !=",
            )),
        },
        _ => Ok(false),
    }
}

fn eval_expr(info: &WorkflowExecutionInfo, expr: &Expr) -> Result<bool, Status> {
    match expr {
        Expr::And(items) => {
            for e in items {
                if !eval_expr(info, e)? {
                    return Ok(false);
                }
            }
            Ok(true)
        }
        Expr::Or(items) => {
            for e in items {
                if eval_expr(info, e)? {
                    return Ok(true);
                }
            }
            Ok(false)
        }
        Expr::Not(inner) => Ok(!eval_expr(info, inner)?),
        Expr::Pred(pred) => match pred {
            Predicate::IsNull { field, negated } => {
                let val = extract_field_value(info, field)?;
                let is_null = val.is_none();
                Ok(if *negated { !is_null } else { is_null })
            }
            Predicate::Compare { field, op, value } => {
                // Validate literal type eagerly even when attribute is absent on this execution!
                if field.eq_ignore_ascii_case("ExecutionStatus") {
                    let _ = parse_status_filter_strict(&value.as_str_cow())?;
                } else if field.eq_ignore_ascii_case("StartTime")
                    || field.eq_ignore_ascii_case("CloseTime")
                    || field.eq_ignore_ascii_case("ExecutionTime")
                {
                    let _ = parse_timestamp_nanos(value)?;
                }
                let Some(attr) = extract_field_value(info, field)? else {
                    return Ok(false);
                };
                compare_attr_with_literal(field, &attr, op, value)
            }
            Predicate::InList {
                field,
                negated,
                values,
            } => {
                if field.eq_ignore_ascii_case("ExecutionStatus") {
                    for v in values {
                        let _ = parse_status_filter_strict(&v.as_str_cow())?;
                    }
                }
                let Some(attr) = extract_field_value(info, field)? else {
                    return Ok(false);
                };
                let mut matched = false;
                for v in values {
                    if compare_attr_with_literal(field, &attr, &CmpOp::Eq, v)? {
                        matched = true;
                        break;
                    }
                }
                Ok(if *negated { !matched } else { matched })
            }
            Predicate::Between {
                field,
                negated,
                low,
                high,
            } => {
                if field.eq_ignore_ascii_case("StartTime")
                    || field.eq_ignore_ascii_case("CloseTime")
                    || field.eq_ignore_ascii_case("ExecutionTime")
                {
                    let _ = parse_timestamp_nanos(low)?;
                    let _ = parse_timestamp_nanos(high)?;
                }
                let Some(attr) = extract_field_value(info, field)? else {
                    return Ok(false);
                };
                let in_range = compare_attr_with_literal(field, &attr, &CmpOp::Ge, low)?
                    && compare_attr_with_literal(field, &attr, &CmpOp::Le, high)?;
                Ok(if *negated { !in_range } else { in_range })
            }
        },
    }
}

pub(crate) const ALL_STATUS_MASK: u16 = 0x03FF;

fn status_code_bit(code: i32) -> u16 {
    if (0..10).contains(&code) {
        1u16 << (code as u32)
    } else {
        1u16 << 0
    }
}

fn exact_status_mask_expr(expr: &Expr) -> Option<u16> {
    match expr {
        Expr::And(items) => {
            let mut acc = ALL_STATUS_MASK;
            for item in items {
                acc &= exact_status_mask_expr(item)?;
            }
            Some(acc)
        }
        Expr::Or(items) => {
            let mut acc = 0u16;
            for item in items {
                acc |= exact_status_mask_expr(item)?;
            }
            Some(acc)
        }
        Expr::Not(inner) => exact_status_mask_expr(inner).map(|m| ALL_STATUS_MASK & !m),
        Expr::Pred(pred) => match pred {
            Predicate::Compare { field, op, value }
                if field.eq_ignore_ascii_case("ExecutionStatus") =>
            {
                let code = parse_status_filter_strict(&value.as_str_cow()).ok()?;
                let bit = status_code_bit(code);
                match op {
                    CmpOp::Eq => Some(bit),
                    CmpOp::Ne => Some(ALL_STATUS_MASK & !bit),
                    _ => None,
                }
            }
            Predicate::InList {
                field,
                negated,
                values,
            } if field.eq_ignore_ascii_case("ExecutionStatus") => {
                let mut mask = 0u16;
                for v in values {
                    let code = parse_status_filter_strict(&v.as_str_cow()).ok()?;
                    mask |= status_code_bit(code);
                }
                Some(if *negated {
                    ALL_STATUS_MASK & !mask
                } else {
                    mask
                })
            }
            _ => None,
        },
    }
}

fn upper_bound_status_mask_expr(expr: &Expr) -> u16 {
    match expr {
        Expr::And(items) => {
            let mut acc = ALL_STATUS_MASK;
            for item in items {
                acc &= upper_bound_status_mask_expr(item);
            }
            acc
        }
        Expr::Or(items) => {
            let mut acc = 0u16;
            for item in items {
                acc |= upper_bound_status_mask_expr(item);
            }
            acc
        }
        Expr::Not(inner) => exact_status_mask_expr(inner)
            .map(|m| ALL_STATUS_MASK & !m)
            .unwrap_or(ALL_STATUS_MASK),
        Expr::Pred(_) => exact_status_mask_expr(expr).unwrap_or(ALL_STATUS_MASK),
    }
}

pub(crate) struct CompiledVisibilityQuery {
    filter: Option<Expr>,
    order: Vec<OrderKey>,
}

impl CompiledVisibilityQuery {
    #[inline]
    pub(crate) fn has_order_by(&self) -> bool {
        !self.order.is_empty()
    }

    /// Returns `Some(mask)` when the query's `WHERE` clause is empty or constrains ONLY
    /// `ExecutionStatus` (so matching depends solely on `(mask & (1 << status)) != 0`).
    #[inline]
    pub(crate) fn exact_status_mask(&self) -> Option<u16> {
        match self.filter.as_ref() {
            None => Some(ALL_STATUS_MASK),
            Some(expr) => exact_status_mask_expr(expr),
        }
    }

    /// Returns a conservative superset bitmask of `ExecutionStatus` values (0..=9) that can
    /// possibly satisfy the query's `WHERE` clause.
    #[inline]
    pub(crate) fn upper_bound_status_mask(&self) -> u16 {
        match self.filter.as_ref() {
            None => ALL_STATUS_MASK,
            Some(expr) => upper_bound_status_mask_expr(expr),
        }
    }
}

/// Pre-compile a Temporal visibility filter once before scanning shard slots.
pub(crate) fn compile_visibility_query(
    raw_query: &str,
) -> Result<Option<CompiledVisibilityQuery>, Status> {
    let q = raw_query.trim();
    if q.is_empty() {
        return Ok(None);
    }
    let toks = tokenize_sql(q)?;
    let mut parser = Parser {
        toks,
        pos: 0,
        depth: 0,
    };
    let (filter, order) = parser.parse_query()?;
    if let Some(ref expr) = filter {
        check_expr(expr)?;
    }
    check_order(&order)?;
    Ok(Some(CompiledVisibilityQuery { filter, order }))
}

#[inline]
pub(crate) fn evaluate_compiled_visibility_query(
    info: &WorkflowExecutionInfo,
    compiled: Option<&CompiledVisibilityQuery>,
) -> Result<bool, Status> {
    match compiled {
        None | Some(CompiledVisibilityQuery { filter: None, .. }) => Ok(true),
        Some(CompiledVisibilityQuery {
            filter: Some(expr), ..
        }) => eval_expr(info, expr),
    }
}

fn compare_attrs(a: &ExtractedAttr, b: &ExtractedAttr) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    match (a, b) {
        (ExtractedAttr::Int(x), ExtractedAttr::Int(y)) => x.cmp(y),
        (ExtractedAttr::Float(x), ExtractedAttr::Float(y)) => x.total_cmp(y),
        (ExtractedAttr::Int(x), ExtractedAttr::Float(y)) => (*x as f64).total_cmp(y),
        (ExtractedAttr::Float(x), ExtractedAttr::Int(y)) => x.total_cmp(&(*y as f64)),
        (ExtractedAttr::Str(x), ExtractedAttr::Str(y)) => x.cmp(y),
        (ExtractedAttr::Bool(x), ExtractedAttr::Bool(y)) => x.cmp(y),
        // Values of different kinds under one custom attribute have no order between them.
        _ => Ordering::Equal,
    }
}

/// Reorders list results by the query's `ORDER BY` clause. The sort is stable, so rows that
/// compare equal keep the order they arrive in (newest first), and a query without the clause
/// is left as it is. An execution without the attribute sorts after those that have it.
pub(crate) fn apply_order_by(
    raw_query: &str,
    items: &mut [(u64, WorkflowExecutionInfo)],
) -> Result<(), Status> {
    let Some(compiled) = compile_visibility_query(raw_query)? else {
        return Ok(());
    };
    // Least significant key first: each stable pass preserves the order of the ones after it.
    for key in compiled.order.iter().rev() {
        let mut keyed: Vec<(Option<ExtractedAttr>, (u64, WorkflowExecutionInfo))> = Vec::new();
        for item in items.iter() {
            keyed.push((extract_field_value(&item.1, &key.field)?, item.clone()));
        }
        keyed.sort_by(|(a, _), (b, _)| match (a, b) {
            (Some(a), Some(b)) if key.descending => compare_attrs(b, a),
            (Some(a), Some(b)) => compare_attrs(a, b),
            (Some(_), None) => std::cmp::Ordering::Less,
            (None, Some(_)) => std::cmp::Ordering::Greater,
            (None, None) => std::cmp::Ordering::Equal,
        });
        for (slot, (_, item)) in items.iter_mut().zip(keyed) {
            *slot = item;
        }
    }
    Ok(())
}

/// Same stable `ORDER BY` reordering as `apply_order_by`, operating on `Arc<WorkflowExecutionInfo>`
/// so custom-ordered queries never deep-clone non-page rows.
pub(crate) fn apply_order_by_compiled_arc(
    compiled: Option<&CompiledVisibilityQuery>,
    items: &mut [(u64, std::sync::Arc<WorkflowExecutionInfo>)],
) -> Result<(), Status> {
    let Some(compiled) = compiled else {
        return Ok(());
    };
    if compiled.order.is_empty() {
        return Ok(());
    }
    for key in compiled.order.iter().rev() {
        let mut keyed: Vec<(Option<ExtractedAttr>, (u64, std::sync::Arc<WorkflowExecutionInfo>))> =
            Vec::with_capacity(items.len());
        for item in items.iter() {
            keyed.push((
                extract_field_value(&item.1, &key.field)?,
                (item.0, std::sync::Arc::clone(&item.1)),
            ));
        }
        keyed.sort_by(|(a, _), (b, _)| match (a, b) {
            (Some(a), Some(b)) if key.descending => compare_attrs(b, a),
            (Some(a), Some(b)) => compare_attrs(a, b),
            (Some(_), None) => std::cmp::Ordering::Less,
            (None, Some(_)) => std::cmp::Ordering::Greater,
            (None, None) => std::cmp::Ordering::Equal,
        });
        for (slot, (_, item)) in items.iter_mut().zip(keyed) {
            *slot = item;
        }
    }
    Ok(())
}

/// Validate query syntax upfront so invalid SQL returns `Status::invalid_argument` even on an empty namespace!
pub fn validate_visibility_query_syntax(raw_query: &str) -> Result<(), Status> {
    let _ = compile_visibility_query(raw_query)?;
    Ok(())
}

/// Extract an optional trailing `GROUP BY ExecutionStatus` clause for `CountWorkflowExecutions`,
/// returning `(filter_without_group_by, is_grouped_by_execution_status)`.
pub(crate) fn extract_count_group_by_status(raw_query: &str) -> Result<(String, bool), Status> {
    let q = raw_query.trim();
    if q.is_empty() {
        return Ok((String::new(), false));
    }
    let spanned = tokenize_sql_spanned(q)?;
    let group_by_at = spanned.windows(2).position(|pair| {
        matches!(
            (&pair[0].0, &pair[1].0),
            (Tok::Ident(g), Tok::Ident(b))
                if g.eq_ignore_ascii_case("GROUP") && b.eq_ignore_ascii_case("BY")
        )
    });
    if group_by_at.is_some_and(|at| spanned[at + 2..].iter().any(|(t, _)| *t == Tok::Comma)) {
        return Err(not_supported(
            "'GROUP BY' clause supports only a single field",
        ));
    }
    if spanned.len() >= 3 {
        let n = spanned.len();
        let is_group_by = matches!(
            (&spanned[n - 3].0, &spanned[n - 2].0),
            (Tok::Ident(g), Tok::Ident(b))
                if g.eq_ignore_ascii_case("GROUP") && b.eq_ignore_ascii_case("BY")
        );
        if is_group_by {
            let Tok::Ident(ref field) = spanned[n - 1].0 else {
                return Err(malformed("expected field identifier after GROUP BY"));
            };
            if !field.eq_ignore_ascii_case("ExecutionStatus") {
                return Err(not_supported(format!(
                    "'GROUP BY' clause is not supported for search attribute {field}"
                )));
            }
            if n == 3 {
                return Ok((String::new(), true));
            }
            let group_byte_start = spanned[n - 3].1;
            let filter_part = q[..group_byte_start].trim().to_string();
            validate_visibility_query_syntax(&filter_part)?;
            return Ok((filter_part, true));
        }
    }
    validate_visibility_query_syntax(q)?;
    Ok((q.to_string(), false))
}

/// Evaluate `raw_query` against `info`. Never matches unknown fields by default (`claude 7.8`).
pub fn evaluate_visibility_query(
    info: &WorkflowExecutionInfo,
    raw_query: &str,
) -> Result<bool, Status> {
    let compiled = compile_visibility_query(raw_query)?;
    evaluate_compiled_visibility_query(info, compiled.as_ref())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn visibility_filter_rejects_deep_nesting_nul_bytes_and_int_overflow() {
        let deep_parens = format!(
            "{}WorkflowId = 'a'{}",
            "(".repeat(200),
            ")".repeat(200)
        );
        assert!(validate_visibility_query_syntax(&deep_parens).is_err());

        let deep_not = format!("{}WorkflowId = 'a'", "NOT ".repeat(120));
        assert!(validate_visibility_query_syntax(&deep_not).is_err());

        let huge_in = format!(
            "WorkflowId IN ({})",
            (0..300)
                .map(|i| format!("'id{i}'"))
                .collect::<Vec<_>>()
                .join(",")
        );
        assert!(validate_visibility_query_syntax(&huge_in).is_err());

        assert!(validate_visibility_query_syntax("WorkflowId = 'bad\0nul'").is_err());
        assert!(
            validate_visibility_query_syntax("Priority > 99999999999999999999999999999999999999")
                .is_err()
        );
        assert!(validate_visibility_query_syntax("StartTime > '2026-02-31T00:00:00Z'").is_err());
        assert!(validate_visibility_query_syntax("WorkflowId STARTS_WITH '%'").is_ok());

        // Regression: multi-byte UTF-8 immediately preceding backticked `GROUP``BY`ExecutionStatus
        // must never slice mid-codepoint, and pure-ASCII space-free backticked GROUP BY must parse cleanly.
        assert!(extract_count_group_by_status("\"🔥 \"`GROUP``BY`ExecutionStatus").is_err());
        assert_eq!(
            extract_count_group_by_status("WorkflowId = '🔥 '`GROUP``BY`ExecutionStatus").unwrap(),
            ("WorkflowId = '🔥 '".to_string(), true)
        );
        assert_eq!(
            extract_count_group_by_status("WorkflowId = 'alpha'`GROUP``BY`ExecutionStatus").unwrap(),
            ("WorkflowId = 'alpha'".to_string(), true)
        );
        assert_eq!(
            extract_count_group_by_status("(ExecutionStatus = 'Running')GROUP BY ExecutionStatus").unwrap(),
            ("(ExecutionStatus = 'Running')".to_string(), true)
        );
    }
}
