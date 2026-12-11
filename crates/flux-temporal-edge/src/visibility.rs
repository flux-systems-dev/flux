//! Off-Core SQLite WAL Visibility Engine & Temporal Visibility Filter AST Compiler.
//!
//! Backed by bundled `rusqlite` in `WAL` mode (`PRAGMA journal_mode = WAL; PRAGMA synchronous = NORMAL;
//! PRAGMA busy_timeout = 5000;`) with a dedicated background batch-writer thread (`BEGIN IMMEDIATE ... COMMIT`
//! every ~20 ms), synchronous `flush()` read-your-writes barrier, full recursive-descent Temporal SQL AST
//! compiled strictly to parameterized `?1, ?2, ...` queries, and `O(limit)` keyset cursor pagination.

use crate::temporal_proto::{Memo, Payload, SearchAttributes};
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
use jiff::Timestamp;
use rusqlite::types::Value as SqlValue;
use rusqlite::{params, params_from_iter, Connection, OpenFlags, OptionalExtension};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Condvar, Mutex, RwLock};
use std::thread::JoinHandle;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::broadcast;

const VISIBILITY_DB_FILENAME: &str = "flux.visibility.sqlite";
const LEGACY_VISIBILITY_LOG_FILENAME: &str = "flux.visibility.log";
const WRITER_BATCH_WINDOW: Duration = Duration::from_millis(20);
const WRITER_MAX_BATCH: usize = 512;

static NEXT_IN_MEM_DB_ID: AtomicU64 = AtomicU64::new(1);

#[inline]
pub fn vis_now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

#[inline]
pub fn strip_branch_tag(wf_id: &str) -> &str {
    for sep in ["#branch-", "#flux-b"] {
        if let Some((base, suffix)) = wf_id.rsplit_once(sep) {
            if !base.is_empty() && !suffix.is_empty() && suffix.bytes().all(|b| b.is_ascii_digit())
            {
                return base;
            }
        }
    }
    wf_id
}

pub fn decode_payload_to_json_value(p: &Payload) -> Value {
    if p.data.is_empty() {
        return Value::Null;
    }
    if let Ok(val) = serde_json::from_slice::<Value>(&p.data) {
        return val;
    }
    if let Ok(s) = std::str::from_utf8(&p.data) {
        return Value::String(s.to_string());
    }
    Value::String(format!("<{} bytes>", p.data.len()))
}

pub fn decode_memo_to_map(memo: Option<&Memo>) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    let Some(m) = memo else {
        return out;
    };
    for (k, v) in &m.fields {
        let val_str = match decode_payload_to_json_value(v) {
            Value::Null => String::new(),
            Value::String(s) => s,
            other => other.to_string(),
        };
        out.insert(k.clone(), val_str);
    }
    out
}

pub fn decode_search_attributes_to_map(sa: Option<&SearchAttributes>) -> BTreeMap<String, Value> {
    let mut out = BTreeMap::new();
    let Some(s) = sa else {
        return out;
    };
    for (k, v) in &s.indexed_fields {
        let val = decode_payload_to_json_value(v);
        if !val.is_null() {
            out.insert(k.clone(), val);
        }
    }
    out
}

/// Strictly parses an RFC 3339 timestamp string (`YYYY-MM-DDTHH:MM:SS[.fff](Z|+HH:MM|-HH:MM)`)
/// using `jiff::Timestamp`, honoring timezone offsets and rejecting impossible
/// calendar dates such as `2026-02-31`.
pub fn parse_rfc3339_to_ms(s: &str) -> Option<u64> {
    let ts: Timestamp = s.trim().parse().ok()?;
    u64::try_from(ts.as_millisecond()).ok()
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BatchJobRecord {
    pub namespace: String,
    pub job_id: String,
    pub operation_type: i32,
    pub state: i32,
    pub start_time_ms: u64,
    pub close_time_ms: Option<u64>,
    pub total_count: i64,
    pub complete_count: i64,
    pub failure_count: i64,
    pub identity: String,
    pub reason: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ExecutionListItem {
    pub namespace: String,
    pub workflow_id: String,
    pub run_id: String,
    pub root_workflow_id: String,
    pub parent_workflow_id: String,
    pub workflow_type: String,
    pub task_queue: String,
    pub status: String,
    pub residency: String,
    pub shard_id: u32,
    pub branch_id: u32,
    pub total_branches: u32,
    pub step_count: u32,
    #[serde(default)]
    pub billable_steps: u32,
    pub start_time_ms: u64,
    pub close_time_ms: Option<u64>,
    pub duration_ms: u64,
    pub last_active_ms: u64,
    pub waiting_summary: String,
    #[serde(default)]
    pub memo: BTreeMap<String, String>,
    #[serde(default)]
    pub search_attributes: BTreeMap<String, Value>,
}

#[derive(Clone, Debug, Serialize)]
pub struct ExecutionsListResponse {
    pub ok: bool,
    pub namespace: String,
    pub namespaces: Vec<String>,
    pub total_matching: usize,
    pub counts_by_status: BTreeMap<String, usize>,
    pub workflow_types: Vec<String>,
    pub task_queues: Vec<String>,
    pub executions: Vec<ExecutionListItem>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_page_token: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

#[derive(Clone, Debug)]
pub enum VisibilityEvent {
    UpsertExecution(Box<ExecutionListItem>),
    PatchExecution {
        namespace: String,
        workflow_id: String,
        run_id: String,
        status: Option<String>,
        residency: Option<String>,
        step_count: Option<u32>,
        total_branches: Option<u32>,
        close_time_ms: Option<Option<u64>>,
        last_active_ms: u64,
        waiting_summary: Option<String>,
        memo_replace: Option<BTreeMap<String, String>>,
        sa_replace: Option<BTreeMap<String, Value>>,
    },
    DeleteExecution {
        namespace: String,
        workflow_id: String,
        run_id: String,
    },
    ReconcileShard {
        shard_id: u32,
        items: Vec<ExecutionListItem>,
    },
}

#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
enum LegacyPersistedLogEntry {
    Upsert {
        item: Box<ExecutionListItem>,
    },
    Delete {
        namespace: String,
        workflow_id: String,
        run_id: String,
    },
}

#[derive(Clone, Debug, Default)]
pub struct VisibilityQuery {
    pub namespace: String,
    pub status: String,
    pub workflow_type: String,
    pub task_queue: String,
    pub include_branches: bool,
    pub search: String,
    pub sql_query: String,
    pub limit: usize,
    pub offset: usize,
}

// ============================================================================
// Keyset Cursor Encoding `(start_time_ms DESC, run_id DESC)`
// ============================================================================

#[derive(Serialize, Deserialize)]
struct KeysetCursor {
    v: u8,
    s: u64,
    r: String,
}

pub fn encode_visibility_page_token(start_time_ms: u64, run_id: &str) -> String {
    let payload = KeysetCursor {
        v: 1,
        s: start_time_ms,
        r: run_id.to_string(),
    };
    let bytes = serde_json::to_vec(&payload).unwrap_or_default();
    URL_SAFE_NO_PAD.encode(bytes)
}

pub fn decode_visibility_page_token(token: &str) -> Result<(u64, String), String> {
    let trimmed = token.trim();
    let raw = URL_SAFE_NO_PAD
        .decode(trimmed)
        .map_err(|_| "invalid next_page_token encoding".to_string())?;
    let parsed: KeysetCursor =
        serde_json::from_slice(&raw).map_err(|_| "malformed next_page_token cursor".to_string())?;
    if parsed.v != 1 {
        return Err("unsupported next_page_token version".to_string());
    }
    Ok((parsed.s, parsed.r))
}

// ============================================================================
// Temporal Visibility Query Lexer + Recursive-Descent AST + SQLite Compiler
// ============================================================================

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CmpOp {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}

impl CmpOp {
    #[inline]
    fn sql_symbol(self) -> &'static str {
        match self {
            Self::Eq => "=",
            Self::Ne => "!=",
            Self::Lt => "<",
            Self::Le => "<=",
            Self::Gt => ">",
            Self::Ge => ">=",
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum VisLiteral {
    Str(String),
    Int(i64),
    Float(f64),
    Bool(bool),
}

#[derive(Clone, Debug, PartialEq)]
pub enum VisExpr {
    And(Box<VisExpr>, Box<VisExpr>),
    Or(Box<VisExpr>, Box<VisExpr>),
    Not(Box<VisExpr>),
    Compare {
        field: String,
        op: CmpOp,
        val: VisLiteral,
    },
    In {
        field: String,
        negated: bool,
        vals: Vec<VisLiteral>,
    },
    Between {
        field: String,
        negated: bool,
        low: VisLiteral,
        high: VisLiteral,
    },
    StartsWith {
        field: String,
        prefix: String,
    },
    Like {
        field: String,
        negated: bool,
        pattern: String,
    },
    IsNull {
        field: String,
        negated: bool,
    },
}

#[derive(Clone, Debug, PartialEq)]
enum Token {
    LParen,
    RParen,
    Comma,
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    And,
    Or,
    Not,
    In,
    Between,
    StartsWith,
    Like,
    Is,
    Null,
    Order,
    By,
    Asc,
    Desc,
    Str(String),
    Int(i64),
    Float(f64),
    Bool(bool),
    Ident(String),
}

fn lex_visibility_query(input: &str) -> Result<Vec<Token>, String> {
    if input.contains('\0') {
        return Err("NUL byte is not allowed in visibility query".to_string());
    }
    let mut tokens = Vec::new();
    let chars: Vec<char> = input.chars().collect();
    let n = chars.len();
    let mut i = 0usize;

    while i < n {
        let ch = chars[i];
        if ch.is_whitespace() {
            i += 1;
            continue;
        }
        match ch {
            '(' => {
                tokens.push(Token::LParen);
                i += 1;
            }
            ')' => {
                tokens.push(Token::RParen);
                i += 1;
            }
            ',' => {
                tokens.push(Token::Comma);
                i += 1;
            }
            '=' => {
                tokens.push(Token::Eq);
                i += 1;
            }
            '!' => {
                if i + 1 < n && chars[i + 1] == '=' {
                    tokens.push(Token::Ne);
                    i += 2;
                } else {
                    return Err("unexpected '!' (use '!=' or 'NOT')".to_string());
                }
            }
            '<' => {
                if i + 1 < n && chars[i + 1] == '=' {
                    tokens.push(Token::Le);
                    i += 2;
                } else if i + 1 < n && chars[i + 1] == '>' {
                    tokens.push(Token::Ne);
                    i += 2;
                } else {
                    tokens.push(Token::Lt);
                    i += 1;
                }
            }
            '>' => {
                if i + 1 < n && chars[i + 1] == '=' {
                    tokens.push(Token::Ge);
                    i += 2;
                } else {
                    tokens.push(Token::Gt);
                    i += 1;
                }
            }
            '\'' | '"' => {
                let quote = ch;
                i += 1;
                let mut s = String::new();
                let mut closed = false;
                while i < n {
                    let c = chars[i];
                    if c == '\\' {
                        if i + 1 >= n {
                            return Err(
                                "unterminated escape sequence in string literal".to_string()
                            );
                        }
                        let next = chars[i + 1];
                        match next {
                            'n' => s.push('\n'),
                            'r' => s.push('\r'),
                            't' => s.push('\t'),
                            other => s.push(other),
                        }
                        i += 2;
                        continue;
                    }
                    if c == quote {
                        if i + 1 < n && chars[i + 1] == quote {
                            s.push(quote);
                            i += 2;
                            continue;
                        }
                        i += 1;
                        closed = true;
                        break;
                    }
                    s.push(c);
                    i += 1;
                }
                if !closed {
                    return Err(format!(
                        "unterminated {quote} string literal in visibility query"
                    ));
                }
                tokens.push(Token::Str(s));
            }
            '`' => {
                i += 1;
                let mut ident = String::new();
                let mut closed = false;
                while i < n {
                    if chars[i] == '`' {
                        if i + 1 < n && chars[i + 1] == '`' {
                            ident.push('`');
                            i += 2;
                            continue;
                        }
                        i += 1;
                        closed = true;
                        break;
                    }
                    ident.push(chars[i]);
                    i += 1;
                }
                if !closed || ident.trim().is_empty() {
                    return Err("invalid or unterminated backtick identifier".to_string());
                }
                tokens.push(Token::Ident(ident));
            }
            c if c.is_ascii_digit()
                || ((c == '-' || c == '+') && i + 1 < n && chars[i + 1].is_ascii_digit()) =>
            {
                let start = i;
                if chars[i] == '-' || chars[i] == '+' {
                    i += 1;
                }
                while i < n && chars[i].is_ascii_digit() {
                    i += 1;
                }
                let mut is_float = false;
                if i < n && chars[i] == '.' {
                    is_float = true;
                    i += 1;
                    if i >= n || !chars[i].is_ascii_digit() {
                        return Err(
                            "malformed floating-point number in visibility query".to_string()
                        );
                    }
                    while i < n && chars[i].is_ascii_digit() {
                        i += 1;
                    }
                }
                if i < n && (chars[i] == 'e' || chars[i] == 'E') {
                    is_float = true;
                    i += 1;
                    if i < n && (chars[i] == '+' || chars[i] == '-') {
                        i += 1;
                    }
                    if i >= n || !chars[i].is_ascii_digit() {
                        return Err("malformed exponent in visibility query".to_string());
                    }
                    while i < n && chars[i].is_ascii_digit() {
                        i += 1;
                    }
                }
                if i < n && (chars[i].is_ascii_alphabetic() || chars[i] == '_') {
                    return Err(
                        "invalid bare token starting with digits (quote timestamps/strings)"
                            .to_string(),
                    );
                }
                let num_str: String = chars[start..i].iter().collect();
                if is_float {
                    let f = num_str
                        .parse::<f64>()
                        .map_err(|_| format!("invalid float literal '{num_str}'"))?;
                    if !f.is_finite() {
                        return Err(format!("non-finite float literal '{num_str}'"));
                    }
                    tokens.push(Token::Float(f));
                } else {
                    let v = num_str
                        .parse::<i64>()
                        .map_err(|_| format!("integer literal out of range '{num_str}'"))?;
                    tokens.push(Token::Int(v));
                }
            }
            c if c.is_ascii_alphabetic() || c == '_' => {
                let start = i;
                while i < n
                    && (chars[i].is_ascii_alphanumeric() || chars[i] == '_' || chars[i] == '.')
                {
                    i += 1;
                }
                let word: String = chars[start..i].iter().collect();
                let tok = match word.to_ascii_uppercase().as_str() {
                    "AND" => Token::And,
                    "OR" => Token::Or,
                    "NOT" => Token::Not,
                    "IN" => Token::In,
                    "BETWEEN" => Token::Between,
                    "STARTS_WITH" => Token::StartsWith,
                    "LIKE" => Token::Like,
                    "IS" => Token::Is,
                    "NULL" => Token::Null,
                    "TRUE" => Token::Bool(true),
                    "FALSE" => Token::Bool(false),
                    "ORDER" => Token::Order,
                    "BY" => Token::By,
                    "ASC" => Token::Asc,
                    "DESC" => Token::Desc,
                    _ => Token::Ident(word),
                };
                tokens.push(tok);
            }
            other => {
                return Err(format!(
                    "unexpected character '{other}' in visibility query"
                ));
            }
        }
        if tokens.len() > MAX_SQL_AST_TOKENS {
            return Err("visibility query exceeds maximum token limit (2048)".to_string());
        }
    }

    Ok(tokens)
}

const MAX_SQL_AST_TOKENS: usize = 2048;
const MAX_SQL_AST_DEPTH: usize = 32;
const MAX_SQL_IN_LIST_ITEMS: usize = 256;
const MAX_CLOSED_VISIBILITY_ROWS: i64 = 50_000;

struct AstParser {
    tokens: Vec<Token>,
    pos: usize,
    depth: usize,
}

impl AstParser {
    fn peek(&self) -> Option<&Token> {
        self.tokens.get(self.pos)
    }

    fn next(&mut self) -> Option<Token> {
        if self.pos < self.tokens.len() {
            let t = self.tokens[self.pos].clone();
            self.pos += 1;
            Some(t)
        } else {
            None
        }
    }

    fn parse_or(&mut self) -> Result<VisExpr, String> {
        let mut lhs = self.parse_and()?;
        while matches!(self.peek(), Some(Token::Or)) {
            self.next();
            let rhs = self.parse_and()?;
            lhs = VisExpr::Or(Box::new(lhs), Box::new(rhs));
        }
        Ok(lhs)
    }

    fn parse_and(&mut self) -> Result<VisExpr, String> {
        let mut lhs = self.parse_not()?;
        while matches!(self.peek(), Some(Token::And)) {
            self.next();
            let rhs = self.parse_not()?;
            lhs = VisExpr::And(Box::new(lhs), Box::new(rhs));
        }
        Ok(lhs)
    }

    fn parse_not(&mut self) -> Result<VisExpr, String> {
        if matches!(self.peek(), Some(Token::Not)) {
            if self.depth >= MAX_SQL_AST_DEPTH {
                return Err(
                    "visibility query exceeds maximum expression nesting depth (32)".to_string(),
                );
            }
            self.next();
            self.depth += 1;
            let inner_res = self.parse_not();
            self.depth -= 1;
            Ok(VisExpr::Not(Box::new(inner_res?)))
        } else {
            self.parse_primary()
        }
    }

    fn parse_primary(&mut self) -> Result<VisExpr, String> {
        if matches!(self.peek(), Some(Token::LParen)) {
            if self.depth >= MAX_SQL_AST_DEPTH {
                return Err(
                    "visibility query exceeds maximum parenthesis nesting depth (32)".to_string(),
                );
            }
            self.next();
            self.depth += 1;
            let expr_res = self.parse_or();
            self.depth -= 1;
            let expr = expr_res?;
            match self.next() {
                Some(Token::RParen) => return Ok(expr),
                other => {
                    return Err(format!(
                        "expected closing ')', found {}",
                        describe_opt_token(other.as_ref())
                    ));
                }
            }
        }

        let field = match self.next() {
            Some(Token::Ident(f)) => f,
            other => {
                return Err(format!(
                    "expected field identifier or '(', found {}",
                    describe_opt_token(other.as_ref())
                ));
            }
        };

        match self.next() {
            Some(Token::Eq) => Ok(VisExpr::Compare {
                field,
                op: CmpOp::Eq,
                val: self.parse_literal()?,
            }),
            Some(Token::Ne) => Ok(VisExpr::Compare {
                field,
                op: CmpOp::Ne,
                val: self.parse_literal()?,
            }),
            Some(Token::Lt) => Ok(VisExpr::Compare {
                field,
                op: CmpOp::Lt,
                val: self.parse_literal()?,
            }),
            Some(Token::Le) => Ok(VisExpr::Compare {
                field,
                op: CmpOp::Le,
                val: self.parse_literal()?,
            }),
            Some(Token::Gt) => Ok(VisExpr::Compare {
                field,
                op: CmpOp::Gt,
                val: self.parse_literal()?,
            }),
            Some(Token::Ge) => Ok(VisExpr::Compare {
                field,
                op: CmpOp::Ge,
                val: self.parse_literal()?,
            }),
            Some(Token::In) => {
                let vals = self.parse_in_list()?;
                Ok(VisExpr::In {
                    field,
                    negated: false,
                    vals,
                })
            }
            Some(Token::Between) => {
                let low = self.parse_literal()?;
                if !matches!(self.next(), Some(Token::And)) {
                    return Err(format!("expected 'AND' in BETWEEN predicate for '{field}'"));
                }
                let high = self.parse_literal()?;
                Ok(VisExpr::Between {
                    field,
                    negated: false,
                    low,
                    high,
                })
            }
            Some(Token::StartsWith) => match self.next() {
                Some(Token::Str(prefix)) => Ok(VisExpr::StartsWith { field, prefix }),
                other => Err(format!(
                    "STARTS_WITH requires a quoted string prefix, found {}",
                    describe_opt_token(other.as_ref())
                )),
            },
            Some(Token::Like) => match self.next() {
                Some(Token::Str(pattern)) => Ok(VisExpr::Like {
                    field,
                    negated: false,
                    pattern,
                }),
                other => Err(format!(
                    "LIKE requires a quoted string pattern, found {}",
                    describe_opt_token(other.as_ref())
                )),
            },
            Some(Token::Not) => match self.next() {
                Some(Token::In) => {
                    let vals = self.parse_in_list()?;
                    Ok(VisExpr::In {
                        field,
                        negated: true,
                        vals,
                    })
                }
                Some(Token::Between) => {
                    let low = self.parse_literal()?;
                    if !matches!(self.next(), Some(Token::And)) {
                        return Err(format!(
                            "expected 'AND' in NOT BETWEEN predicate for '{field}'"
                        ));
                    }
                    let high = self.parse_literal()?;
                    Ok(VisExpr::Between {
                        field,
                        negated: true,
                        low,
                        high,
                    })
                }
                Some(Token::Like) => match self.next() {
                    Some(Token::Str(pattern)) => Ok(VisExpr::Like {
                        field,
                        negated: true,
                        pattern,
                    }),
                    other => Err(format!(
                        "NOT LIKE requires a quoted string pattern, found {}",
                        describe_opt_token(other.as_ref())
                    )),
                },
                other => Err(format!(
                    "expected IN, BETWEEN, or LIKE after '{field} NOT', found {}",
                    describe_opt_token(other.as_ref())
                )),
            },
            Some(Token::Is) => {
                if matches!(self.peek(), Some(Token::Not)) {
                    self.next();
                    if !matches!(self.next(), Some(Token::Null)) {
                        return Err(format!("expected NULL after '{field} IS NOT'"));
                    }
                    Ok(VisExpr::IsNull {
                        field,
                        negated: true,
                    })
                } else if matches!(self.next(), Some(Token::Null)) {
                    Ok(VisExpr::IsNull {
                        field,
                        negated: false,
                    })
                } else {
                    Err(format!("expected NULL or NOT NULL after '{field} IS'"))
                }
            }
            other => Err(format!(
                "expected comparison operator after '{field}', found {}",
                describe_opt_token(other.as_ref())
            )),
        }
    }

    fn parse_literal(&mut self) -> Result<VisLiteral, String> {
        match self.next() {
            Some(Token::Str(s)) => Ok(VisLiteral::Str(s)),
            Some(Token::Int(i)) => Ok(VisLiteral::Int(i)),
            Some(Token::Float(f)) => Ok(VisLiteral::Float(f)),
            Some(Token::Bool(b)) => Ok(VisLiteral::Bool(b)),
            // Allow unquoted status enum names like `ExecutionStatus = Running`:
            Some(Token::Ident(id)) => Ok(VisLiteral::Str(id)),
            other => Err(format!(
                "expected literal value, found {}",
                describe_opt_token(other.as_ref())
            )),
        }
    }

    fn parse_in_list(&mut self) -> Result<Vec<VisLiteral>, String> {
        if !matches!(self.next(), Some(Token::LParen)) {
            return Err("expected '(' after IN".to_string());
        }
        let mut items = Vec::new();
        if matches!(self.peek(), Some(Token::RParen)) {
            return Err("IN (...) list must contain at least one value".to_string());
        }
        loop {
            if items.len() >= MAX_SQL_IN_LIST_ITEMS {
                return Err("IN (...) list exceeds maximum item count (256)".to_string());
            }
            items.push(self.parse_literal()?);
            match self.next() {
                Some(Token::Comma) => continue,
                Some(Token::RParen) => break,
                other => {
                    return Err(format!(
                        "expected ',' or ')' in IN list, found {}",
                        describe_opt_token(other.as_ref())
                    ));
                }
            }
        }
        Ok(items)
    }

    fn consume_optional_order_by(&mut self) -> Result<(), String> {
        if matches!(self.peek(), Some(Token::Order)) {
            self.next();
            if !matches!(self.next(), Some(Token::By)) {
                return Err("expected 'BY' after 'ORDER'".to_string());
            }
            match self.next() {
                Some(Token::Ident(_)) => {}
                other => {
                    return Err(format!(
                        "expected field name after 'ORDER BY', found {}",
                        describe_opt_token(other.as_ref())
                    ));
                }
            }
            if matches!(self.peek(), Some(Token::Asc | Token::Desc)) {
                self.next();
            }
        }
        Ok(())
    }
}

fn describe_opt_token(tok: Option<&Token>) -> String {
    match tok {
        Some(t) => format!("{t:?}"),
        None => "end of query".to_string(),
    }
}

pub fn parse_visibility_ast(raw_query: &str) -> Result<Option<VisExpr>, String> {
    let trimmed = raw_query.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    let tokens = lex_visibility_query(trimmed)?;
    if tokens.is_empty() {
        return Ok(None);
    }
    let mut parser = AstParser {
        tokens,
        pos: 0,
        depth: 0,
    };
    if matches!(parser.peek(), Some(Token::Order)) {
        parser.consume_optional_order_by()?;
        if parser.pos != parser.tokens.len() {
            return Err(format!(
                "unexpected trailing token {:?}",
                parser.tokens[parser.pos]
            ));
        }
        return Ok(None);
    }
    let ast = parser.parse_or()?;
    parser.consume_optional_order_by()?;
    if parser.pos != parser.tokens.len() {
        return Err(format!(
            "unexpected trailing token {:?}",
            parser.tokens[parser.pos]
        ));
    }
    Ok(Some(ast))
}

#[derive(Clone, Copy)]
enum BuiltinField {
    Text {
        col: &'static str,
        empty_is_null: bool,
    },
    Status,
    Timestamp {
        col: &'static str,
        nullable: bool,
    },
    Integer {
        col: &'static str,
    },
}

fn resolve_builtin_field(field: &str) -> Option<BuiltinField> {
    match field.to_ascii_lowercase().as_str() {
        "workflowid" => Some(BuiltinField::Text {
            col: "e.workflow_id",
            empty_is_null: false,
        }),
        "runid" => Some(BuiltinField::Text {
            col: "e.run_id",
            empty_is_null: false,
        }),
        "workflowtype" => Some(BuiltinField::Text {
            col: "e.workflow_type",
            empty_is_null: false,
        }),
        "taskqueue" => Some(BuiltinField::Text {
            col: "e.task_queue",
            empty_is_null: false,
        }),
        "rootworkflowid" => Some(BuiltinField::Text {
            col: "e.root_workflow_id",
            empty_is_null: false,
        }),
        "residency" => Some(BuiltinField::Text {
            col: "e.residency",
            empty_is_null: false,
        }),
        "parentworkflowid" => Some(BuiltinField::Text {
            col: "e.parent_workflow_id",
            empty_is_null: true,
        }),
        "parentrunid" => Some(BuiltinField::Text {
            col: "e.parent_run_id",
            empty_is_null: true,
        }),
        "parentnamespace" => Some(BuiltinField::Text {
            col: "e.parent_namespace",
            empty_is_null: true,
        }),
        "executionstatus" | "status" => Some(BuiltinField::Status),
        "starttime" => Some(BuiltinField::Timestamp {
            col: "e.start_time_ms",
            nullable: false,
        }),
        "closetime" => Some(BuiltinField::Timestamp {
            col: "e.close_time_ms",
            nullable: true,
        }),
        "executiontime" => Some(BuiltinField::Timestamp {
            col: "e.execution_time_ms",
            nullable: false,
        }),
        "historylength" | "stepcount" => Some(BuiltinField::Integer {
            col: "e.history_length",
        }),
        "historysizebytes" => Some(BuiltinField::Integer {
            col: "e.history_size_bytes",
        }),
        "executionduration" | "durationms" => Some(BuiltinField::Integer {
            col: "e.duration_ms",
        }),
        "shardid" => Some(BuiltinField::Integer { col: "e.shard_id" }),
        "branchid" => Some(BuiltinField::Integer { col: "e.branch_id" }),
        "statetransitioncount" => Some(BuiltinField::Integer {
            col: "e.state_transition_count",
        }),
        _ => None,
    }
}

fn normalize_status_strict(lit: &VisLiteral) -> Result<&'static str, String> {
    let raw = match lit {
        VisLiteral::Int(i) => match *i {
            1 => return Ok("Running"),
            2 => return Ok("Completed"),
            3 => return Ok("Failed"),
            4 => return Ok("Canceled"),
            5 => return Ok("Terminated"),
            6 => return Ok("ContinuedAsNew"),
            7 => return Ok("TimedOut"),
            8 => return Ok("Paused"),
            other => return Err(format!("unknown ExecutionStatus code {other}")),
        },
        VisLiteral::Str(s) => s.trim(),
        other => return Err(format!("invalid ExecutionStatus value {other:?}")),
    };
    match raw.to_ascii_lowercase().as_str() {
        "1" | "running" | "workflow_execution_status_running" => Ok("Running"),
        "2" | "completed" | "workflow_execution_status_completed" => Ok("Completed"),
        "3" | "failed" | "workflow_execution_status_failed" => Ok("Failed"),
        "4" | "canceled" | "cancelled" | "workflow_execution_status_canceled" => Ok("Canceled"),
        "5" | "terminated" | "workflow_execution_status_terminated" => Ok("Terminated"),
        "6"
        | "continuedasnew"
        | "continued_as_new"
        | "workflow_execution_status_continued_as_new" => Ok("ContinuedAsNew"),
        "7" | "timedout" | "timed_out" | "workflow_execution_status_timed_out" => Ok("TimedOut"),
        "8" | "paused" | "workflow_execution_status_paused" => Ok("Paused"),
        "coldsleeping" | "cold_sleeping" | "cold" => Ok("ColdSleeping"),
        "pruned" => Ok("Pruned"),
        _ => Err(format!("unknown ExecutionStatus '{raw}'")),
    }
}

fn literal_to_timestamp_ms(lit: &VisLiteral, field: &str) -> Result<i64, String> {
    match lit {
        VisLiteral::Int(v) if *v >= 0 => Ok(*v),
        VisLiteral::Int(v) => Err(format!("negative timestamp {v} for '{field}'")),
        VisLiteral::Str(s) => {
            let t = s.trim();
            if !t.is_empty() && t.bytes().all(|b| b.is_ascii_digit()) {
                return t
                    .parse::<i64>()
                    .map_err(|_| format!("timestamp integer overflow for '{field}'"));
            }
            let ms = parse_rfc3339_to_ms(t).ok_or_else(|| {
                format!(
                    "invalid RFC3339 timestamp '{s}' for '{field}' (must be valid calendar date with Z or +-HH:MM offset)"
                )
            })?;
            i64::try_from(ms).map_err(|_| format!("timestamp out of range for '{field}'"))
        }
        other => Err(format!("invalid timestamp literal {other:?} for '{field}'")),
    }
}

fn literal_to_i64(lit: &VisLiteral, field: &str) -> Result<i64, String> {
    match lit {
        VisLiteral::Int(v) => Ok(*v),
        VisLiteral::Str(s) => s
            .trim()
            .parse::<i64>()
            .map_err(|_| format!("expected integer literal for '{field}', got '{s}'")),
        other => Err(format!(
            "expected integer literal for '{field}', got {other:?}"
        )),
    }
}

fn literal_to_string(lit: &VisLiteral) -> String {
    match lit {
        VisLiteral::Str(s) => s.clone(),
        VisLiteral::Int(i) => i.to_string(),
        VisLiteral::Float(f) => f.to_string(),
        VisLiteral::Bool(b) => b.to_string(),
    }
}

struct SqlBuilder<'a> {
    params: Vec<SqlValue>,
    known_sa_check: Option<&'a dyn Fn(&str) -> bool>,
}

impl<'a> SqlBuilder<'a> {
    fn new_with_sa_check(known_sa_check: Option<&'a dyn Fn(&str) -> bool>) -> Self {
        Self {
            params: Vec::new(),
            known_sa_check,
        }
    }

    #[inline]
    fn ensure_known_custom_sa(&self, field: &str) -> Result<(), String> {
        if crate::edge::visibility_filter::is_builtin_or_default_search_attribute(field) {
            return Ok(());
        }
        if let Some(chk) = self.known_sa_check {
            if !chk(field) {
                return Err(format!(
                    "invalid visibility query: unknown search attribute '{field}'"
                ));
            }
        }
        Ok(())
    }

    fn push_param(&mut self, val: SqlValue) -> String {
        self.params.push(val);
        format!("?{}", self.params.len())
    }

    fn emit_status_eq(&mut self, norm_status: &'static str) -> String {
        if norm_status == "Running" {
            "(e.status = 'Running' OR e.status = 'ColdSleeping')".to_string()
        } else if norm_status == "ColdSleeping" {
            "(e.status = 'ColdSleeping' OR e.residency = 'Cold')".to_string()
        } else {
            let p = self.push_param(SqlValue::Text(norm_status.to_string()));
            format!("e.status = {p}")
        }
    }

    fn emit_starts_with_col(&mut self, col_expr: &str, prefix: &str) -> String {
        if prefix.is_empty() {
            return format!("{col_expr} IS NOT NULL");
        }
        let char_len = prefix.chars().count() as i64;
        let p_pref = self.push_param(SqlValue::Text(prefix.to_string()));
        let p_len = self.push_param(SqlValue::Integer(char_len));
        format!("({col_expr} >= {p_pref} AND substr({col_expr}, 1, {p_len}) = {p_pref})")
    }

    fn compile_expr(&mut self, expr: &VisExpr) -> Result<String, String> {
        match expr {
            VisExpr::And(a, b) => {
                let sa = self.compile_expr(a)?;
                let sb = self.compile_expr(b)?;
                Ok(format!("({sa} AND {sb})"))
            }
            VisExpr::Or(a, b) => {
                let sa = self.compile_expr(a)?;
                let sb = self.compile_expr(b)?;
                Ok(format!("({sa} OR {sb})"))
            }
            VisExpr::Not(inner) => {
                let s = self.compile_expr(inner)?;
                Ok(format!("(NOT {s})"))
            }
            VisExpr::IsNull { field, negated } => {
                if let Some(bf) = resolve_builtin_field(field) {
                    let sql = match bf {
                        BuiltinField::Text {
                            col,
                            empty_is_null: true,
                        } => {
                            if *negated {
                                format!("({col} IS NOT NULL AND {col} != '')")
                            } else {
                                format!("({col} IS NULL OR {col} = '')")
                            }
                        }
                        BuiltinField::Text {
                            col,
                            empty_is_null: false,
                        } => {
                            if *negated {
                                format!("{col} IS NOT NULL")
                            } else {
                                format!("{col} IS NULL")
                            }
                        }
                        BuiltinField::Status => {
                            if *negated {
                                "1 = 1".to_string()
                            } else {
                                "1 = 0".to_string()
                            }
                        }
                        BuiltinField::Timestamp { col, nullable } => {
                            if nullable {
                                if *negated {
                                    format!("{col} IS NOT NULL")
                                } else {
                                    format!("{col} IS NULL")
                                }
                            } else if *negated {
                                "1 = 1".to_string()
                            } else {
                                "1 = 0".to_string()
                            }
                        }
                        BuiltinField::Integer { col } => {
                            if *negated {
                                format!("{col} IS NOT NULL")
                            } else {
                                format!("{col} IS NULL")
                            }
                        }
                    };
                    Ok(sql)
                } else {
                    self.ensure_known_custom_sa(field)?;
                    let p_attr = self.push_param(SqlValue::Text(field.clone()));
                    let exists = format!(
                        "EXISTS (SELECT 1 FROM search_attr_index sa WHERE sa.namespace = e.namespace AND sa.workflow_id = e.workflow_id AND sa.run_id = e.run_id AND sa.attr_name = {p_attr})"
                    );
                    if *negated {
                        Ok(exists)
                    } else {
                        Ok(format!("(NOT {exists})"))
                    }
                }
            }
            VisExpr::StartsWith { field, prefix } => {
                if let Some(bf) = resolve_builtin_field(field) {
                    match bf {
                        BuiltinField::Text { col, .. } => {
                            Ok(self.emit_starts_with_col(col, prefix))
                        }
                        _ => Err(format!(
                            "STARTS_WITH is not supported on non-text field '{field}'"
                        )),
                    }
                } else {
                    self.ensure_known_custom_sa(field)?;
                    let p_attr = self.push_param(SqlValue::Text(field.clone()));
                    let cond = self.emit_starts_with_col("sa.val_text", prefix);
                    Ok(format!(
                        "EXISTS (SELECT 1 FROM search_attr_index sa WHERE sa.namespace = e.namespace AND sa.workflow_id = e.workflow_id AND sa.run_id = e.run_id AND sa.attr_name = {p_attr} AND {cond})"
                    ))
                }
            }
            VisExpr::Like {
                field,
                negated,
                pattern,
            } => {
                let kw = if *negated { "NOT LIKE" } else { "LIKE" };
                if let Some(bf) = resolve_builtin_field(field) {
                    match bf {
                        BuiltinField::Text { col, .. } => {
                            let p = self.push_param(SqlValue::Text(pattern.clone()));
                            Ok(format!("({col} {kw} {p})"))
                        }
                        _ => Err(format!("LIKE is not supported on non-text field '{field}'")),
                    }
                } else {
                    self.ensure_known_custom_sa(field)?;
                    let p_attr = self.push_param(SqlValue::Text(field.clone()));
                    let p_pat = self.push_param(SqlValue::Text(pattern.clone()));
                    let pos_exists = format!(
                        "EXISTS (SELECT 1 FROM search_attr_index sa WHERE sa.namespace = e.namespace AND sa.workflow_id = e.workflow_id AND sa.run_id = e.run_id AND sa.attr_name = {p_attr} AND sa.val_text LIKE {p_pat})"
                    );
                    if *negated {
                        Ok(format!(
                            "(EXISTS (SELECT 1 FROM search_attr_index sa WHERE sa.namespace = e.namespace AND sa.workflow_id = e.workflow_id AND sa.run_id = e.run_id AND sa.attr_name = {p_attr}) AND NOT {pos_exists})"
                        ))
                    } else {
                        Ok(pos_exists)
                    }
                }
            }
            VisExpr::Between {
                field,
                negated,
                low,
                high,
            } => {
                let inner = if let Some(bf) = resolve_builtin_field(field) {
                    match bf {
                        BuiltinField::Timestamp { col, .. } => {
                            let lo = literal_to_timestamp_ms(low, field)?;
                            let hi = literal_to_timestamp_ms(high, field)?;
                            let p1 = self.push_param(SqlValue::Integer(lo));
                            let p2 = self.push_param(SqlValue::Integer(hi));
                            format!("({col} >= {p1} AND {col} <= {p2})")
                        }
                        BuiltinField::Integer { col } => {
                            let lo = literal_to_i64(low, field)?;
                            let hi = literal_to_i64(high, field)?;
                            let p1 = self.push_param(SqlValue::Integer(lo));
                            let p2 = self.push_param(SqlValue::Integer(hi));
                            format!("({col} >= {p1} AND {col} <= {p2})")
                        }
                        BuiltinField::Text { col, .. } => {
                            let p1 = self.push_param(SqlValue::Text(literal_to_string(low)));
                            let p2 = self.push_param(SqlValue::Text(literal_to_string(high)));
                            format!("({col} >= {p1} AND {col} <= {p2})")
                        }
                        BuiltinField::Status => {
                            return Err("BETWEEN is not supported on ExecutionStatus".to_string());
                        }
                    }
                } else {
                    self.compile_custom_sa_between(field, low, high)?
                };
                if *negated {
                    Ok(format!("(NOT {inner})"))
                } else {
                    Ok(inner)
                }
            }
            VisExpr::In {
                field,
                negated,
                vals,
            } => {
                let mut parts = Vec::with_capacity(vals.len());
                for v in vals {
                    let sub = self.compile_expr(&VisExpr::Compare {
                        field: field.clone(),
                        op: CmpOp::Eq,
                        val: v.clone(),
                    })?;
                    parts.push(sub);
                }
                let joined = format!("({})", parts.join(" OR "));
                if *negated {
                    Ok(format!("(NOT {joined})"))
                } else {
                    Ok(joined)
                }
            }
            VisExpr::Compare { field, op, val } => {
                if let Some(bf) = resolve_builtin_field(field) {
                    match bf {
                        BuiltinField::Status => {
                            let norm = normalize_status_strict(val)?;
                            let eq_sql = self.emit_status_eq(norm);
                            match op {
                                CmpOp::Eq => Ok(eq_sql),
                                CmpOp::Ne => Ok(format!("(NOT {eq_sql})")),
                                _ => Err(format!(
                                    "operator '{}' is not supported on ExecutionStatus",
                                    op.sql_symbol()
                                )),
                            }
                        }
                        BuiltinField::Timestamp { col, .. } => {
                            let ts = literal_to_timestamp_ms(val, field)?;
                            let p = self.push_param(SqlValue::Integer(ts));
                            Ok(format!("({col} {} {p})", op.sql_symbol()))
                        }
                        BuiltinField::Integer { col } => {
                            let n = literal_to_i64(val, field)?;
                            let p = self.push_param(SqlValue::Integer(n));
                            Ok(format!("({col} {} {p})", op.sql_symbol()))
                        }
                        BuiltinField::Text { col, empty_is_null } => {
                            let s = literal_to_string(val);
                            let p = self.push_param(SqlValue::Text(s));
                            if empty_is_null && *op == CmpOp::Ne {
                                Ok(format!("({col} != {p})"))
                            } else {
                                Ok(format!("({col} {} {p})", op.sql_symbol()))
                            }
                        }
                    }
                } else {
                    self.compile_custom_sa_compare(field, *op, val)
                }
            }
        }
    }

    fn compile_custom_sa_between(
        &mut self,
        field: &str,
        low: &VisLiteral,
        high: &VisLiteral,
    ) -> Result<String, String> {
        self.ensure_known_custom_sa(field)?;
        let p_attr = self.push_param(SqlValue::Text(field.to_string()));
        match (low, high) {
            (
                VisLiteral::Int(_) | VisLiteral::Float(_),
                VisLiteral::Int(_) | VisLiteral::Float(_),
            ) => {
                let lo = match low {
                    VisLiteral::Int(i) => *i as f64,
                    VisLiteral::Float(f) => *f,
                    _ => unreachable!(),
                };
                let hi = match high {
                    VisLiteral::Int(i) => *i as f64,
                    VisLiteral::Float(f) => *f,
                    _ => unreachable!(),
                };
                let p1 = self.push_param(SqlValue::Real(lo));
                let p2 = self.push_param(SqlValue::Real(hi));
                Ok(format!(
                    "EXISTS (SELECT 1 FROM search_attr_index sa WHERE sa.namespace = e.namespace AND sa.workflow_id = e.workflow_id AND sa.run_id = e.run_id AND sa.attr_name = {p_attr} AND sa.val_num >= {p1} AND sa.val_num <= {p2})"
                ))
            }
            (VisLiteral::Str(s1), VisLiteral::Str(s2)) => {
                let p1 = self.push_param(SqlValue::Text(s1.clone()));
                let p2 = self.push_param(SqlValue::Text(s2.clone()));
                Ok(format!(
                    "EXISTS (SELECT 1 FROM search_attr_index sa WHERE sa.namespace = e.namespace AND sa.workflow_id = e.workflow_id AND sa.run_id = e.run_id AND sa.attr_name = {p_attr} AND sa.val_text >= {p1} AND sa.val_text <= {p2})"
                ))
            }
            _ => Err(format!(
                "incompatible BETWEEN bounds for custom search attribute '{field}'"
            )),
        }
    }

    fn compile_custom_sa_compare(
        &mut self,
        field: &str,
        op: CmpOp,
        val: &VisLiteral,
    ) -> Result<String, String> {
        self.ensure_known_custom_sa(field)?;
        let p_attr = self.push_param(SqlValue::Text(field.to_string()));
        if op == CmpOp::Ne {
            let eq_cond = self.compile_custom_sa_compare(field, CmpOp::Eq, val)?;
            return Ok(format!(
                "(EXISTS (SELECT 1 FROM search_attr_index sa WHERE sa.namespace = e.namespace AND sa.workflow_id = e.workflow_id AND sa.run_id = e.run_id AND sa.attr_name = {p_attr}) AND NOT {eq_cond})"
            ));
        }

        let sym = op.sql_symbol();
        match val {
            VisLiteral::Int(i) => {
                let p_num = self.push_param(SqlValue::Real(*i as f64));
                Ok(format!(
                    "EXISTS (SELECT 1 FROM search_attr_index sa WHERE sa.namespace = e.namespace AND sa.workflow_id = e.workflow_id AND sa.run_id = e.run_id AND sa.attr_name = {p_attr} AND sa.val_num {sym} {p_num})"
                ))
            }
            VisLiteral::Float(f) => {
                let p_num = self.push_param(SqlValue::Real(*f));
                Ok(format!(
                    "EXISTS (SELECT 1 FROM search_attr_index sa WHERE sa.namespace = e.namespace AND sa.workflow_id = e.workflow_id AND sa.run_id = e.run_id AND sa.attr_name = {p_attr} AND sa.val_num {sym} {p_num})"
                ))
            }
            VisLiteral::Bool(b) => {
                if !matches!(op, CmpOp::Eq) {
                    return Err(format!(
                        "operator '{sym}' is not supported for boolean search attribute '{field}'"
                    ));
                }
                let p_b = self.push_param(SqlValue::Integer(i64::from(*b)));
                Ok(format!(
                    "EXISTS (SELECT 1 FROM search_attr_index sa WHERE sa.namespace = e.namespace AND sa.workflow_id = e.workflow_id AND sa.run_id = e.run_id AND sa.attr_name = {p_attr} AND sa.val_bool = {p_b})"
                ))
            }
            VisLiteral::Str(s) => {
                let p_str = self.push_param(SqlValue::Text(s.clone()));
                Ok(format!(
                    "EXISTS (SELECT 1 FROM search_attr_index sa WHERE sa.namespace = e.namespace AND sa.workflow_id = e.workflow_id AND sa.run_id = e.run_id AND sa.attr_name = {p_attr} AND sa.val_text {sym} {p_str})"
                ))
            }
        }
    }
}

fn escape_like_needle(needle: &str) -> String {
    let mut out = String::with_capacity(needle.len() + 4);
    out.push('%');
    for ch in needle.chars() {
        if matches!(ch, '%' | '_' | '\\') {
            out.push('\\');
        }
        out.push(ch);
    }
    out.push('%');
    out
}

// ============================================================================
// SQLite Connection Management, Schema & Background Batch Writer
// ============================================================================

#[derive(Clone)]
enum DbLocation {
    File(PathBuf),
    SharedMemoryUri(String),
}

impl DbLocation {
    fn open_writer(&self) -> rusqlite::Result<Connection> {
        let conn = match self {
            Self::File(path) => {
                if let Some(parent) = path.parent() {
                    let _ = std::fs::create_dir_all(parent);
                }
                Connection::open(path)?
            }
            Self::SharedMemoryUri(uri) => Connection::open_with_flags(
                uri,
                OpenFlags::SQLITE_OPEN_READ_WRITE
                    | OpenFlags::SQLITE_OPEN_CREATE
                    | OpenFlags::SQLITE_OPEN_URI
                    | OpenFlags::SQLITE_OPEN_NO_MUTEX,
            )?,
        };
        conn.execute_batch(
            "PRAGMA journal_mode = WAL;
             PRAGMA synchronous = NORMAL;
             PRAGMA journal_size_limit = 33554432;
             PRAGMA wal_autocheckpoint = 1000;
             PRAGMA busy_timeout = 5000;",
        )?;
        Ok(conn)
    }

    fn open_reader(&self) -> rusqlite::Result<Connection> {
        let conn = match self {
            Self::File(path) => Connection::open_with_flags(
                path,
                OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
            )?,
            Self::SharedMemoryUri(uri) => Connection::open_with_flags(
                uri,
                OpenFlags::SQLITE_OPEN_READ_ONLY
                    | OpenFlags::SQLITE_OPEN_URI
                    | OpenFlags::SQLITE_OPEN_NO_MUTEX,
            )?,
        };
        conn.execute_batch("PRAGMA busy_timeout = 5000;")?;
        Ok(conn)
    }
}

fn init_visibility_schema(conn: &Connection) -> rusqlite::Result<()> {
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS executions (
            namespace TEXT NOT NULL,
            workflow_id TEXT NOT NULL,
            run_id TEXT NOT NULL,
            workflow_type TEXT NOT NULL DEFAULT '',
            task_queue TEXT NOT NULL DEFAULT '',
            status TEXT NOT NULL DEFAULT 'Running',
            start_time_ms INTEGER NOT NULL,
            close_time_ms INTEGER,
            execution_time_ms INTEGER NOT NULL DEFAULT 0,
            history_length INTEGER NOT NULL DEFAULT 0,
            history_size_bytes INTEGER NOT NULL DEFAULT 0,
            parent_namespace TEXT NOT NULL DEFAULT '',
            parent_workflow_id TEXT NOT NULL DEFAULT '',
            parent_run_id TEXT NOT NULL DEFAULT '',
            root_exec_id TEXT NOT NULL DEFAULT '',
            branch_id INTEGER NOT NULL DEFAULT 0,
            parent_branch_id INTEGER NOT NULL DEFAULT 0,
            total_branches INTEGER NOT NULL DEFAULT 1,
            shard_id INTEGER NOT NULL DEFAULT 0,
            state_transition_count INTEGER NOT NULL DEFAULT 0,
            memo_json TEXT NOT NULL DEFAULT '{}',
            search_attrs_json TEXT NOT NULL DEFAULT '{}',
            root_workflow_id TEXT NOT NULL DEFAULT '',
            residency TEXT NOT NULL DEFAULT 'Hot',
            duration_ms INTEGER NOT NULL DEFAULT 0,
            last_active_ms INTEGER NOT NULL DEFAULT 0,
            waiting_summary TEXT NOT NULL DEFAULT '',
            billable_steps INTEGER NOT NULL DEFAULT 0,
            PRIMARY KEY (namespace, workflow_id, run_id)
        );

        CREATE INDEX IF NOT EXISTS idx_exec_ns_start_run
            ON executions(namespace, start_time_ms DESC, run_id DESC);
        CREATE INDEX IF NOT EXISTS idx_exec_all_start_run
            ON executions(start_time_ms DESC, run_id DESC);
        CREATE INDEX IF NOT EXISTS idx_exec_ns_status_start
            ON executions(namespace, status, start_time_ms DESC, run_id DESC);
        CREATE INDEX IF NOT EXISTS idx_exec_ns_wftype_start
            ON executions(namespace, workflow_type, start_time_ms DESC, run_id DESC);
        CREATE INDEX IF NOT EXISTS idx_exec_ns_tq_start
            ON executions(namespace, task_queue, start_time_ms DESC, run_id DESC);
        CREATE INDEX IF NOT EXISTS idx_exec_ns_root
            ON executions(namespace, root_workflow_id);

        CREATE TABLE IF NOT EXISTS search_attr_index (
            namespace TEXT NOT NULL,
            run_id TEXT NOT NULL,
            workflow_id TEXT NOT NULL DEFAULT '',
            attr_name TEXT NOT NULL,
            val_text TEXT,
            val_num REAL,
            val_bool INTEGER
        );

        CREATE INDEX IF NOT EXISTS idx_sa_ns_attr_text
            ON search_attr_index(namespace, attr_name, val_text, run_id);
        CREATE INDEX IF NOT EXISTS idx_sa_ns_attr_num
            ON search_attr_index(namespace, attr_name, val_num, run_id);
        CREATE INDEX IF NOT EXISTS idx_sa_ns_attr_bool
            ON search_attr_index(namespace, attr_name, val_bool, run_id);
        CREATE INDEX IF NOT EXISTS idx_sa_ns_wf_run
            ON search_attr_index(namespace, workflow_id, run_id);

        CREATE TABLE IF NOT EXISTS shard_watermarks (
            shard_id INTEGER PRIMARY KEY,
            applied_lsn INTEGER NOT NULL
        );

        CREATE TABLE IF NOT EXISTS batch_operations (
            namespace TEXT NOT NULL,
            job_id TEXT NOT NULL,
            operation_type INTEGER NOT NULL,
            state INTEGER NOT NULL,
            start_time_ms INTEGER NOT NULL,
            close_time_ms INTEGER,
            total_count INTEGER NOT NULL DEFAULT 0,
            complete_count INTEGER NOT NULL DEFAULT 0,
            failure_count INTEGER NOT NULL DEFAULT 0,
            identity TEXT NOT NULL DEFAULT '',
            reason TEXT NOT NULL DEFAULT '',
            PRIMARY KEY (namespace, job_id)
        );

        CREATE INDEX IF NOT EXISTS idx_batch_ops_ns_start
            ON batch_operations(namespace, start_time_ms DESC, job_id DESC);",
    )?;
    // Online schema migration for pre-existing `flux.visibility.db` files.
    let _ = conn.execute(
        "ALTER TABLE executions ADD COLUMN billable_steps INTEGER NOT NULL DEFAULT 0",
        [],
    );
    Ok(())
}

fn row_to_execution_item(row: &rusqlite::Row<'_>) -> rusqlite::Result<ExecutionListItem> {
    let memo_str: String = row.get(12)?;
    let sa_str: String = row.get(13)?;
    let memo: BTreeMap<String, String> = serde_json::from_str(&memo_str).unwrap_or_default();
    let search_attributes: BTreeMap<String, Value> =
        serde_json::from_str(&sa_str).unwrap_or_default();
    let close_opt: Option<i64> = row.get(15)?;

    Ok(ExecutionListItem {
        namespace: row.get(0)?,
        workflow_id: row.get(1)?,
        run_id: row.get(2)?,
        root_workflow_id: row.get(3)?,
        parent_workflow_id: row.get(4)?,
        workflow_type: row.get(5)?,
        task_queue: row.get(6)?,
        status: row.get(7)?,
        residency: row.get(8)?,
        shard_id: row.get::<_, i64>(9)?.max(0) as u32,
        branch_id: row.get::<_, i64>(10)?.max(0) as u32,
        total_branches: row.get::<_, i64>(11)?.max(0) as u32,
        step_count: row.get::<_, i64>(14)?.max(0) as u32,
        billable_steps: row.get::<_, i64>(20)?.max(0) as u32,
        start_time_ms: row.get::<_, i64>(16)?.max(0) as u64,
        close_time_ms: close_opt.map(|c| c.max(0) as u64),
        duration_ms: row.get::<_, i64>(17)?.max(0) as u64,
        last_active_ms: row.get::<_, i64>(18)?.max(0) as u64,
        waiting_summary: row.get(19)?,
        memo,
        search_attributes,
    })
}

const SELECT_EXEC_COLS: &str = "e.namespace, e.workflow_id, e.run_id, e.root_workflow_id, e.parent_workflow_id, \
    e.workflow_type, e.task_queue, e.status, e.residency, e.shard_id, e.branch_id, e.total_branches, \
    e.memo_json, e.search_attrs_json, e.history_length, e.close_time_ms, e.start_time_ms, \
    e.duration_ms, e.last_active_ms, e.waiting_summary, e.billable_steps";

fn fetch_existing_item(
    conn: &Connection,
    namespace: &str,
    workflow_id: &str,
    run_id: &str,
) -> Option<ExecutionListItem> {
    const FETCH_EXISTING_SQL: &str = "SELECT e.namespace, e.workflow_id, e.run_id, e.root_workflow_id, e.parent_workflow_id, \
        e.workflow_type, e.task_queue, e.status, e.residency, e.shard_id, e.branch_id, e.total_branches, \
        e.memo_json, e.search_attrs_json, e.history_length, e.close_time_ms, e.start_time_ms, \
        e.duration_ms, e.last_active_ms, e.waiting_summary, e.billable_steps \
        FROM executions e WHERE e.namespace = ?1 AND e.workflow_id = ?2 AND e.run_id = ?3";
    let mut stmt = conn.prepare_cached(FETCH_EXISTING_SQL).ok()?;
    stmt.query_row(params![namespace, workflow_id, run_id], row_to_execution_item)
        .optional()
        .ok()
        .flatten()
}

fn rewrite_search_attr_rows(
    conn: &Connection,
    namespace: &str,
    workflow_id: &str,
    run_id: &str,
    sa_map: &BTreeMap<String, Value>,
) -> rusqlite::Result<()> {
    {
        let mut del_stmt = conn.prepare_cached(
            "DELETE FROM search_attr_index WHERE namespace = ?1 AND workflow_id = ?2 AND run_id = ?3",
        )?;
        del_stmt.execute(params![namespace, workflow_id, run_id])?;
    }
    if sa_map.is_empty() {
        return Ok(());
    }
    let mut stmt = conn.prepare_cached(
        "INSERT INTO search_attr_index (namespace, run_id, workflow_id, attr_name, val_text, val_num, val_bool)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
    )?;
    for (attr, val) in sa_map {
        insert_single_sa_val(&mut stmt, namespace, run_id, workflow_id, attr, val)?;
    }
    Ok(())
}

fn insert_single_sa_val(
    stmt: &mut rusqlite::CachedStatement<'_>,
    namespace: &str,
    run_id: &str,
    workflow_id: &str,
    attr: &str,
    val: &Value,
) -> rusqlite::Result<()> {
    match val {
        Value::Null => {}
        Value::String(s) => {
            stmt.execute(params![
                namespace,
                run_id,
                workflow_id,
                attr,
                Some(s.as_str()),
                Option::<f64>::None,
                Option::<i64>::None
            ])?;
        }
        Value::Number(n) => {
            if let Some(f) = n.as_f64() {
                stmt.execute(params![
                    namespace,
                    run_id,
                    workflow_id,
                    attr,
                    Option::<String>::None,
                    Some(f),
                    Option::<i64>::None
                ])?;
            }
        }
        Value::Bool(b) => {
            stmt.execute(params![
                namespace,
                run_id,
                workflow_id,
                attr,
                Option::<String>::None,
                Option::<f64>::None,
                Some(i64::from(*b))
            ])?;
        }
        Value::Array(arr) => {
            for el in arr {
                insert_single_sa_val(stmt, namespace, run_id, workflow_id, attr, el)?;
            }
        }
        Value::Object(_) => {
            let s = val.to_string();
            stmt.execute(params![
                namespace,
                run_id,
                workflow_id,
                attr,
                Some(s),
                Option::<f64>::None,
                Option::<i64>::None
            ])?;
        }
    }
    Ok(())
}

fn write_execution_row(
    conn: &Connection,
    item: &ExecutionListItem,
    rewrite_sa: bool,
) -> rusqlite::Result<()> {
    let memo_json = serde_json::to_string(&item.memo).unwrap_or_else(|_| "{}".to_string());
    let sa_json =
        serde_json::to_string(&item.search_attributes).unwrap_or_else(|_| "{}".to_string());
    let close_i64 = item.close_time_ms.map(|c| c as i64);
    let mut stmt = conn.prepare_cached(
        "INSERT INTO executions (
            namespace, workflow_id, run_id, workflow_type, task_queue, status,
            start_time_ms, close_time_ms, execution_time_ms, history_length, history_size_bytes,
            parent_namespace, parent_workflow_id, parent_run_id, root_exec_id,
            branch_id, parent_branch_id, total_branches, shard_id, state_transition_count,
            memo_json, search_attrs_json, root_workflow_id, residency, duration_ms,
            last_active_ms, waiting_summary, billable_steps
        ) VALUES (
            ?1, ?2, ?3, ?4, ?5, ?6,
            ?7, ?8, ?9, ?10, 0,
            '', ?11, '', ?12,
            ?13, 0, ?14, ?15, ?10,
            ?16, ?17, ?12, ?18, ?19,
            ?20, ?21, ?22
        )
        ON CONFLICT(namespace, workflow_id, run_id) DO UPDATE SET
            workflow_type = excluded.workflow_type,
            task_queue = excluded.task_queue,
            status = excluded.status,
            start_time_ms = excluded.start_time_ms,
            close_time_ms = excluded.close_time_ms,
            execution_time_ms = excluded.execution_time_ms,
            history_length = excluded.history_length,
            parent_workflow_id = excluded.parent_workflow_id,
            root_exec_id = excluded.root_exec_id,
            branch_id = excluded.branch_id,
            total_branches = excluded.total_branches,
            shard_id = excluded.shard_id,
            state_transition_count = excluded.state_transition_count,
            memo_json = excluded.memo_json,
            search_attrs_json = excluded.search_attrs_json,
            root_workflow_id = excluded.root_workflow_id,
            residency = excluded.residency,
            duration_ms = excluded.duration_ms,
            last_active_ms = excluded.last_active_ms,
            waiting_summary = excluded.waiting_summary,
            billable_steps = excluded.billable_steps",
    )?;
    stmt.execute(params![
        item.namespace,
        item.workflow_id,
        item.run_id,
        item.workflow_type,
        item.task_queue,
        item.status,
        item.start_time_ms as i64,
        close_i64,
        item.start_time_ms as i64,
        item.step_count as i64,
        item.parent_workflow_id,
        item.root_workflow_id,
        item.branch_id as i64,
        item.total_branches as i64,
        item.shard_id as i64,
        memo_json,
        sa_json,
        item.residency,
        item.duration_ms as i64,
        item.last_active_ms as i64,
        item.waiting_summary,
        item.billable_steps as i64,
    ])?;
    if rewrite_sa {
        rewrite_search_attr_rows(
            conn,
            &item.namespace,
            &item.workflow_id,
            &item.run_id,
            &item.search_attributes,
        )?;
    }
    Ok(())
}

fn apply_upsert_in_tx(conn: &Connection, mut item: ExecutionListItem) -> Option<ExecutionListItem> {
    if item.namespace.is_empty() {
        item.namespace = "default".to_string();
    }
    if item.root_workflow_id.is_empty() {
        if item.branch_id == 0 {
            item.root_workflow_id = item.workflow_id.clone();
        } else {
            let has_exact_root: bool = conn
                .query_row(
                    "SELECT 1 FROM executions WHERE namespace = ?1 AND root_workflow_id = ?2 LIMIT 1",
                    params![item.namespace, item.workflow_id],
                    |_| Ok(true),
                )
                .optional()
                .ok()
                .flatten()
                .unwrap_or(false);
            item.root_workflow_id = if has_exact_root {
                item.workflow_id.clone()
            } else {
                strip_branch_tag(&item.workflow_id).to_string()
            };
        }
    }
    if item.start_time_ms == 0 {
        item.start_time_ms = item.last_active_ms.max(1);
    }
    if let Some(cm) = item.close_time_ms {
        item.duration_ms = cm.saturating_sub(item.start_time_ms);
    }

    if let Some(prev) = fetch_existing_item(conn, &item.namespace, &item.workflow_id, &item.run_id)
    {
        if (item.workflow_type.is_empty() || item.workflow_type == "UnknownWorkflow")
            && !prev.workflow_type.is_empty()
        {
            item.workflow_type = prev.workflow_type.clone();
        }
        if item.task_queue.is_empty() && !prev.task_queue.is_empty() {
            item.task_queue = prev.task_queue.clone();
        }
        if prev.start_time_ms > 0 && prev.start_time_ms < item.start_time_ms {
            item.start_time_ms = prev.start_time_ms;
            if let Some(cm) = item.close_time_ms {
                item.duration_ms = cm.saturating_sub(item.start_time_ms);
            }
        }
        if item.parent_workflow_id.is_empty() && !prev.parent_workflow_id.is_empty() {
            item.parent_workflow_id = prev.parent_workflow_id.clone();
        }
        if item.memo.is_empty() && !prev.memo.is_empty() {
            item.memo = prev.memo.clone();
        }
        if item.search_attributes.is_empty() && !prev.search_attributes.is_empty() {
            item.search_attributes = prev.search_attributes.clone();
        }
        item.total_branches = item.total_branches.max(prev.total_branches);
        item.step_count = item.step_count.max(prev.step_count);
        item.billable_steps = item.billable_steps.max(prev.billable_steps);
        if prev.close_time_ms.is_some()
            && prev.status == item.status
            && !matches!(item.status.as_str(), "Running" | "ColdSleeping" | "Paused")
        {
            item.close_time_ms = prev.close_time_ms;
            item.duration_ms = prev.duration_ms;
            item.last_active_ms = prev.last_active_ms;
        } else {
            item.last_active_ms = item.last_active_ms.max(prev.last_active_ms);
        }
        let sa_changed = prev.search_attributes != item.search_attributes;
        let changed = prev.status != item.status
            || prev.residency != item.residency
            || prev.step_count != item.step_count
            || prev.billable_steps != item.billable_steps
            || prev.total_branches != item.total_branches
            || prev.waiting_summary != item.waiting_summary
            || prev.memo != item.memo
            || sa_changed;
        if changed {
            let _ = write_execution_row(conn, &item, sa_changed);
            Some(item)
        } else {
            None
        }
    } else {
        let has_sa = !item.search_attributes.is_empty();
        let _ = write_execution_row(conn, &item, has_sa);
        Some(item)
    }
}

#[allow(clippy::too_many_arguments)]
fn apply_patch_in_tx(
    conn: &Connection,
    namespace: &str,
    workflow_id: &str,
    run_id: &str,
    status: Option<String>,
    residency: Option<String>,
    step_count: Option<u32>,
    total_branches: Option<u32>,
    close_time_ms: Option<Option<u64>>,
    last_active_ms: u64,
    waiting_summary: Option<String>,
    memo_replace: Option<BTreeMap<String, String>>,
    sa_replace: Option<BTreeMap<String, Value>>,
) -> Option<ExecutionListItem> {
    let ns = if namespace.is_empty() {
        "default"
    } else {
        namespace
    };
    let prev = if !run_id.is_empty() {
        fetch_existing_item(conn, ns, workflow_id, run_id).or_else(|| {
            let base = strip_branch_tag(workflow_id);
            let sql = format!(
                "SELECT {SELECT_EXEC_COLS} FROM executions e WHERE e.namespace = ?1 AND (e.root_workflow_id = ?2 OR e.root_workflow_id = ?3) AND e.run_id = ?4 LIMIT 1"
            );
            conn.query_row(&sql, params![ns, workflow_id, base, run_id], row_to_execution_item)
                .optional()
                .ok()
                .flatten()
        })
    } else {
        let base = strip_branch_tag(workflow_id);
        let sql = format!(
            "SELECT {SELECT_EXEC_COLS} FROM executions e WHERE e.namespace = ?1 AND (e.workflow_id = ?2 OR e.root_workflow_id = ?2 OR e.root_workflow_id = ?3) ORDER BY (e.workflow_id = ?2) DESC, e.start_time_ms DESC LIMIT 1"
        );
        conn.query_row(&sql, params![ns, workflow_id, base], row_to_execution_item)
            .optional()
            .ok()
            .flatten()
    }?;

    let mut next = prev.clone();
    if let Some(st) = status {
        next.status = st;
    }
    if let Some(res) = residency {
        next.residency = res;
    }
    if let Some(sc) = step_count {
        next.step_count = next.step_count.max(sc);
    }
    if let Some(tb) = total_branches {
        next.total_branches = next.total_branches.max(tb);
    }
    if let Some(cm_opt) = close_time_ms {
        next.close_time_ms = cm_opt;
        if let Some(cm) = cm_opt {
            next.duration_ms = cm.saturating_sub(next.start_time_ms);
        }
    }
    if last_active_ms > 0 {
        next.last_active_ms = next.last_active_ms.max(last_active_ms);
    }
    if let Some(ws) = waiting_summary {
        next.waiting_summary = ws;
    }
    if let Some(m) = memo_replace {
        next.memo = m;
    }
    if let Some(sa) = sa_replace {
        next.search_attributes = sa;
    }

    let sa_changed = prev.search_attributes != next.search_attributes;
    let changed = prev.status != next.status
        || prev.residency != next.residency
        || prev.step_count != next.step_count
        || prev.total_branches != next.total_branches
        || prev.waiting_summary != next.waiting_summary
        || prev.memo != next.memo
        || sa_changed;

    let _ = write_execution_row(conn, &next, sa_changed);

    if let Some(tb) = total_branches {
        let _ = conn.execute(
            "UPDATE executions SET total_branches = MAX(total_branches, ?1) WHERE namespace = ?2 AND root_workflow_id = ?3",
            params![tb as i64, next.namespace, next.root_workflow_id],
        );
    }

    changed.then_some(next)
}

fn apply_delete_in_tx(
    conn: &Connection,
    namespace: &str,
    workflow_id: &str,
    run_id: &str,
) -> Vec<(String, String, String)> {
    let ns = if namespace.is_empty() {
        "default"
    } else {
        namespace
    };
    let mut removed = Vec::new();
    if !run_id.is_empty() {
        let deleted = conn
            .execute(
                "DELETE FROM executions WHERE namespace = ?1 AND workflow_id = ?2 AND run_id = ?3",
                params![ns, workflow_id, run_id],
            )
            .unwrap_or(0);
        if deleted > 0 {
            let _ = conn.execute(
                "DELETE FROM search_attr_index WHERE namespace = ?1 AND workflow_id = ?2 AND run_id = ?3",
                params![ns, workflow_id, run_id],
            );
            removed.push((ns.to_string(), workflow_id.to_string(), run_id.to_string()));
        }
    } else {
        if let Ok(mut stmt) =
            conn.prepare("SELECT run_id FROM executions WHERE namespace = ?1 AND workflow_id = ?2")
        {
            if let Ok(rows) = stmt.query_map(params![ns, workflow_id], |r| r.get::<_, String>(0)) {
                for rid in rows.flatten() {
                    removed.push((ns.to_string(), workflow_id.to_string(), rid));
                }
            }
        }
        if !removed.is_empty() {
            let _ = conn.execute(
                "DELETE FROM executions WHERE namespace = ?1 AND workflow_id = ?2",
                params![ns, workflow_id],
            );
            let _ = conn.execute(
                "DELETE FROM search_attr_index WHERE namespace = ?1 AND workflow_id = ?2",
                params![ns, workflow_id],
            );
        }
    }
    removed
}

fn migrate_legacy_jsonl_if_needed(conn: &Connection, legacy_path: &Path) {
    if !legacy_path.exists() {
        return;
    }
    let existing_cnt: i64 = conn
        .query_row("SELECT COUNT(*) FROM executions", [], |r| r.get(0))
        .unwrap_or(0);
    if existing_cnt > 0 {
        return;
    }
    let Ok(f) = File::open(legacy_path) else {
        return;
    };
    let _ = conn.execute_batch("BEGIN IMMEDIATE;");
    let rdr = BufReader::new(f);
    for line in rdr.lines().map_while(Result::ok) {
        let t = line.trim();
        if t.is_empty() {
            continue;
        }
        if let Ok(entry) = serde_json::from_str::<LegacyPersistedLogEntry>(t) {
            match entry {
                LegacyPersistedLogEntry::Upsert { item } => {
                    let _ = apply_upsert_in_tx(conn, *item);
                }
                LegacyPersistedLogEntry::Delete {
                    namespace,
                    workflow_id,
                    run_id,
                } => {
                    let _ = apply_delete_in_tx(conn, &namespace, &workflow_id, &run_id);
                }
            }
        }
    }
    let _ = conn.execute_batch("COMMIT;");
}

const MAX_RETAINED_BATCH_OPERATIONS: i64 = 4_096;

fn row_to_batch_job_record(row: &rusqlite::Row<'_>) -> rusqlite::Result<BatchJobRecord> {
    let close_opt: Option<i64> = row.get(5)?;
    Ok(BatchJobRecord {
        namespace: row.get(0)?,
        job_id: row.get(1)?,
        operation_type: row.get(2)?,
        state: row.get(3)?,
        start_time_ms: row.get::<_, i64>(4)?.max(0) as u64,
        close_time_ms: close_opt.map(|v| v.max(0) as u64),
        total_count: row.get(6)?,
        complete_count: row.get(7)?,
        failure_count: row.get(8)?,
        identity: row.get(9)?,
        reason: row.get(10)?,
    })
}

fn fetch_batch_operation_row(
    conn: &Connection,
    namespace: &str,
    job_id: &str,
) -> rusqlite::Result<Option<BatchJobRecord>> {
    let mut stmt = conn.prepare_cached(
        "SELECT namespace, job_id, operation_type, state, start_time_ms, close_time_ms,
                total_count, complete_count, failure_count, identity, reason
         FROM batch_operations
         WHERE namespace = ?1 AND job_id = ?2",
    )?;
    stmt.query_row(params![namespace, job_id], row_to_batch_job_record)
        .optional()
}

fn upsert_batch_operation_in_tx(
    conn: &Connection,
    mut incoming: BatchJobRecord,
) -> rusqlite::Result<BatchJobRecord> {
    if incoming.namespace.trim().is_empty() {
        incoming.namespace = "default".to_string();
    } else {
        incoming.namespace = incoming.namespace.trim().to_string();
    }
    incoming.job_id = incoming.job_id.trim().to_string();

    if let Some(existing) = fetch_batch_operation_row(conn, &incoming.namespace, &incoming.job_id)? {
        // Monotonic state merge: never overwrite a terminal Completed(2)/Failed(3) record with an
        // out-of-order Running(1) snapshot during cross-node replication.
        if existing.state > incoming.state {
            return Ok(existing);
        }
        if existing.start_time_ms > 0 && incoming.start_time_ms == 0 {
            incoming.start_time_ms = existing.start_time_ms;
        }
        if incoming.close_time_ms.is_none() && existing.close_time_ms.is_some() {
            incoming.close_time_ms = existing.close_time_ms;
        }
        incoming.total_count = incoming.total_count.max(existing.total_count);
        incoming.complete_count = incoming.complete_count.max(existing.complete_count);
        incoming.failure_count = incoming.failure_count.max(existing.failure_count);
        if incoming.identity.is_empty() && !existing.identity.is_empty() {
            incoming.identity = existing.identity;
        }
        if incoming.reason.is_empty() && !existing.reason.is_empty() {
            incoming.reason = existing.reason;
        }
    }

    let close_i64 = incoming.close_time_ms.map(|v| v as i64);
    {
        let mut stmt = conn.prepare_cached(
            "INSERT INTO batch_operations (
                namespace, job_id, operation_type, state, start_time_ms, close_time_ms,
                total_count, complete_count, failure_count, identity, reason
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)
            ON CONFLICT(namespace, job_id) DO UPDATE SET
                operation_type = excluded.operation_type,
                state = excluded.state,
                start_time_ms = excluded.start_time_ms,
                close_time_ms = excluded.close_time_ms,
                total_count = excluded.total_count,
                complete_count = excluded.complete_count,
                failure_count = excluded.failure_count,
                identity = excluded.identity,
                reason = excluded.reason",
        )?;
        stmt.execute(params![
            incoming.namespace,
            incoming.job_id,
            incoming.operation_type,
            incoming.state,
            incoming.start_time_ms as i64,
            close_i64,
            incoming.total_count,
            incoming.complete_count,
            incoming.failure_count,
            incoming.identity,
            incoming.reason,
        ])?;
    }

    let cnt: i64 = conn
        .query_row("SELECT COUNT(*) FROM batch_operations", [], |r| r.get(0))
        .unwrap_or(0);
    if cnt > MAX_RETAINED_BATCH_OPERATIONS {
        let excess = (cnt - MAX_RETAINED_BATCH_OPERATIONS).clamp(1, 256);
        let _ = conn.execute(
            "DELETE FROM batch_operations WHERE rowid IN (
                SELECT rowid FROM batch_operations
                ORDER BY (state = 1) ASC, start_time_ms ASC
                LIMIT ?1
            )",
            params![excess],
        );
    }

    Ok(incoming)
}

fn stop_batch_operation_in_tx(
    conn: &Connection,
    namespace: &str,
    job_id: &str,
    reason: &str,
    close_time_ms: u64,
) -> rusqlite::Result<Option<BatchJobRecord>> {
    let norm_ns = if namespace.trim().is_empty() {
        "default"
    } else {
        namespace.trim()
    };
    let norm_job = job_id.trim();
    let Some(mut rec) = fetch_batch_operation_row(conn, norm_ns, norm_job)? else {
        return Ok(None);
    };
    if rec.state == 1 {
        rec.state = 3; // BATCH_OPERATION_STATE_FAILED / stopped
        rec.close_time_ms = Some(close_time_ms);
        if !reason.is_empty() {
            rec.reason = reason.to_string();
        }
        let close_i64 = rec.close_time_ms.map(|v| v as i64);
        let mut stmt = conn.prepare_cached(
            "UPDATE batch_operations
             SET state = ?3, close_time_ms = ?4, reason = ?5
             WHERE namespace = ?1 AND job_id = ?2",
        )?;
        stmt.execute(params![norm_ns, norm_job, rec.state, close_i64, rec.reason])?;
    }
    Ok(Some(rec))
}

enum WriterCommand {
    Event(Box<VisibilityEvent>),
    Watermark { shard_id: u32, applied_lsn: u64 },
    UpsertBatchOperation {
        record: Box<BatchJobRecord>,
        reply: mpsc::SyncSender<Result<BatchJobRecord, String>>,
    },
    StopBatchOperation {
        namespace: String,
        job_id: String,
        reason: String,
        close_time_ms: u64,
        reply: mpsc::SyncSender<Result<Option<BatchJobRecord>, String>>,
    },
    Flush(u64),
    Checkpoint(u64),
    Shutdown,
}

struct VisibilityInner {
    db_loc: DbLocation,
    is_in_memory: bool,
    mem_rw_gate: Arc<RwLock<()>>,
    reader_pool: Mutex<Vec<Connection>>,
    tx: mpsc::SyncSender<WriterCommand>,
    pending_events: Arc<AtomicUsize>,
    next_flush_ticket: AtomicU64,
    flush_state: Arc<(Mutex<u64>, Condvar)>,
    sse_tx: broadcast::Sender<String>,
    known_custom_sa: RwLock<HashMap<String, HashSet<String>>>,
    writer_join: Mutex<Option<JoinHandle<()>>>,
}

impl Drop for VisibilityInner {
    fn drop(&mut self) {
        let _ = self.tx.send(WriterCommand::Shutdown);
        if let Ok(mut g) = self.writer_join.lock() {
            if let Some(jh) = g.take() {
                let _ = jh.join();
            }
        }
    }
}

#[derive(Clone)]
pub struct VisibilityEngine {
    inner: Arc<VisibilityInner>,
}

pub type VisibilityStore = VisibilityEngine;

impl VisibilityEngine {
    pub fn open(data_dir: Option<PathBuf>) -> Self {
        let (db_loc, is_in_memory, legacy_jsonl) = match data_dir {
            Some(dir) => {
                let _ = std::fs::create_dir_all(&dir);
                (
                    DbLocation::File(dir.join(VISIBILITY_DB_FILENAME)),
                    false,
                    Some(dir.join(LEGACY_VISIBILITY_LOG_FILENAME)),
                )
            }
            None => {
                let id = NEXT_IN_MEM_DB_ID.fetch_add(1, Ordering::Relaxed);
                (
                    DbLocation::SharedMemoryUri(format!(
                        "file:flux_vis_mem_{}_{}?mode=memory&cache=shared",
                        std::process::id(),
                        id
                    )),
                    true,
                    None,
                )
            }
        };

        let (writer_conn, init_reader) = match db_loc
            .open_writer()
            .and_then(|wc| {
                init_visibility_schema(&wc)?;
                let rc = db_loc.open_reader()?;
                Ok((wc, rc))
            }) {
            Ok(pair) => pair,
            Err(err) => {
                if let DbLocation::File(ref db_path) = db_loc {
                    let ts = std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .map(|d| d.as_millis())
                        .unwrap_or(0);
                    eprintln!(
                        "fluxd warning: corrupt visibility SQLite index '{}' ({err}); quarantining and rebuilding from shards",
                        db_path.display()
                    );
                    for suffix in ["", "-wal", "-shm"] {
                        let p = if suffix.is_empty() {
                            db_path.clone()
                        } else {
                            PathBuf::from(format!("{}{suffix}", db_path.display()))
                        };
                        if p.exists() {
                            let corrupt_dst = PathBuf::from(format!(
                                "{}.corrupt.{ts}",
                                p.display()
                            ));
                            if std::fs::rename(&p, &corrupt_dst).is_err() {
                                let _ = std::fs::remove_file(&p);
                            }
                        }
                    }
                    let wc = db_loc
                        .open_writer()
                        .expect("failed recreating rusqlite visibility database after quarantine");
                    init_visibility_schema(&wc)
                        .expect("failed initializing fresh visibility SQLite schema");
                    let rc = db_loc
                        .open_reader()
                        .expect("failed opening fresh rusqlite visibility reader");
                    (wc, rc)
                } else {
                    panic!("failed opening in-memory rusqlite visibility database: {err}");
                }
            }
        };
        if let Some(ref lp) = legacy_jsonl {
            migrate_legacy_jsonl_if_needed(&writer_conn, lp);
        }

        let mut initial_known_sa: HashMap<String, HashSet<String>> = HashMap::new();
        if let Ok(mut stmt) =
            init_reader.prepare("SELECT DISTINCT namespace, attr_name FROM search_attr_index")
        {
            if let Ok(rows) = stmt.query_map([], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
            }) {
                for (ns, attr) in rows.flatten() {
                    if !attr.is_empty() {
                        initial_known_sa.entry(ns).or_default().insert(attr);
                    }
                }
            }
        }

        let (tx, rx) = mpsc::sync_channel::<WriterCommand>(16_384);
        let pending_events = Arc::new(AtomicUsize::new(0));
        let flush_state = Arc::new((Mutex::new(0u64), Condvar::new()));
        let mem_rw_gate = Arc::new(RwLock::new(()));
        let (sse_tx, _) = broadcast::channel(512);

        let writer_pending = Arc::clone(&pending_events);
        let writer_flush = Arc::clone(&flush_state);
        let writer_mem_gate = Arc::clone(&mem_rw_gate);
        let writer_sse = sse_tx.clone();

        let jh = std::thread::Builder::new()
            .name("flux-visibility-sqlite-writer".to_string())
            .spawn(move || {
                run_sqlite_writer_loop(
                    writer_conn,
                    is_in_memory,
                    writer_mem_gate,
                    rx,
                    writer_pending,
                    writer_flush,
                    writer_sse,
                );
            })
            .expect("failed spawning visibility SQLite writer thread");

        Self {
            inner: Arc::new(VisibilityInner {
                db_loc,
                is_in_memory,
                mem_rw_gate,
                reader_pool: Mutex::new(vec![init_reader]),
                tx,
                pending_events,
                next_flush_ticket: AtomicU64::new(1),
                flush_state,
                sse_tx,
                known_custom_sa: RwLock::new(initial_known_sa),
                writer_join: Mutex::new(Some(jh)),
            }),
        }
    }

    #[inline]
    pub fn in_memory() -> Self {
        Self::open(None)
    }

    /// Synchronously drains and commits all queued visibility mutations inside SQLite WAL
    /// so immediate read-after-write queries see newly recorded executions with zero flakiness.
    pub fn flush(&self) {
        let ticket = self.inner.next_flush_ticket.fetch_add(1, Ordering::AcqRel);
        if self.inner.tx.send(WriterCommand::Flush(ticket)).is_err() {
            return;
        }
        let (lock, cvar) = &*self.inner.flush_state;
        let mut committed = lock.lock().unwrap_or_else(|e| e.into_inner());
        while *committed < ticket {
            let (next_guard, timeout_res) = cvar
                .wait_timeout(committed, Duration::from_secs(5))
                .unwrap_or_else(|e| e.into_inner());
            committed = next_guard;
            if timeout_res.timed_out() {
                break;
            }
        }
    }

    /// Synchronously drains all queued visibility mutations AND executes a non-blocking
    /// `PRAGMA wal_checkpoint(PASSIVE)` on the SQLite writer connection for clean shutdown.
    pub fn checkpoint_wal(&self) {
        let ticket = self.inner.next_flush_ticket.fetch_add(1, Ordering::AcqRel);
        if self.inner.tx.send(WriterCommand::Checkpoint(ticket)).is_err() {
            return;
        }
        let (lock, cvar) = &*self.inner.flush_state;
        let mut committed = lock.lock().unwrap_or_else(|e| e.into_inner());
        while *committed < ticket {
            let (next_guard, timeout_res) = cvar
                .wait_timeout(committed, Duration::from_secs(5))
                .unwrap_or_else(|e| e.into_inner());
            committed = next_guard;
            if timeout_res.timed_out() {
                break;
            }
        }
    }

    pub fn upsert_batch_operation(&self, record: BatchJobRecord) -> Result<BatchJobRecord, String> {
        let (reply_tx, reply_rx) = mpsc::sync_channel(1);
        self.inner
            .tx
            .send(WriterCommand::UpsertBatchOperation {
                record: Box::new(record),
                reply: reply_tx,
            })
            .map_err(|_| "visibility writer shut down".to_string())?;
        reply_rx
            .recv_timeout(Duration::from_secs(5))
            .map_err(|_| "visibility batch operation upsert timed out".to_string())?
    }

    pub fn get_batch_operation(&self, namespace: &str, job_id: &str) -> Option<BatchJobRecord> {
        self.flush_if_pending();
        let norm_ns = if namespace.trim().is_empty() {
            "default"
        } else {
            namespace.trim()
        };
        let norm_job = job_id.trim();
        if norm_job.is_empty() {
            return None;
        }
        self.try_with_reader(|conn| fetch_batch_operation_row(conn, norm_ns, norm_job).ok().flatten())
            .ok()
            .flatten()
    }

    pub fn list_batch_operations(&self, namespace: &str, limit: usize) -> Vec<BatchJobRecord> {
        self.flush_if_pending();
        let norm_ns = if namespace.trim().is_empty() {
            "default"
        } else {
            namespace.trim()
        };
        let capped_limit = limit.clamp(1, 1_000) as i64;
        self.try_with_reader(|conn| {
            let Ok(mut stmt) = conn.prepare_cached(
                "SELECT namespace, job_id, operation_type, state, start_time_ms, close_time_ms,
                        total_count, complete_count, failure_count, identity, reason
                 FROM batch_operations
                 WHERE namespace = ?1
                 ORDER BY start_time_ms DESC, job_id DESC
                 LIMIT ?2",
            ) else {
                return Vec::new();
            };
            let Ok(rows) = stmt.query_map(params![norm_ns, capped_limit], row_to_batch_job_record)
            else {
                return Vec::new();
            };
            rows.flatten().collect()
        })
        .unwrap_or_default()
    }

    pub fn stop_batch_operation(
        &self,
        namespace: &str,
        job_id: &str,
        reason: &str,
        close_time_ms: u64,
    ) -> Result<Option<BatchJobRecord>, String> {
        let (reply_tx, reply_rx) = mpsc::sync_channel(1);
        self.inner
            .tx
            .send(WriterCommand::StopBatchOperation {
                namespace: namespace.to_string(),
                job_id: job_id.to_string(),
                reason: reason.to_string(),
                close_time_ms,
                reply: reply_tx,
            })
            .map_err(|_| "visibility writer shut down".to_string())?;
        reply_rx
            .recv_timeout(Duration::from_secs(5))
            .map_err(|_| "visibility batch operation stop timed out".to_string())?
    }

    #[inline]
    fn flush_if_pending(&self) {
        if self.inner.pending_events.load(Ordering::Acquire) > 0 {
            self.flush();
        }
    }

    fn try_with_reader<R>(&self, f: impl FnOnce(&Connection) -> R) -> Result<R, String> {
        let _mem_guard = if self.inner.is_in_memory {
            Some(
                self.inner
                    .mem_rw_gate
                    .read()
                    .unwrap_or_else(|e| e.into_inner()),
            )
        } else {
            None
        };
        let conn = {
            let mut pool = self
                .inner
                .reader_pool
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if pool.len() > 1 || !self.inner.is_in_memory {
                pool.pop()
            } else {
                None
            }
        }
        .or_else(|| self.inner.db_loc.open_reader().ok())
        .ok_or_else(|| "SQLite visibility reader connection temporarily unavailable".to_string())?;

        let out = f(&conn);
        let mut pool = self
            .inner
            .reader_pool
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if pool.len() < 8 {
            pool.push(conn);
        }
        Ok(out)
    }

    pub fn indexed_runs_count(&self) -> usize {
        self.flush_if_pending();
        self.try_with_reader(|conn| {
            conn.query_row("SELECT COUNT(*) FROM executions", [], |r| {
                r.get::<_, i64>(0)
            })
            .unwrap_or(0)
            .max(0) as usize
        })
        .unwrap_or(0)
    }

    pub fn indexed_runs_count_for_namespace(&self, namespace: &str) -> usize {
        self.flush_if_pending();
        let norm = if namespace.trim().is_empty() {
            "default"
        } else {
            namespace.trim()
        };
        self.try_with_reader(|conn| {
            conn.query_row(
                "SELECT COUNT(*) FROM executions WHERE namespace = ?1",
                params![norm],
                |r| r.get::<_, i64>(0),
            )
            .unwrap_or(0)
            .max(0) as usize
        })
        .unwrap_or(0)
    }

    pub fn has_exact_root_workflow(&self, namespace: &str, workflow_id: &str) -> bool {
        self.flush_if_pending();
        let norm = if namespace.trim().is_empty() {
            "default"
        } else {
            namespace.trim()
        };
        self.try_with_reader(|conn| {
            conn.query_row(
                "SELECT 1 FROM executions WHERE namespace = ?1 AND root_workflow_id = ?2 LIMIT 1",
                params![norm, workflow_id],
                |_| Ok(true),
            )
            .optional()
            .ok()
            .flatten()
            .unwrap_or(false)
        })
        .unwrap_or(false)
    }

    pub fn record_shard_watermark(&self, shard_id: u32, applied_lsn: u64) {
        self.inner.pending_events.fetch_add(1, Ordering::Relaxed);
        if self
            .inner
            .tx
            .try_send(WriterCommand::Watermark {
                shard_id,
                applied_lsn,
            })
            .is_err()
        {
            self.inner.pending_events.fetch_sub(1, Ordering::Relaxed);
        }
    }

    pub fn shard_watermark(&self, shard_id: u32) -> Option<u64> {
        self.flush_if_pending();
        self.try_with_reader(|conn| {
            conn.query_row(
                "SELECT applied_lsn FROM shard_watermarks WHERE shard_id = ?1",
                params![shard_id as i64],
                |r| r.get::<_, i64>(0),
            )
            .optional()
            .ok()
            .flatten()
            .map(|v| v.max(0) as u64)
        })
        .ok()
        .flatten()
    }

    #[inline]
    pub fn pending_events_count(&self) -> usize {
        self.inner.pending_events.load(Ordering::Relaxed)
    }

    #[inline]
    pub fn subscribe_sse(&self) -> broadcast::Receiver<String> {
        self.inner.sse_tx.subscribe()
    }

    #[inline]
    pub fn broadcast_raw_sse(&self, payload_json: String) {
        let _ = self.inner.sse_tx.send(payload_json);
    }

    pub fn register_search_attributes<'a, I>(&self, namespace: &str, keys: I)
    where
        I: IntoIterator<Item = &'a str>,
    {
        let norm_ns = if namespace.trim().is_empty() {
            "default"
        } else {
            namespace.trim()
        };
        let mut iter = keys.into_iter().filter(|k| {
            !k.is_empty()
                && !crate::edge::visibility_filter::is_builtin_or_default_search_attribute(k)
        });
        let Some(first) = iter.next() else {
            return;
        };
        if let Ok(rg) = self.inner.known_custom_sa.read() {
            if let Some(set) = rg.get(norm_ns) {
                let mut missing = Vec::new();
                if !set.contains(first) {
                    missing.push(first);
                }
                for k in iter {
                    if !set.contains(k) {
                        missing.push(k);
                    }
                }
                if missing.is_empty() {
                    return;
                }
                drop(rg);
                if let Ok(mut wg) = self.inner.known_custom_sa.write() {
                    let entry = wg.entry(norm_ns.to_string()).or_default();
                    for k in missing {
                        entry.insert(k.to_string());
                    }
                }
                return;
            }
        }
        if let Ok(mut wg) = self.inner.known_custom_sa.write() {
            let entry = wg.entry(norm_ns.to_string()).or_default();
            entry.insert(first.to_string());
            for k in iter {
                entry.insert(k.to_string());
            }
        }
    }

    #[inline]
    pub fn is_known_search_attribute(&self, namespace: &str, field: &str) -> bool {
        if crate::edge::visibility_filter::is_builtin_or_default_search_attribute(field) {
            return true;
        }
        let norm_ns = if namespace.trim().is_empty() {
            "default"
        } else {
            namespace.trim()
        };
        self.inner
            .known_custom_sa
            .read()
            .ok()
            .and_then(|g| g.get(norm_ns).map(|s| s.contains(field)))
            .unwrap_or(false)
    }

    #[inline]
    pub fn is_known_search_attribute_any_namespace(&self, field: &str) -> bool {
        if crate::edge::visibility_filter::is_builtin_or_default_search_attribute(field) {
            return true;
        }
        self.inner
            .known_custom_sa
            .read()
            .ok()
            .is_some_and(|g| g.values().any(|s| s.contains(field)))
    }

    /// Non-blocking `O(1)` event submission (`0.00 µs` I/O contention on caller shard).
    #[inline]
    pub fn record(&self, event: VisibilityEvent) {
        match &event {
            VisibilityEvent::UpsertExecution(item) => {
                if !item.search_attributes.is_empty() {
                    self.register_search_attributes(
                        &item.namespace,
                        item.search_attributes.keys().map(String::as_str),
                    );
                }
            }
            VisibilityEvent::PatchExecution {
                namespace,
                sa_replace: Some(sa),
                ..
            } => {
                if !sa.is_empty() {
                    self.register_search_attributes(namespace, sa.keys().map(String::as_str));
                }
            }
            VisibilityEvent::ReconcileShard { items, .. } => {
                for item in items {
                    if !item.search_attributes.is_empty() {
                        self.register_search_attributes(
                            &item.namespace,
                            item.search_attributes.keys().map(String::as_str),
                        );
                    }
                }
            }
            _ => {}
        }
        self.inner.pending_events.fetch_add(1, Ordering::Release);
        if self
            .inner
            .tx
            .try_send(WriterCommand::Event(Box::new(event)))
            .is_err()
        {
            self.inner.pending_events.fetch_sub(1, Ordering::Relaxed);
        }
    }

    #[inline]
    pub fn record_upsert(&self, item: ExecutionListItem) {
        self.record(VisibilityEvent::UpsertExecution(Box::new(item)));
    }

    #[allow(clippy::too_many_arguments)]
    #[inline]
    pub fn record_patch(
        &self,
        namespace: impl Into<String>,
        workflow_id: impl Into<String>,
        run_id: impl Into<String>,
        status: Option<String>,
        residency: Option<String>,
        step_count: Option<u32>,
        total_branches: Option<u32>,
        close_time_ms: Option<Option<u64>>,
        last_active_ms: u64,
        waiting_summary: Option<String>,
        memo_replace: Option<BTreeMap<String, String>>,
        sa_replace: Option<BTreeMap<String, Value>>,
    ) {
        self.record(VisibilityEvent::PatchExecution {
            namespace: namespace.into(),
            workflow_id: workflow_id.into(),
            run_id: run_id.into(),
            status,
            residency,
            step_count,
            total_branches,
            close_time_ms,
            last_active_ms,
            waiting_summary,
            memo_replace,
            sa_replace,
        });
    }

    #[inline]
    pub fn record_delete(
        &self,
        namespace: impl Into<String>,
        workflow_id: impl Into<String>,
        run_id: impl Into<String>,
    ) {
        self.record(VisibilityEvent::DeleteExecution {
            namespace: namespace.into(),
            workflow_id: workflow_id.into(),
            run_id: run_id.into(),
        });
    }

    #[inline]
    pub fn record_reconcile_shard(&self, shard_id: u32, items: Vec<ExecutionListItem>) {
        self.record(VisibilityEvent::ReconcileShard { shard_id, items });
    }

    /// Strict parameterized SQLite visibility query supporting `next_page_token` keyset pagination
    /// and returning `Err` on malformed Temporal SQL syntax or invalid timestamps.
    pub fn query_page(
        &self,
        q: &VisibilityQuery,
        page_token: Option<&str>,
        enforced_tenant_ns: Option<&str>,
        extra_namespaces: &[String],
    ) -> Result<ExecutionsListResponse, String> {
        self.flush_if_pending();

        let cursor_opt = match page_token.map(str::trim).filter(|s| !s.is_empty()) {
            Some(tok) => Some(decode_visibility_page_token(tok)?),
            None => None,
        };
        let parsed_ast = parse_visibility_ast(&q.sql_query)?;

        let now = vis_now_ms();
        let eff_ns = if let Some(tns) = enforced_tenant_ns {
            tns.to_string()
        } else if q.namespace.trim().is_empty() {
            "default".to_string()
        } else {
            q.namespace.trim().to_string()
        };
        let wildcard_ns = eff_ns == "*" && enforced_tenant_ns.is_none();
        let limit = q.limit.clamp(1, 1000);
        let search_trimmed = q.search.trim();
        let has_search = !search_trimmed.is_empty();
        let wf_type_filter = q.workflow_type.trim();
        let tq_filter = q.task_queue.trim();
        let status_filter = q.status.trim();

        let sa_checker = |field: &str| -> bool {
            if wildcard_ns {
                self.is_known_search_attribute_any_namespace(field)
            } else {
                self.is_known_search_attribute(&eff_ns, field)
            }
        };
        let mut base_builder = SqlBuilder::new_with_sa_check(Some(&sa_checker));
        let mut base_clauses: Vec<String> = Vec::new();

        if !wildcard_ns {
            let p_ns = base_builder.push_param(SqlValue::Text(eff_ns.clone()));
            base_clauses.push(format!("e.namespace = {p_ns}"));
        }
        if !q.include_branches && !has_search && parsed_ast.is_none() {
            base_clauses.push("e.branch_id = 0".to_string());
        }
        if !wf_type_filter.is_empty() {
            let p_wt = base_builder.push_param(SqlValue::Text(wf_type_filter.to_string()));
            base_clauses.push(format!("e.workflow_type = {p_wt}"));
        }
        if !tq_filter.is_empty() {
            let p_tq = base_builder.push_param(SqlValue::Text(tq_filter.to_string()));
            base_clauses.push(format!("e.task_queue = {p_tq}"));
        }
        if has_search {
            let pat = escape_like_needle(search_trimmed);
            let p_s = base_builder.push_param(SqlValue::Text(pat));
            base_clauses.push(format!(
                "(e.workflow_id LIKE {p_s} ESCAPE '\\' OR e.run_id LIKE {p_s} ESCAPE '\\' \
                 OR e.workflow_type LIKE {p_s} ESCAPE '\\' OR e.task_queue LIKE {p_s} ESCAPE '\\' \
                 OR e.parent_workflow_id LIKE {p_s} ESCAPE '\\' OR e.root_workflow_id LIKE {p_s} ESCAPE '\\' \
                 OR e.waiting_summary LIKE {p_s} ESCAPE '\\' OR e.memo_json LIKE {p_s} ESCAPE '\\' \
                 OR e.search_attrs_json LIKE {p_s} ESCAPE '\\')"
            ));
        }
        if let Some(ref ast) = parsed_ast {
            let ast_sql = base_builder.compile_expr(ast)?;
            base_clauses.push(ast_sql);
        }

        let base_where = if base_clauses.is_empty() {
            "1 = 1".to_string()
        } else {
            base_clauses.join(" AND ")
        };

        let mut page_params = base_builder.params.clone();
        let mut page_clauses = vec![base_where.clone()];

        if !status_filter.is_empty() && !status_filter.eq_ignore_ascii_case("all") {
            if status_filter.eq_ignore_ascii_case("ColdSleeping") {
                page_clauses.push(
                    "(LOWER(e.status) = 'coldsleeping' OR LOWER(e.residency) = 'cold')".to_string(),
                );
            } else {
                page_params.push(SqlValue::Text(status_filter.to_ascii_lowercase()));
                let idx = page_params.len();
                page_clauses.push(format!("LOWER(e.status) = ?{idx}"));
            }
        }
        let count_where = page_clauses.join(" AND ");
        let count_params = page_params.clone();

        if let Some((cursor_start_ms, cursor_run_id)) = cursor_opt.as_ref() {
            page_params.push(SqlValue::Integer(*cursor_start_ms as i64));
            let p_ts = page_params.len();
            page_params.push(SqlValue::Text(cursor_run_id.clone()));
            let p_run = page_params.len();
            page_clauses.push(format!(
                "(e.start_time_ms < ?{p_ts} OR (e.start_time_ms = ?{p_ts} AND e.run_id < ?{p_run}))"
            ));
        }

        let page_where = page_clauses.join(" AND ");
        let fetch_limit = (limit + 1) as i64;
        let fetch_offset = if cursor_opt.is_some() {
            0i64
        } else {
            q.offset as i64
        };
        page_params.push(SqlValue::Integer(fetch_limit));
        let p_lim = page_params.len();
        page_params.push(SqlValue::Integer(fetch_offset));
        let p_off = page_params.len();

        let select_sql = format!(
            "SELECT {SELECT_EXEC_COLS} FROM executions e \
             WHERE {page_where} \
             ORDER BY e.start_time_ms DESC, e.run_id DESC \
             LIMIT ?{p_lim} OFFSET ?{p_off}"
        );

        self.try_with_reader(|conn| {
            // 1. Namespaces list:
            let mut ns_set: BTreeSet<String> = if let Some(tns) = enforced_tenant_ns {
                let mut s = BTreeSet::new();
                s.insert(tns.to_string());
                s
            } else {
                let mut s = BTreeSet::new();
                s.insert("default".to_string());
                for x in extra_namespaces {
                    if !x.trim().is_empty() {
                        s.insert(x.trim().to_string());
                    }
                }
                if let Ok(mut stmt) = conn.prepare("SELECT DISTINCT namespace FROM executions") {
                    if let Ok(rows) = stmt.query_map([], |r| r.get::<_, String>(0)) {
                        for ns in rows.flatten() {
                            if !ns.is_empty() {
                                s.insert(ns);
                            }
                        }
                    }
                }
                s
            };
            if !wildcard_ns && !eff_ns.is_empty() {
                ns_set.insert(eff_ns.clone());
            }

            // 2. Distinct workflow_types & task_queues within namespace scope:
            let mut wf_types_set = BTreeSet::new();
            let mut tqs_set = BTreeSet::new();
            if wildcard_ns {
                if let Ok(mut st) = conn
                    .prepare("SELECT DISTINCT workflow_type FROM executions WHERE workflow_type != ''")
                {
                    if let Ok(rows) = st.query_map([], |r| r.get::<_, String>(0)) {
                        wf_types_set.extend(rows.flatten());
                    }
                }
                if let Ok(mut st) =
                    conn.prepare("SELECT DISTINCT task_queue FROM executions WHERE task_queue != ''")
                {
                    if let Ok(rows) = st.query_map([], |r| r.get::<_, String>(0)) {
                        tqs_set.extend(rows.flatten());
                    }
                }
            } else {
                if let Ok(mut st) = conn.prepare(
                    "SELECT DISTINCT workflow_type FROM executions WHERE namespace = ?1 AND workflow_type != ''",
                ) {
                    if let Ok(rows) = st.query_map(params![eff_ns], |r| r.get::<_, String>(0)) {
                        wf_types_set.extend(rows.flatten());
                    }
                }
                if let Ok(mut st) = conn.prepare(
                    "SELECT DISTINCT task_queue FROM executions WHERE namespace = ?1 AND task_queue != ''",
                ) {
                    if let Ok(rows) = st.query_map(params![eff_ns], |r| r.get::<_, String>(0)) {
                        tqs_set.extend(rows.flatten());
                    }
                }
            }

            // 3. Status counts via SQLite GROUP BY (without loading rows into RAM!):
            let mut counts_by_status: BTreeMap<String, usize> = BTreeMap::new();
            for st_name in [
                "Running",
                "Paused",
                "ColdSleeping",
                "Completed",
                "Failed",
                "Canceled",
                "Terminated",
                "TimedOut",
                "ContinuedAsNew",
                "Pruned",
            ] {
                counts_by_status.insert(st_name.to_string(), 0);
            }
            let group_sql =
                format!("SELECT e.status, COUNT(*) FROM executions e WHERE {base_where} GROUP BY e.status");
            if let Ok(mut grp_stmt) = conn.prepare(&group_sql) {
                if let Ok(rows) = grp_stmt.query_map(params_from_iter(&base_builder.params), |r| {
                    Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?))
                }) {
                    for (st, cnt) in rows.flatten() {
                        *counts_by_status.entry(st).or_insert(0) += cnt.max(0) as usize;
                    }
                }
            }

            // 4. Total matching count (before cursor/offset):
            let total_sql = format!("SELECT COUNT(*) FROM executions e WHERE {count_where}");
            let total_matching = conn
                .query_row(&total_sql, params_from_iter(&count_params), |r| {
                    r.get::<_, i64>(0)
                })
                .unwrap_or(0)
                .max(0) as usize;

            // 5. O(limit) index scan for the requested page:
            let mut stmt = conn
                .prepare(&select_sql)
                .map_err(|e| format!("SQLite query prepare error: {e}"))?;
            let mapped = stmt
                .query_map(params_from_iter(&page_params), row_to_execution_item)
                .map_err(|e| format!("SQLite query execution error: {e}"))?;
            let mut rows = Vec::with_capacity(limit + 1);
            for r in mapped {
                let mut item = r.map_err(|e| format!("SQLite row decode error: {e}"))?;
                if item.close_time_ms.is_none()
                    && matches!(item.status.as_str(), "Running" | "ColdSleeping" | "Paused")
                {
                    item.duration_ms = now.saturating_sub(item.start_time_ms);
                }
                rows.push(item);
            }

            let next_page_token = if rows.len() > limit {
                rows.truncate(limit);
                rows.last()
                    .map(|last| encode_visibility_page_token(last.start_time_ms, &last.run_id))
            } else {
                None
            };

            Ok(ExecutionsListResponse {
                ok: true,
                namespace: eff_ns,
                namespaces: ns_set.into_iter().collect(),
                total_matching,
                counts_by_status,
                workflow_types: wf_types_set.into_iter().collect(),
                task_queues: tqs_set.into_iter().collect(),
                executions: rows,
                next_page_token,
                error: None,
            })
        })?
    }

    /// Execute a visibility query off-core against SQLite WAL; malformed SQL queries fail closed
    /// (`ok: false`, 0 rows) instead of silently matching every workflow!
    pub fn query(
        &self,
        q: &VisibilityQuery,
        enforced_tenant_ns: Option<&str>,
        extra_namespaces: &[String],
    ) -> ExecutionsListResponse {
        self.query_with_token(q, None, enforced_tenant_ns, extra_namespaces)
    }

    pub fn query_with_token(
        &self,
        q: &VisibilityQuery,
        page_token: Option<&str>,
        enforced_tenant_ns: Option<&str>,
        extra_namespaces: &[String],
    ) -> ExecutionsListResponse {
        let tok_opt = page_token.map(str::trim).filter(|s| !s.is_empty());
        match self.query_page(q, tok_opt, enforced_tenant_ns, extra_namespaces) {
            Ok(resp) => resp,
            Err(err_msg) => {
                let eff_ns = if let Some(tns) = enforced_tenant_ns {
                    tns.to_string()
                } else if q.namespace.trim().is_empty() {
                    "default".to_string()
                } else {
                    q.namespace.trim().to_string()
                };
                ExecutionsListResponse {
                    ok: false,
                    namespace: eff_ns.clone(),
                    namespaces: vec![eff_ns],
                    total_matching: 0,
                    counts_by_status: BTreeMap::new(),
                    workflow_types: Vec::new(),
                    task_queues: Vec::new(),
                    executions: Vec::new(),
                    next_page_token: None,
                    error: Some(err_msg),
                }
            }
        }
    }
}

fn run_sqlite_writer_loop(
    conn: Connection,
    is_in_memory: bool,
    mem_rw_gate: Arc<RwLock<()>>,
    rx: mpsc::Receiver<WriterCommand>,
    pending_events: Arc<AtomicUsize>,
    flush_state: Arc<(Mutex<u64>, Condvar)>,
    sse_tx: broadcast::Sender<String>,
) {
    let mut batch: Vec<WriterCommand> = Vec::with_capacity(256);
    let mut shutdown = false;
    let mut last_maintenance = Instant::now();
    let mut batches_since_checkpoint = 0u32;

    while !shutdown {
        batch.clear();
        let first = match rx.recv_timeout(Duration::from_secs(10)) {
            Ok(cmd) => cmd,
            Err(mpsc::RecvTimeoutError::Timeout) => {
                if !is_in_memory {
                    let _ = conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);");
                }
                last_maintenance = Instant::now();
                batches_since_checkpoint = 0;
                continue;
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => break,
        };
        let mut saw_flush_or_shutdown = matches!(
            first,
            WriterCommand::Flush(_)
                | WriterCommand::Checkpoint(_)
                | WriterCommand::UpsertBatchOperation { .. }
                | WriterCommand::StopBatchOperation { .. }
                | WriterCommand::Shutdown
        );
        if matches!(first, WriterCommand::Shutdown) {
            shutdown = true;
        }
        batch.push(first);

        let deadline = Instant::now() + WRITER_BATCH_WINDOW;
        while batch.len() < WRITER_MAX_BATCH {
            if saw_flush_or_shutdown {
                match rx.try_recv() {
                    Ok(cmd) => {
                        if matches!(cmd, WriterCommand::Shutdown) {
                            shutdown = true;
                        }
                        batch.push(cmd);
                    }
                    Err(_) => break,
                }
            } else {
                let Some(rem) = deadline.checked_duration_since(Instant::now()) else {
                    break;
                };
                match rx.recv_timeout(rem) {
                    Ok(cmd) => {
                        if matches!(
                            cmd,
                            WriterCommand::Flush(_)
                                | WriterCommand::Checkpoint(_)
                                | WriterCommand::UpsertBatchOperation { .. }
                                | WriterCommand::StopBatchOperation { .. }
                                | WriterCommand::Shutdown
                        ) {
                            saw_flush_or_shutdown = true;
                        }
                        if matches!(cmd, WriterCommand::Shutdown) {
                            shutdown = true;
                        }
                        batch.push(cmd);
                    }
                    Err(_) => break,
                }
            }
        }

        let mut sse_updates: BTreeMap<(String, String, String), (&'static str, String)> =
            BTreeMap::new();
        let mut max_flush_ticket = 0u64;
        let mut requested_passive_checkpoint = false;
        let mut batch_op_replies: Vec<Box<dyn FnOnce() + Send>> = Vec::new();
        let mut processed_pending = 0usize;

        {
            let _mem_write_guard = if is_in_memory {
                Some(mem_rw_gate.write().unwrap_or_else(|e| e.into_inner()))
            } else {
                None
            };

            let _ = conn.execute_batch("BEGIN IMMEDIATE;");
            for cmd in &batch {
                match cmd {
                    WriterCommand::Event(ev_box) => {
                        processed_pending += 1;
                        match &**ev_box {
                            VisibilityEvent::UpsertExecution(item_box) => {
                                if let Some(stored) =
                                    apply_upsert_in_tx(&conn, (**item_box).clone())
                                {
                                    sse_updates.insert(
                                        (stored.namespace, stored.workflow_id, stored.run_id),
                                        ("execution_updated", stored.status),
                                    );
                                }
                            }
                            VisibilityEvent::PatchExecution {
                                namespace,
                                workflow_id,
                                run_id,
                                status,
                                residency,
                                step_count,
                                total_branches,
                                close_time_ms,
                                last_active_ms,
                                waiting_summary,
                                memo_replace,
                                sa_replace,
                            } => {
                                if let Some(updated) = apply_patch_in_tx(
                                    &conn,
                                    namespace,
                                    workflow_id,
                                    run_id,
                                    status.clone(),
                                    residency.clone(),
                                    *step_count,
                                    *total_branches,
                                    *close_time_ms,
                                    *last_active_ms,
                                    waiting_summary.clone(),
                                    memo_replace.clone(),
                                    sa_replace.clone(),
                                ) {
                                    sse_updates.insert(
                                        (updated.namespace, updated.workflow_id, updated.run_id),
                                        ("execution_updated", updated.status),
                                    );
                                }
                            }
                            VisibilityEvent::DeleteExecution {
                                namespace,
                                workflow_id,
                                run_id,
                            } => {
                                for rk in apply_delete_in_tx(&conn, namespace, workflow_id, run_id)
                                {
                                    sse_updates
                                        .insert(rk, ("execution_deleted", "Deleted".to_string()));
                                }
                            }
                            VisibilityEvent::ReconcileShard { shard_id, items } => {
                                let max_lsn = items.len() as i64;
                                let _ = conn.execute(
                                    "INSERT INTO shard_watermarks (shard_id, applied_lsn) VALUES (?1, ?2)
                                     ON CONFLICT(shard_id) DO UPDATE SET applied_lsn = MAX(shard_watermarks.applied_lsn, excluded.applied_lsn)",
                                    params![*shard_id as i64, max_lsn],
                                );
                                for item in items {
                                    if let Some(stored) = apply_upsert_in_tx(&conn, item.clone()) {
                                        sse_updates.insert(
                                            (stored.namespace, stored.workflow_id, stored.run_id),
                                            ("execution_updated", stored.status),
                                        );
                                    }
                                }
                            }
                        }
                    }
                    WriterCommand::Watermark {
                        shard_id,
                        applied_lsn,
                    } => {
                        processed_pending += 1;
                        let _ = conn.execute(
                            "INSERT INTO shard_watermarks (shard_id, applied_lsn) VALUES (?1, ?2)
                             ON CONFLICT(shard_id) DO UPDATE SET applied_lsn = MAX(shard_watermarks.applied_lsn, excluded.applied_lsn)",
                            params![*shard_id as i64, *applied_lsn as i64],
                        );
                    }
                    WriterCommand::UpsertBatchOperation { record, reply } => {
                        let res = upsert_batch_operation_in_tx(&conn, (**record).clone())
                            .map_err(|e| format!("SQLite batch_operations upsert error: {e}"));
                        let reply_tx = reply.clone();
                        batch_op_replies.push(Box::new(move || {
                            let _ = reply_tx.send(res);
                        }));
                    }
                    WriterCommand::StopBatchOperation {
                        namespace,
                        job_id,
                        reason,
                        close_time_ms,
                        reply,
                    } => {
                        let res = stop_batch_operation_in_tx(
                            &conn,
                            namespace,
                            job_id,
                            reason,
                            *close_time_ms,
                        )
                        .map_err(|e| format!("SQLite batch_operations stop error: {e}"));
                        let reply_tx = reply.clone();
                        batch_op_replies.push(Box::new(move || {
                            let _ = reply_tx.send(res);
                        }));
                    }
                    WriterCommand::Flush(ticket) => {
                        max_flush_ticket = max_flush_ticket.max(*ticket);
                    }
                    WriterCommand::Checkpoint(ticket) => {
                        max_flush_ticket = max_flush_ticket.max(*ticket);
                        requested_passive_checkpoint = true;
                    }
                    WriterCommand::Shutdown => {
                        requested_passive_checkpoint = true;
                    }
                }
            }
            let _ = conn.execute_batch("COMMIT;");
            if requested_passive_checkpoint && !is_in_memory {
                let _ = conn.execute_batch("PRAGMA wal_checkpoint(PASSIVE);");
            }
            batches_since_checkpoint = batches_since_checkpoint.saturating_add(1);
            if !is_in_memory
                && (batches_since_checkpoint >= 64
                    || last_maintenance.elapsed() >= Duration::from_secs(15))
            {
                let closed_cnt: i64 = conn
                    .query_row(
                        "SELECT COUNT(*) FROM executions WHERE status NOT IN ('Running', 'ColdSleeping')",
                        [],
                        |r| r.get(0),
                    )
                    .unwrap_or(0);
                if closed_cnt > MAX_CLOSED_VISIBILITY_ROWS {
                    let excess = (closed_cnt - MAX_CLOSED_VISIBILITY_ROWS).clamp(1, 2000);
                    let _ = conn.execute(
                        "DELETE FROM executions WHERE rowid IN (
                            SELECT rowid FROM executions
                            WHERE status NOT IN ('Running', 'ColdSleeping')
                            ORDER BY start_time_ms ASC
                            LIMIT ?1
                        )",
                        params![excess],
                    );
                    let _ = conn.execute_batch(
                        "DELETE FROM search_attr_index WHERE NOT EXISTS (
                            SELECT 1 FROM executions e
                            WHERE e.namespace = search_attr_index.namespace
                              AND e.workflow_id = search_attr_index.workflow_id
                              AND e.run_id = search_attr_index.run_id
                        );",
                    );
                }
                let _ = conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);");
                last_maintenance = Instant::now();
                batches_since_checkpoint = 0;
            }
        }

        if processed_pending > 0 {
            let _ = pending_events.fetch_update(Ordering::Release, Ordering::Relaxed, |cur| {
                Some(cur.saturating_sub(processed_pending))
            });
        }
        for send_reply in batch_op_replies {
            send_reply();
        }
        if max_flush_ticket > 0 {
            let (lock, cvar) = &*flush_state;
            let mut g = lock.lock().unwrap_or_else(|e| e.into_inner());
            if max_flush_ticket > *g {
                *g = max_flush_ticket;
            }
            cvar.notify_all();
        }
        if sse_tx.receiver_count() > 0 {
            for ((ns, wf, rid), (kind, st)) in sse_updates {
                let now_ts = vis_now_ms();
                let msg = serde_json::json!({
                    "kind": kind,
                    "namespace": ns,
                    "workflow_id": wf,
                    "run_id": rid,
                    "status": st,
                    "timestamp_ms": now_ts,
                    "ts_ms": now_ts,
                })
                .to_string();
                let _ = sse_tx.send(msg);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn sample_item(
        ns: &str,
        wf_id: &str,
        run_id: &str,
        wf_type: &str,
        tq: &str,
        status: &str,
        start_ms: u64,
    ) -> ExecutionListItem {
        let mut memo = BTreeMap::new();
        memo.insert("owner".to_string(), "platform-team".to_string());
        let mut sa = BTreeMap::new();
        sa.insert("Tier".to_string(), Value::String("enterprise".to_string()));
        sa.insert("Priority".to_string(), Value::from(10));
        ExecutionListItem {
            namespace: ns.to_string(),
            workflow_id: wf_id.to_string(),
            run_id: run_id.to_string(),
            root_workflow_id: strip_branch_tag(wf_id).to_string(),
            parent_workflow_id: String::new(),
            workflow_type: wf_type.to_string(),
            task_queue: tq.to_string(),
            status: status.to_string(),
            residency: if status == "ColdSleeping" {
                "Cold".to_string()
            } else {
                "Hot".to_string()
            },
            shard_id: 0,
            branch_id: 0,
            total_branches: 1,
            step_count: 4,
            billable_steps: 2,
            start_time_ms: start_ms,
            close_time_ms: (status == "Completed").then_some(start_ms + 250),
            duration_ms: 250,
            last_active_ms: start_ms + 250,
            waiting_summary: status.to_string(),
            memo,
            search_attributes: sa,
        }
    }

    #[tokio::test]
    async fn visibility_sqlite_wal_persistence_sql_filters_and_tenant_isolation() {
        let dir = std::env::temp_dir().join(format!(
            "flux_vis_sqlite_test_{}_{}",
            std::process::id(),
            vis_now_ms()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let vis = VisibilityEngine::open(Some(dir.clone()));
        vis.record_upsert(sample_item(
            "default",
            "agent-alpha-01",
            "00000000-0000-4000-8000-000000000000",
            "SweAgent",
            "agent-tq",
            "Running",
            1_700_000_001_000,
        ));
        vis.record_upsert(sample_item(
            "default",
            "agent-beta-02",
            "00000000-0000-4000-8000-000000000001",
            "BillingWorkflow",
            "billing-tq",
            "Completed",
            1_700_000_002_000,
        ));
        vis.record_upsert(sample_item(
            "ns-acme",
            "acme-secret-run",
            "00000000-0000-4000-8000-000000000002",
            "AcmeAgent",
            "acme-tq",
            "ColdSleeping",
            1_700_000_003_000,
        ));
        vis.record_shard_watermark(0, 42);

        // Zero sleep needed: immediate read-your-writes flush barrier guarantees visibility!
        assert_eq!(vis.indexed_runs_count(), 3);
        assert_eq!(vis.shard_watermark(0), Some(42));

        // Tenant-scoped query MUST never leak default namespace runs even if namespace="*"!
        let acme_res = vis.query(
            &VisibilityQuery {
                namespace: "*".to_string(),
                include_branches: true,
                limit: 50,
                ..Default::default()
            },
            Some("ns-acme"),
            &[],
        );
        assert_eq!(acme_res.total_matching, 1);
        assert_eq!(acme_res.executions[0].workflow_id, "acme-secret-run");
        assert_eq!(acme_res.counts_by_status["ColdSleeping"], 1);

        // SQL filter with STARTS_WITH + ExecutionStatus + custom SearchAttributes!
        let sql_res = vis.query(
            &VisibilityQuery {
                namespace: "default".to_string(),
                include_branches: true,
                sql_query: "WorkflowId STARTS_WITH 'agent-' AND ExecutionStatus IN ('Running', 'Completed') AND Tier = 'enterprise' AND Priority >= 5".to_string(),
                limit: 50,
                ..Default::default()
            },
            None,
            &[],
        );
        assert!(sql_res.ok);
        assert_eq!(sql_res.total_matching, 2);
        assert_eq!(sql_res.counts_by_status["Running"], 1);
        assert_eq!(sql_res.counts_by_status["Completed"], 1);

        // Reload from `flux.visibility.sqlite` and verify durability + watermark!
        drop(vis);
        let reloaded = VisibilityEngine::open(Some(dir.clone()));
        assert_eq!(reloaded.indexed_runs_count(), 3);
        assert_eq!(reloaded.shard_watermark(0), Some(42));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn visibility_ast_or_between_quoted_spaces_timezone_offsets_feb31_and_cursor_pagination() {
        // Verify Payload decode helper works cleanly with `..Default::default()`:
        let mut sa_fields = HashMap::new();
        sa_fields.insert(
            "Tags".to_string(),
            Payload {
                data: br#"["canary","gpu"]"#.to_vec(),
                ..Default::default()
            },
        );
        let decoded_sa = decode_search_attributes_to_map(Some(&SearchAttributes {
            indexed_fields: sa_fields,
        }));
        assert_eq!(decoded_sa.len(), 1);

        // 1. Timezone offset arithmetic (`2026-12-02T08:00:00+05:00` == `2026-12-02T03:00:00Z` == `2026-12-01T23:00:00-04:00`):
        let utc_ms = parse_rfc3339_to_ms("2026-12-02T03:00:00Z").unwrap();
        let plus5_ms = parse_rfc3339_to_ms("2026-12-02T08:00:00+05:00").unwrap();
        let minus4_ms = parse_rfc3339_to_ms("2026-12-01T23:00:00-04:00").unwrap();
        assert_eq!(utc_ms, plus5_ms);
        assert_eq!(utc_ms, minus4_ms);

        // Impossible calendar dates MUST be rejected (`None` / `Err`):
        assert!(parse_rfc3339_to_ms("2026-02-31T00:00:00Z").is_none());
        assert!(parse_rfc3339_to_ms("2026-02-29T00:00:00Z").is_none()); // 2026 is not a leap year
        assert!(parse_rfc3339_to_ms("2028-02-29T00:00:00Z").is_some()); // 2028 IS a leap year

        let vis = VisibilityEngine::in_memory();

        // Insert 5 workflows with quoted spaces/keywords, parent workflow IDs, and custom SAs:
        let mut w1 = sample_item(
            "default",
            "sign in flow",
            "run-001",
            "AuthFlow",
            "auth-tq",
            "Running",
            utc_ms - 10_000,
        );
        w1.search_attributes
            .insert("Score".to_string(), Value::from(15));
        w1.search_attributes
            .insert("Tags".to_string(), serde_json::json!(["alpha", "beta"]));
        vis.record_upsert(w1);

        let mut w2 = sample_item(
            "default",
            "checkout AND pay OR NOT IN",
            "run-002",
            "BillingFlow",
            "pay-tq",
            "Completed",
            utc_ms,
        );
        w2.parent_workflow_id = "parent-root-99".to_string();
        w2.search_attributes
            .insert("Score".to_string(), Value::from(50));
        vis.record_upsert(w2);

        for idx in 3..=7u64 {
            let mut wi = sample_item(
                "default",
                &format!("batch-job-{idx:02}"),
                &format!("run-{idx:03}"),
                "BatchJob",
                "batch-tq",
                "Completed",
                utc_ms + idx * 1000,
            );
            wi.search_attributes
                .insert("Score".to_string(), Value::from((idx * 10) as i64));
            vis.record_upsert(wi);
        }

        // 2. Quoted spaces containing `'sign in flow'` and `'checkout AND pay OR NOT IN'` + `OR` + nested parens:
        let or_resp = vis
            .query_page(
                &VisibilityQuery {
                    namespace: "default".to_string(),
                    include_branches: true,
                    sql_query: "(WorkflowId = 'sign in flow' OR WorkflowId = 'checkout AND pay OR NOT IN') AND NOT (ExecutionStatus = 'Failed')".to_string(),
                    limit: 50,
                    ..Default::default()
                },
                None,
                None,
                &[],
            )
            .unwrap();
        assert_eq!(or_resp.total_matching, 2);

        // 3. `ParentWorkflowId IS NULL` vs `ParentWorkflowId IS NOT NULL` (`claude 4.8`):
        let child_only = vis
            .query_page(
                &VisibilityQuery {
                    namespace: "default".to_string(),
                    include_branches: true,
                    sql_query: "ParentWorkflowId IS NOT NULL".to_string(),
                    limit: 50,
                    ..Default::default()
                },
                None,
                None,
                &[],
            )
            .unwrap();
        assert_eq!(child_only.total_matching, 1);
        assert_eq!(child_only.executions[0].run_id, "run-002");

        let roots_only = vis
            .query_page(
                &VisibilityQuery {
                    namespace: "default".to_string(),
                    include_branches: true,
                    sql_query: "ParentWorkflowId IS NULL".to_string(),
                    limit: 50,
                    ..Default::default()
                },
                None,
                None,
                &[],
            )
            .unwrap();
        assert_eq!(roots_only.total_matching, 6);

        // 4. `BETWEEN` with `+05:00` and `-04:00` timezone offsets + custom SA `BETWEEN`:
        let between_resp = vis
            .query_page(
                &VisibilityQuery {
                    namespace: "default".to_string(),
                    include_branches: true,
                    sql_query: "StartTime BETWEEN '2026-12-02T08:00:00+05:00' AND '2026-12-01T23:00:04-04:00' AND Score BETWEEN 40 AND 55".to_string(),
                    limit: 50,
                    ..Default::default()
                },
                None,
                None,
                &[],
            )
            .unwrap();
        // Matches `run-002` (StartTime = utc_ms, Score = 50), `run-004` (StartTime = utc_ms + 4000, Score = 40):
        assert_eq!(between_resp.total_matching, 2);

        // 5. Feb 31 & malformed syntax MUST return `Err` on `query_page` and `ok: false` (0 rows) on `query`:
        let feb31_err = vis
            .query_page(
                &VisibilityQuery {
                    namespace: "default".to_string(),
                    include_branches: true,
                    sql_query: "StartTime >= '2026-02-31T00:00:00Z'".to_string(),
                    limit: 50,
                    ..Default::default()
                },
                None,
                None,
                &[],
            )
            .unwrap_err();
        assert!(feb31_err.contains("2026-02-31"), "got: {feb31_err}");

        let syntax_resp = vis.query(
            &VisibilityQuery {
                namespace: "default".to_string(),
                include_branches: true,
                sql_query: "WorkflowId = 'unclosed OR DROP TABLE executions;--".to_string(),
                limit: 50,
                ..Default::default()
            },
            None,
            &[],
        );
        assert!(!syntax_resp.ok);
        assert!(syntax_resp.executions.is_empty());
        assert_eq!(
            vis.indexed_runs_count(),
            7,
            "SQL injection attempt must never touch tables"
        );

        // 6. Keyset cursor pagination `(start_time_ms DESC, run_id DESC)` across all 7 rows in pages of 2:
        let mut collected_runs = Vec::new();
        let mut cursor: Option<String> = None;
        loop {
            let page = vis
                .query_page(
                    &VisibilityQuery {
                        namespace: "default".to_string(),
                        include_branches: true,
                        limit: 2,
                        ..Default::default()
                    },
                    cursor.as_deref(),
                    None,
                    &[],
                )
                .unwrap();
            assert_eq!(page.total_matching, 7);
            for ex in &page.executions {
                collected_runs.push(ex.run_id.clone());
            }
            if page.next_page_token.is_none() {
                break;
            }
            cursor = page.next_page_token;
        }
        assert_eq!(
            collected_runs,
            vec!["run-007", "run-006", "run-005", "run-004", "run-003", "run-002", "run-001"]
        );

        // 7. Hostile SQL AST recursion, IN-list cap, NUL-byte, and integer-overflow rejection:
        let deep_parens = format!("{}WorkflowId = 'a'{}", "(".repeat(200), ")".repeat(200));
        let deep_not = format!("{}WorkflowId = 'a'", "NOT ".repeat(120));
        let huge_in = format!(
            "WorkflowId IN ({})",
            (0..300)
                .map(|i| format!("'id{i}'"))
                .collect::<Vec<_>>()
                .join(",")
        );
        for hostile_q in [
            deep_parens.as_str(),
            deep_not.as_str(),
            huge_in.as_str(),
            "WorkflowId = 'bad\0nul'",
            "Priority > 99999999999999999999999999999999999999",
        ] {
            let err = vis
                .query_page(
                    &VisibilityQuery {
                        namespace: "default".to_string(),
                        include_branches: true,
                        sql_query: hostile_q.to_string(),
                        limit: 10,
                        ..Default::default()
                    },
                    None,
                    None,
                    &[],
                )
                .unwrap_err();
            assert!(!err.is_empty());
        }
    }
}
