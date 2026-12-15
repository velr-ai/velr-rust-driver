//! An embedded property-graph database with openCypher query support.
//!
//! Start with the [`getting_started`] guide, then use [`guide`] for detailed
//! integrations and [`query_language`] for supported query syntax and functions.
//!
//! Velr follows openCypher query validation and error categories and supports additional
//! Cypher features for subqueries, fulltext search, and vector search. With a Velr 0.2.62+
//! runtime, query fulltext/vector indexes through `MATCH ... SEARCH ... SCORE AS ...`;
//! existing search `CALL` procedures remain supported. See [`guide`] and [`query_language`].
//!
//! Open an in-memory or file-backed database with [`Velr`], bind application data with
//! [`params!`], and read results through [`TableResult`]. The native runtime is bundled for
//! supported platforms; see the [getting-started guide](crate::getting_started)
//! for installation, platform support, and search examples.
//!
//! ```
//! # fn main() -> velr::Result<()> {
//! let db = velr::Velr::open(None)?;
//! db.run_with_params("CREATE (:Person {name: $name})", velr::params! { name: "Alice" }?)?;
//! let mut table = db.exec_one("MATCH (p:Person) RETURN p.name AS name")?;
//! let names = table.collect(|row| match row[0] {
//!     velr::CellRef::Text(bytes) => Ok(String::from_utf8_lossy(bytes).into_owned()),
//!     _ => Ok(String::new()),
//! })?;
//! assert_eq!(names, ["Alice"]);
//! # Ok(())
//! # }
//! ```
//!
//! Use [`Velr::run`] for writes whose results you do not need, [`Velr::exec_one`] when
//! exactly one result table is expected, and [`Velr::exec`] for multiple statements or tables.
//! [`VelrTx`] provides transactions and savepoints. With the default `arrow-ipc` feature,
//! `Velr::bind_arrow` imports columnar data and `TableResult::to_arrow_ipc_file` exports it.
//!
//! # Threading model
//!
//! [`Velr`] is **`Send` + `!Sync`**. Move an idle connection to another thread,
//! or open a separate connection per thread for parallel work. Concurrent shared
//! use of one connection is unsupported, including when it is wrapped in `Arc`.
//!
//! Result and transaction handles are **`!Send` + `!Sync`**:
//! [`ExecTables`], [`TableResult`], [`RowIter`], [`VelrTx`], [`ExecTablesTx`],
//! [`VelrSavepoint`], and [`ExplainTrace`]. Keep these handles on their creating thread.
//!
//! # Results and lifetimes
//!
//! Queries produce **zero or more result tables**:
//! - [`Velr::exec`] / [`VelrTx::exec`] stream tables via [`ExecTables`] / [`ExecTablesTx`].
//! - [`Velr::exec_one`] / [`VelrTx::exec_one`] return a single [`TableResult`].
//!
//! Rows are processed via callbacks. Individual cell values are represented by [`CellRef`], which
//! may borrow bytes from buffers owned by the underlying row cursor. For `Text`/`Json` values, the
//! borrowed bytes remain valid until the next call to [`RowIter::next`] on the same iterator (or
//! until the iterator is dropped). In typical usage this means the borrows are scoped to the row
//! callback invocation.
//!
//! # Bounded result previews
//!
//! For projected column names and a small sample, use [`QueryOptions`] with
//! [`Velr::exec_with_options`], [`Velr::exec_one_with_options`], or [`Velr::run_with_options`].
//! The row cap limits the number of rows returned from each result table.
//!
//! ```
//! # use velr::{QueryOptions, Velr};
//! # fn main() -> velr::Result<()> {
//! let db = Velr::open(None)?;
//! let mut table = db.exec_one_with_options(
//!     "UNWIND [1,2,3,4,5,6] AS x RETURN x ORDER BY x LIMIT 10",
//!     QueryOptions::max_result_rows(5),
//! )?;
//!
//! assert_eq!(table.column_names(), &["x".to_string()]);
//! let rows = table.collect(|row| Ok(format!("{:?}", row[0])))?;
//! assert_eq!(rows.len(), 5);
//! # Ok(())
//! # }
//! ```
//!
//! Existing Cypher `LIMIT` clauses apply. For example, `LIMIT 3` with
//! `QueryOptions::max_result_rows(5)` emits at most three rows, while `LIMIT 10` with the same
//! option emits at most five rows. Use `QueryOptions::max_result_rows(0)` when you want result
//! table metadata, including column names, without materializing any rows.
//!
//! # Query cancellation and timeouts
//!
//! Set a time budget with [`QueryOptions::with_timeout`] and attach a
//! [`CancellationToken`] with [`QueryOptions::with_cancellation`]. The controls
//! apply to query execution and subsequent table and row fetches. Share a clone
//! of the token with the thread that handles stop requests. Use [`Error::kind`]
//! on execution and fetch errors to distinguish [`ErrorKind::Cancelled`] and
//! [`ErrorKind::DeadlineExceeded`].
//!
//! # Query parameter binding
//!
//! Use [`params!`] or [`QueryParams`] for params-only calls, or combine params with bounded
//! previews through [`QueryOptions`]. Query text uses `$name`; API parameter names omit the
//! leading `$`.
//!
//! ```
//! # use velr::{QueryOptions, Velr};
//! # fn main() -> velr::Result<()> {
//! let db = Velr::open(None)?;
//! db.run_with_params(
//!     "CREATE (:Person {name: $name, age: $age})",
//!     velr::params! {
//!         name: "Alice",
//!         age: 42_i64,
//!     }?,
//! )?;
//!
//! let mut table = db.exec_one_with_options(
//!     "MATCH (p:Person) WHERE p.age >= $min_age RETURN p.name AS name ORDER BY name",
//!     QueryOptions::max_result_rows(20).with_param("min_age", 18_i64)?,
//! )?;
//! assert_eq!(table.column_names(), &["name".to_string()]);
//! # Ok(())
//! # }
//! ```
//!
//! # Errors
//!
//! Most operations return [`Result<T>`]. On failure, you get an [`Error`] containing a numeric
//! API status code and a human-readable message. Cypher diagnostics identify the error
//! category, such as `SyntaxError`, `TypeError`, `ArgumentError`, or `ParameterMissing`,
//! and its compile-time or runtime phase, followed by an explanation. Diagnostic wording can
//! include query locations and guidance for correcting the query.
//!
//! Parameter construction can return
//! [`QueryParamError`], which converts to [`Error`] when using `?` in a [`Result`].
//! Execution can fail when starting a query, advancing tables, or fetching rows; propagate errors
//! at every stage. Callback errors from row iteration are returned to the caller unchanged.
//! A runtime error can be reported before a result table is returned: the phase describes the
//! Cypher error, rather than which driver call reports it.
//!
//! Use [`Error::kind`] for stable classification, [`Error::is_query_error`] to
//! handle the complete Cypher error family, and [`Error::detail`] for typed
//! detail identifiers. [`Error::diagnostic`] supplies the raw identifiers,
//! phase and source information. Use [`Error::application`] to return an
//! application failure from a row callback while preserving its source.
//! Older runtimes can omit metadata. [`Error::is_retryable`] identifies a
//! condition that may clear; it does not guarantee safe replay of a write.
//!
//! # Schema migration and introspection
//!
//! Use [`Velr::current_schema_version`] to get the schema version supported by this runtime.
//! Supported older formats can be opened for version inspection and explicit migration,
//! but graph queries, including reads, require the current format. Reopen read-only
//! connections after migrating through a writable connection.
//!
//! Use [`Velr::schema_version`], [`Velr::current_schema_version`], and
//! [`Velr::needs_migration`] to inspect the connection state. Use [`Velr::migrate`] or execute
//! `MIGRATE DATABASE` from maintenance code when upgrading is intended.
//! Use [`Velr::vacuum`] or execute `VACUUM DATABASE` from maintenance code to compact a writable,
//! current-schema database outside an open transaction.
//!
//! `SHOW CURRENT GRAPH SHAPE` exposes Velr's observed graph schema: labels, relationship types,
//! properties, observed value types, and counts. Use `YIELD` to compose it with `WHERE` and
//! `RETURN`, or `YIELD *` to inspect the full row shape.
//!
//! Create a fulltext index with `CREATE FULLTEXT INDEX` and query it with `SEARCH`
//! in `MATCH` on a 0.2.62+ runtime. `CALL db.index.fulltext.queryNodes(...)` remains supported.
//! Writable connections repair missing or corrupt fulltext index data; read-only opening
//! never repairs the database file. The grammar supports terms, phrases, field scoping, boolean grouping,
//! required/excluded terms, phrase slop, phrase-prefix, boosts, and `*` match-all. `score` is a
//! unnormalized, query-specific relevance score. Higher scores rank results higher;
//! compare scores within the same query's result set.
//!
//! # Vector search
//!
//! Velr supports two vector index shapes through Cypher:
//!
//! - Stored vectors: `CREATE VECTOR INDEX chunkEmbedding FOR (n:Chunk) ON (n.embedding) ...`
//!   indexes an existing vector/list property. On a 0.2.62+ runtime, query it through
//!   `MATCH (n) SEARCH n IN (VECTOR INDEX chunkEmbedding FOR $vector LIMIT $limit)`,
//!   optionally followed by `SCORE AS score`. Vector `CALL` procedures remain supported.
//! - Embedder-backed vectors: `CREATE VECTOR INDEX paperEmbedding FOR (n:Paper) ON EACH
//!   [n.title, n.abstract] OPTIONS { indexConfig: { embedder: 'text', dimensions: 384 } }`
//!   uses a callback registered with [`Velr::register_vector_embedder`]. Pass text query
//!   payloads to the same registered embedder.
//!
//! Writable connections repair missing or corrupt vector index data according to the index
//! configuration. Register required embedders before writing/querying embedder-backed indexes.
//! Read-only opening never repairs the database file.
//!
//! `OPTIONS { indexConfig: ... }` configures Velr vector indexes. Prefer the Neo4j-style names
//! where they exist; shorter aliases are accepted for existing queries and examples.
//!
//! | Option | Accepted aliases | Meaning |
//! |---|---|---|
//! | `` `vector.dimensions` `` | `dimensions` | Required vector width. Every stored vector, embedder output, and query vector must contain exactly this many values. |
//! | `` `vector.similarity_function` `` | `metric`, `similarity_function` | Distance function: `cosine`, `l2`/`euclidean`, or `dot`/`inner_product`/`max_inner_product`. |
//! | `embedder` | `velr.embedder` | Name of a registered callback for `ON EACH [...]` indexes. Omit it for stored-vector indexes such as `ON (n.embedding)`. |
//! | `embedder_fingerprint` | `embedderFingerprint`, `velr.embedder_fingerprint` | Optional model/version metadata stored with the index definition. |
//! | `cache_policy` | `cachePolicy` | Embedder-backed indexes only. `required` stores generated embeddings so index files can be rebuilt without recomputing them; `best_effort` skips cache write errors; `none` stores no generated embedding cache. Defaults: `required` with `embedder`, `none` without. Stored-vector indexes require `none`. |
//!
//! HNSW tuning options are `` `vector.hnsw.m` `` (`1..512` neighbor links per vector),
//! `` `vector.hnsw.ef_construction` `` (`1..3200` build candidates per inserted vector), and
//! `` `vector.hnsw.ef_search` `` (`1..3200` query candidates) for graph traversal. Higher values
//! can improve recall, usually with more memory, larger index files, slower builds, or slower
//! queries. Velr's default query-time candidate pool is `64`.

#![allow(unsafe_code)]
#![warn(missing_docs)]

/// Installation, runnable first queries, and core application workflows.
/// Detailed driver usage, integration examples, and resource contracts.
pub mod guide;

/// Installation, runnable first queries, and core application workflows.
pub mod getting_started;

#[doc = include_str!("../QUERY_LANGUAGE.md")]
pub mod query_language {}

mod api;
mod cancellation;
mod diagnostic;
mod extensions;
mod runtime;
mod sys;

use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, BTreeSet, HashMap},
    ffi::{CStr, CString},
    fmt,
    hash::BuildHasher,
    marker::PhantomData,
    os::raw::{c_char, c_void},
    panic::{catch_unwind, AssertUnwindSafe},
    ptr::NonNull,
    rc::Rc,
    sync::Arc,
    time::Duration,
};

pub use cancellation::CancellationToken;
use cancellation::{require_control_api, NativeQueryControl};
pub use diagnostic::{ErrorDetail, ErrorDiagnostic, ErrorPosition};
pub use extensions::{Extension, VelrBuilder};
use serde_json::Value as JsonValue;
use sys as ffi;
use velr_types::{decode_property_value, StorageValueRef};

/// Typed property values used by embedding callbacks and applications.
pub use velr_types::{
    AffineTransform3Value, CadGeometryValue, DateValue, DurationValue, GeographyValue, GeometryShape, GeometryValue, LineStringValue,
    LinearRingValue, ListIter, ListValue, LocalDateTimeValue, LocalTimeValue, PointValue,
    PolygonValue, Position, PropertyValue, PropertyValueRef, VectorElem, VectorIter, VectorStorage,
    VectorType, VectorValue, ZonedDateTimeValue, ZonedTimeValue,
};

/// Convenience result type used throughout the public API.
pub type Result<T> = std::result::Result<T, Error>;

/// Error returned by the Velr API.
///
/// [`Self::code`] describes the API failure, such as an invalid argument or execution
/// failure. [`Self::message`] contains its human-readable description, or an empty string
/// when no description is supplied. Cypher diagnostics identify the error category
/// and compile-time or runtime phase, with an explanation of the problem.
///
/// Query errors can be returned when starting execution, advancing result tables, or
/// fetching rows. The Cypher phase is independent of which operation returns the error.
///
/// Cypher categories include `SyntaxError` for invalid query syntax or static validation,
/// `TypeError` for incompatible value types, `ArgumentError` for arguments outside an
/// operation's domain, `ParameterMissing` for an unbound parameter, `ArithmeticError` for
/// undefined arithmetic or overflow, `EntityNotFound` for access to a deleted graph entity,
/// `ConstraintVerificationFailed` for a graph constraint violation, and `SemanticError`
/// for a graph semantic rule violation.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct Error {
    /// Numeric API status code; distinct from the Cypher error category in the message.
    pub code: i32,
    /// Human-readable diagnostic, including the category and phase for Cypher errors.
    ///
    /// Other API failures can have an empty message. Diagnostic wording can change;
    /// preserve the full message when displaying or logging a failure.
    pub message: String,
    diagnostic: Option<ErrorDiagnostic>,
    cause: Option<Arc<dyn std::error::Error + Send + Sync>>,
}

/// Machine-readable classification of a Velr operation error.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum ErrorKind {
    /// The caller canceled execution or result fetching.
    Cancelled,
    /// The query's deadline expired before execution or result fetching finished.
    DeadlineExceeded,
    /// Invalid Cypher syntax or static query validation.
    Syntax,
    /// A Cypher semantic rule was violated.
    Semantic,
    /// A Cypher value has an incompatible type.
    Type,
    /// A parameter is missing or a query argument is invalid.
    Parameter,
    /// A referenced procedure is unavailable.
    ProcedureNotFound,
    /// A referenced graph entity no longer exists.
    EntityNotFound,
    /// A graph constraint was violated.
    Constraint,
    /// Arithmetic overflowed or is undefined.
    Arithmetic,
    /// Another connection is temporarily preventing database access.
    DatabaseBusy,
    /// The operation requires a writable connection.
    ReadOnly,
    /// The database requires explicit migration before this operation.
    MigrationRequired,
    /// A handle is closed, consumed, or used in an invalid state.
    HandleState,
    /// A filesystem or other operating-system operation failed.
    Io,
    /// A classified Cypher failure without a more specific known kind.
    Query,
    /// Another database, driver, or runtime failure.
    Other,
}

impl Error {
    /// Classify a query execution or result-fetch error for programmatic handling.
    pub fn kind(&self) -> ErrorKind {
        match self.code {
            code if code == ffi::velr_code::VELR_ECANCELLED as i32 => ErrorKind::Cancelled,
            code if code == ffi::velr_code::VELR_EDEADLINE as i32 => ErrorKind::DeadlineExceeded,
            _ => match self
                .diagnostic
                .as_ref()
                .and_then(|value| value.category.as_deref())
            {
                Some("SyntaxError") => ErrorKind::Syntax,
                Some("SemanticError") => ErrorKind::Semantic,
                Some("TypeError") => ErrorKind::Type,
                Some("ParameterMissing") => ErrorKind::Parameter,
                Some("ArgumentError")
                    if self
                        .diagnostic
                        .as_ref()
                        .and_then(|value| value.kind.as_deref())
                        .map_or(true, |kind| kind == "query") =>
                {
                    ErrorKind::Parameter
                }
                Some("ProcedureNotFound") => ErrorKind::ProcedureNotFound,
                Some("ProcedureError")
                    if self
                        .diagnostic
                        .as_ref()
                        .and_then(|value| value.detail.as_deref())
                        == Some("ProcedureNotFound") =>
                {
                    ErrorKind::ProcedureNotFound
                }
                Some("EntityNotFound") => ErrorKind::EntityNotFound,
                Some("ConstraintVerificationFailed") => ErrorKind::Constraint,
                Some("ArithmeticError") => ErrorKind::Arithmetic,
                Some("DatabaseBusy") => ErrorKind::DatabaseBusy,
                Some("ReadOnly" | "ReadOnlyError") => ErrorKind::ReadOnly,
                Some("MigrationRequired") => ErrorKind::MigrationRequired,
                Some("DatabaseStateError")
                    if self
                        .diagnostic
                        .as_ref()
                        .and_then(|value| value.detail.as_deref())
                        == Some("MigrationRequired") =>
                {
                    ErrorKind::MigrationRequired
                }
                Some("HandleState") => ErrorKind::HandleState,
                Some("QueryCancelled") => ErrorKind::Cancelled,
                Some("DeadlineExceeded") => ErrorKind::DeadlineExceeded,
                Some("IOError") => ErrorKind::Io,
                _ if self
                    .diagnostic
                    .as_ref()
                    .and_then(|value| value.kind.as_deref())
                    == Some("query") =>
                {
                    ErrorKind::Query
                }
                _ if self.code == ffi::velr_code::VELR_ESTATE as i32 => ErrorKind::HandleState,
                _ => ErrorKind::Other,
            },
        }
    }

    /// Whether this error belongs to the Cypher language error family.
    ///
    /// Includes syntax, semantic, type, parameter, procedure, entity, constraint,
    /// arithmetic, and otherwise classified query failures. Cancellation,
    /// deadlines, database conditions, handle-state, I/O, and application errors
    /// are separate families and return `false`. An older runtime without typed
    /// metadata can leave a query failure unclassified; no report text is parsed.
    ///
    /// This applies to errors returned during execution and result consumption.
    pub fn is_query_error(&self) -> bool {
        matches!(
            self.kind(),
            ErrorKind::Syntax
                | ErrorKind::Semantic
                | ErrorKind::Type
                | ErrorKind::Parameter
                | ErrorKind::ProcedureNotFound
                | ErrorKind::EntityNotFound
                | ErrorKind::Constraint
                | ErrorKind::Arithmetic
                | ErrorKind::Query
        )
    }

    /// Return a typed diagnostic detail supplied by the runtime.
    ///
    /// Returns `None` when the runtime supplied no detail, including errors
    /// created by application code. Unknown identifiers return
    /// [`ErrorDetail::Other`]; the original identifier remains available in
    /// [`ErrorDiagnostic::detail`] through [`Self::diagnostic`].
    pub fn detail(&self) -> Option<ErrorDetail> {
        self.diagnostic.as_ref()?.detail_kind()
    }

    /// Construct an application error from a source error or message.
    ///
    /// Accepts errors that own their data and are safe to share across threads,
    /// boxed errors, [`String`], and `&str` messages. The source's display text
    /// becomes [`Self::message`], and the original error remains available through
    /// [`std::error::Error::source`], including after cloning this error. String
    /// messages are stored as an error source with the same display text.
    ///
    /// The returned error has [`ErrorKind::Other`], no runtime diagnostic, and
    /// the generic failure status (`-4`) in [`Self::code`]. It is not retryable.
    /// Row callbacks return it unchanged; use `map_err(Error::application)` when
    /// converting an application result into a Velr result.
    ///
    /// ```
    /// use std::error::Error as _;
    /// use velr::Error;
    ///
    /// let original = "invalid integer".parse::<i64>().unwrap_err();
    /// let error = Error::application(original);
    /// assert!(error.source().unwrap().is::<std::num::ParseIntError>());
    /// assert!(!error.is_query_error());
    ///
    /// fn parse_count(text: &str) -> velr::Result<i64> {
    ///     text.parse().map_err(Error::application)
    /// }
    /// assert_eq!(parse_count("42").unwrap(), 42);
    /// ```
    pub fn application(source: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> Self {
        let source = source.into();
        Self {
            code: ffi::velr_code::VELR_EERR as i32,
            message: source.to_string(),
            diagnostic: None,
            cause: Some(Arc::from(source)),
        }
    }

    /// Construct an error with a numeric operation status and rendered message.
    ///
    /// Use [`Self::application`] for application or row-callback failures that do
    /// not need an explicit operation status. This constructor preserves the
    /// supplied message and has no runtime diagnostic or source attached.
    pub fn new(code: i32, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            diagnostic: None,
            cause: None,
        }
    }

    /// Construct an error while preserving its underlying Rust error.
    ///
    /// The source is available through [`std::error::Error::source`]. It must
    /// own its data and be safe to share across threads. The rendered message
    /// remains the supplied `message`.
    pub fn with_source(
        code: i32,
        message: impl Into<String>,
        source: impl std::error::Error + Send + Sync + 'static,
    ) -> Self {
        let mut error = Self::new(code, message);
        error.cause = Some(Arc::new(source));
        error
    }

    /// Return structured metadata supplied by the runtime, if available.
    ///
    /// Older runtimes and errors constructed by application code may have no
    /// metadata. The returned reference remains valid while this error is alive.
    pub fn diagnostic(&self) -> Option<&ErrorDiagnostic> {
        self.diagnostic.as_ref()
    }

    /// Whether the underlying condition may clear on a later attempt.
    ///
    /// This is not a guarantee that replaying a write or transaction is safe.
    pub fn is_retryable(&self) -> bool {
        !matches!(
            self.kind(),
            ErrorKind::Cancelled | ErrorKind::DeadlineExceeded
        ) && self
            .diagnostic
            .as_ref()
            .is_some_and(|details| details.retryable)
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.message.is_empty() {
            write!(f, "velr error (code {})", self.code)
        } else {
            write!(f, "velr error (code {}): {}", self.code, self.message)
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.cause
            .as_deref()
            .map(|source| source as &dyn std::error::Error)
    }
}

/// A Cypher value supplied out-of-band through [`QueryParams`].
///
/// Values are bound as data and are never parsed as Cypher text. For example,
/// `QueryValue::String("RETURN 1".to_string())` is a Cypher string value, not executable text.
///
/// This covers the openCypher parameter value surface: `null`, booleans, signed 64-bit integers,
/// finite floats and NaN, strings, lists, and maps with string keys.
#[derive(Debug, Clone, PartialEq)]
pub enum QueryValue {
    /// The Cypher `null` value.
    Null,
    /// A Cypher `BOOLEAN`.
    Bool(bool),
    /// A Cypher `INTEGER`.
    Integer(i64),
    /// A Cypher `FLOAT`.
    Float(f64),
    /// A Cypher `STRING`.
    String(String),
    /// A Cypher list.
    List(Vec<QueryValue>),
    /// A Cypher map.
    Map(BTreeMap<String, QueryValue>),
}

/// Named parameters supplied to a Cypher query.
///
/// Query text references parameters with `$name`; API callers pass the name without the leading
/// `$`, for example `QueryParams::new().with("name", "Alice")?`. Numeric parameter names are
/// passed the same way, so `$1` in query text is bound with the key `"1"`.
///
/// Parameters are sent to the runtime separately from the Cypher text. They are suitable for user
/// data because strings and other values cannot be interpreted as query fragments.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct QueryParams {
    values: BTreeMap<String, QueryValue>,
    cad_values: BTreeMap<String, Arc<[u8]>>,
}

/// Error returned while constructing or binding query parameters.
///
/// Parameter names must be non-empty and omit the leading `$`; values must fit their
/// Cypher types, including signed 64-bit integers, finite floats, and NaN.
/// Display this error to obtain its diagnostic, or convert it into [`Error`] with `?`.
///
/// A parameter referenced in a query but absent from [`QueryParams`] is reported during
/// query execution as [`Error`] with a `ParameterMissing` diagnostic.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueryParamError {
    message: String,
}

impl QueryParamError {
    /// Create a parameter-construction error with a human-readable message.
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

impl fmt::Display for QueryParamError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for QueryParamError {}

impl From<QueryParamError> for Error {
    fn from(value: QueryParamError) -> Self {
        Error::with_source(ffi::velr_code::VELR_EARG as i32, value.to_string(), value)
    }
}

/// Fallible conversion from a Rust value into a Cypher parameter value.
///
/// Implementations are provided for `QueryValue`, `()`, `Option<T>`, booleans, signed and
/// unsigned integer types that fit in Cypher `INTEGER`, `f32`/`f64` finite floats and NaN, `String`,
/// `&str`, `Vec<T>`, `BTreeMap<String, T>`, `HashMap<String, T>`, and `serde_json::Value`.
pub trait TryIntoQueryValue {
    /// Convert this Rust value into a Cypher parameter value.
    ///
    /// # Errors
    ///
    /// Returns [`QueryParamError`] for integers outside the signed 64-bit range,
    /// infinities, or invalid values nested inside lists and maps.
    fn try_into_query_value(self) -> std::result::Result<QueryValue, QueryParamError>;
}

impl QueryParams {
    /// Create an empty parameter map.
    pub fn new() -> Self {
        Self::default()
    }

    /// Return a new parameter map with one additional named value.
    ///
    /// Replaces an existing value with the same name. The name must be non-empty
    /// and must not include the leading `$` used in Cypher text.
    ///
    /// # Errors
    ///
    /// Returns [`QueryParamError`] if the name or value cannot be represented as a Cypher
    /// parameter value.
    pub fn with<V>(
        mut self,
        name: impl Into<String>,
        value: V,
    ) -> std::result::Result<Self, QueryParamError>
    where
        V: TryIntoQueryValue,
    {
        self.insert(name, value)?;
        Ok(self)
    }

    /// Insert or replace one named value.
    ///
    /// The name must be non-empty and must not include the leading `$` used in Cypher text.
    /// A validation error leaves the existing map unchanged.
    ///
    /// # Errors
    ///
    /// Returns [`QueryParamError`] if the name or value cannot be represented as a Cypher
    /// parameter value.
    pub fn insert<V>(
        &mut self,
        name: impl Into<String>,
        value: V,
    ) -> std::result::Result<(), QueryParamError>
    where
        V: TryIntoQueryValue,
    {
        let name = name.into();
        validate_parameter_name(&name)?;
        let value = value.try_into_query_value()?;
        validate_query_value(&value)?;
        self.cad_values.remove(&name);
        self.values.insert(name, value);
        Ok(())
    }

    /// Bind geometry to a top-level named parameter. The name omits the leading `$`.
    /// A valid binding replaces any earlier value with the same name.
    ///
    /// # Errors
    /// Returns [`QueryParamError`] for an invalid name or geometry. Query execution
    /// requires a runtime with [`Velr::supports_cad_parameters`]. Bounded curves,
    /// standalone surfaces, and sectioned sweeps also require
    /// [`Velr::supports_extended_cad_values`].
    pub fn with_cad_geometry(
        self,
        name: impl Into<String>,
        value: &CadGeometryValue,
    ) -> std::result::Result<Self, QueryParamError> {
        self.with_cad_bytes(name.into(), value.encode_blob())
    }

    /// Bind an affine transform to a top-level named parameter. The name omits
    /// the leading `$`. A valid binding replaces any earlier value with the same name.
    ///
    /// # Errors
    /// Returns [`QueryParamError`] for an invalid name or transform. Query execution
    /// requires a runtime with [`Velr::supports_cad_parameters`].
    pub fn with_affine_transform3(
        self,
        name: impl Into<String>,
        value: &AffineTransform3Value,
    ) -> std::result::Result<Self, QueryParamError> {
        self.with_cad_bytes(name.into(), value.encode_blob())
    }

    fn with_cad_bytes(
        mut self,
        name: String,
        encoded: std::result::Result<Vec<u8>, velr_types::EncodeError>,
    ) -> std::result::Result<Self, QueryParamError> {
        validate_parameter_name(&name)?;
        let bytes = encoded.map_err(|error| QueryParamError::new(error.to_string()))?;
        self.values.remove(&name);
        self.cad_values.insert(name, bytes.into());
        Ok(self)
    }

    /// Get an ordinary [`QueryValue`] parameter by name, without the leading `$`.
    /// CAD parameters use separate typed bindings.
    pub fn get(&self, name: &str) -> Option<&QueryValue> {
        self.values.get(name)
    }

    /// Iterate over ordinary [`QueryValue`] parameter names and values in stable key order.
    pub fn iter(&self) -> impl Iterator<Item = (&str, &QueryValue)> {
        self.values
            .iter()
            .map(|(name, value)| (name.as_str(), value))
    }

    /// Return true when the parameter map is empty.
    pub fn is_empty(&self) -> bool {
        self.values.is_empty() && self.cad_values.is_empty()
    }

    /// Return the number of named parameters, including typed CAD bindings.
    pub fn len(&self) -> usize {
        self.values.len() + self.cad_values.len()
    }
}

fn validate_parameter_name(name: &str) -> std::result::Result<(), QueryParamError> {
    if name.is_empty() {
        return Err(QueryParamError::new("query parameter name cannot be empty"));
    }
    if name.starts_with('$') {
        return Err(QueryParamError::new(
            "query parameter name should not include the leading `$`",
        ));
    }
    Ok(())
}

/// Build a [`QueryParams`] map with compact syntax.
///
/// The macro returns `Result<QueryParams, QueryParamError>` so parameter-name and value validation
/// remain explicit at the call site.
///
/// ```
/// # fn main() -> velr::Result<()> {
/// let params = velr::params! {
///     "name" => "Alice",
///     "age" => 42_i64,
/// }?;
/// assert_eq!(params.len(), 2);
/// # Ok(())
/// # }
/// ```
///
/// Identifier keys are also accepted and are stringified, and can be mixed with literal keys:
///
/// ```
/// # fn main() -> velr::Result<()> {
/// let params = velr::params! {
///     name: "Alice",
///     "1" => 42_i64,
/// }?;
/// assert_eq!(params.len(), 2);
/// # Ok(())
/// # }
/// ```
#[macro_export]
macro_rules! params {
    () => {
        ::std::result::Result::<$crate::QueryParams, $crate::QueryParamError>::Ok(
            $crate::QueryParams::new(),
        )
    };
    (@insert $params:ident,) => {};
    (@insert $params:ident) => {};
    (@insert $params:ident, $name:ident : $value:expr, $($rest:tt)*) => {
        $params.insert(::std::stringify!($name), $value)?;
        $crate::params!(@insert $params, $($rest)*);
    };
    (@insert $params:ident, $name:ident : $value:expr) => {
        $params.insert(::std::stringify!($name), $value)?;
    };
    (@insert $params:ident, $name:literal => $value:expr, $($rest:tt)*) => {
        $params.insert($name, $value)?;
        $crate::params!(@insert $params, $($rest)*);
    };
    (@insert $params:ident, $name:literal => $value:expr) => {
        $params.insert($name, $value)?;
    };
    ($($tt:tt)+) => {{
        let mut params = $crate::QueryParams::new();
        let result: ::std::result::Result<$crate::QueryParams, $crate::QueryParamError> = (|| {
            $crate::params!(@insert params, $($tt)+);
            ::std::result::Result::Ok(params)
        })();
        result
    }};
}

impl TryIntoQueryValue for QueryValue {
    fn try_into_query_value(self) -> std::result::Result<QueryValue, QueryParamError> {
        validate_query_value(&self)?;
        Ok(self)
    }
}

impl TryIntoQueryValue for () {
    fn try_into_query_value(self) -> std::result::Result<QueryValue, QueryParamError> {
        Ok(QueryValue::Null)
    }
}

impl<T> TryIntoQueryValue for Option<T>
where
    T: TryIntoQueryValue,
{
    fn try_into_query_value(self) -> std::result::Result<QueryValue, QueryParamError> {
        match self {
            Some(value) => value.try_into_query_value(),
            None => Ok(QueryValue::Null),
        }
    }
}

impl TryIntoQueryValue for bool {
    fn try_into_query_value(self) -> std::result::Result<QueryValue, QueryParamError> {
        Ok(QueryValue::Bool(self))
    }
}

impl TryIntoQueryValue for i64 {
    fn try_into_query_value(self) -> std::result::Result<QueryValue, QueryParamError> {
        Ok(QueryValue::Integer(self))
    }
}

macro_rules! signed_int_value {
    ($($ty:ty),* $(,)?) => {
        $(
            impl TryIntoQueryValue for $ty {
                fn try_into_query_value(self) -> std::result::Result<QueryValue, QueryParamError> {
                    Ok(QueryValue::Integer(i64::from(self)))
                }
            }
        )*
    };
}

signed_int_value!(i8, i16, i32);

impl TryIntoQueryValue for isize {
    fn try_into_query_value(self) -> std::result::Result<QueryValue, QueryParamError> {
        let value = i64::try_from(self)
            .map_err(|_| QueryParamError::new("isize parameter does not fit Cypher INTEGER"))?;
        Ok(QueryValue::Integer(value))
    }
}

macro_rules! unsigned_int_value {
    ($($ty:ty),* $(,)?) => {
        $(
            impl TryIntoQueryValue for $ty {
                fn try_into_query_value(self) -> std::result::Result<QueryValue, QueryParamError> {
                    let value = i64::try_from(self).map_err(|_| {
                        QueryParamError::new(concat!(
                            stringify!($ty),
                            " parameter does not fit Cypher INTEGER"
                        ))
                    })?;
                    Ok(QueryValue::Integer(value))
                }
            }
        )*
    };
}

unsigned_int_value!(u8, u16, u32, u64, usize);

impl TryIntoQueryValue for f64 {
    fn try_into_query_value(self) -> std::result::Result<QueryValue, QueryParamError> {
        if self.is_infinite() {
            return Err(QueryParamError::new(
                "floating point query parameters cannot be infinite",
            ));
        }
        Ok(QueryValue::Float(self))
    }
}

impl TryIntoQueryValue for f32 {
    fn try_into_query_value(self) -> std::result::Result<QueryValue, QueryParamError> {
        if self.is_infinite() {
            return Err(QueryParamError::new(
                "floating point query parameters cannot be infinite",
            ));
        }
        Ok(QueryValue::Float(f64::from(self)))
    }
}

impl TryIntoQueryValue for String {
    fn try_into_query_value(self) -> std::result::Result<QueryValue, QueryParamError> {
        Ok(QueryValue::String(self))
    }
}

impl TryIntoQueryValue for &str {
    fn try_into_query_value(self) -> std::result::Result<QueryValue, QueryParamError> {
        Ok(QueryValue::String(self.to_string()))
    }
}

impl<T> TryIntoQueryValue for Vec<T>
where
    T: TryIntoQueryValue,
{
    fn try_into_query_value(self) -> std::result::Result<QueryValue, QueryParamError> {
        let mut out = Vec::with_capacity(self.len());
        for value in self {
            let value = value.try_into_query_value()?;
            validate_query_value(&value)?;
            out.push(value);
        }
        Ok(QueryValue::List(out))
    }
}

impl<T> TryIntoQueryValue for BTreeMap<String, T>
where
    T: TryIntoQueryValue,
{
    fn try_into_query_value(self) -> std::result::Result<QueryValue, QueryParamError> {
        let mut out = BTreeMap::new();
        for (key, value) in self {
            let value = value.try_into_query_value()?;
            validate_query_value(&value)?;
            out.insert(key, value);
        }
        Ok(QueryValue::Map(out))
    }
}

impl<T, S> TryIntoQueryValue for HashMap<String, T, S>
where
    T: TryIntoQueryValue,
    S: BuildHasher,
{
    fn try_into_query_value(self) -> std::result::Result<QueryValue, QueryParamError> {
        let mut out = BTreeMap::new();
        for (key, value) in self {
            let value = value.try_into_query_value()?;
            validate_query_value(&value)?;
            out.insert(key, value);
        }
        Ok(QueryValue::Map(out))
    }
}

impl TryIntoQueryValue for JsonValue {
    fn try_into_query_value(self) -> std::result::Result<QueryValue, QueryParamError> {
        match self {
            JsonValue::Null => Ok(QueryValue::Null),
            JsonValue::Bool(value) => Ok(QueryValue::Bool(value)),
            JsonValue::Number(value) => {
                if let Some(value) = value.as_i64() {
                    Ok(QueryValue::Integer(value))
                } else if let Some(value) = value.as_u64() {
                    let value = i64::try_from(value).map_err(|_| {
                        QueryParamError::new("JSON integer parameter does not fit Cypher INTEGER")
                    })?;
                    Ok(QueryValue::Integer(value))
                } else if let Some(value) = value.as_f64() {
                    if !value.is_finite() {
                        return Err(QueryParamError::new(
                            "floating point query parameters must be finite",
                        ));
                    }
                    Ok(QueryValue::Float(value))
                } else {
                    Err(QueryParamError::new("unsupported JSON number parameter"))
                }
            }
            JsonValue::String(value) => Ok(QueryValue::String(value)),
            JsonValue::Array(values) => {
                let mut out = Vec::with_capacity(values.len());
                for value in values {
                    out.push(value.try_into_query_value()?);
                }
                Ok(QueryValue::List(out))
            }
            JsonValue::Object(values) => {
                let mut out = BTreeMap::new();
                for (key, value) in values {
                    out.insert(key, value.try_into_query_value()?);
                }
                Ok(QueryValue::Map(out))
            }
        }
    }
}

fn validate_query_value(value: &QueryValue) -> std::result::Result<(), QueryParamError> {
    match value {
        QueryValue::Float(value) if value.is_infinite() => Err(QueryParamError::new(
            "floating point query parameters cannot be infinite",
        )),
        QueryValue::List(values) => {
            for value in values {
                validate_query_value(value)?;
            }
            Ok(())
        }
        QueryValue::Map(values) => {
            for value in values.values() {
                validate_query_value(value)?;
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

fn query_value_to_json(value: &QueryValue) -> Option<JsonValue> {
    Some(match value {
        QueryValue::Null => JsonValue::Null,
        QueryValue::Bool(value) => JsonValue::Bool(*value),
        QueryValue::Integer(value) => JsonValue::Number(serde_json::Number::from(*value)),
        QueryValue::Float(value) => JsonValue::Number(serde_json::Number::from_f64(*value)?),
        QueryValue::String(value) => JsonValue::String(value.clone()),
        QueryValue::List(values) => JsonValue::Array(
            values
                .iter()
                .map(query_value_to_json)
                .collect::<Option<_>>()?,
        ),
        QueryValue::Map(values) => JsonValue::Object(
            values
                .iter()
                .map(|(key, value)| Some((key.clone(), query_value_to_json(value)?)))
                .collect::<Option<_>>()?,
        ),
    })
}

fn replace_query_param_nan(
    value: &QueryValue,
    path: &mut Vec<JsonValue>,
    nan_paths: &mut Vec<(Vec<JsonValue>, &'static str)>,
) -> JsonValue {
    match value {
        QueryValue::Float(value) if value.is_nan() => {
            nan_paths.push((path.clone(), "NaN"));
            JsonValue::Null
        }
        QueryValue::List(values) => JsonValue::Array(
            values
                .iter()
                .enumerate()
                .map(|(index, value)| {
                    path.push(JsonValue::from(index));
                    let value = replace_query_param_nan(value, path, nan_paths);
                    path.pop();
                    value
                })
                .collect(),
        ),
        QueryValue::Map(values) => JsonValue::Object(
            values
                .iter()
                .map(|(key, value)| {
                    path.push(JsonValue::from(key.as_str()));
                    let value = replace_query_param_nan(value, path, nan_paths);
                    path.pop();
                    (key.clone(), value)
                })
                .collect(),
        ),
        value => query_value_to_json(value).expect("query parameters reject infinities"),
    }
}

fn query_param_json_bytes(value: &QueryValue) -> Result<Vec<u8>> {
    let encoded = if let Some(value) = query_value_to_json(value) {
        serde_json::to_vec(&value)
    } else {
        // A raw prefix distinguishes this envelope from every regular JSON value.
        let mut bytes = b"\0velr-param-v1\n".to_vec();
        let mut nan_paths = Vec::new();
        let value = replace_query_param_nan(value, &mut Vec::new(), &mut nan_paths);
        serde_json::to_writer(&mut bytes, &(value, nan_paths)).map(|()| bytes)
    };
    encoded.map_err(|error| {
        Error::new(
            ffi::velr_code::VELR_EERR as i32,
            format!("failed to encode query parameter JSON: {error}"),
        )
    })
}

fn missing_runtime_symbol(name: &str) -> Error {
    Error::new(
        ffi::velr_code::VELR_EERR as i32,
        format!("loaded Velr runtime does not expose {name}"),
    )
}

fn require_runtime_symbol<T: Copy>(symbol: Option<T>, name: &str) -> Result<T> {
    symbol.ok_or_else(|| missing_runtime_symbol(name))
}

/// Execution options for parameters, result limits, timeouts, and cancellation.
///
/// Use this type with [`Velr::exec_with_options`], [`Velr::exec_one_with_options`],
/// [`Velr::run_with_options`], and the matching [`VelrTx`] methods. The timeout
/// and cancellation token apply to the query and subsequent table and row fetching.
///
/// Parameters supply query data. Row caps limit result emission. Write queries
/// still apply their side effects under a row cap.
#[derive(Debug, Clone, Default, PartialEq)]
#[non_exhaustive]
pub struct QueryOptions {
    timeout: Option<Duration>,
    cancellation: Option<CancellationToken>,
    /// Maximum number of rows to emit from each result table.
    ///
    /// - `None` preserves the default behavior and emits all rows produced by the query.
    /// - `Some(0)` preserves result table metadata, including column names, but row cursors
    ///   immediately return EOF.
    /// - `Some(n)` emits at most `n` rows from each result table.
    ///
    /// Existing Cypher `LIMIT` clauses still apply. For example, a query with `LIMIT 3` and
    /// `max_result_rows = Some(5)` emits at most three rows, while `LIMIT 10` with
    /// `max_result_rows = Some(5)` emits at most five rows.
    pub max_result_rows: Option<usize>,
    /// Named query parameters bound as Cypher values.
    ///
    /// Query text references these with `$name`; parameter names in this map omit the leading `$`.
    pub params: QueryParams,
}

impl QueryOptions {
    /// Create default query options.
    ///
    /// The default emits all rows with no time limit, cancellation token, or parameters.
    pub fn new() -> Self {
        Self::default()
    }

    /// Set the total time budget for this query.
    ///
    /// The budget begins at execution and also applies to deferred table and row
    /// fetching. A zero duration expires immediately. An expired query returns
    /// [`ErrorKind::DeadlineExceeded`] from the execution or fetch operation.
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    /// Make this query and its result handles respond to a cancellation token.
    ///
    /// A clone of `cancellation` can be canceled on another thread. If a query
    /// observes the signal, execution or fetching returns [`ErrorKind::Cancelled`].
    /// An already canceled token stops the query before it runs.
    pub fn with_cancellation(mut self, cancellation: CancellationToken) -> Self {
        self.cancellation = Some(cancellation);
        self
    }

    /// Create query options that cap emitted rows per result table.
    ///
    /// Passing `0` preserves result table metadata, including column names, but emits no rows.
    pub fn max_result_rows(max_result_rows: usize) -> Self {
        Self {
            max_result_rows: Some(max_result_rows),
            ..Self::default()
        }
    }

    /// Set the maximum emitted row count per result table.
    ///
    /// Passing `0` preserves result table metadata, including column names, but emits no rows.
    pub fn with_max_result_rows(mut self, max_result_rows: usize) -> Self {
        self.max_result_rows = Some(max_result_rows);
        self
    }

    /// Set the full parameter map for this query.
    ///
    /// Replaces all parameters previously added to these options. The row cap is unchanged.
    pub fn with_params(mut self, params: QueryParams) -> Self {
        self.params = params;
        self
    }

    /// Add one named parameter to this query.
    ///
    /// Replaces an existing parameter with the same name. The name must be nonempty
    /// and must not include the leading `$` used in Cypher text.
    ///
    /// # Errors
    ///
    /// Returns [`QueryParamError`] when the name or value fails [`QueryParams::insert`]
    /// validation.
    pub fn with_param<V>(
        mut self,
        name: impl Into<String>,
        value: V,
    ) -> std::result::Result<Self, QueryParamError>
    where
        V: TryIntoQueryValue,
    {
        self.params.insert(name, value)?;
        Ok(self)
    }
}

struct RawQueryParams {
    ptr: NonNull<ffi::velr_query_params>,
    free: unsafe extern "C" fn(*mut ffi::velr_query_params),
}

type RowMapColumnHints = HashMap<String, Vec<String>>;

impl RawQueryParams {
    fn from_query_params_with_cypher(params: &QueryParams, cypher: &str) -> Result<Option<Self>> {
        let a = velr_api()?;
        let hints = row_map_column_hints_for_cypher(a, cypher, params)?;
        Self::from_query_params_with_hints(params, hints.as_ref())
    }

    fn from_query_params_with_hints(
        params: &QueryParams,
        row_map_column_hints: Option<&RowMapColumnHints>,
    ) -> Result<Option<Self>> {
        if params.is_empty() {
            return Ok(None);
        }

        let a = velr_api()?;
        let ptr = unsafe { (a.velr_query_params_new)() };
        let ptr = NonNull::new(ptr).ok_or_else(|| {
            Error::new(
                ffi::velr_code::VELR_EERR as i32,
                "velr_query_params_new returned null",
            )
        })?;

        let out = Self {
            ptr,
            free: a.velr_query_params_free,
        };
        for (name, value) in params.iter() {
            out.set(
                name,
                value,
                row_map_column_hints
                    .and_then(|hints| hints.get(name))
                    .map(Vec::as_slice),
            )?;
        }
        if !params.cad_values.is_empty() {
            let set_cad = a.velr_query_params_set_cad.ok_or_else(|| {
                Error::new(
                    ffi::velr_code::VELR_ESTATE as i32,
                    "Velr runtime does not support native CAD query parameters",
                )
            })?;
            for (name, bytes) in &params.cad_values {
                let mut err = std::ptr::null_mut();
                let rc = unsafe {
                    set_cad(out.ptr.as_ptr(), raw_strview(name.as_bytes()), raw_strview(bytes), &mut err)
                };
                rc_to_result(rc, err)?;
            }
        }
        Ok(Some(out))
    }

    fn set(
        &self,
        name: &str,
        value: &QueryValue,
        row_map_columns: Option<&[String]>,
    ) -> Result<()> {
        let a = velr_api()?;
        let name = raw_strview(name.as_bytes());
        let mut err: *mut c_char = std::ptr::null_mut();
        let rc = unsafe {
            match value {
                QueryValue::Null => {
                    (a.velr_query_params_set_null)(self.ptr.as_ptr(), name, &mut err)
                }
                QueryValue::Bool(value) => (a.velr_query_params_set_bool)(
                    self.ptr.as_ptr(),
                    name,
                    i32::from(*value),
                    &mut err,
                ),
                QueryValue::Integer(value) => {
                    (a.velr_query_params_set_i64)(self.ptr.as_ptr(), name, *value, &mut err)
                }
                QueryValue::Float(value) => {
                    (a.velr_query_params_set_f64)(self.ptr.as_ptr(), name, *value, &mut err)
                }
                QueryValue::String(value) => (a.velr_query_params_set_text)(
                    self.ptr.as_ptr(),
                    name,
                    raw_strview(value.as_bytes()),
                    &mut err,
                ),
                QueryValue::List(values) => {
                    match self.try_set_row_maps(a, name, values, row_map_columns, &mut err)? {
                        Some(rc) => rc,
                        None => self.set_json_param(a, name, value, &mut err)?,
                    }
                }
                QueryValue::Map(_) => self.set_json_param(a, name, value, &mut err)?,
            }
        };
        rc_to_result(rc, err)
    }

    fn set_json_param(
        &self,
        a: &api::Api,
        name: ffi::velr_strview,
        value: &QueryValue,
        err: &mut *mut c_char,
    ) -> Result<ffi::velr_code> {
        let json = query_param_json_bytes(value)?;
        Ok(unsafe {
            (a.velr_query_params_set_json)(self.ptr.as_ptr(), name, raw_strview(&json), err)
        })
    }

    fn try_set_row_maps(
        &self,
        a: &api::Api,
        name: ffi::velr_strview,
        values: &[QueryValue],
        projected_columns: Option<&[String]>,
        err: &mut *mut c_char,
    ) -> Result<Option<ffi::velr_code>> {
        if !values
            .iter()
            .all(|value| matches!(value, QueryValue::Map(_)))
        {
            return Ok(None);
        }

        if let Some(columns) = projected_columns {
            if let Some(rc) =
                self.try_set_projected_row_map_columns(a, name, values, columns, err)?
            {
                return Ok(Some(rc));
            }
        }

        if let Some(rc) = self.try_set_dense_row_maps(a, name, values, err)? {
            return Ok(Some(rc));
        }
        if let Some(rc) = self.try_set_sparse_row_map_columns(a, name, values, err)? {
            return Ok(Some(rc));
        }

        let entry_count = values
            .iter()
            .map(|value| match value {
                QueryValue::Map(row) => row.len(),
                _ => 0,
            })
            .sum();
        let mut entries = Vec::with_capacity(entry_count);
        let mut json_buffers = Vec::<Vec<u8>>::new();

        for (row_index, value) in values.iter().enumerate() {
            let QueryValue::Map(row) = value else {
                unreachable!("row-map shape was checked above");
            };
            for (key, value) in row {
                let cell = query_value_to_ffi_cell(value, &mut json_buffers)?;
                entries.push(ffi::velr_param_map_entry {
                    row_index,
                    key: raw_strview(key.as_bytes()),
                    value: cell,
                });
            }
        }

        Ok(Some(unsafe {
            (a.velr_query_params_set_row_maps)(
                self.ptr.as_ptr(),
                name,
                values.len(),
                entries.as_ptr(),
                entries.len(),
                err,
            )
        }))
    }

    fn try_set_projected_row_map_columns(
        &self,
        a: &api::Api,
        name: ffi::velr_strview,
        values: &[QueryValue],
        columns: &[String],
        err: &mut *mut c_char,
    ) -> Result<Option<ffi::velr_code>> {
        let columns = columns
            .iter()
            .map(|column| column.as_bytes())
            .collect::<Vec<_>>();
        let total_cells = values.len().checked_mul(columns.len()).ok_or_else(|| {
            Error::new(
                ffi::velr_code::VELR_EARG as i32,
                "query parameter row-map cell count overflow",
            )
        })?;

        if let Some(rc) = self.try_set_packed_sparse_row_maps(a, name, values, &columns, err)? {
            return Ok(Some(rc));
        }

        let colnames = columns
            .iter()
            .map(|column| raw_strview(column))
            .collect::<Vec<_>>();
        let mut cells = Vec::with_capacity(total_cells);
        let mut present = Vec::<u8>::with_capacity(total_cells);
        let mut json_buffers = Vec::<Vec<u8>>::new();
        let mut all_present = true;

        for value in values {
            let QueryValue::Map(row) = value else {
                unreachable!("row-map shape was checked above");
            };
            for column in &columns {
                let column = std::str::from_utf8(column).map_err(|_| {
                    Error::new(
                        ffi::velr_code::VELR_EUTF as i32,
                        "query parameter row-map column is not utf-8",
                    )
                })?;
                if let Some(value) = row.get(column) {
                    present.push(1);
                    cells.push(query_value_to_ffi_cell(value, &mut json_buffers)?);
                } else {
                    all_present = false;
                    present.push(0);
                    cells.push(null_ffi_cell());
                }
            }
        }

        Ok(Some(unsafe {
            (a.velr_query_params_set_row_map_columns)(
                self.ptr.as_ptr(),
                name,
                values.len(),
                ptr_or_null(colnames.as_slice()),
                colnames.len(),
                ptr_or_null(cells.as_slice()),
                if all_present {
                    std::ptr::null()
                } else {
                    ptr_or_null(present.as_slice())
                },
                err,
            )
        }))
    }

    fn try_set_dense_row_maps(
        &self,
        a: &api::Api,
        name: ffi::velr_strview,
        values: &[QueryValue],
        err: &mut *mut c_char,
    ) -> Result<Option<ffi::velr_code>> {
        let columns = match values.first() {
            Some(QueryValue::Map(row)) => row.keys().map(|key| key.as_bytes()).collect::<Vec<_>>(),
            Some(_) => return Ok(None),
            None => Vec::new(),
        };

        for value in values {
            let QueryValue::Map(row) = value else {
                return Ok(None);
            };
            if row.len() != columns.len() {
                return Ok(None);
            }
            for ((key, _), expected_key) in row.iter().zip(columns.iter()) {
                if key.as_bytes() != *expected_key {
                    return Ok(None);
                }
            }
        }

        if let Some(rc) = self.try_set_packed_dense_row_maps(a, name, values, &columns, err)? {
            return Ok(Some(rc));
        }

        let mut cells = Vec::with_capacity(values.len() * columns.len());
        let mut json_buffers = Vec::<Vec<u8>>::new();

        for value in values {
            let QueryValue::Map(row) = value else {
                unreachable!("row-map shape was checked above");
            };
            for value in row.values() {
                cells.push(query_value_to_ffi_cell(value, &mut json_buffers)?);
            }
        }

        let colnames = columns
            .iter()
            .map(|column| raw_strview(column))
            .collect::<Vec<_>>();

        Ok(Some(unsafe {
            (a.velr_query_params_set_row_map_columns)(
                self.ptr.as_ptr(),
                name,
                values.len(),
                ptr_or_null(colnames.as_slice()),
                colnames.len(),
                ptr_or_null(cells.as_slice()),
                std::ptr::null(),
                err,
            )
        }))
    }

    fn try_set_sparse_row_map_columns(
        &self,
        a: &api::Api,
        name: ffi::velr_strview,
        values: &[QueryValue],
        err: &mut *mut c_char,
    ) -> Result<Option<ffi::velr_code>> {
        let mut columns = BTreeSet::<&str>::new();
        let mut entry_count = 0usize;
        for value in values {
            let QueryValue::Map(row) = value else {
                return Ok(None);
            };
            entry_count = entry_count.checked_add(row.len()).ok_or_else(|| {
                Error::new(
                    ffi::velr_code::VELR_EARG as i32,
                    "query parameter row-map entry count overflow",
                )
            })?;
            for key in row.keys() {
                columns.insert(key.as_str());
            }
        }
        let columns = columns.into_iter().map(str::as_bytes).collect::<Vec<_>>();
        let total_cells = values.len().checked_mul(columns.len()).ok_or_else(|| {
            Error::new(
                ffi::velr_code::VELR_EARG as i32,
                "query parameter row-map cell count overflow",
            )
        })?;
        if total_cells > entry_count.saturating_mul(2) {
            return Ok(None);
        }

        if let Some(rc) = self.try_set_packed_sparse_row_maps(a, name, values, &columns, err)? {
            return Ok(Some(rc));
        }

        let colnames = columns
            .iter()
            .map(|column| raw_strview(column))
            .collect::<Vec<_>>();
        let mut cells = Vec::with_capacity(total_cells);
        let mut present = Vec::<u8>::with_capacity(total_cells);
        let mut json_buffers = Vec::<Vec<u8>>::new();
        let mut all_present = true;

        for value in values {
            let QueryValue::Map(row) = value else {
                unreachable!("row-map shape was checked above");
            };
            for column in &columns {
                let column = std::str::from_utf8(column).map_err(|_| {
                    Error::new(
                        ffi::velr_code::VELR_EUTF as i32,
                        "query parameter row-map column is not utf-8",
                    )
                })?;
                if let Some(value) = row.get(column) {
                    present.push(1);
                    cells.push(query_value_to_ffi_cell(value, &mut json_buffers)?);
                } else {
                    all_present = false;
                    present.push(0);
                    cells.push(null_ffi_cell());
                }
            }
        }

        Ok(Some(unsafe {
            (a.velr_query_params_set_row_map_columns)(
                self.ptr.as_ptr(),
                name,
                values.len(),
                ptr_or_null(colnames.as_slice()),
                colnames.len(),
                ptr_or_null(cells.as_slice()),
                if all_present {
                    std::ptr::null()
                } else {
                    ptr_or_null(present.as_slice())
                },
                err,
            )
        }))
    }

    fn try_set_packed_dense_row_maps(
        &self,
        a: &api::Api,
        name: ffi::velr_strview,
        values: &[QueryValue],
        columns: &[&[u8]],
        err: &mut *mut c_char,
    ) -> Result<Option<ffi::velr_code>> {
        let total_cells = values.len().checked_mul(columns.len()).ok_or_else(|| {
            Error::new(
                ffi::velr_code::VELR_EARG as i32,
                "query parameter row-map cell count overflow",
            )
        })?;
        let colnames = columns
            .iter()
            .map(|column| raw_strview(column))
            .collect::<Vec<_>>();
        let mut cell_types = Vec::<ffi::velr_cell_type>::with_capacity(total_cells);
        let mut i64_values = Vec::<i64>::with_capacity(total_cells);
        let mut f64_values = Vec::<f64>::with_capacity(total_cells);
        let mut bytes_offsets = Vec::<usize>::with_capacity(total_cells);
        let mut bytes_lens = Vec::<usize>::with_capacity(total_cells);
        let mut bytes = Vec::<u8>::new();

        for value in values {
            let QueryValue::Map(row) = value else {
                unreachable!("row-map shape was checked above");
            };
            for value in row.values() {
                push_packed_param_cell(
                    value,
                    &mut cell_types,
                    &mut i64_values,
                    &mut f64_values,
                    &mut bytes_offsets,
                    &mut bytes_lens,
                    &mut bytes,
                )?;
            }
        }

        Ok(Some(call_packed_row_map_columns(
            a,
            self.ptr.as_ptr(),
            name,
            values.len(),
            &colnames,
            &cell_types,
            &i64_values,
            &f64_values,
            &bytes_offsets,
            &bytes_lens,
            &bytes,
            std::ptr::null(),
            err,
        )))
    }

    fn try_set_packed_sparse_row_maps(
        &self,
        a: &api::Api,
        name: ffi::velr_strview,
        values: &[QueryValue],
        columns: &[&[u8]],
        err: &mut *mut c_char,
    ) -> Result<Option<ffi::velr_code>> {
        let total_cells = values.len().checked_mul(columns.len()).ok_or_else(|| {
            Error::new(
                ffi::velr_code::VELR_EARG as i32,
                "query parameter row-map cell count overflow",
            )
        })?;
        let colnames = columns
            .iter()
            .map(|column| raw_strview(column))
            .collect::<Vec<_>>();
        let mut cell_types = Vec::<ffi::velr_cell_type>::with_capacity(total_cells);
        let mut i64_values = Vec::<i64>::with_capacity(total_cells);
        let mut f64_values = Vec::<f64>::with_capacity(total_cells);
        let mut bytes_offsets = Vec::<usize>::with_capacity(total_cells);
        let mut bytes_lens = Vec::<usize>::with_capacity(total_cells);
        let mut bytes = Vec::<u8>::new();
        let mut present = Vec::<u8>::with_capacity(total_cells);
        let mut all_present = true;

        for value in values {
            let QueryValue::Map(row) = value else {
                unreachable!("row-map shape was checked above");
            };
            for column in columns {
                let column = std::str::from_utf8(column).map_err(|_| {
                    Error::new(
                        ffi::velr_code::VELR_EUTF as i32,
                        "query parameter row-map column is not utf-8",
                    )
                })?;
                if let Some(value) = row.get(column) {
                    present.push(1);
                    push_packed_param_cell(
                        value,
                        &mut cell_types,
                        &mut i64_values,
                        &mut f64_values,
                        &mut bytes_offsets,
                        &mut bytes_lens,
                        &mut bytes,
                    )?;
                } else {
                    all_present = false;
                    present.push(0);
                    push_packed_null_cell(
                        &mut cell_types,
                        &mut i64_values,
                        &mut f64_values,
                        &mut bytes_offsets,
                        &mut bytes_lens,
                    );
                }
            }
        }

        Ok(Some(call_packed_row_map_columns(
            a,
            self.ptr.as_ptr(),
            name,
            values.len(),
            &colnames,
            &cell_types,
            &i64_values,
            &f64_values,
            &bytes_offsets,
            &bytes_lens,
            &bytes,
            if all_present {
                std::ptr::null()
            } else {
                ptr_or_null(present.as_slice())
            },
            err,
        )))
    }
}

#[allow(clippy::too_many_arguments)]
fn call_packed_row_map_columns(
    a: &api::Api,
    params: *mut ffi::velr_query_params,
    name: ffi::velr_strview,
    row_count: usize,
    colnames: &[ffi::velr_strview],
    cell_types: &[ffi::velr_cell_type],
    i64_values: &[i64],
    f64_values: &[f64],
    bytes_offsets: &[usize],
    bytes_lens: &[usize],
    bytes: &[u8],
    present: *const u8,
    err: &mut *mut c_char,
) -> ffi::velr_code {
    if let (Some(bytes_offsets), Some(bytes_lens)) = (
        packed_offsets_to_u32(bytes_offsets),
        packed_offsets_to_u32(bytes_lens),
    ) {
        let cell_types = packed_cell_types_to_u8(cell_types);
        return unsafe {
            (a.velr_query_params_set_row_map_packed_columns_u8_u32)(
                params,
                name,
                row_count,
                ptr_or_null(colnames),
                colnames.len(),
                ptr_or_null(cell_types.as_slice()),
                ptr_or_null(i64_values),
                ptr_or_null(f64_values),
                ptr_or_null(bytes_offsets.as_slice()),
                ptr_or_null(bytes_lens.as_slice()),
                ptr_or_null(bytes),
                bytes.len(),
                present,
                err,
            )
        };
    }

    unsafe {
        (a.velr_query_params_set_row_map_packed_columns)(
            params,
            name,
            row_count,
            ptr_or_null(colnames),
            colnames.len(),
            ptr_or_null(cell_types),
            ptr_or_null(i64_values),
            ptr_or_null(f64_values),
            ptr_or_null(bytes_offsets),
            ptr_or_null(bytes_lens),
            ptr_or_null(bytes),
            bytes.len(),
            present,
            err,
        )
    }
}

fn packed_offsets_to_u32(values: &[usize]) -> Option<Vec<u32>> {
    let mut converted = Vec::with_capacity(values.len());
    for &value in values {
        converted.push(u32::try_from(value).ok()?);
    }
    Some(converted)
}

fn packed_cell_types_to_u8(values: &[ffi::velr_cell_type]) -> Vec<u8> {
    values.iter().map(|value| *value as u8).collect()
}

fn push_packed_null_cell(
    cell_types: &mut Vec<ffi::velr_cell_type>,
    i64_values: &mut Vec<i64>,
    f64_values: &mut Vec<f64>,
    bytes_offsets: &mut Vec<usize>,
    bytes_lens: &mut Vec<usize>,
) {
    cell_types.push(ffi::velr_cell_type::VELR_NULL);
    i64_values.push(0);
    f64_values.push(0.0);
    bytes_offsets.push(0);
    bytes_lens.push(0);
}

fn push_packed_param_cell(
    value: &QueryValue,
    cell_types: &mut Vec<ffi::velr_cell_type>,
    i64_values: &mut Vec<i64>,
    f64_values: &mut Vec<f64>,
    bytes_offsets: &mut Vec<usize>,
    bytes_lens: &mut Vec<usize>,
    bytes: &mut Vec<u8>,
) -> Result<()> {
    match value {
        QueryValue::Null => push_packed_null_cell(
            cell_types,
            i64_values,
            f64_values,
            bytes_offsets,
            bytes_lens,
        ),
        QueryValue::Bool(value) => {
            cell_types.push(ffi::velr_cell_type::VELR_BOOL);
            i64_values.push(i64::from(*value));
            f64_values.push(0.0);
            bytes_offsets.push(0);
            bytes_lens.push(0);
        }
        QueryValue::Integer(value) => {
            cell_types.push(ffi::velr_cell_type::VELR_INT64);
            i64_values.push(*value);
            f64_values.push(0.0);
            bytes_offsets.push(0);
            bytes_lens.push(0);
        }
        QueryValue::Float(value) => {
            cell_types.push(ffi::velr_cell_type::VELR_DOUBLE);
            i64_values.push(0);
            f64_values.push(*value);
            bytes_offsets.push(0);
            bytes_lens.push(0);
        }
        QueryValue::String(value) => {
            cell_types.push(ffi::velr_cell_type::VELR_TEXT);
            i64_values.push(0);
            f64_values.push(0.0);
            bytes_offsets.push(bytes.len());
            bytes_lens.push(value.len());
            bytes.extend_from_slice(value.as_bytes());
        }
        QueryValue::List(_) | QueryValue::Map(_) => {
            let json = query_param_json_bytes(value)?;
            cell_types.push(ffi::velr_cell_type::VELR_JSON);
            i64_values.push(0);
            f64_values.push(0.0);
            bytes_offsets.push(bytes.len());
            bytes_lens.push(json.len());
            bytes.extend_from_slice(&json);
        }
    }
    Ok(())
}

fn ptr_or_null<T>(slice: &[T]) -> *const T {
    if slice.is_empty() {
        std::ptr::null()
    } else {
        slice.as_ptr()
    }
}

fn null_ffi_cell() -> ffi::velr_cell {
    ffi::velr_cell {
        ty: ffi::velr_cell_type::VELR_NULL,
        i64_: 0,
        f64_: 0.0,
        ptr: std::ptr::null(),
        len: 0,
    }
}

fn query_value_to_ffi_cell(
    value: &QueryValue,
    json_buffers: &mut Vec<Vec<u8>>,
) -> Result<ffi::velr_cell> {
    let cell = match value {
        QueryValue::Null => null_ffi_cell(),
        QueryValue::Bool(value) => ffi::velr_cell {
            ty: ffi::velr_cell_type::VELR_BOOL,
            i64_: i64::from(*value),
            f64_: 0.0,
            ptr: std::ptr::null(),
            len: 0,
        },
        QueryValue::Integer(value) => ffi::velr_cell {
            ty: ffi::velr_cell_type::VELR_INT64,
            i64_: *value,
            f64_: 0.0,
            ptr: std::ptr::null(),
            len: 0,
        },
        QueryValue::Float(value) => ffi::velr_cell {
            ty: ffi::velr_cell_type::VELR_DOUBLE,
            i64_: 0,
            f64_: *value,
            ptr: std::ptr::null(),
            len: 0,
        },
        QueryValue::String(value) => ffi::velr_cell {
            ty: ffi::velr_cell_type::VELR_TEXT,
            i64_: 0,
            f64_: 0.0,
            ptr: value.as_ptr(),
            len: value.len(),
        },
        QueryValue::List(_) | QueryValue::Map(_) => {
            let json = query_param_json_bytes(value)?;
            json_buffers.push(json);
            let json = json_buffers.last().expect("just pushed JSON buffer");
            ffi::velr_cell {
                ty: ffi::velr_cell_type::VELR_JSON,
                i64_: 0,
                f64_: 0.0,
                ptr: json.as_ptr(),
                len: json.len(),
            }
        }
    };
    Ok(cell)
}

impl Drop for RawQueryParams {
    fn drop(&mut self) {
        unsafe {
            (self.free)(self.ptr.as_ptr());
        }
    }
}

fn raw_strview(bytes: &[u8]) -> ffi::velr_strview {
    ffi::velr_strview {
        ptr: bytes.as_ptr(),
        len: bytes.len(),
    }
}

fn row_map_column_hints_for_cypher(
    a: &api::Api,
    cypher: &str,
    params: &QueryParams,
) -> Result<Option<RowMapColumnHints>> {
    let mut hints = RowMapColumnHints::new();
    for (name, value) in params.iter() {
        let QueryValue::List(values) = value else {
            continue;
        };
        if !values
            .iter()
            .all(|value| matches!(value, QueryValue::Map(_)))
        {
            continue;
        }

        let mut out_json: *mut c_char = std::ptr::null_mut();
        let mut err: *mut c_char = std::ptr::null_mut();
        let rc = unsafe {
            (a.velr_query_param_row_map_required_columns)(
                raw_strview(cypher.as_bytes()),
                raw_strview(name.as_bytes()),
                &mut out_json,
                &mut err,
            )
        };
        rc_to_result(rc, err)?;
        if out_json.is_null() {
            continue;
        }

        let json = unsafe { CStr::from_ptr(out_json) }
            .to_string_lossy()
            .into_owned();
        unsafe {
            (a.velr_string_free)(out_json);
        }
        let columns = serde_json::from_str::<Vec<String>>(&json).map_err(|e| {
            Error::new(
                ffi::velr_code::VELR_EERR as i32,
                format!("failed to decode row-map required columns: {e}"),
            )
        })?;
        hints.insert(name.to_string(), columns);
    }

    if hints.is_empty() {
        Ok(None)
    } else {
        Ok(Some(hints))
    }
}

fn raw_query_options(
    cypher: &str,
    options: &QueryOptions,
) -> Result<(ffi::velr_query_options, Option<RawQueryParams>)> {
    let params = RawQueryParams::from_query_params_with_cypher(&options.params, cypher)?;
    let raw = ffi::velr_query_options {
        has_max_result_rows: i32::from(options.max_result_rows.is_some()),
        max_result_rows: options.max_result_rows.unwrap_or(0),
        params: params
            .as_ref()
            .map(|params| params.ptr.as_ptr() as *const ffi::velr_query_params)
            .unwrap_or(std::ptr::null()),
    };
    Ok((raw, params))
}

/// Status returned by [`Velr::migrate`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MigrationStatus {
    /// The database was already at the current runtime schema version.
    AlreadyCurrent,
    /// At least one migration step was applied.
    Migrated,
}

/// Report returned by [`Velr::migrate`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MigrationReport {
    /// Schema version observed before migration.
    pub from_version: i32,
    /// Schema version after migration.
    pub to_version: i32,
    /// Whether migration work was applied.
    pub status: MigrationStatus,
    /// Migration step identifiers applied in order, for diagnostics.
    pub steps: Vec<String>,
}

/// Why Velr is asking an embedder to produce vectors.
///
/// This enum is only used for embedder-backed indexes. Stored-vector indexes,
/// such as `CREATE VECTOR INDEX ... ON (n.embedding)`, use the vector property
/// directly and do not call a registered embedder.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VectorEmbeddingPurpose {
    /// Embedding source values from a graph entity for index maintenance.
    IndexEntity,
    /// Embedding a query payload supplied to `db.index.vector.queryNodes`.
    Query,
}

/// Graph entity kind for indexed vector embedding inputs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VectorEntityKind {
    /// A node whose indexed properties are being embedded.
    Node,
    /// A relationship whose indexed properties are being embedded.
    Relationship,
}

/// One named Velr value passed to a registered vector embedding callback.
///
/// For embedder-backed indexes, fields correspond to the properties named in
/// `CREATE VECTOR INDEX ... ON EACH [...]`. Stored-vector indexes do not pass
/// their vector property through this callback path.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct VectorEmbeddingField {
    /// Property name for indexed entity values. Query payloads may be unnamed.
    pub name: Option<String>,
    /// The typed Velr value to embed.
    pub value: PropertyValue,
}

/// One source row passed to a registered vector embedding callback.
///
/// For indexed entities, `fields` follows the `CREATE VECTOR INDEX ... ON EACH [...]`
/// property order. For `n.*`, fields are ordered by property name. For query text,
/// Velr passes one unnamed `PropertyValue::String` field.
///
/// Stored-vector indexes, such as `CREATE VECTOR INDEX ... ON (n.embedding)`,
/// do not produce `VectorEmbeddingInput` values. They index the stored vector
/// property directly and vector queries pass a numeric vector/list.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct VectorEmbeddingInput {
    /// Name of the vector index requesting the embedding.
    pub index_name: String,
    /// Required number of finite components in the returned vector.
    pub dimensions: usize,
    /// Whether this input describes indexed data or a search query.
    pub purpose: VectorEmbeddingPurpose,
    /// Indexed entity kind; absent for query payloads.
    pub entity_kind: Option<VectorEntityKind>,
    /// Velr entity identity for indexed data; absent for query payloads.
    pub entity_id: Option<i64>,
    /// Values to embed, in the order described by [`VectorEmbeddingInput`].
    pub fields: Vec<VectorEmbeddingField>,
}

/// Result returned by an embedding callback.
///
/// On success, return one vector for each input in the same order. Each vector must
/// have the input's requested dimensions and contain only finite values. Return
/// `Err(message)` to fail the database operation with an application error message.
pub type VectorEmbeddingBatchResult = std::result::Result<Vec<Vec<f32>>, String>;

/// Get a reference to the loaded runtime API.
///
/// This ensures the runtime is initialized (via [`runtime::runtime`]) and then returns the
/// resolved ABI function table.
///
/// # Errors
///
/// Returns an [`Error`] if the runtime cannot be loaded or initialized.
fn velr_api() -> Result<&'static api::Api> {
    Ok(&runtime::runtime()?.api)
}
/*
fn borrowed_bytes<'a>(ptr: *const u8, len: usize, what: &str) -> Result<&'a [u8]> {
    if len == 0 {
        return Ok(&[]);
    }
    if ptr.is_null() {
        return Err(Error::new(
            ffi::velr_code::VELR_EERR as i32,
            format!("{what} is null with non-zero length"),
        ));
    }
    Ok(unsafe { std::slice::from_raw_parts(ptr, len) })
}
*/
/// Convert an ABI-owned error string into a Rust [`String`], freeing it via the runtime.
///
/// # Safety
///
/// `p` must be either null or a pointer to a NUL-terminated C string allocated by the Velr runtime.
/// On success, this function attempts to free the string using `velr_string_free`.
unsafe fn take_err(p: *mut c_char) -> String {
    if p.is_null() {
        return String::new();
    }
    let s = CStr::from_ptr(p).to_string_lossy().into_owned();

    // Free via runtime API (best-effort; if runtime isn't available, leak rather than crash).
    if let Ok(a) = velr_api() {
        (a.velr_string_free)(p);
    }

    s
}

/// Copy structured metadata before releasing its individual ABI error allocation.
unsafe fn take_runtime_error(code: i32, pointer: *mut c_char) -> Error {
    let diagnostic = if pointer.is_null() {
        None
    } else {
        velr_api()
            .ok()
            .and_then(|api| api.velr_error_details_json)
            .and_then(|get| {
                let details = get(pointer);
                if details.is_null() {
                    None
                } else {
                    let diagnostic = ErrorDiagnostic::from_json(CStr::from_ptr(details).to_bytes());
                    if let Ok(api) = velr_api() {
                        (api.velr_string_free)(details);
                    }
                    diagnostic
                }
            })
    };
    let mut error = Error::new(code, take_err(pointer));
    if let Some(os_code) = diagnostic
        .as_ref()
        .filter(|details| details.kind.as_deref() == Some("io"))
        .and_then(|details| details.os_code)
    {
        error.cause = Some(Arc::new(std::io::Error::from_raw_os_error(os_code)));
    }
    error.diagnostic = diagnostic;
    error
}

fn free_unexpected_err(err: *mut c_char) {
    if !err.is_null() {
        if let Ok(a) = velr_api() {
            unsafe { (a.velr_string_free)(err) };
        }
    }
}

fn take_owned_bytes(a: &api::Api, ptr: *mut u8, len: usize, what: &str) -> Result<Vec<u8>> {
    if ptr.is_null() {
        return if len == 0 {
            Ok(Vec::new())
        } else {
            Err(Error::new(
                ffi::velr_code::VELR_EERR as i32,
                format!("{what} returned null pointer with non-zero length"),
            ))
        };
    }

    let bytes = unsafe { std::slice::from_raw_parts(ptr, len) }.to_vec();
    unsafe { (a.velr_free)(ptr, len) };
    Ok(bytes)
}

/// Convert a Velr return code plus optional error string into [`Result<()>`].
///
/// On success, frees `err` if it is unexpectedly non-null. On failure, converts `err` into an
/// [`Error`] and frees it via the runtime.
fn rc_to_result(rc: ffi::velr_code, err: *mut c_char) -> Result<()> {
    let code = rc as i32;
    if code == ffi::velr_code::VELR_OK as i32 {
        free_unexpected_err(err);
        Ok(())
    } else {
        Err(unsafe { take_runtime_error(code, err) })
    }
}

fn rc_to_result_noerr(rc: ffi::velr_code, context: impl Into<String>) -> Result<()> {
    let code = rc as i32;
    if code == ffi::velr_code::VELR_OK as i32 {
        Ok(())
    } else {
        Err(Error::new(code, context.into()))
    }
}

fn strview_to_string(v: ffi::velr_strview, what: &str) -> Result<String> {
    if v.len == 0 {
        return Ok(String::new());
    }
    if v.ptr.is_null() {
        return Err(Error::new(
            ffi::velr_code::VELR_EERR as i32,
            format!("{what} is null with non-zero length"),
        ));
    }

    let bytes = unsafe { std::slice::from_raw_parts(v.ptr, v.len) };
    let s = std::str::from_utf8(bytes).map_err(|_| {
        Error::new(
            ffi::velr_code::VELR_EUTF as i32,
            format!("{what} is not valid UTF-8"),
        )
    })?;
    Ok(s.to_string())
}

fn opt_strview_to_string(v: ffi::velr_strview, what: &str) -> Result<Option<String>> {
    if v.ptr.is_null() && v.len == 0 {
        return Ok(None);
    }
    Ok(Some(strview_to_string(v, what)?))
}

unsafe fn vector_strview_bytes<'a>(
    v: ffi::velr_strview,
    what: &str,
) -> std::result::Result<&'a [u8], String> {
    if v.len == 0 {
        return Ok(&[]);
    }
    if v.ptr.is_null() {
        return Err(format!("{what} is null with non-zero length"));
    }
    Ok(std::slice::from_raw_parts(v.ptr, v.len))
}

unsafe fn vector_strview_to_string(
    v: ffi::velr_strview,
    what: &str,
) -> std::result::Result<String, String> {
    let bytes = vector_strview_bytes(v, what)?;
    std::str::from_utf8(bytes)
        .map(str::to_string)
        .map_err(|_| format!("{what} is not valid UTF-8"))
}

fn vector_purpose_from_raw(value: ffi::velr_vector_embedding_purpose) -> VectorEmbeddingPurpose {
    match value {
        ffi::velr_vector_embedding_purpose::VELR_VECTOR_EMBEDDING_INDEX_ENTITY => {
            VectorEmbeddingPurpose::IndexEntity
        }
        ffi::velr_vector_embedding_purpose::VELR_VECTOR_EMBEDDING_QUERY => {
            VectorEmbeddingPurpose::Query
        }
    }
}

fn vector_entity_kind_from_raw(value: ffi::velr_vector_entity_kind) -> Option<VectorEntityKind> {
    match value {
        ffi::velr_vector_entity_kind::VELR_VECTOR_ENTITY_NODE => Some(VectorEntityKind::Node),
        ffi::velr_vector_entity_kind::VELR_VECTOR_ENTITY_RELATIONSHIP => {
            Some(VectorEntityKind::Relationship)
        }
        ffi::velr_vector_entity_kind::VELR_VECTOR_ENTITY_NONE => None,
    }
}

unsafe fn vector_property_value_from_raw(
    field: &ffi::velr_vector_embedding_field,
) -> std::result::Result<PropertyValue, String> {
    let storage = match field.storage_type {
        ffi::velr_storage_value_type::VELR_STORAGE_NULL => StorageValueRef::Null,
        ffi::velr_storage_value_type::VELR_STORAGE_INT64 => StorageValueRef::Integer(field.i64_),
        ffi::velr_storage_value_type::VELR_STORAGE_DOUBLE => StorageValueRef::Real(field.f64_),
        ffi::velr_storage_value_type::VELR_STORAGE_TEXT => {
            let bytes = vector_strview_bytes(field.bytes, "vector field text storage")?;
            let text = std::str::from_utf8(bytes)
                .map_err(|_| "vector field text storage is not valid UTF-8".to_string())?;
            StorageValueRef::Text(text)
        }
        ffi::velr_storage_value_type::VELR_STORAGE_BLOB => StorageValueRef::Blob(
            vector_strview_bytes(field.bytes, "vector field blob storage")?,
        ),
    };
    decode_property_value(storage).map_err(|err| format!("decode vector field value: {err}"))
}

unsafe fn vector_inputs_from_raw(
    inputs: *const ffi::velr_vector_embedding_input,
    input_count: usize,
) -> std::result::Result<Vec<VectorEmbeddingInput>, String> {
    if input_count == 0 {
        return Ok(Vec::new());
    }
    if inputs.is_null() {
        return Err("vector embedding inputs pointer is null with non-zero count".to_string());
    }

    let raw_inputs = std::slice::from_raw_parts(inputs, input_count);
    let mut out = Vec::with_capacity(input_count);
    for (input_idx, input) in raw_inputs.iter().enumerate() {
        let fields = if input.field_count == 0 {
            &[][..]
        } else {
            if input.fields.is_null() {
                return Err(format!(
                    "vector embedding input {input_idx} fields pointer is null with non-zero count"
                ));
            }
            std::slice::from_raw_parts(input.fields, input.field_count)
        };
        let mut decoded_fields = Vec::with_capacity(fields.len());
        for field in fields {
            let name = if field.has_name != 0 {
                Some(vector_strview_to_string(field.name, "vector field name")?)
            } else {
                None
            };
            decoded_fields.push(VectorEmbeddingField {
                name,
                value: vector_property_value_from_raw(field)?,
            });
        }
        out.push(VectorEmbeddingInput {
            index_name: vector_strview_to_string(input.index_name, "vector index name")?,
            dimensions: input.dimensions,
            purpose: vector_purpose_from_raw(input.purpose),
            entity_kind: vector_entity_kind_from_raw(input.entity_kind),
            entity_id: if input.has_entity_id != 0 {
                Some(input.entity_id)
            } else {
                None
            },
            fields: decoded_fields,
        });
    }
    Ok(out)
}

fn write_vector_callback_error(err_buf: *mut c_char, err_buf_len: usize, msg: &str) {
    if err_buf.is_null() || err_buf_len == 0 {
        return;
    }
    let bytes = msg.as_bytes();
    let copy_len = bytes.len().min(err_buf_len.saturating_sub(1));
    unsafe {
        if copy_len > 0 {
            std::ptr::copy_nonoverlapping(bytes.as_ptr(), err_buf.cast::<u8>(), copy_len);
        }
        *err_buf.add(copy_len) = 0;
    }
}

unsafe extern "C" fn vector_embedder_trampoline<F>(
    user_data: *mut c_void,
    inputs: *const ffi::velr_vector_embedding_input,
    input_count: usize,
    dimensions: usize,
    out_vectors: *mut f32,
    err_buf: *mut c_char,
    err_buf_len: usize,
) -> ffi::velr_code
where
    F: Fn(&[VectorEmbeddingInput]) -> VectorEmbeddingBatchResult + Send + 'static,
{
    let result = catch_unwind(AssertUnwindSafe(|| -> std::result::Result<(), String> {
        if user_data.is_null() {
            return Err("vector embedder user data is null".to_string());
        }
        let output_len = input_count
            .checked_mul(dimensions)
            .ok_or_else(|| "vector embedding output length overflowed".to_string())?;
        if output_len > 0 && out_vectors.is_null() {
            return Err("vector embedding output pointer is null".to_string());
        }

        let embedder = &*(user_data as *const F);
        let decoded = vector_inputs_from_raw(inputs, input_count)?;
        let vectors = embedder(&decoded)?;
        if vectors.len() != input_count {
            return Err(format!(
                "vector embedder returned {} embeddings for {} inputs",
                vectors.len(),
                input_count
            ));
        }

        for (row_idx, vector) in vectors.iter().enumerate() {
            if vector.len() != dimensions {
                return Err(format!(
                    "vector embedder returned {} dimensions for input {} but the index expects {}",
                    vector.len(),
                    row_idx,
                    dimensions
                ));
            }
            for (dim_idx, value) in vector.iter().copied().enumerate() {
                if !value.is_finite() {
                    return Err(format!(
                        "vector embedder returned a non-finite value for input {row_idx} at dimension {dim_idx}: {value}"
                    ));
                }
                if output_len > 0 {
                    *out_vectors.add(row_idx * dimensions + dim_idx) = value;
                }
            }
        }
        Ok(())
    }));

    match result {
        Ok(Ok(())) => ffi::velr_code::VELR_OK,
        Ok(Err(err)) => {
            write_vector_callback_error(err_buf, err_buf_len, &err);
            ffi::velr_code::VELR_EERR
        }
        Err(_) => {
            write_vector_callback_error(err_buf, err_buf_len, "vector embedder callback panicked");
            ffi::velr_code::VELR_EERR
        }
    }
}

unsafe extern "C" fn vector_embedder_free_trampoline<F>(user_data: *mut c_void)
where
    F: Fn(&[VectorEmbeddingInput]) -> VectorEmbeddingBatchResult + Send + 'static,
{
    if !user_data.is_null() {
        drop(Box::from_raw(user_data as *mut F));
    }
}

/// Owned plan metadata returned from an [`ExplainTrace`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExplainPlanMeta {
    /// Identifier for this plan within its trace; treat it as an opaque string.
    pub plan_id: String,
    /// Cypher text associated with the plan.
    pub cypher: String,
    /// Number of steps available through [`ExplainTrace::step_meta`].
    pub step_count: usize,
}

/// Owned step metadata returned from an [`ExplainTrace`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExplainStepMeta {
    /// Step number reported by the trace.
    pub step_no: usize,
    /// Opaque grouping identifier for related operations.
    pub group_id: String,
    /// Operation identifier as displayed by the explain trace.
    pub op_index: String,
    /// Execution phase label for display and diagnostics.
    pub phase: String,
    /// Human-readable step title.
    pub title: String,
    /// Source description associated with the step.
    pub source: String,
    /// Additional explanation when one is available.
    pub note: Option<String>,
    /// Number of statements available through [`ExplainTrace::statement_meta`].
    pub statement_count: usize,
}

/// Owned statement metadata returned from an [`ExplainTrace`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExplainStatementMeta {
    /// Identifier for this statement within the trace.
    pub stmt_id: String,
    /// Statement kind reported by the runtime, intended for diagnostics.
    pub kind: String,
    /// Generated SQL text, when present, for inspecting query behavior.
    pub sql: String,
    /// Additional explanation when one is available.
    pub note: Option<String>,
    /// Number of query-plan detail lines available for this statement.
    pub sqlite_plan_count: usize,
}

/// One explain statement plus its SQLite query-plan detail lines.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExplainStatement {
    /// Owned statement metadata.
    pub meta: ExplainStatementMeta,
    /// Query-plan detail lines in their reported order.
    pub sqlite_plan: Vec<String>,
}

/// One explain step plus all statements in it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExplainStep {
    /// Owned step metadata.
    pub meta: ExplainStepMeta,
    /// Statements belonging to the step, in execution order.
    pub statements: Vec<ExplainStatement>,
}

/// One explain plan plus all steps in it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExplainPlan {
    /// Owned top-level plan metadata.
    pub meta: ExplainPlanMeta,
    /// Steps belonging to the plan, in their reported order.
    pub steps: Vec<ExplainStep>,
}

/// EXPLAIN / EXPLAIN ANALYZE trace handle.
///
/// This is an in-flight type and is **`!Send` + `!Sync`** (thread-affine).
/// Dropping it closes the underlying runtime trace handle.
///
/// All strings exposed by this type are copied into owned Rust `String`s before being returned.
/// Accessor indexes are zero-based. Use display labels and generated SQL for
/// diagnostics; application query logic should use query results.
pub struct ExplainTrace {
    trace: NonNull<ffi::velr_explain_trace>,
    _nosend: PhantomData<Rc<()>>, // !Send + !Sync
}

impl ExplainTrace {
    fn from_raw(ptr: *mut ffi::velr_explain_trace) -> Result<Self> {
        let trace = NonNull::new(ptr).ok_or_else(|| {
            Error::new(
                ffi::velr_code::VELR_EERR as i32,
                "runtime returned null explain trace",
            )
        })?;

        Ok(Self {
            trace,
            _nosend: PhantomData,
        })
    }

    /// Return the number of top-level plans in this trace.
    ///
    /// # Errors
    ///
    /// Returns an [`Error`] if the runtime API cannot be loaded.
    pub fn plan_count(&self) -> Result<usize> {
        let a = velr_api()?;
        Ok(unsafe { (a.velr_explain_trace_plan_count)(self.trace.as_ptr()) })
    }

    /// Fetch metadata for one plan.
    ///
    /// # Errors
    ///
    /// Returns an [`Error`] if:
    /// - the runtime API cannot be loaded
    /// - `plan_idx` is out of range
    /// - returned string fields are not valid UTF-8
    pub fn plan_meta(&self, plan_idx: usize) -> Result<ExplainPlanMeta> {
        let a = velr_api()?;
        let mut out = std::mem::MaybeUninit::<ffi::velr_explain_plan_meta>::uninit();

        let rc = unsafe {
            (a.velr_explain_trace_plan_meta)(self.trace.as_ptr(), plan_idx, out.as_mut_ptr())
        };
        rc_to_result_noerr(
            rc,
            format!("velr_explain_trace_plan_meta failed at plan_idx={plan_idx}"),
        )?;

        let out = unsafe { out.assume_init() };
        Ok(ExplainPlanMeta {
            plan_id: strview_to_string(out.plan_id, "plan_id")?,
            cypher: strview_to_string(out.cypher, "cypher")?,
            step_count: out.step_count,
        })
    }

    /// Return the number of steps in a plan.
    ///
    /// This is a convenience wrapper over [`ExplainTrace::plan_meta`].
    ///
    /// # Errors
    ///
    /// Returns an [`Error`] if `plan_idx` is out of range or metadata decoding fails.
    pub fn step_count(&self, plan_idx: usize) -> Result<usize> {
        Ok(self.plan_meta(plan_idx)?.step_count)
    }

    /// Fetch metadata for one step.
    ///
    /// # Errors
    ///
    /// Returns an [`Error`] if:
    /// - the runtime API cannot be loaded
    /// - `plan_idx` or `step_idx` is out of range
    /// - returned string fields are not valid UTF-8
    pub fn step_meta(&self, plan_idx: usize, step_idx: usize) -> Result<ExplainStepMeta> {
        let a = velr_api()?;
        let mut out = std::mem::MaybeUninit::<ffi::velr_explain_step_meta>::uninit();

        let rc = unsafe {
            (a.velr_explain_trace_step_meta)(
                self.trace.as_ptr(),
                plan_idx,
                step_idx,
                out.as_mut_ptr(),
            )
        };
        rc_to_result_noerr(
            rc,
            format!(
                "velr_explain_trace_step_meta failed at plan_idx={plan_idx}, step_idx={step_idx}"
            ),
        )?;

        let out = unsafe { out.assume_init() };
        Ok(ExplainStepMeta {
            step_no: out.step_no,
            group_id: strview_to_string(out.group_id, "group_id")?,
            op_index: strview_to_string(out.op_index, "op_index")?,
            phase: strview_to_string(out.phase, "phase")?,
            title: strview_to_string(out.title, "title")?,
            source: strview_to_string(out.source, "source")?,
            note: opt_strview_to_string(out.note, "step.note")?,
            statement_count: out.statement_count,
        })
    }

    /// Return the number of statements in a step.
    ///
    /// This is a convenience wrapper over [`ExplainTrace::step_meta`].
    ///
    /// # Errors
    ///
    /// Returns an [`Error`] if `plan_idx` / `step_idx` are out of range or metadata decoding fails.
    pub fn statement_count(&self, plan_idx: usize, step_idx: usize) -> Result<usize> {
        Ok(self.step_meta(plan_idx, step_idx)?.statement_count)
    }

    /// Fetch metadata for one statement.
    ///
    /// # Errors
    ///
    /// Returns an [`Error`] if:
    /// - the runtime API cannot be loaded
    /// - `plan_idx`, `step_idx`, or `stmt_idx` is out of range
    /// - returned string fields are not valid UTF-8
    pub fn statement_meta(
        &self,
        plan_idx: usize,
        step_idx: usize,
        stmt_idx: usize,
    ) -> Result<ExplainStatementMeta> {
        let a = velr_api()?;
        let mut out = std::mem::MaybeUninit::<ffi::velr_explain_stmt_meta>::uninit();

        let rc = unsafe {
            (a.velr_explain_trace_statement_meta)(
                self.trace.as_ptr(),
                plan_idx,
                step_idx,
                stmt_idx,
                out.as_mut_ptr(),
            )
        };
        rc_to_result_noerr(
            rc,
            format!(
                "velr_explain_trace_statement_meta failed at plan_idx={plan_idx}, step_idx={step_idx}, stmt_idx={stmt_idx}"
            ),
        )?;

        let out = unsafe { out.assume_init() };
        Ok(ExplainStatementMeta {
            stmt_id: strview_to_string(out.stmt_id, "stmt_id")?,
            kind: strview_to_string(out.kind, "kind")?,
            sql: strview_to_string(out.sql, "sql")?,
            note: opt_strview_to_string(out.note, "statement.note")?,
            sqlite_plan_count: out.sqlite_plan_count,
        })
    }

    /// Return the number of SQLite query-plan detail lines for one statement.
    ///
    /// This is a convenience wrapper over [`ExplainTrace::statement_meta`].
    ///
    /// # Errors
    ///
    /// Returns an [`Error`] if indices are out of range or metadata decoding fails.
    pub fn sqlite_plan_count(
        &self,
        plan_idx: usize,
        step_idx: usize,
        stmt_idx: usize,
    ) -> Result<usize> {
        Ok(self
            .statement_meta(plan_idx, step_idx, stmt_idx)?
            .sqlite_plan_count)
    }

    /// Fetch one SQLite query-plan detail line.
    ///
    /// # Errors
    ///
    /// Returns an [`Error`] if:
    /// - the runtime API cannot be loaded
    /// - any index is out of range
    /// - the returned detail line is not valid UTF-8
    pub fn sqlite_plan_detail(
        &self,
        plan_idx: usize,
        step_idx: usize,
        stmt_idx: usize,
        detail_idx: usize,
    ) -> Result<String> {
        let a = velr_api()?;
        let mut out = std::mem::MaybeUninit::<ffi::velr_strview>::uninit();

        let rc = unsafe {
            (a.velr_explain_trace_sqlite_plan_detail)(
                self.trace.as_ptr(),
                plan_idx,
                step_idx,
                stmt_idx,
                detail_idx,
                out.as_mut_ptr(),
            )
        };
        rc_to_result_noerr(
            rc,
            format!(
                "velr_explain_trace_sqlite_plan_detail failed at plan_idx={plan_idx}, step_idx={step_idx}, stmt_idx={stmt_idx}, detail_idx={detail_idx}"
            ),
        )?;

        let out = unsafe { out.assume_init() };
        strview_to_string(out, "sqlite_plan_detail")
    }

    /// Fetch all SQLite query-plan detail lines for one statement.
    ///
    /// # Errors
    ///
    /// Returns an [`Error`] if indices are out of range or any returned detail line
    /// cannot be decoded.
    pub fn sqlite_plan_details(
        &self,
        plan_idx: usize,
        step_idx: usize,
        stmt_idx: usize,
    ) -> Result<Vec<String>> {
        let n = self.sqlite_plan_count(plan_idx, step_idx, stmt_idx)?;
        let mut out = Vec::with_capacity(n);
        for i in 0..n {
            out.push(self.sqlite_plan_detail(plan_idx, step_idx, stmt_idx, i)?);
        }
        Ok(out)
    }

    /// Materialize the entire trace into owned Rust structs.
    ///
    /// This walks all plans, steps, statements, and SQLite plan details and returns
    /// a fully owned snapshot that remains usable after this trace is dropped.
    ///
    /// # Errors
    ///
    /// Returns an [`Error`] if any nested metadata/detail lookup fails.
    pub fn snapshot(&self) -> Result<Vec<ExplainPlan>> {
        let plan_count = self.plan_count()?;
        let mut plans = Vec::with_capacity(plan_count);

        for plan_idx in 0..plan_count {
            let plan_meta = self.plan_meta(plan_idx)?;
            let mut steps = Vec::with_capacity(plan_meta.step_count);

            for step_idx in 0..plan_meta.step_count {
                let step_meta = self.step_meta(plan_idx, step_idx)?;
                let mut statements = Vec::with_capacity(step_meta.statement_count);

                for stmt_idx in 0..step_meta.statement_count {
                    let stmt_meta = self.statement_meta(plan_idx, step_idx, stmt_idx)?;
                    let sqlite_plan = self.sqlite_plan_details(plan_idx, step_idx, stmt_idx)?;
                    statements.push(ExplainStatement {
                        meta: stmt_meta,
                        sqlite_plan,
                    });
                }

                steps.push(ExplainStep {
                    meta: step_meta,
                    statements,
                });
            }

            plans.push(ExplainPlan {
                meta: plan_meta,
                steps,
            });
        }

        Ok(plans)
    }

    /// Return the size in bytes of the compact rendering.
    ///
    /// The compact rendering is UTF-8 text, but this method returns the raw byte count.
    ///
    /// # Errors
    ///
    /// Returns an [`Error`] if the runtime API cannot be loaded or the runtime
    /// fails to render the compact form.
    pub fn compact_len(&self) -> Result<usize> {
        let a = velr_api()?;
        let mut len: usize = 0;
        let mut err: *mut c_char = std::ptr::null_mut();

        let rc =
            unsafe { (a.velr_explain_trace_compact_len)(self.trace.as_ptr(), &mut len, &mut err) };
        rc_to_result(rc, err)?;
        Ok(len)
    }

    /// Render the trace to compact UTF-8 bytes.
    ///
    /// The returned bytes are owned by Rust and independent of the runtime buffer.
    ///
    /// # Errors
    ///
    /// Returns an [`Error`] if:
    /// - the runtime API cannot be loaded
    /// - the runtime fails to render the compact form
    /// - the rendered trace cannot be read
    pub fn to_compact_bytes(&self) -> Result<Vec<u8>> {
        let a = velr_api()?;
        let mut ptr: *mut u8 = std::ptr::null_mut();
        let mut len: usize = 0;
        let mut err: *mut c_char = std::ptr::null_mut();

        let rc = unsafe {
            (a.velr_explain_trace_compact_malloc)(self.trace.as_ptr(), &mut ptr, &mut len, &mut err)
        };
        rc_to_result(rc, err)?;
        take_owned_bytes(a, ptr, len, "velr_explain_trace_compact_malloc")
    }

    /// Render the trace to a compact UTF-8 string.
    ///
    /// # Errors
    ///
    /// Returns an [`Error`] if the compact rendering cannot be produced or if the
    /// returned bytes are not valid UTF-8.
    pub fn to_compact_string(&self) -> Result<String> {
        let bytes = self.to_compact_bytes()?;
        let s = String::from_utf8(bytes).map_err(|e| {
            Error::new(
                ffi::velr_code::VELR_EUTF as i32,
                format!("compact explain is not valid UTF-8: {e}"),
            )
        })?;
        Ok(s)
    }

    /// Write the compact rendering into any Rust writer.
    ///
    /// # Errors
    ///
    /// Returns an [`Error`] if rendering fails or if writing to `out` fails.
    pub fn write_compact(&self, mut out: impl std::io::Write) -> Result<()> {
        let bytes = self.to_compact_bytes()?;
        out.write_all(&bytes).map_err(|e| {
            Error::new(
                ffi::velr_code::VELR_EERR as i32,
                format!("failed to write compact explain: {e}"),
            )
        })
    }
}

impl Drop for ExplainTrace {
    fn drop(&mut self) {
        if let Ok(a) = velr_api() {
            unsafe { (a.velr_explain_trace_close)(self.trace.as_ptr()) };
        }
    }
}

// -------------------------- CellRef --------------------------

/// Borrowed view of a single cell value in a result row.
///
/// This is a lightweight, non-owning representation used when iterating rows.
/// Text/JSON values are exposed as raw bytes.
///
/// - For text data, use [`CellRef::as_str_utf8`] if you want a UTF-8 `&str`.
/// - JSON is returned as raw bytes
#[derive(Debug, Copy, Clone)]
pub enum CellRef<'a> {
    /// The Cypher `null` value.
    Null,
    /// A boolean value.
    Bool(bool),
    /// A signed 64-bit integer value.
    Integer(i64),
    /// A floating-point value.
    Float(f64),
    /// Borrowed string bytes. Copy them inside the row callback to retain the value.
    Text(&'a [u8]),
    /// Borrowed JSON for a structured value, such as a list, map, node, or path.
    /// Parse or copy the bytes inside the row callback to retain the value.
    Json(&'a [u8]),
}

impl<'a> CellRef<'a> {
    /// If this cell is [`CellRef::Text`], attempt to interpret it as UTF-8.
    ///
    /// Returns:
    /// - `Some(Ok(&str))` if the cell is text and valid UTF-8
    /// - `Some(Err(_))` if the cell is text but invalid UTF-8
    /// - `None` if the cell is not text
    ///
    /// # Errors
    ///
    /// The inner result contains [`std::str::Utf8Error`] when text bytes are not UTF-8.
    pub fn as_str_utf8(&self) -> Option<std::result::Result<&'a str, std::str::Utf8Error>> {
        match self {
            CellRef::Text(b) => Some(std::str::from_utf8(b)),
            _ => None,
        }
    }
}

// -------------------------- Velr (Connection) --------------------------
//
// Velr is Send + !Sync (movable, not shareable).
//

/// Options for creating a database with [`Velr::create`].
///
/// The default configures no inline relationship properties. Options apply to the
/// new database and persist when it is reopened. The selection cannot be changed
/// by reopening the file. Ordinary Cypher property reads and writes support all
/// property values regardless of this option.
#[derive(Debug, Clone, Default)]
pub struct CreateOptions {
    inline_edge_properties: Vec<String>,
}

impl CreateOptions {
    /// Create options with no inline relationship properties.
    pub fn new() -> Self {
        Self::default()
    }

    /// Select a relationship property to configure when creating the database.
    ///
    /// This replaces any previous list. Supply zero or one case-sensitive,
    /// nonempty name. Names may not contain NUL bytes. [`Velr::create`] validates
    /// the list before creating the database.
    ///
    /// The choice applies across all relationship types and is fixed at database
    /// creation. Use ordinary Cypher `CREATE`, `SET`, and property reads for every
    /// value stored under that name. This option does not restrict which property
    /// values application queries may read or write.
    ///
    /// This builder stores the selection; an invalid selection returns an error
    /// when passed to [`Velr::create`]. Pass an empty iterator to clear a previous
    /// selection before creating the database.
    pub fn with_inline_edge_properties<I, S>(mut self, names: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.inline_edge_properties = names.into_iter().map(Into::into).collect();
        self
    }
}

/// A connection to an in-memory or file-backed Velr database.
///
/// Dropping the connection closes it. Drop result streams, tables, row cursors,
/// and transactions before closing or moving the connection. A connection is
/// [`Send`] but not [`Sync`]: move it between threads when idle, or open separate
/// connections for work on different threads. Returned handles remain on the
/// thread where they were created.
///
/// Open with [`Velr::open`] or [`Velr::open_readonly`], or initialize a new database
/// with [`Velr::create`] and [`CreateOptions`]. Supported older databases
/// are not automatically migrated; see [`Velr::needs_migration`] and [`Velr::migrate`].
pub struct Velr {
    db: NonNull<ffi::velr_db>,
    _not_sync: PhantomData<Cell<()>>, // Send + !Sync
}

unsafe impl Send for Velr {}

impl Velr {
    /// Returns whether this connection's runtime supports native CAD geometry and transforms.
    /// Check this before binding an Arrow column containing encoded CAD properties.
    pub fn supports_cad_values(&self) -> bool {
        velr_api().is_ok_and(|api| api.velr_rows_next_with_cad.is_some())
    }

    /// Returns whether the runtime supports bounded curves, standalone surfaces,
    /// and sectioned sweeps as native CAD properties.
    /// Check this before binding an Arrow column containing these CAD families.
    pub fn supports_extended_cad_values(&self) -> bool {
        velr_api().is_ok_and(|api| {
            api.velr_rows_next_with_cad.is_some()
                && api
                    .velr_cad_geometry_revision
                    .is_some_and(|revision| unsafe { revision() } >= 2)
        })
    }

    /// Returns whether this connection's runtime accepts typed CAD query parameters.
    pub fn supports_cad_parameters(&self) -> bool {
        velr_api().is_ok_and(|api| api.velr_query_params_set_cad.is_some())
    }

    /// Configure extensions for a new connection.
    ///
    /// A builder with no extensions opens a connection like [`Self::open`].
    /// Extensions are registered on the returned connection.
    pub fn builder() -> VelrBuilder {
        VelrBuilder::default()
    }

    /// Create a new database and return a writable connection.
    ///
    /// Use `None` or `Some(":memory:")` for an in-memory database. Any other path
    /// must name a file that does not exist. The inline relationship property
    /// selection is fixed at creation and persists when the database is reopened.
    /// Use [`Self::open`] or [`Self::open_readonly`] to reopen an existing file.
    /// Parent directories for a file-backed database must already exist. Dropping
    /// the returned connection closes it; copied results remain independently owned.
    ///
    /// The `options` argument defaults to no selected relationship properties when
    /// constructed with [`CreateOptions::default`]. Requires a runtime with database
    /// creation support (Velr 0.2.62 or later).
    ///
    /// ```
    /// use velr::{CreateOptions, Velr};
    /// let db = Velr::create(None, CreateOptions::new()
    ///     .with_inline_edge_properties(["timestamp"]))?;
    /// assert_eq!(db.inline_edge_properties()?, ["timestamp"]);
    /// # Ok::<(), velr::Error>(())
    /// ```
    ///
    /// # Errors
    ///
    /// Returns an [`Error`] if the path exists, cannot be created, or contains a
    /// NUL byte; if the selection contains more than one property, an empty name,
    /// or a NUL-containing name; or if the runtime is unavailable, incompatible,
    /// or lacks the creation API. Existing files are never overwritten.
    pub fn create(path: Option<&str>, options: CreateOptions) -> Result<Self> {
        let a = velr_api()?;
        let create = require_runtime_symbol(a.velr_create, "velr_create")?;

        let path = path
            .map(CString::new)
            .transpose()
            .map_err(|_| Error::new(ffi::velr_code::VELR_EUTF as i32, "path contains NUL"))?;
        let names = options
            .inline_edge_properties
            .into_iter()
            .map(CString::new)
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(|_| {
                Error::new(
                    ffi::velr_code::VELR_EUTF as i32,
                    "inline relationship property name contains NUL",
                )
            })?;
        let name_ptrs: Vec<_> = names.iter().map(|name| name.as_ptr()).collect();
        let names_pointer = if name_ptrs.is_empty() {
            std::ptr::null()
        } else {
            name_ptrs.as_ptr()
        };
        let mut out_db = std::ptr::null_mut();
        let mut err = std::ptr::null_mut();
        let rc = unsafe {
            create(
                path.as_ref().map_or(std::ptr::null(), |p| p.as_ptr()),
                names_pointer,
                name_ptrs.len(),
                &mut out_db,
                &mut err,
            )
        };
        rc_to_result(rc, err)?;

        let db = NonNull::new(out_db).ok_or_else(|| {
            Error::new(
                ffi::velr_code::VELR_EERR as i32,
                "velr_create returned null db",
            )
        })?;
        Ok(Self {
            db,
            _not_sync: PhantomData,
        })
    }

    /// Open a Velr connection.
    ///
    /// ## Path semantics
    ///
    /// - If `path` is `None`, an **in-memory** database is opened.
    /// - If `path` is `Some(":memory:")`, an **in-memory** database is opened.
    /// - Otherwise, `path` is treated as a filesystem path for a file-backed database.
    ///
    /// # Errors
    ///
    /// Returns an error if `path` contains an interior NUL byte or if the runtime fails to open.
    pub fn open(path: Option<&str>) -> Result<Self> {
        Self::open_configured(path, &[])
    }

    fn open_configured(
        path: Option<&str>,
        extensions: &[ffi::velr_extension_config],
    ) -> Result<Self> {
        let a = velr_api()?; // ensure runtime is loaded

        let mut out_db: *mut ffi::velr_db = std::ptr::null_mut();
        let mut err: *mut c_char = std::ptr::null_mut();

        let cpath;
        let path_ptr = match path {
            None => std::ptr::null(),
            Some(p) => {
                cpath = CString::new(p).map_err(|_| {
                    Error::new(ffi::velr_code::VELR_EUTF as i32, "path contains NUL")
                })?;
                cpath.as_ptr()
            }
        };

        let rc = if extensions.is_empty() {
            unsafe { (a.velr_open)(path_ptr, &mut out_db, &mut err) }
        } else {
            let open =
                require_runtime_symbol(a.velr_open_with_extensions, "velr_open_with_extensions")?;
            unsafe {
                open(
                    path_ptr,
                    extensions.as_ptr(),
                    extensions.len(),
                    &mut out_db,
                    &mut err,
                )
            }
        };
        rc_to_result(rc, err)?;

        let nn = NonNull::new(out_db).ok_or_else(|| {
            Error::new(
                ffi::velr_code::VELR_EERR as i32,
                "velr_open returned null db",
            )
        })?;

        Ok(Self {
            db: nn,
            _not_sync: PhantomData,
        })
    }

    /// Open an existing file-backed Velr database in read-only mode.
    ///
    /// Unlike [`Velr::open`], this does not create, initialize, migrate, or
    /// repair a database. The file must already exist and carry a supported
    /// Velr schema version. Use this for viewers, agents, and other read paths
    /// that should not perform schema DDL.
    ///
    /// Supported older formats require an explicit migration through a writable
    /// connection before graph queries, including reads. Reopen read-only connections
    /// after migrating. Use [`Velr::migrate`] or `MIGRATE DATABASE` for the upgrade.
    ///
    /// # Errors
    ///
    /// Returns an [`Error`] if the path contains a NUL byte, the file is missing,
    /// unreadable, or incompatible, or the loaded runtime lacks read-only opening.
    pub fn open_readonly(path: &str) -> Result<Self> {
        let a = velr_api()?;
        let open_readonly = a.velr_open_existing_readonly.ok_or_else(|| {
            Error::new(
                ffi::velr_code::VELR_EERR as i32,
                "loaded Velr runtime does not expose velr_open_existing_readonly",
            )
        })?;

        let mut out_db: *mut ffi::velr_db = std::ptr::null_mut();
        let mut err: *mut c_char = std::ptr::null_mut();
        let cpath = CString::new(path)
            .map_err(|_| Error::new(ffi::velr_code::VELR_EUTF as i32, "path contains NUL"))?;

        let rc = unsafe { open_readonly(cpath.as_ptr(), &mut out_db, &mut err) };
        rc_to_result(rc, err)?;

        let nn = NonNull::new(out_db).ok_or_else(|| {
            Error::new(
                ffi::velr_code::VELR_EERR as i32,
                "velr_open_existing_readonly returned null db",
            )
        })?;

        Ok(Self {
            db: nn,
            _not_sync: PhantomData,
        })
    }

    /// Return the database's inline relationship property names in configured order.
    ///
    /// The selection is available after reopening the database, including on a
    /// read-only connection. Returns an empty list if no name is configured. The
    /// returned strings belong to the caller and can outlive the connection.
    ///
    /// # Errors
    ///
    /// Returns an [`Error`] if the runtime cannot report the configuration or lacks
    /// the getter.
    pub fn inline_edge_properties(&self) -> Result<Vec<String>> {
        let a = velr_api()?;
        let get_names = require_runtime_symbol(
            a.velr_inline_edge_properties_json,
            "velr_inline_edge_properties_json",
        )?;
        let mut json = std::ptr::null_mut();
        let mut err = std::ptr::null_mut();
        let rc = unsafe { get_names(self.db.as_ptr(), &mut json, &mut err) };
        rc_to_result(rc, err)?;
        if json.is_null() {
            return Err(Error::new(
                ffi::velr_code::VELR_EERR as i32,
                "velr_inline_edge_properties_json returned null JSON",
            ));
        }
        let names = unsafe {
            let names = serde_json::from_slice(CStr::from_ptr(json).to_bytes());
            (a.velr_string_free)(json);
            names
        };
        names.map_err(|error| {
            Error::new(
                ffi::velr_code::VELR_EERR as i32,
                format!("invalid inline relationship property list: {error}"),
            )
        })
    }

    /// Return the database schema version reported by this connection.
    ///
    /// Compare with [`Velr::current_schema_version`] or use [`Velr::needs_migration`]
    /// before requesting an explicit migration.
    ///
    /// # Errors
    ///
    /// Returns an [`Error`] if the runtime cannot report the schema version.
    pub fn schema_version(&self) -> Result<i32> {
        let a = velr_api()?;
        let schema_version = require_runtime_symbol(a.velr_schema_version, "velr_schema_version")?;

        let mut out = 0i32;
        let mut err: *mut c_char = std::ptr::null_mut();
        let rc = unsafe { schema_version(self.db.as_ptr(), &mut out, &mut err) };
        rc_to_result(rc, err)?;
        Ok(out)
    }

    /// Return live bytes currently owned by SQLite's TEMP database.
    ///
    /// Use this diagnostic to observe temporary storage used by this connection.
    /// It does not measure the database file size or total process memory.
    ///
    /// # Errors
    ///
    /// Returns an [`Error`] if the loaded runtime lacks this diagnostic or cannot
    /// read the temporary-storage usage.
    pub fn temp_storage_bytes(&self) -> Result<u64> {
        let a = velr_api()?;
        let temp_storage_bytes =
            require_runtime_symbol(a.velr_temp_storage_bytes, "velr_temp_storage_bytes")?;
        let mut out = 0u64;
        let mut err: *mut c_char = std::ptr::null_mut();
        let rc = unsafe { temp_storage_bytes(self.db.as_ptr(), &mut out, &mut err) };
        rc_to_result(rc, err)?;
        Ok(out)
    }

    /// Return the current schema version supported by this runtime.
    ///
    /// # Errors
    ///
    /// Returns an [`Error`] if the runtime cannot report its schema version.
    pub fn current_schema_version(&self) -> Result<i32> {
        let a = velr_api()?;
        let current_schema_version =
            require_runtime_symbol(a.velr_current_schema_version, "velr_current_schema_version")?;

        let mut out = 0i32;
        let mut err: *mut c_char = std::ptr::null_mut();
        let rc = unsafe { current_schema_version(self.db.as_ptr(), &mut out, &mut err) };
        rc_to_result(rc, err)?;
        Ok(out)
    }

    /// Return true when this connection is on an older supported schema version.
    ///
    /// Graph queries, including reads, are rejected on supported older formats until
    /// the database is explicitly migrated to the current schema version.
    ///
    /// # Errors
    ///
    /// Returns an [`Error`] if the runtime cannot inspect migration status.
    pub fn needs_migration(&self) -> Result<bool> {
        let a = velr_api()?;
        let needs_migration =
            require_runtime_symbol(a.velr_needs_migration, "velr_needs_migration")?;

        let mut out = 0;
        let mut err: *mut c_char = std::ptr::null_mut();
        let rc = unsafe { needs_migration(self.db.as_ptr(), &mut out, &mut err) };
        rc_to_result(rc, err)?;
        Ok(out != 0)
    }

    /// Explicitly migrate this database to the current schema version.
    ///
    /// Opening a supported older database does not migrate it. Call this method,
    /// or run `MIGRATE DATABASE`, when maintenance code intentionally wants to
    /// apply the pending schema migration.
    ///
    /// Migration must be performed on a read-write connection outside an active
    /// transaction. An already-current database returns [`MigrationStatus::AlreadyCurrent`].
    ///
    /// # Errors
    ///
    /// Returns an [`Error`] if the connection is read-only, migration is unavailable
    /// or cannot run in the current state, or a migration operation fails.
    pub fn migrate(&self) -> Result<MigrationReport> {
        let a = velr_api()?;
        let migrate = require_runtime_symbol(a.velr_migrate, "velr_migrate")?;

        let mut raw = ffi::velr_migration_report {
            from_version: 0,
            to_version: 0,
            status: ffi::velr_migration_status::VELR_MIGRATION_ALREADY_CURRENT,
            step_count: 0,
            steps: std::ptr::null_mut(),
        };
        let mut err: *mut c_char = std::ptr::null_mut();

        let rc = unsafe { migrate(self.db.as_ptr(), &mut raw, &mut err) };
        let result = rc_to_result(rc, err).and_then(|()| {
            let status = match raw.status {
                ffi::velr_migration_status::VELR_MIGRATION_ALREADY_CURRENT => {
                    MigrationStatus::AlreadyCurrent
                }
                ffi::velr_migration_status::VELR_MIGRATION_MIGRATED => MigrationStatus::Migrated,
            };
            let steps = if raw.steps.is_null() || raw.step_count == 0 {
                Vec::new()
            } else {
                let detail = unsafe { CStr::from_ptr(raw.steps) }
                    .to_string_lossy()
                    .into_owned();
                detail
                    .split(',')
                    .filter(|step| !step.is_empty())
                    .map(str::to_string)
                    .collect()
            };

            Ok(MigrationReport {
                from_version: raw.from_version,
                to_version: raw.to_version,
                status,
                steps,
            })
        });

        if !raw.steps.is_null() {
            if let Some(clear) = a.velr_migration_report_clear {
                unsafe { clear(&mut raw) };
            } else {
                unsafe { (a.velr_string_free)(raw.steps) };
            }
        }

        result
    }

    /// Compact the underlying SQLite database file.
    ///
    /// This is an explicit maintenance operation for file-backed databases
    /// after large deletes or prune operations. It must run on a writable
    /// current-schema connection outside any open transaction.
    ///
    /// # Errors
    ///
    /// Returns an [`Error`] if those requirements are not met, the runtime lacks
    /// this operation, or compaction fails, for example because of an I/O error.
    pub fn vacuum(&self) -> Result<()> {
        let a = velr_api()?;
        let vacuum = require_runtime_symbol(a.velr_vacuum, "velr_vacuum")?;

        let mut err: *mut c_char = std::ptr::null_mut();
        let rc = unsafe { vacuum(self.db.as_ptr(), &mut err) };
        rc_to_result(rc, err)
    }

    /// Register a named embedding callback for vector indexes.
    ///
    /// Embedder-backed vector indexes refer to this name with
    /// `OPTIONS { indexConfig: { embedder: 'name' } }`. Velr calls the matching
    /// callback when indexed source values change and when embedding query text
    /// supplied to `CALL db.index.vector.queryNodes(...)`.
    /// `indexConfig` also carries vector dimensions, metric, cache policy,
    /// optional embedder fingerprint metadata, and HNSW tuning keys.
    ///
    /// Stored-vector indexes, such as `CREATE VECTOR INDEX ... ON (n.embedding)`,
    /// do not use a registered embedder. They index the vector/list property
    /// directly and vector queries pass a numeric vector/list.
    ///
    /// The callback receives a batch of [`VectorEmbeddingInput`] values and must
    /// return one vector per input. Each returned vector must contain exactly
    /// `input.dimensions` finite `f32` values.
    ///
    /// `Velr` connections are movable between owner threads, so registered
    /// callbacks must be `Send`; callbacks are still invoked serially by the
    /// connection that owns the operation.
    ///
    /// The callback is owned by the connection. Use the same preprocessing and model
    /// for indexing and querying. Returning `Err(message)` fails the invoking operation;
    /// callback panics are also reported as errors instead of unwinding through Velr.
    ///
    /// # Errors
    ///
    /// Registration returns an [`Error`] for an empty or whitespace-only name or
    /// a runtime registration failure. Later operations can fail if the callback
    /// returns an error, a wrong number of vectors, incorrect dimensions, or non-finite values.
    pub fn register_vector_embedder<F>(&self, name: &str, embedder: F) -> Result<()>
    where
        F: Fn(&[VectorEmbeddingInput]) -> VectorEmbeddingBatchResult + Send + 'static,
    {
        if name.trim().is_empty() {
            return Err(Error::new(
                ffi::velr_code::VELR_EARG as i32,
                "vector embedder name cannot be empty",
            ));
        }

        let a = velr_api()?;
        let register = a.velr_register_vector_embedder;

        let name_view = raw_strview(name.as_bytes());
        let boxed = Box::new(embedder);
        let user_data = Box::into_raw(boxed) as *mut c_void;
        let mut err: *mut c_char = std::ptr::null_mut();

        let rc = unsafe {
            register(
                self.db.as_ptr(),
                name_view,
                Some(vector_embedder_trampoline::<F>),
                user_data,
                Some(vector_embedder_free_trampoline::<F>),
                &mut err,
            )
        };
        // Ownership of user_data crosses into the runtime once the ABI call is made.
        rc_to_result(rc, err)
    }

    /// Execute `openCypher` and return a stream of result tables.
    ///
    /// Use [`ExecTables::next_table`] to pull tables until it returns `Ok(None)`.
    ///
    /// # Errors
    ///
    /// Returns an [`Error`] if:
    /// - `openCypher` contains an interior NUL (\0)
    /// - the runtime reports an execution/planning/parsing error
    pub fn exec<'db>(&'db self, cypher: &str) -> Result<ExecTables<'db>> {
        let a = velr_api()?;

        let cy = CString::new(cypher)
            .map_err(|_| Error::new(ffi::velr_code::VELR_EUTF as i32, "openCypher contains NUL"))?;

        let mut out_stream: *mut ffi::velr_stream = std::ptr::null_mut();
        let mut err: *mut c_char = std::ptr::null_mut();

        let rc = unsafe {
            (a.velr_exec_start)(self.db.as_ptr(), cy.as_ptr(), &mut out_stream, &mut err)
        };
        rc_to_result(rc, err)?;

        let nn = NonNull::new(out_stream).ok_or_else(|| {
            Error::new(
                ffi::velr_code::VELR_EERR as i32,
                "velr_exec_start returned null stream",
            )
        })?;

        Ok(ExecTables {
            stream: Some(nn),
            control: None,
            _db: PhantomData,
            _nosend: PhantomData,
        })
    }

    /// Execute `openCypher` with [`QueryOptions`] and stream the resulting tables.
    ///
    /// Use this for result metadata and a bounded row preview.
    /// [`QueryOptions::max_result_rows`] caps rows emitted from each result table.
    /// Existing Cypher `LIMIT` clauses still apply, so the effective emitted row count is bounded
    /// by both the query and the option.
    ///
    /// `QueryOptions::max_result_rows(0)` preserves table metadata, including column names, but
    /// row cursors immediately return EOF.
    /// The timeout and cancellation token apply to opening and reading the result stream.
    ///
    /// # Errors
    ///
    /// Returns an [`Error`] if:
    /// - `openCypher` contains an interior NUL (`\0`)
    /// - the runtime reports an execution, planning, or parsing error
    /// - the query is canceled or expires while starting execution
    pub fn exec_with_options<'db>(
        &'db self,
        cypher: &str,
        options: QueryOptions,
    ) -> Result<ExecTables<'db>> {
        let a = velr_api()?;
        let control = NativeQueryControl::prepare(a, &options)?;

        let cy = CString::new(cypher)
            .map_err(|_| Error::new(ffi::velr_code::VELR_EUTF as i32, "openCypher contains NUL"))?;
        let (raw_options, _raw_params) = raw_query_options(cypher, &options)?;

        let mut out_stream: *mut ffi::velr_stream = std::ptr::null_mut();
        let mut err: *mut c_char = std::ptr::null_mut();

        let rc = unsafe {
            if let Some(control) = &control {
                (require_control_api(a.velr_exec_start_with_control)?)(
                    self.db.as_ptr(),
                    cy.as_ptr(),
                    &raw_options,
                    control.as_ptr(),
                    &mut out_stream,
                    &mut err,
                )
            } else {
                (a.velr_exec_start_with_options)(
                    self.db.as_ptr(),
                    cy.as_ptr(),
                    &raw_options,
                    &mut out_stream,
                    &mut err,
                )
            }
        };
        rc_to_result(rc, err)?;

        let nn = NonNull::new(out_stream).ok_or_else(|| {
            Error::new(
                ffi::velr_code::VELR_EERR as i32,
                "velr_exec_start_with_options returned null stream",
            )
        })?;

        Ok(ExecTables {
            stream: Some(nn),
            control,
            _db: PhantomData,
            _nosend: PhantomData,
        })
    }

    /// Execute `openCypher` and return exactly one result table.
    ///
    /// This method succeeds only if executing the provided openCypher text produces exactly one
    /// result table. If execution yields zero tables or more than one table, this returns an error.
    ///
    /// Use [`Velr::exec`] to stream multiple result tables.
    ///
    /// # Errors
    ///
    /// Returns an [`Error`] if:
    /// - `openCypher` contains an interior NUL (\0)
    /// - the runtime reports an execution/planning/parsing error
    /// - the execution yields zero or multiple result tables
    pub fn exec_one(&self, cypher: &str) -> Result<TableResult<'_>> {
        let a = velr_api()?;

        let cy = CString::new(cypher)
            .map_err(|_| Error::new(ffi::velr_code::VELR_EUTF as i32, "openCypher contains NUL"))?;

        let mut out_table: *mut ffi::velr_table = std::ptr::null_mut();
        let mut err: *mut c_char = std::ptr::null_mut();

        let rc =
            unsafe { (a.velr_exec_one)(self.db.as_ptr(), cy.as_ptr(), &mut out_table, &mut err) };
        rc_to_result(rc, err)?;
        // SAFETY: the table belongs to this connection, which the result borrows.
        unsafe { TableResult::from_raw(out_table, None) }
    }

    /// Execute `openCypher` with options and return exactly one result table.
    ///
    /// This is the options-aware form of [`Velr::exec_one`]. It succeeds only if executing the
    /// provided openCypher text produces exactly one result table. Row emission is controlled by
    /// [`QueryOptions`]; use [`QueryOptions::max_result_rows`] with `0` to inspect column metadata
    /// without emitting rows.
    /// The timeout and cancellation token apply to execution and subsequent row reads.
    ///
    /// The returned table borrows this connection until the table is dropped:
    ///
    /// ```compile_fail,E0505
    /// use velr::{QueryOptions, Velr};
    /// let db = Velr::open(None).unwrap();
    /// let table = db.exec_one_with_options("RETURN 1 AS x", QueryOptions::new()).unwrap();
    /// drop(db);
    /// drop(table);
    /// ```
    ///
    /// # Errors
    ///
    /// Returns an [`Error`] if:
    /// - `openCypher` contains an interior NUL (`\0`)
    /// - the runtime reports an execution, planning, or parsing error
    /// - the execution yields zero or multiple result tables
    /// - the query is canceled or expires
    pub fn exec_one_with_options(
        &self,
        cypher: &str,
        options: QueryOptions,
    ) -> Result<TableResult<'_>> {
        let a = velr_api()?;
        let control = NativeQueryControl::prepare(a, &options)?;

        let cy = CString::new(cypher)
            .map_err(|_| Error::new(ffi::velr_code::VELR_EUTF as i32, "openCypher contains NUL"))?;
        let (raw_options, _raw_params) = raw_query_options(cypher, &options)?;

        let mut out_table: *mut ffi::velr_table = std::ptr::null_mut();
        let mut err: *mut c_char = std::ptr::null_mut();

        let rc = unsafe {
            if let Some(control) = &control {
                (require_control_api(a.velr_exec_one_with_control)?)(
                    self.db.as_ptr(),
                    cy.as_ptr(),
                    &raw_options,
                    control.as_ptr(),
                    &mut out_table,
                    &mut err,
                )
            } else {
                (a.velr_exec_one_with_options)(
                    self.db.as_ptr(),
                    cy.as_ptr(),
                    &raw_options,
                    &mut out_table,
                    &mut err,
                )
            }
        };
        rc_to_result(rc, err)?;
        // SAFETY: the table belongs to this connection, which the result borrows.
        unsafe { TableResult::from_raw(out_table, control) }
    }

    /// Execute a query and discard all results.
    ///
    /// Use this for writes or other statements whose rows you do not need.
    ///
    /// # Errors
    ///
    /// Returns an [`Error`] for a NUL byte in `cypher`, a query error, or a runtime failure.
    pub fn run(&self, cypher: &str) -> Result<()> {
        let a = velr_api()?;
        let cy = CString::new(cypher)
            .map_err(|_| Error::new(ffi::velr_code::VELR_EUTF as i32, "openCypher contains NUL"))?;
        let mut err: *mut c_char = std::ptr::null_mut();
        let rc = unsafe { (a.velr_run)(self.db.as_ptr(), cy.as_ptr(), &mut err) };
        rc_to_result(rc, err)
    }

    /// Execute a query with options and discard emitted results.
    ///
    /// Result row limits still allow write queries to apply their side effects.
    /// Use [`QueryOptions::with_timeout`] and [`QueryOptions::with_cancellation`]
    /// to stop execution.
    ///
    /// # Errors
    ///
    /// Returns an [`Error`] if execution fails, is canceled, or exceeds its deadline.
    pub fn run_with_options(&self, cypher: &str, options: QueryOptions) -> Result<()> {
        let a = velr_api()?;
        let control = NativeQueryControl::prepare(a, &options)?;
        let cy = CString::new(cypher)
            .map_err(|_| Error::new(ffi::velr_code::VELR_EUTF as i32, "openCypher contains NUL"))?;
        let (raw_options, _raw_params) = raw_query_options(cypher, &options)?;
        let mut err: *mut c_char = std::ptr::null_mut();
        let rc = unsafe {
            if let Some(control) = &control {
                (require_control_api(a.velr_run_with_control)?)(
                    self.db.as_ptr(),
                    cy.as_ptr(),
                    &raw_options,
                    control.as_ptr(),
                    &mut err,
                )
            } else {
                (a.velr_run_with_options)(self.db.as_ptr(), cy.as_ptr(), &raw_options, &mut err)
            }
        };
        rc_to_result(rc, err)
    }

    /// Execute `openCypher` with bound parameters and return a stream of result tables.
    ///
    /// This is a convenience wrapper around [`Velr::exec_with_options`] for the common case where
    /// only parameters are needed.
    ///
    /// # Errors
    ///
    /// Returns the same errors as [`Velr::exec_with_options`], including invalid
    /// or missing parameters. Execution errors may also occur while reading results.
    pub fn exec_with_params<'db>(
        &'db self,
        cypher: &str,
        params: QueryParams,
    ) -> Result<ExecTables<'db>> {
        self.exec_with_options(cypher, QueryOptions::new().with_params(params))
    }

    /// Execute `openCypher` with bound parameters and return exactly one result table.
    ///
    /// This is a convenience wrapper around [`Velr::exec_one_with_options`] for the common case
    /// where only parameters are needed.
    ///
    /// The returned table keeps the connection borrowed:
    ///
    /// ```compile_fail,E0505
    /// use velr::{QueryParams, Velr};
    /// let db = Velr::open(None).unwrap();
    /// let table = db.exec_one_with_params("RETURN 1 AS x", QueryParams::new()).unwrap();
    /// drop(db);
    /// drop(table);
    /// ```
    ///
    /// # Errors
    ///
    /// Returns the same errors as [`Velr::exec_one_with_options`], including invalid
    /// or missing parameters and zero or multiple result tables.
    pub fn exec_one_with_params(
        &self,
        cypher: &str,
        params: QueryParams,
    ) -> Result<TableResult<'_>> {
        self.exec_one_with_options(cypher, QueryOptions::new().with_params(params))
    }

    /// Execute `openCypher` with bound parameters and discard all results.
    ///
    /// This is a convenience wrapper around [`Velr::run_with_options`] for the common case where
    /// only parameters are needed.
    ///
    /// # Errors
    ///
    /// Returns the same errors as [`Velr::run_with_options`], including invalid
    /// or missing parameters.
    pub fn run_with_params(&self, cypher: &str, params: QueryParams) -> Result<()> {
        self.run_with_options(cypher, QueryOptions::new().with_params(params))
    }

    /// Build an EXPLAIN trace for `openCypher`.
    ///
    /// # Errors
    ///
    /// Returns an [`Error`] if:
    /// - `openCypher` contains an interior NUL (`\0`)
    /// - the runtime reports a planning/explain error
    pub fn explain(&self, cypher: &str) -> Result<ExplainTrace> {
        let a = velr_api()?;

        let cy = CString::new(cypher)
            .map_err(|_| Error::new(ffi::velr_code::VELR_EUTF as i32, "openCypher contains NUL"))?;

        let mut out_trace: *mut ffi::velr_explain_trace = std::ptr::null_mut();
        let mut err: *mut c_char = std::ptr::null_mut();

        let rc =
            unsafe { (a.velr_explain)(self.db.as_ptr(), cy.as_ptr(), &mut out_trace, &mut err) };
        rc_to_result(rc, err)?;
        ExplainTrace::from_raw(out_trace)
    }

    /// Explain a query with bound parameters without executing it.
    ///
    /// Use the same `params` as [`Velr::exec_with_params`] to inspect that query.
    ///
    /// # Errors
    ///
    /// Returns an [`Error`] for invalid query text or parameters, a planning error,
    /// or a loaded runtime that does not support parameterized explain.
    pub fn explain_with_params(&self, cypher: &str, params: QueryParams) -> Result<ExplainTrace> {
        let a = velr_api()?;
        let explain_with_params =
            require_runtime_symbol(a.velr_explain_with_params, "velr_explain_with_params")?;
        let cy = CString::new(cypher)
            .map_err(|_| Error::new(ffi::velr_code::VELR_EUTF as i32, "openCypher contains NUL"))?;
        let (raw_options, _raw_params) =
            raw_query_options(cypher, &QueryOptions::new().with_params(params))?;
        let mut out_trace: *mut ffi::velr_explain_trace = std::ptr::null_mut();
        let mut err: *mut c_char = std::ptr::null_mut();
        let rc = unsafe {
            explain_with_params(
                self.db.as_ptr(),
                cy.as_ptr(),
                raw_options.params,
                &mut out_trace,
                &mut err,
            )
        };
        rc_to_result(rc, err)?;
        ExplainTrace::from_raw(out_trace)
    }

    /// Build an EXPLAIN ANALYZE trace for `openCypher`.
    ///
    /// Planning may evaluate intermediate steps in a rollback scope. Graph
    /// changes do not persist. The trace has no actual row counts or execution
    /// timings.
    ///
    /// # Errors
    ///
    /// Returns an [`Error`] if:
    /// - `openCypher` contains an interior NUL (`\0`)
    /// - the runtime reports a planning/explain error
    pub fn explain_analyze(&self, cypher: &str) -> Result<ExplainTrace> {
        let a = velr_api()?;

        let cy = CString::new(cypher)
            .map_err(|_| Error::new(ffi::velr_code::VELR_EUTF as i32, "openCypher contains NUL"))?;

        let mut out_trace: *mut ffi::velr_explain_trace = std::ptr::null_mut();
        let mut err: *mut c_char = std::ptr::null_mut();

        let rc = unsafe {
            (a.velr_explain_analyze)(self.db.as_ptr(), cy.as_ptr(), &mut out_trace, &mut err)
        };
        rc_to_result(rc, err)?;
        ExplainTrace::from_raw(out_trace)
    }

    /// Begin a transaction.
    ///
    /// The returned transaction borrows the connection and rolls back on drop.
    /// Use [`VelrTx::commit`] to persist changes or [`VelrTx::rollback`] to undo them.
    /// Execute transaction work through that handle. For nested units of work,
    /// create savepoints rather than starting another transaction on the connection.
    ///
    /// # Errors
    ///
    /// Returns an [`Error`] if a transaction is already active or the runtime cannot
    /// begin one, for example because the database is busy.
    pub fn begin_tx(&self) -> Result<VelrTx<'_>> {
        let a = velr_api()?;

        let mut out_tx: *mut ffi::velr_tx = std::ptr::null_mut();
        let mut err: *mut c_char = std::ptr::null_mut();

        let rc = unsafe { (a.velr_tx_begin)(self.db.as_ptr(), &mut out_tx, &mut err) };
        rc_to_result(rc, err)?;

        let nn = NonNull::new(out_tx).ok_or_else(|| {
            Error::new(
                ffi::velr_code::VELR_EERR as i32,
                "velr_tx_begin returned null tx",
            )
        })?;

        Ok(VelrTx {
            tx: Some(nn),
            named_savepoints: RefCell::new(Vec::new()),
            _db: PhantomData,
            _nosend: PhantomData,
        })
    }

    /// Bind Arrow columns to a name used by `UNWIND BIND('name') AS row`.
    ///
    /// Available only when built with the `arrow-ipc` feature.
    ///
    /// Pass one array for each entry in `col_names`, in the same order. All arrays
    /// must have the same row count. This method takes ownership of `arrays`, so
    /// the caller does not need to keep their buffers alive after it returns.
    ///
    /// # Errors
    ///
    /// Returns an [`Error`] if there are no columns, array and name counts differ,
    /// `logical` contains a NUL byte, array lengths or types are unsupported, or
    /// the runtime rejects the binding.
    #[cfg(feature = "arrow-ipc")]
    pub fn bind_arrow(
        &self,
        logical: &str,
        col_names: Vec<String>,
        arrays: Vec<Box<dyn arrow2::array::Array>>,
    ) -> Result<()> {
        arrow_bind::bind_arrow_db(self.db.as_ptr(), logical, col_names, arrays)
    }

    /// Bind Arrow IPC file bytes (Feather v2) to a logical name.
    ///
    /// Available only when built with the `arrow-ipc` feature.
    ///
    /// The IPC byte slice is borrowed only for the duration of the call. Velr decodes the IPC file
    /// and owns the resulting Arrow arrays before this returns.
    /// Consume the bound rows with `UNWIND BIND('name') AS row`.
    ///
    /// # Errors
    ///
    /// Returns an [`Error`] if `logical` contains a NUL byte, `ipc_file` is empty
    /// or is not a supported Arrow IPC file, or the runtime rejects the binding.
    #[cfg(feature = "arrow-ipc")]
    pub fn bind_arrow_ipc(&self, logical: &str, ipc_file: &[u8]) -> Result<()> {
        arrow_bind::bind_arrow_ipc_db(self.db.as_ptr(), logical, ipc_file)
    }

    /// Bind chunked Arrow arrays per column to a logical name.
    ///
    /// Available only when built with the `arrow-ipc` feature.
    ///
    /// Supply one nonempty chunk vector for each entry in `col_names`. All columns
    /// must have the same total row count, but their chunk boundaries may differ.
    /// The arrays are consumed; their buffers need not be retained by the caller.
    /// Use `UNWIND BIND('name') AS row` to read the bound columns.
    ///
    /// # Errors
    ///
    /// Returns an [`Error`] if names and column counts differ, a column has no
    /// chunks, row counts or types are incompatible, `logical` contains a NUL byte,
    /// or the runtime rejects the binding.
    #[cfg(feature = "arrow-ipc")]
    pub fn bind_arrow_chunks(
        &self,
        logical: &str,
        col_names: Vec<String>,
        chunks_per_col: Vec<Vec<Box<dyn arrow2::array::Array>>>,
    ) -> Result<()> {
        arrow_bind::bind_arrow_chunks_db(self.db.as_ptr(), logical, col_names, chunks_per_col)
    }
}

impl Drop for Velr {
    /// Close the connection handle.
    fn drop(&mut self) {
        if let Ok(a) = velr_api() {
            unsafe { (a.velr_close)(self.db.as_ptr()) };
        }
    }
}

// -------------------------- ExecTables --------------------------

/// Streaming result of an execution that may yield multiple tables.
///
/// This is an *in-flight* type and is **`!Send` + `!Sync`** (thread-affine).
///
/// Use [`ExecTables::next_table`] to pull result tables sequentially. Dropping this value will
/// close the execution stream. It borrows the connection for its lifetime.
/// Fully process each table before requesting the next one. Query errors can be
/// reported while advancing tables or fetching rows, after the initial call succeeds.
pub struct ExecTables<'db> {
    stream: Option<NonNull<ffi::velr_stream>>,
    control: Option<Arc<NativeQueryControl>>,
    _db: PhantomData<&'db Velr>,
    _nosend: PhantomData<Rc<()>>, // !Send + !Sync
}

impl<'db> ExecTables<'db> {
    /// Fetch the next result table from the execution stream.
    ///
    /// Returns:
    /// - `Ok(Some(table))` when a new table is available
    /// - `Ok(None)` when the stream is exhausted (and the runtime stream is closed)
    ///
    /// Each table borrows the connection independently of this stream:
    ///
    /// ```compile_fail,E0505
    /// use velr::Velr;
    /// let db = Velr::open(None).unwrap();
    /// let mut stream = db.exec("RETURN 1 AS x").unwrap();
    /// let table = stream.next_table().unwrap().unwrap();
    /// drop(stream);
    /// drop(db);
    /// drop(table);
    /// ```
    ///
    /// # Errors
    ///
    /// Returns an [`Error`] if the runtime reports an error while advancing the stream.
    pub fn next_table(&mut self) -> Result<Option<TableResult<'db>>> {
        let a = velr_api()?;

        let Some(stream) = self.stream else {
            return Ok(None);
        };

        let mut out_table: *mut ffi::velr_table = std::ptr::null_mut();
        let mut has: i32 = 0;
        let mut err: *mut c_char = std::ptr::null_mut();

        let rc = unsafe {
            (a.velr_stream_next_table)(stream.as_ptr(), &mut out_table, &mut has, &mut err)
        };
        rc_to_result(rc, err)?;

        if has == 0 {
            unsafe { (a.velr_exec_close)(stream.as_ptr()) };
            self.stream = None;
            self.control = None;
            return Ok(None);
        }

        // SAFETY: the stream borrows its connection for 'db. Tables remain valid
        // after closing the stream, but must not outlive that connection.
        unsafe { TableResult::from_raw(out_table, self.control.clone()).map(Some) }
    }
}

impl Drop for ExecTables<'_> {
    /// Close the underlying execution stream if still open.
    fn drop(&mut self) {
        if let Some(st) = self.stream.take() {
            if let Ok(a) = velr_api() {
                unsafe { (a.velr_exec_close)(st.as_ptr()) };
            }
        }
    }
}

// -------------------------- TableResult --------------------------

/// A single result table produced by query execution.
///
/// This is an *in-flight* type and is **`!Send` + `!Sync`** (thread-affine).
///
/// A table exposes:
/// - column metadata (names and count)
/// - row iteration via [`TableResult::rows`], [`TableResult::for_each_row`], or [`TableResult::collect`]
///
/// Dropping the table closes its result handle. The table borrows its connection
/// for `'conn`, even after all rows have been read. Drop the table before closing
/// the connection or moving it to another thread. A table produced by a
/// transaction also borrows that transaction: drop its row cursor and the table
/// before committing, rolling back, or dropping the transaction.
/// Copy borrowed string/JSON cells when retaining values outside the row callback.
///
/// Reading all rows does not release the connection borrow:
///
/// ```compile_fail,E0505
/// use velr::Velr;
/// let db = Velr::open(None).unwrap();
/// let mut table = db.exec_one("RETURN 1 AS x").unwrap();
/// table.for_each_row(|_| Ok(())).unwrap();
/// drop(db);
/// drop(table);
/// ```
///
/// The connection also cannot move to another thread while its table is alive:
///
/// ```compile_fail,E0505
/// use velr::Velr;
/// let db = Velr::open(None).unwrap();
/// let table = db.exec_one("RETURN 1 AS x").unwrap();
/// std::thread::spawn(move || db.run("CREATE (:N)"));
/// drop(table);
/// ```
pub struct TableResult<'conn> {
    table: NonNull<ffi::velr_table>,
    _conn: PhantomData<&'conn Velr>,
    _control: Option<Arc<NativeQueryControl>>,
    col_names: Vec<String>,
    col_count: usize,
    _nosend: PhantomData<Rc<()>>, // !Send + !Sync
}

impl<'conn> TableResult<'conn> {
    /// Construct a [`TableResult`] from a raw runtime table pointer.
    ///
    /// # Safety
    ///
    /// A non-null `ptr` must be an exclusively owned runtime table whose connection
    /// and producing transaction remain alive and on this thread for `'conn`.
    /// Ownership transfers to this function, including when reading metadata fails.
    ///
    /// # Errors
    ///
    /// Returns an [`Error`] if `ptr` is null, if the runtime fails to retrieve column names,
    /// or if column name bytes are not valid UTF-8.
    unsafe fn from_raw(
        ptr: *mut ffi::velr_table,
        control: Option<Arc<NativeQueryControl>>,
    ) -> Result<Self> {
        let a = velr_api()?;

        let table = NonNull::new(ptr)
            .ok_or_else(|| Error::new(ffi::velr_code::VELR_EERR as i32, "null table"))?;

        let build = (|| -> Result<(Vec<String>, usize)> {
            let col_count = unsafe { (a.velr_table_column_count)(table.as_ptr()) };

            let mut names = Vec::with_capacity(col_count);
            for i in 0..col_count {
                let mut p: *const u8 = std::ptr::null();
                let mut len: usize = 0;

                let rc = unsafe { (a.velr_table_column_name)(table.as_ptr(), i, &mut p, &mut len) };

                if rc as i32 != ffi::velr_code::VELR_OK as i32 {
                    return Err(Error::new(
                        rc as i32,
                        format!("velr_table_column_name failed at idx={i}"),
                    ));
                }

                let bytes: &[u8] = if len == 0 {
                    &[]
                } else if p.is_null() {
                    return Err(Error::new(
                        ffi::velr_code::VELR_EERR as i32,
                        format!("column name at idx={i} is null with non-zero length"),
                    ));
                } else {
                    unsafe { std::slice::from_raw_parts(p, len) }
                };

                let s = std::str::from_utf8(bytes).map_err(|_| {
                    Error::new(
                        ffi::velr_code::VELR_EUTF as i32,
                        format!("column name at idx={i} is not valid UTF-8"),
                    )
                })?;
                names.push(s.to_string());
            }

            Ok((names, col_count))
        })();

        match build {
            Ok((col_names, col_count)) => Ok(Self {
                table,
                _conn: PhantomData,
                _control: control,
                col_names,
                col_count,
                _nosend: PhantomData,
            }),
            Err(e) => {
                unsafe { (a.velr_table_close)(table.as_ptr()) };
                Err(e)
            }
        }
    }

    /// Return the column names for this table.
    pub fn column_names(&self) -> &[String] {
        &self.col_names
    }

    /// Return the number of columns in this table.
    pub fn column_count(&self) -> usize {
        self.col_count
    }

    /// Open a row iterator for this table.
    ///
    /// This requires `&mut self`, so only one active row iterator may exist for a table at a time.
    /// Row iteration is callback-based via [`RowIter::next`], producing a borrowed slice of
    /// [`CellRef`] for each row.
    ///
    /// The cursor keeps the table borrowed until the cursor is dropped:
    ///
    /// ```compile_fail,E0505
    /// use velr::Velr;
    /// let db = Velr::open(None).unwrap();
    /// let mut table = db.exec_one("RETURN 1 AS x").unwrap();
    /// let rows = table.rows().unwrap();
    /// drop(table);
    /// drop(rows);
    /// ```
    ///
    /// # Errors
    ///
    /// Returns an [`Error`] if the runtime fails to open the row cursor.
    pub fn rows<'t>(&'t mut self) -> Result<RowIter<'t>> {
        let a = velr_api()?;

        let mut out_rows: *mut ffi::velr_rows = std::ptr::null_mut();
        let mut err: *mut c_char = std::ptr::null_mut();

        let rc = unsafe { (a.velr_table_rows_open)(self.table.as_ptr(), &mut out_rows, &mut err) };
        rc_to_result(rc, err)?;

        let nn = NonNull::new(out_rows).ok_or_else(|| {
            Error::new(ffi::velr_code::VELR_EERR as i32, "rows_open returned null")
        })?;

        Ok(RowIter {
            rows: Some(nn),
            buf: vec![
                ffi::velr_cell {
                    ty: ffi::velr_cell_type::VELR_NULL,
                    i64_: 0,
                    f64_: 0.0,
                    ptr: std::ptr::null(),
                    len: 0,
                };
                self.col_count
            ],
            cad_flags: Vec::new(),
            _table: PhantomData,
            _nosend: PhantomData,
        })
    }

    /// Visit each row in this table.
    ///
    /// The callback receives a slice of [`CellRef`] representing the row’s cells.
    /// The borrow is scoped to the callback invocation (and remains valid until the next row is fetched).
    /// Return an error from the callback to stop iteration immediately.
    ///
    /// # Errors
    ///
    /// Returns cursor-opening or row-fetch errors, or the callback's own error.
    pub fn for_each_row<F>(&mut self, mut on_row: F) -> Result<()>
    where
        F: for<'row> FnMut(&[CellRef<'row>]) -> Result<()>,
    {
        let mut it = self.rows()?;
        while it.next(|cells| on_row(cells))? {}
        Ok(())
    }

    /// Map each row to a value and collect into a vector.
    ///
    /// This is a convenience wrapper around [`TableResult::for_each_row`].
    /// Values returned by `map` must own any text or JSON copied from the row;
    /// borrowed cells cannot escape the callback. All mapped values are retained
    /// in memory, so use [`TableResult::for_each_row`] for large results.
    ///
    /// # Errors
    ///
    /// Returns cursor-opening or row-fetch errors, or the first error from `map`.
    pub fn collect<T, F>(&mut self, mut map: F) -> Result<Vec<T>>
    where
        F: for<'row> FnMut(&[CellRef<'row>]) -> Result<T>,
    {
        let mut out = Vec::new();
        self.for_each_row(|cells| {
            out.push(map(cells)?);
            Ok(())
        })?;
        Ok(out)
    }

    /// Encode this table as an Arrow IPC file in memory.
    ///
    /// Available only when built with the `arrow-ipc` feature.
    ///
    /// Returns the IPC file bytes produced by the runtime.
    /// The returned buffer is owned and can be written to a file or passed to an
    /// Arrow reader without retaining this table. Export may read the entire result
    /// and allocate memory proportional to its size.
    ///
    /// Column types are inferred from result values. Structured values such as Cypher
    /// lists, maps, nodes, relationships, and paths become JSON strings in Arrow UTF-8
    /// columns, not nested Arrow arrays. Numeric columns may be integer or floating-point;
    /// incompatible value kinds in one column are rendered as strings. Null values stay
    /// null, and empty/all-null columns are UTF-8 string columns. Inspect the exported schema before assuming an
    /// application dtype; see the [Arrow guide](crate::guide#arrow-ipc).
    ///
    /// # Errors
    ///
    /// Returns an [`Error`] if row reading, Arrow conversion, or IPC encoding fails.
    #[cfg(feature = "arrow-ipc")]
    pub fn to_arrow_ipc_file(&mut self) -> Result<Vec<u8>> {
        let a = velr_api()?;

        let mut ptr: *mut u8 = std::ptr::null_mut();
        let mut len: usize = 0;
        let mut err: *mut c_char = std::ptr::null_mut();

        let rc = unsafe {
            (a.velr_table_ipc_file_malloc)(self.table.as_ptr(), &mut ptr, &mut len, &mut err)
        };
        rc_to_result(rc, err)?;
        take_owned_bytes(a, ptr, len, "velr_table_ipc_file_malloc")
    }
}

impl Drop for TableResult<'_> {
    /// Close the table handle.
    fn drop(&mut self) {
        if let Ok(a) = velr_api() {
            unsafe { (a.velr_table_close)(self.table.as_ptr()) };
        }
    }
}

// -------------------------- RowIter --------------------------

/// A query result cell that preserves native CAD value types.
#[derive(Debug)]
pub enum CadCell<'a> {
    /// A CAD geometry value returned as an individual query column.
    Geometry(CadGeometryValue),
    /// A three-dimensional affine transform returned as an individual query column.
    AffineTransform3(AffineTransform3Value),
    /// An ordinary borrowed result cell. Nested CAD values in JSON remain JSON.
    Ordinary(CellRef<'a>),
}

/// Iterator over rows of a table.
///
/// This is an *in-flight* type and is **`!Send` + `!Sync`** (thread-affine).
///
/// Rows are produced via [`RowIter::next`], which invokes a callback with a borrowed slice of
/// [`CellRef`].
pub struct RowIter<'t> {
    rows: Option<NonNull<ffi::velr_rows>>,
    buf: Vec<ffi::velr_cell>,
    cad_flags: Vec<u8>,
    _table: PhantomData<&'t mut ()>,
    _nosend: PhantomData<Rc<()>>, // !Send + !Sync
}

impl<'t> RowIter<'t> {
    /// Advance to the next row and invoke `on_row`.
    ///
    /// Returns:
    /// - `Ok(true)` if a row was produced and `on_row` was called
    /// - `Ok(false)` if the iterator is exhausted
    ///
    /// ## Lifetimes
    ///
    /// For `CellRef::Text` and `CellRef::Json`, the returned byte slices remain valid until the next
    /// call to [`RowIter::next`] on the same iterator (or until the iterator is dropped).
    /// Safe Rust confines those borrows to the callback. Copy the bytes to keep
    /// them; return `Err` from the callback to stop processing.
    ///
    /// # Errors
    ///
    /// Returns an [`Error`] if the runtime reports an error while advancing, or
    /// returns the callback's error unchanged.
    pub fn next<F>(&mut self, on_row: F) -> Result<bool>
    where
        F: for<'row> FnOnce(&[CellRef<'row>]) -> Result<()>,
    {
        let Some(written) = self.fetch_next(false)? else {
            return Ok(false);
        };
        let cells = self.buf[..written]
            .iter()
            .map(decode_result_cell)
            .collect::<Result<Vec<_>>>()?;
        on_row(&cells)?;
        Ok(true)
    }

    /// Advance the cursor and read CAD geometry and transforms as native Rust values.
    ///
    /// Returns `Ok(true)` when a row was sent to `on_row` and `Ok(false)` at the end
    /// of the cursor. Ordinary cells borrow their data for the callback. The method
    /// preserves CAD values returned as separate columns. JSON maps and node
    /// snapshots use their standard JSON representation.
    ///
    /// # Errors
    ///
    /// Returns an error if the runtime lacks CAD support, the query or decoding fails,
    /// or the callback returns an error. An unsupported runtime leaves the cursor
    /// positioned for a call to [`Self::next`]. See [`Velr::supports_cad_values`].
    pub fn next_with_cad<F>(&mut self, on_row: F) -> Result<bool>
    where
        F: for<'row> FnOnce(&[CadCell<'row>]) -> Result<()>,
    {
        let Some(written) = self.fetch_next(true)? else {
            return Ok(false);
        };
        let cells = self.buf[..written]
            .iter()
            .zip(&self.cad_flags)
            .map(|(cell, is_cad)| {
                if *is_cad == 0 {
                    return decode_result_cell(cell).map(CadCell::Ordinary);
                }
                let bytes = result_cell_bytes(cell, "CAD property")?;
                match decode_property_value(StorageValueRef::Blob(bytes)) {
                    Ok(PropertyValue::CadGeometry(value)) => Ok(CadCell::Geometry(*value)),
                    Ok(PropertyValue::AffineTransform3(value)) => Ok(CadCell::AffineTransform3(*value)),
                    Ok(_) => Err(Error::new(
                        ffi::velr_code::VELR_EERR as i32,
                        "runtime marked a non-CAD property as CAD",
                    )),
                    Err(error) => Err(Error::with_source(
                        ffi::velr_code::VELR_EERR as i32,
                        format!("decode CAD result: {error}"),
                        error,
                    )),
                }
            })
            .collect::<Result<Vec<_>>>()?;
        on_row(&cells)?;
        Ok(true)
    }

    fn fetch_next(&mut self, with_cad: bool) -> Result<Option<usize>> {
        let a = velr_api()?;
        let Some(rows) = self.rows else {
            return Ok(None);
        };
        let mut written = 0;
        let mut err = std::ptr::null_mut();
        let rc = if with_cad {
            let fetch_cad = a.velr_rows_next_with_cad.ok_or_else(|| {
                Error::new(
                    ffi::velr_code::VELR_ESTATE as i32,
                    "Velr runtime does not support native CAD result values",
                )
            })?;
            self.cad_flags.resize(self.buf.len(), 0);
            unsafe {
                fetch_cad(
                    rows.as_ptr(),
                    self.buf.as_mut_ptr(),
                    self.buf.len(),
                    self.cad_flags.as_mut_ptr(),
                    &mut written,
                    &mut err,
                )
            }
        } else {
            unsafe {
                (a.velr_rows_next)(
                    rows.as_ptr(),
                    self.buf.as_mut_ptr(),
                    self.buf.len(),
                    &mut written,
                    &mut err,
                )
            }
        };
        if rc == 0 {
            free_unexpected_err(err);
            unsafe { (a.velr_rows_close)(rows.as_ptr()) };
            self.rows = None;
            return Ok(None);
        }
        if rc < 0 {
            return Err(unsafe { take_runtime_error(rc, err) });
        }
        free_unexpected_err(err);
        if written > self.buf.len() {
            return Err(Error::new(
                ffi::velr_code::VELR_EERR as i32,
                format!("runtime reported {written} cells, buffer holds {}", self.buf.len()),
            ));
        }
        Ok(Some(written))
    }
}

fn decode_result_cell(cell: &ffi::velr_cell) -> Result<CellRef<'_>> {
    Ok(match cell.ty {
        ffi::velr_cell_type::VELR_NULL => CellRef::Null,
        ffi::velr_cell_type::VELR_BOOL => CellRef::Bool(cell.i64_ != 0),
        ffi::velr_cell_type::VELR_INT64 => CellRef::Integer(cell.i64_),
        ffi::velr_cell_type::VELR_DOUBLE => CellRef::Float(cell.f64_),
        ffi::velr_cell_type::VELR_TEXT => CellRef::Text(result_cell_bytes(cell, "VELR_TEXT")?),
        ffi::velr_cell_type::VELR_JSON => CellRef::Json(result_cell_bytes(cell, "VELR_JSON")?),
    })
}

fn result_cell_bytes<'a>(cell: &'a ffi::velr_cell, kind: &str) -> Result<&'a [u8]> {
    if cell.len == 0 {
        return Ok(&[]);
    }
    if cell.ptr.is_null() {
        return Err(Error::new(
            ffi::velr_code::VELR_EERR as i32,
            format!("{kind} cell had null pointer with non-zero length"),
        ));
    }
    // The FFI cursor owns this byte buffer until the next fetch or cursor close.
    Ok(unsafe { std::slice::from_raw_parts(cell.ptr, cell.len) })
}

impl Drop for RowIter<'_> {
    fn drop(&mut self) {
        if let Some(r) = self.rows.take() {
            if let Ok(a) = velr_api() {
                unsafe { (a.velr_rows_close)(r.as_ptr()) };
            }
        }
    }
}

#[derive(Debug)]
struct NamedSavepoint {
    name: String,
    sp: NonNull<ffi::velr_sp>,
}
// -------------------------- Transactions --------------------------
//

/// A transaction handle (thread-affine).
///
/// Finalization:
/// - [`VelrTx::commit`] consumes `self` and commits.
/// - [`VelrTx::rollback`] consumes `self` and rolls back.
///
/// ## Drop behavior
///
/// If a transaction is dropped without an explicit commit/rollback, the runtime rolls it back.
/// The handle borrows its [`Velr`] connection and is neither `Send` nor `Sync`.
/// Drop result streams, tables, row cursors, and scoped savepoints before
/// committing or rolling back.
/// Use this handle's query methods for work belonging to the transaction.
pub struct VelrTx<'db> {
    tx: Option<NonNull<ffi::velr_tx>>,
    named_savepoints: RefCell<Vec<NamedSavepoint>>,
    _db: PhantomData<&'db Velr>,
    _nosend: PhantomData<Rc<()>>, // !Send + !Sync
}

impl<'db> VelrTx<'db> {
    fn ptr(&self) -> Result<NonNull<ffi::velr_tx>> {
        self.tx
            .ok_or_else(|| Error::new(ffi::velr_code::VELR_ESTATE as i32, "tx already consumed"))
    }

    fn find_named_index(&self, name: &str) -> Option<usize> {
        self.named_savepoints
            .borrow()
            .iter()
            .position(|sp| sp.name == name)
    }

    /// Execute `openCypher` within this transaction and return a stream of result tables.
    ///
    /// See [`Velr::exec`] for general streaming semantics.
    /// The returned stream borrows this transaction until it is dropped.
    ///
    /// # Errors
    ///
    /// Returns an [`Error`] if the transaction is inactive, query text contains a
    /// NUL byte, or parsing, planning, or execution fails. Later errors can occur
    /// while advancing tables or reading rows.
    pub fn exec<'tx>(&'tx self, cypher: &str) -> Result<ExecTablesTx<'tx>> {
        let a = velr_api()?;

        let tx = self.ptr()?;
        let cy = CString::new(cypher)
            .map_err(|_| Error::new(ffi::velr_code::VELR_EUTF as i32, "openCypher contains NUL"))?;

        let mut out_stream: *mut ffi::velr_stream_tx = std::ptr::null_mut();
        let mut err: *mut c_char = std::ptr::null_mut();

        let rc =
            unsafe { (a.velr_tx_exec_start)(tx.as_ptr(), cy.as_ptr(), &mut out_stream, &mut err) };
        rc_to_result(rc, err)?;

        let nn = NonNull::new(out_stream).ok_or_else(|| {
            Error::new(
                ffi::velr_code::VELR_EERR as i32,
                "tx_exec_start returned null stream",
            )
        })?;

        Ok(ExecTablesTx {
            stream: Some(nn),
            control: None,
            _tx: PhantomData,
            _nosend: PhantomData,
        })
    }

    /// Execute `openCypher` within this transaction with [`QueryOptions`].
    ///
    /// Transactional semantics match [`VelrTx::exec`]. [`QueryOptions::max_result_rows`] caps
    /// emitted rows per result table. Existing Cypher `LIMIT` clauses still apply.
    /// The timeout and cancellation token apply to opening and reading the result stream.
    ///
    /// # Errors
    ///
    /// Returns an [`Error`] if:
    /// - the transaction is no longer active
    /// - `openCypher` contains an interior NUL (`\0`)
    /// - the runtime reports an execution, planning, or parsing error
    /// - the query is canceled or expires while starting execution
    pub fn exec_with_options<'tx>(
        &'tx self,
        cypher: &str,
        options: QueryOptions,
    ) -> Result<ExecTablesTx<'tx>> {
        let a = velr_api()?;
        let control = NativeQueryControl::prepare(a, &options)?;

        let tx = self.ptr()?;
        let cy = CString::new(cypher)
            .map_err(|_| Error::new(ffi::velr_code::VELR_EUTF as i32, "openCypher contains NUL"))?;
        let (raw_options, _raw_params) = raw_query_options(cypher, &options)?;

        let mut out_stream: *mut ffi::velr_stream_tx = std::ptr::null_mut();
        let mut err: *mut c_char = std::ptr::null_mut();

        let rc = unsafe {
            if let Some(control) = &control {
                (require_control_api(a.velr_tx_exec_start_with_control)?)(
                    tx.as_ptr(),
                    cy.as_ptr(),
                    &raw_options,
                    control.as_ptr(),
                    &mut out_stream,
                    &mut err,
                )
            } else {
                (a.velr_tx_exec_start_with_options)(
                    tx.as_ptr(),
                    cy.as_ptr(),
                    &raw_options,
                    &mut out_stream,
                    &mut err,
                )
            }
        };
        rc_to_result(rc, err)?;

        let nn = NonNull::new(out_stream).ok_or_else(|| {
            Error::new(
                ffi::velr_code::VELR_EERR as i32,
                "tx_exec_start_with_options returned null stream",
            )
        })?;

        Ok(ExecTablesTx {
            stream: Some(nn),
            control,
            _tx: PhantomData,
            _nosend: PhantomData,
        })
    }

    /// Execute a query expected to produce exactly one table within this transaction.
    ///
    /// Returns an error for zero or multiple result tables. If you expect multiple
    /// tables, use [`VelrTx::exec`].
    ///
    /// The table borrows this transaction. Drop it before committing, even when
    /// all rows have been read:
    ///
    /// ```compile_fail,E0505
    /// use velr::Velr;
    /// let db = Velr::open(None).unwrap();
    /// let tx = db.begin_tx().unwrap();
    /// let mut table = tx.exec_one("RETURN 1 AS x").unwrap();
    /// table.for_each_row(|_| Ok(())).unwrap();
    /// tx.commit().unwrap();
    /// drop(table);
    /// ```
    ///
    /// # Errors
    ///
    /// Returns the same errors as [`VelrTx::exec`], and an [`Error`] if the query
    /// does not produce exactly one table.
    pub fn exec_one(&self, cypher: &str) -> Result<TableResult<'_>> {
        let mut st = self.exec(cypher)?;
        let first = match st.next_table()? {
            Some(t) => t,
            None => {
                return Err(Error::new(
                    ffi::velr_code::VELR_EERR as i32,
                    "query produced no result tables",
                ))
            }
        };
        if st.next_table()?.is_some() {
            return Err(Error::new(
                ffi::velr_code::VELR_EERR as i32,
                "query produced multiple tables; use exec()",
            ));
        }
        Ok(first)
    }

    /// Execute a query with options and require exactly one result table.
    ///
    /// This is the options-aware form of [`VelrTx::exec_one`]. It succeeds only if executing the
    /// provided openCypher text produces exactly one result table. Use
    /// [`QueryOptions::max_result_rows`] with `0` to inspect column metadata without emitting rows.
    /// The timeout and cancellation token apply to execution and subsequent row reads.
    ///
    /// The table borrows this transaction until the table is dropped:
    ///
    /// ```compile_fail,E0505
    /// use velr::{QueryOptions, Velr};
    /// let db = Velr::open(None).unwrap();
    /// let tx = db.begin_tx().unwrap();
    /// let table = tx.exec_one_with_options("RETURN 1 AS x", QueryOptions::new()).unwrap();
    /// tx.rollback().unwrap();
    /// drop(table);
    /// ```
    ///
    /// # Errors
    ///
    /// Returns an [`Error`] if:
    /// - the transaction is no longer active
    /// - `openCypher` contains an interior NUL (`\0`)
    /// - the loaded runtime does not support these query options
    /// - the runtime reports an execution, planning, or parsing error
    /// - the execution yields zero or multiple result tables
    /// - the query is canceled or expires
    pub fn exec_one_with_options(
        &self,
        cypher: &str,
        options: QueryOptions,
    ) -> Result<TableResult<'_>> {
        let mut st = self.exec_with_options(cypher, options)?;
        let first = match st.next_table()? {
            Some(t) => t,
            None => {
                return Err(Error::new(
                    ffi::velr_code::VELR_EERR as i32,
                    "query produced no result tables",
                ))
            }
        };
        if st.next_table()?.is_some() {
            return Err(Error::new(
                ffi::velr_code::VELR_EERR as i32,
                "query produced multiple tables; use exec()",
            ));
        }
        Ok(first)
    }

    /// Execute a query within this transaction and discard all results.
    ///
    /// The query's writes remain pending until [`VelrTx::commit`].
    ///
    /// # Errors
    ///
    /// Returns an [`Error`] if the transaction is inactive, query text contains a
    /// NUL byte, or parsing, planning, or execution fails.
    pub fn run(&self, cypher: &str) -> Result<()> {
        let a = velr_api()?;
        let tx = self.ptr()?;
        let cy = CString::new(cypher)
            .map_err(|_| Error::new(ffi::velr_code::VELR_EUTF as i32, "openCypher contains NUL"))?;
        let mut err: *mut c_char = std::ptr::null_mut();
        let rc = unsafe { (a.velr_tx_run)(tx.as_ptr(), cy.as_ptr(), &mut err) };
        rc_to_result(rc, err)
    }

    /// Execute a query with options inside this transaction and discard results.
    ///
    /// Result row limits still allow write queries to apply their side effects.
    /// Use [`QueryOptions::with_timeout`] and [`QueryOptions::with_cancellation`]
    /// to stop execution.
    ///
    /// # Errors
    ///
    /// Returns an [`Error`] if execution fails, is canceled, or exceeds its deadline.
    pub fn run_with_options(&self, cypher: &str, options: QueryOptions) -> Result<()> {
        let a = velr_api()?;
        let control = NativeQueryControl::prepare(a, &options)?;
        let tx = self.ptr()?;
        let cy = CString::new(cypher)
            .map_err(|_| Error::new(ffi::velr_code::VELR_EUTF as i32, "openCypher contains NUL"))?;
        let (raw_options, _raw_params) = raw_query_options(cypher, &options)?;
        let mut err: *mut c_char = std::ptr::null_mut();
        let rc = unsafe {
            if let Some(control) = &control {
                (require_control_api(a.velr_tx_run_with_control)?)(
                    tx.as_ptr(),
                    cy.as_ptr(),
                    &raw_options,
                    control.as_ptr(),
                    &mut err,
                )
            } else {
                (a.velr_tx_run_with_options)(tx.as_ptr(), cy.as_ptr(), &raw_options, &mut err)
            }
        };
        rc_to_result(rc, err)
    }

    /// Execute `openCypher` with bound parameters inside this transaction.
    ///
    /// This is a convenience wrapper around [`VelrTx::exec_with_options`] for the common case
    /// where only parameters are needed.
    ///
    /// # Errors
    ///
    /// Returns the same errors as [`VelrTx::exec_with_options`], including invalid
    /// or missing parameters. Later errors can occur while reading results.
    pub fn exec_with_params<'tx>(
        &'tx self,
        cypher: &str,
        params: QueryParams,
    ) -> Result<ExecTablesTx<'tx>> {
        self.exec_with_options(cypher, QueryOptions::new().with_params(params))
    }

    /// Execute `openCypher` with bound parameters inside this transaction and require one table.
    ///
    /// This is a convenience wrapper around [`VelrTx::exec_one_with_options`] for the common case
    /// where only parameters are needed.
    ///
    /// The returned table keeps the transaction borrowed:
    ///
    /// ```compile_fail,E0505
    /// use velr::{QueryParams, Velr};
    /// let db = Velr::open(None).unwrap();
    /// let tx = db.begin_tx().unwrap();
    /// let table = tx.exec_one_with_params("RETURN 1 AS x", QueryParams::new()).unwrap();
    /// drop(tx);
    /// drop(table);
    /// ```
    ///
    /// # Errors
    ///
    /// Returns the same errors as [`VelrTx::exec_one_with_options`], including invalid
    /// or missing parameters and zero or multiple result tables.
    pub fn exec_one_with_params(
        &self,
        cypher: &str,
        params: QueryParams,
    ) -> Result<TableResult<'_>> {
        self.exec_one_with_options(cypher, QueryOptions::new().with_params(params))
    }

    /// Execute `openCypher` with bound parameters inside this transaction and discard results.
    ///
    /// This is a convenience wrapper around [`VelrTx::run_with_options`] for the common case where
    /// only parameters are needed.
    ///
    /// # Errors
    ///
    /// Returns the same errors as [`VelrTx::run_with_options`], including invalid
    /// or missing parameters.
    pub fn run_with_params(&self, cypher: &str, params: QueryParams) -> Result<()> {
        self.run_with_options(cypher, QueryOptions::new().with_params(params))
    }

    /// Build an EXPLAIN trace for `openCypher`.
    ///
    /// # Errors
    ///
    /// Returns an [`Error`] if:
    /// - `openCypher` contains an interior NUL (`\0`)
    /// - the runtime reports a planning/explain error
    pub fn explain(&self, cypher: &str) -> Result<ExplainTrace> {
        let a = velr_api()?;
        let tx = self.ptr()?;

        let cy = CString::new(cypher)
            .map_err(|_| Error::new(ffi::velr_code::VELR_EUTF as i32, "openCypher contains NUL"))?;

        let mut out_trace: *mut ffi::velr_explain_trace = std::ptr::null_mut();
        let mut err: *mut c_char = std::ptr::null_mut();

        let rc = unsafe { (a.velr_tx_explain)(tx.as_ptr(), cy.as_ptr(), &mut out_trace, &mut err) };
        rc_to_result(rc, err)?;
        ExplainTrace::from_raw(out_trace)
    }

    /// Build an EXPLAIN ANALYZE trace for `openCypher`.
    ///
    /// Planning may evaluate intermediate steps in a rollback scope. Graph
    /// changes do not persist, even if this transaction commits. The trace has
    /// no actual row counts or execution timings.
    ///
    /// # Errors
    ///
    /// Returns an [`Error`] if:
    /// - `openCypher` contains an interior NUL (`\0`)
    /// - the runtime reports a planning/explain error
    pub fn explain_analyze(&self, cypher: &str) -> Result<ExplainTrace> {
        let a = velr_api()?;
        let tx = self.ptr()?;

        let cy = CString::new(cypher)
            .map_err(|_| Error::new(ffi::velr_code::VELR_EUTF as i32, "openCypher contains NUL"))?;

        let mut out_trace: *mut ffi::velr_explain_trace = std::ptr::null_mut();
        let mut err: *mut c_char = std::ptr::null_mut();

        let rc = unsafe {
            (a.velr_tx_explain_analyze)(tx.as_ptr(), cy.as_ptr(), &mut out_trace, &mut err)
        };
        rc_to_result(rc, err)?;
        ExplainTrace::from_raw(out_trace)
    }

    /// Commit this transaction.
    ///
    /// Any still-active named savepoints are released from newest to oldest before the outer
    /// transaction is committed, preserving all writes that have not been rolled back.
    ///
    /// Consumes the transaction handle. After this call, the transaction is finalized and cannot be
    /// used again.
    ///
    /// # Errors
    ///
    /// Returns an [`Error`] if savepoint release or commit fails. The transaction
    /// is consumed even on error; it cannot be retried through this handle.
    pub fn commit(mut self) -> Result<()> {
        let a = velr_api()?;

        // The runtime treats an open savepoint as an uncommitted nested scope during transaction
        // finalization. Release transaction-owned named savepoints in stack order so every
        // surviving write is included in the outer commit.
        while let Some(entry) = self.named_savepoints.get_mut().pop() {
            let mut err: *mut c_char = std::ptr::null_mut();
            let rc = unsafe { (a.velr_sp_release)(entry.sp.as_ptr(), &mut err) };
            rc_to_result(rc, err)?;
        }

        let tx = self
            .tx
            .take()
            .ok_or_else(|| Error::new(ffi::velr_code::VELR_ESTATE as i32, "tx already consumed"))?;

        let mut err: *mut c_char = std::ptr::null_mut();
        let rc = unsafe { (a.velr_tx_commit)(tx.as_ptr(), &mut err) };
        rc_to_result(rc, err)
    }

    /// Roll back this transaction.
    ///
    /// Consumes the transaction handle. After this call, the transaction is finalized and cannot be
    /// used again.
    ///
    /// # Errors
    ///
    /// Returns an [`Error`] if rollback fails. The transaction is consumed even on
    /// error; it cannot be retried through this handle.
    pub fn rollback(mut self) -> Result<()> {
        let a = velr_api()?;

        // After rollback the runtime transaction owns final cleanup of any outstanding named savepoints.
        self.named_savepoints.get_mut().clear();

        let tx = self
            .tx
            .take()
            .ok_or_else(|| Error::new(ffi::velr_code::VELR_ESTATE as i32, "tx already consumed"))?;

        let mut err: *mut c_char = std::ptr::null_mut();
        let rc = unsafe { (a.velr_tx_rollback)(tx.as_ptr(), &mut err) };
        rc_to_result(rc, err)
    }

    fn create_named_savepoint_raw(&self, name: &str) -> Result<NonNull<ffi::velr_sp>> {
        let a = velr_api()?;
        let tx = self.ptr()?;

        let cname = CString::new(name).map_err(|_| {
            Error::new(
                ffi::velr_code::VELR_EUTF as i32,
                "savepoint name contains NUL",
            )
        })?;

        let mut out_sp: *mut ffi::velr_sp = std::ptr::null_mut();
        let mut err: *mut c_char = std::ptr::null_mut();

        let rc = unsafe {
            (a.velr_tx_savepoint_named)(tx.as_ptr(), cname.as_ptr(), &mut out_sp, &mut err)
        };
        rc_to_result(rc, err)?;

        NonNull::new(out_sp).ok_or_else(|| {
            Error::new(
                ffi::velr_code::VELR_EERR as i32,
                "savepoint_named returned null",
            )
        })
    }

    /// Create an unnamed scoped savepoint inside this transaction.
    ///
    /// The returned handle is RAII-managed:
    /// - call [`VelrSavepoint::release`] to keep the work since the savepoint
    /// - call [`VelrSavepoint::rollback`] to undo back to the savepoint
    /// - dropping the handle rolls back to the savepoint and releases it
    ///
    /// The guard borrows the transaction. Nest guards in lexical scopes and finish
    /// the innermost savepoint first.
    ///
    /// # Errors
    ///
    /// Returns an [`Error`] if the transaction is inactive or a savepoint cannot be created.
    pub fn savepoint<'tx>(&'tx self) -> Result<VelrSavepoint<'tx>> {
        let a = velr_api()?;

        let tx = self.ptr()?;
        let mut out_sp: *mut ffi::velr_sp = std::ptr::null_mut();
        let mut err: *mut c_char = std::ptr::null_mut();

        let rc = unsafe { (a.velr_tx_savepoint)(tx.as_ptr(), &mut out_sp, &mut err) };
        rc_to_result(rc, err)?;

        let nn = NonNull::new(out_sp).ok_or_else(|| {
            Error::new(ffi::velr_code::VELR_EERR as i32, "savepoint returned null")
        })?;

        Ok(VelrSavepoint {
            sp: Some(nn),
            _tx: PhantomData,
            _nosend: PhantomData,
        })
    }

    /// Create a detached named savepoint inside this transaction.
    ///
    /// Unlike [`VelrTx::savepoint`], this does not return a guard. The named savepoint remains
    /// active in the transaction until:
    /// - rollback to an older savepoint discards it
    /// - [`VelrTx::release_savepoint`] explicitly releases it
    /// - the transaction is committed, rolled back, or dropped
    ///
    /// Active names must be unique within the transaction.
    /// [`VelrTx::rollback_to`] keeps its target active for reuse. Name matching is exact.
    ///
    /// # Errors
    ///
    /// Returns an [`Error`] for a duplicate active name, a NUL byte in `name`,
    /// an inactive transaction, or a runtime savepoint error.
    pub fn savepoint_named(&self, name: &str) -> Result<()> {
        if self.find_named_index(name).is_some() {
            return Err(Error::new(
                ffi::velr_code::VELR_ESTATE as i32,
                format!("named savepoint {name:?} already exists"),
            ));
        }

        let sp = self.create_named_savepoint_raw(name)?;

        self.named_savepoints.borrow_mut().push(NamedSavepoint {
            name: name.to_string(),
            sp,
        });

        Ok(())
    }

    /// Roll back to a previously-created named savepoint.
    ///
    /// Behavior:
    /// - all newer named savepoints are discarded
    /// - the target named savepoint remains active after rollback
    ///
    /// # Errors
    ///
    /// Returns an [`Error`] if `name` does not identify an active named savepoint,
    /// or rollback or restoring the target savepoint fails.
    pub fn rollback_to(&self, name: &str) -> Result<()> {
        let idx = self.find_named_index(name).ok_or_else(|| {
            Error::new(
                ffi::velr_code::VELR_ESTATE as i32,
                format!("no such active named savepoint {name:?}"),
            )
        })?;

        let target_name = {
            let named = self.named_savepoints.borrow();
            named[idx].name.clone()
        };

        let target_sp = {
            let named = self.named_savepoints.borrow();
            named[idx].sp
        };

        // Roll back using the savepoint handle itself. This consumes the runtime savepoint
        // and invalidates any newer savepoints as part of the rollback.
        let a = velr_api()?;
        let mut err: *mut c_char = std::ptr::null_mut();
        let rc = unsafe { (a.velr_sp_rollback)(target_sp.as_ptr(), &mut err) };
        rc_to_result(rc, err)?;

        // After a successful rollback:
        // - savepoints before idx are still valid
        // - the target savepoint handle is consumed
        // - newer savepoints are invalid
        {
            let mut named = self.named_savepoints.borrow_mut();
            named.truncate(idx);
        }

        // Recreate the target savepoint so it remains active after rollback.
        // This matches the external API semantics we want.
        let recreated = self.create_named_savepoint_raw(&target_name)?;
        self.named_savepoints.borrow_mut().push(NamedSavepoint {
            name: target_name,
            sp: recreated,
        });

        Ok(())
    }

    /// Release the most recently-created active named savepoint.
    ///
    /// The supplied `name` must match the newest active named savepoint. Releasing
    /// keeps its changes within the outer transaction; it does not commit them.
    ///
    /// # Errors
    ///
    /// Returns an [`Error`] if no named savepoint is active, `name` is not the
    /// newest active name, or release fails.
    pub fn release_savepoint(&self, name: &str) -> Result<()> {
        let a = velr_api()?;

        let mut named = self.named_savepoints.borrow_mut();
        let last_idx = named.len().checked_sub(1).ok_or_else(|| {
            Error::new(
                ffi::velr_code::VELR_ESTATE as i32,
                "no active named savepoints",
            )
        })?;

        if named[last_idx].name != name {
            return Err(Error::new(
                ffi::velr_code::VELR_ESTATE as i32,
                format!(
                    "release_savepoint({name:?}) requires {name:?} to be the most recent active named savepoint"
                ),
            ));
        }

        let entry = named.pop().unwrap();

        let mut err: *mut c_char = std::ptr::null_mut();
        let rc = unsafe { (a.velr_sp_release)(entry.sp.as_ptr(), &mut err) };
        rc_to_result(rc, err)
    }

    /// Bind Arrow columns to a name within this transaction.
    ///
    /// Available only when built with the `arrow-ipc` feature.
    ///
    /// Like [`Velr::bind_arrow`], this consumes the arrays; no caller-owned buffers
    /// need to remain alive. Read rows through `UNWIND BIND('name') AS row`.
    /// Supply one array per column name, with equal row counts.
    ///
    /// # Errors
    ///
    /// Returns an [`Error`] for an inactive transaction, invalid name or array
    /// layout, unsupported Arrow data, or a runtime binding failure.
    #[cfg(feature = "arrow-ipc")]
    pub fn bind_arrow(
        &self,
        logical: &str,
        col_names: Vec<String>,
        arrays: Vec<Box<dyn arrow2::array::Array>>,
    ) -> Result<()> {
        let tx = self.ptr()?;
        arrow_bind::bind_arrow_tx(tx.as_ptr(), logical, col_names, arrays)
    }

    /// Bind Arrow IPC file bytes (Feather v2) to a logical name inside this transaction.
    ///
    /// Available only when built with the `arrow-ipc` feature.
    ///
    /// The IPC byte slice is borrowed only for the duration of the call. Velr decodes the IPC file
    /// and owns the resulting Arrow arrays before this returns.
    ///
    /// # Errors
    ///
    /// Returns an [`Error`] for an inactive transaction, a NUL byte in `logical`,
    /// empty or invalid IPC file bytes, or a runtime binding failure.
    #[cfg(feature = "arrow-ipc")]
    pub fn bind_arrow_ipc(&self, logical: &str, ipc_file: &[u8]) -> Result<()> {
        let tx = self.ptr()?;
        arrow_bind::bind_arrow_ipc_tx(tx.as_ptr(), logical, ipc_file)
    }

    /// Bind chunked Arrow arrays per column to a logical name.
    ///
    /// Available only when built with the `arrow-ipc` feature.
    ///
    /// Like [`Velr::bind_arrow_chunks`], this consumes the arrays. Supply one nonempty
    /// chunk vector per column name, with equal total row counts across columns.
    ///
    /// # Errors
    ///
    /// Returns an [`Error`] for an inactive transaction, a NUL byte in `logical`,
    /// invalid or unsupported column layouts, or a runtime binding failure.
    #[cfg(feature = "arrow-ipc")]
    pub fn bind_arrow_chunks(
        &self,
        logical: &str,
        col_names: Vec<String>,
        chunks_per_col: Vec<Vec<Box<dyn arrow2::array::Array>>>,
    ) -> Result<()> {
        let tx = self.ptr()?;
        arrow_bind::bind_arrow_chunks_tx(tx.as_ptr(), logical, col_names, chunks_per_col)
    }
}

impl Drop for VelrTx<'_> {
    /// Close the transaction handle if still open.
    fn drop(&mut self) {
        // Do not attempt to individually close named savepoints here; the transaction finalization
        // owns that cleanup.
        self.named_savepoints.get_mut().clear();

        if let Some(tx) = self.tx.take() {
            if let Ok(a) = velr_api() {
                unsafe { (a.velr_tx_close)(tx.as_ptr()) };
            }
        }
    }
}

// -------------------------- ExecTablesTx --------------------------
//

/// Streaming result of an execution within a transaction.
///
/// This is an *in-flight* type and is **`!Send` + `!Sync`** (thread-affine).
/// It borrows the transaction. Fully process each result table before requesting
/// the next one, and drop the stream and its tables before finalizing the
/// transaction. Dropping the stream closes it; it does not commit the transaction.
pub struct ExecTablesTx<'tx> {
    stream: Option<NonNull<ffi::velr_stream_tx>>,
    control: Option<Arc<NativeQueryControl>>,
    _tx: PhantomData<&'tx VelrTx<'tx>>,
    _nosend: PhantomData<Rc<()>>, // !Send + !Sync
}

impl<'tx> ExecTablesTx<'tx> {
    /// Fetch the next result table from the transaction execution stream.
    ///
    /// Returns `Ok(None)` when exhausted (and closes the underlying stream).
    ///
    /// Each table borrows the transaction independently of the stream:
    ///
    /// ```compile_fail,E0505
    /// use velr::Velr;
    /// let db = Velr::open(None).unwrap();
    /// let tx = db.begin_tx().unwrap();
    /// let mut stream = tx.exec("RETURN 1 AS x").unwrap();
    /// let table = stream.next_table().unwrap().unwrap();
    /// drop(stream);
    /// drop(tx);
    /// drop(table);
    /// ```
    ///
    /// # Errors
    ///
    /// Returns an [`Error`] if execution fails while advancing to the next table.
    pub fn next_table(&mut self) -> Result<Option<TableResult<'tx>>> {
        let a = velr_api()?;

        let Some(stream) = self.stream else {
            return Ok(None);
        };

        let mut out_table: *mut ffi::velr_table = std::ptr::null_mut();
        let mut has: i32 = 0;
        let mut err: *mut c_char = std::ptr::null_mut();

        let rc = unsafe {
            (a.velr_stream_tx_next_table)(stream.as_ptr(), &mut out_table, &mut has, &mut err)
        };
        rc_to_result(rc, err)?;

        if has == 0 {
            unsafe { (a.velr_exec_tx_close)(stream.as_ptr()) };
            self.stream = None;
            self.control = None;
            return Ok(None);
        }

        // SAFETY: the stream borrows its transaction for 'tx, keeping both it
        // and the connection alive on this thread for the table's lifetime.
        unsafe { TableResult::from_raw(out_table, self.control.clone()).map(Some) }
    }
}

impl Drop for ExecTablesTx<'_> {
    /// Close the underlying transaction execution stream if still open.
    fn drop(&mut self) {
        if let Some(st) = self.stream.take() {
            if let Ok(a) = velr_api() {
                unsafe { (a.velr_exec_tx_close)(st.as_ptr()) };
            }
        }
    }
}
// -------------------------- Savepoints --------------------------
//

/// A scoped savepoint handle within a transaction (thread-affine).
///
/// This is the RAII/scoped savepoint API:
/// - [`VelrTx::savepoint`] creates one
/// - [`VelrSavepoint::release`] keeps the work since the savepoint
/// - [`VelrSavepoint::rollback`] undoes back to the savepoint
///
/// ## Drop behavior
///
/// If dropped without explicit release/rollback, the runtime rolls back to the savepoint and
/// releases it.
#[must_use = "savepoint guards are RAII; bind the returned value to a variable or explicitly call release()/rollback()"]
pub struct VelrSavepoint<'tx> {
    sp: Option<NonNull<ffi::velr_sp>>,
    _tx: PhantomData<&'tx VelrTx<'tx>>,
    _nosend: PhantomData<Rc<()>>, // !Send + !Sync
}

impl VelrSavepoint<'_> {
    /// Release this savepoint.
    ///
    /// Consumes the savepoint handle. After this call, the savepoint is finalized and cannot be used
    /// again.
    ///
    /// Releasing keeps changes pending in the transaction; commit the transaction
    /// to persist them.
    ///
    /// # Errors
    ///
    /// Returns an [`Error`] if release fails. The guard is consumed even on error.
    pub fn release(mut self) -> Result<()> {
        let a = velr_api()?;

        let sp = self.sp.take().ok_or_else(|| {
            Error::new(
                ffi::velr_code::VELR_ESTATE as i32,
                "savepoint already consumed",
            )
        })?;

        let mut err: *mut c_char = std::ptr::null_mut();
        let rc = unsafe { (a.velr_sp_release)(sp.as_ptr(), &mut err) };
        rc_to_result(rc, err)
    }

    /// Roll back to this savepoint and release it.
    ///
    /// Consumes the savepoint handle. After this call, the savepoint is finalized and cannot be used
    /// again.
    ///
    /// The outer transaction remains active after a successful rollback.
    ///
    /// # Errors
    ///
    /// Returns an [`Error`] if rollback fails. The guard is consumed even on error.
    pub fn rollback(mut self) -> Result<()> {
        let a = velr_api()?;

        let sp = self.sp.take().ok_or_else(|| {
            Error::new(
                ffi::velr_code::VELR_ESTATE as i32,
                "savepoint already consumed",
            )
        })?;

        let mut err: *mut c_char = std::ptr::null_mut();
        let rc = unsafe { (a.velr_sp_rollback)(sp.as_ptr(), &mut err) };
        rc_to_result(rc, err)
    }
}

impl Drop for VelrSavepoint<'_> {
    /// Close the savepoint handle if still open.
    fn drop(&mut self) {
        if let Some(sp) = self.sp.take() {
            if let Ok(a) = velr_api() {
                unsafe { (a.velr_sp_close)(sp.as_ptr()) };
            }
        }
    }
}

// -------------------------- Arrow binding helpers --------------------------
/// Arrow binding support.
///
/// This module is only compiled with the `arrow-ipc` feature enabled.
///
/// It exports Arrow arrays/schemas using `arrow2`’s Arrow C Data Interface helpers and passes
/// them to the Velr runtime ABI. The code uses `ManuallyDrop` to avoid dropping the exported
/// `ArrowArray` values after the call; this matches an ownership-transfer pattern typical of
/// the Arrow C Data Interface (the runtime is expected to manage release thereafter).

/// Arrow binding support.
///
/// This module is only compiled with the `arrow-ipc` feature enabled.
///
/// It exports Arrow arrays/schemas using `arrow2`’s Arrow C Data Interface helpers and passes
/// them to the Velr runtime ABI. The code uses `ManuallyDrop` to avoid dropping the exported
/// `ArrowArray` values after the call; this matches an ownership-transfer pattern typical of
/// the Arrow C Data Interface (the runtime is expected to manage release thereafter).
#[cfg(feature = "arrow-ipc")]
mod arrow_bind {
    use super::*;
    use std::mem::ManuallyDrop;

    use arrow2::{
        array::Array,
        datatypes::Field,
        ffi::{export_array_to_c, export_field_to_c, ArrowArray, ArrowSchema},
    };

    fn cstring(s: &str, what: &str) -> Result<CString> {
        CString::new(s).map_err(|_| {
            Error::new(
                ffi::velr_code::VELR_EUTF as i32,
                format!("{what} contains NUL"),
            )
        })
    }

    pub fn bind_arrow_db(
        db: *mut ffi::velr_db,
        logical: &str,
        col_names: Vec<String>,
        arrays: Vec<Box<dyn Array>>,
    ) -> Result<()> {
        let a = super::velr_api()?;
        bind_arrow_common(
            |logical_ptr, schemas_pp, arrays_pp, names_ptr, n, err| unsafe {
                (a.velr_bind_arrow)(db, logical_ptr, schemas_pp, arrays_pp, names_ptr, n, err)
            },
            logical,
            col_names,
            arrays,
        )
    }

    pub fn bind_arrow_tx(
        tx: *mut ffi::velr_tx,
        logical: &str,
        col_names: Vec<String>,
        arrays: Vec<Box<dyn Array>>,
    ) -> Result<()> {
        let a = super::velr_api()?;
        bind_arrow_common(
            |logical_ptr, schemas_pp, arrays_pp, names_ptr, n, err| unsafe {
                (a.velr_tx_bind_arrow)(tx, logical_ptr, schemas_pp, arrays_pp, names_ptr, n, err)
            },
            logical,
            col_names,
            arrays,
        )
    }

    pub fn bind_arrow_ipc_db(db: *mut ffi::velr_db, logical: &str, ipc_file: &[u8]) -> Result<()> {
        let a = super::velr_api()?;
        bind_arrow_ipc_common(
            |logical_ptr, ipc_ptr, ipc_len, err| unsafe {
                (a.velr_bind_arrow_ipc)(db, logical_ptr, ipc_ptr, ipc_len, err)
            },
            logical,
            ipc_file,
        )
    }

    pub fn bind_arrow_ipc_tx(tx: *mut ffi::velr_tx, logical: &str, ipc_file: &[u8]) -> Result<()> {
        let a = super::velr_api()?;
        bind_arrow_ipc_common(
            |logical_ptr, ipc_ptr, ipc_len, err| unsafe {
                (a.velr_tx_bind_arrow_ipc)(tx, logical_ptr, ipc_ptr, ipc_len, err)
            },
            logical,
            ipc_file,
        )
    }

    fn bind_arrow_ipc_common(
        f: impl FnOnce(*const c_char, *const u8, usize, *mut *mut c_char) -> ffi::velr_code,
        logical: &str,
        ipc_file: &[u8],
    ) -> Result<()> {
        if ipc_file.is_empty() {
            return Err(Error::new(
                ffi::velr_code::VELR_EARG as i32,
                "bind_arrow_ipc: empty IPC buffer",
            ));
        }

        let logical_c = cstring(logical, "logical")?;
        let mut err: *mut c_char = std::ptr::null_mut();
        let rc = f(
            logical_c.as_ptr(),
            ipc_file.as_ptr(),
            ipc_file.len(),
            &mut err,
        );
        super::rc_to_result(rc, err)
    }

    fn bind_arrow_common(
        f: impl FnOnce(
            *const c_char,
            *const *const ArrowSchema,
            *const *const ArrowArray,
            *const ffi::velr_strview,
            usize,
            *mut *mut c_char,
        ) -> ffi::velr_code,
        logical: &str,
        col_names: Vec<String>,
        arrays: Vec<Box<dyn Array>>,
    ) -> Result<()> {
        if col_names.is_empty() {
            return Err(Error::new(
                ffi::velr_code::VELR_EARG as i32,
                "bind_arrow: no columns",
            ));
        }
        if arrays.len() != col_names.len() {
            return Err(Error::new(
                ffi::velr_code::VELR_EARG as i32,
                format!(
                    "bind_arrow: arrays len {} != col_names len {}",
                    arrays.len(),
                    col_names.len()
                ),
            ));
        }

        let logical_c = cstring(logical, "logical")?;

        let mut schemas: Vec<ArrowSchema> = Vec::with_capacity(col_names.len());
        let mut array_cs: Vec<ManuallyDrop<ArrowArray>> = Vec::with_capacity(col_names.len());
        let mut schema_ptrs: Vec<*const ArrowSchema> = Vec::with_capacity(col_names.len());
        let mut array_ptrs: Vec<*const ArrowArray> = Vec::with_capacity(col_names.len());
        let mut name_views: Vec<ffi::velr_strview> = Vec::with_capacity(col_names.len());

        for (name, arr) in col_names.iter().zip(arrays.into_iter()) {
            let field = Field::new(name.clone(), arr.data_type().clone(), true);
            let schema = export_field_to_c(&field);
            schemas.push(schema);

            let a = ManuallyDrop::new(export_array_to_c(arr));
            array_cs.push(a);
        }

        for i in 0..col_names.len() {
            schema_ptrs.push(&schemas[i] as *const ArrowSchema);
            array_ptrs.push((&*array_cs[i]) as *const ArrowArray);

            let b = col_names[i].as_bytes();
            name_views.push(ffi::velr_strview {
                ptr: b.as_ptr(),
                len: b.len(),
            });
        }

        let mut err: *mut c_char = std::ptr::null_mut();
        let rc = f(
            logical_c.as_ptr(),
            schema_ptrs.as_ptr(),
            array_ptrs.as_ptr(),
            name_views.as_ptr(),
            col_names.len(),
            &mut err,
        );
        super::rc_to_result(rc, err)
    }

    pub fn bind_arrow_chunks_db(
        db: *mut ffi::velr_db,
        logical: &str,
        col_names: Vec<String>,
        chunks_per_col: Vec<Vec<Box<dyn Array>>>,
    ) -> Result<()> {
        let a = super::velr_api()?;
        bind_chunks_common(
            |logical_ptr, cols_ptr, names_ptr, n, err| unsafe {
                (a.velr_bind_arrow_chunks)(db, logical_ptr, cols_ptr, names_ptr, n, err)
            },
            logical,
            col_names,
            chunks_per_col,
        )
    }

    pub fn bind_arrow_chunks_tx(
        tx: *mut ffi::velr_tx,
        logical: &str,
        col_names: Vec<String>,
        chunks_per_col: Vec<Vec<Box<dyn Array>>>,
    ) -> Result<()> {
        let a = super::velr_api()?;
        bind_chunks_common(
            |logical_ptr, cols_ptr, names_ptr, n, err| unsafe {
                (a.velr_tx_bind_arrow_chunks)(tx, logical_ptr, cols_ptr, names_ptr, n, err)
            },
            logical,
            col_names,
            chunks_per_col,
        )
    }

    fn bind_chunks_common(
        f: impl FnOnce(
            *const c_char,
            *const ffi::velr_arrow_chunks,
            *const ffi::velr_strview,
            usize,
            *mut *mut c_char,
        ) -> ffi::velr_code,
        logical: &str,
        col_names: Vec<String>,
        chunks_per_col: Vec<Vec<Box<dyn Array>>>,
    ) -> Result<()> {
        if col_names.is_empty() {
            return Err(Error::new(
                ffi::velr_code::VELR_EARG as i32,
                "bind_arrow_chunks: no columns",
            ));
        }
        if chunks_per_col.len() != col_names.len() {
            return Err(Error::new(
                ffi::velr_code::VELR_EARG as i32,
                format!(
                    "bind_arrow_chunks: chunks_per_col {} != col_names {}",
                    chunks_per_col.len(),
                    col_names.len()
                ),
            ));
        }

        let logical_c = cstring(logical, "logical")?;

        let mut all_schema_storage: Vec<Vec<ArrowSchema>> = Vec::with_capacity(col_names.len());
        let mut all_array_storage: Vec<Vec<ManuallyDrop<ArrowArray>>> =
            Vec::with_capacity(col_names.len());
        let mut all_schema_ptrs: Vec<Vec<*const ArrowSchema>> = Vec::with_capacity(col_names.len());
        let mut all_array_ptrs: Vec<Vec<*const ArrowArray>> = Vec::with_capacity(col_names.len());

        for (ci, chunks) in chunks_per_col.into_iter().enumerate() {
            if chunks.is_empty() {
                return Err(Error::new(
                    ffi::velr_code::VELR_EARG as i32,
                    format!("bind_arrow_chunks: col {ci} has 0 chunks"),
                ));
            }

            let mut schemas: Vec<ArrowSchema> = Vec::with_capacity(chunks.len());
            let mut arrays: Vec<ManuallyDrop<ArrowArray>> = Vec::with_capacity(chunks.len());

            for arr in chunks.into_iter() {
                let field = Field::new(col_names[ci].clone(), arr.data_type().clone(), true);
                schemas.push(export_field_to_c(&field));
                arrays.push(ManuallyDrop::new(export_array_to_c(arr)));
            }

            let mut sp: Vec<*const ArrowSchema> = Vec::with_capacity(schemas.len());
            let mut ap: Vec<*const ArrowArray> = Vec::with_capacity(arrays.len());
            for i in 0..schemas.len() {
                sp.push(&schemas[i] as *const ArrowSchema);
                ap.push((&*arrays[i]) as *const ArrowArray);
            }

            all_schema_storage.push(schemas);
            all_array_storage.push(arrays);
            all_schema_ptrs.push(sp);
            all_array_ptrs.push(ap);
        }

        let mut cols_desc: Vec<ffi::velr_arrow_chunks> = Vec::with_capacity(col_names.len());
        for i in 0..col_names.len() {
            cols_desc.push(ffi::velr_arrow_chunks {
                schemas: all_schema_ptrs[i].as_ptr(),
                arrays: all_array_ptrs[i].as_ptr(),
                chunk_count: all_schema_ptrs[i].len(),
            });
        }

        let mut name_views: Vec<ffi::velr_strview> = Vec::with_capacity(col_names.len());
        for name in &col_names {
            let b = name.as_bytes();
            name_views.push(ffi::velr_strview {
                ptr: b.as_ptr(),
                len: b.len(),
            });
        }

        let mut err: *mut c_char = std::ptr::null_mut();
        let rc = f(
            logical_c.as_ptr(),
            cols_desc.as_ptr(),
            name_views.as_ptr(),
            col_names.len(),
            &mut err,
        );
        super::rc_to_result(rc, err)
    }
}
