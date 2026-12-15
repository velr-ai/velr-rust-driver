# Rust driver guide

Detailed usage examples complement the [API reference](https://docs.rs/velr/0.2.71/velr/),
the [getting-started guide](https://docs.rs/velr/0.2.71/velr/getting_started/index.html), and the [query language reference](https://docs.rs/velr/0.2.71/velr/query_language/index.html).

## Graph Data Science

Install `velr-gds` alongside the same release version of `velr`. Use the
connection builder to enable it, then project and analyze a graph with Cypher.
Cargo selects a prebuilt native extension for the target platform.

```rust,ignore
use velr::Velr;
use velr_gds::Gds;

fn main() -> velr::Result<()> {
    let db = Velr::builder()
        .with_extension(Gds::new())
        .open(None)?;
    db.run("CREATE (:Person)-[:KNOWS]->(:Person), (:Person)")?;
    db.run("CALL gds.graph.project('people', 'Person', 'KNOWS')")?;

    {
        let mut table = db.exec_one(
            "CALL gds.wcc.stream('people') YIELD nodeId, componentId
             RETURN nodeId, componentId",
        )?;
        table.for_each_row(|row| {
            println!("{row:?}");
            Ok(())
        })?;
    }

    db.run("CALL gds.graph.drop('people')")?;
    Ok(())
}
```

Pass `Some("graph.db")` to open a file-backed database. The GDS catalog
belongs to the opened connection. Keep the connection open to reuse a named
projection. The projection stays in memory until you drop it or close the connection.
Use `CALL gds.list()` to discover available procedures.

The default GDS budget is 512 MiB per connection. It covers managed
projection and algorithm allocations. Set a positive byte limit with
`Gds::new().with_memory_limit_bytes(bytes)`. An operation that exceeds
the budget returns an error.

Find projection options, algorithm arguments, and result columns in the
[GDS Cypher guide](https://docs.rs/velr-gds/latest/velr_gds/guide/index.html).

## Query parameter binding

Use `params!`, `QueryParams`, or `QueryOptions::with_param` to bind openCypher parameters
out of band. Query text uses `$name`; API parameter names omit the leading `$`.
Values are passed as Cypher values, not interpolated into query text, so a Rust
`String` is always a Cypher string value.

```rust,no_run
use velr::{QueryOptions, Velr};

fn main() -> velr::Result<()> {
    let db = Velr::open(None)?;

    db.run_with_params(
        "CREATE (:Person {name: $name, age: $age})",
        velr::params! {
            name: "Alice",
            age: 42_i64,
        }?,
    )?;

    let mut table = db.exec_one_with_options(
        "MATCH (p:Person) WHERE p.age >= $min_age RETURN p.name AS name ORDER BY name",
        QueryOptions::max_result_rows(20).with_param("min_age", 18_i64)?,
    )?;

    println!("{:?}", table.column_names());
    table.for_each_row(|row| {
        println!("{row:?}");
        Ok(())
    })?;
    Ok(())
}
```

Supported parameter values are `null`, booleans, signed 64-bit integers, finite
floats, strings, lists, and maps. Lists and maps can be supplied as
`QueryValue::List` / `QueryValue::Map`, Rust `Vec`s, `BTreeMap<String, _>`,
`HashMap<String, _>`, or `serde_json::Value`.

`Option::None` and `()` represent Cypher `null`. Integer values must fit in a
signed 64-bit integer, and floating-point values must be finite. Invalid nested
values are rejected too. A parameter name must be nonempty and omit `$`;
inserting an existing name replaces its value.

Use string-literal keys in `params!` for parameter names that are not Rust
identifiers, such as `$1`: `velr::params! { name: "Alice", "1" => 42_i64 }?`.

## Streaming multiple result tables

Use `exec()` to read result tables from multiple statements:

```rust
use velr::Velr;

fn main() -> velr::Result<()> {
    let db = Velr::open(None)?;
    let mut stream = db.exec(
        "MATCH (m:Movie {title:'The Matrix'}) RETURN m.title AS title;
         MATCH (m:Movie {title:'Inception'})  RETURN m.released AS year"
    )?;

    while let Some(mut table) = stream.next_table()? {
        println!("{:?}", table.column_names());
        table.for_each_row(|row| {
            println!("{row:?}");
            Ok(())
        })?;
    }
    Ok(())
}
```

## Bounded result previews

Use `QueryOptions::max_result_rows` when a host needs projected column names and
a small row sample with the same parameterized query. This example requires an
existing, current-format `mygraph.db`; open/populate it with a writable connection
before opening it read-only:

```rust,no_run
use velr::{QueryOptions, Velr};

fn main() -> velr::Result<()> {
    let db = Velr::open_readonly("mygraph.db")?;
    let mut table = db.exec_one_with_options(
        "MATCH (n) RETURN labels(n) AS labels, n.name AS name ORDER BY name",
        QueryOptions::max_result_rows(20),
    )?;

    let columns = table.column_names().to_vec();
    let sample = table.collect(|row| {
        Ok(row.iter().map(|cell| format!("{cell:?}")).collect::<Vec<_>>())
    })?;

    println!("{columns:?}");
    println!("{sample:?}");
    Ok(())
}
```

`max_result_rows = 0` preserves the returned column metadata and opens row
cursors at EOF. The cap applies independently to each result table produced by
`exec_with_options`. It does not limit query execution time or prevent writes. Existing Cypher `LIMIT` clauses
apply, so a query with `LIMIT 3` and `max_result_rows = 5` emits at most three
rows, while `LIMIT 10` with `max_result_rows = 5` emits at most five rows.

## Query cancellation and timeouts

Set a time budget with `QueryOptions::with_timeout`. It starts when you execute
the query and continues through table and row fetching. A zero duration expires
immediately. Pass these options to `run_with_options`, `exec_with_options`, or
`exec_one_with_options` on the connection or a transaction.

For user-initiated cancellation, attach a `CancellationToken` with
`QueryOptions::with_cancellation`. Keep a clone for the code that handles the
stop request and call `cancel()` there, including from another thread. Create a
fresh token for independent queries because every clone of a canceled token
stays canceled.

```rust
use std::time::Duration;
use velr::{CancellationToken, ErrorKind, QueryOptions, Velr};

fn main() -> velr::Result<()> {
    let db = Velr::open(None)?;
    let stop = CancellationToken::new();
    // Give stop.clone() to the code that calls cancel() on a stop request.
    let options = QueryOptions::new()
        .with_timeout(Duration::from_secs(2))
        .with_cancellation(stop);

    let result = db
        .exec_one_with_options("UNWIND [1, 2, 3] AS n RETURN n", options)
        .and_then(|mut table| {
            table.for_each_row(|row| {
                println!("{row:?}");
                Ok(())
            })
        });

    if let Err(error) = result {
        match error.kind() {
            ErrorKind::Cancelled => println!("Query canceled"),
            ErrorKind::DeadlineExceeded => println!("Query deadline expired"),
            _ => return Err(error),
        }
    }
    Ok(())
}
```

Check errors from execution and from any subsequent fetch. See the API
reference for [`QueryOptions`](https://docs.rs/velr/0.2.71/velr/struct.QueryOptions.html)
and [`CancellationToken`](https://docs.rs/velr/0.2.71/velr/struct.CancellationToken.html).

## Results, lifetimes, and threads

`CellRef` represents `Null`, `Bool`, `Integer`, `Float`, borrowed `Text` bytes,
or borrowed `Json` bytes for structured values such as lists, maps, and graph
entities. Text and JSON are valid only inside the row callback; copy or parse
them there to retain values. `collect` retains every mapped value in memory;
use `for_each_row` for results that should be processed incrementally.

Stored numeric property lists can contain `NaN` and infinities. `CellRef::Json`
represents those members as JSON `null`. To read their original float values,
project an element such as `n.values[0]` or project each element with `UNWIND`.
The resulting cells are `CellRef::Float`. Ordinary Rust query parameters require
finite floats. Bind a string such as `"NaN"`, `"Infinity"`, or `"-Infinity"` and
call `toFloat($value)` in Cypher to supply these values through a parameter.

```rust,no_run
use velr::{CellRef, Velr};

fn main() -> velr::Result<()> {
    let db = Velr::open(None)?;
    let mut table = db.exec_one("RETURN 'Alice' AS name")?;
    let names: Vec<String> = table.collect(|row| match row[0] {
        CellRef::Text(bytes) => Ok(String::from_utf8_lossy(bytes).into_owned()),
        _ => Ok(String::new()),
    })?;
    println!("{names:?}");
    Ok(())
}
```

Process each result table before requesting the next one. Streams, tables,
cursors, transactions, savepoints, and explain traces release their resources
when dropped. Dropping an active transaction rolls back its writes.

A `TableResult<'_>` borrows its connection or producing transaction until the
table is dropped, even after all rows have been read. Drop the table before
closing the connection or moving it to another thread. Drop transaction streams,
tables, and row cursors before committing, rolling back, or dropping their
transaction; Rust enforces these lifetime restrictions. If code consumes a
table and then commits in the same scope, add `drop(table)` before `tx.commit()`
or put table processing in a nested scope.

When returning a table from a helper, name the borrowed connection or transaction
lifetime in the return type:

```rust,no_run
use velr::{TableResult, Velr};

fn person_names<'conn>(db: &'conn Velr) -> velr::Result<TableResult<'conn>> {
    db.exec_one("MATCH (p:Person) RETURN p.name AS name")
}
```

Structs that store tables also need a lifetime parameter for their
`TableResult<'conn>` fields. To retain results independently of the connection,
collect owned application values instead.

`Velr` is `Send` but not `Sync`: an idle connection can be moved to another
thread, and separate threads can use separate connections. Result handles and
transaction handles are neither `Send` nor `Sync`; keep them on their creating
thread. An `Arc<Velr>` does not permit concurrent use of one connection.

Most operations return `velr::Result<T>`. `Error` contains a numeric `code` and a
human-readable `message`. The numeric code describes the API failure, such as
an invalid argument or execution failure. Cypher diagnostics in `message`
identify the error category and its compile-time or runtime phase, with an
explanation of the problem and guidance for correcting it. Source-aware
diagnostics show the query excerpt, location, and affected expression. Where
several expressions could explain an error, labels mark possible locations.

Use `error.kind()` to distinguish query, constraint, busy, read-only, migration,
handle-state, cancellation, and deadline failures without parsing the diagnostic.
`error.is_query_error()` groups Cypher syntax, semantic, type, parameter,
procedure, entity, constraint, arithmetic, and other classified query failures.
Cancellation, deadlines, database, handle-state, I/O, and application errors
return false. A query error from an older runtime can remain unclassified.
`error.diagnostic()` returns optional category, detail, phase, explanation, hint,
source position, and SQLite error-code information supplied by the runtime.
The numeric `error.code` and rendered `error.message` retain their existing
meaning. Older runtime libraries can omit structured metadata; unknown failures
remain `ErrorKind::Other`.

`error.is_retryable()` identifies a condition that may clear on a later attempt.
It does not establish that replaying a write or transaction is safe. Recover the
transaction as required before retrying. Source positions use one-based lines
and display columns in the original submitted query, matching the rendered diagnostic.

Match `error.detail()` against the non-exhaustive `ErrorDetail` enum when a
specific reason needs handling. Detail identifiers do not establish the broad
error category, so check `kind()` alongside the detail:

```rust
use velr::{ErrorDetail, ErrorKind, Velr};

fn main() -> velr::Result<()> {
    let db = Velr::open(None)?;
    db.run("CREATE (:Person {name: 'Alice'})-[:KNOWS]->(:Person {name: 'Bob'})")?;

    match db.run("MATCH (p:Person {name: 'Alice'}) DELETE p") {
        Err(error) if matches!(
            (error.kind(), error.detail()),
            (ErrorKind::Constraint, Some(ErrorDetail::DeleteConnectedNode))
        ) => println!("Remove the person's relationships before deleting them."),
        Err(error) => return Err(error),
        Ok(()) => {}
    }
    Ok(())
}
```

`ErrorDiagnostic::detail_kind()` exposes the same typed mapping on a diagnostic.
An absent identifier returns `None`; an unrecognized identifier returns
`Some(ErrorDetail::Other)`. The original identifier remains in
`error.diagnostic().and_then(|diagnostic| diagnostic.detail.as_deref())`.
Keep a fallback arm when matching so newer runtime identifiers remain supported.

Use `Error::application(source)` to return application failures from row
callbacks without choosing a native status. It accepts concrete or boxed errors,
`String`, and `&str`; the source's display text becomes the error message, and
`std::error::Error::source()` retains the original error. For example, convert a
fallible row mapper with `map_err(Error::application)`:

```rust
use velr::{CellRef, Error, Velr};

fn main() -> velr::Result<()> {
    let db = Velr::open(None)?;
    let mut table = db.exec_one("UNWIND ['21', '34'] AS text RETURN text ORDER BY text")?;
    let numbers = table.collect(|row| {
        let CellRef::Text(bytes) = row[0] else {
            return Err(Error::application("expected a text value"));
        };
        let text = std::str::from_utf8(bytes).map_err(Error::application)?;
        text.parse::<u32>().map_err(Error::application)
    })?;
    assert_eq!(numbers, vec![21, 34]);
    Ok(())
}
```

An application error has `ErrorKind::Other`, no runtime diagnostic or typed
detail, and is not retryable. `is_query_error()` returns false. Callback errors
are returned unchanged, including their source. `Error::new(code, message)` and
`Error::with_source(code, message, source)` remain available when an explicit
operation status is required. `Error` is non-exhaustive, so replace error struct
literals with these constructors.

| Cypher error category | Meaning |
|---|---|
| `SyntaxError` | Invalid syntax or a statically invalid query. |
| `TypeError` | A value has an incompatible type. |
| `ArgumentError` | An argument is outside the operation's supported domain. |
| `ParameterMissing` | A query parameter was not supplied. |
| `ProcedureNotFound` | A `CALL` names a procedure unavailable on this connection. |
| `ProcedureError` | In the openCypher profile, a `CALL` names an unavailable procedure. |
| `ArithmeticError` | Arithmetic is undefined or overflows. |
| `EntityNotFound` | A query accesses a deleted graph entity. |
| `ConstraintVerificationFailed` | A write violates a graph constraint. |
| `SemanticError` | A query violates a graph semantic rule. |

Parameter construction returns `QueryParamError`, which converts to `Error`
through `?`. A query that references an unbound parameter returns `Error` with
a `ParameterMissing` diagnostic. Query execution can fail when starting a query,
advancing result tables, or fetching rows, so
propagate errors at each stage. Returning an error from a row callback stops
iteration and returns that error to the caller.

A runtime error can be reported before a result table is returned. The phase
describes the Cypher error independently of which driver call reports it.

## Transactions and savepoints

On a read-write connection, an explicit transaction reserves the writer slot
when it starts. For a read-only snapshot of an existing file while another
connection writes, open the reader with `Velr::open_readonly(path)` and call
`begin_tx()` on it.

Velr supports transactions together with two kinds of savepoints:

* **Scoped savepoints** via `savepoint()`, which return a guard
* **Named savepoints** via `savepoint_named(name)`, which remain active in the transaction until released or the transaction ends

Calling `rollback_to(name)` rolls back to the named savepoint, discards any newer named savepoints, and keeps the target savepoint active.
`commit()` releases any still-active named savepoints from newest to oldest so
that all surviving transaction changes are committed.

### Scoped savepoint

```rust,no_run
use velr::Velr;

fn main() -> velr::Result<()> {
    let db = Velr::open(None)?;

    let tx = db.begin_tx()?;
    tx.run("CREATE (:Temp {k:'outer'})")?;

    {
        let sp = tx.savepoint()?;
        tx.run("CREATE (:Temp {k:'inner'})")?;
        sp.rollback()?; // rollback to the scoped savepoint
    }

    tx.commit()?;
    Ok(())
}
```

### Named savepoints

```rust,no_run
use velr::Velr;

fn main() -> velr::Result<()> {
    let db = Velr::open(None)?;

    let tx = db.begin_tx()?;

    tx.savepoint_named("before_write1")?;
    tx.run("CREATE (:Temp {k:'a'})")?;

    tx.savepoint_named("before_write2")?;
    tx.run("CREATE (:Temp {k:'b'})")?;

    tx.rollback_to("before_write1")?;
    tx.run("CREATE (:Temp {k:'c'})")?;

    tx.release_savepoint("before_write1")?;
    tx.commit()?;
    Ok(())
}
```

`release_savepoint(name)` requires the name of the most recent active named
savepoint. Names must be unique among active savepoints. Releasing a savepoint
keeps its changes pending in the outer transaction; commit the transaction to
persist them. Drop or finalize scoped savepoints before finalizing the transaction.

Dropping an active transaction without `commit()` will roll it back automatically.

## Constraints

Run constraint declarations through the same query API as data writes. Choose
a writable connection using the current database schema. Creating a rule
validates existing data in its scope. If validation fails, correct the data
and retry the declaration. Rules persist in file-backed databases after reopen.

For schema rules defined in a YAML or JSON ontology, the `velr-ontology` crate
can validate the model, compare its rules with the current schema, and apply a
reviewed plan through your `Velr` connection. See the
[Rust ontology workflow](https://docs.rs/velr-ontology/latest/velr_ontology/guide/index.html#rust).

| Rule | What Velr checks on a node label or relationship type |
| --- | --- |
| Existence, `IS NOT NULL` | The property is present. Setting a property to `null` removes it. |
| Type, `IS TYPED` or `IS ::` | A present property has the declared native type. Use a separate existence rule with this syntax when the property is required. |
| Uniqueness, `IS UNIQUE` | Every complete value or tuple is unique. A missing property in the tuple excludes the entity from this check. |
| Key, `IS KEY` | Every property in the tuple is present and the complete tuple is unique. A single property can form a key. |

Use parenthesized property lists for composite uniqueness and keys, such as
`REQUIRE (d.site, d.serial) IS KEY`. The short form `REQUIRE model :: STRING
NOT NULL` declares one required type rule. Velr creates an index owned by each
uniqueness or key constraint. Inspect it with `SHOW INDEXES YIELD name,
owningConstraint`. Remove an independent constraint with `DROP CONSTRAINT
name IF EXISTS`. Dropping it also removes its owned index. Use `SHOW
CONSTRAINTS YIELD name, type, labelsOrTypes, properties, ownedIndex` to inspect
the active rules. The [constraint syntax reference](https://docs.rs/velr/0.2.71/velr/query_language/index.html#constraints)
covers filters, aliasing, optional names, and graph type commands.

### Required values in a data transaction

This example creates the schema first, then writes a reading and supplies its
required property before committing. `exec_one` can read constraint metadata
just like a graph query.

```rust
use velr::{CellRef, Velr};

fn main() -> velr::Result<()> {
    let db = Velr::open(None)?;
    db.run("CREATE CONSTRAINT reading_id FOR (r:Reading) REQUIRE r.id IS KEY")?;
    db.run("CREATE CONSTRAINT reading_value FOR (r:Reading) REQUIRE r.value IS NOT NULL")?;
    db.run("CREATE CONSTRAINT reading_value_type FOR (r:Reading) REQUIRE r.value IS :: FLOAT")?;

    let tx = db.begin_tx()?;
    tx.run("CREATE (:Reading {id: 1})")?;
    tx.run_with_params(
        "MATCH (r:Reading {id: 1}) SET r.value = $value",
        velr::params! { value: 21.5_f64 }?,
    )?;
    tx.commit()?;

    let mut rules = db.exec_one("SHOW CONSTRAINTS YIELD name ORDER BY name")?;
    let names = rules.collect(|row| match row[0] {
        CellRef::Text(name) => Ok(String::from_utf8_lossy(name).into_owned()),
        _ => Ok(String::new()),
    })?;
    assert_eq!(names, ["reading_id", "reading_value", "reading_value_type"]);
    Ok(())
}
```

Keep constraint or graph type changes and graph writes in separate explicit
transactions. Attempting to mix them rolls back the transaction. Uniqueness is
checked during writes, including `MERGE`. Existence, property type, and graph
label requirements are checked before commit. An autocommit write has the
same checks before it succeeds. Always handle errors from both the write and
`commit()`. Constraint violations use `ErrorKind::Constraint`. Inspect
`error.diagnostic()` for details such as `PropertyUniquenessViolation`,
`PropertyExistenceViolation`, or `PropertyTypeViolation`.

### Native property types

Constraints apply to the full set of durable property kinds represented by
`velr-types`. The rule checks the stored type. Declare `INTEGER` for integers
and `FLOAT` for floating-point values. Construct native CAD properties from
versioned JSON strings with `cadGeometry($geometry)` or
`affineTransform3($placement)` before saving them.

| Family | Constraint types |
| --- | --- |
| Scalars | `BOOLEAN`, `STRING`, `INTEGER`, `FLOAT`, `BYTES` |
| Temporal | `DATE`, `LOCAL TIME`, `ZONED TIME`, `LOCAL DATETIME`, `ZONED DATETIME`, `DURATION` |
| Spatial | `POINT`, `GEOMETRY`, `GEOGRAPHY` |
| CAD | `CAD_GEOMETRY`, `AFFINE_TRANSFORM3` |
| Lists | `LIST`, or `LIST<BOOLEAN NOT NULL>`, `LIST<STRING NOT NULL>`, `LIST<INTEGER NOT NULL>`, `LIST<FLOAT NOT NULL>` |
| Vectors | `VECTOR`, or `VECTOR<type>(dimension)` with `INTEGER8`, `INTEGER16`, `INTEGER32`, `INTEGER64`, `FLOAT32`, or `FLOAT64` and dimension `1`–`4096` |

Join alternative types with `|`, for example `INTEGER | STRING`. Bare `LIST`
and `VECTOR` accept any stored value of the corresponding kind. A qualified
list requires one supported non-null element type. A qualified vector checks
both coordinate type and length. For Cypher list writes, use members of one
compatible type. Keep maps, graph entities, and paths in query results or
store their individual property values.

### Graph type declarations

Use graph type syntax to group property rules and require labels. Run this
example on a fresh database. The declaration requires `Device` nodes to also
have `Asset`, with a required string model and a string serial key.
`INSTALLED_AT` relationships must start at a `Device`, end at a `Site`, and
carry a date.

```cypher
ALTER CURRENT GRAPH TYPE SET {
  (:Device => :Asset {serial :: STRING IS KEY, model :: STRING NOT NULL}),
  (:Device =>)-[:INSTALLED_AT => {installed :: DATE NOT NULL}]->(:Site)
};
SHOW CURRENT GRAPH TYPE YIELD specification;
```

Supply required labels in your writes. The rules validate labels and
endpoints on existing data when declared and on subsequent writes. `SET`
replaces the full rule set, including standalone constraints. Use `ADD` to
extend the graph type, `ALTER` to revise selected elements, and `DROP` to
remove selected elements or named rules. Use graph type commands to manage
rules declared as part of graph elements. The
[graph type syntax reference](https://docs.rs/velr/0.2.71/velr/query_language/index.html#constraints)
describes the scope of each operation and the form returned by `SHOW CURRENT
GRAPH TYPE`.

## Quantified path patterns

Bind the starting stop name as the `origin` query parameter. The example
follows one to three consecutive `NEXT` relationships, checking the arrival
node at every repetition.

```cypher
MATCH (origin:Stop {name: $origin})
OPTIONAL MATCH (origin) ((departure)-[:NEXT]->(arrival WHERE arrival.open = true)){1,3} (destination)
RETURN [stop IN arrival | stop.name] AS stops, destination.name AS destination
ORDER BY size(stops)
```

The `arrival` group contains the arrival nodes in traversal order.
`OPTIONAL MATCH` returns null for the group and destination when no path
qualifies. Use a zero lower bound such as `{0,3}` when a match at the starting
stop should return an empty group. See [quantified path patterns](https://docs.rs/velr/0.2.71/velr/query_language/index.html#quantified-path-patterns)
for bound and predicate syntax.

## SEARCH clause

`SEARCH` requires a Velr 0.2.62 or newer runtime with the corresponding search
features and a file-backed database. Use it inside `MATCH` or `OPTIONAL MATCH`
after binding the node or relationship to search. Supply a required candidate
`LIMIT` inside the search parentheses. `SCORE AS alias` exposes its score to
later clauses; use `ORDER BY alias DESC` when you need ranked output.

Vector index names are identifiers. Fulltext index names can be identifiers or
parameters. `FOR` accepts a numeric vector/list for vector search and a string
for fulltext search. Bind query values and candidate counts through the usual
parameter API. A search pattern can contain at most one hop; for relationship
indexes use `MATCH ()-[relationship]->()` and search that relationship variable.

### Candidate filters and score filters

Declare vector filter properties with `WITH [n.property]` when creating the
index. A `WHERE` inside `SEARCH (...)` restricts eligible candidates before
ranking. A `WHERE` outside the parentheses filters the ranked candidates, so it
can leave fewer rows than the candidate limit. This example uses both kinds:

```rust,no_run
use velr::{CellRef, Velr};

fn main() -> velr::Result<()> {
    let db = Velr::open(Some("filtered-search.db"))?;
    db.run("MERGE (c:Chunk {id:'one'}) SET c.text='Graph databases', c.category='docs', c.embedding=[1.0,0.0]")?;
    db.run("MERGE (c:Chunk {id:'two'}) SET c.text='Other material', c.category='other', c.embedding=[0.0,1.0]")?;
    db.run("CREATE VECTOR INDEX filteredChunks IF NOT EXISTS FOR (c:Chunk) ON (c.embedding) WITH [c.category] OPTIONS {indexConfig:{dimensions:2, metric:'cosine'}}")?;
    let mut hits = db.exec_one_with_params(
        "MATCH (chunk)
         SEARCH chunk IN (VECTOR INDEX filteredChunks FOR $vector
                          WHERE chunk.category = $category LIMIT $limit)
         SCORE AS similarity WHERE similarity >= 0.5
         RETURN chunk.text AS text, similarity ORDER BY similarity DESC",
        velr::params! { vector: vec![1.0_f64, 0.0], category: "docs", limit: 10_i64 }?,
    )?;
    hits.for_each_row(|row| {
        if let CellRef::Text(text) = row[0] {
            println!("{}: {:?}", String::from_utf8_lossy(text), row[1]);
        }
        Ok(())
    })?;
    Ok(())
}
```

Vector `SEARCH` and the vector procedures use the same `0..1` cosine scale,
with higher scores indicating closer matches. For Euclidean indexes, `SEARCH`
returns `1 / (1 + squaredDistance)` and the procedures return `-squaredDistance`.
Fulltext scores rank relevance within the same query; they are not normalized.

### Fulltext analyzers and pagination

Fulltext `SEARCH` accepts `WITH ANALYZER` and `SKIP` or `OFFSET` before its
required `LIMIT`. The offset skips ranked candidates before the candidate cap;
an outer query's pagination applies to the rows that remain afterward.

```rust,no_run
use velr::{CellRef, Velr};

fn main() -> velr::Result<()> {
    let db = Velr::open(Some("paged-search.db"))?;
    db.run("MERGE (p:Paper {id:'one'}) SET p.title='Graph databases'
            MERGE (q:Paper {id:'two'}) SET q.title='Graph search'")?;
    db.run("CREATE FULLTEXT INDEX paperText IF NOT EXISTS FOR (p:Paper) ON EACH [p.title]")?;
    let mut page = db.exec_one_with_params(
        "MATCH (paper)
         SEARCH paper IN (FULLTEXT INDEX $index FOR $query
                          WITH ANALYZER $analyzer OFFSET $offset LIMIT $limit)
         SCORE AS relevance
         RETURN paper.title AS title, relevance ORDER BY relevance DESC",
        velr::params! {
            index: "paperText", query: "graph", analyzer: "standard",
            offset: 1_i64, limit: 10_i64,
        }?,
    )?;
    page.for_each_row(|row| {
        if let CellRef::Text(title) = row[0] {
            println!("{}: {:?}", String::from_utf8_lossy(title), row[1]);
        }
        Ok(())
    })?;
    Ok(())
}
```

Analyzer names are `standard` (also `standard-no-stop-words`), `simple`,
`whitespace`, `keyword`, and `english`. `FOR` and `WITH ANALYZER` expressions
can reference outer query variables. `LIMIT` and `OFFSET` use constant
expressions or parameters, rather than variables bound by earlier query rows.

### Subqueries and procedure alternatives

Use `SEARCH` in `EXISTS { ... }` or `COUNT { ... }` to test or count matches:

```cypher
UNWIND ['graph', 'database'] AS term
RETURN term, COUNT {
  MATCH (paper)
  SEARCH paper IN (FULLTEXT INDEX paperText FOR term LIMIT 10)
} AS matches
```

The `db.index.fulltext.queryNodes`, `queryRelationships`, and matching vector
procedures remain supported. Fulltext procedures default to 1,000 candidates;
pass a third options argument such as `{limit: 5000}` to change that cap.
Embedder-backed text queries use the vector procedures; vector `SEARCH` takes
numeric vectors. Search candidate limits and driver result-row caps control
different parts of the query and can be used together.

## Fulltext Search

Create fulltext indexes with `CREATE FULLTEXT INDEX` and query them with
`SEARCH` in `MATCH`. The `CALL` procedures remain supported.

```rust,no_run
use velr::Velr;

fn main() -> velr::Result<()> {
    let db = Velr::open(Some("mygraph.db"))?;

    db.run(
        "CREATE FULLTEXT INDEX paperText IF NOT EXISTS
         FOR (n:Paper) ON EACH [n.title, n.abstract]",
    )?;

    let mut rows = db.exec_one(
        "MATCH (node)
         SEARCH node IN (FULLTEXT INDEX paperText FOR 'abstract:vector' LIMIT 10)
         SCORE AS score RETURN node, score ORDER BY score DESC",
    )?;
    Ok(())
}
```

The query string supports this fulltext grammar:

- Terms: `vector search`
- Phrases: `"vector search"`
- Field scoping by indexed property: `title:graph`, `abstract:"vector search"`
- Boolean operators and grouping: `graph AND (vector OR semantic)`
- Default `OR` between adjacent terms: `vector search`
- Required and excluded terms: `+vector -draft`
- Phrase slop: `"vector search"~2`
- A single alphanumeric term prefix: `vec*` or `title:"vec"*`
- Phrase prefix on the last phrase term: `"vector sea"*`
- Boosts: `title:graph^2.0`
- Match all indexed nodes: `*`

Field scoping applies to the next term or phrase only. For example,
`title:graph search` searches `graph` in `title` and `search` in the default
fulltext field.

Apostrophes within a word can be entered directly, as in `o'neil`. Use a bound
string parameter for search text. The query grammar does not include Lucene's
`?` wildcard or term-level fuzzy matching.

`score` is an unnormalized, query-specific relevance score. Higher scores rank
results higher. Compare scores within the same query's result set.

Fulltext queries see changes made earlier in the current transaction. Writable
connections repair missing or corrupt fulltext index data; read-only opening
never changes the database file.

## Vector Search

Velr supports two vector index shapes.

If your application already computes embeddings, store them as a vector/list
property and index that property. No embedder is needed, and queries pass a
numeric vector/list:

```rust,no_run
use velr::Velr;

fn main() -> velr::Result<()> {
    let db = Velr::open(Some("mygraph.db"))?;

    db.run(
        "CREATE (:Chunk {
           id: 'chunk-1',
           text: 'Graph databases store connected data',
           embedding: [0.12, 0.34, 0.56]
         })",
    )?;

    db.run(
        "CREATE VECTOR INDEX chunkEmbedding IF NOT EXISTS
         FOR (n:Chunk)
         ON (n.embedding)
         OPTIONS { indexConfig: { dimensions: 3, metric: 'cosine' } }",
    )?;

    let mut _rows = db.exec_one(
        "MATCH (node)
         SEARCH node IN (VECTOR INDEX chunkEmbedding FOR [0.10, 0.30, 0.50] LIMIT 10)
         SCORE AS score RETURN node, score ORDER BY score DESC",
    )?;

    Ok(())
}
```

For exact query-time scoring without a native vector index, use the
scalar function `vector.similarity.cosine(left, right)` inside
`WITH`, `WHERE`, `RETURN`, and `ORDER BY`.

For text-to-vector search, register an embedding callback and reference it from
`CREATE VECTOR INDEX`. Velr invokes the callback for index maintenance when
indexed source values change and for text queries passed to
`CALL db.index.vector.queryNodes(...)`.

`OPTIONS { indexConfig: ... }` configures Velr vector indexes. Use the full
option names or the shorter aliases listed below.

```cypher
OPTIONS {
  indexConfig: {
    `vector.dimensions`: 384,
    `vector.similarity_function`: 'cosine',
    embedder: 'text',
    cache_policy: 'required',
    `vector.hnsw.ef_search`: 128
  }
}
```

Core options:

| Option | Accepted aliases | Meaning |
|---|---|---|
| `` `vector.dimensions` `` | `dimensions` | Required vector width. Every stored vector, embedder output, and query vector must contain exactly this many values. |
| `` `vector.similarity_function` `` | `metric`, `similarity_function` | Distance function. Use `cosine` for most semantic embeddings, `l2`/`euclidean` for geometric distance, and `dot`/`inner_product`/`max_inner_product` for inner-product retrieval. Default: `cosine`. |
| `embedder` | `velr.embedder` | Name of a registered callback for `ON EACH [...]` indexes. Omit it for stored-vector indexes such as `ON (n.embedding)`. |
| `embedder_fingerprint` | `embedderFingerprint`, `velr.embedder_fingerprint` | Optional model/version metadata stored with the index definition. Velr does not use it to call the embedder. |
| `cache_policy` | `cachePolicy` | Embedder-backed indexes only. `required` stores generated embeddings in the database so index files can be rebuilt without recomputing them; `best_effort` skips cache write errors; `none` stores no generated embedding cache. Defaults: `required` with `embedder`, `none` without. Stored-vector indexes require `none` because the vector property is already the durable source. |

HNSW tuning options:

| Option | Integer count | Meaning |
|---|---:|---|
| `` `vector.hnsw.m` `` | `1..512` neighbors | Maximum graph connectivity per vector. For example, `16` means each vector keeps roughly 16 HNSW neighbor links. Higher values can improve recall on difficult datasets, with more memory, larger index files, and slower builds. |
| `` `vector.hnsw.ef_construction` `` | `1..3200` candidates | Build-time candidate pool per inserted vector. For example, `320` means the builder considers a working set of 320 candidate neighbors while placing each vector. Higher values can improve index quality and recall, usually with slower index creation. |
| `` `vector.hnsw.ef_search` `` | `1..3200` candidates | Query-time candidate pool. For example, `128` means each search keeps a working set of 128 candidate vectors for each search. Higher values can improve recall, usually with slower searches. Velr's default is `64`. |

```rust,no_run
use velr::{PropertyValue, VectorEmbeddingPurpose, Velr};

fn embed_text(_text: &str, dimensions: usize) -> Vec<f32> {
    // Call your embedding model here.
    vec![1.0; dimensions]
}

fn main() -> velr::Result<()> {
    let db = Velr::open(Some("mygraph.db"))?;

    db.register_vector_embedder("text", |inputs| {
        Ok(inputs
            .iter()
            .map(|input| {
                let text = input
                    .fields
                    .iter()
                    .filter_map(|field| match &field.value {
                        PropertyValue::String(value) => Some(value.as_str()),
                        _ => None,
                    })
                    .collect::<Vec<_>>()
                    .join("\n");

                let prefix = match input.purpose {
                    VectorEmbeddingPurpose::IndexEntity => "passage: ",
                    VectorEmbeddingPurpose::Query => "query: ",
                };
                embed_text(&format!("{prefix}{text}"), input.dimensions)
            })
            .collect())
    })?;

    db.run(
        "CREATE VECTOR INDEX paperEmbedding IF NOT EXISTS
         FOR (n:Paper)
         ON EACH [n.title, n.abstract]
         OPTIONS { indexConfig: { dimensions: 384, metric: 'cosine', embedder: 'text' } }",
    )?;

    let mut _rows = db.exec_one(
        "CALL db.index.vector.queryNodes('paperEmbedding', 10, 'paper about greek letters')
         YIELD node, score
         RETURN node, score",
    )?;

    Ok(())
}
```

`ON EACH [n.title, n.abstract]` passes both property values to the callback in
that order. Query text is passed as one unnamed string field. For cosine
indexes, the vector procedures, `SEARCH`, and `vector.similarity.cosine()` share
the `(1 + cosine) / 2` scale. Convert an older raw cosine procedure threshold
`t` to `(1 + t) / 2`. A cosine query vector must have a nonzero component.

Pass `0` for the neighbor count to get no candidates. A `WHERE` after `YIELD`
filters the top candidates and can return fewer rows than the requested count.
For stored vector properties, searches inside a transaction see its own writes. If an
embedder-backed index has pending changes, commit or roll back before searching it.

Writable connections repair missing or corrupt vector index data according to
the index configuration. Register any required embedder before writing or
querying an embedder-backed index. Read-only opening never repairs the file.

## Arrow IPC

Arrow IPC support is enabled by default. With the default feature set you can:

* Bind Arrow arrays as a logical table (`bind_arrow`, `bind_arrow_chunks`)
* Bind Arrow IPC file / Feather v2 bytes as a logical table (`bind_arrow_ipc`)
* Export a result table as an Arrow IPC file (`to_arrow_ipc_file()`)

Add `arrow2 = "0.18"` to your application's dependencies when constructing
arrays with `arrow2`. `bind_arrow` takes one equal-length array per column name;
`bind_arrow_chunks` accepts one nonempty chunk list per column with matching
total row counts. Both consume the arrays, so the application need not retain
their buffers. `bind_arrow_ipc` accepts an Arrow IPC **file** (Feather v2),
not an IPC stream, and only borrows the input bytes during the call.

```rust,no_run
use arrow2::array::{Array, Utf8Array};
use velr::Velr;

fn main() -> velr::Result<()> {
    let db = Velr::open(None)?;

    let cols = vec!["name".to_string()];
    let arrays: Vec<Box<dyn Array>> = vec![
        Utf8Array::<i64>::from(vec![Some("Alice"), Some("Bob")]).boxed(),
    ];

    db.bind_arrow("_people", cols, arrays)?;
    db.run("UNWIND BIND('_people') AS r CREATE (:Person {name:r.name})")?;

    let mut t = db.exec_one("MATCH (p:Person) RETURN p.name AS name ORDER BY name")?;
    let ipc = t.to_arrow_ipc_file()?;

    println!("IPC bytes: {}", ipc.len());
    Ok(())
}
```

The returned IPC bytes are owned and can be saved or read independently of the
table. Export reads the result and can use memory proportional to its size.

Arrow export infers column types from the returned values. Cypher lists, maps,
nodes, relationships, and paths are exported as JSON strings in Arrow UTF-8
columns, rather than nested Arrow lists or structs. Numeric columns may use
integer or floating-point types; columns mixing incompatible value kinds use
strings. Null values remain Arrow nulls. Empty and all-null columns use UTF-8
string columns. Inspect the
exported Arrow schema before assigning application-specific types.

## Introspection

`SHOW INDEXES` lists Cypher-defined indexes, ordered by name, with columns
`name`, `state`, `type`, `entityType`, `labelsOrTypes`, and `properties`.
`type` is `RANGE`, `FULLTEXT`, or `VECTOR`; `entityType` is `NODE` or
`RELATIONSHIP`. If an older index lacks recorded labels/types, `labelsOrTypes`
is null. Select/filter output with `YIELD`, `WHERE`, and `RETURN`:

```cypher
SHOW INDEXES YIELD name, type, labelsOrTypes, properties
WHERE type = 'VECTOR'
RETURN name, labelsOrTypes, properties ORDER BY name
```

Read-only metadata procedures expose `db.labels()` (`label`),
`db.relationshipTypes()` (`relationshipType`), and `db.propertyKeys()`
(`propertyKey`). Names include graph data and current index declarations;
property keys also include registered unused keys. Request ordering explicitly:

```cypher
CALL db.labels() YIELD label RETURN label ORDER BY label
```


Use `SHOW CURRENT GRAPH SHAPE` to inspect the observed schema of the graph. It
reports the shape present in stored data: node labels, relationship types,
properties, observed value types, and counts. It is an observed shape surface,
not a declared GQL graph type.

Use a current-format database for graph queries. Explicitly migrate supported
older formats before querying them, including read-only workloads.

The default projection returns `element_kind`, `element_name`, `property_name`,
`observed_type`, `owner_count`, `present_count`, and `missing_count`.
`YIELD *` exposes the full row shape, including `surface`, `source_label`,
`target_label`, `required`, `storage_class`, and `tag`.

```rust,no_run
use velr::Velr;

fn main() -> velr::Result<()> {
    let db = Velr::open(Some("mygraph.db"))?;

    let mut shape = db.exec_one(
        "SHOW CURRENT GRAPH SHAPE
         YIELD element_kind, element_name, property_name, observed_type, owner_count
         WHERE element_kind = 'node_property'
         RETURN element_name, property_name, observed_type, owner_count",
    )?;

    shape.for_each_row(|row| {
        println!("{row:?}");
        Ok(())
    })?;
    Ok(())
}
```

Use `YIELD` to compose the command with `WHERE` and `RETURN`. Plain
`SHOW CURRENT GRAPH SHAPE` returns the default projection; `YIELD *` exposes the
full current row shape.

## Explain plans

Use an explain trace to diagnose a query's behavior.

Use `Velr::explain` to build a trace without executing the query:

```rust,no_run
use velr::Velr;

fn main() -> velr::Result<()> {
    let db = Velr::open(None)?;

    let trace = db.explain("MATCH (n) RETURN n")?;

    println!("plans: {}", trace.plan_count()?);
    println!("{}", trace.to_compact_string()?);

    Ok(())
}
```

Inspect the returned `ExplainTrace` programmatically or render it as a compact
string for logging and debugging.

Use `explain_with_params(query, params)` for queries with bound parameters.
Both `explain` and `explain_analyze` return plan diagnostics. Planning may evaluate
intermediate steps in a rollback scope. Graph changes do not persist, even if an
enclosing transaction commits. The trace has no actual row counts or execution
timings. It exposes zero-based plan, step, and statement accessors, plus
`snapshot()` for owned data
and `write_compact()` for writing a readable trace. Generated plan details can
change between releases.

## Opening an existing database read-only

Use `Velr::open_readonly(path)` for viewers, agents, and other read paths that
should not initialize or migrate the database:

```rust,no_run
use velr::Velr;

fn main() -> velr::Result<()> {
    let db = Velr::open_readonly("mygraph.db")?;
    let mut table = db.exec_one("MATCH (n) RETURN count(n) AS count")?;

    table.for_each_row(|row| {
        println!("{:?}", row[0]);
        Ok(())
    })?;

    Ok(())
}
```

`open_readonly` requires an existing Velr database at a supported version and
does not modify the file. Supported older formats require explicit migration
through a writable connection before graph queries can run. Reopen read-only
connections after migration.

## Database creation options

The Velr 0.2.62 driver supports `Velr::create(path, CreateOptions)` and
`inline_edge_properties()`. Use `CreateOptions::new()` for the default empty
selection, or `CreateOptions::new().with_inline_edge_properties(["timestamp"])`
to select one relationship property. The name must be nonempty, case-sensitive,
and contain no NUL byte. Options are validated when creating the database.

For example, `Velr::create(Some("events.db"), options)?` creates a new file and
fails if it already exists. `None` or `Some(":memory:")` creates an in-memory
database. Close/drop the connection when finished. Reopen files with `open` or
`open_readonly`, and inspect the configured names with `inline_edge_properties()`.
The selection applies across every relationship type, persists on reopen, and
cannot be changed afterward. Normal Cypher property reads/writes preserve access
to all supported values; callers do not need a separate property API.

## Schema migration

Velr never migrates an existing database automatically. When opening an
older database, check `needs_migration()` and call `migrate()` before graph
queries, including reads. Schema migration is one-way. Keep a database backup
if you need to reopen it in an older runtime.

```rust,no_run
use velr::{MigrationStatus, Velr};

fn main() -> velr::Result<()> {
    let db = Velr::open(Some("mygraph.db"))?;

    if db.needs_migration()? {
        let report = db.migrate()?;
        match report.status {
            MigrationStatus::Migrated => {
                println!(
                    "migrated schema {} -> {} via {:?}",
                    report.from_version, report.to_version, report.steps
                );
            }
            MigrationStatus::AlreadyCurrent => {}
        }
    }

    Ok(())
}
```

Run the equivalent Cypher command from scripts and query-based tools:

```rust,no_run
use velr::Velr;

fn main() -> velr::Result<()> {
    let db = Velr::open(Some("mygraph.db"))?;
    let mut report = db.exec_one("MIGRATE DATABASE")?;
    println!("{:?}", report.column_names());
    Ok(())
}
```

## Maintenance

After large deletes or prune operations on a file-backed database, call
`db.vacuum()` from maintenance code when you want to compact the database file:

```rust,no_run
use velr::Velr;

fn main() -> velr::Result<()> {
    let db = Velr::open(Some("mygraph.db"))?;
    db.run("MATCH (n:Expired) DETACH DELETE n")?;
    db.vacuum()?;
    Ok(())
}
```

`vacuum()` must run on a writable current-schema connection outside an open
transaction. The equivalent command for scripts is `VACUUM DATABASE`.
