# Query language reference

Use this reference with the Velr runtime supplied with your driver. It describes
Cypher queries, functions, and Velr extensions. Driver method names, host-language
value conversions, resource ownership, and optional integrations are documented
in each driver's API reference. A server's configuration determines which
optional extensions it enables.

## Parameters and values

Bind application values through the driver's parameter API and refer to them as
`$name` in Cypher. Parameter keys omit `$`. Parameters represent values; they do
not substitute labels, relationship types, property names, or query clauses.

```cypher
UNWIND $people AS person
CREATE (:Person {name: person.name, age: person.age})
```

Drivers accept nulls, booleans, signed 64-bit integers, finite floating-point
numbers, NaN, strings, lists, and maps with string keys. NaN also works inside
parameter lists and maps. To pass an infinity, bind its name as text and use
`toFloat($value)` in the query. Consult the driver reference
for the corresponding host-language types and validation errors. Query results
can additionally contain graph entities, paths, and temporal values; use the
driver's typed or decoded result APIs to read them.

## Clauses and expressions

| Task | Syntax |
|---|---|
| Read a graph | `MATCH`, `OPTIONAL MATCH`, `WHERE` |
| Search indexed entities | `MATCH ... SEARCH ... IN (VECTOR INDEX ... FOR ... LIMIT ...)` or `FULLTEXT INDEX`, with optional `SCORE AS` |
| Project and transform rows | `WITH`, `RETURN`, `DISTINCT`, `UNWIND` |
| Order and paginate | `ORDER BY`, `SKIP`, `LIMIT` |
| Write a graph | `CREATE`, `MERGE`, `SET`, `REMOVE`, `DELETE`, `DETACH DELETE`, `FOREACH` |
| Combine results | `UNION`, duplicate-preserving `UNION ALL` |
| Match paths | Quantified path patterns, variable-length relationships, `shortestPath`, `allShortestPaths` |
| Build lists | List literals, list comprehensions, pattern comprehensions, `reduce` |
| Build maps | Map literals and map projections |
| Branch on values | `CASE`, comparisons, arithmetic, boolean operators, null tests |
| Test, count, and collect subquery results | `EXISTS { ... }`, `COUNT { ... }`, `COLLECT { ... }` |
| Execute subqueries | Returning and unit `CALL { ... }` subqueries |

`WHERE` keeps a row only when its predicate is `true`; `false` and `null` do not
match. Compare text explicitly, such as `WHERE n.status = 'active'`. Test list
length explicitly with `WHERE size(values) > 0`.

`OPTIONAL MATCH` retains its input row and returns `null` for unmatched variables.
In `MATCH` and `MERGE`, `(a)<-[:REL]->(b)` matches either relationship direction,
as does `(a)-[:REL]-(b)`. `CREATE` requires one arrowhead to choose a direction.
A reversed path range such as `*3..1` produces no matching paths.

Give result columns unique names, using `AS` to distinguish projected
expressions. Duplicate result aliases fail query validation.

In a `CREATE` or `MERGE` relationship pattern, reference a node already in scope
as `(n)` and use `SET` to apply labels or properties. Repeating a relationship
variable in one `MATCH` produces no matches; use separate `MATCH` clauses to
reuse that relationship.

Use `FOREACH` to run updates for each item of a list. Each iteration completes
its updates in order before the next begins. The iterator and variables created
in the body are local to the loop. An empty or null list leaves the input row in
scope for later clauses.

```cypher
MATCH (p:Person {name: 'Alice'})
FOREACH (label IN ['graph', 'cypher'] | CREATE (p)-[:INTERESTED_IN]->(:Topic {name: label}))
RETURN p.name
```

### Quantified path patterns

In `MATCH` and `OPTIONAL MATCH`, wrap a path of one or more fixed-length
relationships in parentheses and place the quantifier after the closing
parenthesis. `{2}` repeats the enclosed pattern exactly twice.

```cypher
MATCH p = ((x)-[r:R]->(y)){2}
RETURN x, y, r, length(p) AS hops
```

The end node of each repetition is the start node of the next. Outside the
quantified pattern, each variable it declares is a list in traversal order.
For a path through nodes `a`, `b`, and `c`, `x` is `[a, b]`, `y` is `[b, c]`,
and `r` contains the two relationships. `{1}` also produces lists. A path
variable such as `p` represents the full matched path.

Use `{m,n}` for an inclusive range, `{m,}` for an open upper bound, or
`{,n}` for a zero lower bound. `+` means one or more and `*` or `{,}` means
zero or more. A specified upper bound must be positive and at least as large
as the lower bound. For a zero lower bound, include a node pattern or another
segment in the same path so that the path always matches at least one node.
Zero repetitions produce empty lists. An unmatched `OPTIONAL MATCH` produces
nulls for its new bindings.

Place a per-repetition `WHERE` after the last node inside the parentheses, or
write a predicate in a node or relationship pattern within the repeat. For
example, `(stop WHERE stop.open = true)` filters a node and
`-[r:NEXT WHERE r.active = true]->` filters a relationship. These predicates see
the individual nodes and relationships for the current repetition.

```cypher
MATCH (:Station {name: 'Central'})
      ((departure)-[:NEXT]->(stop) WHERE stop.open = true){0,3}
      (arrival:Station)
RETURN [node IN departure | node.name] AS departures, arrival.name AS arrival
ORDER BY size(departures)
```

Concatenate quantified patterns to apply different quantifiers along one path.
Place legacy variable-length relationships such as `-[:R*1..3]->` in a
separate `MATCH` clause when the query also uses a quantified path pattern.
Use the variable-length relationship syntax with `shortestPath` and
`allShortestPaths`. A positive lower bound requires distinct endpoints.
With a zero lower bound, two endpoint variables bound to the same node can
return a path with one node and no relationships.

### Lists, maps, and subqueries

```cypher
RETURN [x IN range(1, 5) WHERE x % 2 = 1 | x * x] AS oddSquares,
       reduce(total = 0, x IN [1, 2, 3] | total + x) AS total
```

`reduce` visits list elements in order. An empty list returns its initial
accumulator; a null list returns null. A pattern comprehension such as
`[(p)-[:KNOWS]->(friend) | friend.name]` returns matching values as a list.

Cypher lists stored as properties require a single element type. A list of
integers and floats is stored as floats. Lists used as intermediate query values
or returned directly may mix element types.

Flat numeric property lists preserve `NaN`, `Infinity`, and `-Infinity`.
A property list containing any of these values must be flat and contain only
numeric members. Use their names as Cypher literals or pass their names as
strings to `toFloat()`. The literals are case-insensitive, and `Inf` is an
alias for `Infinity`.

`NaN = NaN` returns `false`, including when list equality compares two NaN
members. Use `isNaN(value)` to detect NaN. In ascending order, NaN sorts after
positive infinity and before null. `DISTINCT` and grouping treat NaN values as
equivalent, including when corresponding members of lists are NaN.

Velr's JSON results encode non-finite floats as `null`, including members of
lists returned as JSON cells. To read the original float through a driver's
typed results, project the member directly with `RETURN n.samples[0] AS sample`
or use `UNWIND` to return one member per row. To carry its value through a JSON
export, project `toString(n.samples[0])` as text.

List access requires an integer index; map access requires a string key.
A null index or key returns null. List slices use integer bounds, for example
`values[1..3]`. An omitted bound extends to the beginning or end; an explicit
null bound returns null.

Map projections accept node, relationship, and map variables. Use `.key` to
select a property, `.*` to include all properties, `key: expression` to add or
replace a field, and a bare variable to include it under its name. A null source
returns null.

```cypher
WITH {name: 'Alice', age: 42} AS person
RETURN person {.name, .age, active: true} AS person
```

Read-only `EXISTS` and `COUNT` subqueries return a boolean and a row count.

```cypher
RETURN EXISTS { MATCH (n) } AS anyNodes,
       COUNT { MATCH (n) } AS nodeCount
```

`COLLECT` subqueries return one list per outer row and can read variables from
the outer query. Each branch must return one explicit column. Use `ORDER BY`
inside the subquery to order the members. Returned nulls remain in the list,
and a subquery with no rows returns an empty list.

```cypher
MATCH (p:Person)
RETURN p.name AS person,
       COLLECT {
           MATCH (p)-[:KNOWS]->(friend)
           RETURN friend.name AS name ORDER BY name
       } AS friends
```

`COLLECT` bodies support read pipelines built from `MATCH`, `OPTIONAL MATCH`,
`UNWIND`, and `WITH`, with `UNION` or `UNION ALL` between branches. Use
an explicit `MATCH` before a pattern.

A correlated `CALL` body imports outer variables explicitly with `WITH`.
Returning subqueries provide columns to an outer query; include the final outer
`RETURN`. Unit subqueries perform writes without returning rows.

```cypher
UNWIND [1, 2] AS x
CALL { WITH x RETURN x * 2 AS doubled }
RETURN x, doubled
```

APOC functions are not supplied by Velr.
Use `elementId(entity)` for the opaque string identifier of a node or
relationship. It returns null for null. A database's node and relationship
identifiers are distinct within a transaction. Use application properties as
durable identifiers. The numeric `id(entity)` function and the legacy entity
JSON fields retain their formats. A returned node and relationship can carry
the same legacy `elementId` field. Project `elementId(entity)` explicitly
when you need the distinct identifiers in a query.

## Constraints

Constraints apply to nodes with a label or relationships of a type. Velr
supports property constraints across all stored Velr property types, including
spatial values, binary data, vectors, CAD geometry, and affine placements.
Graph types can also require node labels and relationship endpoint labels.

If you maintain your graph schema as a YAML or JSON ontology, you can review
and apply its supported constraint rules with `velr-admin ontology` or the
`velr-ontology` package for Rust and Python. See the
[Velr Ontology guide](https://docs.rs/velr-ontology/latest/velr_ontology/guide/index.html).

### Create, inspect, and drop property constraints

| Rule | Effect |
|---|---|
| `IS NOT NULL` | Requires one property to have a value. |
| `IS TYPED T`, `IS :: T`, or `:: T` | Requires a present property to have type `T`. An absent property is allowed. |
| `IS UNIQUE` | Requires a distinct value or property tuple. An entity with any missing key component is excluded from the uniqueness check. |
| `IS KEY` | Requires every key property to have a value and the complete tuple to be unique. |

Use `(n:Label)` for a node or `()-[r:TYPE]->()` for a relationship. Each
property in `REQUIRE` uses the variable from `FOR`. Uniqueness and keys accept
one property or a parenthesized tuple of distinct properties. The optional
`NODE`, `RELATIONSHIP`, or `REL` qualifier in `IS ... UNIQUE` or `IS ... KEY`
must agree with the pattern.

```cypher
CREATE CONSTRAINT device_serial IF NOT EXISTS
FOR (d:Device) REQUIRE d.serial IS KEY;

CREATE CONSTRAINT device_shape
FOR (d:Device) REQUIRE d.shape IS :: CAD_GEOMETRY;

CREATE CONSTRAINT reading_source
FOR ()-[r:READING]->() REQUIRE r.source IS NOT NULL;

CREATE CONSTRAINT reading_position
FOR ()-[r:READING]->() REQUIRE (r.source, r.sequence) IS RELATIONSHIP UNIQUE;

MERGE (d:Device {serial: 'D-001'}) RETURN d.serial AS serial;
```

For an explicit `REQUIRE d.property IS TYPED ...` declaration, use a separate
existence constraint to require the property. The short form `REQUIRE
property :: TYPE NOT NULL` combines the type and existence rules for one
property. For example, `CREATE CONSTRAINT device_name FOR (d:Device) REQUIRE
name :: STRING NOT NULL` requires a string name.

Give a constraint a stable name to manage it later. Velr generates a name when
you omit it. You can bind the name as a string parameter in `CREATE CONSTRAINT`
and `DROP CONSTRAINT`. `IF NOT EXISTS` skips an existing name or an equivalent
rule. An incompatible rule with a new name on the same property schema still
raises an error. For example, choose either `UNIQUE` or `KEY` for a given
property tuple. Omit `OPTIONS` or supply `{}`. `UNIQUE` and `KEY` also accept
`OPTIONS {indexConfig: {}}`. An `OPTIONS` parameter follows the same rules.

```cypher
SHOW CONSTRAINTS YIELD name, type, labelsOrTypes, properties, ownedIndex
ORDER BY name;

SHOW RELATIONSHIP PROPERTY EXISTENCE CONSTRAINTS YIELD name, properties;
```

`SHOW CONSTRAINTS` lists rule names, types, target labels or relationship
types, properties, enforced labels, owned index names, and value types. Use
`YIELD *` for all columns, including `classification`, `options`, and
`createStatement`. `createStatement` is populated for independently creatable
property rules. To narrow the list, use `UNIQUE`, `KEY`, `EXISTENCE`, or
`PROPERTY TYPE` before `CONSTRAINTS`, optionally qualified by `NODE` or
`RELATIONSHIP`. `PROPERTY EXISTENCE` selects property rules. `EXISTENCE`
without `PROPERTY` includes graph-type label rules. `YIELD` supports
column selection and aliases, `ORDER BY`, `SKIP`, `LIMIT`, and a following
`WHERE` or `RETURN`.

Use `DROP CONSTRAINT device_shape IF EXISTS` to remove a standalone rule by
name. `UNIQUE` and `KEY` own an index that appears in `SHOW INDEXES`. Dropping
the constraint removes that index. Choose a constraint name distinct from
existing index names. An existing range index on the same label or relationship
type and property list conflicts with a new uniqueness or key constraint.
Remove graph element rules with graph-type commands. Existing graph data
remains in place when you drop a rule.

For single-property node `UNIQUE` and `KEY` constraints, the owned index
supports full-value string equality seeks, including seeks used to match
relationship endpoints. For a database that already had these constraints
before this support, run `MIGRATE DATABASE` on a standalone writable connection
to build the derived indexes. This index upgrade keeps the schema version at
12.

### Supported property types

| Family | Constraint types |
|---|---|
| Scalars | `BOOLEAN`, `INTEGER`, `FLOAT`, `STRING`, `BYTES` |
| Temporal | `DATE`, `LOCAL TIME`, `ZONED TIME`, `LOCAL DATETIME`, `ZONED DATETIME`, `DURATION` |
| Spatial | `POINT`, `GEOMETRY`, `GEOGRAPHY` |
| CAD | `CAD_GEOMETRY`, `AFFINE_TRANSFORM3` |
| Lists | `LIST`, plus `LIST<T NOT NULL>` for `BOOLEAN`, `INTEGER`, `FLOAT`, or `STRING` elements |
| Vectors | `VECTOR`, plus `VECTOR<COORDINATE_TYPE>(dimension)` |

`INTEGER` and `FLOAT` are separate stored types. `BYTES` checks stored binary
data. `POINT`, `GEOMETRY`, and `GEOGRAPHY` each check their own spatial type.
`CAD_GEOMETRY` covers meshes, boundary representations, extrusions, curves,
surfaces, and sectioned sweeps. Use `AFFINE_TRANSFORM3` for placements. See
[CAD geometry and placement](#cad-geometry-and-placement) for constructors.
Use `STRING` to constrain UUID text. Maps, graph entities, and paths are query
values.

Bare `LIST` accepts any list the property codec can store, including native
lists with mixed, nested, or nullable members. A typed list such as
`LIST<INTEGER NOT NULL>` requires every member to be a non-null integer. An
empty list satisfies a typed-list rule. `ARRAY<INTEGER NOT NULL>` is an alias.
Cypher list writes have their own
[element rules](#lists-maps-and-subqueries). Store temporal, spatial, CAD,
vector, and byte values in separate properties to preserve their native types.

Bare `VECTOR` accepts every stored coordinate type and length. A qualified rule
such as `VECTOR<FLOAT32>(3)` checks both the coordinate type and dimension.
Coordinate types are `INTEGER8`, `INTEGER16`, `INTEGER32`, `INTEGER64`,
`FLOAT32`, and `FLOAT64`. Qualified constraints accept dimensions from 1 to
4096. Use bare `VECTOR` for a native vector outside that range.

Use `INTEGER | STRING` or `ANY<INTEGER | STRING>` for a union. Each present
value must satisfy at least one member. Union members must agree on
nullability. The type rule checks the stored value without converting it.

### Graph types

Use graph types to declare node and relationship rules together. The
identifying node label or relationship type appears before `=>`. Labels after
the node arrow are required whenever the identifying label is present. A
labeled relationship endpoint requires that label on that end. Use `()` for
an unrestricted endpoint or `(:Label =>)` to reference a declared node type.

Run this example on a fresh database. The `SET` command replaces the current
graph type and its standalone constraints.

```cypher
ALTER CURRENT GRAPH TYPE SET {
  (:Component => :Asset {code :: STRING IS KEY, geometry :: CAD_GEOMETRY}),
  (:Component =>)-[:PLACED_AT => {placement :: AFFINE_TRANSFORM3 NOT NULL}]->(:Site)
};

SHOW CURRENT GRAPH TYPE YIELD specification;
```

Declare an inline property with `property :: TYPE` or `property TYPED TYPE`.
Add `NOT NULL` to require it. Use `property :: ANY NOT NULL` to require a value
of any stored property type. Add `IS UNIQUE` or `IS KEY` to an inline field for
a single-property rule. A `REQUIRE` clause after a declared element can define
single-property or composite uniqueness and keys, using its pattern variable.
For example, `(c:Component => {code :: STRING}) REQUIRE (c.site, c.code) IS KEY`
defines a composite key. You can include explicitly named `CONSTRAINT ... FOR
... REQUIRE ...` declarations in `SET` and `ADD` blocks. Declare existence and
type rules for identifying elements inline. Named `UNIQUE` and `KEY` rules can
refer to declared elements and retain their own names.

| Command | Effect |
|---|---|
| `ALTER CURRENT GRAPH TYPE SET { ... }` | Replaces the full set of rules, including standalone constraints. `SET {}` clears the set. |
| `ALTER CURRENT GRAPH TYPE ADD { ... }` | Adds new element declarations or named constraints and preserves existing rules. Use `ALTER` to change an existing element declaration. |
| `ALTER CURRENT GRAPH TYPE ALTER { ... }` | Replaces the property and label rules attached to each listed element. Include every attached rule you want to keep on that element. Use `ADD` or `CREATE CONSTRAINT` to add new keys or uniqueness rules. |
| `ALTER CURRENT GRAPH TYPE DROP { ... }` | Removes the dependent rules of selected elements, or named independent constraints listed as `CONSTRAINT name`. Full element definitions in a `DROP` block must match their current rules. Independently named keys and uniqueness rules stay in force when you drop just the element. |
| `SHOW CURRENT GRAPH TYPE` | Returns the current `specification`, including standalone constraints. Use it as the body of a later `SET` command. |

```cypher
ALTER CURRENT GRAPH TYPE ADD { (:Zone => {code :: STRING NOT NULL}) };
ALTER CURRENT GRAPH TYPE ALTER { (:Zone => {code :: STRING NOT NULL, active :: BOOLEAN}) };
ALTER CURRENT GRAPH TYPE DROP { (:Zone =>) };
```

A graph type can coexist with other labels and relationship types in the data.
Keep identifying labels separate from implied labels. `IMPLIES` is an alias
for `=>`. When using a reference such as `(:Component =>)`, the graph type
must declare the element being referenced.

### Validation and transactions

Creating or changing a rule validates existing data. The schema operation
commits only if all affected data satisfies the new rules. Once installed,
constraints apply to query writes, including `CREATE`, `MERGE`, `SET`, and
writes from `UNWIND` or a named binding. They also apply to native graph writes.
After an offline import, create the constraints to validate the imported rows.

Uniqueness checks run during writes. A later write in the same transaction can
see a key claimed earlier in that transaction. Required properties, property
types, and graph-type labels are checked by commit. For an autocommit write,
this boundary is the end of the statement. A failed autocommit statement rolls
back its writes, including earlier rows of the batch. A uniqueness failure in
an explicit Cypher transaction rolls back that transaction. Repair pending
existence, type, or label violations before committing. A commit with a
remaining violation fails.

Run schema changes and graph writes in separate transactions. Attempting to
mix them in one explicit transaction rolls the transaction back. Constraint
rules and their owned indexes survive closing and reopening the database.

Index keys use the stored value and type. Numeric keys can identify the same
value across integer and float representations. Committed `-0.0` and `+0.0`
have separate scalar keys, and integer `0` shares the positive key. Opposite
scalar zeros conflict when both claims are pending in the same transaction.
Pending floating-point lists retain zero signs, so `[-0.0]` and `[0.0]` can
claim separate keys. A pending integer list `[0]` and floating-point list
`[-0.0]` collide in the same transaction. An index-backed `MERGE` prefers a
compatible pending owner and uses the first assignment if several pending
owners match. Uniqueness checks skip scalar `NaN`. Lists containing `NaN`
can still claim a key. Spatial keys include the coordinate reference
identifier, and vector keys retain the coordinate type.

Recreate spatial `UNIQUE` and `KEY` constraints from earlier prerelease builds
to include the coordinate reference identifier in their keys.

For replicated databases, submit constraint schema changes as schema-only
requests to the leader. Constraint replay requires compact schema version 12
and compatible replicas. Every replica must support constraint schema changes
before the leader can propose them. Graph-type `ALTER` and `DROP` require V2
constraint replay support throughout the group. Changes to full-value owned
indexes require V3 constraint replay support. To build missing derived indexes
on an existing replicated database, run `CREATE CONSTRAINT ... IF NOT EXISTS`
on the upgraded leader using the name, label, property, and kind of an existing
single-property node key or uniqueness constraint. Replicas commit the
constraint catalog and owned indexes together and maintain them as writes apply.

## Functions

The tables below describe query-language functions, not driver methods.
Square brackets in a signature denote optional arguments.

### Graph and path

| Function | Result |
|---|---|
| `id(entity)` | Numeric node or relationship identifier. |
| `type(relationship)` | Relationship type name. |
| `labels(node)` | List of node label names. |
| `keys(value)` | Property or map key names. |
| `properties(value)` | Properties of a node, relationship, or map. |
| `length(path)` | Number of relationships in a path. |
| `nodes(path)` | Nodes of a path, in order. |
| `relationships(path)` | Relationships of a path, in order. |
| `shortestPath(pattern)` | A shortest path matching the relationship pattern. |
| `allShortestPaths(pattern)` | All shortest paths matching the relationship pattern. |

### Lists, predicates, and nulls

| Function or form | Result |
|---|---|
| `size(value)` | Number of characters in a string, items in a list, or coordinates in a vector. |
| `head(list)`, `last(list)` | First or last element. |
| `tail(list)` | List without its first element. |
| `reverse(value)` | Reversed string or list. |
| `range(start, end[, step])` | Inclusive sequence of integers. |
| `all(x IN list WHERE predicate)` | Whether every element satisfies the predicate. |
| `any(x IN list WHERE predicate)` | Whether any element satisfies the predicate. |
| `none(x IN list WHERE predicate)` | Whether no element satisfies the predicate. |
| `single(x IN list WHERE predicate)` | Whether exactly one element satisfies the predicate. |
| `reduce(acc = initial, x IN list \| expression)` | Accumulated result. |
| `coalesce(value, ...)` | First non-null value. |
| `value IN list` | List membership. |
| `value IS NULL`, `value IS NOT NULL` | Explicit null tests. |

In the Velr profile, `range` accepts integer and finite floating-point arguments,
truncating floats toward zero. The openCypher profile requires integers. The
resulting step must be nonzero. Strings, booleans, and null arguments raise
`ArgumentError`.

`size(range(...))` computes the length directly. A materialized range must fit
the connection's value size limit. Smaller bounds or a larger step can reduce
the generated list.

`UNWIND` emits one row for a scalar value, one row per list element, and zero rows
for null. Use `UNWIND BIND('name')` to read a named binding. In the Velr profile,
a parenthesized SQL relation written directly as a string literal is also a
legacy relation source. A string supplied as a query parameter is a scalar.

### Strings and conversions

| Function | Result |
|---|---|
| `toInteger(value)` | Integer conversion. |
| `toFloat(value)` | Floating-point conversion. |
| `toFloatList(value)` | Convert a vector or list to a list of floats. Null input returns null. List elements that cannot be converted become null. Other input types raise a type error. |
| `toBoolean(value)` | Boolean conversion. |
| `toBooleanOrNull(value)` | Boolean conversion with null for unsupported inputs. |
| `toString(value)` | String conversion. |
| `toLower(text)`, `lower(text)` | Lowercase string. |
| `toUpper(text)` | Uppercase string. |
| `trim(text)` | String with surrounding whitespace removed. |
| `substring(text, start[, length])` | Substring from a zero-based start. |
| `replace(text, search, replacement)` | String with matching text replaced. |
| `text.byteCount(text[, charset])` | Number of UTF-8 bytes as an integer. Omit the charset or pass `'UTF-8'` or `'UTF8'` (case-insensitive). Null and non-string arguments raise a type error. Other charsets raise an argument error. |
| `string.regexReplace(text, pattern, replacement)` | Replace all non-overlapping regex matches, including empty matches. Null in any argument returns null. Other arguments must be strings. |
| `left(text, length)`, `right(text, length)` | Prefix or suffix counted in Unicode code points. |
| `split(text, delimiter)` | List of substrings. |

`trim` and `toLower` accept a string or null; incompatible values raise
`TypeError`. Convert non-string scalars with `toString` explicitly.
`left` and `right` require nonnegative integer lengths when text is present.

`toInteger` accepts booleans (`0`/`1`), numbers (truncated toward zero), strings,
and null. A numeric `NaN` converts to `0`. The string `'NaN'` and other invalid
or unrepresentable conversions return null. Lists and maps raise `TypeError`.
`toFloat` accepts numbers, strings, and null.
Invalid numeric text returns null. The strings `'NaN'`, `'Infinity'`, and
`'-Infinity'` return the corresponding floating-point values. Booleans, lists,
and maps raise `TypeError`. `toBoolean` accepts booleans, integers, strings,
and null. Zero returns `false` and other integers return `true`. The strings
`'true'` and `'false'` are recognized case-insensitively after trimming
surrounding whitespace. Other strings return null. Unsupported input types
raise `TypeError` with `toBoolean` and return null with `toBooleanOrNull`.

`text =~ pattern` matches the entire string using
[Rust regex syntax](https://docs.rs/regex/latest/regex/#syntax). Inline flags
such as `(?i)` are supported; lookaround and backreferences are unsupported.
A null or non-string operand returns null. Invalid patterns raise a query error.

`string.regexReplace` uses the same pattern syntax as `=~` and searches anywhere
in the text. Replacement templates accept `$0` for the whole match, `$1` and
higher numbers for capture groups, and `${name}` for a named group. A backslash
quotes the following replacement character. An unmatched optional group inserts
an empty string. An invalid replacement reference raises an error when a match
uses it. Velr handles empty matches at Unicode code-point boundaries.

```cypher
RETURN text.byteCount('é😀') AS bytes,
       string.regexReplace('a1 b2', '([a-z])([0-9])', '$2$1') AS swapped
```

This returns `6` and `'1a 2b'`.


```cypher
RETURN toFloat('1.5') AS number, toBoolean('true') AS enabled,
       toUpper('hello') AS upper, replace('hello', 'll', 'y') AS replaced,
       left('hello', 2) AS prefix, right('hello', 2) AS suffix
```

### Spatial functions

| Function | Result |
|---|---|
| `point(coordinates)` | A Cartesian or WGS 84 point from a map or an entity's properties. |
| `point.distance(from, to)` | Distance between points in the same coordinate reference system. |

Use `x` and `y` for Cartesian coordinates or `longitude` and `latitude` for
WGS 84. Add `z` or `height`, respectively, for a 3D point. To select a coordinate
system explicitly, set `crs` to `cartesian`, `cartesian-3d`, `wgs-84`, or
`wgs-84-3d`, or set `srid` to `7203`, `9157`, `4326`, or `4979`, respectively.
Read point fields with expressions such as `p.x`, `p.srid`, and `p.crs`.
Geographic points also expose `longitude` and `latitude`, and geographic 3D
points expose `height`.

Cartesian distance uses the coordinate units. WGS 84 distance is in meters.
Distance returns null for null inputs or points in different coordinate systems.
Store points as individual node or relationship properties. Lists of points are
available as query expressions and results.

```cypher
WITH point({x: 0, y: 0}) AS origin, point({x: 3, y: 4}) AS endPoint
RETURN point.distance(origin, endPoint) AS distance
```

### CAD geometry and placement

| Function | Result |
|---|---|
| `cadGeometry(json)` | Native model-space CAD geometry from a version 1 JSON string. |
| `affineTransform3(json)` | Native affine placement from a version 1 JSON string. |
| `cadToJson(value)` | Version 1 JSON text from a native CAD geometry or placement. |

Bind JSON strings as ordinary driver parameters. The constructors validate
the envelope and its contents. All three functions propagate null.
Returning a property through `cadToJson` gives the same text representation
across drivers. For the required runtime and complete driver examples, see
the `velr-types` driver guide.

```cypher
CREATE (:Part {
  geometry: cadGeometry('{"version":1,"kind":"bounded_curve","value":{"kind":"polycurve","segments":[{"kind":"line","start":[0,0,0],"end":[2,0,0]}]}}'),
  placement: affineTransform3('{"version":1,"kind":"affine_transform3","value":{"matrix":[[1,0,0,10],[0,1,0,0],[0,0,1,0]]}}')
});
MATCH (p:Part)
RETURN cadToJson(p.geometry) AS geometry, cadToJson(p.placement) AS placement
```

### Numbers and aggregation

| Function | Result |
|---|---|
| `abs(number)` | Absolute value. |
| `ceil(number)`, `floor(number)` | Rounded up or down. |
| `isNaN(number)` | Checks whether a number is `NaN`. Null returns null. |
| `round(number[, precision])` | Rounded value; precision defaults to zero. |
| `rand()` | Random floating-point value. |
| `sign(number)` | Sign of a number. |
| `sqrt(number)` | Square root. |
| `count(*)`, `count(expression)` | Row count or count of non-null values. |
| `sum(expression)`, `avg(expression)` | Sum or average of numeric values. |
| `min(expression)`, `max(expression)` | Minimum or maximum value. |
| `collect(expression)` | Values collected into a list. |
| `percentileDisc(expression, percentile)` | Discrete percentile. |
| `percentileCont(expression, percentile)` | Interpolated percentile. |

Use `DISTINCT` inside an aggregate to remove repeated inputs.
`count()` is accepted as an alias of `count(*)`; prefer `count(*)` for portable
queries. `sum` and `avg` skip nulls and require numeric inputs. Convert numeric
strings explicitly, for example `sum(toFloat(n.amount))`. Both aggregates return
NaN when the inputs contain NaN or contain both positive and negative infinity.
With no non-null inputs, `sum` returns `0` and `avg` returns null.

`sqrt`, `floor`, and `round` accept numbers or null. Incompatible values raise
`TypeError`. All three propagate a NaN input. `round` truncates a finite
floating-point precision toward zero and treats a NaN precision as zero.
Negative resulting precision and infinite precision raise `ArgumentError`.
Integer overflow and integer division or modulo by zero raise `ArithmeticError`.

Percentiles accept finite numbers and NaN as values. They skip nulls and sort
NaN after finite numbers. `percentileDisc` returns NaN if it selects that value,
and `percentileCont` returns NaN if it selects or interpolates with that value.
The percentile argument must be constant within each group and in the inclusive
range `0.0..1.0`. Incompatible types raise `TypeError`, and invalid arguments
raise `ArgumentError`.

```cypher
UNWIND [1, 2, 3] AS value
RETURN count(*) AS count, sum(value) AS total, avg(value) AS average,
       percentileDisc(value, 0.5) AS median, floor(1.8) AS floor,
       round(1.25, 1) AS rounded
```

### Temporal values

| Function | Arguments and result |
|---|---|
| `date`, `time`, `localtime`, `datetime`, `localdatetime` | Construct a value from supported text, a component map, or a compatible temporal value; no arguments selects the current transaction clock. |
| `duration(value)` | Construct a duration from duration text or a component map. |
| `datetime.fromepoch(seconds, nanoseconds)` | Datetime from Unix epoch seconds plus nanoseconds. |
| `datetime.fromepochmillis(milliseconds)` | Datetime from Unix epoch milliseconds. |
| `timestamp()` | Unix epoch milliseconds, constant throughout a statement. |
| `date.realtime()`, `time.realtime()`, `localtime.realtime()`, `datetime.realtime()`, `localdatetime.realtime()` | Current value from the real-time clock. |
| `date.transaction()`, `time.transaction()`, `localtime.transaction()`, `datetime.transaction()`, `localdatetime.transaction()` | Value fixed for the transaction. |
| `date.statement()`, `time.statement()`, `localtime.statement()`, `datetime.statement()`, `localdatetime.statement()` | Value fixed for the statement. |
| `duration.between(a, b)` | Calendar duration between compatible temporal values. |
| `duration.inMonths(a, b)`, `duration.inDays(a, b)`, `duration.inSeconds(a, b)` | Difference expressed in the requested unit. |
| `date.truncate(unit, value, fields)`, `time.truncate(unit, value, fields)`, `localtime.truncate(unit, value, fields)`, `datetime.truncate(unit, value, fields)`, `localdatetime.truncate(unit, value, fields)` | Truncated value with optional component overrides in the required third map argument. |

Temporal component names are case-insensitive. `dayOfWeek` and `weekDay` both
return the ISO weekday, from 1 for Monday to 7 for Sunday. Reading an unknown
component from a temporal value raises an error naming the component.
For truncation, supply `{}` when no overrides are
needed. Named timezones can be passed through a map such as
`datetime({timezone: 'Etc/UTC'})`.

Calendar months and days preserve local calendar behavior, including daylight
saving offset changes. Hours, minutes, and seconds shift an instant by elapsed
time. For a cutoff 30 calendar days ago, use
`datetime({timezone: 'Etc/UTC'}) - duration('P30D')`.

```cypher
RETURN date.truncate('month', date('2026-11-05'), {}) AS month,
       datetime.fromepoch(1, 0).epochSeconds AS seconds
```

## Fulltext and vector search

Fulltext and vector indexes require a file-backed database. Run index DDL and
searches through the driver's normal query APIs. Indexed searches support
`SEARCH` clauses and the `CALL` procedures described below.

### SEARCH clauses

Use `SEARCH` with `MATCH` or `OPTIONAL MATCH` to search a fulltext or vector
index. These forms require Velr 0.2.62 or a later runtime that supports them.
Create the index before querying it. For example, create and query a fulltext
index over a text property:

```cypher
CREATE (:SearchPaper {title: 'Graph databases', category: 'guides'});
CREATE FULLTEXT INDEX searchText IF NOT EXISTS
FOR (p:SearchPaper) ON EACH [p.title];
MATCH (p:SearchPaper)
SEARCH p IN (FULLTEXT INDEX searchText FOR 'graph'
             WITH ANALYZER 'standard' OFFSET 0 LIMIT 10)
SCORE AS score
RETURN p.title AS title, score ORDER BY score DESC
```

For a stored-vector index, pass a numeric list or typed vector with the index's
dimensions. Declare properties used by an inner filter with the index DDL's
`WITH [...]` clause:

```cypher
CREATE (:SearchChunk {text: 'Connected data', category: 'guides', embedding: [1.0, 0.0]});
CREATE VECTOR INDEX searchVector IF NOT EXISTS
FOR (c:SearchChunk) ON (c.embedding) WITH [c.category]
OPTIONS {indexConfig: {dimensions: 2, metric: 'cosine'}};
MATCH (c:SearchChunk)
SEARCH c IN (VECTOR INDEX searchVector FOR [1.0, 0.0]
             WHERE c.category = 'guides' LIMIT 5)
SCORE AS score
RETURN c.text AS text, score ORDER BY score DESC
```

`SCORE AS name` is optional. Its variable must be new in the current scope.
Use `ORDER BY score DESC` when the final output needs score order. `LIMIT` inside
the search bounds candidates; an outer `RETURN ... LIMIT` bounds final rows.

| Option | Contract |
|---|---|
| `FOR expression` | Fulltext takes a query string; vector takes a numeric list or typed vector. It can reference earlier input variables or parameters, but not the searched entity. |
| Index name | Vector uses an identifier, with backticks when needed. Fulltext also accepts a string parameter, as in `FULLTEXT INDEX $index`. |
| `LIMIT expression` | Required integer in `0..2147483647`. Use constants, static expressions, or parameters; it cannot depend on query variables. Zero produces no matches. |
| `SKIP` / `OFFSET expression` | Fulltext only; integer in `0..9223372036854775807`, with the same constant/parameter restriction. Applied before the inner limit. |
| `WITH ANALYZER expression` | Fulltext only. Supports `standard` (default), `standard-no-stop-words`, `default`, `keyword`, `whitespace`, `simple`, and `english`. |
| Inner `WHERE` | Vector only; filters eligible candidates before selecting nearest neighbors. Declare every filtered property with the index's `WITH [...]` clause. |

Inner vector filters support comparisons (`=`, `<`, `<=`, `>`, `>=`), `IN`,
boolean property tests, and `IS NULL` / `IS NOT NULL`, combined with `AND`.
Each property can have one lower and one upper bound, or one equality, `IN`, or
null test. An enclosing `MATCH WHERE`, placed before or after `SEARCH`, filters
the selected candidates afterward and can leave fewer than the requested count.
Fulltext filtering also uses the enclosing `WHERE`.

Cosine `SEARCH` and vector procedure scores are `(1 + cosine) / 2`, clamped to
`0..1`. Euclidean/L2 `SEARCH` scores are `1 / (1 + squaredDistance)`, while
the procedures return `-squaredDistance` for Euclidean/L2. Higher is better.
Dot-product scores are unbounded. Fulltext scores are query-specific and
unnormalized.

A null query value produces no matches. `OPTIONAL MATCH ... SEARCH` preserves
an unmatched input row with null entity and score values. Earlier input rows can
provide query vectors, text, and filter values. Search also works inside
correlated `EXISTS`, `COUNT`, and `CALL` subqueries.

A search pattern contains one node or one relationship hop. Only the searched
element may be named or constrained. Multiple patterns, named paths, shortest
path selectors, and variable-length search patterns are unsupported. Use
additional query clauses to expand or filter the search results.

Query errors identify the invalid index, vector, filter, analyzer, or pagination
value and provide repair guidance. Use `SHOW INDEXES` to check an index's name
and family; choose `VECTOR INDEX` or `FULLTEXT INDEX` accordingly.

For range indexes created by older releases that did not record the declared
label or relationship type, `SHOW INDEXES` returns null for `labelsOrTypes`.
To record the target, recreate the index using its original Cypher declaration.

### Fulltext search

```cypher
CREATE (:Paper {title: 'Graph databases', abstract: 'Connected data'});
CREATE FULLTEXT INDEX paperText IF NOT EXISTS
FOR (n:Paper) ON EACH [n.title, n.abstract];
CALL db.index.fulltext.queryNodes('paperText', 'title:graph')
YIELD node, score
RETURN node, score
```

Search text supports terms, quoted phrases, property scoping (`title:graph`),
`AND`/`OR` and grouping, exclusions (`graph AND NOT draft` or `+graph -draft`), phrase slop
(`"vector search"~2`), term prefixes (`vec*`), phrase prefixes
(`"vector sea"*`), boosts (`title:graph^2.0`), and `*` to match all indexed nodes.
Adjacent terms use `OR`. A field scope applies to the next term or phrase only.
Apostrophes within words can be entered directly; bind search text as a string
parameter. `?` wildcards and term-level fuzzy matching are unsupported.

Fulltext scores are query-specific, unnormalized relevance values. Higher scores
rank results within one result set. Do not compare scores across queries.

### Vector search

```cypher
CREATE (:Chunk {text: 'Connected data', embedding: [0.12, 0.34, 0.56]});
CREATE VECTOR INDEX chunkEmbedding IF NOT EXISTS
FOR (n:Chunk) ON (n.embedding)
OPTIONS {indexConfig: {dimensions: 3, metric: 'cosine'}};
CALL db.index.vector.queryNodes('chunkEmbedding', 10, [0.10, 0.30, 0.50])
YIELD node, score
RETURN node, score
```

Stored-vector indexes use `ON (n.embedding)` and accept numeric query vectors.
For text-to-vector search, register an embedder through the driver and use
`ON EACH [n.title, n.abstract]` with `embedder: 'name'`. The callback receives
selected property values in that order and query text as one unnamed field.
Return one finite vector of the requested dimensions per input, in input order.
Consult the driver reference for callback types and reentrancy restrictions.

| Index option | Aliases | Contract |
|---|---|---|
| `vector.dimensions` | `dimensions` | Required vector width, shared by stored values, embedder outputs, and query vectors. |
| `vector.similarity_function` | `metric`, `similarity_function` | `cosine` (default), `l2`/`euclidean`, or `dot`/`inner_product`/`max_inner_product`. |
| `embedder` | `velr.embedder` | Registered callback name for `ON EACH [...]`; omit for stored-vector indexes. |
| `embedder_fingerprint` | `embedderFingerprint`, `velr.embedder_fingerprint` | Application model/version metadata; does not select or invoke a model. |
| `cache_policy` | `cachePolicy` | `required` retains generated embeddings for recovery; `best_effort` tolerates failures to retain them; `none` requires recomputation for recovery. Defaults to `required` with an embedder and `none` without one. Stored-vector indexes require `none`. |
| `vector.hnsw.m` | — | Integer in `1..512`. Increasing it can improve recall with higher memory, disk usage, and build cost. |
| `vector.hnsw.ef_construction` | — | Integer in `1..3200`. Increasing it can improve index quality with slower builds. |
| `vector.hnsw.ef_search` | — | Integer in `1..3200`, default `64`. Increasing it can improve recall with slower queries. |

Quote dotted option names with backticks inside `indexConfig` maps.
Vector scores depend on the metric. Higher scores are better within each
result set. For cosine indexes, `SEARCH`, `db.index.vector.queryNodes`, and
`db.index.vector.queryRelationships` return scores on the same `0..1` scale as
`vector.similarity.cosine(left, right)`. The function computes exact similarity
without an index. Cosine query vectors require a nonzero component. To migrate a
threshold from a Velr version that returned raw cosine in the procedures,
convert it with `(1 + threshold) / 2`.

A neighbor count of zero returns no candidates. `WHERE` after `YIELD` filters
the selected candidates and can return fewer rows than requested. Searches over
stored-vector indexes see a transaction's own writes. For an embedder-backed
index with pending changes, commit or roll back before searching it.

## Data integration, diagnostics, and maintenance

| Operation | Syntax and prerequisites |
|---|---|
| Query bound Arrow data | `UNWIND BIND('name') AS row`; bind data first through a driver with Arrow support. |
| Inspect indexes | `SHOW INDEXES`; returns index names, families, properties, and options. |
| List node labels | `CALL db.labels() YIELD label RETURN label` |
| List relationship types | `CALL db.relationshipTypes() YIELD relationshipType RETURN relationshipType` |
| List property keys | `CALL db.propertyKeys() YIELD propertyKey RETURN propertyKey` |
| Inspect observed graph shape | `SHOW CURRENT GRAPH SHAPE`; use `YIELD`, `WHERE`, and `RETURN` to select fields, or `YIELD *` for all fields. |
| Inspect a query | `EXPLAIN`, `EXPLAIN ANALYZE`, or the driver's explain API. |
| Apply database migrations | `MIGRATE DATABASE` or the driver's migration API; use a writable connection. Opening a supported older database does not migrate it. |
| Compact a database | `VACUUM DATABASE` or the driver's maintenance API; requires a writable current-schema database outside a transaction. |

Both explain commands return plan diagnostics. Planning may evaluate
intermediate steps in a rollback scope. Graph changes do not persist, even if
an enclosing transaction commits. Traces contain no actual row counts or
execution timings. Use `EXPLAIN` to inspect native procedure calls.

A standalone procedure call accepts `YIELD *`, for example
`CALL db.labels() YIELD *`. Name the output columns explicitly when adding
another clause, as in `CALL db.labels() YIELD label RETURN label`.

The `PROFILE` query prefix and dynamic label or relationship type expressions
using `$(...)` are unsupported.

Driver row caps limit returned rows per result table. They preserve column
metadata when zero, honor a query's `LIMIT`, and do not prevent write effects or
limit execution time. Use query deadlines or cancellation where supported.
Queries can fail when execution starts, a stream advances, or rows are consumed;
handle errors around the complete operation and release results afterward.

With the current runtime, supported older database formats must be explicitly
migrated before graph queries or writes. Opening never migrates automatically.
Use `schema_version()`, `current_schema_version()`, and `needs_migration()` (or
their language equivalents) to inspect compatibility, then migrate on a writable
connection. Schema migration is one-way. An older runtime cannot open a file
whose schema version is newer than it supports. Keep a database backup before
migrating if you need to return to the older runtime. Reopen read-only
connections after migration. Catalog introspection
describes supported catalogs; it does not imply `SHOW FUNCTIONS` or
`SHOW PROCEDURES` support.
