# Bounded SQL over Flower collections

Flower supports single-collection SELECT, named foreign-key INNER and LEFT JOINs,
indexed UPDATE and indexed DELETE.
Read plans and scoped endpoints use the invocation's pinned snapshot, staged
writes, access policies and fuel. Write plans run inside a mutation of the
module that declares them.

Named plans declare a closed parameter object or use `()` for no parameters.
A scoped endpoint also accepts a dynamic `Value` object at execution.
Read plans and endpoints offer `explain_typed`, which returns the access path
and resource ceilings in a `SqlExplain`, with the full response in `raw`.
When a parser diagnostic identifies a location, it reports zero-based UTF-8
byte offsets with an exclusive `end_byte`. An end-of-input span is empty.
Deployment and offline `cargo flower sql-explain` report the named plan and
byte range for syntax errors. Statement-size and token-count errors have no
span. Evaluator budget errors identify the
exhausted dimension in `details.budget`.

## Indexed writes inside a Rust mutation

Register a separate typed plan and its wrapping mutation in the module's `App`.
The [compiled tasks example](web/docs/examples/snippets/src/collections.rs)
uses the existing `by_project` index to reassign or remove a project’s tasks.
Both mutations maintain the `by_owner_due` index.

```rust
use flower_sdk::{FlowerType, MutationCtx, Result, SqlBudget, SqlWrite, mutation};

#[derive(FlowerType)]
pub struct Reassign { pub project: String, pub new_owner: String }

pub static REASSIGN: SqlWrite<Reassign> = SqlWrite::new(
    "tasks.reassign",
    "UPDATE tasks SET owner = :new_owner WHERE project = :project",
    SqlBudget::new(256, 1_048_576, 1_000_000), 128,
);

#[mutation(http)]
pub fn reassign_tasks(ctx: &mut MutationCtx<'_, '_>, project: String, new_owner: String)
    -> Result<u32>
{
    REASSIGN.run(ctx, &Reassign { project, new_owner })
}
```

The removal uses the same index and its own target ceiling.

```rust
#[derive(FlowerType)]
pub struct ProjectFilter { pub project: String }

pub static REMOVE: SqlWrite<ProjectFilter> = SqlWrite::new(
    "tasks.remove", "DELETE FROM tasks WHERE project = :project",
    SqlBudget::new(256, 1_048_576, 1_000_000), 128,
);

#[mutation(http)]
pub fn remove_tasks(ctx: &mut MutationCtx<'_, '_>, project: String) -> Result<u32> {
    REMOVE.run(ctx, &ProjectFilter { project })
}
```

The host binds a single local collection at deployment. WHERE must prove
primary-key equality or equality on **every** component of a supported index.
A numeric secondary-index component is eligible when its literal or the
declared parameter type excludes zero. Flower stores signed zeros separately,
and both can match SQL zero. Collection bounds alone cannot prove an exact match because redeployment
can narrow a field's type while retaining rows written under the earlier schema.
Write planning remains conservative for numeric primary keys and numeric tuple
components. These selectors require another eligible equality. An equality to
NULL still proves an empty selection. Decimal integer strings also lack an
exact byte-equality proof.
Each index name on the target collection must identify a single list of
components. Additional predicates run on the policy-visible row, with the
same NULL semantics as SELECT. A partial composite prefix alone, a collection scan, joins
and subqueries fail deployment. SET accepts a list of distinct stored,
top-level fields and a named parameter or literal per field. The primary key is
immutable. Parameter types must fit the target schema, including nullability,
bounds and structural constraints. The host compiles parameter patterns and,
for UPDATE, the collection's key and value patterns at deployment. UPDATE
checks the entire resulting row, including untouched fields and the stored
key, against the active schema. An unchanged field can therefore cause a
schema error after redeployment. DELETE can still remove that row under its
ordinary admission rules. A plan admits up to 64 patterns of at most 4 KiB
each with 1 MiB of compiled automata. Unsupported
patterns fail deployment.

`run` returns the number of distinct visible rows directly matched and admitted
by the successful statement. An empty selection returns zero and an unchanged
assignment counts once. Cascaded deletes, set-null updates, retention hooks
and triggers do not add to the count. DELETE uses ordinary deletion and runs
the collection’s retention hooks during settlement. Incoming references apply
their declared restrict, cascade or set-null policy. SET NULL preserves the
stored bytes of other fields, including indexed numeric fields. Composite
field references use the exact stored tuple components. Key-prefix
references compare whole canonical components, including the sign of a numeric
zero. Reverse lookups seek the tuple prefix and the exact parent key. This
lookup consumes invocation fuel. A deferred restrict failure
rejects the mutation even if the statement has returned a count to Rust.
The direct target ceiling counts the matched parents. When resolving a SQL
deletion, probes of referencing children and the bytes retained for those
probes use the remaining invocation fuel. Cascaded deletes carry this accounting
through later settlement rounds. Watches observe the committed result. A keyed
retry replays the original count.
The host freezes targets in canonical key-byte order before staging the first
change. Within each settlement round, triggers process changed rows in journal
order, once per row and final image. A failed explicit settle rolls back its
callback effects. Rolling back a nested call also restores the pending trigger
and retention work for writes that preceded it. Selection sees earlier writes
in the same mutation. A missing key or empty index bucket registers a read
dependency for conflict detection.
Each target goes through the operation’s ordinary admission and index
maintenance. UPDATE checks field policies and validates the resulting row.
Untargeted hidden fields retain their stored values.

Candidates count physical committed and staged entries, including hidden rows
and entries shadowed by the overlay. The fourth argument bounds distinct
targets from 1 through the candidate ceiling, inclusive. Temporary key lists,
input, updated rows and old/new secondary index entries consume the logical
byte and work budgets. If escaped strings or formatted numbers make an
UPDATE row larger on the wire than its reservation, the host charges the
extra bytes as it encodes the row. Exceeding a statement ceiling returns
`SQL_BUDGET`. A caught statement failure discards the whole batch and retains
outside writes, dependencies and fuel charges.
Fatal invocation errors abort the mutation. Settlement sees the entire batch.
The preparation/replication path checks the final encoded transaction patch
against the process limit (32 MiB by default), including downstream effects.
Local direct execution does not encode a patch. Both paths enforce the SQL
budgets and commit all staged effects atomically. Commit-time constraints can
still reject the mutation after `run` succeeds.

`SqlWrite::explain` is read-only. Write declarations live in the existing
`sql` manifest array with `kind: "write"` and `targets`. The host accepts only
a declared plan name, parameters and an explain flag on operation `0x57`.
The read operations and request-time endpoints continue to accept only SELECT.

## Request-time SQL through a module query

Declare one capability with fixed collections and ceilings, then expose it with
an ordinary module query. SQL text and parameter values may change on every call:

```rust
use flower_sdk::{App, QueryCtx, Result, SqlBudget, SqlEndpoint, Value, query};

static SQL_ENDPOINT: SqlEndpoint = SqlEndpoint::new(
    "orders.sql", &[Orders::NAME],
    SqlBudget::scan(1_000, 1_048_576, 1_000_000),
);

#[query(http)]
pub fn sql(ctx: &mut QueryCtx<'_, '_>, statement: String,
           params: Value) -> Result<Vec<Value>> {
    SQL_ENDPOINT.run(ctx, &statement, &params)
}

static APP: App = App::new(&[&Orders, &SQL_ENDPOINT, &SQL]);
```

The [sql-queries example](examples/sql-queries/src/lib.rs) includes this endpoint,
its `sql` query and a separate `sql_explain` query. Build/deploy the module once;
then call it through the normal query interface:

```console
cargo flower call --db demo --module shop --name sql --args '{"statement":"SELECT _key AS id, total FROM orders WHERE owner = :owner AND total >= :min_total ORDER BY total DESC LIMIT 20","params":{"owner":"ada","min_total":"100"}}'
```

`run` returns projected JSON objects (`Vec<Value>`). `run_as::<Row>` optionally
decodes them into a `FlowerType` contract. `explain(ctx, statement, params)` binds
the supplied statement and parameters without reading rows. It reports binding
work, the endpoint's configured ceilings, and the plan's remaining execution
ceilings. The example exposes this through the ordinary `sql_explain` query.

Each endpoint is listed in `App`. Its manifest declaration is
`sql_endpoints: [{name, collections, candidates, bytes, work, allow_scan?}]`.
Deployment validates a nonempty, unique allowlist of 1–64 declared local
collections and positive ceilings. The host reads scope and limits from that
declaration; they are not query arguments. A same-named SDK handle with altered
fields cannot widen the deployed capability. There is no cross-module source or
raw namespace access. `SqlEndpoint::require_index()` rejects individual requests
that lack a proven point/index-equality path.

Parameters are an object with exactly the names used by the statement (at most
64), or `null`/`{}` when there are none. Values supply their initial logical types;
comparisons with columns refine them. Decimal-column comparisons require decimal
strings and preserve the full integer range. Ordinary numeric comparisons do not
inherit a column's min/max constraints. SQL parameters may be NULL, and conflicting
column type contexts fail binding. There is no string interpolation or implicit
string-to-number conversion. Result types follow the projection. Missing/redacted
members stay omitted. Request-owned maps and ASTs are dropped after execution;
no per-request static schema allocations are leaked.

The wrapping query chooses HTTP exposure and authorization. Execution inherits
the containing invocation's principal, collection policies, snapshot, staged
writes, dependencies and shared fuel. Binding costs SQL/parameter work before
reading rows, and reduces the endpoint's remaining execution budget. The 16KiB
statement/parser limits and current read-only single-collection dialect apply.
The SDK endpoint itself does not create an HTTP alias or an administrative SQL
route. Named typed plans remain useful for a stable application contract.

## Named typed plans

See the buildable [sql-queries example](examples/sql-queries/src/lib.rs).
Parameters and result rows are explicit `FlowerType` contracts:

```rust
#[collection(name = "orders", key = String, value = Order,
             index(name = "by_owner_status", fields(owner, status)))]
pub struct Orders;

#[derive(FlowerType)]
pub struct OpenOrdersParams {
    pub owner: String,
    pub min_total: DecimalI64,
    pub limit: u32,
}

#[derive(FlowerType)]
pub struct OpenOrder {
    pub id: String,
    pub total: DecimalI64,
}

static OPEN_ORDERS_PLAN: SqlQuery<OpenOrdersParams, OpenOrder> = SqlQuery::new(
    "orders.open",
    "SELECT _key AS id, total FROM orders
     WHERE owner = :owner AND status = 'open' AND total >= :min_total
     ORDER BY total DESC, _key ASC LIMIT :limit",
    SqlBudget::scan(1_000, 1_048_576, 1_000_000),
).require_index();

#[query(http)]
pub fn open_orders(ctx: &mut QueryCtx<'_, '_>, owner: String,
                   min_total: DecimalI64, limit: u32) -> Result<Vec<OpenOrder>> {
    OPEN_ORDERS_PLAN.run(ctx, &OpenOrdersParams { owner, min_total, limit })
}

static APP: App = App::new(&[&Orders, &OPEN_ORDERS_PLAN, &OPEN_ORDERS]);
```

List the plan and collection in `App`; listing the query alone does not register
its plan. `SqlQuery<P, R>` is both a component and a typed handle. It works from
queries, mutations and derived computations through `ReadCtx`.

The manifest carries `sql: [{name, statement, params, row, candidates, bytes,
work, allow_scan?}]`. Deployment parses and binds each statement against the local collection
catalog, rejects unknown fields and parameters, checks comparisons and result
contracts, and retains the bound plan. A new deployment rebinds it. Names are
nonempty and unique within the module. Calls send only `[name, params, explain]`
through `HostOp::Sql` (35); runtime SQL text and caller-supplied IR are refused.
No macro assumes it can discover another module's collection declarations or
invent a module-visible row type from an expression's expected Rust type.

`require_index()` emits `allow_scan: false` and makes deployment fail if no safe
primary-key or secondary-index path exists. Omitting this option permits bounded
scan fallback; the explicit candidate, byte and work budgets still apply.

Inspect a deployed plan with `OPEN_ORDERS_PLAN.explain(ctx)`, or inspect its
manifest offline:

```console
cargo flower sql-explain --manifest .flower/sql-queries.manifest.json --plan orders.open
```

`EXPLAIN` version 2 reports the selected path, index name/equality fields,
logical sort, dependency scope and probe ceilings without showing parameter or
sort values. Primary-key access reports `input_bound_proven: true` and a
`candidate_bound` of one for a String key. A numeric or tuple key can have
several physical encodings. Equality buckets and scans have no proven candidate bound. Explaining
a plan does not read collection rows.

## Named foreign-key joins

The `sql-queries` guest exposes two watchable Rust queries, `project_tasks` (INNER)
and `all_project_tasks` (LEFT).
Tasks are publicly readable in this example. The caller can create or update
only its own tasks and projects, and an update preserves the owner.
Each task has a nullable String reference to `projects`. The catalog declares
`reference(target = Projects, fields(project), on_delete = cascade)` and the
covering `by_project` index. A separate `by_owner` equality index drives this plan.

```sql
SELECT t.title AS task_title, p.name AS project_name
FROM tasks AS t INNER JOIN projects AS p ON t.project = p._key
WHERE t.owner = :owner ORDER BY t._key ASC LIMIT :limit
```

Declare the statement as `SqlQuery<TaskFilter, ProjectTask>`, register it with
`#[component]`, and call `run(ctx, &TaskFilter { owner, limit })` from a
`#[query(http)]`. The complete definitions and mutations are in the
[buildable guest](examples/sql-queries/src/lib.rs). Subscribe through
`POST /v1/watch` using the same arguments as for `POST /v1/query`.

- Name two distinct local collections. An explicit `AS` replaces a source's
  name in expressions. Qualify every column, including `_key`, with its visible
  source name. Select individual columns with unique output names. Either operand
  order in `ON` is accepted. A declared single-field String reference to the
  right String primary key is required. Deployment checks the current schema,
  reference and indexes again on redeployment.
- The left point, equality-bucket or bounded scan supplies the candidates.
  `require_index()` applies to that access. The engine reads each distinct
  visible non-null foreign key by primary key at the same snapshot, including
  staged writes. The per-evaluation cache also remembers misses and denied
  parents. Its entry count is bounded by the left candidate ceiling.
- With INNER each visible task with a visible parent yields one candidate for
  `WHERE`, even when multiple tasks share the parent. A null, missing or hidden
  reference, or a missing or hidden parent, yields no match. A readable parent
  with a masked name **does** match. The name is omitted in JSON. Declare that
  result field as `Omittable<String>` so a Rust query can return it. Ties in
  logical ordering break on the left primary key.
- Replace `INNER JOIN` with `LEFT JOIN` to keep a visible task whose reference
  is null, absent or masked, or whose parent is absent or unreadable. The
  extended right side yields explicit SQL NULL for every right expression,
  including `p._key` and nested field paths. A visible parent still matches
  when a requested field is absent or masked. For the name in this example,
  `Omittable<Option<String>>` decodes a visible name as `Present(Some(name))`,
  the name of an unmatched project as `Present(None)`, and a masked name
  on a matched project as `Missing`. A projected right String key takes
  `Option<String>`.
- LEFT applies `WHERE` after the match or null extension. For example,
  `WHERE t.owner = :owner AND p.name = :name` excludes unmatched tasks.
  `WHERE t.owner = :owner AND p.name IS NULL` includes unmatched tasks; an
  absent or masked name on a visible parent gives UNKNOWN and is filtered out. Ordering, the left-key
  tie-breaker and LIMIT then apply to the surviving rows. A parent hidden
  from the caller exposes neither its key nor a different diagnostic.
  Reaching a resource ceiling fails the entire evaluation.
- The byte and work ceilings include parent data and probes, per-entry
  allowances, policy reads and intermediate results. They apply before output
  truncation. A JOIN checks that a policy lookup key fits, including JSON
  escaping and tuple framing, before retaining its address. If the key fits
  but the stored row exceeds the budget, the certificate still observes the
  row, so reducing its size can repair the result. EXPLAIN keeps the left access and
  adds `join` with the operator, collection, foreign key, primary-key access,
  dependency scope and maximum distinct keys and record probes. These are
  upper bounds calculated without reading the data. Record-probe counts describe
  the two source access paths. Additional policy lookups such as `stored` or
  `readable` consume the shared byte, work and invocation fuel budgets.
- The certificate records the driving access, the right keys it probes and
  policy reads. Renaming a parent therefore refreshes the watch even without a
  write to a task. An unrelated project leaves a precise certificate valid.
  Above 4,096 dependencies the watch uses broad database invalidation. It
  still responds to clocks and managed-key changes observed by the query or
  its policies. If a derived value remains unexplored, either event can wake
  the watch. A watch that read only ordinary records keeps its original clock schedule.
- Request-time endpoints accept single-collection statements only, including
  EXPLAIN. Chained joins, secondary-key targets and cross-module joins are
  outside this dialect.

## Implemented dialect

One statement has this shape:

```sql
SELECT expression [AS column], ... | *
FROM local_collection [AS left_alias] [{INNER | LEFT} JOIN right_collection [AS right_alias] ON foreign_key = right_key]
[WHERE predicate]
[ORDER BY expression [ASC | DESC], ...]
LIMIT positive_integer_or_named_parameter
```

- Expressions: schema-bound field paths, tuple elements (`_key[0]`), `_key`,
  `:named_parameters`, finite numeric literals, SQL strings with doubled quotes,
  booleans and `NULL`. Constants and tuple-element projections require `AS`.
- Predicates: `=`, `!=`, `<>`, `<`, `<=`, `>`, `>=`, `IS NULL`, `IS NOT NULL`,
  parentheses, `NOT`, `AND`, `OR`, with their usual precedence.
- Projection aliases are output names. Sort expressions name source fields or
  parameters, rather than referring to projection aliases.
- Keywords ignore case. Collection names, wire fields and parameters retain
  their exact case. Quoted identifiers and SQL comments are not supported.
- Bounded reads require a total `LIMIT` in `1..=10_000`. Named paginated reads also accept `LIMIT ALL`. There is no `OFFSET`.
  A bounded `run` returns a complete `Vec<R>` at one snapshot.
- Parameters form a closed object, with required members; nullable members may
  carry explicit `NULL`. Use `()` when a plan has no parameters. Unknown,
  omitted, mistyped or out-of-range parameters fail before collection scanning.
- The row contract is a closed object with exactly the projected column names.
  `SELECT *` expands the collection's object fields, excluding the synthetic key.
  SQL reserves `_key`; a collection with a stored member of that name is refused.

Unsupported SELECT syntax fails deployment. This includes qualified/cross-module
sources, arbitrary joins, functions, arithmetic, `IN`, `BETWEEN`, `LIKE`, `DISTINCT`,
aggregates, grouping, subqueries, CTEs, unions, windows and additional statements.
Parser ceilings are 16KiB, 2,048 tokens, 128 predicate nodes, nesting/path depth
32, 64 projected columns and eight sort expressions.

## Access planning

The planner extracts field/literal or field/parameter equality from required
`AND` conjuncts, including reversed operands. An equality inside `OR` or `NOT`
does not select an access path. Every candidate still passes the full predicate
after redaction, and sorting/limiting stays in logical value order.

1. A whole-key equality selects primary-key access when the planner can
   enumerate the stored encodings. Scalar strings/enums, booleans and numbers qualify,
   as do tuples of those types. Decimal keys, including decimal tuple elements,
   keep the scan path because distinct strings such as `"07"` and `"7"` compare
   equal numerically. Each physical key yields at most one candidate. A staged
   replacement or deletion takes precedence over its committed row.
2. A secondary index qualifies only when **every** component has a
   required equality, with string/enum, boolean or numeric logical types.
   Decimal and JSON components are excluded. NULL equality parameters yield an
   empty result. This coverage proof works for optional/nullable fields too:
   missing or null components cannot satisfy their required equality. A partial
   prefix is not sufficient, even if the trailing schema fields are required.
3. Point lookups take priority. When several complete equality indexes qualify,
   the index name breaks ties deterministically, independently of catalog order.
   SQL considers indexes with at most 64 components. Otherwise it selects the
   explicit bounded scan, or rejects deployment for `require_index()`.

An integer argument, assignment or projected result must be mathematically
integral, exactly representable in its numeric wire type and within its own
declared bounds. Validation uses the original JSON number in a typed method
argument or key, including JSON supplied to `cargo flower call` and
`cargo flower transaction`. SQL also checks the exact source token for an
integer equality or assignment. A comparison can select an exactly represented
integer outside the column's current bounds, which lets it find rows written
before a schema narrowing. For example,
`1.9999999999999999999` fails an integer contract even though binary64 rounds
it to 2. `DecimalI64` and `DecimalU64` carry the complete 64-bit ranges as
decimal strings. Numeric inputs to a `Number` or untyped JSON argument round
once to finite binary64. A dynamic parameter supplied as a guest `Value` has
already crossed that boundary. A JavaScript number likewise carries only its
binary64 value. The browser SDK emits the exact integer held by that value
when its magnitude exceeds the safe integer range.

A typed number's canonical key round-trips to the same bits at every magnitude.
SQL point lookup on a nonzero scalar uses one physical probe. The text
`1.9999999999999996170` selects the binary64 value two representable steps
below 2 in a Number collection. Indexed reads and scans apply the same visible
predicate and logical ordering to that value.

Flower stores numeric `-0` and `0` with different bytes. SQL treats them as
equal and probes both forms in primary keys and equality indexes. With two zero
components it probes four combinations. The probes share the same budgets and
record dependencies even for empty buckets or missing keys. String foreign
keys still take one probe per distinct parent. A schema change can leave older
records in place. A historical key of a different type, including a tuple with
a different component type, compares unequal to a numeric selector. If a
predicate needs an ordering and its stored operands cannot be compared (for
example, an old String key against a Number bound), the comparison yields
UNKNOWN. A malformed historical decimal also yields UNKNOWN in a decimal
comparison. Equality lookups account for zeros inside stored JSON arrays and
objects when the selector can match historical data. EXPLAIN uses the plan
ceilings if the parameter contract leaves the number of zeros unbounded. If
the current field type is NULL and the parameter is decimal, the comparison
uses the parameter's numeric semantics. Old values such as `"07"` and `"7"`
can both match. This predicate needs a bounded scan or an index selected by
another required condition.

Nonunique equality buckets can be arbitrarily large. Their physical committed
and staged entries must fit the candidate cap before any row/predicate is
filtered. `EXPLAIN` reports the maximum index seeks and record probes.
Exhaustion fails the evaluation. The engine keeps the planned access path.
Newly deployed indexes are backfilled before
the new plan activates. Removing an index rebinds/revalidates plans and fails
deployment if it would leave a required indexed plan without a safe path.

### Numeric key storage and measurement

The guest passes a Number in its binary value representation. A record key stores
its canonical JSON inside the existing length prefix. This keeps collection and
index iteration order, cursor addresses and the ability to read an older key shape
after a schema redeployment. The row value encoding stays unchanged.

The table gives mean record bytes including database and collection framing,
and median microseconds per point read or replacement on in-memory redb
with median absolute deviation. The measurements compare the integrated base
with the initial exactness fix
(`c6893d533c0f`), before all string and null operands switched to direct binary
transport. The final ABI also removes two JSON quote bytes from an unescaped
string key such as the text and DecimalU64 cases below.
The release benchmark ran on Apple M4 with
Rust 1.99.1, with 64 keys per corpus, six alternating pairs of processes
and nine timed samples per process. Each write commits 64 replacements.
Both revisions read back the expected values on these corpora.

| Corpus | Record bytes | Get before | Get after | Set before | Set after |
|---|---:|---:|---:|---:|---:|
| Small integer | 15.86 | 2.12 ± 0.02 | 1.83 ± 0.01 | 5.78 ± 0.26 | 4.36 ± 0.24 |
| Large integer | 30.00 | 2.30 ± 0.03 | 1.90 ± 0.01 | 6.03 ± 0.47 | 4.61 ± 0.28 |
| DecimalU64 | 36.00 | 2.41 ± 0.03 | 2.09 ± 0.02 | 6.02 ± 0.16 | 4.90 ± 0.25 |
| Number | 28.86 | 2.41 ± 0.03 | 1.96 ± 0.02 | 6.07 ± 0.31 | 4.54 ± 0.30 |
| (integer, Number) | 33.72 | 2.82 ± 0.04 | 2.30 ± 0.06 | 7.19 ± 0.51 | 5.62 ± 0.54 |
| String | 25.00 | 4.29 ± 1.91 | 2.04 ± 0.07 | 6.71 ± 0.63 | 5.30 ± 0.85 |

A schema-specific prototype used 8 bytes for a binary64, and a signed-magnitude
varint for small integers. Including record framing, that gave 22 bytes for
the Number corpus, 15.02 for small integers and 23.02 for the tuple. The
generic binary ABI would take 23, 23 and 37 bytes respectively. Those
encodings change the bytes and lengths used for range order, and the
specialized tuple also needs its schema to decode.

The benchmark is in `crates/flower-engine/tests/numeric_key_bench.rs`. Copy it
to the integrated base (`c7dc779cfed2`) and run it in both checkouts. Add `FLOWER_BENCH_MEMORY=1`
to measure in-memory redb. The default measures a durable file with warm pages.

```sh
cargo test --release --locked -p flower-engine --test numeric_key_bench -- --ignored --nocapture --test-threads=1
```

## Logical types and order

The ordinary native index order remains canonical-JSON **length then bytes**, and still omits
missing and null components. It is not SQL order. SQL's executor uses its own
logical comparisons, including for `_key` and deterministic ties:

- Numbers compare numerically, strings by UTF-8 byte order, booleans false first.
  Scalar/tuple keys are ordered by their schemas, recursively for tuples.
- `DecimalI64` and `DecimalU64` have explicit `decimal_i64` and `decimal_u64`
  schemas. Their wire values remain decimal strings. Comparisons cover the full
  integer range exactly, without converting through floating point. Signed and
  unsigned decimal types are distinct; use a matching typed parameter rather
  than a numeric or string literal in decimal predicates.
- The new schema validates decimal syntax and range. Existing manifests whose
  schema says `string` retain string semantics; old bytes are not reinterpreted
  as decimal metadata. Redeploying a decimal schema is an explicit contract change.
- Explicit `NULL` sorts first ascending and last descending. Missing/redacted
  sort values share that position. `_key ASC` breaks all remaining ties, including
  when an explicit sort uses descending order. Without `ORDER BY`, keys sort in
  logical ascending order, independent of storage scan order.
  When distinct stored keys compare equal, their canonical JSON bytes break
  the remaining tie. Examples include numeric `-0` and `0`, tuples containing
  them, and decimal strings `"07"` and `"7"` admitted by an earlier schema.
- JSON objects and arrays permit equality where their contracts match, but have
  no SQL order. Ordered tuple keys must have ordered element types.

Missing and redacted members cannot be distinguished on the existing read wire;
both are absent. Predicates involving absent values evaluate to `UNKNOWN`,
including `IS NULL` and its negation. Explicit null satisfies `IS NULL`, but
ordinary comparisons involving it are `UNKNOWN`. Boolean operations use
three-valued logic; `WHERE` keeps only `TRUE`. An absent projection stays absent,
and an explicit null stays null. A null parent propagates null through a nested
path; an absent parent propagates absence.

## Policy equivalence is a planning requirement

The host applies the same row visibility and field redaction as an ordinary
collection scan, **before** SQL predicates, projection and ordering. SQL runs with
the authority of the containing invocation. Derived invocations keep Flower's
existing definer semantics; an invoker query does not acquire them by using SQL.

For a single-collection plan with an access policy, value projections must be
optional in the result contract. In a join this check applies independently
to each source with a field read policy that may redact a value. A row-only
policy can hide the entire match while keeping visible rows’ required fields.
Use `Omittable<T>` (or `Omittable<Option<T>>`) when returning those rows from a
typed query: it re-encodes absence correctly. `Field<T>` can decode a redacted
read internally, but its existing checked encoding rejects redacted values.
The key remains available on visible rows.

Index access selects raw candidates, then uses ordinary row/field policy with
no native range-field suppression. The full required equality for every indexed
component proves coverage: a redacted predicate field cannot become `TRUE`, and
missing/NULL fields cannot satisfy the equality. Hidden sort/projection fields
do not suppress otherwise visible rows. This preserves scan/filter/sort results
without relying on the native range operation's extra index-field visibility
guard. The ordinary bounded evaluator scans for logical range ordering and incomplete index prefixes. Ranked page invocations have their own order proof.

The same rule excludes automatic reuse of definer-maintained aggregates. Matching
`GROUP BY` columns is insufficient: input predicates, row policies, field
visibility, null handling, authority and maintenance semantics must all match.

## Resource and dependency contracts

`SqlBudget::scan(candidates, bytes, work)` supplies explicit ceilings and permits
a bounded scan fallback. `require_index()` removes that permission. `LIMIT`
never bounds input work: all candidates of the selected path must be considered
before applying it, because key and sort order are logical rather than storage
order.

- **Candidates** count physical committed rows and staged record entries for a
  full scan, or committed/staged index entries for an equality bucket, including
  hidden rows, rejected predicates, overwritten records and staged deletions.
  One additional non-decoding probe detects overflow. Ceilings are conservative:
  a staged replacement counts alongside its committed version. The host reserves
  the declared candidate count from shared fuel, including on failed scans.
  An indexed equality reserves twice that count for entry/record probes, plus
  one seek per physical bucket. Each primary-key probe costs one unit and
  checks the overlay before the committed record.
- **Bytes** bound decoded scan payloads and per-row framing allowances, plus
  parameter, projected-row, key and sort payloads. Primary keys and index
  components must fit after canonical JSON escaping, before the host encodes
  them. A selector too large to probe creates no dependency on that address.
  A probed record whose value is too large still creates a dependency.
  Stored expansion lengths are
  checked before decompression, and staged lengths before copying. This is a
  logical retained-byte budget, not an exact allocator/RSS measurement; row and
  expression ceilings also bound object/container overhead. Defaults are never
  inferred from `LIMIT`.
- **Work** charges decoded input/metadata bytes even for hidden or rejected
  rows, followed by expression steps, value bytes/nodes inspected by comparisons,
  projection input and fallible sorting. Work shares the invocation's remaining
  fuel, including failures. Input reads are restricted by remaining work/fuel
  before decompression. Sorting stops when its budget is exhausted. Host
  policies also charge shared invocation fuel. A single-source input-gathering
  failure charges the plan's full work ceiling. A JOIN that fails while
  gathering its left input charges the bounded input allowance up to the
  remaining fuel. A rejected JOIN expression charges at most the SQL work
  ceiling. The guest can catch `SQL_BUDGET` and use its remaining fuel. Actual
  exhaustion of the invocation's fuel still terminates the call.
- Maximum declarations are 10,000 candidates, 64MiB and 10,000,000 work units.
  `SQL_BUDGET` fails the statement without returning partial rows. Invalid
  syntax or binding in a named plan rejects deployment with `invalid_manifest`.
  At a request-time endpoint these failures use `SQL_INVALID`. Parameter
  contract failures use `INVALID_ARGUMENT`.

Full scans record a whole-collection dependency. Primary-key reads observe
each physical key probed, including absence. Equality reads record each
probed index bucket and record. Entering or leaving a bucket invalidates the result, as does a
change to a non-indexed projected/predicate field. Other buckets do not invalidate
it unless a policy lookup observes them. Dependencies are registered before reads,
so cached budget failures repair when relevant data changes. A selector whose
encoded key already exceeds the ceiling fails before any lookup and records no
data dependency. A required selector with a NULL value can produce an empty
result without observing collection data. No path
narrows its dependency by output limit. Policy lookups retain their own
dependencies. Reads see staged inserts, replacements, index-bucket moves and
deletions at the same pinned snapshot as the rest of the invocation.

Implementation locations: `flower-sdk/src/sql.rs` declares handles and manifests;
`flower-sql` parses, binds, explains and evaluates; `flower-engine/src/host/sql.rs`
executes reads and `host/sql/write.rs` stages writes. The engine manifest loader
rebinds named plans at deployment.

## Page a declared SELECT

A public query can opt in by calling `SqlQuery::page(ctx, &params)` and
returning its projected rows. The query's regular method authorization and
guest code still run. The server checks its captured plan, bindings and
returned rows. A plan name alone grants no HTTP access. Existing bounded
`run` calls and request-time SQL endpoints retain their original semantics.

Declare a ranked composite index on the equality partition and the ordered
field. The primary key is the final tie breaker.

```rust
#[collection(name = "parcels", key = String, value = Parcel,
    index(name = "by_route", fields(org, driver, priority), ranked))]
pub struct Parcels;
```

The operator CLI reports the rank capability on the declared index in
`contract inspect` and `contract diff`. Each index name must be unique
within its collection on a new deployment. Collection and index names reserve
NUL as their storage namespace separator.

```sql
SELECT _key AS id, priority, label FROM parcels
WHERE org = :org AND driver = :driver
ORDER BY priority ASC, _key ASC LIMIT 10000
```

The example checks the requested organization and courier against the
authenticated principal before evaluating SQL. The public method must authorize
the entire requested result. A guest check such as `rows.iter().all(is_mine)`
sees only one window and cannot establish access to other matching rows or
their count. The engine verifies that the guest returns the captured SQL page
unchanged, including row order and field values. Collection read rules and
field masks still apply.

Each ranked index has up to seven String or enum equality fields followed by
one ordered field. The plan needs a required equality on each partition field.
A NULL equality has no matches. The ordered field can be a string, enum,
boolean, integer, finite binary64 number, `DecimalI64` or `DecimalU64`.
Missing and NULL sort values come first in ascending order and last in
descending order. Signed numeric zeros tie. The decoded String primary key
breaks each tie. Both columns independently support ASC and DESC. Omitting
the key from ORDER BY implies an ascending tie breaker, including after a
descending sort. The supported ORDER BY list contains exactly the indexed
sort field, optionally followed by `_key`. [Deployed example](examples/sql-pagination/guest/src/lib.rs)

### Choose the read contract

| Call | What the answer means | State between calls |
| --- | --- | --- |
| Moving keyset | Rows strictly after the previous total key on the newest fenced read, up to the remaining SQL limit | Encrypted client continuation |
| Numbered read or watch | Page N of the **current** authorized and globally limited result, with exact count | A live watch retains the active window and connection state |
| Optimistic export | Every page of a successful attempt belongs to the opening result | Encrypted client continuation and a provisional client sink |

The sequential cursor stores an exclusive position in query order and still
works after that record is deleted. A delivered row that moves after the saved
key can appear again. A pending row moved to or before the key can be skipped.
The SQL LIMIT bounds the whole traversal and the page size bounds each call.
Named single-collection plans can use `LIMIT ALL` for more than 10,000 rows.
It requires a paginated invocation.

**Numbered pages.** The planner needs proof that the bound WHERE equalities,
collection policy and visibility of the partition fields account for every
member of the indexed range. The sort field must preserve its indexed value.
Conditional masks on projected fields still apply. The number of results is
the smaller of the partition's transactional count and the SQL LIMIT.
A rank lookup descends by subtree counts to the first requested row. A
short last page is complete when fewer than the requested number of rows
remain. Numbered responses require a total at most 2⁵³ − 1 so clients can
represent all counts and page numbers exactly. A residual predicate or row
policy lacking this whole-range proof makes exact numbered pagination
unavailable.

**Sequential pages.** If the physical order is proven, a residual WHERE or a
row/key-dependent policy can still be evaluated candidate by candidate. For
matching directions, the engine seeks by key without requesting a total.
With mixed directions it uses internal counts to locate the boundary and
fetch ordered windows. A sparse filter can require several such windows.
After filling a residual page, the engine checks visibility and the predicate
until it finds one more match, reaches the physical end, or exhausts a
budget. It skips this check when the SQL LIMIT has been reached. The check
does not project the next row or advance the returned cursor past the last
delivered row. A final sequential page can therefore be full. A refusal to
prove completion or continuation delivers no partial page. Joins have no
paginated plan. [Execution costs](crates/flower-bench/pagination/storage.md#residual-continuation-costs)

POST `/v1/page` accepts the ordinary call fields (`db`, `module`, HTTP alias
`name`, `args` and credentials). Supply `mode` ("moving", "export" or
"numbered"), `page_size` (1–256) and either an optional opaque `cursor` for a
sequential call or a one-based `page` up to 2⁵³ − 1 for a numbered call. Each
successful page includes `history`, `revision` and `rows`. Sequential replies
include `done` and `cursor`. Only the final successful export response validates
publication. An HTTP failure carries no page. A trusted operator can request
`x-flower-page-explain: 1` for the plan, rank eligibility and actual examined
candidate, node and byte counters. Diagnostics are omitted from ordinary
tenant responses. The `pagination` flag in the static `sql-explain` report
refers to the ordinary bounded evaluator. The page endpoint establishes the
actual capability using the deployed index, its readiness and the caller's
visibility in the same read as the result. [Protocol schema](crates/flower-protocol/schema/v1.schema.json)

`/v1/watch-page` accepts a numbered request through the watch SSE protocol.
A full snapshot establishes the baseline. A negotiated patch applies to that
whole baseline, including `total`, `page_count`, `page`, `page_size`,
`has_previous`, `has_next` and ordered rows. On a missing base or reconnect the
receiver opens a fresh subscription for a full window. The displayed revision
identifies the read that last established or visibly changed this model.
The watch tracks membership and order across the indexed partition and
observes the records read for the window. An off-screen move or count change
can replace the window even when none of its earlier rows were edited.
Unchanged models produce no revision-only events. Each subscriber presents
its own credentials again before delivery, including when a shared evaluation
serves several subscribers. Clock and key-catalog changes can end a stream
between business writes. A known refusal discards the initial snapshot and
queued frames still awaiting delivery. Network bytes already in flight were
authorized at their read revision. With zero results the
effective page is 1, the page count is 0 and both buttons are disabled.

The authority is the Raft group serving the database. A read barrier proves
the local member has applied the leader's read fence, including writes completed
before the read. An SSE client connects to a member hosting the serving group.
A nonhosting member returns a retryable refusal for a page stream. The page and
all metadata use one pinned view after that barrier. A concurrent commit can
linearize on either side of the read. The serving hub also fences its idle page
streams against the quorum. Loss of authority ends the stream so the SDK can
resynchronize. Commit, delivery and browser paint are
distinct instants. [Authority and execution](examples/sql-pagination/ARCHITECTURE.md)

A navigation gesture captures an absolute target from the delivered screen.
Open that target on the newest authorized read. On a shrink, clamp to the last
effective page and remember it even if the result grows again. On a page-size
change, restart at page one. Changing the query, filter, order or identity
starts a new subscription. The SDK retires old callbacks; applications switching
identities clear the previous screen before opening a new one. There is no
persistent offline page cache in this API.

### Export validation and resource limits

A successful export contains every occurrence of the authorized, ordered SQL
result at the opening read, through its global LIMIT. Every page, including a
replay or the final page, uses a short pinned view to reauthorize the caller,
check the opening history and revision, and verify the bound plan. Equal
revision covers inserts, deletes, projected field edits, policy data and key
moves throughout the database, including rows on either side of the cursor.
The authorization hook runs afresh on the same view. An explicit guest
`clock()` or `now()` read in the hook, wrapper or projection precludes a
successful export, even when the guest declares its next change. This also
applies to a declared derived value read through `get_derived` because stored
outcomes cannot certify every guest clock read that produced them. Managed
keys and reads of external state without a certificate also preclude export.
These refusals precede delivery of rows or totals. A current access denial still
returns an authorization failure. Numbered and moving pages may use those
dependencies. They re-evaluate derived inputs in the short page read and
treat every guest clock read as time-dependent. Ordinary queries and
watches keep their existing declared-transition contract.

Any intervening commit advancing the database revision requires a new
attempt, even if it touched only another partition. Export does not use a
journal interval to accept changed revisions. Repeated writes can prevent
completion indefinitely. Success establishes equivalence at the final
validation instant. Writes after that instant can change the live result.
Neither sequential mode keeps a read transaction, result copy or dedicated
export history between calls. The node releases the read before network delivery.

The AEAD continuation binds its original 10-minute lifetime, principal scope,
history, request, arguments, order/index and deployment generation, remaining
limit, mode, size and exclusive position. The default key belongs to a serving
process. Configure the same 32-byte binary secret with
`--sql-cursor-key-file` on members that should accept each other's tokens.
After verifying the principal scope, expiry returns `cursor_expired`. A changed history or incompatible plan
requires a new attempt. Revocation returns an authorization failure and a
different authorized principal cannot reuse the old scope. Data and totals
are private to the reauthorized call. The engine applies the declared candidate,
byte and expression-work budgets and the invocation's fuel and deadline.
Page evaluation caps its byte budget at 8 MiB, including counted index nodes
and candidate records read even during lookahead. A request exceeding a budget
fails as a whole. The wire caps a complete page at 256 KiB
and the encoded cursor at 16 KiB. Live numbered pages reserve room for the
largest snapshot envelope within the frame limit. Reduce page size after a size refusal.
A single oversized row needs a smaller projection. The serving member and
any forwarding member charge the unary HTTP response body against their
query byte budget until the last reference to that buffer is released.
HTTP framing and socket buffers have separate transport limits.

Page errors retain their origin on HTTP and SSE. A host refusal for a plan or
resource budget and a guest-declared error can both use HTTP 422. SDK callers
can check the origin before deciding whether to show a business error or change
the request. Authorization failures clear the visible window.

An application writes each page to private staging, persists a matching byte
offset and input for the next page, and publishes only after validated completion.
Replay a lost response using its original input. Never append two replies to
the same input. On restart or expiry discard that attempt before opening a new
one. Bound attempts and back off with cancellation. [Rust and browser usage](examples/sql-pagination/README.md)

## Compatibility and deployment

Read plans use host operation 35, scoped endpoints use operation 36 and bounded
writes use operation `0x57`. Ranked SQL indexes and entity write stamps share
state machine `0x5718`, Raft wire 9, snapshot framing 1 and value format 11.
An ordinary or set-based SQL statement advances the validator of each record
it writes. Both standalone and workspace builds require correctly rounded
binary64 decoding.

Stop every old member before upgrading. The combined format retains the
counted index representation introduced in the ranked `0x5716` preview. The
full file marker distinguishes the published ranked head from the guarded head.
Two earlier previews shared a file marker, and their snapshots both used tag 8.
If an exceptional row leaves its provenance ambiguous, restore with the producing
release, obtain an identifiable ranked or guarded file, open that file with the
combined release and take a format-11 backup. Keep the original backup and
executable for rollback. See the [entity write contract](ENTITY-PRECONDITIONS.md)
for accepted predecessors and activation.

New deployments reject duplicate index names within a collection and NUL in
a collection or index name. Existing durable manifests and Raft backfill entries
retain their original replay semantics. An interrupted staged index resumes from
its durable cursor. Newly proposed build steps process at most the requested
record count, even if the record at the saved cursor was deleted.
[Staging and replay](examples/sql-pagination/ARCHITECTURE.md#backfill-and-compatibility)

Schema redeployment within this format keeps existing keys and rows. Physical
identity depends on the typed value across deployments. A new write must
satisfy the active key and value schemas.

## Next increments and acceptance conditions

1. **Additional total orders.** Extend ranked plan matching to more ordered
   columns, primary-key types and visibility proofs.
2. **More precise optimistic validation.** A certificate must cover the whole
   result, including unvisited rows and every projected field. An incomplete
   journal interval requires a new attempt.
3. **Joins beyond a declared reference to a primary key.** Prove the inner access path and cap candidates, distinct
   lookups, probes, bytes and intermediates. Nonunique equality buckets are not
   bounded. Coalesce dependencies conservatively or fall back to a broader
   dependency before reaching the certificate limit; one range per lookup alone
   does not prevent dependency exhaustion.
4. **Aggregates and functions.** Define invoker-visible input semantics, null and
   missing behavior, overflow, grouping and bounded intermediate state first.
   Treat materialized rewrites as equivalence proofs, never naming heuristics.
5. **Inline and administrative surfaces.** Request-time SDK endpoints are
   implemented. Inline syntax needs an explicit catalog
   and declared row contract/registration. Administrative SQL needs an explicit
   principal/definer choice, read capability, budgets and `EXPLAIN`; keep it out of
   the public query endpoint unless a separate capability authorizes it.
