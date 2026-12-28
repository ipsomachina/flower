# SQL: bounded, read-only queries over collections

SDK convenience APIs accept any `FlowerType` parameter object, including `Value`.
Both plan and endpoint handles offer `explain_typed`, returning `SqlExplain` with
typed resource ceilings and the original response for extension fields.
`SqlBudget::new` names ceilings independently of access policy; `scan` remains
available. Parser diagnostics carry zero-based UTF-8 `start_byte` and exclusive
`end_byte` offsets; an end-of-input error has an empty span. For parser errors in a named plan,
deployment and offline `cargo flower sql-explain` report the plan name and byte range.
Evaluator budget errors include the exhausted budget dimension in `details.budget`.

Status: **single-collection reads and named foreign-key INNER and LEFT JOINs are implemented**. Named typed plans,
request-time SQL through scoped SDK endpoints,
deployment binding, bounded scans, primary-key lookups, complete index equality
buckets, logical value ordering and `EXPLAIN` are implemented. Stored value-ordered
indexes, aggregates, cursors and administrative ad hoc SQL remain future
work, with their acceptance conditions below.

SQL is another way to write a Flower read. A plan uses the invocation's pinned
snapshot and staged overlay, existing collection policies, dependency tracking
and shared fuel. It cannot write, cross databases, confer definer authority or
create an HTTP endpoint. An ordinary query chooses the public API and access.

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
  Above the member's `--certificate-max-dependencies` setting (4,096 by
  default), the watch uses broad database invalidation. It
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
- The total `LIMIT` is mandatory and lies in `1..=10_000`. There is no `OFFSET`.
  The result is a complete `Vec<R>` at one snapshot; there is no cursor.
- Parameters form a closed object, with required members; nullable members may
  carry explicit `NULL`. Use `()` when a plan has no parameters. Unknown,
  omitted, mistyped or out-of-range parameters fail before collection scanning.
- The row contract is a closed object with exactly the projected column names.
  `SELECT *` expands the collection's object fields, excluding the synthetic key.
  SQL reserves `_key`; a collection with a stored member of that name is refused.

Unsupported syntax fails deployment. This includes qualified/cross-module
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
2. A legacy secondary index qualifies only when **every** component has a
   required equality, with string/enum, boolean or numeric logical types.
   Decimal and JSON components are excluded. NULL equality parameters yield an
   empty result. This coverage proof works for optional/nullable fields too:
   missing or null components cannot satisfy their required equality. A partial
   prefix is not sufficient, even if the trailing schema fields are required.
3. Point lookups take priority. When several complete equality indexes qualify,
   the index name breaks ties deterministically, independently of catalog order.
   SQL considers indexes with at most 64 components. Otherwise it selects the
   explicit bounded scan, or rejects deployment for `require_index()`.

Flower stores numeric `-0` and `0` with different bytes. SQL treats them as
equal and probes both forms in primary keys and equality indexes. With two zero
components it probes four combinations. The probes share the same budgets and
record dependencies even for empty buckets or missing keys. String foreign
keys still take one probe per distinct parent. A schema change can leave older
records in place. Equality lookups account for zeros inside stored JSON arrays
and objects when the selector can match historical data. EXPLAIN uses the plan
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

## Logical types and order

Stored index order remains canonical-JSON **length then bytes**, and still omits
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
  them, and legacy decimal strings `"07"` and `"7"`.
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
guard. Logical range ordering and incomplete index prefixes remain scan paths.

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
  `SQL_BUDGET` fails the statement without returning partial rows. Syntax/binding
  failures use `SQL_INVALID`; parameter contract failures use `INVALID_ARGUMENT`.

Full scans record a whole-collection dependency. Primary-key reads observe
each physical key probed, including absence. Equality reads record each
probed index bucket and record. Entering or leaving a bucket invalidates the result, as does a
change to a non-indexed projected/predicate field. Other buckets do not invalidate
it unless a policy lookup observes them. Dependencies are registered before reads,
so cached budget failures repair when relevant data changes. A NULL required
selector can produce an empty result without observing collection data. No path
narrows its dependency by output limit. Policy lookups retain their own
dependencies. Reads see staged inserts, replacements, index-bucket moves and
deletions at the same pinned snapshot as the rest of the invocation.

Implementation locations: `flower-sdk/src/sql.rs` declares handles and manifests;
`flower-sql` parses, binds, explains and evaluates; `flower-engine/src/host/sql.rs`
executes reads; the engine manifest loader rebinds at deployment.

## Compatibility and deployment

Host operations 35/36, named plans, scoped SDK endpoints and decimal schemas
were introduced in **state_machine 10**. Named INNER and LEFT JOINs use **state_machine 17**.

Integer equality, integer result fields and LIMIT validate the original
SQL literal before accepting the converted number. For example, `20e-1`
is exactly two while `1.9999999999999999999` is fractional. A declared
floating-point key still accepts rounded finite values. A bound parameter
arrives as a Flower value and no longer carries its decimal source token.
HTTP calls also retain original JSON argument tokens when needed for a
declared integer. The executing definition checks them after authorization,
including a refreshed watch. The TypeScript SDK sends the exact integer
represented by an integral JavaScript number. Full-width integer identities
still need the decimal-string types.

Upgrade hosts before deploying guests built against this SDK. Numeric and
structured keys can now cross the guest ABI as binary values. Existing
guests that use canonical text remain readable, including their safe-integer
checks. Stored addresses use the same canonical JSON encoding.
If a schema narrows a tuple, equality cannot ignore distinct extra elements
on older rows.

This preview keeps state machine **17**, value format **4**, snapshot
format **1**, device sync version **2** and peer wire **11**. Only steps
requiring source validation prefix the original argument JSON with `exact:`.
Older participants reject this during prepare. Older coordinators cannot
request the check. Pause affected calls until all hosts are upgraded.
Upgrade devices first and verify any current Raft snapshots use checksummed
`FLRSNP03` images. [Restart the members together](web/docs/guides/operations.html#upgrades)
on their existing state-17 directories.
Check older numeric indexes before resuming writes. A physical restore
cannot recover overwritten keys or repair an incorrect index.

## Next increments and acceptance conditions

1. **Value-ordered indexes and native typed bounds.** Add opt-in index order;
   preserve every existing legacy definition and ID. Define escaped variable
   components, exact decimal codecs, nullable coverage, tuple/key behavior,
   dependency comparisons and staged maintenance together. Require a new index
   name and bounded backfill. Specify member compatibility, snapshot transfer,
   backup/replay and cancellation before changing the stored value format.
   Extend the implemented complete-equality paths to proven value-order ranges.
2. **Incremental execution and cursors.** Distinguish the total SQL limit from
   page size. A later-snapshot keyset cursor permits omissions/duplicates when
   rows move; snapshot-stable paging needs a retained snapshot/history contract.
   Bind continuation to plan/version, parameters, authority, schema/index
   generation, database identity and history. Carry no readable secret sort
   values; choose authenticated opaque or server-held state with explicit expiry.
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
