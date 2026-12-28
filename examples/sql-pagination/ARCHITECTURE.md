# SQL page execution

## Existing index order

The ordinary SQL evaluator uses `flower_sql::compare` and `Evaluator::order`.
The native index length-prefixes canonical JSON components, so a shorter
string can precede a lexically smaller one. The equality planner accounts
for both physical signs of numeric zero and keeps a scan for decimal keys
whose distinct strings can compare equal. A native index cursor can therefore
visit records in a different order from SQL ORDER BY.
[SQL dialect and planner](../../SQL.md) · [SQL evaluator](../../crates/flower-sql/src/lib.rs)

## Represent the ordered authorized range

The vendored redb tree supports key seeks and ordered ranges. A leaf knows
its number of entries. Branch separators do not provide the public operation
“how many matching and visible keys precede this key?”. Walking a range to
count it costs one visit per entry, and advancing to offset k costs k visits.
PostgreSQL documents the analogous work required for an exact unfiltered
COUNT. Visibility predicates can make a raw count incorrect even when it is
cheap. [redb cursor](../../vendor/redb/src/tree_store/btree_cursor.rs) ·
[PostgreSQL aggregate costs](https://www.postgresql.org/docs/current/functions-aggregate.html)

A ranked declaration maintains a second ordered structure per equality
partition in the same transaction. Each branch of the path-compressed radix
tree stores a count for each child interval. A small leaf holds up to 32 ordered
keys. A rank lookup subtracts whole child counts on its descent. A keyset seek
computes the strict boundary even when its old row has disappeared. Writes
update the search path and local splits or collapses. The root is a hot key
for inserts and deletes within one partition. No index change enumerates open
screens. A change to redb's physical branch format would also affect unrelated
tables, file compatibility and structural operations. The companion structure
uses the existing snapshot table, transaction, staged deployment and apply
paths. [Rank implementation](../../crates/flower-engine/src/storage/rank.rs) ·
[Order statistics](https://ocw.mit.edu/courses/6-046j-design-and-analysis-of-algorithms-spring-2015/fc870caae0e6812787bb5d50ea4d5e24_MIT6_046JS15_lec09.pdf) ·
[Ordered key-value modeling](https://apple.github.io/foundationdb/data-modeling.html)

The planner selects a ready companion that admits the bound arguments and
requested order. A numbered plan must additionally prove that the SQL predicate
and the collection's row and partition-field read rules cover every member of
the range. `rank_visibility` checks the rules after principal values
are folded in. A sort field that can be hidden prevents the order proof. A
pure row-dependent mask on another projected field is applied to each record.
The example guest also checks both equality arguments against the caller's
scope before running SQL. It authorizes the range independently of the
contents of the requested page. `ReadView` compares the rendered guest result
with the captured SQL rows. That comparison detects a change to this window
and cannot establish what an arbitrary guest check would allow on other pages.
[Plan matching](../../crates/flower-sql/src/pagination.rs) ·
[Policy proof](../../crates/flower-engine/src/access.rs) ·
[Host evaluator](../../crates/flower-engine/src/host/sql/page.rs)

### Physical order and the SQL comparator

Inside one equality partition each physical key encodes the ordered scalar
and the decoded String primary key. SQL NULL (including a missing sort
field) has a leading byte below every non-NULL encoding. Integers declared
as decimal strings are parsed at full signed/unsigned width and encoded in
big endian. Signed integers flip their sign bit. For finite binary64 the encoder
complements every bit for negatives and flips the sign bit for nonnegatives.
Both signed zeros share a sort value. Booleans map to 0 and 1. UTF-8 bytes escape NUL
as `00 ff` and terminate each string with `00 00`. This preserves byte order
for embedded NUL, unequal lengths, prefix strings and non-ASCII text.
Appending the unique primary key breaks every scalar tie in SQL order.
[Encoding](../../crates/flower-engine/src/pagination.rs)

Reversing a multicolumn index walk reverses both components. A second index
with the opposite tie direction would enable a single physical scan at the
cost of maintaining another ordered entry per row. Flower uses the stored
subtree counts to handle both mixed directions on its existing companion.
[PostgreSQL multicolumn index ordering](https://www.postgresql.org/docs/19/indexes-ordering.html)

With matching directions the sequential seek can start directly at an
exclusive physical key. With mixed directions the sort field determines the
order of tie groups, and the key direction determines order inside each group.
For a group occupying physical ranks [L,U), reflecting physical rank r inside
the group gives L + U − 1 − r. Lower and upper bounds also locate a deleted
boundary between remaining keys. Reversing the sequence of groups handles
descending sort independently of the tie breaker. Numbered selection uses
the same ordering. A mixed-direction window locates up to two edge groups
and reflects just the portions it needs from them. The complete interior
groups occupy one contiguous physical interval. Reordering those entries
takes linear work in the window length and requires a bounded number of root
descents per window, regardless of how many distinct sort values it contains.
A declared partition equality with NULL has no matches under SQL three-valued
logic. The differential tests compare values and occurrences with the ordinary
SELECT on the same redb snapshot after commits, rollbacks and restore.
[Properties and reference queries](../../crates/flower-engine/src/storage/rank/tests.rs)

### Count, seek and prove the end of a page

A numbered call obtains the partition's cardinality from one counted root
read, then caps it by the global SQL LIMIT before clamping the page. It subtracts child counts to reach the first
rank, then reads the requested window. For a same-direction sequential call,
`RankedRead::seek` starts at the exclusive key without reading the partition
total. An exact range can establish that more keys exist from remaining leaf
entries or sibling subtrees. For a residual predicate, the seek keeps the
remaining child iterators for the current descent and reads each visited node
once. Child addresses grow by at least one byte, so the stack depth is bounded
by the 512-byte key limit. Only the current leaf and pending branch frames
survive between batches of one short read. The next request starts a new seek. A mixed-direction
sequential call uses the partition count internally to locate the boundary
and may need several ordered windows if matches are sparse. Sequential
responses expose no total.

If another match would fit within the global LIMIT, a full residual page
requires a lookahead. The evaluator applies row visibility and the complete
predicate to additional candidates until it finds a match or exhausts the
physical range. The lookahead does not project the next row. Continuation
resumes after the last delivered key, so another request can examine some of
those candidates again. Candidate records, ordered keys, primary keys and
index-node bytes count against their respective work and byte budgets during
this proof. If a budget expires before the outcome is known, the call
returns a failure without delivering the filled page. The 103-parcel fixture
examines 86 candidates for a one-row residual page. Its test reports
node reads and bytes and verifies that the traversal reuses a single descent.
[Operation counts and reproduction](../../crates/flower-bench/pagination/README.md)

## Backfill and compatibility

The active write and its counted index changes commit in the same transaction.
A projection-only update with unchanged components emits no counted index
patch. During staging, writes also update the structure under construction.
Build progress is durable. The active plan needs a complete marker and an
empty incompatible-row marker range for its companion. One historical row
whose order cannot be encoded disables that companion across all partitions.
Repair or delete such a row to clear its marker. Active ranked writes reject
out-of-contract keys atomically. Partitions allow 1,024 bytes of framed
canonical equality components. The ordered scalar and unique primary key
together allow 512 encoded bytes.
[Rank readiness and maintenance](../../crates/flower-engine/src/storage/rank.rs) ·
[Key encoding](../../crates/flower-engine/src/pagination.rs)

A build with ranked pages proposes `AdvanceBounded`. Each batch resumes after the
durable record cursor and visits at most the requested number of records, even
if the cursor row was deleted. A zero-record advance reads staging status
without proposing a step. Replaying a historical `Advance` reproduces the old
inclusive read, including the extra slot it could consume after deletion.
Admission checks for new deployments reject duplicate index names within a
collection and NUL in index or collection names. Existing installed manifests
and recorded commands continue to load under their original contract. All
members must run the same state machine. Existing unranked deployments can
build a ranked companion within that storage contract. Database files and
backups using earlier value formats require their own compatible binary.
[Storage compatibility](../../SQL.md#compatibility-and-deployment) ·
[Staging and replay](../../crates/flower-engine/src/engine/staged.rs) ·
[Deployment admission](../../crates/flower-engine/src/descriptors.rs) ·
[Real-node backfill and restore](storage-test.mjs)

## Choose a consistency contract

Check for `sql_pagination` in `GET /v1/protocol` on each serving endpoint.
A page cursor identifies a window within a database history. It carries no
causal log position, so page reads and page watches reject `x-flower-at-least`.
For a query that needs a causal lower bound, check both `read_tokens` and
`causal_read_ack` before using the ordinary query endpoint.

The browser’s [versioned download](../../sdk/typescript/src/offline-pages.ts)
watches the first page of an application query and collects matching
continuations. A newer first page cancels that work. Only a complete view
reaches the saved route. [Flower’s offline evaluator](../../crates/flower-offline/src/lib.rs)
runs application rules over the saved view, pending actions and local query
inside a bounded Wasm instance. It cannot certify current access or count
records beyond that view.

An online SQL screen can jump directly to page 80 without downloading the
first 79 pages. It replaces its window after a fresh authorized read and
clears it on disconnection. An inventory export stages sequential results
until the host validates publication. Neither flow updates the offline
route or its action journal. Reconnect and open a fresh SQL view before
displaying current totals. An application that needs locally searchable
routes should keep using its versioned download and offline model.

Elasticsearch's search_after uses sort values to identify a boundary. A PIT
preserves the view across requests by keeping resources for that view. Flower
keeps one short read per call. Moving continuation permits duplicates and
omissions when rows move. Optimistic export records the history and opening
database revision in its authenticated cursor and validates on every page,
including the last. Equal revision covers all transactional dependencies of
that database. Identity, access, deployment, external keys and time require
separate treatment. The bounded mutation journal and read certificates cover
observations made by an actual execution. A page's read set alone cannot
validate the unvisited suffix or a changed projected field there. The current
export compares the durable database revision even when that journal is
available. A successful attempt yields every occurrence in the opening
authorized SQL result, in order, within its global LIMIT. A foreign write in
the database can invalidate the attempt. Continuous writes can prevent
completion. The last validation places no guarantee on commits after its
read. [Elasticsearch pagination](https://www.elastic.co/docs/reference/elasticsearch/rest-apis/paginate-search-results) ·
[Kung and Robinson, optimistic concurrency control](https://www.eecs.harvard.edu/~htk/publication/1981-tods-kung-robinson.pdf)

A finer certificate would need the equality partition's occupancy generation
and changes to **every** matching projected field. An edit that leaves all
index keys intact can change a future export page. A clock, external key,
policy lookup, module replacement or change in cursor binding can alter the
authorized result too. `ChangeJournal` is bounded and process-local. A restarted
member can still prove equality at the identical durable revision within the
same database history. The backup
exercise checks both this success and refusal across an intervening write
followed by a journal gap. A shared per-partition generation covering payload
updates would trade additional write contention for fewer false conflicts.
Export invokes both the guest and its authorization hook with
`PageProof::Export`. It bypasses the authorization memo. The host observes
each guest `Clock` as a time dependency independently of `ChangesAt`.
A persisted derived outcome cannot prove the absence of an unreported clock
read, so consuming any declared derived instance prevents export. Current
authorization denials take precedence over a missing proof. Numbered and
moving page calls re-evaluate derived inputs on their pinned view in an
ephemeral overlay and reauthorize on delivery. These checks do not change
the stored outcome or ordinary watch semantics.
The node runs isolated Wasm with Flower's host imports and the engine's
built-in host policy. Embedders supplying their own native `Runtime` or
`Policy` must ensure that it behaves deterministically. Flower cannot
certify I/O, process state or time read by native code outside its host
imports.

The live benchmark records the cost of discarded and successful attempts.
[Change journal](../../crates/flower-engine/src/certificate.rs) ·
[Export measurements](../../crates/flower-bench/pagination/README.md)

A numbered watch uses the query and visibility scope as its identity and
retains a bounded window. The existing watch hub shares eligible evaluations
and uses per-connection frame baselines. Maintaining a complete per-view
materialization could make some reads cheaper, but would add storage and
write-time work for each distinct filter. Incremental maintenance here is
confined to the reusable ordered index. Each relevant refresh reconstructs
one window after the group read fence. The page evaluation records a range
dependency on the companion's partition for membership, rank and total, plus
record dependencies for the candidates read. This covers a visible field
edit with no index movement and an off-screen move that displaces the
window. Hook and guest reads contribute their own dependencies. Sequential
SQL reads record one dependency on the entire source collection. The patch
journal reports every write to a record in that collection, including payload
edits and mutations outside the returned window. A per-row dependency would
duplicate that coverage and could exhaust the 4,096-edge certificate limit.
In the export regression, the first visible row and its lookahead require
4,098 candidates. The certificate contains two dependencies, one for the SQL
collection and one for the application’s pause setting. A write to another
setting leaves the certificate valid. History and revision in the watch envelope apply to the entire
model, including its count and navigation state. An unchanged model emits no
revision-only notification.
[Read barrier](../../crates/flower-cluster/src/node/reads.rs) · [Watch hub](../../crates/flower-server/src/watch.rs) ·
[Flower watch contract](../../web/docs/concepts/watches.html) · [Differential dataflow](https://www.cidrdb.org/cidr2013/Papers/CIDR13_Paper111.pdf)

A follower can still receive heartbeats from its old leader after the two
become isolated from a majority. While numbered windows exist, the hub runs
one background read barrier per serving group a second after the preceding
check. This check is independent of page evaluations. A failure ends the page
streams present when the check started, including idle streams. A newly
authorized stream has its own opening fence. The check emits no revision
or activity notification to healthy screens. A known terminal refusal takes
priority over an unread initial snapshot and queued page frames. Bytes already
handed to the transport retain their original read's authorization.
[Five-voter isolation test](../../crates/flower-server/tests/fixtures/page_follower.rs)

On a contraction, the hub keeps the underlying subscription eligible for
revocation until the HTTP body consumes the clamped model. At installation it
compares the authorization proof from the opening view with changes already
observed by the hub. A stale access proof requires a fresh authorized read
before the first frame. The browser clears rows and totals before its document
enters the back/forward cache. Returning to the document opens the effective
page again under the current credentials.
[HTTP and watch tests](../../crates/flower-server/tests/fixtures/page_follower.rs) ·
[Browser and SQL oracle](../../sdk/typescript/integration/pagination-node.test.mjs)
