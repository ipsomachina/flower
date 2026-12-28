//! Durable coverage for a declared equality bucket. Membership before
//! the first change is used only to decide what to erase. Values sent
//! to callers always come from the current, authorized view.
use super::{CallOptions, EngineReader, ReadView, serving};
use crate::access::{Folded, Rows, caller_view};
use crate::descriptors::{ModuleDef, ProjectionDef};
use crate::error::{Error, HostResult, Result};
use crate::host::{OpResult, qualify_collection, qualify_index};
use crate::json::{parse_value, render};
use crate::patch::Patch;
use crate::storage::{
    SnapshotTable, WriteTxn,
    codec::{pack_value, unpack_value, unpacked_size},
    keys::{Reader, encode_index_key, push_sized},
    meta,
};
use flower_protocol::projection::{Change, Kind, Request, Reset};
use flower_sdk::{Value, error::codes, fail};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap};

const WINDOW: u64 = 256;
const SLOT_BYTES: usize = 64 << 10;
const KEY_BYTES: usize = 1024;
const PAGE_BYTES: usize = 512 << 10;
pub type Route = [u8; 32];

fn route(db: &[u8], index: u32, parts: &[Vec<u8>]) -> Route {
    let mut hash = Sha256::new();
    hash.update((db.len() as u64).to_be_bytes());
    hash.update(db);
    hash.update(index.to_be_bytes());
    for part in parts {
        hash.update((part.len() as u64).to_be_bytes());
        hash.update(part);
    }
    hash.finalize().into()
}

// Resolve once at activation and reload. All projections using the same
// index share one journal entry, regardless of subscriber count.
pub(super) fn bind(
    module: &str,
    def: &ModuleDef,
    lookup: impl Fn(&[u8]) -> Result<Option<u32>>,
) -> Result<Vec<(u32, u32)>> {
    let id = |name: String| {
        lookup(name.as_bytes())?.ok_or_else(|| Error::corrupt("unbound projection index"))
    };
    def.projections
        .values()
        .map(|plan| {
            Ok((
                id(qualify_index(module, &plan.collection, &plan.index.name))?,
                id(qualify_collection(module, &plan.collection))?,
            ))
        })
        .collect()
}

// Short names sort before hot metadata and outside staging scans.
fn slot(revision: u64) -> [u8; 3] {
    [b'P', 1, (revision % WINDOW) as u8]
}

pub(super) fn clear(write: &WriteTxn, db: &[u8]) -> Result<()> {
    for revision in 0..WINDOW {
        write.delete_meta(db, &slot(revision))?;
    }
    Ok(())
}

pub(super) fn record(
    write: &WriteTxn,
    patch: &Patch,
    revision: u64,
    indexes: &HashMap<u32, (String, u32)>,
) -> Result<()> {
    if indexes.is_empty() || write.is_scratch() || patch.failed {
        return Ok(());
    }
    let db = &patch.db;
    let mut bytes = Vec::with_capacity(256);
    bytes.push(0); // Raw slot. Compress only when a larger batch benefits.
    bytes.extend(revision.to_be_bytes());
    let mut previous = None;
    let mut read = write.bounded_reader(db, patch.indexes.len() > 1);
    let mut bucket = Route::default();
    // Index maintenance stages both buckets on reassignment and a
    // present entry even if only a non-indexed field changed.
    let moves = patch.indexes.len() > 1 && patch.indexes.iter().any(|e| !e.present);
    for entry in &patch.indexes {
        let Some(&(_, collection)) = indexes.get(&entry.index) else {
            continue;
        };
        let remaining = SLOT_BYTES.checked_sub(bytes.len() + 41 + entry.primary.len());
        let Some(old) = remaining
            .map(|budget| {
                // A new bucket had no row. Check membership only for mixed
                // writes, including a key moved away and back in one patch.
                if moves && entry.present {
                    let parts: Vec<_> = entry.components.iter().map(Vec::as_slice).collect();
                    let key = encode_index_key(db, entry.index, &parts, &entry.primary)?;
                    if write
                        .get_db_raw(SnapshotTable::IndexEntries, &key)?
                        .is_none()
                    {
                        return Ok(Some(None));
                    }
                }
                read(collection, &entry.primary, budget)
            })
            .transpose()?
            .flatten()
        else {
            // Missing proof, never a partial revision. A large mutation
            // still succeeds and a later bootstrap can start at its cut.
            write.delete_meta(db, &slot(revision))?;
            return Ok(());
        };
        let current = (entry.index, &entry.components);
        if previous != Some(current) {
            bucket = route(db, entry.index, &entry.components);
            previous = Some(current);
        }
        bytes.extend(bucket);
        bytes.push(u8::from(entry.present));
        push_sized(&mut bytes, &entry.primary)?;
        push_sized(&mut bytes, old.as_deref().unwrap_or_default())?;
    }
    if bytes.len() > 256 {
        let packed = pack_value(&bytes[1..]);
        if packed.len() < bytes.len() - 1 {
            bytes.truncate(1);
            bytes[0] = 1;
            bytes.extend(packed);
        }
    }
    write.set_meta(db, &slot(revision), &bytes)
}

// Every prefix through a fence has already been staged at its revision.
// The suffix is either unscanned (bootstrap) or at the last durable cut.
// Successive pages usually need only one fence. When a write behind the
// scan consumes a whole page we split the prefix and repair it first.
#[derive(Serialize, Deserialize)]
pub struct Cursor {
    scope: [u8; 32],
    base: Option<u64>,
    fences: Vec<(String, u64)>,
}

fn order(key: &[u8]) -> (usize, &[u8]) {
    (key.len(), key)
}

impl Cursor {
    fn covered(&self, key: &[u8]) -> Option<u64> {
        let n = self
            .fences
            .partition_point(|(end, _)| order(end.as_bytes()) < order(key));
        self.fences.get(n).map(|(_, r)| *r).or(self.base)
    }

    fn advance(&mut self, through: String, revision: u64) {
        self.fences
            .retain(|(end, _)| order(end.as_bytes()) > order(through.as_bytes()));
        self.fences.insert(0, (through, revision));
    }
}

pub struct Batch {
    pub route: Route,
    pub kind: Kind,
    pub cursor: Cursor,
    pub revision: u64,
    pub incarnation: u64,
    pub complete: bool,
    pub changes: Vec<Change>,
    pub examined: usize,
}

struct Local;
impl Rows for Local {
    fn row(&mut self, _: &str, _: &Value) -> OpResult<Option<Value>> {
        Err(fail("projection_policy", "unsupported policy dependency").into())
    }
}

struct Slice<'a> {
    plan: &'a ProjectionDef,
    args: &'a Value,
    policy: Option<Folded>,
}

impl Slice<'_> {
    fn select(&self, key: &Value, bytes: &[u8]) -> HostResult<Option<String>> {
        if bytes.is_empty() {
            return Ok(None);
        }
        let row = parse_value(bytes)?;
        let fields = &self.plan.index.fields;
        let object = row
            .as_object()
            .ok_or_else(|| Error::corrupt("non-object projection source"))?;
        if fields
            .iter()
            .any(|name| object.get(name) != self.args.as_object().and_then(|a| a.get(name)))
        {
            return Ok(None);
        }
        let visible = match &self.policy {
            Some(policy) => policy
                .redact(key, row, &mut Local, &mut false)
                .map_err(|e| e.failure)?,
            None => row,
        };
        let Value::Object(mut object) = visible else {
            return Ok(None);
        };
        object.retain(|name, _| self.plan.fields.contains(name));
        Value::Object(object).canonical_json().map(Some)
    }
}

// Keep the first before-image and last membership of each candidate.
// A reassignment never needs to read the new owner's row.
struct Candidate {
    before: Vec<u8>,
    present: bool,
}

type Candidates = BTreeMap<(usize, Vec<u8>), Candidate>;

impl ReadView {
    fn changes(
        &self,
        db: &[u8],
        route: Route,
        cursor: &Cursor,
        revision: u64,
        limit: &mut usize,
    ) -> Result<Option<Candidates>> {
        let mut retained = 0;
        let mut keys = Candidates::new();
        let start = cursor
            .base
            .or_else(|| cursor.fences.last().map(|(_, r)| *r))
            .unwrap_or(revision);
        if start > revision
            || revision - start > WINDOW
            || cursor.fences.first().is_some_and(|(_, r)| *r > revision)
        {
            return Ok(None);
        }
        for at in (start..revision).map(|r| r + 1) {
            let Some(bytes) = self.read.meta(db, &slot(at))? else {
                return Ok(None);
            };
            let decoded;
            let mut reader = Reader::new(match bytes.split_first() {
                Some((0, raw)) if raw.len() < SLOT_BYTES => raw,
                Some((1, packed)) if unpacked_size(packed)? < SLOT_BYTES => {
                    decoded = unpack_value(packed)?;
                    &decoded
                }
                _ => return Ok(None),
            });
            if reader.u64()? != at {
                return Ok(None);
            }
            while reader.remaining() != 0 {
                let bucket = reader.take(32)?;
                let present = match reader.byte()? {
                    0 => false,
                    1 => true,
                    _ => return Ok(None),
                };
                let key = reader.sized_slice()?;
                let before = reader.sized_slice()?;
                if bucket == route && cursor.covered(key).is_some_and(|r| r < at) {
                    if key.len() > KEY_BYTES {
                        return Ok(None);
                    }
                    // The last key is lookahead. Once the prefix is full,
                    // keys past it can never enter this page again.
                    if keys.len() > *limit
                        && keys
                            .last_key_value()
                            .is_some_and(|((_, last), _)| order(key) > order(last))
                    {
                        continue;
                    }
                    keys.entry((key.len(), key.to_vec()))
                        .and_modify(|candidate| candidate.present = present)
                        .or_insert_with(|| {
                            retained += before.len();
                            Candidate {
                                before: before.to_vec(),
                                present,
                            }
                        });
                    while keys.len() > *limit + 1 || retained > PAGE_BYTES {
                        retained -= keys.pop_last().expect("nonempty prefix").1.before.len();
                        *limit = keys.len() - 1;
                    }
                }
            }
        }
        Ok(Some(keys))
    }

    /// The caller must fence the read and authenticate the cursor envelope.
    pub fn projection(
        &self,
        group: &str,
        request: &Request,
        args: &Value,
        options: &CallOptions,
        cursor: Option<Cursor>,
    ) -> HostResult<std::result::Result<Batch, Reset>> {
        let mut limit = request
            .page_limit()
            .map_err(|msg| fail("projection_args", msg))?;
        let call = &request.call;
        let db = call.db.as_bytes();
        let module = &call.module;
        let name = &call.name;
        serving(&self.read, db)?;
        let authorized = self.authorize(db, module, name, args, options)?;
        // The hook can resolve live managed keys while a snapshot installs.
        if !self.shared.keys.settled(self.mark.keys) {
            return Ok(Err(Reset::Retry));
        }
        self.catalog
            .policy
            .allow_invoke(authorized.principal(), module, name)?;
        let defs = self.catalog.modules(db);
        let Some(def) = defs.descriptors.get(module) else {
            return Ok(Err(Reset::Scope));
        };
        let Some(plan) = def
            .projections
            .get(name)
            .filter(|p| p.version == request.projection_version)
        else {
            return Ok(Err(Reset::Scope));
        };
        def.args[name]
            .parse(args)
            .map_err(|_| fail("projection_args", "invalid projection parameters"))?;
        let caller = caller_view(authorized.principal());
        let source = def.collection(&plan.collection).expect("bound projection");
        let policy = source
            .access
            .as_ref()
            .map(|p| Folded::new(p, &caller, 0., &|_| None));
        // Even an empty page or a wake reveals bucket membership. Deployment
        // proves this decision needs only the validated equality arguments.
        if let Some(policy) = &policy
            && !policy
                .visible(
                    &Value::Null,
                    args,
                    &plan.index.fields,
                    &mut Local,
                    &mut false,
                )
                .map_err(|e| e.failure)?
        {
            return Err(fail(codes::ACCESS_DENIED, "projection access denied"));
        }
        let parts = crate::host::index_values(args, &plan.index.fields)?
            .ok_or_else(|| fail("projection_args", "missing equality parameter"))?;
        let index = self
            .read
            .intern_id(
                db,
                qualify_index(module, &plan.collection, &plan.index.name).as_bytes(),
            )?
            .ok_or_else(|| Error::corrupt("projection index missing"))?;
        let (_, collection) = defs
            .projected
            .get(&index)
            .ok_or_else(|| Error::corrupt("projection not bound"))?;
        let route = route(db, index, &parts);
        let history = self.read.meta_u64(db, meta::HISTORY_INCARNATION)?;
        if history == 0 {
            return Err(fail("projection_history", "history not established"));
        }
        let mut hash = Sha256::new();
        hash.update(route);
        hash.update(history.to_be_bytes());
        hash.update(self.read.meta_u64(db, meta::CODE_ERAS)?.to_be_bytes());
        hash.update(request.projection_version.to_be_bytes());
        for part in [group, module, name] {
            hash.update((part.len() as u64).to_be_bytes());
            hash.update(part.as_bytes());
        }
        hash.update(self.read.meta(db, meta::PLACEMENT)?.unwrap_or_default());
        // The access hook runs again. Token metadata such as exp or iat
        // does not change visibility unless a read rule references it.
        for path in &plan.visibility {
            let value = crate::access::lookup(&caller, path).unwrap_or(&Value::Null);
            let bytes = render(value)?;
            hash.update((bytes.len() as u64).to_be_bytes());
            hash.update(bytes);
        }
        let scope = hash.finalize().into();
        let mut cursor = cursor.unwrap_or(Cursor {
            scope,
            base: None,
            fences: Vec::new(),
        });
        if cursor.scope != scope {
            return Ok(Err(Reset::Scope));
        }
        let revision = self.revision(db)?;
        let Some(keys) = self.changes(db, route, &cursor, revision, &mut limit)? else {
            return Ok(Err(Reset::Expired));
        };
        let kind = if cursor.base.is_some() {
            Kind::Delta
        } else {
            Kind::Bootstrap
        };
        let fresh = if kind == Kind::Bootstrap && keys.len() <= limit {
            let refs: Vec<_> = parts.iter().map(Vec::as_slice).collect();
            let after = cursor.fences.last().map(|(key, _)| key.as_bytes());
            self.read
                .projection_keys(db, index, &refs, after, limit + 1 - keys.len(), KEY_BYTES)
                .map_err(|error| match error {
                    Error::Budget => fail("projection_row_limit", "projection key exceeds 1 KiB"),
                    other => other.into(),
                })?
        } else {
            Vec::new()
        };
        // The index suffix is already ordered and strictly beyond all repairs.
        let count = keys.len() + fresh.len();
        let candidates =
            keys.into_iter()
                .map(|((_, key), row)| (key, row))
                .chain(fresh.into_iter().map(|key| {
                    (
                        key,
                        Candidate {
                            before: Vec::new(),
                            present: true,
                        },
                    )
                }));
        // Without a collection policy the projection depends only on the row
        // bytes and this page's fixed arguments. Never reuse a key-dependent mask.
        let reuse = kind == Kind::Bootstrap && policy.is_none();
        let slice = Slice { plan, args, policy };
        let mut changes: Vec<Change> = Vec::with_capacity(count.min(limit));
        let mut previous = Vec::new();
        let mut used = 0;
        let mut examined = 0;
        let mut last = String::new();
        let mut complete = count <= limit;
        let mut read = self.read.bounded_reader(db, count.min(limit) > 1);
        for (key, candidate) in candidates.take(limit) {
            let current = if candidate.present {
                read(*collection, &key, SLOT_BYTES)?
                    .ok_or_else(|| fail("projection_row_limit", "projection row exceeds 64 KiB"))?
                    .ok_or_else(|| Error::corrupt("missing projection index target"))?
            } else {
                Vec::new()
            };
            if used + key.len() + current.len() > PAGE_BYTES {
                complete = false;
                break;
            }
            used += key.len() + current.len();
            examined += 1;
            let primary = parse_value(&key)?;
            last = String::from_utf8(key).map_err(|_| Error::corrupt("invalid projection key"))?;
            // Fresh runs often contain identical assignments. The bounded read
            // and page budget still apply to every row, including duplicates.
            let row = if !previous.is_empty()
                && candidate.before.is_empty()
                && previous == current
                && let Some((_, Some(row))) = changes.last()
            {
                Some(row.clone())
            } else {
                let new = slice.select(&primary, &current)?;
                if slice.select(&primary, &candidate.before)? == new {
                    continue;
                }
                if reuse {
                    previous = current;
                }
                new.map(serde_json::value::RawValue::from_string)
                    .transpose()
                    .map_err(|_| Error::corrupt("invalid projected value"))?
            };
            let Value::String(id) = primary else {
                return Err(Error::corrupt("non-string projection key").into());
            };
            changes.push((id, row));
        }
        if complete {
            cursor.base = Some(revision);
            cursor.fences.clear();
        } else {
            cursor.advance(last, revision);
        }
        Ok(Ok(Batch {
            route,
            kind,
            cursor,
            revision,
            incarnation: history,
            complete,
            changes,
            examined,
        }))
    }
}

impl EngineReader {
    /// Routing is only a wake hint. A missing journal entry wakes everyone
    /// and replay still has to prove coverage from durable storage.
    pub fn projection_routes(
        &self,
        db: &[u8],
        revision: u64,
        mut visit: impl FnMut(Route),
    ) -> bool {
        let Some(changes) = self.shared.journal.at(db, revision) else {
            return false;
        };
        if changes.is_everything() {
            return false;
        }
        // Staging orders entries by index, components and primary key.
        let mut last = None;
        for bucket @ (index, parts) in changes.buckets() {
            if last != Some(bucket) {
                visit(route(db, index, parts));
                last = Some(bucket);
            }
        }
        true
    }
}
