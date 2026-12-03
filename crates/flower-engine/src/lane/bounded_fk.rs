//! Charge foreign-key actions after a bounded DELETE to the invocation's
//! remaining fuel. The statement's target limit applies only to direct rows.
use super::*;
use crate::storage::{SnapshotTable, keys::*};

pub(super) struct Work {
    available: u64,
    spent: u64,
}

impl Work {
    fn charge(&mut self, n: usize) -> Result<(), Error> {
        self.spent = self.spent.saturating_add(n as u64);
        if self.spent > self.available {
            Err(Error::Budget)
        } else {
            Ok(())
        }
    }
    fn remaining(&self) -> usize {
        self.available
            .saturating_sub(self.spent)
            .min(usize::MAX as u64) as usize
    }
    fn limit(&self) -> usize {
        self.remaining() / 128
    }
}

#[derive(Default)]
pub(super) struct Origins {
    seen: usize,
    rows: BTreeMap<u32, std::collections::BTreeSet<Vec<u8>>>,
}

impl Origins {
    /// Track the latest origin of each deleted key. Consume each new journal
    /// entry once, when an incoming reference needs its origin.
    pub(super) fn contains(&mut self, host: &mut Host, id: u32, key: &[u8]) -> OpResult<bool> {
        if !host.session.staged.has_bounded_deletion() {
            return Ok(false);
        }
        metered(host, |host, work| {
            for (collection, key, bounded) in host.session.staged.deletion_flags(self.seen) {
                work.charge(if bounded {
                    key.len().saturating_add(128)
                } else {
                    1
                })?;
                if bounded {
                    self.rows
                        .entry(collection)
                        .or_default()
                        .insert(key.to_vec());
                } else if let Some(keys) = self.rows.get_mut(&collection) {
                    keys.remove(key);
                }
                self.seen += 1;
            }
            Ok(self.rows.get(&id).is_some_and(|keys| keys.contains(key)))
        })
    }
}

/// Build index components from stored JSON and charge each one before staging.
pub(super) fn stage_indexes(
    host: &mut Host,
    module: &str,
    def: &CollectionDef,
    key: &[u8],
    old: Option<&[u8]>,
    new: Option<&[u8]>,
) -> OpResult<()> {
    if def.indexes.is_empty() {
        return Ok(());
    }
    let old = old.map(parse_value).transpose()?;
    let new = new.map(parse_value).transpose()?;
    let mut work = Work {
        available: host.session.fuel_left(),
        spent: 0,
    };
    let outcome = host.maintain_indexes_from(
        module,
        def,
        key,
        old.as_ref(),
        new.as_ref(),
        |row, fields| {
            work.charge(key.len().saturating_add(128))?;
            crate::host::index_parts(row, fields, fields.len().min(8), |value| {
                crate::host::bounded_index_part(value, work.remaining(), |n| Ok(work.charge(n)?))
            })
        },
        |_| {},
    );
    host.session.spend(work.spent)?;
    outcome
}

/// Charge completed work on success or failure. A storage walk that exceeds
/// its allowance consumes the remaining fuel and aborts the invocation.
pub(super) fn metered<T>(
    host: &mut Host<'_>,
    f: impl FnOnce(&Host<'_>, &mut Work) -> OpResult<T>,
) -> OpResult<T> {
    let mut work = Work {
        available: host.session.fuel_left(),
        spent: 0,
    };
    let result = f(host, &mut work);
    if result
        .as_ref()
        .is_err_and(|e| e.fatal && e.failure.code == "budget_exhausted")
    {
        work.spent = work.available.saturating_add(1);
    }
    host.session.spend(work.spent)?;
    result
}

/// Bound the source image before decoding, including retention, SET NULL and
/// polymorphic discriminator checks that read the source record.
pub(super) fn row(
    host: &Host<'_>,
    work: &mut Work,
    collection: u32,
    key: &[u8],
) -> OpResult<Option<Vec<u8>>> {
    work.charge(key.len().saturating_add(128))?;
    let value = match host.session.staged.staged_record_view(collection, key) {
        Some(staged) => {
            work.charge(staged.as_ref().map_or(0, Vec::len))?;
            return Ok(staged.clone());
        }
        None => host
            .read
            .get_record_bounded(&host.session.db, collection, key, work.remaining())?
            .ok_or(Error::Budget)?,
    };
    work.charge(value.as_ref().map_or(0, Vec::len))?;
    Ok(value)
}

pub(super) fn index_entries(
    host: &Host<'_>,
    work: &mut Work,
    index: u32,
    arity: usize,
    prefix: &[Vec<u8>],
) -> OpResult<Vec<IndexEntry>> {
    work.charge(
        prefix
            .iter()
            .fold(1usize, |n, part| n.saturating_add(part.len())),
    )?;
    let refs: Vec<_> = prefix.iter().map(Vec::as_slice).collect();
    let db = &host.session.db;
    let scope = index_prefix(db, index, &refs)?;
    let base = encode_db(db)?.len() + 4;
    let mut entries = BTreeMap::new();
    host.read.visit_fk_keys(
        SnapshotTable::IndexEntries,
        &scope,
        prefix_end(&scope).as_deref(),
        work.limit(),
        |key| {
            work.charge(
                key.len()
                    .saturating_add(128)
                    .saturating_add(arity.saturating_mul(24)),
            )?;
            entries.insert(decode_index_entry(key, base, arity)?, true);
            Ok(true)
        },
    )?;
    for (parts, key, present) in host.session.staged.index_entries_with_prefix(index, prefix) {
        work.charge(parts.iter().fold(key.len().saturating_add(128), |n, p| {
            n.saturating_add(24).saturating_add(p.len())
        }))?;
        entries.insert((parts.clone(), key.clone()), present);
    }
    Ok(entries
        .into_iter()
        .filter_map(|(entry, present)| present.then_some(entry))
        .collect())
}

/// Find matching child keys with one seek per occupied key length. Read
/// only the length prefix when locating the next group.
pub(super) fn key_prefix(
    host: &Host<'_>,
    work: &mut Work,
    collection: u32,
    parent: &[u8],
) -> OpResult<BTreeMap<Vec<u8>, bool>> {
    // Budget the comma-delimited prefix and, for a scalar, its singleton
    // tuple before either buffer is formed.
    let tuple_len = parent.len().saturating_add(2);
    work.charge(tuple_len)?;
    if !parent.starts_with(b"[") {
        work.charge(tuple_len)?;
    }
    let children = super::ChildKeys::new(parent);
    let prefix = children.prefix.as_slice();
    let db = &host.session.db;
    let base = record_prefix(db, collection)?;
    let end = prefix_end(&base);
    let mut found = BTreeMap::new();
    let mut len = prefix.len();
    let frame_len = base.len() + 4;
    loop {
        // Both interval ends contain the whole prefix in this length class.
        // Recording a miss can also retain an interval of this size.
        work.charge(frame_len.saturating_add(prefix.len()).saturating_mul(2))?;
        let start = record_key_class(db, collection, len, prefix)?;
        host.read.visit_fk_keys(
            SnapshotTable::Records,
            &start,
            prefix_end(&start).as_deref(),
            work.limit(),
            |key| {
                work.charge(key.len().saturating_add(128))?;
                found.insert(decode_record_suffix(key, base.len())?, true);
                Ok(true)
            },
        )?;
        let Some(next) = len.checked_add(1) else {
            break;
        };
        work.charge(frame_len)?;
        let next = record_key_class(db, collection, next, b"")?;
        let Some(next) =
            host.read
                .next_fk_record_length(base.len(), &next, end.as_deref(), work.limit())?
        else {
            break;
        };
        len = next;
    }
    // The staged range owns its lower bound even when it yields no rows.
    work.charge(prefix.len())?;
    for (key, present) in host
        .session
        .staged
        .record_keys_with_prefix(collection, prefix)
    {
        work.charge(key.len().saturating_add(128))?;
        found.insert(key.clone(), present);
    }
    for key in children.exact() {
        work.charge(key.len().saturating_add(1))?;
        if let Some(value) = host.session.staged.staged_record_view(collection, key) {
            work.charge(key.len().saturating_add(128))?;
            found.insert(key.to_vec(), value.is_some());
            continue;
        }
        work.charge(
            frame_len
                .saturating_add(key.len())
                .saturating_mul(2)
                .saturating_add(1),
        )?;
        let exact = encode_record_key(db, collection, key)?;
        let mut upper = Vec::with_capacity(exact.len() + 1);
        upper.extend_from_slice(&exact);
        upper.push(0);
        host.read.visit_fk_keys(
            SnapshotTable::Records,
            &exact,
            Some(&upper),
            work.limit(),
            |_| {
                work.charge(key.len().saturating_add(128))?;
                found.insert(key.to_vec(), true);
                Ok(false)
            },
        )?;
    }
    Ok(found)
}
