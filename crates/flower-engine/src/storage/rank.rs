//! Counted, path-compressed radix pages. Each child covers a disjoint byte
//! interval. A small leaf holds up to FANOUT sorted (total key, primary) pairs.
use super::{
    ReadTxn, SnapshotTable, WriteTxn,
    keys::{Reader, index_prefix, push_sized},
};
use crate::{
    error::{Error, Result},
    pagination::{self, MARKER},
};

const FANOUT: usize = 32;
type Entry = (Vec<u8>, Vec<u8>);
type Children = Vec<(u8, u64)>;

#[derive(Debug)]
enum Node {
    Leaf(Vec<Entry>),
    Branch { prefix: Vec<u8>, children: Children },
}

fn bad() -> Error {
    Error::corrupt("invalid counted SQL index page")
}

impl Node {
    fn count(&self) -> u64 {
        match self {
            Self::Leaf(rows) => rows.len() as u64,
            Self::Branch { children, .. } => children.iter().map(|(_, n)| n).sum(),
        }
    }
    fn encode(&self) -> Result<Vec<u8>> {
        let mut out = Vec::new();
        match self {
            Self::Leaf(rows) => {
                out.push(0);
                for (key, id) in rows {
                    push_sized(&mut out, key)?;
                    push_sized(&mut out, id)?;
                }
            }
            Self::Branch { prefix, children } => {
                out.push(1);
                push_sized(&mut out, prefix)?;
                for (b, n) in children {
                    out.push(*b);
                    out.extend_from_slice(&n.to_be_bytes());
                }
            }
        }
        Ok(out)
    }
    fn decode(bytes: &[u8], path: &[u8]) -> Result<Self> {
        // Bound decoding even if storage contains a malformed length prefix.
        if bytes.len() > 1 + FANOUT * (8 + pagination::KEY_BYTES + pagination::PRIMARY_BYTES) {
            return Err(bad());
        }
        let mut r = Reader::new(bytes);
        match r.byte()? {
            0 => {
                let mut rows = Vec::new();
                while r.remaining() > 0 {
                    if rows.len() == FANOUT {
                        return Err(bad());
                    }
                    let key = r.sized()?;
                    let primary = r.sized()?;
                    if key.is_empty()
                        || key.len() > pagination::KEY_BYTES
                        || !key.starts_with(path)
                        || primary.len() > pagination::PRIMARY_BYTES
                        || rows.last().is_some_and(|(previous, _)| previous >= &key)
                    {
                        return Err(bad());
                    }
                    rows.push((key, primary));
                }
                if rows.is_empty() {
                    return Err(bad());
                }
                Ok(Self::Leaf(rows))
            }
            1 => {
                let prefix = r.sized()?;
                let mut children = Vec::new();
                let mut total = 0u64;
                while r.remaining() > 0 {
                    let b = r.byte()?;
                    let n = r.u64()?;
                    total = total.checked_add(n).ok_or_else(bad)?;
                    if n == 0 || children.last().is_some_and(|(last, _)| *last >= b) {
                        return Err(bad());
                    }
                    children.push((b, n));
                }
                // Child paths append one distinguishing byte. Checking the stored
                // prefix against its address guarantees strict progress at every level.
                if children.len() < 2
                    || !prefix.starts_with(path)
                    || prefix.len() >= pagination::KEY_BYTES
                {
                    return Err(bad());
                }
                Ok(Self::Branch { prefix, children })
            }
            _ => Err(bad()),
        }
    }
}

fn node_key(scope: &[u8], path: &[u8]) -> Vec<u8> {
    [scope, path].concat()
}
fn child(prefix: &[u8], b: u8) -> Vec<u8> {
    let mut path = prefix.to_vec();
    path.push(b);
    path
}
fn common(a: &[u8], b: &[u8]) -> usize {
    a.iter().zip(b).take_while(|(x, y)| x == y).count()
}
struct Writer<'a> {
    txn: &'a WriteTxn,
    scope: Vec<u8>,
}
impl Writer<'_> {
    fn load(&self, path: &[u8]) -> Result<Option<Node>> {
        self.txn
            .get_db_raw(SnapshotTable::IndexEntries, &node_key(&self.scope, path))?
            .as_deref()
            .map(|raw| Node::decode(raw, path))
            .transpose()
    }
    fn put(&self, path: &[u8], node: &Node) -> Result<()> {
        self.txn.put_db_raw(
            SnapshotTable::IndexEntries,
            &node_key(&self.scope, path),
            &node.encode()?,
        )
    }
    fn delete(&self, path: &[u8]) -> Result<()> {
        self.txn
            .delete_db_raw(SnapshotTable::IndexEntries, &node_key(&self.scope, path))
            .map(drop)
    }
    /// A split chooses the longest common prefix. Distinct total keys are
    /// prefix-free, so at least two child groups are nonempty.
    fn split_leaf(&self, rows: Vec<Entry>) -> Result<Node> {
        let prefix_len = common(&rows[0].0, &rows[rows.len() - 1].0);
        let prefix = rows[0].0[..prefix_len].to_vec();
        let mut children = Vec::new();
        for group in rows.chunk_by(|a, b| a.0.get(prefix_len) == b.0.get(prefix_len)) {
            let byte = *group[0].0.get(prefix_len).ok_or_else(bad)?;
            self.put(&child(&prefix, byte), &Node::Leaf(group.to_vec()))?;
            children.push((byte, group.len() as u64));
        }
        Ok(Node::Branch { prefix, children })
    }
    /// Edit the leaf and then rewrite its ancestors bottom-up. A valid radix
    /// path can contain hundreds of branches when long keys diverge one byte
    /// at a time; keep these frames on the heap, independent of thread stack.
    fn change(&self, key: &[u8], primary: &[u8], present: bool) -> Result<()> {
        let mut path = Vec::new();
        let mut ancestors = Vec::new();
        let mut expected = None;
        let mut node = loop {
            let node = match self.load(&path)? {
                Some(node) if expected.map_or_else(|| path.is_empty(), |n| n == node.count()) => {
                    node
                }
                None if expected.is_none() => Node::Leaf(Vec::new()),
                _ => return Err(bad()),
            };
            match node {
                Node::Leaf(mut rows) => {
                    match (
                        rows.binary_search_by(|(k, _)| k.as_slice().cmp(key)),
                        present,
                    ) {
                        (Ok(_), true) | (Err(_), false) => return Ok(()),
                        (Ok(i), false) => {
                            rows.remove(i);
                        }
                        (Err(i), true) => rows.insert(i, (key.to_vec(), primary.to_vec())),
                    }
                    break if rows.len() > FANOUT {
                        self.split_leaf(rows)?
                    } else {
                        Node::Leaf(rows)
                    };
                }
                Node::Branch { prefix, children } => {
                    let shared = common(key, &prefix);
                    if shared < prefix.len() {
                        if !present {
                            return Ok(());
                        }
                        let base = prefix[..shared].to_vec();
                        let a = prefix[shared];
                        let b = *key.get(shared).ok_or_else(bad)?;
                        let count = children.iter().map(|(_, n)| n).sum();
                        self.put(&child(&base, a), &Node::Branch { prefix, children })?;
                        self.put(
                            &child(&base, b),
                            &Node::Leaf(vec![(key.to_vec(), primary.to_vec())]),
                        )?;
                        let mut children = vec![(a, count), (b, 1)];
                        children.sort_unstable();
                        break Node::Branch {
                            prefix: base,
                            children,
                        };
                    }
                    let byte = *key.get(prefix.len()).ok_or_else(bad)?;
                    let pos = children.binary_search_by_key(&byte, |(b, _)| *b);
                    if !present && pos.is_err() {
                        return Ok(());
                    }
                    let next = child(&prefix, byte);
                    expected = pos.ok().map(|i| children[i].1);
                    ancestors.push((path, prefix, children, byte, pos));
                    path = next;
                }
            }
        };
        loop {
            let count = node.count();
            if count == 0 {
                self.delete(&path)?;
            } else {
                self.put(&path, &node)?;
            }
            let Some((parent, prefix, mut children, byte, pos)) = ancestors.pop() else {
                return Ok(());
            };
            match pos {
                Ok(i) if count == 0 => {
                    children.remove(i);
                }
                Ok(i) => children[i].1 = count,
                Err(i) => children.insert(i, (byte, count)),
            }
            node = if children.len() == 1 {
                let address = child(&prefix, children[0].0);
                let only = self.load(&address)?.ok_or_else(bad)?;
                if only.count() != children[0].1 {
                    return Err(bad());
                }
                self.delete(&address)?;
                only
            } else {
                Node::Branch { prefix, children }
            };
            path = parent;
        }
    }
}

fn ready_key(db: &[u8], index: u32) -> Result<Vec<u8>> {
    index_prefix(db, index, &[b"complete"])
}

impl ReadTxn {
    pub(crate) fn rank_ready(&self, db: &[u8], index: u32) -> Result<bool> {
        if self.rank_node(&ready_key(db, index)?)?.as_deref() != Some(&[1]) {
            return Ok(false);
        }
        let prefix = index_prefix(db, index, &[b"incompatible"])?;
        Ok(self
            .scan_raw_prefix(SnapshotTable::IndexEntries, &prefix, None, 1)?
            .is_empty())
    }
}

impl WriteTxn {
    pub(crate) fn finish_rank(&self, db: &[u8], index: u32) -> Result<()> {
        self.put_db_raw(SnapshotTable::IndexEntries, &ready_key(db, index)?, &[1])
    }

    pub(crate) fn update_rank(
        &self,
        db: &[u8],
        index: u32,
        components: &[Vec<u8>],
        primary: &[u8],
        present: bool,
    ) -> Result<()> {
        let (sort, partition) = components.split_last().ok_or_else(bad)?;
        if partition.first().map(Vec::as_slice) != Some(MARKER) {
            return Err(bad());
        }
        let parts: Vec<_> = partition.iter().map(Vec::as_slice).collect();
        let scope = index_prefix(db, index, &parts)?;
        let key = match pagination::total_key(sort, primary) {
            Ok(key) => key,
            // A live staging still accepts writes under the preceding schema.
            // Track each incompatible historical row idempotently; backfill can
            // resume and the read plan stays disabled until all are repaired.
            Err(Error::Manifest(_)) => {
                use sha2::{Digest, Sha256};
                let bad_key =
                    index_prefix(db, index, &[b"incompatible", &Sha256::digest(primary)])?;
                return if present {
                    self.put_db_raw(SnapshotTable::IndexEntries, &bad_key, &[])
                } else {
                    self.delete_db_raw(SnapshotTable::IndexEntries, &bad_key)
                        .map(drop)
                };
            }
            Err(error) => return Err(error),
        };
        Writer { txn: self, scope }.change(&key, primary, present)
    }
}

#[derive(Clone, Copy)]
pub(crate) struct Directions<'a> {
    pub sort_desc: bool,
    pub key_desc: bool,
    pub tag: &'a str,
}

#[derive(Clone, Copy)]
pub(crate) enum SeekLength {
    /// Fill a window of proven matching entries.
    Rows(usize),
    /// Scan one leaf for residual matches, up to the remaining candidate budget.
    Leaf(usize),
}

impl SeekLength {
    fn limit(self) -> usize {
        match self {
            Self::Rows(n) => n,
            Self::Leaf(n) => n.min(FANOUT),
        }
    }
}

pub(crate) struct RankedRead {
    table: redb::ReadOnlyTable<&'static [u8], &'static [u8]>,
    scope: Vec<u8>,
    pub bytes: usize,
    pub nodes: u32,
    budget: usize,
}
impl RankedRead {
    pub fn new(
        txn: &ReadTxn,
        db: &[u8],
        index: u32,
        partition: &[Vec<u8>],
        budget: usize,
    ) -> Result<Self> {
        let parts: Vec<_> = partition.iter().map(Vec::as_slice).collect();
        let super::Source::Snapshot(snapshot) = &txn.source else {
            return Err(bad());
        };
        if txn.reads.is_some() {
            return Err(bad());
        }
        Ok(Self {
            table: snapshot
                .open_table(super::INDEX_ENTRIES)
                .map_err(super::storage)?,
            scope: index_prefix(db, index, &parts)?,
            bytes: 0,
            nodes: 0,
            budget,
        })
    }
    /// Record reads and retained output share the request's input allowance.
    pub fn limit_additional_bytes(&mut self, remaining: usize) {
        self.budget = self.budget.min(self.bytes.saturating_add(remaining));
    }

    fn load(&mut self, path: &[u8]) -> Result<Node> {
        self.nodes += 1;
        let key = node_key(&self.scope, path);
        let raw = self.table.get(key.as_slice()).map_err(super::storage)?;
        self.bytes = self.bytes.saturating_add(key.len());
        if let Some(raw) = &raw {
            self.bytes = self.bytes.saturating_add(raw.value().len());
        }
        if self.bytes > self.budget {
            return Err(Error::Budget);
        }
        match raw {
            Some(data) => Node::decode(data.value(), path),
            None if path.is_empty() => Ok(Node::Leaf(vec![])),
            None => Err(bad()),
        }
    }
    pub fn total(&mut self) -> Result<u64> {
        Ok(self.load(&[])?.count())
    }
    /// Strict upper bound, including when a cursor row was deleted or moved.
    pub fn bound(&mut self, key: &[u8], inclusive: bool) -> Result<u64> {
        let mut rank = 0;
        let mut path = Vec::new();
        loop {
            match self.load(&path)? {
                Node::Leaf(rows) => {
                    return Ok(rank
                        + rows.partition_point(|(k, _)| {
                            k.as_slice() < key || (inclusive && k.as_slice() == key)
                        }) as u64);
                }
                Node::Branch { prefix, children } => {
                    if !key.starts_with(&prefix) {
                        if key > prefix.as_slice() {
                            rank += children.iter().map(|(_, n)| n).sum::<u64>();
                        }
                        return Ok(rank);
                    }
                    let Some(&next) = key.get(prefix.len()) else {
                        return Ok(rank);
                    };
                    let i = children.partition_point(|(b, _)| *b < next);
                    rank += children[..i].iter().map(|(_, n)| n).sum::<u64>();
                    if children.get(i).map(|(b, _)| *b) != Some(next) {
                        return Ok(rank);
                    }
                    path = child(&prefix, next);
                }
            }
        }
    }
    /// Distinct sort values have disjoint, prefix-free encodings. The primary
    /// key occupies the suffix and is never part of a tie-group bound.
    fn sort_prefix<'k>(key: &'k [u8], tag: &str) -> Result<&'k [u8]> {
        let n = match key.first() {
            Some(0) => 1,
            Some(1) => match tag {
                "number" | "i64" | "u64" => 9,
                "bool" => 2,
                "string" => {
                    let mut i = 1;
                    loop {
                        match key.get(i) {
                            Some(0) => match key.get(i + 1) {
                                Some(0) => break i + 2,
                                Some(255) => i += 2,
                                _ => return Err(bad()),
                            },
                            Some(_) => i += 1,
                            None => return Err(bad()),
                        }
                    }
                }
                _ => return Err(bad()),
            },
            _ => return Err(bad()),
        };
        key.get(..n).ok_or_else(bad)
    }

    fn tie_span(&mut self, key: &[u8], tag: &str, total: u64) -> Result<(u64, u64)> {
        let prefix = Self::sort_prefix(key, tag)?;
        let lo = self.bound(prefix, false)?;
        let hi = match super::keys::prefix_end(prefix) {
            Some(end) => self.bound(&end, false)?,
            None => total,
        };
        Ok((lo, hi))
    }
    pub fn after_key(&mut self, key: &[u8], order: Directions<'_>, total: u64) -> Result<u64> {
        let upper = self.bound(key, !order.key_desc)?;
        if order.sort_desc == order.key_desc {
            return Ok(if order.sort_desc {
                total - upper
            } else {
                upper
            });
        }
        let (lo, hi) = self.tie_span(key, order.tag, total)?;
        Ok(if order.sort_desc {
            total - hi + (upper - lo)
        } else {
            lo + (hi - upper)
        })
    }
    pub fn ordered_window(
        &mut self,
        skip: u64,
        take: usize,
        order: Directions<'_>,
        total: u64,
    ) -> Result<Vec<Entry>> {
        let count = total.saturating_sub(skip).min(take as u64);
        if count == 0 {
            return Ok(vec![]);
        }
        // Work in ascending sort order; a final reversal handles descending sorts.
        let start = if order.sort_desc {
            total - skip - count
        } else {
            skip
        };
        let mut rows = if order.sort_desc == order.key_desc {
            self.window(start, count as usize)?
        } else {
            self.mixed_window(start, start + count, order.tag, total)?
        };
        if rows.len() != count as usize {
            return Err(bad());
        }
        if order.sort_desc {
            rows.reverse();
        }
        Ok(rows)
    }

    /// Keep sort groups ascending but reverse the keys inside each group. Only
    /// the first and last groups can be cut. Reflect their partial intervals
    /// about the group bounds; read the complete interior in a single walk.
    fn mixed_window(&mut self, start: u64, end: u64, tag: &str, total: u64) -> Result<Vec<Entry>> {
        let first = self.window(start, 1)?;
        let (first_lo, first_hi) = self.tie_span(&first.first().ok_or_else(bad)?.0, tag, total)?;
        if end <= first_hi {
            let mut rows = self.window(first_lo + (first_hi - end), (end - start) as usize)?;
            rows.reverse();
            return Ok(rows);
        }
        let last = self.window(end - 1, 1)?;
        let (last_lo, last_hi) = self.tie_span(&last.first().ok_or_else(bad)?.0, tag, total)?;
        let mut rows = Vec::with_capacity((end - start) as usize);
        let mut interior_start = start;
        if start > first_lo {
            rows = self.window(first_lo, (first_hi - start) as usize)?;
            rows.reverse();
            interior_start = first_hi;
        }
        let interior_end = if end < last_hi { last_lo } else { end };
        let mut interior = self.window(interior_start, (interior_end - interior_start) as usize)?;
        let mut rest = interior.as_mut_slice();
        while let Some((key, _)) = rest.first() {
            let prefix = Self::sort_prefix(key, tag)?;
            let count = rest
                .iter()
                .take_while(|(k, _)| k.starts_with(prefix))
                .count();
            let (group, tail) = rest.split_at_mut(count);
            group.reverse();
            rest = tail;
        }
        rows.append(&mut interior);
        if end < last_hi {
            let count = end - last_lo;
            let right = self.window(last_hi - count, count as usize)?;
            rows.extend(right.into_iter().rev());
        }
        Ok(rows)
    }
    /// Seek directly to an exclusive total key. All subtrees before that key
    /// are skipped; a same-direction sequential traversal needs no rank/count.
    pub fn seek(
        &mut self,
        after: Option<&[u8]>,
        length: SeekLength,
        descending: bool,
    ) -> Result<(Vec<Entry>, bool)> {
        let mut out = Vec::with_capacity(length.limit());
        let more = self.collect_after(&[], after, length, descending, &mut out)?;
        Ok((out, more))
    }
    fn collect_after(
        &mut self,
        path: &[u8],
        after: Option<&[u8]>,
        length: SeekLength,
        descending: bool,
        out: &mut Vec<Entry>,
    ) -> Result<bool> {
        match self.load(path)? {
            Node::Leaf(rows) => {
                let left = length.limit() - out.len();
                if descending {
                    let end = after.map_or(rows.len(), |key| {
                        rows.partition_point(|(k, _)| k.as_slice() < key)
                    });
                    out.extend(rows.into_iter().take(end).rev().take(left));
                    Ok(end > left)
                } else {
                    let start =
                        after.map_or(0, |key| rows.partition_point(|(k, _)| k.as_slice() <= key));
                    let more = rows.len() - start > left;
                    out.extend(rows.into_iter().skip(start).take(left));
                    Ok(more)
                }
            }
            Node::Branch { prefix, children } => {
                let mut start = 0;
                let mut end = children.len();
                let mut boundary = None;
                if let Some(key) = after {
                    if key.starts_with(&prefix) {
                        if let Some(&next) = key.get(prefix.len()) {
                            boundary = Some(next);
                            if descending {
                                end = children.partition_point(|(b, _)| *b <= next);
                            } else {
                                start = children.partition_point(|(b, _)| *b < next);
                            }
                        } else if descending {
                            return Ok(false);
                        }
                    } else if (descending && prefix.as_slice() > key)
                        || (!descending && prefix.as_slice() < key)
                    {
                        return Ok(false);
                    }
                }
                for n in 0..end - start {
                    let i = if descending { end - 1 - n } else { start + n };
                    let b = children[i].0;
                    let bound = if boundary == Some(b) { after } else { None };
                    let more =
                        self.collect_after(&child(&prefix, b), bound, length, descending, out)?;
                    if more
                        || out.len() == length.limit()
                        || (matches!(length, SeekLength::Leaf(_)) && !out.is_empty())
                    {
                        // Every remaining child is strictly beyond the bound.
                        return Ok(more || n + 1 < end - start);
                    }
                }
                Ok(false)
            }
        }
    }

    pub fn window(&mut self, skip: u64, take: usize) -> Result<Vec<Entry>> {
        let mut out = Vec::with_capacity(take);
        self.collect(&[], skip, take, &mut out)?;
        Ok(out)
    }
    fn collect(
        &mut self,
        path: &[u8],
        mut skip: u64,
        take: usize,
        out: &mut Vec<Entry>,
    ) -> Result<()> {
        if take == out.len() {
            return Ok(());
        }
        match self.load(path)? {
            Node::Leaf(rows) => out.extend(
                rows.into_iter()
                    .skip(usize::try_from(skip).unwrap_or(usize::MAX))
                    .take(take - out.len()),
            ),
            Node::Branch { prefix, children } => {
                for (b, n) in children {
                    if skip >= n {
                        skip -= n;
                        continue;
                    }
                    self.collect(&child(&prefix, b), skip, take, out)?;
                    if out.len() == take {
                        break;
                    }
                    skip = 0;
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
