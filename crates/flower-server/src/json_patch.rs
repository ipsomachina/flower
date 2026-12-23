//! Bounded RFC 6902 diffs for watch deltas: `add`, `remove` and
//! `replace` operations that turn one JSON value into another.
//!
//! Objects diff by key; arrays keep their common head and tail and edit the
//! middle by index (appends, truncations and splices without a quadratic
//! subsequence search); anything else that differs is replaced. Every diff is
//! bounded in operations, work and pointer bytes: past a bound there is no
//! diff, and the watch sends the whole value instead. No application code
//! runs here.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::io::{self, Write};

use serde::de::IgnoredAny;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use serde_json::value::RawValue;

/// Most operations one delta carries.
pub const MAX_OPERATIONS: usize = 256;
/// Maximum input on either side, and aggregate bytes decoded across nested containers.
const MAX_INPUT_BYTES: usize = 4 * 1024 * 1024;
const MAX_SCAN_BYTES: usize = 16 * 1024 * 1024;
/// Most child references retained/visited over all container decodes.
const MAX_WORK: usize = 100_000;
/// Longest JSON pointer.
const MAX_PATH_BYTES: usize = 16 * 1024;
/// Most pointer bytes one delta carries.
const MAX_TOTAL_PATH_BYTES: usize = 64 * 1024;
/// Most pointer bytes one diff builds while walking, emitted or not.
const MAX_TRAVERSED_PATH_BYTES: usize = 1024 * 1024;
/// Maximum serialized patch body.
const MAX_PATCH_BYTES: usize = 64 * 1024;

/// One operation, borrowing its value from the newer document.
#[derive(Debug, Serialize)]
#[serde(tag = "op", rename_all = "lowercase")]
pub enum Operation<'a, T: ?Sized = Value> {
    /// Insert at `path` (before the index, for arrays).
    Add {
        /// JSON pointer.
        path: String,
        /// Inserted value.
        value: &'a T,
    },
    /// Remove what `path` names.
    Remove {
        /// JSON pointer.
        path: String,
    },
    /// Replace what `path` names.
    Replace {
        /// JSON pointer.
        path: String,
        /// New value.
        value: &'a T,
    },
}

// Decode only one container level, borrowing each child's complete JSON. Two
// equal slices are the same value because the engine renders canonical JSON.
// A changed number travels verbatim, including -0 and the shortest decimal
// for the engine's exact binary64, independent of serde_json feature flags.
enum Children<'a> {
    Object(BTreeMap<Cow<'a, str>, &'a [u8]>),
    Array(Vec<&'a [u8]>),
}

// A literal "$serde_json::private::RawValue" can be the first member
// of an ordinary object. RawValue rejects containers with such a member.
// Ask serde_json to skip one JSON value and retain its exact input range.
// Only values actually emitted in a patch need RawValue validation.
struct Cursor<'a>(&'a [u8]);

impl<'a> Cursor<'a> {
    fn trim(&mut self) -> &'a [u8] {
        while matches!(self.0.first(), Some(b' ' | b'\t' | b'\n' | b'\r')) {
            self.0 = &self.0[1..];
        }
        self.0
    }

    fn take(&mut self, byte: u8) -> bool {
        if self.trim().first() != Some(&byte) {
            return false;
        }
        self.0 = &self.0[1..];
        true
    }

    fn read<T: Deserialize<'a>>(&mut self) -> Option<T> {
        let mut tokens = serde_json::Deserializer::from_slice(self.0).into_iter::<T>();
        let token = tokens.next()?.ok()?;
        self.0 = &self.0[tokens.byte_offset()..];
        Some(token)
    }

    fn child(&mut self, work: &mut usize) -> Option<&'a [u8]> {
        *work = work.checked_sub(1)?;
        let start = self.trim();
        self.read::<IgnoredAny>()?;
        Some(&start[..start.len() - self.0.len()])
    }
}

struct Diff<'a> {
    operations: Vec<Operation<'a, RawValue>>,
    work_left: usize,
    scan_left: usize,
    path_bytes: usize,
    traversed: usize,
}

impl<'a> Diff<'a> {
    fn new() -> Self {
        Self {
            operations: Vec::new(),
            work_left: MAX_WORK,
            scan_left: MAX_SCAN_BYTES,
            path_bytes: 0,
            traversed: 0,
        }
    }

    fn children<'d>(&mut self, json: &'d [u8]) -> Option<Children<'d>> {
        self.scan_left = self.scan_left.checked_sub(json.len())?;
        #[derive(Deserialize)]
        struct Key<'a>(#[serde(borrow)] Cow<'a, str>);

        let mut input = Cursor(json);
        let children = if input.take(b'{') {
            let mut fields = BTreeMap::new();
            if !input.take(b'}') {
                loop {
                    let Key(key) = input.read()?;
                    if !input.take(b':') {
                        return None;
                    }
                    if fields
                        .insert(key, input.child(&mut self.work_left)?)
                        .is_some()
                    {
                        return None;
                    }
                    if !input.take(b',') {
                        break;
                    }
                }
                input.take(b'}').then_some(())?;
            }
            Children::Object(fields)
        } else {
            input.take(b'[').then_some(())?;
            let mut items = Vec::new();
            if !input.take(b']') {
                loop {
                    items.push(input.child(&mut self.work_left)?);
                    if !input.take(b',') {
                        break;
                    }
                }
                input.take(b']').then_some(())?;
            }
            Children::Array(items)
        };
        input.trim().is_empty().then_some(children)
    }

    fn push(&mut self, operation: Operation<'a, RawValue>) -> Option<()> {
        let path = match &operation {
            Operation::Add { path, .. }
            | Operation::Remove { path }
            | Operation::Replace { path, .. } => path,
        };
        self.path_bytes += path.len();
        if self.operations.len() >= MAX_OPERATIONS || self.path_bytes > MAX_TOTAL_PATH_BYTES {
            return None;
        }
        self.operations.push(operation);
        Some(())
    }

    /// The pointer of `parent`'s child `key`, escaped within both byte budgets.
    fn path(&mut self, parent: &str, key: &str) -> Option<String> {
        let unescaped = parent.len() + key.len() + 1;
        if unescaped > MAX_PATH_BYTES {
            return None;
        }
        let bytes = unescaped + key.bytes().filter(|b| matches!(b, b'~' | b'/')).count();
        self.traversed += bytes;
        if bytes > MAX_PATH_BYTES || self.traversed > MAX_TRAVERSED_PATH_BYTES {
            return None;
        }
        let mut path = String::with_capacity(bytes);
        path.push_str(parent);
        path.push('/');
        for c in key.chars() {
            match c {
                '~' => path.push_str("~0"),
                '/' => path.push_str("~1"),
                c => path.push(c),
            }
        }
        Some(path)
    }

    fn walk(&mut self, left: &[u8], right: &'a [u8], path: String, depth: usize) -> Option<()> {
        if depth > 128 {
            return None;
        }
        if left == right {
            return Some(());
        }
        match (*left.first()?, *right.first()?) {
            (b'{', b'{') => {
                let (Children::Object(left), Children::Object(right)) =
                    (self.children(left)?, self.children(right)?)
                else {
                    return None;
                };
                for key in left.keys() {
                    if !right.contains_key(key) {
                        let path = self.path(&path, key)?;
                        self.push(Operation::Remove { path })?;
                    }
                }
                for (key, value) in right {
                    match left.get(&key) {
                        Some(previous) if *previous == value => {}
                        Some(previous) => {
                            let child = self.path(&path, &key)?;
                            self.walk(previous, value, child, depth + 1)?;
                        }
                        None => {
                            let child = self.path(&path, &key)?;
                            self.push(Operation::Add {
                                path: child,
                                value: serde_json::from_slice(value).ok()?,
                            })?;
                        }
                    }
                }
            }
            (b'[', b'[') => {
                let (Children::Array(left), Children::Array(right)) =
                    (self.children(left)?, self.children(right)?)
                else {
                    return None;
                };
                let shorter = left.len().min(right.len());
                let head = left.iter().zip(&right).take_while(|(a, b)| a == b).count();
                let tail = left
                    .iter()
                    .rev()
                    .zip(right.iter().rev())
                    .take(shorter - head)
                    .take_while(|(a, b)| a == b)
                    .count();
                let old_end = left.len() - tail;
                let new_end = right.len() - tail;
                for index in head..old_end.min(new_end) {
                    if left[index] != right[index] {
                        let child = self.path(&path, &index.to_string())?;
                        self.walk(left[index], right[index], child, depth + 1)?;
                    }
                }
                for index in (new_end..old_end).rev() {
                    let child = self.path(&path, &index.to_string())?;
                    self.push(Operation::Remove { path: child })?;
                }
                for (index, value) in right.iter().enumerate().take(new_end).skip(old_end) {
                    let child = self.path(&path, &index.to_string())?;
                    self.push(Operation::Add {
                        path: child,
                        value: serde_json::from_slice(value).ok()?,
                    })?;
                }
            }
            _ => {
                // Parent container decoding already validated its children.
                // A root replacement can also be requested by the decoded-value API.
                if depth == 0 {
                    serde_json::from_slice::<IgnoredAny>(left).ok()?;
                }
                self.push(Operation::Replace {
                    path,
                    value: serde_json::from_slice(right).ok()?,
                })?;
            }
        }
        Some(())
    }
}

// Skip the common prefix of two engine-rendered arrays without building
// either list of offsets. A single insertion, deletion or replacement
// leaves an identical suffix at a JSON element boundary. All other edits
// use the bounded general diff below.
fn sparse<'a>(left: &[u8], right: &'a [u8]) -> Option<Vec<Operation<'a, RawValue>>> {
    if right.len() < 4096 {
        return None;
    }
    let mut a = Cursor(left.strip_prefix(b"[")?);
    let mut b = Cursor(right.strip_prefix(b"[")?);
    let mut diff = Diff::new();
    for index in 0..MAX_WORK {
        // A shared final element may have a single new or deleted successor.
        if a.0 == b"]" {
            let value = b.child(&mut diff.work_left)?;
            if b.0 != b"]" {
                return None;
            }
            diff.push(Operation::Add {
                path: format!("/{index}"),
                value: serde_json::from_slice(value).ok()?,
            })?;
            return Some(diff.operations);
        }
        let start = a.0;
        let old = a.child(&mut diff.work_left)?;
        if b.0 == b"]" {
            if a.0 != b"]" {
                return None;
            }
            diff.push(Operation::Remove {
                path: format!("/{index}"),
            })?;
            return Some(diff.operations);
        }
        // Verify the right boundary too. A number may be a prefix of another.
        if let Some(tail) = b.0.strip_prefix(old)
            && matches!(tail.first(), Some(b',' | b']'))
        {
            a.0 = a.0.strip_prefix(b",").unwrap_or(a.0);
            b.0 = tail.strip_prefix(b",").unwrap_or(tail);
            continue;
        }
        let path = format!("/{index}");
        if a.0.strip_prefix(b",") == Some(b.0) {
            diff.push(Operation::Remove { path })?;
        } else {
            let new = b.child(&mut diff.work_left)?;
            if b.0.strip_prefix(b",") == Some(start) {
                diff.push(Operation::Add {
                    path,
                    value: serde_json::from_slice(new).ok()?,
                })?;
            } else if a.0 == b.0 {
                diff.walk(old, new, path, 1)?;
            } else {
                return None;
            }
        }
        return Some(diff.operations);
    }
    None
}

fn operations<'a>(left: &[u8], right: &'a [u8]) -> Option<Vec<Operation<'a, RawValue>>> {
    if left.len().max(right.len()) > MAX_INPUT_BYTES {
        return None;
    }
    let mut diff = Diff::new();
    // Decode the root container while collecting its child slices. Parsing
    // both whole documents as RawValue first would scan each of them twice.
    diff.walk(left, right, String::new(), 0)?;
    Some(diff.operations)
}

/// Write into one bounded buffer, including when a single replacement is huge.
struct LimitedBuffer {
    bytes: Vec<u8>,
    limit: usize,
}

impl Write for LimitedBuffer {
    fn write(&mut self, chunk: &[u8]) -> io::Result<usize> {
        if chunk.len() > self.limit - self.bytes.len() {
            return Err(io::Error::other("patch byte limit"));
        }
        self.bytes.extend_from_slice(chunk);
        Ok(chunk.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn encode_bounded(value: &impl Serialize, limit: usize) -> Option<Vec<u8>> {
    let mut buffer = LimitedBuffer {
        bytes: Vec::new(),
        limit,
    };
    serde_json::to_writer(&mut buffer, value).ok()?;
    Some(buffer.bytes)
}

/// A bounded patch between two canonical rendered results, if its body is
/// smaller than the new result. The hub checks framing and subscriber base
/// before sending. Pass the exact bytes that go into the snapshot envelope.
pub fn diff_rendered(left: &[u8], right: &[u8]) -> Option<String> {
    if left.len().max(right.len()) > MAX_INPUT_BYTES || left == right {
        return None;
    }
    let operations = sparse(left, right).or_else(|| operations(left, right))?;
    if operations.is_empty() {
        return None;
    }
    let limit = MAX_PATCH_BYTES.min(right.len().saturating_sub(1));
    String::from_utf8(encode_bounded(&operations, limit)?).ok()
}

// Callers of the decoded-value API can construct trees deeper than a Flower
// result. Bound both the walk and serde's recursion before rendering those trees.
fn encode_decoded(value: &Value) -> Option<Vec<u8>> {
    fn check(value: &Value, depth: usize, work: &mut usize) -> Option<()> {
        *work = work.checked_sub(1)?;
        if depth > 128 {
            return None;
        }
        match value {
            Value::Array(values) => values.iter().try_for_each(|v| check(v, depth + 1, work)),
            Value::Object(values) => values.values().try_for_each(|v| check(v, depth + 1, work)),
            _ => Some(()),
        }
    }
    let mut work = MAX_WORK;
    check(value, 0, &mut work)?;
    encode_bounded(value, MAX_INPUT_BYTES)
}

/// Compute operations on decoded values. The watch uses [`diff_rendered`]
/// directly to preserve the original numeric lexemes and borrow subtrees.
pub fn diff<'a>(left: &Value, right: &'a Value) -> Option<Vec<Operation<'a>>> {
    let before = encode_decoded(left)?;
    let after = encode_decoded(right)?;
    operations(&before, &after)?
        .into_iter()
        .map(|op| {
            Some(match op {
                Operation::Remove { path } => Operation::Remove { path },
                Operation::Add { path, .. } => Operation::Add {
                    value: right.pointer(&path)?,
                    path,
                },
                Operation::Replace { path, .. } => Operation::Replace {
                    value: right.pointer(&path)?,
                    path,
                },
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn large_arrays_skip_unchanged_rows_but_check_number_boundaries() {
        let padding = "p".repeat(4096);
        for (old, new, path) in [
            ("1,2", "10,2", "/0"),
            ("1,2", "1,0,2", "/1"),
            ("1,2", "1,2,0", "/2"),
            ("1,2", "2", "/0"),
            ("1,2", "1", "/1"),
            (r#"{"a":[",]",1]},2"#, r#"{"a":[",]",10]},2"#, "/0/a/1"),
        ] {
            for at_end in [true, false] {
                let wrap = |v: &str| {
                    if at_end {
                        format!(r#"[{v},"{padding}"]"#)
                    } else {
                        format!(r#"["{padding}",{v}]"#)
                    }
                };
                let a = wrap(old);
                let b = wrap(new);
                let patch = sparse(a.as_bytes(), b.as_bytes()).unwrap();
                assert_eq!(patch.len(), 1);
                if at_end {
                    assert_eq!(serde_json::to_value(&patch).unwrap()[0]["path"], path);
                }
                assert_eq!(
                    diff_rendered(a.as_bytes(), b.as_bytes()),
                    Some(
                        serde_json::to_string(&operations(a.as_bytes(), b.as_bytes()).unwrap())
                            .unwrap()
                    )
                );
            }
        }
    }

    /// Apply operations the way the client does.
    fn apply(value: &mut Value, operations: &[Operation<'_>]) {
        for operation in operations {
            let (path, replacement) = match operation {
                Operation::Add { path, value } | Operation::Replace { path, value } => {
                    (path, Some(*value))
                }
                Operation::Remove { path } => (path, None),
            };
            if path.is_empty() {
                *value = replacement.unwrap().clone();
                continue;
            }
            let (parent, key) = path.rsplit_once('/').unwrap();
            let key = key.replace("~1", "/").replace("~0", "~");
            match value.pointer_mut(parent).unwrap() {
                Value::Object(object) => match replacement {
                    Some(value) => {
                        object.insert(key, value.clone());
                    }
                    None => assert!(object.remove(&key).is_some()),
                },
                Value::Array(array) => {
                    let index: usize = key.parse().unwrap();
                    match operation {
                        Operation::Add { value, .. } => array.insert(index, (*value).clone()),
                        Operation::Replace { value, .. } => array[index] = (*value).clone(),
                        Operation::Remove { .. } => {
                            array.remove(index);
                        }
                    }
                }
                _ => panic!("invalid patch target"),
            }
        }
    }

    #[test]
    fn pointers_and_splices_reconstruct_exact_values() {
        for (left, right) in [
            (
                json!({"~/": {"": 1}, "removed": null}),
                json!({"~/": {"": 2}, "added": true}),
            ),
            (json!([1, 2, 3]), json!([1, 2, 3, 4])),
            (json!([1, 2, 3]), json!([1])),
            (json!([1, 2, 3]), json!([1, 8, 9, 2, 3])),
            (json!([1, 8, 9, 2, 3]), json!([1, 2, 3])),
            (json!([{"a": 1}, {"b": 2}]), json!([{"a": 2}, {"b": 2}])),
            (json!(null), json!({"x": true})),
            (json!({"same": [1]}), json!({"same": [1]})),
        ] {
            let operations = diff(&left, &right).unwrap();
            let mut actual = left;
            apply(&mut actual, &operations);
            assert_eq!(actual, right);
        }
        assert!(diff(&json!({"a": 1}), &json!({"a": 1})).unwrap().is_empty());
    }

    #[test]
    fn random_arrays_and_objects_round_trip() {
        let mut seed = 12345_u64;
        let mut next = || {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed
        };
        for _ in 0..2000 {
            let left: Vec<_> = (0..next() % 20).map(|_| json!({"v": next() % 8})).collect();
            let right: Vec<_> = (0..next() % 20).map(|_| json!({"v": next() % 8})).collect();
            let mut actual = json!({"array": left, "before": true});
            let target = json!({"array": right, "after": false});
            let operations = diff(&actual, &target).unwrap();
            apply(&mut actual, &operations);
            assert_eq!(actual, target);
        }
    }

    #[test]
    fn wire_numbers_and_escaped_keys_are_borrowed_exactly() {
        let padding = "x".repeat(300);
        let before = format!(r#"{{"pad":"{padding}","a/b~":{{"n":2,"z":[-0]}}}}"#);
        let after = format!(r#"{{"pad":"{padding}","a/b~":{{"n":1.9999999999999998,"z":[0]}}}}"#);
        let patch = diff_rendered(before.as_bytes(), after.as_bytes()).unwrap();
        assert_eq!(
            patch,
            r#"[{"op":"replace","path":"/a~1b~0/n","value":1.9999999999999998},{"op":"replace","path":"/a~1b~0/z/0","value":0}]"#
        );
        assert!(
            diff_rendered(after.as_bytes(), before.as_bytes())
                .unwrap()
                .contains(r#""value":-0}"#)
        );
    }

    #[test]
    fn literal_private_keys_do_not_suppress_sibling_changes() {
        let pad = "p".repeat(300);
        let before =
            format!(r#"{{"pad":"{pad}","x":[{{"$serde_json::private::RawValue":"2"}}],"z":0}}"#);
        let after = format!(r#"{{"pad":"{pad}","x":[2],"z":-0}}"#);
        assert_eq!(
            diff_rendered(before.as_bytes(), after.as_bytes()).as_deref(),
            Some(
                r#"[{"op":"replace","path":"/x/0","value":2},{"op":"replace","path":"/z","value":-0}]"#
            )
        );
        // A literal object that cannot be emitted safely as RawValue
        // requires a complete snapshot, never a partial patch.
        assert!(diff_rendered(after.as_bytes(), before.as_bytes()).is_none());
    }

    #[test]
    fn oversize_or_invalid_candidates_fall_back() {
        let pad = "p".repeat(MAX_PATCH_BYTES);
        let before = format!(r#"{{"a":"","pad":"{pad}"}}"#);
        let after = format!(r#"{{"a":"{pad}","pad":"{pad}"}}"#);
        assert!(diff_rendered(before.as_bytes(), after.as_bytes()).is_none());
        assert!(diff_rendered(before.as_bytes(), b"{").is_none());
        let trailing = format!("{before} invalid");
        assert!(diff_rendered(trailing.as_bytes(), after.as_bytes()).is_none());
        let ambiguous = format!(r#"{{"a":1,"a":2,"pad":"{pad}"}}"#);
        assert!(diff_rendered(before.as_bytes(), ambiguous.as_bytes()).is_none());
    }

    #[test]
    fn decoded_inputs_are_depth_bounded_before_serialization() {
        let deep = (0..140).fold(Value::Null, |v, _| Value::Array(vec![v]));
        assert!(diff(&Value::Null, &deep).is_none());
        assert!(diff(&deep, &Value::Null).is_none());
    }

    #[test]
    fn excessive_operations_work_and_pointers_give_up() {
        assert!(diff(&json!([]), &json!(vec![0; MAX_OPERATIONS + 1])).is_none());
        let left = json!(vec![0; MAX_WORK]);
        let mut right = left.clone();
        right[0] = json!(1);
        assert!(diff(&left, &right).is_none());
        let huge = "x".repeat(MAX_PATH_BYTES + 1);
        assert!(diff(&json!({}), &json!({huge: 1})).is_none());
        let shared = "x".repeat(8 * 1024);
        let children: serde_json::Map<_, _> = (0..200)
            .map(|index| (index.to_string(), json!(index)))
            .collect();
        let left = json!({shared.clone(): children});
        let mut right = left.clone();
        for value in right[&shared].as_object_mut().unwrap().values_mut() {
            *value = json!(-1);
        }
        assert!(
            diff(&left, &right).is_none(),
            "long shared prefixes exhaust the pointer budget"
        );
    }
}
