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
use std::fmt;
use std::io::{self, Write};

use serde::de::{Error as _, MapAccess, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize};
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
    Object(BTreeMap<Cow<'a, str>, &'a RawValue>),
    Array(Vec<&'a RawValue>),
}

struct ReadChildren<'a>(&'a mut usize);

impl<'de> Visitor<'de> for ReadChildren<'_> {
    type Value = Children<'de>;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a rendered object or array")
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
        let mut items = Vec::new();
        while let Some(value) = seq.next_element()? {
            *self.0 = self
                .0
                .checked_sub(1)
                .ok_or_else(|| A::Error::custom("work limit"))?;
            items.push(value);
        }
        Ok(Children::Array(items))
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        #[derive(Deserialize)]
        struct Key<'a>(#[serde(borrow)] Cow<'a, str>);

        let mut fields = BTreeMap::new();
        while let Some((Key(key), value)) = map.next_entry()? {
            *self.0 = self
                .0
                .checked_sub(1)
                .ok_or_else(|| A::Error::custom("work limit"))?;
            if fields.insert(key, value).is_some() {
                return Err(A::Error::custom("duplicate object key"));
            }
        }
        Ok(Children::Object(fields))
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
    fn children<'d>(&mut self, json: &'d [u8]) -> Option<Children<'d>> {
        self.scan_left = self.scan_left.checked_sub(json.len())?;
        let mut decoder = serde_json::Deserializer::from_slice(json);
        let children = decoder
            .deserialize_any(ReadChildren(&mut self.work_left))
            .ok()?;
        decoder.end().ok()?;
        Some(children)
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
                        Some(previous) if previous.get() == value.get() => {}
                        Some(previous) => {
                            let child = self.path(&path, &key)?;
                            self.walk(
                                previous.get().as_bytes(),
                                value.get().as_bytes(),
                                child,
                                depth + 1,
                            )?;
                        }
                        None => {
                            let child = self.path(&path, &key)?;
                            self.push(Operation::Add { path: child, value })?;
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
                let head = left
                    .iter()
                    .zip(&right)
                    .take_while(|(a, b)| a.get() == b.get())
                    .count();
                let tail = left
                    .iter()
                    .rev()
                    .zip(right.iter().rev())
                    .take(shorter - head)
                    .take_while(|(a, b)| a.get() == b.get())
                    .count();
                let old_end = left.len() - tail;
                let new_end = right.len() - tail;
                for index in head..old_end.min(new_end) {
                    if left[index].get() != right[index].get() {
                        let child = self.path(&path, &index.to_string())?;
                        self.walk(
                            left[index].get().as_bytes(),
                            right[index].get().as_bytes(),
                            child,
                            depth + 1,
                        )?;
                    }
                }
                for index in (new_end..old_end).rev() {
                    let child = self.path(&path, &index.to_string())?;
                    self.push(Operation::Remove { path: child })?;
                }
                for (index, value) in right.iter().enumerate().take(new_end).skip(old_end) {
                    let child = self.path(&path, &index.to_string())?;
                    self.push(Operation::Add { path: child, value })?;
                }
            }
            _ => {
                // Parent container decoding already validated its children.
                // A root replacement can also be requested by the decoded-value API.
                if depth == 0 {
                    serde_json::from_slice::<&RawValue>(left).ok()?;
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

fn operations<'a>(left: &[u8], right: &'a [u8]) -> Option<Vec<Operation<'a, RawValue>>> {
    if left.len().max(right.len()) > MAX_INPUT_BYTES {
        return None;
    }
    let mut diff = Diff {
        operations: Vec::new(),
        work_left: MAX_WORK,
        scan_left: MAX_SCAN_BYTES,
        path_bytes: 0,
        traversed: 0,
    };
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
    let operations = operations(left, right)?;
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
