use super::*;
use crate::{
    GroupStore,
    json::{parse_value, render},
};
use flower_sdk::{
    FlowerType, SqlBudget, Value,
    schema::{Field, Schema},
};
use rand::{Rng, SeedableRng, rngs::StdRng};
use std::collections::BTreeMap;

const DB: &[u8] = b"routes";
const INDEX: u32 = 17;
const COLLECTION: u32 = 7;

fn memory_store() -> GroupStore {
    GroupStore::from_database(
        redb::Database::builder()
            .create_with_backend(redb::backends::InMemoryBackend::new())
            .unwrap(),
        None,
    )
    .unwrap()
}
fn components(sort: &Value, tag: &str) -> Vec<Vec<u8>> {
    vec![MARKER.to_vec(), pagination::ordered(sort, tag).unwrap()]
}
fn id(i: usize) -> String {
    format!(
        "{}-{i}",
        ["", "A", "aa", "a\0", "Ä", "雪", "aa\0x", "😀"][i % 8]
    )
}

fn replace(write: &WriteTxn, id: &str, val: Option<&Value>, tag: &str) {
    let pk = render(&Value::from(id)).unwrap();
    if let Some(old) = write.get_record(DB, COLLECTION, &pk).unwrap() {
        let old = parse_value(&old).unwrap();
        let k = old.as_object().unwrap().get("sort").unwrap_or(&Value::Null);
        write
            .update_rank(DB, INDEX, &components(k, tag), &pk, false)
            .unwrap();
    }
    if let Some(v) = val {
        let row = Value::Object(BTreeMap::from([("sort".to_string(), v.clone())]));
        write
            .put_record(DB, COLLECTION, &pk, &render(&row).unwrap())
            .unwrap();
        write
            .update_rank(DB, INDEX, &components(v, tag), &pk, true)
            .unwrap();
    } else {
        write.delete_record(DB, COLLECTION, &pk).unwrap();
    }
}
fn oracle_plan(schema: Schema, desc: bool, key_desc: bool) -> flower_sql::Plan {
    let nullable = Schema::Nullable {
        inner: Box::leak(Box::new(schema)),
    };
    let fields = Box::leak(Box::new([Field {
        name: "sort",
        schema: nullable,
        optional: true,
    }]));
    let dir = if desc { "DESC" } else { "ASC" };
    let tie = if key_desc { "DESC" } else { "ASC" };
    flower_sql::Plan::bind(
        &format!("SELECT _key AS id FROM rows ORDER BY sort {dir}, _key {tie} LIMIT 10000"),
        String::SCHEMA,
        Schema::Object { fields },
        <()>::SCHEMA,
        Schema::Object {
            fields: &[Field {
                name: "id",
                schema: String::SCHEMA,
                optional: false,
            }],
        },
        SqlBudget::scan(10000, 64 << 20, 10_000_000),
        false,
    )
    .unwrap()
}
fn oracle(view: &ReadTxn, plan: &flower_sql::Plan) -> Vec<Vec<u8>> {
    let mut eval = plan.evaluator(&Value::Null, 0).unwrap();
    for (pk, raw) in view
        .scan_records(DB, COLLECTION, None, None, None, false)
        .unwrap()
    {
        eval.push(parse_value(&pk).unwrap(), parse_value(&raw).unwrap())
            .unwrap();
    }
    eval.finish()
        .unwrap()
        .into_iter()
        .map(|r| render(&r.as_object().unwrap()["id"]).unwrap())
        .collect()
}
#[test]
fn ranked_pages_match_sql_after_commits_rollbacks_and_restore() {
    use flower_sdk::typed::{DecimalI64, DecimalU64};
    let corpora = [
        (
            "number",
            f64::SCHEMA,
            vec![
                -f64::MAX,
                -1.0,
                -0.0,
                0.0,
                f64::from_bits(1),
                0.25,
                99.0,
                2f64.powi(53),
                f64::MAX,
            ]
            .into_iter()
            .map(Value::Number)
            .collect::<Vec<_>>(),
        ),
        (
            "i64",
            DecimalI64::SCHEMA,
            [
                "-9223372036854775808",
                "-1",
                "-0",
                "0",
                "007",
                "7",
                "9223372036854775807",
            ]
            .map(Value::from)
            .to_vec(),
        ),
        (
            "u64",
            DecimalU64::SCHEMA,
            [
                "0",
                "000",
                "1",
                "07",
                "7",
                "9223372036854775808",
                "18446744073709551615",
            ]
            .map(Value::from)
            .to_vec(),
        ),
        (
            "string",
            String::SCHEMA,
            [
                "", "a", "A", "aa", "a\0", "a\0x", "\u{7f}", "😀", "é", "e\u{301}",
            ]
            .map(Value::from)
            .to_vec(),
        ),
        (
            "bool",
            bool::SCHEMA,
            vec![Value::Bool(true), Value::Bool(false)],
        ),
    ];
    for (tag, schema, mut vals) in corpora {
        vals.push(Value::Null);
        let plans = [(false, false), (true, true), (false, true), (true, false)].map(|(d, k)| {
            (
                oracle_plan(schema, d, k),
                Directions {
                    tag,
                    sort_desc: d,
                    key_desc: k,
                },
            )
        });
        let store = memory_store();
        let mut rng = StdRng::seed_from_u64(22);
        for round in 0..15 {
            let previous = store.begin_read().unwrap();
            let before = oracle(&previous, &plans[0].0);
            let write = store.begin_write().unwrap();
            for _ in 0..80 {
                let id = id(rng.random_range(0..300));
                let v = (!rng.random_bool(0.20)).then(|| &vals[rng.random_range(0..vals.len())]);
                replace(&write, &id, v, tag);
            }
            if round % 5 == 4 {
                drop(write);
            } else {
                write.commit().unwrap();
            }
            let read = store.begin_read().unwrap();
            let mut reader =
                RankedRead::new(&read, DB, INDEX, &[MARKER.to_vec()], usize::MAX).unwrap();
            assert_eq!(oracle(&previous, &plans[0].0), before);
            let asc = oracle(&read, &plans[0].0);
            if round % 5 == 4 {
                assert_eq!(asc, before);
            }
            assert_eq!(reader.total().unwrap(), asc.len() as u64);
            for (plan, direction) in &plans {
                let ordered = oracle(&read, plan);
                for k in (0..ordered.len()).step_by(13) {
                    let take = 13.min(ordered.len() - k);
                    let page = reader
                        .ordered_window(k as u64, take, *direction, ordered.len() as u64)
                        .unwrap();
                    assert_eq!(
                        page.iter().map(|(_, id)| id.clone()).collect::<Vec<_>>(),
                        ordered[k..k + take]
                    );
                    if direction.key_desc == direction.sort_desc {
                        let after = if k > 0 {
                            let prev = reader
                                .ordered_window((k - 1) as u64, 1, *direction, ordered.len() as u64)
                                .unwrap();
                            Some(prev[0].0.clone())
                        } else {
                            None
                        };
                        assert_eq!(
                            reader
                                .seek(after.as_deref(), SeekLength::Rows(take), direction.key_desc)
                                .unwrap(),
                            (page.clone(), k + take < ordered.len())
                        );
                        let (leaf, more) = reader
                            .seek(after.as_deref(), SeekLength::Leaf(take), direction.key_desc)
                            .unwrap();
                        assert!(!leaf.is_empty());
                        assert_eq!(leaf, page[..leaf.len()]);
                        assert_eq!(more, k + leaf.len() < ordered.len());
                    }
                    for (n, (key, _)) in page.iter().enumerate() {
                        assert_eq!(
                            reader
                                .after_key(key, *direction, ordered.len() as u64)
                                .unwrap(),
                            (k + n + 1) as u64
                        );
                    }
                }
            }
        }
        let (meta, payload) = crate::snapshot::encode_snapshot(&store, DB).unwrap();
        let restored = memory_store();
        crate::snapshot::apply_snapshot(&restored, &meta, &payload).unwrap();
        let read = restored.begin_read().unwrap();
        let expected = oracle(&read, &plans[0].0);
        let mut reader = RankedRead::new(&read, DB, INDEX, &[MARKER.to_vec()], 1 << 24).unwrap();
        assert_eq!(
            reader
                .window(0, expected.len())
                .unwrap()
                .into_iter()
                .map(|(_, id)| id)
                .collect::<Vec<_>>(),
            expected
        );
    }
}

#[test]
fn ranked_patch_replay_and_snapshot_preserve_guarded_record_decisions() {
    use crate::{
        engine::Engine,
        entity, patch,
        storage::{keys::encode_record_key, meta},
    };

    let mut leader = Engine::new(memory_store());
    let mut restored = Engine::new(memory_store());
    let key = br#""delivery""#;
    let address = encode_record_key(DB, COLLECTION, key).unwrap();
    let index = |sort, present| patch::IndexWrite {
        index: INDEX,
        components: components(&Value::Number(sort), "number"),
        primary: key.to_vec(),
        present,
    };
    // This is the original success journal with the ranked index marker.
    let mut change = patch::Patch {
        failed: false,
        db: DB.into(),
        versions: vec![],
        records: vec![patch::RecordWrite {
            collection: COLLECTION,
            key: key.to_vec(),
            value: Some(br#"{"sort":1}"#.to_vec()),
        }],
        indexes: vec![index(1., true)],
        derived: vec![],
        drops: vec![],
        receipts: vec![],
        result: b"null".to_vec(),
        expected_revision: None,
        base_revision: 0,
        entity: Default::default(),
    };
    let original = patch::encode_patch(&change).unwrap();
    assert_eq!(original[0], 1);
    leader.apply_patch(&original, 1).unwrap().result.unwrap();
    let w = leader.store().begin_write().unwrap();
    assert_eq!(w.record_stamp(&address).unwrap(), Some(0));
    w.finish_rank(DB, INDEX).unwrap();
    w.commit().unwrap();
    // A real ranked view uses the same tables and unversioned record frame;
    // only its historical payload version differs from this build.
    let (meta, mut image) = crate::snapshot::encode_snapshot(leader.store(), DB).unwrap();
    image[0] = 8;
    crate::snapshot::apply_snapshot(restored.store(), &meta, &image).unwrap();
    let secret = [42; 32];
    let version = entity::validator(&secret, address.clone(), 0).unwrap();
    change.entity =
        entity::EntityPatch::prepare(true, entity::Guard::new(COLLECTION, key.to_vec(), &version));
    change.records[0].value = Some(br#"{"sort":2}"#.to_vec());
    change.indexes = vec![index(1., false), index(2., true)];
    let guarded = patch::encode_patch(&change).unwrap();
    assert_eq!(guarded[0], 4);
    for engine in [&mut leader, &mut restored] {
        let w = engine.store().begin_write().unwrap();
        w.set_meta(DB, meta::ENTITY_SECRET, &secret).unwrap();
        w.commit().unwrap();
        let accepted = engine.apply_patch(&guarded, 2).unwrap();
        accepted.result.unwrap();
        let rejected = engine.apply_patch(&guarded, 3).unwrap();
        assert_eq!(rejected.result.unwrap_err().code, "stale_entity");
        let read = engine.store().begin_read().unwrap();
        assert_eq!(
            read.get_stamped(&address).unwrap(),
            Some((br#"{"sort":2}"#.to_vec(), accepted.revision))
        );
        assert!(read.rank_ready(DB, INDEX).unwrap());
        let mut tree = RankedRead::new(&read, DB, INDEX, &[MARKER.to_vec()], 4096).unwrap();
        let new_key =
            pagination::total_key(&components(&Value::Number(2.), "number")[1], key).unwrap();
        assert_eq!(tree.window(0, 5).unwrap(), vec![(new_key, key.to_vec())]);
    }
}

#[test]
fn count_and_seek_beyond_ten_thousand_rows() {
    let store = memory_store();
    let w = store.begin_write().unwrap();
    for i in 0..10_102 {
        let v = Value::Number((i % 31) as f64);
        w.update_rank(
            DB,
            INDEX,
            &components(&v, "number"),
            &render(&Value::from(id(i))).unwrap(),
            true,
        )
        .unwrap();
    }
    w.commit().unwrap();
    let read = store.begin_read().unwrap();
    let mut tree = RankedRead::new(&read, DB, INDEX, &[MARKER.to_vec()], 1 << 20).unwrap();
    assert_eq!(tree.total().unwrap(), 10_102);
    let last = tree.window(10_100, 25).unwrap();
    assert_eq!(last.len(), 2);
    assert_eq!(tree.bound(&last[0].0, true).unwrap(), 10_101);
    assert!(tree.nodes < 40, "{}", tree.nodes);
}

#[test]
fn moving_boundaries_survive_a_deleted_key_and_a_vanished_tie_group() {
    let store = memory_store();
    let write = store.begin_write().unwrap();
    for (id, priority) in [("a", 1), ("b", 1), ("c", 1), ("d", 2), ("e", 3)] {
        replace(&write, id, Some(&Value::Number(priority as f64)), "number");
    }
    write.commit().unwrap();
    let write = store.begin_write().unwrap();
    replace(&write, "b", None, "number");
    replace(&write, "d", Some(&Value::Number(3.0)), "number");
    write.commit().unwrap();
    let view = store.begin_read().unwrap();
    for sort_desc in [false, true] {
        for key_desc in [false, true] {
            let direction = Directions {
                sort_desc,
                key_desc,
                tag: "number",
            };
            let plan = oracle_plan(f64::SCHEMA, sort_desc, key_desc);
            let ordered = oracle(&view, &plan);
            for (id, priority) in [("b", 1), ("d", 2)] {
                let mut tree =
                    RankedRead::new(&view, DB, INDEX, &[MARKER.to_vec()], 1 << 20).unwrap();
                let pk = render(&Value::from(id)).unwrap();
                let key = pagination::total_key(
                    &pagination::ordered(&Value::Number(priority as f64), "number").unwrap(),
                    &pk,
                )
                .unwrap();
                let expected = ordered
                    .iter()
                    .filter(|other| {
                        let row =
                            parse_value(&view.get_record(DB, COLLECTION, other).unwrap().unwrap())
                                .unwrap();
                        let value = &row.as_object().unwrap()["sort"];
                        let mut by_sort = flower_sql::compare(
                            value,
                            &Value::Number(priority as f64),
                            f64::SCHEMA,
                        )
                        .unwrap();
                        if sort_desc {
                            by_sort = by_sort.reverse();
                        }
                        let mut by_key = flower_sql::compare(
                            &parse_value(other).unwrap(),
                            &Value::from(id),
                            String::SCHEMA,
                        )
                        .unwrap();
                        if key_desc {
                            by_key = by_key.reverse();
                        }
                        by_sort.then(by_key).is_gt()
                    })
                    .cloned()
                    .collect::<Vec<_>>();
                let found = if sort_desc == key_desc {
                    tree.seek(Some(&key), SeekLength::Rows(10), key_desc)
                        .unwrap()
                        .0
                } else {
                    let total = tree.total().unwrap();
                    let rank = tree.after_key(&key, direction, total).unwrap();
                    tree.ordered_window(rank, 10, direction, total).unwrap()
                };
                assert_eq!(
                    found.into_iter().map(|(_, p)| p).collect::<Vec<_>>(),
                    expected
                );
            }
        }
    }
}

// A mixed-order window crosses hundreds of tie groups when all priorities differ.
// A single long tie group exercises reflection across both ends of a partial page.
fn mixed_order_fixture(group_size: u32) -> GroupStore {
    let store = memory_store();
    let write = store.begin_write().unwrap();
    for i in 0..4096 {
        let sort = Value::Number(f64::from(i / group_size));
        let primary = render(&Value::from(format!("p{i:04}"))).unwrap();
        write
            .update_rank(DB, INDEX, &components(&sort, "number"), &primary, true)
            .unwrap();
    }
    write.commit().unwrap();
    store
}

#[test]
fn mixed_windows_bound_node_reads_independently_of_distinct_priorities() {
    for group_size in [1, 21, 4096] {
        let store = mixed_order_fixture(group_size);
        let read = store.begin_read().unwrap();
        for sort_desc in [false, true] {
            let direction = Directions {
                sort_desc,
                key_desc: !sort_desc,
                tag: "number",
            };
            let mut reader =
                RankedRead::new(&read, DB, INDEX, &[MARKER.to_vec()], usize::MAX).unwrap();
            let page = reader.ordered_window(3001, 256, direction, 4096).unwrap();
            let mut expected = (0..4096).collect::<Vec<_>>();
            expected.sort_by(|&a, &b| {
                let by_sort = (a / group_size).cmp(&(b / group_size));
                if sort_desc {
                    by_sort.reverse().then(a.cmp(&b))
                } else {
                    by_sort.then(b.cmp(&a))
                }
            });
            for ((_, pk), i) in page.iter().zip(&expected[3001..3257]) {
                assert_eq!(*pk, render(&Value::from(format!("p{i:04}"))).unwrap());
            }
            assert_eq!(page.len(), 256);
            let mut ascending =
                RankedRead::new(&read, DB, INDEX, &[MARKER.to_vec()], usize::MAX).unwrap();
            ascending
                .window(if sort_desc { 4096 - 3001 - 256 } else { 3001 }, 256)
                .unwrap();
            // Include the physical cost of the page: sparse radix branches can
            // use one small leaf per value. Mixed order adds only boundary walks.
            assert!(
                reader.nodes <= ascending.nodes * 2 + 40,
                "group={group_size} mixed={} ascending={}",
                reader.nodes,
                ascending.nodes
            );
        }
    }
}

mod bench;

#[test]
fn reject_rank_nodes_outside_their_address_and_unsorted_leaf_rows() {
    let rows = |keys: &[&[u8]]| {
        Node::Leaf(
            keys.iter()
                .map(|&k| (k.to_vec(), br#""pk""#.to_vec()))
                .collect(),
        )
        .encode()
        .unwrap()
    };
    let store = memory_store();
    let write = store.begin_write().unwrap();
    let scope = index_prefix(DB, INDEX, &[MARKER]).unwrap();
    let root = Node::Branch {
        prefix: vec![1],
        children: vec![(2, 1), (3, 1)],
    };
    write
        .put_db_raw(SnapshotTable::IndexEntries, &scope, &root.encode().unwrap())
        .unwrap();
    // The branch at [1,2] was stored under a mismatched path. Its child
    // must not be followed, even if a different branch has that child.
    let misplaced = Node::Branch {
        prefix: vec![9],
        children: vec![(0, 1), (1, 1)],
    };
    write
        .put_db_raw(
            SnapshotTable::IndexEntries,
            &node_key(&scope, &[1, 2]),
            &misplaced.encode().unwrap(),
        )
        .unwrap();
    write
        .put_db_raw(
            SnapshotTable::IndexEntries,
            &node_key(&scope, &[9, 0]),
            &rows(&[&[9, 0, 1]]),
        )
        .unwrap();
    write
        .put_db_raw(
            SnapshotTable::IndexEntries,
            &node_key(&scope, &[1, 3]),
            &rows(&[&[1, 3, 7], &[1, 3, 6]]),
        )
        .unwrap();
    write.commit().unwrap();
    let view = store.begin_read().unwrap();
    let mut tree = RankedRead::new(&view, DB, INDEX, &[MARKER.to_vec()], 1 << 20).unwrap();
    assert!(matches!(tree.window(0, 1), Err(Error::Corrupt(_))));
    assert!(matches!(tree.window(1, 1), Err(Error::Corrupt(_))));
}

#[test]
fn readiness_waits_for_backfill_and_incompatible_rows_to_be_repaired() {
    let store = memory_store();
    let w = store.begin_write().unwrap();
    let invalid = [MARKER.to_vec(), pagination::INVALID_SORT.to_vec()];
    let pk = br#""id""#;
    // Backfill may touch a row already dual-written. Its repair clears the
    // single marker for that row, in the same commit as the correct entry.
    w.update_rank(DB, INDEX, &invalid, pk, true).unwrap();
    w.update_rank(DB, INDEX, &invalid, pk, true).unwrap();
    w.finish_rank(DB, INDEX).unwrap();
    w.commit().unwrap();
    let previous = store.begin_read().unwrap();
    assert!(!previous.rank_ready(DB, INDEX).unwrap());
    let w = store.begin_write().unwrap();
    w.update_rank(DB, INDEX, &invalid, pk, false).unwrap();
    w.update_rank(DB, INDEX, &components(&Value::Null, "number"), pk, true)
        .unwrap();
    w.commit().unwrap();
    let read = store.begin_read().unwrap();
    assert!(!previous.rank_ready(DB, INDEX).unwrap());
    assert!(read.rank_ready(DB, INDEX).unwrap());
    assert_eq!(
        RankedRead::new(&read, DB, INDEX, &[MARKER.to_vec()], 1000)
            .unwrap()
            .total()
            .unwrap(),
        1
    );
    // Retiring the interned companion purges its readiness and its nodes.
    let w = store.begin_write().unwrap();
    w.delete_index_prefix(DB, INDEX, None, 100).unwrap();
    w.commit().unwrap();
    assert!(!store.begin_read().unwrap().rank_ready(DB, INDEX).unwrap());
}

#[test]
fn legacy_materialized_file_upgrade_is_one_way() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("v7");
    let store = GroupStore::create(&path).unwrap();
    let w = store.begin_write().unwrap();
    w.put_record(DB, COLLECTION, br#""old""#, br#"{"sort":7}"#)
        .unwrap();
    w.commit().unwrap();
    // Model the immediately preceding file marker with actual record bytes.
    let w = store.db.begin_write().unwrap();
    w.open_table(super::super::STORE)
        .unwrap()
        .insert(
            super::super::STORE_CONTRACT,
            b"state22293-snapshot1-value7".as_slice(),
        )
        .unwrap();
    w.commit().unwrap();
    drop(store);
    let reopened = GroupStore::open(&path).unwrap();
    assert_eq!(
        reopened
            .begin_read()
            .unwrap()
            .get_record(DB, COLLECTION, br#""old""#)
            .unwrap()
            .unwrap(),
        br#"{"sort":7}"#
    );
    assert!(
        reopened
            .claim_contract("state22293-snapshot1-value7")
            .unwrap()
            .is_err()
    );
}
