//! Reproducible durable-storage comparison. All trials use the same fixed-width
//! primary keys and score distribution. The native comparator in the scan
//! witness therefore agrees with SQL's order for this fixture.
use super::*;
use crate::storage::{
    INDEX_ENTRIES, Source,
    keys::{encode_index_key, prefix_end},
};
use redb::ReadableTable;
use std::hint::black_box;
use std::time::Instant;

fn median(mut samples: Vec<u128>) -> u128 {
    samples.sort_unstable();
    samples[samples.len() / 2]
}
fn read_cost(mut f: impl FnMut()) -> u128 {
    let mut samples = Vec::new();
    for _ in 0..31 {
        let start = Instant::now();
        for _ in 0..10 {
            f();
        }
        samples.push(start.elapsed().as_nanos() / 10);
    }
    median(samples)
}

#[test]
#[ignore = "durable release benchmark"]
fn compare_sql_rank_paths() {
    let n = std::env::var("FLOWER_RANK_ROWS")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .unwrap_or(20_000);
    println!(
        "rows,partitions,ranked,insert_ns_per_row,logical_index_bytes,file_bytes,depth,scan_count_offset_ns,keyset_ns,rank_ns,row_read_ns,rank_nodes,rank_node_bytes"
    );
    for partitions in [1, 32] {
        for ranked in [false, true] {
            let tmp = tempfile::tempdir().unwrap();
            let path = tmp.path().join("store");
            let store = GroupStore::create(&path).unwrap();
            let mut rng = StdRng::seed_from_u64(22);
            let mut expected = Vec::new();
            let start = Instant::now();
            let mut write_cost = Vec::new();
            for batch in (0..n).step_by(100) {
                let then = Instant::now();
                let write = store.begin_write().unwrap();
                for i in batch..n.min(batch + 100) {
                    let score = Value::Number(rng.random_range(0..128) as f64);
                    let partition = format!("route-{:03}", i % partitions);
                    let sort = pagination::ordered(&score, "number").unwrap();
                    let primary = render(&Value::from(format!("parcel-{i:08}"))).unwrap();
                    let payload = render(&Value::Object(BTreeMap::from([
                        ("priority".into(), score),
                        ("label".into(), Value::from("warehouse parcel")),
                    ])))
                    .unwrap();
                    write
                        .put_record(DB, COLLECTION, &primary, &payload)
                        .unwrap();
                    write
                        .put_index_entry(DB, 11, &[partition.as_bytes(), &sort], &primary)
                        .unwrap();
                    if ranked {
                        write
                            .update_rank(
                                DB,
                                INDEX,
                                &[MARKER.to_vec(), partition.as_bytes().to_vec(), sort.clone()],
                                &primary,
                                true,
                            )
                            .unwrap();
                    }
                    if i % partitions == 0 {
                        expected.push((
                            pagination::total_key(&sort, &primary).unwrap(),
                            primary,
                            sort,
                        ));
                    }
                }
                write.commit().unwrap();
                write_cost.push(then.elapsed().as_nanos());
            }
            let insert_ns = start.elapsed().as_nanos() / n as u128;
            write_cost.sort_unstable();
            eprintln!(
                "writer partitions={partitions} ranked={ranked} batch=100 p50_ns={} p95_ns={} p99_ns={}",
                write_cost[write_cost.len() / 2],
                write_cost[write_cost.len() * 95 / 100],
                write_cost[write_cost.len() * 99 / 100]
            );
            expected.sort_unstable();
            let read = store.begin_read().unwrap();
            let Source::Snapshot(snap) = &read.source else {
                panic!()
            };
            let table = snap.open_table(INDEX_ENTRIES).unwrap();
            let bytes = table
                .iter()
                .unwrap()
                .map(|e| {
                    let (k, v) = e.unwrap();
                    k.value().len() + v.value().len()
                })
                .sum::<usize>();
            let file_bytes = std::fs::metadata(&path).unwrap().len();
            let part = b"route-000";
            let prefix = index_prefix(DB, 11, &[part]).unwrap();
            let upper = prefix_end(&prefix).unwrap();
            let scoped = [MARKER.to_vec(), part.to_vec()];
            for depth in [0, expected.len() / 2, expected.len().saturating_sub(25)] {
                let target = &expected[depth..(depth + 25).min(expected.len())];
                let scan = read_cost(|| {
                    let mut count = 0;
                    let mut result = Vec::new();
                    for entry in table
                        .range::<&[u8]>(prefix.as_slice()..upper.as_slice())
                        .unwrap()
                    {
                        let (k, _) = entry.unwrap();
                        if count >= depth && result.len() < 25 {
                            result.push(k.value().to_vec());
                        }
                        count += 1;
                    }
                    assert_eq!(count, expected.len());
                    black_box(result);
                });
                let fetch = read_cost(|| {
                    for (_, pk, _) in target {
                        black_box(read.get_record(DB, COLLECTION, pk).unwrap().unwrap());
                    }
                });
                let after = if depth == 0 {
                    prefix.clone()
                } else {
                    let (_, pk, score) = &expected[depth - 1];
                    let mut key = encode_index_key(DB, 11, &[part, score], pk).unwrap();
                    key.push(0);
                    key
                };
                let native = read_cost(|| {
                    let rows = table
                        .range::<&[u8]>(after.as_slice()..upper.as_slice())
                        .unwrap()
                        .take(25)
                        .map(|p| p.unwrap().0.value().to_vec())
                        .collect::<Vec<_>>();
                    black_box(rows);
                });
                let (rank, nodes, loaded, seek) = if ranked {
                    let measure = |seek: bool| {
                        let mut tree = RankedRead::new(&read, DB, INDEX, &scoped, 8 << 20).unwrap();
                        let rows = if seek {
                            tree.seek(
                                &mut KeySeek::new(
                                    depth.checked_sub(1).map(|d| expected[d].0.as_slice()),
                                    false,
                                ),
                                SeekLength::Rows(25),
                            )
                            .unwrap()
                            .0
                        } else {
                            assert_eq!(tree.total().unwrap(), expected.len() as u64);
                            tree.window(depth as u64, 25).unwrap()
                        };
                        assert!(
                            rows.iter()
                                .zip(target)
                                .all(|((k, id), (want, pk, _))| k == want && id == pk)
                        );
                        (tree.nodes, tree.bytes)
                    };
                    let (nodes, loaded) = measure(false);
                    (
                        read_cost(|| {
                            black_box(measure(false));
                        }),
                        nodes,
                        loaded,
                        read_cost(|| {
                            black_box(measure(true));
                        }),
                    )
                } else {
                    (0, 0, 0, native)
                };
                println!(
                    "{n},{},{ranked},{insert_ns},{bytes},{file_bytes},{depth},{scan},{seek},{rank},{fetch},{nodes},{loaded}",
                    partitions
                );
            }
        }
    }
}

#[test]
#[ignore = "release benchmark for mixed SQL directions"]
fn mixed_order_rank_cost() {
    println!("group_size,depth,rows,median_ns,nodes,node_bytes");
    for group_size in [1, 21, 4096] {
        let store = mixed_order_fixture(group_size);
        let view = store.begin_read().unwrap();
        let mut counters = (0, 0);
        let nanos = read_cost(|| {
            let mut reader =
                RankedRead::new(&view, DB, INDEX, &[MARKER.to_vec()], usize::MAX).unwrap();
            let direction = Directions {
                sort_desc: false,
                key_desc: true,
                tag: "number",
            };
            black_box(reader.ordered_window(3001, 256, direction, 4096).unwrap());
            counters = (reader.nodes, reader.bytes);
        });
        println!(
            "{group_size},3001,256,{nanos},{},{}",
            counters.0, counters.1
        );
    }
}
