//! Disk-backed physical alternatives, independent of the engine implementation.
#[path = "entity_bench/meter.rs"]
mod meter;

use std::hint::black_box;
use std::time::Instant;

use flower_engine::storage::{
    codec::{pack_value, unpack_value},
    keys::encode_record_key,
};
use redb::{Database, ReadableDatabase, TableDefinition};
use serde_json::json;

const ROWS: TableDefinition<&[u8], &[u8]> = TableDefinition::new("records");
const STAMPS: TableDefinition<&[u8], u64> = TableDefinition::new("record_stamps");

#[derive(Debug, Clone, Copy, PartialEq)]
enum Layout {
    Legacy,
    Envelope,
    Separate,
}

fn key(i: usize) -> Vec<u8> {
    encode_record_key(b"parcels", 7, format!(r#""p{i:08}""#).as_bytes()).unwrap()
}

fn payload(size: usize, seed: usize) -> Vec<u8> {
    // Half repetitive and half pseudo-random text, as canonical JSON.
    let mut s = (1 + seed) as u64;
    let mut body = Vec::from(br#"{"note":""#);
    for i in 0..size {
        s = s.wrapping_mul(6364136223846793005).wrapping_add(1);
        body.push(if i % 64 < 32 {
            b'a'
        } else {
            b'A' + ((s >> 32) % 26) as u8
        });
    }
    body.extend_from_slice(br#""}"#);
    body
}

fn write(
    db: &Database,
    layout: Layout,
    data: &[Vec<u8>],
    it: impl Iterator<Item = usize>,
    revision: u64,
) {
    let txn = db.begin_write().unwrap();
    {
        let mut rows = txn.open_table(ROWS).unwrap();
        let mut stamps = (layout == Layout::Separate).then(|| txn.open_table(STAMPS).unwrap());
        for i in it {
            let k = key(i);
            let packed = pack_value(&data[(i + revision as usize) % data.len()]);
            let bytes = if layout == Layout::Envelope {
                let mut value = Vec::with_capacity(12 + packed.len());
                value.extend_from_slice(&u32::MAX.to_le_bytes());
                value.extend_from_slice(&revision.to_be_bytes());
                value.extend_from_slice(&packed);
                value
            } else {
                packed
            };
            rows.insert(k.as_slice(), bytes.as_slice()).unwrap();
            if let Some(stamps) = &mut stamps {
                stamps.insert(k.as_slice(), revision).unwrap();
            }
        }
    }
    txn.commit().unwrap();
}

fn sample(layout: Layout, size: usize, rows: usize, batch: usize) {
    const SAVES: usize = 96;
    const READS: usize = 512;
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("store");
    let (mut db, counts) = meter::database(&path);
    let data: Vec<_> = (0..64).map(|seed| payload(size, seed)).collect();
    for start in (0..rows).step_by(128) {
        write(&db, layout, &data, start..(start + 128).min(rows), 1);
    }
    let indices = |r: usize| (0..batch).map(move |b| (r * 61 + b) % rows);
    for r in 0..32 {
        write(&db, layout, &data, indices(r), 2 + r as u64);
    }
    let mut costs = meter::Meter::start(&counts, SAVES);
    for r in 0..SAVES {
        let start = Instant::now();
        write(&db, layout, &data, indices(r), 34 + r as u64);
        costs.observe(start.elapsed());
    }
    let saves = costs.finish(&counts);
    let mut costs = meter::Meter::start(&counts, READS);
    for r in 0..READS {
        let start = Instant::now();
        let k = key(r * 61 % rows);
        let txn = db.begin_read().unwrap();
        let bytes = txn
            .open_table(ROWS)
            .unwrap()
            .get(k.as_slice())
            .unwrap()
            .unwrap();
        let body = match layout {
            Layout::Legacy => bytes.value(),
            Layout::Envelope => {
                black_box(u64::from_be_bytes(bytes.value()[4..12].try_into().unwrap()));
                &bytes.value()[12..]
            }
            Layout::Separate => {
                black_box(
                    txn.open_table(STAMPS)
                        .unwrap()
                        .get(k.as_slice())
                        .unwrap()
                        .unwrap()
                        .value(),
                );
                bytes.value()
            }
        };
        black_box(unpack_value(body).unwrap());
        costs.observe(start.elapsed());
    }
    let reads = costs.finish(&counts);
    db.compact().unwrap();
    let stats = db.begin_write().unwrap().stats().unwrap();
    drop(db);
    let file_bytes = path.metadata().unwrap().len();
    println!(
        "ENTITY_BENCH {}",
        json!({"name":"layout","layout":format!("{layout:?}"),"rows":rows,
        "body_bytes":size,"packed_bytes":pack_value(&data[0]).len(),"batch":batch,"saves":saves,
        "reads":reads,"stored_bytes":stats.stored_bytes(),"leaf_pages":stats.leaf_pages(),
        "metadata_bytes":stats.metadata_bytes(),"file_bytes":file_bytes})
    );
}

#[test]
#[ignore = "disk-backed release benchmark"]
fn physical_layouts() {
    for size in [64, 8192] {
        for batch in [1, 32] {
            for layout in [Layout::Legacy, Layout::Envelope, Layout::Separate] {
                sample(layout, size, 2048, batch);
            }
        }
    }
}

#[path = "entity_bench/envelope.rs"]
mod envelope;
