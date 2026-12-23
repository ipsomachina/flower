//! Disk observations of frames emitted by the selected production engine.
use super::{ROWS, key, meter};
use flower_engine::{
    GroupStore,
    storage::{
        SnapshotTable,
        codec::{pack_value, unpack_value},
        meta,
    },
};
use redb::ReadableDatabase;
use serde_json::{Value, json};
use std::time::Instant;

const DB: &[u8] = b"parcels";

fn body(size: usize, random: bool, seed: usize) -> Vec<u8> {
    if size == 1 {
        return vec![b'0'];
    }
    let mut bytes = vec![b'a'; size];
    bytes[0] = b'"';
    bytes[size - 1] = b'"';
    if random {
        // Printable ASCII excluding JSON quotes and backslashes. LZ4 sees
        // repeated records as independent buffers, as it does in production.
        let mut state = 1 + seed as u64;
        for byte in &mut bytes[1..size - 1] {
            state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
            let mut c = 33 + ((state >> 32) % 92) as u8;
            if c >= b'"' {
                c += 1;
            }
            if c >= b'\\' {
                c += 1;
            }
            *byte = c;
        }
    }
    bytes
}

struct Encoder(GroupStore);
impl Encoder {
    fn new() -> Self {
        let db = redb::Database::builder()
            .create_with_backend(redb::backends::InMemoryBackend::new())
            .unwrap();
        let store = GroupStore::from_database(db, None).unwrap();
        let txn = store.begin_write().unwrap();
        txn.set_meta(DB, meta::ENTITY_SECRET, &[1; 32]).unwrap();
        txn.commit().unwrap();
        Self(store)
    }

    fn frames(&self, revision: u64, bodies: &[Vec<u8>]) -> Vec<Vec<u8>> {
        let txn = self.0.begin_write().unwrap();
        // Direct record edits share the assigned database revision in this
        // transaction. Setting its predecessor also reaches u64::MAX safely.
        txn.set_meta_u64(DB, meta::REVISION, revision.checked_sub(1).unwrap())
            .unwrap();
        for (i, b) in bodies.iter().enumerate() {
            txn.put_record(DB, 7, &(i as u32).to_be_bytes(), b).unwrap();
        }
        txn.commit().unwrap();
        let read = self.0.begin_read().unwrap();
        assert_eq!(read.meta_u64(DB, meta::REVISION).unwrap(), revision);
        let rows = read.scan_db_raw(SnapshotTable::Records, DB).unwrap();
        assert_eq!(rows.len(), bodies.len());
        rows.into_iter()
            .zip(bodies)
            .map(|((_, frame), expected)| {
                assert_eq!(unpack_value(&frame).unwrap(), *expected);
                frame
            })
            .collect()
    }
}

// A dedicated new table may choose its own encoding without distinguishing
// native v7 and v8 records. One varint holds revision-minus-one and a raw bit.
// Compressed values also carry a varint uncompressed length. Both paths keep
// the complete JSON bytes or their lossless LZ4 block.
fn varint(mut v: u128, out: &mut Vec<u8>) {
    while v >= 128 {
        out.push(v as u8 | 128);
        v >>= 7;
    }
    out.push(v as u8);
}
fn read_varint(input: &mut &[u8]) -> u128 {
    let mut value = 0;
    for shift in (0..70).step_by(7) {
        let (&b, rest) = input.split_first().unwrap();
        *input = rest;
        value |= u128::from(b & 127) << shift;
        if b & 128 == 0 {
            return value;
        }
    }
    panic!("invalid benchmark reference frame");
}
fn reference(b: &[u8], revision: u64) -> Vec<u8> {
    let packed = pack_value(b);
    let mut length = Vec::new();
    varint(b.len() as u128, &mut length);
    let raw = b.len() <= length.len() + packed.len() - 4;
    let mut out = Vec::new();
    varint(
        ((u128::from(revision) - 1) << 1) | u128::from(raw),
        &mut out,
    );
    if raw {
        out.extend_from_slice(b);
    } else {
        out.extend_from_slice(&length);
        out.extend_from_slice(&packed[4..]);
    }
    out
}
fn decode_reference(mut input: &[u8]) -> (u64, Vec<u8>) {
    let tag = read_varint(&mut input);
    let revision = u64::try_from((tag >> 1) + 1).unwrap();
    let body = if tag & 1 == 1 {
        input.to_vec()
    } else {
        let len = usize::try_from(read_varint(&mut input)).unwrap();
        lz4_flex::block::decompress(input, len).unwrap()
    };
    (revision, body)
}

// Verify the stamp independently of the committed database revision and the
// native full-value decode. The file format keeps the compression bit in both
// polarities; the fallback has the previously published fixed representation.
fn inspect(frame: &[u8], original: &[u8], packed: &[u8], revision: u64) -> Value {
    let dedicated = reference(original, revision);
    assert_eq!(decode_reference(&dedicated), (revision, original.to_vec()));
    let fixed = frame.starts_with(&[0xff; 4]);
    let escaped = !fixed && frame.starts_with(&[0; 4]);
    let data = &frame[usize::from(escaped) * 4..];
    let extended = data[0] & 63 >= 56;
    let alternate = !fixed && extended && data[0] & 128 == 0;
    let stamp = if fixed {
        u64::from_be_bytes(data[4..12].try_into().unwrap())
    } else if extended {
        let width = usize::from((data[0] & 63) - 56 + 1);
        let mut bytes = [0; 8];
        for (byte, encoded) in bytes.iter_mut().zip(&data[1..=width]) {
            *byte = encoded ^ if alternate { 0x7f } else { 0x80 };
        }
        u64::from_le_bytes(bytes)
    } else {
        u64::from(data[0] & 63) + 1
    };
    assert_eq!(stamp, revision);
    let compressed = fixed || data[0] & 0x40 != 0;
    let block = if compressed { &packed[4..] } else { original };
    assert!(frame.ends_with(block));
    assert!(frame.len() <= packed.len() + 12);
    json!({"native":frame.len(),"dedicated":dedicated.len(),"header":frame.len()-block.len(),
        "fixed":fixed,"escaped":escaped,"alternate":alternate,"compressed":compressed})
}

fn wide_value() -> Vec<u8> {
    // At >16 MiB of compressed block, both short legacy length interpretations
    // can be plausible. Keep enough repeated suffix to beat storing raw JSON.
    let mut bytes = body(17 << 20, true, 1);
    bytes.pop();
    bytes.resize((18 << 20) - 1, b'a');
    bytes.push(b'"');
    bytes
}

#[test]
#[ignore = "exact production record widths across revision and JSON size thresholds"]
fn header_widths() {
    let sizes = [
        1, 2, 8, 15, 16, 31, 32, 63, 64, 127, 128, 255, 256, 1024, 4095, 4096, 8192, 16383, 16384,
        1048576, 2097151, 2097152,
    ];
    let mut levels = vec![
        1,
        55,
        56,
        57,
        58,
        0x80_807f,
        0x80_8080,
        0x80_8081,
        0x0180_8080_8080_8080,
        u64::MAX,
    ];
    for bit in 1..64 {
        let n = 1_u64 << bit;
        levels.extend([n - 1, n, n + 1]);
    }
    levels.sort_unstable();
    levels.dedup();
    let mut bodies: Vec<_> = sizes
        .iter()
        .flat_map(|&size| [body(size, false, 1), body(size, true, 1)])
        .collect();
    // These canonical short values exercise the collision with a plausible
    // legacy LZ4 length when the three low encoded revision bytes are zero.
    bodies.extend([b"1234".to_vec(), br#"{"v":1}"#.to_vec()]);
    let encoder = Encoder::new();
    let packed: Vec<_> = bodies.iter().map(|b| pack_value(b)).collect();
    let mut changes = vec![Vec::<Value>::new(); bodies.len()];
    let mut last = vec![None; bodies.len()];
    for &revision in &levels {
        for (i, frame) in encoder.frames(revision, &bodies).into_iter().enumerate() {
            let widths = inspect(&frame, &bodies[i], &packed[i], revision);
            if last[i].as_ref() != Some(&widths) {
                last[i] = Some(widths.clone());
                let mut step = widths;
                step["from"] = json!(revision.to_string());
                changes[i].push(step);
            }
        }
    }
    let shapes: Vec<_> = changes
        .into_iter()
        .enumerate()
        .map(|(i, steps)| {
            let shape = if i < sizes.len() * 2 {
                if i % 2 == 1 { "random" } else { "repeated" }
            } else if i == sizes.len() * 2 {
                "number-1234"
            } else {
                "object-v1"
            };
            json!({"json":bodies[i].len(),"entropy":shape,
        "legacy":packed[i].len(),"steps":steps})
        })
        .collect();
    let wide = wide_value();
    let packed = pack_value(&wide);
    let mut wide_cases = Vec::new();
    let wide_encoder = Encoder::new();
    for revision in [1, 0x80_8080, 0x0180_8080_8080_8080, u64::MAX] {
        let frames = wide_encoder.frames(revision, std::slice::from_ref(&wide));
        let widths = inspect(&frames[0], &wide, &packed, revision);
        wide_cases.push(json!({"json":wide.len(),"revision":revision.to_string(),"widths":widths}));
    }
    println!(
        "ENTITY_BENCH {}",
        json!({"name":"header_widths","tested_revisions":levels.len(),
        "max_revision":u64::MAX.to_string(),"shapes":shapes,"wide_cases":wide_cases})
    );
}

fn disk_case(size: usize, random: bool, revision: u64, rows: usize, dedicated: bool) -> Value {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("store");
    let (mut db, counts) = meter::database(&path);
    let bodies: Vec<_> = (0..16).map(|seed| body(size, random, seed)).collect();
    let frames: Vec<_> = if dedicated {
        bodies.iter().map(|b| reference(b, revision)).collect()
    } else {
        Encoder::new().frames(revision, &bodies)
    };
    let before = counts.snapshot();
    let txn = db.begin_write().unwrap();
    {
        let mut table = txn.open_table(ROWS).unwrap();
        for i in 0..rows {
            table
                .insert(key(i).as_slice(), frames[i % frames.len()].as_slice())
                .unwrap();
        }
    }
    txn.commit().unwrap();
    let write = counts.snapshot();
    // Time a warm full-value decode. A fresh read transaction models each lookup.
    let reads = (1_usize << 22).div_ceil(size).clamp(64, 512);
    let mut meter = meter::Meter::start(&counts, reads);
    for i in 0..reads {
        let id = i * 61 % rows;
        let start = Instant::now();
        let tx = db.begin_read().unwrap();
        let v = tx
            .open_table(ROWS)
            .unwrap()
            .get(key(id).as_slice())
            .unwrap()
            .unwrap();
        let decoded = if dedicated {
            let (r, b) = decode_reference(v.value());
            assert_eq!(r, revision);
            b
        } else {
            unpack_value(v.value()).unwrap()
        };
        std::hint::black_box(decoded);
        meter.observe(start.elapsed());
    }
    let read = meter.finish(&counts);
    db.compact().unwrap();
    let stats = db.begin_write().unwrap().stats().unwrap();
    drop(db);
    json!({"json":size,"entropy":if random {"random"} else {"repeated"},"revision":revision.to_string(),
        "rows":rows,"frame_bytes":frames.iter().map(Vec::len).sum::<usize>() as f64/frames.len() as f64,
        "stored_bytes":stats.stored_bytes(),"leaf_pages":stats.leaf_pages(),"file_bytes":path.metadata().unwrap().len(),
        "seed_write_bytes":write[2]-before[2],"read":read})
}

fn physical(dedicated: bool) {
    let mut cases = Vec::new();
    for size in [8, 32, 64, 1024, 16384, 1048576] {
        let rows = (1_usize << 24).div_ceil(size).clamp(32, 2048);
        for random in [false, true] {
            for revision in [1, 65535, 1_u64 << 24, 1_u64 << 32, u64::MAX] {
                cases.push(disk_case(size, random, revision, rows, dedicated));
            }
        }
    }
    cases.push(disk_case(32, true, 0x80_8080, 2048, dedicated));
    cases.push(disk_case(
        2097152,
        false,
        0x0180_8080_8080_8080,
        32,
        dedicated,
    ));
    for size in (3984..=4080).step_by(8) {
        cases.push(disk_case(size, true, 1, 128, dedicated));
    }
    println!(
        "ENTITY_BENCH {}",
        json!({"name":if dedicated {"dedicated_disk"} else {"native_disk"},"cases":cases})
    );
}

#[test]
#[ignore = "compacted record density and warm reads using frames from the production writer"]
fn native_disk() {
    physical(false);
}

#[test]
#[ignore = "dedicated-table reference using raw or LZ4 and variable-width metadata"]
fn dedicated_disk() {
    physical(true);
}
