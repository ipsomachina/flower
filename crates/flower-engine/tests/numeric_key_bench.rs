//! Reproducible key measurements. Run the same file at both revisions with
//! cargo test --release -p flower-engine --test numeric_key_bench -- --ignored --nocapture
//! The CSV contains nanoseconds per key. A write sample commits 64 replacements
//! together. A read sample does 64 committed point lookups in one invocation.
//! Set FLOWER_BENCH_MEMORY=1 to isolate the same storage transactions from fsync.
extern crate alloc;

use std::hint::black_box;
use std::time::Instant;

use flower_engine::{
    GroupStore,
    engine::{CallOptions, Engine, MutationOptions},
    json::{parse_value, render},
    runtime::NativeRuntime,
    storage::keys::encode_record_key,
};
use flower_sdk::{CollectionRef, ReadCtx, Value, prelude::*, typed::DecimalU64};

#[collection(name = "ints", key = i64, value = u32)]
pub struct Ints;
#[collection(name = "decimals", key = DecimalU64, value = u32)]
pub struct Decimals;
#[collection(name = "floats", key = f64, value = u32)]
pub struct Floats;
#[collection(name = "pairs", key = (i64, f64), value = u32)]
pub struct Pairs;
#[collection(name = "strings", key = String, value = u32)]
pub struct Strings;

#[mutation]
pub fn put(
    ctx: &mut MutationCtx<'_, '_>,
    table: String,
    keys: Vec<Value>,
    version: u32,
) -> Result<()> {
    for key in keys {
        ctx.set(CollectionRef::local(&table), &key, version.encode()?)?;
    }
    Ok(())
}

#[query]
pub fn get(
    ctx: &mut QueryCtx<'_, '_>,
    table: String,
    keys: Vec<Value>,
    version: u32,
) -> Result<()> {
    let expected = version.encode()?;
    for key in keys {
        assert_eq!(
            ctx.get(CollectionRef::local(&table), &key)?,
            Some(expected.clone())
        );
    }
    Ok(())
}

static APP: App = App::new(&[&Ints, &Decimals, &Floats, &Pairs, &Strings, &PUT, &GET]);

fn cost(mut op: impl FnMut(), rounds: u32, keys: usize) -> f64 {
    let start = Instant::now();
    for _ in 0..rounds {
        op();
    }
    start.elapsed().as_nanos() as f64 / (f64::from(rounds) * keys as f64)
}

fn codec(
    keys: &[Value],
    encoded: &[Vec<u8>],
    encode: impl Fn(&Value) -> Vec<u8>,
    decode: impl Fn(&[u8]) -> Value,
) -> (f64, f64) {
    for (key, bytes) in keys.iter().zip(encoded) {
        assert_eq!(key, &decode(bytes));
    }
    let encode_ns = cost(
        || {
            for key in keys {
                black_box(encode(black_box(key)));
            }
        },
        256,
        keys.len(),
    );
    let decode_ns = cost(
        || {
            for bytes in encoded {
                black_box(decode(black_box(bytes)));
            }
        },
        256,
        keys.len(),
    );
    (encode_ns, decode_ns)
}

fn framed_mean(encoded: &[Vec<u8>]) -> f64 {
    let sum: usize = encoded
        .iter()
        .map(|bytes| encode_record_key(b"db", 1, bytes).unwrap().len())
        .sum();
    sum as f64 / encoded.len() as f64
}

#[test]
#[ignore = "release microbenchmark; emits individual samples"]
fn numeric_key_costs() {
    let tmp = tempfile::tempdir().unwrap();
    let store = if std::env::var_os("FLOWER_BENCH_MEMORY").is_some() {
        let db = redb::Database::builder()
            .create_with_backend(redb::backends::InMemoryBackend::new())
            .unwrap();
        GroupStore::from_database(db, None).unwrap()
    } else {
        GroupStore::create(tmp.path().join("store")).unwrap()
    };
    let mut engine = Engine::new(store);
    let guest = NativeRuntime::new(&APP);
    engine
        .deploy(
            b"db",
            "bench",
            [42; 32],
            b"",
            &guest.manifest().unwrap(),
            Box::new(guest),
        )
        .unwrap();
    println!(
        "case,sample,json_record_bytes,abi_record_bytes,json_encode_ns,json_decode_ns,abi_encode_ns,abi_decode_ns,get_ns,set_ns"
    );
    let fraction = |i| i as f64 + 0.000244140625;
    for (name, table) in [
        ("small", "ints"),
        ("large", "ints"),
        ("u64", "decimals"),
        ("float", "floats"),
        ("tuple", "pairs"),
        ("text", "strings"),
    ] {
        let keys: Vec<Value> = (1..=64)
            .map(|i| {
                match name {
                    "small" => i.encode(),
                    "large" => (9_007_199_254_740_991_i64 - i).encode(),
                    "u64" => DecimalU64(u64::MAX - i as u64).encode(),
                    "float" => fraction(i).encode(),
                    "tuple" => (i, fraction(i)).encode(),
                    "text" => format!("user-{i:04}").encode(),
                    _ => unreachable!(),
                }
                .unwrap()
            })
            .collect();
        let json: Vec<_> = keys.iter().map(|v| render(v).unwrap()).collect();
        let binary: Vec<_> = keys.iter().map(|v| v.encode_binary().unwrap()).collect();
        for sample in 0..=9 {
            let args = PutArgs {
                table: table.into(),
                keys: keys.clone(),
                version: sample,
            }
            .encode()
            .unwrap();
            let start = Instant::now();
            engine
                .invoke_mutation(b"db", "bench", "put", &args, &MutationOptions::default())
                .unwrap();
            let set_ns = start.elapsed().as_nanos() as f64 / keys.len() as f64;
            let args = GetArgs {
                table: table.into(),
                keys: keys.clone(),
                version: sample,
            }
            .encode()
            .unwrap();
            let get_ns = cost(
                || {
                    engine
                        .invoke_query(b"db", "bench", "get", &args, &CallOptions::default())
                        .unwrap();
                },
                16,
                keys.len(),
            );
            let (je, jd) = codec(
                &keys,
                &json,
                |v| render(v).unwrap(),
                |b| parse_value(b).unwrap(),
            );
            let (be, bd) = codec(
                &keys,
                &binary,
                |v| v.encode_binary().unwrap(),
                |b| Value::decode_binary(b).unwrap(),
            );
            if sample > 0 {
                println!(
                    "{name},{sample},{:.2},{:.2},{je:.2},{jd:.2},{be:.2},{bd:.2},{get_ns:.2},{set_ns:.2}",
                    framed_mean(&json),
                    framed_mean(&binary)
                );
            }
        }
    }
}
