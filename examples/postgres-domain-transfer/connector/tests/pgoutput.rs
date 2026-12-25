//! Check pgoutput v1 frames before any apply or replication feedback.
use anyhow::Result;
use delivery_connector::pgoutput::Decoder;
use serde_json::json;

const OID: u32 = 5169;

fn transaction() -> Result<Decoder> {
    let mut decoder = Decoder::new(OID, Some("checkpoint".into()));
    decoder.feed(
        &[
            b"B".as_slice(),
            &12u64.to_be_bytes(),
            &0u64.to_be_bytes(),
            &7u32.to_be_bytes(),
        ]
        .concat(),
    )?;
    let mut relation = [
        b"R".as_slice(),
        &OID.to_be_bytes(),
        b"public\0route_plan\0d\0\x03",
    ]
    .concat();
    for (flag, name, ty) in [(1, "id", 25u32), (0, "route", 25), (0, "stops", 20)] {
        relation.push(flag);
        relation.extend(name.as_bytes());
        relation.push(0);
        relation.extend(ty.to_be_bytes());
        relation.extend((-1i32).to_be_bytes());
    }
    decoder.feed(&relation)?;
    Ok(decoder)
}

fn row(tag: u8, id: &str, route: u8, stops: Option<&str>) -> Vec<u8> {
    let mut bytes = vec![tag, 0, 3];
    let write = |bytes: &mut Vec<u8>, s: &str| {
        bytes.push(b't');
        bytes.extend((s.len() as u32).to_be_bytes());
        bytes.extend(s.as_bytes());
    };
    write(&mut bytes, id);
    bytes.push(route);
    if let Some(s) = stops {
        write(&mut bytes, s)
    } else {
        bytes.push(b'n')
    }
    bytes
}

fn commit(lsn: u64) -> Vec<u8> {
    [
        b"C\0".as_slice(),
        &lsn.to_be_bytes(),
        &16u64.to_be_bytes(),
        &0i64.to_be_bytes(),
    ]
    .concat()
}

#[test]
fn move_retains_unchanged_toast_and_null_clears() -> Result<()> {
    let mut decoder = transaction()?;
    let update = [b"U".as_slice(), &OID.to_be_bytes()].concat();
    let moved = [
        &update[..],
        &row(b'K', "first", b'n', None),
        &row(b'N', "second", b'u', Some("9223372036854775807")),
    ]
    .concat();
    assert!(decoder.feed(&moved)?.is_none());
    let patch = [
        &update[..],
        &row(b'N', "second", b'n', Some("-9223372036854775808")),
    ]
    .concat();
    assert!(decoder.feed(&patch)?.is_none());
    let tx = decoder.feed(&commit(12))?.unwrap();
    assert_eq!((tx.end, tx.at_marker), (16, false));
    assert_eq!(
        tx.changes,
        [
            json!({"op":"move","old_id":"first","id":"second","stops":"9223372036854775807"}),
            json!({"op":"patch","id":"second","route":null,"stops":"-9223372036854775808"})
        ]
    );
    Ok(())
}

#[test]
fn transaction_size_never_splits_a_commit() -> Result<()> {
    let mut decoder = transaction()?;
    let delete = [
        b"D".as_slice(),
        &OID.to_be_bytes(),
        &row(b'K', "key", b'n', None),
    ]
    .concat();
    for _ in 0..64 {
        assert!(decoder.feed(&delete)?.is_none());
    }
    assert!(
        decoder
            .feed(&delete)
            .unwrap_err()
            .to_string()
            .contains("exceeds")
    );
    let truncate = [
        b"T".as_slice(),
        &1u32.to_be_bytes(),
        &[0u8],
        &OID.to_be_bytes(),
    ]
    .concat();
    assert!(
        transaction()?
            .feed(&truncate)
            .unwrap_err()
            .to_string()
            .contains("TRUNCATE")
    );
    Ok(())
}

#[test]
fn only_toastable_columns_can_be_absent_in_a_new_tuple() -> Result<()> {
    for tag in *b"nu" {
        let mut frame = [
            b"U".as_slice(),
            &OID.to_be_bytes(),
            &row(b'N', "first", b'u', None),
        ]
        .concat();
        *frame.last_mut().unwrap() = tag;
        assert!(
            transaction()?
                .feed(&frame)
                .unwrap_err()
                .to_string()
                .contains("non-null bigint")
        );
    }
    Ok(())
}

#[test]
fn reject_unknown_relation_or_inconsistent_commit() -> Result<()> {
    let delete = [
        b"D".as_slice(),
        &(OID + 1).to_be_bytes(),
        &row(b'K', "key", b'n', None),
    ]
    .concat();
    assert!(
        transaction()?
            .feed(&delete)
            .unwrap_err()
            .to_string()
            .contains("unknown relation")
    );
    assert!(
        transaction()?
            .feed(&commit(10))
            .unwrap_err()
            .to_string()
            .contains("commit position")
    );
    Ok(())
}
