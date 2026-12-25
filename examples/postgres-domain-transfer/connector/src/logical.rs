//! Delivery/v1 codec and portable PostgreSQL reader. No Flower dependency.
use crate::{array, number, pg::Pg, text};
use anyhow::{Context, Result, bail, ensure};
use serde::de::{self, Deserialize, Deserializer, MapAccess, SeqAccess, Visitor};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::fs::{self, File, OpenOptions};
use std::io::{BufRead, BufReader, Read, Seek, Write};
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt, PermissionsExt};
use std::path::Path;

const MAX_LINE: usize = 128 * 1024;
const BATCH: usize = 64;

fn budget() -> Result<u64> {
    let n = std::env::var("DELIVERY_MAX_FILE_BYTES").map_or(Ok(1 << 30), |s| s.parse())?;
    ensure!(n > 0, "DELIVERY_MAX_FILE_BYTES must be positive");
    Ok(n)
}
pub fn record(value: &Value) -> Result<Vec<u8>> {
    let mut bytes = serde_json::to_vec(value)?;
    bytes.push(b'\n');
    Ok(bytes)
}
pub fn exact(value: &Value, keys: &[&str]) -> Result<()> {
    let matches = value
        .as_object()
        .is_some_and(|obj| obj.len() == keys.len() && keys.iter().all(|k| obj.contains_key(*k)));
    ensure!(matches, "expected exactly {keys:?}");
    Ok(())
}
pub fn string(value: &Value, max: usize) -> Result<&str> {
    let s = text(value)?;
    ensure!(
        (1..=max).contains(&s.len()) && !s.contains('\0'),
        "invalid delivery/v1 string"
    );
    Ok(s)
}
pub fn lsn_text(n: u64) -> String {
    format!("{:X}/{:X}", n >> 32, n as u32)
}
pub fn lsn(value: &Value) -> Result<u64> {
    let s = text(value)?;
    let (a, b) = s.split_once('/').context("invalid LSN")?;
    let n = (u64::from(u32::from_str_radix(a, 16)?) << 32) | u64::from(u32::from_str_radix(b, 16)?);
    ensure!(lsn_text(n) == s, "noncanonical LSN");
    Ok(n)
}
pub fn boundary(state: &Value) -> Result<Value> {
    ensure!(
        lsn(&state["snapshot"])? <= lsn(&state["position"])?,
        "checkpoint precedes snapshot"
    );
    Ok(
        json!({"source":string(&state["source"],4096)?,"generation":string(&state["generation"],256)?,"snapshot":state["snapshot"],"position":state["position"]}),
    )
}
fn fields(row: &Value) -> Result<()> {
    string(&row["id"], 100)?;
    if let Some(route) = row.get("route").filter(|x| !x.is_null()) {
        let route = text(route)?;
        ensure!(
            route.len() <= 16384 && !route.contains('\0'),
            "invalid route"
        );
    }
    if let Some(stops) = row.get("stops") {
        let s = text(stops)?;
        ensure!(
            s.parse::<i64>()?.to_string() == s,
            "expected canonical signed int64"
        );
    }
    Ok(())
}
pub fn receipt(row: &Value) -> Result<()> {
    exact(row, &["command_id", "id", "version"])?;
    string(&row["command_id"], 256)?;
    string(&row["id"], 100)?;
    i32::try_from(number(&row["version"])?)?;
    ensure!(row["version"] != 0, "invalid receipt version");
    Ok(())
}
fn plan(row: &Value) -> Result<()> {
    exact(row, &["id", "route", "stops", "command_id", "version"])?;
    if i32::try_from(number(&row["version"])?)? == 0 {
        ensure!(row["command_id"].is_null(), "undecided plan has a command");
    } else {
        string(&row["command_id"], 256)?;
    }
    fields(row)
}
fn change(row: &Value) -> Result<()> {
    let mut keys = vec!["op", "id"];
    match text(&row["op"])? {
        "put" => keys.extend(["route", "stops"]),
        "delete" => {}
        "move" | "patch" => {
            if row["op"] == "move" {
                keys.push("old_id");
                ensure!(
                    string(&row["old_id"], 100)? != row["id"],
                    "move requires different keys"
                );
            }
            keys.extend(
                ["route", "stops"]
                    .into_iter()
                    .filter(|k| row.get(k).is_some()),
            );
        }
        _ => bail!("unknown planning operation"),
    }
    exact(row, &keys)?;
    fields(row)
}
fn header(state: &Value, previous: Option<&Value>) -> Result<Value> {
    let mut h = json!({"format":"flower.delivery","version":1,"boundary":boundary(state)?,
        "schema":{"plans":[["id","text:key"],["route","nullable:text"],["stops","int64:string"]],
         "receipts":[["command_id","text:key"],["id","text"],["version","positive:int32"]]}});
    if let Some(prev) = previous {
        ensure!(
            lsn(&state["snapshot"])? <= lsn(prev)? && lsn(prev)? < lsn(&state["position"])?,
            "invalid transaction range"
        );
        h["kind"] = json!("plan_tx");
        h["previous"] = prev.clone();
    } else {
        h["kind"] = json!("snapshot");
        h["serial"] = json!(u32::try_from(number(&state["serial"])?)?);
    }
    Ok(h)
}

fn publish<T>(path: &Path, write: impl FnOnce(&mut File) -> Result<T>) -> Result<T> {
    let parent = path.parent().context("missing export parent")?;
    let parent = if parent.as_os_str().is_empty() {
        Path::new(".")
    } else {
        parent
    };
    let filename = path.file_name().context("missing filename")?;
    let dir = ".flower-partial-exports";
    ensure!(
        !filename
            .to_string_lossy()
            .to_lowercase()
            .starts_with(".flower-partial-")
            && !parent
                .canonicalize()?
                .iter()
                .any(|s| s.eq_ignore_ascii_case(dir)),
        "reserved export path"
    );
    let staging = parent.join(dir);
    if let Err(e) = fs::DirBuilder::new().mode(0o700).create(&staging)
        && e.kind() != std::io::ErrorKind::AlreadyExists
    {
        return Err(e.into());
    }
    ensure!(
        staging.symlink_metadata()?.is_dir(),
        "invalid staging directory"
    );
    let pending = staging.join(filename);
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .custom_flags(libc::O_NONBLOCK | libc::O_NOFOLLOW)
        .open(&pending)?;
    file.try_lock()
        .context("another export owns this destination")?;
    let (actual, named) = (file.metadata()?, pending.symlink_metadata()?);
    ensure!(
        actual.is_file()
            && actual.nlink() == 1
            && (actual.dev(), actual.ino()) == (named.dev(), named.ino()),
        "staging file changed"
    );
    file.set_permissions(fs::Permissions::from_mode(0o600))?;
    file.set_len(0)?;
    let result = write(&mut file).and_then(|x| {
        file.sync_all()?;
        Ok(x)
    });
    if result.is_err() {
        let _ = fs::remove_file(pending);
        return result;
    }
    fs::rename(pending, path)?;
    File::open(staging)?.sync_all()?;
    File::open(parent)?.sync_all()?;
    result
}

pub struct Writer<'a> {
    file: &'a mut File,
    remaining: u64,
    digest: Sha256,
    count: u64,
    receipts: u64,
}
impl Writer<'_> {
    fn write(&mut self, entry: &Value) -> Result<()> {
        let data = record(entry)?;
        ensure!(data.len() <= MAX_LINE, "oversized record");
        self.remaining = self
            .remaining
            .checked_sub(data.len() as u64)
            .context("artifact exceeds DELIVERY_MAX_FILE_BYTES")?;
        self.file.write_all(&data)?;
        self.digest.update(data);
        Ok(())
    }
    pub fn row(&mut self, row: &Value) -> Result<()> {
        plan(row)?;
        self.write(&json!({"row":row}))?;
        self.count += 1;
        Ok(())
    }
    pub fn receipt(&mut self, row: &Value) -> Result<()> {
        receipt(row)?;
        self.write(&json!({"receipt":row}))?;
        self.count += 1;
        self.receipts += 1;
        Ok(())
    }
    fn finish(mut self) -> Result<String> {
        let digest = format!("{:x}", self.digest.clone().finalize());
        self.write(&json!({"commit":{"sha256":digest,"records":self.count}}))?;
        Ok(digest)
    }
}
fn start<'a>(file: &'a mut File, h: Value) -> Result<Writer<'a>> {
    let mut w = Writer {
        file,
        remaining: budget()?,
        count: 0,
        receipts: 0,
        digest: Sha256::new(),
    };
    w.write(&h)?;
    Ok(w)
}
pub fn snapshot(
    path: &Path,
    state: &Value,
    body: impl FnOnce(&mut Writer<'_>) -> Result<()>,
) -> Result<String> {
    publish(path, |file| {
        let mut writer = start(file, header(state, None)?)?;
        body(&mut writer)?;
        ensure!(
            state["serial"] == writer.receipts,
            "receipt count differs from serial"
        );
        writer.finish()
    })
}
pub fn transaction(
    path: &Path,
    state: &Value,
    previous: &Value,
    changes: &[Value],
) -> Result<String> {
    ensure!(changes.len() <= BATCH, "transaction exceeds 64 changes");
    publish(path, |file| {
        let mut writer = start(file, header(state, Some(previous))?)?;
        for entry in changes {
            change(entry)?;
            writer.write(&json!({"change":entry}))?;
            writer.count += 1;
        }
        writer.finish()
    })
}

// Reject duplicate members before converting to Value. The profile only
// contains strings, unsigned integers, nulls, arrays and objects.
struct Unique(Value);
struct Decode;
impl<'de> Deserialize<'de> for Unique {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        d.deserialize_any(Decode).map(Self)
    }
}
impl<'de> Visitor<'de> for Decode {
    type Value = Value;
    fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str("delivery/v1 value")
    }
    fn visit_str<E: de::Error>(self, s: &str) -> Result<Value, E> {
        Ok(json!(s))
    }
    fn visit_u64<E: de::Error>(self, n: u64) -> Result<Value, E> {
        Ok(json!(n))
    }
    fn visit_unit<E: de::Error>(self) -> Result<Value, E> {
        Ok(Value::Null)
    }
    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Value, A::Error> {
        let mut list = vec![];
        while let Some(Unique(v)) = seq.next_element()? {
            list.push(v)
        }
        Ok(Value::Array(list))
    }
    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Value, A::Error> {
        let mut result = serde_json::Map::new();
        while let Some((key, Unique(v))) = map.next_entry()? {
            if result.insert(key, v).is_some() {
                return Err(de::Error::custom("duplicate JSON member"));
            }
        }
        Ok(Value::Object(result))
    }
}

pub type Table<'a> = (&'a str, &'a [&'a str], &'a [&'a str]);
pub fn check_tables(db: &Pg, tables: &[Table<'_>]) -> Result<()> {
    let names = tables.iter().map(|t| t.0).collect::<Vec<_>>();
    let rows = db.query(
        include_str!("sql/private.sql"),
        &[&json!(names).to_string()],
    )?;
    ensure!(rows.len() == tables.len(), "missing private table");
    for row in rows {
        let (name, cols, keys) = tables
            .iter()
            .find(|t| row[0] == t.0)
            .context("unexpected private table")?;
        let actual = array(&row[4])?;
        ensure!(
            row[1] == true
                && row[2] == true
                && row[3] == json!(cols)
                && actual
                    .iter()
                    .all(|k| k.as_str().is_some_and(|s| keys.contains(&s)))
                && keys.iter().all(|k| actual.iter().any(|v| v == k)),
            "incompatible private {name}, restore the logged table, columns, keys and plain writes"
        );
    }
    Ok(())
}
fn stage(db: &Pg) -> Result<Value> {
    db.exec("SELECT pg_advisory_lock(800719, 2)")?;
    if db.one(
        "SELECT to_regprocedure('delivery_stage.expect_one(bigint)') IS NULL",
        &[],
    )?[0]
        == true
    {
        db.exec(include_str!("sql/stage.sql"))?;
    }
    check_tables(
        db,
        &[
            (
                "delivery_stage.control",
                &[
                    "singleton:boolean!",
                    "ready:boolean!",
                    "boundary:jsonb",
                    "serial:bigint",
                    "digest:text",
                ],
                &["singleton"],
            ),
            (
                "delivery_stage.plans",
                &[
                    "id:text!/C",
                    "route:text",
                    "stops:bigint!",
                    "command_id:text",
                    "version:integer!",
                ],
                &["id"],
            ),
            (
                "delivery_stage.receipts",
                &["command_id:text!/C", "id:text!/C", "version:integer!"],
                &["command_id", "id,version"],
            ),
        ],
    )?;
    let row = db.one(
        "SELECT singleton,ready,boundary,serial,digest FROM delivery_stage.control LIMIT 2",
        &[],
    )?;
    ensure!(row[0] == true, "missing stage control row");
    Ok(row)
}

fn flush(db: &Pg, batch: &mut Vec<Value>, compare: bool) -> Result<()> {
    if batch.is_empty() {
        return Ok(());
    }
    let sql = if compare {
        include_str!("sql/compare.sql")
    } else {
        include_str!("sql/insert.sql")
    };
    ensure!(
        db.one(sql, &[&json!(batch).to_string()])?[0] == batch.len(),
        "conflicting snapshot at same boundary"
    );
    batch.clear();
    Ok(())
}

fn line(reader: &mut BufReader<File>, budget: &mut u64) -> Result<Vec<u8>> {
    let mut data = vec![];
    reader
        .take(MAX_LINE as u64 + 1)
        .read_until(b'\n', &mut data)?;
    ensure!(
        data.len() <= MAX_LINE && (data.is_empty() || data.last() == Some(&b'\n')),
        "oversized or unterminated record"
    );
    *budget = budget
        .checked_sub(data.len() as u64)
        .context("artifact exceeds DELIVERY_MAX_FILE_BYTES")?;
    Ok(data)
}
fn decode(data: &[u8]) -> Result<Value> {
    Ok(serde_json::from_slice::<Unique>(data)?.0)
}
fn check_commit(entry: &Value, hash: &str, count: u64) -> Result<()> {
    ensure!(
        entry == &json!({"commit":{"records":count,"sha256":hash}}),
        "invalid commit digest or count"
    );
    Ok(())
}

pub fn load(dsn: &str, path: &Path) -> Result<Value> {
    let db = Pg::session(dsn)?;
    let mut reader = BufReader::new(File::open(path)?);
    let ctl = db.transaction(stage)?;
    let mut remaining = budget()?;
    let first = line(&mut reader, &mut remaining)?;
    let head = decode(&first)?;
    let snapshot = head["kind"] == "snapshot";
    let bound = &head["boundary"];
    let mut state = bound.clone();
    ensure!(state.is_object(), "invalid boundary");
    state["serial"] = head["serial"].clone();
    ensure!(
        head == header(&state, (!snapshot).then_some(&head["previous"]))?,
        "unsupported format, schema or members"
    );
    let same = ctl[1] == true && ctl[2] == *bound;
    let compare = snapshot && same && ctl[3] == head["serial"];
    let serial = if snapshot { &head["serial"] } else { &ctl[3] };
    let report = |count: u64, hash: &str| json!({"boundary":bound,"serial":serial,"records":count,"sha256":hash});
    let mut digest = Sha256::new();
    digest.update(&first);
    if compare && reader.get_ref().metadata()?.is_file() {
        // Re-hash already verified bytes without rewriting or re-decoding.
        let mut left = remaining;
        let mut retry = digest.clone();
        let mut count = 0;
        let mut pending = line(&mut reader, &mut left)?;
        loop {
            let next = line(&mut reader, &mut left)?;
            if next.is_empty() {
                break;
            }
            retry.update(pending);
            count += 1;
            pending = next;
        }
        let hash = format!("{:x}", retry.finalize());
        check_commit(&decode(&pending)?, &hash, count)?;
        if ctl[4] == hash {
            return Ok(report(count, &hash));
        }
        reader.seek(std::io::SeekFrom::Start(first.len() as u64))?;
    }
    if compare {
        db.exec("CREATE TEMP TABLE delivery_replay_keys(is_receipt boolean NOT NULL,key text COLLATE \"C\" NOT NULL, PRIMARY KEY(is_receipt,key)) ON COMMIT PRESERVE ROWS")?;
    } else if snapshot {
        db.transaction(|db|db.exec("UPDATE delivery_stage.control SET ready=false,boundary=NULL,serial=NULL,digest=NULL;
            DELETE FROM delivery_stage.plans; DELETE FROM delivery_stage.receipts"))?;
    } else {
        let mut before = bound.clone();
        before["position"] = head["previous"].clone();
        ensure!(
            ctl[1] == true && (same || before == ctl[2]),
            "transaction gap or different source history"
        );
    }
    let mut batch = vec![];
    let (mut count, mut receipts) = (0, 0u64);
    let hash = loop {
        let raw = line(&mut reader, &mut remaining)?;
        ensure!(!raw.is_empty(), "missing commit");
        let entry = decode(&raw)?;
        if entry.get("commit").is_some() {
            let hash = format!("{:x}", digest.finalize());
            check_commit(&entry, &hash, count)?;
            ensure!(
                line(&mut reader, &mut remaining)?.is_empty(),
                "trailing data"
            );
            break hash;
        }
        digest.update(&raw);
        count += 1;
        if snapshot {
            if let Some(row) = entry.get("row") {
                exact(&entry, &["row"])?;
                plan(row)?;
            } else {
                exact(&entry, &["receipt"])?;
                receipt(&entry["receipt"])?;
                receipts += 1;
            }
            batch.push(entry);
            if batch.len() == BATCH {
                flush(&db, &mut batch, compare)?
            }
        } else {
            ensure!(count <= BATCH as u64, "transaction exceeds 64 changes");
            exact(&entry, &["change"])?;
            change(&entry["change"])?;
            batch.push(entry);
        }
    };
    if !snapshot && same {
        ensure!(ctl[4] == hash, "conflicting replay");
        return Ok(report(count, &hash));
    }
    db.transaction(|db| {
        if snapshot {
            flush(db, &mut batch, compare)?;
            ensure!(*serial == receipts, "receipt count differs from serial");
            if compare {
                let total = db.one(
                    "SELECT (SELECT count(*) FROM delivery_stage.plans)
                          + (SELECT count(*) FROM delivery_stage.receipts)",
                    &[],
                )?;
                ensure!(total[0] == count, "missing records at same boundary");
            } else if let Some(row) = db.query(include_str!("sql/projection.sql"), &[])?.first() {
                bail!("{}", row[0])
            }
        } else {
            db.exec(include_str!("sql/changes.sql"))?;
            db.query(
                "SELECT pg_temp.apply_changes($1)",
                &[&json!(batch).to_string()],
            )?;
        }
        let updated = db.execute(
            "UPDATE delivery_stage.control SET ready=true,boundary=$1,serial=$2,digest=$3",
            &[&bound.to_string(), &serial.to_string(), &hash],
        )?;
        ensure!(updated == 1, "lost stage control");
        Ok(())
    })?;
    Ok(report(count, &hash))
}
