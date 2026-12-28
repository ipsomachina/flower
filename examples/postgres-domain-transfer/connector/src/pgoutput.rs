//! Strict PostgreSQL 17 pgoutput v1 decoder. DML stays private to the
//! decoder until the matching commit and its end LSN are validated.
use anyhow::{Context, Result, bail, ensure};
use serde_json::{Value, json};

#[derive(Debug, thiserror::Error)]
#[error("planning DDL committed")]
pub(crate) struct PlanningDdl;

pub const PREFIX: &str = "flower.domain.v1";

struct Reader<'a>(&'a [u8]);
impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        let (bytes, rest) = self
            .0
            .split_at_checked(n)
            .context("truncated pgoutput message")?;
        self.0 = rest;
        Ok(bytes)
    }
    fn fixed<const N: usize>(&mut self) -> Result<[u8; N]> {
        Ok(self.take(N)?.try_into()?)
    }
    fn byte(&mut self) -> Result<u8> {
        Ok(self.fixed::<1>()?[0])
    }
    fn u16(&mut self) -> Result<u16> {
        Ok(u16::from_be_bytes(self.fixed()?))
    }
    fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_be_bytes(self.fixed()?))
    }
    fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_be_bytes(self.fixed()?))
    }
    fn string(&mut self) -> Result<&'a str> {
        let n = self
            .0
            .iter()
            .position(|b| *b == 0)
            .context("unterminated pgoutput string")?;
        Ok(std::str::from_utf8(&self.take(n + 1)?[..n])?)
    }
    fn tuple(&mut self) -> Result<Value> {
        ensure!(self.u16()? == 3, "unexpected tuple width");
        let mut row = json!({});
        for key in ["id", "route", "stops"] {
            match self.byte()? {
                b't' => {
                    let n = self.u32()?;
                    row[key] = json!(std::str::from_utf8(self.take(n as usize)?)?)
                }
                b'n' => row[key] = Value::Null,
                b'u' => {} // Unchanged TOAST values stay absent from a patch.
                _ => bail!("unsupported column encoding"),
            }
        }
        ensure!(
            row["id"].as_str().is_some_and(|id| !id.is_empty()),
            "missing primary key"
        );
        Ok(row)
    }
    fn change(&mut self, tag: u8) -> Result<Value> {
        let section = self.byte()?;
        let old = if section == b'K' && tag != b'I' {
            let key = self.tuple()?["id"].take();
            if tag == b'D' {
                return Ok(json!({"op":"delete","id":key}));
            }
            ensure!(self.byte()? == b'N', "expected new tuple");
            Some(key)
        } else {
            ensure!(section == b'N' && tag != b'D', "unexpected tuple section");
            None
        };
        let mut row = self.tuple()?;
        ensure!(row["stops"].is_string(), "missing non-null bigint");
        if let Some(key) = old.filter(|k| k != &row["id"]) {
            row["op"] = json!("move");
            row["old_id"] = key;
        } else if tag == b'I' {
            ensure!(row.get("route").is_some(), "incomplete insert");
            row["op"] = json!("put")
        } else {
            row["op"] = json!("patch")
        }
        Ok(row)
    }
}
#[derive(Default, Debug)]
pub struct Transaction {
    pub changes: Vec<Value>,
    pub bytes: usize,
    pub at_marker: bool,
    pub end: u64,
    commit: u64,
}
pub struct Decoder {
    oid: u32,
    pub marker: Option<String>,
    relation_seen: bool,
    tx: Option<Transaction>,
}
impl Decoder {
    pub fn new(oid: u32, marker: Option<String>) -> Self {
        Self {
            oid,
            marker,
            relation_seen: false,
            tx: None,
        }
    }
    pub fn feed(&mut self, data: &[u8]) -> Result<Option<Transaction>> {
        let mut r = Reader(data);
        let tag = r.byte()?;
        let mut committed = None;
        match tag {
            b'B' => {
                ensure!(self.tx.is_none(), "nested transaction");
                self.tx = Some(Transaction {
                    commit: r.u64()?,
                    ..Default::default()
                });
                r.take(12)?; // commit time and XID
            }
            b'M' => {
                let flags = r.byte()?;
                r.take(8)?;
                let prefix = r.string()?;
                let n = r.u32()?;
                let payload = r.take(n as usize)?;
                ensure!(prefix != "flower.domain.ddl.v1" || flags != 1, PlanningDdl);
                if flags == 1
                    && prefix == PREFIX
                    && self.marker.as_deref().map(str::as_bytes) == Some(payload)
                {
                    self.tx
                        .as_mut()
                        .context("marker outside transaction")?
                        .at_marker = true;
                }
            }
            _ if self.tx.is_none() => bail!("pgoutput change outside transaction"),
            b'C' => {
                let mut tx = self.tx.take().context("commit outside transaction")?;
                ensure!(
                    r.byte()? == 0 && r.u64()? == tx.commit,
                    "invalid commit position"
                );
                tx.end = r.u64()?;
                ensure!(tx.end >= tx.commit, "invalid end position");
                r.take(8)?;
                committed = Some(tx)
            }
            b'O' => {
                r.take(8)?;
                r.string()?;
            } // forwarded origin, still ordered by the local commit LSN
            b'R' => {
                ensure!(
                    r.u32()? == self.oid
                        && r.string()? == "public"
                        && r.string()? == "route_plan"
                        && r.byte()? == b'd'
                        && r.u16()? == 3,
                    "unexpected planning relation"
                );
                for (key, name, oid) in [(1, "id", 25), (0, "route", 25), (0, "stops", 20)] {
                    ensure!(
                        r.byte()? == key
                            && r.string()? == name
                            && r.u32()? == oid
                            && r.u32()? == u32::MAX,
                        "unsupported planning column"
                    );
                }
                self.relation_seen = true
            }
            b'I' | b'U' | b'D' => {
                ensure!(
                    self.relation_seen && r.u32()? == self.oid,
                    "unknown relation"
                );
                let tx = self.tx.as_mut().context("DML outside transaction")?;
                tx.bytes += data.len();
                ensure!(
                    tx.bytes <= 96 * 1024 && tx.changes.len() < 64,
                    "source transaction exceeds 64 changes or 96 KiB"
                );
                tx.changes.push(r.change(tag)?);
            }
            b'T' => bail!("TRUNCATE requires a fresh snapshot"),
            _ => bail!("unsupported pgoutput message {tag}"),
        }
        ensure!(r.0.is_empty(), "trailing bytes in pgoutput message");
        Ok(committed)
    }
}
