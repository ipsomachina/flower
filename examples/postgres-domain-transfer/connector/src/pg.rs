//! Text parameters and owned results for SQL and replication sessions.
//! A session is confined to its owning thread.
use anyhow::{Result, ensure};
use libpq::{Connection, Format, PQResult, Status};
use serde_json::{Value, json};
use std::ffi::CString;
use std::ptr;

#[derive(Debug, thiserror::Error)]
#[error("PostgreSQL {code}: {detail}")]
pub struct PgError {
    pub code: String,
    pub detail: String,
}

impl PgError {
    pub fn transient(&self) -> bool {
        if self.code.is_empty() {
            let msg = self.detail.to_ascii_lowercase();
            return ![
                "authentication failed",
                "no password supplied",
                "no pg_hba.conf entry",
                "certificate verify failed",
                "does not exist",
            ]
            .iter()
            .any(|s| msg.contains(s));
        }
        self.code.starts_with("08")
            || matches!(
                self.code.as_str(),
                "57P01" | "57P02" | "57P03" | "53300" | "40001" | "40P01"
            )
    }
}

pub struct Pg(pub(crate) Connection);
impl Pg {
    fn open(dsn: &str, replication: bool) -> Result<Self> {
        // expand_dbname accepts both URIs and keyword DSNs. Override their
        // encoding and replication settings *after* expansion.
        let dsn = CString::new(dsn)?;
        let keys = [
            c"dbname".as_ptr(),
            c"client_encoding".as_ptr(),
            c"replication".as_ptr(),
            c"application_name".as_ptr(),
            ptr::null(),
        ];
        let values = [
            dsn.as_ptr(),
            c"UTF8".as_ptr(),
            if replication { c"database" } else { c"false" }.as_ptr(),
            if replication {
                c"flower-domain-slot"
            } else {
                c"flower-domain-transfer"
            }
            .as_ptr(),
            ptr::null(),
        ];
        // SAFETY: equal-length, null-terminated arrays of live C strings.
        // Connection takes sole ownership of the returned PGconn.
        let raw = unsafe { libpq_sys::PQconnectdbParams(keys.as_ptr(), values.as_ptr(), 1) };
        ensure!(!raw.is_null(), "libpq could not allocate connection");
        Ok(Self(Connection::try_from(raw).map_err(|e| PgError {
            code: String::new(),
            detail: e.to_string(),
        })?))
    }

    pub fn connect(dsn: &str) -> Result<Self> {
        Self::open(dsn, false)
    }
    pub fn replication(dsn: &str) -> Result<Self> {
        Self::open(dsn, true)
    }

    pub fn session(dsn: &str) -> Result<Self> {
        let db = Self::connect(dsn)?;
        db.exec("SET default_transaction_isolation='read committed'; SET row_security=off")?;
        let row = db.one(
            "SELECT current_setting('fsync'),current_setting('full_page_writes'),
               CASE WHEN current_setting('synchronous_commit')='off'
               THEN set_config('synchronous_commit','on',false) END",
            &[],
        )?;
        ensure!(
            row[0] == "on" && row[1] == "on",
            "durable transfer requires fsync=on and full_page_writes=on"
        );
        Ok(db)
    }

    pub fn transaction<T>(&self, action: impl FnOnce(&Self) -> Result<T>) -> Result<T> {
        self.exec("BEGIN ISOLATION LEVEL READ COMMITTED")?;
        match action(self) {
            Ok(value) => {
                self.exec("COMMIT")?;
                Ok(value)
            }
            Err(err) => {
                let _ = self.exec("ROLLBACK");
                Err(err)
            }
        }
    }

    pub fn snapshot(&self, snapshot: &str) -> Result<()> {
        ensure!(
            !snapshot.is_empty() && snapshot.bytes().all(|b| b.is_ascii_hexdigit() || b == b'-'),
            "invalid snapshot id"
        );
        self.exec("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")?;
        self.exec(&format!("SET TRANSACTION SNAPSHOT '{snapshot}'"))
    }

    fn result(&self, sql: &str, args: &[&str]) -> Result<PQResult> {
        ensure!(!sql.contains('\0'), "null byte in SQL");
        let res = if args.is_empty() {
            self.0.exec(sql)
        } else {
            let owned = args
                .iter()
                .map(|s| CString::new(*s))
                .collect::<Result<Vec<_>, _>>()?;
            let values = owned
                .iter()
                .map(|s| Some(s.as_bytes_with_nul()))
                .collect::<Vec<_>>();
            self.0.exec_params(sql, &[], &values, &[], Format::Text)
        };
        if !matches!(
            res.status(),
            Status::CommandOk | Status::TuplesOk | Status::CopyBoth
        ) {
            return Err(PgError {
                code: res
                    .error_field(libpq::result::ErrorField::Sqlstate)?
                    .unwrap_or_default()
                    .into(),
                detail: res.error_message()?.unwrap_or_default(),
            }
            .into());
        }
        Ok(res)
    }

    pub fn exec(&self, sql: &str) -> Result<()> {
        self.result(sql, &[])?;
        Ok(())
    }
    pub fn execute(&self, sql: &str, args: &[&str]) -> Result<usize> {
        Ok(self.result(sql, args)?.cmd_tuples()?)
    }
    pub(crate) fn start_stream(&self, sql: &str) -> Result<()> {
        ensure!(
            self.result(sql, &[])?.status() == Status::CopyBoth,
            "expected replication CopyBoth"
        );
        Ok(())
    }

    pub fn query(&self, sql: &str, args: &[&str]) -> Result<Vec<Value>> {
        let res = self.result(sql, args)?;
        let mut rows = Vec::with_capacity(res.ntuples());
        for i in 0..res.ntuples() {
            let mut row = Vec::with_capacity(res.nfields());
            for j in 0..res.nfields() {
                let Some(bytes) = res.value(i, j) else {
                    row.push(Value::Null);
                    continue;
                };
                let s = std::str::from_utf8(bytes)?;
                row.push(match res.field_type(j) {
                    16 => json!(s == "t"),
                    20 | 21 | 23 | 26 => json!(s.parse::<i64>()?),
                    700 | 701 => json!(s.parse::<f64>()?),
                    114 | 3802 => serde_json::from_slice(bytes)?,
                    _ => json!(s),
                })
            }
            rows.push(Value::Array(row))
        }
        Ok(rows)
    }

    pub fn one(&self, sql: &str, args: &[&str]) -> Result<Value> {
        let mut rows = self.query(sql, args)?;
        ensure!(rows.len() == 1, "expected one row, got {}", rows.len());
        Ok(rows.remove(0))
    }
}
