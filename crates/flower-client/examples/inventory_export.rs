//! Stream one courier's inventory to NDJSON and recover from a process crash.
//! The output directory must be private to this local user and support atomic
//! rename, exclusive file locks and hard links on a single filesystem.

use flower_client::{
    CancellationToken, FlowerClient,
    pagination::{CursorPage, ExportSink},
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, value::RawValue};
use sha2::{Digest, Sha256};
use std::{
    env,
    error::Error,
    ffi::{OsStr, OsString},
    fs::{self, File, OpenOptions},
    io::{self, BufWriter, Seek, Write},
    path::{Path, PathBuf},
};

type Failure = Box<dyn Error>;

#[derive(Serialize, Deserialize)]
struct Checkpoint {
    scope: String,
    bytes: u64,
    cursor: String,
}
struct Files {
    destination: PathBuf,
    staging: PathBuf,
    scope: String,
    _lock: File,
    output: Option<File>,
}

fn sibling(path: &Path, suffix: &str) -> PathBuf {
    let mut name = OsString::from(path.file_name().unwrap_or_else(|| OsStr::new("inventory")));
    name.push(suffix);
    path.with_file_name(name)
}

fn sync_directory(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    File::open(if path.as_os_str().is_empty() {
        Path::new(".")
    } else {
        path
    })?
    .sync_all()?;
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}

fn private_file(path: &Path) -> io::Result<File> {
    let mut options = OpenOptions::new();
    options.read(true).write(true).create(true).truncate(false);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options.open(path)
}

impl Files {
    fn open(destination: PathBuf, scope: String) -> Result<Self, Failure> {
        let staging = sibling(&destination, ".flower-attempt");
        #[cfg(unix)]
        let created = {
            use std::os::unix::fs::DirBuilderExt;
            fs::DirBuilder::new().mode(0o700).create(&staging)
        };
        #[cfg(not(unix))]
        let created = fs::create_dir(&staging);
        match created {
            Ok(()) => sync_directory(staging.parent().unwrap_or(Path::new(".")))?,
            Err(err) if err.kind() == io::ErrorKind::AlreadyExists => {}
            Err(err) => return Err(err.into()),
        }
        let lock = private_file(&staging.join("lock"))?;
        match lock.try_lock() {
            Ok(()) => {}
            Err(fs::TryLockError::WouldBlock) => {
                return Err("another exporter owns this destination".into());
            }
            Err(fs::TryLockError::Error(err)) => return Err(err.into()),
        }
        if destination.try_exists()? {
            return Err("destination already exists".into());
        }
        Ok(Self {
            destination,
            staging,
            scope,
            _lock: lock,
            output: None,
        })
    }

    fn seal(&mut self) -> io::Result<()> {
        if self.output.is_some() {
            // Retire the append checkpoint before a second name can refer to these bytes.
            // A crash during sealing makes recovery open a fresh private attempt.
            self.remove("checkpoint")?;
            sync_directory(&self.staging)?;
            drop(self.output.take());
        }
        Ok(())
    }

    fn link_validated_file(&mut self) -> io::Result<()> {
        self.seal()?;
        fs::hard_link(self.staging.join("rows"), &self.destination)?;
        sync_directory(self.destination.parent().unwrap_or(Path::new(".")))
    }

    fn remove(&self, name: &str) -> io::Result<()> {
        match fs::remove_file(self.staging.join(name)) {
            Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(()),
            r => r,
        }
    }
}

impl ExportSink<Value> for Files {
    type Error = Failure;

    fn begin(&mut self) -> Result<Option<String>, Failure> {
        let checkpoint = match File::open(self.staging.join("checkpoint")) {
            Ok(file) => {
                if file.metadata()?.len() > 128 * 1024 {
                    return Err("oversized checkpoint".into());
                }
                Some(serde_json::from_reader::<_, Checkpoint>(file)?)
            }
            Err(err) if err.kind() == io::ErrorKind::NotFound => None,
            Err(err) => return Err(err.into()),
        };
        if checkpoint.as_ref().is_some_and(|c| c.scope != self.scope) {
            return Err("checkpoint belongs to a different query or identity".into());
        }
        if checkpoint.is_none() {
            // A previous process may have published this inode just before it died.
            // A consumer can move that published name and reuse the destination.
            self.remove("rows")?;
        }
        let mut file = private_file(&self.staging.join("rows"))?;
        let bytes = checkpoint.as_ref().map_or(0, |c| c.bytes);
        if file.metadata()?.len() < bytes {
            return Err("staged output is shorter than its checkpoint".into());
        }
        file.set_len(bytes)?;
        file.seek(io::SeekFrom::Start(bytes))?;
        self.output = Some(file);
        Ok(checkpoint.map(|c| c.cursor))
    }

    fn append(&mut self, page: &CursorPage<Value>) -> Result<(), Failure> {
        let file = self.output.as_mut().expect("begin owns staged output");
        {
            let mut rows = BufWriter::new(&mut *file);
            for row in &page.rows {
                serde_json::to_writer(&mut rows, row)?;
                rows.write_all(b"\n")?;
            }
            rows.flush()?;
        }
        file.sync_all()?;
        if let Some(cursor) = &page.cursor {
            let checkpoint = Checkpoint {
                scope: self.scope.clone(),
                bytes: file.stream_position()?,
                cursor: cursor.clone(),
            };
            let temp = self.staging.join("checkpoint.new");
            let mut next = private_file(&temp)?;
            next.set_len(0)?;
            serde_json::to_writer(&mut next, &checkpoint)?;
            next.sync_all()?;
            drop(next);
            fs::rename(temp, self.staging.join("checkpoint"))?;
            sync_directory(&self.staging)?;
        }
        // Keep the previous checkpoint for a final-page replay after a crash before publish.
        Ok(())
    }

    fn prepare_publish(&mut self) -> Result<(), Failure> {
        Ok(self.seal()?)
    }

    fn publish(&mut self) -> Result<(), Failure> {
        self.link_validated_file()?;
        // A Windows reader can temporarily deny deletion through either hard link.
        // Publication has committed. A later fresh attempt retries staging cleanup.
        if let Err(error) = self.discard() {
            eprintln!("Published inventory; staging cleanup pending: {error}");
        }
        Ok(())
    }

    fn discard(&mut self) -> Result<(), Failure> {
        drop(self.output.take());
        // Removing the cursor first makes an interrupted discard restart from byte zero.
        self.remove("checkpoint")?;
        sync_directory(&self.staging)?;
        self.remove("rows")?;
        self.remove("checkpoint.new")?;
        sync_directory(&self.staging)?;
        Ok(())
    }
}

// Keep existing checkpoint fingerprints when the old JSON encoding preserves the exact
// arguments. Otherwise send and fingerprint the original tokens, including integral
// values whose decimal source would change integer-schema validation after rounding.
fn export_args(source: String) -> Result<Box<RawValue>, Failure> {
    fn has_numbers(value: &Value) -> bool {
        match value {
            Value::Number(_) => true,
            Value::Array(values) => values.iter().any(has_numbers),
            Value::Object(map) => map.values().any(has_numbers),
            _ => false,
        }
    }
    let parsed = flower_protocol::json::parse_json(source.as_bytes())?;
    let exact = if has_numbers(&parsed) {
        source
    } else {
        serde_json::to_string(&parsed)?
    };
    Ok(RawValue::from_string(exact)?)
}

// Handle Ctrl-C even while the main future is synchronously flushing its staging file.
#[tokio::main(flavor = "multi_thread", worker_threads = 1)]
async fn main() -> Result<(), Failure> {
    let output = env::args_os()
        .nth(1)
        .ok_or("usage: inventory_export DESTINATION.ndjson")?;
    let endpoint = env::var("FLOWER_ENDPOINT")?;
    let db = env::var("FLOWER_DB").unwrap_or_else(|_| "dispatch".into());
    let module = env::var("FLOWER_MODULE").unwrap_or_else(|_| "parcels".into());
    let query = env::var("FLOWER_QUERY").unwrap_or_else(|_| "route".into());
    let args = export_args(
        env::var("FLOWER_ARGS").unwrap_or_else(|_| r#"{"org":"north","driver":"Alice"}"#.into()),
    )?;
    let credentials =
        flower_protocol::json::parse_json(env::var("FLOWER_CREDENTIALS")?.as_bytes())?;
    let size: u32 = env::var("FLOWER_PAGE_SIZE")
        .unwrap_or_else(|_| "25".into())
        .parse()?;
    let scope = Sha256::digest(serde_json::to_vec(&(
        &endpoint,
        &db,
        &module,
        &query,
        &args,
        &credentials,
        size,
    ))?);
    let mut sink = Files::open(output.into(), flower_protocol::hex(&scope))?;
    let client = FlowerClient::builder(endpoint).build()?;
    let pages = client
        .sql_pages::<Value>(&db, &module, &query, &args)?
        .with_credentials(credentials);
    let cancel = CancellationToken::new();
    let interrupted = cancel.clone();
    tokio::spawn(async move {
        if tokio::signal::ctrl_c().await.is_ok() {
            interrupted.cancel();
        }
    });
    let receipt = pages.export(size, 4, &cancel, &mut sink).await?;
    println!(
        "Published revision {} in group {} (incarnation {})",
        receipt.revision, receipt.history.group, receipt.history.incarnation.0
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use flower_client::pagination::PageVersion;
    use flower_protocol::{Incarnation, WatchHistory};
    use serde_json::json;

    fn page(id: &str, cursor: Option<&str>) -> CursorPage<Value> {
        CursorPage {
            rows: vec![json!({"id":id})],
            cursor: cursor.map(str::to_owned),
            done: cursor.is_none(),
            version: PageVersion {
                revision: 42,
                history: WatchHistory {
                    group: "g".into(),
                    incarnation: Incarnation(7),
                },
            },
        }
    }
    #[test]
    fn inventory_arguments_preserve_integer_rejections_and_compatible_checkpoints() {
        let source = r#"{"org":"north", "driver":"Alice"}"#;
        let old_json = |raw: &str| {
            serde_json::to_string(&serde_json::from_str::<Value>(raw).unwrap()).unwrap()
        };
        assert_eq!(export_args(source.into()).unwrap().get(), old_json(source));

        for number in ["1.9999999999999999999", "1267650600228229401496703205376"] {
            let raw = format!(r#"{{"arg":[{number}]}}"#);
            let rounded = old_json(&raw);
            assert_ne!(raw, rounded);
            let exact = export_args(raw.clone()).unwrap();
            assert_eq!(exact.get(), raw);
            assert_ne!(serde_json::to_vec(&exact).unwrap(), rounded.as_bytes());
        }
    }

    #[test]
    fn crash_after_publication_preserves_a_moved_inventory_on_path_reuse() {
        let dir = tempfile::tempdir().unwrap();
        let dst = dir.path().join("inventory.ndjson");
        let archive = dir.path().join("archive.ndjson");
        let mut sink = Files::open(dst.clone(), "alice".into()).unwrap();
        sink.begin().unwrap();
        sink.append(&page("A", Some("opaque"))).unwrap();
        sink.append(&page("B", None)).unwrap();
        sink.link_validated_file().unwrap();
        drop(sink); // The process died before removing the staging hard link.
        fs::rename(&dst, &archive).unwrap();

        let mut next = Files::open(dst.clone(), "alice".into()).unwrap();
        assert_eq!(next.begin().unwrap(), None);
        next.append(&page("C", None)).unwrap();
        next.publish().unwrap();
        assert_eq!(fs::read_to_string(dst).unwrap(), "{\"id\":\"C\"}\n");
        assert_eq!(
            fs::read_to_string(archive).unwrap(),
            "{\"id\":\"A\"}\n{\"id\":\"B\"}\n"
        );
    }

    #[test]
    fn crash_after_sealing_starts_fresh_before_any_file_is_published() {
        let dir = tempfile::tempdir().unwrap();
        let dst = dir.path().join("inventory.ndjson");
        let mut sink = Files::open(dst.clone(), "alice".into()).unwrap();
        sink.begin().unwrap();
        sink.append(&page("A", Some("opaque"))).unwrap();
        sink.append(&page("B", None)).unwrap();
        sink.prepare_publish().unwrap();
        drop(sink);
        assert!(!dst.exists());

        let mut next = Files::open(dst.clone(), "alice".into()).unwrap();
        assert_eq!(next.begin().unwrap(), None);
        next.append(&page("C", None)).unwrap();
        next.publish().unwrap();
        assert_eq!(fs::read_to_string(dst).unwrap(), "{\"id\":\"C\"}\n");
    }

    #[test]
    fn crash_after_last_write_replays_from_checkpoint() {
        let dir = tempfile::tempdir().unwrap();
        let dst = dir.path().join("inventory.ndjson");
        let mut sink = Files::open(dst.clone(), "alice".into()).unwrap();
        assert_eq!(sink.begin().unwrap(), None);
        assert!(Files::open(dst.clone(), "alice".into()).is_err());
        sink.append(&page("A", Some("first"))).unwrap();
        sink.append(&page("B", Some("second"))).unwrap();
        sink.append(&page("C", None)).unwrap();
        assert!(!dst.exists());
        drop(sink);
        let mut wrong = Files::open(dst.clone(), "karim".into()).unwrap();
        assert!(wrong.begin().is_err());
        drop(wrong);
        let mut sink = Files::open(dst.clone(), "alice".into()).unwrap();
        assert_eq!(sink.begin().unwrap().as_deref(), Some("second"));
        sink.append(&page("C", None)).unwrap();
        sink.publish().unwrap();
        assert_eq!(
            fs::read_to_string(dst).unwrap(),
            "{\"id\":\"A\"}\n{\"id\":\"B\"}\n{\"id\":\"C\"}\n"
        );
    }
}
