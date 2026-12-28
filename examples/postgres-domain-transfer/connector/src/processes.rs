//! Private durable PostgreSQL and Flower instances for the fault rehearsal.
//! Each child gets its own environment, listener and data directory.
use crate::flower::Flower;
use anyhow::{Context, Result, bail, ensure};
use serde_json::Value;
use std::{
    env,
    fs::{File, OpenOptions, Permissions},
    io::{self, Write},
    net::TcpListener,
    os::{
        fd::AsRawFd,
        unix::{fs::PermissionsExt, process::CommandExt},
    },
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::{
        Arc,
        atomic::{AtomicU32, Ordering},
    },
    thread::sleep,
    time::{Duration, Instant},
};
use tempfile::{Builder, TempDir};
use uuid::Uuid;

pub fn pg_bin() -> Result<PathBuf> {
    let dir = if let Some(dir) = env::var_os("PG_BINDIR").filter(|dir| !dir.is_empty()) {
        PathBuf::from(dir)
    } else {
        match Command::new("pg_config").arg("--bindir").output() {
            Ok(out) if out.status.success() => {
                PathBuf::from(std::str::from_utf8(&out.stdout)?.trim())
            }
            _ => PathBuf::from("/opt/homebrew/opt/postgresql@17/bin"),
        }
    };
    let output = Command::new(dir.join("postgres"))
        .arg("--version")
        .output()
        .context("Set PG_BINDIR to the PostgreSQL 17.12 bin directory")?;
    let version = std::str::from_utf8(&output.stdout)?;
    ensure!(
        output.status.success() && version.split_whitespace().nth(2) == Some("17.12"),
        "Expected PostgreSQL 17.12, found {}",
        version.trim()
    );
    Ok(dir)
}

pub struct Postgres {
    pub dsn: String,
    dir: TempDir,
    bin: PathBuf,
}

impl Postgres {
    fn control(&self) -> Command {
        let mut ctl = Command::new(self.bin.join("pg_ctl"));
        ctl.arg("-D")
            .arg(self.dir.path().join("data"))
            .arg("-w")
            .stdout(Stdio::null());
        ctl
    }
}
impl Drop for Postgres {
    fn drop(&mut self) {
        if self.dir.path().join("data/postmaster.pid").exists() {
            let _ = self.control().args(["-m", "fast", "stop"]).status();
        }
    }
}

pub fn postgres(logs: &Path) -> Result<Postgres> {
    let bin = pg_bin()?;
    // Keep the socket pathname below the platform's sockaddr_un limit.
    // Local trust authentication must only be available to this user.
    let dir = Builder::new()
        .prefix("flower-pg-")
        .permissions(Permissions::from_mode(0o700))
        .tempdir_in("/tmp")?;
    let data = dir.path().join("data");
    let log = File::create(logs.join("initdb.log"))?;
    let status = Command::new(bin.join("initdb"))
        .arg("-D")
        .arg(&data)
        .args([
            "-U",
            "rehearsal",
            "-E",
            "UTF8",
            "--no-locale",
            "-A",
            "trust",
        ])
        .stdout(log.try_clone()?)
        .stderr(log)
        .status()?;
    ensure!(
        status.success(),
        "initdb failed, see {}",
        logs.join("initdb.log").display()
    );
    writeln!(
        OpenOptions::new()
            .append(true)
            .open(data.join("postgresql.conf"))?,
        "\nlisten_addresses = ''\nunix_socket_directories = '{}'\nwal_level = logical\nmax_slot_wal_keep_size = '64MB'",
        dir.path().display()
    )?;
    let dsn = format!(
        "host={} hostaddr='' user=rehearsal dbname=postgres",
        dir.path().display()
    );
    let pg = Postgres { dsn, dir, bin };
    let status = pg
        .control()
        .arg("-l")
        .arg(logs.canonicalize()?.join("postgres.log"))
        .arg("start")
        .status()?;
    ensure!(
        status.success(),
        "pg_ctl start failed, see {}",
        logs.join("postgres.log").display()
    );
    Ok(pg)
}

pub struct PrivateNode {
    pub url: String,
    pub token: String,
    pub worker_token: String,
    pub pid: Arc<AtomicU32>,
    binary: PathBuf,
    dir: TempDir,
    listener: Option<TcpListener>,
    log: File,
    process: Option<Child>,
}

impl PrivateNode {
    pub fn command(&self, exe: &Path) -> Command {
        let mut cmd = Command::new(exe);
        cmd.env("FLOWER_URL", &self.url)
            .env("FLOWER_ENDPOINT", &self.url)
            .env("FLOWER_TOKEN", &self.token)
            .env("FLOWER_ADMIN_TOKEN", &self.token)
            .env("FLOWER_WORKER_TOKEN", &self.worker_token)
            .env("FLOWER_DB", "deliveries")
            .env("FLOWER_MODULE", "delivery");
        cmd
    }

    pub fn client(&self, subject: &str, worker: bool) -> Result<Flower> {
        Flower::new(
            &self.url,
            subject,
            if worker {
                &self.worker_token
            } else {
                &self.token
            },
        )
    }

    fn logged(&self) -> Result<Command> {
        let mut cmd = self.command(&self.binary);
        cmd.stdout(self.log.try_clone()?)
            .stderr(self.log.try_clone()?);
        Ok(cmd)
    }

    fn start(&mut self) -> Result<()> {
        let listener = self.listener.as_ref().context("listener closed")?;
        let socket = listener.as_raw_fd();
        ensure!(socket >= 3, "expected a private listening socket");
        let mut cmd = self.logged()?;
        cmd.args(["serve", "--dir"])
            .arg(self.dir.path())
            .args([
                "--bootstrap",
                "1",
                "--id",
                "1",
                "--fsync",
                "on",
                "--apply-flush-ms",
                "1000",
                "--http",
            ])
            .arg(listener.local_addr()?.to_string())
            .arg("--listen-fd")
            .arg(socket.to_string())
            .args(["--raft", "127.0.0.1:0"]);
        // SAFETY: the listener outlives spawn. In the child only, clear
        // close-on-exec on this fd using the async-signal-safe fcntl.
        unsafe {
            cmd.pre_exec(move || {
                if libc::fcntl(socket, libc::F_SETFD, 0) == -1 {
                    return Err(io::Error::last_os_error());
                }
                Ok(())
            });
        }
        let child = self.process.insert(cmd.spawn()?);
        self.pid.store(child.id(), Ordering::Relaxed);
        let client = reqwest::blocking::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(1))
            .build()?;
        let deadline = Instant::now() + Duration::from_secs(40);
        let url = format!("{}/health/ready", self.url);
        while Instant::now() < deadline && child.try_wait()?.is_none() {
            if let Ok(resp) = client.get(&url).send()
                && resp.status().is_success()
                && let Ok(body) = resp.bytes()
                && let Ok(json) = serde_json::from_slice::<Value>(&body)
                && json["ok"] == true
            {
                return Ok(());
            }
            sleep(Duration::from_millis(50));
        }
        bail!("Flower failed to become ready, see flower.log")
    }

    pub fn crash_and_restart(&mut self) -> Result<()> {
        let child = self.process.as_mut().context("missing Flower process")?;
        child.kill()?;
        child.wait()?;
        self.pid.store(0, Ordering::Relaxed);
        self.start()
    }

    pub fn stop(&mut self) -> Result<()> {
        if let Some(child) = self.process.as_mut()
            && child.try_wait()?.is_none()
        {
            // SAFETY: this PID belongs to our unreaped child process.
            unsafe {
                libc::kill(child.id() as libc::pid_t, libc::SIGTERM);
            }
            let deadline = Instant::now() + Duration::from_secs(15);
            while child.try_wait()?.is_none() {
                if Instant::now() >= deadline {
                    child.kill()?;
                    child.wait()?;
                    break;
                }
                sleep(Duration::from_millis(25));
            }
        }
        self.process = None;
        self.listener = None;
        self.pid.store(0, Ordering::Relaxed);
        Ok(())
    }
}
impl Drop for PrivateNode {
    fn drop(&mut self) {
        let _ = self.stop();
    }
}

pub fn flower_node(binary: &Path, wasm: &Path, logs: &Path) -> Result<PrivateNode> {
    let listener = TcpListener::bind(("127.0.0.1", 0))?;
    let mut node = PrivateNode {
        url: format!("http://{}", listener.local_addr()?),
        token: Uuid::new_v4().to_string(),
        worker_token: Uuid::new_v4().to_string(),
        pid: Arc::default(),
        binary: binary.canonicalize()?,
        dir: Builder::new()
            .prefix("flower-node-")
            .permissions(Permissions::from_mode(0o700))
            .tempdir()?,
        listener: Some(listener),
        log: File::create(logs.join("flower.log"))?,
        process: None,
    };
    node.start()?;
    let status = node
        .logged()?
        .args([
            "deploy",
            "--db",
            "deliveries",
            "--module",
            "delivery",
            "--wasm",
        ])
        .arg(wasm)
        .status()?;
    ensure!(
        status.success(),
        "deployment failed, see {}",
        logs.join("flower.log").display()
    );
    Ok(node)
}
