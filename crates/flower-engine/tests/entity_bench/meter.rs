//! Diagnostics for release measurements on one isolated file and process.
use std::{
    fs::File,
    io,
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    time::{Duration, Instant},
};

use redb::{Database, StorageBackend, backends::FileBackend};
use serde_json::{Value, json};

#[derive(Debug, Default)]
pub struct Io {
    read: AtomicU64,
    write: AtomicU64,
    bytes: AtomicU64,
    sync: AtomicU64,
}

impl Io {
    pub fn snapshot(&self) -> [u64; 4] {
        [
            self.read.load(Relaxed),
            self.write.load(Relaxed),
            self.bytes.load(Relaxed),
            self.sync.load(Relaxed),
        ]
    }
}

#[derive(Debug)]
struct Metered(FileBackend, Arc<Io>);

// The benchmark exclusively owns each fresh temporary file. The default redb
// locking methods select single-process mode. File I/O and syncs are real.
impl StorageBackend for Metered {
    fn len(&self) -> io::Result<u64> {
        self.0.len()
    }
    fn set_len(&self, len: u64) -> io::Result<()> {
        self.0.set_len(len)
    }
    fn read(&self, offset: u64, out: &mut [u8]) -> io::Result<()> {
        self.1.read.fetch_add(1, Relaxed);
        self.0.read(offset, out)
    }
    fn write(&self, offset: u64, bytes: &[u8]) -> io::Result<()> {
        self.1.write.fetch_add(1, Relaxed);
        self.1.bytes.fetch_add(bytes.len() as u64, Relaxed);
        self.0.write(offset, bytes)
    }
    fn sync_data(&self) -> io::Result<()> {
        self.1.sync.fetch_add(1, Relaxed);
        self.0.sync_data()
    }
    fn close(&self) -> io::Result<()> {
        self.0.close()
    }
}

pub fn database(path: &Path) -> (Database, Arc<Io>) {
    let counters = Arc::new(Io::default());
    let file = File::options()
        .create_new(true)
        .read(true)
        .write(true)
        .open(path)
        .unwrap();
    let backend = Metered(FileBackend::new(file).unwrap(), counters.clone());
    let db = Database::builder()
        .set_cache_size(32 << 20)
        .create_with_backend(backend)
        .unwrap();
    (db, counters)
}

// ISO C clock() measures process CPU; POSIX defines 10^6 ticks per second.
#[cfg(unix)]
pub(super) fn cpu_us() -> Option<u64> {
    unsafe extern "C" {
        fn clock() -> std::ffi::c_long;
    }
    // SAFETY: clock() takes no pointers and returns a scalar.
    u64::try_from(unsafe { clock() }).ok()
}
#[cfg(not(unix))]
pub(super) fn cpu_us() -> Option<u64> {
    None
}

pub struct Meter {
    start: Instant,
    io: [u64; 4],
    cpu: Option<u64>,
    samples: Vec<Duration>,
}

impl Meter {
    pub fn start(io: &Io, samples: usize) -> Self {
        Self {
            samples: Vec::with_capacity(samples),
            io: io.snapshot(),
            cpu: cpu_us(),
            start: Instant::now(),
        }
    }
    pub fn observe(&mut self, time: Duration) {
        self.samples.push(time);
    }
    pub fn finish(mut self, io: &Io) -> Value {
        let wall = self.start.elapsed().as_nanos();
        let process_us = cpu_us()
            .zip(self.cpu)
            .and_then(|(end, start)| end.checked_sub(start));
        let end = io.snapshot();
        let [reads, writes, bytes, syncs] = std::array::from_fn(|i| end[i] - self.io[i]);
        self.samples.sort_unstable();
        let n = self.samples.len();
        let percentile = |p: usize| self.samples[(n * p).div_ceil(100) - 1].as_nanos();
        json!({"operations":n,"wall_ns":wall,"cpu_us":process_us,"p50_ns":percentile(50),
               "p95_ns":percentile(95),"p99_ns":percentile(99),"file_reads":reads,
               "file_writes":writes,"file_write_bytes":bytes,"syncs":syncs})
    }
}
