//! Operator commands for an independently sealed recovery stream.
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use clap::Subcommand;
use flower_backup::deployment::{self, GroupLayout, Replacement};
use flower_backup::driver::capture::{RecoveryBase, RecoveryProbe, RecoverySegment};
use flower_backup::object::{BackupKey, new_id};
use flower_backup::recovery_store::{RecoveryStore, opaque_id};
use flower_cluster::group::GroupId;
use flower_engine::catalog::GroupStatus;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::{
    BackupLocation, BackupStoreArgs, Driver, FlowerClient, GuestArgs, RequestOptions,
    RuntimeBuilder, client, read_kek, restore_runtimes,
};

mod capture;
mod point;
mod receipt;
mod select;
mod transition;

type Result<T> = std::result::Result<T, String>;
fn err(e: impl std::fmt::Display) -> String {
    e.to_string()
}
fn now() -> Result<u64> {
    u64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(err)?
            .as_millis(),
    )
    .map_err(err)
}
fn digest<T: Serialize>(value: &T) -> Result<String> {
    let bytes = serde_json::to_vec(value).map_err(err)?;
    Ok(flower_engine::hex::encode(&flower_crypto::hash::sha256(
        &bytes,
    )))
}

#[derive(clap::Args, Debug)]
pub(super) struct Args {
    #[command(flatten)]
    store: BackupStoreArgs,
    /// Operator-generated 128-bit archive generation, lowercase hex.
    #[arg(long, env = "FLOWER_RECOVERY_GENERATION")]
    generation: String,
    /// Private replay volume. Apply a filesystem quota to bound temporary space.
    #[arg(long, env = "FLOWER_RECOVERY_SCRATCH_DIR")]
    scratch_dir: Option<PathBuf>,
    #[command(flatten)]
    guest: GuestArgs,
    #[command(subcommand)]
    cmd: Op,
}

#[derive(clap::Args, Debug)]
struct Online {
    #[arg(long, env = "FLOWER_ENDPOINT")]
    endpoint: String,
    #[arg(long, env = "FLOWER_ADMIN_TOKEN")]
    admin_token: Option<String>,
    /// Operator's upper bound on this collector's UTC clock error.
    /// Omit to publish logical targets only.
    #[arg(long)]
    clock_error_ms: Option<u64>,
}

#[derive(Subcommand, Debug)]
enum Op {
    /// Seal a coordinated base. Retry with the same opaque request ID.
    Create {
        #[command(flatten)]
        online: Online,
        #[arg(long)]
        point: String,
    },
    /// Publish the next certified prefix vector using committed segments.
    Tick {
        #[command(flatten)]
        online: Online,
    },
    /// Collect continuously, refreshing all bases at the specified cadence.
    Watch {
        #[command(flatten)]
        online: Online,
        #[arg(long, default_value_t = 1000)]
        interval_ms: u64,
        #[arg(long, default_value_t = 3600000)]
        base_ms: u64,
    },
    /// List sealed publications in archive order.
    List,
    /// Rotate the group's backup data key, retaining earlier versions.
    Rotate {
        #[arg(long)]
        group: String,
    },
    /// Reclaim abandoned write intents after stopping every group archive writer.
    ReclaimKeyUses {
        #[arg(long)]
        group: String,
        #[arg(long)]
        version: u32,
        /// Every writer has stopped and its outstanding store requests have drained.
        #[arg(long, required = true)]
        writers_stopped: bool,
    },
    /// Reseal at most this many immutable objects under the current version.
    Reseal {
        #[arg(long)]
        group: String,
        #[arg(long, default_value_t = 64)]
        budget: usize,
    },
    /// Inspect protocol events and Raft indices without dumping business payloads.
    Timeline {
        #[arg(long)]
        token: String,
        #[arg(long)]
        group: String,
    },
    /// Inspect archive coverage offline. Exit unsuccessfully on RPO breach.
    Status {
        #[arg(long)]
        max_age_ms: Option<u64>,
        /// Also compare the archive with these live leaders.
        #[arg(long)]
        endpoint: Option<String>,
        #[arg(long, env = "FLOWER_ADMIN_TOKEN")]
        admin_token: Option<String>,
    },
    /// Seal a new independent restore operation for exact replacement peers.
    Plan {
        #[command(flatten)]
        target: select::Target,
        #[arg(long)]
        peers: PathBuf,
        #[arg(long)]
        out: PathBuf,
    },
    /// Authenticate and exercise a plan in scratch space.
    Verify {
        #[arg(long)]
        plan: PathBuf,
    },
    /// Install or resume one member of a sealed operation.
    #[command(visible_alias = "resume")]
    Restore {
        #[arg(long)]
        plan: PathBuf,
        #[arg(long)]
        member: u64,
        #[arg(long)]
        dir: PathBuf,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Component {
    base: RecoveryBase,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    floor: Option<u64>,
    segments: Vec<RecoverySegment>,
    target: RecoveryProbe,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Witness {
    low: u64,
    high: u64,
    // Source authenticated spans from the first to last observation. Kept
    // separately when a span extends beyond the target and is proof only.
    proof: Vec<RecoverySegment>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Record {
    version: u8,
    slot: u64,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    publication: String,
    generation: String,
    point: Option<String>,
    observed_from_ms: u64,
    observed_to_ms: u64,
    stable_utc: Option<(u64, u64)>,
    clock_error_ms: Option<u64>,
    groups: BTreeMap<String, Component>,
    witness: BTreeMap<String, Witness>,
    /// Keyed first databases whose previous coordinator still retains a reply.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    displaced_receipts: Option<receipt::Displaced>,
    /// Native coordinator bindings establish retry identity independently of root's clock.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    native_receipts_checked: bool,
    /// All effective members attested the archive publication/retirement fence.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    fenced_writers: bool,
    /// Negative membership evidence for native business versus coordinator retry rows.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    receipt_forms: Option<receipt::Forms>,
    /// Store-version digest after authenticating the complete replay route.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    component_versions: Option<String>,
    /// Independent recipe through the preceding full base, across this rotation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    bridge: Option<BTreeMap<String, Component>>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    gaps_before: BTreeMap<String, String>,
}

impl Component {
    fn floor(&self) -> u64 {
        self.floor.unwrap_or(self.target.index)
    }
}

impl Record {
    fn check_groups(&self) -> Result<()> {
        if !self.groups.contains_key("root") || self.witness.keys().ne(self.groups.keys()) {
            return Err("missing root or mismatched recovery witness groups".into());
        }
        let check_route = |groups: &BTreeMap<String, Component>| -> Result<()> {
            for (name, c) in groups {
                let id = GroupId::new(name, c.target.group.uid)?;
                if c.target.group != id
                    || c.base.probe.group != id
                    || c.target.incarnation == 0
                    || c.target.incarnation != c.base.probe.incarnation
                    || !(c.base.probe.index..=c.target.index).contains(&c.floor())
                {
                    return Err(format!(
                        "{name}: inconsistent group identity, history or recovery bounds"
                    ));
                }
            }
            Ok(())
        };
        check_route(&self.groups)?;
        if let Some(bridge) = &self.bridge {
            if bridge.len() != self.groups.len()
                || bridge
                    .iter()
                    .any(|(name, c)| self.groups.get(name).is_none_or(|p| p.target != c.target))
            {
                return Err("previous base route ends in a different recovery vector".into());
            }
            check_route(bridge)?;
        }
        Ok(())
    }

    fn token(&self) -> String {
        if self.publication.is_empty() {
            return format!("{}.{:020}", self.generation, self.slot);
        }
        format!("{}.{:020}.{}", self.generation, self.slot, self.publication)
    }
    fn positions(&self) -> BTreeMap<&str, u64> {
        self.groups
            .iter()
            .map(|(g, c)| (g.as_str(), c.target.index))
            .collect()
    }
    fn summary(&self) -> Value {
        let pin: BTreeMap<_, _> = self
            .groups
            .iter()
            .filter(|_| self.point.is_some())
            .map(|(name, c)| {
                (
                    name,
                    json!({"wait_ns":c.base.pin_wait_ns,"hold_ns":c.base.pin_hold_ns}),
                )
            })
            .collect();
        let bases = |groups: &BTreeMap<String, Component>| {
            groups
                .iter()
                .map(|(name, c)| (name.clone(), c.base.probe.index))
                .collect::<BTreeMap<_, _>>()
        };
        json!({
            "token": self.token(),
            "point": self.point,
            "positions": self.positions(),
            "base_indices": bases(&self.groups),
            "previous_base_indices": self.bridge.as_ref().map(bases),
            "observed_ms": [self.observed_from_ms, self.observed_to_ms],
            "stable_utc_ms": self.stable_utc,
            "gaps_before": self.gaps_before,
            "pin": pin,
        })
    }
}

struct Archive {
    scratch_dir: PathBuf,
    objects: Arc<dyn object_store::ObjectStore>,
    keystore: PathBuf,
    kek: [u8; 32],
    store: RecoveryStore,
    generation: String,
    runtimes: RuntimeBuilder,
}

impl Archive {
    fn open(args: &Args) -> Result<Self> {
        let location =
            BackupLocation::parse(args.store.backup_dir.clone(), args.store.backup_url.clone())?
                .ok_or("missing archive location")?;
        let kek = read_kek(&args.store.kek_file)?;
        let key = BackupKey::open(&args.store.keystore, kek).map_err(err)?;
        let objects = location.open_with_fsync(false, true)?;
        let store = RecoveryStore::new(objects.clone(), key, &args.generation).map_err(err)?;
        let scratch_dir = args.scratch_dir.clone().unwrap_or_else(std::env::temp_dir);
        if !scratch_dir.is_dir() {
            return Err("scratch volume must be an existing directory".into());
        }
        Ok(Self {
            scratch_dir,
            objects,
            keystore: args.store.keystore.clone(),
            kek,
            store,
            generation: args.generation.clone(),
            runtimes: restore_runtimes(&args.guest)?,
        })
    }

    fn scratch(&self) -> Result<tempfile::TempDir> {
        tempfile::Builder::new()
            .prefix("flower-recovery-")
            .tempdir_in(&self.scratch_dir)
            .map_err(err)
    }

    fn keystore_for(&self, name: &str) -> Result<PathBuf> {
        flower_cluster::group::validate_name(name)?;
        if name == "root" {
            return Ok(self.keystore.clone());
        }
        let mut path = self.keystore.clone().into_os_string();
        path.push(format!(".{name}"));
        Ok(PathBuf::from(path))
    }

    fn offline_driver(&self, name: &str, keystore: &Path) -> Result<Driver> {
        let objects = if name == "root" {
            self.objects.clone()
        } else {
            Arc::new(object_store::prefix::PrefixStore::new(
                self.objects.clone(),
                format!("groups/{name}"),
            ))
        };
        Driver::offline(objects, keystore, self.kek, self.runtimes.clone()).map_err(err)
    }

    fn driver(&self, g: &GroupId) -> Result<Driver> {
        GroupId::new(&g.name, g.uid)?;
        self.offline_driver(&g.name, &self.keystore_for(&g.name)?)
    }

    async fn record(&self, slot: u64) -> Result<Record> {
        let r: Record = self.store.read(slot).await.map_err(err)?;
        self.check_record(slot, &r)?;
        Ok(r)
    }

    fn check_record(&self, slot: u64, r: &Record) -> Result<()> {
        if r.version != 1 || r.generation != self.generation || r.slot != slot {
            return Err(format!("invalid recovery record in slot {slot}"));
        }
        r.check_groups()
    }

    async fn bound_record(&self, slot: u64) -> Result<(Record, String)> {
        let (r, hash) = self.store.read_bound(slot).await.map_err(err)?;
        self.check_record(slot, &r)?;
        Ok((r, hash))
    }

    async fn summaries(&self) -> Result<Vec<Value>> {
        let mut records = Vec::new();
        for slot in self.store.slots().await.map_err(err)? {
            records.push(self.record(slot).await?.summary());
        }
        Ok(records)
    }

    async fn materialize(
        &self,
        record: &Record,
        layout: &Replacement,
        scratch: &Path,
    ) -> Result<Value> {
        let mut timings = BTreeMap::new();
        for c in record.groups.values() {
            let g = &c.target.group;
            let dir = if g.is_root() {
                scratch.to_owned()
            } else {
                scratch.join("groups").join(g.name.as_ref())
            };
            std::fs::create_dir_all(&dir).map_err(err)?;
            let measured = self
                .driver(g)?
                .restore_recovery_group_profiled(
                    &dir.join("group.redb"),
                    &c.base,
                    &c.segments,
                    c.target.index,
                )
                .await
                .map_err(|e| format!("{g}: {e}"))?;
            timings.insert(g.name.to_string(), measured);
        }
        let start = std::time::Instant::now();
        deployment::finalize(layout, scratch)?;
        Ok(json!({"groups":timings,"finalize_ns":start.elapsed().as_nanos() as u64}))
    }
}

fn configured_groups(root: &RecoveryProbe) -> Result<BTreeMap<String, GroupId>> {
    if !root.group.is_root() {
        return Err("unexpected root identity".into());
    }
    let catalog = root.catalog.as_ref().ok_or("root probe omitted catalog")?;
    let mut groups = BTreeMap::from([("root".into(), GroupId::root())]);
    for g in catalog.groups.values() {
        match g.status {
            GroupStatus::Active => {
                groups.insert(g.name.clone(), GroupId::new(&g.name, g.uid)?);
            }
            GroupStatus::Removed => (),
            _ => return Err(format!("group {} is still being founded", g.name)),
        }
    }
    Ok(groups)
}

#[derive(Serialize, Deserialize)]
struct Plan {
    version: u8,
    generation: String,
    slot: u64,
    record_digest: String,
    requested: Value,
    target: Option<select::Slice>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    projection: Option<select::Projection>,
    replacement: Replacement,
}

fn print(v: Value) -> Result<()> {
    println!("{}", serde_json::to_string(&v).map_err(err)?);
    Ok(())
}

pub(super) async fn run(args: Args) -> Result<()> {
    if matches!(args.cmd, Op::Restore { .. }) {
        deployment::check_install_support()?;
    }
    let a = Archive::open(&args)?;
    match args.cmd {
        Op::Create { online, point } => {
            if !opaque_id(&point) {
                return Err("point must be 32 lowercase hex digits".into());
            }
            print(capture::publish(&a, &online, Some(point)).await?.summary())
        }
        Op::Tick { online } => print(capture::publish(&a, &online, None).await?.summary()),
        Op::Watch {
            online,
            interval_ms,
            base_ms,
        } => {
            if interval_ms == 0 || base_ms == 0 {
                return Err("intervals must be positive".into());
            }
            capture::watch(&a, &online, interval_ms, base_ms).await
        }
        Op::Timeline { token, group } => transition::timeline(&a, &token, &group).await,
        Op::Rotate { group } => {
            let path = a.keystore_for(&group)?;
            let key = BackupKey::open(&path, a.kek).map_err(err)?;
            let previous = key.current().map_err(err)?;
            if previous == 0 {
                return Err(format!("{group}: no existing backup key"));
            }
            let current = key.rotate().map_err(err)?;
            print(json!({"group":group,"previous":previous,"current":current}))
        }
        Op::ReclaimKeyUses {
            group,
            version,
            writers_stopped,
        } => {
            if !writers_stopped {
                return Err(
                    "stop all archive writers and drain their object-store requests first".into(),
                );
            }
            let key = a.keystore_for(&group)?;
            if !key.is_file() {
                return Err(format!("{group}: no existing backup keystore"));
            }
            let driver = a.offline_driver(&group, &key)?;
            let reclaimed = driver
                .reclaim_recovery_key_uses(version)
                .await
                .map_err(err)?;
            print(json!({"group": group, "version": version, "reclaimed_key_uses": reclaimed}))
        }
        Op::Reseal { group, budget } => {
            let key = a.keystore_for(&group)?;
            if budget == 0 || !key.is_file() {
                return Err(
                    "reseal requires an existing group keystore and a positive budget".into(),
                );
            }
            let driver = a.offline_driver(&group, &key)?;
            let result = driver.reencrypt(budget).await.map_err(err)?;
            print(
                json!({"group":group,"moved_objects":result.moved_objects,"manifests":result.manifests,"segments":result.segments}),
            )
        }
        Op::List => print(json!(a.summaries().await?)),
        Op::Status {
            max_age_ms,
            endpoint,
            admin_token,
        } => {
            let client = endpoint.map(|url| client(&url, admin_token)).transpose()?;
            select::status(&a, max_age_ms, client.as_ref()).await
        }
        Op::Plan { target, peers, out } => select::plan(&a, target, &peers, &out).await,
        Op::Verify { plan } => select::apply(&a, &plan, None).await,
        Op::Restore { plan, member, dir } => select::apply(&a, &plan, Some((member, &dir))).await,
    }
}

#[cfg(test)]
mod record_tests {
    use super::*;

    #[test]
    fn archived_routes_require_the_same_groups_identity_and_terminal_probe() {
        let probe = json!({"group":{"name":"root","uid":0},"incarnation":5,
                           "index":4,"voters":[1],"learners":[],"catalog":null});
        let c = json!({"target":probe,"segments":[],
                       "base":{"probe":probe,"manifest":"base","sha256":vec![0; 32]}});
        let record: Record = serde_json::from_value(json!({
            "version":1,"slot":1,"generation":"archive","observed_from_ms":0,"observed_to_ms":1,
            "groups":{"root":c}, "bridge":{"root":c}, "witness":{"root":{"low":4,"high":4,"proof":[]}}
        })).unwrap();
        record.check_groups().unwrap();
        let mut missing = record.clone();
        missing.witness.clear();
        assert!(missing.check_groups().is_err());
        let mut foreign = record.clone();
        foreign
            .groups
            .get_mut("root")
            .unwrap()
            .base
            .probe
            .incarnation += 1;
        assert!(foreign.check_groups().is_err());
        let mut outside = record.clone();
        outside.groups.get_mut("root").unwrap().floor = Some(3);
        assert!(outside.check_groups().is_err());
        let mut wrong = record;
        wrong
            .bridge
            .as_mut()
            .unwrap()
            .get_mut("root")
            .unwrap()
            .target
            .voters = vec![2];
        assert!(wrong.check_groups().is_err());
    }
}
