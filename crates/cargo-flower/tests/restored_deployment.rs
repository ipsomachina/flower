//! Exercise the replacement bootstrap through real peer sockets and operator
//! APIs. The input here is a finalized catalog image, independent of capture.

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::sync::Arc;
use std::time::Duration;

use flower_backup::deployment::{self, GroupLayout, Replacement};
use flower_client::{Credentials, FlowerError, HttpTransport, SyncClient};
use flower_cluster::group::GroupId;
use flower_cluster::statemachine::StateMachine;
use flower_engine::catalog::{self, CATALOG_DB, CatalogChange};
use flower_engine::engine::Engine;
use flower_engine::storage::GroupStore;
use tokio::process::Child;

fn plan(addrs: &[String]) -> Replacement {
    Replacement {
        operation: "1".repeat(32),
        plan_digest: "a".repeat(64),
        peers: addrs
            .iter()
            .cloned()
            .enumerate()
            .map(|(i, a)| (i as u64 + 1, a))
            .collect::<BTreeMap<_, _>>(),
        groups: vec![
            GroupLayout {
                group: GroupId::root(),
                voters: [1, 2, 3].into(),
            },
            GroupLayout {
                group: GroupId::new("east", 300).unwrap(),
                voters: [1, 2, 3].into(),
            },
            GroupLayout {
                group: GroupId::new("west", 400).unwrap(),
                voters: [2, 3].into(),
            },
        ],
    }
}

fn images(plan: &Replacement, dir: &Path) {
    fs::create_dir(dir).unwrap();
    let root = GroupStore::create(dir.join("group.redb")).unwrap();
    root.claim_contract(flower_cluster::compat::storage_contract())
        .unwrap()
        .unwrap();
    StateMachine::register_database(&root, CATALOG_DB).unwrap();
    StateMachine::register_database(&root, b"unpartitioned").unwrap();
    let tx = root.begin_write().unwrap();
    tx.put_record(b"unpartitioned", 1, b"k", b"19").unwrap();
    tx.commit().unwrap();
    for layout in &plan.groups[1..] {
        let group = layout.group.name.to_string();
        let uid = layout.group.uid;
        let path = dir.join("groups").join(&group);
        fs::create_dir_all(&path).unwrap();
        GroupStore::create(path.join("group.redb"))
            .unwrap()
            .claim_contract(flower_cluster::compat::storage_contract())
            .unwrap()
            .unwrap();
        for command in [
            CatalogChange::CreateGroup {
                group: group.clone(),
                uid,
                members: layout.voters.iter().copied().collect(),
                op: format!("make-{group}"),
            },
            CatalogChange::GroupInitializing {
                group: group.clone(),
                uid,
                founder: *layout.voters.first().unwrap(),
            },
            CatalogChange::GroupActive { group, uid },
        ] {
            let tx = root.begin_write().unwrap();
            catalog::apply(&tx, &command, 1000).unwrap().unwrap();
            tx.commit().unwrap();
        }
    }
}

struct Process {
    child: Child,
    out: PathBuf,
    err: PathBuf,
}

impl Process {
    fn start(dir: &Path, id: u64, raft: &str, http: &str) -> Self {
        let out = dir.join("test.stdout");
        let err = dir.join("test.stderr");
        let child = tokio::process::Command::new(env!("CARGO_BIN_EXE_cargo-flower"))
            .args(["serve", "--dir"])
            .arg(dir)
            .args(["--id", &id.to_string(), "--raft", raft, "--http", http])
            .env("FLOWER_ADMIN_TOKEN", "restore-test-token")
            .env("TOKIO_WORKER_THREADS", "2")
            .stdout(Stdio::from(File::create(&out).unwrap()))
            .stderr(Stdio::from(File::create(&err).unwrap()))
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        Self { child, out, err }
    }

    async fn listening(&mut self) {
        self.wait_for("listening http=").await;
    }

    async fn wait_for(&mut self, line: &str) {
        for _ in 0..900 {
            if fs::read_to_string(&self.out).unwrap().contains(line) {
                return;
            }
            if self.child.try_wait().unwrap().is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let tail = |path: &Path| {
            let text = fs::read_to_string(path).unwrap_or_default();
            text.lines()
                .rev()
                .take(35)
                .collect::<Vec<_>>()
                .into_iter()
                .rev()
                .collect::<Vec<_>>()
                .join("\n")
        };
        panic!(
            "bootstrap failed on {:?}\n{}\n{}",
            self.out,
            tail(&self.out),
            tail(&self.err)
        );
    }

    async fn kill(&mut self) {
        self.child.kill().await.unwrap();
        self.child.wait().await.unwrap();
    }
}

// A pre-binding restore held the generation in its sealed group snapshot
// but had no local member ownership row in the Raft database.
fn make_legacy_log(dir: &Path) {
    let log = redb::Database::open(dir.join("raft.redb")).unwrap();
    let tx = log.begin_write().unwrap();
    let meta = redb::TableDefinition::<&[u8], &[u8]>::new("raft_meta");
    assert!(
        tx.open_table(meta)
            .unwrap()
            .remove(b"restored_member_v1".as_slice())
            .unwrap()
            .is_some()
    );
    tx.commit().unwrap();
}

async fn refuses_foreign_log(mut process: Process) {
    for _ in 0..150 {
        let log = fs::read_to_string(&process.out).unwrap();
        assert!(
            !log.contains("listening http="),
            "a member with a foreign Raft log served its restored group image"
        );
        if let Some(status) = process.child.try_wait().unwrap() {
            assert!(!status.success());
            let err = fs::read_to_string(&process.err).unwrap();
            assert!(err.contains("restore_origin"), "{err}");
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("process did not refuse the foreign log");
}

fn admin_output(http: &str, op: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_cargo-flower"))
        .arg(op[0])
        .args(["--endpoint", &format!("http://{http}")])
        .args(&op[1..])
        .env("FLOWER_ADMIN_TOKEN", "restore-test-token")
        .env("TOKIO_WORKER_THREADS", "2")
        .output()
        .unwrap()
}

fn admin(http: &str, op: &[&str]) -> Output {
    let output = admin_output(http, op);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    output
}

fn device(http: &str, engine: Arc<tokio::sync::Mutex<Engine>>) -> SyncClient {
    let transport = HttpTransport::new(format!("http://{http}"), Duration::from_secs(15)).unwrap();
    SyncClient::new(
        Arc::new(transport),
        Some(Credentials::token("restore-test-token")),
        engine,
        Arc::new(|_, _, _| Err("this fixture has no Wasm modules".into())),
    )
}

async fn following(dir: &Path, http: &str) -> SyncClient {
    let engine = Arc::new(tokio::sync::Mutex::new(Engine::new(
        GroupStore::create(dir).unwrap(),
    )));
    let client = device(http, engine.clone());
    let first = client.sync_once(64).await.unwrap();
    client.sync_catch_up(64).await.unwrap();
    assert!(
        first.snapshot && client.incarnation().await.unwrap() != 0,
        "{first:?}"
    );
    assert_eq!(
        engine
            .lock()
            .await
            .store()
            .begin_read()
            .unwrap()
            .get_record(b"unpartitioned", 1, b"k")
            .unwrap()
            .as_deref(),
        Some(b"19".as_slice())
    );
    client
}

// Finalization leaves verified images available even if this platform cannot publish a member.
fn assert_install_refused(parent: &Path, plan: &Replacement, images: &Path) {
    let dest = parent.join("member-1");
    let reason = format!(
        "coordinated member installation is unsupported on {}",
        std::env::consts::OS
    );
    assert!(
        deployment::install(plan, images, 1, &dest)
            .unwrap_err()
            .contains(&reason)
    );
    assert!(
        matches!(deployment::ReplayScratch::open(parent, plan, 1), Err(e) if e.contains(&reason))
    );
    for op in ["restore", "resume"] {
        let output = Command::new(env!("CARGO_BIN_EXE_cargo-flower"))
            .current_dir(parent)
            .args([
                "recovery",
                "--generation",
                &"1".repeat(32),
                "--backup-dir",
                "unused",
                "--keystore",
                "unused",
                "--kek-file",
                "unused",
                op,
                "--plan",
                "unused",
                "--member",
                "1",
                "--dir",
                "member-1",
            ])
            .output()
            .unwrap();
        assert!(!output.status.success());
        let diagnostic = String::from_utf8_lossy(&output.stderr);
        assert!(diagnostic.contains(&reason), "{diagnostic}");
    }
    let entries = fs::read_dir(parent)
        .unwrap()
        .map(|e| e.unwrap().file_name())
        .collect::<Vec<_>>();
    assert_eq!(entries, [images.file_name().unwrap()]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn finalized_images_obey_member_installation_and_quorum_requirements() {
    let tmp = tempfile::tempdir().unwrap();
    let sockets = (0..6)
        .map(|_| TcpListener::bind("127.0.0.1:0").unwrap())
        .collect::<Vec<_>>();
    let addrs = sockets
        .iter()
        .map(|s| s.local_addr().unwrap().to_string())
        .collect::<Vec<_>>();
    let plan = plan(&addrs[..3]);
    let directory = tmp.path().join("images");
    images(&plan, &directory);
    deployment::finalize(&plan, &directory).unwrap();
    if !cfg!(any(
        target_vendor = "apple",
        target_os = "linux",
        target_os = "android"
    )) {
        assert_install_refused(tmp.path(), &plan, &directory);
        return;
    }
    let nodes = (1..=3)
        .map(|id| {
            let dest = tmp.path().join(format!("member-{id}"));
            deployment::install(&plan, &directory, id, &dest).unwrap();
            dest
        })
        .collect::<Vec<_>>();
    let mut other = plan.clone();
    other.operation = "2".repeat(32);
    let wrong = tmp.path().join("other-2");
    let other_images = tmp.path().join("other-images");
    images(&other, &other_images);
    deployment::finalize(&other, &other_images).unwrap();
    deployment::install(&other, &other_images, 2, &wrong).unwrap();
    drop(sockets);
    let start = |i: usize, dir: &Path| Process::start(dir, i as u64 + 1, &addrs[i], &addrs[3 + i]);
    // A group.id sidecar, plan marker and valid engine file from the same
    // restore do not authorize exchanging two images between their groups.
    let swap = || {
        let root = wrong.join("group.redb");
        let west = wrong.join("groups/west/group.redb");
        let temp = wrong.join("swap");
        fs::rename(&root, &temp).unwrap();
        fs::rename(&west, &root).unwrap();
        fs::rename(&temp, &west).unwrap();
    };
    swap();
    let mut confused = start(1, &wrong);
    let status = tokio::time::timeout(Duration::from_secs(30), confused.child.wait())
        .await
        .unwrap()
        .unwrap();
    assert!(!status.success());
    let diagnostic = fs::read_to_string(confused.err).unwrap();
    assert!(diagnostic.contains("restore_origin"), "{diagnostic}");
    swap();
    let mut one = start(0, &nodes[0]);
    let mut mixed = start(1, &wrong);
    tokio::join!(
        one.wait_for("listening raft="),
        mixed.wait_for("listening raft=")
    );
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(!nodes[0].join("restore-opened-v1").exists());
    assert!(!wrong.join("restore-opened-v1").exists());
    assert!(
        mixed.child.try_wait().unwrap().is_none(),
        "foreign peer exited before exercising authentication"
    );
    assert!(
        fs::read_to_string(&mixed.out)
            .unwrap()
            .contains("listening raft=")
    );
    assert!(
        !fs::read_to_string(&one.out)
            .unwrap()
            .contains("listening http=")
    );
    mixed.kill().await;
    one.kill().await;
    let mut one = start(0, &nodes[0]);
    let mut two = start(1, &nodes[1]);
    let mut three = start(2, &nodes[2]);
    tokio::join!(one.listening(), two.listening(), three.listening());
    let listed = admin(&addrs[3], &["group"]);
    let text = String::from_utf8(listed.stdout).unwrap();
    assert!(
        text.contains("group=west") && text.contains("members=2,3 hosted=false"),
        "{text}"
    );
    let old_device = following(&tmp.path().join("old-device.redb"), &addrs[3]).await;
    let old_history = old_device.incarnation().await.unwrap();
    let old_position = old_device.position().await.unwrap();
    one.kill().await;
    // A quorum on other hosts cannot validate a missing local voter image.
    let east = nodes[0].join("groups/east");
    let offline = tmp.path().join("offline-east");
    fs::rename(&east, &offline).unwrap();
    let mut incomplete = start(0, &nodes[0]);
    let status = tokio::time::timeout(Duration::from_secs(8), async {
        loop {
            assert!(
                !fs::read_to_string(&incomplete.out)
                    .unwrap()
                    .contains("listening http="),
                "member served despite a missing local voter image"
            );
            if let Some(status) = incomplete.child.try_wait().unwrap() {
                break status;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    assert!(!status.success());
    assert!(
        fs::read_to_string(&incomplete.err)
            .unwrap()
            .contains("missing local voter")
    );
    fs::rename(offline, east).unwrap();
    admin(
        &addrs[4],
        &["partition", "create", "recoverable", "--group", "west"],
    );
    // Retirement attests the protocol on every member of both groups.
    // Partition placement can advance with a quorum while member 1 is away.
    let remove = ["group", "remove", "east"];
    let refused = admin_output(&addrs[4], &remove);
    let diagnostic = String::from_utf8_lossy(&refused.stderr);
    assert!(
        !refused.status.success()
            && diagnostic.contains("cannot attest recovery protocol v2")
            && diagnostic.contains("member 1"),
        "{diagnostic}"
    );
    let mut returning = start(0, &nodes[0]);
    returning.listening().await;
    admin(&addrs[4], &remove);
    returning.kill().await;
    // Returning without any of its control files cannot turn even an intact
    // old voter into a node using the ordinary deployment's peer credential.
    for marker in [
        "restore-deployment-v1.json",
        "restore-installed-v1",
        "restore-opened-v1",
    ] {
        fs::remove_file(nodes[0].join(marker)).unwrap();
    }
    let mut without_plan = start(0, &nodes[0]);
    let status = tokio::time::timeout(Duration::from_secs(30), without_plan.child.wait())
        .await
        .unwrap()
        .unwrap();
    assert!(!status.success());
    assert!(
        fs::read_to_string(&without_plan.err)
            .unwrap()
            .contains("restore_origin")
    );
    // Lose the whole installed directory. Seed this voter from the same
    // operation; catch it up from the survivors without founding any group.
    let reinstalled = tmp.path().join("member-1-new-disk");
    deployment::install(&plan, &directory, 1, &reinstalled).unwrap();
    let mut one = start(0, &reinstalled);
    one.listening().await;
    let mut caught_up = false;
    for _ in 0..80 {
        let listed = String::from_utf8(admin(&addrs[3], &["partition"]).stdout).unwrap();
        let local = String::from_utf8(admin(&addrs[3], &["group"]).stdout).unwrap();
        if listed.contains("partition=recoverable owner=west epoch=1 status=active")
            && local.lines().any(|line| {
                line.starts_with("group=east ")
                    && line.contains("status=removed")
                    && line.contains("hosted=false")
            })
        {
            caught_up = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        caught_up,
        "reinstalled member failed to follow the current catalog"
    );
    one.kill().await;
    let mut again = start(0, &reinstalled);
    again.listening().await;
    assert!(
        String::from_utf8(admin(&addrs[3], &["partition"]).stdout)
            .unwrap()
            .contains("partition=recoverable")
    );
    again.kill().await;
    make_legacy_log(&reinstalled);
    let mut upgraded = start(0, &reinstalled);
    upgraded.listening().await;
    upgraded.kill().await;
    two.kill().await;
    three.kill().await;
    // A restore-opened sidecar can survive a partial volume rollback. A
    // pristine image from exactly this plan still lacks the committed seal.
    let rolled_back = tmp.path().join("member-1-partially-rolled-back");
    deployment::install(&plan, &directory, 1, &rolled_back).unwrap();
    fs::copy(
        reinstalled.join("restore-opened-v1"),
        rolled_back.join("restore-opened-v1"),
    )
    .unwrap();
    let mut stale = start(0, &rolled_back);
    for _ in 0..150 {
        let log = fs::read_to_string(&stale.out).unwrap();
        assert!(
            !log.contains("listening http="),
            "an opened sidecar authorized a pristine root without any surviving peer"
        );
        if let Some(status) = stale.child.try_wait().unwrap() {
            assert!(!status.success());
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        fs::read_to_string(&stale.err)
            .unwrap()
            .contains("restore_activation")
    );
    let dirs = (1..=3)
        .map(|id| {
            if id == 2 {
                return wrong.clone();
            }
            let dir = tmp.path().join(format!("other-{id}"));
            deployment::install(&other, &other_images, id, &dir).unwrap();
            dir
        })
        .collect::<Vec<_>>();
    #[cfg(unix)]
    {
        // A FIFO without a reader stalls each of the two real processes
        // inside its final activation-marker write, leaving Raft available.
        // Kill all three after exactly one member actually accepts HTTP.
        for dir in &dirs[1..] {
            assert!(
                Command::new("mkfifo")
                    .arg(dir.join("restore-opened.tmp"))
                    .status()
                    .unwrap()
                    .success()
            );
        }
        let mut a = start(0, &dirs[0]);
        let mut b = start(1, &dirs[1]);
        let mut c = start(2, &dirs[2]);
        a.listening().await;
        assert!(dirs[0].join("restore-opened-v1").is_file());
        assert!(
            dirs[1..]
                .iter()
                .all(|d| !d.join("restore-opened-v1").exists())
        );
        assert!(b.child.try_wait().unwrap().is_none() && c.child.try_wait().unwrap().is_none());
        tokio::join!(a.kill(), b.kill(), c.kill());
        for dir in &dirs[1..] {
            fs::remove_file(dir.join("restore-opened.tmp")).unwrap();
        }
    }
    let mut a = start(0, &dirs[0]);
    let mut b = start(1, &dirs[1]);
    let mut c = start(2, &dirs[2]);
    tokio::join!(a.listening(), b.listening(), c.listening());
    let fresh = following(&tmp.path().join("new-device.redb"), &addrs[3]).await;
    let new_history = fresh.incarnation().await.unwrap();
    assert_ne!(old_history, new_history);
    let error = old_device.sync_once(64).await.unwrap_err();
    assert!(
        matches!(error, FlowerError::HistoryChanged { local, remote }
                if local == old_history && remote == new_history),
        "{error:?}"
    );
    assert_eq!(old_device.position().await.unwrap(), old_position);
    tokio::join!(a.kill(), b.kill(), c.kill());
    // Simulate restoring just the Raft volume from another operation on
    // this same member. The deployment markers and group file still agree.
    fs::copy(dirs[0].join("raft.redb"), reinstalled.join("raft.redb")).unwrap();
    refuses_foreign_log(start(0, &reinstalled)).await;
    // The old format must also reject the *complete* log and snapshot pair
    // of B: its checksum is valid but its group belongs to another operation.
    make_legacy_log(&reinstalled);
    fs::remove_dir_all(reinstalled.join("snapshots")).unwrap();
    fs::rename(dirs[0].join("snapshots"), reinstalled.join("snapshots")).unwrap();
    refuses_foreign_log(start(0, &reinstalled)).await;
    // Even in one generation, each voter must retain its own votes.
    fs::copy(dirs[1].join("raft.redb"), dirs[0].join("raft.redb")).unwrap();
    refuses_foreign_log(start(0, &dirs[0])).await;
}

#[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
struct NoModules;
#[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
impl flower_cluster::statemachine::RuntimeFactory for NoModules {
    fn build(
        &self,
        _: &[u8],
        _: &str,
        _: &[u8],
        _: &flower_sdk::Value,
    ) -> Result<Box<dyn flower_engine::runtime::Runtime>, String> {
        Err("this fixture has no modules".into())
    }
}

#[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn restarted_deployment_verifies_local_images_before_starting_any_duty() {
    use flower_cluster::host::{Host, HostSettings, RestoredDeployment, Transport};
    use flower_cluster::network::Registry;
    use flower_engine::txn::{RESTORE_OPEN, TXN_DB};
    use std::sync::atomic::{AtomicUsize, Ordering};
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path();
    let addrs = (1..=3)
        .map(|id| format!("127.0.0.1:1900{id}"))
        .collect::<Vec<_>>();
    let plan = plan(&addrs);
    let source = dir.join("images");
    images(&plan, &source);
    deployment::finalize(&plan, &source).unwrap();
    let member = dir.join("member");
    deployment::install(&plan, &source, 1, &member).unwrap();
    {
        let root = GroupStore::open(member.join("group.redb")).unwrap();
        let write = root.begin_write().unwrap();
        write
            .set_meta(TXN_DB, RESTORE_OPEN, &plan.origin().unwrap())
            .unwrap();
        write.commit().unwrap();
    }
    fs::copy(
        member.join("group.redb"),
        member.join("groups/east/group.redb"),
    )
    .unwrap();
    let starts = Arc::new(AtomicUsize::new(0));
    let observed = starts.clone();
    let mut settings = HostSettings::new(Arc::new(openraft::Config::default()));
    settings.extra_duties = Some(Arc::new(move |_, _| {
        observed.fetch_add(1, Ordering::SeqCst);
        Vec::new()
    }));
    let host = Host::open_deployment(
        1,
        &member,
        Arc::new(NoModules),
        Transport::InProcess(Registry::new()),
        settings,
        Some(RestoredDeployment {
            digest: plan.origin().unwrap(),
            installed: plan
                .groups
                .iter()
                .filter(|g| g.voters.contains(&1))
                .map(|g| g.group.clone())
                .collect(),
            founding: false,
        }),
    )
    .await
    .unwrap();
    let east = &plan.groups[1].group;
    assert!(host.open_group(east.clone()).await.is_err());
    assert_eq!(starts.load(Ordering::SeqCst), 0);
    host.shutdown().await.unwrap();
}

#[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn restore_resumes_a_founder_that_persisted_only_genesis() {
    use flower_cluster::host::{Host, HostSettings, RestoredDeployment, Transport};
    use flower_cluster::network::Registry;

    const BOUNDARY: &str = "FLOWER_TEST_FOUNDER_GENESIS_DIR";
    if let Some(dir) = std::env::var_os(BOUNDARY) {
        let dir = PathBuf::from(dir);
        let plan = deployment::Installed::read(&dir)
            .unwrap()
            .unwrap()
            .replacement;
        // Persist exactly the change made by Raft::initialize. The founder dies
        // before Node can clear its initial durable rejoining mark; no other
        // voter has received a log entry or notices an existing leader.
        let first = Host::open_deployment(
            1,
            &dir,
            Arc::new(NoModules),
            Transport::InProcess(Registry::new()),
            HostSettings::new(Arc::new(openraft::Config::default())),
            Some(RestoredDeployment {
                digest: plan.origin().unwrap(),
                installed: [GroupId::root()].into(),
                founding: true,
            }),
        )
        .await
        .unwrap();
        let node = first.root();
        node.raft()
            .initialize(
                plan.peers
                    .iter()
                    .map(|(id, addr)| (*id, openraft::BasicNode::new(addr.clone())))
                    .collect::<BTreeMap<_, _>>(),
            )
            .await
            .unwrap();
        assert!(node.is_initialized().await.unwrap() && node.logs().rejoining().unwrap());
        assert_eq!(node.logs().last_log_index().unwrap(), Some(0));
        fs::write(dir.join("test-genesis"), b"durable").unwrap();
        std::future::pending::<()>().await;
        return;
    }
    let tmp = tempfile::tempdir().unwrap();
    let sockets = (0..6)
        .map(|_| TcpListener::bind("127.0.0.1:0").unwrap())
        .collect::<Vec<_>>();
    let addrs = sockets
        .iter()
        .map(|s| s.local_addr().unwrap().to_string())
        .collect::<Vec<_>>();
    let mut plan = plan(&addrs[..3]);
    plan.groups.truncate(1);
    let source = tmp.path().join("groups");
    images(&plan, &source);
    deployment::finalize(&plan, &source).unwrap();
    let dirs = (1..=3)
        .map(|id| {
            let path = tmp.path().join(format!("member-{id}"));
            deployment::install(&plan, &source, id, &path).unwrap();
            path
        })
        .collect::<Vec<_>>();
    let mut founder = tokio::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "restore_resumes_a_founder_that_persisted_only_genesis",
        ])
        .env(BOUNDARY, &dirs[0])
        .stdout(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    tokio::time::timeout(Duration::from_secs(30), async {
        while !dirs[0].join("test-genesis").exists() {
            assert!(
                founder.try_wait().unwrap().is_none(),
                "founder exited before durable genesis"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    founder.kill().await.unwrap();
    founder.wait().await.unwrap();
    drop(sockets);
    let mut procs = dirs
        .iter()
        .enumerate()
        .map(|(i, dir)| Process::start(dir, i as u64 + 1, &addrs[i], &addrs[i + 3]))
        .collect::<Vec<_>>();
    let ready = tokio::time::timeout(
        Duration::from_secs(30),
        futures::future::join_all(procs.iter_mut().map(Process::listening)),
    )
    .await;
    assert!(
        ready.is_ok(),
        "an initialized founder remained amnesiac after its genesis entry was durable"
    );
    for process in &mut procs {
        process.kill().await;
    }
}
