//! Installing a coordinated restore in a fresh, independent Raft deployment.
//! All group images are finalized together before distributing any member.
//! Each member directory appears atomically on its destination filesystem.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use flower_cluster::group::GroupId;
use flower_cluster::host::{GROUP_ID_FILE, GROUPS_DIR, Host};
use flower_cluster::peer::{ControlAnswer, ControlRequest, MemberRequest, MemberResponse};
use flower_crypto::hash::Hasher;
use openraft::BasicNode;
use serde::{Deserialize, Serialize};

mod finalize;
mod replay;
pub use finalize::finalize;
pub use replay::ReplayScratch;

const MARKER: &str = "restore-deployment-v1.json";
const PREPARED: &str = "restore-prepared-v1";
const READY: &str = "restore-installed-v1";
const OPENED: &str = "restore-opened-v1";
const GROUP_FILE: &str = "group.redb";
const RAFT_FILE: &str = "raft.redb";

/// The exact stable voting configuration of one group. Version one supports
/// voter-only memberships and retains the logical member IDs of the catalog.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GroupLayout {
    pub group: GroupId,
    pub voters: BTreeSet<u64>,
}

/// Material shared by every member of one intentional restore. Persist it in
/// the plan so retrying installation keeps the same operation and addresses.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Replacement {
    pub operation: String,
    pub plan_digest: String,
    pub peers: BTreeMap<u64, String>,
    pub groups: Vec<GroupLayout>,
}

impl Replacement {
    pub fn origin(&self) -> Result<[u8; 32], String> {
        let bytes = serde_json::to_vec(self).map_err(|e| e.to_string())?;
        let mut hash = Hasher::default();
        hash.update(b"flower:restore:origin:v1");
        hash.update(&bytes);
        Ok(hash.finish())
    }

    /// Reject ambiguous identities, unsupported topologies or non-dialable
    /// addresses before creating a destination file.
    pub fn validate(&self) -> Result<(), String> {
        let hex = |s: &str, len| {
            s.len() == len && s.bytes().all(|c| matches!(c, b'0'..=b'9' | b'a'..=b'f'))
        };
        if !hex(&self.operation, 32) || !hex(&self.plan_digest, 64) {
            return Err(
                "expected a 128-bit restore operation and 256-bit plan digest in lowercase hex"
                    .into(),
            );
        }
        let ids: BTreeSet<_> = self.peers.keys().copied().collect();
        let mut addresses = BTreeSet::new();
        for (id, addr) in &self.peers {
            let addr: SocketAddr = addr
                .parse()
                .map_err(|_| format!("invalid Raft socket address for member {id}"))?;
            if addr.port() == 0 || addr.ip().is_unspecified() || !addresses.insert(addr) {
                return Err(format!("member {id} needs a unique dialable Raft address"));
            }
        }
        let mut names = BTreeSet::new();
        for g in &self.groups {
            GroupId::new(&g.group.name, g.group.uid)?;
            if !names.insert(g.group.name.as_ref())
                || g.voters.is_empty()
                || !g.voters.is_subset(&ids)
            {
                return Err(format!(
                    "duplicate group or invalid voter set for {}",
                    g.group
                ));
            }
            if g.group.is_root() && g.voters != ids {
                return Err("the root voters must match the replacement peer directory".into());
            }
        }
        if !names.contains("root") {
            return Err("root group missing".into());
        }
        Ok(())
    }
}

/// On-disk member identity. A copied directory cannot open under another ID.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Installed {
    pub replacement: Replacement,
    pub member: u64,
}

fn path_for(dir: &Path, group: &GroupId) -> PathBuf {
    if group.is_root() {
        dir.into()
    } else {
        dir.join(GROUPS_DIR).join(group.name.as_ref())
    }
}

fn io_error(e: io::Error) -> String {
    e.to_string()
}

/// Installing or serving a coordinated restore needs a durable directory
/// flush and an atomic no-replace directory rename on the destination.
pub fn check_install_support() -> Result<(), String> {
    if cfg!(any(
        target_vendor = "apple",
        target_os = "linux",
        target_os = "android"
    )) {
        Ok(())
    } else {
        Err(format!(
            "coordinated member installation is unsupported on {}: it requires durable directory flushes and atomic no-replace directory rename",
            std::env::consts::OS
        ))
    }
}

fn sync_dir(dir: &Path) -> Result<(), String> {
    // Unix directory entries have to reach stable storage separately from
    // their files. Reject platforms without a supported directory flush.
    File::open(dir).and_then(|f| f.sync_all()).map_err(io_error)
}

fn publish_directory(stage: &Path, dest: &Path) -> Result<(), String> {
    #[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
    {
        use rustix::fs::{CWD, RenameFlags, renameat_with};
        renameat_with(CWD, stage, CWD, dest, RenameFlags::NOREPLACE).map_err(|e| e.to_string())
    }
    #[cfg(not(any(target_vendor = "apple", target_os = "linux", target_os = "android")))]
    {
        let _ = (stage, dest);
        check_install_support()
    }
}

fn write_file(path: &Path, bytes: &[u8]) -> Result<(), String> {
    let mut options = OpenOptions::new();
    options.write(true).create(true).truncate(false);
    #[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(rustix::fs::OFlags::NOFOLLOW.bits() as i32);
    }
    let mut f = options.open(path).map_err(io_error)?;
    let meta = f.metadata().map_err(io_error)?;
    if !meta.is_file() {
        return Err(format!("expected a regular file at {}", path.display()));
    }
    // Truncate only after checking the inode we actually opened.
    #[cfg(unix)]
    if std::os::unix::fs::MetadataExt::nlink(&meta) != 1 {
        return Err(format!(
            "refusing to modify a linked file at {}",
            path.display()
        ));
    }
    f.set_len(0).map_err(io_error)?;
    f.write_all(bytes)
        .and_then(|()| f.sync_all())
        .map_err(io_error)
}

fn staging_directory(path: &Path) -> Result<(), String> {
    match fs::create_dir(path) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {
            if fs::symlink_metadata(path).map_err(io_error)?.is_dir() {
                Ok(())
            } else {
                Err(format!(
                    "expected a staging directory at {}",
                    path.display()
                ))
            }
        }
        Err(e) => Err(io_error(e)),
    }
}

fn private_stage(dir: &Path) -> bool {
    dir.file_name()
        .and_then(|name| name.to_str())
        .is_some_and(|name| name.starts_with('.') && name.ends_with(".flower-restore"))
}

/// Reuse an interrupted copy only if it still matches this verified replay.
/// Independent redb reconstructions may use different physical page layouts;
/// replacing such an image is safe while the directory remains closed.
fn same_image(source: &Path, target: &Path) -> io::Result<bool> {
    let target_meta = match fs::symlink_metadata(target) {
        Ok(meta) if meta.is_file() => meta,
        Ok(_) => return Err(io::Error::other("staged image is not a regular file")),
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(e) => return Err(e),
    };
    let mut source = File::open(source)?;
    let mut left = source.metadata()?.len();
    if target_meta.len() != left {
        return Ok(false);
    }
    let mut target = File::open(target)?;
    let (mut original, mut staged) = ([0; 32 * 1024], [0; 32 * 1024]);
    while left != 0 {
        let n = left.min(original.len() as u64) as usize;
        source.read_exact(&mut original[..n])?;
        target.read_exact(&mut staged[..n])?;
        if original[..n] != staged[..n] {
            return Ok(false);
        }
        left -= n as u64;
    }
    Ok(true)
}

impl Installed {
    pub fn read(dir: &Path) -> Result<Option<Self>, String> {
        let bytes = match fs::read(dir.join(MARKER)) {
            Ok(bytes) => bytes,
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                if dir.join(READY).try_exists().map_err(io_error)?
                    || dir.join(PREPARED).try_exists().map_err(io_error)?
                    || dir.join(OPENED).try_exists().map_err(io_error)?
                {
                    return Err("installed member has lost its restore marker".into());
                }
                return Ok(None);
            }
            Err(e) => return Err(e.to_string()),
        };
        let marker: Self =
            serde_json::from_slice(&bytes).map_err(|e| format!("invalid restore marker: {e}"))?;
        marker.replacement.validate()?;
        if !marker.replacement.peers.contains_key(&marker.member) {
            return Err("restore marker has no such member".into());
        }
        Ok(Some(marker))
    }

    /// A killed installer may have recorded its intent and copied only some
    /// images. Even an explicit attempt to serve that staging path stays closed.
    pub fn check_installed(&self, dir: &Path) -> Result<(), String> {
        check_install_support()?;
        if private_stage(dir)
            || fs::read_to_string(dir.join(READY)).map_err(io_error)? != self.replacement.operation
        {
            return Err("uninstalled or foreign restore".into());
        }
        let virgin = !dir.join(RAFT_FILE).try_exists().map_err(io_error)? && !self.opened(dir)?;
        for g in self
            .replacement
            .groups
            .iter()
            .filter(|g| g.group.is_root() || (virgin && g.voters.contains(&self.member)))
        {
            let group_dir = path_for(dir, &g.group);
            if !fs::symlink_metadata(group_dir.join(GROUP_FILE))
                .map_err(io_error)?
                .is_file()
            {
                return Err(format!("installed {} image is not a regular file", g.group));
            }
            if !g.group.is_root()
                && fs::read_to_string(group_dir.join(GROUP_ID_FILE)).map_err(io_error)?
                    != format!("{} {:016x}\n", g.group.name, g.group.uid)
            {
                return Err(format!(
                    "installed {} has an invalid group identity",
                    g.group
                ));
            }
        }
        // An installer may have just renamed PREPARED to READY. Make that
        // directory entry durable before this server can mutate its images.
        sync_dir(dir)
    }

    pub fn check_listener(&self, id: u64, addr: SocketAddr) -> Result<(), String> {
        let expected: SocketAddr = self.replacement.peers[&self.member]
            .parse()
            .map_err(|_| "invalid planned address")?;
        if id != self.member || expected != addr {
            return Err(format!(
                "this restore directory belongs to member {} at {expected}",
                self.member
            ));
        }
        Ok(())
    }

    /// Domain-separate the ordinary peer credential by the complete plan,
    /// including the operation. A restored and an original peer cannot
    /// authenticate to each other even if they reuse a token and addresses.
    pub fn peer_token(&self, secret: Option<&str>) -> Result<String, String> {
        let plan = serde_json::to_vec(&self.replacement).map_err(|e| e.to_string())?;
        let mut hash = Hasher::default();
        hash.update(b"flower:replacement-peer:v1");
        hash.update(&(plan.len() as u64).to_be_bytes());
        hash.update(&plan);
        hash.update(secret.unwrap_or_default().as_bytes());
        Ok(flower_engine::hex::encode(&hash.finish()))
    }

    /// An exact durable operation marker allows ordinary restarts, including
    /// after subsequent membership or group changes.
    pub fn opened(&self, dir: &Path) -> Result<bool, String> {
        match fs::read_to_string(dir.join(OPENED)) {
            Ok(s) if s == self.replacement.operation => Ok(true),
            Ok(_) => Err("foreign restore activation marker".into()),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
            Err(e) => Err(e.to_string()),
        }
    }

    /// Found only after every peer confirms it has no Raft state. Any peer
    /// already initialized is evidence this member must catch up as an amnesiac
    /// voter instead. A missing peer leaves the first founding attempt closed.
    async fn found(&self, host: &Host, layout: &GroupLayout) -> Result<(), String> {
        if layout.voters.first() != Some(&self.member) {
            return Ok(());
        }
        let node = host
            .group(&layout.group.name)
            .ok_or_else(|| format!("missing {} on its founder", layout.group))?;
        let peers = host.peers(&layout.group);
        let decide = async {
            'check: for id in layout.voters.iter().filter(|&&id| id != self.member) {
                loop {
                    if node.is_initialized().await.map_err(|e| e.to_string())? {
                        break 'check;
                    }
                    match peers
                        .info(*id, &self.replacement.peers[id], Duration::from_secs(2))
                        .await
                    {
                        Ok(info) if info.initialized => return Ok(()),
                        Ok(_) => break,
                        Err(_) => tokio::time::sleep(Duration::from_millis(100)).await,
                    }
                }
            }
            let voters = layout
                .voters
                .iter()
                .map(|id| (*id, BasicNode::new(self.replacement.peers[id].clone())))
                .collect();
            node.found_restored_group(voters)
                .await
                .map_err(|e| e.to_string())?;
            Ok(())
        };
        tokio::time::timeout(Duration::from_secs(60), decide)
            .await
            .map_err(|_| {
                format!(
                    "{}: could not establish fresh membership on every voter",
                    layout.group
                )
            })?
    }

    async fn quorum(host: &Host, group: &GroupId) -> Result<(), String> {
        let prove = async {
            loop {
                if matches!(
                    host.send(group, MemberRequest::ReadFence, false).await,
                    Ok(MemberResponse::ReadFence(_))
                ) {
                    if let Some(local) = host.group(&group.name) {
                        if local.read_barrier().await.is_ok() {
                            break;
                        }
                    } else {
                        break;
                    }
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        };
        tokio::time::timeout(Duration::from_secs(60), prove)
            .await
            .map_err(|_| format!("no replacement quorum for {group}; restore still closed"))
    }

    async fn root_open(&self, host: &Host, commit: bool) -> Result<bool, String> {
        let request = flower_cluster::txn::TxnRequest::RestoreOpen {
            origin: self.replacement.origin()?,
            commit,
        };
        let answer = host
            .send(
                &GroupId::root(),
                MemberRequest::Control(ControlRequest::Txn(request)),
                false,
            )
            .await
            .map_err(|e| e.to_string())?;
        match answer {
            MemberResponse::Control(ControlAnswer::Applied(s)) => {
                serde_json::from_str(&s).map_err(|e| e.to_string())
            }
            _ => Err("root refused the restore opening proof".into()),
        }
    }

    /// The new Raft log starts after the restored application data. A device
    /// pulling from position zero and a new learner must receive that image;
    /// replaying only the new log would permanently omit the restored data.
    async fn seed_snapshots(host: &Host) -> Result<(), String> {
        for node in host.groups() {
            if node
                .raft()
                .metrics()
                .borrow()
                .purged
                .is_some_and(|id| id.index > 0)
                && node.incarnation() != 0
            {
                continue;
            }
            let history = async {
                loop {
                    if node.establish_incarnation().await.is_ok_and(|i| i != 0) {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            };
            tokio::time::timeout(Duration::from_secs(60), history)
                .await
                .map_err(|_| format!("{} lacks a new history", node.group()))?;
            node.read_barrier().await.map_err(|e| e.to_string())?;
            let applied = node
                .status()
                .last_applied
                .filter(|n| *n > 0)
                .ok_or("restore history has no applied position")?;
            let raft = node.raft();
            let wait = raft.wait(Some(Duration::from_secs(300)));
            raft.trigger().snapshot().await.map_err(|e| e.to_string())?;
            wait.metrics(
                |m| m.snapshot.is_some_and(|id| id.index >= applied),
                "restored origin snapshot",
            )
            .await
            .map_err(|e| e.to_string())?;
            raft.trigger()
                .purge_log(applied)
                .await
                .map_err(|e| e.to_string())?;
            wait.metrics(
                |m| m.purged.is_some_and(|id| id.index >= applied),
                "restored origin log purge",
            )
            .await
            .map_err(|e| e.to_string())?;
        }
        Ok(())
    }

    /// The keeper discovers files by enumerating the local directory. Check
    /// that every still-active voter installed here actually opened.
    pub fn check_local_voters(&self, host: &Host) -> Result<(), String> {
        use flower_engine::catalog::{GroupStatus, group};
        let root = host.root();
        let read = root
            .reader()
            .store()
            .begin_read()
            .map_err(|e| e.to_string())?;
        for layout in self
            .replacement
            .groups
            .iter()
            .filter(|g| !g.group.is_root() && g.voters.contains(&self.member))
        {
            let name = &layout.group.name;
            let entry = group(&read, name)
                .map_err(|e| e.to_string())?
                .ok_or_else(|| format!("root has no catalog entry for planned group {name}"))?;
            if entry.status == GroupStatus::Active
                && entry.members.contains(&self.member)
                && host
                    .group(name)
                    .is_none_or(|node| node.group().uid != entry.uid)
            {
                return Err(format!(
                    "missing local voter image for {name}#{:016x}; reinstall this member's sealed plan in a fresh directory",
                    entry.uid
                ));
            }
        }
        Ok(())
    }

    /// Root serializes first opening after every required group has a quorum.
    /// Once root recorded it, a reinstalled member may never found an empty
    /// group again. It catches up to the *current* catalog and active groups.
    pub async fn bootstrap(&self, host: &Arc<Host>) -> Result<(), String> {
        let root = self
            .replacement
            .groups
            .iter()
            .find(|g| g.group.is_root())
            .ok_or("restore needs root")?;
        self.found(host, root).await?;
        Self::quorum(host, &root.group).await?;
        if self.root_open(host, false).await? {
            host.keep_once().await.map_err(|e| e.to_string())?;
            let catalog = host.applied_catalog().map_err(|e| e.to_string())?;
            for g in catalog
                .groups
                .values()
                .filter(|g| g.status == flower_engine::catalog::GroupStatus::Active)
            {
                Self::quorum(host, &GroupId::new(&g.name, g.uid)?).await?;
            }
        } else {
            for g in self
                .replacement
                .groups
                .iter()
                .filter(|g| !g.group.is_root())
            {
                self.found(host, g).await?;
            }
            for g in self
                .replacement
                .groups
                .iter()
                .filter(|g| !g.group.is_root())
            {
                Self::quorum(host, &g.group).await?;
            }
            if !self.root_open(host, true).await? {
                return Err("root did not commit restore opening".into());
            }
        }
        self.check_local_voters(host)?;
        Self::seed_snapshots(host).await?;
        // A leader's commit reply may precede this follower's apply. Its
        // durable sidecar can authorize a restart only once the same root
        // decision has also reached this member's own redb.
        let root = host.root();
        root.read_barrier().await.map_err(|e| e.to_string())?;
        root.flush_applies().await.map_err(|e| e.to_string())?;
        write_file(
            &host.dir().join("restore-opened.tmp"),
            self.replacement.operation.as_bytes(),
        )?;
        fs::rename(
            host.dir().join("restore-opened.tmp"),
            host.dir().join(OPENED),
        )
        .map_err(io_error)?;
        sync_dir(host.dir())
    }
}

/// Install one member from a private finalized set of immutable images.
/// Independently copy only the groups this member votes in. A retry consumes
/// completely copied files in its private staging directory. A foreign or
/// pre-existing destination is never merged with the restore.
pub fn install(
    replacement: &Replacement,
    images: &Path,
    member: u64,
    dest: &Path,
) -> Result<(), String> {
    install_observing(replacement, images, member, dest, |_| {})
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum InstallBoundary {
    Intent,
    Image,
    BeforePublish,
    Published,
}

fn install_observing(
    replacement: &Replacement,
    images: &Path,
    member: u64,
    dest: &Path,
    mut observed: impl FnMut(InstallBoundary),
) -> Result<(), String> {
    check_install_support()?;
    replacement.validate()?;
    if !replacement.peers.contains_key(&member) {
        return Err("member is absent from the restore plan".into());
    }
    let marker = Installed {
        replacement: replacement.clone(),
        member,
    };
    let parent = dest
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let name = dest
        .file_name()
        .and_then(|s| s.to_str())
        .ok_or("invalid destination directory")?;
    if private_stage(dest) {
        return Err("destination name is reserved for private restore staging".into());
    }
    let stage = parent.join(format!(".{name}.flower-restore"));
    let lock = OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(parent.join(format!(".{name}.flower-restore.lock")))
        .map_err(io_error)?;
    lock.try_lock()
        .map_err(|e| format!("another install owns the destination: {e}"))?;
    let published = match fs::symlink_metadata(dest) {
        Ok(meta) if meta.is_dir() && Installed::read(dest)?.as_ref() == Some(&marker) => {
            if dest.join(READY).try_exists().map_err(io_error)? {
                marker.check_installed(dest)?;
                return sync_dir(parent);
            }
            if fs::read_to_string(dest.join(PREPARED)).map_err(io_error)? != replacement.operation
                || dest.join(OPENED).try_exists().map_err(io_error)?
                || dest.join(RAFT_FILE).try_exists().map_err(io_error)?
            {
                return Err("destination lacks its publication intent".into());
            }
            true
        }
        Ok(_) => return Err("destination already exists and belongs to another operation".into()),
        Err(e) if e.kind() == io::ErrorKind::NotFound => false,
        Err(e) => return Err(io_error(e)),
    };
    let building = if published { dest } else { &stage };
    if fs::symlink_metadata(building).is_ok_and(|m| !m.is_dir()) {
        return Err("staging path is not a private restore directory".into());
    }
    if !building.try_exists().map_err(io_error)? {
        let temp = tempfile::Builder::new()
            .prefix(".flower-install-")
            .tempdir_in(parent)
            .map_err(io_error)?;
        write_file(
            &temp.path().join(MARKER),
            &serde_json::to_vec(&marker).map_err(|e| e.to_string())?,
        )?;
        sync_dir(temp.path())?;
        publish_directory(temp.path(), &stage)?;
        sync_dir(parent)?;
    }
    if Installed::read(building)?.as_ref() != Some(&marker) {
        return Err("staging directory belongs to another restore operation".into());
    }
    observed(InstallBoundary::Intent);
    for g in replacement
        .groups
        .iter()
        .filter(|g| g.voters.contains(&member))
    {
        let dir = path_for(building, &g.group);
        if !g.group.is_root() {
            staging_directory(&building.join(GROUPS_DIR))?;
            staging_directory(&dir)?;
            write_file(
                &dir.join(GROUP_ID_FILE),
                format!("{} {:016x}\n", g.group.name, g.group.uid).as_bytes(),
            )?;
        }
        let source = path_for(images, &g.group).join(GROUP_FILE);
        let target = dir.join(GROUP_FILE);
        // The name is scoped to this locked installation. Reclaim a
        // partial copy on retry instead of accumulating killed large copies.
        let tmp = dir.join("group.redb.copying");
        match fs::remove_file(&tmp) {
            Ok(()) => (),
            Err(e) if e.kind() == io::ErrorKind::NotFound => (),
            Err(e) => return Err(io_error(e)),
        }
        if !same_image(&source, &target).map_err(io_error)? {
            fs::copy(source, &tmp).map_err(io_error)?;
            File::open(&tmp)
                .and_then(|f| f.sync_all())
                .map_err(io_error)?;
            fs::rename(tmp, target).map_err(io_error)?;
        }
        sync_dir(&dir)?;
        observed(InstallBoundary::Image);
    }
    if building.join(GROUPS_DIR).exists() {
        sync_dir(&building.join(GROUPS_DIR))?;
    }
    if !published {
        write_file(&stage.join(PREPARED), replacement.operation.as_bytes())?;
        sync_dir(&stage)?;
        observed(InstallBoundary::BeforePublish);
        publish_directory(&stage, dest)?;
        observed(InstallBoundary::Published);
    }
    // A server can observe READY only at the final path, after both the
    // image tree and the no-replace directory rename are durable.
    sync_dir(parent)?;
    fs::rename(dest.join(PREPARED), dest.join(READY)).map_err(io_error)?;
    sync_dir(dest)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn replacement() -> Replacement {
        Replacement {
            operation: "0".repeat(32),
            plan_digest: "a".repeat(64),
            peers: [(1, "127.0.0.1:19001".into()), (2, "127.0.0.1:19002".into())].into(),
            groups: vec![
                GroupLayout {
                    group: GroupId::root(),
                    voters: [1, 2].into(),
                },
                GroupLayout {
                    group: GroupId::new("east", 42).unwrap(),
                    voters: [2].into(),
                },
            ],
        }
    }

    // Spawned by killed_install_resumes_at_every_publication_boundary. The
    // hook exists only in this test invocation; production uses an empty
    // closure and performs no polling or fault injection.
    #[test]
    fn install_child() {
        let Some(path) = std::env::var_os("FLOWER_TEST_INSTALL_CHILD") else {
            return;
        };
        let path = Path::new(&path);
        let boundary = std::env::var("FLOWER_TEST_INSTALL_BOUNDARY").unwrap();
        install_observing(
            &replacement(),
            &path.join("images"),
            2,
            &path.join("node"),
            |b| {
                if format!("{b:?}") == boundary {
                    fs::write(path.join("arrived"), b"1").unwrap();
                    loop {
                        std::thread::park();
                    }
                }
            },
        )
        .unwrap();
    }

    #[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
    #[test]
    fn killed_install_resumes_at_every_publication_boundary() {
        use std::process::{Command, Stdio};
        use std::time::Instant;
        for boundary in [
            InstallBoundary::Intent,
            InstallBoundary::Image,
            InstallBoundary::BeforePublish,
            InstallBoundary::Published,
        ] {
            let tmp = tempfile::tempdir().unwrap();
            let path = tmp.path();
            let images = path.join("images");
            fs::create_dir_all(images.join("groups/east")).unwrap();
            fs::write(images.join(GROUP_FILE), b"root-image").unwrap();
            fs::write(images.join("groups/east").join(GROUP_FILE), b"east-image").unwrap();
            let mut child = Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "deployment::tests::install_child"])
                .env("FLOWER_TEST_INSTALL_CHILD", path)
                .env("FLOWER_TEST_INSTALL_BOUNDARY", format!("{boundary:?}"))
                .stdout(Stdio::null())
                .spawn()
                .unwrap();
            let began = Instant::now();
            while !path.join("arrived").is_file() {
                if began.elapsed() > Duration::from_secs(30) || child.try_wait().unwrap().is_some()
                {
                    let _ = child.kill();
                    let _ = child.wait();
                    panic!("installer stopped before {boundary:?}");
                }
                std::thread::sleep(Duration::from_millis(10));
            }
            child.kill().unwrap();
            child.wait().unwrap();
            let dest = path.join("node");
            let stage = path.join(".node.flower-restore");
            if stage.is_dir() {
                let staged = Installed::read(&stage).unwrap().unwrap();
                assert!(
                    staged.check_installed(&stage).is_err(),
                    "a stage killed at {boundary:?} was marked available to serve before publication"
                );
            }
            assert_eq!(dest.is_dir(), boundary == InstallBoundary::Published);
            if dest.is_dir() {
                let published = Installed::read(&dest).unwrap().unwrap();
                assert!(published.check_installed(&dest).is_err());
            }
            install(&replacement(), &images, 2, &dest).unwrap();
            let marker = Installed::read(&dest).unwrap().unwrap();
            marker.check_installed(&dest).unwrap();
            assert_eq!(
                fs::read(dest.join("groups/east").join(GROUP_FILE)).unwrap(),
                b"east-image"
            );
        }
    }

    #[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
    #[test]
    fn retries_do_not_publish_a_damaged_staging_image_or_confirm_a_missing_root() {
        let tmp = tempfile::tempdir().unwrap();
        let data = tmp.path().join("data");
        let images = tmp.path().join("images");
        fs::create_dir(&images).unwrap();
        fs::write(images.join(GROUP_FILE), b"the verified root").unwrap();
        let plan = replacement();
        assert!(install(&plan, &images, 2, &data).is_err());
        let stage = tmp.path().join(".data.flower-restore");
        fs::write(stage.join(GROUP_FILE), b"the reverted root").unwrap();
        fs::write(stage.join("group.redb.copying"), b"interrupted copy").unwrap();
        fs::create_dir_all(images.join("groups/east")).unwrap();
        fs::write(images.join("groups/east").join(GROUP_FILE), b"east").unwrap();
        install(&plan, &images, 2, &data).unwrap();
        assert_eq!(
            fs::read(data.join(GROUP_FILE)).unwrap(),
            b"the verified root"
        );
        assert!(!data.join("group.redb.copying").exists());
        let east_file = data.join("groups/east").join(GROUP_FILE);
        fs::remove_file(&east_file).unwrap();
        assert!(
            install(&plan, &images, 2, &data).is_err(),
            "resume confirmed a missing planned voter image before founding"
        );
        fs::write(east_file, b"east").unwrap();
        fs::remove_file(data.join(GROUP_FILE)).unwrap();
        assert!(
            install(&plan, &images, 2, &data).is_err(),
            "resume confirmed a missing root"
        );
    }

    #[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
    #[test]
    fn resumed_install_never_writes_through_links_in_its_staging_tree() {
        use std::os::unix::fs::symlink;
        for link in ["groups", "groups/east", "groups/east/group.id"] {
            let tmp = tempfile::tempdir().unwrap();
            let root = tmp.path();
            let dest = root.join("member");
            let images = root.join("images");
            fs::create_dir_all(images.join("groups/east")).unwrap();
            fs::write(images.join(GROUP_FILE), b"root").unwrap();
            let plan = replacement();
            assert!(install(&plan, &images, 2, &dest).is_err());
            fs::write(images.join("groups/east").join(GROUP_FILE), b"east").unwrap();
            let stage = root.join(".member.flower-restore");
            let linked = stage.join(link);
            let external = root.join("unrelated");
            fs::create_dir_all(external.join("east")).unwrap();
            let (target, canary) = match link {
                "groups" => (external.clone(), external.join("east/group.id")),
                "groups/east" => (external.clone(), external.join("group.id")),
                _ => (external.join("group.id"), external.join("group.id")),
            };
            fs::write(&canary, b"other group").unwrap();
            if linked.is_dir() {
                fs::remove_dir_all(&linked).unwrap();
            } else {
                fs::remove_file(&linked).unwrap();
            }
            symlink(target, linked).unwrap();
            let result = install(&plan, &images, 2, &dest);
            assert_eq!(fs::read(canary).unwrap(), b"other group", "{link}");
            assert!(result.is_err() && !dest.exists(), "{link}: {result:?}");
        }
    }

    #[cfg(any(target_vendor = "apple", target_os = "linux", target_os = "android"))]
    #[test]
    fn install_resumes_only_its_own_staging_and_keeps_voter_subsets() {
        use flower_engine::storage::GroupStore;
        let tmp = tempfile::tempdir().unwrap();
        let data = tmp.path().join("data");
        let images = tmp.path().join("images");
        fs::create_dir(&images).unwrap();
        drop(GroupStore::create(images.join(GROUP_FILE)).unwrap());
        let plan = replacement();
        // Missing the second image simulates interruption after copying root.
        assert!(install(&plan, &images, 2, &data).is_err());
        assert!(!data.exists());
        let stage = tmp.path().join(".data.flower-restore");
        let marker = Installed::read(&stage).unwrap().unwrap();
        assert!(marker.check_installed(&stage).is_err());
        let directory = images.join("groups/east");
        fs::create_dir_all(&directory).unwrap();
        drop(GroupStore::create(directory.join(GROUP_FILE)).unwrap());
        let mut foreign = plan.clone();
        foreign.operation = "1".repeat(32);
        assert!(install(&foreign, &images, 2, &data).is_err());
        install(&plan, &images, 2, &data).unwrap();
        install(&plan, &images, 2, &data).unwrap();
        assert_eq!(
            fs::read_to_string(data.join("groups/east/group.id")).unwrap(),
            "east 000000000000002a\n"
        );
        assert!(data.join("groups/east/group.redb").is_file());
        assert!(!stage.exists());
        assert!(install(&foreign, &images, 2, &data).is_err());
        let second = tmp.path().join("other");
        install(&foreign, &images, 1, &second).unwrap();
        assert!(!second.join("groups/east").exists());
        let other = Installed::read(&second).unwrap().unwrap();
        assert_ne!(
            other.peer_token(Some("secret")).unwrap(),
            marker.peer_token(Some("secret")).unwrap()
        );
        assert!(
            other
                .check_listener(2, "127.0.0.1:19001".parse().unwrap())
                .is_err()
        );
    }
}
