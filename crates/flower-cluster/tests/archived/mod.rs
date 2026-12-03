//! Exercise the same per-group capture, archive and offline finalization
//! used by the operator CLI at protocol boundaries controlled by these tests.

use crate::counters::{Counters, key, manifest};
use flower_backup::deployment::{self, GroupLayout, Replacement};
use flower_backup::driver::capture::{RecoveryBase, RecoveryRange, RecoverySegment};
use flower_backup::{Driver, RuntimeBuilder};
use flower_cluster::{node::Node, statemachine::RuntimeFactory};
use flower_engine::{
    engine::{CallOptions, Engine},
    storage::GroupStore,
};
use flower_sdk::Value;
use std::{
    path::{Path, PathBuf},
    sync::Arc,
};

fn runtimes() -> RuntimeBuilder {
    Arc::new(|db, m, w, v| Counters.build(db, m, w, v))
}

pub struct Archived {
    store: PathBuf,
    key: PathBuf,
    pub base: RecoveryBase,
    pub segments: Vec<RecoverySegment>,
}

impl Archived {
    pub async fn take(dir: &Path, node: &Node) -> Self {
        node.ensure_leader().await.unwrap();
        node.establish_incarnation().await.unwrap();
        let store = dir.join(format!("objects-{}", node.group().name));
        std::fs::create_dir(&store).unwrap();
        let key = dir.join(format!("keys-{}", node.group().name));
        let driver = Driver::new(
            Driver::local_store(&store).unwrap(),
            &key,
            [8; 32],
            node.engine().clone(),
            node.logs().clone(),
            runtimes(),
        )
        .unwrap();
        let base = driver.capture_recovery_base(node.group()).await.unwrap();
        Self {
            store,
            key,
            base,
            segments: vec![],
        }
    }
    pub async fn archive(&mut self, node: &Node) -> u64 {
        node.ensure_leader().await.unwrap();
        let driver = Driver::new(
            Driver::local_store(&self.store).unwrap(),
            &self.key,
            [8; 32],
            node.engine().clone(),
            node.logs().clone(),
            runtimes(),
        )
        .unwrap();
        let observed = driver.recovery_probe(node.group()).await.unwrap();
        let after = self
            .segments
            .last()
            .map_or(self.base.probe.index, |s| s.last);
        let range = RecoveryRange {
            group: self.base.probe.group.clone(),
            incarnation: self.base.probe.incarnation,
            after,
            through: observed.index,
        };
        self.segments.extend(
            driver
                .capture_recovery_range(node.group(), &range)
                .await
                .unwrap(),
        );
        observed.index
    }
    fn path(&self, dir: &Path) -> PathBuf {
        if self.base.probe.group.is_root() {
            dir.into()
        } else {
            dir.join("groups").join(self.base.probe.group.name.as_ref())
        }
    }
    pub async fn restore_all(dir: &Path, groups: &[(&Archived, u64)]) {
        let mut layout = vec![];
        let mut peers = std::collections::BTreeMap::new();
        for (group, index) in groups {
            let at = group.path(dir);
            std::fs::create_dir_all(&at).unwrap();
            let driver = Driver::offline(
                Driver::local_store(&group.store).unwrap(),
                &group.key,
                [8; 32],
                runtimes(),
            )
            .unwrap();
            let needed: Vec<_> = group
                .segments
                .iter()
                .take_while(|r| r.first <= *index)
                .cloned()
                .collect();
            driver
                .restore_recovery_group(&at.join("group.redb"), &group.base, &needed, *index)
                .await
                .unwrap();
            let p = &group.base.probe;
            for id in &p.voters {
                peers.insert(*id, format!("127.0.0.1:{}", 18000 + id));
            }
            layout.push(GroupLayout {
                group: p.group.clone(),
                voters: p.voters.iter().copied().collect(),
            });
        }
        let replacement = Replacement {
            operation: "a".repeat(32),
            plan_digest: "b".repeat(64),
            peers,
            groups: layout,
        };
        deployment::finalize(&replacement, dir).unwrap();
    }
    pub fn stored(&self, dir: &Path) -> GroupStore {
        GroupStore::open(self.path(dir).join("group.redb")).unwrap()
    }
    pub fn engine(&self, dir: &Path, db: &[u8]) -> Engine {
        let mut engine = Engine::new(self.stored(dir));
        engine
            .reload_module(
                db,
                "app",
                Counters.build(db, "app", b"wasm", &manifest()).unwrap(),
            )
            .unwrap();
        engine
    }
    pub fn count(engine: &Engine, db: &[u8]) -> Value {
        engine
            .invoke_query(db, "app", "read", &key("k"), &CallOptions::default())
            .unwrap()
    }
}
