//! Record when current ownership and native receipt namespaces suffice to
//! identify an ordinary keyed transaction across a change of placement.
//! Possible overlap requires reconstructing the cut before extending coverage.
use std::collections::BTreeSet;
use std::path::Path;

use flower_engine::catalog::Catalog;
use flower_engine::storage::{GroupStore, SnapshotTable, keys};
use flower_engine::txn::{CoordinatorRecord, Participant, PlacedDb, RESTORED_RECEIPTS, TXN_DB};

use super::{Result, err};

pub(super) type Displaced = BTreeSet<String>;

fn identity(db: &str) -> String {
    flower_engine::hex::encode(&flower_crypto::hash::sha256(db.as_bytes()))
}

fn first(receipt: &CoordinatorRecord) -> Option<(&Participant, &PlacedDb)> {
    let coordinator = receipt.participants.first()?;
    let db = coordinator.dbs.iter().find(|db| db.steps.contains(&0))?;
    Some((coordinator, db))
}

fn owner_matches(catalog: &Catalog, coordinator: &Participant, db: &PlacedDb) -> bool {
    let owner = catalog.partitions.get(&db.db).map_or("root", |p| &p.owner);
    let uid = if owner == "root" {
        Some(0)
    } else {
        catalog.groups.get(owner).map(|g| g.uid)
    };
    owner == coordinator.group && uid == Some(coordinator.uid)
}

pub(super) fn requires_replay(
    record: &CoordinatorRecord,
    catalog: &Catalog,
    displaced: Option<&Displaced>,
) -> bool {
    if record.key.is_none() {
        return false;
    }
    let Some((coordinator, db)) = first(record) else {
        return true;
    };
    !owner_matches(catalog, coordinator, db)
        || displaced.is_none_or(|names| !names.is_empty() && names.contains(&identity(&db.db)))
}

/// Two bounded Bloom filters record which first-database caller keys may have
/// a native business receipt or a coordinator response. A positive match
/// requires a full offline replay. A negative match rules out this ambiguity.
#[derive(Clone, Debug, Default, serde::Serialize, serde::Deserialize)]
pub(super) struct Forms {
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(super) ownership_checked: bool,
    local: Filter,
    distributed: Filter,
}

#[derive(Clone, Debug, Default, serde::Serialize, serde::Deserialize)]
#[serde(try_from = "String", into = "String")]
struct Filter(Vec<u8>);

const FILTER_BYTES: usize = (u16::MAX as usize + 1) / 8;

impl From<Filter> for String {
    fn from(value: Filter) -> Self {
        flower_engine::hex::encode(&value.0)
    }
}

impl TryFrom<String> for Filter {
    type Error = String;

    fn try_from(value: String) -> Result<Self> {
        if !value.is_empty() && value.len() != 2 * FILTER_BYTES {
            return Err("invalid receipt filter length".into());
        }
        Ok(Self(
            flower_engine::hex::decode(&value).ok_or("invalid receipt filter")?,
        ))
    }
}

impl Filter {
    fn observe(&mut self, other: &Self, db: &[u8], key: &[u8]) -> bool {
        let address = flower_cluster::txn::restored_receipt_key(db, key);
        let digest = &address[RESTORED_RECEIPTS.len()..];
        if self.0.is_empty() {
            self.0.resize(FILTER_BYTES, 0);
        }
        let mut possible = !other.0.is_empty();
        for &pair in digest[..8].as_chunks::<2>().0 {
            let bit = usize::from(u16::from_be_bytes(pair));
            let mask = 1 << (bit % 8);
            self.0[bit / 8] |= mask;
            possible &= other.0.get(bit / 8).is_some_and(|byte| byte & mask != 0);
        }
        possible
    }
}

impl Forms {
    fn local_key(&mut self, db: &[u8], identity: &[u8]) -> bool {
        identity
            .strip_prefix(flower_engine::retry::UNSCOPED_PREFIX)
            .is_some_and(|key| self.local.observe(&self.distributed, db, key))
    }

    fn coordinator(&mut self, r: &CoordinatorRecord) -> Result<bool> {
        let Some(key) = &r.key else {
            return Ok(false);
        };
        let (_, db) = first(r).ok_or("coordinator record lacks its first database")?;
        let key = flower_engine::hex::decode(key).ok_or("invalid coordinator caller key")?;
        Ok(self
            .distributed
            .observe(&self.local, db.db.as_bytes(), &key))
    }

    fn patch(&mut self, db: &[u8], patch: &flower_engine::patch::Patch) -> bool {
        patch
            .receipts
            .iter()
            .any(|(identity, _)| self.local_key(db, identity))
    }

    fn multi(&mut self, bytes: &[u8]) -> Result<bool> {
        let patches = flower_engine::patch::decode_multi_patch(bytes).map_err(err)?;
        Ok(patches.iter().any(|p| self.patch(&p.db, p)))
    }

    pub(super) fn observe(&mut self, write: &flower_cluster::types::ClusterWrite) -> Result<bool> {
        use flower_cluster::types::ClusterWrite;
        use flower_engine::{batch::BatchItem, patch::decode_patch, txn::TxnCommand};
        match write {
            ClusterWrite::Patch { db, patch, .. } => {
                Ok(self.patch(db, &decode_patch(patch).map_err(err)?))
            }
            ClusterWrite::MultiPatch { patches, .. } => self.multi(patches),
            ClusterWrite::Batch { items, .. } => {
                for item in items {
                    let collision = match item {
                        BatchItem::Patch { db, patch } => {
                            self.patch(db, &decode_patch(patch).map_err(err)?)
                        }
                        BatchItem::MultiPatch { patches } => self.multi(patches)?,
                        BatchItem::Txn {
                            command: TxnCommand::Begin { record },
                        } => self.coordinator(record)?,
                        _ => false,
                    };
                    if collision {
                        return Ok(true);
                    }
                }
                Ok(false)
            }
            _ => Ok(false),
        }
    }

    pub(super) fn from_images(
        images: &Path,
        layout: &flower_backup::deployment::Replacement,
    ) -> Result<(Self, Option<Displaced>)> {
        use flower_cluster::statemachine::StateMachine;
        let mut displaced = Some(Displaced::new());
        let mut forms = Self {
            ownership_checked: true,
            ..Default::default()
        };
        for g in &layout.groups {
            let file = if g.group.is_root() {
                images.join("group.redb")
            } else {
                images
                    .join("groups")
                    .join(g.group.name.as_ref())
                    .join("group.redb")
            };
            let store = GroupStore::open(file).map_err(err)?;
            let read = store.begin_read().map_err(err)?;
            for db in
                StateMachine::replicated_databases_in(&read).map_err(|failure| failure.message)?
            {
                let mut after = None;
                loop {
                    let (rows, done) =
                        read.receipts_page(&db, after.as_deref(), 32).map_err(err)?;
                    for (id, _) in &rows {
                        forms.local_key(&db, id);
                    }
                    if done {
                        break;
                    }
                    after = Some(rows.last().ok_or("empty receipt page")?.0.clone());
                }
            }
            if g.group.is_root() {
                let catalog = Catalog::read(&read).map_err(err)?;
                let prefix = keys::encode_db(TXN_DB).map_err(err)?;
                let mut after = None;
                loop {
                    let rows = read
                        .scan_db_raw_page(SnapshotTable::Meta, TXN_DB, after.as_deref(), 8)
                        .map_err(err)?;
                    let Some((last, _)) = rows.last() else {
                        break;
                    };
                    after = Some(last.clone());
                    for (k, v) in rows {
                        if keys::decode_record_suffix(&k, prefix.len())
                            .map_err(err)?
                            .starts_with(RESTORED_RECEIPTS)
                        {
                            let receipt: CoordinatorRecord =
                                serde_json::from_slice(&v).map_err(err)?;
                            let (coordinator, db) = first(&receipt)
                                .ok_or("restore receipt lacks its first database")?;
                            forms.coordinator(&receipt)?;
                            if let Some(names) = &mut displaced
                                && !owner_matches(&catalog, coordinator, db)
                            {
                                names.insert(identity(&db.db));
                                if names.len() > 256 {
                                    displaced = None;
                                }
                            }
                        }
                    }
                }
            }
        }
        Ok((forms, displaced))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use flower_engine::retry::unscoped_identity_key;

    #[test]
    fn native_and_coordinator_keys_overlap_in_either_order_after_serialization() {
        let db = b"first";
        let key = b"k";
        let native = unscoped_identity_key(key);
        for local_first in [true, false] {
            let mut forms = Forms::default();
            if local_first {
                assert!(!forms.local_key(db, &native));
            } else {
                assert!(!forms.distributed.observe(&forms.local, db, key));
            }
            let mut restored: Forms =
                serde_json::from_slice(&serde_json::to_vec(&forms).unwrap()).unwrap();
            assert!(!restored.local_key(db, b"session-key"));
            if local_first {
                assert!(!restored.distributed.observe(&restored.local, b"other", key));
                assert!(restored.distributed.observe(&restored.local, db, key));
            } else {
                assert!(!restored.local_key(b"other", &native));
                assert!(restored.local_key(db, &native));
            }
        }
        assert!(serde_json::from_str::<Forms>(r#"{"local":"01","distributed":""}"#).is_err());
    }
}
