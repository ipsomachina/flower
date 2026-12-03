//! Replicated database registry and history labels, shared by servers and devices.
use crate::{
    batch::Applied,
    error::Result,
    storage::{WriteTxn, meta},
};
pub const CLUSTER_DB: &[u8] = b"$cluster";
/// Entropy of the first salted history proposal, retained in the group snapshot.
pub const HISTORY_SALT: &[u8] = b"entity_history_salt";
pub const GROUP_DB_PREFIX: &[u8] = b"group_db\0";

/// The source salt at a backup cut. Ordinary Raft snapshots include the group
/// metadata itself. Standalone backup manifests carry this field beside its incarnation.
pub fn history_salt(read: &crate::storage::ReadTxn) -> Result<Option<[u8; 32]>> {
    read.meta(CLUSTER_DB, HISTORY_SALT)?
        .map(|salt| {
            salt.try_into()
                .map_err(|_| crate::error::Error::corrupt("invalid entity history salt"))
        })
        .transpose()
}

pub fn registry_name(db: &[u8]) -> Vec<u8> {
    let mut name = GROUP_DB_PREFIX.to_vec();
    name.extend_from_slice(db);
    name
}
pub fn register(write: &WriteTxn, db: &[u8]) -> Result<()> {
    write.set_meta(CLUSTER_DB, &registry_name(db), b"1")?;
    let incarnation = write.meta_u64(CLUSTER_DB, meta::HISTORY_INCARNATION)?;
    crate::placement::label(write, db, incarnation)
}
pub fn establish(write: &WriteTxn, incarnation: u64) -> Result<u64> {
    establish_history(write, incarnation, None)
}

/// First proposal wins, including its salt. Historical unsalted entries retain
/// their original effect on archived journals and restore images.
pub fn establish_history(
    write: &WriteTxn,
    incarnation: u64,
    salt: Option<&[u8; 32]>,
) -> Result<u64> {
    let mut applied = write.meta_u64(CLUSTER_DB, meta::HISTORY_INCARNATION)?;
    if applied == 0 && incarnation != 0 {
        applied = incarnation;
        if let Some(salt) = salt {
            write.set_meta(CLUSTER_DB, HISTORY_SALT, salt)?;
        } else {
            write.delete_meta(CLUSTER_DB, HISTORY_SALT)?;
        }
        write.set_meta_u64(CLUSTER_DB, meta::HISTORY_INCARNATION, applied)?;
        for (name, _) in write.scan_meta_prefix(CLUSTER_DB, GROUP_DB_PREFIX)? {
            crate::placement::label(write, &name[GROUP_DB_PREFIX.len()..], applied)?;
        }
    }
    Ok(applied)
}
pub fn register_applied(write: &WriteTxn, item: &Applied) -> Result<()> {
    match item {
        Applied::Patch { checked, .. } => register(write, &checked.patch.db),
        Applied::Multi { outcome, .. } => {
            for (db, _) in &outcome.revisions {
                register(write, db)?;
            }
            Ok(())
        }
        Applied::Retention { db, .. }
        | Applied::Placement { db, .. }
        | Applied::Purge { db, .. }
        | Applied::Staging { db, .. } => register(write, db),
        Applied::Catalog { .. } => register(write, crate::catalog::CATALOG_DB),
        Applied::Txn { .. } => Ok(()),
    }
}
