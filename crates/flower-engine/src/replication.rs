//! Group metadata shared by servers and devices.

use crate::{
    batch::Applied,
    error::Result,
    storage::{ReadTxn, WriteTxn, meta},
};

/// Group coordination database, including the replicated database registry.
pub const CLUSTER_DB: &[u8] = b"$cluster";
/// Entropy of the first salted history proposal, retained in the group snapshot.
pub const HISTORY_SALT: &[u8] = b"entity_history_salt";
/// Meta-name prefix registering a replicated database.
pub const GROUP_DB_PREFIX: &[u8] = b"group_db\0";
/// Largest applied proposal stamp, used for receipt expiry.
pub const GROUP_EXPIRY_CLOCK: &[u8] = b"group_expiry_clock";

/// Apply a proposal stamp in the same transaction as the entry. Receipt
/// expiry must see the same monotonic clock on every replica.
pub fn advance_expiry_clock(write: &WriteTxn, proposed_ms: u64) -> Result<u64> {
    let clock = write
        .meta_u64(CLUSTER_DB, GROUP_EXPIRY_CLOCK)?
        .max(proposed_ms);
    write.set_meta_u64(CLUSTER_DB, GROUP_EXPIRY_CLOCK, clock)?;
    Ok(clock)
}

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
    [GROUP_DB_PREFIX, db].concat()
}

/// Databases registered as replicated, in registry order.
pub fn registered(read: &ReadTxn) -> Result<Vec<Vec<u8>>> {
    Ok(registry_dbs(
        read.scan_meta_prefix(CLUSTER_DB, GROUP_DB_PREFIX)?,
    ))
}

/// Databases registered inside an open write transaction.
pub fn registered_in(write: &WriteTxn) -> Result<Vec<Vec<u8>>> {
    Ok(registry_dbs(
        write.scan_meta_prefix(CLUSTER_DB, GROUP_DB_PREFIX)?,
    ))
}

fn registry_dbs(rows: Vec<(Vec<u8>, Vec<u8>)>) -> Vec<Vec<u8>> {
    rows.into_iter()
        .map(|(mut name, _)| {
            name.drain(..GROUP_DB_PREFIX.len());
            name
        })
        .collect()
}

/// Register a database and label it with the group's current history.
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
        for db in registered_in(write)? {
            crate::placement::label(write, &db, applied)?;
        }
    }
    Ok(applied)
}

pub fn register_applied(write: &WriteTxn, item: &Applied) -> Result<()> {
    visit_registered(item, |db| register(write, db))
}

/// Visit exactly the databases a batch item registers. Devices can check
/// local names and coalesce repeated registrations within a patch group.
pub fn visit_registered<E>(
    item: &Applied,
    mut visit: impl FnMut(&[u8]) -> std::result::Result<(), E>,
) -> std::result::Result<(), E> {
    match item {
        Applied::Patch { checked, .. } => visit(&checked.patch.db),
        Applied::Multi { outcome, .. } => {
            for (db, _) in &outcome.revisions {
                visit(db)?;
            }
            Ok(())
        }
        Applied::Retention { db, .. }
        | Applied::Placement { db, .. }
        | Applied::Purge { db, .. }
        | Applied::Staging { db, .. } => visit(db),
        Applied::Catalog { .. } => visit(crate::catalog::CATALOG_DB),
        Applied::Txn { .. } => Ok(()),
    }
}
