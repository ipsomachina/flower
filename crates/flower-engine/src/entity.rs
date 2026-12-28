//! Per-record validators. Only the proposer draws entropy. Every applier assigns
//! the final commit revision and stores the same key and record envelope.
use flower_sdk::{EntityVersion, Failure, fail};
use ring::hmac;

use crate::error::{Error, Result};
use crate::storage::keys::{Reader, encode_record_key_with_tail, push_sized, push_u32};
use crate::storage::{WriteTxn, meta};

/// Internal apply signal. A submitting node must reauthorize before returning a guarded receipt.
pub const REPLAY_REQUIRED: &str = "entity_replay_required";

/// Earlier conditional receipts bound a request but could bind their target in
/// a nested call, whose admission cannot be reconstructed on replay. Keep the
/// public command fingerprint intact and distinguish the stricter proof here.
pub(crate) fn outer_request_proof(request: [u8; 32]) -> [u8; 32] {
    use sha2::{Digest, Sha256};
    Sha256::new()
        .chain_update(b"flower/entity/outer-request/v1\0")
        .chain_update(request)
        .finalize()
        .into()
}

/// A masked replay needs evidence that the mutation never observed those
/// fields on its target. Earlier receipts hashed the binding-time mask alone.
/// Use a distinct domain so those receipts require full access on replay.
pub(crate) fn redaction_proof(hidden: &[String]) -> Option<[u8; 32]> {
    use sha2::{Digest, Sha256};
    if hidden.is_empty() {
        return None;
    }
    let mut digest = Sha256::new().chain_update(b"flower/entity/hidden-fields/v2\0");
    for name in hidden {
        digest.update((name.len() as u64).to_be_bytes());
        digest.update(name.as_bytes());
    }
    Some(digest.finalize().into())
}

/// An activated database's opaque, keyed validator. Neither the MAC nor a
/// failed comparison grants access to the underlying row.
pub(crate) fn validator(secret: &[u8], address: Vec<u8>, revision: u64) -> Result<EntityVersion> {
    let mac = hmac::sign(&mac_key(secret)?, &binding(address, revision));
    Ok(EntityVersion(crate::hex::encode_prefixed(
        "e1.",
        mac.as_ref(),
    )))
}

fn mac_key(secret: &[u8]) -> Result<hmac::Key> {
    if secret.len() != 32 {
        return Err(Error::corrupt("invalid entity version key"));
    }
    Ok(hmac::Key::new(hmac::HMAC_SHA256, secret))
}

const DOMAIN: &[u8] = b"flower/entity/v1\0";

pub(crate) fn record_address(db: &[u8], collection: u32, key: &[u8]) -> Result<Vec<u8>> {
    encode_record_key_with_tail(db, collection, key, DOMAIN.len() + size_of::<u64>())
}

fn binding(mut address: Vec<u8>, revision: u64) -> Vec<u8> {
    address.extend_from_slice(DOMAIN);
    address.extend_from_slice(&revision.to_be_bytes());
    address
}

/// The target determined by executing the application and its expected MAC.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Guard {
    pub(crate) collection: u32,
    pub(crate) key: Vec<u8>,
    mac: [u8; 32],
}

impl Guard {
    pub(crate) fn new(collection: u32, key: Vec<u8>, version: &EntityVersion) -> Option<Self> {
        let version = version.0.strip_prefix("e1.")?;
        Some(Self {
            collection,
            key,
            mac: crate::hex::decode_array(version)?,
        })
    }

    pub(crate) fn matches(&self, write: &WriteTxn, db: &[u8]) -> Result<bool> {
        let Some(secret) = write.meta(db, meta::ENTITY_SECRET)? else {
            return Ok(false);
        };
        let address = record_address(db, self.collection, &self.key)?;
        let Some(revision) = write.record_stamp(&address)? else {
            return Ok(false);
        };
        Ok(hmac::verify(&mac_key(&secret)?, &binding(address, revision), &self.mac).is_ok())
    }
}

/// A patch's optional new database key and the guard to validate on apply.
/// Default patches keep their original byte encoding.
#[derive(Default, Clone, PartialEq, Eq)]
pub struct EntityPatch {
    pub(crate) stamped: bool,
    pub(crate) activate: Option<Box<[u8; 32]>>,
    pub(crate) guard: Option<Box<Guard>>,
}

impl std::fmt::Debug for EntityPatch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EntityPatch")
            .field("activates", &self.activate.is_some())
            .field("guarded", &self.guard.is_some())
            .finish()
    }
}

impl EntityPatch {
    pub(crate) fn prepare(active: bool, guard: Option<Guard>) -> Self {
        Self {
            stamped: true,
            activate: (!active).then(|| Box::new(rand::random())),
            guard: guard.map(Box::new),
        }
    }

    /// The new tag positively identifies writes made by a version-aware
    /// proposer. Even an in-flight one after a restore gets a fresh stamp.
    /// Old untagged journals still check activation, including timer plans.
    pub(crate) fn enable(&self, write: &WriteTxn, db: &[u8]) -> Result<bool> {
        if self.stamped && self.activate.is_none() {
            return Ok(true);
        }
        if write.meta(db, meta::ENTITY_SECRET)?.is_some() {
            return Ok(true);
        }
        if let Some(key) = &self.activate {
            activate(write, db, key.as_slice())?;
            return Ok(true);
        }
        Ok(false)
    }

    pub(crate) fn encode(&self, out: &mut Vec<u8>) -> Result<()> {
        let flags = u8::from(self.activate.is_some()) | (u8::from(self.guard.is_some()) << 1);
        if flags == 0 {
            return Ok(());
        }
        out.push(flags);
        if let Some(secret) = &self.activate {
            out.extend_from_slice(secret.as_slice());
        }
        if let Some(guard) = &self.guard {
            push_u32(out, guard.collection);
            push_sized(out, &guard.key)?;
            out.extend_from_slice(&guard.mac);
        }
        Ok(())
    }

    pub(crate) fn decode(reader: &mut Reader<'_>, stamped: bool) -> Result<Self> {
        if reader.remaining() == 0 {
            return Ok(Self {
                stamped,
                ..Self::default()
            });
        }
        let flags = reader.byte()?;
        if !(1..=3).contains(&flags) {
            return Err(Error::corrupt("invalid entity patch flags"));
        }
        let activate = if flags & 1 != 0 {
            Some(Box::new(reader.bytes(32)?.try_into().expect("32 bytes")))
        } else {
            None
        };
        let guard = if flags & 2 != 0 {
            Some(Box::new(Guard {
                collection: reader.u32()?,
                key: reader.sized()?,
                mac: reader.bytes(32)?.try_into().expect("32 bytes"),
            }))
        } else {
            None
        };
        Ok(Self {
            stamped,
            activate,
            guard,
        })
    }
}

/// PITR replays the old history before the restore boundary. At that boundary
/// suspend the old key, then rotate it deterministically when the new leader's
/// fresh, replicated history incarnation is established. Moves keep this key.
pub(crate) const RESTORING_KEY: &[u8] = b"entity_version_key_before_restore";

// A restored snapshot can predate the first version-aware write. In that case
// the new history may be named before the first secret arrives, or vice versa.
// Retain the old metadata name. Its value is an eight-byte incarnation, plus
// the independent 32-byte salt in histories established by current proposers.
const RESTORED_HISTORY: &[u8] = b"entity_version_activation_incarnation";

fn install_rotated(write: &WriteTxn, db: &[u8], secret: &[u8], history: &[u8]) -> Result<()> {
    let mut mac = hmac::Context::with_key(&mac_key(secret)?);
    mac.update(b"flower/entity/restore/v1\0");
    mac.update(history);
    write.set_meta(db, meta::ENTITY_SECRET, mac.sign().as_ref())
}

pub(crate) fn activate(write: &WriteTxn, db: &[u8], candidate: &[u8]) -> Result<()> {
    if let Some(pending) = write.meta(db, RESTORING_KEY)? {
        if pending.is_empty() {
            write.set_meta(db, RESTORING_KEY, candidate)?;
        }
    } else if let Some(history) = write.meta(db, RESTORED_HISTORY)? {
        install_rotated(write, db, candidate, &history)?;
        write.delete_meta(db, RESTORED_HISTORY)?;
    } else {
        write.set_meta(db, meta::ENTITY_SECRET, candidate)?;
    }
    Ok(())
}

pub(crate) fn end_history(write: &WriteTxn, db: &[u8]) -> Result<()> {
    if let Some(old) = write.meta(db, meta::ENTITY_SECRET)? {
        write.set_meta(db, RESTORING_KEY, &old)?;
        write.delete_meta(db, meta::ENTITY_SECRET)?;
    } else if write.meta(db, RESTORING_KEY)?.is_none() {
        write.set_meta(db, RESTORING_KEY, &[])?;
    }
    write.delete_meta(db, RESTORED_HISTORY)?;
    Ok(())
}

pub(crate) fn resume_history(write: &WriteTxn, db: &[u8], incarnation: u64) -> Result<()> {
    if let Some(old) = write.meta(db, RESTORING_KEY)? {
        // Old journals used the eight-byte incarnation. New histories include
        // a separate replicated salt, even when two restores reuse that number.
        let mut history = incarnation.to_be_bytes().to_vec();
        if let Some(salt) = write.meta(
            crate::replication::CLUSTER_DB,
            crate::replication::HISTORY_SALT,
        )? {
            if salt.len() != 32 {
                return Err(Error::corrupt("invalid entity history salt"));
            }
            history.extend_from_slice(&salt);
        }
        if old.is_empty() {
            write.set_meta(db, RESTORED_HISTORY, &history)?;
        } else {
            install_rotated(write, db, &old, &history)?;
        }
        write.delete_meta(db, RESTORING_KEY)?;
    }
    Ok(())
}

/// Only the authoritative compare and receipt admission can report these
/// outcomes. A guest rejection using their spelling remains a business error.
pub(crate) fn guest_failure(protected: bool, failure: Failure) -> Failure {
    if protected
        && matches!(
            failure.code.as_str(),
            "stale_entity" | "identity_conflict" | REPLAY_REQUIRED
        )
    {
        fail("application_error", "the application rejected the edit")
    } else {
        failure
    }
}

pub(crate) fn conflict() -> Failure {
    fail("stale_entity", "the edited entity has changed")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compact_storage_preserves_the_public_validator() {
        let secret: Vec<u8> = (0..32).collect();
        let address = record_address(b"tenant\0one", 5, b"-0").unwrap();
        assert_eq!(
            validator(&secret, address, (1 << 61) + 3).unwrap().0,
            "e1.500ce982f357be032932f2cbed3b5564209ac9c2c4e289a7ff77d591becf375a"
        );
    }
}
