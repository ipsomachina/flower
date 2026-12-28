//! Store-visible exclusion between distributed writes and key retirement.
//! A writer opens its intent before checking the retirement fence. A retiree
//! closes the version before listing intents, then checks the archived data.
//! Thus every write that passed its fence is either still pinned or visible
//! in the subsequent archive inventory, even across separate keystore copies.

use futures::{StreamExt, TryStreamExt};
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutMode};

use crate::BackupError;
use crate::object::new_id;
use crate::transfer::store_error;

const PREFIX: &str = "flower-recovery-key-use/v1";
const PENDING: &str = "flower-recovery-key-use/v1/pending";

fn fence(version: u32) -> Path {
    Path::from(format!("{PREFIX}/closed/{version}"))
}

pub(crate) struct KeyUse<'a> {
    objects: &'a dyn ObjectStore,
    intent: Path,
    version: u32,
}

impl<'a> KeyUse<'a> {
    pub(crate) async fn begin(
        objects: &'a dyn ObjectStore,
        version: u32,
    ) -> Result<Self, BackupError> {
        let intent = Path::from(format!("{PENDING}/{version}/{}", new_id()));
        objects
            .put_opts(&intent, Vec::new().into(), PutMode::Create.into())
            .await
            .map_err(store_error)?;
        let pin = Self {
            objects,
            intent,
            version,
        };
        let refusal = match objects.head(&fence(version)).await {
            Err(object_store::Error::NotFound { .. }) => return Ok(pin),
            Ok(_) => BackupError::Refused(format!(
                "key version {version} is closed for new publications; refresh the group keystore"
            )),
            Err(error) => store_error(error),
        };
        // No ciphertext request was issued.
        pin.release().await;
        Err(refusal)
    }

    /// One writer may supersede a historical manifest at a time. Each contender
    /// registers a unique intent before checking the shared directory. Two
    /// overlapping writers cannot both observe only themselves. Cancellation
    /// leaves an intent removable by the normal quiescent reclamation.
    pub(crate) async fn reserve_manifest(
        objects: &'a dyn ObjectStore,
        version: u32,
        manifest: &str,
    ) -> Result<Self, BackupError> {
        let digest = flower_crypto::hash::sha256(manifest.as_bytes());
        let identity = flower_engine::hex::encode(&digest[..16]);
        let dir = Path::from(format!("{PENDING}/{version}/reseal/{identity}"));
        let intent = dir.clone().join(new_id());
        objects
            .put_opts(&intent, Vec::new().into(), PutMode::Create.into())
            .await
            .map_err(store_error)?;
        let pin = Self {
            objects,
            version,
            intent,
        };
        let contenders = objects
            .list(Some(&dir))
            .take(2)
            .try_collect::<Vec<_>>()
            .await;
        let error = match contenders {
            Ok(found) if matches!(found.as_slice(), [item] if item.location == pin.intent && item.size == 0) =>
            {
                return Ok(pin);
            }
            Ok(_) => BackupError::Refused(format!(
                "reseal in progress for {manifest}; retry or reclaim abandoned key uses for version {version} after all writers stop"
            )),
            Err(error) => store_error(error),
        };
        pin.release().await;
        Err(error)
    }

    /// Release only after confirmed completion. A cancelled operation or an
    /// unknown store outcome leaves its small intent for explicit quiescent reclamation.
    pub(crate) async fn release(self) {
        if let Err(error) = self.objects.delete(&self.intent).await
            && !matches!(error, object_store::Error::NotFound { .. })
        {
            tracing::warn!(intent = %self.intent, %error, "retaining key after write-intent cleanup failed");
        }
    }

    pub(crate) async fn finish_create<T>(self, result: &object_store::Result<T>, target: &Path) {
        if matches!(
            result,
            Ok(_)
                | Err(object_store::Error::AlreadyExists { .. }
                    | object_store::Error::Precondition { .. })
        ) || self.objects.head(target).await.is_ok()
        {
            // A present create-only target also settles an ambiguous reply.
            // A delayed conditional creation cannot overwrite that winner.
            self.release().await;
        }
    }
}

/// One logical backup, archive range or reseal pass. Every object is sealed
/// under the same retained version. Idle passes issue no store requests.
pub(crate) struct Publication<'a> {
    objects: &'a dyn ObjectStore,
    key: &'a crate::object::BackupKey,
    pin: Option<KeyUse<'a>>,
}

impl<'a> Publication<'a> {
    pub(crate) fn new(objects: &'a dyn ObjectStore, key: &'a crate::object::BackupKey) -> Self {
        Self {
            objects,
            key,
            pin: None,
        }
    }

    pub(crate) async fn version(&mut self) -> Result<u32, BackupError> {
        if let Some(pin) = &self.pin {
            return Ok(pin.version);
        }
        let version = self.key.ensure_current().map_err(BackupError::Crypto)?;
        self.pin = Some(KeyUse::begin(self.objects, version).await?);
        Ok(version)
    }

    pub(crate) async fn finish(self) {
        if let Some(pin) = self.pin {
            pin.release().await
        }
    }
}

pub(crate) async fn has_pending(objects: &dyn ObjectStore) -> Result<bool, BackupError> {
    Ok(objects
        .list(Some(&Path::from(PENDING)))
        .try_next()
        .await
        .map_err(store_error)?
        .is_some())
}

/// A version with an open intent must survive this retirement pass.
pub(crate) async fn close_version(
    objects: &dyn ObjectStore,
    version: u32,
) -> Result<bool, BackupError> {
    close(objects, version).await?;
    let dir = Path::from(format!("{PENDING}/{version}"));
    let pending = objects
        .list(Some(&dir))
        .try_next()
        .await
        .map_err(store_error)?
        .is_some();
    Ok(pending)
}

async fn close(objects: &dyn ObjectStore, version: u32) -> Result<(), BackupError> {
    match objects
        .put_opts(&fence(version), Vec::new().into(), PutMode::Create.into())
        .await
    {
        Ok(_)
        | Err(
            object_store::Error::AlreadyExists { .. } | object_store::Error::Precondition { .. },
        ) => {}
        Err(error) => return Err(store_error(error)),
    }
    Ok(())
}

fn valid_intent(suffix: &str) -> bool {
    use crate::recovery_store::opaque_id;
    if let Some(reseal) = suffix.strip_prefix("reseal/") {
        return reseal
            .split_once('/')
            .is_some_and(|(manifest, writer)| opaque_id(manifest) && opaque_id(writer));
    }
    opaque_id(suffix)
}

/// Only call after every writer and outstanding store request has stopped.
pub(crate) async fn reclaim(objects: &dyn ObjectStore, version: u32) -> Result<usize, BackupError> {
    close(objects, version).await?;
    let dir = Path::from(format!("{PENDING}/{version}"));
    let prefix = format!("{dir}/");
    let mut reclaimed = 0;
    // Validate the entire scope before deleting anything. Recheck each item
    // as the second pass streams the deletion list.
    for deleting in [false, true] {
        let mut listing = objects.list(Some(&dir));
        while let Some(item) = listing.try_next().await.map_err(store_error)? {
            if item.size != 0
                || !item
                    .location
                    .as_ref()
                    .strip_prefix(&prefix)
                    .is_some_and(valid_intent)
            {
                return Err(BackupError::Format(format!(
                    "unexpected key-use marker {}",
                    item.location
                )));
            }
            if deleting {
                match objects.delete(&item.location).await {
                    Ok(()) => reclaimed += 1,
                    Err(object_store::Error::NotFound { .. }) => {}
                    Err(error) => return Err(store_error(error)),
                }
            }
        }
    }
    Ok(reclaimed)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn reclaimed_manifest_intent_has_a_distinct_successor_identity() {
        let objects = crate::Driver::memory_store();
        let old = KeyUse::reserve_manifest(objects.as_ref(), 1, "manifest")
            .await
            .unwrap();
        let old_path = old.intent.clone();
        drop(old);
        assert!(
            KeyUse::reserve_manifest(objects.as_ref(), 1, "manifest")
                .await
                .is_err()
        );
        assert_eq!(reclaim(objects.as_ref(), 1).await.unwrap(), 1);
        let new = KeyUse::reserve_manifest(objects.as_ref(), 1, "manifest")
            .await
            .unwrap();
        assert_ne!(old_path, new.intent);
        let _ = objects.delete(&old_path).await;
        assert!(
            KeyUse::reserve_manifest(objects.as_ref(), 1, "manifest")
                .await
                .is_err()
        );
        new.release().await;
        assert_eq!(reclaim(objects.as_ref(), 1).await.unwrap(), 0);
    }
}
