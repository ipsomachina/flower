//! Only the device's pending submissions need receipt tracking. Settle
//! each against the actual stored receipt in the same commit, before a
//! later retention step can collect it.

use super::{Engine, FlowerError, engine_err};
use crate::queue::receipt_identity;
use flower_engine::{
    batch::Applied,
    error::{Error, HostResult},
    intent::{IntentAcknowledgement, IntentStatus, split_alias},
    json::parse_value,
    patch::Patch,
    placement::{self, PlacementEffect},
    retention::request_fingerprint,
    retry::{HASH_LEN, Outcome, Receipt},
    storage::{ReadTxn, StagedWrite, meta},
};
use flower_sdk::fail;
use std::collections::HashMap;

#[derive(Default)]
pub(super) struct Pending {
    // Database -> receipt identity -> local submission.
    by_db: HashMap<Vec<u8>, HashMap<Vec<u8>, Submission>>,
}

struct Submission {
    identity: Vec<u8>,
    binding: Binding,
    acknowledgement: Option<IntentAcknowledgement>,
}

enum Binding {
    Standalone,
    Session([u8; HASH_LEN]),
    Guarded([u8; HASH_LEN]),
}

impl Pending {
    pub(super) fn load(engine: &Engine) -> Result<Self, FlowerError> {
        let read = engine.store().begin_read().map_err(engine_err)?;
        Self::load_in(engine, &read)
    }

    fn load_in(engine: &Engine, read: &ReadTxn) -> Result<Self, FlowerError> {
        let mut pending = Self::default();
        engine
            .visit_intents(|intent| {
                if !matches!(
                    intent.status,
                    IntentStatus::Submitted | IntentStatus::Acknowledged
                ) || intent.awaiting_authorization(read)?
                {
                    return Ok(());
                }
                let acknowledgement = intent.acknowledgement(read)?;
                let identity = intent.identity;
                let receipt = receipt_identity(&identity)?;
                let binding = if intent.expected_entity_version.is_some() {
                    Binding::Guarded(intent.fingerprint)
                } else if identity.starts_with(b"f2:") {
                    // An f2 session stores its owner separately. Recompute the
                    // call fingerprint because older queues used a local digest.
                    let (module, name) = split_alias(&intent.alias)
                        .ok_or_else(|| Error::corrupt("intent alias is not module/name"))?;
                    Binding::Session(
                        request_fingerprint(module, name, &intent.args, intent.expected_revision)
                            .map_err(|failure| Error::corrupt(failure.message))?,
                    )
                } else {
                    Binding::Standalone
                };
                pending.by_db.entry(intent.db).or_default().insert(
                    receipt,
                    Submission {
                        identity,
                        binding,
                        acknowledgement,
                    },
                );
                Ok(())
            })
            .map_err(engine_err)?;
        Ok(pending)
    }

    /// Publish the snapshot and the corresponding preview changes together.
    /// A crash between separate commits could leave an old overlay on disk.
    pub(super) fn install(engine: &Engine, staged: &StagedWrite) -> Result<(), FlowerError> {
        // A replacement may be the first pull after an upgrade. Reconcile
        // receipts left by the old client before the new image removes them.
        let old = engine.store().begin_read().map_err(engine_err)?;
        let pending = Self::load_in(engine, &old)?;
        let settle = |id: &[u8], next| Engine::settle_intent_in(staged, id, next);
        pending.reconcile_in(&old, settle).map_err(engine_err)?;
        pending
            .reconcile_in(&staged.read(), settle)
            .map_err(engine_err)
    }

    /// Reconcile any receipts left by an older client.
    pub(super) fn reconcile(&self, engine: &Engine) -> Result<(), FlowerError> {
        if self.by_db.is_empty() {
            return Ok(());
        }
        let read = engine.store().begin_read().map_err(engine_err)?;
        let mut staged = None;
        self.reconcile_in(&read, |id, next| {
            let write = match &staged {
                Some(write) => write,
                None => staged.insert(engine.store().begin_staged()?),
            };
            Engine::settle_intent_in(write, id, next)
        })
        .map_err(engine_err)?;
        if let Some(write) = staged {
            write.commit().map_err(engine_err)?;
        }
        Ok(())
    }

    fn reconcile_in(
        &self,
        read: &ReadTxn,
        mut settle: impl FnMut(&[u8], IntentStatus) -> HostResult<()>,
    ) -> HostResult<()> {
        for db in self.by_db.keys() {
            // A snapshot or a previous pull can end midway through an
            // import. Wait until the destination publishes the whole image.
            if placement::modules_ready(read, db)? {
                self.reconcile_db(read, db, &mut settle)?;
            }
        }
        Ok(())
    }

    fn reconcile_db(
        &self,
        read: &ReadTxn,
        db: &[u8],
        mut settle: impl FnMut(&[u8], IntentStatus) -> HostResult<()>,
    ) -> HostResult<()> {
        let Some(pending) = self.by_db.get(db) else {
            return Ok(());
        };
        for (receipt, submission) in pending {
            // Check coverage against the installed image. Its lineage and
            // revision can change during this pull, even after collection.
            let next = if let Some(ack) = submission.acknowledgement
                && ack.covered(read, db)?
            {
                Some(IntentStatus::Committed {
                    revision: ack.revision,
                })
            } else if let Some(bytes) = read.get_receipt(db, receipt)? {
                submission.outcome(&bytes, || read.meta_u64(db, meta::REVISION))?
            } else {
                None
            };
            if let Some(next) = next {
                settle(&submission.identity, next)?;
            }
        }
        Ok(())
    }

    pub(super) fn patch(
        &self,
        staged: &StagedWrite,
        patch: &Patch,
        revision: u64,
    ) -> HostResult<()> {
        let Some(pending) = self.by_db.get(&patch.db) else {
            return Ok(());
        };
        for (receipt, _) in &patch.receipts {
            if let Some(submission) = pending.get(receipt)
                && let Some(bytes) = staged.write().get_receipt(&patch.db, receipt)?
                && let Some(next) = submission.outcome(&bytes, || Ok(revision))?
            {
                Engine::settle_intent_in(staged, &submission.identity, next)?;
            }
        }
        Ok(())
    }

    pub(super) fn item(&self, staged: &StagedWrite, item: &Applied) -> HostResult<()> {
        match item {
            Applied::Patch { checked, outcome } => {
                self.patch(staged, &checked.patch, outcome.revision)?
            }
            Applied::Multi { checked, outcome } => {
                for (step, (_, revision)) in checked.patches.iter().zip(&outcome.revisions) {
                    self.patch(staged, &step.patch, *revision)?;
                }
            }
            Applied::Placement {
                db,
                effect: PlacementEffect::Activated,
                ..
            } => {
                self.reconcile_db(&staged.read(), db, |id, next| {
                    Engine::settle_intent_in(staged, id, next)
                })?;
            }
            _ => {}
        }
        Ok(())
    }
}

impl Submission {
    fn outcome(
        &self,
        bytes: &[u8],
        revision: impl FnOnce() -> flower_engine::error::Result<u64>,
    ) -> flower_engine::error::Result<Option<IntentStatus>> {
        let receipt = Receipt::decode(bytes)?;
        match &self.binding {
            Binding::Session(fp) if *fp != receipt.fingerprint => return Ok(None),
            // The engine remembers an arrival separately until the server
            // authorizes this exact guarded save. A refusal needs its own reply.
            Binding::Guarded(fp)
                if !receipt.matches_entity_request(fp)
                    || !matches!(receipt.result, Some(Outcome::Value(_))) =>
            {
                return Ok(None);
            }
            _ => {}
        }
        Ok(match receipt.result {
            None => None,
            Some(Outcome::Failure(data)) => {
                let mut failure = fail(data.code, data.message);
                failure.details = data.details.as_deref().map(parse_value).transpose()?;
                Some(IntentStatus::Failed { failure })
            }
            Some(Outcome::Value(_)) => Some(IntentStatus::Committed {
                revision: match receipt.committed {
                    Some(committed) => committed.revision,
                    None => revision()?,
                },
            }),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use flower_engine::{
        GroupStore,
        retention::{request_id, session_request_id},
        retry::{Committed, FailureData},
    };
    use flower_sdk::Value;
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::SeqCst},
    };

    #[test]
    fn an_ordinary_receipt_cannot_confirm_a_guarded_submission() {
        let submission = Submission {
            identity: request_id(9, 2, &[7; 32]).into_bytes(),
            binding: Binding::Guarded([42; HASH_LEN]),
            acknowledgement: None,
        };
        let receipt = Receipt {
            result: Some(Outcome::Value(b"null".to_vec())),
            fingerprint: [42; HASH_LEN],
            entity_target: None,
            floor: 2,
            expires_at: 0,
            committed: Some(Committed {
                revision: 5,
                position: 11,
            }),
        };
        let bytes = receipt.encode().unwrap();
        assert_eq!(submission.outcome(&bytes, || unreachable!()).unwrap(), None);
    }

    #[test]
    fn standalone_receipts_wait_for_an_authorized_success() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("device.redb");
        let store = GroupStore::create(&path).unwrap();
        let mut engine = Engine::new(store);
        let id = request_id(9, 2, &[7; 32]);
        let id = id.as_bytes();
        let key = receipt_identity(id).unwrap();
        engine
            .enqueue_intent(b"db", "app/put", &Value::Null, id, &[0; 32], None, 1)
            .unwrap();
        engine.mark_intent(id, IntentStatus::Submitted).unwrap();
        let reconcile = |engine: &Engine, result| {
            let receipt = Receipt {
                entity_target: None,
                result,
                fingerprint: [42; 32],
                floor: 2,
                expires_at: 0,
                committed: Some(Committed {
                    revision: 5,
                    position: 11,
                }),
            };
            let write = engine.store().begin_write().unwrap();
            write
                .put_receipt(b"db", &key, &receipt.encode().unwrap())
                .unwrap();
            write.commit().unwrap();
            Pending::load(engine).unwrap().reconcile(engine).unwrap();
            engine.get_intent(id).unwrap().unwrap().status
        };
        let success = Some(Outcome::Value(b"null".to_vec()));
        assert_eq!(reconcile(&engine, success.clone()), IntentStatus::Submitted);
        drop(engine);
        let mut engine = Engine::new(GroupStore::open(&path).unwrap());
        engine.mark_intent(id, IntentStatus::Acknowledged).unwrap();
        assert_eq!(
            engine.get_intent(id).unwrap().unwrap().status,
            IntentStatus::Committed { revision: 5 }
        );
        // A new enqueue must wait for its own observation of a success.
        engine.drop_intent(id).unwrap();
        engine
            .enqueue_intent(b"db", "app/put", &Value::Null, id, &[0; 32], None, 1)
            .unwrap();
        engine.mark_intent(id, IntentStatus::Submitted).unwrap();
        let refusal = Some(Outcome::Failure(FailureData {
            code: "declined".into(),
            message: "rejected".into(),
            details: None,
        }));
        assert_eq!(reconcile(&engine, refusal.clone()), IntentStatus::Submitted);
        engine.mark_intent(id, IntentStatus::Acknowledged).unwrap();
        assert_eq!(reconcile(&engine, refusal), IntentStatus::Acknowledged);
        assert_eq!(reconcile(&engine, None), IntentStatus::Acknowledged);
        assert_eq!(
            reconcile(&engine, success),
            IntentStatus::Committed { revision: 5 }
        );
    }

    #[test]
    fn session_receipts_require_the_original_call_and_an_available_outcome() {
        let id = session_request_id(9, 2, &[8; 16], 1);
        let dir = tempfile::tempdir().unwrap();
        let store = GroupStore::create(dir.path().join("device.redb")).unwrap();
        let mut engine = Engine::new(store);
        let id = id.as_bytes();
        let key = receipt_identity(id).unwrap();
        let args = Value::String("pending".into());
        let local = [0; 32];
        let alias = flower_engine::intent::method_alias("team/app", "put");
        engine
            .enqueue_intent(b"db", &alias, &args, id, &local, Some(4), 1)
            .unwrap();
        engine.mark_intent(id, IntentStatus::Submitted).unwrap();
        let pending = Pending::load(&engine).unwrap();
        let commits = Arc::new(AtomicUsize::new(0));
        let count = commits.clone();
        engine.store().set_before_durable(Arc::new(move || {
            count.fetch_add(1, SeqCst);
            Ok(())
        }));
        let check = |bytes: &[u8], invalid: bool, expected: IntentStatus| {
            let write = engine.store().begin_write().unwrap();
            write.put_receipt(b"db", &key, bytes).unwrap();
            write.commit().unwrap();
            commits.store(0, SeqCst);
            assert_eq!(pending.reconcile(&engine).is_err(), invalid);
            assert_eq!(
                commits.load(SeqCst),
                usize::from(expected != IntentStatus::Submitted)
            );
            assert_eq!(engine.get_intent(id).unwrap().unwrap().status, expected);
        };
        check(&[0xff], true, IntentStatus::Submitted);
        let mut receipt = Receipt {
            entity_target: None,
            result: Some(Outcome::Value(b"null".to_vec())),
            fingerprint: local,
            floor: 2,
            expires_at: 0,
            committed: Some(Committed {
                revision: 5,
                position: 11,
            }),
        };
        check(&receipt.encode().unwrap(), false, IntentStatus::Submitted);
        receipt.fingerprint = request_fingerprint("team", "app/put", &args, Some(4)).unwrap();
        check(&receipt.encode().unwrap(), false, IntentStatus::Submitted);
        receipt.fingerprint = request_fingerprint("team/app", "put", &args, None).unwrap();
        check(&receipt.encode().unwrap(), false, IntentStatus::Submitted);
        receipt.fingerprint = request_fingerprint("team/app", "put", &args, Some(4)).unwrap();
        receipt.result = None;
        check(&receipt.encode().unwrap(), false, IntentStatus::Submitted);
        receipt.result = Some(Outcome::Failure(FailureData {
            code: "declined".into(),
            message: "rejected".into(),
            details: None,
        }));
        check(
            &receipt.encode().unwrap(),
            false,
            IntentStatus::Failed {
                failure: fail("declined", "rejected"),
            },
        );
    }
}
