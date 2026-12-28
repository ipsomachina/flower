//! Offline intent queue: enqueue mutations locally, submit on
//! reconnect. Intents live in the device engine's intent log with
//! stable identities, so redelivery deduplicates server-side through
//! the request identity. Intents submit strictly in queue order: the
//! first one whose outcome stays unknown (transport failure, timeout,
//! forward) ends the run so later intents never commit ahead of it.
//! An accepted standalone intent commits once the server acknowledges
//! the command and sync observes the effects, in either order. Receipt
//! arrival stops preview. A recorded refusal marks the intent failed.

use std::sync::Arc;

use flower_engine::engine::Engine;
use flower_engine::intent::{
    INTENT_DB, Intent, IntentAcknowledgement, IntentStatus, method_alias, split_alias,
};
use flower_engine::json::render;
use flower_engine::retention::MetaRead;
use flower_engine::retry::unscoped_identity_key;
use flower_sdk::{Value, fail};
use sha2::{Digest, Sha256};

use crate::client::{FlowerClient, MutationOptions, RequestOptions};
use crate::error::{FlowerError, engine_err};

/// Default device log capacity, in intents.
pub const DEFAULT_INTENT_CAPACITY: usize = 4096;

// A retry can reach a hook or admission check before receipt lookup.
// Keep retrying temporary refusals, but let the application reconcile
// a permanent one instead of leaving the whole queue stuck in Submitted.
fn retry_can_clear(code: &str, expected: Option<u64>, revision: Option<u64>) -> bool {
    use flower_engine::{batch, placement, retention, runtime::wasm, txn};
    match code {
        "stale_revision" => !matches!((expected, revision), (Some(want), Some(now)) if now > want),
        batch::STALE_BATCH
        | placement::PARTITION_MOVING
        | placement::PARTITION_MOVED
        | retention::BUDGET_EXCEEDED
        | retention::NOT_INITIALIZED
        | wasm::DEADLINE_EXCEEDED
        | txn::TXN_PREPARED => true,
        _ => false,
    }
}

/// One submission run's summary.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SubmitSummary {
    /// Intents the server accepted. They stay acknowledged, and
    /// previewed, until sync-down delivers their effects.
    pub submitted: usize,
    /// Intents decided as business failures.
    pub failed_business: usize,
    /// Queued, submitted and unresolved intents at the end of the run,
    /// including changes made by other callers while requests were in flight.
    pub still_pending: usize,
}

/// Hex-encode bytes for stable request identities.
fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// The request identity an intent submits under.
fn request_id(identity: &[u8]) -> String {
    if let Ok(text) = std::str::from_utf8(identity)
        && (text.starts_with("f1:") || text.starts_with("f2:"))
    {
        return text.to_owned();
    }
    hex(identity)
}

fn identity_key(db: &[u8]) -> Vec<u8> {
    [b"retry_identity\0".as_slice(), db].concat()
}

// Engine names are byte strings, but the mutation wire format uses text.
fn database_name(db: &[u8]) -> Result<&str, FlowerError> {
    std::str::from_utf8(db).map_err(|_| FlowerError::Decode("intent database is not UTF-8".into()))
}

fn bound_identity(
    read: &impl MetaRead,
    key: &[u8],
) -> Result<Option<crate::RetryIdentity>, FlowerError> {
    read.meta_row(INTENT_DB, key)
        .map_err(engine_err)?
        .map(|bytes| serde_json::from_slice(&bytes).map_err(|e| FlowerError::Decode(e.to_string())))
        .transpose()
}

/// The encoded scoped identity or a legacy unscoped idempotency key.
pub(crate) fn receipt_identity(identity: &[u8]) -> flower_engine::error::Result<Vec<u8>> {
    if let Ok(text) = std::str::from_utf8(identity)
        && let Some(Ok(scoped)) = flower_engine::retention::parse_request_id(text)
    {
        return scoped.encode();
    }
    Ok(unscoped_identity_key(request_id(identity).as_bytes()))
}

/// An offline intent queue over a client and a device engine.
pub struct IntentQueue {
    client: FlowerClient,
    engine: Arc<tokio::sync::Mutex<Engine>>,
    capacity: usize,
    owner: uuid::Uuid,
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub struct IntentHandle {
    pub sequence: u64,
    pub request_id: String,
}
impl IntentHandle {
    pub fn identity(&self) -> &[u8] {
        self.request_id.as_bytes()
    }
}

// A finished intent may be pruned and its command enqueued again with
// the same request ID. Only the local sequence identifies this enqueue.
fn current(engine: &Engine, id: &[u8], sequence: u64) -> Result<Option<Intent>, FlowerError> {
    Ok(engine
        .get_intent(id)
        .map_err(engine_err)?
        .filter(|intent| intent.sequence == sequence))
}

// Selection and the final count must agree about which rows are pending.
fn visit_pending(engine: &Engine, mut visit: impl FnMut(Intent)) -> Result<usize, FlowerError> {
    let mut count = 0;
    engine
        .visit_intents(|intent| {
            if matches!(
                intent.status,
                IntentStatus::Queued | IntentStatus::Submitted | IntentStatus::Unresolved { .. }
            ) {
                count += 1;
                visit(intent);
            }
            Ok(())
        })
        .map_err(engine_err)?;
    Ok(count)
}

impl IntentQueue {
    /// Enqueue exactly the persisted command; repeated enqueueing returns its original handle.
    pub async fn enqueue_command<T: flower_sdk::FlowerType, E: flower_sdk::BusinessError>(
        &self,
        command: &crate::PreparedCommand<T, E>,
    ) -> Result<IntentHandle, FlowerError> {
        command.validate()?;
        let args = crate::typed::json_value(&command.args)?;
        let sequence = self
            .engine
            .lock()
            .await
            .enqueue_command_with_delivery(
                command.database.as_bytes(),
                &command.module,
                &command.method,
                &args,
                command.request_id.as_bytes(),
                command.expected_revision,
                command.expected_entity_version.as_ref(),
                command.claim_journal(self.owner),
                self.capacity,
            )
            .map_err(engine_err)?;
        Ok(IntentHandle {
            sequence,
            request_id: command.request_id.clone(),
        })
    }

    pub async fn intent(&self, handle: &IntentHandle) -> Result<Option<Intent>, FlowerError> {
        let engine = self.engine.lock().await;
        current(&engine, handle.identity(), handle.sequence)
    }
    /// Persist an observed identity before going offline. Existing commands keep their identity.
    pub async fn bind_identity(
        &self,
        db: &[u8],
        identity: &crate::RetryIdentity,
    ) -> Result<(), FlowerError> {
        if !identity.initialized || identity.incarnation == 0 || identity.epoch < identity.min_epoch
        {
            return Err(FlowerError::Unsupported(
                "offline intents need initialized cloud retry retention".into(),
            ));
        }
        let engine = self.engine.lock().await;
        let write = engine.store().begin_write().map_err(engine_err)?;
        let key = identity_key(db);
        // Concurrent leader probes can finish out of order.
        if let Some(previous) = bound_identity(&write, &key)?
            && previous.incarnation == identity.incarnation
            && previous.epoch > identity.epoch
        {
            return Ok(());
        }
        let bytes = serde_json::to_vec(identity).map_err(|e| FlowerError::Decode(e.to_string()))?;
        write
            .set_meta(INTENT_DB, &key, &bytes)
            .map_err(engine_err)?;
        write.commit().map_err(engine_err)
    }

    pub async fn initialize(
        &self,
        db: &str,
        options: &RequestOptions,
    ) -> Result<crate::RetryIdentity, FlowerError> {
        let identity = self.client.retry_identity(db, options).await?;
        self.bind_identity(db.as_bytes(), &identity).await?;
        Ok(identity)
    }

    /// Queue through a client into a device engine.
    pub fn new(client: FlowerClient, engine: Arc<tokio::sync::Mutex<Engine>>) -> Self {
        IntentQueue {
            client,
            engine,
            capacity: DEFAULT_INTENT_CAPACITY,
            owner: uuid::Uuid::new_v4(),
        }
    }

    /// Bound new enqueues through this queue by the number of intents
    /// stored on the device, including finished entries. Defaults to
    /// [`DEFAULT_INTENT_CAPACITY`]. At capacity, new work fails with
    /// `intent_queue_full`. Existing commands still return their handles,
    /// even at zero. Only [`Self::prune_finished`] removes finished work.
    pub fn with_capacity(mut self, capacity: usize) -> Self {
        self.capacity = capacity;
        self
    }

    /// Enqueue an intent for a UTF-8 database, returning its sequence.
    /// Duplicate identities return the existing sequence without writing.
    pub async fn enqueue(
        &self,
        db: &[u8],
        module: &str,
        name: &str,
        args: &Value,
        expected_revision: Option<u64>,
    ) -> Result<u64, FlowerError> {
        database_name(db)?;
        let rendered = render(args).map_err(engine_err)?;
        let mut hasher = Sha256::new();
        hasher.update(b"flower-intent-v1");
        hasher.update(db);
        hasher.update(module.as_bytes());
        hasher.update(name.as_bytes());
        hasher.update(&rendered);
        if let Some(revision) = expected_revision {
            hasher.update(revision.to_be_bytes());
        }
        let fingerprint: [u8; 32] = hasher.finalize().into();
        let alias = method_alias(module, name);
        let mut engine = self.engine.lock().await;
        let identity = {
            let read = engine.store().begin_read().map_err(engine_err)?;
            let history = flower_engine::placement::History::read(&read, db).map_err(engine_err)?;
            let retention =
                flower_engine::retention::Retention::read(&read, db).map_err(engine_err)?;
            let bound = bound_identity(&read, &identity_key(db))?;
            let identity = if let Some(retention) = retention.filter(|_| history.incarnation != 0) {
                // Sync and leader probes advance independently. Epochs are
                // comparable only within the same history.
                let epoch = bound
                    .filter(|id| id.incarnation == history.incarnation)
                    .map_or(retention.current_epoch, |id| {
                        id.epoch.max(retention.current_epoch)
                    });
                crate::RetryIdentity {
                    incarnation: history.incarnation,
                    epoch,
                    min_epoch: retention.min_epoch,
                    epoch_ms: retention.rotation.map(|r| r.epoch_ms),
                    initialized: true,
                }
            } else {
                let identity = bound.ok_or_else(|| {
                    FlowerError::Unsupported(
                        "bind a cloud retry identity before enqueueing offline intents".into(),
                    )
                })?;
                if history.incarnation != 0 && !history.holds(identity.incarnation) {
                    return Err(FlowerError::HistoryChanged {
                        local: identity.incarnation,
                        remote: history.incarnation,
                    });
                }
                identity
            };
            identity.request_id(uuid::Uuid::new_v4().as_bytes())
        };
        engine
            .enqueue_intent(
                db,
                &alias,
                args,
                identity.as_bytes(),
                &fingerprint,
                expected_revision,
                self.capacity,
            )
            .map_err(engine_err)
    }

    /// Submit pending intents in sequence order, up to `limit`.
    /// Accepted intents mark acknowledged: they keep previewing until
    /// [`crate::sync::SyncClient`] applies the batch carrying their
    /// effects. Transport failures, timeouts, exhausted overload
    /// retries and forwards stop the run with the intent still pending.
    /// A first delivery known not to have started returns to the queue.
    /// Auth, server and decode failures abort the run. If sync already
    /// settled the intent, a late auth refusal stops the run with that outcome.
    /// If another run is already submitting from this device, report
    /// the pending count without sending any requests.
    pub async fn submit_pending(&self, limit: usize) -> Result<SubmitSummary, FlowerError> {
        let mut intents = Vec::new();
        let mut engine = self.engine.lock().await;
        // A second queue may have different credentials. Its retry must
        // never turn a success from this run into an identity conflict.
        let submission = engine.try_begin_intent_submission();
        let mut remaining = if submission.is_some() { limit } else { 0 };
        let mut still_pending = visit_pending(&engine, |intent| {
            if matches!(intent.status, IntentStatus::Unresolved { .. }) {
                // Keep counting past the first unresolved intent, but do not submit past it.
                remaining = 0;
            } else if remaining > 0 {
                intents.push(intent);
                remaining -= 1;
            }
        })?;
        drop(engine);
        let mut submitted = 0usize;
        let mut failed_business = 0usize;
        for intent in &intents {
            let id = request_id(&intent.identity);
            if !id.starts_with("f1:") && !id.starts_with("f2:") {
                self.mark(
                    intent,
                    IntentStatus::Unresolved {
                        failure: fail(
                            "unscoped_intent",
                            "legacy intent has no history fence; resolve it explicitly",
                        ),
                    },
                )
                .await?;
                break;
            }
            let mut options = MutationOptions::new().request_id(id);
            if let Some(revision) = intent.expected_revision {
                options = options.expected_revision(revision);
            }
            if let Some(version) = &intent.expected_entity_version {
                if intent.expected_revision.is_some() {
                    let failure = fail("incompatible_preconditions", "cannot submit both guards");
                    if intent.status == IntentStatus::Submitted {
                        self.mark(intent, IntentStatus::Unresolved { failure })
                            .await?;
                        break;
                    }
                    self.mark(intent, IntentStatus::Failed { failure }).await?;
                    failed_business += 1;
                    continue;
                }
                options.expected_entity_version = Some(version.clone());
            }
            // A zero attempt timeout cannot dispatch a request. Marking a
            // queued intent Submitted would turn its first real refusal
            // into a retry of a possibly committed operation.
            if self.client.delivery_timeout(&options.base).is_err() {
                break;
            }
            let args = crate::typed::value_json(&intent.args)?;
            let db = {
                let mut engine = self.engine.lock().await;
                // A pull can overtake our queue snapshot.
                // Stop at the first changed item to preserve submission order.
                if current(&engine, &intent.identity, intent.sequence)?
                    .is_none_or(|row| row.status != intent.status)
                {
                    break;
                }
                let db = match database_name(&intent.db) {
                    Ok(db) => db,
                    Err(error) => {
                        // Keep old rows available for explicit resolution.
                        // Retrying cannot succeed with a non-text name.
                        Self::mark_current(
                            &mut engine,
                            intent,
                            IntentStatus::Unresolved {
                                failure: fail("invalid_database", error.to_string()),
                            },
                        )?;
                        return Err(error);
                    }
                };
                if intent.status == IntentStatus::Queued {
                    engine
                        .mark_intent(&intent.identity, IntentStatus::Submitted)
                        .map_err(engine_err)?;
                }
                db
            };
            let Some((module, name)) = split_alias(&intent.alias) else {
                self.mark(
                    intent,
                    IntentStatus::Failed {
                        failure: fail("corrupt", "intent alias is not module/name"),
                    },
                )
                .await?;
                failed_business += 1;
                continue;
            };
            // A lost reply can precede this run or an automatic retry
            // within it. Apply the same rules to both kinds of refusal.
            let (error, uncertain) = match self
                .client
                .mutate_intent(
                    db,
                    module,
                    name,
                    &args,
                    &options,
                    intent.status == IntentStatus::Submitted,
                )
                .await
            {
                Ok(result) => {
                    self.acknowledge(intent, result).await?;
                    submitted += 1;
                    continue;
                }
                Err(FlowerError::RetryFailed {
                    last,
                    execution: flower_protocol::Execution::Unknown,
                    ..
                }) if last.unrecorded_refusal() => (*last, true),
                Err(error) => (error, intent.status == IntentStatus::Submitted),
            };
            // Some peers report a missing replay receipt as a host failure.
            let unavailable = matches!(
                &error, FlowerError::Http(problem)
                    if problem.execution == flower_protocol::Execution::Unknown
                        && problem.code == "outcome_unavailable"
            );
            let transient = error.is_transient();
            let deferred = unavailable || transient || error.is_auth();
            let mut engine = self.engine.lock().await;
            let Some(row) = current(&engine, &intent.identity, intent.sequence)? else {
                if deferred || matches!(error, FlowerError::Business { .. }) {
                    break;
                }
                return Err(error);
            };
            // Sync can settle a session intent while the retry is in flight.
            // Count the original receipt and stop on the failed retry. A
            // conflicting recorded reply must still surface as an error.
            if deferred || error.unrecorded_refusal() {
                match row.status {
                    IntentStatus::Acknowledged | IntentStatus::Committed { .. } => {
                        submitted += 1;
                        break;
                    }
                    IntentStatus::Failed { .. } => {
                        failed_business += 1;
                        break;
                    }
                    _ => {}
                }
            }
            match error {
                FlowerError::UnconfirmedEntitySave
                | FlowerError::EntityConflict {
                    receipt_recorded: false,
                } => {
                    Self::mark_current(
                        &mut engine,
                        &row,
                        IntentStatus::Unresolved {
                            failure: fail(
                                "outcome_unavailable",
                                "Original save outcome unavailable",
                            ),
                        },
                    )?;
                    break;
                }
                FlowerError::EntityConflict {
                    receipt_recorded: true,
                } => {
                    Self::mark_current(
                        &mut engine,
                        &row,
                        IntentStatus::Failed {
                            failure: fail("stale_entity", "Entity version changed"),
                        },
                    )?;
                    failed_business += 1;
                }
                error
                    if intent.expected_entity_version.is_some()
                        && error.code() == Some("identity_conflict") =>
                {
                    Self::mark_current(
                        &mut engine,
                        &row,
                        IntentStatus::Unresolved {
                            failure: fail(
                                "identity_conflict",
                                "The scoped identity belongs to another command",
                            ),
                        },
                    )?;
                    break;
                }
                FlowerError::Http(problem) if unavailable => {
                    let failure = fail(problem.code, problem.message);
                    Self::mark_current(&mut engine, &row, IntentStatus::Unresolved { failure })?;
                    break;
                }
                error if error.execution() == flower_protocol::Execution::NotStarted => {
                    if !uncertain && row.status == IntentStatus::Submitted {
                        let read = engine.store().begin_read().map_err(engine_err)?;
                        if !row.awaiting_authorization(&read).map_err(engine_err)? {
                            Self::mark_current(&mut engine, &row, IntentStatus::Queued)?;
                        }
                    }
                    if !transient {
                        return Err(error);
                    }
                    break;
                }
                _ if transient => break,
                FlowerError::Business {
                    code,
                    message,
                    details,
                    revision,
                    receipt_recorded,
                    ..
                } => {
                    let mut failure = fail(&code, &message);
                    failure.details = details.as_ref().map(crate::typed::json_value).transpose()?;
                    if !receipt_recorded
                        && (intent.expected_entity_version.is_some()
                            || flower_protocol::unresolved_outcome(&code))
                    {
                        Self::mark_current(
                            &mut engine,
                            &row,
                            IntentStatus::Unresolved { failure },
                        )?;
                        break;
                    }
                    // Authorization can fail before the server looks up a
                    // receipt. That refusal says nothing about an earlier
                    // submission, or a receipt synced during this POST.
                    if !receipt_recorded && row.status == IntentStatus::Submitted {
                        let read = engine.store().begin_read().map_err(engine_err)?;
                        if row.awaiting_authorization(&read).map_err(engine_err)? {
                            break;
                        }
                        if uncertain {
                            if !retry_can_clear(&code, row.expected_revision, revision) {
                                Self::mark_current(
                                    &mut engine,
                                    &row,
                                    IntentStatus::Unresolved { failure },
                                )?;
                            }
                            break;
                        }
                    }
                    Self::mark_current(&mut engine, &row, IntentStatus::Failed { failure })?;
                    failed_business += 1;
                }
                error => return Err(error),
            }
        }
        // While the engine was unlocked, sync and pruning may have removed
        // work, or a peer may have enqueued more, even outside this batch.
        if !intents.is_empty() {
            let engine = self.engine.lock().await;
            still_pending = visit_pending(&engine, |_| {})?;
        }
        Ok(SubmitSummary {
            submitted,
            failed_business,
            still_pending,
        })
    }

    /// Resolve an unavailable outcome from application evidence. Never re-keys or resubmits it.
    pub async fn resolve(
        &self,
        identity: &[u8],
        resolution: Result<flower_protocol::Revision, flower_sdk::Failure>,
    ) -> Result<(), FlowerError> {
        let mut engine = self.engine.lock().await;
        let intent = engine
            .get_intent(identity)
            .map_err(engine_err)?
            .ok_or_else(|| FlowerError::Decode("unknown intent".into()))?;
        if !matches!(intent.status, IntentStatus::Unresolved { .. }) {
            return Err(FlowerError::Decode(
                "only unresolved intents accept explicit resolution".into(),
            ));
        }
        let status = match resolution {
            Ok(revision) => IntentStatus::Committed {
                revision: revision.0,
            },
            Err(failure) => IntentStatus::Failed { failure },
        };
        engine.mark_intent(identity, status).map_err(engine_err)
    }

    /// Drop finished intents but the newest `keep`.
    pub async fn prune_finished(&self, keep: usize) -> Result<usize, FlowerError> {
        let mut finished = Vec::new();
        self.engine
            .lock()
            .await
            .visit_intents(|intent| {
                if matches!(
                    intent.status,
                    IntentStatus::Committed { .. } | IntentStatus::Failed { .. }
                ) {
                    finished.push((intent.identity, intent.sequence));
                }
                Ok(())
            })
            .map_err(engine_err)?;
        let drop_count = finished.len().saturating_sub(keep);
        let mut dropped = 0usize;
        for (id, sequence) in finished.into_iter().take(drop_count) {
            let mut engine = self.engine.lock().await;
            if current(&engine, &id, sequence)?.is_some()
                && engine.drop_intent(&id).map_err(engine_err)?
            {
                dropped += 1;
            }
        }
        Ok(dropped)
    }

    async fn acknowledge(
        &self,
        intent: &Intent,
        result: crate::MutationResult<serde_json::Value>,
    ) -> Result<(), FlowerError> {
        let mut engine = self.engine.lock().await;
        let Some(row) = current(&engine, &intent.identity, intent.sequence)? else {
            return Ok(());
        };
        if matches!(
            row.status,
            IntentStatus::Acknowledged | IntentStatus::Committed { .. }
        ) {
            return Ok(());
        }
        // A replay can follow a database move. The token expresses the
        // minimum position in the serving group's log, which may be zero.
        let (incarnation, position) = if let Some(token) = result.read_token {
            if token.database.as_bytes() != intent.db || token.revision.0 != result.revision {
                return Err(FlowerError::Decode("mutation read token mismatch".into()));
            }
            (token.incarnation.0, token.position.0)
        } else if let Some(Ok(scoped)) =
            flower_engine::retention::parse_request_id(&result.request_id)
        {
            (scoped.incarnation, result.position)
        } else {
            return engine
                .mark_intent(&intent.identity, IntentStatus::Acknowledged)
                .map_err(engine_err);
        };
        engine
            .acknowledge_intent(
                &intent.identity,
                IntentAcknowledgement {
                    incarnation,
                    revision: result.revision,
                    position,
                },
            )
            .map_err(engine_err)
    }

    /// Resolve a submission only while this enqueue still exists.
    async fn mark(&self, intent: &Intent, status: IntentStatus) -> Result<(), FlowerError> {
        let mut engine = self.engine.lock().await;
        let Some(row) = current(&engine, &intent.identity, intent.sequence)? else {
            return Ok(());
        };
        Self::mark_current(&mut engine, &row, status)
    }

    fn mark_current(
        engine: &mut Engine,
        row: &Intent,
        status: IntentStatus,
    ) -> Result<(), FlowerError> {
        // Sync can already have applied this outcome during the POST.
        if status == row.status {
            return Ok(());
        }
        engine
            .mark_intent(&row.identity, status)
            .map_err(engine_err)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::{MockReply, MockTransport};
    use flower_engine::GroupStore;

    #[tokio::test]
    async fn a_non_utf8_database_cannot_block_delivery_of_later_intents() {
        let dir = tempfile::tempdir().unwrap();
        let store = GroupStore::create(dir.path().join("device.redb")).unwrap();
        let engine = Arc::new(tokio::sync::Mutex::new(Engine::new(store)));
        let mock = MockTransport::scripted([MockReply::ok(serde_json::Value::Null)]);
        let queue = IntentQueue::new(mock.client(), engine.clone());
        let identity = crate::RetryIdentity {
            incarnation: 9,
            epoch: 2,
            min_epoch: 1,
            epoch_ms: None,
            initialized: true,
        };
        let db = b"\xff";
        queue.bind_identity(db, &identity).await.unwrap();
        assert!(matches!(
            queue.enqueue(db, "app", "put", &Value::Null, None).await,
            Err(FlowerError::Decode(_))
        ));
        // Older clients could persist this row and leave it Submitted
        // without ever sending a request.
        let id = identity.request_id(&[7; 32]);
        {
            let mut engine = engine.lock().await;
            engine
                .enqueue_intent(
                    db,
                    "app/put",
                    &Value::Null,
                    id.as_bytes(),
                    &[0; 32],
                    None,
                    1,
                )
                .unwrap();
            engine
                .mark_intent(id.as_bytes(), IntentStatus::Submitted)
                .unwrap();
        }
        queue.bind_identity(b"db", &identity).await.unwrap();
        queue
            .enqueue(b"db", "app", "put", &Value::Null, None)
            .await
            .unwrap();
        assert!(matches!(
            queue.submit_pending(2).await,
            Err(FlowerError::Decode(_))
        ));
        assert!(mock.requests().is_empty());
        queue
            .resolve(id.as_bytes(), Err(fail("invalid_db", "invalid database")))
            .await
            .unwrap();
        assert_eq!(queue.submit_pending(2).await.unwrap().submitted, 1);
        assert_eq!(mock.requests().len(), 1);
    }

    #[tokio::test]
    async fn offline_targets_keep_slashes_in_modules_and_methods_across_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("device.redb");
        let identity = crate::RetryIdentity {
            incarnation: 9,
            epoch: 2,
            min_epoch: 1,
            epoch_ms: None,
            initialized: true,
        };
        let mock = MockTransport::scripted((0..3).map(|_| MockReply::ok(serde_json::Value::Null)));
        let open = |store| {
            IntentQueue::new(
                mock.client(),
                Arc::new(tokio::sync::Mutex::new(Engine::new(store))),
            )
        };
        let queue = open(GroupStore::create(&path).unwrap());
        queue.bind_identity(b"db", &identity).await.unwrap();
        let op: flower_sdk::MutationOp<Value, Value> = flower_sdk::MutationOp::new("put");
        let command = mock
            .client()
            .database("db")
            .module("équipe/app")
            .prepare_with_identity(&op, &Value::Null, &identity)
            .unwrap();
        let handle = queue.enqueue_command(&command).await.unwrap();
        for (module, name) in [("équipe", "app/put"), ("équipe/app", "put/all")] {
            queue
                .enqueue(b"db", module, name, &Value::Null, None)
                .await
                .unwrap();
        }
        drop(queue);
        let queue = open(GroupStore::open(&path).unwrap());
        assert_eq!(queue.enqueue_command(&command).await.unwrap(), handle);
        assert_eq!(queue.submit_pending(3).await.unwrap().submitted, 3);
        let requests = mock.requests();
        for (i, (module, name)) in [
            ("équipe/app", "put"),
            ("équipe", "app/put"),
            ("équipe/app", "put/all"),
        ]
        .iter()
        .enumerate()
        {
            let body = requests[i].json();
            assert_eq!(body["module"], *module);
            assert_eq!(body["name"], *name);
        }
    }

    fn enqueue_pair(engine: &mut Engine, expected: Option<u64>) -> (String, String) {
        let first = flower_protocol::request_id(9, 1, &[7; 32]);
        let later = flower_protocol::request_id(9, 1, &[8; 32]);
        for (id, revision) in [(&first, expected), (&later, None)] {
            engine
                .enqueue_intent(
                    b"db",
                    "app/put",
                    &Value::Null,
                    id.as_bytes(),
                    &[0; 32],
                    revision,
                    2,
                )
                .unwrap();
        }
        (first, later)
    }

    fn stale_revision() -> MockReply {
        MockReply::json(
            422,
            &serde_json::json!({
                "ok": false, "code": "stale_revision", "message": "database advanced",
                "revision": 2, "position": 55
            }),
        )
    }

    #[tokio::test]
    async fn capacity_covers_both_enqueue_paths_and_preserves_unresolved_intents() {
        let dir = tempfile::tempdir().unwrap();
        let store = GroupStore::create(dir.path().join("device.redb")).unwrap();
        let engine = Arc::new(tokio::sync::Mutex::new(Engine::new(store)));
        let client = MockTransport::scripted([]).client();
        let scope = client.database("db").module("app");
        let queue = IntentQueue::new(client, engine.clone()).with_capacity(1);
        let identity = crate::RetryIdentity {
            incarnation: 9,
            epoch: 1,
            min_epoch: 1,
            epoch_ms: None,
            initialized: true,
        };
        queue.bind_identity(b"db", &identity).await.unwrap();
        let op = flower_sdk::MutationOp::<Value, Value>::new("put");
        let prepare = || {
            scope
                .prepare_with_identity(&op, &Value::Null, &identity)
                .unwrap()
        };
        let first = prepare();
        let handle = queue.enqueue_command(&first).await.unwrap();
        let status = IntentStatus::Unresolved {
            failure: fail("unknown", "lost reply"),
        };
        engine
            .lock()
            .await
            .mark_intent(handle.identity(), status.clone())
            .unwrap();

        let enqueue = || queue.enqueue(b"db", "app", "put", &Value::Null, None);
        for error in [
            enqueue().await.unwrap_err(),
            queue.enqueue_command(&prepare()).await.unwrap_err(),
        ] {
            assert!(
                matches!(error, FlowerError::Engine(message) if message.contains("intent_queue_full"))
            );
        }
        assert_eq!(queue.prune_finished(0).await.unwrap(), 0);
        assert_eq!(queue.enqueue_command(&first).await.unwrap(), handle);
        assert_eq!(queue.intent(&handle).await.unwrap().unwrap().status, status);
        queue
            .resolve(handle.identity(), Ok(flower_protocol::Revision(3)))
            .await
            .unwrap();
        assert_eq!(queue.prune_finished(0).await.unwrap(), 1);
        assert_eq!(enqueue().await.unwrap(), handle.sequence + 1);
    }

    #[tokio::test(start_paused = true)]
    async fn a_permanently_stale_retry_requires_explicit_resolution() {
        assert_retry_requires_resolution("stale_revision", Some(1), stale_revision).await;
    }

    #[tokio::test(start_paused = true)]
    async fn an_unrecorded_application_refusal_after_a_lost_reply_can_be_resolved() {
        assert_retry_requires_resolution("ACCOUNT_SUSPENDED", None, || {
            MockReply::error(422, "ACCOUNT_SUSPENDED", "account suspended")
        })
        .await;
    }

    async fn assert_retry_requires_resolution(
        code: &str,
        expected: Option<u64>,
        refusal: impl Fn() -> MockReply,
    ) {
        for automatic in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let store = GroupStore::create(dir.path().join("device.redb")).unwrap();
            let mut engine = Engine::new(store);
            let (first, later) = enqueue_pair(&mut engine, expected);
            let engine = Arc::new(tokio::sync::Mutex::new(engine));
            let mock = MockTransport::scripted([
                MockReply::error(502, "bad_gateway", "lost reply"),
                refusal(),
                MockReply::ok(serde_json::Value::Null),
            ]);
            let client = FlowerClient::builder("http://mock")
                .transport(mock.clone())
                .retry(automatic)
                .build()
                .unwrap();
            let queue = IntentQueue::new(client, engine.clone());
            if !automatic {
                assert_eq!(queue.submit_pending(2).await.unwrap().still_pending, 2);
            }
            assert_eq!(queue.submit_pending(2).await.unwrap().still_pending, 2);
            let rows = engine.lock().await.list_intents(None).unwrap();
            assert!(matches!(
                &rows[0].status,
                IntentStatus::Unresolved { failure } if failure.code == code
            ));
            assert_eq!(rows[1].status, IntentStatus::Queued);
            assert_eq!(queue.submit_pending(2).await.unwrap().still_pending, 2);
            let requests = mock.requests();
            assert_eq!(requests.len(), 2);
            assert_eq!(requests[0].json(), requests[1].json());
            queue
                .resolve(first.as_bytes(), Err(fail("cancelled", "confirmed by app")))
                .await
                .unwrap();
            assert_eq!(queue.submit_pending(2).await.unwrap().submitted, 1);
            assert_eq!(mock.requests()[2].json()["idempotency_key"], later);
        }
    }

    #[tokio::test]
    async fn an_auth_refusal_without_a_synced_outcome_still_aborts_submission() {
        let dir = tempfile::tempdir().unwrap();
        let store = GroupStore::create(dir.path().join("device.redb")).unwrap();
        let mut engine = Engine::new(store);
        let (first, _) = enqueue_pair(&mut engine, None);
        let engine = Arc::new(tokio::sync::Mutex::new(engine));
        let mock = MockTransport::scripted([MockReply::error(403, "forbidden", "denied")]);
        let queue = IntentQueue::new(mock.client(), engine.clone());
        assert!(queue.submit_pending(2).await.unwrap_err().is_auth());
        assert_eq!(mock.requests().len(), 1);
        let device = engine.lock().await;
        let row = device.get_intent(first.as_bytes()).unwrap().unwrap();
        assert_eq!(row.status, IntentStatus::Queued);
    }

    #[tokio::test]
    async fn a_zero_timeout_cannot_turn_an_unsent_intent_into_an_uncertain_retry() {
        let dir = tempfile::tempdir().unwrap();
        let store = GroupStore::create(dir.path().join("device.redb")).unwrap();
        let mut engine = Engine::new(store);
        let (first, _) = enqueue_pair(&mut engine, Some(1));
        let engine = Arc::new(tokio::sync::Mutex::new(engine));
        let mock =
            MockTransport::scripted([stale_revision(), MockReply::ok(serde_json::Value::Null)]);
        let client = FlowerClient::builder("http://mock")
            .transport(mock.clone())
            .timeout(std::time::Duration::ZERO)
            .build()
            .unwrap();
        let queue = IntentQueue::new(client, engine.clone());
        assert_eq!(queue.submit_pending(2).await.unwrap().still_pending, 2);
        assert!(mock.requests().is_empty());
        let row = engine
            .lock()
            .await
            .get_intent(first.as_bytes())
            .unwrap()
            .unwrap();
        assert_eq!(row.status, IntentStatus::Queued);

        let queue = IntentQueue::new(mock.client(), engine);
        let summary = queue.submit_pending(2).await.unwrap();
        assert_eq!(summary.failed_business, 1);
        assert_eq!(summary.submitted, 1);
        assert_eq!(summary.still_pending, 0);
    }

    #[tokio::test]
    async fn an_overload_requeues_only_an_unstarted_first_delivery() {
        enum Delivery {
            First,
            LostReply,
            SyncedDuringPost,
        }
        for delivery in [
            Delivery::First,
            Delivery::LostReply,
            Delivery::SyncedDuringPost,
        ] {
            let dir = tempfile::tempdir().unwrap();
            let store = GroupStore::create(dir.path().join("device.redb")).unwrap();
            let mut engine = Engine::new(store);
            let (first, later) = enqueue_pair(&mut engine, Some(1));
            let engine = Arc::new(tokio::sync::Mutex::new(engine));
            let (mut overload, held) = MockReply::event_stream(
                r#"{"ok":false,"code":"overloaded","message":"try again"}"#,
            );
            overload.status = 503;
            let mut replies = vec![
                overload,
                if matches!(delivery, Delivery::LostReply) {
                    // This reply omits the revision. The precondition might still hold.
                    MockReply::error(422, "stale_revision", "deployment changed")
                } else {
                    stale_revision()
                },
                MockReply::ok(serde_json::Value::Null),
            ];
            if matches!(delivery, Delivery::LostReply) {
                replies.insert(0, MockReply::error(502, "bad_gateway", "lost reply"));
            }
            let mock = MockTransport::scripted(replies);
            let queue = IntentQueue::new(mock.client(), engine.clone());
            if matches!(delivery, Delivery::LostReply) {
                assert_eq!(queue.submit_pending(2).await.unwrap().still_pending, 2);
            }
            let mut run = std::pin::pin!(queue.submit_pending(2));
            assert!(futures_util::poll!(&mut run).is_pending());
            if matches!(delivery, Delivery::SyncedDuringPost) {
                let device = engine.lock().await;
                let staged = device.store().begin_staged().unwrap();
                Engine::settle_intent_in(
                    &staged,
                    first.as_bytes(),
                    IntentStatus::Committed { revision: 2 },
                )
                .unwrap();
                staged.commit().unwrap();
            }
            drop(held);
            assert_eq!(run.await.unwrap().still_pending, 2);
            let summary = queue.submit_pending(2).await.unwrap();
            let requests = mock.requests();
            assert_eq!(requests[0].json(), requests[1].json());
            let device = engine.lock().await;
            let rows = device.list_intents(None).unwrap();
            if matches!(delivery, Delivery::First) {
                assert_eq!(summary.failed_business, 1);
                assert_eq!(summary.submitted, 1);
                assert_eq!(summary.still_pending, 0);
                assert_eq!(requests[2].json()["idempotency_key"], later);
                assert!(matches!(rows[0].status, IntentStatus::Failed { .. }));
                assert_eq!(rows[1].status, IntentStatus::Acknowledged);
            } else {
                assert_eq!(summary.still_pending, 2);
                assert_eq!(rows[0].status, IntentStatus::Submitted);
                assert_eq!(rows[1].status, IntentStatus::Queued);
                let read = device.store().begin_read().unwrap();
                assert_eq!(
                    rows[0].awaiting_authorization(&read).unwrap(),
                    matches!(delivery, Delivery::SyncedDuringPost)
                );
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn an_unrecorded_refusal_cannot_overwrite_an_uncertain_delivery() {
        enum Arrival {
            BeforeRetry,
            DuringPost,
            AfterRefusal,
            AfterAutomaticRetry,
        }
        for arrival in [
            Arrival::BeforeRetry,
            Arrival::DuringPost,
            Arrival::AfterRefusal,
            Arrival::AfterAutomaticRetry,
        ] {
            let dir = tempfile::tempdir().unwrap();
            let store = GroupStore::create(dir.path().join("device.redb")).unwrap();
            let mut engine = Engine::new(store);
            // Neither the saved precondition nor a late receipt can afford
            // to round through the guest's floating-point number type.
            let expected = (1_u64 << 53) + 1;
            let revision = expected + 2;
            let (first, _) = enqueue_pair(&mut engine, Some(expected));
            let observe = |engine: &Engine| {
                let staged = engine.store().begin_staged().unwrap();
                Engine::settle_intent_in(
                    &staged,
                    first.as_bytes(),
                    IntentStatus::Committed { revision },
                )
                .unwrap();
                staged.commit().unwrap();
            };
            // A receipt racing the first POST must protect it too, even
            // though the initial queue snapshot still says Queued.
            let automatic = matches!(arrival, Arrival::AfterAutomaticRetry);
            if !automatic && !matches!(arrival, Arrival::DuringPost) {
                engine
                    .mark_intent(first.as_bytes(), IntentStatus::Submitted)
                    .unwrap();
            }
            if matches!(arrival, Arrival::BeforeRetry) {
                observe(&engine);
            }
            let engine = Arc::new(tokio::sync::Mutex::new(engine));
            let (mut refusal, held) = MockReply::event_stream(
                r#"{"ok":false,"code":"deadline_exceeded","message":"hook timed out"}"#,
            );
            refusal.status = 422;
            let mut replies = vec![
                refusal,
                MockReply::json(
                    200,
                    &serde_json::json!({
                        "ok": true, "value": null, "revision": revision, "position": 20, "duplicate": true
                    }),
                ),
            ];
            if automatic {
                replies.insert(0, MockReply::error(502, "bad_gateway", "lost reply"));
            }
            let mock = MockTransport::scripted(replies);
            let client = FlowerClient::builder("http://mock")
                .transport(mock.clone())
                .retry(automatic)
                .build()
                .unwrap();
            let queue = IntentQueue::new(client, engine.clone());
            let mut run = std::pin::pin!(queue.submit_pending(2));
            assert!(futures_util::poll!(&mut run).is_pending());
            if matches!(arrival, Arrival::DuringPost) {
                observe(&*engine.lock().await);
            }
            drop(held);
            let result = run.await.unwrap();
            assert_eq!(result.failed_business, 0);
            assert_eq!(result.still_pending, 2);
            let requests = mock.requests();
            assert_eq!(requests.len(), if automatic { 2 } else { 1 });
            assert_eq!(requests[0].json()["expected_revision"], expected);
            if automatic {
                assert_eq!(requests[0].json(), requests[1].json());
            }
            assert_eq!(queue.prune_finished(0).await.unwrap(), 0);
            if automatic || matches!(arrival, Arrival::AfterRefusal) {
                observe(&*engine.lock().await);
            }
            assert_eq!(queue.submit_pending(1).await.unwrap().submitted, 1);
            let intents = engine.lock().await.list_intents(None).unwrap();
            assert_eq!(intents[0].status, IntentStatus::Committed { revision });
            assert_eq!(intents[1].status, IntentStatus::Queued);
        }
    }

    #[tokio::test]
    async fn concurrent_queues_share_one_submission_until_completion_or_cancellation() {
        for cancel in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let store = GroupStore::create(dir.path().join("device.redb")).unwrap();
            let mut engine = Engine::new(store);
            let id = flower_protocol::request_id(9, 1, &[7; 32]);
            engine
                .enqueue_intent(
                    b"db",
                    "app/put",
                    &Value::Null,
                    id.as_bytes(),
                    &[0; 32],
                    None,
                    1,
                )
                .unwrap();
            let engine = Arc::new(tokio::sync::Mutex::new(engine));
            let (response, held) =
                MockReply::event_stream(r#"{"ok":true,"value":true,"revision":17,"position":20}"#);
            let first = MockTransport::scripted([response]);
            let other = MockTransport::scripted([MockReply::error(
                422,
                "identity_conflict",
                "different owner",
            )]);
            let queue = IntentQueue::new(first.client(), engine.clone());
            let peer = IntentQueue::new(other.client(), engine.clone());
            let mut run = Box::pin(queue.submit_pending(1));
            assert!(futures_util::poll!(&mut run).is_pending());
            assert_eq!(first.requests().len(), 1);
            assert_eq!(peer.submit_pending(1).await.unwrap().still_pending, 1);
            assert!(other.requests().is_empty());
            if cancel {
                drop(run);
                assert_eq!(peer.submit_pending(1).await.unwrap().still_pending, 1);
                assert_eq!(other.requests().len(), 1);
            } else {
                drop(held);
                assert_eq!(run.await.unwrap().submitted, 1);
                assert_eq!(peer.submit_pending(1).await.unwrap().still_pending, 0);
                assert!(other.requests().is_empty());
                assert_eq!(
                    engine
                        .lock()
                        .await
                        .get_intent(id.as_bytes())
                        .unwrap()
                        .unwrap()
                        .status,
                    IntentStatus::Acknowledged
                );
            }
        }
    }

    #[tokio::test]
    async fn an_unverifiable_replay_can_be_resolved_explicitly() {
        for status in [422, 500] {
            let dir = tempfile::tempdir().unwrap();
            let store = GroupStore::create(dir.path().join("device.redb")).unwrap();
            let mut engine = Engine::new(store);
            let id = flower_protocol::request_id(9, 1, &[7; 32]);
            engine
                .enqueue_intent(
                    b"db",
                    "app/put",
                    &Value::Null,
                    id.as_bytes(),
                    &[0; 32],
                    None,
                    1,
                )
                .unwrap();
            let engine = Arc::new(tokio::sync::Mutex::new(engine));
            let mock = MockTransport::scripted([MockReply::error(
                status,
                "outcome_unavailable",
                "no receipt",
            )]);
            let queue = IntentQueue::new(mock.client(), engine);
            assert_eq!(queue.submit_pending(1).await.unwrap().still_pending, 1);
            assert_eq!(queue.submit_pending(1).await.unwrap().still_pending, 1);
            assert_eq!(mock.requests().len(), 1);
            queue
                .resolve(id.as_bytes(), Ok(flower_protocol::Revision(10)))
                .await
                .unwrap();
            assert_eq!(queue.prune_finished(0).await.unwrap(), 1);
        }
    }

    #[tokio::test]
    async fn pending_count_observes_resolution_outside_the_submission_batch() {
        let dir = tempfile::tempdir().unwrap();
        let store = GroupStore::create(dir.path().join("device.redb")).unwrap();
        let mut engine = Engine::new(store);
        let (_, later) = enqueue_pair(&mut engine, None);
        engine
            .mark_intent(
                later.as_bytes(),
                IntentStatus::Unresolved {
                    failure: fail("outcome_unavailable", "no receipt"),
                },
            )
            .unwrap();
        let (response, held) =
            MockReply::event_stream(r#"{"ok":true,"value":true,"revision":17,"position":20}"#);
        let mock = MockTransport::scripted([response]);
        let queue = IntentQueue::new(mock.client(), Arc::new(tokio::sync::Mutex::new(engine)));
        let mut run = std::pin::pin!(queue.submit_pending(1));
        assert!(futures_util::poll!(&mut run).is_pending());
        queue
            .resolve(later.as_bytes(), Ok(flower_protocol::Revision(10)))
            .await
            .unwrap();
        drop(held);
        let summary = run.await.unwrap();
        assert_eq!(summary.submitted, 1);
        assert_eq!(summary.still_pending, 0);
    }

    #[tokio::test]
    async fn a_pruned_submission_cannot_acknowledge_a_new_enqueue() {
        for requeue in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let store = GroupStore::create(dir.path().join("device.redb")).unwrap();
            let mut engine = Engine::new(store);
            let id = flower_protocol::request_id(9, 1, &[7; 32]);
            let enqueue = |engine: &mut Engine| {
                engine
                    .enqueue_intent(
                        b"db",
                        "app/put",
                        &Value::Null,
                        id.as_bytes(),
                        &[0; 32],
                        None,
                        1,
                    )
                    .unwrap()
            };
            let old = IntentHandle {
                sequence: enqueue(&mut engine),
                request_id: id.clone(),
            };
            let engine = Arc::new(tokio::sync::Mutex::new(engine));
            let (response, held) =
                MockReply::event_stream(r#"{"ok":true,"value":true,"revision":17,"position":20}"#);
            let mock = MockTransport::scripted([response]);
            let queue = IntentQueue::new(mock.client(), engine.clone());
            let mut post = std::pin::pin!(queue.submit_pending(1));
            assert!(futures_util::poll!(&mut post).is_pending());
            assert_eq!(mock.requests().len(), 1);
            let mut device = engine.lock().await;
            device
                .mark_intent(old.identity(), IntentStatus::Acknowledged)
                .unwrap();
            device
                .mark_intent(old.identity(), IntentStatus::Committed { revision: 17 })
                .unwrap();
            // FIFO lock order lets a second pruner run between the first
            // pruner's scan and deletion, with the POST still outstanding.
            let mut prune = std::pin::pin!(queue.prune_finished(0));
            let mut turn = std::pin::pin!(engine.lock());
            assert!(futures_util::poll!(&mut prune).is_pending());
            assert!(futures_util::poll!(&mut turn).is_pending());
            drop(device);
            assert!(futures_util::poll!(&mut prune).is_pending());
            let mut device = turn.await;
            assert!(device.drop_intent(old.identity()).unwrap());
            if requeue {
                assert_ne!(enqueue(&mut device), old.sequence);
                device
                    .mark_intent(old.identity(), IntentStatus::Submitted)
                    .unwrap();
            }
            drop(device);
            assert_eq!(prune.await.unwrap(), 0);
            drop(held);
            let summary = post.await.unwrap();
            assert_eq!(summary.submitted, 1);
            assert_eq!(summary.still_pending, usize::from(requeue));
            assert!(queue.intent(&old).await.unwrap().is_none());
            let current = engine.lock().await.get_intent(old.identity()).unwrap();
            assert_eq!(
                current.map(|row| row.status),
                requeue.then_some(IntentStatus::Submitted)
            );
        }
    }

    #[tokio::test]
    async fn late_replies_preserve_synced_outcomes_and_report_conflicts() {
        for (failed, conflict) in [(false, false), (true, false), (false, true), (true, true)] {
            let dir = tempfile::tempdir().unwrap();
            let store = GroupStore::create(dir.path().join("device.redb")).unwrap();
            let mut engine = Engine::new(store);
            let id = b"f1:0000000000000001:1:01";
            engine
                .enqueue_intent(b"db", "app/put", &Value::Null, id, &[0; 32], None, 1)
                .unwrap();
            let engine = Arc::new(tokio::sync::Mutex::new(engine));
            let device = engine.clone();
            let expected = if failed {
                IntentStatus::Failed {
                    failure: fail("declined", "rejected"),
                }
            } else {
                IntentStatus::Committed { revision: 17 }
            };
            let synced = expected.clone();
            let mock = MockTransport::with_handler(move |_| {
                // Sync sees the receipt before the submission's POST returns.
                let mut device = device.try_lock().unwrap();
                if !failed {
                    device.mark_intent(id, IntentStatus::Acknowledged).unwrap();
                }
                device.mark_intent(id, synced.clone()).unwrap();
                if conflict {
                    MockReply::json(
                        422,
                        &serde_json::json!({
                            "ok": false, "code": "different", "message": "another outcome",
                            "revision": 17, "position": 20, "receipt_recorded": true
                        }),
                    )
                } else if failed {
                    MockReply::failure("declined", "rejected", None)
                } else {
                    MockReply::ok(serde_json::json!(true))
                }
            });
            let queue = IntentQueue::new(mock.client(), engine.clone());
            let result = queue.submit_pending(1).await;
            if conflict {
                assert!(matches!(result, Err(FlowerError::Engine(_))));
            } else {
                let summary = result.unwrap();
                assert_eq!(summary.submitted, usize::from(!failed));
                assert_eq!(summary.failed_business, usize::from(failed));
                assert_eq!(summary.still_pending, 0);
            }
            assert_eq!(
                engine.lock().await.get_intent(id).unwrap().unwrap().status,
                expected
            );
        }
    }
}
