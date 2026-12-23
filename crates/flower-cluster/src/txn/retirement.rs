//! Coordinate an empty group's removal across two independent Raft logs.
//! Root excludes new placements for the reservation. At one group-log entry,
//! the old owner either refuses or certifies emptiness and seals new starts.
//! Only the matching root reservation can consume that result.

use flower_engine::catalog::{GroupEntry, GroupStatus};
use flower_engine::txn::DrainOutcome;
use flower_sdk::{Failure, Value};
use serde::{Deserialize, Serialize};

use super::{ControlRequest, GroupId, Host, NodeError, TxnRequest, render};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Retirement {
    pub origin: Option<[u8; 32]>,
    pub phase: RetirementPhase,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum RetirementPhase {
    Reserve {
        group: String,
        op: String,
    },
    Seal {
        uid: u64,
        revision: u64,
    },
    Finish {
        group: String,
        op: String,
        uid: u64,
        revision: u64,
        terminal: Option<u64>,
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        coordinator_history_checked: bool,
    },
}

/// Wire evidence from the sealed group's leader. Historical log receipts
/// have no such field and retain their original serialization.
#[derive(Serialize, Deserialize)]
pub(crate) struct SealedOutcome {
    #[serde(flatten)]
    pub(crate) drain: DrainOutcome,
    #[serde(default)]
    pub(crate) coordinator_history_checked: bool,
}

pub(crate) fn proof_error() -> NodeError {
    NodeError::coded(
        "receipt_drain",
        "missing or mismatched v2 group retirement proof; upgrade every member and retry the same operation",
    )
}

fn group_entry(value: &Value) -> Result<GroupEntry, NodeError> {
    serde_json::from_str(&render(value)?).map_err(|_| proof_error())
}

impl Host {
    async fn retirement(
        &self,
        group: &GroupId,
        phase: RetirementPhase,
    ) -> Result<Result<Value, Failure>, NodeError> {
        let read = self
            .root()
            .reader()
            .store()
            .begin_read()
            .map_err(NodeError::engine)?;
        let origin = read
            .meta(
                flower_engine::txn::TXN_DB,
                flower_engine::txn::RESTORE_ORIGIN,
            )
            .map_err(NodeError::engine)?
            .map(|bytes| {
                bytes
                    .try_into()
                    .map(|root| group.restore_origin(root))
                    .map_err(|_| proof_error())
            })
            .transpose()?;
        drop(read);
        self.control(
            group,
            ControlRequest::Txn(TxnRequest::Coordinator {
                id: String::new(),
                retirement: Some(Box::new(Retirement { origin, phase })),
            }),
        )
        .await
    }

    /// Retire an empty group, preserving replayable outcomes while this host
    /// supports recovery. Each phase is safe to retry after a lost response.
    pub(crate) async fn retire_empty_group(
        &self,
        group: &str,
        op: &str,
    ) -> Result<Result<Value, Failure>, NodeError> {
        let root = GroupId::root();
        let value = match self
            .retirement(
                &root,
                RetirementPhase::Reserve {
                    group: group.into(),
                    op: op.into(),
                },
            )
            .await?
        {
            Ok(value) => value,
            Err(failure) => return Ok(Err(failure)),
        };
        let entry = group_entry(&value)?;
        if entry.name != group {
            return Err(proof_error());
        }
        if entry.status == GroupStatus::Removed && entry.op == op {
            return Ok(Ok(value));
        }
        let reserve = entry
            .receipt_drain
            .filter(|r| r.op == op && r.uid == entry.uid && r.terminal.is_none())
            .ok_or_else(proof_error)?;
        let uid = entry.uid;
        let revision = reserve.revision;
        let id = GroupId::new(group, uid).map_err(|_| proof_error())?;
        let result = match self
            .retirement(&id, RetirementPhase::Seal { uid, revision })
            .await?
        {
            Ok(Value::String(raw)) => {
                serde_json::from_str::<SealedOutcome>(&raw).map_err(|_| proof_error())?
            }
            Ok(_) => return Err(proof_error()),
            Err(failure) => return Ok(Err(failure)),
        };
        let checked = result.coordinator_history_checked;
        let result = result.drain;
        if result.refusal.is_none() && !checked {
            return Err(proof_error());
        }
        if (result.uid, result.revision) != (uid, revision) || result.position == 0 {
            return Err(proof_error());
        }
        let terminal = result.refusal.is_none().then_some(result.position);
        let value = match self
            .retirement(
                &root,
                RetirementPhase::Finish {
                    group: group.into(),
                    op: op.into(),
                    uid,
                    revision,
                    terminal,
                    coordinator_history_checked: checked,
                },
            )
            .await?
        {
            Ok(value) => value,
            Err(failure) => return Ok(Err(failure)),
        };
        let entry = group_entry(&value)?;
        if entry.uid != uid || entry.name != group {
            return Err(proof_error());
        }
        match result.refusal {
            Some(reason)
                if entry.status == GroupStatus::Active && entry.receipt_drain.is_none() =>
            {
                Ok(Err(Failure::new(
                    "group_receipts_retained",
                    format!("group `{group}`: {reason}"),
                )))
            }
            None if entry.receipt_drain_proven()
                && entry.op == op
                && entry.receipt_drain.is_some_and(|p| p.revision == revision) =>
            {
                Ok(Ok(value))
            }
            _ => Err(proof_error()),
        }
    }
}
