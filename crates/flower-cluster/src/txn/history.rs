//! Follow only the placement history relevant to a keyed transaction.

use super::*;

/// The native 2PC key lives at the owner of the first database at begin.
pub fn previous_owners(
    catalog: &flower_engine::catalog::Catalog,
    db: &str,
    floor: u64,
) -> Result<BTreeSet<String>, String> {
    use flower_engine::catalog::{GroupStatus, MovePhase};
    let mut previous = BTreeSet::new();
    let Some(partition) = catalog.partitions.get(db) else {
        return Ok(previous);
    };
    let mut epoch = partition.epoch;
    let mut owner = partition.owner.as_str();
    if floor == 0 || floor > epoch {
        return Err(format!("invalid retained ownership epoch for {db}"));
    }
    // Finished moves are stored in root-log order. Following them backwards
    // visits each record at most once, even if this database moved repeatedly.
    for m in partition.movement.iter().chain(catalog.moves.iter().rev()) {
        if epoch <= floor {
            break;
        }
        let matches = m.partition == db
            && match m.phase {
                MovePhase::Activating | MovePhase::Retiring | MovePhase::Complete => {
                    m.epoch == epoch && m.destination == owner
                }
                MovePhase::Abandoning | MovePhase::Aborted => {
                    m.epoch.checked_add(1) == Some(epoch) && m.source == owner
                }
                _ => false,
            };
        if !matches {
            continue;
        }
        if let Some(uids) = &m.group_uids {
            let uid = |name: &str| {
                if name == "root" {
                    Some(0)
                } else {
                    catalog.groups.get(name).map(|g| g.uid)
                }
            };
            if uid(&m.source) != Some(uids.source)
                || (m.destination == owner && uid(owner) != Some(uids.destination))
            {
                return Err(format!("historical coordinator identity changed for {db}"));
            }
        }
        if m.source_epoch >= epoch || m.source_epoch.checked_add(1) != Some(m.epoch) {
            return Err(format!("invalid ownership epoch for {db}"));
        }
        owner = &m.source;
        epoch = m.source_epoch;
        previous.insert(owner.to_owned());
    }
    if epoch > floor {
        // Root may already have pruned the oldest moves. Query every group
        // that could have served, and verify any retired candidate's drain.
        previous.insert("root".into());
        previous.extend(
            catalog
                .groups
                .values()
                .filter(|g| matches!(g.status, GroupStatus::Active | GroupStatus::Removed))
                .map(|g| g.name.clone()),
        );
    }
    previous.remove(partition.owner.as_str());
    for name in &previous {
        if name != "root"
            && catalog
                .groups
                .get(name)
                .is_none_or(|g| g.status == GroupStatus::Removed && !g.receipt_drain_proven())
        {
            return Err(format!(
                "no retained history of coordinator {name} for {db}"
            ));
        }
    }
    previous.retain(|name| {
        !catalog
            .groups
            .get(name)
            .is_some_and(|g| g.receipt_drain_proven())
    });
    Ok(previous)
}

impl Host {
    pub(super) async fn coordinator_binding(
        &self,
        group: &GroupId,
        key: &str,
    ) -> Result<Option<CoordinatorRecord>, NodeError> {
        match self
            .txn_request(group, TxnRequest::CoordinatorByKey { key: key.into() })
            .await?
        {
            ControlAnswer::Applied(text) => serde_json::from_str(&text)
                .map_err(|e| NodeError::coded("transaction_history_unavailable", e)),
            ControlAnswer::Refused { code, message, .. } => Err(NodeError::coded(&code, message)),
        }
    }

    /// Only a route that moved can change the protocol or coordinator for
    /// this request. A miss at every possible owner is required to run it anew.
    pub(super) async fn moved_transaction(
        &self,
        catalog: &flower_engine::catalog::Catalog,
        steps: &[MultiStep],
        options: &MutationOptions,
        colocated: bool,
    ) -> Result<Option<WriteResponse>, NodeError> {
        let Some(key) = &options.idempotency_key else {
            return Ok(None);
        };
        if options.retry.is_some()
            || options.expected_revision.is_some()
            || !steps.iter().any(|s| {
                catalog
                    .partitions
                    .get(String::from_utf8_lossy(&s.db).as_ref())
                    .is_some_and(|p| {
                        p.epoch
                            > self
                                .restore_receipt_floors
                                .get(&p.name)
                                .copied()
                                .unwrap_or(1)
                    })
            })
        {
            return Ok(None);
        }
        let db = String::from_utf8_lossy(&steps[0].db);
        let floor = self
            .restore_receipt_floors
            .get(db.as_ref())
            .copied()
            .unwrap_or(1);
        let names = previous_owners(catalog, &db, floor)
            .map_err(|e| NodeError::coded("transaction_history_unavailable", e))?;
        let current = catalog
            .partitions
            .get(db.as_ref())
            .map_or("root", |p| &p.owner);
        let key = flower_engine::hex::encode(key);
        let mut found = None;
        // A distributed call already inspects the current coordinator after a
        // historical miss. Check it here only to exclude a competing binding.
        let prior = names.into_iter().map(|name| (name, true));
        for (name, required) in prior.chain(std::iter::once((current.to_owned(), colocated))) {
            if !required && found.is_none() {
                break;
            }
            let group = self.group_id(catalog, &name).ok_or_else(|| {
                NodeError::coded(
                    "transaction_history_unavailable",
                    format!("historical coordinator {name} was removed"),
                )
            })?;
            let record = self.coordinator_binding(&group, &key).await?;
            let Some(r) = record else {
                continue;
            };
            let coordinator = r.participants.first().ok_or_else(|| {
                NodeError::coded(
                    "transaction_history_unavailable",
                    "missing coordinator identity",
                )
            })?;
            if coordinator.group != name || coordinator.uid != group.uid {
                return Err(NodeError::coded(
                    "transaction_history_unavailable",
                    "historical coordinator identity changed",
                ));
            }
            if !coordinator
                .dbs
                .iter()
                .any(|p| p.db == db && p.steps.contains(&0))
            {
                continue;
            }
            if r.key.as_deref() != Some(&key) || found.is_some() {
                return Err(NodeError::coded(
                    "transaction_history_conflict",
                    "multiple or invalid native coordinator bindings",
                ));
            }
            if !r.complete {
                return Err(NodeError::coded(
                    "transaction_history_pending",
                    format!("historical transaction {} is still resolving", r.id),
                ));
            }
            found = Some(r);
        }
        let Some(r) = found else {
            return Ok(None);
        };
        self.authorize_coordinator_retry(&r, steps, options).await?;
        let mut answer = answer_of(&r)?;
        answer.duplicate = true;
        Ok(Some(answer))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use flower_engine::catalog::{
        Catalog, GroupEntry, GroupStatus, MovePhase, Movement, PartitionEntry, PartitionStatus,
        ReceiptDrain,
    };

    fn moved() -> Catalog {
        let group = |name: &str, uid| GroupEntry {
            name: name.into(),
            uid,
            members: vec![1],
            status: GroupStatus::Active,
            founder: Some(1),
            op: "create".into(),
            created_ms: 0,
            receipt_drain: None,
        };
        let p = PartitionEntry {
            name: "bank".into(),
            owner: "b".into(),
            epoch: 2,
            status: PartitionStatus::Active,
            op: "move".into(),
            movement: None,
            updated_ms: 0,
        };
        let movement = Movement {
            group_uids: Some(flower_engine::catalog::MovementGroupIds {
                source: 1,
                destination: 2,
            }),
            op: "move".into(),
            partition: "bank".into(),
            source: "a".into(),
            destination: "b".into(),
            source_epoch: 1,
            epoch: 2,
            phase: MovePhase::Complete,
            reason: None,
            started_ms: 0,
            updated_ms: 0,
        };
        Catalog {
            groups: BTreeMap::from([("a".into(), group("a", 1)), ("b".into(), group("b", 2))]),
            partitions: BTreeMap::from([("bank".into(), p)]),
            moves: vec![movement],
            ..Default::default()
        }
    }

    #[test]
    fn only_a_proven_drain_or_restored_floor_can_cover_a_removed_owner() {
        let mut c = moved();
        assert_eq!(
            previous_owners(&c, "bank", 1).unwrap(),
            BTreeSet::from(["a".into()])
        );
        c.groups.get_mut("a").unwrap().uid = 3;
        assert!(previous_owners(&c, "bank", 1).is_err());
        c.groups.get_mut("a").unwrap().uid = 1;
        c.groups.get_mut("a").unwrap().status = GroupStatus::Removed;
        assert!(previous_owners(&c, "bank", 1).is_err());
        assert!(previous_owners(&c, "bank", 2).unwrap().is_empty());
        let a = c.groups.get_mut("a").unwrap();
        a.op = "remove".into();
        a.receipt_drain = Some(ReceiptDrain {
            uid: 3,
            revision: 7,
            op: "remove".into(),
            terminal: Some(8),
        });
        assert!(previous_owners(&c, "bank", 1).is_err());
        c.groups
            .get_mut("a")
            .unwrap()
            .receipt_drain
            .as_mut()
            .unwrap()
            .uid = 1;
        assert!(previous_owners(&c, "bank", 1).unwrap().is_empty());
    }

    #[test]
    fn interleaved_moves_follow_each_source_epoch_to_the_requested_floor() {
        let mut c = moved();
        let base = c.moves.pop().unwrap();
        for index in 0..128 {
            let mut unrelated = base.clone();
            unrelated.partition = "shop".into();
            c.moves.push(unrelated);
            let mut m = base.clone();
            m.source_epoch = index + 1;
            m.epoch = index + 2;
            if index % 2 == 1 {
                std::mem::swap(&mut m.source, &mut m.destination);
                let ids = m.group_uids.as_mut().unwrap();
                std::mem::swap(&mut ids.source, &mut ids.destination);
            }
            c.moves.push(m);
        }
        let partition = c.partitions.get_mut("bank").unwrap();
        partition.owner = "a".into();
        partition.epoch = 129;
        assert!(previous_owners(&c, "bank", 129).unwrap().is_empty());
        for floor in [1, 2, 128] {
            assert_eq!(
                previous_owners(&c, "bank", floor).unwrap(),
                BTreeSet::from(["b".into()])
            );
        }
        c.moves.drain(..2);
        assert!(previous_owners(&c, "bank", 1).unwrap().contains("root"));
        assert!(!previous_owners(&c, "bank", 2).unwrap().contains("root"));
    }

    #[test]
    fn pruned_moves_need_all_possible_owners_but_an_aborted_move_never_served() {
        let mut c = moved();
        c.moves.clear();
        assert_eq!(
            previous_owners(&c, "bank", 1).unwrap(),
            BTreeSet::from(["a".into(), "root".into()])
        );
        let mut c = moved();
        let m = &mut c.moves[0];
        m.phase = MovePhase::Aborted;
        let p = c.partitions.get_mut("bank").unwrap();
        p.owner = "a".into();
        p.epoch = 3;
        assert!(previous_owners(&c, "bank", 1).unwrap().is_empty());
        c.groups.get_mut("b").unwrap().status = GroupStatus::Removed;
        assert!(previous_owners(&c, "bank", 1).unwrap().is_empty());
    }
}
