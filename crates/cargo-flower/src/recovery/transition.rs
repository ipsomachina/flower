//! Reconstruct either side of one distributed decision or authority transfer
//! between adjacent certified vectors. Keep whole Raft batches. An interval
//! with intersecting protocols needs a closer witness.
use super::*;
use flower_cluster::types::ClusterWrite;
use flower_engine::batch::BatchItem;
use flower_engine::catalog::{CatalogChange, MovePhase};
use flower_engine::placement::{PlacementCommand, Stage};
use flower_engine::txn::TxnCommand;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Serialize)]
#[serde(rename_all = "snake_case")]
enum Kind {
    Begin,
    Prepare,
    Decide,
    Finish,
    Finished,
    Collect,
    Move,
    Freeze,
    Rest,
    Seal,
    Cutover,
    Activate,
    Other,
}

struct Event {
    index: u64,
    kind: Kind,
    id: String,
}

fn event(item: &BatchItem) -> Option<(Kind, &str)> {
    Some(match item {
        BatchItem::Txn { command } => match command {
            TxnCommand::Begin { record } => (Kind::Begin, &record.id),
            TxnCommand::Prepare { record } => (Kind::Prepare, &record.id),
            TxnCommand::Decide { id, .. } => (Kind::Decide, id),
            TxnCommand::Finish { id, .. } => (Kind::Finish, id),
            TxnCommand::Finished { id, .. } => (Kind::Finished, id),
            TxnCommand::Collect { .. } => (Kind::Collect, ""),
            TxnCommand::OpenRestore { .. } | TxnCommand::DrainReceipts { .. } => (Kind::Other, ""),
        },
        BatchItem::Catalog { change } => match change {
            CatalogChange::AdvanceMove {
                op,
                phase: MovePhase::Activating,
                ..
            } => (Kind::Cutover, op),
            CatalogChange::AdvanceMove { op, .. } | CatalogChange::BeginMove { op, .. } => {
                (Kind::Move, op)
            }
            _ => (Kind::Other, ""),
        },
        BatchItem::Placement { command, .. } => match command {
            PlacementCommand::Freeze { op, .. } => (Kind::Freeze, op),
            PlacementCommand::ImportBegin {
                op,
                stage: Stage::Rest,
                ..
            } => (Kind::Rest, op),
            PlacementCommand::ImportSeal { op, .. } => (Kind::Seal, op),
            PlacementCommand::Activate { op, .. } => (Kind::Activate, op),
            PlacementCommand::ImportBegin { op, .. }
            | PlacementCommand::ImportRows { op, .. }
            | PlacementCommand::Retire { op, .. } => (Kind::Move, op),
            _ => (Kind::Other, ""),
        },
        BatchItem::Patch { .. }
        | BatchItem::MultiPatch { .. }
        | BatchItem::Retention { .. }
        | BatchItem::Purge { .. }
        | BatchItem::Staging { .. } => return None,
    })
}

/// Garbage collection only removes expired, completed local history. Cutting
/// before it retains the earlier receipts. It neither sends a protocol message
/// nor decides a transaction. Other commands in the same Raft batch still count.
pub(super) fn requires_joint_projection(w: &ClusterWrite) -> bool {
    match w {
        ClusterWrite::Batch { items, .. } => items.iter().any(|i| match i {
            BatchItem::Txn {
                command: TxnCommand::Collect { .. },
            } => false,
            BatchItem::Catalog { .. } | BatchItem::Placement { .. } | BatchItem::Txn { .. } => true,
            BatchItem::Patch { .. }
            | BatchItem::MultiPatch { .. }
            | BatchItem::Retention { .. }
            | BatchItem::Purge { .. }
            | BatchItem::Staging { .. } => false,
        }),
        ClusterWrite::Patch { .. }
        | ClusterWrite::MultiPatch { .. }
        | ClusterWrite::Deploy { .. }
        | ClusterWrite::Remove { .. }
        | ClusterWrite::Keys { .. }
        | ClusterWrite::Incarnation { .. }
        | ClusterWrite::SaltedIncarnation { .. } => false,
    }
}

/// Native outcomes include the catalog revision and the new placement after
/// each item. Keep the preceding item in the same indivisible Raft batch.
#[derive(Default)]
struct BatchEvidence<'a> {
    catalog_revision: Option<u64>,
    placements: BTreeMap<&'a [u8], &'a flower_sdk::Value>,
}

/// A Raft batch can commit as stale, an individual command can be refused, and
/// a retried decision or cutover can return the original result. Only the first
/// state change establishes a boundary for operator selection.
fn applied_event<'a>(
    batch: &mut BatchEvidence<'a>,
    before: &flower_engine::storage::ReadTxn,
    item: &'a BatchItem,
    result: &'a flower_engine::batch::Applied,
) -> Result<Option<(Kind, &'a str)>> {
    use flower_engine::{batch::Applied, catalog, txn};
    match result {
        Applied::Txn { result: Ok(_), .. }
        | Applied::Catalog { result: Ok(_), .. }
        | Applied::Placement { result: Ok(_), .. } => (),
        _ => return Ok(None),
    }
    let Some((kind, id)) = event(item) else {
        return Ok(None);
    };
    if let Applied::Catalog { revision, .. } = result {
        let prior = match batch.catalog_revision.replace(*revision) {
            Some(r) => r,
            None => before
                .meta_u64(catalog::CATALOG_DB, catalog::REVISION_ROW)
                .map_err(err)?,
        };
        return Ok((*revision != prior).then_some((kind, id)));
    }
    if let Applied::Placement {
        db,
        result: Ok(reply),
        ..
    } = result
    {
        let prior = batch.placements.insert(db, reply);
        // An import restart may clear rows even if its reported placement is
        // identical. Freeze, seal and activation explicitly replay their state.
        if matches!(kind, Kind::Freeze | Kind::Seal | Kind::Activate) {
            let repeated = match prior {
                Some(prior) => prior == reply,
                None => flower_engine::placement::read(before, db)
                    .map_err(err)?
                    .is_some_and(|p| flower_engine::placement::describe(&p) == *reply),
            };
            return Ok((!repeated).then_some((kind, id)));
        }
    }
    let repeated = match kind {
        Kind::Begin => txn::coordinator(before, id).map_err(err)?.is_some(),
        Kind::Prepare => txn::prepared(before, id).map_err(err)?.is_some(),
        Kind::Decide => txn::coordinator(before, id)
            .map_err(err)?
            .is_some_and(|r| r.decision.is_some()),
        Kind::Finish => txn::tombstone(before, id).map_err(err)?.is_some(),
        Kind::Finished => {
            if let (
                Some(prior),
                Applied::Txn {
                    result: Ok(reply), ..
                },
            ) = (txn::coordinator(before, id).map_err(err)?, result)
            {
                let prior = serde_json::to_vec(&prior).map_err(err)?;
                flower_engine::json::parse_value(&prior).map_err(err)? == *reply
            } else {
                false
            }
        }
        _ => false,
    };
    Ok((!repeated).then_some((kind, id)))
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum EventView {
    LoggedV1,
    Applied,
}

async fn events(a: &Archive, c: &Component, after: u64, view: EventView) -> Result<Vec<Event>> {
    use flower_backup::BackupError;
    let mut out = Vec::new();
    if after >= c.target.index {
        return Ok(out);
    }
    for segment in &c.segments {
        for &index in &segment.membership {
            if index > after && index <= c.target.index {
                out.push(Event {
                    index,
                    kind: Kind::Other,
                    id: String::new(),
                });
                if out.len() > 65536 {
                    return Err("too many protocol events; select a closer witness".into());
                }
            }
        }
    }
    if view == EventView::LoggedV1 {
        // Version 1 sealed only the selector. Recover its historical interpretation
        // before checking it against native outcomes and accepting an old plan.
        let driver = a.driver(&c.target.group)?;
        for seg in c
            .segments
            .iter()
            .filter(|s| s.last > after && s.first <= c.target.index)
        {
            for e in driver
                .read_recovery_segment(seg)
                .await
                .map_err(err)?
                .entries
            {
                if e.index > after
                    && e.index <= c.target.index
                    && let ClusterWrite::Batch { items, .. } = e.write
                {
                    for (kind, id) in items.iter().filter_map(event) {
                        if out.len() >= 65536 {
                            return Err("too many protocol events; select a closer witness".into());
                        }
                        out.push(Event {
                            index: e.index,
                            kind,
                            id: id.into(),
                        });
                    }
                }
            }
        }
        out.sort_by_key(|e| e.index);
        return Ok(out);
    }
    let mut observe = |index,
                       before: &flower_engine::storage::ReadTxn,
                       items: &[BatchItem],
                       applied: &[flower_engine::batch::Applied]| {
        if index <= after {
            return Ok(());
        }
        // One Raft batch is indivisible, even when it retries the same command twice.
        let mut batch = std::collections::BTreeSet::new();
        let mut evidence = BatchEvidence::default();
        for (item, result) in items.iter().zip(applied) {
            if let Some((kind, id)) =
                applied_event(&mut evidence, before, item, result).map_err(BackupError::Format)?
                && batch.insert((kind, id))
            {
                if out.len() >= 65536 {
                    return Err(BackupError::Refused(
                        "too many protocol events; select a closer witness".into(),
                    ));
                }
                out.push(Event {
                    index,
                    kind,
                    id: id.into(),
                });
            }
        }
        Ok(())
    };
    let scratch = a.scratch()?;
    a.driver(&c.target.group)?
        .replay_recovery_group(
            &scratch.path().join("group.redb"),
            &c.base,
            &c.segments,
            c.target.index,
            Some(&mut observe),
        )
        .await
        .map_err(err)?;
    out.sort_by_key(|e| e.index);
    Ok(out)
}

pub(super) async fn timeline(a: &Archive, token: &str, g: &str) -> Result<()> {
    let n = token
        .split('.')
        .nth(1)
        .ok_or("expected generation.slot.publication")?
        .parse()
        .map_err(err)?;
    let r = a.record(n).await?;
    if r.token() != token {
        return Err("foreign recovery token".into());
    }
    let current = r.groups.get(g).ok_or("group absent from target")?;
    let (c, log, route, degraded) = if let Some(old) =
        r.bridge.as_ref().and_then(|route| route.get(g))
    {
        match events(a, old, old.base.probe.index, EventView::Applied).await {
            Ok(log) => (old, log, "previous_base", None),
            Err(e) => {
                let log = events(a, current, current.base.probe.index, EventView::Applied)
                    .await
                    .map_err(|current| format!("previous base: {e}; current base: {current}"))?;
                (current, log, "current_base", Some(e))
            }
        }
    } else {
        (
            current,
            events(a, current, current.base.probe.index, EventView::Applied).await?,
            "current_base",
            None,
        )
    };
    let list = log
        .into_iter()
        .map(|e| Ok(json!({"index":e.index,"kind":e.kind,"operation_hash":digest(&e.id)?})))
        .collect::<Result<Vec<_>>>()?;
    print(
        json!({"token":token,"group":g,"uid":c.target.group.uid,"incarnation":c.target.incarnation,"floor":c.floor(),"from":c.base.probe.index,"through":c.target.index,"route":route,"previous_route_error":degraded,"events":list}),
    )
}

pub(super) async fn cut(
    a: &Archive,
    r: &mut Record,
    s: &select::Slice,
    view: EventView,
) -> Result<bool> {
    let source = &r.groups[&s.group];
    let local = events(a, source, source.floor().min(s.through), view).await?;
    if view == EventView::Applied
        && !local
            .iter()
            .any(|e| e.index > s.through && e.kind != Kind::Collect)
    {
        return Ok(false);
    }
    if s.through < source.floor() {
        return Err("transition precedes this witness interval; select an earlier token".into());
    }
    let mut logs = BTreeMap::from([(s.group.clone(), local)]);
    for (g, c) in &r.groups {
        if g != &s.group {
            logs.insert(g.clone(), events(a, c, c.floor(), view).await?);
        }
    }
    let mut pivots = logs[&s.group].iter().filter(|e| {
        matches!(e.kind, Kind::Cutover | Kind::Decide)
            && (e.index == s.through || Some(e.index) == s.through.checked_add(1))
    });
    let pivot = pivots
        .next()
        .ok_or("select immediately before or through a witnessed decision or cutover")?;
    if pivots.next().is_some() {
        return Err("ambiguous protocol event at this boundary".into());
    }
    for (g, log) in &logs {
        if log.iter().filter(|e| e.kind != Kind::Collect).any(|e| {
            e.kind == Kind::Other
                || e.id != pivot.id
                || (matches!(
                    e.kind,
                    Kind::Begin | Kind::Prepare | Kind::Decide | Kind::Finish | Kind::Finished
                ) != (pivot.kind == Kind::Decide))
        }) {
            return Err(format!(
                "{g}: another protocol intersects the decision interval; select a closer witness"
            ));
        }
    }
    for (g, c) in &mut r.groups {
        let log = &logs[g];
        let index = if g == &s.group {
            s.through
        } else if pivot.kind == Kind::Decide {
            // The coordinator cannot decide commit before every prepare. An
            // untouched participant may already be prepared at the lower cut.
            log.iter()
                .find(|e| e.kind == Kind::Prepare)
                .map_or(c.floor(), |e| e.index)
        } else {
            // The source acknowledges its freeze before root advances to
            // Importing. The destination seals the rest before root cuts over.
            let rest = log.iter().find(|e| e.kind == Kind::Rest);
            let seal = log
                .iter()
                .find(|e| e.kind == Kind::Seal && rest.is_none_or(|x| e.index > x.index));
            let freeze = log.iter().find(|e| e.kind == Kind::Freeze);
            freeze.or(seal).map_or(c.floor(), |e| e.index)
        };
        c.target.index = index;
        c.segments.retain(|x| x.first <= index);
    }
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use flower_engine::batch::Head;

    #[test]
    fn timeline_has_one_effective_decision_across_stale_refused_and_repeated_batches() {
        use flower_cluster::statemachine::{Chain, StateMachine};
        use flower_engine::{engine::Engine, storage::GroupStore, txn::Decision};
        let tmp = tempfile::tempdir().unwrap();
        let engine = Engine::new(GroupStore::create(tmp.path().join("group.redb")).unwrap());
        let record = serde_json::from_value(json!({
            "id": "wire", "participants": [], "steps": 0, "results": [], "finished": [],
            "complete": false, "created_ms": 0
        }))
        .unwrap();
        let decide = |id: &str| TxnCommand::Decide {
            id: id.into(),
            decision: Decision::Commit,
            results: vec![],
            reason: None,
            details: None,
            code: None,
        };
        let finished = || TxnCommand::Finished {
            id: "wire".into(),
            groups: vec![],
            commits: vec![],
        };
        let proposals = [
            (TxnCommand::Begin { record }, Head::Entry(0)),
            (decide("wire"), Head::Entry(0)), // fenced stale writer
            (decide("absent"), Head::Entry(2)), // Raft accepted it, the coordinator refused it
            (decide("wire"), Head::Batch { writer: 1, seq: 3 }),
            (decide("wire"), Head::Batch { writer: 1, seq: 4 }), // lost reply
            (finished(), Head::Batch { writer: 1, seq: 5 }),
            (finished(), Head::Batch { writer: 1, seq: 6 }),
        ];
        let mut transitions = Vec::new();
        for (i, (command, follows)) in proposals.into_iter().enumerate() {
            let index = i as u64 + 1;
            let items = [BatchItem::Txn { command }];
            let before = engine.store().begin_read().unwrap();
            let staged = engine.store().begin_staged().unwrap();
            let result = StateMachine::apply_batch_in(
                &engine,
                &staged,
                &items,
                Chain {
                    follows,
                    writer: 1,
                    seq: index,
                    index,
                },
                index,
                index,
            )
            .unwrap();
            staged.commit().unwrap();
            if let Some(result) = result
                && let Some((kind, _)) = applied_event(
                    &mut BatchEvidence::default(),
                    &before,
                    &items[0],
                    &result[0],
                )
                .unwrap()
            {
                transitions.push((index, kind));
            }
        }
        assert_eq!(
            transitions,
            [(1, Kind::Begin), (4, Kind::Decide), (6, Kind::Finished)]
        );
    }

    #[test]
    fn catalog_and_freeze_retries_only_report_the_first_transition_in_a_batch() {
        use flower_cluster::statemachine::{Chain, StateMachine};
        use flower_engine::{engine::Engine, storage::GroupStore};
        let tmp = tempfile::tempdir().unwrap();
        let engine = Engine::new(GroupStore::create(tmp.path().join("group.redb")).unwrap());
        let catalog = BatchItem::Catalog {
            change: CatalogChange::CreatePartition {
                partition: "acct".into(),
                group: "root".into(),
                op: "found".into(),
            },
        };
        let place = |command| BatchItem::Placement {
            db: b"acct".to_vec(),
            command,
        };
        let create = place(PlacementCommand::Create {
            epoch: 1,
            op: "found".into(),
        });
        let freeze = place(PlacementCommand::Freeze {
            epoch: 1,
            op: "move".into(),
        });
        let batches = [
            vec![
                catalog.clone(),
                catalog.clone(),
                create,
                freeze.clone(),
                freeze.clone(),
            ],
            vec![catalog, freeze],
        ];
        let mut transitions = Vec::new();
        for (i, items) in batches.iter().enumerate() {
            let index = i as u64 + 1;
            let before = engine.store().begin_read().unwrap();
            let staged = engine.store().begin_staged().unwrap();
            let follows = if i == 0 {
                Head::Entry(0)
            } else {
                Head::Batch { writer: 1, seq: 1 }
            };
            let outcomes = StateMachine::apply_batch_in(
                &engine,
                &staged,
                items,
                Chain {
                    follows,
                    index,
                    writer: 1,
                    seq: index,
                },
                index,
                index,
            )
            .unwrap()
            .unwrap();
            staged.commit().unwrap();
            let mut evidence = BatchEvidence::default();
            for (item, outcome) in items.iter().zip(&outcomes) {
                if let Some((kind, _)) =
                    applied_event(&mut evidence, &before, item, outcome).unwrap()
                {
                    transitions.push((index, kind));
                }
            }
        }
        assert_eq!(
            transitions,
            [(1, Kind::Other), (1, Kind::Other), (1, Kind::Freeze)]
        );
    }

    #[test]
    fn collecting_receipts_is_local_but_a_mixed_batch_still_needs_joint_projection() {
        let collection = BatchItem::Txn {
            command: TxnCommand::Collect {
                records_before_ms: 10,
                tombstones_before_ms: 20,
                limit: 32,
            },
        };
        let finish = BatchItem::Txn {
            command: TxnCommand::Finished {
                id: "wire".into(),
                groups: vec!["east".into()],
                commits: vec![],
            },
        };
        let batch = |items| ClusterWrite::Batch {
            items,
            follows: Head::Entry(1),
            writer: 1,
            seq: 1,
            proposed_ms: 30,
        };
        assert_eq!(event(&collection), Some((Kind::Collect, "")));
        assert!(!requires_joint_projection(&batch(vec![collection.clone()])));
        assert!(requires_joint_projection(&batch(vec![collection, finish])));
    }
}
