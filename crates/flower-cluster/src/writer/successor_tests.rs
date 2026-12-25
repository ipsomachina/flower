//! Exercise successor preparation at exact boundaries, with a real Raft apply
//! and explicitly advanced writer turns instead of timing interleaved clients.

use super::*;
use crate::network::{InProcessFactory, Registry};
use crate::node::Node;
use crate::types::ResponseOutcome;
use crate::wasm::WasmFactory;
use flower_engine::retention::{Retention, RetentionCommand};
use std::collections::BTreeSet;

fn group(seq: u64) -> Group {
    Group {
        seq,
        follows: Head::Entry(0),
        proposed_ms: now_ms(),
        items: Vec::new(),
        bytes: 0,
        jobs: Vec::new(),
        chunks: 0,
        on_predecessor: true,
        doomed: false,
        full: false,
        trace: tracing::Span::none(),
        preparing: Duration::ZERO,
        began: Instant::now(),
        snapshots: telemetry::snapshot_activity(),
    }
}

async fn resolve(writer: &mut Writer, group: Group, pending: &mut VecDeque<Queued>) {
    let mut flight = writer.submit(group, pending.len()).await.unwrap();
    let result = (&mut flight.receiver).await;
    writer.resolve(flight, result.map_err(|_| ()), &mut None, pending);
}

#[tokio::test]
async fn panicking_join_preserves_prefix_and_moved_head_retries_it_before_arrival() {
    let dir = tempfile::tempdir().unwrap();
    let registry = Registry::new();
    let node = Node::open(
        1,
        dir.path(),
        Arc::new(openraft::Config::default()),
        InProcessFactory::new(registry.clone()),
        Arc::new(WasmFactory::default()),
    )
    .await
    .unwrap();
    registry.register(1, node.raft().clone());
    node.initialize(BTreeSet::from([1])).await.unwrap();
    node.raft()
        .wait(Some(Duration::from_secs(10)))
        .current_leader(1, "single member elected")
        .await
        .unwrap();
    let (handle, mut writer, mut receiver) = WriterHandle::channel(
        node.engine().clone(),
        node.raft().clone(),
        Default::default(),
        Default::default(),
        Reporting {
            marks: node.logs().commit_marks(),
            observer: node.logs().observer(),
        },
    );
    let handle = Arc::new(handle);
    let prefix = |db: &'static [u8]| {
        let handle = handle.clone();
        tokio::spawn(async move {
            let mut turns = 0;
            handle
                .submit(None, move |_| {
                    turns += 1;
                    Ok(Prepared::Propose(
                        BatchItem::Retention {
                            db: db.to_vec(),
                            command: RetentionCommand::Rotate {
                                epoch_ms: None,
                                keep_epochs: 2,
                            },
                        },
                        turns,
                    ))
                })
                .await
        })
    };
    let original = prefix(b"a");
    let mut pending = VecDeque::from([Queued::new(receiver.recv().await.unwrap())]);
    pending[0].attempts = WRITE_ATTEMPTS - 1;
    let mut ready = group(1);
    writer
        .prepare_chunk(&mut ready, PreparationBase::Current, &mut pending)
        .await;
    let broken = tokio::spawn({
        let handle = handle.clone();
        async move {
            handle
                .submit::<(), _>(None, |_| panic!("injected preparation panic"))
                .await
        }
    });
    pending.push_back(Queued::new(receiver.recv().await.unwrap()));
    writer.join_successor(&mut ready, &mut pending).await;
    assert!(matches!(broken.await.unwrap(), Err(NodeError::Fatal(_))));
    assert!(pending.is_empty());
    assert_eq!(ready.jobs[0].attempts, WRITE_ATTEMPTS - 1);
    assert!(!original.is_finished());
    resolve(&mut writer, ready, &mut pending).await;
    let committed = original.await.unwrap().unwrap();
    assert_eq!(
        committed.note, 1,
        "the intact prefix was submitted directly"
    );
    assert!(matches!(
        committed.response.unwrap().outcome,
        ResponseOutcome::Value(_)
    ));

    let changed = prefix(b"b");
    pending.push_back(Queued::new(receiver.recv().await.unwrap()));
    let mut ready = group(2);
    writer
        .prepare_chunk(&mut ready, PreparationBase::Current, &mut pending)
        .await;
    // A data entry outside the writer intervenes after prefix preparation.
    node.raft()
        .client_write(ClusterWrite::Incarnation {
            incarnation: 1,
            proposed_ms: now_ms(),
        })
        .await
        .unwrap();
    let arrival = tokio::spawn({
        let handle = handle.clone();
        async move {
            handle
                .submit(None, move |engine| {
                    let staged = Retention::read(&engine.snapshot().unwrap(), b"b").unwrap();
                    Ok(Prepared::Answer(staged.is_some()))
                })
                .await
        }
    });
    pending.push_back(Queued::new(receiver.recv().await.unwrap()));
    writer.join_successor(&mut ready, &mut pending).await;
    assert_eq!(pending.len(), 1);
    assert!(!arrival.is_finished());
    resolve(&mut writer, ready, &mut pending).await;
    assert_eq!(writer.counters.stats().stale, 1);
    assert_eq!(pending.len(), 2);

    let mut fresh = group(3);
    writer
        .prepare_chunk(&mut fresh, PreparationBase::Current, &mut pending)
        .await;
    resolve(&mut writer, fresh, &mut pending).await;
    let committed = changed.await.unwrap().unwrap();
    assert_eq!(
        committed.note, 2,
        "prefix was prepared again on the new head"
    );
    assert!(matches!(
        committed.response.unwrap().outcome,
        ResponseOutcome::Value(_)
    ));
    let observed = arrival.await.unwrap().unwrap();
    assert!(observed.note, "arrival saw the prefix's staged write");
    assert!(observed.response.is_none());
    assert_eq!(writer.counters.stats().writes, 2);
    drop((handle, writer, receiver));
    node.shutdown().await.unwrap();
}

#[test]
fn successor_wait_only_grows_a_small_unblocked_successor() {
    let mut group = group(1);
    let setting = AtomicU16::new(500);
    let wait = Some(Duration::from_micros(500));
    assert_eq!(group.successor_wait(&setting, 0, false), None);
    let item = BatchItem::Retention {
        db: b"a".to_vec(),
        command: RetentionCommand::Rotate {
            epoch_ms: None,
            keep_epochs: 2,
        },
    };
    group.items.push(item.clone());
    group.bytes = item.len();
    assert_eq!(group.successor_wait(&setting, 0, false), wait);
    assert_eq!(group.successor_wait(&setting, 1, false), wait);
    assert_eq!(group.successor_wait(&setting, 2, false), None);
    assert_eq!(group.successor_wait(&setting, 0, true), None);
    assert_eq!(group.successor_wait(&AtomicU16::new(0), 0, false), None);
    group.on_predecessor = false;
    assert_eq!(group.successor_wait(&setting, 0, false), None);
    group.on_predecessor = true;
    group.full = true;
    assert_eq!(group.successor_wait(&setting, 0, false), None);
    group.full = false;
    group.bytes = JOIN_PREFIX_BYTES;
    group.items.resize(JOIN_PREFIX_ITEMS, item.clone());
    assert_eq!(group.successor_wait(&setting, 0, false), wait);
    group.bytes += 1;
    assert_eq!(group.successor_wait(&setting, 0, false), None);
    group.bytes -= 1;
    group.items.push(item);
    assert_eq!(group.successor_wait(&setting, 0, false), None);
}
