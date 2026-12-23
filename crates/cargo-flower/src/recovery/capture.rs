use flower_backup::driver::capture::{MAX_RANGE_INDEXES, RecoveryRange};
use flower_cluster::types::ClusterWrite;
use flower_engine::batch::BatchItem;
use futures::{StreamExt, TryStreamExt, stream};

use super::*;

pub(super) const FANOUT: usize = 4;
type Probes = BTreeMap<String, RecoveryProbe>;

pub(super) async fn probe(client: &FlowerClient, name: &str) -> Result<RecoveryProbe> {
    live_probe(client, name, false).await
}

async fn live_probe(
    client: &FlowerClient,
    name: &str,
    attest_members: bool,
) -> Result<RecoveryProbe> {
    let options = RequestOptions::default();
    let response = if attest_members {
        client.recovery_attest(name, &options).await
    } else {
        client.recovery_probe(name, &options).await
    }
    .map_err(|e| format!("{name}: {e}"))?;
    require_v2(&response, name, attest_members)?;
    serde_json::from_value(response).map_err(err)
}

fn require_v2(response: &serde_json::Value, name: &str, attest_members: bool) -> Result<()> {
    if response["recovery_protocol"].as_u64() != Some(2)
        || (attest_members && response["members_attested"] != true)
    {
        return Err(format!(
            "{name}: the leader did not confirm recovery protocol v2; upgrade every voter, learner and archive writer before extending coverage"
        ));
    }
    Ok(())
}

async fn sweep(client: &FlowerClient, groups: &BTreeMap<String, GroupId>) -> Result<Probes> {
    stream::iter(groups.keys())
        .map(|g| async move { Ok((g.clone(), probe(client, g).await?)) })
        .buffer_unordered(FANOUT)
        .try_collect()
        .await
}

fn follows(a: &RecoveryProbe, b: &RecoveryProbe) -> Result<()> {
    if a.group != b.group || a.incarnation == 0 || a.incarnation != b.incarnation {
        return Err(format!(
            "{}: observed history or applied index changed incompatibly",
            a.group
        ));
    }
    if a.index > b.index {
        return Err(format!(
            "{}: applied index regressed from {} to {}",
            a.group, a.index, b.index
        ));
    }
    Ok(())
}

/// Check an inclusive dense chain before using either its contents or silence.
pub(super) fn chain(
    p: &RecoveryProbe,
    after: u64,
    through: u64,
    segs: &[RecoverySegment],
) -> Result<()> {
    let mut at = after;
    for s in segs {
        if at.checked_add(1) != Some(s.first)
            || s.first > s.last
            || s.incarnation != p.incarnation
            || s.group != p.group
        {
            return Err(format!(
                "{}: archive gap or foreign history after {at}",
                p.group
            ));
        }
        at = s.last;
    }
    if at < through {
        return Err(format!(
            "{}: archive stops at {at}, needs {through}",
            p.group
        ));
    }
    Ok(())
}

async fn range(
    client: &FlowerClient,
    p: &RecoveryProbe,
    after: u64,
    to: u64,
) -> Result<Vec<RecoverySegment>> {
    if after > to {
        return Err(format!("{}: reversed archive range {after}..{to}", p.group));
    }
    let mut next = after;
    let mut segments = Vec::new();
    while next < to {
        let through = to.min(next.saturating_add(MAX_RANGE_INDEXES));
        let request = RecoveryRange {
            group: p.group.clone(),
            incarnation: p.incarnation,
            after: next,
            through,
        };
        let v = client
            .recovery_archive(&p.group.name, json!(request), &RequestOptions::default())
            .await
            .map_err(|e| format!("{} [{next},{through}]: {e}", p.group))?;
        let batch: Vec<RecoverySegment> = serde_json::from_value(v).map_err(err)?;
        chain(p, next, through, &batch)?;
        if batch.last().map(|s| s.last) != Some(through) {
            return Err("unexpected archive range".into());
        }
        segments.extend(batch);
        if segments.len() > (1 << 16) {
            return Err(format!(
                "{}: archive interval exceeds 65536 segment references; create a new base",
                p.group
            ));
        }
        next = through;
    }
    Ok(segments)
}

#[derive(Clone, Copy, Default)]
enum Origins<'a> {
    #[default]
    None,
    One(&'a str),
    Multiple,
}

impl<'a> Origins<'a> {
    fn has_other(&self, group: &str) -> bool {
        matches!(self, Self::Multiple) || matches!(self, Self::One(seen) if *seen != group)
    }

    fn add(&mut self, group: &'a str) {
        if self.has_other(group) {
            *self = Self::Multiple;
        } else {
            *self = Self::One(group);
        }
    }
}

/// A transaction cut cannot include a later phase on one group while excluding
/// an earlier phase on another. Each phase needs only the first distinct origin
/// and whether a second origin exists.
#[derive(Default)]
struct Phases<'a> {
    included: [Origins<'a>; 5],
    excluded: [Origins<'a>; 5],
}

impl<'a> Phases<'a> {
    fn record(&mut self, group: &'a str, rank: usize, included: bool) -> bool {
        let (others, here) = if included {
            (&self.excluded[..rank], &mut self.included[rank])
        } else {
            (&self.included[rank + 1..], &mut self.excluded[rank])
        };
        if others.iter().any(|seen| seen.has_other(group)) {
            return false;
        }
        here.add(group);
        true
    }
}

#[derive(Default)]
struct Messages<'a> {
    transactions: BTreeMap<String, Phases<'a>>,
    retained_bytes: usize,
}

const MAX_SURVEY_TXN_BYTES: usize = 16 << 20;

impl<'a> Messages<'a> {
    fn phases(&mut self, id: &str) -> Result<&mut Phases<'a>> {
        use std::collections::btree_map::Entry;
        match self.transactions.entry(id.to_owned()) {
            Entry::Occupied(entry) => Ok(entry.into_mut()),
            Entry::Vacant(entry) => {
                let bytes = size_of::<(String, Phases<'a>)>() + id.len();
                if bytes > MAX_SURVEY_TXN_BYTES - self.retained_bytes {
                    return Err(
                        "overlapping transaction survey exceeds 16 MiB; retry capture".into(),
                    );
                }
                self.retained_bytes += bytes;
                Ok(entry.insert(Phases::default()))
            }
        }
    }

    fn observe(&mut self, group: &'a str, write: &ClusterWrite, included: bool) -> Result<()> {
        use flower_engine::txn::TxnCommand;
        if let ClusterWrite::Batch { items, .. } = write {
            for item in items {
                let (id, rank) = match item {
                    BatchItem::Txn {
                        command: TxnCommand::Begin { record },
                    } => (&record.id, 0),
                    BatchItem::Txn {
                        command: TxnCommand::Prepare { record },
                    } => (&record.id, 1),
                    BatchItem::Txn {
                        command: TxnCommand::Decide { id, .. },
                    } => (id, 2),
                    BatchItem::Txn {
                        command: TxnCommand::Finish { id, .. },
                    } => (id, 3),
                    BatchItem::Txn {
                        command: TxnCommand::Finished { id, .. },
                    } => (id, 4),
                    BatchItem::Txn { .. }
                    | BatchItem::Catalog { .. }
                    | BatchItem::Placement { .. } => {
                        return Err(format!(
                            "{group}: waiting for a stable topology or control collection"
                        ));
                    }
                    _ => continue,
                };
                if !self.phases(id)?.record(group, rank, included) {
                    return Err(format!(
                        "{group}: overlapping transaction dependency; retry"
                    ));
                }
            }
        }
        Ok(())
    }
}

fn needs_full_replay(
    write: &ClusterWrite,
    catalog: &flower_engine::catalog::Catalog,
    displaced: Option<&receipt::Displaced>,
) -> bool {
    use flower_engine::txn::TxnCommand;
    match write {
        ClusterWrite::Patch { .. } | ClusterWrite::MultiPatch { .. } => false,
        ClusterWrite::Batch { items, .. } => items.iter().any(|i| {
            if let BatchItem::Txn {
                command: TxnCommand::Begin { record },
            } = i
            {
                return receipt::requires_replay(record, catalog, displaced);
            }
            matches!(
                i,
                BatchItem::Catalog { .. }
                    | BatchItem::Placement { .. }
                    | BatchItem::Staging { .. }
                    | BatchItem::Txn {
                        command: TxnCommand::Collect { .. } | TxnCommand::DrainReceipts { .. }
                    }
            )
        }),
        _ => true,
    }
}

/// Compare identities for the actual dependencies of this publication. Under an
/// unchanged topology the previous route is a prefix of each new group route,
/// so a single inventory also verifies the preceding publication's commitment.
async fn route_versions(
    a: &Archive,
    groups: &BTreeMap<String, Component>,
    previous: Option<&Record>,
) -> Result<(String, String)> {
    let mut current = BTreeMap::new();
    let mut prefix = BTreeMap::new();
    for (name, c) in groups {
        let driver = a.driver(&c.target.group)?;
        let mut objects = driver
            .recovery_fingerprints(&c.base, &c.segments)
            .await
            .map_err(|e| format!("{name}: {e}"))?;
        current.insert(name, digest(&objects)?);
        if let Some(old) = previous.and_then(|r| r.groups.get(name)) {
            for seg in c.segments.iter().skip(old.segments.len()) {
                objects.remove(&seg.object);
            }
            prefix.insert(name, digest(&objects)?);
        }
    }
    Ok((digest(&current)?, digest(&prefix)?))
}

async fn collect(
    a: &Archive,
    client: &FlowerClient,
    clock_error_ms: Option<u64>,
    previous: Option<&Record>,
    point: Option<String>,
) -> Result<Record> {
    let root = probe(client, "root").await?;
    if let Some(old) = previous {
        follows(
            &old.groups
                .get("root")
                .ok_or("missing archived root")?
                .target,
            &root,
        )?;
    }
    let groups = configured_groups(&root)?;
    // An inherited base needs a fleet attestation before its first fenced increment.
    if point.is_none() && previous.is_some_and(|r| !r.fenced_writers) {
        stream::iter(groups.keys())
            .map(|name| live_probe(client, name, true))
            .buffer_unordered(FANOUT)
            .try_collect::<Vec<_>>()
            .await?;
    }
    let mut components: BTreeMap<String, Component> = BTreeMap::new();
    for (name, id) in &groups {
        if point.is_none()
            && let Some(old) = previous.and_then(|r| r.groups.get(name))
            && old.target.group == *id
        {
            components.insert(name.clone(), old.clone());
            continue;
        }
        // A newly created group can have a different leader or deployment.
        let observed = probe(client, name).await?;
        if let Some(old) = previous.and_then(|r| r.groups.get(name))
            && old.target.group == observed.group
            && old.target.incarnation == observed.incarnation
        {
            follows(&old.target, &observed)?;
        }
        let v = client
            .recovery_base(name, &RequestOptions::default())
            .await
            .map_err(|e| format!("{name}: {e}"))?;
        require_v2(&v, name, true)?;
        let base: RecoveryBase = serde_json::from_value(v).map_err(err)?;
        follows(&observed, &base.probe)?;
        if base.probe.group != *id {
            return Err(format!("{name}: group replaced during base capture"));
        }
        components.insert(
            name.clone(),
            Component {
                floor: Some(base.probe.index),
                target: base.probe.clone(),
                base,
                segments: vec![],
            },
        );
    }
    let common_anchor = point.is_none()
        && previous.is_some_and(|p| {
            p.groups.len() == groups.len()
                && p.groups
                    .iter()
                    .all(|(g, c)| groups.get(g) == Some(&c.target.group))
        });
    let start = now()?;
    let low = sweep(client, &groups).await?;
    let low_done = now()?;
    // Give a quiet deployment a representable UTC interval even on loopback.
    // No leader, mutex or admission permit is held during the observation.
    if let Some(error) = clock_error_ms {
        tokio::time::sleep(Duration::from_millis(
            error.saturating_mul(2).saturating_add(4).min(100),
        ))
        .await;
    }
    let mid = sweep(client, &groups).await?;
    let high_start = now()?;
    let high = sweep(client, &groups).await?;
    let end = now()?;
    for p in [&low["root"], &mid["root"], &high["root"]] {
        if configured_groups(p)? != groups {
            return Err("catalog group lifecycle changed across capture; retry".into());
        }
    }
    let moving = groups
        .keys()
        .filter(|g| low[*g].index != high[*g].index)
        .count();
    let at_boundary = groups.keys().all(|g| low[g].index == mid[g].index)
        || groups.keys().all(|g| mid[g].index == high[g].index);
    let mut witness = BTreeMap::new();
    let mut messages = Messages::default();
    // Incremental validation requires native retry bindings and ownership evidence.
    let mut full_replay = !common_anchor
        || previous.is_none_or(|r| {
            !r.native_receipts_checked
                || r.receipt_forms
                    .as_ref()
                    .is_none_or(|f| !f.ownership_checked)
        });
    let catalog = mid["root"].catalog.as_ref().ok_or("missing root catalog")?;
    let displaced = previous.and_then(|r| r.displaced_receipts.as_ref());
    let mut forms = previous
        .and_then(|r| r.receipt_forms.clone())
        .unwrap_or_default();
    for (name, c) in &mut components {
        let (l, m, h) = (&low[name], &mid[name], &high[name]);
        follows(&c.target, l)?;
        follows(l, m)?;
        follows(m, h)?;
        if !m.learners.is_empty() {
            return Err(format!("{name}: learner membership unsupported"));
        }
        let data = range(client, m, c.target.index, m.index).await?;
        let tail = range(client, m, m.index, h.index).await?;
        let proof: Vec<_> = data
            .iter()
            .filter(|s| s.last > l.index)
            .chain(&tail)
            .cloned()
            .collect();
        let driver = a.driver(&m.group)?;
        for seg in data.iter().chain(&tail) {
            let decoded = driver
                .read_recovery_segment(seg)
                .await
                .map_err(|e| format!("{name}: {e}"))?;
            full_replay |= seg.membership.iter().any(|&i| i <= m.index);
            if moving > 1 && !at_boundary && seg.membership.iter().any(|&i| i > l.index) {
                return Err(format!(
                    "{name}: membership changed during overlapping observations"
                ));
            }
            for entry in decoded.entries {
                let included = entry.index <= m.index;
                if included && !full_replay {
                    full_replay = needs_full_replay(&entry.write, catalog, displaced)
                        || forms.observe(&entry.write)?;
                }
                if moving > 1 && !at_boundary && entry.index > l.index {
                    messages.observe(name, &entry.write, included)?;
                }
            }
        }
        c.segments.extend(data);
        c.floor = Some(if common_anchor {
            c.target.index
        } else {
            m.index
        });
        c.target = m.clone();
        witness.insert(
            name.clone(),
            Witness {
                low: l.index,
                high: h.index,
                proof,
            },
        );
    }
    let stable_utc = clock_error_ms.and_then(|error| {
        if moving != 0 || !(start <= low_done && low_done <= high_start && high_start <= end) {
            return None;
        }
        let from = low_done.checked_add(error)?.checked_add(1)?;
        let to = high_start.checked_sub(error)?.checked_sub(1)?;
        (from <= to).then_some((from, to))
    });
    let mut gaps_before = BTreeMap::new();
    let mut bridge = None;
    if let Some(prev) = previous {
        for (g, old) in &prev.groups {
            match components.get(g) {
                None => {
                    gaps_before.insert(g.clone(), "group retired between observations".into());
                }
                Some(c)
                    if c.target.group != old.target.group
                        || c.target.incarnation != old.target.incarnation =>
                {
                    gaps_before.insert(
                        g.clone(),
                        "group identity changed between observations".into(),
                    );
                }
                _ => {}
            }
        }
        for g in components.keys().filter(|g| !prev.groups.contains_key(*g)) {
            gaps_before.insert(g.clone(), "group created between observations".into());
        }
        // Preserve the tail between the last survey and each newly pinned
        // full base. A genuine old gap must not invalidate the new base.
        if point.is_some() && gaps_before.is_empty() {
            let mut older = BTreeMap::new();
            for (g, c) in &components {
                let old = &prev.groups[g];
                let link = async {
                    let mut segs =
                        range(client, &c.target, old.target.index, c.base.probe.index).await?;
                    let driver = a.driver(&c.target.group)?;
                    for segment in &segs {
                        driver.read_recovery_segment(segment).await.map_err(err)?;
                    }
                    let mut route = old.clone();
                    route.segments.append(&mut segs);
                    route.segments.extend_from_slice(&c.segments);
                    route.floor = Some(old.target.index);
                    route.target = c.target.clone();
                    Ok::<_, String>(route)
                }
                .await;
                match link {
                    Ok(route) => {
                        older.insert(g.clone(), route);
                    }
                    Err(e) => {
                        gaps_before.insert(g.clone(), e);
                    }
                }
            }
            if older.len() == components.len() {
                bridge = Some(older);
            }
        }
    }
    let mut r = Record {
        version: 1,
        slot: previous
            .map_or(Some(1), |r| r.slot.checked_add(1))
            .ok_or("recovery sequence exhausted")?,
        publication: new_id(),
        generation: a.generation.clone(),
        point,
        observed_from_ms: start,
        observed_to_ms: end,
        stable_utc,
        clock_error_ms,
        groups: components,
        witness,
        bridge,
        displaced_receipts: displaced.cloned(),
        native_receipts_checked: true,
        fenced_writers: true,
        receipt_forms: Some(forms),
        component_versions: None,
        gaps_before,
    };
    if let Some(route) = &r.bridge
        && let Err(reason) = select::verify_components(a, route).await
    {
        r.gaps_before.insert("previous_route".into(), reason);
        r.bridge = None;
    }
    let predecessor = previous.filter(|_| common_anchor);
    let (version, inherited) = route_versions(a, &r.groups, predecessor).await?;
    full_replay |= predecessor.and_then(|p| p.component_versions.as_ref()) != Some(&inherited);
    if full_replay {
        let layout = select::validation_layout(&r)?;
        let dir = a.scratch()?;
        a.materialize(&r, &layout, dir.path()).await?;
        let (forms, displaced) = receipt::Forms::from_images(dir.path(), &layout)?;
        r.receipt_forms = Some(forms);
        r.displaced_receipts = displaced;
    } else if let Some(prev) = predecessor {
        // Authenticate the additions between the two store-version observations.
        for (name, c) in &r.groups {
            let driver = a.driver(&c.target.group)?;
            for seg in &c.segments[prev.groups[name].segments.len()..] {
                driver.read_recovery_segment(seg).await.map_err(err)?;
            }
        }
    }
    select::verify_witness(a, &r).await?;
    if route_versions(a, &r.groups, None).await?.0 != version {
        return Err("archive objects changed during certification; retry".into());
    }
    r.component_versions = Some(version);
    Ok(r)
}

pub(super) async fn publish(a: &Archive, online: &Online, point: Option<String>) -> Result<Record> {
    for _ in 0..5 {
        if let Some(name) = &point
            && let Some((r, _)) = a.bound_point(name).await?
        {
            select::verify_publication(a, &r).await?;
            return Ok(r);
        }
        let slots = a.store.slots().await.map_err(err)?;
        if let Some(name) = &point
            && let Some((r, _)) = a.legacy_point(name, &slots).await?
        {
            select::verify_publication(a, &r).await?;
            return Ok(r);
        }
        let previous = match slots.last() {
            Some(&n) => Some(a.record(n).await?),
            None => None,
        };
        if previous.is_none() && point.is_none() {
            return Err("create an initial named point first".into());
        }
        let client = client(&online.endpoint, online.admin_token.clone())?;
        let record = collect(
            a,
            &client,
            online.clock_error_ms,
            previous.as_ref(),
            point.clone(),
        )
        .await?;
        if a.append_publication(&record).await? {
            return Ok(record);
        }
    }
    Err("concurrent collectors advanced the stream five times; retry".into())
}

/// Keep the last authenticated prefix in the running collector. Competing
/// operators still arbitrate at a conditional slot create. Storage errors
/// discard this cache, so a response lost after publication is rediscovered.
pub(super) async fn watch(
    a: &Archive,
    online: &Online,
    interval_ms: u64,
    base_ms: u64,
) -> Result<()> {
    let mut previous: Option<Record> = None;
    let cadence = Duration::from_millis(base_ms);
    let mut next_base: Option<(std::time::Instant, Duration)> = None;
    let client = client(&online.endpoint, online.admin_token.clone())?;
    loop {
        let attempt = async {
            if previous.is_none() {
                next_base = None;
                let slots = a.store.slots().await.map_err(err)?;
                for slot in slots.into_iter().rev() {
                    let r = a.record(slot).await?;
                    if previous.is_none() {
                        previous = Some(r.clone());
                    }
                    if let Some(name) = &r.point {
                        match a.bound_point(name).await? {
                            Some((bound, _)) if bound.slot != slot => {
                                return Err(format!(
                                    "slot {slot} conflicts with the binding for {name}"
                                ));
                            }
                            Some(_) => (),
                            None => {
                                a.bind_existing_point(name, slot).await?;
                            }
                        }
                        next_base = now()?.checked_sub(r.observed_to_ms).map(|age| {
                            (
                                std::time::Instant::now(),
                                cadence.saturating_sub(Duration::from_millis(age)),
                            )
                        });
                        break;
                    }
                }
            }
            let point = next_base
                .is_none_or(|(start, delay)| start.elapsed() >= delay)
                .then(new_id);
            let record =
                collect(a, &client, online.clock_error_ms, previous.as_ref(), point).await?;
            if !a.append_publication(&record).await? {
                return Err("another collector published first".into());
            }
            Ok::<_, String>(record)
        }
        .await;
        match attempt {
            Ok(r) => {
                print(r.summary())?;
                if r.point.is_some() {
                    next_base = Some((std::time::Instant::now(), cadence));
                }
                previous = Some(r);
            }
            Err(e) => {
                previous = None;
                eprintln!("coverage blocked: {e}");
            }
        }
        tokio::select! { _=tokio::signal::ctrl_c()=>return Ok(()), _=tokio::time::sleep(Duration::from_millis(interval_ms))=>{}}
    }
}

#[cfg(test)]
mod tests {
    use super::{MAX_SURVEY_TXN_BYTES, Messages, Phases};

    #[test]
    fn a_full_survey_can_finish_tracking_an_existing_transaction() {
        let mut messages = Messages::default();
        messages.phases("wire").unwrap();
        messages.retained_bytes = MAX_SURVEY_TXN_BYTES;
        assert!(messages.phases("wire").is_ok());
        assert!(messages.phases("next").is_err());
        assert_eq!(messages.transactions.len(), 1);
    }

    #[test]
    fn bounded_phase_tracking_matches_pairwise_dependencies() {
        let mut events = Vec::new();
        for group in ["root", "east", "west"] {
            for rank in 0..5 {
                for inside in [false, true] {
                    events.push((group, rank, inside));
                }
            }
        }
        for a in &events {
            for b in &events {
                for c in &events {
                    let schedule = [*a, *b, *c];
                    let consistent = !schedule.iter().any(|(g, rank, inside)| {
                        *inside
                            && schedule.iter().any(|(other, before, included)| {
                                !included && other != g && before < rank
                            })
                    });
                    let mut phases = Phases::default();
                    assert_eq!(
                        schedule
                            .into_iter()
                            .all(|(g, rank, inside)| phases.record(g, rank, inside)),
                        consistent
                    );
                }
            }
        }
    }
}
