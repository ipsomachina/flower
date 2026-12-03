use super::*;
use flower_engine::catalog::PartitionStatus;
use std::io::{Read, Write};

#[derive(clap::Args, Debug, Serialize)]
#[command(group(clap::ArgGroup::new("target").args(["point","token","latest","at_ms","at_utc"]).required(true)))]
pub(super) struct Target {
    #[arg(long)]
    point: Option<String>,
    #[arg(long)]
    token: Option<String>,
    #[arg(long)]
    latest: bool,
    /// UTC Unix milliseconds. Ambiguous dates return candidate tokens.
    #[arg(long)]
    at_ms: Option<u64>,
    /// Civil time in RFC 3339 with Z or an explicit offset; millisecond precision.
    #[arg(long)]
    at_utc: Option<String>,
    /// Exclude an identified entry and the rest of that group's suffix.
    #[arg(long, conflicts_with = "through")]
    before: Option<String>,
    /// Include this specific group@index within the selected archive.
    #[arg(long)]
    through: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub(super) struct Slice {
    pub(super) group: String,
    pub(super) through: u64,
}

/// Keep only the UTC bracket and a commitment to the target vector while
/// scanning history. Catalogs, segments and recovery proofs remain on disk.
struct IndexEntry {
    slot: u64,
    token: String,
    observed_from_ms: u64,
    observed_to_ms: u64,
    stable_utc: Option<(u64, u64)>,
    clock_error_ms: Option<u64>,
    cut: String,
}

impl IndexEntry {
    fn new(record: Record) -> Result<Self> {
        // An applied index in one group incarnation identifies its catalog and membership.
        let targets: Vec<_> = record
            .groups
            .values()
            .map(|c| (&c.target.group, c.target.incarnation, c.target.index))
            .collect();
        Ok(Self {
            cut: digest(&targets)?,
            token: record.token(),
            slot: record.slot,
            observed_from_ms: record.observed_from_ms,
            observed_to_ms: record.observed_to_ms,
            stable_utc: record.stable_utc,
            clock_error_ms: record.clock_error_ms,
        })
    }

    fn token(&self) -> &str {
        &self.token
    }
}

fn select<'a>(records: &'a [IndexEntry], target: &Target) -> Result<&'a IndexEntry> {
    let latest = records.last().ok_or("no published recovery targets")?;
    if let Some(token) = &target.token {
        return records
            .iter()
            .find(|r| r.token() == token)
            .ok_or_else(|| format!("unavailable recovery token {token}"));
    }
    let at = match (&target.at_utc, target.at_ms) {
        (Some(t), None) => utc_ms(t)?,
        (None, Some(v)) => v,
        _ => return Err("select one date or token".into()),
    };
    let mut exact = Vec::new();
    for r in records {
        if r.stable_utc.is_some_and(|(lo, hi)| lo <= at && at <= hi) {
            exact.push(r);
        }
    }
    for pair in records.windows(2) {
        let (p, r) = (&pair[0], &pair[1]);
        if p.slot.checked_add(1) != Some(r.slot) || p.cut != r.cut {
            continue;
        }
        if let (Some(a), Some(b)) = (p.clock_error_ms, r.clock_error_ms)
            && p.observed_to_ms.saturating_add(a) < at
            && at < r.observed_from_ms.saturating_sub(b)
        {
            exact.push(r);
        }
    }
    let mut watermark = 0;
    let mut regressed = false;
    for r in records {
        if let Some(error) = r.clock_error_ms {
            let end = r.observed_to_ms.saturating_add(error);
            if end < r.observed_from_ms.saturating_sub(error)
                || r.observed_from_ms.saturating_add(error) < watermark
                || end < watermark
            {
                regressed = true;
            }
            watermark = watermark.max(r.observed_to_ms.saturating_sub(error));
        }
    }
    if let Some(&first) = exact.first()
        && !regressed
        && exact.iter().all(|r| r.cut == first.cut)
        && records.iter().all(|r| {
            r.cut == first.cut
                || r.clock_error_ms.is_none_or(|error| {
                    at < r.observed_from_ms.saturating_sub(error)
                        || at > r.observed_to_ms.saturating_add(error)
                })
        })
    {
        return Ok(first);
    }
    // Report the closest witnessed positions on both sides. A wall clock may
    // regress; a tie or a gap never silently picks an earlier full backup.
    let mut before = None;
    let mut after = None;
    let mut inside = Vec::new();
    let mut unbounded = 0;
    for r in records {
        let Some(error) = r.clock_error_ms else {
            unbounded += 1;
            continue;
        };
        let start = r.observed_from_ms.saturating_sub(error);
        let end = r.observed_to_ms.saturating_add(error);
        if end < at {
            if before.is_none_or(|(time, _)| end >= time) {
                before = Some((end, r.token()));
            }
        } else if start > at {
            if after.is_none_or(|(time, _)| start < time) {
                after = Some((start, r.token()));
            }
        } else {
            inside.push(r.token());
        }
    }
    let reason = if regressed {
        "collector UTC bounds regressed"
    } else if unbounded == 0 && inside.is_empty() && (before.is_none() || after.is_none()) {
        "outside the observed UTC window"
    } else {
        "ambiguous or unwitnessed instant"
    };
    Err(format!(
        "UTC millisecond {at}: {reason}; select --token explicitly: {}",
        json!({"before":before.map(|(_, token)| token),"overlapping":inside,"after":after.map(|(_, token)| token),"unbounded_observations":unbounded,"oldest":records[0].token(),"latest":latest.token()})
    ))
}

fn layout(
    r: &Record,
    peers: BTreeMap<u64, String>,
    operation: String,
    plan_digest: String,
) -> Result<Replacement> {
    let groups = r
        .groups
        .values()
        .map(|c| {
            if !c.target.learners.is_empty() {
                return Err(format!(
                    "{}: learner membership unsupported",
                    c.target.group
                ));
            }
            Ok(GroupLayout {
                group: c.target.group.clone(),
                voters: c.target.voters.iter().copied().collect(),
            })
        })
        .collect::<Result<Vec<_>>>()?;
    let plan = Replacement {
        operation,
        plan_digest,
        peers,
        groups,
    };
    plan.validate()?;
    Ok(plan)
}

pub(super) fn validation_layout(r: &Record) -> Result<Replacement> {
    let root = r.groups.get("root").ok_or("missing root")?;
    let mut peers = BTreeMap::new();
    for (i, &id) in root.target.voters.iter().enumerate() {
        let port = u16::try_from(i + 1).map_err(err)?;
        peers.insert(id, format!("127.0.0.1:{port}"));
    }
    layout(r, peers, new_id(), digest(r)?)
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Route {
    CurrentBase,
    PreviousBase,
}

/// A sliced plan binds the chosen full base and every group's inclusive
/// position. A later installer must reproduce that exact recipe.
#[derive(Debug, Serialize, Deserialize)]
pub(super) struct Projection {
    route: Route,
    positions: BTreeMap<String, u64>,
}

impl Projection {
    fn new(route: Route, r: &Record) -> Self {
        Self {
            route,
            positions: r
                .groups
                .iter()
                .map(|(g, c)| (g.clone(), c.target.index))
                .collect(),
        }
    }

    async fn apply(&self, a: &Archive, r: &mut Record, s: Option<&Slice>) -> Result<()> {
        if self.route == Route::PreviousBase {
            r.groups = r
                .bridge
                .take()
                .ok_or("restore plan's preceding base route is missing")?;
        }
        if self.positions.len() != r.groups.len()
            || s.is_some_and(|s| self.positions.get(&s.group) != Some(&s.through))
        {
            return Err("unbound group or target in sealed projection".into());
        }
        for (name, c) in &mut r.groups {
            let at = *self
                .positions
                .get(name)
                .ok_or("group missing from sealed projection")?;
            if !(c.base.probe.index..=c.target.index).contains(&at) {
                return Err(format!(
                    "{name}: sealed position {at} outside the archived route"
                ));
            }
            if s.is_none() && at != c.target.index {
                return Err(format!("{name}: full point disagrees with sealed position"));
            }
            capture::chain(&c.target, c.base.probe.index, c.target.index, &c.segments)?;
            // The plan attests the decision from this exact route. Authenticate
            // the excluded suffix used in its proof. Installation replays and
            // authenticates the included prefix without resolving a new target.
            let driver = a.driver(&c.target.group)?;
            for seg in c.segments.iter().filter(|seg| seg.last > at) {
                if seg
                    .membership
                    .iter()
                    .any(|&i| i > at && i <= c.target.index)
                {
                    return Err(format!(
                        "{name}: sealed projection omits a membership change"
                    ));
                }
                driver.read_recovery_segment(seg).await.map_err(err)?;
            }
            c.target.index = at;
            c.segments.retain(|seg| seg.first <= at);
        }
        Ok(())
    }
}

/// V1 recorded a selector without its resolved vector. Storage availability
/// must never decide its meaning at install time. Check every historical
/// route whose immutable index bounds could have satisfied the selector.
async fn restore_v1_slice(a: &Archive, r: &mut Record, s: &Slice) -> Result<()> {
    let mut verified: Option<Record> = None;
    for (route, groups) in std::iter::once(&r.groups)
        .chain(r.bridge.as_ref())
        .enumerate()
    {
        if !groups
            .get(&s.group)
            .is_some_and(|c| (c.base.probe.index..=c.target.index).contains(&s.through))
        {
            continue;
        }
        let mut candidate = r.clone();
        candidate.groups = groups.clone();
        if route > 0 {
            candidate.bridge = None;
        }
        let mut historical = candidate.clone();
        project_base(a, &mut historical, s, transition::EventView::LoggedV1).await?;
        project_base(a, &mut candidate, s, transition::EventView::Applied).await?;
        let positions = candidate.positions();
        if historical.positions() != positions
            || verified
                .as_ref()
                .is_some_and(|prior| prior.positions() != positions)
        {
            return Err("historical projection disagrees with applied recovery positions".into());
        }
        verified.get_or_insert(candidate);
    }
    *r = verified.ok_or("no archived route contains this selector")?;
    Ok(())
}

async fn project_base(
    a: &Archive,
    r: &mut Record,
    s: &Slice,
    view: transition::EventView,
) -> Result<()> {
    let c = r
        .groups
        .get_mut(&s.group)
        .ok_or("unknown group for selected prefix")?;
    if s.through < c.base.probe.index || s.through > c.target.index {
        return Err(format!(
            "{}: index {} outside base {} through {}",
            s.group, s.through, c.base.probe.index, c.target.index
        ));
    }
    if view == transition::EventView::Applied && s.through == c.target.index {
        return Ok(());
    }
    let driver = a.driver(&c.target.group)?;
    let mut joint = false;
    for segment in c.segments.iter().filter(|x| x.last > s.through) {
        if segment
            .membership
            .iter()
            .any(|&i| i > s.through && i <= c.target.index)
        {
            return Err(format!(
                "{}: prefix would omit a membership change",
                s.group
            ));
        }
        let decoded = driver.read_recovery_segment(segment).await.map_err(err)?;
        if decoded.entries.iter().any(|e| {
            e.index > s.through
                && e.index <= c.target.index
                && transition::requires_joint_projection(&e.write)
        }) {
            joint = true;
        }
    }
    if joint && transition::cut(a, r, s, view).await? {
        return Ok(());
    }
    let c = r
        .groups
        .get_mut(&s.group)
        .ok_or("unknown group for selected prefix")?;
    c.target.index = s.through;
    c.segments.retain(|x| x.first <= s.through);
    if r.groups["root"]
        .target
        .catalog
        .as_ref()
        .is_some_and(|catalog| {
            catalog
                .partitions
                .values()
                .any(|p| p.status == PartitionStatus::Moving)
        })
    {
        return Err("select a witnessed token during a partition move".into());
    }
    Ok(())
}

async fn available_edge<'a>(
    a: &Archive,
    entries: impl Iterator<Item = &'a IndexEntry>,
    audited: &mut Audited,
    gaps: &mut Vec<String>,
) -> Option<String> {
    for entry in entries {
        let checked = async {
            let r = a.record(entry.slot).await?;
            if r.token() != entry.token {
                return Err("publication changed during coverage scan".into());
            }
            audited.certified(a, &r).await
        }
        .await;
        match checked {
            Ok(_) => return Some(entry.token.clone()),
            Err(e) => {
                let reason = format!("{}: {e}", entry.token);
                if !gaps.contains(&reason) {
                    gaps.push(reason);
                }
            }
        }
    }
    None
}

struct PlanRequest {
    peers: BTreeMap<u64, String>,
    requested: Value,
    operation: String,
}

/// Reconstruct the exact operation committed by the locator's digest.
async fn recipe(
    a: &Archive,
    source: &Record,
    record_digest: &str,
    slice: Option<&Slice>,
    request: &PlanRequest,
    route: Route,
) -> Result<(Record, Plan)> {
    let mut selected = source.clone();
    if route == Route::PreviousBase {
        selected.groups = selected.bridge.take().ok_or("no previous base route")?;
    }
    if let Some(s) = slice {
        project_base(a, &mut selected, s, transition::EventView::Applied).await?;
    }
    let projection = Projection::new(route, &selected);
    let binding = digest(&(
        record_digest,
        slice,
        &projection,
        &request.peers,
        &request.operation,
    ))?;
    let replacement = layout(
        &selected,
        request.peers.clone(),
        request.operation.clone(),
        binding,
    )?;
    let plan = Plan {
        version: 2,
        generation: a.generation.clone(),
        slot: source.slot,
        record_digest: record_digest.to_owned(),
        requested: request.requested.clone(),
        target: slice.cloned(),
        projection: Some(projection),
        replacement,
    };
    Ok((selected, plan))
}

async fn prepare(
    a: &Archive,
    source: &Record,
    record_digest: &str,
    slice: Option<&Slice>,
    request: &PlanRequest,
    route: Route,
) -> Result<(Record, Plan, Value)> {
    let (selected, plan) = recipe(a, source, record_digest, slice, request, route).await?;
    let scratch = a.scratch()?;
    let timings = a
        .materialize(&selected, &plan.replacement, scratch.path())
        .await?;
    Ok((selected, plan, timings))
}

fn requested_slice(target: &Target, groups: &BTreeMap<String, Component>) -> Result<Option<Slice>> {
    target
        .before
        .as_ref()
        .or(target.through.as_ref())
        .map(|text| {
            let (group, index) = text.split_once('@').ok_or("expected group@index")?;
            let i: u64 = index.parse().map_err(err)?;
            let tip = groups
                .get(group)
                .ok_or_else(|| format!("{group}: group absent from target"))?
                .target
                .index;
            if i > tip {
                return Err(format!(
                    "{group}: entry {i} is beyond the archived target {tip}"
                ));
            }
            let through = if target.before.is_some() {
                i.checked_sub(1).ok_or("no position before index zero")?
            } else {
                i
            };
            Ok::<_, String>(Slice {
                group: group.into(),
                through,
            })
        })
        .transpose()
}

fn read_document(path: &Path) -> Result<Vec<u8>> {
    const LIMIT: u64 = 16 << 20;
    let meta = std::fs::metadata(path).map_err(err)?;
    if !meta.is_file() || meta.len() > LIMIT {
        return Err(format!(
            "{}: expected a regular file of at most 16 MiB",
            path.display()
        ));
    }
    let file = std::fs::File::open(path).map_err(err)?;
    let mut bytes = Vec::with_capacity(meta.len() as usize);
    file.take(LIMIT + 1).read_to_end(&mut bytes).map_err(err)?;
    if bytes.len() as u64 > LIMIT {
        return Err(format!(
            "{}: document exceeded 16 MiB while reading",
            path.display()
        ));
    }
    Ok(bytes)
}

fn parse_peers(bytes: &[u8]) -> Result<BTreeMap<u64, String>> {
    let value = flower_crypto::jwt::parse_json(bytes)
        .map_err(|e| format!("invalid peers JSON: {}", e.root_cause()))?;
    let Value::Object(entries) = value else {
        return Err("expected a peer map".into());
    };
    let mut peers = BTreeMap::new();
    for (name, value) in entries {
        let id = name
            .parse::<u64>()
            .map_err(|_| format!("invalid peer ID {name}"))?;
        let Value::String(addr) = value else {
            return Err(format!("peer {id}: expected a socket address"));
        };
        if peers.insert(id, addr).is_some() {
            return Err(format!("duplicate peer ID {id}"));
        }
    }
    Ok(peers)
}

pub(super) async fn plan(a: &Archive, mut target: Target, peers: &Path, out: &Path) -> Result<()> {
    let existing = match out.symlink_metadata() {
        Ok(meta) if meta.is_file() => Some(Locator::read(a, &read_document(out)?)?),
        Ok(_) => {
            return Err(format!(
                "{}: expected a regular plan locator",
                out.display()
            ));
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
        Err(e) => return Err(err(e)),
    };
    let request = PlanRequest {
        peers: parse_peers(&read_document(peers)?)?,
        requested: json!(&target),
        operation: existing
            .as_ref()
            .map_or_else(new_id, |loc| loc.operation.clone()),
    };
    let mut records = Vec::new();
    let mut gaps = Vec::new();
    let mut previous_slot = 0;
    let slots = a.store.slots().await.map_err(err)?;
    for &slot in &slots {
        if slot > previous_slot + 1 {
            gaps.push(format!("missing slots {}..{}", previous_slot + 1, slot - 1));
        }
        previous_slot = slot;
        match a.record(slot).await {
            Ok(r) => records.push(IndexEntry::new(r)?),
            Err(e) => gaps.push(format!("slot {slot}: {e}")),
        }
    }
    if let Some((token, suffix)) = target.token.as_deref().and_then(|v| v.split_once('~')) {
        if target.before.is_some() || target.through.is_some() {
            return Err("duplicate prefix selector".into());
        }
        target.through = Some(suffix.into());
        target.token = Some(token.into());
    }
    let mut audited = Audited::default();
    // A retry of --latest or a date must use the exact slot and reconstruction
    // route chosen when the locator was reserved, even after the archive advances.
    let retry_source = match &existing {
        Some(loc) => Some(loc.source_for_retry(a, &request, &target, &records).await?),
        None => None,
    };
    let (r, record_digest) = if let Some(source) = &retry_source {
        a.bound_record(source.slot).await?
    } else if let Some(name) = &target.point {
        match a.bound_point(name).await? {
            Some(pair) => pair,
            None => a
                .legacy_point(name, &slots)
                .await?
                .ok_or_else(|| format!("unknown point {name}"))?,
        }
    } else if target.latest {
        let mut found = None;
        for entry in records.iter().rev() {
            let (r, hash) = a.bound_record(entry.slot).await?;
            if r.token() != entry.token {
                return Err("publication changed during latest search; retry".into());
            }
            match audited.certified(a, &r).await {
                Ok(_) => {
                    found = Some((r, hash));
                    break;
                }
                Err(e) => gaps.push(format!("{}: {e}", r.token())),
            }
        }
        found.ok_or_else(|| format!("no recoverable target: {}", gaps.join(", ")))?
    } else {
        let entry = select(&records, &target).map_err(|e| format!("{e}; archive gaps {gaps:?}"))?;
        let pair = a.bound_record(entry.slot).await?;
        if pair.0.token() != entry.token {
            return Err("publication changed during target selection; retry".into());
        }
        pair
    };
    verify_witness(a, &r).await?;
    let slice = requested_slice(&target, &r.groups)?;
    let build = |route| prepare(a, &r, &record_digest, slice.as_ref(), &request, route);
    let route = retry_source
        .as_ref()
        .map_or(Route::CurrentBase, |source| source.route.clone());
    let (selected, plan, timings) = match build(route).await {
        Ok(prepared) => prepared,
        Err(first) if retry_source.is_none() && r.bridge.is_some() => build(Route::PreviousBase)
            .await
            .map_err(|other| format!("primary route: {first}; previous base: {other}"))?,
        Err(e) if !r.gaps_before.is_empty() => {
            return Err(format!("{e}; gap before base: {:?}", r.gaps_before));
        }
        Err(e) => return Err(e),
    };
    let oldest = available_edge(a, records.iter(), &mut audited, &mut gaps).await;
    let latest = available_edge(a, records.iter().rev(), &mut audited, &mut gaps).await;
    let parent = out
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    if let Some(loc) = existing {
        loc.check_plan(&plan)?;
    } else {
        let locator = Locator {
            version: 1,
            generation: a.generation.clone(),
            operation: request.operation,
            digest: digest(&plan)?,
        };
        let mut temp = tempfile::NamedTempFile::new_in(parent).map_err(err)?;
        temp.write_all(&serde_json::to_vec_pretty(&locator).map_err(err)?)
            .map_err(err)?;
        temp.as_file().sync_all().map_err(err)?;
        temp.persist_noclobber(out).map_err(err)?;
    }
    #[cfg(unix)]
    std::fs::File::open(parent)
        .and_then(|f| f.sync_all())
        .map_err(err)?;
    if !retry_source.is_some_and(|source| source.published) {
        a.store
        .write_plan(&plan.replacement.operation, &plan)
        .await
        .map_err(|e| {
            format!(
                "could not confirm plan publication: {e}; retry with the same arguments and output {}",
                out.display()
            )
        })?;
    }
    print(
        json!({"requested":request.requested,"route":plan.projection.as_ref().map(|p| &p.route),"timings":timings,"resolved":resolved(&selected,plan.target.as_ref()),"gaps":gaps,"within_token":r.token(),"oldest":oldest,"latest":latest,"operation":plan.replacement.operation}),
    )
}

pub(super) async fn apply(a: &Archive, path: &Path, dest: Option<(u64, &Path)>) -> Result<()> {
    let bytes = read_document(path)?;
    let plan: Plan = if bytes.starts_with(flower_crypto::aead::STREAM_MAGIC) {
        let key = BackupKey::open(&a.keystore, a.kek).map_err(err)?;
        serde_json::from_slice(&key.open_sealed(&bytes).map_err(err)?).map_err(err)?
    } else {
        let locator = Locator::read(a, &bytes)?;
        let plan: Plan = a.store.read_plan(&locator.operation).await.map_err(err)?;
        locator.check_plan(&plan)?;
        plan
    };
    if !matches!(plan.version, 1 | 2) || plan.generation != a.generation {
        return Err("foreign restore plan".into());
    }
    let (mut r, record_digest) = a.bound_record(plan.slot).await?;
    if plan.record_digest != record_digest {
        return Err("global manifest changed since planning".into());
    }
    verify_witness(a, &r).await?;
    match (plan.version, &plan.target, &plan.projection) {
        (2, s, Some(projection)) => {
            let binding = digest(&(
                &record_digest, s, projection, &plan.replacement.peers, &plan.replacement.operation,
            ))?;
            if binding != plan.replacement.plan_digest {
                return Err("replacement identity disagrees with sealed projection".into());
            }
            projection.apply(a, &mut r, s.as_ref()).await?;
        }
        (1, Some(s), None) => restore_v1_slice(a, &mut r, s).await.map_err(|e| {
            format!("cannot certify version 1 sliced plan: {e}; create a new plan for an explicit target")
        })?,
        (1, None, None) => (),
        _ => return Err("invalid restore plan projection".into()),
    }
    plan.replacement.validate()?;
    let timings = if let Some((id, d)) = dest {
        let scratch = deployment::ReplayScratch::open(&a.scratch_dir, &plan.replacement, id)?;
        let timings = a.materialize(&r, &plan.replacement, scratch.path()).await?;
        deployment::install(&plan.replacement, scratch.path(), id, d)?;
        scratch.finish()?;
        timings
    } else {
        let scratch = a.scratch()?;
        a.materialize(&r, &plan.replacement, scratch.path()).await?
    };
    print(
        json!({"operation":plan.replacement.operation,"verified":true,"timings":timings,"resolved":resolved(&r,plan.target.as_ref()),"member":dest.map(|(id,_)|id)}),
    )
}

/// Use the earliest possible observation to bound data loss. A clock rollback
/// on the collector or an operator clock behind the observation cannot attest
/// that the archive meets its freshness objective.
fn coverage_age(start: u64, end: u64, uncertainty: Option<u64>, now: u64) -> Result<u64> {
    let uncertainty = uncertainty.ok_or("collector supplied no UTC clock error bound")?;
    if end < start || now < end.saturating_sub(uncertainty) {
        return Err("UTC clocks disagree with the recovery observation".into());
    }
    Ok(now - start.saturating_sub(uncertainty))
}

async fn group_status(p: &RecoveryProbe, high: u64, client: Option<&FlowerClient>) -> Value {
    let mut row = json!({
        "recoverable_index": p.index,
        "last_observed": high,
        "observed_lag_entries": high - p.index,
    });
    if let Some(client) = client {
        match capture::probe(client, &p.group.name).await {
            Ok(live)
                if live.group == p.group
                    && live.incarnation == p.incarnation
                    && live.index >= p.index =>
            {
                row["live_index"] = json!(live.index);
                row["live_lag_entries"] = json!(live.index - p.index);
            }
            Ok(_) => row["blocked"] = json!("source history changed"),
            Err(e) => row["blocked"] = json!(e),
        }
    }
    row
}

pub(super) async fn status(
    a: &Archive,
    max_age: Option<u64>,
    client: Option<&FlowerClient>,
) -> Result<()> {
    let mut audited = Audited::default();
    let mut admissible = Vec::new();
    let mut degraded_routes = Vec::new();
    let mut gaps = Vec::new();
    let mut last = None;
    let mut prior_slot = 0;
    for slot in a.store.slots().await.map_err(err)? {
        if slot > prior_slot + 1 {
            gaps.push(json!({"missing_slots":[prior_slot+1,slot-1]}));
        }
        prior_slot = slot;
        let checked = async {
            let r = a.record(slot).await?;
            let fallback = audited.certified(a, &r).await?;
            Ok::<_, String>((r, fallback))
        }
        .await;
        match checked {
            Ok((r, fallback)) => {
                if let Some(reason) = fallback {
                    degraded_routes
                        .push(json!({"slot":r.slot,"route":"previous_base","reason":reason}));
                }
                if !r.gaps_before.is_empty() {
                    gaps.push(json!({"before_slot":slot,"groups":r.gaps_before}));
                }
                if let Some(bridge) = &r.bridge
                    && let Err(e) = audited.components(a, bridge).await
                {
                    gaps.push(json!({"before_slot":slot,"reason":e}));
                }
                admissible.push(r.token());
                last = Some(r);
            }
            Err(e) => gaps.push(json!({"slot":slot,"reason":e})),
        }
    }
    let mut per_group = BTreeMap::new();
    if let Some(r) = &last {
        use futures::{StreamExt, stream};
        per_group = stream::iter(&r.witness)
            .map(|(name, w)| async move {
                let row = group_status(&r.groups[name].target, w.high, client).await;
                (name, row)
            })
            .buffer_unordered(capture::FANOUT)
            .collect()
            .await;
    }
    let inspected_at = now()?;
    let (age, age_error) = match &last {
        Some(r) => match coverage_age(
            r.observed_from_ms,
            r.observed_to_ms,
            r.clock_error_ms,
            inspected_at,
        ) {
            Ok(ms) => (Some(ms), None),
            Err(reason) => (None, Some(reason)),
        },
        None => (None, None),
    };
    let missed = max_age.is_some_and(|limit| age.is_none_or(|v| v > limit));
    print(
        json!({"oldest":admissible.first(),"latest":last.as_ref().map(Record::summary),"admissible":admissible,"degraded_routes":degraded_routes,"gaps":gaps,"age_ms":age,"age_error":age_error,"rpo_exceeded":missed,"groups":per_group}),
    )?;
    if missed {
        return Err("archive cannot attest the configured recovery age objective".into());
    }
    Ok(())
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Locator {
    version: u8,
    generation: String,
    operation: String,
    digest: String,
}

struct RetrySource {
    slot: u64,
    route: Route,
    published: bool,
}

impl Locator {
    fn read(a: &Archive, bytes: &[u8]) -> Result<Self> {
        let loc: Self = serde_json::from_slice(bytes).map_err(err)?;
        if loc.generation != a.generation || loc.version != 1 || !opaque_id(&loc.operation) {
            return Err("foreign restore plan reference".into());
        }
        Ok(loc)
    }

    async fn source_for_retry(
        &self,
        a: &Archive,
        request: &PlanRequest,
        target: &Target,
        records: &[IndexEntry],
    ) -> Result<RetrySource> {
        match a.store.read_plan::<Plan>(&self.operation).await {
            Ok(plan) => {
                self.check_plan(&plan)?;
                if plan.requested != request.requested || plan.replacement.peers != request.peers {
                    return Err(
                        "plan output already exists for a different selector or peers".into(),
                    );
                }
                let projection = plan.projection.ok_or("missing restore plan projection")?;
                return Ok(RetrySource {
                    slot: plan.slot,
                    route: projection.route,
                    published: true,
                });
            }
            Err(flower_backup::BackupError::NotFound(_)) => (),
            Err(e) => return Err(err(e)),
        }

        // An interrupted locator (including one written by an older CLI) has
        // only an operation ID and a digest. Match it before re-running replay.
        // In particular, --latest or a date may select a newer record today.
        for entry in records.iter().rev() {
            let (r, hash) = a.bound_record(entry.slot).await?;
            let Ok(slice) = requested_slice(target, &r.groups) else {
                continue;
            };
            let alternate = r.bridge.as_ref().map(|_| Route::PreviousBase);
            for route in [Some(Route::CurrentBase), alternate].into_iter().flatten() {
                if let Ok((_, plan)) =
                    recipe(a, &r, &hash, slice.as_ref(), request, route.clone()).await
                    && self.check_plan(&plan).is_ok()
                {
                    return Ok(RetrySource {
                        slot: r.slot,
                        route,
                        published: false,
                    });
                }
            }
        }
        Err("no archived plan matches this locator; check the original selector, peers and available recovery records".into())
    }

    fn check_plan(&self, plan: &Plan) -> Result<()> {
        if digest(plan)? != self.digest || plan.replacement.operation != self.operation {
            return Err("substituted restore plan".into());
        }
        Ok(())
    }
}

fn resolved(r: &Record, slice: Option<&Slice>) -> Value {
    let mut v = r.summary();
    if let Some(s) = slice {
        v["token"] = json!(format!("{}~{}@{}", r.token(), s.group, s.through));
        v["stable_utc_ms"] = Value::Null;
        v["point"] = Value::Null;
    }
    v
}

async fn validate(a: &Archive, r: &Record) -> Result<()> {
    verify_witness(a, r).await?;
    let scratch = a.scratch()?;
    a.materialize(r, &validation_layout(r)?, scratch.path())
        .await
        .map(|_| ())
}

#[derive(Default)]
struct Audited {
    verified: std::collections::BTreeSet<String>,
}
impl Audited {
    fn remember(&mut self, hash: String) {
        if self.verified.len() >= 8192 {
            self.verified.clear();
        }
        self.verified.insert(hash);
    }
    async fn segment(&mut self, driver: &Driver, seg: &RecoverySegment) -> Result<()> {
        let hash = digest(&("segment", seg))?;
        if !self.verified.contains(&hash) {
            driver
                .read_recovery_segment(seg)
                .await
                .map_err(|e| format!("{} {}: {e}", seg.group, seg.object))?;
            self.remember(hash);
        }
        Ok(())
    }
    async fn certified(&mut self, a: &Archive, r: &Record) -> Result<Option<String>> {
        match self.primary(a, r).await {
            Ok(()) => Ok(None),
            Err(first) => {
                let Some(bridge) = &r.bridge else {
                    return Err(first);
                };
                let mut other = r.clone();
                other.groups = bridge.clone();
                other.bridge = None;
                // Capturing a bridge checked its component hashes. Exercise the
                // reconstructed state before advertising a surviving fallback.
                validate(a, &other)
                    .await
                    .map_err(|e| format!("primary route: {first}; previous base: {e}"))?;
                Ok(Some(first))
            }
        }
    }

    async fn primary(&mut self, a: &Archive, r: &Record) -> Result<()> {
        self.components(a, &r.groups).await?;
        self.witness(a, r).await?;
        if r.component_versions.is_none()
            || !r.native_receipts_checked
            || r.receipt_forms
                .as_ref()
                .is_none_or(|f| !f.ownership_checked)
        {
            validate(a, r).await?;
        }
        Ok(())
    }
    async fn components(
        &mut self,
        a: &Archive,
        groups: &BTreeMap<String, Component>,
    ) -> Result<()> {
        for c in groups.values() {
            let driver = a.driver(&c.target.group)?;
            let hash = digest(&("base", &c.base))?;
            if !self.verified.contains(&hash) {
                let scratch = a.scratch()?;
                driver
                    .restore_recovery_group(
                        &scratch.path().join("group.redb"),
                        &c.base,
                        &[],
                        c.base.probe.index,
                    )
                    .await
                    .map_err(|e| format!("{}: {e}", c.target.group))?;
                self.remember(hash);
            }
            capture::chain(&c.target, c.base.probe.index, c.target.index, &c.segments)?;
            for seg in &c.segments {
                self.segment(&driver, seg).await?;
            }
        }
        Ok(())
    }
    async fn witness(&mut self, a: &Archive, r: &Record) -> Result<()> {
        for (g, c) in &r.groups {
            let w = r
                .witness
                .get(g)
                .ok_or_else(|| format!("{g}: missing progress witness"))?;
            if w.low > c.target.index || c.target.index > w.high {
                return Err(format!("{g}: invalid witness bounds"));
            }
            let mut at = w.low;
            let driver = a.driver(&c.target.group)?;
            for seg in &w.proof {
                if seg.first > at.saturating_add(1)
                    || seg.last <= at
                    || seg.group != c.target.group
                    || seg.incarnation != c.target.incarnation
                {
                    return Err(format!("{g}: broken proof after {at}"));
                }
                self.segment(&driver, seg).await?;
                at = seg.last;
            }
            if at != w.high {
                return Err(format!(
                    "{g}: incomplete proof, ends at {at} instead of {}",
                    w.high
                ));
            }
        }
        Ok(())
    }
}
pub(super) async fn verify_publication(a: &Archive, r: &Record) -> Result<()> {
    Audited::default().certified(a, r).await.map(|_| ())
}

pub(super) async fn verify_components(
    a: &Archive,
    groups: &BTreeMap<String, Component>,
) -> Result<()> {
    Audited::default().components(a, groups).await
}

pub(super) async fn verify_witness(a: &Archive, r: &Record) -> Result<()> {
    Audited::default().witness(a, r).await
}

fn utc_ms(s: &str) -> Result<u64> {
    let t = chrono::DateTime::parse_from_rfc3339(s)
        .map_err(|_| "use an RFC 3339 timestamp with Z or an explicit UTC offset")?;
    // Chrono discards digits beyond nanoseconds when parsing RFC 3339.
    let extra_precision = s.split_once('.').is_some_and(|(_, tail)| {
        tail.bytes()
            .take_while(u8::is_ascii_digit)
            .skip(3)
            .any(|b| b != b'0')
    });
    if extra_precision || t.timestamp_subsec_nanos() >= 1_000_000_000 {
        return Err("unsupported leap second or sub-millisecond precision".into());
    }
    t.timestamp_millis()
        .try_into()
        .map_err(|_| "time precedes the Unix epoch".into())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn a_legacy_component_certificate_cannot_skip_receipt_validation() {
        use clap::Parser;
        let temp = tempfile::tempdir().unwrap();
        let kek = temp.path().join("kek");
        std::fs::write(&kek, [7; 32]).unwrap();
        let cli = crate::Cli::try_parse_from([
            "cargo-flower",
            "recovery",
            "--backup-dir",
            temp.path().to_str().unwrap(),
            "--kek-file",
            kek.to_str().unwrap(),
            "--keystore",
            temp.path().join("keys").to_str().unwrap(),
            "--generation",
            "11111111111111111111111111111111",
            "status",
        ])
        .unwrap();
        let crate::Command::Recovery(args) = cli.command else {
            unreachable!()
        };
        let archive = Archive::open(&args).unwrap();
        // A coordinator-only certificate still requires a valid root image.
        let record: Record = serde_json::from_value(serde_json::json!({
            "version": 1, "slot": 0, "generation": args.generation,
            "observed_from_ms": 1, "observed_to_ms": 2, "groups": {}, "witness": {},
            "component_versions": "previously-verified-components",
            "native_receipts_checked": true,
            "receipt_forms": {"local":"","distributed":""},
        }))
        .unwrap();
        assert_eq!(
            Audited::default()
                .certified(&archive, &record)
                .await
                .unwrap_err(),
            "missing root"
        );
    }

    fn observation(slot: u64, from: u64, to: u64, cut: &str) -> IndexEntry {
        IndexEntry {
            slot,
            token: format!("token-{slot}"),
            observed_from_ms: from,
            observed_to_ms: to,
            stable_utc: None,
            clock_error_ms: Some(0),
            cut: cut.to_owned(),
        }
    }

    fn at(ms: u64) -> Target {
        Target {
            point: None,
            token: None,
            latest: false,
            at_ms: Some(ms),
            at_utc: None,
            before: None,
            through: None,
        }
    }

    #[test]
    fn unchanged_prefix_bounds_a_quiet_interval_only_across_consecutive_slots() {
        let mut history = [observation(1, 10, 12, "one"), observation(2, 20, 25, "one")];
        assert_eq!(select(&history, &at(15)).unwrap().slot, 2);
        history[1].slot = 3;
        assert!(select(&history, &at(15)).is_err());
    }

    #[test]
    fn uncertain_equal_and_regressing_observations_require_an_exact_token() {
        let mut history = [observation(1, 10, 20, "one"), observation(2, 20, 25, "two")];
        history[0].stable_utc = Some((11, 20));
        assert_eq!(select(&history, &at(15)).unwrap().slot, 1);
        assert!(select(&history, &at(20)).is_err());
        history[1].observed_from_ms = 9;
        history[1].observed_to_ms = 10;
        assert!(select(&history, &at(15)).is_err());
    }

    #[test]
    fn later_observation_start_cannot_precede_the_previous_finish_beyond_uncertainty() {
        let mut history = [observation(1, 100, 120, "a"), observation(2, 90, 150, "b")];
        history[1].stable_utc = Some((130, 140));
        assert!(
            select(&history, &at(135))
                .err()
                .unwrap()
                .contains("regressed")
        );
        history[1].observed_from_ms = 119;
        history[1].clock_error_ms = Some(1);
        assert_eq!(select(&history, &at(135)).unwrap().slot, 2);
    }

    #[test]
    fn ambiguous_utc_diagnostics_use_certified_clock_bounds() {
        let mut history = [
            observation(1, 50, 60, "previous"),
            observation(2, 100, 110, "near"),
            observation(3, 125, 130, "unknown"),
            observation(4, 150, 155, "next"),
        ];
        history[1].clock_error_ms = Some(20);
        history[2].clock_error_ms = None;
        let failure = select(&history, &at(125)).err().unwrap();
        let (_, candidates) = failure.rsplit_once("explicitly: ").unwrap();
        let candidates: Value = serde_json::from_str(candidates).unwrap();
        assert_eq!(candidates["before"], "token-1");
        assert_eq!(candidates["overlapping"], json!(["token-2"]));
        assert_eq!(candidates["after"], "token-4");
        assert_eq!(candidates["unbounded_observations"], 1);
    }

    #[test]
    fn recovery_age_alarm_accounts_for_uncertainty_and_clock_rollback() {
        assert!(coverage_age(100, 110, None, 130).is_err());
        assert_eq!(coverage_age(100, 110, Some(0), 130).unwrap(), 30);
        assert_eq!(coverage_age(100, 110, Some(5), 130).unwrap(), 35);
        assert_eq!(coverage_age(100, 110, Some(5), 105).unwrap(), 10);
        assert!(coverage_age(100, 110, Some(5), 104).is_err());
        assert!(coverage_age(110, 100, Some(0), 130).is_err());
        assert!(coverage_age(100, 110, Some(0), 99).is_err());
    }

    #[test]
    fn operator_documents_are_bounded_regular_files() {
        let dir = tempfile::tempdir().unwrap();
        assert!(read_document(dir.path()).is_err());
        let path = dir.path().join("peers.json");
        std::fs::write(&path, b"{}").unwrap();
        assert_eq!(read_document(&path).unwrap(), b"{}");
        std::fs::File::create(&path)
            .unwrap()
            .set_len((16 << 20) + 1)
            .unwrap();
        assert!(read_document(&path).is_err());
    }

    #[test]
    fn peer_map_requires_one_address_per_logical_member() {
        assert_eq!(
            parse_peers(br#"{"2":"127.0.0.1:8123"}"#).unwrap()[&2],
            "127.0.0.1:8123"
        );
        assert!(parse_peers(br#"{"2":"a","2":"b"}"#).is_err());
        assert!(parse_peers(br#"{"2":"a","02":"b"}"#).is_err());
        assert!(parse_peers(br#"{"2":1}"#).is_err());
    }

    #[test]
    fn exact_civil_time() {
        assert_eq!(
            utc_ms("2026-10-25T02:30:00+02:00").unwrap() + 3_600_000,
            utc_ms("2026-10-25T02:30:00+01:00").unwrap()
        );
        assert_eq!(utc_ms("1970-01-01T00:00:00.001Z").unwrap(), 1);
        assert!(utc_ms("1970-01-01T00:00:00.00100000001Z").is_err());
        assert_eq!(utc_ms("1970-01-01T00:00:00.00100000000Z").unwrap(), 1);
        assert!(utc_ms("2026-10-25T02:30:00").is_err());
        assert!(utc_ms("2026-10-25T02:30:00.000001Z").is_err());
    }
}
