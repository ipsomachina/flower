//! A generation can be read only after the snapshot and its catch-up barrier.
//! Every incremental transaction is one mutation, including its commit LSN.
use super::*;
use flower_sdk::typed::Omittable;

fn lsn(text: &str) -> Result<u64> {
    let parse = |half: &str| {
        if half.is_empty() || half.len() > 8 || !half.bytes().all(|b| b.is_ascii_hexdigit()) {
            return None;
        }
        let value = u32::from_str_radix(half, 16).ok()?;
        (format!("{value:X}") == half).then_some(u64::from(value))
    };
    text.split_once('/')
        .and_then(|(high, low)| Some(parse(high)? << 32 | parse(low)?))
        .ok_or_else(|| fail("INVALID_POSITION", "Expected canonical PostgreSQL X/Y LSN"))
}

#[mutation(name = "begin", http)]
pub(super) fn begin(
    ctx: &mut MutationCtx<'_, '_>,
    previous: String,
    generation: String,
    source: String,
    snapshot: String,
) -> Result<()> {
    let mut state = State::load(ctx)?;
    state.check_source_open()?;
    state.check(&previous)?;
    check_id(&generation, 256)?;
    if generation == previous || source.is_empty() || source.len() > 4096 || source.contains('\0') {
        return Err(fail(
            "INVALID_GENERATION",
            "Use a fresh generation and a stable source identity",
        ));
    }
    if !state.source.is_empty() && state.source != source {
        return Err(fail(
            "HISTORY_CHANGED",
            "Expected the original source identity; inspect the database and timeline",
        ));
    }
    let boundary = lsn(&snapshot)?;
    if !state.position.is_empty() && boundary < lsn(&state.position)? {
        return Err(fail(
            "HISTORY_CHANGED",
            "New snapshot predates the durable checkpoint",
        ));
    }
    state.generation = generation;
    state.source = source;
    state.phase = "pruning".into();
    state.reason.clear();
    state.position = snapshot.clone();
    state.snapshot = snapshot;
    state.save(ctx)
}

/// Delete only while no generation is advertised as readable. This reuses a
/// single namespace, so interrupted copies cannot accumulate hidden generations.
#[mutation(name = "prune", http)]
pub(super) fn prune(ctx: &mut MutationCtx<'_, '_>, generation: String, limit: u32) -> Result<bool> {
    check_limit(limit)?;
    let mut state = State::load(ctx)?;
    state.check(&generation)?;
    if state.phase == "copy" {
        return Ok(false);
    }
    state.phase(&["pruning"])?;
    let page = Plans::page(ctx, limit, None)?;
    for item in page.rows {
        Plans::delete(ctx, &item.key)?;
    }
    if page.cursor.is_some() {
        return Ok(true);
    }
    state.phase = "copy".into();
    state.save(ctx)?;
    Ok(false)
}

impl Plan {
    fn validate(&self) -> Result<()> {
        check_id(&self.id, 100)?;
        if self
            .route
            .as_ref()
            .is_some_and(|s| s.len() > 16384 || s.contains('\0'))
        {
            return Err(fail(
                "UNSUPPORTED_VALUE",
                "Route exceeds 16384 UTF-8 bytes or contains NUL",
            ));
        }
        if self
            .stops
            .parse::<i64>()
            .ok()
            .is_none_or(|v| v.to_string() != self.stops)
        {
            return Err(fail(
                "UNSUPPORTED_VALUE",
                "Stops requires a canonical signed int64 decimal string",
            ));
        }
        Ok(())
    }

    fn store(&self, ctx: &mut MutationCtx<'_, '_>) -> Result<()> {
        self.validate()?;
        Plans::set(ctx, &self.id, self)
    }
}

#[mutation(name = "copy", http)]
pub(super) fn copy(
    ctx: &mut MutationCtx<'_, '_>,
    generation: String,
    rows: Vec<Plan>,
) -> Result<()> {
    let state = State::load(ctx)?;
    state.check(&generation)?;
    state.phase(&["copy"])?;
    if rows.len() > BATCH as usize {
        return Err(fail("LIMIT", "Copy batch exceeds 64 rows"));
    }
    for row in rows {
        row.validate()?;
        match Plans::get(ctx, &row.id)? {
            Some(prior) if prior != row => {
                return Err(fail(
                    "SNAPSHOT_CONFLICT",
                    "Conflicting values for one key in the same snapshot; rebuild the generation",
                ));
            }
            Some(_) => (),
            None => Plans::set(ctx, &row.id, &row)?,
        }
    }
    Ok(())
}

#[mutation(name = "copied", http)]
pub(super) fn copied(ctx: &mut MutationCtx<'_, '_>, generation: String) -> Result<()> {
    let mut state = State::load(ctx)?;
    state.check(&generation)?;
    state.phase(&["copy", "catchup"])?;
    state.phase = "catchup".into();
    state.save(ctx)
}

#[mutation(name = "invalidate", http)]
pub(super) fn invalidate(
    ctx: &mut MutationCtx<'_, '_>,
    generation: String,
    reason: String,
) -> Result<()> {
    let mut state = State::load(ctx)?;
    state.check(&generation)?;
    state.check_source_open()?;
    state.phase = "invalid".into();
    state.reason = reason.chars().take(512).collect();
    state.save(ctx)
}

/// The nullable route may be omitted by pgoutput for an unchanged TOAST
/// datum. Explicit null is a different patch, and is forbidden for stops.
#[derive(Clone, FlowerType)]
pub(super) struct Change {
    op: String,
    id: String,
    old_id: Omittable<String>,
    route: Omittable<Option<String>>,
    stops: Omittable<String>,
}

impl Change {
    fn execute(self, ctx: &mut MutationCtx<'_, '_>) -> Result<()> {
        use Omittable::{Missing, Present};
        check_id(&self.id, 100)?;
        let invalid = || {
            fail(
                "INVALID_CHANGE",
                "Invalid members for the declared planning operation",
            )
        };
        let missing = || {
            fail(
                "DIVERGED",
                "Expected plan row is missing; rebuild the generation",
            )
        };
        let collision = || {
            fail(
                "DIVERGED",
                "Plan key already exists; rebuild the generation",
            )
        };
        match (self.op.as_str(), self.old_id, self.route, self.stops) {
            ("put", Missing, Present(route), Present(stops)) => {
                if Plans::get(ctx, &self.id)?.is_some() {
                    return Err(collision());
                }
                Plan {
                    id: self.id,
                    route,
                    stops,
                }
                .store(ctx)
            }
            ("delete", Missing, Missing, Missing) => {
                Plans::get(ctx, &self.id)?.ok_or_else(missing)?;
                Plans::delete(ctx, &self.id)
            }
            (operation @ ("patch" | "move"), old_id, route, stops) => {
                let key = match (operation, &old_id) {
                    ("patch", Missing) => &self.id,
                    ("move", Present(old)) if old != &self.id => old,
                    _ => return Err(invalid()),
                };
                let mut row = Plans::get(ctx, key)?.ok_or_else(missing)?;
                if operation == "move" {
                    if Plans::get(ctx, &self.id)?.is_some() {
                        return Err(collision());
                    }
                    Plans::delete(ctx, key)?;
                }
                row.id = self.id;
                if let Present(route) = route {
                    row.route = route;
                }
                if let Present(stops) = stops {
                    row.stops = stops;
                }
                row.store(ctx)
            }
            _ => Err(invalid()),
        }
    }
}

/// A source transaction, including an explicit predecessor. The bootstrap
/// marker is an ordinary committed transaction on this same stream.
#[derive(Clone, FlowerType)]
pub(super) struct Transaction {
    generation: String,
    previous: String,
    position: String,
    changes: Vec<Change>,
}

impl Transaction {
    fn check(&self, state: &State, publish: bool) -> Result<()> {
        state.check(&self.generation)?;
        state.check_source_open()?;
        if publish {
            state.phase(&["catchup"])?;
        } else {
            state.phase(&["catchup", "current"])?;
        }
        if self.changes.len() > BATCH as usize || lsn(&self.previous)? >= lsn(&self.position)? {
            return Err(fail(
                "INVALID_TRANSACTION",
                "Expected at most 64 changes and an advancing commit position",
            ));
        }
        // A matching end alone cannot authenticate a different payload. On
        // a lost reply the connector reads the committed position before
        // decoding again; a stale request never acknowledges an unseen effect.
        if self.previous != state.position {
            return Err(fail(
                "STALE_CHECKPOINT",
                "Read the target checkpoint before replaying this transaction",
            ));
        }
        Ok(())
    }

    fn commit(self, ctx: &mut MutationCtx<'_, '_>, publish: bool) -> Result<()> {
        let mut state = State::load(ctx)?;
        self.check(&state, publish)?;
        for change in self.changes {
            change.execute(ctx)?;
        }
        state.position = self.position;
        if publish {
            state.phase = "current".into();
        }
        state.save(ctx)
    }
}

#[mutation(name = "apply", http, bare_arg)]
pub(super) fn apply(ctx: &mut MutationCtx<'_, '_>, transaction: Transaction) -> Result<()> {
    transaction.commit(ctx, false)
}

#[mutation(name = "publish", http, bare_arg)]
pub(super) fn publish(ctx: &mut MutationCtx<'_, '_>, transaction: Transaction) -> Result<()> {
    transaction.commit(ctx, true)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn only_a_new_commit_at_the_matching_boundary_can_publish() {
        let mut state = State {
            generation: "A".into(),
            position: "0/2".into(),
            phase: "catchup".into(),
            ..State::default()
        };
        let mut marker = Transaction {
            generation: "A".into(),
            previous: "0/2".into(),
            position: "0/3".into(),
            changes: vec![],
        };
        assert!(marker.check(&state, true).is_ok());
        state.phase = "copy".into();
        assert_eq!(marker.check(&state, true).unwrap_err().code, "WRONG_PHASE");
        state.phase = "catchup".into();
        marker.generation = "abandoned".into();
        assert_eq!(
            marker.check(&state, true).unwrap_err().code,
            "STALE_GENERATION"
        );
        marker.generation = "A".into();
        state.position = "0/3".into();
        for publish in [true, false] {
            assert_eq!(
                marker.check(&state, publish).unwrap_err().code,
                "STALE_CHECKPOINT"
            );
        }
        state.authority = "fenced".into();
        assert_eq!(marker.check(&state, true).unwrap_err().code, "FENCED");
    }

    #[test]
    fn exact_postgres_values() {
        assert_eq!(lsn("FFFFFFFF/FFFFFFFF").unwrap(), u64::MAX);
        for bad in ["0/-1", "00/0", "0/100000000", "a/f", "+1/1", "0/"] {
            assert!(lsn(bad).is_err());
        }
        for value in [
            "-9223372036854775808",
            "9223372036854775807",
            "9007199254740993",
        ] {
            assert!(
                Plan {
                    id: "x".into(),
                    route: None,
                    stops: value.into()
                }
                .validate()
                .is_ok()
            );
        }
        for bad in ["-0", "01", "9223372036854775808", "0.5", "+0"] {
            assert!(
                Plan {
                    id: "x".into(),
                    route: None,
                    stops: bad.into()
                }
                .validate()
                .is_err()
            );
        }
    }
}
