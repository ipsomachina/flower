//! Resolve named publications without consulting the source.
use super::*;
use flower_backup::recovery_store::PointBinding;
use std::collections::BTreeSet;

impl Archive {
    pub(super) async fn bound_point(&self, point: &str) -> Result<Option<(Record, String)>> {
        let Some(binding) = self
            .store
            .point(point)
            .await
            .map_err(|e| format!("point {point}: cannot read binding: {e}"))?
        else {
            return Ok(None);
        };
        let (r, hash) = self.bound_record(binding.slot).await.map_err(|e| {
            format!(
                "point {point} is bound to unavailable slot {}: {e}",
                binding.slot
            )
        })?;
        if r.point.as_deref() != Some(point) || binding.manifest_sha256 != hash {
            return Err(format!(
                "point {point}: slot {} no longer contains its bound manifest",
                binding.slot
            ));
        }
        Ok(Some((r, hash)))
    }

    /// This also finishes an interrupted slot-first publication.
    pub(super) async fn bind_existing_point(
        &self,
        point: &str,
        slot: u64,
    ) -> Result<(Record, String)> {
        let (record, hash) = self.bound_record(slot).await?;
        if record.point.as_deref() != Some(point) {
            return Err(format!("point {point}: slot {slot} changed during lookup"));
        }
        self.store
            .bind_point(
                point,
                &PointBinding {
                    slot,
                    manifest_sha256: hash.clone(),
                },
            )
            .await
            .map_err(err)?;
        Ok((record, hash))
    }

    /// An older collector left the point name only in its sealed record.
    /// Positive evidence remains usable across an unrelated hole. Proving
    /// absence requires a continuous readable history and no orphaned names.
    pub(super) async fn legacy_point(
        &self,
        point: &str,
        slots: &[u64],
    ) -> Result<Option<(Record, String)>> {
        let mut gap = None;
        let mut candidate = None;
        let mut names = BTreeSet::new();
        let mut previous = 0;
        for &slot in slots {
            if slot - previous != 1 && gap.is_none() {
                gap = Some(format!("missing slots {}..{}", previous + 1, slot - 1));
            }
            previous = slot;
            match self.record(slot).await {
                Ok(r) => {
                    if let Some(name) = r.point {
                        if name == point && candidate.replace(slot).is_some() {
                            return Err(format!(
                                "more than one unbound manifest names point {point}"
                            ));
                        }
                        names.insert(name);
                    }
                }
                Err(e) if gap.is_none() => gap = Some(format!("slot {slot}: {e}")),
                Err(_) => (),
            }
        }
        if let Some(slot) = candidate {
            return self.bind_existing_point(point, slot).await.map(Some);
        }
        if let Some(e) = gap {
            return Err(format!("cannot exclude an existing point in {e}"));
        }
        if let Some(orphan) = self
            .store
            .point_ids()
            .await
            .map_err(err)?
            .into_iter()
            .find(|p| !names.contains(p))
        {
            // A concurrent creator can bind our name after the slot listing.
            if let Some(pair) = self.bound_point(point).await? {
                return Ok(Some(pair));
            }
            return Err(format!(
                "cannot exclude an existing point: binding {orphan} has no listed manifest; check the archive and retry"
            ));
        }
        Ok(None)
    }

    pub(super) async fn append_publication(&self, r: &Record) -> Result<bool> {
        match &r.point {
            Some(p) => self.store.append_named(r.slot, p, r).await,
            None => self.store.append(r.slot, r).await,
        }
        .map_err(err)
    }
}
