use super::*;
use crate::{
    pagination::{INTERNAL, MARKER, PARTITION_BYTES, SqlPage, SqlPagePosition, SqlPageRequest},
    storage::rank::{Directions, KeySeek, RankedRead, SeekLength},
};
use sha2::{Digest, Sha256};

fn unsupported() -> OpError {
    fail(
        "SQL_PAGE_UNSUPPORTED",
        "query has no proven paginated access path for this caller",
    )
    .into()
}
fn budget(error: Error) -> OpError {
    if matches!(error, Error::Budget) {
        scan_failure()
    } else {
        error.into()
    }
}

impl Host<'_> {
    pub(super) fn execute_page(
        &mut self,
        plan: &flower_sql::Plan,
        name: &str,
        params: &Value,
        request: SqlPageRequest,
    ) -> OpResult<Value> {
        if self.session.page_result.as_ref().is_some_and(Result::is_ok)
            || !self.session.guarded()
            || self.session.caller.is_some()
            || !self.read.is_committed_snapshot()
        {
            return Err(unsupported());
        }
        plan.validate_params(params)?;
        let module = self.session.module.clone();
        let db = self.session.db.clone();
        let source = plan.collection();
        self.check_read(&module, source, false)?;
        let collection = self.collection_id(&module, source)?;
        let def = &self
            .descriptors
            .get(&module)
            .and_then(|d| d.collection(source))
            .ok_or_else(unsupported)?;
        let guard = self.guard(&module, source);
        let unavailable = || {
            if request.expected_binding.is_some() {
                fail("cursor_restart", "pagination plan changed").into()
            } else {
                unsupported()
            }
        };
        let mut selected = None;
        let mut best = None;
        for index in &def.indexes {
            if !index.name.starts_with(INTERNAL) {
                continue;
            }
            let fields = &index.fields[1..];
            let Some(order) = plan.page_order(fields, params) else {
                continue;
            };
            let visible = match &guard {
                None => true,
                Some(policy) => {
                    match policy.rank_visibility(
                        &fields[..fields.len() - 1],
                        &order.partition,
                        &fields[fields.len() - 1],
                    ) {
                        Some(proof) => proof,
                        None => continue,
                    }
                }
            };
            let exact = visible && order.exact;
            if !exact && matches!(request.position, SqlPagePosition::Numbered(_)) {
                continue;
            }
            let preference = (exact, fields.len(), std::cmp::Reverse(index.name.as_str()));
            if best.is_some_and(|best| preference <= best) {
                continue;
            }
            let qualified = qualify_index(&module, source, &index.name);
            let Some(id) = self.read.intern_id(&db, qualified.as_bytes())? else {
                continue;
            };
            if self.read.rank_ready(&db, id)? {
                best = Some(preference);
                selected = Some((index, order, exact, id));
            }
        }
        let (index, order, exact, id) = selected.ok_or_else(unavailable)?;
        // Validate the active code era and effective bound plan before decoding
        // a position. A redeployment may have changed the scalar sort codec.
        let mut hash = Sha256::new();
        hash.update(
            self.read
                .meta_u64(&db, crate::storage::meta::CODE_ERAS)?
                .to_be_bytes(),
        );
        hash.update(id.to_be_bytes());
        for v in [module.as_bytes(), name.as_bytes(), &render(params)?] {
            hash.update((v.len() as u64).to_be_bytes());
            hash.update(v);
        }
        let binding: [u8; 32] = hash.finalize().into();
        if request
            .expected_binding
            .is_some_and(|expected| expected != binding)
        {
            return Err(unavailable());
        }
        let mut partition = vec![MARKER.to_vec()];
        let mut bytes = 0;
        let mut empty = false;
        for value in order.partition {
            if *value == Value::Null {
                empty = true;
                break;
            }
            if !matches!(value, Value::String(_)) {
                return Err(unsupported());
            }
            let raw = render_selector(value, None, PARTITION_BYTES.saturating_sub(bytes))?;
            bytes += raw.len() + 4;
            if bytes > PARTITION_BYTES {
                return Err(scan_failure());
            }
            partition.push(raw);
        }
        // A numbered window observes rank/total across its partition and the
        // projected records in the window. Sequential/export reads conservatively
        // observe the entire collection, including off-screen projected fields.
        let numbered = matches!(request.position, SqlPagePosition::Numbered(_));
        if numbered {
            if !empty {
                self.session.record_dep(encode_range_dep(
                    id,
                    &RangeDep {
                        prefix: partition.clone(),
                        ..Default::default()
                    },
                )?);
            }
        } else {
            self.session.record_dep(encode_collection_range_dep(
                collection,
                &RangeDep::default(),
            )?);
        }
        let cap = plan.page_limit(params)?;
        let limit = cap.unwrap_or(u64::MAX);
        let size = u64::from(request.size);
        let mut evaluator = plan.evaluator(params, 0)?;
        evaluator.limit_page_bytes(8 << 20)?;
        evaluator.limit_work(self.session.fuel_left());
        let order = Directions {
            sort_desc: order.descending,
            key_desc: order.key_descending,
            tag: index.fields[0]
                .strip_prefix(INTERNAL)
                .ok_or_else(unsupported)?,
        };
        let mut tree = RankedRead::new(
            self.read,
            &db,
            id,
            &partition,
            evaluator.remaining_input_bytes(),
        )?;
        let direct = matches!(request.position, SqlPagePosition::After { .. })
            && order.sort_desc == order.key_desc;
        let boundary = match &request.position {
            SqlPagePosition::After { key, .. } => key.as_deref(),
            _ => None,
        };
        let mut seek = KeySeek::new(boundary, order.key_desc);
        let mut charged = 0;
        let mut examined = 0;
        let result = (|| -> OpResult<_> {
            let physical = if empty || direct {
                0
            } else {
                tree.total().map_err(budget)?
            };
            let (total, page, mut start, remaining) = match &request.position {
                SqlPagePosition::Numbered(wanted) => {
                    let total = physical.min(limit);
                    let page = (*wanted).min(total.div_ceil(size)).max(1);
                    (
                        Some(total),
                        Some(page),
                        (page - 1) * size,
                        total.saturating_sub((page - 1) * size),
                    )
                }
                SqlPagePosition::After { key, remaining } => {
                    let start = match key {
                        Some(key) if !empty && !direct => {
                            tree.after_key(key, order, physical).map_err(budget)?
                        }
                        _ => 0,
                    };
                    (None, None, start, remaining.unwrap_or(limit).min(limit))
                }
            };
            let goal = remaining.min(size) as usize;
            charged = tree.bytes;
            evaluator.charge_input(charged)?;

            let mut last = None;
            let lookahead = !exact && total.is_none() && (goal as u64) < remaining;
            let target_rows = goal + usize::from(lookahead);
            let mut found_next = false;
            let mut more = !empty && (direct || start < physical);
            while more && evaluator.page_len() < target_rows && !found_next {
                let left = plan.budget().candidates.saturating_sub(examined) as usize;
                if left == 0 {
                    return Err(scan_failure());
                }
                let take = (target_rows - evaluator.page_len()).min(left);
                self.session.spend(0)?;
                tree.limit_additional_bytes(evaluator.remaining_input_bytes());
                let entries = if direct {
                    let length = if exact {
                        SeekLength::Rows(take)
                    } else {
                        SeekLength::Leaf(left)
                    };
                    let (entries, has_more) = tree.seek(&mut seek, length).map_err(budget)?;
                    more = has_more;
                    entries
                } else {
                    let entries = tree
                        .ordered_window(start, take, order, physical)
                        .map_err(budget)?;
                    more = start + (entries.len() as u64) < physical;
                    entries
                };
                let loaded = tree.bytes - charged;
                charged = tree.bytes;
                evaluator.charge_input(loaded)?;
                for (key, primary) in entries {
                    self.session.spend(0)?;
                    examined += 1;
                    if numbered {
                        self.session
                            .record_dep(encode_record_dep(collection, &primary)?);
                    }
                    evaluator.charge_input(key.len() + primary.len() + SQL_ENTRY_OVERHEAD)?;
                    let cap = evaluator
                        .remaining_input_bytes()
                        .min(self.session.fuel_left() as usize);
                    let row = self
                        .read
                        .get_record_bounded(&db, collection, &primary, cap)?
                        .ok_or_else(scan_failure)?
                        .ok_or_else(|| Error::corrupt("missing ranked SQL record"))?;
                    evaluator.charge_input(row.len())?;
                    let stored = parse_value(&row)?;
                    let pk = parse_value(&primary)?;
                    let shown = match &guard {
                        Some(policy) => self.shown(&module, policy, &pk, stored, &[])?,
                        None => Some(stored),
                    };
                    let before = evaluator.page_len();
                    if let Some(row) = shown {
                        evaluator.limit_work(self.session.fuel_left());
                        if before == goal {
                            if evaluator.matches_candidate(&pk, &row)? {
                                found_next = true;
                                break;
                            }
                        } else {
                            evaluator.push(pk, row)?;
                        }
                    }
                    if exact && before == evaluator.page_len() {
                        return Err(Error::corrupt("ranked row failed its range proof").into());
                    }
                    start += 1;
                    if evaluator.page_len() > before {
                        last = Some(key);
                        if !lookahead && evaluator.page_len() == goal {
                            break;
                        }
                    }
                }
            }
            let more = if lookahead { found_next } else { more };
            Ok((total, page, remaining, last, more))
        })();
        // A rank or seek can stop midway through a descent, before the next
        // batch reaches the evaluator. Debit that work even on a caught error.
        let work =
            u64::from(evaluator.work()) + u64::from(tree.nodes) + (tree.bytes - charged) as u64;
        self.session.spend(if result.is_err() {
            work.min(self.session.fuel_left())
        } else {
            work
        })?;
        let (total, page, remaining, last, confirmed_more) = result?;
        let rows = evaluator.finish_page();
        let left = remaining - rows.len() as u64;
        let next_key = if total.is_none() && confirmed_more && left > 0 {
            last
        } else {
            None
        };
        let value = Value::Array(rows.clone());
        self.session.page_result = Some(Ok(SqlPage {
            rows,
            total,
            next_key,
            remaining: cap.map(|_| left),
            effective_page: page,
            binding,
            examined,
            exact_numbered: exact,
            nodes_read: u64::from(tree.nodes),
            node_bytes_read: tree.bytes as u64,
        }));
        Ok(value)
    }
}
