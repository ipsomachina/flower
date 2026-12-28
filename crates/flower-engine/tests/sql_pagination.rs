//! Exercise the real guest entry point, catalog binding and session certificate.
extern crate alloc;
use flower_engine::{
    GroupStore,
    engine::{CallOptions, Engine, MutationOptions},
    pagination::{SqlPagePosition, SqlPageRequest},
    runtime::NativeRuntime,
};
use flower_sdk::{Principal, Value};

mod guest {
    use flower_sdk::{
        ReadCtx, SqlBudget, SqlQuery, Value,
        access::{FieldAccess, Operand, Policy, Rule},
        prelude::*,
    };
    #[derive(FlowerType)]
    pub struct Parcel {
        pub org: String,
        pub driver: String,
        pub priority: u32,
        pub label: String,
    }
    fn policy() -> Policy {
        Policy::new()
            .read(Operand::row(&["driver"]).eq(Operand::subject()))
            .write(Rule::allow())
            .field(
                "label",
                FieldAccess::new().read(Rule::deny()).write(Rule::allow()),
            )
    }
    #[collection(name="parcels",key=String,value=Parcel,access=policy,
        index(name="broad",fields(org,priority),ranked),
        index(name="exact",fields(org,driver,priority),ranked))]
    pub struct Parcels;
    #[derive(FlowerType)]
    pub struct Row {
        pub id: String,
        pub label: Omittable<String>,
    }
    const BUDGET: SqlBudget = SqlBudget::scan(1000, 1 << 20, 1_000_000);
    static ROUTE_PLAN: SqlQuery<(), Row> = SqlQuery::new(
        "route",
        "SELECT _key AS id, label FROM parcels WHERE org='north' AND driver='alice' ORDER BY priority DESC, _key ASC LIMIT ALL",
        BUDGET,
    );
    static CANDIDATES_PLAN: SqlQuery<(), Row> = SqlQuery::new(
        "candidates",
        "SELECT _key AS id, label FROM parcels WHERE org='north' AND priority>=1 ORDER BY priority DESC LIMIT ALL",
        BUDGET,
    );
    static REFERENCE_PLAN: SqlQuery<(), Row> = SqlQuery::new(
        "reference",
        "SELECT _key AS id, label FROM parcels WHERE org='north' AND driver='alice' ORDER BY priority DESC, _key ASC LIMIT 1000",
        BUDGET,
    );
    static MIXED_LIMITED_ASC: SqlQuery<(), Row> = SqlQuery::new(
        "mixed_limited_asc",
        "SELECT _key AS id, label FROM parcels WHERE org='north' AND priority>=0 ORDER BY priority ASC, _key DESC LIMIT ALL",
        SqlBudget::scan(1, 1 << 20, 1_000_000),
    );
    static MIXED_LIMITED_DESC: SqlQuery<(), Row> = SqlQuery::new(
        "mixed_limited_desc",
        "SELECT _key AS id, label FROM parcels WHERE org='north' AND priority>=0 ORDER BY priority DESC, _key ASC LIMIT ALL",
        SqlBudget::scan(1, 1 << 20, 1_000_000),
    );
    #[query]
    pub fn mixed_limited(ctx: &mut QueryCtx<'_, '_>, descending: bool) -> Result<Vec<Row>> {
        if descending {
            MIXED_LIMITED_DESC.page(ctx, &())
        } else {
            MIXED_LIMITED_ASC.page(ctx, &())
        }
    }

    static SPARSE_PLAN: SqlQuery<(), Row> = SqlQuery::new(
        "sparse",
        "SELECT _key AS id, label FROM parcels WHERE org='north' AND priority>=4 ORDER BY priority ASC LIMIT ALL",
        BUDGET,
    );
    #[query]
    pub fn sparse(ctx: &mut QueryCtx<'_, '_>) -> Result<Vec<Row>> {
        SPARSE_PLAN.page(ctx, &())
    }

    static INVENTORY_PLAN: SqlQuery<(), Row> = SqlQuery::new(
        "inventory",
        "SELECT _key AS id, label FROM parcels WHERE org='bulk' AND driver='alice' ORDER BY priority ASC, _key ASC LIMIT ALL",
        BUDGET,
    );
    #[query]
    pub fn inventory(ctx: &mut QueryCtx<'_, '_>) -> Result<Vec<Row>> {
        INVENTORY_PLAN.page(ctx, &())
    }

    static BULK_PLAN: SqlQuery<(), Row> = SqlQuery::new(
        "bulk",
        "SELECT _key AS id, label FROM parcels WHERE org='bulk' AND _key>='bulk-4096' ORDER BY priority ASC LIMIT 5000",
        SqlBudget::scan(5000, 8 << 20, 10_000_000),
    );
    static BULK_DESC: SqlQuery<(), Row> = SqlQuery::new(
        "bulk_desc",
        "SELECT _key AS id, label FROM parcels WHERE org='bulk' AND _key<='bulk-0255' ORDER BY priority DESC, _key DESC LIMIT 5000",
        SqlBudget::scan(5000, 8 << 20, 10_000_000),
    );
    #[query]
    pub fn bulk_reverse(ctx: &mut QueryCtx<'_, '_>) -> Result<Vec<Row>> {
        BULK_DESC.page(ctx, &())
    }
    #[query]
    pub fn bulk_reference(ctx: &mut QueryCtx<'_, '_>, descending: bool) -> Result<Vec<Row>> {
        if descending {
            BULK_DESC.run(ctx, &())
        } else {
            BULK_PLAN.run(ctx, &())
        }
    }
    #[collection(name = "settings", key = String, value = bool)]
    pub struct Settings;
    #[query]
    pub fn bulk(ctx: &mut QueryCtx<'_, '_>) -> Result<Vec<Row>> {
        if Settings::get(ctx, &"paused".into())?.unwrap_or(false) {
            return Err(flower_sdk::fail("paused", "Export paused"));
        }
        BULK_PLAN.page(ctx, &())
    }
    #[mutation]
    pub fn set_flag(ctx: &mut MutationCtx<'_, '_>, name: String) -> Result<()> {
        Settings::set(ctx, &name, &true)
    }

    #[mutation]
    pub fn seed_bulk(ctx: &mut MutationCtx<'_, '_>, start: u32, distinct: bool) -> Result<()> {
        for i in start..start + 256 {
            Parcels::set(
                ctx,
                &format!("bulk-{i:04}"),
                &Parcel {
                    org: "bulk".into(),
                    driver: "alice".into(),
                    priority: if distinct { i } else { 0 },
                    label: String::new(),
                },
            )?;
        }
        Ok(())
    }

    static PROBE_PLAN: SqlQuery<(), Row> = SqlQuery::new(
        "probe",
        "SELECT _key AS id, _key AS label FROM parcels WHERE org='probe' AND priority>=0 ORDER BY priority ASC LIMIT ALL",
        SqlBudget::scan(10, 3800, 100_000),
    );
    #[query]
    pub fn probe(ctx: &mut QueryCtx<'_, '_>) -> Result<Vec<Row>> {
        PROBE_PLAN.page(ctx, &())
    }

    #[mutation]
    pub fn seed_probe(ctx: &mut MutationCtx<'_, '_>) -> Result<()> {
        for (key, priority) in [("a".to_string(), 0), ("z".repeat(450), 1)] {
            Parcels::set(
                ctx,
                &key,
                &Parcel {
                    org: "probe".into(),
                    driver: "alice".into(),
                    priority,
                    label: String::new(),
                },
            )?;
        }
        Ok(())
    }
    #[query]
    pub fn explain(ctx: &mut QueryCtx<'_, '_>) -> Result<Value> {
        Ok(REFERENCE_PLAN.explain_typed(ctx)?.raw)
    }
    #[query]
    pub fn reference(ctx: &mut QueryCtx<'_, '_>) -> Result<Vec<Row>> {
        REFERENCE_PLAN.run(ctx, &())
    }
    #[mutation]
    pub fn relabel(ctx: &mut MutationCtx<'_, '_>) -> Result<()> {
        Parcels::set(
            ctx,
            &"id-001".into(),
            &Parcel {
                org: "north".into(),
                driver: "alice".into(),
                priority: 1,
                label: "changed".into(),
            },
        )
    }
    #[mutation]
    pub fn invalid_write(ctx: &mut MutationCtx<'_, '_>) -> Result<()> {
        let parcel = Parcel {
            org: "north".into(),
            driver: "alice".into(),
            priority: 2,
            label: "new".into(),
        };
        Parcels::set(ctx, &"new-before-invalid".into(), &parcel)?;
        // Catching the host failure must not publish the preceding index or row edit.
        let _ = Parcels::set(ctx, &"x".repeat(513), &parcel);
        Ok(())
    }
    #[derived]
    pub fn guest_clock(ctx: &mut DerivedCtx<'_, '_>) -> Result<f64> {
        ctx.clock()
    }

    fn clock_from_derived(ctx: &mut QueryCtx<'_, '_>) -> Result<Value> {
        ctx.get_derived("routes", "guest_clock", &Value::Object(Default::default()))
    }

    #[query]
    pub fn materialize_clock(ctx: &mut QueryCtx<'_, '_>) -> Result<Value> {
        clock_from_derived(ctx)
    }

    #[query]
    pub fn cached_input(ctx: &mut QueryCtx<'_, '_>) -> Result<Vec<Row>> {
        // Catching an unprovable dependency cannot grant an export certificate.
        let _ = clock_from_derived(ctx);
        ROUTE_PLAN.page(ctx, &())
    }

    #[query]
    pub fn timed_projection(ctx: &mut QueryCtx<'_, '_>) -> Result<Vec<Row>> {
        let mut rows = ROUTE_PLAN.page(ctx, &())?;
        if ctx.clock()? >= 50.0 {
            for row in &mut rows {
                row.id.clear();
            }
        }
        Ok(rows)
    }

    fn authenticate(
        ctx: &mut QueryCtx<'_, '_>,
        _: &Value,
        request: &flower_sdk::auth::AuthRequest,
    ) -> Result<Option<flower_sdk::Principal>> {
        if request.method == "guarded_route"
            && matches!(clock_from_derived(ctx)?, Value::Number(now) if now >= 50.0)
        {
            return Ok(None);
        }
        Ok(request.principal.clone())
    }

    static AUTH: flower_sdk::auth::Authorization = flower_sdk::auth::Authorization {
        authenticate: flower_sdk::auth::Authentication::Callback(authenticate),
        default: flower_sdk::auth::Access::Authenticated,
        sessions: flower_sdk::auth::Access::Authenticated,
        methods: &[],
    };

    #[query]
    pub fn guarded_route(ctx: &mut QueryCtx<'_, '_>) -> Result<Vec<Row>> {
        ROUTE_PLAN.page(ctx, &())
    }
    #[query]
    pub fn route(ctx: &mut QueryCtx<'_, '_>) -> Result<Vec<Row>> {
        ROUTE_PLAN.page(ctx, &())
    }
    #[query]
    pub fn candidates(ctx: &mut QueryCtx<'_, '_>) -> Result<Vec<Row>> {
        CANDIDATES_PLAN.page(ctx, &())
    }
    #[mutation]
    pub fn seed(ctx: &mut MutationCtx<'_, '_>) -> Result<()> {
        for i in 0..103 {
            let key = format!("id-{i:03}");
            Parcels::set(
                ctx,
                &key,
                &Parcel {
                    org: "north".into(),
                    driver: if i % 3 == 0 { "karim" } else { "alice" }.into(),
                    priority: i % 5,
                    label: "private".into(),
                },
            )?;
        }
        Ok(())
    }
    pub static APP: App = App::new(&[
        &AUTH,
        &GUEST_CLOCK,
        &MATERIALIZE_CLOCK,
        &CACHED_INPUT,
        &TIMED_PROJECTION,
        &GUARDED_ROUTE,
        &Parcels,
        &ROUTE_PLAN,
        &CANDIDATES_PLAN,
        &MIXED_LIMITED_ASC,
        &MIXED_LIMITED_DESC,
        &MIXED_LIMITED,
        &Settings,
        &SET_FLAG,
        &INVENTORY_PLAN,
        &INVENTORY,
        &BULK_DESC,
        &BULK_REVERSE,
        &BULK_REFERENCE,
        &BULK_PLAN,
        &BULK,
        &SEED_BULK,
        &SPARSE_PLAN,
        &SPARSE,
        &PROBE_PLAN,
        &PROBE,
        &SEED_PROBE,
        &REFERENCE_PLAN,
        &REFERENCE,
        &EXPLAIN,
        &INVALID_WRITE,
        &RELABEL,
        &ROUTE,
        &CANDIDATES,
        &SEED,
    ]);
}
fn seeded_engine() -> (tempfile::TempDir, Engine, Value, CallOptions) {
    let dir = tempfile::tempdir().unwrap();
    let mut engine = Engine::new(GroupStore::create(dir.path().join("routes")).unwrap());
    let guest = NativeRuntime::new(&guest::APP);
    engine
        .deploy(
            b"db",
            "routes",
            [17; 32],
            &[],
            &guest.manifest().unwrap(),
            Box::new(guest),
        )
        .unwrap();
    let args = Value::Object(Default::default());
    let options = CallOptions {
        principal: Some(Principal::new("alice".into(), None, None).unwrap()),
        ..Default::default()
    };
    engine
        .invoke_mutation(
            b"db",
            "routes",
            "seed",
            &args,
            &MutationOptions {
                call: options.clone(),
                ..Default::default()
            },
        )
        .unwrap();
    (dir, engine, args, options)
}

#[test]
fn typed_explain_keeps_the_ordinary_guest_contract() {
    let (_dir, engine, args, options) = seeded_engine();
    let raw = engine
        .invoke_query(b"db", "routes", "explain", &args, &options)
        .unwrap();
    let info = flower_sdk::SqlExplain::try_from(raw).unwrap();
    assert_eq!(info.version, 2);
    assert_eq!(info.collection, "parcels");
    assert_eq!(info.access, "bounded_collection_scan");
    assert_eq!(info.max_candidates, 1000);
    assert_eq!(
        info.raw.as_object().unwrap()["pagination"],
        Value::Bool(false)
    );
}

#[test]
fn projection_edit_never_rewrites_the_active_counted_index() {
    use flower_engine::{
        engine::PrepareOutcome, host::qualify_index, patch::decode_patch, storage::SnapshotTable,
    };
    let (_dir, mut engine, args, options) = seeded_engine();
    let index_rows = |engine: &Engine| {
        engine
            .snapshot()
            .unwrap()
            .scan_db_raw(SnapshotTable::IndexEntries, b"db")
            .unwrap()
    };
    let before = index_rows(&engine);
    let PrepareOutcome::Patch(prepared) = engine
        .prepare_mutation(
            b"db",
            "routes",
            "relabel",
            &args,
            &MutationOptions {
                call: options,
                ..Default::default()
            },
        )
        .unwrap()
    else {
        panic!("expected a mutation patch")
    };
    let patch = decode_patch(&prepared.patch).unwrap();
    let snapshot = engine.snapshot().unwrap();
    let ordinary = ["broad", "exact"].map(|name| {
        snapshot
            .intern_id(b"db", qualify_index("routes", "parcels", name).as_bytes())
            .unwrap()
            .unwrap()
    });
    assert_eq!(patch.records.len(), 1);
    assert!(
        patch
            .indexes
            .iter()
            .all(|edit| ordinary.contains(&edit.index))
    );
    engine
        .apply_patch(&prepared.patch, 101)
        .unwrap()
        .result
        .unwrap();
    assert_eq!(index_rows(&engine), before);
}

#[test]
fn invalid_ranked_write_preserves_rows_and_count_on_a_new_read() {
    let (_dir, mut engine, args, options) = seeded_engine();
    let result = |engine: &Engine| {
        let view = engine.reader().view().unwrap();
        let auth = view
            .authorize(b"db", "routes", "route", &args, &options)
            .unwrap();
        let page = view
            .sql_page(
                b"db",
                &auth,
                &args,
                &options,
                SqlPageRequest {
                    size: 256,
                    expected_binding: None,
                    position: SqlPagePosition::Numbered(1),
                },
            )
            .unwrap()
            .0;
        let oracle = engine
            .invoke_query(b"db", "routes", "reference", &args, &options)
            .unwrap();
        assert_eq!(oracle, Value::Array(page.rows.clone()));
        assert_eq!(page.total, Some(page.rows.len() as u64));
        (page.total, page.rows)
    };
    let before = result(&engine);
    let failure = engine
        .invoke_mutation(
            b"db",
            "routes",
            "invalid_write",
            &args,
            &MutationOptions {
                call: options.clone(),
                ..Default::default()
            },
        )
        .unwrap_err();
    assert_eq!(failure.code, "invalid_manifest");
    assert_eq!(result(&engine), before);
}

#[test]
fn prefer_ready_exact_plan_and_recheck_private_cursor_binding() {
    let (_dir, engine, args, options) = seeded_engine();
    let view = engine.reader().view().unwrap();
    let page = |name, position, expected_binding| {
        let auth = view.authorize(b"db", "routes", name, &args, &options)?;
        view.sql_page(
            b"db",
            &auth,
            &args,
            &options,
            SqlPageRequest {
                size: 7,
                position,
                expected_binding,
            },
        )
        .map(|(page, _)| page)
    };
    let numbered = page("route", SqlPagePosition::Numbered(u64::MAX), None).unwrap();
    assert_eq!(
        (numbered.total, numbered.effective_page, numbered.rows.len()),
        (Some(68), Some(10), 5)
    );
    assert!(
        numbered
            .rows
            .iter()
            .all(|r| !r.as_object().unwrap().contains_key("label"))
    );
    assert_eq!(
        page("candidates", SqlPagePosition::Numbered(1), None)
            .unwrap_err()
            .code,
        "SQL_PAGE_UNSUPPORTED"
    );
    let sequence = || SqlPagePosition::After {
        key: None,
        remaining: None,
    };
    let mut first = page("candidates", sequence(), None).unwrap();
    assert!(!first.exact_numbered);
    assert_eq!(first.remaining, None);
    let mut ids = Vec::new();
    loop {
        ids.extend(
            first
                .rows
                .into_iter()
                .map(|r| r.as_object().unwrap()["id"].as_str().unwrap().to_string()),
        );
        let Some(key) = first.next_key else {
            break;
        };
        let position = SqlPagePosition::After {
            key: Some(key),
            remaining: None,
        };
        first = page("candidates", position, Some(first.binding)).unwrap();
    }
    let mut expected = (0..103)
        .filter(|i| i % 3 != 0 && i % 5 != 0)
        .collect::<Vec<_>>();
    expected.sort_by_key(|i| (std::cmp::Reverse(i % 5), *i));
    assert_eq!(
        ids,
        expected
            .into_iter()
            .map(|i| format!("id-{i:03}"))
            .collect::<Vec<_>>()
    );
    assert_eq!(
        page(
            "route",
            SqlPagePosition::After {
                key: Some(vec![254]),
                remaining: None
            },
            Some([0; 32])
        )
        .unwrap_err()
        .code,
        "cursor_restart"
    );
    assert_eq!(
        engine
            .invoke_query(b"db", "routes", "route", &args, &options)
            .unwrap_err()
            .code,
        "SQL_PAGE_REQUIRED"
    );
}

#[test]
fn export_cannot_recall_an_unreported_clock_in_access_or_projection() {
    use flower_engine::{certificate::Validity, pagination::SqlPageError, storage::SnapshotTable};
    let (_dir, engine, args, mut options) = seeded_engine();
    options.timestamp_ms = Some(10);
    let at_open = engine
        .invoke_query(b"db", "routes", "materialize_clock", &args, &options)
        .unwrap();
    assert_eq!(at_open, Value::Number(10.0));
    let persisted = || {
        engine
            .snapshot()
            .unwrap()
            .scan_db_raw(SnapshotTable::Derived, b"db")
            .unwrap()
    };
    let original = persisted();
    assert_eq!(original.len(), 1);
    let view = engine.reader().view().unwrap();
    let auth = |name| view.authorize_export_certified(b"db", "routes", name, &args, &options);
    let page_request = || SqlPageRequest {
        size: 2,
        position: SqlPagePosition::After {
            key: None,
            remaining: None,
        },
        expected_binding: None,
    };
    // Prime the regular authorization memo with an authenticated answer and
    // a persisted derived value whose ordinary time validity is Stable.
    let (_, cached) = view
        .authorize_certified(b"db", "routes", "guarded_route", &args, &options)
        .unwrap();
    assert_eq!(cached.validity(), Validity::Stable);
    assert_eq!(auth("guarded_route").unwrap_err().code, "page_unsupported");
    let (fresh, access) = view
        .authorize_page_certified(b"db", "routes", "guarded_route", &args, &options)
        .unwrap();
    assert!(fresh.principal().is_some());
    assert_eq!(access.validity(), Validity::Polled);

    for name in ["timed_projection", "cached_input"] {
        let (allowed, _) = auth(name).unwrap();
        let err = view
            .sql_export_page(b"db", &allowed, &args, &options, page_request())
            .unwrap_err();
        assert!(matches!(err, SqlPageError::Host(f) if f.code == "SQL_PAGE_UNSUPPORTED"));
        let (page, cert) = view
            .sql_page_checked(b"db", &allowed, &args, &options, page_request())
            .unwrap();
        assert_eq!(page.rows.len(), 2);
        assert_eq!(cert.validity(), Validity::Polled);
    }
    let expiry = CallOptions {
        timestamp_ms: Some(50),
        ..options
    };
    assert_eq!(
        view.authorize_page_certified(b"db", "routes", "guarded_route", &args, &expiry)
            .unwrap_err()
            .code,
        flower_engine::auth::UNAUTHORIZED
    );
    assert_eq!(
        view.authorize_export_certified(b"db", "routes", "guarded_route", &args, &expiry)
            .unwrap_err()
            .code,
        flower_engine::auth::UNAUTHORIZED
    );
    // Page authorization and window reads never replace ordinary derived
    // outcomes with host-observed, instant-specific results.
    assert_eq!(persisted(), original);
}

#[test]
fn residual_lookahead_only_tests_visibility_and_the_predicate() {
    let (_dir, mut engine, args, options) = seeded_engine();
    engine
        .invoke_mutation(
            b"db",
            "routes",
            "seed_probe",
            &args,
            &MutationOptions {
                call: options.clone(),
                ..Default::default()
            },
        )
        .unwrap();
    let view = engine.reader().view().unwrap();
    let auth = view
        .authorize(b"db", "routes", "probe", &args, &options)
        .unwrap();
    let (page, _) = view
        .sql_page(
            b"db",
            &auth,
            &args,
            &options,
            SqlPageRequest {
                size: 1,
                position: SqlPagePosition::After {
                    key: None,
                    remaining: None,
                },
                expected_binding: None,
            },
        )
        .unwrap();
    assert_eq!(page.rows.len(), 1);
    assert_eq!(
        page.rows[0].as_object().unwrap()["id"],
        Value::String("a".into())
    );
    assert_eq!(page.examined, 2);
    assert!(page.next_key.is_some());
    let (last, _) = view
        .sql_page(
            b"db",
            &auth,
            &args,
            &options,
            SqlPageRequest {
                size: 1,
                position: SqlPagePosition::After {
                    key: page.next_key,
                    remaining: page.remaining,
                },
                expected_binding: Some(page.binding),
            },
        )
        .unwrap();
    assert_eq!(last.rows.len(), 1);
    assert_eq!(
        last.rows[0].as_object().unwrap()["id"],
        Value::String("z".repeat(450))
    );
    assert!(last.next_key.is_none());
}

#[test]
fn sparse_continuation_does_not_reread_the_leaf_for_each_filtered_row() {
    let (_dir, engine, args, options) = seeded_engine();
    let view = engine.reader().view().unwrap();
    let auth = view
        .authorize(b"db", "routes", "sparse", &args, &options)
        .unwrap();
    let (page, _) = view
        .sql_page(
            b"db",
            &auth,
            &args,
            &options,
            SqlPageRequest {
                size: 1,
                position: SqlPagePosition::After {
                    key: None,
                    remaining: None,
                },
                expected_binding: None,
            },
        )
        .unwrap();
    assert_eq!(
        page.rows[0].as_object().unwrap()["id"],
        Value::String("id-004".into())
    );
    eprintln!(
        "sparse probe: {} node reads, {} bytes, {} candidates",
        page.nodes_read, page.node_bytes_read, page.examined
    );
    assert_eq!(page.examined, 86);
    assert!(
        page.nodes_read < u64::from(page.examined),
        "visited {} nodes for {} candidates",
        page.nodes_read,
        page.examined
    );
    assert!(page.next_key.is_some());
}

#[test]
fn a_mixed_order_candidate_limit_does_not_certify_the_last_page() {
    let (_dir, engine, _, options) = seeded_engine();
    let view = engine.reader().view().unwrap();
    for descending in [false, true] {
        let args = Value::Object([("descending".into(), Value::Bool(descending))].into());
        let auth = view
            .authorize(b"db", "routes", "mixed_limited", &args, &options)
            .unwrap();
        let err = view
            .sql_page(
                b"db",
                &auth,
                &args,
                &options,
                SqlPageRequest {
                    size: 1,
                    position: SqlPagePosition::After {
                        key: None,
                        remaining: None,
                    },
                    expected_binding: None,
                },
            )
            .unwrap_err();
        assert_eq!(err.code, flower_sql::SQL_BUDGET);
    }
}

fn seed_bulk(engine: &mut Engine, options: &CallOptions, distinct: bool, rows: usize) {
    for start in (0..rows).step_by(256) {
        engine
            .invoke_mutation(
                b"db",
                "routes",
                "seed_bulk",
                &Value::Object(
                    [
                        ("start".into(), Value::Number(start as f64)),
                        ("distinct".into(), Value::Bool(distinct)),
                    ]
                    .into(),
                ),
                &MutationOptions {
                    call: options.clone(),
                    ..Default::default()
                },
            )
            .unwrap();
    }
}

#[test]
fn residual_export_keeps_collection_proof_after_thousands_of_candidates() {
    let (_dir, mut engine, args, options) = seeded_engine();
    seed_bulk(&mut engine, &options, false, 4352);
    let view = engine.reader().view().unwrap();
    let (auth, _) = view
        .authorize_export_certified(b"db", "routes", "bulk", &args, &options)
        .unwrap();
    let (page, cert) = view
        .sql_export_page(
            b"db",
            &auth,
            &args,
            &options,
            SqlPageRequest {
                size: 1,
                position: SqlPagePosition::After {
                    key: None,
                    remaining: None,
                },
                expected_binding: None,
            },
        )
        .unwrap();
    assert_eq!(page.examined, 4098);
    assert_eq!(
        page.rows[0].as_object().unwrap()["id"].as_str(),
        Some("bulk-4096")
    );
    assert!(page.next_key.is_some());
    assert!(
        !cert.is_broad(),
        "sequential reads already observe the collection"
    );
    assert_eq!(cert.dependencies(), 2);

    use flower_engine::{certificate::ChangeSet, engine::PrepareOutcome, patch::decode_patch};
    for (method, args, touched) in [
        (
            "set_flag",
            Value::Object([("name".into(), Value::String("other".into()))].into()),
            false,
        ),
        (
            "set_flag",
            Value::Object([("name".into(), Value::String("paused".into()))].into()),
            true,
        ),
        ("relabel", args, true),
    ] {
        let PrepareOutcome::Patch(prepared) = engine
            .prepare_mutation(
                b"db",
                "routes",
                method,
                &args,
                &MutationOptions {
                    call: options.clone(),
                    ..Default::default()
                },
            )
            .unwrap()
        else {
            panic!("expected a mutation patch");
        };
        let patch = decode_patch(&prepared.patch).unwrap();
        assert_eq!(
            cert.touched_by(&ChangeSet::of_patch(&patch).unwrap()),
            touched
        );
    }
}

#[test]
fn sparse_sorted_ranges_resume_across_leaves_in_both_directions() {
    let (_dir, mut engine, args, options) = seeded_engine();
    seed_bulk(&mut engine, &options, true, 4352);
    let view = engine.reader().view().unwrap();
    for (name, descending) in [("bulk", false), ("bulk_reverse", true)] {
        let arguments = Value::Object([("descending".into(), Value::Bool(descending))].into());
        let oracle = view
            .authorize(b"db", "routes", "bulk_reference", &arguments, &options)
            .unwrap();
        let Value::Array(expected) = view.query_as(b"db", &oracle, &arguments, &options).unwrap()
        else {
            panic!("expected SQL rows")
        };
        assert_eq!(expected.len(), 256);
        let (auth, _) = view
            .authorize_export_certified(b"db", "routes", name, &args, &options)
            .unwrap();
        let mut position = SqlPagePosition::After {
            key: None,
            remaining: None,
        };
        let mut binding = None;
        let mut exported = Vec::new();
        loop {
            let (page, cert) = view
                .sql_export_page(
                    b"db",
                    &auth,
                    &args,
                    &options,
                    SqlPageRequest {
                        size: 17,
                        position,
                        expected_binding: binding,
                    },
                )
                .unwrap();
            assert!(!cert.is_broad());
            if exported.is_empty() {
                eprintln!(
                    "{name}: {} examined, {} nodes, {} node bytes",
                    page.examined, page.nodes_read, page.node_bytes_read
                );
                assert_eq!(page.examined, 4096 + 17 + 1);
            }
            exported.extend(page.rows);
            let Some(key) = page.next_key else {
                break;
            };
            binding = Some(page.binding);
            position = SqlPagePosition::After {
                key: Some(key),
                remaining: page.remaining,
            };
        }
        assert_eq!(exported, expected);
    }
}

#[test]
fn export_limit_all_crosses_the_ordinary_sql_ceiling_in_bounded_views() {
    const ROWS: usize = 10_240;
    let (_dir, mut engine, args, options) = seeded_engine();
    seed_bulk(&mut engine, &options, true, ROWS);
    let mut position = SqlPagePosition::After {
        key: None,
        remaining: None,
    };
    let mut expected_binding = None;
    for start in (0..ROWS).step_by(256) {
        let view = engine.reader().view().unwrap();
        let (auth, _) = view
            .authorize_export_certified(b"db", "routes", "inventory", &args, &options)
            .unwrap();
        let (page, _) = view
            .sql_export_page(
                b"db",
                &auth,
                &args,
                &options,
                SqlPageRequest {
                    size: 256,
                    position,
                    expected_binding,
                },
            )
            .unwrap();
        assert_eq!(page.examined, 256);
        assert_eq!(page.rows.len(), 256);
        assert_eq!(page.remaining, None);
        for (i, row) in (start..).zip(&page.rows) {
            let row = row.as_object().unwrap();
            assert_eq!(row["id"], Value::String(format!("bulk-{i:04}")));
            assert!(!row.contains_key("label"), "projected masks still apply");
        }
        // Exactly full final pages must also certify end-of-result.
        assert_eq!(page.next_key.is_none(), start + 256 == ROWS);
        expected_binding = Some(page.binding);
        position = SqlPagePosition::After {
            key: page.next_key,
            remaining: None,
        };
    }
}
