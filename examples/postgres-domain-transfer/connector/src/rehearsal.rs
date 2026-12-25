//! End-to-end transfer rehearsal. Destructive checks run exclusively against
//! the private processes provisioned here, including when a check fails.
use crate::{
    array, extend,
    flower::{Flower, FlowerError},
    inbound, logical, number,
    outbound::{self, QUEUE},
    pg::Pg,
    processes::{PrivateNode, flower_node, pg_bin, postgres},
    text,
};
use anyhow::{Context, Result, bail, ensure};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    env,
    fs::{self, File},
    io,
    path::{Path, PathBuf},
    process::Command,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    thread::{self, sleep},
    time::{Duration, Instant},
};
mod inbound_rehearsal;
pub use inbound_rehearsal::barrier;

const PLAN_DELAY: Duration = Duration::from_millis(25);

#[derive(clap::Args)]
pub struct Args {
    #[arg(long)]
    node: PathBuf,
    #[arg(long)]
    wasm: PathBuf,
    /// New directory for logs, evidence and export.
    #[arg(long)]
    output_dir: Option<PathBuf>,
    #[arg(long, default_value_t = 512)]
    rows: usize,
    /// Writes in each of four alternating rounds.
    #[arg(long, default_value_t = 100)]
    writes: usize,
}

pub(crate) struct Connections {
    pub admin: String,
    pub operator: String,
    pub planner: String,
    pub worker: String,
    client: String,
}

pub(crate) fn provision(dsn: &str) -> Result<Connections> {
    outbound::setup(dsn)?;
    use std::{io::Write, process::Stdio};
    // Embed the setup script so a copied command works outside the checkout.
    let mut psql = Command::new(pg_bin()?.join("psql"))
        .args([
            "-Xq",
            "-v",
            "ON_ERROR_STOP=1",
            "--single-transaction",
            "-d",
            dsn,
            "-f",
        ])
        .arg("-")
        .stdin(Stdio::piped())
        .spawn()?;
    let write = psql
        .stdin
        .take()
        .context("missing psql input")?
        .write_all(include_bytes!("../../operator.sql"));
    let status = psql.wait()?;
    write?;
    ensure!(status.success(), "failed to provision operator");
    let admin = Pg::connect(dsn)?;
    for role in ["planner", "worker", "client"] {
        admin.exec(&format!(
            "CREATE ROLE rehearsal_{role} LOGIN IN ROLE delivery_{role}"
        ))?;
    }
    Ok(Connections {
        admin: dsn.to_owned(),
        operator: format!("{dsn} user=delivery_transfer_operator"),
        planner: format!("{dsn} user=rehearsal_planner"),
        worker: format!("{dsn} user=rehearsal_worker"),
        client: format!("{dsn} user=rehearsal_client"),
    })
}

fn rejected<T>(result: Result<T>, expected: &str) -> Result<String> {
    let Err(error) = result else {
        bail!("expected refusal containing {expected}")
    };
    let msg = format!("{error:#}");
    ensure!(
        msg.to_lowercase().contains(&expected.to_lowercase()),
        "unexpected refusal: {msg}"
    );
    Ok(msg.lines().next().unwrap_or_default().into())
}

pub(crate) fn resume(pg: &Connections, f: &Flower) -> Result<Value> {
    inbound::resume(&pg.operator, f, &mut |_, _| Ok(()))
}
pub(crate) fn bootstrap(pg: &Connections, f: &Flower, rebuild: bool) -> Result<Value> {
    inbound::bootstrap(&pg.operator, f, rebuild, &mut |_, _| Ok(()))
}
pub(crate) fn plan(f: &Flower, status: &Value, id: &str) -> Result<Value> {
    let mut selected = None;
    outbound::pages(f, status, "rows", |row| {
        if row["id"] == id {
            selected = Some(row.clone());
        }
        Ok(())
    })?;
    selected.with_context(|| format!("missing plan: {id}"))
}

pub(crate) fn drain(pg: &Connections, node: &PrivateNode, f: &Flower) -> Result<Value> {
    let start = Instant::now();
    let mut processed = 0;
    let db = Pg::session(&pg.worker)?;
    let client = reqwest::blocking::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(10))
        .build()?;
    while start.elapsed() < Duration::from_secs(120) {
        let batch = outbound::worker_once(&db, f, "recipient", 30000, true)?;
        let claimed = number(&batch["claimed"])?;
        processed += claimed;
        if claimed == 0 {
            // A delayed or expired lease can outlive an empty poll.
            let resp = client
                .get(format!(
                    "{}/v1/queue/stats?db=deliveries&queue={QUEUE}",
                    node.url
                ))
                .bearer_auth(&node.worker_token)
                .send()?
                .error_for_status()?;
            let counts: Value = serde_json::from_slice(&resp.bytes()?)?;
            ensure!(
                counts["ok"] == true && counts["dead"] == 0,
                "unexpected queue state: {counts}"
            );
            if counts["pending"] == 0 && counts["claimed"] == 0 {
                return Ok(json!({"seconds":start.elapsed().as_secs_f64(),"claims":processed}));
            }
            sleep(PLAN_DELAY);
        }
    }
    bail!("recipient did not drain")
}

/// A background operation signals readiness after it has started real work.
/// Joining reports errors to the controller, including on an early stop.
pub(crate) struct Job<T> {
    stop: Arc<AtomicBool>,
    work: Option<thread::JoinHandle<Result<T>>>,
}

impl<T: Send + 'static> Job<T> {
    pub fn spawn(
        run: impl FnOnce(&AtomicBool, mpsc::Sender<()>) -> Result<T> + Send + 'static,
    ) -> Result<Self> {
        let (ready, rx) = mpsc::channel();
        let stop = Arc::new(AtomicBool::new(false));
        let flag = stop.clone();
        let work = thread::spawn(move || run(&flag, ready));
        let job = Self {
            stop,
            work: Some(work),
        };
        if rx.recv_timeout(Duration::from_secs(30)).is_err() {
            job.finish()?;
            bail!("background operation did not start");
        }
        Ok(job)
    }

    pub fn done(&self) -> bool {
        self.work
            .as_ref()
            .is_none_or(thread::JoinHandle::is_finished)
    }

    pub fn finish(mut self) -> Result<T> {
        self.stop.store(true, Ordering::Relaxed);
        self.work
            .take()
            .context("missing background worker")?
            .join()
            .map_err(|_| anyhow::anyhow!("background worker panicked"))?
    }
}

impl<T> Drop for Job<T> {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(worker) = self.work.take() {
            let _ = worker.join();
        }
    }
}

pub(crate) fn follow(dsn: String, f: Flower) -> Result<Job<()>> {
    Job::spawn(move |stop, ready| {
        inbound::follow(&dsn, &f, stop, || {
            let _ = ready.send(());
        })?;
        Ok(())
    })
}

pub(crate) fn planner(dsn: String) -> Result<Job<Vec<Instant>>> {
    Job::spawn(move |stop, ready| {
        let mut writes = vec![];
        while !stop.load(Ordering::Relaxed) {
            Pg::connect(&dsn)?
                .exec("UPDATE public.route_plan SET stops=stops+1 WHERE id='planning-live'")?;
            writes.push(Instant::now());
            if writes.len() == 1 {
                ready.send(())?;
            }
            sleep(PLAN_DELAY);
        }
        Ok(writes)
    })
}

pub(crate) fn receiver(
    dsn: String,
    f: Flower,
    coalesce: Option<u64>,
    idle: Duration,
) -> Result<Job<()>> {
    Job::spawn(move |stop, ready| {
        let db = Pg::session(&dsn)?;
        let mut signal = Some(ready);
        while !stop.load(Ordering::Relaxed) {
            let batch = outbound::worker_once(&db, &f, "recipient", 30000, coalesce == Some(0))?;
            if let Some(signal) = signal.take() {
                signal.send(())?;
            }
            let n = usize::try_from(number(&batch["claimed"])?)?;
            let delay = match coalesce {
                Some(window) if n > 0 => {
                    outbound::worker_delay(n, if f.batch_complete() { window } else { 0 }, 0)
                }
                _ => idle,
            };
            // Sleep in short slices so even a long cadence is interruptible.
            let start = Instant::now();
            while !stop.load(Ordering::Relaxed) && start.elapsed() < delay {
                sleep(
                    delay
                        .saturating_sub(start.elapsed())
                        .min(Duration::from_millis(50)),
                );
            }
        }
        Ok(())
    })
}

pub(crate) fn percentile(sorted: &[f64], p: usize) -> f64 {
    sorted[(p * sorted.len()).div_ceil(100) - 1]
}

fn benchmark(
    pg: &Connections,
    node: &PrivateNode,
    operator: &Flower,
    app: &Flower,
    worker: &Flower,
    count: usize,
) -> Result<Value> {
    let mut samples = [vec![], vec![]];
    let mut drains = vec![];
    let mut updates = vec![];
    let mut latest = 0;
    for (run, enabled) in [false, true, true, false].into_iter().enumerate() {
        let plans = planner(pg.planner.clone())?;
        let background = if enabled {
            Some((
                receiver(
                    pg.worker.clone(),
                    worker.clone(),
                    Some(outbound::DEFAULT_COALESCE_MS),
                    Duration::from_millis(5),
                )?,
                follow(pg.operator.clone(), operator.clone())?,
            ))
        } else {
            None
        };
        for n in 0..count {
            let start = Instant::now();
            let receipt = app.mark("parcel-load", &format!("bench-{run}-{n}"))?;
            samples[usize::from(enabled)].push(start.elapsed().as_secs_f64() * 1000.);
            latest += 1;
            ensure!(
                receipt["version"] == latest,
                "receipt sequence diverged: {receipt}"
            );
        }
        if let Some((worker, stream)) = background {
            stream.finish()?;
            worker.finish()?;
        }
        updates.push(plans.finish()?.len());
        drains.push(extend(
            drain(pg, node, worker)?,
            json!({"mode":if enabled {"enabled"}else{"disabled"}}),
        ));
        resume(pg, operator)?;
    }
    let mut summary = json!({});
    for (name, times) in ["disabled", "enabled"].into_iter().zip(&mut samples) {
        times.sort_by(f64::total_cmp);
        summary[name] = json!({"writes":times.len(),"p95_ms":percentile(times,95),"p99_ms":percentile(times,99)});
    }
    Ok(json!({"writes":summary,"drain":drains,"route_updates_per_round":updates}))
}

fn wrong_source(pg: &Connections, f: &Flower) -> Result<String> {
    Pg::connect(&pg.admin)?.exec("CREATE DATABASE other_source")?;
    let dsn = format!("{} dbname=other_source", pg.admin);
    outbound::setup(&dsn)?;
    Pg::connect(&dsn)?.exec("INSERT INTO public.route_plan VALUES ('other','west',0)")?;
    let prior = outbound::pg_deliver(&dsn, "other-receipt", "other")?;
    let before = f.status()?;
    let refusal = rejected(outbound::adopt(&dsn, f), "source")?;
    ensure!(
        outbound::control(&dsn)?["phase"] == "postgres"
            && outbound::pg_deliver(&dsn, "other-receipt", "other")? == prior
            && f.status()? == before,
        "rejected adoption modified a live source"
    );
    Ok(refusal)
}

fn adoption_retry(pg: &Connections, f: &Flower, app: &Flower) -> Result<Value> {
    let prior = outbound::pg_deliver(&pg.client, "before-adoption", "parcel-pre")?;
    rejected(
        outbound::adopt_with_hook(&pg.operator, f, || bail!("lost the committed enable reply")),
        "enable reply",
    )?;
    let gate = outbound::control(&pg.operator)?;
    ensure!(
        gate["phase"] == "adopting" && f.status()?["authority"] == "flower",
        "{gate}"
    );
    rejected(
        outbound::pg_deliver(&pg.client, "adoption-retry", "parcel-pre"),
        "fenced",
    )?;
    ensure!(
        app.mark("parcel-pre", "before-adoption")? == prior,
        "lost adopted receipt"
    );
    let current = app.mark("parcel-pre", "adoption-retry")?;
    outbound::adopt(&pg.operator, f)?;
    ensure!(
        outbound::control(&pg.operator)?["phase"] == "flower"
            && app.mark("parcel-pre", "adoption-retry")? == current,
        "duplicate adoption changed receipt"
    );
    Ok(json!({"imported":prior,"accepted_while_adopting":current}))
}

fn apply_event(pg: &Connections, adoption: &Value, receipt: &Value) -> Result<Value> {
    Pg::connect(&pg.worker)?.one(
        "SELECT delivery_bridge.apply_event($1,$2,$3,$4)",
        &[
            text(adoption)?,
            text(&receipt["command_id"])?,
            text(&receipt["id"])?,
            &number(&receipt["version"])?.to_string(),
        ],
    )
}

fn redelivery(
    pg: &Connections,
    app: &Flower,
    node: &mut PrivateNode,
    worker: &Flower,
) -> Result<Value> {
    let receipt = app.mark("parcel-crash", "arrived")?;
    let mut crashed = node
        .command(&env::current_exe()?)
        .args(["outbound", "worker", "--once", "--lease-ms", "250"])
        .env("FLOWER_TRANSFER_FAILPOINT", "after_recipient_commit")
        .env("PG_DSN", &pg.worker)
        .env("FLOWER_TOKEN", &node.worker_token)
        .spawn()?;
    let start = Instant::now();
    let status = loop {
        if let Some(status) = crashed.try_wait()? {
            break status;
        }
        if start.elapsed() > Duration::from_secs(30) {
            crashed.kill()?;
            crashed.wait()?;
            bail!("worker failed to reach commit failpoint")
        }
        sleep(Duration::from_millis(10));
    };
    ensure!(status.code() == Some(86), "expected exit 86, got {status}");
    let db = Pg::connect(&pg.admin)?;
    let effect = || {
        db.one(
            "SELECT command_id,version FROM delivery_bridge.effects WHERE id='parcel-crash'",
            &[],
        )
    };
    ensure!(
        effect()? == json!(["arrived", 1]),
        "recipient did not commit"
    );
    node.crash_and_restart()?;
    ensure!(
        app.mark("parcel-crash", "arrived")? == receipt,
        "lost receipt after restart"
    );
    let seen = Arc::new(Mutex::new(Value::Null));
    let observed = seen.clone();
    let mut trace = worker.clone();
    trace.observer = Some(Arc::new(move |event| {
        if event.path == "/v1/queue/poll" {
            *observed.lock().unwrap() = event.result["items"].clone();
        }
    }));
    let start = Instant::now();
    let receiver = Pg::session(&pg.worker)?;
    let batch = loop {
        let batch = outbound::worker_once(&receiver, &trace, "redelivery", 30000, true)?;
        if number(&batch["claimed"])? > 0 {
            break batch;
        }
        ensure!(
            start.elapsed() < Duration::from_secs(15),
            "expired claim not redelivered"
        );
        sleep(PLAN_DELAY);
    };
    ensure!(
        batch["duplicates"] == 1 && batch["applied"] == 0,
        "duplicate event applied twice: {batch}"
    );
    let items = seen.lock().unwrap().clone();
    let adoption = outbound::control(&pg.operator)?["adoption"].clone();
    ensure!(
        array(&items)?.len() == 1
            && items[0]["payload"] == json!({"adoption":adoption,"receipt":receipt})
            && number(&items[0]["attempts"])? >= 2,
        "wrong redelivery: {items}"
    );
    let delivered = db.one(
        "SELECT command_id,id,version FROM delivery_bridge.receipts WHERE command_id='arrived'",
        &[],
    )?;
    ensure!(
        effect()? == json!(["arrived", 1]) && delivered == json!(["arrived", "parcel-crash", 1]),
        "wrong receipt after retry"
    );
    ensure!(
        app.mark("parcel-crash", "arrived")? == receipt,
        "changed receipt after replay"
    );
    app.mark("parcel-crash", "second")?;
    let third = app.mark("parcel-crash", "third")?;
    let wrong = rejected(
        apply_event(
            pg,
            &json!("another-adoption"),
            &json!({"command_id":"wrong-recipient","id":"parcel-crash","version":2}),
        ),
        "different delivery adoption",
    )?;
    ensure!(
        effect()? == json!(["arrived", 1]),
        "wrong adoption changed ledger"
    );
    let outcome = apply_event(pg, &adoption, &third)?;
    ensure!(
        outcome == json!(["deferred"]) && effect()? == json!(["arrived", 1]),
        "accepted third before second"
    );
    drain(pg, node, worker)?;
    ensure!(effect()? == json!(["third", 3]), "wrong final effect");
    Ok(
        json!({"receipt":receipt,"attempts":items[0]["attempts"],"node_crash_recovered":true,"redelivery":batch,
        "wrong_adoption":wrong,"third_before_second":outcome[0],"final_effect":["third",3]}),
    )
}

fn handback(
    pg: &Connections,
    f: &Flower,
    app: &Flower,
    worker: &Flower,
    path: &Path,
) -> Result<Value> {
    let held = app.mark("parcel-pre", "stale-worker")?;
    let claims = worker.poll(QUEUE, "paused-worker", 1, 120000)?;
    let adoption = outbound::control(&pg.operator)?["adoption"].clone();
    ensure!(
        claims.items.len() == 1
            && claims.items[0]["payload"] == json!({"adoption":adoption,"receipt":held}),
        "missing paused claim"
    );
    let planning = pg.planner.clone();
    let planner = Job::spawn(move |stop, ready| {
        let mut plans = 0;
        while !stop.load(Ordering::Relaxed) {
            Pg::connect(&planning)?.execute(
                "UPDATE public.route_plan SET stops=$1 WHERE id='planning-live'",
                &[&(plans + 1).to_string()],
            )?;
            plans += 1;
            if plans == 1 {
                ready.send(())?;
            }
            sleep(Duration::from_millis(8));
        }
        Ok(plans)
    })?;
    let sender = app.clone();
    let traffic = Job::spawn(move |stop, ready| {
        let mut accepted = vec![];
        let mut refused = 0;
        let mut last_accepted = None;
        let mut first_fenced = None;
        while !stop.load(Ordering::Relaxed) {
            let sent = Instant::now();
            let command = format!("traffic-{}", accepted.len() + refused);
            match sender.mark("parcel-live", &command) {
                Ok(receipt) => {
                    accepted.push(receipt);
                    last_accepted = Some(sent);
                }
                Err(e)
                    if e.downcast_ref::<FlowerError>()
                        .is_some_and(|e| e.code == "FENCED") =>
                {
                    refused += 1;
                    first_fenced.get_or_insert_with(Instant::now);
                }
                Err(e) => return Err(e),
            }
            if accepted.len() + refused == 1 {
                ready.send(())?;
            }
            sleep(Duration::from_millis(10));
        }
        Ok((
            accepted,
            refused,
            last_accepted.context("no accepted traffic")?,
            first_fenced.context("no fenced traffic")?,
        ))
    })?;
    let client = pg.client.clone();
    let probe = Job::spawn(move |stop, ready| {
        let mut last_refusal = None;
        while !stop.load(Ordering::Relaxed) {
            let sent = Instant::now();
            match outbound::pg_deliver(&client, "opening-probe", "parcel-pre") {
                Ok(_) => {
                    return Ok((
                        last_refusal.context("missing PostgreSQL fence")?,
                        Instant::now(),
                    ));
                }
                Err(e) if e.to_string().contains("fenced") => {
                    if last_refusal.is_none() {
                        ready.send(())?;
                    }
                    last_refusal = Some(sent);
                }
                Err(e) => return Err(e),
            }
            sleep(Duration::from_millis(5));
        }
        bail!("PostgreSQL probe did not observe handback")
    })?;
    let mut refusals = json!({});
    let stopped = outbound::cutover(&pg.operator, f, path, || {
        refusals["old_flower"] = json!(rejected(app.mark("parcel-live", "late"), "FENCED")?);
        refusals["new_postgres"] = json!(rejected(
            outbound::pg_deliver(&pg.client, "late", "parcel-live"),
            "fenced"
        )?);
        ensure!(
            app.mark("parcel-crash", "arrived")?["version"] == 1,
            "lost fenced replay"
        );
        // Preserve the plan count but change the set of keys after the snapshot.
        Pg::connect(&pg.planner)?.exec("BEGIN;
            UPDATE public.route_plan SET route='after fence' WHERE id='planning-live';
            DELETE FROM public.route_plan WHERE id='parcel-load';
            INSERT INTO public.route_plan VALUES ('replacement-after-fence',NULL,-9223372036854775808);
            COMMIT")?;
        bail!("operator stopped at fence")
    });
    rejected(stopped, "operator stopped at fence")?;
    let result = outbound::cutover(&pg.operator, f, path, || Ok(()))?;
    let start = Instant::now();
    while !probe.done() && start.elapsed() < Duration::from_secs(5) {
        sleep(Duration::from_millis(5));
    }
    let (last_pg_refusal, pg_success) = probe.finish()?;
    let (accepted, refused, last_flower, first_fenced) = traffic.finish()?;
    let plans = planner.finish()?;
    ensure!(
        !accepted.is_empty() && refused > 0 && plans > 0,
        "traffic was not concurrent"
    );
    for item in &accepted {
        ensure!(
            outbound::pg_deliver(&pg.client, text(&item["command_id"])?, text(&item["id"])?)?
                == *item,
            "receipt changed after handback: {item}"
        );
    }
    let db = Pg::connect(&pg.client)?;
    ensure!(
        db.one(
            "SELECT count(*) FROM delivery_exit.receipts WHERE id='parcel-live'",
            &[]
        )?[0]
            == accepted.len(),
        "wrong receipt count"
    );
    ensure!(
        db.one(
            "SELECT stops,route FROM delivery_exit.route_plan WHERE id='planning-live'",
            &[]
        )? == json!([plans, "after fence"]),
        "lost concurrent planning update"
    );
    ensure!(
        db.one(
            "SELECT id,route,stops FROM delivery_exit.route_plan
        WHERE id IN ('parcel-load','replacement-after-fence')",
            &[]
        )? == json!(["replacement-after-fence", null, i64::MIN]),
        "wrong post-fence key set"
    );
    ensure!(
        outbound::pg_deliver(&pg.client, "bench-0-0", "parcel-load")?["version"] == 1,
        "lost deleted plan decision"
    );
    refusals["late_worker"] = json!(rejected(apply_event(pg, &adoption, &held), "fenced")?);
    ensure!(
        outbound::pg_deliver(&pg.client, text(&held["command_id"])?, text(&held["id"])?)? == held
            && outbound::pg_deliver(&pg.client, "arrived", "parcel-crash")?["version"] == 1
            && f.status()?["authority"] == "retired",
        "wrong final authority or historical receipt"
    );
    Ok(json!({"cutover":result,"observed_command_gap_ms":{
            "lower":last_pg_refusal.saturating_duration_since(first_fenced).as_secs_f64()*1000.,
            "upper":pg_success.saturating_duration_since(last_flower).as_secs_f64()*1000.},
        "accepted_traffic":accepted.len(),"refused_old_writer":refused,"concurrent_planning_commits":plans,
        "refusals":refusals,"resumed_after_fence":true,"export_bytes":path.metadata()?.len()}))
}

fn verify_offline(
    pg: &Connections,
    node: &mut PrivateNode,
    report: &mut Value,
    logs: &Path,
) -> Result<()> {
    node.stop()?;
    // A SQL-only client must be able to deliver once Flower has exited.
    let command =
        "SELECT row_to_json(r) FROM delivery_bridge.mark('after-stop','parcel-crash') AS r";
    let out = Command::new(pg_bin()?.join("psql"))
        .args([
            "-XqAt",
            "-v",
            "ON_ERROR_STOP=1",
            "-d",
            &pg.client,
            "-c",
            command,
        ])
        .output()?;
    ensure!(
        out.status.success(),
        "standalone SQL failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let following: Value = serde_json::from_slice(&out.stdout)?;
    Pg::connect(&pg.planner)?.exec("DELETE FROM public.route_plan WHERE id='parcel-crash'")?;
    ensure!(
        Pg::connect(&pg.client)?
            .query(
                "SELECT id FROM delivery_exit.route_plan WHERE id='parcel-crash'",
                &[]
            )?
            .is_empty(),
        "planned deletion failed"
    );
    ensure!(
        outbound::pg_deliver(&pg.client, "after-stop", "parcel-crash")? == following
            && following["version"] == 4
            && outbound::pg_deliver(&pg.client, "before-adoption", "parcel-pre")?
                == report["adoption_retry"]["imported"],
        "standalone receipts diverged"
    );
    report["standalone"] = following;
    Pg::connect(&pg.admin)?
        .exec("CREATE DATABASE independent_reader OWNER delivery_transfer_operator")?;
    let dsn = format!("{} dbname=independent_reader", pg.operator);
    // No bridge tables, deployment or other connector files in this directory.
    let isolated = tempfile::tempdir()?;
    let reader = isolated.path().join("delivery-reader");
    fs::copy(env::current_exe()?, &reader)?;
    let out = Command::new(&reader)
        .args(["outbound", "import"])
        .arg(logs.join("delivery.jsonl"))
        .current_dir(isolated.path())
        .env("PG_DSN", &dsn)
        .output()?;
    ensure!(
        out.status.success(),
        "isolated import failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let loaded: Value = serde_json::from_slice(&out.stdout)?;
    let cut = &report["handback"]["cutover"];
    ensure!(
        loaded == cut["artifact"],
        "isolated import changed the artifact"
    );
    let db = Pg::connect(&dsn)?;
    let frozen = db.one(
        "SELECT id FROM delivery_stage.plans WHERE id IN ('parcel-load','replacement-after-fence')",
        &[],
    )?;
    ensure!(
        frozen == json!(["parcel-load"]),
        "isolated snapshot includes post-fence keys"
    );
    let verified = db.transaction(|db| outbound::hash_plans(db, "delivery_stage.plans"))?;
    ensure!(
        verified == json!({"rows":cut["proof"]["rows"],"sha256":cut["proof"]["sha256"]}),
        "isolated plans mismatch"
    );
    let source = Pg::connect(&pg.operator)?;
    let mut digest = Sha256::new();
    let mut count = 0;
    db.exec(r#"BEGIN; DECLARE restored CURSOR FOR SELECT command_id,id,version FROM delivery_stage.receipts ORDER BY command_id COLLATE "C""#)?;
    source.exec(r#"BEGIN; DECLARE sealed CURSOR FOR SELECT command_id,id,version FROM delivery_bridge.receipts ORDER BY command_id COLLATE "C""#)?;
    loop {
        let actual = db.query("FETCH 64 FROM restored", &[])?;
        let expected = source.query("FETCH 64 FROM sealed", &[])?;
        ensure!(actual == expected, "isolated receipt ledger mismatch");
        if actual.is_empty() {
            break;
        }
        count += actual.len();
        for row in actual {
            digest.update(logical::record(&row)?);
        }
    }
    ensure!(loaded["serial"] == count, "isolated receipt count differs");
    report["isolated_reader"] = extend(
        verified,
        json!({"receipts":count,"ledger_sha256":format!("{:x}",digest.finalize())}),
    );
    Ok(())
}

fn exercise(pg: &Connections, node: &mut PrivateNode, logs: &Path, args: &Args) -> Result<Value> {
    let f = node.client("operator", false)?;
    let app = node.client("delivery", false)?;
    let worker = node.client("operator", true)?;
    let mut report = json!({"inbound":inbound_rehearsal::exercise(pg,node,&f,args.rows)?});
    eprintln!("Verified bootstrap, checkpoint replay, history and schema recovery.");
    let db = Pg::connect(&pg.planner)?;
    for key in [
        "parcel-crash",
        "parcel-load",
        "parcel-live",
        "planning-live",
        "parcel-pre",
    ] {
        db.execute(
            "INSERT INTO public.route_plan VALUES ($1,NULL,9223372036854775807)",
            &[key],
        )?;
    }
    db.exec("UPDATE public.route_plan SET stops=0 WHERE id='planning-live'")?;
    resume(pg, &f)?;
    report["wrong_source_refusal"] = json!(wrong_source(pg, &f)?);
    report["adoption_retry"] = adoption_retry(pg, &f, &app)?;
    let claims = worker.poll(QUEUE, "delayed-recipient", 1, 120000)?;
    ensure!(claims.items.len() == 1, "missing delayed item");
    worker.settle(QUEUE, &claims.items, None, true)?;
    report["delayed_drain"] = drain(pg, node, &worker)?;
    ensure!(
        report["delayed_drain"]["claims"] == 1,
        "drain missed delayed item"
    );
    rejected(
        f.mutate("mark", json!({"id":"parcel-pre","command_id":"wrong-role"})),
        "forbidden",
    )?;
    report["redelivery"] = redelivery(pg, &app, node, &worker)?;
    db.exec("UPDATE public.route_plan SET route='replanned' WHERE id='parcel-crash'")?;
    resume(pg, &f)?;
    let state = f.status()?;
    let row = plan(&f, &state, "parcel-crash")?;
    ensure!(
        row["route"] == "replanned" && row["command_id"] == "third" && row["version"] == 3,
        "prior decision lost while replanning"
    );
    ensure!(
        drain(pg, node, &worker)?["claims"] == 0,
        "unexpected claims after replan"
    );
    let replacement = bootstrap(pg, &f, true)?;
    let after = f.status()?;
    ensure!(
        replacement["generation"] != state["generation"]
            && row == plan(&f, &after, "parcel-crash")?
            && after["serial"] == state["serial"]
            && app.mark("parcel-crash", "arrived")? == report["redelivery"]["receipt"]
            && drain(pg, node, &worker)?["claims"] == 0,
        "rebuild changed the delivery ledger"
    );
    report["rebuild_while_flower_owned"] = json!({"generation":after["generation"],"row":row});
    report["reconciliation"] =
        outbound::reconcile(&pg.operator, &f, &logs.join("preflight.jsonl"))?;
    eprintln!("Verified recipient commit, worker crash, redelivery and ordering.");
    report["cost"] = benchmark(pg, node, &f, &app, &worker, args.writes)?;
    report["handback"] = handback(pg, &f, &app, &worker, &logs.join("delivery.jsonl"))?;
    report["postgres_staging_bytes_at_exit"] = Pg::connect(&pg.operator)?.one(
        "SELECT sum(pg_total_relation_size(oid))::bigint FROM pg_class
        WHERE relnamespace='delivery_stage'::regnamespace AND relkind='r'",
        &[],
    )?[0]
        .clone();
    verify_offline(pg, node, &mut report, logs)?;
    Ok(report)
}

fn peak_memory() -> Result<u64> {
    let mut info = std::mem::MaybeUninit::uninit();
    // SAFETY: getrusage writes a complete rusage on success.
    let usage = unsafe {
        if libc::getrusage(libc::RUSAGE_SELF, info.as_mut_ptr()) != 0 {
            return Err(io::Error::last_os_error().into());
        }
        info.assume_init()
    };
    Ok(u64::try_from(usage.ru_maxrss)? * if cfg!(target_os = "macos") { 1 } else { 1024 })
}

pub(crate) fn file_digest(path: &Path) -> Result<String> {
    let mut hash = Sha256::new();
    io::copy(&mut File::open(path)?, &mut hash)?;
    Ok(format!("{:x}", hash.finalize()))
}

pub(crate) fn environment() -> Result<Value> {
    // SAFETY: PQlibVersion takes no arguments and returns a version number.
    let libpq = unsafe { libpq_sys::PQlibVersion() };
    let driver = json!({"package":"libpq","libpq_runtime":libpq});
    Ok(
        json!({"platform":env::consts::OS,"architecture":env::consts::ARCH,
        "logical_cpus":thread::available_parallelism()?.get(),"postgres":"17.12","libpq":libpq,
        "sql_driver":driver,"replication_driver":driver,"connector":env!("CARGO_PKG_VERSION")}),
    )
}

pub(crate) fn new_directory(path: &Path) -> Result<PathBuf> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    fs::create_dir(path)?;
    Ok(path.canonicalize()?)
}

pub fn run(args: Args) -> Result<Value> {
    ensure!(
        args.rows >= 80 && args.writes > 0,
        "use at least 80 routes and one write per round"
    );
    let logs = match &args.output_dir {
        Some(path) => new_directory(path)?,
        None => tempfile::Builder::new()
            .prefix("flower-evidence-")
            .tempdir()?
            .keep(),
    };
    eprintln!("Rehearsal evidence directory: {}", logs.display());
    let server = postgres(&logs)?;
    let mut node = flower_node(&args.node, &args.wasm, &logs)?;
    let pg = provision(&server.dsn)?;
    Pg::connect(&pg.admin)?.exec(
        "ALTER ROLE delivery_transfer_operator SET default_transaction_isolation='repeatable read';
        ALTER ROLE delivery_transfer_operator SET synchronous_commit=off;
        ALTER ROLE rehearsal_worker SET synchronous_commit=off;
        ALTER ROLE rehearsal_client SET synchronous_commit=off",
    )?;
    let pid = node.pid.clone();
    let memory = Job::spawn(move |stop, ready| {
        let mut peak = 0u64;
        let mut signal = Some(ready);
        while !stop.load(Ordering::Relaxed) {
            let id = pid.load(Ordering::Relaxed);
            if id > 0 {
                let out = Command::new("ps")
                    .args(["-o", "rss=", "-p", &id.to_string()])
                    .output()?;
                if out.status.success() {
                    let rss = std::str::from_utf8(&out.stdout)?.trim();
                    if !rss.is_empty() {
                        peak = peak.max(rss.parse::<u64>()? * 1024);
                    }
                }
            }
            if let Some(signal) = signal.take() {
                signal.send(())?;
            }
            sleep(Duration::from_millis(100));
        }
        Ok(peak)
    })?;
    let mut report = exercise(&pg, &mut node, &logs, &args)?;
    report["sampled_flower_peak_rss_bytes"] = json!(memory.finish()?);
    report["environment"] = extend(
        environment()?,
        json!({"flower_fsync":"on","flower_apply_flush_ms":1000,
        "writer_successor_wait_us":env::var("FLOWER_WRITER_SUCCESSOR_WAIT_US").unwrap_or_else(|_|"0".into()).parse::<u16>()?,
        "worker_coalesce_ms":outbound::DEFAULT_COALESCE_MS,"rows":args.rows,"coordinator_peak_rss_bytes":peak_memory()?,
        "node_sha256":file_digest(&args.node)?,"guest_sha256":file_digest(&args.wasm)?}),
    );
    fs::write(
        logs.join("evidence.json"),
        serde_json::to_string_pretty(&report)? + "\n",
    )?;
    Ok(report)
}
