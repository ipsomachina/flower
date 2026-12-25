//! Measure end-to-end durable delivery latency and the bound on time to
//! PostgreSQL visibility. Each round starts fresh processes and data.
use crate::{
    array, extend,
    flower::{Flower, Trace},
    outbound,
    pg::Pg,
    processes::{flower_node, postgres},
    rehearsal::{self, Job, percentile},
    text,
};
use anyhow::{Context, Result, bail, ensure};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    env,
    fs::{self, File},
    io::Write,
    path::{Path, PathBuf},
    sync::{Arc, Mutex, atomic::Ordering},
    thread::sleep,
    time::{Duration, Instant},
};

#[derive(clap::Args)]
pub struct Args {
    #[arg(long)]
    node: PathBuf,
    #[arg(long)]
    wasm: PathBuf,
    #[arg(long)]
    output_dir: PathBuf,
    /// Timed writes per mode and round.
    #[arg(long, default_value_t = 250)]
    samples: usize,
    /// Reverse mode order on alternate rounds.
    #[arg(long, default_value_t = 2)]
    rounds: usize,
    #[arg(long, default_value_t = 20)]
    warmup: usize,
    #[arg(long, default_value_t = 512)]
    rows: usize,
    #[arg(
        long,
        value_delimiter = ',',
        default_value = "off,idle,worker,inbound,mixed",
        value_parser = ["off", "idle", "worker", "inbound", "mixed"]
    )]
    modes: Vec<String>,
    #[arg(long, default_value = "auto", value_parser = ["auto", "resume", "follow"])]
    inbound_mode: String,
    #[arg(long, default_value_t = 5.)]
    worker_interval_ms: f64,
    /// Partial batch delay, checkout default or original fixed cadence.
    #[arg(long, default_value = "auto", value_name = "auto|legacy|0..1000")]
    coalesce_ms: String,
    /// Offered writes per second, or zero for one closed-loop writer.
    #[arg(long, default_value_t = 0.)]
    rate: f64,
}

fn elapsed_ms(since: Instant, until: Instant) -> f64 {
    until.saturating_duration_since(since).as_secs_f64() * 1000.
}

fn phases(header: &str) -> Result<Value> {
    let mut sample = json!({});
    for part in header.split(',') {
        if let Some((name, value)) = part.trim().split_once(";dur=") {
            let ms = value.parse::<f64>()?;
            ensure!(ms.is_finite() && ms >= 0., "invalid server timing: {part}");
            sample[format!("{name}_ms")] = json!(ms);
        }
    }
    ensure!(
        sample.get("total_ms").is_some() && sample.get("commit_ms").is_some(),
        "expected durable Server-Timing phases, received {header:?}"
    );
    Ok(sample)
}

fn distribution(mut values: Vec<f64>) -> Value {
    values.sort_by(f64::total_cmp);
    json!({"n":values.len(),"p50":percentile(&values,50),"p95":percentile(&values,95),"p99":percentile(&values,99)})
}
fn summarize(samples: &[Value]) -> Result<Value> {
    let mut columns: BTreeMap<&str, Vec<f64>> = BTreeMap::new();
    for sample in samples {
        for (name, value) in sample.as_object().context("missing sample")? {
            columns
                .entry(name)
                .or_default()
                .push(value.as_f64().context("non-numeric sample")?);
        }
    }
    Ok(Value::Object(
        columns
            .into_iter()
            .map(|(name, values)| (name.to_owned(), distribution(values)))
            .collect(),
    ))
}

#[derive(Default)]
struct Events {
    calls: BTreeMap<String, Vec<(Instant, f64)>>,
    applied: Vec<(Instant, usize)>,
    chained: Vec<(Instant, usize)>,
    claims: HashMap<(String, String), String>,
    acknowledgments: HashMap<String, Instant>,
    failure: Option<anyhow::Error>,
}
fn claim_key(item: &Value) -> (String, String) {
    (item["id"].to_string(), item["token"].to_string())
}
impl Events {
    fn observe(&mut self, trace: Trace<'_>) -> Result<()> {
        let Trace {
            path,
            body,
            result,
            start,
            end,
            ..
        } = trace;
        let mut name = path.trim_start_matches("/v1/").to_string();
        if matches!(name.as_str(), "mutate" | "query") {
            name.push('/');
            name.push_str(text(&body["name"])?);
        }
        if matches!(name.as_str(), "queue/complete" | "queue/complete-batch") {
            let reports = if name == "queue/complete-batch" {
                array(&body["claims"])?
            } else {
                std::slice::from_ref(body)
            };
            for report in reports {
                let command = self
                    .claims
                    .remove(&claim_key(report))
                    .context("unknown completed claim")?;
                ensure!(
                    self.acknowledgments.insert(command, end).is_none(),
                    "repeated acknowledgment"
                );
            }
            if body.get("next").is_some() {
                name.push_str("+claim");
                self.chained.push((end, array(&result["items"])?.len()));
            }
        }
        if name == "queue/poll" || name.ends_with("+claim") {
            for item in array(&result["items"])? {
                let command = text(&item["payload"]["receipt"]["command_id"])?;
                self.claims.insert(claim_key(item), command.to_owned());
            }
        }
        if name == "mutate/apply" {
            self.applied
                .push((end, array(&body["args"]["changes"])?.len()));
        }
        self.calls
            .entry(name)
            .or_default()
            .push((end, elapsed_ms(start, end)));
        Ok(())
    }

    fn attach(target: &mut Flower, events: &Arc<Mutex<Self>>) {
        let counters = events.clone();
        target.observer = Some(Arc::new(move |trace| {
            let mut events = counters.lock().unwrap();
            if let Err(e) = events.observe(trace) {
                events.failure = Some(e);
            }
        }));
    }

    fn background_calls(&self, start: Instant, done: Instant) -> Value {
        let mut calls = json!({});
        for (key, times) in &self.calls {
            let values: Vec<_> = times
                .iter()
                .filter(|(t, _)| *t >= start && *t <= done)
                .map(|(_, ms)| *ms)
                .collect();
            if !values.is_empty() {
                calls[key] = distribution(values);
            }
        }
        calls
    }
}

fn polling(f: Flower, idle: Duration) -> Result<Job<()>> {
    Job::spawn(move |stop, ready| {
        let mut pending = Some(ready);
        while !stop.load(Ordering::Relaxed) {
            ensure!(
                f.poll("latency_empty", "recipient", outbound::PAGE, 30000)?
                    .items
                    .is_empty(),
                "idle poll received work"
            );
            if let Some(signal) = pending.take() {
                signal.send(())?;
            }
            let start = Instant::now();
            while !stop.load(Ordering::Relaxed) && start.elapsed() < idle {
                sleep(
                    idle.saturating_sub(start.elapsed())
                        .min(Duration::from_millis(50)),
                );
            }
        }
        Ok(())
    })
}

fn single_round(
    args: &Args,
    mode: &str,
    directory: &Path,
    coalesce: Option<u64>,
) -> Result<(Vec<Value>, Value)> {
    fs::create_dir(directory)?;
    let server = postgres(directory)?;
    let node = flower_node(&args.node, &args.wasm, directory)?;
    let pg = rehearsal::provision(&server.dsn)?;
    Pg::connect(&pg.planner)?.execute(
        "INSERT INTO public.route_plan
        SELECT 'seed-' || i, NULL, 0 FROM generate_series(1,$1::integer) i
        UNION ALL SELECT 'parcel-load', NULL, 0 UNION ALL SELECT 'planning-live', NULL, 0",
        &[&(args.rows - 2).to_string()],
    )?;
    let mut operator = node.client("operator", false)?;
    let mut app = node.client("delivery", false)?;
    let mut worker = node.client("operator", true)?;
    rehearsal::bootstrap(&pg, &operator, false)?;
    outbound::adopt(&pg.operator, &operator)?;
    for n in 0..args.warmup {
        let receipt = app.mark("parcel-load", &format!("warm-{n:08}"))?;
        ensure!(receipt["version"] == n + 1, "warmup receipt mismatch");
    }
    rehearsal::drain(&pg, &node, &worker)?;
    let events = Arc::new(Mutex::new(Events::default()));
    Events::attach(&mut operator, &events);
    Events::attach(&mut worker, &events);
    let timing = Arc::new(Mutex::new(None));
    let observed = timing.clone();
    app.observer = Some(Arc::new(move |trace| {
        *observed.lock().unwrap() = Some(trace.timing.to_owned())
    }));
    let active = matches!(mode, "worker" | "mixed");
    let interval = Duration::try_from_secs_f64(args.worker_interval_ms / 1000.)?;
    let plans = rehearsal::planner(pg.planner.clone())?;
    let mut jobs = vec![];
    if mode == "idle" {
        jobs.push(polling(worker.clone(), interval)?);
    }
    if active {
        jobs.push(rehearsal::receiver(
            pg.worker.clone(),
            worker.clone(),
            coalesce,
            interval,
        )?);
    }
    if matches!(mode, "inbound" | "mixed") {
        let dsn = pg.operator.clone();
        let f = operator.clone();
        jobs.push(if args.inbound_mode == "follow" {
            rehearsal::follow(dsn, f)?
        } else {
            Job::spawn(move |stop, ready| {
                let mut pending = Some(ready);
                while !stop.load(Ordering::Relaxed) {
                    crate::inbound::resume(&dsn, &f, &mut |_, _| Ok(()))?;
                    if let Some(signal) = pending.take() {
                        signal.send(())?;
                    }
                    sleep(Duration::from_millis(25));
                }
                Ok(())
            })?
        });
    }
    // Keep timing parsing and aggregation outside the timed write loop.
    let mut submissions = vec![];
    let start = Instant::now();
    for n in 0..args.samples {
        let deadline = if args.rate > 0. {
            let deadline = start
                .checked_add(Duration::try_from_secs_f64(n as f64 / args.rate)?)
                .context("invalid arrival rate")?;
            if deadline > Instant::now() {
                sleep(deadline.saturating_duration_since(Instant::now()));
            }
            Some(deadline)
        } else {
            None
        };
        let command = format!("sample-{n:08}");
        let sent = Instant::now();
        let receipt = app.mark("parcel-load", &command)?;
        let done = Instant::now();
        ensure!(
            receipt == json!({"id":"parcel-load","command_id":command,"version":args.warmup+n+1}),
            "wrong delivery receipt: {receipt}"
        );
        let header = timing
            .lock()
            .unwrap()
            .take()
            .context("missing timing response")?;
        submissions.push((command, sent, done, deadline, header));
    }
    let done = submissions.last().context("no samples")?.2;
    if active {
        while events.lock().unwrap().acknowledgments.len() < args.samples
            && !jobs.iter().any(Job::done)
        {
            ensure!(
                done.elapsed() < Duration::from_secs(120),
                "timed writes did not reach recipient acknowledgment"
            );
            if let Some(error) = events.lock().unwrap().failure.take() {
                return Err(error);
            }
            sleep(Duration::from_millis(1));
        }
    }
    for job in jobs.into_iter().rev() {
        job.finish()?;
    }
    let commits = plans.finish()?;
    let mut observed = std::mem::take(&mut *events.lock().unwrap());
    if let Some(error) = observed.failure.take() {
        return Err(error);
    }
    let ack = &observed.acknowledgments;
    let drain = if active {
        ensure!(ack.len() == args.samples, "missing command acknowledgments");
        json!({"policy":"continued_worker","receipts":ack.values().filter(|t|**t>done).count(),
            "last_reply_to_last_ack_ms":elapsed_ms(done,*ack.values().max().context("empty acknowledgments")?)})
    } else {
        extend(
            rehearsal::drain(&pg, &node, &worker)?,
            json!({"policy":"recovery_after_worker_outage"}),
        )
    };
    ensure!(observed.claims.is_empty(), "worker left claims unresolved");
    let mut samples = vec![];
    for (command, sent, reply, deadline, header) in submissions {
        let mut sample = phases(&header)?;
        let wall = elapsed_ms(sent, reply);
        sample["wall_ms"] = json!(wall);
        sample["client_minus_server_ms"] =
            json!(wall - sample["total_ms"].as_f64().context("missing total")?);
        if let Some(deadline) = deadline {
            sample["scheduled_ms"] = json!(elapsed_ms(deadline, reply));
        }
        if active {
            sample["pg_visible_by_ack_ms"] = json!(elapsed_ms(
                sent,
                *ack.get(&command).context("missing command")?
            ));
        }
        samples.push(sample);
    }
    let resumed = rehearsal::resume(&pg, &operator)?;
    let receipts = Pg::connect(&pg.admin)?.one(
        "SELECT count(*),max(version),bool_and(command_id =
        CASE WHEN version<=$1 THEN 'warm-' || lpad((version-1)::text,8,'0')
        ELSE 'sample-' || lpad((version-$1-1)::text,8,'0') END)
        FROM delivery_bridge.receipts WHERE id='parcel-load'",
        &[&args.warmup.to_string()],
    )?;
    let expected = args.samples + args.warmup;
    ensure!(
        receipts == json!([expected, expected, true]),
        "receipt ledger mismatch: {receipts}"
    );
    let row = rehearsal::plan(&operator, &operator.status()?, "planning-live")?;
    ensure!(
        text(&row["stops"])?.parse::<usize>()? == commits.len(),
        "plan count mismatch"
    );
    let through = |samples: &[(Instant, usize)]| {
        samples
            .iter()
            .filter(|(t, _)| *t <= done)
            .map(|(_, n)| *n)
            .sum::<usize>()
    };
    Ok((
        samples,
        json!({"round_seconds":done.duration_since(start).as_secs_f64(),
        "background_calls":observed.background_calls(start,done),
        "plans_committed_by_last_reply":commits.iter().filter(|t|**t<=done).count(),
        "plans_applied_by_last_reply":through(&observed.applied),
        "receipts_acknowledged_by_last_reply":ack.values().filter(|t|**t<=done).count(),
        "items_from_chained_claims_by_last_reply":through(&observed.chained),
        "post_round_drain":drain,"post_round_catchup_changes":resumed["changes"],
        "plans_committed_after_last_reply":commits.iter().filter(|t|**t>done).count(),
        "verified_plan_updates":commits.len(),"verified_receipts":expected}),
    ))
}

pub fn run(mut args: Args) -> Result<Value> {
    ensure!(
        args.modes.iter().collect::<HashSet<_>>().len() == args.modes.len(),
        "choose distinct modes"
    );
    ensure!(
        args.rows >= 2 && args.samples > 0 && args.rounds > 0 && args.warmup > 0,
        "use at least two rows and positive sample, warmup and round counts"
    );
    ensure!(
        args.rate >= 0.
            && args.rate.is_finite()
            && args.worker_interval_ms >= 0.
            && args.worker_interval_ms.is_finite(),
        "rate and worker interval must be finite and nonnegative"
    );
    let coalesce = match args.coalesce_ms.as_str() {
        "auto" => Some(outbound::DEFAULT_COALESCE_MS),
        "legacy" => None,
        s => match s.parse::<u64>() {
            Ok(n @ 0..=1000) => Some(n),
            _ => bail!("choose auto, legacy or 0..1000 ms coalescing interval"),
        },
    };
    if args.inbound_mode == "auto" {
        args.inbound_mode = "follow".into();
    }
    let mut environment = rehearsal::environment()?;
    for path in [&args.node, &args.wasm] {
        let name = path
            .file_name()
            .context("missing executable filename")?
            .to_string_lossy();
        environment[format!("{name}_sha256")] = json!(rehearsal::file_digest(path)?);
    }
    let output = rehearsal::new_directory(&args.output_dir)?;
    let mut report = json!({"environment":environment,
        "settings":{"samples":args.samples,"warmup":args.warmup,"rounds":args.rounds,"rows":args.rows,
            "modes":args.modes,"offered_writes_per_s":args.rate,"inbound_mode":args.inbound_mode,
            "worker_interval_ms":args.worker_interval_ms,"coalesce_ms":coalesce,
            "flower_storage":{"FLOWER_FSYNC":"on","FLOWER_APPLY_FLUSH_MS":"1000"},
            "writer_successor_wait_us":env::var("FLOWER_WRITER_SUCCESSOR_WAIT_US").unwrap_or_else(|_|"0".into()).parse::<u16>()?,
            "writer_preparation_workers":env::var("FLOWER_WRITER_PREPARATION_WORKERS").unwrap_or_else(|_|"member default".into()),
            "worker_policy":if coalesce.is_none(){"fixed_after_each_poll"}else{"adaptive_batch"}},
        "runs":[],"timings_ms":{}});
    let mut collected: BTreeMap<&str, Vec<Value>> = BTreeMap::new();
    for round in 1..=args.rounds {
        let mut modes: Vec<_> = args.modes.iter().collect();
        if round % 2 == 0 {
            modes.reverse();
        }
        for mode in modes {
            let directory = output.join(format!("{round}-{mode}"));
            let (samples, metrics) = single_round(&args, mode, &directory, coalesce)?;
            let mut file = File::create(directory.join("samples.jsonl"))?;
            for sample in &samples {
                writeln!(file, "{sample}")?;
            }
            let stats = summarize(&samples)?;
            report["runs"]
                .as_array_mut()
                .context("invalid report")?
                .push(extend(
                    metrics,
                    json!({"round":round,"mode":mode,"timings_ms":stats}),
                ));
            let pool = collected.entry(mode).or_default();
            pool.extend(samples);
            report["timings_ms"][mode] = summarize(pool)?;
            fs::write(
                output.join("latency.json"),
                serde_json::to_string_pretty(&report)? + "\n",
            )?;
            eprintln!("Round {round} {mode}: {}", stats["wall_ms"]);
        }
    }
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn timing_requires_commit_and_uses_nearest_rank() {
        assert!(phases("total;dur=2").is_err());
        assert!(phases("total;dur=3,commit;dur=NaN").is_err());
        let sample = phases("total;dur=2.5, commit;dur=1.5").unwrap();
        assert_eq!(sample["commit_ms"], 1.5);
        let stats = distribution((1..=100).rev().map(f64::from).collect());
        assert_eq!(stats, json!({"n":100,"p50":50.,"p95":95.,"p99":99.}));
    }

    #[test]
    fn completion_and_chained_poll_share_one_observation() -> Result<()> {
        let start = Instant::now();
        let reply = start + Duration::from_millis(10);
        let mut events = Events::default();
        let claim =
            |id: &str| json!({"id":id,"token":"token","payload":{"receipt":{"command_id":id}}});
        events.observe(Trace {
            path: "/v1/queue/poll",
            body: &json!({}),
            result: &json!({"items":[claim("a"),claim("b")]}),
            timing: "",
            start,
            end: reply,
        })?;
        events.observe(Trace {
            path: "/v1/queue/complete-batch",
            body: &json!({"claims":[claim("b"),claim("a")],"next":{"limit":62}}),
            result: &json!({"items":[claim("c")]}),
            timing: "",
            start,
            end: reply,
        })?;
        let late = reply + Duration::from_millis(1);
        events.observe(Trace {
            path: "/v1/queue/complete",
            body: &claim("c"),
            result: &json!({"ok":true}),
            timing: "",
            start,
            end: late,
        })?;
        assert!(events.claims.is_empty());
        assert_eq!(events.chained, vec![(reply, 1)]);
        assert_eq!(events.acknowledgments["b"], reply);
        assert_eq!(events.acknowledgments["c"], late);
        let in_window = events.background_calls(start, reply);
        assert_eq!(in_window["queue/complete-batch+claim"]["n"], 1);
        assert!(in_window.get("queue/complete").is_none());
        Ok(())
    }
}
