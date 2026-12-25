use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use delivery_connector::{flower::Flower, inbound, latency, logical, outbound, rehearsal};
use serde_json::{Value, json};
use std::{
    path::PathBuf,
    sync::{Arc, atomic::AtomicBool},
};

/// Transfer a PostgreSQL delivery operation to Flower and back.
#[derive(Parser)]
struct Cli {
    #[command(subcommand)]
    command: Action,
}

#[derive(Subcommand)]
enum Action {
    /// Copy or follow the PostgreSQL planning table.
    #[command(subcommand)]
    Inbound(Inbound),
    /// Manage authority, exports and the receipt worker.
    #[command(subcommand)]
    Outbound(Outbound),
    /// Submit a delivery command through the trusted gateway.
    Mark { command_id: String, id: String },
    /// Exercise both directions against disposable local processes.
    Rehearse(rehearsal::Args),
    /// Measure write and recipient latency against disposable local processes.
    Latency(latency::Args),
    #[command(hide = true)]
    Barrier { mode: String, event: String },
}

#[derive(Subcommand)]
enum Inbound {
    Bootstrap,
    Resume,
    Follow,
    Status,
    Rebuild,
    Cleanup,
}
#[derive(Subcommand)]
enum Outbound {
    Setup,
    Adopt,
    Status,
    PgDeliver {
        command_id: String,
        id: String,
    },
    Cutover {
        path: PathBuf,
    },
    Reconcile {
        path: PathBuf,
    },
    Export {
        path: PathBuf,
    },
    /// Load a portable file into private tables, without contacting Flower.
    Import {
        path: PathBuf,
    },
    Worker {
        #[arg(long)]
        once: bool,
        #[arg(long, default_value_t = 30000)]
        lease_ms: u64,
        /// Wait after settling a partial batch (0 through 1000 ms).
        #[arg(long,default_value_t=outbound::DEFAULT_COALESCE_MS)]
        coalesce_ms: u64,
    },
}
fn run(command: Action) -> Result<Value> {
    let dsn = std::env::var("PG_DSN").unwrap_or_default();
    let operator = || Flower::from_env("operator", false);
    match command {
        Action::Inbound(action) => {
            (!dsn.is_empty())
                .then_some(())
                .context("set PG_DSN for the planning source")?;
            let f = operator()?;
            match action {
                Inbound::Bootstrap | Inbound::Rebuild => {
                    inbound::bootstrap(&dsn, &f, matches!(action, Inbound::Rebuild), &mut |_, _| {
                        Ok(())
                    })
                }
                Inbound::Resume => inbound::resume(&dsn, &f, &mut |_, _| Ok(())),
                Inbound::Status => inbound::status(&dsn, &f),
                Inbound::Cleanup => inbound::cleanup(&inbound::exclusive(&dsn)?, &f),
                Inbound::Follow => {
                    let stop = Arc::new(AtomicBool::new(false));
                    for signal in [libc::SIGINT, libc::SIGTERM] {
                        signal_hook::flag::register(signal, stop.clone())?;
                    }
                    inbound::follow(&dsn, &f, &stop, || {})
                }
            }
        }
        Action::Outbound(action) => match action {
            Outbound::Setup => outbound::setup(&dsn),
            Outbound::Adopt => outbound::adopt(&dsn, &operator()?),
            Outbound::Status => outbound::control(&dsn),
            Outbound::PgDeliver { command_id, id } => outbound::pg_deliver(&dsn, &command_id, &id),
            Outbound::Import { path } => logical::load(&dsn, &path),
            Outbound::Cutover { path } => outbound::cutover(&dsn, &operator()?, &path, || Ok(())),
            Outbound::Reconcile { path } => outbound::reconcile(&dsn, &operator()?, &path),
            Outbound::Export { path } => {
                let f = operator()?;
                Ok(json!({"sha256":outbound::export(&f,&path,&f.status()?)?}))
            }
            Outbound::Worker {
                once,
                lease_ms,
                coalesce_ms,
            } => outbound::run_worker(
                &dsn,
                &Flower::from_env("operator", true)?,
                once,
                lease_ms,
                coalesce_ms,
            ),
        },
        Action::Mark { command_id, id } => {
            Flower::from_env("delivery", false)?.mark(&id, &command_id)
        }
        Action::Rehearse(args) => rehearsal::run(args),
        Action::Latency(args) => latency::run(args),
        Action::Barrier { mode, event } => rehearsal::barrier(&mode, &event),
    }
}
fn main() {
    match run(Cli::parse().command) {
        Ok(value) => println!("{value}"),
        Err(e) => {
            let (name, recovery) = e.downcast_ref::<inbound::Refusal>().map_or(
                (
                    "TransferError",
                    "inspect status for the current phase and recovery command",
                ),
                |r| (r.name(), r.recovery()),
            );
            eprintln!(
                "{}",
                json!({"error":name,"detail":format!("{e:#}"),"recovery":recovery})
            );
            std::process::exit(1)
        }
    }
}
