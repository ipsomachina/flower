use anyhow::{Context, Result};
use delivery_connector::{
    outbound::setup,
    pg::Pg,
    processes::{Postgres, PrivateNode, flower_node},
};
use std::{env, path::Path};

pub fn installed() -> Result<(tempfile::TempDir, Postgres, Pg)> {
    let (logs, pg) = crate::db::start()?;
    let db = Pg::session(&pg.dsn)?;
    setup(&pg.dsn)?;
    Ok((logs, pg, db))
}

pub fn node(logs: &Path) -> Result<PrivateNode> {
    // Cargo changes cwd before running tests. Its executable path already
    // accounts for relative CARGO_TARGET_DIR and --target-dir arguments.
    let package = Path::new(env!("CARGO_MANIFEST_DIR"));
    let cargo = Path::new(env!("CARGO_BIN_EXE_delivery-connector"))
        .ancestors()
        .nth(2)
        .context("missing Cargo target directory")?;
    let target = match env::var_os("FLOWER_TARGET_DIR") {
        Some(dir) => dir.into(),
        None if cargo == package.join("target") && env::var_os("CARGO_TARGET_DIR").is_none() => {
            package.join("../../../target")
        }
        None => cargo.to_owned(),
    };
    let release = target.join("release/cargo-flower");
    let binary = if release.try_exists()? {
        release
    } else {
        target.join("debug/cargo-flower")
    };
    flower_node(
        &binary,
        &target.join("wasm32-unknown-unknown/release/delivery_transfer.wasm"),
        logs,
    )
}
