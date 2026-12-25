use anyhow::Result;
use delivery_connector::processes::{Postgres, postgres};
use tempfile::{TempDir, tempdir};

pub fn start() -> Result<(TempDir, Postgres)> {
    let logs = tempdir()?;
    let pg = postgres(logs.path())?;
    Ok((logs, pg))
}
