//! Extract the group incarnation from the source-loss drill's sync response.
use std::io::{self, Read};

fn main() -> io::Result<()> {
    let mut body = Vec::new();
    io::stdin().read_to_end(&mut body)?;
    let batch = flower_engine::snapshot::transport::decode_batch::<serde::de::IgnoredAny>(body)?;
    println!("{}", batch.incarnation);
    Ok(())
}
