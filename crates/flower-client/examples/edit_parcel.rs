//! Open this console alongside the browser parcel editor to exercise a stale draft.
extern crate alloc;

use flower_client::{
    CommandOptions, Credentials, FlowerClient, FlowerError, TransportOptions, Versioned,
};
use flower_sdk::{FlowerType, MutationOp, QueryOp};
use std::io::{self, Write};

#[derive(FlowerType)]
struct OpenNote {
    parcel: String,
}

#[derive(FlowerType)]
struct SaveNote {
    parcel: String,
    note: String,
}

const OPEN: QueryOp<OpenNote, Option<Versioned<String>>> = QueryOp::new("open_note");
const SAVE: MutationOp<SaveNote, ()> = MutationOp::new("save_note");

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let parcel = std::env::args().nth(1).ok_or("supply a parcel id")?;
    let client = FlowerClient::builder(std::env::var("FLOWER_ENDPOINT")?)
        .transport_options(TransportOptions::proxy())
        .credentials(Credentials::token(std::env::var("FLOWER_PARCEL_TOKEN")?))
        .build()?;
    let module = client.database("sdk").module("routes");
    let draft = module
        .query(
            &OPEN,
            &OpenNote {
                parcel: parcel.clone(),
            },
        )
        .await?
        .value
        .ok_or("parcel unavailable")?;
    println!("Current delivery note: {}", draft.value);
    print!("New delivery note: ");
    io::stdout().flush()?;
    let mut line = String::new();
    if io::stdin().read_line(&mut line)? == 0 {
        return Ok(());
    }
    let args = SaveNote {
        parcel,
        note: line.trim_end_matches(['\r', '\n']).into(),
    };
    let command = module
        .prepare(&SAVE, &args)
        .await?
        .if_entity_unchanged(draft.version);
    match module.execute(&command, &CommandOptions::new()).await {
        Ok(_) => println!("Saved."),
        Err(error) if matches!(error.source.source(), FlowerError::EntityConflict { .. }) => {
            eprintln!("Conflict. Reopen the current note to resolve the edit.");
            std::process::exit(2);
        }
        Err(error) => return Err(error.into()),
    }
    Ok(())
}
