//! Standalone CLI for operating a local Atlas node.

use std::path::PathBuf;
use std::process::ExitCode;
use std::str::FromStr;

use atlas_core::{CollectionId, DocumentId, NodeId};
use atlas_node::{AtlasNode, NodeConfig};
use clap::{Parser, Subcommand};
use serde_json::Value;

#[derive(Debug, Parser)]
#[command(name = "atlas-node", about = "Local-first Atlas node CLI")]
struct Cli {
    /// Path to the node's SQLite database file.
    #[arg(long, default_value = "./data/atlas-node.db", global = true)]
    db: PathBuf,

    /// Node display name (used when initialising a fresh database).
    #[arg(long, default_value = "atlas-node-local", global = true)]
    name: String,

    /// Optional gRPC listen address recorded in node metadata.
    #[arg(long, global = true)]
    listen_addr: Option<String>,

    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Start the node and keep it active until Ctrl+C.
    Start,
    /// Inspect the node's persistent identity and causal clock.
    Identity,
    /// Document CRUD and listing commands.
    Doc {
        #[command(subcommand)]
        action: DocCommand,
    },
    /// Inspect the durable operation log.
    Ops {
        #[arg(long)]
        collection: Option<String>,
        #[arg(long)]
        origin: Option<String>,
        #[arg(long)]
        limit: Option<usize>,
    },
}

#[derive(Debug, Subcommand)]
enum DocCommand {
    /// Create a new JSON document.
    Create {
        #[arg(long)]
        collection: String,
        #[arg(long)]
        id: Option<String>,
        #[arg(long)]
        payload: String,
    },
    /// Read a document by collection and ID.
    Get {
        #[arg(long)]
        collection: String,
        #[arg(long)]
        id: String,
    },
    /// Update an existing document with a JSON payload.
    Update {
        #[arg(long)]
        collection: String,
        #[arg(long)]
        id: String,
        #[arg(long)]
        payload: String,
    },
    /// Soft-delete a document and record a tombstone.
    Delete {
        #[arg(long)]
        collection: String,
        #[arg(long)]
        id: String,
    },
    /// List documents in local storage.
    List {
        #[arg(long)]
        collection: Option<String>,
        #[arg(long, default_value_t = false)]
        include_deleted: bool,
    },
}

#[tokio::main]
async fn main() -> ExitCode {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("warn")),
        )
        .init();

    let cli = Cli::parse();
    match run(cli).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("error: {err}");
            ExitCode::FAILURE
        }
    }
}

async fn run(cli: Cli) -> Result<(), Box<dyn std::error::Error>> {
    let config = NodeConfig {
        name: cli.name,
        db_path: cli.db,
        listen_addr: cli.listen_addr,
    };
    let mut node = AtlasNode::open(config)?;

    match cli.command {
        Command::Start => {
            println!("Atlas node started: {}", node.identity().id);
            println!("Name: {}", node.identity().metadata.name);
            println!("Press Ctrl+C to shut down.");
            tokio::signal::ctrl_c().await?;
            node.shutdown()?;
        }
        Command::Identity => {
            let summary = serde_json::json!({
                "identity": node.identity(),
                "local_sequence": node.local_sequence(),
                "logical_clock": node.logical_clock(),
                "version_vector": node.version_vector(),
            });
            println!("{}", serde_json::to_string_pretty(&summary)?);
        }
        Command::Doc { action } => match action {
            DocCommand::Create {
                collection,
                id,
                payload,
            } => {
                let collection = CollectionId::parse(collection)?;
                let doc_id = id.map(DocumentId::parse).transpose()?;
                let payload: Value = serde_json::from_str(&payload)?;
                let (doc, op) = node.create_document(collection, doc_id, payload)?;
                println!(
                    "{}",
                    serde_json::to_string_pretty(&serde_json::json!({
                        "document": doc,
                        "operation_id": op.id(),
                        "sequence": op.sequence(),
                    }))?
                );
            }
            DocCommand::Get { collection, id } => {
                let collection = CollectionId::parse(collection)?;
                let doc_id = DocumentId::parse(id)?;
                match node.get_document(&collection, &doc_id)? {
                    Some(doc) => println!("{}", serde_json::to_string_pretty(&doc)?),
                    None => println!("null"),
                }
            }
            DocCommand::Update {
                collection,
                id,
                payload,
            } => {
                let collection = CollectionId::parse(collection)?;
                let doc_id = DocumentId::parse(id)?;
                let payload: Value = serde_json::from_str(&payload)?;
                let (doc, op) = node.update_document(collection, doc_id, payload)?;
                println!(
                    "{}",
                    serde_json::to_string_pretty(&serde_json::json!({
                        "document": doc,
                        "operation_id": op.id(),
                        "sequence": op.sequence(),
                    }))?
                );
            }
            DocCommand::Delete { collection, id } => {
                let collection = CollectionId::parse(collection)?;
                let doc_id = DocumentId::parse(id)?;
                let op = node.delete_document(collection, doc_id)?;
                println!(
                    "{}",
                    serde_json::to_string_pretty(&serde_json::json!({
                        "deleted": true,
                        "operation_id": op.id(),
                        "sequence": op.sequence(),
                    }))?
                );
            }
            DocCommand::List {
                collection,
                include_deleted,
            } => {
                let collection = collection.map(CollectionId::parse).transpose()?;
                let docs = node.list_documents(collection.as_ref(), include_deleted)?;
                println!("{}", serde_json::to_string_pretty(&docs)?);
            }
        },
        Command::Ops {
            collection,
            origin,
            limit,
        } => {
            let collection = collection.map(CollectionId::parse).transpose()?;
            let origin = origin.map(|s| NodeId::from_str(&s)).transpose()?;
            let ops = node.list_operations(origin, collection.as_ref(), limit)?;
            println!("{}", serde_json::to_string_pretty(&ops)?);
        }
    }

    node.shutdown()?;
    Ok(())
}
