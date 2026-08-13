//! Command-line interface definitions

use std::{net::SocketAddr, path::PathBuf};

use clap::Parser;

/// Crave single-node document database server.
#[derive(Debug, Parser)]
#[command(
    name = "crave",
    version,
    about = "A single-node document database built on compio"
)]
pub struct Cli {
    /// The subcommand to execute.
    #[command(subcommand)]
    pub command: Command,
}

/// Available subcommands.
#[derive(Debug, clap::Subcommand)]
pub enum Command {
    /// Start the single-node document database server.
    Serve(ServeArgs),
}

/// Arguments for the `serve` subcommand.
#[derive(Debug, clap::Args)]
pub struct ServeArgs {
    /// Address and port to bind the server to.
    #[arg(long, default_value = "127.0.0.1:6380")]
    pub bind: SocketAddr,

    /// Path to the database data directory.
    #[arg(long, default_value = "./crave-data")]
    pub data_dir: PathBuf,
}
