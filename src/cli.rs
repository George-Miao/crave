//! Command-line interface definitions

use std::{net::SocketAddr, path::PathBuf};

use clap::Parser;

/// Crave standalone server.
#[derive(Debug, Parser)]
#[command(
    name = "crave",
    version,
    about = "An embedded key-value database built on compio"
)]
pub struct Cli {
    /// The subcommand to execute.
    #[command(subcommand)]
    pub command: Command,
}

/// Available subcommands.
#[derive(Debug, clap::Subcommand)]
pub enum Command {
    /// Start the database server.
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

    /// Enable QUIC transport (in addition to TCP).
    #[arg(long)]
    pub quic: bool,

    /// Path to TLS certificate file (PEM format).
    /// Required when `--quic` is enabled.
    #[arg(long)]
    pub tls_cert: Option<PathBuf>,

    /// Path to TLS private key file (PEM format).
    /// Required when `--quic` is enabled.
    #[arg(long)]
    pub tls_key: Option<PathBuf>,
}
