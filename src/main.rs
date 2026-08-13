//! Entry point for the `crave` standalone server binary.

use clap::Parser;
use crave::{
    Db, Options,
    cli::{Cli, Command, ServeArgs},
    remote::{Server, ServerConfig},
};

#[compio::main(
    event_interval = 4,
    with_proactor(
        capacity = 2048,
        single_issuer = true,
        coop_taskrun = true,
        defer_taskrun = true
    )
)]
async fn main() {
    let cli = Cli::parse();

    match cli.command {
        Command::Serve(args) => {
            if let Err(e) = run_serve(args).await {
                eprintln!("fatal: {e}");
                std::process::exit(1);
            }
        }
    }
}

async fn run_serve(args: ServeArgs) -> Result<(), Box<dyn std::error::Error>> {
    let db = Db::open(&args.data_dir, Options::default()).await?;
    let server = Server::new(db.clone(), ServerConfig::new(args.bind));

    eprintln!("crave document database listening on {}", args.bind);
    server
        .run_until(async {
            if let Err(error) = compio::signal::ctrl_c().await {
                eprintln!("failed to listen for ctrl-c: {error}");
            }
            eprintln!("\nshutting down...");
        })
        .await?;
    db.close().await?;
    Ok(())
}
