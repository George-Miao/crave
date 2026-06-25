//! Entry point for the `crave` standalone server binary.

use clap::Parser;
use crave::{
    Db, Options,
    cli::{Cli, Command, ServeArgs},
    remote::server::{Server, ServerConfig},
};
use futures_util::future;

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

    let config = ServerConfig {
        bind_addr: args.bind,
        max_connections: 0,
    };

    let server = Server::new(db.clone(), config);

    eprintln!("crave listening on {}", args.bind);

    // Run the server and ctrl-c handler concurrently. If the server errors
    // (e.g. bind failure) or ctrl-c fires, we proceed to shutdown.
    future::select(
        Box::pin(async {
            if let Err(e) = server.run().await {
                eprintln!("server error: {e}");
            }
        }),
        Box::pin(async {
            compio::signal::ctrl_c()
                .await
                .expect("failed to listen for ctrl-c");
            eprintln!("\nshutting down...");
        }),
    )
    .await;

    db.close().await?;

    Ok(())
}
