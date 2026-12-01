//! Follow hyperrss feeds and serve them as RSS on a local HTTP port.
//!
//! ```sh
//! cargo run -p hyperrss-aggregator-http -- ./aggregator-store --follow <feed-id>
//! ```
//!
//! Then subscribe to the printed `http://.../rss.xml` URL in a podcast or feed app on the same
//! machine. Options: `--follow <feed-id>` (repeatable; followed feeds are remembered),
//! `--listen <addr>` (default `127.0.0.1:8080`; use a LAN address to serve other devices), and
//! `--bootstrap <addr>` (a local DHT bootstrap node, see `hyperrss`'s `bootstrap` example).

use std::{error::Error, net::SocketAddr, sync::Arc};

use hyperrss::{DhtConfig, Swarm};
use hyperrss_aggregator::{Aggregator, AggregatorOptions};
use hyperrss_aggregator_http::{ServeOptions, router};

struct Args {
    storage_dir: String,
    follow: Vec<String>,
    listen: SocketAddr,
    bootstrap: Option<SocketAddr>,
}

fn parse_args() -> Result<Args, Box<dyn Error>> {
    let mut positional = Vec::new();
    let mut follow = Vec::new();
    let mut listen: SocketAddr = "127.0.0.1:8080".parse()?;
    let mut bootstrap = None;
    let mut argv = std::env::args().skip(1);
    while let Some(arg) = argv.next() {
        let mut value = || argv.next().ok_or(format!("{arg} needs a value"));
        match arg.as_str() {
            "--follow" => follow.push(value()?),
            "--listen" => listen = value()?.parse()?,
            "--bootstrap" => bootstrap = Some(value()?.parse()?),
            _ => positional.push(arg),
        }
    }
    let [storage_dir] = <[String; 1]>::try_from(positional).map_err(|_| {
        "usage: hyperrss-aggregator <storage-dir> [--follow <feed-id>]... \
         [--listen <addr>] [--bootstrap <addr>]"
    })?;
    Ok(Args {
        storage_dir,
        follow,
        listen,
        bootstrap,
    })
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();
    let args = parse_args()?;

    let config = match args.bootstrap {
        Some(addr) => DhtConfig::default().add_bootstrap_node(addr),
        None => DhtConfig::default(),
    };
    let swarm = Swarm::new(config).await?;
    println!("bootstrapping the DHT...");
    swarm.bootstrap().await?;

    let aggregator =
        Arc::new(Aggregator::open(&args.storage_dir, swarm, AggregatorOptions::default()).await?);
    for feed_id in &args.follow {
        aggregator.follow(feed_id)?;
    }

    let listener = tokio::net::TcpListener::bind(args.listen).await?;
    let origin = format!("http://{}", listener.local_addr()?);
    println!("\nserving {origin}/ ; subscribe to:\n");
    for feed_id in aggregator.followed_feed_ids() {
        println!("    {origin}/feeds/{feed_id}/rss.xml");
    }
    println!();

    axum::serve(listener, router(aggregator, ServeOptions::default()))
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;
    println!("\nshutting down");
    Ok(())
}
