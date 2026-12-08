//! Mirror an RSS or Atom feed into a hyperrss feed and announce it on the DHT, re-polling the
//! source on an interval.
//!
//! ```sh
//! cargo run -p hyperrss-import --example import -- ./store-a mypodcast https://example.com/feed.xml
//! ```
//!
//! Options: `--bootstrap <addr>` (a local DHT bootstrap node, see `hyperrss`'s `bootstrap`
//! example), `--interval-secs <n>` (default 600) and `--max-initial-items <n>` (default 5, so a
//! first import of a long podcast keeps only its latest episodes).
//!
//! Read it with `hyperrss`'s `subscribe` example and the printed feed id.

use std::{error::Error, net::SocketAddr, time::Duration};

use corestore::Corestore;
use hyperrss::{DhtConfig, DiscoveryOptions, Peer, Swarm};
use hyperrss_import::{ImportOptions, RssImporter};

struct Args {
    store_dir: String,
    feed_name: String,
    source_url: String,
    bootstrap: Option<SocketAddr>,
    interval: Duration,
    max_initial_items: usize,
}

fn parse_args() -> Result<Args, Box<dyn Error>> {
    let mut positional = Vec::new();
    let mut bootstrap = None;
    let mut interval = Duration::from_secs(600);
    let mut max_initial_items = 5;
    let mut argv = std::env::args().skip(1);
    while let Some(arg) = argv.next() {
        let mut value = || argv.next().ok_or(format!("{arg} needs a value"));
        match arg.as_str() {
            "--bootstrap" => bootstrap = Some(value()?.parse()?),
            "--interval-secs" => interval = Duration::from_secs(value()?.parse()?),
            "--max-initial-items" => max_initial_items = value()?.parse()?,
            _ => positional.push(arg),
        }
    }
    let [store_dir, feed_name, source_url] = <[String; 3]>::try_from(positional).map_err(|_| {
        "usage: import <store-dir> <feed-name> <source-url> \
         [--bootstrap <addr>] [--interval-secs <n>] [--max-initial-items <n>]"
    })?;
    Ok(Args {
        store_dir,
        feed_name,
        source_url,
        bootstrap,
        interval,
        max_initial_items,
    })
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();
    let args = parse_args()?;

    let store = Corestore::new_disk(&args.store_dir).await?;
    let config = match args.bootstrap {
        Some(addr) => DhtConfig::default().add_bootstrap_node(addr),
        None => DhtConfig::default(),
    };
    let swarm = Swarm::new(config).await?;
    println!("bootstrapping the DHT...");
    swarm.bootstrap().await?;
    let peer = Peer::writer_with_swarm(&store, &args.feed_name, swarm, DiscoveryOptions::default())
        .await?;
    println!("\n  feed id (share this):\n\n      {}\n", peer.feed_id());

    let options = ImportOptions {
        max_initial_items: Some(args.max_initial_items),
        ..ImportOptions::default()
    };
    let mut importer = RssImporter::open(&peer, &args.source_url, options).await?;
    let mut polls = tokio::time::interval(args.interval);
    loop {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => break,
            _ = polls.tick() => match importer.import_once().await {
                Ok(report) => println!(
                    "imported {} new item(s){}",
                    report.appended.len(),
                    if report.metadata_updated { ", updated feed metadata" } else { "" }
                ),
                // Keep serving what is already imported; the next poll retries.
                Err(e) => eprintln!("import failed, retrying next poll: {e}"),
            },
        }
    }
    println!("\nshutting down");
    Ok(())
}
