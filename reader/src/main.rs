//! Show feeds in the browser: one feed for testing, or the app following many hyperrss feeds.
//!
//! ```sh
//! cargo run -p hyperrss-reader -- <feed-url> [--listen 127.0.0.1:0] [--no-open]
//! cargo run -p hyperrss-reader -- --storage <dir> [--bootstrap <addr>] [--listen ...] [--no-open]
//! ```
//!
//! With a feed URL, fetches the feed once to report on it, then serves the page, which fetches it
//! again on every reload. With `--storage`, runs the app: an aggregator keeping its feeds in
//! `<dir>`, discovering peers on the public DHT (or a local bootstrap node with `--bootstrap`, see
//! `hyperrss`'s `bootstrap` example), and a page that opens to the list of followed feeds, where RSS
//! feeds can also be imported (kept in `<dir>` too).
//!
//! The page is served on `--listen` (default: any free port on 127.0.0.1) and opened in the
//! default browser, unless `--no-open`.

use std::{error::Error, net::SocketAddr, path::PathBuf, pin::Pin, process::Command, sync::Arc};

use hyperrss::{DhtConfig, Swarm};
use hyperrss_aggregator::{Aggregator, AggregatorOptions, RssImports};
use hyperrss_aggregator_http::ServeOptions;
use hyperrss_reader::{
    NetworkState, NetworkStatus, ReaderMode, ReaderState, app_router, fetch_feed, http_client,
    router,
};

/// What the app runs beside its server.
type Background = Pin<Box<dyn Future<Output = ()>>>;

const USAGE: &str = "usage: hyperrss-reader <feed-url> [--listen <addr>] [--no-open]\n   \
     or: hyperrss-reader --storage <dir> [--bootstrap <addr>] [--listen <addr>] [--no-open]";

/// What to show.
enum Showing {
    /// The feed at this URL.
    OneFeed { feed_url: String },
    /// The app, keeping its aggregator's data in `storage_dir`.
    FollowedFeeds {
        storage_dir: PathBuf,
        bootstrap: Option<SocketAddr>,
    },
}

struct Args {
    showing: Showing,
    listen: SocketAddr,
    open_browser: bool,
}

fn parse_args() -> Result<Args, Box<dyn Error>> {
    let mut positional = Vec::new();
    let mut listen: SocketAddr = "127.0.0.1:0".parse()?;
    let mut open_browser = true;
    let mut storage_dir = None;
    let mut bootstrap = None;
    let mut argv = std::env::args().skip(1);
    while let Some(arg) = argv.next() {
        let mut value = || argv.next().ok_or(format!("{arg} needs a value"));
        match arg.as_str() {
            "--listen" => {
                let value = value()?;
                listen = value
                    .parse()
                    .map_err(|e| format!("--listen {value:?}: {e}"))?;
            }
            "--storage" => storage_dir = Some(PathBuf::from(value()?)),
            "--bootstrap" => {
                let value = value()?;
                bootstrap = Some(
                    value
                        .parse()
                        .map_err(|e| format!("--bootstrap {value:?}: {e}"))?,
                );
            }
            "--no-open" => open_browser = false,
            "-h" | "--help" => return Err(USAGE.into()),
            flag if flag.starts_with("--") => {
                return Err(format!("unknown option {flag}\n{USAGE}").into());
            }
            _ => positional.push(arg),
        }
    }
    let showing = match (storage_dir, positional.as_slice()) {
        (Some(storage_dir), []) => Showing::FollowedFeeds {
            storage_dir,
            bootstrap,
        },
        (None, [feed_url]) => {
            if bootstrap.is_some() {
                return Err(format!("--bootstrap needs --storage\n{USAGE}").into());
            }
            let parsed = reqwest::Url::parse(feed_url).map_err(|e| format!("{feed_url:?}: {e}"))?;
            if !matches!(parsed.scheme(), "http" | "https") {
                return Err(format!("{feed_url:?} is not an http or https URL").into());
            }
            Showing::OneFeed {
                feed_url: feed_url.clone(),
            }
        }
        _ => return Err(USAGE.into()),
    };
    Ok(Args {
        showing,
        listen,
        open_browser,
    })
}

/// Open `url` with the platform's default handler. A failure is reported, not fatal: the URL is
/// printed anyway.
fn open_in_browser(url: &str) {
    let mut command = if cfg!(target_os = "macos") {
        Command::new("open")
    } else if cfg!(target_os = "windows") {
        let mut command = Command::new("cmd");
        command.args(["/C", "start", ""]);
        command
    } else {
        Command::new("xdg-open")
    };
    if let Err(error) = command.arg(url).spawn() {
        eprintln!("could not open a browser ({error}); open {url} yourself");
    }
}

#[tokio::main]
async fn main() {
    // Printed with `Display`: returning the error from `main` would print its `Debug` form.
    if let Err(error) = run().await {
        eprintln!("{error}");
        std::process::exit(1);
    }
}

async fn run() -> Result<(), Box<dyn Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();
    let args = parse_args()?;
    let http_client = http_client()?;

    // In the app, what runs beside the server: the imports, and reaching the network.
    let (app, background): (_, Option<Background>) = match args.showing {
        Showing::OneFeed { feed_url } => {
            match fetch_feed(&http_client, &feed_url).await {
                Ok(feed) => println!(
                    "{}: {} items",
                    feed.title.as_deref().unwrap_or("(untitled feed)"),
                    feed.items.len()
                ),
                // Still serve: the page shows the error, and a reload retries.
                Err(error) => eprintln!("warning: {error}"),
            }
            let app = router(ReaderState {
                mode: ReaderMode::OneFeed { feed_url },
                http_client,
            });
            (app, None)
        }
        Showing::FollowedFeeds {
            storage_dir,
            bootstrap,
        } => {
            let config = match bootstrap {
                Some(address) => DhtConfig::default().add_bootstrap_node(address),
                None => DhtConfig::default(),
            };
            let swarm = Swarm::new(config).await?;
            let bootstrapping = swarm.bootstrap();
            // Storage first, so a directory in use fails at once, and what is held is served
            // while the DHT bootstraps.
            let aggregator =
                Aggregator::open(&storage_dir, swarm, AggregatorOptions::default()).await?;
            println!(
                "following {} feeds, stored in {}",
                aggregator.followed_feed_ids().len(),
                storage_dir.display()
            );
            let aggregator = Arc::new(aggregator);
            let (imports, imports_driver) = RssImports::open(aggregator.clone())?;
            let network = NetworkStatus::default();
            let app = app_router(
                aggregator,
                imports,
                ServeOptions::default(),
                http_client,
                network.clone(),
            );
            let connect = async move {
                println!("connecting to the peer-to-peer network...");
                match network.follow_bootstrap(bootstrapping).await {
                    NetworkState::Failed(error) => {
                        eprintln!("could not connect to the peer-to-peer network: {error}");
                    }
                    _ => println!("connected to the peer-to-peer network"),
                }
            };
            let background = async move {
                futures_lite::future::zip(connect, imports_driver.run()).await;
            };
            (app, Some(Box::pin(background)))
        }
    };

    let listener = tokio::net::TcpListener::bind(args.listen).await?;
    let page_url = format!("http://{}/", listener.local_addr()?);
    println!("serving {page_url}");
    if args.open_browser {
        open_in_browser(&page_url);
    }
    let serve = axum::serve(listener, app).with_graceful_shutdown(async {
        let _ = tokio::signal::ctrl_c().await;
    });
    let run_background = async {
        match background {
            Some(background) => background.await,
            None => std::future::pending().await,
        }
    };
    tokio::select! {
        served = serve => served?,
        () = run_background => {}
    }
    Ok(())
}
