//! The hyperrss reader app in a desktop window.
//!
//! ```sh
//! cargo run -p hyperrss-desktop -- [--storage <dir>] [--bootstrap <addr>] [--follow <feed-id>]...
//! ```
//!
//! Keeps its feeds in the platform's app data directory (on Linux,
//! `~/.local/share/org.hyperrss.desktop`), or in `--storage`, and logs to `hyperrss-desktop.log`
//! there. Discovers peers on the public DHT, or through a local bootstrap node with `--bootstrap`
//! (see `hyperrss`'s `bootstrap` example). `--follow` (repeatable) follows a feed, as pasting its
//! id would; followed feeds are remembered. `scripts/app.sh` runs it on local importers.
//!
//! The window shows the reader's page from the `hyperrss:` scheme, answered in this process, and
//! its files from a loopback port only it knows the path to (see the [crate docs](hyperrss_desktop)).
//! The aggregator runs on a thread of its own, driven by one future; closing the window ends the
//! process, and with it seeding.

use std::{
    error::Error,
    fs::File,
    net::SocketAddr,
    path::PathBuf,
    pin::Pin,
    sync::{Arc, Mutex, PoisonError},
};

use futures::channel::mpsc;
use hyperrss::{DhtConfig, Swarm};
use hyperrss_aggregator::{Aggregator, AggregatorOptions, RssImports, RssImportsDriver};
use hyperrss_aggregator_http::{ServeOptions, blob_routes};
use hyperrss_desktop::{
    SCHEME, SchemeRequest, blob_server_router, blob_server_token, scheme_origin,
    serve_scheme_requests,
};
use hyperrss_reader::{AppNotReady, NetworkState, NetworkStatus, app_not_ready_router};
use tauri::{Manager, WebviewUrl, WebviewWindowBuilder};

const USAGE: &str =
    "usage: hyperrss-desktop [--storage <dir>] [--bootstrap <addr>] [--follow <feed-id>]...";

struct Args {
    storage_dir: Option<PathBuf>,
    bootstrap: Option<SocketAddr>,
    follow: Vec<String>,
}

fn parse_args() -> Result<Args, String> {
    let mut args = Args {
        storage_dir: None,
        bootstrap: None,
        follow: Vec::new(),
    };
    let mut argv = std::env::args().skip(1);
    while let Some(arg) = argv.next() {
        let mut value = || argv.next().ok_or(format!("{arg} needs a value\n{USAGE}"));
        match arg.as_str() {
            "--storage" => args.storage_dir = Some(PathBuf::from(value()?)),
            "--follow" => args.follow.push(value()?),
            "--bootstrap" => {
                let value = value()?;
                args.bootstrap = Some(
                    value
                        .parse()
                        .map_err(|e| format!("--bootstrap {value:?}: {e}"))?,
                );
            }
            _ => return Err(USAGE.to_string()),
        }
    }
    Ok(args)
}

fn main() {
    let args = match parse_args() {
        Ok(args) => args,
        Err(message) => {
            eprintln!("{message}");
            std::process::exit(2);
        }
    };
    let (scheme_requests, scheme_request_receiver) = mpsc::unbounded::<SchemeRequest>();

    tauri::Builder::default()
        .register_asynchronous_uri_scheme_protocol(SCHEME, move |_context, request, responder| {
            let scheme_request = SchemeRequest {
                request,
                respond: Box::new(move |response| responder.respond(response)),
            };
            // Requests made while the app starts wait in the channel. It only closes if the app's
            // thread has ended, which only a panic does.
            if let Err(error) = scheme_requests.unbounded_send(scheme_request) {
                drop(error.into_inner());
                tracing::error!("a request arrived after the app's thread ended");
            }
        })
        .setup(move |app| {
            let storage_dir = match args.storage_dir {
                Some(storage_dir) => storage_dir,
                None => app.path().app_data_dir()?,
            };
            std::fs::create_dir_all(&storage_dir)?;
            start_logging(&storage_dir)?;
            let (bootstrap, follow) = (args.bootstrap, args.follow);
            std::thread::Builder::new()
                .name("hyperrss-app".to_string())
                .spawn(move || run_app(storage_dir, bootstrap, follow, scheme_request_receiver))?;
            WebviewWindowBuilder::new(
                app,
                "main",
                WebviewUrl::CustomProtocol(format!("{}/", scheme_origin()).parse()?),
            )
            .title("hyperrss")
            .inner_size(1000.0, 800.0)
            .build()?;
            Ok(())
        })
        .run(tauri::generate_context!())
        .expect("the Tauri app failed");
}

/// Log to `hyperrss-desktop.log` in `storage_dir`, at `RUST_LOG`'s levels (default `info`).
fn start_logging(storage_dir: &std::path::Path) -> Result<(), Box<dyn Error>> {
    let log_path = storage_dir.join("hyperrss-desktop.log");
    let log_file = File::options().create(true).append(true).open(&log_path)?;
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_ansi(false)
        .with_writer(Arc::new(log_file))
        .init();
    eprintln!("logging to {}", log_path.display());
    Ok(())
}

/// The app's thread: answer the webview's requests from the start, with a page saying the app is
/// starting until the aggregator is open, then with the app; serve files until the process ends. If
/// the app cannot start, the page says why.
fn run_app(
    storage_dir: PathBuf,
    bootstrap: Option<SocketAddr>,
    follow: Vec<String>,
    scheme_requests: mpsc::UnboundedReceiver<SchemeRequest>,
) {
    // Multi-threaded: the swarm and replication still spawn tasks of their own (TODO(spawn)).
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("a tokio runtime can be built");
    // The window's page loads at once and says the app is starting, until the app's routes
    // replace it. Opening storage is quick; the page then says it is connecting to the network
    // (`NetworkStatus`) while it shows what is held.
    let current_router = Mutex::new(app_not_ready_router(AppNotReady::Starting(
        "Opening your feeds…".to_string(),
    )));
    let set_router = |router| {
        *current_router
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = router;
    };
    let open_then_serve_blobs = async {
        match open_app(&storage_dir, bootstrap, &follow).await {
            Ok(app) => {
                set_router(app.router);
                let serve_blobs = async {
                    if let Err(error) = axum::serve(app.blob_listener, app.blob_server).await {
                        tracing::error!(%error, "the blob server stopped");
                    }
                };
                futures::join!(
                    serve_blobs,
                    app.imports_driver.run(),
                    app.connect_to_network
                );
            }
            Err(error) => {
                tracing::error!(%error, "could not start the app");
                set_router(app_not_ready_router(AppNotReady::Failed(format!(
                    "hyperrss could not start: {error}"
                ))));
            }
        }
    };
    let get_router = || {
        current_router
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    };
    runtime.block_on(async {
        futures::join!(
            open_then_serve_blobs,
            serve_scheme_requests(get_router, scheme_requests)
        );
    });
}

/// The opened app: the routes for the scheme, the blob server with its socket, the driver of its
/// RSS imports, and its swarm's DHT bootstrap, which records in the page's [`NetworkStatus`] how it
/// went.
struct App {
    router: axum::Router,
    blob_server: axum::Router,
    blob_listener: tokio::net::TcpListener,
    imports_driver: RssImportsDriver,
    connect_to_network: Pin<Box<dyn Future<Output = NetworkState>>>,
}

async fn open_app(
    storage_dir: &std::path::Path,
    bootstrap: Option<SocketAddr>,
    follow: &[String],
) -> Result<App, Box<dyn Error>> {
    let config = match bootstrap {
        Some(address) => DhtConfig::default().add_bootstrap_node(address),
        None => DhtConfig::default(),
    };
    let swarm = Swarm::new(config).await?;
    tracing::info!(
        "bootstrapping the DHT, while the app opens its storage and shows what it holds"
    );
    let bootstrapping = swarm.bootstrap();
    // Storage first, so a directory in use fails at once, before any wait on the network.
    let aggregator_dir = storage_dir.join("aggregator");
    let aggregator = Aggregator::open(&aggregator_dir, swarm, AggregatorOptions::default()).await?;
    for feed_id in follow {
        aggregator.follow(feed_id)?;
    }
    tracing::info!(
        followed_feeds = aggregator.followed_feed_ids().len(),
        storage = %aggregator_dir.display(),
        "the app is ready"
    );
    let aggregator = Arc::new(aggregator);

    let blob_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let blob_server_host = blob_listener.local_addr()?.to_string();
    let token = blob_server_token();
    let serve_options = ServeOptions {
        origin: Some(scheme_origin().to_string()),
        blob_origin: Some(format!("http://{blob_server_host}/{token}")),
        ..ServeOptions::default()
    };
    let blob_server = blob_server_router(
        blob_routes(aggregator.clone(), serve_options.clone()),
        &token,
        blob_server_host,
    );
    let http_client = hyperrss_reader::http_client()?;
    let (imports, imports_driver) = RssImports::open(aggregator.clone())?;
    let network = NetworkStatus::default();
    let router = hyperrss_reader::app_router(
        aggregator,
        imports,
        serve_options,
        http_client,
        network.clone(),
    );
    let connect_to_network = Box::pin(async move { network.follow_bootstrap(bootstrapping).await });
    Ok(App {
        router,
        blob_server,
        blob_listener,
        imports_driver,
        connect_to_network,
    })
}
