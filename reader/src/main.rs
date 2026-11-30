//! Show one feed in the browser.
//!
//! ```sh
//! cargo run -p hyperrss-reader -- <feed-url> [--listen 127.0.0.1:0] [--no-open]
//! ```
//!
//! Fetches the feed once to report on it, then serves the page on `--listen` (default: any free
//! port on 127.0.0.1) and opens it in the default browser, unless `--no-open`. The page fetches
//! the feed again on every reload.

use std::{error::Error, net::SocketAddr, process::Command};

use hyperrss_reader::{ReaderState, fetch_feed, http_client, router};

const USAGE: &str = "usage: hyperrss-reader <feed-url> [--listen <addr>] [--no-open]";

struct Args {
    feed_url: String,
    listen: SocketAddr,
    open_browser: bool,
}

fn parse_args() -> Result<Args, Box<dyn Error>> {
    let mut positional = Vec::new();
    let mut listen: SocketAddr = "127.0.0.1:0".parse()?;
    let mut open_browser = true;
    let mut argv = std::env::args().skip(1);
    while let Some(arg) = argv.next() {
        match arg.as_str() {
            "--listen" => {
                let value = argv.next().ok_or("--listen needs a value")?;
                listen = value
                    .parse()
                    .map_err(|e| format!("--listen {value:?}: {e}"))?;
            }
            "--no-open" => open_browser = false,
            "-h" | "--help" => return Err(USAGE.into()),
            flag if flag.starts_with("--") => {
                return Err(format!("unknown option {flag}\n{USAGE}").into());
            }
            _ => positional.push(arg),
        }
    }
    let [feed_url] = <[String; 1]>::try_from(positional).map_err(|_| USAGE)?;
    let parsed = reqwest::Url::parse(&feed_url).map_err(|e| format!("{feed_url:?}: {e}"))?;
    if !matches!(parsed.scheme(), "http" | "https") {
        return Err(format!("{feed_url:?} is not an http or https URL").into());
    }
    Ok(Args {
        feed_url,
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

    match fetch_feed(&http_client, &args.feed_url).await {
        Ok(feed) => println!(
            "{}: {} items",
            feed.title.as_deref().unwrap_or("(untitled feed)"),
            feed.items.len()
        ),
        // Still serve: the page shows the error, and a reload retries.
        Err(error) => eprintln!("warning: {error}"),
    }

    let listener = tokio::net::TcpListener::bind(args.listen).await?;
    let page_url = format!("http://{}/", listener.local_addr()?);
    println!("serving {page_url}");
    if args.open_browser {
        open_in_browser(&page_url);
    }
    let state = ReaderState {
        feed_url: args.feed_url,
        http_client,
    };
    axum::serve(listener, router(state))
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;
    Ok(())
}
