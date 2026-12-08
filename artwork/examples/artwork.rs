//! A feed's generated artwork for a phrase: printed as SVG, or shown in the image viewer.
//!
//! ```sh
//! cargo run -p hyperrss-artwork --example artwork -- "Stuff You Should Know" --show
//! cargo run -p hyperrss-artwork --example artwork -- "Stuff You Should Know" some-feed-id > art.svg
//! ```
//!
//! The seed defaults to the phrase. Options: `--grid <columns>x<rows>` (default 16x16),
//! `--randomness <0 to 1>` (default 0.35), and `--show`, which writes the SVG to the temporary
//! directory and opens it with the system's default viewer for SVG files.

use std::{path::Path, process::Command};

use hyperrss_artwork::{ArtworkOptions, artwork_svg};

const USAGE: &str =
    "usage: artwork <phrase> [seed] [--grid <columns>x<rows>] [--randomness <0 to 1>] [--show]";

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut options = ArtworkOptions::default();
    let mut show = false;
    let mut positional = Vec::new();
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--grid" => {
                let grid = args.next().ok_or(USAGE)?;
                let (columns, rows) = grid.split_once('x').ok_or(USAGE)?;
                options.columns = columns.parse()?;
                options.rows = rows.parse()?;
            }
            "--randomness" => options.randomness = args.next().ok_or(USAGE)?.parse()?,
            "--show" => show = true,
            _ if arg.starts_with("--") => return Err(USAGE.into()),
            _ => positional.push(arg),
        }
    }
    let (phrase, seed) = match positional.as_slice() {
        [phrase] => (phrase.as_str(), phrase.as_str()),
        [phrase, seed] => (phrase.as_str(), seed.as_str()),
        _ => return Err(USAGE.into()),
    };
    if !show {
        println!("{}", artwork_svg(phrase, seed.as_bytes(), &options));
        return Ok(());
    }
    let image_path = std::env::temp_dir().join("hyperrss-artwork.svg");
    std::fs::write(&image_path, artwork_svg(phrase, seed.as_bytes(), &options))?;
    println!("{}", image_path.display());
    open_with_default_viewer(&image_path);
    Ok(())
}

fn open_with_default_viewer(path: &Path) {
    let opener = if cfg!(target_os = "macos") {
        "open"
    } else if cfg!(target_os = "windows") {
        "explorer"
    } else {
        "xdg-open"
    };
    if let Err(error) = Command::new(opener).arg(path).spawn() {
        eprintln!("could not open it with {opener} ({error}); open the file above yourself");
    }
}
