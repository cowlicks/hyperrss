//! Generated artwork for feeds that have none of their own, as SVG.
//!
//! A grid of coloured squares (16 by 16 by default) with the first letter of each word of the
//! feed's title on top, filling it. Each square's colour is a random colour of its own, pulled toward two
//! gradients: one running across the columns, from left to right, and one down the rows, from top
//! to bottom. [`ArtworkOptions::randomness`] says how far each square strays from the gradients.
//!
//! "Random" is seeded: the same seed, title and options always give the same SVG, so every
//! machine draws a feed the same way. Seed it with something unique to the feed, such as its id,
//! so two feeds of the same title still differ.
//!
//! ```
//! use hyperrss_artwork::{ArtworkOptions, artwork_svg};
//!
//! let svg = artwork_svg("Stuff You Should Know", b"the feed's id", &ArtworkOptions::default());
//! assert!(svg.starts_with("<svg"));
//! assert_eq!(svg.matches("<text").count(), 4); // S, Y, S and K, two by two

//! ```
//!
//! The letters fill the image: one letter takes it all, two go on the diagonal, more fill a grid
//! of cells, each as big as its cell allows. They are drawn with the viewer's Helvetica, Arial or
//! Liberation Sans (which share widths, so the sizing fits), else any sans-serif, so how they
//! look varies a little with the system; the grid does not. No dependencies.

use std::fmt::Write;

/// How to draw an [`artwork_svg`].
#[derive(Debug, Clone, PartialEq)]
pub struct ArtworkOptions {
    /// Squares across. Defaults to 16.
    pub columns: u32,
    /// Squares down. Defaults to 16.
    pub rows: u32,
    /// The image's width in pixels, as the SVG's `width`. It scales to any size. Defaults to 600.
    pub width_px: u32,
    /// The image's height in pixels, as the SVG's `height`. Defaults to 600.
    pub height_px: u32,
    /// How far each square's colour strays from the gradients toward its own random colour, from
    /// 0 (the gradients alone) to 1 (random colours alone). Defaults to 0.35.
    pub randomness: f64,
}

impl Default for ArtworkOptions {
    fn default() -> Self {
        Self {
            columns: 16,
            rows: 16,
            width_px: 600,
            height_px: 600,
            randomness: 0.35,
        }
    }
}

/// The artwork for a feed titled `title`, as an SVG document. `seed` picks its colours: see the
/// [crate docs](crate).
///
/// # Panics
/// If `options` has no columns or rows, or no width or height.
pub fn artwork_svg(title: &str, seed: &[u8], options: &ArtworkOptions) -> String {
    assert!(
        options.columns > 0 && options.rows > 0,
        "artwork needs at least one column and one row, not {}x{}",
        options.columns,
        options.rows
    );
    assert!(
        options.width_px > 0 && options.height_px > 0,
        "artwork needs a width and a height, not {}x{}",
        options.width_px,
        options.height_px
    );
    let mut random = SplitMix64::seeded_from(seed);
    let palette = Palette::random(&mut random);
    let (width, height) = (f64::from(options.width_px), f64::from(options.height_px));
    let (square_width, square_height) = (
        width / f64::from(options.columns),
        height / f64::from(options.rows),
    );

    let mut svg = String::new();
    write!(
        svg,
        r#"<svg xmlns="http://www.w3.org/2000/svg" width="{}" height="{}" viewBox="0 0 {width} {height}" shape-rendering="crispEdges">"#,
        options.width_px, options.height_px
    )
    .expect("writing to a String cannot fail");
    let mut squares = Vec::new();
    for row in 0..options.rows {
        for column in 0..options.columns {
            squares.push(Square {
                x: f64::from(column) * square_width,
                y: f64::from(row) * square_height,
                colour: palette.square_colour(
                    fraction(column, options.columns),
                    fraction(row, options.rows),
                    Rgb::random(&mut random),
                    options.randomness,
                ),
            });
        }
    }
    let write_squares = |svg: &mut String, colour_of: fn(Rgb) -> Rgb| {
        for square in &squares {
            // Each square overlaps the next by a hair, so no seams show between them when scaled.
            write!(
                svg,
                r#"<rect x="{:.2}" y="{:.2}" width="{:.2}" height="{:.2}" fill="{}"/>"#,
                square.x,
                square.y,
                square_width + 0.5,
                square_height + 0.5,
                colour_of(square.colour),
            )
            .expect("writing to a String cannot fail");
        }
    };
    write_squares(&mut svg, |colour| colour);

    let letters: Vec<char> = initials(title).chars().collect();
    if letters.is_empty() {
        svg.push_str("</svg>");
        return svg;
    }
    // Each letter's position and size, as attributes of a <text>.
    let placed_letters: Vec<String> = letters
        .iter()
        .zip(letter_cells(letters.len(), width, height))
        .map(|(letter, cell)| {
            // As big as fits the cell both ways, with a margin, by the letter's own width.
            let font_size = (cell.height * LETTER_FILL / LETTER_HEIGHT_EM)
                .min(cell.width * LETTER_FILL / bold_advance_em(*letter));
            // The baseline sits half a capital's height below the cell's centre, centring
            // capitals.
            format!(
                r#"x="{:.2}" y="{:.2}" font-family="{LETTER_FONTS}" font-size="{font_size:.2}" font-weight="700" text-anchor="middle">{}</text>"#,
                cell.center_x,
                cell.center_y + font_size * CAP_HEIGHT_EM / 2.0,
                xml_escaped(&letter.to_string()),
            )
        })
        .collect();
    // The grid again with every colour inverted, seen only through the letters, so each part
    // of a letter is the opposite of the square under it.
    // An id of this artwork's own, so SVGs inlined in one HTML page each clip by their own
    // letters: ids are shared across the page.
    let clip_id = format!(
        "letters-{:016x}",
        SplitMix64::seeded_from(&[seed, title.as_bytes()].concat()).next_u64()
    );
    write!(svg, r#"<clipPath id="{clip_id}">"#).expect("writing to a String cannot fail");
    for placed in &placed_letters {
        write!(svg, "<text {placed}").expect("writing to a String cannot fail");
    }
    write!(svg, r#"</clipPath><g clip-path="url(#{clip_id})">"#)
        .expect("writing to a String cannot fail");
    write_squares(&mut svg, Rgb::inverse);
    svg.push_str("</g>");
    svg.push_str("</svg>");
    svg
}

/// Fonts with Helvetica's metrics (Arial and Liberation Sans copy them), which
/// [`bold_advance_em`] and [`CAP_HEIGHT_EM`] describe, then any sans-serif.
const LETTER_FONTS: &str = "Helvetica, Arial, 'Liberation Sans', 'Nimbus Sans', sans-serif";
/// The height of a capital, as a fraction of the font size, in [`LETTER_FONTS`] (Nimbus Sans
/// measured 0.729, Helvetica is 0.718).
const CAP_HEIGHT_EM: f64 = 0.729;
/// The height a letter needs: a capital, plus how far round ones (O, S) overshoot it above and
/// below (0.036 em, measured).
const LETTER_HEIGHT_EM: f64 = CAP_HEIGHT_EM + 0.036;
/// How much of its cell a letter fills, at most, each way.
const LETTER_FILL: f64 = 0.86;

/// How wide `letter` is in bold [`LETTER_FONTS`], as a fraction of the font size: Helvetica Bold's
/// advance widths. Letters it does not list are taken as an average capital.
fn bold_advance_em(letter: char) -> f64 {
    match letter {
        'I' => 0.278,
        'J' => 0.556,
        'F' | 'T' | 'Z' | 'L' => 0.611,
        'E' | 'P' | 'S' | 'V' | 'X' | 'Y' => 0.667,
        'A' | 'B' | 'C' | 'D' | 'H' | 'K' | 'N' | 'R' | 'U' => 0.722,
        'G' | 'O' | 'Q' => 0.778,
        'M' => 0.833,
        'W' => 0.944,
        '0'..='9' => 0.556,
        _ => 0.72,
    }
}

/// Where one letter goes: a cell of the image.
#[derive(Debug, Clone, Copy, PartialEq)]
struct LetterCell {
    center_x: f64,
    center_y: f64,
    width: f64,
    height: f64,
}

/// A square of the grid: where its top left corner is, and its colour.
struct Square {
    x: f64,
    y: f64,
    colour: Rgb,
}

/// The cells `count` letters are drawn in, filling a `width` by `height` image: one letter takes
/// it all; two go on the diagonal, top left and bottom right; more fill a grid as square as can
/// be, row by row, the last row centred (three: two above, one below).
fn letter_cells(count: usize, width: f64, height: f64) -> Vec<LetterCell> {
    let cell = |column: f64, row: f64, columns: f64, rows: f64| LetterCell {
        center_x: (column + 0.5) * width / columns,
        center_y: (row + 0.5) * height / rows,
        width: width / columns,
        height: height / rows,
    };
    if count == 2 {
        return vec![cell(0.0, 0.0, 2.0, 2.0), cell(1.0, 1.0, 2.0, 2.0)];
    }
    let columns = (count as f64).sqrt().ceil().max(1.0) as usize;
    let rows = count.div_ceil(columns);
    (0..count)
        .map(|index| {
            let (row, column) = (index / columns, index % columns);
            let in_this_row = columns.min(count - row * columns);
            // A short last row moves right by half a cell for each letter it lacks.
            let offset = (columns - in_this_row) as f64 / 2.0;
            cell(
                column as f64 + offset,
                row as f64,
                columns as f64,
                rows as f64,
            )
        })
        .collect()
}

/// The first letter or digit of each word of `title`, in capitals: "Stuff You Should Know" gives
/// "SYSK". Words with neither, such as "&", give nothing.
pub fn initials(title: &str) -> String {
    title
        .split_whitespace()
        .filter_map(|word| word.chars().find(|character| character.is_alphanumeric()))
        .flat_map(char::to_uppercase)
        .collect()
}

/// Where `index` falls between the first (0) and the last (1) of `count`.
fn fraction(index: u32, count: u32) -> f64 {
    if count == 1 {
        0.5
    } else {
        f64::from(index) / f64::from(count - 1)
    }
}

/// The colours the gradients run between.
struct Palette {
    left: Rgb,
    right: Rgb,
    top: Rgb,
    bottom: Rgb,
}

impl Palette {
    /// Two gradients of related hues: across, from one hue to a neighbour; down, from a light
    /// colour to a dark one, a third of the way round the colour wheel.
    fn random(random: &mut SplitMix64) -> Self {
        let hue = random.next_fraction() * 360.0;
        let across = 40.0 + random.next_fraction() * 80.0;
        Self {
            left: Rgb::from_hsl(hue, 0.65, 0.55),
            right: Rgb::from_hsl(hue + across, 0.65, 0.55),
            top: Rgb::from_hsl(hue + 120.0, 0.55, 0.72),
            bottom: Rgb::from_hsl(hue + 150.0, 0.6, 0.32),
        }
    }

    /// The colour of the square `across` of the way from the left and `down` of the way from the
    /// top: the two gradients there, averaged, then mixed with `own` by `randomness`.
    fn square_colour(&self, across: f64, down: f64, own: Rgb, randomness: f64) -> Rgb {
        let gradients = self
            .left
            .mixed(self.right, across)
            .mixed(self.top.mixed(self.bottom, down), 0.5);
        gradients.mixed(own, randomness.clamp(0.0, 1.0))
    }
}

/// A colour, each channel from 0 to 1.
#[derive(Debug, Clone, Copy, PartialEq)]
struct Rgb {
    red: f64,
    green: f64,
    blue: f64,
}

impl Rgb {
    /// A random vivid colour: any hue, fairly saturated, neither dark nor pale. Fully random
    /// channels would average toward grey when mixed with the gradients.
    fn random(random: &mut SplitMix64) -> Self {
        let hue = random.next_fraction() * 360.0;
        let saturation = 0.55 + random.next_fraction() * 0.3;
        let lightness = 0.4 + random.next_fraction() * 0.25;
        Self::from_hsl(hue, saturation, lightness)
    }

    /// The colour of `hue` degrees (any number, taken round the wheel), and `saturation` and
    /// `lightness` from 0 to 1.
    fn from_hsl(hue: f64, saturation: f64, lightness: f64) -> Self {
        let hue = hue.rem_euclid(360.0) / 60.0;
        let chroma = (1.0 - (2.0 * lightness - 1.0).abs()) * saturation;
        let second = chroma * (1.0 - (hue % 2.0 - 1.0).abs());
        let (red, green, blue) = match hue as u32 {
            0 => (chroma, second, 0.0),
            1 => (second, chroma, 0.0),
            2 => (0.0, chroma, second),
            3 => (0.0, second, chroma),
            4 => (second, 0.0, chroma),
            _ => (chroma, 0.0, second),
        };
        let lift = lightness - chroma / 2.0;
        Self {
            red: red + lift,
            green: green + lift,
            blue: blue + lift,
        }
    }

    /// The opposite colour: each channel turned upside down, so white gives black.
    fn inverse(self) -> Self {
        Self {
            red: 1.0 - self.red,
            green: 1.0 - self.green,
            blue: 1.0 - self.blue,
        }
    }

    /// This colour moved `amount` of the way (0 to 1) toward `other`.
    fn mixed(self, other: Self, amount: f64) -> Self {
        let mix = |from: f64, to: f64| from + (to - from) * amount;
        Self {
            red: mix(self.red, other.red),
            green: mix(self.green, other.green),
            blue: mix(self.blue, other.blue),
        }
    }
}

impl std::fmt::Display for Rgb {
    /// As `#rrggbb`.
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let byte = |channel: f64| (channel.clamp(0.0, 1.0) * 255.0).round() as u8;
        write!(
            formatter,
            "#{:02x}{:02x}{:02x}",
            byte(self.red),
            byte(self.green),
            byte(self.blue)
        )
    }
}

/// SplitMix64: a small, fast, well-mixed pseudo-random generator, plenty for picking colours.
struct SplitMix64 {
    state: u64,
}

impl SplitMix64 {
    /// A generator whose sequence depends on every byte of `seed` (by its FNV-1a hash).
    fn seeded_from(seed: &[u8]) -> Self {
        let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
        for byte in seed {
            hash ^= u64::from(*byte);
            hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
        }
        Self { state: hash }
    }

    fn next_u64(&mut self) -> u64 {
        self.state = self.state.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut mixed = self.state;
        mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        mixed ^ (mixed >> 31)
    }

    /// A number from 0 up to, not including, 1.
    fn next_fraction(&mut self) -> f64 {
        // The top 53 bits: as many as an f64 holds exactly.
        (self.next_u64() >> 11) as f64 / (1u64 << 53) as f64
    }
}

/// `text` with the characters XML gives meaning to escaped, for an element's content.
fn xml_escaped(text: &str) -> String {
    let mut escaped = String::with_capacity(text.len());
    for character in text.chars() {
        match character {
            '&' => escaped.push_str("&amp;"),
            '<' => escaped.push_str("&lt;"),
            '>' => escaped.push_str("&gt;"),
            _ => escaped.push(character),
        }
    }
    escaped
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn initials_are_the_first_letter_or_digit_of_each_word_in_capitals() {
        assert_eq!(initials("Stuff You Should Know"), "SYSK");
        assert_eq!(initials("  the   daily  "), "TD");
        assert_eq!(initials("Hardcore History & More"), "HHM");
        assert_eq!(initials("99% Invisible"), "9I");
        assert_eq!(initials("\"Quoted\" (Parens)"), "QP");
        assert_eq!(initials("élan straße"), "ÉS");
        assert_eq!(initials(""), "");
        assert_eq!(initials("& -"), "");
    }

    #[test]
    fn the_same_seed_draws_the_same_artwork_and_another_seed_another() {
        let options = ArtworkOptions::default();
        let svg = artwork_svg("A Podcast", b"feed one", &options);
        assert_eq!(svg, artwork_svg("A Podcast", b"feed one", &options));
        assert_ne!(svg, artwork_svg("A Podcast", b"feed two", &options));
    }

    #[test]
    fn there_is_a_square_for_each_column_and_row() {
        let options = ArtworkOptions {
            columns: 7,
            rows: 3,
            ..ArtworkOptions::default()
        };
        let svg = artwork_svg("A Podcast", b"seed", &options);
        let (grid, letters) = svg.split_once("<clipPath").unwrap();
        assert_eq!(grid.matches("<rect ").count(), 21);
        assert_eq!(
            letters.matches("<rect ").count(),
            21,
            "and again, inverted, in the letters"
        );
        assert!(
            svg.starts_with(r#"<svg xmlns="http://www.w3.org/2000/svg" width="600" height="600""#)
        );
        assert!(svg.ends_with("</g></svg>"));
    }

    #[test]
    fn letters_are_escaped_and_a_title_without_any_has_no_text() {
        // `initials` keeps only letters and digits, so nothing needs escaping today; the escaping
        // guards the SVG if that ever changes.
        assert_eq!(xml_escaped("A&B<C>"), "A&amp;B&lt;C&gt;");
        let svg = artwork_svg("& -", b"seed", &ArtworkOptions::default());
        assert!(!svg.contains("<text"));
        assert!(svg.ends_with("/></svg>"));
    }

    /// With no randomness, the corners take the gradients' colours, averaged.
    #[test]
    fn without_randomness_the_corners_are_the_gradients_ends() {
        let mut random = SplitMix64::seeded_from(b"seed");
        let palette = Palette::random(&mut random);
        let any = Rgb::random(&mut random);
        let top_left = palette.square_colour(0.0, 0.0, any, 0.0);
        assert_eq!(top_left, palette.left.mixed(palette.top, 0.5));
        let bottom_right = palette.square_colour(1.0, 1.0, any, 0.0);
        assert_eq!(bottom_right, palette.right.mixed(palette.bottom, 0.5));
        assert_eq!(palette.square_colour(0.3, 0.6, any, 1.0), any);
    }

    /// Each letter shows the grid again, inverted: every square's colour appears a second time,
    /// turned upside down, inside the letters' clip path.
    #[test]
    fn the_letters_show_the_inverse_of_each_square_under_them() {
        let options = ArtworkOptions {
            columns: 3,
            rows: 2,
            ..ArtworkOptions::default()
        };
        let svg = artwork_svg("A Podcast", b"seed", &options);
        let fills: Vec<&str> = svg
            .split(r#" fill=""#)
            .skip(1)
            .filter_map(|rest| rest.split('"').next())
            .filter(|fill| fill.len() == 7 && fill.starts_with('#'))
            .collect();
        assert_eq!(fills.len(), 12, "six squares, then six inverted");
        let inverse = |hex: &str| {
            format!(
                "#{:06x}",
                0xffffff - u32::from_str_radix(&hex[1..], 16).unwrap()
            )
        };
        for (square, inverted) in fills[..6].iter().zip(&fills[6..]) {
            assert_eq!(inverse(square), *inverted);
        }
        let (_, letters) = svg.split_once(r#"<g clip-path="url(#letters-"#).unwrap();
        assert_eq!(letters.matches("<rect ").count(), 6);
        assert_eq!(
            svg.matches("<text ").count(),
            2,
            "a clip shape for each letter"
        );
    }

    #[test]
    fn hsl_converts_to_the_familiar_colours() {
        assert_eq!(Rgb::from_hsl(0.0, 1.0, 0.5).to_string(), "#ff0000");
        assert_eq!(Rgb::from_hsl(120.0, 1.0, 0.5).to_string(), "#00ff00");
        assert_eq!(Rgb::from_hsl(240.0, 1.0, 0.5).to_string(), "#0000ff");
        assert_eq!(Rgb::from_hsl(-120.0, 1.0, 0.5).to_string(), "#0000ff");
        assert_eq!(Rgb::from_hsl(0.0, 0.0, 1.0).to_string(), "#ffffff");
    }

    #[test]
    fn letters_fill_the_image_one_whole_two_diagonal_more_in_a_grid() {
        let centres = |count| -> Vec<(f64, f64, f64)> {
            letter_cells(count, 600.0, 600.0)
                .iter()
                .map(|cell| (cell.center_x, cell.center_y, cell.width))
                .collect()
        };
        assert_eq!(centres(1), [(300.0, 300.0, 600.0)]);
        assert_eq!(centres(2), [(150.0, 150.0, 300.0), (450.0, 450.0, 300.0)]);
        assert_eq!(
            centres(3),
            [
                (150.0, 150.0, 300.0),
                (450.0, 150.0, 300.0),
                (300.0, 450.0, 300.0)
            ]
        );
        assert_eq!(centres(4).len(), 4);
        assert_eq!(centres(4)[3], (450.0, 450.0, 300.0));
        assert_eq!(
            centres(5)[3],
            (200.0, 450.0, 200.0),
            "3 above, 2 centred below"
        );
        assert!(centres(0).is_empty());
    }

    /// A narrow letter is held by the cell's height, a wide one by its width.
    #[test]
    fn each_letter_is_as_big_as_its_cell_allows() {
        let font_size_of = |title: &str| -> f64 {
            let svg = artwork_svg(title, b"seed", &ArtworkOptions::default());
            let start = svg.find("font-size=\"").unwrap() + "font-size=\"".len();
            svg[start..].split('"').next().unwrap().parse().unwrap()
        };
        let tall = 600.0 * LETTER_FILL / LETTER_HEIGHT_EM;
        assert!((font_size_of("Invisible") - tall).abs() < 0.01);
        let wide = 600.0 * LETTER_FILL / 0.944;
        assert!((font_size_of("Weekly") - wide).abs() < 0.01);
        assert!(font_size_of("Weekly") < font_size_of("Invisible"));
    }

    #[test]
    #[should_panic(expected = "at least one column and one row")]
    fn an_empty_grid_is_refused() {
        artwork_svg(
            "A",
            b"seed",
            &ArtworkOptions {
                columns: 0,
                ..ArtworkOptions::default()
            },
        );
    }
}
