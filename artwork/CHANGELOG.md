# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

<!-- next-header -->

## [Unreleased] - ReleaseDate

### Added

- `artwork_svg`: artwork for a feed without its own, as SVG. A grid of squares (16 by 16 by
  default), each a random vivid colour pulled toward a left-to-right and a top-to-bottom gradient,
  with the first letter of each word of the title filling the image: one letter takes it all, two
  sit on the diagonal, more fill a grid. Each part of a letter is the inverse colour of the square
  under it. Seeded, so a seed (the feed's id) always draws the same artwork.
- `ArtworkOptions`: the grid's columns and rows, the image's size, and the colours' randomness.
- `initials`: the first letter or digit of each word of a title, in capitals.
- The `artwork` example prints a phrase's artwork, or opens it in the image viewer with `--show`.
