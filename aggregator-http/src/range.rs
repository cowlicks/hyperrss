//! Parsing an HTTP `Range` header (RFC 9110, section 14) for a resource of known length.

/// What a `Range` header asks for, resolved against a resource's length.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RequestedRange {
    /// No usable `Range` header: serve the whole resource with `200 OK`. Covers a missing header,
    /// one that does not parse, and several ranges at once, which a server may serve whole.
    Whole,
    /// Serve bytes `start..=end` with `206 Partial Content`.
    Part { start: u64, end: u64 },
    /// The range starts past the end: answer `416 Range Not Satisfiable`.
    Unsatisfiable,
}

/// Resolve the value of a `Range` header against a resource of `length` bytes.
pub(crate) fn requested_range(header: Option<&str>, length: u64) -> RequestedRange {
    let Some(spec) = header.and_then(|header| header.trim().strip_prefix("bytes=")) else {
        return RequestedRange::Whole;
    };
    if spec.contains(',') {
        return RequestedRange::Whole;
    }
    let Some((first, last)) = spec.trim().split_once('-') else {
        return RequestedRange::Whole;
    };
    // No byte range of an empty resource exists, and this keeps `length - 1` below from
    // underflowing.
    if length == 0 {
        return RequestedRange::Unsatisfiable;
    }
    let (first, last) = (first.trim(), last.trim());
    match (first.parse::<u64>(), last.parse::<u64>()) {
        // `bytes=-n`: the last `n` bytes.
        (Err(_), Ok(suffix)) if first.is_empty() => {
            if suffix == 0 {
                return RequestedRange::Unsatisfiable;
            }
            RequestedRange::Part {
                start: length.saturating_sub(suffix),
                end: length - 1,
            }
        }
        // `bytes=a-`: from `a` to the end.
        (Ok(start), Err(_)) if last.is_empty() => part_from(start, length - 1, length),
        // `bytes=a-b`: an end past the resource is clamped to it.
        (Ok(start), Ok(end)) if start <= end => part_from(start, end.min(length - 1), length),
        _ => RequestedRange::Whole,
    }
}

fn part_from(start: u64, end: u64, length: u64) -> RequestedRange {
    if start >= length {
        return RequestedRange::Unsatisfiable;
    }
    RequestedRange::Part { start, end }
}

#[cfg(test)]
mod test {
    use super::{RequestedRange::*, *};

    #[test]
    fn the_three_forms_of_a_byte_range() {
        assert_eq!(
            requested_range(Some("bytes=0-99"), 1000),
            Part { start: 0, end: 99 }
        );
        assert_eq!(
            requested_range(Some("bytes=900-"), 1000),
            Part {
                start: 900,
                end: 999
            }
        );
        assert_eq!(
            requested_range(Some("bytes=-100"), 1000),
            Part {
                start: 900,
                end: 999
            }
        );
    }

    #[test]
    fn an_end_past_the_resource_is_clamped() {
        assert_eq!(
            requested_range(Some("bytes=500-5000"), 1000),
            Part {
                start: 500,
                end: 999
            }
        );
        assert_eq!(
            requested_range(Some("bytes=-5000"), 1000),
            Part { start: 0, end: 999 }
        );
    }

    #[test]
    fn a_start_past_the_resource_is_unsatisfiable() {
        assert_eq!(requested_range(Some("bytes=1000-"), 1000), Unsatisfiable);
        assert_eq!(requested_range(Some("bytes=-0"), 1000), Unsatisfiable);
        assert_eq!(requested_range(Some("bytes=0-"), 0), Unsatisfiable);
    }

    #[test]
    fn anything_else_is_served_whole() {
        for header in [
            None,
            Some("items=0-9"),
            Some("bytes=0-9,20-29"),
            Some("bytes=9-0"),
            Some("bytes=x-y"),
        ] {
            assert_eq!(requested_range(header, 1000), Whole, "{header:?}");
        }
    }
}
