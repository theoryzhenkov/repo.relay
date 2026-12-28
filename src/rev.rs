//! Revisions: a hybrid logical clock time and the id of the node that wrote.
//!
//! The text form has fixed-width fields, so comparing two revisions as strings
//! orders them the same way on every node and inside SQLite.

const MAX_COUNTER: u64 = 0xffff;

/// The revision after `highest_seen`, which is empty for a new store.
pub fn next(highest_seen: &str, now_ms: u64, node: &str) -> String {
    let (seen_ms, counter) = parts(highest_seen);
    let (ms, counter) = if now_ms > seen_ms {
        (now_ms, 0)
    } else if counter < MAX_COUNTER {
        (seen_ms, counter + 1)
    } else {
        (seen_ms + 1, 0)
    };
    format!("{ms:012x}-{counter:04x}-{node}")
}

/// Id of the node that wrote a revision.
pub fn node(rev: &str) -> &str {
    rev.rsplit('-').next().unwrap_or_default()
}

/// Whether text from another store has the exact form that makes revisions comparable.
pub fn is_valid(rev: &str) -> bool {
    let widths = rev.split('-').map(str::len);
    let hex = |byte: u8| byte == b'-' || matches!(byte, b'0'..=b'9' | b'a'..=b'f');
    widths.eq([12, 4, 8]) && rev.bytes().all(hex)
}

/// Wall-clock part of a revision, in Unix milliseconds.
pub fn time_ms(rev: &str) -> u64 {
    parts(rev).0
}

/// Sorts before every revision written at or after `ms` and after all earlier ones.
pub fn floor(ms: u64) -> String {
    format!("{ms:012x}")
}

fn parts(rev: &str) -> (u64, u64) {
    let mut fields = rev.split('-').map(|field| u64::from_str_radix(field, 16));
    let mut field = || fields.next().and_then(Result::ok).unwrap_or(0);
    (field(), field())
}

#[cfg(test)]
mod tests {
    use super::*;

    // @special: docs/state/L1-state#change-log log-rev
    #[test]
    fn revisions_rise_whatever_the_wall_clock_does() {
        let mut last = String::new();
        for now in [5, 5, 9, 2, 0, 9, 10] {
            let rev = next(&last, now, "aaaaaaaa");
            assert!(rev > last, "{rev} after {last}");
            last = rev;
        }
        assert_eq!(time_ms(&last), 10);
        // A revision seen from another node pushes the local clock past it.
        let remote = next("", 1_000, "ffffffff");
        assert!(next(&remote, 11, "00000000") > remote);
        // An exhausted counter moves into the next millisecond.
        let full = "0000000003e8-ffff-aaaaaaaa";
        assert!(next(full, 0, "aaaaaaaa").as_str() > full);
        // The same instant on two nodes still gives two ordered revisions.
        assert_ne!(next("", 1, "aaaaaaaa"), next("", 1, "bbbbbbbb"));
    }

    #[test]
    fn only_the_fixed_width_form_is_valid() {
        let rev = next("", 1_000, "00c0ffee");
        assert!(is_valid(&rev));
        assert_eq!(node(&rev), "00c0ffee");
        for bad in [
            "",
            &rev[1..],
            &rev.to_uppercase(),
            "zzzzzzzzzzzz-0000-00c0ffee",
        ] {
            assert!(!is_valid(bad), "{bad}");
        }
    }

    #[test]
    fn floor_separates_earlier_from_later_revisions() {
        assert!(next("", 99, "ffffffff") < floor(100));
        assert!(next("", 100, "00000000") > floor(100));
    }
}
