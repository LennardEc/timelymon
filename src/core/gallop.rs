//! The galloping search for the end of a prefix: the one search that finds
//! how far a predicate keeps holding without stepping over every point.

/// The last `t` of `from..=to` such that `holds` holds at every point of
/// `from..=t`, for a `holds` that holds at `from` and, within `from..=to`,
/// holds on a prefix. `holds` is never asked about `from` itself.
///
/// It probes at distances 1, 3, 7, 15, ... above `from` until a probe fails
/// or reaches `to`, then searches between the last probe that held and the
/// one that failed. A prefix that ends `n` points above `from` therefore
/// costs at most `2 log2(n + 1) + 1` calls, however far `to` lies: at most
/// one when it ends at `from`.
pub fn prefix_end(from: usize, to: usize, mut holds: impl FnMut(usize) -> bool) -> usize {
    debug_assert!(from <= to, "a prefix of {from}..={to}");
    // `holds` holds at every point of `from..=good`
    let mut good = from;
    let mut step = 1usize;
    let bad = loop {
        if good == to {
            return to;
        }
        let probe = good.saturating_add(step).min(to);
        if holds(probe) {
            good = probe;
            step = step.saturating_mul(2);
        } else {
            break probe;
        }
    };
    // `holds` holds at `lo` and fails at `hi`
    let (mut lo, mut hi) = (good, bad);
    while hi - lo > 1 {
        let mid = lo + (hi - lo) / 2;
        if holds(mid) {
            lo = mid;
        } else {
            hi = mid;
        }
    }
    lo
}

#[cfg(test)]
mod tests {
    use super::prefix_end;

    /// The end a linear scan finds: the last point of `from..=to` before the
    /// first one at which `holds` fails.
    fn scanned(from: usize, to: usize, holds: impl Fn(usize) -> bool) -> usize {
        (from..=to).take_while(|t| holds(*t)).last().unwrap_or(from)
    }

    /// Calls of `holds` that a prefix ending `n` points above its start may
    /// cost: `2 floor(log2(n + 1)) + 1`.
    fn call_bound(n: usize) -> usize {
        2 * (n as u128 + 1).ilog2() as usize + 1
    }

    /// Every prefix of every range on 0..=40, and prefixes at the top of the
    /// domain and of far ranges: the end equals the linear scan's, `holds` is
    /// asked only about points above `from` and at most `to`, and the number
    /// of calls grows with the logarithm of the prefix's length.
    #[test]
    fn prefix_end_finds_the_end_a_linear_scan_finds() {
        let mut cases: Vec<(usize, usize, usize)> = Vec::new();
        for from in 0..=40 {
            for to in from..=40 {
                cases.extend((from..=to).map(|last| (from, to, last)));
            }
        }
        let max = usize::MAX;
        for (from, to) in [(max - 9, max), (max, max), (0, max), (5, max - 1)] {
            for last in [from, from.saturating_add(1), from.saturating_add(4), to.saturating_sub(1), to] {
                cases.push((from, to, last.clamp(from, to)));
            }
        }
        for (from, to, last) in cases {
            let holds = |t: usize| t <= last;
            let mut calls = 0usize;
            let end = prefix_end(from, to, |t| {
                assert!(from < t && t <= to, "asked about {t} for {from}..={to}");
                calls += 1;
                holds(t)
            });
            assert_eq!(end, last, "{from}..={to} holding up to {last}");
            if to - from <= 40 {
                assert_eq!(end, scanned(from, to, holds), "{from}..={to} holding up to {last}");
            }
            assert!(
                calls <= call_bound(last - from),
                "{calls} calls for a prefix of {} points in {from}..={to}",
                last - from
            );
        }
    }
}
