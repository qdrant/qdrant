//! The share of what a search looks for that it expects in what it reads.

/// Up to this many results a search misses as much as its knob allows.
const FEW_RESULTS: f64 = 10.0;
/// From this many results on it misses [`MANY_RESULTS_MISS`] times as much.
///
/// The last of many results are the dearest: they are spread over cells that hold little else of
/// what is wanted. On 10M vectors a miss of 10 % instead of 5 % took a third of the bytes off a
/// search for 100 results, and its recall went from 0.981 to 0.969. For 10 results it went from
/// 0.968 to 0.949, for there the stages after the cells lose more.
const MANY_RESULTS: f64 = 100.0;
const MANY_RESULTS_MISS: f64 = 2.0;
/// The most a search misses, however narrow it is asked to be.
const MOST_MISSED: f64 = 0.5;

/// The coverage of a search for `top` results. `thousandths` is the one of the knob, for a few
/// results and the default width; a search `width` times as wide misses that many times less.
pub(super) fn coverage_for(thousandths: usize, width: f64, top: usize) -> f64 {
    let missed = 1.0 - thousandths as f64 / 1000.0;
    // From 0 for a few results to 1 for many, by the logarithm
    let many = ((top.max(1) as f64 / FEW_RESULTS).ln() / (MANY_RESULTS / FEW_RESULTS).ln())
        .clamp(0.0, 1.0);
    let times = 1.0 + many * (MANY_RESULTS_MISS - 1.0);
    1.0 - (missed * times / width).clamp(0.0, MOST_MISSED)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn many_results_may_miss_more() {
        let close = |found: f64, expected: f64| (found - expected).abs() < 1e-9;
        for top in [0, 1, 10] {
            assert!(close(coverage_for(950, 1.0, top), 0.95));
            assert!(close(coverage_for(990, 1.0, top), 0.99));
        }
        for top in [100, 1000] {
            assert!(close(coverage_for(950, 1.0, top), 0.90));
            assert!(close(coverage_for(990, 1.0, top), 0.98));
        }
        let mut last = 0.95;
        for top in [20, 30, 50, 80, 100] {
            let coverage = coverage_for(950, 1.0, top);
            assert!(coverage < last, "{top}: {coverage}");
            last = coverage;
        }
        // Twice the width takes back what many results give away
        assert!(close(coverage_for(950, 2.0, 100), 0.95));
        // The bounds hold for any knob and any width
        assert!(close(coverage_for(950, 0.01, 100), 0.5));
        assert!(close(coverage_for(1000, 1.0, 100), 1.0));
    }
}
