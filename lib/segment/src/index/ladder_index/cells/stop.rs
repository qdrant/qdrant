//! When a query stops reading: how much of what it looks for it wants to read, and at what price.

/// Halvings of the interval the level is looked for in.
const LEVEL_STEPS: usize = 12;

/// What a query may read and what it looks for.
#[derive(Debug, Clone, Copy)]
pub struct Budget {
    /// The price of a request, in records read.
    pub request: f64,
    /// The most a query spends, in records read.
    pub cost: f64,
    /// Nearest records wanted.
    pub wanted: f64,
    /// The share of the wanted records to expect in what is read, if the cost allows it.
    pub coverage: f64,
}

/// What a query reads.
#[derive(Debug, Default, PartialEq)]
pub(super) struct Reads {
    /// Records `(first, end)`.
    pub(super) ranges: Vec<(u32, u32)>,
    /// In records, the requests included.
    pub(super) cost: f64,
    /// Wanted records expected in the ranges.
    pub(super) covered: f64,
}

/// The two ends of the search for a level.
pub(super) struct Stop {
    /// What the highest level that covers what is wanted reads, or, if the cost does not allow
    /// that, the lowest one it allows. Empty when every level that reads anything costs too much.
    pub(super) found: Reads,
    /// The cheapest of the choices that cost too much, if any was seen.
    pub(super) too_much: Reads,
}

/// Looks for the level of a query: how many wanted records a record read has to bring to be worth
/// it. `reads_at` tells what a level reads, the more the lower it is; `mean_chance` is the chance
/// of a record to be wanted, on average over all that may be read.
pub(super) fn stop(
    budget: Budget,
    mean_chance: f64,
    mut reads_at: impl FnMut(f64) -> Reads,
) -> Stop {
    let enough = budget.coverage * budget.wanted;
    let mut found = Reads::default();
    let mut too_much = Reads::default();
    // By the logarithm, from a level that reads single records of a chance far below the mean
    let mut low = (mean_chance / 64.0 / (budget.request + 1.0)).log2();
    let mut high = 0f64;
    for _ in 0..LEVEL_STEPS {
        let middle = (low + high) / 2.0;
        let reads = reads_at(middle.exp2());
        if reads.cost > budget.cost {
            low = middle;
            too_much = reads;
        } else if reads.covered >= enough {
            low = middle;
            found = reads;
        } else {
            high = middle;
            // Levels only get lower until one covers what is wanted
            if found.covered < enough {
                found = reads;
            }
        }
    }
    Stop { found, too_much }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Single records whose chances fall as `1 / (n + 1)`, each a request of its own.
    #[test]
    fn stops_at_the_coverage_or_at_the_budget() {
        let chances: Vec<f64> = (0..1000).map(|n| 1.0 / f64::from(n + 1)).collect();
        let wanted: f64 = chances.iter().sum();
        let request = 9.0;
        let run = |cost: f64, coverage: f64| {
            let budget = Budget {
                request,
                cost,
                wanted,
                coverage,
            };
            stop(budget, wanted / 1000.0, |level| {
                let taken = chances.iter().filter(|&&p| p > level * (request + 1.0));
                Reads {
                    ranges: vec![(0, taken.clone().count() as u32)],
                    cost: taken.clone().count() as f64 * (request + 1.0),
                    covered: taken.sum(),
                }
            })
            .found
        };
        for coverage in [0.3, 0.7, 0.9] {
            let reads = run(1e9, coverage);
            assert!(reads.covered >= coverage * wanted);
            assert!(reads.covered < coverage * wanted * 1.1, "{coverage}");
        }
        let reads = run(500.0, 0.9);
        assert!(reads.cost <= 500.0 && reads.cost > 450.0, "{}", reads.cost);
        assert!(reads.covered < 0.9 * wanted);
        assert!(run(9.0, 0.9).ranges.is_empty() || run(9.0, 0.9).cost <= 9.0);
    }
}
