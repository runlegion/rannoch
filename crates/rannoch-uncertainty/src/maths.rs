//! How often something is right, from a few answers.

use serde::Serialize;
use statrs::distribution::{Beta as Distribution, ContinuousCDF};

/// A range: from `low` to `high`.
#[derive(Debug, Clone, Copy, PartialEq, Serialize)]
pub struct Range {
    /// Its low end.
    pub low: f64,
    /// Its high end.
    pub high: f64,
}

/// A start that says nothing either way.
pub const FLAT: (f64, f64) = (1.0, 1.0);

/// How often something is right: what was believed at the start, and the answers since.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Beta {
    right: f64,
    wrong: f64,
}

impl Beta {
    /// From `start`, and `right` of `answers` that were right.
    #[must_use]
    pub fn new(start: (f64, f64), right: f64, answers: f64) -> Self {
        Self {
            right: start.0 + right,
            wrong: start.1 + answers - right,
        }
    }

    /// How often, on average.
    #[must_use]
    pub fn mean(&self) -> f64 {
        self.right / (self.right + self.wrong)
    }

    /// The range that holds how often with chance `level`, as much left out above it as below.
    /// All of 0 to 1 when the start and the answers make no distribution.
    #[must_use]
    pub fn range(&self, level: f64) -> Range {
        let out = (1.0 - level) / 2.0;
        Distribution::new(self.right, self.wrong).map_or(
            Range {
                low: 0.0,
                high: 1.0,
            },
            |d| Range {
                low: d.inverse_cdf(out),
                high: d.inverse_cdf(1.0 - out),
            },
        )
    }
}
