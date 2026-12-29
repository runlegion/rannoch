//! What an app's predictions are worth: six methods, each for its own question, over plain
//! numbers. Each is held to its textbook version's answers by `tests/textbook.rs`.
//!
//! - How often is it right? [`Beta`].
//! - What has a claim meant, and does it still? [`Meaning`], [`brier`] and [`Drift`].
//! - Would a number hold up with slightly different cases? [`steady`].
//! - What is the usual range of an amount? [`quantile_line`].
//! - What range can be promised? [`promise`].
//! - Two disagree: which has been right more often? [`tie`].
#![allow(
    clippy::cast_precision_loss,
    reason = "a count of answers is far under what an f64 holds exactly"
)]

use std::collections::BTreeMap;

use microlp::{ComparisonOp, OptimizationDirection, Problem, SolveOutcome};
use serde::Serialize;
use statrs::distribution::{Beta as Distribution, ContinuousCDF, Normal};

use crate::judged::Claim;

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

/// What claims have turned out to mean: for each claim, how often such claims came true, never
/// falling as the claim rises. Equal claims are taken together first, and each group of them is
/// level, as scikit-learn's isotonic regression has it.
#[derive(Debug, Clone, PartialEq)]
pub struct Meaning(Vec<(f64, f64)>);

impl Meaning {
    /// From claims that were judged; none when there are none.
    #[must_use]
    pub fn learn(claims: &[Claim]) -> Option<Self> {
        let mut equal: Vec<(f64, f64, f64)> = Vec::new();
        let mut sorted = claims.to_vec();
        sorted.sort_by(|a, b| a.sure.total_cmp(&b.sure));
        for claim in sorted {
            let came_true = f64::from(u8::from(claim.came_true));
            match equal.last_mut() {
                Some((sure, right, all)) if sure.total_cmp(&claim.sure).is_eq() => {
                    *right += came_true;
                    *all += 1.0;
                }
                _ => equal.push((claim.sure, came_true, 1.0)),
            }
        }
        // Groups of neighbouring claims, joined while a lower one came true as often as the next.
        let mut groups: Vec<(f64, f64, Vec<f64>)> = Vec::new();
        for (sure, mut right, mut all) in equal {
            let mut sures = vec![sure];
            while let Some(last) = groups.pop_if(|last| last.0 / last.1 >= right / all) {
                right += last.0;
                all += last.1;
                sures.splice(0..0, last.2);
            }
            groups.push((right, all, sures));
        }
        let level = |(right, all, sures): (f64, f64, Vec<f64>)| {
            sures.into_iter().map(move |sure| (sure, right / all))
        };
        let meant: Vec<_> = groups.into_iter().flat_map(level).collect();
        (!meant.is_empty()).then_some(Self(meant))
    }

    /// What a claim of `sure` has meant. Between two claims that were made it is in proportion,
    /// and beyond them it is that of the nearest.
    #[must_use]
    pub fn of(&self, sure: f64) -> f64 {
        let next = self.0.partition_point(|(claim, _)| *claim < sure);
        let last = self.0.len() - 1;
        if next == 0 || next > last {
            return self.0[next.min(last)].1;
        }
        let ((low, meant), (high, then)) = (self.0[next - 1], self.0[next]);
        meant + (then - meant) * (sure - low) / (high - low)
    }
}

/// Brier's score in its three parts: `score = off - sorts + unavoidable`. It is compared only with
/// the same kind's own past, and never between kinds.
#[derive(Debug, Clone, Copy, PartialEq, Serialize)]
pub struct Brier {
    /// How far the claims were from what happened, squared, on average. 0 is best.
    pub score: f64,
    /// How much of it is claims that do not mean what they say: being too sure, or not enough.
    pub off: f64,
    /// How much is taken off it by telling what comes true from what does not.
    pub sorts: f64,
    /// How much nobody could have known.
    pub unavoidable: f64,
}

/// Brier's score of claims that were judged; none when there are none.
#[must_use]
pub fn brier(claims: &[Claim]) -> Option<Brier> {
    let meaning = Meaning::learn(claims)?;
    let all = claims.len() as f64;
    let came_true = |claim: &Claim| f64::from(u8::from(claim.came_true));
    let share = claims.iter().map(came_true).sum::<f64>() / all;
    let squared = |said: &dyn Fn(&Claim) -> f64| {
        let each = claims.iter().map(|c| (said(c) - came_true(c)).powi(2));
        each.sum::<f64>() / all
    };
    let score = squared(&|c| c.sure);
    let meant = squared(&|c| meaning.of(c.sure));
    let unavoidable = squared(&|_| share);
    Some(Brier {
        score,
        off: score - meant,
        sorts: unavoidable - meant,
        unavoidable,
    })
}

/// Whether claims mean what they say, looked at after every answer if the app likes. It speaks of
/// a claim that was never true as well as of one that stopped being.
///
/// It bets a little against the claims each time, in six ways. While they are true, the winnings
/// have at most one chance in twenty of ever passing twenty times the stake (Ville).
#[derive(Debug, Clone, PartialEq)]
pub struct Drift {
    /// Each bet, and what is left of its stake or won with it.
    bets: [(f64, f64); 6],
    /// The most that was ever held in all.
    most: f64,
}

impl Default for Drift {
    fn default() -> Self {
        Self {
            bets: [-0.8, -0.4, -0.2, 0.2, 0.4, 0.8].map(|bet| (bet, 1.0 / 6.0)),
            most: 1.0,
        }
    }
}

impl Drift {
    /// One more claim that was judged.
    pub fn answer(&mut self, claim: &Claim) {
        let missed = f64::from(u8::from(claim.came_true)) - claim.sure;
        for (bet, held) in &mut self.bets {
            *held *= 1.0 + *bet * missed;
        }
        let held = self.bets.iter().map(|(_, held)| held).sum();
        self.most = self.most.max(held);
    }

    /// Whether the claims do not mean what they say. Once it says so, it goes on saying so.
    #[must_use]
    pub fn moved(&self) -> bool {
        self.most >= 20.0
    }
}

/// Numbers from a fixed start, so that the same question gets the same answer.
struct Draw(u64);

impl Draw {
    /// One of `0..n`.
    fn below(&mut self, n: usize) -> usize {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^= z >> 31;
        let below = (u128::from(z) * n as u128) >> 64;
        usize::try_from(below).unwrap_or(0)
    }
}

/// The value a share `at` of the way through `sorted`, in proportion between two.
#[allow(
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    reason = "a place in a list, and `at` is from 0 to 1"
)]
fn through(sorted: &[f64], at: f64) -> f64 {
    let place = at.clamp(0.0, 1.0) * (sorted.len() - 1) as f64;
    let low = place.floor() as usize;
    let high = (low + 1).min(sorted.len() - 1);
    sorted[low] + (sorted[high] - sorted[low]) * (place - place.floor())
}

/// The range that `stat` would fall in, with chance `level`, over cases like these: the bootstrap,
/// bias-corrected and accelerated, drawn `times` times. Each case has the name of its subject, and
/// subjects are taken whole, so a case told five times over is not five. None when the cases
/// cannot say, as when all are alike.
///
/// It is not for a few yes or no answers: [`Beta`] is.
pub fn steady<T: Clone>(
    cases: &[(String, T)],
    stat: impl Fn(&[T]) -> f64,
    level: f64,
    times: usize,
) -> Option<Range> {
    let mut subjects = BTreeMap::<&str, Vec<T>>::new();
    for (subject, case) in cases {
        subjects.entry(subject).or_default().push(case.clone());
    }
    let subjects: Vec<Vec<T>> = subjects.into_values().collect();
    if subjects.len() < 2 || times == 0 {
        return None;
    }
    let as_it_is = stat(&subjects.concat());
    let mut draw = Draw(20_261_228);
    let mut drawn: Vec<f64> = (0..times)
        .map(|_| {
            let some = (0..subjects.len()).flat_map(|_| &subjects[draw.below(subjects.len())]);
            stat(&some.cloned().collect::<Vec<T>>())
        })
        .collect();
    drawn.sort_by(f64::total_cmp);
    if drawn[0].total_cmp(&drawn[times - 1]).is_eq() {
        return None;
    }

    let normal = Normal::new(0.0, 1.0).ok()?;
    let under =
        drawn.partition_point(|x| *x < as_it_is) + drawn.partition_point(|x| *x <= as_it_is);
    let bias = normal.inverse_cdf(under as f64 / (2 * times) as f64);
    let without: Vec<f64> = (0..subjects.len())
        .map(|n| {
            let rest = subjects.iter().enumerate().filter(|(m, _)| *m != n);
            stat(&rest.flat_map(|(_, s)| s.clone()).collect::<Vec<T>>())
        })
        .collect();
    let mean = without.iter().sum::<f64>() / without.len() as f64;
    let cubes: f64 = without.iter().map(|x| (mean - x).powi(3)).sum();
    let squares: f64 = without.iter().map(|x| (mean - x).powi(2)).sum();
    if squares <= 0.0 {
        return None;
    }
    let skew = cubes / (6.0 * squares.powf(1.5));
    let end = |at: f64| {
        let z = bias + normal.inverse_cdf(at);
        let at = normal.cdf(bias + z / (1.0 - skew * z));
        at.is_finite().then(|| through(&drawn, at))
    };
    let out = (1.0 - level) / 2.0;
    let (low, high) = (end(out)?, end(1.0 - out)?);
    (low.is_finite() && high.is_finite()).then_some(Range { low, high })
}

/// The line below which a share `q` of the amounts `y` fall, by linear programming: its value at
/// zero, then a slope for each column of `x`. With no columns it is the amount itself. None when
/// there are no amounts, or a row of `x` for each is not given.
#[must_use]
pub fn quantile_line(x: &[Vec<f64>], y: &[f64], q: f64) -> Option<Vec<f64>> {
    let columns = x.first()?.len();
    if x.len() != y.len() || x.iter().any(|row| row.len() != columns) {
        return None;
    }
    // The solver takes what is very small for nothing, so it is given amounts of at most 1.
    let largest = y
        .iter()
        .fold(0.0_f64, |most, amount| most.max(amount.abs()));
    let size = if largest > 0.0 { largest } else { 1.0 };
    let mut problem = Problem::new(OptimizationDirection::Minimize);
    let any = (f64::NEG_INFINITY, f64::INFINITY);
    let line: Vec<_> = (0..=columns).map(|_| problem.add_var(0.0, any)).collect();
    for (row, amount) in x.iter().zip(y) {
        let over = problem.add_var(q, (0.0, f64::INFINITY));
        let under = problem.add_var(1.0 - q, (0.0, f64::INFINITY));
        let mut terms = vec![(line[0], 1.0), (over, 1.0), (under, -1.0)];
        terms.extend(line[1..].iter().copied().zip(row.iter().copied()));
        problem.add_constraint(&terms, ComparisonOp::Eq, *amount / size);
    }
    match problem.solve() {
        Ok(SolveOutcome::Solution(found)) => Some(line.iter().map(|v| found[*v] * size).collect()),
        _ => None,
    }
}

/// How far either side of a prediction to go to hold what happens with chance `level`, from how
/// far off earlier predictions were: split conformal. It fails without warning when what comes is
/// unlike what came before.
///
/// # Errors
///
/// How many answers it needs before it can promise that, when there are too few.
#[allow(
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    reason = "a place in a list, and a count of answers"
)]
pub fn promise(misses: &[f64], level: f64) -> Result<f64, usize> {
    // A little is taken off, so that 9 of 10 at 0.9 is the ninth and not the tenth.
    let place = |answers: usize| ((answers + 1) as f64 * level - 1e-9).ceil() as usize;
    if place(misses.len()) > misses.len() || misses.is_empty() {
        let mut needs = (level / (1.0 - level)).ceil() as usize;
        while needs > 1 && place(needs - 1) < needs {
            needs -= 1;
        }
        return Err(needs);
    }
    let mut far: Vec<f64> = misses.iter().map(|miss| miss.abs()).collect();
    far.sort_by(f64::total_cmp);
    Ok(far[place(misses.len()).max(1) - 1])
}

/// Which of two has been right more often, and how sure that is.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Better {
    /// The first, with this chance.
    First(f64),
    /// The second, with this chance.
    Second(f64),
    /// Nobody can tell. The chance that it is the first.
    CannotTell(f64),
}

/// Which of two that disagree has been right more often, when that is at least as sure as `sure`.
/// It only breaks ties: it is not a score of either.
#[must_use]
pub fn tie(first: &Beta, second: &Beta, sure: f64) -> Better {
    let of = |beta: &Beta| Distribution::new(beta.right, beta.wrong);
    let (Ok(first), Ok(second)) = (of(first), of(second)) else {
        return Better::CannotTell(0.5);
    };
    // The chance that the first is right more often than the second, summed over how often. Each
    // step has the whole of the first's chance that lies in it, however narrow that is.
    let steps = 4000;
    let each = (0..steps).map(|n| {
        let (from, to) = (f64::from(n) / 4000.0, f64::from(n + 1) / 4000.0);
        let lies_here = first.cdf(to) - first.cdf(from);
        lies_here * f64::midpoint(second.cdf(from), second.cdf(to))
    });
    let chance = each.sum::<f64>();
    if chance >= sure {
        Better::First(chance)
    } else if chance <= 1.0 - sure {
        Better::Second(1.0 - chance)
    } else {
        Better::CannotTell(chance)
    }
}
