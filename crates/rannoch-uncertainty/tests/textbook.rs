//! A unit of FR-RANNOCH-161: each method against its textbook version's answers, in `ref.json`:
//! `scipy.stats.beta` and `scipy.stats.bootstrap`, scikit-learn's `IsotonicRegression` and
//! `QuantileRegressor`, and MAPIE's split conformal.

use rannoch_uncertainty::{
    Beta, Better, Claim, Drift, FLAT, Meaning, brier, promise, quantile_line, steady, tie,
};
use serde::Deserialize;

#[derive(Deserialize)]
struct Reference {
    /// Right answers, answers, where in the distribution, and the value there.
    beta: Vec<[f64; 4]>,
    brier: Vec<Calibration>,
    boot: Vec<Bootstrap>,
    quant: Vec<Quantile>,
    conf: Vec<Conformal>,
    /// The first's right and wrong, the second's, and the chance that the first is ahead.
    tie: Vec<[f64; 5]>,
}

#[derive(Deserialize)]
struct Calibration {
    v: Vec<(f64, f64)>,
    score: f64,
    off: f64,
    sorts: f64,
    unavoidable: f64,
    at: Vec<f64>,
    means: Vec<f64>,
}

#[derive(Deserialize)]
struct Bootstrap {
    x: Vec<f64>,
    low: f64,
    high: f64,
}

#[derive(Deserialize)]
struct Quantile {
    x: Vec<Vec<f64>>,
    y: Vec<f64>,
    q: f64,
    loss: f64,
}

#[derive(Deserialize)]
struct Conformal {
    m: Vec<f64>,
    level: f64,
    half: f64,
}

fn reference() -> serde_json::Result<Reference> {
    serde_json::from_str(include_str!("ref.json"))
}

/// Asserts that `ours` is within `most` of `theirs`.
fn near(ours: f64, theirs: f64, most: f64) {
    assert!((ours - theirs).abs() < most, "{ours}, not {theirs}");
}

/// Numbers from 0 to 1, from a fixed start.
fn uniform(mut seed: u64) -> impl FnMut() -> f64 {
    move || {
        seed = seed
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        let mut z = seed;
        z = (z ^ (z >> 33)).wrapping_mul(0xFF51_AFD7_ED55_8CCD);
        z ^= z >> 33;
        f64::from(u32::try_from(z >> 32).unwrap_or(0)) / 4_294_967_296.0
    }
}

#[test]
fn betas_ranges_are_scipys() {
    let cases = reference().unwrap().beta;
    assert_eq!(cases.len(), 112);
    for [right, answers, at, theirs] in cases {
        let range = Beta::new(FLAT, right, answers).range(0.95);
        near(if at < 0.5 { range.low } else { range.high }, theirs, 1e-4);
    }
}

#[test]
fn what_a_claim_has_meant_is_scikit_learns() {
    for case in reference().unwrap().brier {
        let judged = |(sure, outcome): (f64, f64)| Claim {
            sure,
            came_true: outcome > 0.5,
        };
        let claims: Vec<Claim> = case.v.into_iter().map(judged).collect();
        let ours = brier(&claims).unwrap();
        near(ours.score, case.score, 1e-6);
        near(ours.off, case.off, 1e-6);
        near(ours.sorts, case.sorts, 1e-6);
        near(ours.unavoidable, case.unavoidable, 1e-6);
        let meaning = Meaning::learn(&claims).unwrap();
        for (at, theirs) in case.at.into_iter().zip(case.means) {
            near(meaning.of(at), theirs, 1e-6);
        }
    }
    let always: Vec<Claim> = (0..100)
        .map(|n| Claim {
            sure: 0.9,
            came_true: n >= 5,
        })
        .collect();
    near(Meaning::learn(&always).unwrap().of(0.9), 0.95, 1e-9);
}

#[test]
fn the_test_for_change_is_quiet_until_claims_are_not_true() {
    let mut next = uniform(9);
    let mut spoke = |answers: usize, too_high: f64| {
        let mut drift = Drift::default();
        (0..answers).any(|_| {
            let truly = 0.2 + 0.6 * next();
            drift.answer(&Claim {
                sure: (truly + too_high).min(1.0),
                came_true: next() < truly,
            });
            drift.moved()
        })
    };
    let quiet = (0..2000).filter(|_| spoke(500, 0.0)).count();
    assert!(quiet < 100, "spoke of true claims {quiet} times of 2,000");
    let caught = (0..2000).filter(|_| spoke(200, 0.15)).count();
    assert!(caught >= 1600, "caught {caught} of 2,000");
}

#[test]
#[allow(clippy::cast_precision_loss, reason = "a few hundred cases")]
fn the_bootstrap_is_scipys_and_takes_subjects_whole() {
    let mean = |x: &[f64]| x.iter().sum::<f64>() / x.len() as f64;
    let named = |x: &[f64]| -> Vec<(String, f64)> {
        let each = x.iter().enumerate();
        each.map(|(n, value)| (n.to_string(), *value)).collect()
    };
    let cases = reference().unwrap().boot;
    for case in &cases {
        let ours = steady(&named(&case.x), mean, 0.95, 20_000).unwrap();
        near(ours.low, case.low, 0.02);
        near(ours.high, case.high, 0.02);
    }
    let once = named(&cases[0].x);
    let five_times: Vec<_> = once.iter().flat_map(|c| vec![c.clone(); 5]).collect();
    let each = five_times.iter().enumerate();
    let as_if_apart: Vec<_> = each.map(|(n, (_, x))| (n.to_string(), *x)).collect();
    let wide = |cases: &[(String, f64)]| {
        let range = steady(cases, mean, 0.95, 4000).unwrap();
        range.high - range.low
    };
    assert!(wide(&five_times) > 1.5 * wide(&as_if_apart));
    // All alike, at a value whose mean rounds and at one whose does not.
    assert_eq!(steady(&named(&[1.0; 5]), mean, 0.95, 1000), None);
    assert_eq!(steady(&named(&[0.1; 3]), mean, 0.95, 1000), None);
}

#[test]
#[allow(clippy::cast_precision_loss, reason = "a few hundred cases")]
fn quantile_lines_fit_as_well_as_scikit_learns() {
    for Quantile { x, y, q, loss } in reference().unwrap().quant {
        let line = quantile_line(&x, &y, q).unwrap();
        let each = x.iter().zip(&y).map(|(row, amount)| {
            let slopes = line[1..].iter().zip(row);
            let over = amount - line[0] - slopes.map(|(a, b)| a * b).sum::<f64>();
            if over >= 0.0 {
                q * over
            } else {
                (q - 1.0) * over
            }
        });
        near(each.sum::<f64>() / y.len() as f64, loss, 1e-6);
    }
    // Amounts as small as a price for one token have the same line, as small.
    let rows = vec![Vec::new(); 100];
    let line = |size: f64| {
        let amounts: Vec<f64> = (0..100).map(|n| (100.0 + f64::from(n)) * size).collect();
        quantile_line(&rows, &amounts, 0.25).unwrap()[0] / size
    };
    near(line(1e-9), line(1.0), 1e-6);
}

#[test]
fn a_promise_is_mapies_and_is_refused_when_there_is_too_little() {
    for case in reference().unwrap().conf {
        near(promise(&case.m, case.level).unwrap(), case.half, 1e-9);
    }
    assert_eq!(promise(&[1.0; 8], 0.9), Err(9));
    assert_eq!(promise(&[1.0; 9], 0.9), Ok(1.0));
    assert_eq!(promise(&vec![1.0; 9998], 0.9999), Err(9999));
    assert_eq!(promise(&vec![1.0; 9999], 0.9999), Ok(1.0));
}

#[test]
fn a_tie_is_broken_by_the_chance_that_one_is_ahead() {
    for [right, wrong, other_right, other_wrong, theirs] in reference().unwrap().tie {
        let first = Beta::new((right, wrong), 0.0, 0.0);
        let second = Beta::new((other_right, other_wrong), 0.0, 0.0);
        let ours = match tie(&first, &second, 0.95) {
            Better::First(chance) | Better::CannotTell(chance) => chance,
            Better::Second(chance) => 1.0 - chance,
        };
        near(ours, theirs, 1e-4);
    }
    // A long and nearly perfect record is narrower than any step.
    let record = |right: f64, answers: f64| Beta::new(FLAT, right, answers);
    let ahead = tie(&record(60_000.0, 60_000.0), &record(30.0, 50.0), 0.95);
    assert!(
        matches!(ahead, Better::First(sure) if sure > 0.999 && sure <= 1.0 + 1e-9),
        "{ahead:?}"
    );
    let level = tie(
        &record(20_000.0, 20_000.0),
        &record(20_000.0, 20_000.0),
        0.95,
    );
    assert!(
        matches!(level, Better::CannotTell(chance) if (chance - 0.5).abs() < 1e-6),
        "{level:?}"
    );
}
