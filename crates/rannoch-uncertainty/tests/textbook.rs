//! A unit of FR-RANNOCH-161, for the part of it guess uses: Beta's ranges against those of
//! `scipy.stats.beta`, in `ref.json`: right answers, answers, where in the distribution, and the
//! value there.

use rannoch_uncertainty::{Beta, FLAT};
use serde_json::Value;

#[test]
fn betas_ranges_are_scipys() {
    let reference: Value = serde_json::from_str(include_str!("ref.json")).unwrap();
    let cases: Vec<[f64; 4]> = serde_json::from_value(reference["beta"].clone()).unwrap();
    assert_eq!(cases.len(), 112);
    for [right, answers, at, scipy] in cases {
        let range = Beta::new(FLAT, right, answers).range(0.95);
        let ours = if at < 0.5 { range.low } else { range.high };
        assert!(
            (ours - scipy).abs() < 1e-4,
            "{right} of {answers} at {at}: {ours}, SciPy {scipy}"
        );
    }
}
