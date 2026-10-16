//! Summaries of repeated measurements: median, min, max and spread per arm,
//! candidate/baseline ratios and the A/A band.

/// n, median, min and max of a non-empty sample.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Summary {
    pub n: usize,
    pub median: f64,
    pub min: f64,
    pub max: f64,
}

impl Summary {
    /// `None` for an empty sample. The median of an even sample is the mean of
    /// the two middle values. NaN values are refused (assert): a figure that
    /// failed to parse never reaches a summary.
    pub fn of(values: &[f64]) -> Option<Summary> {
        assert!(values.iter().all(|v| !v.is_nan()), "Summary::of: NaN in {values:?}");
        if values.is_empty() {
            return None;
        }
        let mut sorted = values.to_vec();
        sorted.sort_by(f64::total_cmp);
        let n = sorted.len();
        let median = if n % 2 == 1 { sorted[n / 2] } else { (sorted[n / 2 - 1] + sorted[n / 2]) / 2.0 };
        Some(Summary { n, median, min: sorted[0], max: sorted[n - 1] })
    }

    /// (max - min) / median; `None` when the median is 0.
    pub fn spread(&self) -> Option<f64> {
        (self.median != 0.0).then(|| (self.max - self.min) / self.median)
    }
}

/// candidate / baseline; `None` when the baseline is 0.
pub fn ratio(candidate: f64, baseline: f64) -> Option<f64> {
    (baseline != 0.0).then(|| candidate / baseline)
}

/// The A/A band of one lane and metric: max(|ratio - 1|, the larger
/// within-arm spread). `None` when a ratio or a spread is undefined.
pub fn aa_band(a: &Summary, a_prime: &Summary) -> Option<f64> {
    let deviation = (ratio(a_prime.median, a.median)? - 1.0).abs();
    Some(deviation.max(a.spread()?).max(a_prime.spread()?))
}

/// Whether a candidate/baseline ratio lies outside a band (|ratio - 1| > band).
pub fn outside_band(ratio: f64, band: f64) -> bool {
    (ratio - 1.0).abs() > band
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn odd_and_even_medians() {
        assert_eq!(Summary::of(&[3.0, 1.0, 2.0]).unwrap().median, 2.0);
        let even = Summary::of(&[4.0, 1.0, 3.0, 2.0]).unwrap();
        assert_eq!((even.n, even.median, even.min, even.max), (4, 2.5, 1.0, 4.0));
        assert_eq!(Summary::of(&[7.0]).unwrap().median, 7.0);
        assert!(Summary::of(&[]).is_none());
    }

    #[test]
    fn spread_and_ratio() {
        let s = Summary::of(&[90.0, 100.0, 110.0]).unwrap();
        assert!((s.spread().unwrap() - 0.2).abs() < 1e-12);
        assert!(Summary::of(&[0.0, 0.0]).unwrap().spread().is_none());
        assert_eq!(ratio(110.0, 100.0), Some(1.1));
        assert_eq!(ratio(1.0, 0.0), None);
    }

    #[test]
    fn band_is_the_larger_of_deviation_and_spread() {
        let a = Summary::of(&[100.0, 101.0, 102.0]).unwrap(); // spread 0.0198
        let a2 = Summary::of(&[105.0, 105.0, 105.0]).unwrap(); // deviation 0.0396
        let band = aa_band(&a, &a2).unwrap();
        assert!((band - (105.0 / 101.0 - 1.0)).abs() < 1e-12);
        let wide = Summary::of(&[90.0, 101.0, 110.0]).unwrap();
        assert!((aa_band(&wide, &a2).unwrap() - 20.0 / 101.0).abs() < 1e-12);
        assert!(outside_band(1.05, 0.04) && !outside_band(0.97, 0.04));
    }

    #[test]
    #[should_panic(expected = "NaN")]
    fn nan_is_refused() {
        Summary::of(&[1.0, f64::NAN]);
    }
}
