//! Per-run loss counters shared by clones of a venue configuration. A resync alone
//! is diagnostic. Rejected data, unfilled holes and dropped events invalidate a recording.
//! The return value permits a warning on the first and power-of-two occurrences.

use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};

#[derive(Debug, Default)]
struct Counters {
    rejected: AtomicU64,
    gaps: AtomicU64,
    dropped: AtomicU64,
    resets: AtomicU64,
}

#[derive(Clone, Debug, Default)]
pub struct Quarantined(Arc<Counters>);

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Totals {
    pub rejected: u64,
    pub gaps: u64,
    pub dropped: u64,
    pub resets: u64,
}

fn sample(counter: &AtomicU64) -> bool {
    counter
        .fetch_add(1, Ordering::Relaxed)
        .wrapping_add(1)
        .is_power_of_two()
}

impl Quarantined {
    #[must_use]
    pub fn totals(&self) -> Totals {
        Totals {
            rejected: self.0.rejected.load(Ordering::Relaxed),
            gaps: self.0.gaps.load(Ordering::Relaxed),
            dropped: self.0.dropped.load(Ordering::Relaxed),
            resets: self.0.resets.load(Ordering::Relaxed),
        }
    }

    #[must_use]
    pub fn count(&self) -> u64 {
        let totals = self.totals();
        totals
            .rejected
            .saturating_add(totals.gaps)
            .saturating_add(totals.dropped)
    }

    pub fn add(&self) -> bool {
        sample(&self.0.rejected)
    }
    pub fn gap(&self) -> bool {
        sample(&self.0.gaps)
    }
    pub fn dropped(&self) -> bool {
        sample(&self.0.dropped)
    }
    pub fn reset(&self) -> bool {
        sample(&self.0.resets)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn count_every_loss_but_sample_diagnostics() {
        let run = Quarantined::default();
        let other = run.clone();
        let logged = (1..=1000).filter(|_| other.add()).collect::<Vec<_>>();
        assert_eq!(logged, [1, 2, 4, 8, 16, 32, 64, 128, 256, 512]);
        assert_eq!(run.count(), 1000);
        assert!(other.gap());
        assert!(other.dropped());
        assert!(other.reset());
        assert_eq!(
            run.totals(),
            Totals {
                rejected: 1000,
                gaps: 1,
                dropped: 1,
                resets: 1
            }
        );
        assert_eq!(run.count(), 1002);
        assert_eq!(Quarantined::default().count(), 0);
    }
}
