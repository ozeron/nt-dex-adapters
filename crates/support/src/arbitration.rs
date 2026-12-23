//! First valid copy of a globally sequenced stream, independent of transport and venue.
//! Use one race per subscription generation and one cursor per connection. Only offer
//! validated frames, including empty deltas. A duplicate joins the race only if the
//! resulting state agrees exactly. A later snapshot cannot preempt a moving stream.
//! If no lane can continue, request a fresh snapshot after the caller's stall interval.

use std::time::Duration;

use tokio::time::Instant;

#[derive(Debug, Default)]
pub struct Cursor(Option<u64>);

#[derive(Debug, PartialEq, Eq)]
pub enum Decision {
    Publish,
    Duplicate,
    Wait,
    Resubscribe,
    Conflict,
}

pub struct FirstValid<T> {
    stall: Duration,
    head: Option<(u64, T, Instant)>,
}

impl<T: Eq> FirstValid<T> {
    pub fn new(stall: Duration) -> Self {
        Self { stall, head: None }
    }

    pub fn sequence(&self) -> Option<u64> {
        self.head.as_ref().map(|(seq, _, _)| *seq)
    }

    pub fn offer(
        &mut self,
        lane: &mut Cursor,
        sequence: u64,
        snapshot: bool,
        state: T,
        now: Instant,
    ) -> Decision {
        let previous = lane.0.take();
        if let Some((last, accepted, at)) = &self.head {
            if sequence < *last {
                return Decision::Wait;
            }
            if sequence == *last {
                if state != *accepted {
                    return Decision::Conflict;
                }
                lane.0 = Some(sequence);
                return Decision::Duplicate;
            }
            if snapshot || previous != Some(*last) {
                if now.saturating_duration_since(*at) < self.stall {
                    return Decision::Wait;
                }
                if !snapshot {
                    return Decision::Resubscribe;
                }
            }
        } else if !snapshot {
            return Decision::Resubscribe;
        }
        lane.0 = Some(sequence);
        self.head = Some((sequence, state, now));
        Decision::Publish
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_matching_lane_can_continue_the_chain() {
        let now = Instant::now();
        let mut race = FirstValid::new(Duration::from_secs(2));
        let (mut a, mut b, mut c) = (Cursor::default(), Cursor::default(), Cursor::default());
        assert_eq!(race.offer(&mut a, 10, true, "x", now), Decision::Publish);
        assert_eq!(race.offer(&mut b, 10, true, "x", now), Decision::Duplicate);
        assert_eq!(race.offer(&mut c, 10, true, "bad", now), Decision::Conflict);
        assert_eq!(race.offer(&mut c, 11, false, "bad", now), Decision::Wait);
        assert_eq!(race.offer(&mut b, 14, false, "y", now), Decision::Publish);
        assert_eq!(race.offer(&mut a, 14, false, "y", now), Decision::Duplicate);
        assert_eq!(race.offer(&mut a, 17, false, "z", now), Decision::Publish);
        assert_eq!(race.offer(&mut b, 16, false, "y", now), Decision::Wait);
    }

    #[test]
    fn a_stalled_race_needs_a_fresh_snapshot() -> anyhow::Result<()> {
        let now = Instant::now();
        let stall = Duration::from_secs(2);
        let later = now
            .checked_add(stall)
            .ok_or_else(|| anyhow::anyhow!("time overflow"))?;
        let mut race = FirstValid::new(stall);
        let mut lane = Cursor::default();
        assert_eq!(
            race.offer(&mut lane, 1, false, 1, now),
            Decision::Resubscribe
        );
        assert_eq!(race.offer(&mut lane, 1, true, 1, now), Decision::Publish);
        assert_eq!(race.offer(&mut lane, 3, true, 3, now), Decision::Wait);
        assert_eq!(
            race.offer(&mut lane, 4, false, 4, later),
            Decision::Resubscribe
        );
        assert_eq!(race.offer(&mut lane, 0, true, 0, later), Decision::Wait);
        assert_eq!(race.offer(&mut lane, 5, true, 5, later), Decision::Publish);
        Ok(())
    }
}
