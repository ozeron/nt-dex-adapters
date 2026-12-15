//! Per-market depth transitions on one WebSocket connection.
//! Acknowledgements are matched to the single outstanding operation per market.

use std::collections::{BTreeMap, btree_map::Entry};

use anyhow::Context;
use nautilus_core::UnixNanos;
use nautilus_model::{data::Data, identifiers::InstrumentId};
use serde::Deserialize;
use serde_json::value::RawValue;
use tokio::time::Instant;

use super::{Demand, DepthRequest, Stream};
use crate::parse::{Channel, Frame, FrameKind, WireBook};

#[derive(Clone, Copy)]
enum Phase {
    Subscribing(Instant),
    Subscribed(Freshness),
    Unsubscribing(Instant),
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum Freshness {
    AwaitingSnapshot,
    Fresh,
    Stale,
}

struct Subscription {
    request: DepthRequest,
    phase: Phase,
}

#[derive(Default)]
pub(super) struct DepthSubscriptions(BTreeMap<InstrumentId, Subscription>);

#[derive(Default)]
pub(super) struct DepthChanges {
    pub subscribe: Vec<(InstrumentId, u16)>,
    pub unsubscribe: Vec<(InstrumentId, u16)>,
}

#[derive(Deserialize)]
struct Ack<'a> {
    #[serde(borrow)]
    markets: Vec<&'a str>,
    limit: Option<u16>,
}

#[derive(Deserialize)]
struct Market<'a> {
    market: &'a str,
}

impl DepthSubscriptions {
    pub(super) fn reconcile(&mut self, demand: &Demand, deadline: Instant) -> DepthChanges {
        let mut changes = DepthChanges::default();
        for (&id, subscription) in &mut self.0 {
            if matches!(subscription.phase, Phase::Subscribed(_))
                && demand.get(&(Channel::Depth, id)) != Some(&Some(subscription.request))
            {
                subscription.phase = Phase::Unsubscribing(deadline);
                changes.unsubscribe.push((id, subscription.request.limit));
            }
        }
        for (&(channel, id), &request) in demand {
            if channel == Channel::Depth
                && let Some(request) = request
                && let Entry::Vacant(entry) = self.0.entry(id)
            {
                entry.insert(Subscription {
                    request,
                    phase: Phase::Subscribing(deadline),
                });
                changes.subscribe.push((id, request.limit));
            }
        }
        changes
    }

    pub(super) fn deadline(&self) -> Option<Instant> {
        self.0
            .values()
            .filter_map(|state| match state.phase {
                Phase::Subscribing(deadline) | Phase::Unsubscribing(deadline) => Some(deadline),
                Phase::Subscribed(_) => None,
            })
            .min()
    }

    fn active(&mut self, id: InstrumentId, demand: &Demand) -> Option<(u16, &mut Freshness)> {
        let subscription = self.0.get_mut(&id)?;
        let Phase::Subscribed(freshness) = &mut subscription.phase else {
            return None;
        };
        (demand.get(&(Channel::Depth, id)) == Some(&Some(subscription.request)))
            .then_some((subscription.request.limit, freshness))
    }

    fn reject_unidentified(&mut self, demand: &Demand, error: &dyn std::fmt::Display) {
        for (&id, subscription) in &mut self.0 {
            if let Phase::Subscribed(freshness) = &mut subscription.phase
                && demand.get(&(Channel::Depth, id)) == Some(&Some(subscription.request))
            {
                reject(id, freshness, error);
            }
        }
    }
}

fn reject(id: InstrumentId, freshness: &mut Freshness, error: &dyn std::fmt::Display) {
    if *freshness != Freshness::Stale {
        log::warn!("Ondo depth stale for {id}: {error}");
        *freshness = Freshness::Stale;
    }
}

impl Stream {
    pub(super) fn apply_depth_ack(
        &self,
        frame: &Frame<'_>,
        depth: &mut DepthSubscriptions,
    ) -> anyhow::Result<()> {
        let data = frame
            .data
            .context("Ondo depth acknowledgement has no data")?;
        let ack: Ack<'_> = serde_json::from_str(data.get())?;
        anyhow::ensure!(
            !ack.markets.is_empty(),
            "Ondo depth acknowledgement has no markets"
        );
        for market in ack.markets {
            let spec = self
                .instruments
                .get(market)
                .context("unknown Ondo depth ACK market")?;
            let state = depth.0.get_mut(&spec.id).with_context(|| {
                format!("unexpected Ondo depth acknowledgement for {}", spec.id)
            })?;
            anyhow::ensure!(
                ack.limit.unwrap_or(0) == state.request.limit,
                "Ondo depth acknowledgement has unexpected limit for {}: {:?}",
                spec.id,
                ack.limit,
            );
            match (&frame.kind, state.phase) {
                (FrameKind::Subscribed, Phase::Subscribing(_)) => {
                    state.phase = Phase::Subscribed(Freshness::AwaitingSnapshot);
                }
                (FrameKind::Unsubscribed, Phase::Unsubscribing(_)) => {
                    depth.0.remove(&spec.id);
                }
                _ => anyhow::bail!("unexpected Ondo depth acknowledgement for {}", spec.id),
            }
        }
        Ok(())
    }

    pub(super) fn update_depth(
        &self,
        data: Option<&RawValue>,
        received: UnixNanos,
        demand: &Demand,
        depth: &mut DepthSubscriptions,
    ) -> anyhow::Result<()> {
        let books: Vec<&RawValue> = match data
            .context("missing Ondo depth data")
            .and_then(|raw| serde_json::from_str(raw.get()).map_err(anyhow::Error::from))
        {
            Ok(books) => books,
            Err(error) => {
                self.config.quarantined.add();
                depth.reject_unidentified(demand, &error);
                return Ok(());
            }
        };
        let mut remaining = self.config.depth_rows_per_message;
        for raw in books {
            let book: WireBook<'_> = match serde_json::from_str(raw.get()) {
                Ok(book) => book,
                Err(error) => {
                    self.config.quarantined.add();
                    if let Ok(header) = serde_json::from_str::<Market<'_>>(raw.get()) {
                        if let Some(spec) = self.instruments.get(header.market)
                            && let Some((_, freshness)) = depth.active(spec.id, demand)
                        {
                            reject(spec.id, freshness, &error);
                        }
                    } else {
                        depth.reject_unidentified(demand, &error);
                    }
                    continue;
                }
            };
            let Some(&spec) = self.instruments.get(book.market) else {
                continue;
            };
            let Some((limit, freshness)) = depth.active(spec.id, demand) else {
                continue;
            };
            let Some(left) = remaining.checked_sub(book.snapshot_rows()) else {
                self.config.quarantined.add();
                reject(spec.id, freshness, &"depth message exceeded the row budget");
                continue;
            };
            remaining = left;
            match book.snapshot(spec, received, limit) {
                Ok(snapshot) => {
                    self.publish(Data::BookDeltas(snapshot.into()))?;
                    if *freshness == Freshness::Stale {
                        log::info!("Ondo depth recovered for {}", spec.id);
                    }
                    *freshness = Freshness::Fresh;
                }
                Err(error) => {
                    self.config.quarantined.add();
                    reject(spec.id, freshness, &error);
                }
            }
        }
        Ok(())
    }
}
