//! Live `RISEx` listings: `/v1/markets` is polled while connected and on every instrument request.
//!
//! A new market or a changed definition (market ID, tick, step, minimum size or funding interval)
//! publishes the instrument and updates the shared market map; the socket then resubscribes its
//! books on the new grid. A market that turns inactive or locked, or disappears, leaves the map
//! and publishes `NotAvailableForTrading` to status subscribers; it publishes `Trading` when it
//! returns. A registry belongs to one session: once the session is cancelled, a refresh still in
//! flight applies nothing, so it cannot publish into the next session. Open interest is published to its subscribers whenever `cached_at` advances, under
//! its per-instrument data type so the catalog writes each instrument as its own identifier.

use std::{
    collections::{BTreeSet, HashMap, HashSet},
    sync::{Arc, Mutex},
    time::Duration,
};

use nautilus_common::{live::sender::EventSender, messages::DataEvent};
use nautilus_core::{UnixNanos, time::get_atomic_clock_realtime};
use nautilus_model::{
    data::{CustomData, Data, InstrumentStatus},
    enums::MarketStatusAction,
    identifiers::InstrumentId,
    instruments::InstrumentAny,
    types::Quantity,
};
use rust_decimal::RoundingStrategy;
use tokio::{sync::watch, time::interval};
use tokio_util::sync::CancellationToken;
use ustr::Ustr;

use crate::{
    http::RisexHttpClient,
    open_interest::{RisexOpenInterest, open_interest_data_type},
    parse::{Channel, MarketSnapshot, MarketSpec},
    websocket::Demand,
};

#[derive(Debug, Default)]
pub(crate) struct MarketMap {
    pub by_market: HashMap<u32, MarketSpec>,
}

impl MarketMap {
    pub(crate) fn find(&self, id: InstrumentId) -> Option<MarketSpec> {
        self.by_market.values().find(|spec| spec.id == id).copied()
    }

    pub(crate) fn ids(&self) -> HashMap<InstrumentId, MarketSpec> {
        self.by_market
            .values()
            .map(|spec| (spec.id, *spec))
            .collect()
    }
}

pub(crate) type Markets = Arc<MarketMap>;

#[derive(Debug, Default)]
struct State {
    latest: UnixNanos,
    unavailable: HashSet<InstrumentId>,
    interest: HashMap<InstrumentId, UnixNanos>,
}

#[derive(Debug)]
pub(crate) struct Registry {
    pub markets: watch::Sender<Markets>,
    pub interest: watch::Sender<BTreeSet<InstrumentId>>,
    demand: watch::Receiver<Demand>,
    sender: EventSender<DataEvent>,
    cancel: CancellationToken,
    state: Mutex<State>,
}

impl Registry {
    pub(crate) fn new(
        snapshot: &MarketSnapshot,
        demand: watch::Receiver<Demand>,
        sender: EventSender<DataEvent>,
        cancel: CancellationToken,
    ) -> Self {
        let map = MarketMap {
            by_market: snapshot
                .listings
                .iter()
                .map(|l| (l.spec.market_id, l.spec))
                .collect(),
        };
        Self {
            markets: watch::Sender::new(Arc::new(map)),
            interest: watch::Sender::new(BTreeSet::new()),
            demand,
            sender,
            cancel,
            state: Mutex::new(State {
                latest: snapshot.ts_event,
                ..State::default()
            }),
        }
    }

    fn publish(&self, data: Data) -> anyhow::Result<()> {
        self.sender
            .send(DataEvent::Data(data))
            .map_err(|_| anyhow::anyhow!("RISEx data receiver closed"))
    }

    fn status(
        &self,
        id: InstrumentId,
        action: MarketStatusAction,
        reason: &str,
        ts: UnixNanos,
    ) -> anyhow::Result<()> {
        if !self.demand.borrow().contains(&(Channel::Status, id)) {
            return Ok(());
        }
        let trading = action == MarketStatusAction::Trading;
        self.publish(Data::InstrumentStatus(InstrumentStatus::new(
            id,
            action,
            ts,
            ts,
            Some(Ustr::from(reason)),
            Some(Ustr::from("listing")),
            Some(trading),
            Some(trading),
            None,
        )))
    }

    pub(crate) fn apply(&self, snapshot: &MarketSnapshot) -> anyhow::Result<Vec<InstrumentAny>> {
        let received = get_atomic_clock_realtime().get_time_ns();
        let mut state = self
            .state
            .lock()
            .map_err(|_| anyhow::anyhow!("RISEx listing state poisoned"))?;
        anyhow::ensure!(
            !self.cancel.is_cancelled(),
            "RISEx session ended before the listings were applied"
        );
        anyhow::ensure!(
            snapshot.ts_event >= state.latest,
            "stale RISEx listings snapshot"
        );
        let current = self.markets.borrow().clone();
        let previous = current.ids();
        let mut next = MarketMap::default();
        let mut changed = previous.len() != snapshot.listings.len();
        for listing in &snapshot.listings {
            let spec = listing.spec;
            next.by_market.insert(spec.market_id, spec);
            let known = previous
                .get(&spec.id)
                .is_some_and(|old| old.same_definition(&spec));
            if !known {
                changed = true;
                log::info!("RISEx definition for {} is new or changed", spec.id);
                self.publish(Data::Instrument(Box::new(listing.instrument.clone())))?;
            }
            if state.unavailable.remove(&spec.id) {
                self.status(spec.id, MarketStatusAction::Trading, "listed", received)?;
            }
        }
        let listed: HashSet<_> = snapshot.listings.iter().map(|l| l.spec.id).collect();
        for id in previous.keys().filter(|id| !listed.contains(id)) {
            log::warn!("RISEx market {id} is no longer active");
            state.unavailable.insert(*id);
            self.status(
                *id,
                MarketStatusAction::NotAvailableForTrading,
                "inactive, locked or delisted",
                received,
            )?;
        }
        let wanted = self.interest.borrow().clone();
        for listing in &snapshot.listings {
            let id = listing.spec.id;
            let Some(value) = listing.open_interest else {
                continue;
            };
            if !wanted.contains(&id)
                || state
                    .interest
                    .get(&id)
                    .is_some_and(|last| *last >= snapshot.ts_event)
            {
                continue;
            }
            let rounded = value.round_dp_with_strategy(
                u32::from(listing.spec.lot.precision),
                RoundingStrategy::MidpointNearestEven,
            );
            let open_interest = Quantity::from_decimal_dp(rounded, listing.spec.lot.precision)?;
            state.interest.insert(id, snapshot.ts_event);
            self.publish(Data::Custom(CustomData::new(
                Arc::new(RisexOpenInterest::new(
                    id,
                    open_interest,
                    snapshot.ts_event,
                    received,
                )),
                open_interest_data_type(id),
            )))?;
        }
        if changed {
            self.markets.send_replace(Arc::new(next));
        }
        state.latest = snapshot.ts_event;
        drop(state);
        Ok(snapshot
            .listings
            .iter()
            .map(|l| l.instrument.clone())
            .collect())
    }

    pub(crate) async fn run(
        self: Arc<Self>,
        http: RisexHttpClient,
        every: Duration,
        cancel: CancellationToken,
    ) {
        let mut ticks = interval(every);
        ticks.tick().await;
        loop {
            tokio::select! {
                () = cancel.cancelled() => return,
                _ = ticks.tick() => {}
            }
            let result = match http.market_snapshot().await {
                Ok(snapshot) => self.apply(&snapshot).map(|_| ()),
                Err(error) => Err(error),
            };
            if let Err(error) = result {
                log::warn!("RISEx market refresh failed: {error:#}");
                if self.sender.is_closed() {
                    return;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::sync::mpsc;

    #[derive(serde::Deserialize)]
    struct Capture {
        ts_recv_ns: u64,
        raw: String,
    }

    fn snapshot() -> anyhow::Result<MarketSnapshot> {
        let row: Capture = serde_json::from_str(include_str!("../test_data/markets.jsonl"))?;
        crate::parse::market_snapshot(row.raw.as_bytes(), row.ts_recv_ns.into())
    }

    #[test]
    fn listing_changes_publish_definitions_status_and_interest() -> anyhow::Result<()> {
        let full = snapshot()?;
        let mut first = full.clone();
        first.listings.retain(|l| l.spec.market_id != 4);
        let sol = full
            .listings
            .iter()
            .find(|l| l.spec.market_id == 4)
            .map(|l| l.spec.id)
            .ok_or_else(|| anyhow::anyhow!("missing SOL"))?;
        let btc = crate::instrument_id("BTC")?;
        let (tx, mut rx) = mpsc::unbounded_channel();
        let (_demand_tx, demand) = watch::channel(Demand::from([(Channel::Status, sol)]));
        let registry = Registry::new(
            &first,
            demand,
            EventSender::from(tx),
            CancellationToken::new(),
        );
        registry.interest.send_replace(BTreeSet::from([btc]));

        registry.apply(&first)?;
        let mut events = Vec::new();
        while let Ok(event) = rx.try_recv() {
            events.push(event);
        }
        let [DataEvent::Data(Data::Custom(interest))] = events.as_slice() else {
            anyhow::bail!("expected only open interest, got {events:?}");
        };
        assert_eq!(interest.data_type, open_interest_data_type(btc));
        assert_eq!(interest.data_type.identifier(), Some("BTC-PERP.RISEX"));
        registry.apply(&first)?;
        assert!(
            rx.try_recv().is_err(),
            "open interest repeats only when cached_at advances"
        );

        registry.apply(&full)?;
        let Ok(DataEvent::Data(Data::Instrument(listed))) = rx.try_recv() else {
            anyhow::bail!("new listing was not published");
        };
        assert_eq!(
            nautilus_model::instruments::Instrument::id(listed.as_ref()),
            sol
        );
        assert!(registry.markets.borrow().find(sol).is_some());

        registry.apply(&first)?;
        let Ok(DataEvent::Data(Data::InstrumentStatus(status))) = rx.try_recv() else {
            anyhow::bail!("delisting status missing");
        };
        assert_eq!(status.action, MarketStatusAction::NotAvailableForTrading);
        assert!(registry.markets.borrow().find(sol).is_none());
        registry.apply(&full)?;
        let mut statuses = Vec::new();
        while let Ok(event) = rx.try_recv() {
            if let DataEvent::Data(Data::InstrumentStatus(status)) = event {
                statuses.push(status.action);
            }
        }
        assert_eq!(statuses, vec![MarketStatusAction::Trading]);
        Ok(())
    }

    #[test]
    fn older_snapshot_cannot_reverse_a_market_change() -> anyhow::Result<()> {
        let first = snapshot()?;
        let (tx, mut rx) = mpsc::unbounded_channel();
        let (_demand_tx, demand) = watch::channel(Demand::new());
        let registry = Registry::new(
            &first,
            demand,
            EventSender::from(tx),
            CancellationToken::new(),
        );
        let mut changed = first.clone();
        changed.ts_event = first.ts_event.as_u64().saturating_add(1).into();
        let market = &mut changed
            .listings
            .first_mut()
            .ok_or_else(|| anyhow::anyhow!("no market"))?
            .spec;
        let old = *market;
        market.market_id = u32::MAX;
        let new = *market;
        assert!(!new.same_definition(&old));
        registry.apply(&changed)?;
        assert!(matches!(
            rx.try_recv(),
            Ok(DataEvent::Data(Data::Instrument(_)))
        ));
        assert!(registry.apply(&first).is_err());
        assert!(
            registry
                .markets
                .borrow()
                .find(old.id)
                .is_some_and(|s| s.same_definition(&new))
        );
        assert!(rx.try_recv().is_err());
        Ok(())
    }

    #[test]
    fn ended_session_applies_nothing() -> anyhow::Result<()> {
        let full = snapshot()?;
        let mut first = full.clone();
        first.listings.retain(|l| l.spec.market_id != 4);
        let btc = crate::instrument_id("BTC")?;
        let (tx, mut rx) = mpsc::unbounded_channel();
        let (_demand_tx, demand) = watch::channel(Demand::new());
        let cancel = CancellationToken::new();
        let registry = Registry::new(&first, demand, EventSender::from(tx), cancel.clone());
        registry.interest.send_replace(BTreeSet::from([btc]));
        cancel.cancel();
        assert!(registry.apply(&full).is_err());
        assert!(rx.try_recv().is_err(), "a cancelled session published");
        assert!(registry.markets.borrow().find(btc).is_some());
        assert_eq!(
            registry.markets.borrow().by_market.len(),
            first.listings.len()
        );
        Ok(())
    }
}
