//! Per-market depth transitions on one WebSocket connection.
//! Acknowledgements are matched to the single outstanding operation per market.
//!
//! Ondo resends each market's whole book about every 256 ms. `Books` lives across reconnects
//! and publishes only the levels that changed since the last published book of the same
//! subscription revision (`nt_dex_support::levels::ChangedLevels`). Each valid book takes the
//! next local sequence, so sequences increase across reconnects. A new connection or a new
//! revision (subscribe, limit change or resubscribe) starts with a full snapshot. A rejected or
//! over-budget book publishes nothing, and the next valid book is compared with the last one
//! published, so the replayed book still matches the venue's.

use std::collections::{BTreeMap, btree_map::Entry};

use anyhow::Context;
use nautilus_core::{UUID4, UnixNanos};
use nautilus_model::{
    data::{Data, OrderBookDeltas},
    identifiers::InstrumentId,
};
use nt_dex_support::levels::ChangedLevels;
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

#[derive(Debug, Default)]
pub(super) struct Books {
    sequence: u64,
    levels: ChangedLevels<UUID4>,
}

impl Books {
    pub(super) fn new_connection(&mut self) {
        self.levels.reset();
    }

    fn next_sequence(&self) -> anyhow::Result<u64> {
        self.sequence
            .checked_add(1)
            .context("Ondo book sequence overflow")
    }

    fn changes(
        &mut self,
        snapshot: OrderBookDeltas,
        revision: UUID4,
    ) -> anyhow::Result<Option<OrderBookDeltas>> {
        self.sequence = snapshot.sequence;
        self.levels.next(snapshot, revision)
    }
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

    fn active(
        &mut self,
        id: InstrumentId,
        demand: &Demand,
    ) -> Option<(DepthRequest, &mut Freshness)> {
        let subscription = self.0.get_mut(&id)?;
        let Phase::Subscribed(freshness) = &mut subscription.phase else {
            return None;
        };
        (demand.get(&(Channel::Depth, id)) == Some(&Some(subscription.request)))
            .then_some((subscription.request, freshness))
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
        published: &mut Books,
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
            let Some((request, freshness)) = depth.active(spec.id, demand) else {
                continue;
            };
            let Some(left) = remaining.checked_sub(book.snapshot_rows()) else {
                self.config.quarantined.add();
                reject(spec.id, freshness, &"depth message exceeded the row budget");
                continue;
            };
            remaining = left;
            match book.snapshot(spec, published.next_sequence()?, received, request.limit) {
                Ok(snapshot) => {
                    if let Some(batch) = published.changes(snapshot, request.revision)? {
                        self.publish(Data::BookDeltas(batch.into()))?;
                    }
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parse::{TickSpec, instruments, specs};
    use nautilus_model::{
        enums::{BookAction, BookType},
        orderbook::OrderBook,
    };
    use serde_json::Value;

    fn spec(symbol: &str) -> anyhow::Result<TickSpec> {
        let row: Value = serde_json::from_str(
            include_str!("../../test_data/markets.jsonl")
                .lines()
                .next()
                .context("market fixture")?,
        )?;
        let body = row["raw"].as_str().context("market body")?;
        let received = row["ts_recv_ns"].as_u64().context("market receipt")?;
        specs(&instruments(body.as_bytes(), received.into())?)
            .remove(symbol)
            .context("missing fixture market")
    }

    fn depth_frames(fixture: &str, symbol: &str) -> anyhow::Result<Vec<(String, UnixNanos)>> {
        let mut books = Vec::new();
        for line in fixture.lines() {
            let row: Value = serde_json::from_str(line)?;
            let (Some("ws"), Some(raw)) = (row["kind"].as_str(), row["raw"].as_str()) else {
                continue;
            };
            let frame: Frame<'_> = serde_json::from_str(raw)?;
            if !matches!(frame.kind, FrameKind::Update) || frame.channel != Some(Channel::Depth) {
                continue;
            }
            let received = row["ts_recv_ns"].as_u64().context("receipt")?.into();
            let data = frame.data.context("payload")?;
            for book in serde_json::from_str::<Vec<&RawValue>>(data.get())? {
                if serde_json::from_str::<Market<'_>>(book.get())?.market == symbol {
                    books.push((book.get().to_owned(), received));
                }
            }
        }
        Ok(books)
    }

    fn ladder(book: &OrderBook) -> Vec<String> {
        book.bids(None)
            .chain(book.asks(None))
            .flat_map(|level| {
                level
                    .iter()
                    .map(|order| format!("{:?} {} {}", order.side, order.price, order.size))
            })
            .collect()
    }

    #[test]
    fn captured_books_publish_changed_levels_with_local_sequences() -> anyhow::Result<()> {
        let spec = spec("US500-USD.P")?;
        let frames = depth_frames(
            include_str!("../../test_data/live-edge-cases.jsonl"),
            "US500-USD.P",
        )?;
        assert_eq!(frames.len(), 4);
        let first = UUID4::new();
        let mut books = Books::default();
        let mut replayed = OrderBook::new(spec.id, BookType::L2_MBP);
        let mut published = Vec::new();
        let mut step = |books: &mut Books, raw: &str, received, revision| {
            let wire: WireBook<'_> = serde_json::from_str(raw)?;
            let source = wire.snapshot(spec, books.next_sequence()?, received, 10)?;
            let out = books.changes(source.clone(), revision)?;
            if let Some(batch) = &out {
                replayed.apply_deltas(batch)?;
            }
            let mut expected = OrderBook::new(spec.id, BookType::L2_MBP);
            expected.apply_deltas(&source)?;
            assert_eq!(ladder(&replayed), ladder(&expected));
            anyhow::Ok(out)
        };
        for (raw, received) in &frames {
            published.push(step(&mut books, raw, *received, first)?);
        }
        let (raw, received) = frames.last().context("last book")?;
        assert_eq!(
            step(&mut books, raw, *received, first)?,
            None,
            "identical book"
        );
        books.new_connection();
        published.push(step(&mut books, raw, *received, first)?);
        published.push(step(&mut books, raw, *received, UUID4::new())?);

        let shape: Vec<_> = published
            .iter()
            .map(|batch| {
                batch.as_ref().and_then(|batch| {
                    let first = batch.deltas.first()?;
                    Some((batch.sequence, batch.deltas.len(), first.action))
                })
            })
            .collect();
        assert_eq!(
            shape,
            [
                Some((1, 21, BookAction::Clear)),
                Some((2, 20, BookAction::Clear)),
                Some((3, 3, BookAction::Delete)),
                Some((4, 21, BookAction::Clear)),
                Some((6, 21, BookAction::Clear)),
                Some((7, 21, BookAction::Clear)),
            ]
        );
        Ok(())
    }
}
