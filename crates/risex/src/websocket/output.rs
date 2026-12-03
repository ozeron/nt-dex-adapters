//! The publication stage shared by every connection.
//!
//! A reconnect opens a fresh socket, so data seen on the old one can arrive again. `Output`
//! drops trades already published by trade ID (the last 65,536), and logs an error and publishes
//! when one trade ID arrives with a different venue-ID digest. Oracle prices are deduplicated by
//! block number, funding estimates within a second of the last one, quotes equal to the last one
//! and statuses equal to the last one. Book and quote
//! `ts_event` is raised to the last one published for the instrument, because each connection
//! stamps `worker_timestamp` with its own clock and a book must never run backwards.

use std::collections::{HashMap, VecDeque};

use nautilus_common::{live::sender::EventSender, messages::DataEvent};
use nautilus_core::UnixNanos;
use nautilus_model::{
    data::{Data, InstrumentStatus, QuoteTick},
    identifiers::{InstrumentId, TradeId},
};

use super::Emit;
use crate::parse::Digest;

const CAPACITY: usize = 65_536;
const FUNDING_SPACING_NS: u64 = 1_000_000_000;

#[derive(Debug, Default)]
pub(super) struct Output {
    trades: HashMap<(InstrumentId, TradeId), Option<Digest>>,
    order: VecDeque<(InstrumentId, TradeId)>,
    blocks: HashMap<(bool, InstrumentId), u64>,
    funding: HashMap<InstrumentId, UnixNanos>,
    clocks: HashMap<(bool, InstrumentId), UnixNanos>,
    quotes: HashMap<InstrumentId, QuoteTick>,
    statuses: HashMap<InstrumentId, InstrumentStatus>,
}

fn same_top(a: &QuoteTick, b: &QuoteTick) -> bool {
    a.bid_price == b.bid_price
        && a.ask_price == b.ask_price
        && a.bid_size == b.bid_size
        && a.ask_size == b.ask_size
}

fn same_status(a: &InstrumentStatus, b: &InstrumentStatus) -> bool {
    a.action == b.action && a.reason == b.reason && a.trading_event == b.trading_event
}

impl Output {
    pub(super) fn forget_quote(&mut self, id: InstrumentId) {
        self.quotes.remove(&id);
    }

    pub(super) fn forget_status(&mut self, id: InstrumentId) {
        self.statuses.remove(&id);
    }

    fn monotonic(&mut self, data: &mut Data) {
        let (book, id, ts_event) = match data {
            Data::BookDeltas(deltas) => (true, deltas.instrument_id, deltas.ts_event),
            Data::Quote(quote) => (false, quote.instrument_id, quote.ts_event),
            _ => return,
        };
        let floor = self.clocks.entry((book, id)).or_default();
        if ts_event >= *floor {
            *floor = ts_event;
            return;
        }
        match data {
            Data::BookDeltas(deltas) => {
                deltas.ts_event = *floor;
                for delta in &mut deltas.deltas {
                    delta.ts_event = delta.ts_event.max(*floor);
                }
            }
            Data::Quote(quote) => quote.ts_event = *floor,
            _ => {}
        }
    }

    fn fresh(&mut self, emit: &Emit) -> bool {
        match &emit.data {
            Data::Trade(trade) => {
                let key = (trade.instrument_id, trade.trade_id);
                if let Some(known) = self.trades.get(&key) {
                    if let (Some(known), Some(digest)) = (known, emit.digest)
                        && *known != digest
                    {
                        log::error!(
                            "RISEx trade ID {} for {} is shared by two venue trades; publishing both",
                            trade.trade_id,
                            trade.instrument_id
                        );
                        return true;
                    }
                    return false;
                }
                self.trades.insert(key, emit.digest);
                self.order.push_back(key);
                if self.order.len() > CAPACITY
                    && let Some(old) = self.order.pop_front()
                {
                    self.trades.remove(&old);
                }
                true
            }
            Data::MarkPrice(_) | Data::IndexPrice(_) => {
                let key = (
                    matches!(emit.data, Data::MarkPrice(_)),
                    emit.data.instrument_id(),
                );
                let Some(block) = emit.block else {
                    return true;
                };
                if self.blocks.get(&key).is_some_and(|last| *last >= block) {
                    return false;
                }
                self.blocks.insert(key, block);
                true
            }
            Data::FundingRate(rate) => {
                if self.funding.get(&rate.instrument_id).is_some_and(|last| {
                    rate.ts_event.as_u64() < last.as_u64().saturating_add(FUNDING_SPACING_NS)
                }) {
                    return false;
                }
                self.funding.insert(rate.instrument_id, rate.ts_event);
                true
            }
            Data::Quote(quote) => {
                if self
                    .quotes
                    .get(&quote.instrument_id)
                    .is_some_and(|last| same_top(last, quote))
                {
                    return false;
                }
                self.quotes.insert(quote.instrument_id, *quote);
                true
            }
            Data::InstrumentStatus(status) => {
                if self
                    .statuses
                    .get(&status.instrument_id)
                    .is_some_and(|last| same_status(last, status))
                {
                    return false;
                }
                self.statuses.insert(status.instrument_id, *status);
                true
            }
            _ => true,
        }
    }

    pub(super) fn publish(
        &mut self,
        sender: &EventSender<DataEvent>,
        mut emit: Emit,
    ) -> anyhow::Result<bool> {
        if !self.fresh(&emit) {
            return Ok(false);
        }
        self.monotonic(&mut emit.data);
        sender
            .send(DataEvent::Data(emit.data))
            .map_err(|_| anyhow::anyhow!("RISEx data receiver closed"))?;
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use anyhow::Context;
    use nautilus_model::{
        data::{OrderBookDelta, OrderBookDeltas, TradeTick},
        enums::AggressorSide,
        types::{Price, Quantity},
    };
    use tokio::sync::mpsc;

    #[test]
    fn book_and_quote_clocks_never_run_backwards() -> anyhow::Result<()> {
        let id = InstrumentId::from("BTC-PERP.RISEX");
        let book = |sequence: u64, ts: u64| {
            let clear = OrderBookDelta::clear(id, sequence, ts.into(), ts.into());
            Emit::new(
                Data::BookDeltas(Box::new(OrderBookDeltas::new(id, vec![clear]))),
                None,
            )
        };
        let quote = |bid: &str, ts: u64| -> anyhow::Result<Emit> {
            Ok(Emit::new(
                Data::Quote(QuoteTick::new_checked(
                    id,
                    Price::from(bid),
                    Price::from("101"),
                    Quantity::from(1),
                    Quantity::from(1),
                    ts.into(),
                    ts.into(),
                )?),
                None,
            ))
        };
        let (tx, mut rx) = mpsc::unbounded_channel();
        let sender = EventSender::from(tx);
        let mut output = Output::default();
        output.publish(&sender, book(10, 500))?;
        output.publish(&sender, quote("100", 500)?)?;
        output.publish(&sender, book(11, 496))?;
        output.publish(&sender, quote("99", 496)?)?;
        output.publish(&sender, book(12, 900))?;
        let mut stamps = Vec::new();
        while let Ok(DataEvent::Data(data)) = rx.try_recv() {
            stamps.push(match data {
                Data::BookDeltas(deltas) => {
                    let first = deltas.deltas.first().context("empty batch")?;
                    assert_eq!(first.ts_event, deltas.ts_event);
                    ("book", deltas.ts_event.as_u64())
                }
                Data::Quote(quote) => ("quote", quote.ts_event.as_u64()),
                other => anyhow::bail!("unexpected {other:?}"),
            });
        }
        assert_eq!(
            stamps,
            [
                ("book", 500),
                ("quote", 500),
                ("book", 500),
                ("quote", 500),
                ("book", 900)
            ]
        );
        Ok(())
    }

    fn trade(id: InstrumentId, n: usize, digest: u8) -> anyhow::Result<Emit> {
        Ok(Emit {
            data: Data::Trade(TradeTick::new_checked(
                id,
                Price::from("100"),
                Quantity::from(1),
                AggressorSide::Buy,
                TradeId::new_checked(format!("1-{n}-x"))?,
                0.into(),
                0.into(),
            )?),
            block: Some(1),
            digest: Some([digest; 32]),
        })
    }

    #[test]
    fn trade_ids_dedup_but_surface_digest_conflicts() -> anyhow::Result<()> {
        let id = InstrumentId::from("BTC-PERP.RISEX");
        let (tx, _rx) = mpsc::unbounded_channel();
        let sender = EventSender::from(tx);
        let mut output = Output::default();
        assert!(output.publish(&sender, trade(id, 1, 1)?)?);
        assert!(!output.publish(&sender, trade(id, 1, 1)?)?);
        assert!(output.publish(&sender, trade(id, 1, 2)?)?);
        Ok(())
    }
}
