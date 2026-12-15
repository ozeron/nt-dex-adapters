//! Local `l2BookDepth` ladder. The venue keeps a 200-level window per side and sends no delete
//! when a level falls out of the window, so after each frame the ladder drops every level past
//! 200 per side and appends those Deletes to the same batch. Levels that come back into the
//! window are sent again by the venue. Against same-`seq` venue snapshots the trimmed ladder was
//! identical or matched after the next delta; the untrimmed one kept stale levels.
//! A frame that leaves the ladder crossed is refused, which resets the book and resubscribes.
//! The ladder also gives the top ten levels with their order counts for `OrderBookDepth10`,
//! emitted only when they change.

use std::collections::BTreeMap;

use nautilus_core::UnixNanos;
use nautilus_model::{
    data::{BookOrder, DEPTH10_LEN, OrderBookDelta, OrderBookDeltas, OrderBookDepth},
    enums::{BookAction, OrderSide, RecordFlag},
    types::{Price, Quantity},
};

use crate::parse::{TickSpec, WireDepth};

pub(crate) const WINDOW: usize = 200;

#[expect(clippy::as_conversions, reason = "fieldless enum to its u8 repr")]
const F_LAST: u8 = RecordFlag::F_LAST as u8;
#[expect(clippy::as_conversions, reason = "fieldless enum to its u8 repr")]
const F_SNAPSHOT: u8 = RecordFlag::F_SNAPSHOT as u8;

type Side = BTreeMap<Price, (Quantity, u32)>;
type Level = (Price, Quantity, u32);
type Top = (Vec<Level>, Vec<Level>);

#[derive(Debug, Default)]
pub(crate) struct Ladder {
    bids: Side,
    asks: Side,
    top: Option<Top>,
}

impl Ladder {
    pub(crate) fn apply(
        &mut self,
        depth: &WireDepth<'_>,
        spec: TickSpec,
        received: UnixNanos,
    ) -> anyhow::Result<Option<OrderBookDeltas>> {
        let levels = depth.levels(spec)?;
        let Some(batch) = depth.batch(spec, &levels, received)? else {
            return Ok(None);
        };
        if depth.is_snapshot() {
            self.bids.clear();
            self.asks.clear();
        }
        for (order, count) in levels {
            let side = match order.side {
                Some(OrderSide::Buy) => &mut self.bids,
                _ => &mut self.asks,
            };
            if order.size.is_zero() {
                side.remove(&order.price);
            } else {
                side.insert(order.price, (order.size, count));
            }
        }
        let mut evicted = Vec::new();
        while self.bids.len() > WINDOW
            && let Some((price, _)) = self.bids.pop_first()
        {
            evicted.push(BookOrder::new(
                OrderSide::Buy,
                price,
                Quantity::zero(spec.lot.precision),
                0,
            ));
        }
        while self.asks.len() > WINDOW
            && let Some((price, _)) = self.asks.pop_last()
        {
            evicted.push(BookOrder::new(
                OrderSide::Sell,
                price,
                Quantity::zero(spec.lot.precision),
                0,
            ));
        }
        if let (Some((bid, _)), Some((ask, _))) =
            (self.bids.last_key_value(), self.asks.first_key_value())
        {
            anyhow::ensure!(
                bid < ask,
                "crossed TxFlow book for {} at {bid}/{ask}",
                spec.id
            );
        }
        if evicted.is_empty() {
            return Ok(Some(batch));
        }
        let flags = if depth.is_snapshot() { F_SNAPSHOT } else { 0 };
        let mut deltas = batch.deltas;
        if let Some(last) = deltas.last_mut() {
            last.flags &= !F_LAST;
        }
        for order in evicted {
            deltas.push(OrderBookDelta::new_checked(
                spec.id,
                BookAction::Delete,
                order,
                flags,
                batch.sequence,
                batch.ts_event,
                batch.ts_init,
            )?);
        }
        if let Some(last) = deltas.last_mut() {
            last.flags |= F_LAST;
        }
        OrderBookDeltas::new_checked(spec.id, deltas).map(Some)
    }

    pub(crate) fn depth10(
        &mut self,
        spec: TickSpec,
        sequence: u64,
        ts_event: UnixNanos,
        ts_init: UnixNanos,
    ) -> anyhow::Result<Option<OrderBookDepth>> {
        let level = |(&price, &(size, count)): (&Price, &(Quantity, u32))| (price, size, count);
        let bids = self.bids.iter().rev().take(DEPTH10_LEN).map(level);
        let asks = self.asks.iter().take(DEPTH10_LEN).map(level);
        if let Some((old_bids, old_asks)) = &self.top
            && bids.clone().eq(old_bids.iter().copied())
            && asks.clone().eq(old_asks.iter().copied())
        {
            return Ok(None);
        }
        let top: Top = (bids.collect(), asks.collect());
        let orders = |side, levels: &[Level]| -> Vec<BookOrder> {
            levels
                .iter()
                .map(|&(price, size, _)| BookOrder::new(side, price, size, 0))
                .collect()
        };
        let counts =
            |levels: &[Level]| -> Vec<u32> { levels.iter().map(|level| level.2).collect() };
        let depth = OrderBookDepth::new_checked(
            spec.id,
            orders(OrderSide::Buy, &top.0),
            orders(OrderSide::Sell, &top.1),
            counts(&top.0),
            counts(&top.1),
            F_SNAPSHOT | F_LAST,
            sequence,
            ts_event,
            ts_init,
        )?;
        self.top = Some(top);
        Ok(Some(depth))
    }

    pub(crate) fn forget_top(&mut self) {
        self.top = None;
    }

    pub(crate) fn reset(&mut self) {
        *self = Self::default();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use anyhow::Context;
    use nautilus_model::{enums::BookType, orderbook::OrderBook};
    use serde::Deserialize;
    use serde_json::json;

    fn btc() -> anyhow::Result<TickSpec> {
        Ok(TickSpec {
            id: crate::instrument_id("BTC-USDC")?,
            index: 1,
            tick: "0.1".parse().map_err(anyhow::Error::msg)?,
            lot: "0.0001".parse().map_err(anyhow::Error::msg)?,
        })
    }

    fn frame(kind: &str, seq: u64, bids: &[(u32, &str)], asks: &[(u32, &str)]) -> String {
        let side = |rows: &[(u32, &str)]| {
            rows.iter()
                .map(|(px, sz)| json!({"px": format!("{px}.0"), "sz": sz, "n": 2}))
                .collect::<Vec<_>>()
        };
        let prev = (kind == "delta").then(|| seq.saturating_sub(1));
        json!({"coin":"BTC-USDC","id":1,"time":1,"seq":seq,"prevSeq":prev,"type":kind,
            "levels":[side(bids), side(asks)]})
        .to_string()
    }

    fn refs(rows: &[(u32, String)]) -> Vec<(u32, &str)> {
        rows.iter().map(|(p, s)| (*p, s.as_str())).collect()
    }

    #[test]
    fn levels_pushed_past_the_window_are_deleted_in_the_same_batch() -> anyhow::Result<()> {
        let spec = btc()?;
        let bids: Vec<(u32, String)> = (0..200).map(|i| (50_000 - i, "1.0".to_owned())).collect();
        let asks: Vec<(u32, String)> = (0..200).map(|i| (50_001 + i, "1.0".to_owned())).collect();
        let mut ladder = Ladder::default();
        let mut book = OrderBook::new(spec.id, BookType::L2_MBP);
        let raw = frame("snapshot", 1, &refs(&bids), &refs(&asks));
        let snapshot = ladder
            .apply(&serde_json::from_str(&raw)?, spec, 0.into())?
            .context("snapshot")?;
        book.apply_deltas(&snapshot)?;
        let raw = json!({"coin":"BTC-USDC","id":1,"time":2,"seq":2,"prevSeq":1,"type":"delta",
            "levels":[[{"px":"50000.5","sz":"3.0","n":1}],[{"px":"50000.9","sz":"4.0","n":3}]]})
        .to_string();
        let batch = ladder
            .apply(&serde_json::from_str(&raw)?, spec, 0.into())?
            .context("delta")?;
        let actions: Vec<_> = batch
            .deltas
            .iter()
            .map(|d| (d.action, d.order.price.to_string()))
            .collect();
        assert_eq!(
            actions,
            vec![
                (BookAction::Update, "50000.5".to_owned()),
                (BookAction::Update, "50000.9".to_owned()),
                (BookAction::Delete, "49801.0".to_owned()),
                (BookAction::Delete, "50200.0".to_owned()),
            ]
        );
        assert_eq!(
            batch
                .deltas
                .iter()
                .map(|d| d.flags & F_LAST != 0)
                .collect::<Vec<_>>(),
            [false, false, false, true]
        );
        book.apply_deltas(&batch)?;
        assert_eq!(book.bids(None).count(), WINDOW);
        assert_eq!(book.asks(None).count(), WINDOW);
        assert_eq!(
            book.best_bid_price().map(|p| p.to_string()),
            Some("50000.5".to_owned())
        );
        Ok(())
    }

    #[test]
    fn top_ten_carries_counts_and_is_emitted_only_on_change() -> anyhow::Result<()> {
        let spec = btc()?;
        let mut ladder = Ladder::default();
        let bids: Vec<(u32, &str)> = (0..12).map(|i| (100 - i, "1.0")).collect();
        let raw = frame("snapshot", 1, &bids, &[(101, "2.0")]);
        ladder.apply(&serde_json::from_str(&raw)?, spec, 0.into())?;
        let depth = ladder
            .depth10(spec, 1, 1.into(), 2.into())?
            .context("first depth")?;
        assert_eq!(depth.bids.len(), DEPTH10_LEN);
        assert_eq!(depth.asks.len(), 1);
        assert_eq!(depth.bid_counts.first(), Some(&2));
        assert_eq!(
            depth.bids.first().map(|o| o.price.to_string()),
            Some("100.0".to_owned())
        );
        let deep = frame("delta", 2, &[(88, "5.0")], &[]);
        ladder.apply(&serde_json::from_str(&deep)?, spec, 0.into())?;
        assert!(ladder.depth10(spec, 2, 1.into(), 2.into())?.is_none());
        let near = frame("delta", 3, &[(100, "0")], &[]);
        ladder.apply(&serde_json::from_str(&near)?, spec, 0.into())?;
        let depth = ladder
            .depth10(spec, 3, 1.into(), 2.into())?
            .context("changed depth")?;
        assert_eq!(
            depth.bids.first().map(|o| o.price.to_string()),
            Some("99.0".to_owned())
        );
        Ok(())
    }

    #[test]
    fn a_linked_delta_that_crosses_the_book_is_refused() -> anyhow::Result<()> {
        let spec = btc()?;
        let mut ladder = Ladder::default();
        let raw = frame("snapshot", 1, &[(99, "1.0")], &[(100, "1.0")]);
        ladder.apply(&serde_json::from_str(&raw)?, spec, 0.into())?;
        let cross = frame("delta", 2, &[(101, "1.0")], &[]);
        assert!(
            ladder
                .apply(&serde_json::from_str(&cross)?, spec, 0.into())
                .is_err()
        );
        Ok(())
    }

    #[derive(Deserialize)]
    struct Capture {
        ts_recv_ns: UnixNanos,
        raw: String,
    }

    #[test]
    fn captured_stream_stays_within_the_venue_window() -> anyhow::Result<()> {
        let spec = btc()?;
        let mut ladder = Ladder::default();
        let mut book = OrderBook::new(spec.id, BookType::L2_MBP);
        for line in include_str!("../test_data/l2BookDepth.jsonl").lines() {
            let row: Capture = serde_json::from_str(line)?;
            let frame: serde_json::Value = serde_json::from_str(&row.raw)?;
            let data = serde_json::to_string(&frame["data"])?;
            if let Some(batch) =
                ladder.apply(&serde_json::from_str(&data)?, spec, row.ts_recv_ns)?
            {
                book.apply_deltas(&batch)?;
            }
            assert!(book.bids(None).count() <= WINDOW && book.asks(None).count() <= WINDOW);
            assert_eq!(book.bids(None).count(), ladder.bids.len());
            assert_eq!(book.asks(None).count(), ladder.asks.len());
        }
        Ok(())
    }
}
