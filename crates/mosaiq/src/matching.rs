//! Pure paper matcher for one Mosaiq instrument, fed by public quotes and
//! trades. Nothing here touches the network or a clock: the caller passes
//! `now` on the same clock as `ts_init`, checks instrument ids and routes, and
//! turns each [`Match`] into fill events.
//!
//! Admission takes only a limit `Ioc` or a post-only `Gtc` (sent as `Alo`).
//! Market, reduce-only, plain `Gtc`, post-only `Ioc`, quote quantities and
//! display quantities are refused. Every place or modify needs a usable quote:
//! two-sided, uncrossed, with nonzero sizes, `ts_init` not after `now`, and no
//! older than `max_age`. Without one the call fails and nothing changes.
//!
//! * An `Ioc` fills once, as taker, at the opposite top price when its limit
//!   reaches it, capped by the size still shown there. Filled size is taken
//!   out of that quote until a newer one arrives. The caller cancels the rest.
//! * A post-only `Gtc` that would cross the quote fails. Otherwise it rests
//!   with price then time priority. It fills as maker at its own price only on
//!   a trade whose aggressor hits its side strictly through its price, with
//!   both timestamps strictly after the order rested. One print fills at most its
//!   own size across all resting orders. Quotes alone and prints at the order
//!   price never fill it. A modify moves it to the back of the queue.
//! * A quote older than the last one fails. A crossed, locked, one-sided or
//!   non-positive quote clears the book's quote. A print whose `ts_event` is
//!   older than the last print, or whose trade id was already seen at that
//!   time, is ignored. A late print with an older `ts_event` is therefore
//!   dropped, which can only miss fills.
//!
//! Fill sizes round down to the instrument's size precision. Every check runs
//! before any state changes, so an error leaves the book as it was.

use std::{collections::HashSet, time::Duration};

use anyhow::{Context, Result, anyhow, bail, ensure};
use nautilus_core::UnixNanos;
use nautilus_model::{
    data::{QuoteTick, TradeTick},
    enums::{AggressorSide, LiquiditySide, OrderSide, OrderType, TimeInForce},
    identifiers::{ClientOrderId, TradeId},
    orders::{Order, OrderAny},
    types::{Price, Quantity},
};
use rust_decimal::{Decimal, RoundingStrategy};

#[derive(Debug, Default)]
pub(crate) struct Book {
    precision: u8,
    quote: Option<Top>,
    quote_init: UnixNanos,
    quote_event: UnixNanos,
    resting: Vec<Resting>,
    seq: u64,
    trade_event: UnixNanos,
    trade_ids: HashSet<TradeId>,
}

#[derive(Debug)]
pub(crate) struct Match {
    pub id: ClientOrderId,
    pub price: Price,
    pub quantity: Quantity,
    pub liquidity: LiquiditySide,
}

#[derive(Debug)]
struct Top {
    bid: Price,
    ask: Price,
    bid_left: Decimal,
    ask_left: Decimal,
    ts_init: UnixNanos,
}

#[derive(Debug)]
struct Resting {
    id: ClientOrderId,
    side: OrderSide,
    price: Price,
    remaining: Decimal,
    since: UnixNanos,
    seq: u64,
}

impl Book {
    pub(crate) fn new(precision: u8) -> Self {
        Self {
            precision,
            ..Self::default()
        }
    }

    pub(crate) fn quote(&mut self, quote: &QuoteTick) -> Result<()> {
        ensure!(
            quote.ts_init >= self.quote_init && quote.ts_event >= self.quote_event,
            "out-of-order quote at ts_init {} ts_event {}",
            quote.ts_init,
            quote.ts_event
        );
        let usable = quote.bid_price.is_positive()
            && quote.bid_price < quote.ask_price
            && quote.bid_size.is_positive()
            && quote.ask_size.is_positive();
        if usable
            && self.quote.is_some()
            && self.quote_init == quote.ts_init
            && self.quote_event == quote.ts_event
        {
            return Ok(());
        }
        self.quote_init = quote.ts_init;
        self.quote_event = quote.ts_event;
        self.quote = usable.then(|| Top {
            bid: quote.bid_price,
            ask: quote.ask_price,
            bid_left: quote.bid_size.as_decimal(),
            ask_left: quote.ask_size.as_decimal(),
            ts_init: quote.ts_init,
        });
        Ok(())
    }

    pub(crate) fn trade(&mut self, trade: &TradeTick) -> Result<Vec<Match>> {
        ensure!(
            trade.price.is_positive() && trade.size.is_positive(),
            "malformed trade {}: price {} size {}",
            trade.trade_id,
            trade.price,
            trade.size
        );
        if trade.ts_event < self.trade_event
            || (trade.ts_event == self.trade_event && self.trade_ids.contains(&trade.trade_id))
        {
            return Ok(Vec::new());
        }

        let side = match trade.aggressor_side {
            AggressorSide::Sell => Some(OrderSide::Buy),
            AggressorSide::Buy => Some(OrderSide::Sell),
            AggressorSide::NoAggressor => None,
        };
        let mut queue: Vec<&mut Resting> = self
            .resting
            .iter_mut()
            .filter(|order| {
                side == Some(order.side)
                    && order.since < trade.ts_init
                    && order.since < trade.ts_event
                    && match order.side {
                        OrderSide::Buy => trade.price < order.price,
                        OrderSide::Sell => trade.price > order.price,
                    }
            })
            .collect();
        queue.sort_by(|a, b| {
            let by_price = match a.side {
                OrderSide::Buy => b.price.cmp(&a.price),
                OrderSide::Sell => a.price.cmp(&b.price),
            };
            by_price.then(a.seq.cmp(&b.seq))
        });

        let mut budget = trade.size.as_decimal();
        let mut fills = Vec::new();
        for order in queue {
            let Some(quantity) = floor(order.remaining.min(budget), self.precision)? else {
                continue;
            };
            let taken = quantity.as_decimal();
            budget = budget
                .checked_sub(taken)
                .context("trade budget underflow")?;
            let left = order
                .remaining
                .checked_sub(taken)
                .context("resting size underflow")?;
            fills.push((order, left, quantity));
        }

        if trade.ts_event > self.trade_event {
            self.trade_event = trade.ts_event;
            self.trade_ids.clear();
        }
        self.trade_ids.insert(trade.trade_id);

        let mut matches = Vec::with_capacity(fills.len());
        for (order, left, quantity) in fills {
            order.remaining = left;
            matches.push(Match {
                id: order.id,
                price: order.price,
                quantity,
                liquidity: LiquiditySide::Maker,
            });
        }
        self.resting.retain(|order| order.remaining > Decimal::ZERO);
        Ok(matches)
    }

    pub(crate) fn place(
        &mut self,
        order: &OrderAny,
        now: UnixNanos,
        max_age: Duration,
    ) -> Result<Option<Match>> {
        let id = order.client_order_id();
        ensure!(
            order.order_type() == OrderType::Limit,
            "{id}: only limit orders are matched"
        );
        ensure!(!order.is_reduce_only(), "{id}: reduce-only is not matched");
        ensure!(
            !order.is_quote_quantity() && order.display_qty().is_none(),
            "{id}: quote and display quantities are not matched"
        );
        let post_only = match order.time_in_force() {
            TimeInForce::Ioc if !order.is_post_only() => false,
            TimeInForce::Gtc if order.is_post_only() => true,
            tif => bail!(
                "{id}: {tif:?} with post_only={} is not matched",
                order.is_post_only()
            ),
        };
        let side = order.order_side();
        let price = order
            .price()
            .ok_or_else(|| anyhow!("{id}: limit without price"))?;
        ensure!(price.is_positive(), "{id}: non-positive price {price}");
        let leaves = order.leaves_qty();
        ensure!(leaves.is_positive(), "{id}: nothing left to place");
        ensure!(
            self.resting.iter().all(|resting| resting.id != id),
            "{id}: already resting"
        );
        let seq = self.next_seq()?;

        let precision = self.precision;
        let top = self.fresh(now, max_age)?;
        let (touch, shown) = match side {
            OrderSide::Buy => (top.ask, &mut top.ask_left),
            OrderSide::Sell => (top.bid, &mut top.bid_left),
        };
        let crosses = match side {
            OrderSide::Buy => price >= touch,
            OrderSide::Sell => price <= touch,
        };

        if post_only {
            ensure!(
                !crosses,
                "{id}: post-only {side:?} at {price} crosses {touch}"
            );
            self.seq = seq;
            self.resting.push(Resting {
                id,
                side,
                price,
                remaining: leaves.as_decimal(),
                since: now,
                seq,
            });
            return Ok(None);
        }

        if !crosses {
            return Ok(None);
        }
        let Some(quantity) = floor(leaves.as_decimal().min(*shown), precision)? else {
            return Ok(None);
        };
        *shown = shown
            .checked_sub(quantity.as_decimal())
            .context("shown size underflow")?;
        Ok(Some(Match {
            id,
            price: touch,
            quantity,
            liquidity: LiquiditySide::Taker,
        }))
    }

    pub(crate) fn modify(
        &mut self,
        id: ClientOrderId,
        price: Price,
        remaining: Quantity,
        now: UnixNanos,
        max_age: Duration,
    ) -> Result<()> {
        ensure!(price.is_positive(), "{id}: non-positive price {price}");
        ensure!(
            remaining.is_positive(),
            "{id}: non-positive size {remaining}"
        );
        let seq = self.next_seq()?;
        let side = self
            .resting
            .iter()
            .find(|order| order.id == id)
            .map(|order| order.side)
            .ok_or_else(|| anyhow!("{id}: not resting"))?;
        let top = self.fresh(now, max_age)?;
        let crosses = match side {
            OrderSide::Buy => price >= top.ask,
            OrderSide::Sell => price <= top.bid,
        };
        ensure!(
            !crosses,
            "{id}: post-only {side:?} modify to {price} crosses"
        );

        let order = self
            .resting
            .iter_mut()
            .find(|order| order.id == id)
            .ok_or_else(|| anyhow!("{id}: not resting"))?;
        order.price = price;
        order.remaining = remaining.as_decimal();
        order.since = now;
        order.seq = seq;
        self.seq = seq;
        Ok(())
    }

    pub(crate) fn cancel(&mut self, id: ClientOrderId) -> Result<()> {
        let before = self.resting.len();
        self.resting.retain(|order| order.id != id);
        ensure!(self.resting.len() < before, "{id}: not resting");
        Ok(())
    }

    fn next_seq(&self) -> Result<u64> {
        self.seq
            .checked_add(1)
            .context("priority sequence overflow")
    }

    fn fresh(&mut self, now: UnixNanos, max_age: Duration) -> Result<&mut Top> {
        let top = self.quote.as_mut().context("no usable quote")?;
        let age = now
            .as_u64()
            .checked_sub(top.ts_init.as_u64())
            .ok_or_else(|| anyhow!("quote at {} is after now {now}", top.ts_init))?;
        ensure!(
            u128::from(age) <= max_age.as_nanos(),
            "quote is stale: {age} ns old"
        );
        Ok(top)
    }
}

fn floor(value: Decimal, precision: u8) -> Result<Option<Quantity>> {
    let value = value.round_dp_with_strategy(u32::from(precision), RoundingStrategy::ToZero);
    if value <= Decimal::ZERO {
        return Ok(None);
    }
    Quantity::from_decimal_dp(value, precision)
        .map(Some)
        .map_err(|error| anyhow!("fill size {value}: {error}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use nautilus_model::{identifiers::InstrumentId, orders::OrderTestBuilder};

    const AGE: Duration = Duration::from_secs(1);

    fn id() -> InstrumentId {
        InstrumentId::from("ETH-PERP.MOSAIQ")
    }

    fn ns(value: u64) -> UnixNanos {
        UnixNanos::from(value)
    }

    fn quote(bid: &str, ask: &str, bid_size: &str, ask_size: &str, ts: u64) -> QuoteTick {
        QuoteTick {
            instrument_id: id(),
            bid_price: Price::from(bid),
            ask_price: Price::from(ask),
            bid_size: Quantity::from(bid_size),
            ask_size: Quantity::from(ask_size),
            ts_event: ns(ts),
            ts_init: ns(ts),
        }
    }

    fn trade(price: &str, size: &str, aggressor: AggressorSide, tid: &str, ts: u64) -> TradeTick {
        TradeTick {
            instrument_id: id(),
            price: Price::from(price),
            size: Quantity::from(size),
            aggressor_side: aggressor,
            trade_id: TradeId::from(tid),
            ts_event: ns(ts),
            ts_init: ns(ts),
        }
    }

    fn limit(cloid: &str, side: OrderSide, qty: &str, px: &str) -> OrderTestBuilder {
        let mut builder = OrderTestBuilder::new(OrderType::Limit);
        builder
            .instrument_id(id())
            .client_order_id(ClientOrderId::from(cloid))
            .side(side)
            .quantity(Quantity::from(qty))
            .price(Price::from(px));
        builder
    }

    fn ioc(cloid: &str, side: OrderSide, qty: &str, px: &str) -> OrderAny {
        limit(cloid, side, qty, px)
            .time_in_force(TimeInForce::Ioc)
            .build()
    }

    fn alo(cloid: &str, side: OrderSide, qty: &str, px: &str) -> OrderAny {
        limit(cloid, side, qty, px)
            .time_in_force(TimeInForce::Gtc)
            .post_only(true)
            .build()
    }

    fn sample() -> Book {
        let mut book = Book::new(3);
        book.quote(&quote("99.00", "101.00", "2.000", "1.500", 100))
            .unwrap();
        book
    }

    fn fills(matches: &[Match]) -> Vec<String> {
        matches
            .iter()
            .map(|m| format!("{} {} {}", m.id, m.price, m.quantity))
            .collect()
    }

    #[test]
    fn ioc_takes_shown_liquidity_once_per_quote() {
        let mut book = sample();
        let first = book
            .place(&ioc("A", OrderSide::Buy, "1.000", "102.00"), ns(150), AGE)
            .unwrap()
            .unwrap();
        assert_eq!(first.price, Price::from("101.00"));
        assert_eq!(first.quantity, Quantity::from("1.000"));
        assert_eq!(first.liquidity, LiquiditySide::Taker);

        book.quote(&quote("99.00", "101.00", "2.000", "1.500", 100))
            .unwrap();
        let second = book
            .place(&ioc("B", OrderSide::Buy, "1.000", "101.00"), ns(160), AGE)
            .unwrap()
            .unwrap();
        assert_eq!(second.quantity, Quantity::from("0.500"));
        assert!(
            book.place(&ioc("C", OrderSide::Buy, "1.000", "101.00"), ns(170), AGE)
                .unwrap()
                .is_none()
        );

        book.quote(&quote("99.00", "101.00", "2.000", "1.500", 180))
            .unwrap();
        let refreshed = book
            .place(&ioc("D", OrderSide::Buy, "1.000", "101.00"), ns(190), AGE)
            .unwrap()
            .unwrap();
        assert_eq!(refreshed.quantity, Quantity::from("1.000"));
    }

    #[test]
    fn ioc_without_cross_does_not_fill() {
        let mut book = sample();
        let order = ioc("A", OrderSide::Sell, "1.000", "99.01");
        assert!(book.place(&order, ns(150), AGE).unwrap().is_none());
        let order = ioc("B", OrderSide::Sell, "3.000", "98.00");
        let taken = book.place(&order, ns(150), AGE).unwrap().unwrap();
        assert_eq!(taken.price, Price::from("99.00"));
        assert_eq!(taken.quantity, Quantity::from("2.000"));
    }

    #[test]
    fn refuses_stale_future_and_unusable_quotes() {
        let order = ioc("A", OrderSide::Buy, "1.000", "102.00");
        let mut book = sample();
        assert!(book.place(&order, ns(50), AGE).is_err());
        assert!(book.place(&order, ns(100 + 1_000_000_001), AGE).is_err());
        assert!(book.place(&order, ns(100 + 1_000_000_000), AGE).is_ok());

        assert!(Book::new(3).place(&order, ns(150), AGE).is_err());

        for bad in [
            quote("101.00", "101.00", "1.000", "1.000", 200),
            quote("102.00", "101.00", "1.000", "1.000", 300),
            quote("99.00", "101.00", "0.000", "1.000", 400),
        ] {
            let mut fresh = sample();
            fresh.quote(&bad).unwrap();
            assert!(fresh.place(&order, ns(500), AGE).is_err());
        }
    }

    #[test]
    fn out_of_order_quote_is_refused_and_kept_out() {
        let mut book = sample();
        assert!(
            book.quote(&quote("90.00", "91.00", "5.000", "5.000", 99))
                .is_err()
        );
        let taken = book
            .place(&ioc("A", OrderSide::Buy, "1.000", "101.00"), ns(150), AGE)
            .unwrap()
            .unwrap();
        assert_eq!(taken.price, Price::from("101.00"));
    }

    #[test]
    fn refuses_unsupported_orders() {
        let mut book = sample();
        let market = OrderTestBuilder::new(OrderType::Market)
            .instrument_id(id())
            .side(OrderSide::Buy)
            .quantity(Quantity::from("1.000"))
            .build();
        let reduce = limit("R", OrderSide::Sell, "1.000", "98.00")
            .time_in_force(TimeInForce::Ioc)
            .reduce_only(true)
            .build();
        let plain_gtc = limit("G", OrderSide::Buy, "1.000", "98.00")
            .time_in_force(TimeInForce::Gtc)
            .build();
        let post_ioc = limit("P", OrderSide::Buy, "1.000", "98.00")
            .time_in_force(TimeInForce::Ioc)
            .post_only(true)
            .build();
        for order in [market, reduce, plain_gtc, post_ioc] {
            assert!(book.place(&order, ns(150), AGE).is_err());
        }
        assert!(book.resting.is_empty());
    }

    #[test]
    fn post_only_rests_and_fills_only_through() {
        let mut book = sample();
        assert!(
            book.place(&alo("X", OrderSide::Buy, "1.000", "101.00"), ns(150), AGE)
                .is_err()
        );
        book.place(&alo("A", OrderSide::Buy, "1.000", "100.00"), ns(150), AGE)
            .unwrap();
        assert!(
            book.place(&alo("A", OrderSide::Buy, "1.000", "99.00"), ns(150), AGE)
                .is_err()
        );

        book.quote(&quote("100.00", "100.50", "1.000", "1.000", 160))
            .unwrap();
        let cases = [
            trade("100.00", "5.000", AggressorSide::Sell, "1", 170),
            trade("99.00", "5.000", AggressorSide::Buy, "2", 171),
            trade("99.00", "5.000", AggressorSide::NoAggressor, "3", 172),
            trade("99.00", "5.000", AggressorSide::Sell, "4", 150),
        ];
        for print in cases {
            assert!(book.trade(&print).unwrap().is_empty());
        }
        let book_ts = book.trade_event;
        assert_eq!(book_ts, ns(172));

        let filled = book
            .trade(&trade("99.99", "0.400", AggressorSide::Sell, "5", 180))
            .unwrap();
        assert_eq!(fills(&filled), ["A 100.00 0.400"]);
        assert_eq!(filled[0].liquidity, LiquiditySide::Maker);
        let filled = book
            .trade(&trade("99.00", "5.000", AggressorSide::Sell, "6", 190))
            .unwrap();
        assert_eq!(fills(&filled), ["A 100.00 0.600"]);
        assert!(book.resting.is_empty());
    }

    #[test]
    fn priority_caps_and_partials() {
        let mut book = sample();
        for (cloid, qty, px) in [
            ("A", "1.000", "98.00"),
            ("B", "1.000", "98.50"),
            ("C", "1.000", "98.50"),
        ] {
            book.place(&alo(cloid, OrderSide::Buy, qty, px), ns(150), AGE)
                .unwrap();
        }
        book.place(&alo("S", OrderSide::Sell, "1.000", "102.00"), ns(150), AGE)
            .unwrap();

        let filled = book
            .trade(&trade("97.00", "2.500", AggressorSide::Sell, "1", 200))
            .unwrap();
        assert_eq!(
            fills(&filled),
            ["B 98.50 1.000", "C 98.50 1.000", "A 98.00 0.500",]
        );
        let filled = book
            .trade(&trade("102.50", "0.250", AggressorSide::Buy, "2", 210))
            .unwrap();
        assert_eq!(fills(&filled), ["S 102.00 0.250"]);
        assert_eq!(book.resting.len(), 2);
    }

    #[test]
    fn duplicate_and_out_of_order_prints_are_ignored() {
        let mut book = sample();
        book.place(&alo("A", OrderSide::Buy, "3.000", "98.00"), ns(150), AGE)
            .unwrap();
        let print = trade("97.00", "1.000", AggressorSide::Sell, "1", 200);
        assert_eq!(book.trade(&print).unwrap().len(), 1);
        assert!(book.trade(&print).unwrap().is_empty());
        let older = trade("97.00", "1.000", AggressorSide::Sell, "0", 199);
        assert!(book.trade(&older).unwrap().is_empty());
        let same_time = trade("97.00", "1.000", AggressorSide::Sell, "2", 200);
        assert_eq!(book.trade(&same_time).unwrap().len(), 1);
        assert_eq!(book.resting[0].remaining, Decimal::new(1, 0));
    }

    #[test]
    fn malformed_trade_changes_nothing() {
        let mut book = sample();
        book.place(&alo("A", OrderSide::Buy, "1.000", "98.00"), ns(150), AGE)
            .unwrap();
        let zero = trade("97.00", "0.000", AggressorSide::Sell, "1", 200);
        assert!(book.trade(&zero).is_err());
        assert_eq!(book.trade_event, UnixNanos::default());
        let good = trade("97.00", "1.000", AggressorSide::Sell, "1", 200);
        assert_eq!(book.trade(&good).unwrap().len(), 1);
    }

    #[test]
    fn modify_loses_priority_and_refuses_cross() {
        let mut book = sample();
        book.place(&alo("A", OrderSide::Buy, "1.000", "98.00"), ns(150), AGE)
            .unwrap();
        book.place(&alo("B", OrderSide::Buy, "1.000", "98.00"), ns(150), AGE)
            .unwrap();
        let a = ClientOrderId::from("A");
        assert!(
            book.modify(
                a,
                Price::from("101.00"),
                Quantity::from("1.000"),
                ns(160),
                AGE
            )
            .is_err()
        );
        assert!(
            book.modify(
                a,
                Price::from("98.00"),
                Quantity::from("1.000"),
                ns(50),
                AGE
            )
            .is_err()
        );
        book.modify(
            a,
            Price::from("98.00"),
            Quantity::from("0.500"),
            ns(160),
            AGE,
        )
        .unwrap();

        assert!(
            book.trade(&trade("97.00", "1.000", AggressorSide::Sell, "1", 160))
                .unwrap()
                .iter()
                .all(|m| m.id.as_str() == "B")
        );
        let filled = book
            .trade(&trade("97.00", "1.000", AggressorSide::Sell, "2", 170))
            .unwrap();
        assert_eq!(fills(&filled), ["A 98.00 0.500"]);

        book.place(&alo("C", OrderSide::Buy, "1.000", "98.00"), ns(180), AGE)
            .unwrap();
        book.cancel(ClientOrderId::from("C")).unwrap();
        assert!(book.cancel(ClientOrderId::from("C")).is_err());
        assert!(
            book.modify(
                ClientOrderId::from("C"),
                Price::from("98.00"),
                Quantity::from("1.000"),
                ns(180),
                AGE
            )
            .is_err()
        );
    }
}
