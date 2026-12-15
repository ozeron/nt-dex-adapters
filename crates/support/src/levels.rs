//! Exact conversion for positive grid-aligned values and full, ordered L2 snapshots.
//! Each adapter decodes its own displayed levels, including exceptions to the order grid.
//! The caller decides which wire messages replace the book and supplies both timestamps.
//!
//! `ChangedLevels` turns a stream of full snapshots from `snapshot` into the levels that
//! changed, for feeds that resend the whole displayed book on a timer. It compares each
//! snapshot with the last batch it returned for that instrument. Each changed batch deletes
//! every level that left the displayed book, updates sizes, then adds new prices, so replaying
//! the output rebuilds exactly the displayed top-N with no transient cross. A book that equals
//! the last one returns `None`. A full snapshot (Clear plus every level, `F_SNAPSHOT`) is
//! returned instead of a diff when nothing can be diffed safely:
//! - the first book for an instrument, and the first after `reset` (reconnect or socket handover);
//! - a new subscription token (any `Copy + Eq` value, `u64` by default): the caller changes it on
//!   each subscribe or depth change, so a resubscribe that never reached the venue still starts
//!   from a snapshot;
//! - a sequence or `ts_event` that does not move forward, which would make the diff order
//!   ambiguous (logged as a warning);
//! - a price or size precision change, because levels of different precision cannot be matched
//!   exactly (logged as a warning);
//! - a diff with at least as many rows as the snapshot, which costs more to store and replay.
//!
//! A batch that is not a full snapshot from `snapshot` is an error, never passed through.

use std::collections::{BTreeMap, HashMap};

use anyhow::Context;
use nautilus_core::UnixNanos;
use nautilus_model::{
    data::{BookOrder, OrderBookDelta, OrderBookDeltas},
    enums::{BookAction, OrderSide, RecordFlag},
    identifiers::InstrumentId,
    types::{Price, Quantity},
};
use rust_decimal::Decimal;

fn positive_multiple(value: Decimal, step: Decimal) -> bool {
    value > Decimal::ZERO
        && step > Decimal::ZERO
        && value
            .checked_rem(step)
            .is_some_and(|remainder| remainder.is_zero())
}

pub fn price_decimal(value: Decimal, tick: Price) -> anyhow::Result<Price> {
    anyhow::ensure!(
        positive_multiple(value, tick.as_decimal()),
        "price {value} is off tick {tick}"
    );
    Price::from_decimal_dp(value, tick.precision).context("invalid price")
}

pub fn size_decimal(value: Decimal, step: Quantity) -> anyhow::Result<Quantity> {
    anyhow::ensure!(
        positive_multiple(value, step.as_decimal()),
        "size {value} is off step {step}"
    );
    Quantity::from_decimal_dp(value, step.precision).context("invalid quantity")
}

pub fn price(value: &str, tick: Price) -> anyhow::Result<Price> {
    price_decimal(Decimal::from_str_exact(value)?, tick)
}

pub fn size(value: &str, step: Quantity) -> anyhow::Result<Quantity> {
    size_decimal(Decimal::from_str_exact(value)?, step)
}

pub fn size_or_zero(value: &str, step: Quantity) -> anyhow::Result<Quantity> {
    let decimal = Decimal::from_str_exact(value)?;
    if decimal.is_zero() {
        anyhow::ensure!(step.is_positive(), "invalid quantity step {step}");
        return Ok(Quantity::from_raw_checked(0, step.precision)?);
    }
    size_decimal(decimal, step)
}

#[expect(clippy::as_conversions, reason = "fieldless enum to its u8 repr")]
const F_SNAPSHOT: u8 = RecordFlag::F_SNAPSHOT as u8;
#[expect(clippy::as_conversions, reason = "fieldless enum to its u8 repr")]
const F_LAST: u8 = RecordFlag::F_LAST as u8;

pub fn snapshot<T>(
    id: InstrumentId,
    sequence: u64,
    event: UnixNanos,
    received: UnixNanos,
    bids: &[T],
    asks: &[T],
    decode: impl Fn(&T) -> anyhow::Result<(Price, Quantity)>,
) -> anyhow::Result<OrderBookDeltas> {
    let mut deltas = Vec::with_capacity(bids.len().saturating_add(asks.len()).saturating_add(1));
    let mut clear = OrderBookDelta::clear(id, sequence, event, received);
    clear.flags = F_SNAPSHOT;
    deltas.push(clear);
    let mut best_bid = None;
    for (side, levels) in [(OrderSide::Buy, bids), (OrderSide::Sell, asks)] {
        let mut previous = None;
        for level in levels {
            let (px, qty) = decode(level)?;
            if let Some(old) = previous {
                let ordered = if side == OrderSide::Buy {
                    px < old
                } else {
                    px > old
                };
                anyhow::ensure!(ordered, "unordered depth for {id}");
            } else if side == OrderSide::Buy {
                best_bid = Some(px);
            } else {
                anyhow::ensure!(
                    best_bid.is_none_or(|bid| bid < px),
                    "crossed depth for {id}"
                );
            }
            previous = Some(px);
            deltas.push(OrderBookDelta::new_checked(
                id,
                BookAction::Add,
                BookOrder::new(side, px, qty, 0),
                F_SNAPSHOT,
                sequence,
                event,
                received,
            )?);
        }
    }
    if let Some(last) = deltas.last_mut() {
        last.flags |= F_LAST;
    }
    OrderBookDeltas::new_checked(id, deltas)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Resend {
    FirstBook,
    NewSubscription,
    SequenceNotIncreasing,
    EventTimeRegressed,
    PrecisionChanged,
    DiffNotSmaller,
}

impl Resend {
    const fn unexpected(self) -> bool {
        matches!(
            self,
            Self::SequenceNotIncreasing | Self::EventTimeRegressed | Self::PrecisionChanged
        )
    }
}

#[derive(Debug)]
struct Displayed<K> {
    subscription: K,
    sequence: u64,
    ts_event: UnixNanos,
    precision: Option<(u8, u8)>,
    bids: BTreeMap<Price, Quantity>,
    asks: BTreeMap<Price, Quantity>,
}

impl<K: Copy + Eq> Displayed<K> {
    fn read(batch: &OrderBookDeltas, subscription: K) -> anyhow::Result<Self> {
        let id = batch.instrument_id;
        let (first, levels) = batch
            .deltas
            .split_first()
            .with_context(|| format!("empty book batch for {id}"))?;
        anyhow::ensure!(
            first.action == BookAction::Clear && first.flags & F_SNAPSHOT != 0,
            "book batch for {id} is not a full snapshot"
        );
        let mut displayed = Self {
            subscription,
            sequence: batch.sequence,
            ts_event: batch.ts_event,
            precision: None,
            bids: BTreeMap::new(),
            asks: BTreeMap::new(),
        };
        for (index, row) in batch.deltas.iter().enumerate() {
            let last = index.saturating_add(1) == batch.deltas.len();
            anyhow::ensure!(
                row.instrument_id == id
                    && row.sequence == batch.sequence
                    && row.ts_event == batch.ts_event
                    && row.ts_init == batch.ts_init
                    && row.flags & F_SNAPSHOT != 0
                    && (row.flags & F_LAST != 0) == last,
                "inconsistent snapshot row {index} for {id}"
            );
        }
        for row in levels {
            anyhow::ensure!(
                row.action == BookAction::Add,
                "snapshot for {id} has a {:?} level",
                row.action
            );
            let order = row.order;
            let precision = (order.price.precision, order.size.precision);
            anyhow::ensure!(
                *displayed.precision.get_or_insert(precision) == precision,
                "snapshot for {id} mixes precisions"
            );
            let side = match order.side {
                Some(OrderSide::Buy) => &mut displayed.bids,
                Some(OrderSide::Sell) => &mut displayed.asks,
                _ => anyhow::bail!("snapshot level for {id} has no side"),
            };
            anyhow::ensure!(
                side.insert(order.price, order.size).is_none(),
                "snapshot for {id} repeats price {}",
                order.price
            );
        }
        Ok(displayed)
    }

    fn diff(
        &self,
        next: &Self,
        batch: &OrderBookDeltas,
    ) -> anyhow::Result<Result<Vec<OrderBookDelta>, Resend>> {
        if let Some(resend) = self.resend(next) {
            return Ok(Err(resend));
        }
        let rows = self.changes(next, batch)?;
        Ok(if rows.len() < batch.deltas.len() {
            Ok(rows)
        } else {
            Err(Resend::DiffNotSmaller)
        })
    }

    fn resend(&self, next: &Self) -> Option<Resend> {
        if self.subscription != next.subscription {
            Some(Resend::NewSubscription)
        } else if next.sequence <= self.sequence {
            Some(Resend::SequenceNotIncreasing)
        } else if next.ts_event < self.ts_event {
            Some(Resend::EventTimeRegressed)
        } else if self
            .precision
            .zip(next.precision)
            .is_some_and(|(old, new)| old != new)
        {
            Some(Resend::PrecisionChanged)
        } else {
            None
        }
    }

    fn changes(&self, next: &Self, batch: &OrderBookDeltas) -> anyhow::Result<Vec<OrderBookDelta>> {
        let row = |action, side, price, size| {
            OrderBookDelta::new_checked(
                batch.instrument_id,
                action,
                BookOrder::new(side, price, size, 0),
                0,
                batch.sequence,
                batch.ts_event,
                batch.ts_init,
            )
        };
        let (mut deletes, mut updates, mut adds) = (Vec::new(), Vec::new(), Vec::new());
        for (side, old, new) in [
            (OrderSide::Buy, &self.bids, &next.bids),
            (OrderSide::Sell, &self.asks, &next.asks),
        ] {
            for (&price, &size) in old {
                if !new.contains_key(&price) {
                    deletes.push(row(
                        BookAction::Delete,
                        side,
                        price,
                        Quantity::zero(size.precision),
                    )?);
                }
            }
            for (&price, &size) in new {
                match old.get(&price) {
                    None => adds.push(row(BookAction::Add, side, price, size)?),
                    Some(prior)
                        if (prior.raw(), prior.precision) != (size.raw(), size.precision) =>
                    {
                        updates.push(row(BookAction::Update, side, price, size)?);
                    }
                    Some(_) => {}
                }
            }
        }
        deletes.append(&mut updates);
        deletes.append(&mut adds);
        if let Some(last) = deletes.last_mut() {
            last.flags |= F_LAST;
        }
        Ok(deletes)
    }
}

#[derive(Debug)]
pub struct ChangedLevels<K = u64> {
    books: HashMap<InstrumentId, Displayed<K>>,
}

impl<K> Default for ChangedLevels<K> {
    fn default() -> Self {
        Self {
            books: HashMap::new(),
        }
    }
}

impl<K: Copy + Eq> ChangedLevels<K> {
    pub fn reset(&mut self) {
        self.books.clear();
    }

    pub fn next(
        &mut self,
        snapshot: OrderBookDeltas,
        subscription: K,
    ) -> anyhow::Result<Option<OrderBookDeltas>> {
        let id = snapshot.instrument_id;
        let next = Displayed::read(&snapshot, subscription)?;
        let changed = match self.books.get(&id) {
            None => Err(Resend::FirstBook),
            Some(old) => old.diff(&next, &snapshot)?,
        };
        self.books.insert(id, next);
        match changed {
            Ok(rows) if rows.is_empty() => Ok(None),
            Ok(rows) => OrderBookDeltas::new_checked(id, rows).map(Some),
            Err(resend) => {
                if resend.unexpected() {
                    log::warn!("resending full {id} book: {resend:?}");
                }
                Ok(Some(snapshot))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use nautilus_model::{enums::BookType, orderbook::OrderBook};

    use super::*;

    #[test]
    fn exact_grid_never_rounds_a_positive_size_to_delete() -> anyhow::Result<()> {
        let tick = Price::from("0.250");
        let step = Quantity::from("0.10");
        assert_eq!(price("10.5000", tick)?.to_string(), "10.500");
        assert_eq!(size("0.300", step)?.to_string(), "0.30");
        assert_eq!(size_or_zero("0.000", step)?.to_string(), "0.00");
        assert!(price("10.51", tick).is_err());
        assert!(price("0", tick).is_err());
        assert!(price("1", Price::from("-0.1")).is_err());
        assert!(size("1", Quantity::from("0")).is_err());
        assert!(size_or_zero("0", Quantity::from("0")).is_err());
        assert!(size("0", step).is_err());
        assert!(size("-0.10", step).is_err());
        assert!(size_or_zero("0.04", step).is_err());
        assert!(size_or_zero("0.00000000000000000000000000001", step).is_err());
        Ok(())
    }

    fn batch(bids: &[&str], asks: &[&str]) -> anyhow::Result<OrderBookDeltas> {
        let reads = Cell::new(0_usize);
        let batch = snapshot(
            "BTC.TEST".parse()?,
            123,
            500.into(),
            499.into(),
            bids,
            asks,
            |raw| {
                reads.set(reads.get().saturating_add(1));
                Ok((price(raw, Price::from("0.10"))?, Quantity::from("1.000")))
            },
        )?;
        assert_eq!(reads.get(), bids.len().saturating_add(asks.len()));
        Ok(batch)
    }

    #[test]
    fn full_and_empty_snapshots_have_one_last_flag_and_keep_clocks() -> anyhow::Result<()> {
        for (bids, asks) in [
            (&[][..], &[][..]),
            (&["1"][..], &[][..]),
            (&[][..], &["2"][..]),
            (&["1.2", "1.1"][..], &["2", "3"][..]),
        ] {
            let data = batch(bids, asks)?;
            assert_eq!(
                data.deltas.len(),
                bids.len().saturating_add(asks.len()).saturating_add(1)
            );
            let mut prices = bids.iter().chain(asks);
            for (index, row) in data.deltas.iter().enumerate() {
                let last = index.saturating_add(1) == data.deltas.len();
                assert_eq!(
                    row.flags,
                    if last {
                        F_SNAPSHOT | F_LAST
                    } else {
                        F_SNAPSHOT
                    }
                );
                assert_eq!(row.sequence, 123);
                assert_eq!(row.ts_event, UnixNanos::from(500));
                assert_eq!(row.ts_init, UnixNanos::from(499));
                if index == 0 {
                    assert_eq!(row.action, BookAction::Clear);
                } else {
                    assert_eq!(row.action, BookAction::Add);
                    let wire_price = prices.next().context("missing wire level")?;
                    assert_eq!(row.order.price.raw(), Price::from(*wire_price).raw());
                    assert_eq!(row.order.size.raw(), Quantity::from("1.000").raw());
                    assert_eq!(
                        row.order.side,
                        Some(if index <= bids.len() {
                            OrderSide::Buy
                        } else {
                            OrderSide::Sell
                        })
                    );
                    assert_eq!(row.order.price.precision, 2);
                    assert_eq!(row.order.size.precision, 3);
                }
            }
        }
        Ok(())
    }

    #[test]
    fn rejects_locked_crossed_duplicate_and_inverted_levels() {
        for (bids, asks) in [
            (&["1"][..], &["1"][..]),
            (&["2"][..], &["1"][..]),
            (&["1", "1"][..], &[][..]),
            (&["1", "2"][..], &[][..]),
            (&[][..], &["2", "1"][..]),
            (&[][..], &["1", "1"][..]),
        ] {
            assert!(batch(bids, asks).is_err());
        }
    }

    type Ladder<'a> = (&'a [(&'a str, &'a str)], &'a [(&'a str, &'a str)]);

    fn full(sequence: u64, event: u64, book: Ladder<'_>) -> anyhow::Result<OrderBookDeltas> {
        snapshot(
            "BTC.TEST".parse()?,
            sequence,
            event.into(),
            event.saturating_add(7).into(),
            book.0,
            book.1,
            |&(px, qty)| Ok((Price::from(px), Quantity::from(qty))),
        )
    }

    fn book_of(batches: &[&OrderBookDeltas]) -> anyhow::Result<OrderBook> {
        let mut book = OrderBook::new("BTC.TEST".parse()?, BookType::L2_MBP);
        for batch in batches {
            book.apply_deltas(batch)?;
        }
        Ok(book)
    }

    fn levels(book: &OrderBook) -> Vec<(Option<OrderSide>, Price, Quantity)> {
        book.bids(None)
            .chain(book.asks(None))
            .flat_map(|level| {
                level
                    .iter()
                    .map(|order| (order.side, order.price, order.size))
            })
            .collect()
    }

    fn actions(batch: &OrderBookDeltas) -> Vec<(BookAction, String)> {
        batch
            .deltas
            .iter()
            .map(|row| (row.action, row.order.price.to_string()))
            .collect()
    }

    const BASE: Ladder<'static> = (
        &[("10.0", "1.0"), ("9.9", "2.0"), ("9.8", "3.0")],
        &[("10.1", "1.0"), ("10.2", "2.0"), ("10.3", "3.0")],
    );

    #[test]
    fn changed_levels_emit_only_differences_and_rebuild_the_snapshot() -> anyhow::Result<()> {
        let mut changes = ChangedLevels::default();
        let first = full(1, 100, BASE)?;
        assert_eq!(changes.next(first.clone(), 7)?.as_ref(), Some(&first));
        assert_eq!(changes.next(full(2, 100, BASE)?, 7)?, None);
        let moved: Ladder<'_> = (
            &[("10.0", "1.5"), ("9.9", "2.0"), ("9.7", "4.0")],
            &[("10.1", "1.0"), ("10.2", "2.0"), ("10.3", "3.0")],
        );
        let source = full(3, 101, moved)?;
        let diff = changes.next(source.clone(), 7)?.context("missing diff")?;
        assert_eq!(
            actions(&diff),
            [
                (BookAction::Delete, "9.8".to_owned()),
                (BookAction::Update, "10.0".to_owned()),
                (BookAction::Add, "9.7".to_owned()),
            ]
        );
        for (index, row) in diff.deltas.iter().enumerate() {
            let last = index.saturating_add(1) == diff.deltas.len();
            assert_eq!(row.flags, if last { F_LAST } else { 0 });
            assert_eq!(
                (row.sequence, row.ts_event, row.ts_init),
                (3, 101.into(), 108.into())
            );
        }
        assert_eq!(
            diff.deltas.first().map(|row| row.order.size.is_zero()),
            Some(true)
        );
        assert_eq!(
            levels(&book_of(&[&first, &diff])?),
            levels(&book_of(&[&source])?)
        );
        Ok(())
    }

    #[test]
    fn changed_levels_resend_full_books_when_a_diff_is_unsafe() -> anyhow::Result<()> {
        let one_bid: Ladder<'_> = (&[("10.0", "1.5")], &[]);
        let finer: Ladder<'_> = (&[("10.00", "1.5")], &[]);
        let shifted: Ladder<'_> = (
            &[("9.0", "1.0"), ("8.9", "2.0"), ("8.8", "3.0")],
            &[("9.1", "1.0"), ("9.2", "2.0"), ("9.3", "3.0")],
        );
        let mut changes = ChangedLevels::default();
        let resent = |changes: &mut ChangedLevels, batch: OrderBookDeltas, token| {
            let out = changes.next(batch.clone(), token)?;
            anyhow::Ok(out.as_ref() == Some(&batch))
        };
        assert!(resent(&mut changes, full(5, 100, BASE)?, 1)?);
        assert!(
            resent(&mut changes, full(6, 100, BASE)?, 2)?,
            "new subscription"
        );
        assert!(
            resent(&mut changes, full(6, 100, one_bid)?, 2)?,
            "repeated sequence"
        );
        assert!(resent(&mut changes, full(7, 99, BASE)?, 2)?, "older event");
        assert!(
            resent(&mut changes, full(8, 99, finer)?, 2)?,
            "new precision"
        );
        assert!(
            resent(&mut changes, full(9, 99, BASE)?, 2)?,
            "new precision"
        );
        assert!(
            resent(&mut changes, full(10, 99, shifted)?, 2)?,
            "diff not smaller"
        );
        changes.reset();
        assert!(
            resent(&mut changes, full(11, 99, shifted)?, 2)?,
            "after reset"
        );
        assert_eq!(changes.next(full(12, 99, shifted)?, 2)?, None);
        Ok(())
    }

    #[test]
    fn changed_levels_reject_batches_that_are_not_full_snapshots() -> anyhow::Result<()> {
        let mut changes = ChangedLevels::default();
        let good = full(1, 100, BASE)?;
        let mut no_clear = good.clone();
        no_clear.deltas.remove(0);
        let mut no_last = good.clone();
        for row in &mut no_last.deltas {
            row.flags = F_SNAPSHOT;
        }
        let mut update = good.clone();
        if let Some(row) = update.deltas.get_mut(1) {
            row.action = BookAction::Update;
        }
        let mut late = good.clone();
        if let Some(row) = late.deltas.get_mut(2) {
            row.ts_init = 1.into();
        }
        let mut repeated = good;
        if let Some(row) = repeated.deltas.get_mut(2) {
            row.order.price = Price::from("10.0");
        }
        for batch in [no_clear, no_last, update, late, repeated] {
            assert!(changes.next(batch, 1).is_err());
        }
        Ok(())
    }

    #[test]
    fn random_books_replay_to_each_displayed_snapshot() -> anyhow::Result<()> {
        let id: InstrumentId = "BTC.TEST".parse()?;
        let mut seed = 0x9E37_79B9_7F4A_7C15_u64;
        let mut draw = |bound: u64| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed % bound
        };
        let mut changes = ChangedLevels::default();
        let mut replayed = OrderBook::new(id, BookType::L2_MBP);
        let mut mid = 1_000_i64;
        let (mut rows_in, mut rows_out, mut empty) = (0_usize, 0_usize, 0_usize);
        for sequence in 1..=5_000_u64 {
            if draw(3) == 0 {
                mid = mid
                    .saturating_add(i64::try_from(draw(5))?)
                    .saturating_sub(2);
            }
            let mut sides = [Vec::new(), Vec::new()];
            for (index, levels) in sides.iter_mut().enumerate() {
                let depth = draw(6);
                let mut px = if index == 0 {
                    mid
                } else {
                    mid.saturating_add(1)
                };
                for _ in 0..depth {
                    let gap = i64::try_from(draw(2))?;
                    px = if index == 0 {
                        px.saturating_sub(gap)
                    } else {
                        px.saturating_add(gap)
                    };
                    if levels.last().is_some_and(|&(last, _)| last == px) || (px == 0 && index == 1)
                    {
                        px = if index == 0 {
                            px.saturating_sub(1)
                        } else {
                            px.saturating_add(1)
                        };
                    }
                    if px < 0 {
                        break;
                    }
                    levels.push((px, i64::try_from(draw(3))?.saturating_add(1)));
                }
            }
            let [bids, asks] = sides;
            let source = snapshot(
                id,
                sequence,
                sequence.into(),
                sequence.into(),
                &bids,
                &asks,
                |&(px, qty)| {
                    Ok((
                        Price::new(f64::from(i32::try_from(px)?) / 10.0, 1),
                        Quantity::new(f64::from(i32::try_from(qty)?), 0),
                    ))
                },
            )?;
            rows_in = rows_in.saturating_add(source.deltas.len());
            match changes.next(source.clone(), 1)? {
                Some(out) => {
                    rows_out = rows_out.saturating_add(out.deltas.len());
                    replayed.apply_deltas(&out)?;
                }
                None => empty = empty.saturating_add(1),
            }
            let mut expected = OrderBook::new(id, BookType::L2_MBP);
            expected.apply_deltas(&source)?;
            assert_eq!(levels(&replayed), levels(&expected), "sequence {sequence}");
        }
        assert!(
            empty > 0 && rows_out < rows_in,
            "{empty} {rows_out} {rows_in}"
        );
        Ok(())
    }
}
