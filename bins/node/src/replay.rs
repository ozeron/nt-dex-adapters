//! Data-only backtests and windowed catalog verification.
//! Scan actual rows in chunks to discover instruments, bar types and occupied UTC windows.
//! Each window gives the engine and verifier views of the same typed batches. One actor
//! survives the entire replay, and venue book checks retain state between windows.
//! Rows in a book event must share a receipt timestamp, so a valid batch cannot straddle
//! two inclusive, non-overlapping windows.
//! Nautilus requires L2 matching data for each market from its first active window.
//! For mixed or late-starting depth the simulated venue uses L1. Independent L2
//! validation and exact book delivery checks still cover every recorded batch.

use std::{
    cell::RefCell,
    collections::{BTreeMap, BTreeSet, HashMap},
    rc::Rc,
};

use anyhow::Context;
use nautilus_backtest::{
    config::{BacktestEngineConfig, SimulatedVenueConfig},
    engine::BacktestEngine,
};
use nautilus_core::{UnixNanos, datetime::NANOSECONDS_IN_MINUTE};
use nautilus_execution::models::fee::{FeeModelAny, MakerTakerFeeModel};
use nautilus_model::{
    data::{
        BarType, DataBatch, DataRef, HasTsInit, NautilusDataType, OrderBookDelta, OrderBookDeltas,
    },
    enums::{AccountType, BookAction, BookType, OmsType},
    identifiers::{InstrumentId, Venue},
    instruments::{Instrument, InstrumentAny},
    types::{Currency, Money},
};
use nautilus_persistence::{
    backend::parquet::catalog::ParquetDataCatalog,
    catalog::{traits::CatalogReader, types::CatalogQuery},
};

pub(crate) const WINDOW_NS: u64 = 15 * NANOSECONDS_IN_MINUTE;
pub(crate) const CHUNK_ROWS: usize = 10_000;

pub(crate) fn engine(
    venue: &str,
    book_type: BookType,
    instruments: &[InstrumentAny],
) -> anyhow::Result<BacktestEngine> {
    let mut engine = BacktestEngine::new(BacktestEngineConfig::builder().build())?;
    engine.add_venue(
        SimulatedVenueConfig::builder()
            .venue(Venue::new(venue))
            .oms_type(OmsType::Netting)
            .account_type(AccountType::Margin)
            .book_type(book_type)
            .starting_balances(vec![Money::new(1_000_000.0, Currency::USD())])
            .fee_model(FeeModelAny::MakerTaker(MakerTakerFeeModel::zero()).into())
            .trade_execution(false)
            .bar_execution(false)
            .build()?,
    )?;
    for instrument in instruments {
        engine.add_instrument(instrument)?;
    }
    Ok(engine)
}

pub(crate) fn definitions(
    catalog: &mut ParquetDataCatalog,
    ids: &BTreeSet<InstrumentId>,
) -> anyhow::Result<Vec<InstrumentAny>> {
    let instruments: Vec<_> = catalog
        .query_instruments(None)?
        .into_iter()
        .filter(|item| ids.contains(&item.id()))
        .collect();
    let found: BTreeSet<_> = instruments.iter().map(Instrument::id).collect();
    anyhow::ensure!(
        &found == ids && instruments.len() == ids.len(),
        "missing or repeated instrument definitions for {ids:?}"
    );
    Ok(instruments)
}

#[derive(Default)]
struct Frames(HashMap<InstrumentId, Vec<OrderBookDelta>>);

impl Frames {
    fn push(&mut self, row: OrderBookDelta) -> anyhow::Result<Option<OrderBookDeltas>> {
        let id = row.instrument_id;
        let batch = self.0.entry(id).or_default();
        if let Some(first) = batch.first() {
            anyhow::ensure!(
                row.sequence == first.sequence
                    && row.ts_event == first.ts_event
                    && row.ts_init == first.ts_init
                    && row.action != BookAction::Clear,
                "incomplete book batch for {id} before sequence {}",
                row.sequence
            );
        }
        batch.push(row);
        if row.flags & crate::F_LAST == 0 {
            return Ok(None);
        }
        Ok(Some(OrderBookDeltas::new_checked(
            id,
            std::mem::take(batch),
        )?))
    }

    fn finish(self) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.0.values().all(Vec::is_empty),
            "incomplete book batch in catalog"
        );
        Ok(())
    }
}

pub(crate) fn batches(rows: &[OrderBookDelta]) -> anyhow::Result<Vec<OrderBookDeltas>> {
    let mut frames = Frames::default();
    let mut result = Vec::new();
    for &row in rows {
        if let Some(book) = frames.push(row)? {
            result.push(book);
        }
    }
    frames.finish()?;
    Ok(result)
}

pub(crate) fn scan_catalog(
    catalog: &mut ParquetDataCatalog,
    streams: &[NautilusDataType],
    mut visit: impl FnMut(DataRef<'_>) -> anyhow::Result<()>,
) -> anyhow::Result<()> {
    let mut frames = Frames::default();
    for stream in streams {
        let query = CatalogQuery::new(stream.clone());
        let mut session = catalog.query_batch_session(&query, Some(CHUNK_ROWS))?;
        while let Some(batch) = session.next_batch()? {
            for index in 0..batch.len() {
                let row = batch.get(index).context("invalid catalog batch")?;
                if let DataRef::BookDelta(delta) = row {
                    if let Some(book) = frames.push(*delta)? {
                        visit(DataRef::BookDeltas(&book))?;
                    }
                } else {
                    visit(row)?;
                }
            }
        }
    }
    frames.finish()
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Order {
    PerStream,
    Publication,
}

#[derive(Clone, Debug)]
pub(crate) struct Expected(Rc<RefCell<Deliveries>>);

#[derive(Debug)]
struct Deliveries {
    streams: Vec<(DataBatch, usize)>,
    order: Order,
    previous: Option<UnixNanos>,
    failed: bool,
}

impl Expected {
    pub(crate) fn new(order: Order) -> Self {
        Self(Rc::new(RefCell::new(Deliveries {
            streams: Vec::new(),
            order,
            previous: None,
            failed: false,
        })))
    }

    pub(crate) fn add(&self, batch: DataBatch) {
        self.0.borrow_mut().streams.push((batch, 0));
    }

    pub(crate) fn check(&self, actual: DataRef<'_>) -> anyhow::Result<()> {
        let mut state = self.0.borrow_mut();
        let result = state.compare(actual);
        state.failed |= result.is_err();
        result
    }

    pub(crate) fn finish_window(&self) -> anyhow::Result<()> {
        let mut state = self.0.borrow_mut();
        anyhow::ensure!(!state.failed, "catalog replay delivery mismatch");
        for (batch, consumed) in state.streams.drain(..) {
            anyhow::ensure!(
                consumed == batch.len(),
                "replay delivered {consumed} of {} {}",
                batch.len(),
                batch.data_type_name()
            );
        }
        Ok(())
    }
}

impl Deliveries {
    fn compare(&mut self, actual: DataRef<'_>) -> anyhow::Result<()> {
        let strict = self.order == Order::Publication;
        let (expected, index) = self
            .streams
            .iter_mut()
            .filter_map(|(batch, index)| Some((batch.get(*index)?, index)))
            .filter(|(row, _)| {
                strict || std::mem::discriminant(row) == std::mem::discriminant(&actual)
            })
            .min_by_key(|(row, _)| row.ts_init())
            .context("unexpected event during replay")?;
        anyhow::ensure!(
            !strict || self.previous.is_none_or(|ts| ts < actual.ts_init()),
            "catalog timestamps are tied or regress, publication order cannot be verified"
        );
        anyhow::ensure!(
            same_detail(expected, actual),
            "replay differs: expected {expected:?}, got {actual:?}"
        );
        *index = index.saturating_add(1);
        self.previous = Some(actual.ts_init());
        Ok(())
    }
}

pub(crate) fn same_detail(left: DataRef<'_>, right: DataRef<'_>) -> bool {
    if left.ts_init() != right.ts_init() {
        return false;
    }
    match (left, right) {
        (DataRef::Trade(a), DataRef::Trade(b)) => {
            a == b && a.price.precision == b.price.precision && a.size.precision == b.size.precision
        }
        (DataRef::Quote(a), DataRef::Quote(b)) => {
            a == b
                && a.bid_price.precision == b.bid_price.precision
                && a.ask_price.precision == b.ask_price.precision
                && a.bid_size.precision == b.bid_size.precision
                && a.ask_size.precision == b.ask_size.precision
        }
        (DataRef::BookDeltas(a), DataRef::BookDeltas(b)) => {
            a.instrument_id == b.instrument_id
                && a.ts_event == b.ts_event
                && a.sequence == b.sequence
                && a.flags == b.flags
                && a.deltas.len() == b.deltas.len()
                && a.deltas.iter().zip(&b.deltas).all(|(x, y)| {
                    x == y
                        && x.order.side == y.order.side
                        && x.order.price.precision == y.order.price.precision
                        && x.order.price == y.order.price
                        && x.order.size == y.order.size
                        && x.order.size.precision == y.order.size.precision
                })
        }
        (DataRef::MarkPrice(a), DataRef::MarkPrice(b)) => {
            a == b && a.value.precision == b.value.precision
        }
        (DataRef::IndexPrice(a), DataRef::IndexPrice(b)) => {
            a == b && a.value.precision == b.value.precision
        }
        (DataRef::FundingRate(a), DataRef::FundingRate(b)) => {
            a == b && a.ts_event == b.ts_event && a.rate.scale() == b.rate.scale()
        }
        (DataRef::Bar(a), DataRef::Bar(b)) => {
            a == b
                && a.open.precision == b.open.precision
                && a.high.precision == b.high.precision
                && a.low.precision == b.low.precision
                && a.close.precision == b.close.precision
                && a.volume.precision == b.volume.precision
        }
        _ => false,
    }
}

#[derive(Debug, Default)]
struct Scan {
    first: BTreeMap<InstrumentId, u64>,
    first_book: BTreeMap<InstrumentId, u64>,
    bars: BTreeSet<BarType>,
    windows: BTreeMap<u64, usize>,
}

impl Scan {
    fn read(
        catalog: &mut ParquetDataCatalog,
        venue: &str,
        streams: &[NautilusDataType],
    ) -> anyhow::Result<Self> {
        let mut scan = Self::default();
        scan_catalog(catalog, streams, |row| {
            let id = row.instrument_id();
            anyhow::ensure!(
                id.venue.as_str() == venue,
                "catalog mixes venues: {id} in {venue} replay"
            );
            let ts = row.ts_init().as_u64();
            let from = ts.saturating_sub(ts % WINDOW_NS);
            let earlier = |first: &mut u64| *first = (*first).min(from);
            scan.first.entry(id).and_modify(earlier).or_insert(from);
            match row {
                DataRef::Bar(bar) => {
                    scan.bars.insert(bar.bar_type);
                }
                DataRef::BookDeltas(_) => {
                    scan.first_book
                        .entry(id)
                        .and_modify(earlier)
                        .or_insert(from);
                }
                _ => {}
            }
            let count = scan.windows.entry(from).or_default();
            *count = count.saturating_add(1);
            Ok(())
        })?;
        anyhow::ensure!(!scan.first.is_empty(), "catalog has no {venue} data");
        Ok(scan)
    }
}

#[derive(Debug)]
pub(crate) struct Replay {
    pub(crate) engine: BacktestEngine,
    pub(crate) ids: Vec<InstrumentId>,
    pub(crate) book_ids: BTreeSet<InstrumentId>,
    pub(crate) bars: Vec<BarType>,
    pub(crate) expected: Expected,
    catalog: ParquetDataCatalog,
    streams: &'static [NautilusDataType],
    windows: BTreeMap<u64, usize>,
}

impl Replay {
    pub(crate) fn open(
        dir: &str,
        venue: &str,
        streams: &'static [NautilusDataType],
        order: Order,
    ) -> anyhow::Result<Self> {
        let mut catalog = crate::open_catalog(dir);
        let scan = Scan::read(&mut catalog, venue, streams)?;
        let instruments = definitions(&mut catalog, &scan.first.keys().copied().collect())?;
        let book_type = if scan.first_book == scan.first {
            BookType::L2_MBP
        } else {
            BookType::L1_MBP
        };
        Ok(Self {
            engine: engine(venue, book_type, &instruments)?,
            ids: scan.first.into_keys().collect(),
            book_ids: scan.first_book.into_keys().collect(),
            bars: scan.bars.into_iter().collect(),
            expected: Expected::new(order),
            catalog,
            streams,
            windows: scan.windows,
        })
    }

    pub(crate) fn run(
        mut self,
        mut check: impl FnMut(&OrderBookDeltas) -> anyhow::Result<()>,
    ) -> anyhow::Result<usize> {
        let mut total = 0_usize;
        for (from, wanted) in self.windows {
            let mut rows = 0_usize;
            let to = from.saturating_add(WINDOW_NS - 1);
            for stream in self.streams {
                let mut query = CatalogQuery::new(stream.clone());
                query.start = Some(from.into());
                query.end = Some(to.into());
                let batch = self.catalog.query_batch(&query)?;
                if batch.is_empty() {
                    continue;
                }
                let batch = if let DataBatch::BookDelta(rows) = batch {
                    let books = batches(&rows)?;
                    for book in &books {
                        check(book)?;
                    }
                    DataBatch::BookDeltas(books.into())
                } else {
                    batch
                };
                rows = rows.saturating_add(batch.len());
                self.engine
                    .add_data_batch(batch.clone(), None, true, true)?;
                self.expected.add(batch);
            }
            anyhow::ensure!(
                rows == wanted,
                "catalog window at {from} yielded {rows} rows, expected {wanted}"
            );
            total = total.saturating_add(rows);
            self.engine.run(None, None, None, true)?;
            self.engine.clear_data();
            self.expected.finish_window()?;
        }
        self.engine.end()?;
        self.expected.finish_window()?;
        Ok(total)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nautilus_model::{
        data::{Bar, BookOrder, Data, MarkPriceUpdate},
        enums::OrderSide,
        types::{Price, Quantity},
    };

    #[derive(serde::Deserialize)]
    struct Capture {
        raw: String,
    }

    fn txflow_catalog(dir: &str, bid: &str, edge: u64) -> anyhow::Result<()> {
        let capture: Capture = serde_json::from_str(
            include_str!("../../../crates/txflow/test_data/perpMeta.jsonl")
                .lines()
                .next()
                .context("missing TxFlow fixture")?,
        )?;
        let (definitions, _) = nt_dex_txflow::parse::instruments(capture.raw.as_bytes(), 1.into())?;
        let id = nt_dex_txflow::instrument_id("BTC-USDC")?;
        let instrument = definitions
            .into_iter()
            .find(|item| item.id() == id)
            .context("BTC definition")?;
        let catalog = crate::open_catalog(dir);
        catalog.write_instruments(vec![instrument])?;
        let before = UnixNanos::from(edge.saturating_sub(1));
        let after = UnixNanos::from(edge);
        let mut clear = OrderBookDelta::clear(id, 1, before, before);
        clear.flags &= !crate::F_LAST;
        let level = |side, price: &str, seq, time| {
            OrderBookDelta::new_checked(
                id,
                BookAction::Update,
                BookOrder::new(side, Price::from(price), Quantity::from("1.0000"), 0),
                crate::F_LAST,
                seq,
                time,
                time,
            )
        };
        let ask = level(OrderSide::Sell, "100.0", 1, before)?;
        let bid = level(OrderSide::Buy, bid, 2, after)?;
        catalog.write_data_enum(
            &[
                Data::BookDelta(clear),
                Data::BookDelta(ask),
                Data::BookDelta(bid),
            ],
            None,
            None,
            None,
        )?;
        let mark = MarkPriceUpdate::new(
            id,
            Price::from("100.0"),
            before,
            edge.saturating_add(1).into(),
        );
        catalog.write_data_enum(&[Data::MarkPrice(mark)], None, None, None)?;
        Ok(())
    }

    #[test]
    fn replay_carries_last_book_and_sequence_across_windows() -> anyhow::Result<()> {
        let temp = tempfile::tempdir()?;
        let dir = temp.path().to_str().context("catalog path")?;
        txflow_catalog(dir, "99.0", WINDOW_NS)?;
        crate::txflow::replay(dir)
    }

    #[test]
    fn replay_handles_a_reference_window_before_the_initial_book() -> anyhow::Result<()> {
        let temp = tempfile::tempdir()?;
        let dir = temp.path().to_str().context("catalog path")?;
        txflow_catalog(dir, "99.0", 2 * WINDOW_NS)?;
        let mark = MarkPriceUpdate::new(
            nt_dex_txflow::instrument_id("BTC-USDC")?,
            Price::from("99.0"),
            1.into(),
            (WINDOW_NS - 1).into(),
        );
        crate::open_catalog(dir).write_data_enum(&[Data::MarkPrice(mark)], None, None, None)?;
        crate::txflow::replay(dir)
    }

    #[test]
    fn replay_detects_a_cross_against_the_previous_window() -> anyhow::Result<()> {
        let temp = tempfile::tempdir()?;
        let dir = temp.path().to_str().context("catalog path")?;
        txflow_catalog(dir, "101.0", WINDOW_NS)?;
        let error = crate::txflow::replay(dir)
            .err()
            .context("crossed book passed")?;
        assert!(error.to_string().contains("crossed"), "{error:#}");
        Ok(())
    }

    #[test]
    fn qfex_subscribes_to_bars_first_seen_in_a_later_window() -> anyhow::Result<()> {
        let temp = tempfile::tempdir()?;
        let dir = temp.path().to_str().context("catalog path")?;
        let catalog = crate::open_catalog(dir);
        let capture: Capture = serde_json::from_str(
            include_str!("../../../crates/qfex/test_data/refdata-US500-USD.jsonl")
                .lines()
                .next()
                .context("missing QFEX fixture")?,
        )?;
        let instruments = nt_dex_qfex::parse::instruments(capture.raw.as_bytes(), 1.into())?;
        let id = nt_dex_qfex::instrument_id("US500-USD")?;
        catalog.write_instruments(instruments)?;
        let mark = MarkPriceUpdate::new(id, Price::from("99.0"), 1.into(), 2.into());
        let bar = Bar::new(
            format!("{id}-1-MINUTE-LAST-EXTERNAL").parse()?,
            Price::from("99.0"),
            Price::from("101.0"),
            Price::from("98.0"),
            Price::from("100.0"),
            Quantity::from("1.00000000"),
            WINDOW_NS.into(),
            WINDOW_NS.into(),
        );
        catalog.write_data_enum(&[Data::MarkPrice(mark), Data::Bar(bar)], None, None, None)?;
        crate::qfex::replay(dir)
    }

    #[test]
    fn scan_rejects_mixed_venues_and_missing_market_definitions() -> anyhow::Result<()> {
        let temp = tempfile::tempdir()?;
        let dir = temp.path().to_str().context("catalog path")?;
        let mut catalog = crate::open_catalog(dir);
        let mark = |id| {
            Data::MarkPrice(MarkPriceUpdate::new(
                id,
                Price::from("10"),
                1.into(),
                2.into(),
            ))
        };
        let btc = nt_dex_txflow::instrument_id("BTC-USDC")?;
        let other = nt_dex_qfex::instrument_id("US500-USD")?;
        catalog.write_data_enum(&[mark(btc), mark(other)], None, None, None)?;
        let error = Scan::read(
            &mut catalog,
            nt_dex_txflow::TXFLOW,
            &[NautilusDataType::MarkPriceUpdate],
        )
        .err()
        .context("mixed venues passed")?;
        assert!(error.to_string().contains("mixes venues"));
        assert!(definitions(&mut catalog, &BTreeSet::from([btc])).is_err());
        Ok(())
    }

    #[test]
    fn incomplete_batch_and_missing_market_deliveries_fail() -> anyhow::Result<()> {
        let btc = nt_dex_txflow::instrument_id("BTC-USDC")?;
        let eth = nt_dex_txflow::instrument_id("ETH-USDC")?;
        let mut clear = OrderBookDelta::clear(btc, 10, 1.into(), (WINDOW_NS - 1).into());
        clear.flags &= !crate::F_LAST;
        assert!(batches(&[clear]).is_err());
        let marks =
            [btc, eth].map(|id| MarkPriceUpdate::new(id, Price::from("10"), 1.into(), 2.into()));
        let expected = Expected::new(Order::PerStream);
        expected.add(DataBatch::MarkPrice(marks.to_vec().into()));
        expected.check(DataRef::MarkPrice(
            marks.first().context("missing test mark")?,
        ))?;
        assert!(expected.finish_window().is_err());
        Ok(())
    }
}
