//! Subscribe to QFEX reference prices, funding and external bars. During replay,
//! compare each delivery with the corresponding row read from the catalog.

use std::{
    collections::{HashMap, VecDeque},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

use anyhow::Context;
use nautilus_common::{
    actor::{DataActor, DataActorConfig, DataActorCore},
    nautilus_actor,
};
use nautilus_model::{
    data::{Bar, BarType, Data, FundingRateUpdate, HasTsInit, IndexPriceUpdate, MarkPriceUpdate},
    identifiers::{ActorId, ClientId, InstrumentId},
};
use nautilus_persistence::backend::parquet::catalog::ParquetDataCatalog;
use nt_dex_qfex::QFEX;

pub(crate) fn read(catalog: &mut ParquetDataCatalog) -> anyhow::Result<Vec<Data>> {
    let marks = catalog.query::<MarkPriceUpdate>(None, None, None, None, None, true)?;
    let indexes = catalog.query::<IndexPriceUpdate>(None, None, None, None, None, true)?;
    let funding = catalog.funding_rates(None, None, None)?;
    let bars = catalog.bars(None, None, None)?;
    log::info!(
        "QFEX catalog contains {} marks, {} index prices, {} funding updates and {} bars",
        marks.len(),
        indexes.len(),
        funding.len(),
        bars.len()
    );
    Ok(marks
        .into_iter()
        .map(Data::MarkPrice)
        .chain(indexes.into_iter().map(Data::IndexPrice))
        .chain(funding.into_iter().map(Data::FundingRate))
        .chain(bars.into_iter().map(Data::Bar))
        .collect())
}

type ReplayQueues = HashMap<(InstrumentId, std::mem::Discriminant<Data>), VecDeque<Data>>;

#[derive(Debug)]
pub(crate) struct ReferenceFeeds {
    core: DataActorCore,
    ids: Vec<InstrumentId>,
    bars: Vec<BarType>,
    expected: Option<ReplayQueues>,
    verified: Arc<AtomicU64>,
}

nautilus_actor!(ReferenceFeeds);

impl ReferenceFeeds {
    pub(crate) fn new(ids: Vec<InstrumentId>, bars: Vec<BarType>) -> Self {
        Self {
            core: DataActorCore::new(DataActorConfig {
                actor_id: Some(ActorId::from("QFEX-REFERENCE")),
                log_events: false,
                log_commands: false,
            }),
            ids,
            bars,
            expected: None,
            verified: Arc::default(),
        }
    }

    pub(crate) fn replay(ids: Vec<InstrumentId>, rows: &[Data]) -> (Self, Arc<AtomicU64>) {
        let bars = rows
            .iter()
            .filter_map(|row| match row {
                Data::Bar(bar) => Some(bar.bar_type),
                _ => None,
            })
            .collect::<std::collections::BTreeSet<_>>();
        let mut actor = Self::new(ids, bars.into_iter().collect());
        let expected = actor.expected.get_or_insert_with(HashMap::new);
        for row in rows {
            expected
                .entry((row.instrument_id(), std::mem::discriminant(row)))
                .or_default()
                .push_back(row.clone());
        }
        let verified = Arc::clone(&actor.verified);
        (actor, verified)
    }

    fn client(&self) -> ClientId {
        self.ids.first().map_or_else(
            || ClientId::from(QFEX),
            |id| ClientId::new(id.venue.as_str()),
        )
    }

    fn check(&mut self, actual: &Data) -> anyhow::Result<()> {
        let Some(expected) = &mut self.expected else {
            return Ok(());
        };
        let row = expected
            .get_mut(&(actual.instrument_id(), std::mem::discriminant(actual)))
            .and_then(VecDeque::pop_front)
            .context("unexpected QFEX reference event during replay")?;
        let details_match = match (&row, actual) {
            (Data::MarkPrice(a), Data::MarkPrice(b)) => {
                a.ts_event == b.ts_event && a.value.precision == b.value.precision
            }
            (Data::IndexPrice(a), Data::IndexPrice(b)) => {
                a.ts_event == b.ts_event && a.value.precision == b.value.precision
            }
            (Data::FundingRate(a), Data::FundingRate(b)) => a.ts_event == b.ts_event,
            (Data::Bar(a), Data::Bar(b)) => {
                a.ts_event == b.ts_event
                    && a.open == b.open
                    && a.high == b.high
                    && a.low == b.low
                    && a.close == b.close
                    && a.volume == b.volume
            }
            _ => false,
        };
        anyhow::ensure!(
            row == *actual && row.ts_init() == actual.ts_init() && details_match,
            "QFEX replay differs: expected {row:?}, got {actual:?}"
        );
        self.verified.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
}

impl DataActor for ReferenceFeeds {
    fn on_start(&mut self) -> anyhow::Result<()> {
        let client = Some(self.client());
        self.subscribe_mark_prices(self.ids.clone(), client, None);
        self.subscribe_index_prices(self.ids.clone(), client, None);
        self.subscribe_funding_rates(self.ids.clone(), client, None);
        if !self.bars.is_empty() {
            self.subscribe_bars(self.bars.clone(), client, None);
        }
        Ok(())
    }

    fn on_stop(&mut self) -> anyhow::Result<()> {
        let client = Some(self.client());
        self.unsubscribe_mark_prices(self.ids.clone(), client, None);
        self.unsubscribe_index_prices(self.ids.clone(), client, None);
        self.unsubscribe_funding_rates(self.ids.clone(), client, None);
        if !self.bars.is_empty() {
            self.unsubscribe_bars(self.bars.clone(), client, None);
        }
        Ok(())
    }

    fn on_mark_price(&mut self, value: &MarkPriceUpdate) -> anyhow::Result<()> {
        self.check(&Data::MarkPrice(*value))
    }
    fn on_index_price(&mut self, value: &IndexPriceUpdate) -> anyhow::Result<()> {
        self.check(&Data::IndexPrice(*value))
    }
    fn on_funding_rate(&mut self, value: &FundingRateUpdate) -> anyhow::Result<()> {
        self.check(&Data::FundingRate(*value))
    }
    fn on_bar(&mut self, value: &Bar) -> anyhow::Result<()> {
        self.check(&Data::Bar(*value))
    }
}
