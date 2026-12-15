//! Subscribe to QFEX reference prices, funding and external bars. During replay,
//! compare each delivery with the corresponding row read from the catalog.

use crate::replay::Expected;
use nautilus_common::{
    actor::{DataActor, DataActorConfig, DataActorCore},
    nautilus_actor,
};
use nautilus_model::{
    data::{Bar, BarType, DataRef, FundingRateUpdate, IndexPriceUpdate, MarkPriceUpdate},
    identifiers::{ActorId, ClientId, InstrumentId},
};
use nt_dex_qfex::QFEX;

#[derive(Debug)]
pub(crate) struct ReferenceFeeds {
    core: DataActorCore,
    ids: Vec<InstrumentId>,
    bars: Vec<BarType>,
    expected: Option<Expected>,
}

nautilus_actor!(ReferenceFeeds);

impl ReferenceFeeds {
    pub(crate) fn new(
        ids: Vec<InstrumentId>,
        bars: Vec<BarType>,
        expected: Option<Expected>,
    ) -> Self {
        Self {
            core: DataActorCore::new(DataActorConfig {
                actor_id: Some(ActorId::from("QFEX-REFERENCE")),
                log_events: false,
                log_commands: false,
            }),
            ids,
            bars,
            expected,
        }
    }

    fn check(&self, row: DataRef<'_>) -> anyhow::Result<()> {
        if let Some(expected) = &self.expected {
            expected.check(row)?;
        }
        Ok(())
    }
}

impl DataActor for ReferenceFeeds {
    fn on_start(&mut self) -> anyhow::Result<()> {
        let client = Some(ClientId::from(QFEX));
        self.subscribe_mark_prices(self.ids.clone(), client, None);
        self.subscribe_index_prices(self.ids.clone(), client, None);
        self.subscribe_funding_rates(self.ids.clone(), client, None);
        if !self.bars.is_empty() {
            self.subscribe_bars(self.bars.clone(), client, None);
        }
        Ok(())
    }

    fn on_stop(&mut self) -> anyhow::Result<()> {
        let client = Some(ClientId::from(QFEX));
        self.unsubscribe_mark_prices(self.ids.clone(), client, None);
        self.unsubscribe_index_prices(self.ids.clone(), client, None);
        self.unsubscribe_funding_rates(self.ids.clone(), client, None);
        if !self.bars.is_empty() {
            self.unsubscribe_bars(self.bars.clone(), client, None);
        }
        Ok(())
    }

    fn on_mark_price(&mut self, value: &MarkPriceUpdate) -> anyhow::Result<()> {
        self.check(DataRef::MarkPrice(value))
    }
    fn on_index_price(&mut self, value: &IndexPriceUpdate) -> anyhow::Result<()> {
        self.check(DataRef::IndexPrice(value))
    }
    fn on_funding_rate(&mut self, value: &FundingRateUpdate) -> anyhow::Result<()> {
        self.check(DataRef::FundingRate(value))
    }
    fn on_bar(&mut self, value: &Bar) -> anyhow::Result<()> {
        self.check(DataRef::Bar(value))
    }
}
