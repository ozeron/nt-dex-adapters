//! Opt-in Kuru per-level resting and AMM liquidity, in base units.
//! Subscribe with `level_detail_data_type(instrument_id)`. Extended periodic snapshots supply
//! all levels at 300 ms (up to the gateway maximum 200 per side); the shared replayable delta stream
//! supplies each changed level. `is_snapshot` distinguishes the two, and source block and view
//! identify tentative updates. `sequence` is the raw venue market sequence at that cut. Compact bootstraps have no split and are never fabricated.
//! No Arrow catalog encoding is registered.

use std::{fmt::Write, sync::Arc};

use crate::{common::MarketSpec, config::KuruView, parse::Update};
use anyhow::Context;
use nautilus_core::{Params, UnixNanos};
use nautilus_model::{
    custom_data,
    data::{CustomData, Data, DataType},
    enums::OrderSide,
    identifiers::InstrumentId,
    types::{Price, Quantity},
};

pub const LEVEL_DETAIL: &str = "KuruLevelDetail";

#[custom_data]
pub struct KuruLevelDetail {
    pub instrument_id: InstrumentId,
    pub side: OrderSide,
    pub price: Price,
    pub active: Quantity,
    pub passive: Quantity,
    pub active_orders: u32,
    pub sequence: u64,
    pub block_number: u64,
    pub block_id: String,
    pub view: String,
    pub is_snapshot: bool,
    pub ts_event: UnixNanos,
    pub ts_init: UnixNanos,
}

pub fn level_detail_data_type(instrument_id: InstrumentId) -> DataType {
    let _ = nautilus_model::data::ensure_custom_data_json_registered::<KuruLevelDetail>();
    DataType::new(
        LEVEL_DETAIL,
        Some(Params::new(
            [(
                "instrument_id".to_owned(),
                serde_json::Value::String(instrument_id.to_string()),
            )]
            .into(),
        )),
        Some(instrument_id.to_string()),
    )
}

pub(crate) fn subscription_id(data_type: &DataType) -> anyhow::Result<InstrumentId> {
    anyhow::ensure!(
        data_type.type_name() == LEVEL_DETAIL,
        "unsupported Kuru custom data type"
    );
    data_type
        .instrument_id()?
        .context("Kuru level detail requires instrument_id metadata")
}

pub(crate) struct DetailContext {
    pub spec: MarketSpec,
    pub sequence: u64,
    pub block: Option<(u64, [u8; 32])>,
    pub view: KuruView,
    pub snapshot: bool,
    pub received: UnixNanos,
}

impl DetailContext {
    pub(crate) fn data(&self, updates: &[Update]) -> anyhow::Result<Vec<Data>> {
        let (block_number, hash) = self.block.context("Kuru detail without source block")?;
        let mut block_id = String::with_capacity(66);
        block_id.push_str("0x");
        for byte in hash {
            write!(block_id, "{byte:02x}")?;
        }
        updates
            .iter()
            .map(|update| {
                let value = KuruLevelDetail::new(
                    self.spec.id,
                    update.side,
                    self.spec.price(update.level.price)?,
                    self.spec.size(update.liquidity.active)?,
                    self.spec.size(update.liquidity.passive)?,
                    update.liquidity.orders,
                    self.sequence,
                    block_number,
                    block_id.clone(),
                    self.view.suffix().to_owned(),
                    self.snapshot,
                    self.received,
                    self.received,
                );
                Ok(Data::Custom(CustomData::new(
                    Arc::new(value),
                    level_detail_data_type(self.spec.id),
                )))
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn subscription_requires_matching_type_and_instrument_metadata() -> anyhow::Result<()> {
        let id = crate::instrument_id("WETHUSDC")?;
        assert_eq!(subscription_id(&level_detail_data_type(id))?, id);
        assert!(subscription_id(&DataType::new(LEVEL_DETAIL, None, None)).is_err());
        assert!(subscription_id(&DataType::new("Other", None, None)).is_err());
        Ok(())
    }
}
