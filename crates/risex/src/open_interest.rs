//! `RISEx` open interest as Nautilus custom data.
//! Nautilus has no native open interest type, so this follows the Binance adapter: subscribe with
//! `open_interest_data_type(instrument_id)` and receive `RisexOpenInterest` in `on_data`. The value
//! is the venue's open interest in base units from `/v1/markets`, stamped with the response's
//! `cached_at` second. The `arrow` feature adds the catalog encoding; only the node enables it.

use nautilus_core::{Params, UnixNanos};
use nautilus_model::{custom_data, data::DataType, identifiers::InstrumentId, types::Quantity};

pub const OPEN_INTEREST: &str = "RisexOpenInterest";

#[cfg_attr(feature = "arrow", nautilus_serialization::arrow_custom_data)]
#[custom_data]
pub struct RisexOpenInterest {
    pub instrument_id: InstrumentId,
    pub open_interest: Quantity,
    pub ts_event: UnixNanos,
    pub ts_init: UnixNanos,
}

pub fn open_interest_data_type(instrument_id: InstrumentId) -> DataType {
    let metadata = Params::new(
        [(
            "instrument_id".to_owned(),
            serde_json::Value::String(instrument_id.to_string()),
        )]
        .into(),
    );
    DataType::new(
        OPEN_INTEREST,
        Some(metadata),
        Some(instrument_id.to_string()),
    )
}

pub fn register_risex_custom_data() {
    #[cfg(feature = "arrow")]
    nautilus_serialization::ensure_custom_data_registered::<RisexOpenInterest>();
    let _ = nautilus_model::data::ensure_custom_data_json_registered::<RisexOpenInterest>();
}
