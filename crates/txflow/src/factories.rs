//! Opt-in public data factory for Nautilus `LiveNode`.

use crate::{TXFLOW, config::TxflowDataClientConfig, data::TxflowDataClient};

nt_dex_support::data_client_factory!(
    TxflowDataClientFactory,
    TXFLOW,
    TxflowDataClientConfig,
    TxflowDataClient::new,
);
