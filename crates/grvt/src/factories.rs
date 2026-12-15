//! Opt-in public data factory for Nautilus `LiveNode`.

use crate::{GRVT, config::GrvtDataClientConfig, data::GrvtDataClient};

nt_dex_support::data_client_factory!(
    GrvtDataClientFactory,
    GRVT,
    GrvtDataClientConfig,
    GrvtDataClient::new,
);
