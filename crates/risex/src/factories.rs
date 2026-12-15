//! Opt-in public data factory for Nautilus `LiveNode`.

use crate::{RISEX, config::RisexDataClientConfig, data::RisexDataClient};

nt_dex_support::data_client_factory!(
    RisexDataClientFactory,
    RISEX,
    RisexDataClientConfig,
    RisexDataClient::new,
);
