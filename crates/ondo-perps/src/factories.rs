//! Opt-in public data factory for Nautilus `LiveNode`.

use crate::{ONDO_PERPS, config::OndoDataClientConfig, data::OndoDataClient};

nt_dex_support::data_client_factory!(
    OndoDataClientFactory,
    ONDO_PERPS,
    OndoDataClientConfig,
    OndoDataClient::new,
);
