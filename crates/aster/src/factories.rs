//! Factory for wiring the data client into a Nautilus node.

use crate::{common::ASTER, config::AsterDataClientConfig, data::AsterDataClient};

nt_dex_support::data_client_factory!(
    AsterDataClientFactory,
    ASTER,
    AsterDataClientConfig,
    |id, config| AsterDataClient::new(id, config.clone()),
);
