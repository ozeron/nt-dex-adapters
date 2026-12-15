//! Factory for registering the Omni market-data client with a live node.

use crate::{VARIATIONAL, config::VariationalDataClientConfig, data::VariationalDataClient};

nt_dex_support::data_client_factory!(
    VariationalDataClientFactory,
    VARIATIONAL,
    VariationalDataClientConfig,
    VariationalDataClient::new,
);
