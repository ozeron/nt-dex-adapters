//! Opt-in public data factory for Nautilus `LiveNode`.

use crate::{QFEX, config::QfexDataClientConfig, data::QfexDataClient};

nt_dex_support::data_client_factory!(
    QfexDataClientFactory,
    QFEX,
    QfexDataClientConfig,
    QfexDataClient::new,
);
