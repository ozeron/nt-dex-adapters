//! Factory for registering the Omni market-data client with a live node.

use std::{any::Any, cell::RefCell, rc::Rc};

use anyhow::Context;
use nautilus_common::{
    cache::CacheView,
    clients::DataClient,
    clock::Clock,
    factories::{ClientConfig, DataClientFactory},
};
use nautilus_model::identifiers::ClientId;

use crate::{VARIATIONAL, config::VariationalDataClientConfig, data::VariationalDataClient};

impl ClientConfig for VariationalDataClientConfig {
    fn as_any(&self) -> &dyn Any {
        self
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct VariationalDataClientFactory;

impl DataClientFactory for VariationalDataClientFactory {
    fn create(
        &self,
        name: &str,
        config: &dyn ClientConfig,
        _cache: CacheView,
        _clock: Rc<RefCell<dyn Clock>>,
    ) -> anyhow::Result<Box<dyn DataClient>> {
        let config = config
            .as_any()
            .downcast_ref::<VariationalDataClientConfig>()
            .context("expected VariationalDataClientConfig")?;
        Ok(Box::new(VariationalDataClient::new(
            ClientId::from(name),
            config,
        )?))
    }

    fn name(&self) -> &'static str {
        VARIATIONAL
    }

    fn config_type(&self) -> &'static str {
        "VariationalDataClientConfig"
    }
}
