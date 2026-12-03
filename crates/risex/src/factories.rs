//! Opt-in public data factory for Nautilus `LiveNode`.

use std::{any::Any, cell::RefCell, rc::Rc};

use anyhow::Context;
use nautilus_common::{
    cache::CacheView,
    clients::DataClient,
    clock::Clock,
    factories::{ClientConfig, DataClientFactory},
};
use nautilus_model::identifiers::ClientId;

use crate::{RISEX, config::RisexDataClientConfig, data::RisexDataClient};

impl ClientConfig for RisexDataClientConfig {
    fn as_any(&self) -> &dyn Any {
        self
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct RisexDataClientFactory;

impl DataClientFactory for RisexDataClientFactory {
    fn create(
        &self,
        name: &str,
        config: &dyn ClientConfig,
        _cache: CacheView,
        _clock: Rc<RefCell<dyn Clock>>,
    ) -> anyhow::Result<Box<dyn DataClient>> {
        let config = config
            .as_any()
            .downcast_ref::<RisexDataClientConfig>()
            .context("expected RisexDataClientConfig")?;
        Ok(Box::new(RisexDataClient::new(
            ClientId::from(name),
            config,
        )?))
    }

    fn name(&self) -> &'static str {
        RISEX
    }

    fn config_type(&self) -> &'static str {
        "RisexDataClientConfig"
    }
}
