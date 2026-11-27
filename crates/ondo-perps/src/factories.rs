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

use crate::{ONDO_PERPS, config::OndoDataClientConfig, data::OndoDataClient};

impl ClientConfig for OndoDataClientConfig {
    fn as_any(&self) -> &dyn Any {
        self
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct OndoDataClientFactory;

impl DataClientFactory for OndoDataClientFactory {
    fn create(
        &self,
        name: &str,
        config: &dyn ClientConfig,
        _cache: CacheView,
        _clock: Rc<RefCell<dyn Clock>>,
    ) -> anyhow::Result<Box<dyn DataClient>> {
        let config = config
            .as_any()
            .downcast_ref::<OndoDataClientConfig>()
            .context("expected OndoDataClientConfig")?;
        Ok(Box::new(OndoDataClient::new(ClientId::from(name), config)?))
    }

    fn name(&self) -> &'static str {
        ONDO_PERPS
    }

    fn config_type(&self) -> &'static str {
        "OndoDataClientConfig"
    }
}
