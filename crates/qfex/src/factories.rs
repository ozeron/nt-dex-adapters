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

use crate::{QFEX, config::QfexDataClientConfig, data::QfexDataClient};

impl ClientConfig for QfexDataClientConfig {
    fn as_any(&self) -> &dyn Any {
        self
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct QfexDataClientFactory;

impl DataClientFactory for QfexDataClientFactory {
    fn create(
        &self,
        name: &str,
        config: &dyn ClientConfig,
        _cache: CacheView,
        _clock: Rc<RefCell<dyn Clock>>,
    ) -> anyhow::Result<Box<dyn DataClient>> {
        let config = config
            .as_any()
            .downcast_ref::<QfexDataClientConfig>()
            .context("expected QfexDataClientConfig")?;
        Ok(Box::new(QfexDataClient::new(ClientId::from(name), config)?))
    }

    fn name(&self) -> &'static str {
        QFEX
    }

    fn config_type(&self) -> &'static str {
        "QfexDataClientConfig"
    }
}
