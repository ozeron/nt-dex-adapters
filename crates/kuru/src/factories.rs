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

use crate::{KURU, config::KuruDataClientConfig, data::KuruDataClient};

impl ClientConfig for KuruDataClientConfig {
    fn as_any(&self) -> &dyn Any {
        self
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct KuruDataClientFactory;

impl DataClientFactory for KuruDataClientFactory {
    fn create(
        &self,
        name: &str,
        config: &dyn ClientConfig,
        _cache: CacheView,
        _clock: Rc<RefCell<dyn Clock>>,
    ) -> anyhow::Result<Box<dyn DataClient>> {
        let config = config
            .as_any()
            .downcast_ref::<KuruDataClientConfig>()
            .context("expected KuruDataClientConfig")?;
        Ok(Box::new(KuruDataClient::new(ClientId::from(name), config)?))
    }

    fn name(&self) -> &'static str {
        KURU
    }

    fn config_type(&self) -> &'static str {
        "KuruDataClientConfig"
    }
}
