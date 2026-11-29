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

use crate::{TXFLOW, config::TxflowDataClientConfig, data::TxflowDataClient};

impl ClientConfig for TxflowDataClientConfig {
    fn as_any(&self) -> &dyn Any {
        self
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct TxflowDataClientFactory;

impl DataClientFactory for TxflowDataClientFactory {
    fn create(
        &self,
        name: &str,
        config: &dyn ClientConfig,
        _cache: CacheView,
        _clock: Rc<RefCell<dyn Clock>>,
    ) -> anyhow::Result<Box<dyn DataClient>> {
        let config = config
            .as_any()
            .downcast_ref::<TxflowDataClientConfig>()
            .context("expected TxflowDataClientConfig")?;
        Ok(Box::new(TxflowDataClient::new(
            ClientId::new_checked(name)?,
            config,
        )?))
    }

    fn name(&self) -> &'static str {
        TXFLOW
    }

    fn config_type(&self) -> &'static str {
        "TxflowDataClientConfig"
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nautilus_common::live::clock::LiveClock;

    #[test]
    fn invalid_factory_name_returns_an_error() {
        let result = TxflowDataClientFactory.create(
            "",
            &TxflowDataClientConfig::default(),
            CacheView::new(Rc::default()),
            Rc::new(RefCell::new(LiveClock::new(None))),
        );
        assert!(result.is_err());
    }
}
