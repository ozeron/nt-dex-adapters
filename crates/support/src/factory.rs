//! Nautilus requires a local factory and `ClientConfig` implementation for each venue.
//! Leave the constructor visible at the call site and validate inputs before opening a client.

use nautilus_common::{clients::DataClient, factories::ClientConfig};
use nautilus_model::identifiers::ClientId;

pub fn create<C: ClientConfig + 'static, T: DataClient + 'static>(
    name: &str,
    config: &dyn ClientConfig,
    expected: &str,
    build: impl FnOnce(ClientId, &C) -> anyhow::Result<T>,
) -> anyhow::Result<Box<dyn DataClient>> {
    let id = ClientId::new_checked(name)?;
    let config = config
        .as_any()
        .downcast_ref::<C>()
        .ok_or_else(|| anyhow::anyhow!("expected {expected}"))?;
    Ok(Box::new(build(id, config)?))
}

#[macro_export]
macro_rules! data_client_factory {
    ($factory:ident, $venue:expr, $config:ident, $build:expr $(,)?) => {
        impl nautilus_common::factories::ClientConfig for $config {
            fn as_any(&self) -> &dyn std::any::Any {
                self
            }
        }

        #[derive(Clone, Copy, Debug, Default)]
        pub struct $factory;

        impl nautilus_common::factories::DataClientFactory for $factory {
            fn create(
                &self,
                name: &str,
                config: &dyn nautilus_common::factories::ClientConfig,
                _cache: nautilus_common::cache::CacheView,
                _clock: std::rc::Rc<std::cell::RefCell<dyn nautilus_common::clock::Clock>>,
            ) -> anyhow::Result<Box<dyn nautilus_common::clients::DataClient>> {
                $crate::factory::create::<$config, _>(name, config, self.config_type(), $build)
            }

            fn name(&self) -> &'static str {
                $venue
            }
            fn config_type(&self) -> &'static str {
                stringify!($config)
            }
        }

        #[cfg(test)]
        #[test]
        fn factory_checks_inputs_and_constructs_the_expected_client() -> anyhow::Result<()> {
            use nautilus_common::{
                cache::CacheView,
                factories::{ClientConfig, DataClientFactory},
                live::clock::LiveClock,
            };
            use std::{cell::RefCell, rc::Rc};

            #[derive(Debug)]
            struct WrongConfig;
            impl ClientConfig for WrongConfig {
                fn as_any(&self) -> &dyn std::any::Any {
                    self
                }
            }
            let create = |name: &str, config: &dyn ClientConfig| {
                $factory.create(
                    name,
                    config,
                    CacheView::new(Rc::default()),
                    Rc::new(RefCell::new(LiveClock::new(None))),
                )
            };
            assert!(create("", &$config::default()).is_err());
            assert!(
                create($venue, &WrongConfig)
                    .is_err_and(|e| e.to_string() == concat!("expected ", stringify!($config)))
            );
            let (events, _receiver) =
                tokio::sync::mpsc::unbounded_channel::<nautilus_common::messages::DataEvent>();
            nautilus_common::live::runner::replace_data_event_sender(events);
            let client = create($venue, &$config::default())?;
            assert_eq!(client.client_id().as_str(), $venue);
            assert!(client.is_disconnected());
            Ok(())
        }
    };
}
