//! Live public market data for the paper example, one native perpetual at a time.
//!
//! The feed drives the native `NautilusTrader` Lighter or Hyperliquid data client
//! on mainnet through the `DataClient` trait. It routes client events into a
//! private channel by replacing the thread-local data event sender, so connect
//! the feed on the thread that awaits it. Connecting loads the venue's native
//! instrument metadata and subscribes to BBO quotes and trades. `next` yields
//! only quotes and trades for the selected instrument.
//!
//! The feed uses public unauthenticated endpoints only. Lighter data clients
//! ignore credentials. The Hyperliquid data client reads its private key from
//! the environment when one is set, so the feed refuses to start while that
//! variable is present. The caller installs the rustls crypto provider and
//! applies timeouts. Subscription failures are logged by the native clients
//! and surface here as silence, so wrap `next` in a timeout.

use anyhow::Context;
use nautilus_common::{
    clients::DataClient,
    live::runner::replace_data_event_sender,
    messages::{
        DataEvent,
        data::{SubscribeQuotes, SubscribeTrades},
    },
};
use nautilus_core::{UUID4, time::get_atomic_clock_realtime};
use nautilus_hyperliquid::{
    HyperliquidDataClient, HyperliquidDataClientConfig,
    common::{
        consts::HYPERLIQUID_VENUE, credential::credential_env_vars, enums::HyperliquidEnvironment,
    },
};
use nautilus_lighter::{
    common::consts::LIGHTER_VENUE, config::LighterDataClientConfig, data::LighterDataClient,
};
use nautilus_model::{
    data::Data,
    identifiers::{ClientId, InstrumentId},
    instruments::{Instrument, InstrumentAny},
};
use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};

pub(super) struct Feed {
    pub(super) instrument: InstrumentAny,
    id: InstrumentId,
    client: Box<dyn DataClient>,
    events: UnboundedReceiver<DataEvent>,
}

impl Feed {
    pub(super) async fn connect(id: InstrumentId) -> anyhow::Result<Self> {
        let (sender, mut events) = unbounded_channel::<DataEvent>();
        replace_data_event_sender(sender);
        let mut client = data_client(id)?;

        match open(client.as_mut(), &mut events, id).await {
            Ok(instrument) => Ok(Self {
                instrument,
                id,
                client,
                events,
            }),
            Err(e) => {
                if let Err(close_error) = client.disconnect().await {
                    log::warn!(
                        "Failed to disconnect {}: {close_error:?}",
                        client.client_id()
                    );
                }
                Err(e)
            }
        }
    }

    pub(super) async fn next(&mut self) -> anyhow::Result<Data> {
        loop {
            let event = self
                .events
                .recv()
                .await
                .context("data client event channel closed")?;

            match event {
                DataEvent::Data(Data::Quote(quote)) if quote.instrument_id == self.id => {
                    return Ok(Data::Quote(quote));
                }
                DataEvent::Data(Data::Trade(trade)) if trade.instrument_id == self.id => {
                    return Ok(Data::Trade(trade));
                }
                _ => {}
            }
        }
    }

    pub(super) async fn close(&mut self) -> anyhow::Result<()> {
        self.client
            .disconnect()
            .await
            .with_context(|| format!("failed to disconnect {}", self.client.client_id()))
    }
}

fn data_client(id: InstrumentId) -> anyhow::Result<Box<dyn DataClient>> {
    if id.venue == *LIGHTER_VENUE {
        let config = LighterDataClientConfig {
            update_instruments_interval_mins: 0,
            ..LighterDataClientConfig::default()
        };
        let client = LighterDataClient::new(ClientId::new("PAPER-LIGHTER"), config)?;
        return Ok(Box::new(client));
    }

    if id.venue == *HYPERLIQUID_VENUE {
        let (key_var, _) = credential_env_vars(HyperliquidEnvironment::Mainnet);
        anyhow::ensure!(
            std::env::var_os(key_var).is_none(),
            "unset {key_var}: the paper feed uses public Hyperliquid data only",
        );
        let config = HyperliquidDataClientConfig {
            environment: HyperliquidEnvironment::Mainnet,
            update_instruments_interval_mins: 0,
            ..HyperliquidDataClientConfig::default()
        };
        let client = HyperliquidDataClient::new(ClientId::new("PAPER-HYPERLIQUID"), config)?;
        return Ok(Box::new(client));
    }

    anyhow::bail!("unsupported venue for {id}: expected LIGHTER or HYPERLIQUID")
}

async fn open(
    client: &mut dyn DataClient,
    events: &mut UnboundedReceiver<DataEvent>,
    id: InstrumentId,
) -> anyhow::Result<InstrumentAny> {
    client.start()?;
    client
        .connect()
        .await
        .with_context(|| format!("failed to connect {}", client.client_id()))?;

    let mut instrument = None;
    let mut loaded = 0_usize;
    while let Ok(event) = events.try_recv() {
        if let DataEvent::Data(Data::Instrument(candidate)) = event {
            loaded = loaded.saturating_add(1);
            if candidate.id() == id {
                instrument = Some(*candidate);
            }
        }
    }
    let instrument = instrument
        .with_context(|| format!("{id} not found among {loaded} instruments from the venue"))?;

    let client_id = Some(client.client_id());
    let ts_init = get_atomic_clock_realtime().get_time_ns();
    client.subscribe_quotes(SubscribeQuotes::new(
        id,
        client_id,
        None,
        UUID4::new(),
        ts_init,
        None,
        None,
    ))?;
    client.subscribe_trades(SubscribeTrades::new(
        id,
        client_id,
        None,
        UUID4::new(),
        ts_init,
        None,
        None,
    ))?;

    Ok(instrument)
}
