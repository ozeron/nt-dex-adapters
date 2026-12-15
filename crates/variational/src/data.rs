//! Nautilus data client lifecycle and mark subscriptions.

use anyhow::Context;
use nautilus_common::{
    clients::DataClient,
    live::{get_runtime, runner::try_get_data_event_sender, sender::EventSender},
    messages::{
        DataEvent,
        data::{SubscribeMarkPrices, UnsubscribeMarkPrices},
    },
};
use nautilus_model::identifiers::{ClientId, InstrumentId, Venue};
use tokio::{sync::watch, task::JoinHandle};

use crate::{
    Market, VARIATIONAL,
    common::Markets,
    config::{VariationalDataClientConfig, VariationalTransport},
    http::StatsClient,
    websocket::PricesClient,
};

#[derive(Debug)]
enum Source {
    WebSocket(PricesClient),
    Rest(Box<StatsClient>),
}

#[derive(Debug)]
struct Session {
    subscribed: watch::Sender<Markets>,
    task: JoinHandle<()>,
}

impl Session {
    fn cancel(&self) {
        self.subscribed.send_replace(Markets::new());
        self.task.abort();
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        self.cancel();
    }
}

#[derive(Debug)]
pub struct VariationalDataClient {
    client_id: ClientId,
    source: Source,
    sender: EventSender<DataEvent>,
    session: Option<Session>,
}

impl VariationalDataClient {
    pub fn new(client_id: ClientId, config: &VariationalDataClientConfig) -> anyhow::Result<Self> {
        Ok(Self {
            client_id,
            source: match config.transport {
                VariationalTransport::WebSocket => Source::WebSocket(PricesClient::new(config)?),
                VariationalTransport::Rest => Source::Rest(Box::new(StatsClient::new(config)?)),
            },
            sender: try_get_data_event_sender()
                .context("Omni data client requires a Nautilus event sender")?,
            session: None,
        })
    }

    fn set_subscription(&self, ids: &[InstrumentId], active: bool) -> anyhow::Result<()> {
        anyhow::ensure!(!ids.is_empty(), "Omni mark subscription has no instruments");
        let markets = ids
            .iter()
            .map(|id| {
                let market = Market::from_id(*id)
                    .with_context(|| format!("unsupported Omni instrument {id}"))?;
                anyhow::ensure!(
                    !matches!(self.source, Source::Rest(_)) || market == Market::Btc,
                    "Omni REST marks support only BTC-PERP, received {id}"
                );
                Ok(market)
            })
            .collect::<anyhow::Result<Markets>>()?;
        if self.is_disconnected() {
            anyhow::ensure!(!active, "Omni data client is disconnected");
            return Ok(());
        }
        let session = self.session.as_ref().context("Omni session is missing")?;
        session.subscribed.send_if_modified(|current| {
            let before = current.len();
            for market in markets {
                if active {
                    current.insert(market);
                } else {
                    current.remove(&market);
                }
            }
            current.len() != before
        });
        Ok(())
    }
}

#[async_trait::async_trait(?Send)]
impl DataClient for VariationalDataClient {
    nt_dex_support::unsupported_subscriptions!(
        subscribe: SubscribeCustomData,
        subscribe_instruments: SubscribeInstruments,
        subscribe_instrument: SubscribeInstrument,
        subscribe_book_deltas: SubscribeBookDeltas,
        subscribe_book_depth: SubscribeBookDepth,
        subscribe_quotes: SubscribeQuotes,
        subscribe_trades: SubscribeTrades,
        subscribe_index_prices: SubscribeIndexPrices,
        subscribe_funding_rates: SubscribeFundingRates,
        subscribe_bars: SubscribeBars,
        subscribe_instrument_status: SubscribeInstrumentStatus,
        subscribe_instrument_close: SubscribeInstrumentClose,
        subscribe_option_greeks: SubscribeOptionGreeks,
    );

    fn client_id(&self) -> ClientId {
        self.client_id
    }

    fn venue(&self) -> Option<Venue> {
        Some(Venue::new(VARIATIONAL))
    }

    fn start(&mut self) -> anyhow::Result<()> {
        Ok(())
    }

    fn stop(&mut self) -> anyhow::Result<()> {
        self.session = None;
        Ok(())
    }

    fn reset(&mut self) -> anyhow::Result<()> {
        self.stop()
    }

    fn dispose(&mut self) -> anyhow::Result<()> {
        self.stop()
    }

    fn is_connected(&self) -> bool {
        !self.sender.is_closed()
            && self
                .session
                .as_ref()
                .is_some_and(|session| !session.task.is_finished())
    }

    fn is_disconnected(&self) -> bool {
        !self.is_connected()
    }

    async fn connect(&mut self) -> anyhow::Result<()> {
        if self.is_connected() {
            return Ok(());
        }
        self.disconnect().await?;
        anyhow::ensure!(!self.sender.is_closed(), "Omni data receiver has closed");
        let (subscribed, demand) = watch::channel(Markets::new());
        let runtime = get_runtime();
        let task = match &self.source {
            Source::WebSocket(client) => runtime.spawn(
                client
                    .clone()
                    .connect_and_run(demand, self.sender.clone())
                    .await?,
            ),
            Source::Rest(http) => {
                http.verify_btc().await?;
                runtime.spawn(http.as_ref().clone().run(demand, self.sender.clone()))
            }
        };
        self.session = Some(Session { subscribed, task });
        Ok(())
    }

    async fn disconnect(&mut self) -> anyhow::Result<()> {
        if let Some(mut session) = self.session.take() {
            session.cancel();
            (&mut session.task).await.or_else(|error| {
                if error.is_cancelled() {
                    Ok(())
                } else {
                    Err(error)
                }
            })?;
        }
        Ok(())
    }

    fn subscribe_mark_prices(&mut self, cmd: SubscribeMarkPrices) -> anyhow::Result<()> {
        self.set_subscription(&cmd.instrument_ids, true)
    }

    fn unsubscribe_mark_prices(&mut self, cmd: &UnsubscribeMarkPrices) -> anyhow::Result<()> {
        self.set_subscription(&cmd.instrument_ids, false)
    }
}
