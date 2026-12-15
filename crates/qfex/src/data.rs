//! Nautilus lifecycle, fresh instrument requests, and live subscription demand.
//! Each added demand gets a new generation, so the stream can tell a resubscribe from the
//! subscription it replaced even when both changes reach it in one update.

use std::{
    collections::HashMap,
    num::NonZeroUsize,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

use anyhow::Context;
use nautilus_common::{
    clients::DataClient,
    live::{get_runtime, runner::try_get_data_event_sender, sender::EventSender},
    messages::{
        DataEvent,
        data::{
            BarsResponse, BookResponse, DataResponse, FundingRatesResponse, RequestBars,
            RequestBookSnapshot, RequestFundingRates, RequestInstrument, RequestInstruments,
            SubscribeBookDeltas, SubscribeFundingRates, SubscribeIndexPrices, SubscribeMarkPrices,
            SubscribeQuotes, SubscribeTrades, UnsubscribeBookDeltas, UnsubscribeFundingRates,
            UnsubscribeIndexPrices, UnsubscribeMarkPrices, UnsubscribeQuotes, UnsubscribeTrades,
        },
    },
};
use nautilus_core::{UUID4, UnixNanos, time::get_atomic_clock_realtime};
use nautilus_model::{
    identifiers::{ClientId, InstrumentId, Venue},
    instruments::InstrumentAny,
};
use nt_dex_support::requests::{self, bounds, submit};
use nt_dex_support::session::Tasks;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;

use crate::{
    candles::CandleSubscriptions,
    common::venue,
    config::QfexDataClientConfig,
    http::QfexHttpClient,
    parse::{self, Channel, TickSpec},
    websocket::{Demand, Stream, Want},
};

#[derive(Debug)]
struct Session {
    candles: CandleSubscriptions,
    demand: watch::Sender<Demand>,
    generations: AtomicU64,
    tasks: Tasks,
}

#[derive(Debug)]
pub struct QfexDataClient {
    client_id: ClientId,
    config: QfexDataClientConfig,
    http: QfexHttpClient,
    sender: EventSender<DataEvent>,
    specs: Arc<HashMap<InstrumentId, TickSpec>>,
    session: Option<Session>,
}

impl QfexDataClient {
    pub fn new(client_id: ClientId, config: &QfexDataClientConfig) -> anyhow::Result<Self> {
        config.validate()?;
        Ok(Self {
            client_id,
            config: config.clone(),
            http: QfexHttpClient::new(&config.url_http, config.io_timeout_secs)?,
            sender: try_get_data_event_sender().context("Qfex requires a Nautilus data sender")?,
            specs: Arc::default(),
            session: None,
        })
    }

    fn session(&self) -> anyhow::Result<&Session> {
        self.session
            .as_ref()
            .filter(|s| s.tasks.running())
            .context("Qfex data client is disconnected")
    }

    fn add_demand(
        &self,
        ids: &[InstrumentId],
        kind: Channel,
        limit: Option<u16>,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(!ids.is_empty(), "Qfex subscription has no instruments");
        let session = self.session()?;
        {
            let desired = session.demand.borrow();
            for id in ids {
                anyhow::ensure!(
                    self.specs.contains_key(id),
                    "unknown or disabled Qfex instrument {id}"
                );
                anyhow::ensure!(
                    desired
                        .get(&(kind, *id))
                        .is_none_or(|active| active.limit == limit),
                    "Qfex book depth cannot change while subscribed for {id}"
                );
            }
        }
        session.demand.send_if_modified(|current| {
            let before = current.len();
            for &id in ids {
                current.entry((kind, id)).or_insert_with(|| Want {
                    limit,
                    generation: session.generations.fetch_add(1, Ordering::Relaxed),
                });
            }
            before != current.len()
        });
        Ok(())
    }

    fn remove_demand(&self, ids: &[InstrumentId], kind: Channel) -> anyhow::Result<()> {
        anyhow::ensure!(!ids.is_empty(), "Qfex subscription has no instruments");
        if !self.is_connected() {
            return Ok(());
        }
        self.session()?.demand.send_if_modified(|current| {
            let before = current.len();
            for id in ids {
                current.remove(&(kind, *id));
            }
            before != current.len()
        });
        Ok(())
    }

    fn response<Fut>(
        &self,
        request_id: UUID4,
        run: impl FnOnce(QfexHttpClient) -> Fut + Send + 'static,
    ) -> anyhow::Result<()>
    where
        Fut: Future<Output = anyhow::Result<DataResponse>> + Send,
    {
        let cancel = self.session()?.tasks.cancel.clone();
        submit(request_id, &self.sender, cancel, &self.http, run)
    }

    fn definitions(
        &self,
        request_id: UUID4,
        response: impl FnOnce(Vec<InstrumentAny>, UnixNanos) -> anyhow::Result<DataResponse>
        + Send
        + 'static,
    ) -> anyhow::Result<()> {
        let specs = self.specs.clone();
        let cancel = self.session()?.tasks.cancel.clone();
        self.response(request_id, move |http| async move {
            let definitions = http.instruments().await?;
            if !session_specs_match(&specs, &definitions) {
                cancel.cancel();
                anyhow::bail!("QFEX listings or increments changed; reconnect the data client to reload definitions");
            }
            response(definitions, now())
        })
    }
}

fn session_specs_match(
    current: &HashMap<InstrumentId, TickSpec>,
    definitions: &[InstrumentAny],
) -> bool {
    definitions.len() == current.len()
        && definitions.iter().all(|instrument| {
            let InstrumentAny::CryptoPerpetual(value) = instrument else {
                return false;
            };
            current.get(&value.id).is_some_and(|spec| {
                nt_dex_support::instruments::same_price(spec.tick, value.price_increment)
                    && nt_dex_support::instruments::same_size(spec.lot, value.size_increment)
            })
        })
}

fn now() -> UnixNanos {
    get_atomic_clock_realtime().get_time_ns()
}

#[async_trait::async_trait(?Send)]
impl DataClient for QfexDataClient {
    nt_dex_support::unsupported_subscriptions!(
        subscribe: SubscribeCustomData,
        subscribe_instruments: SubscribeInstruments,
        subscribe_instrument: SubscribeInstrument,
        subscribe_book_depth: SubscribeBookDepth,
        subscribe_instrument_status: SubscribeInstrumentStatus,
        subscribe_instrument_close: SubscribeInstrumentClose,
        subscribe_option_greeks: SubscribeOptionGreeks,
    );

    fn client_id(&self) -> ClientId {
        self.client_id
    }

    fn venue(&self) -> Option<Venue> {
        Some(venue())
    }

    fn start(&mut self) -> anyhow::Result<()> {
        Ok(())
    }

    fn stop(&mut self) -> anyhow::Result<()> {
        if let Some(session) = &self.session {
            session.tasks.cancel.cancel();
        }
        self.specs = Arc::default();
        Ok(())
    }

    fn reset(&mut self) -> anyhow::Result<()> {
        self.stop()
    }

    fn dispose(&mut self) -> anyhow::Result<()> {
        self.stop()
    }

    fn is_connected(&self) -> bool {
        !self.sender.is_closed() && self.session().is_ok()
    }

    fn is_disconnected(&self) -> bool {
        !self.is_connected()
    }

    async fn connect(&mut self) -> anyhow::Result<()> {
        if self.is_connected() {
            return Ok(());
        }
        self.disconnect().await?;
        anyhow::ensure!(!self.sender.is_closed(), "Qfex data receiver closed");
        let instruments = self
            .http
            .instruments()
            .await
            .context("load Qfex instruments")?;
        let specs = parse::specs(&instruments);
        let cancel = CancellationToken::new();
        let stream = Stream {
            config: self.config.clone(),
            instruments: specs.clone(),
            sender: self.sender.clone(),
            cancel: cancel.clone(),
        };
        let (demand, receiver) = watch::channel(Demand::new());
        let task = stream.connect_and_run(receiver).await?;
        for instrument in instruments {
            self.sender
                .send(DataEvent::Data(instrument.into()))
                .map_err(|_| anyhow::anyhow!("Qfex data receiver closed during bootstrap"))?;
        }
        log::info!("Loaded {} Qfex perpetual instruments", specs.len());
        self.specs = specs
            .into_values()
            .map(|spec| (spec.id, spec))
            .collect::<HashMap<_, _>>()
            .into();
        self.session = Some(Session {
            candles: CandleSubscriptions::default(),
            demand,
            generations: AtomicU64::new(0),
            tasks: Tasks::new(cancel, get_runtime().spawn(task), None),
        });
        Ok(())
    }

    async fn disconnect(&mut self) -> anyhow::Result<()> {
        self.stop()?;
        if let Some(session) = self.session.take() {
            session.tasks.shutdown().await?;
        }
        Ok(())
    }

    fn subscribe_bars(
        &mut self,
        cmd: nautilus_common::messages::data::SubscribeBars,
    ) -> anyhow::Result<()> {
        self.session()?;
        let session = self.session.as_mut().context("QFEX session disappeared")?;
        session.candles.subscribe(
            &cmd.bar_types,
            &self.specs,
            &self.http,
            &self.sender,
            &session.tasks.cancel,
            &self.config.quarantined,
        )
    }

    fn unsubscribe_bars(
        &mut self,
        cmd: &nautilus_common::messages::data::UnsubscribeBars,
    ) -> anyhow::Result<()> {
        if let Some(session) = self.session.as_mut() {
            session.candles.unsubscribe(&cmd.bar_types);
        }
        Ok(())
    }

    fn subscribe_trades(&mut self, cmd: SubscribeTrades) -> anyhow::Result<()> {
        self.add_demand(&cmd.instrument_ids, Channel::Trades, None)
    }

    fn unsubscribe_trades(&mut self, cmd: &UnsubscribeTrades) -> anyhow::Result<()> {
        self.remove_demand(&cmd.instrument_ids, Channel::Trades)
    }

    fn subscribe_quotes(&mut self, cmd: SubscribeQuotes) -> anyhow::Result<()> {
        self.add_demand(&cmd.instrument_ids, Channel::Quotes, None)
    }

    fn unsubscribe_quotes(&mut self, cmd: &UnsubscribeQuotes) -> anyhow::Result<()> {
        self.remove_demand(&cmd.instrument_ids, Channel::Quotes)
    }

    fn subscribe_mark_prices(&mut self, cmd: SubscribeMarkPrices) -> anyhow::Result<()> {
        self.add_demand(&cmd.instrument_ids, Channel::Mark, None)
    }

    fn unsubscribe_mark_prices(&mut self, cmd: &UnsubscribeMarkPrices) -> anyhow::Result<()> {
        self.remove_demand(&cmd.instrument_ids, Channel::Mark)
    }

    fn subscribe_index_prices(&mut self, cmd: SubscribeIndexPrices) -> anyhow::Result<()> {
        self.add_demand(&cmd.instrument_ids, Channel::Index, None)
    }

    fn unsubscribe_index_prices(&mut self, cmd: &UnsubscribeIndexPrices) -> anyhow::Result<()> {
        self.remove_demand(&cmd.instrument_ids, Channel::Index)
    }

    fn subscribe_funding_rates(&mut self, cmd: SubscribeFundingRates) -> anyhow::Result<()> {
        self.add_demand(&cmd.instrument_ids, Channel::Funding, None)
    }

    fn unsubscribe_funding_rates(&mut self, cmd: &UnsubscribeFundingRates) -> anyhow::Result<()> {
        self.remove_demand(&cmd.instrument_ids, Channel::Funding)
    }

    fn subscribe_book_deltas(&mut self, cmd: SubscribeBookDeltas) -> anyhow::Result<()> {
        nt_dex_support::subscriptions::require_l2(cmd.book_type)?;
        let limit = cmd.depth.map_or(20, NonZeroUsize::get);
        anyhow::ensure!(limit <= 20, "Qfex explicit depth is capped at 20 levels");
        self.add_demand(
            &cmd.instrument_ids,
            Channel::Depth,
            Some(u16::try_from(limit)?),
        )
    }

    fn unsubscribe_book_deltas(&mut self, cmd: &UnsubscribeBookDeltas) -> anyhow::Result<()> {
        self.remove_demand(&cmd.instrument_ids, Channel::Depth)
    }

    fn request_instruments(&self, request: RequestInstruments) -> anyhow::Result<()> {
        self.definitions(
            request.request_id,
            requests::instruments(request, self.client_id, venue())?,
        )
    }

    fn request_instrument(&self, request: RequestInstrument) -> anyhow::Result<()> {
        self.definitions(
            request.request_id,
            requests::instrument(request, self.client_id)?,
        )
    }

    fn request_book_snapshot(&self, request: RequestBookSnapshot) -> anyhow::Result<()> {
        let id = request.single_instrument_id()?;
        let spec = *self
            .specs
            .get(&id)
            .with_context(|| format!("unknown QFEX instrument {id}"))?;
        let depth = request.depth.map(NonZeroUsize::get);
        let client = request.client_id.unwrap_or(self.client_id);
        self.response(request.request_id, move |http| async move {
            let data = http.book(spec, depth).await?;
            Ok(DataResponse::Book(BookResponse::new(
                request.request_id,
                client,
                id,
                data,
                None,
                None,
                now(),
                request.params,
            )))
        })
    }

    fn request_funding_rates(&self, request: RequestFundingRates) -> anyhow::Result<()> {
        let id = request.single_instrument_id()?;
        let spec = *self
            .specs
            .get(&id)
            .with_context(|| format!("unknown QFEX instrument {id}"))?;
        let (start, end) = bounds(request.start, request.end)?;
        let limit = request.limit.map(NonZeroUsize::get);
        let client = request.client_id.unwrap_or(self.client_id);
        self.response(request.request_id, move |http| async move {
            let data = http.funding(spec, start, end, limit).await?;
            Ok(DataResponse::FundingRates(FundingRatesResponse::new(
                request.request_id,
                client,
                id,
                data,
                start,
                end,
                now(),
                request.params,
            )))
        })
    }

    fn request_bars(&self, request: RequestBars) -> anyhow::Result<()> {
        let bar_type = request.single_bar_type()?;
        crate::rest::bar_interval(bar_type)?;
        let id = bar_type.instrument_id();
        let spec = *self
            .specs
            .get(&id)
            .with_context(|| format!("unknown QFEX instrument {id}"))?;
        let (start, end) = bounds(request.start, request.end)?;
        let limit = request.limit.map(NonZeroUsize::get);
        let client = request.client_id.unwrap_or(self.client_id);
        self.response(request.request_id, move |http| async move {
            let data = http.bars(spec, bar_type, start, end, limit).await?;
            Ok(DataResponse::Bars(BarsResponse::new(
                request.request_id,
                client,
                bar_type,
                data,
                start,
                end,
                now(),
                request.params,
            )))
        })
    }
}
