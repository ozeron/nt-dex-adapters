//! Nautilus lifecycle, live subscription demand, polled listings and REST requests.
//! Quotes are derived from the streamed book, so subscribing to quotes also subscribes the
//! venue's `orderbook` channel. The venue streams the full book, which serves any requested depth;
//! the data engine passes the depth of `subscribe_book_at_interval` through to the deltas.
//! Instrument status comes from the `system` channel and from listing changes. Open interest is
//! custom data (`open_interest_data_type`), published from the polled market list. Closed bars
//! are polled from REST; `request_funding_rates` returns settled hourly rates. An instrument
//! request applies the fresh listings like a poll: new and changed definitions are published.
//! Requested trades, bars and funding rates carry `ts_init = ts_event`: the data engine trims a
//! response to its bounds by `ts_init`, which a receive time would put after any past end.

use std::{num::NonZeroUsize, sync::Arc, time::Duration};

use anyhow::Context;
use nautilus_common::{
    clients::DataClient,
    live::{get_runtime, runner::try_get_data_event_sender, sender::EventSender},
    messages::{
        DataEvent,
        data::{
            BarsResponse, BookResponse, DataRequestFailed, DataResponse, FundingRatesResponse,
            InstrumentResponse, InstrumentsResponse, RequestBars, RequestBookSnapshot,
            RequestFundingRates, RequestInstrument, RequestInstruments, RequestTrades,
            SubscribeBars, SubscribeBookDeltas, SubscribeCustomData, SubscribeFundingRates,
            SubscribeIndexPrices, SubscribeInstrumentStatus, SubscribeMarkPrices, SubscribeQuotes,
            SubscribeTrades, TradesResponse, UnsubscribeBars, UnsubscribeBookDeltas,
            UnsubscribeCustomData, UnsubscribeFundingRates, UnsubscribeIndexPrices,
            UnsubscribeInstrumentStatus, UnsubscribeMarkPrices, UnsubscribeQuotes,
            UnsubscribeTrades,
        },
    },
};
use nautilus_core::{
    UUID4, UnixNanos, datetime::datetime_to_unix_nanos, time::get_atomic_clock_realtime,
};
use nautilus_model::{
    enums::BookType,
    identifiers::{ClientId, InstrumentId, Venue},
    instruments::{Instrument, InstrumentAny},
};
use tokio::{sync::watch, task::JoinHandle, time::timeout};
use tokio_util::sync::CancellationToken;

use crate::{
    candles::CandleSubscriptions,
    common::venue,
    config::RisexDataClientConfig,
    http::RisexHttpClient,
    listings::Registry,
    open_interest::{OPEN_INTEREST, register_risex_custom_data},
    parse::{Channel, MarketSpec},
    websocket::{Demand, Stream},
};

const DEFAULT_TRADE_WINDOW_NS: u64 = 3_600_000_000_000;

#[derive(Debug)]
struct Session {
    demand: watch::Sender<Demand>,
    registry: Arc<Registry>,
    candles: CandleSubscriptions,
    cancel: CancellationToken,
    task: JoinHandle<()>,
    poller: JoinHandle<()>,
}

impl Drop for Session {
    fn drop(&mut self) {
        self.cancel.cancel();
        self.task.abort();
        self.poller.abort();
    }
}

#[derive(Debug)]
pub struct RisexDataClient {
    client_id: ClientId,
    config: RisexDataClientConfig,
    http: RisexHttpClient,
    sender: EventSender<DataEvent>,
    session: Option<Session>,
}

impl RisexDataClient {
    pub fn new(client_id: ClientId, config: &RisexDataClientConfig) -> anyhow::Result<Self> {
        config.validate()?;
        register_risex_custom_data();
        Ok(Self {
            client_id,
            config: config.clone(),
            http: RisexHttpClient::new(&config.url_http, config.io_timeout_secs)?,
            sender: try_get_data_event_sender().context("RISEx requires a Nautilus data sender")?,
            session: None,
        })
    }

    fn session(&self) -> anyhow::Result<&Session> {
        self.session
            .as_ref()
            .filter(|s| !s.task.is_finished() && !s.cancel.is_cancelled())
            .context("RISEx data client is disconnected")
    }

    fn spec(&self, id: InstrumentId) -> anyhow::Result<MarketSpec> {
        self.session()?
            .registry
            .markets
            .borrow()
            .find(id)
            .with_context(|| format!("unknown or inactive RISEx instrument {id}"))
    }

    fn refresh_listings(&self) -> anyhow::Result<()> {
        let session = self.session()?;
        let registry = Arc::clone(&session.registry);
        let cancel = session.cancel.clone();
        let http = self.http.clone();
        get_runtime().spawn(async move {
            let result = tokio::select! {
                () = cancel.cancelled() => return,
                result = http.market_snapshot() => result,
            };
            if let Err(error) = result.and_then(|snapshot| registry.apply(&snapshot).map(|_| ())) {
                log::warn!("RISEx market refresh failed: {error:#}");
            }
        });
        Ok(())
    }

    fn interest_ids(cmd_type: &nautilus_model::data::DataType) -> anyhow::Result<InstrumentId> {
        anyhow::ensure!(
            cmd_type.type_name() == OPEN_INTEREST,
            "unsupported RISEx custom data {}",
            cmd_type.type_name()
        );
        cmd_type
            .instrument_id()?
            .context("RISEx open interest needs instrument_id metadata")
    }

    fn add_demand(&self, ids: &[InstrumentId], kind: Channel) -> anyhow::Result<()> {
        anyhow::ensure!(!ids.is_empty(), "RISEx subscription has no instruments");
        let session = self.session()?;
        for id in ids {
            self.spec(*id)?;
        }
        session.demand.send_if_modified(|current| {
            let before = current.len();
            current.extend(ids.iter().map(|id| (kind, *id)));
            before != current.len()
        });
        Ok(())
    }

    fn remove_demand(&self, ids: &[InstrumentId], kind: Channel) -> anyhow::Result<()> {
        anyhow::ensure!(!ids.is_empty(), "RISEx subscription has no instruments");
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

    fn response<F, Fut>(&self, request_id: UUID4, run: F) -> anyhow::Result<()>
    where
        F: FnOnce(RisexHttpClient) -> Fut + Send + 'static,
        Fut: Future<Output = anyhow::Result<DataResponse>> + Send,
    {
        let cancel = self.session()?.cancel.clone();
        let http = self.http.clone();
        let sender = self.sender.clone();
        get_runtime().spawn(async move {
            let result = tokio::select! {
                biased;
                () = cancel.cancelled() => Err(anyhow::anyhow!("RISEx session disconnected")),
                result = run(http) => result,
            };
            let event = match result {
                Ok(response) => DataEvent::Response(response),
                Err(error) => DataEvent::RequestFailed(DataRequestFailed {
                    request_id,
                    reason: format!("{error:#}"),
                    response: None,
                }),
            };
            if let Err(error) = sender.send(event) {
                log::warn!("could not deliver RISEx request {request_id}: {error}");
            }
        });
        Ok(())
    }

    fn definitions(
        &self,
        request_id: UUID4,
        response: impl FnOnce(Vec<InstrumentAny>, UnixNanos) -> anyhow::Result<DataResponse>
        + Send
        + 'static,
    ) -> anyhow::Result<()> {
        let registry = Arc::clone(&self.session()?.registry);
        self.response(request_id, move |http| async move {
            let snapshot = http.market_snapshot().await?;
            let instruments = registry.apply(&snapshot)?;
            response(instruments, now())
        })
    }
}

fn now() -> UnixNanos {
    get_atomic_clock_realtime().get_time_ns()
}

#[async_trait::async_trait(?Send)]
impl DataClient for RisexDataClient {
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
            session.cancel.cancel();
        }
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
        anyhow::ensure!(!self.sender.is_closed(), "RISEx data receiver closed");
        let snapshot = self
            .http
            .market_snapshot()
            .await
            .context("load RISEx markets")?;
        let cancel = CancellationToken::new();
        let (demand, receiver) = watch::channel(Demand::new());
        let registry = Arc::new(Registry::new(
            &snapshot,
            receiver.clone(),
            self.sender.clone(),
            cancel.clone(),
        ));
        let stream = Stream {
            config: self.config.clone(),
            markets: registry.markets.subscribe(),
            sender: self.sender.clone(),
            cancel: cancel.clone(),
        };
        let task = stream.connect_and_run(receiver).await?;
        let count = snapshot.listings.len();
        for listing in snapshot.listings {
            self.sender
                .send(DataEvent::Data(listing.instrument.into()))
                .map_err(|_| anyhow::anyhow!("RISEx data receiver closed during bootstrap"))?;
        }
        log::info!("Loaded {count} RISEx perpetual markets");
        let poller = get_runtime().spawn(Arc::clone(&registry).run(
            self.http.clone(),
            Duration::from_secs(self.config.markets_secs),
            cancel.clone(),
        ));
        self.session = Some(Session {
            demand,
            registry,
            candles: CandleSubscriptions::default(),
            cancel,
            task: get_runtime().spawn(task),
            poller,
        });
        Ok(())
    }

    async fn disconnect(&mut self) -> anyhow::Result<()> {
        self.stop()?;
        if let Some(mut session) = self.session.take()
            && let Ok(join) = timeout(Duration::from_secs(2), &mut session.task).await
        {
            join?;
        }
        Ok(())
    }

    fn subscribe(&mut self, cmd: SubscribeCustomData) -> anyhow::Result<()> {
        let id = Self::interest_ids(&cmd.data_type)?;
        self.spec(id)?;
        let added = self
            .session()?
            .registry
            .interest
            .send_if_modified(|ids| ids.insert(id));
        if added {
            self.refresh_listings()?;
        }
        Ok(())
    }

    fn unsubscribe(&mut self, cmd: &UnsubscribeCustomData) -> anyhow::Result<()> {
        let id = Self::interest_ids(&cmd.data_type)?;
        if let Ok(session) = self.session() {
            session
                .registry
                .interest
                .send_if_modified(|ids| ids.remove(&id));
        }
        Ok(())
    }

    fn subscribe_instrument_status(
        &mut self,
        cmd: SubscribeInstrumentStatus,
    ) -> anyhow::Result<()> {
        self.add_demand(&cmd.instrument_ids, Channel::Status)
    }

    fn unsubscribe_instrument_status(
        &mut self,
        cmd: &UnsubscribeInstrumentStatus,
    ) -> anyhow::Result<()> {
        self.remove_demand(&cmd.instrument_ids, Channel::Status)
    }

    fn subscribe_bars(&mut self, cmd: SubscribeBars) -> anyhow::Result<()> {
        let specs = self.session()?.registry.markets.borrow().ids();
        let session = self.session.as_mut().context("RISEx session disappeared")?;
        session.candles.subscribe(
            &cmd.bar_types,
            &specs,
            &self.http,
            &self.sender,
            &session.cancel,
        )
    }

    fn unsubscribe_bars(&mut self, cmd: &UnsubscribeBars) -> anyhow::Result<()> {
        if let Some(session) = self.session.as_mut() {
            session.candles.unsubscribe(&cmd.bar_types);
        }
        Ok(())
    }

    fn subscribe_trades(&mut self, cmd: SubscribeTrades) -> anyhow::Result<()> {
        self.add_demand(&cmd.instrument_ids, Channel::Trades)
    }

    fn unsubscribe_trades(&mut self, cmd: &UnsubscribeTrades) -> anyhow::Result<()> {
        self.remove_demand(&cmd.instrument_ids, Channel::Trades)
    }

    fn subscribe_quotes(&mut self, cmd: SubscribeQuotes) -> anyhow::Result<()> {
        self.add_demand(&cmd.instrument_ids, Channel::Quotes)
    }

    fn unsubscribe_quotes(&mut self, cmd: &UnsubscribeQuotes) -> anyhow::Result<()> {
        self.remove_demand(&cmd.instrument_ids, Channel::Quotes)
    }

    fn subscribe_mark_prices(&mut self, cmd: SubscribeMarkPrices) -> anyhow::Result<()> {
        self.add_demand(&cmd.instrument_ids, Channel::Mark)
    }

    fn unsubscribe_mark_prices(&mut self, cmd: &UnsubscribeMarkPrices) -> anyhow::Result<()> {
        self.remove_demand(&cmd.instrument_ids, Channel::Mark)
    }

    fn subscribe_index_prices(&mut self, cmd: SubscribeIndexPrices) -> anyhow::Result<()> {
        self.add_demand(&cmd.instrument_ids, Channel::Index)
    }

    fn unsubscribe_index_prices(&mut self, cmd: &UnsubscribeIndexPrices) -> anyhow::Result<()> {
        self.remove_demand(&cmd.instrument_ids, Channel::Index)
    }

    fn subscribe_funding_rates(&mut self, cmd: SubscribeFundingRates) -> anyhow::Result<()> {
        self.add_demand(&cmd.instrument_ids, Channel::Funding)
    }

    fn unsubscribe_funding_rates(&mut self, cmd: &UnsubscribeFundingRates) -> anyhow::Result<()> {
        self.remove_demand(&cmd.instrument_ids, Channel::Funding)
    }

    fn subscribe_book_deltas(&mut self, cmd: SubscribeBookDeltas) -> anyhow::Result<()> {
        anyhow::ensure!(cmd.book_type == BookType::L2_MBP, "RISEx books are L2 MBP");
        self.add_demand(&cmd.instrument_ids, Channel::Book)
    }

    fn unsubscribe_book_deltas(&mut self, cmd: &UnsubscribeBookDeltas) -> anyhow::Result<()> {
        self.remove_demand(&cmd.instrument_ids, Channel::Book)
    }

    fn request_instruments(&self, request: RequestInstruments) -> anyhow::Result<()> {
        let client = request.client_id.unwrap_or(self.client_id);
        self.definitions(request.request_id, move |instruments, received| {
            Ok(DataResponse::Instruments(InstrumentsResponse::new(
                request.request_id,
                client,
                venue(),
                instruments,
                datetime_to_unix_nanos(request.start),
                datetime_to_unix_nanos(request.end),
                received,
                request.params,
            )))
        })
    }

    fn request_instrument(&self, request: RequestInstrument) -> anyhow::Result<()> {
        let id = request.single_instrument_id()?;
        let client = request.client_id.unwrap_or(self.client_id);
        self.definitions(request.request_id, move |instruments, received| {
            let instrument = instruments
                .into_iter()
                .find(|item| item.id() == id)
                .with_context(|| format!("unknown RISEx instrument {id}"))?;
            Ok(DataResponse::Instrument(Box::new(InstrumentResponse::new(
                request.request_id,
                client,
                id,
                instrument,
                datetime_to_unix_nanos(request.start),
                datetime_to_unix_nanos(request.end),
                received,
                request.params,
            ))))
        })
    }

    fn request_book_snapshot(&self, request: RequestBookSnapshot) -> anyhow::Result<()> {
        let id = request.single_instrument_id()?;
        let spec = self.spec(id)?;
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

    fn request_trades(&self, request: RequestTrades) -> anyhow::Result<()> {
        let [id] = request.instrument_ids.as_slice() else {
            anyhow::bail!("RISEx trade requests take one instrument");
        };
        let id = *id;
        let spec = self.spec(id)?;
        let end = datetime_to_unix_nanos(request.end).unwrap_or_else(now);
        let start = datetime_to_unix_nanos(request.start).unwrap_or_else(|| {
            UnixNanos::from(end.as_u64().saturating_sub(DEFAULT_TRADE_WINDOW_NS))
        });
        let limit = request.limit.map(NonZeroUsize::get);
        let client = request.client_id.unwrap_or(self.client_id);
        self.response(request.request_id, move |http| async move {
            let mut data = http.trades(spec, start, end).await?;
            for trade in &mut data {
                trade.ts_init = trade.ts_event;
            }
            if let Some(limit) = limit {
                data.drain(..data.len().saturating_sub(limit));
            }
            Ok(DataResponse::Trades(TradesResponse::new(
                request.request_id,
                client,
                id,
                data,
                Some(start),
                Some(end),
                now(),
                request.params,
            )))
        })
    }

    fn request_bars(&self, request: RequestBars) -> anyhow::Result<()> {
        let bar_type = request.single_bar_type()?;
        crate::rest::bar_interval(bar_type)?;
        let spec = self.spec(bar_type.instrument_id())?;
        let start = datetime_to_unix_nanos(request.start);
        let end = datetime_to_unix_nanos(request.end);
        let limit = request.limit.map(NonZeroUsize::get);
        let client = request.client_id.unwrap_or(self.client_id);
        self.response(request.request_id, move |http| async move {
            let mut data = http.bars(spec, bar_type, start, end, limit).await?;
            for bar in &mut data {
                bar.ts_init = bar.ts_event;
            }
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

    fn request_funding_rates(&self, request: RequestFundingRates) -> anyhow::Result<()> {
        let id = request.single_instrument_id()?;
        let spec = self.spec(id)?;
        let start = datetime_to_unix_nanos(request.start);
        let end = datetime_to_unix_nanos(request.end);
        let limit = request.limit.map(NonZeroUsize::get);
        let client = request.client_id.unwrap_or(self.client_id);
        self.response(request.request_id, move |http| async move {
            let mut data = http.funding(spec, start, end, limit).await?;
            for rate in &mut data {
                rate.ts_init = rate.ts_event;
            }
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
}
