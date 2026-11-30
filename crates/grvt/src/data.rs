//! Nautilus lifecycle, REST requests and live subscription demand for public GRVT data.
//! `book.d` always streams full depth, so a requested depth only bounds REST snapshots.
//! Instrument requests return fresh listings and merge them into the specs the live feed reads.
//! New listings become subscribable; a changed tick, step, minimum or funding interval
//! resubscribes only that instrument's live selectors, and demand is kept. Trade requests may
//! name several instruments; each is fetched and the rows are merged in `ts_init` order.

use std::{num::NonZeroUsize, time::Duration};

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
            SubscribeBookDeltas, SubscribeFundingRates, SubscribeIndexPrices, SubscribeMarkPrices,
            SubscribeQuotes, SubscribeTrades, TradesResponse, UnsubscribeBookDeltas,
            UnsubscribeFundingRates, UnsubscribeIndexPrices, UnsubscribeMarkPrices,
            UnsubscribeQuotes, UnsubscribeTrades,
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
use tokio::{
    sync::{mpsc, watch},
    task::JoinHandle,
    time::timeout,
};
use tokio_util::sync::CancellationToken;

use crate::{
    common::venue,
    config::GrvtDataClientConfig,
    http::GrvtHttpClient,
    parse::{Channel, Listing, TickSpec},
    rest::BarWindow,
    websocket::{Demand, Feed, Specs},
};

#[derive(Debug)]
struct Session {
    demand: watch::Sender<Demand>,
    refresh: mpsc::UnboundedSender<Vec<InstrumentId>>,
    cancel: CancellationToken,
    task: JoinHandle<()>,
}

impl Drop for Session {
    fn drop(&mut self) {
        self.cancel.cancel();
        self.task.abort();
    }
}

#[derive(Debug)]
pub struct GrvtDataClient {
    client_id: ClientId,
    config: GrvtDataClientConfig,
    http: GrvtHttpClient,
    sender: EventSender<DataEvent>,
    specs: Specs,
    session: Option<Session>,
}

impl GrvtDataClient {
    pub fn new(client_id: ClientId, config: &GrvtDataClientConfig) -> anyhow::Result<Self> {
        config.validate()?;
        Ok(Self {
            client_id,
            config: config.clone(),
            http: GrvtHttpClient::new(&config.url_http, config.io_timeout_secs)?,
            sender: try_get_data_event_sender().context("GRVT requires a Nautilus data sender")?,
            specs: Specs::default(),
            session: None,
        })
    }

    fn session(&self) -> anyhow::Result<&Session> {
        self.session
            .as_ref()
            .filter(|s| !s.task.is_finished() && !s.cancel.is_cancelled())
            .context("GRVT data client is disconnected")
    }

    fn spec(&self, id: InstrumentId) -> anyhow::Result<TickSpec> {
        self.specs
            .read()
            .map_err(|_| anyhow::anyhow!("GRVT specs lock poisoned"))?
            .get(id.symbol.as_str())
            .copied()
            .with_context(|| format!("unknown GRVT instrument {id}"))
    }

    fn add_demand(&self, ids: &[InstrumentId], kind: Channel) -> anyhow::Result<()> {
        anyhow::ensure!(!ids.is_empty(), "GRVT subscription has no instruments");
        for &id in ids {
            self.spec(id)?;
        }
        self.session()?.demand.send_if_modified(|current| {
            let before = current.len();
            current.extend(ids.iter().map(|&id| (kind, id)));
            before != current.len()
        });
        Ok(())
    }

    fn remove_demand(&self, ids: &[InstrumentId], kind: Channel) -> anyhow::Result<()> {
        anyhow::ensure!(!ids.is_empty(), "GRVT subscription has no instruments");
        if !self.is_connected() {
            return Ok(());
        }
        self.session()?.demand.send_if_modified(|current| {
            let before = current.len();
            for &id in ids {
                current.remove(&(kind, id));
            }
            before != current.len()
        });
        Ok(())
    }

    fn response<F, Fut>(&self, request_id: UUID4, run: F) -> anyhow::Result<()>
    where
        F: FnOnce(GrvtHttpClient) -> Fut + Send + 'static,
        Fut: Future<Output = anyhow::Result<DataResponse>> + Send,
    {
        let cancel = self.session()?.cancel.clone();
        let http = self.http.clone();
        let sender = self.sender.clone();
        get_runtime().spawn(async move {
            let result = tokio::select! {
                biased;
                () = cancel.cancelled() => Err(anyhow::anyhow!("GRVT session disconnected")),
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
                log::warn!("could not deliver GRVT request {request_id}: {error}");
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
        let specs = self.specs.clone();
        let refresh = self.session()?.refresh.clone();
        self.response(request_id, move |http| async move {
            let listings = http.instruments().await?;
            let changed = merge_specs(&specs, &listings)?;
            if !changed.is_empty() {
                log::warn!("GRVT definitions changed for {changed:?}; resubscribing them");
                refresh
                    .send(changed)
                    .map_err(|_| anyhow::anyhow!("GRVT session disconnected"))?;
            }
            response(
                listings.into_iter().map(|row| row.instrument).collect(),
                now(),
            )
        })
    }
}

fn same_spec(a: &TickSpec, b: &TickSpec) -> bool {
    a.tick == b.tick
        && a.tick.precision == b.tick.precision
        && a.size == b.size
        && a.size.precision == b.size.precision
        && a.min_size == b.min_size
        && a.min_size.precision == b.min_size.precision
        && a.funding_minutes == b.funding_minutes
}

pub(crate) fn merge_specs(
    specs: &Specs,
    listings: &[Listing],
) -> anyhow::Result<Vec<InstrumentId>> {
    let mut current = specs
        .write()
        .map_err(|_| anyhow::anyhow!("GRVT specs lock poisoned"))?;
    let mut changed = Vec::new();
    for listing in listings {
        let spec = listing.spec;
        if let Some(old) = current.insert(spec.id.symbol.to_string(), spec)
            && !same_spec(&old, &spec)
        {
            changed.push(spec.id);
        }
    }
    Ok(changed)
}

fn now() -> UnixNanos {
    get_atomic_clock_realtime().get_time_ns()
}

#[async_trait::async_trait(?Send)]
impl DataClient for GrvtDataClient {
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
        self.specs = Specs::default();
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
        anyhow::ensure!(!self.sender.is_closed(), "GRVT data receiver closed");
        let listings = self
            .http
            .instruments()
            .await
            .context("load GRVT instruments")?;
        let cancel = CancellationToken::new();
        let specs = Specs::default();
        merge_specs(&specs, &listings)?;
        let (refresh, refreshed) = mpsc::unbounded_channel();
        let feed = Feed {
            config: self.config.clone(),
            instruments: specs.clone(),
            sender: self.sender.clone(),
            cancel: cancel.clone(),
        };
        let (demand, receiver) = watch::channel(Demand::new());
        let task = feed.connect_and_run(receiver, refreshed).await?;
        log::info!("Loaded {} GRVT perpetual instruments", listings.len());
        for listing in listings {
            self.sender
                .send(DataEvent::Data(listing.instrument.into()))
                .map_err(|_| anyhow::anyhow!("GRVT data receiver closed during bootstrap"))?;
        }
        self.specs = specs;
        self.session = Some(Session {
            demand,
            refresh,
            cancel,
            task: get_runtime().spawn(task),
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
        anyhow::ensure!(
            cmd.book_type == BookType::L2_MBP,
            "GRVT depth requires L2 MBP"
        );
        if let Some(depth) = cmd.depth {
            log::info!("GRVT book.d streams full depth; requested depth {depth} is ignored");
        }
        self.add_demand(&cmd.instrument_ids, Channel::Depth)
    }

    fn unsubscribe_book_deltas(&mut self, cmd: &UnsubscribeBookDeltas) -> anyhow::Result<()> {
        self.remove_demand(&cmd.instrument_ids, Channel::Depth)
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
                .with_context(|| format!("unknown GRVT instrument {id}"))?;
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
        anyhow::ensure!(
            !request.instrument_ids.is_empty(),
            "GRVT trade request has no instruments"
        );
        let specs = request
            .instrument_ids
            .iter()
            .map(|&id| self.spec(id))
            .collect::<anyhow::Result<Vec<_>>>()?;
        let ids = request.instrument_ids.clone();
        let start = datetime_to_unix_nanos(request.start);
        let end = datetime_to_unix_nanos(request.end);
        let limit = request.limit.map(NonZeroUsize::get);
        let client = request.client_id.unwrap_or(self.client_id);
        self.response(request.request_id, move |http| async move {
            let data = http.trades_for(&specs, start, end, limit).await?;
            Ok(DataResponse::Trades(TradesResponse::new(
                request.request_id,
                client,
                ids,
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
        let spec = self.spec(bar_type.instrument_id())?;
        let start = datetime_to_unix_nanos(request.start);
        let end = datetime_to_unix_nanos(request.end);
        let limit = request.limit.map(NonZeroUsize::get);
        let client = request.client_id.unwrap_or(self.client_id);
        self.response(request.request_id, move |http| async move {
            let data = http
                .candles(spec, bar_type, (start, end), limit, BarWindow::Close)
                .await?
                .into_iter()
                .map(|candle| candle.bar)
                .collect::<Vec<_>>();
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
