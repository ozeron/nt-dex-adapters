//! Nautilus lifecycle, fresh instrument requests, and live subscription demand.

use std::{
    collections::{HashMap, HashSet},
    num::NonZeroUsize,
    time::Duration,
};

use anyhow::Context;
use nautilus_common::{
    clients::DataClient,
    live::{get_runtime, runner::try_get_data_event_sender, sender::EventSender},
    messages::{
        DataEvent,
        data::{
            DataResponse, InstrumentResponse, InstrumentsResponse, RequestInstrument,
            RequestInstruments, RequestTrades, SubscribeBookDeltas, SubscribeQuotes,
            SubscribeTrades, TradesResponse, UnsubscribeBookDeltas, UnsubscribeQuotes,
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
    common::venue,
    config::{MAX_BOOK_DEPTH, OndoDataClientConfig},
    http::OndoHttpClient,
    parse::{self, Channel, TickSpec},
    websocket::{Demand, DepthRequest, Stream},
};

#[derive(Debug)]
struct Session {
    demand: watch::Sender<Demand>,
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
pub struct OndoDataClient {
    client_id: ClientId,
    config: OndoDataClientConfig,
    http: OndoHttpClient,
    sender: EventSender<DataEvent>,
    specs: HashMap<InstrumentId, TickSpec>,
    session: Option<Session>,
}

impl OndoDataClient {
    pub fn new(client_id: ClientId, config: &OndoDataClientConfig) -> anyhow::Result<Self> {
        config.validate()?;
        Ok(Self {
            client_id,
            config: config.clone(),
            http: OndoHttpClient::new(&config.url_http, config.io_timeout_secs)?,
            sender: try_get_data_event_sender().context("Ondo requires a Nautilus data sender")?,
            specs: HashMap::new(),
            session: None,
        })
    }

    fn session(&self) -> anyhow::Result<&Session> {
        self.session
            .as_ref()
            .filter(|s| !s.task.is_finished() && !s.cancel.is_cancelled())
            .context("Ondo data client is disconnected")
    }

    fn add_demand(
        &self,
        ids: &[InstrumentId],
        kind: Channel,
        limit: Option<u16>,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(!ids.is_empty(), "Ondo subscription has no instruments");
        let session = self.session()?;
        {
            let desired = session.demand.borrow();
            for id in ids {
                anyhow::ensure!(
                    self.specs.contains_key(id),
                    "unknown or disabled Ondo instrument {id}"
                );
                anyhow::ensure!(
                    desired
                        .get(&(kind, *id))
                        .is_none_or(|active| active.map(|request| request.limit) == limit),
                    "Ondo book depth cannot change while subscribed for {id}"
                );
            }
            if limit == Some(0) {
                let active = desired
                    .values()
                    .filter(|item| item.is_some_and(|request| request.limit == 0))
                    .count();
                let additional = ids
                    .iter()
                    .filter(|id| !desired.contains_key(&(kind, **id)))
                    .copied()
                    .collect::<HashSet<_>>()
                    .len();
                anyhow::ensure!(
                    active.saturating_add(additional) <= self.config.max_full_depth_markets,
                    "Ondo full depth supports {} subscribed markets with this configuration",
                    self.config.max_full_depth_markets
                );
            }
        }
        let request = limit.map(|limit| DepthRequest {
            limit,
            revision: UUID4::new(),
        });
        session.demand.send_if_modified(|current| {
            let before = current.len();
            for &id in ids {
                current.entry((kind, id)).or_insert(request);
            }
            before != current.len()
        });
        Ok(())
    }

    fn remove_demand(&self, ids: &[InstrumentId], kind: Channel) -> anyhow::Result<()> {
        anyhow::ensure!(!ids.is_empty(), "Ondo subscription has no instruments");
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

    fn response<F, Fut>(&self, run: F) -> anyhow::Result<()>
    where
        F: FnOnce(OndoHttpClient) -> Fut + Send + 'static,
        Fut: Future<Output = anyhow::Result<DataResponse>> + Send,
    {
        let cancel = self.session()?.cancel.clone();
        let http = self.http.clone();
        let sender = self.sender.clone();
        get_runtime().spawn(async move {
            let response = tokio::select! {
                () = cancel.cancelled() => return,
                response = run(http) => response,
            };
            if cancel.is_cancelled() {
                return;
            }
            match response {
                Ok(response) => {
                    if let Err(error) = sender.send(DataEvent::Response(response)) {
                        log::warn!("could not send Ondo response: {error}");
                    }
                }
                Err(error) => log::error!("Ondo data request failed: {error:#}"),
            }
        });
        Ok(())
    }

    fn definitions(
        &self,
        response: impl FnOnce(Vec<InstrumentAny>, UnixNanos) -> anyhow::Result<DataResponse>
        + Send
        + 'static,
    ) -> anyhow::Result<()> {
        self.response(|http| async move { response(http.instruments().await?, now()) })
    }
}

fn now() -> UnixNanos {
    get_atomic_clock_realtime().get_time_ns()
}

#[async_trait::async_trait(?Send)]
impl DataClient for OndoDataClient {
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
        self.specs.clear();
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
        anyhow::ensure!(!self.sender.is_closed(), "Ondo data receiver closed");
        let instruments = self
            .http
            .instruments()
            .await
            .context("load Ondo instruments")?;
        let specs = parse::specs(&instruments);
        let cancel = CancellationToken::new();
        let stream = Stream {
            config: self.config.clone(),
            http: self.http.clone(),
            instruments: specs.clone(),
            sender: self.sender.clone(),
            cancel: cancel.clone(),
        };
        let (demand, receiver) = watch::channel(Demand::new());
        let task = stream.connect_and_run(receiver).await?;
        for instrument in instruments {
            self.sender
                .send(DataEvent::Data(instrument.into()))
                .map_err(|_| anyhow::anyhow!("Ondo data receiver closed during bootstrap"))?;
        }
        log::info!("Loaded {} Ondo USD perpetual instruments", specs.len());
        self.specs = specs.into_values().map(|spec| (spec.id, spec)).collect();
        self.session = Some(Session {
            demand,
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

    fn subscribe_book_deltas(&mut self, cmd: SubscribeBookDeltas) -> anyhow::Result<()> {
        anyhow::ensure!(
            cmd.book_type == BookType::L2_MBP,
            "Ondo depth requires L2 MBP"
        );
        let limit = cmd
            .depth
            .map_or(usize::from(self.config.book_depth), NonZeroUsize::get);
        anyhow::ensure!(
            limit <= usize::from(MAX_BOOK_DEPTH),
            "Ondo explicit depth is capped at {MAX_BOOK_DEPTH} levels"
        );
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
        let client = request.client_id.unwrap_or(self.client_id);
        self.definitions(move |instruments, received| {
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
        self.definitions(move |instruments, received| {
            let instrument = instruments
                .into_iter()
                .find(|item| item.id() == id)
                .with_context(|| format!("unknown Ondo instrument {id}"))?;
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

    fn request_trades(&self, request: RequestTrades) -> anyhow::Result<()> {
        let id = request.single_instrument_id()?;
        let spec = self
            .specs
            .get(&id)
            .copied()
            .with_context(|| format!("unknown Ondo instrument {id}"))?;
        let client = request.client_id.unwrap_or(self.client_id);
        let start = datetime_to_unix_nanos(request.start);
        let end = datetime_to_unix_nanos(request.end);
        anyhow::ensure!(
            !matches!((start, end), (Some(a), Some(b)) if a > b),
            "invalid Ondo trade window"
        );
        let limit = request.limit.map_or(1000, NonZeroUsize::get);
        anyhow::ensure!(limit <= 32_000, "Ondo trade request exceeds 32,000 rows");
        self.response(move |http| async move {
            let trades = http.history(spec, start, end, limit).await?;
            Ok(DataResponse::Trades(TradesResponse::new(
                request.request_id,
                client,
                id,
                trades,
                start,
                end,
                now(),
                request.params,
            )))
        })
    }
}
