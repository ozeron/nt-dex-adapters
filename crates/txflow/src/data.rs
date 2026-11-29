//! Nautilus lifecycle, instrument requests, book snapshots and live subscription demand.
//! `l2BookDepth` is fixed at 200 levels per side by the venue, so a requested depth is
//! accepted and not enforced; consumers can cap the book they build.

use std::{
    collections::HashMap,
    num::NonZeroUsize,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use anyhow::Context;
use nautilus_common::{
    clients::DataClient,
    live::{get_runtime, runner::try_get_data_event_sender, sender::EventSender},
    messages::{
        DataEvent,
        data::{
            BookResponse, DataRequestFailed, DataResponse, InstrumentResponse, InstrumentsResponse,
            RequestBookSnapshot, RequestInstrument, RequestInstruments, SubscribeBookDeltas,
            SubscribeFundingRates, SubscribeIndexPrices, SubscribeMarkPrices, SubscribeQuotes,
            SubscribeTrades, UnsubscribeBookDeltas, UnsubscribeFundingRates,
            UnsubscribeIndexPrices, UnsubscribeMarkPrices, UnsubscribeQuotes, UnsubscribeTrades,
        },
    },
};
use nautilus_core::{UUID4, UnixNanos, time::get_atomic_clock_realtime};
use nautilus_model::{
    enums::BookType,
    identifiers::{ClientId, InstrumentId, Venue},
    instruments::{Instrument, InstrumentAny},
};
use tokio::{sync::watch, task::JoinHandle, time::timeout};
use tokio_util::sync::CancellationToken;

use crate::{
    common::venue,
    config::TxflowDataClientConfig,
    http::TxflowHttpClient,
    parse::TickSpec,
    websocket::{Channel, Demand, Stream},
};

#[derive(Debug)]
struct Session {
    connected: Arc<AtomicBool>,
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
pub struct TxflowDataClient {
    client_id: ClientId,
    config: TxflowDataClientConfig,
    http: TxflowHttpClient,
    sender: EventSender<DataEvent>,
    specs: Arc<HashMap<InstrumentId, TickSpec>>,
    demand: watch::Sender<Demand>,
    session: Option<Session>,
}

impl TxflowDataClient {
    pub fn new(client_id: ClientId, config: &TxflowDataClientConfig) -> anyhow::Result<Self> {
        config.validate()?;
        Ok(Self {
            client_id,
            config: config.clone(),
            http: TxflowHttpClient::new(&config.url_http, config.io_timeout_secs)?,
            sender: try_get_data_event_sender()
                .context("TxFlow requires a Nautilus data sender")?,
            specs: Arc::default(),
            demand: watch::Sender::new(Demand::new()),
            session: None,
        })
    }

    fn session(&self) -> anyhow::Result<&Session> {
        self.session
            .as_ref()
            .filter(|s| !s.task.is_finished() && !s.cancel.is_cancelled())
            .context("TxFlow data client is disconnected")
    }

    fn add_demand(&self, ids: &[InstrumentId], kind: Channel) -> anyhow::Result<()> {
        anyhow::ensure!(!ids.is_empty(), "TxFlow subscription has no instruments");
        self.session()?;
        for id in ids {
            anyhow::ensure!(
                self.specs.contains_key(id),
                "unknown or delisted TxFlow instrument {id}"
            );
        }
        self.demand.send_if_modified(|current| {
            let before = current.len();
            current.extend(ids.iter().map(|&id| (kind, id)));
            before != current.len()
        });
        Ok(())
    }

    fn remove_demand(&self, ids: &[InstrumentId], kind: Channel) -> anyhow::Result<()> {
        anyhow::ensure!(!ids.is_empty(), "TxFlow subscription has no instruments");
        self.demand.send_if_modified(|current| {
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
        F: FnOnce(TxflowHttpClient) -> Fut + Send + 'static,
        Fut: Future<Output = anyhow::Result<DataResponse>> + Send,
    {
        let cancel = self.session()?.cancel.clone();
        let http = self.http.clone();
        let sender = self.sender.clone();
        get_runtime().spawn(async move {
            let result = tokio::select! {
                biased;
                () = cancel.cancelled() => Err(anyhow::anyhow!("TxFlow session disconnected")),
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
                log::warn!("could not deliver TxFlow request {request_id}: {error}");
            }
        });
        Ok(())
    }

    fn definitions(
        &self,
        request_id: UUID4,
        historical: bool,
        response: impl FnOnce(Vec<InstrumentAny>, UnixNanos) -> anyhow::Result<DataResponse>
        + Send
        + 'static,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            !historical,
            "TxFlow perpMeta serves current definitions only; historical instrument requests are unsupported"
        );
        let specs = self.specs.clone();
        let cancel = self.session()?.cancel.clone();
        self.response(request_id, move |http| async move {
            let (definitions, fresh) = http.instruments().await?;
            if !session_specs_match(&specs, &fresh) {
                cancel.cancel();
                anyhow::bail!(
                    "TxFlow listings or increments changed; reconnect the data client to reload definitions"
                );
            }
            response(definitions, now())
        })
    }
}

fn session_specs_match(current: &HashMap<InstrumentId, TickSpec>, fresh: &[TickSpec]) -> bool {
    fresh.len() == current.len()
        && fresh.iter().all(|spec| {
            current.get(&spec.id).is_some_and(|known| {
                known == spec
                    && known.tick.precision == spec.tick.precision
                    && known.lot.precision == spec.lot.precision
            })
        })
}

fn now() -> UnixNanos {
    get_atomic_clock_realtime().get_time_ns()
}

#[async_trait::async_trait(?Send)]
impl DataClient for TxflowDataClient {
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
        self.specs = Arc::default();
        Ok(())
    }

    fn reset(&mut self) -> anyhow::Result<()> {
        self.demand.send_replace(Demand::new());
        self.stop()
    }

    fn dispose(&mut self) -> anyhow::Result<()> {
        self.reset()
    }

    fn is_connected(&self) -> bool {
        !self.sender.is_closed()
            && self
                .session()
                .is_ok_and(|s| s.connected.load(Ordering::Acquire))
    }

    fn is_disconnected(&self) -> bool {
        !self.is_connected()
    }

    async fn connect(&mut self) -> anyhow::Result<()> {
        if self.is_connected() {
            return Ok(());
        }
        self.disconnect().await?;
        anyhow::ensure!(!self.sender.is_closed(), "TxFlow data receiver closed");
        let (instruments, specs) = self
            .http
            .instruments()
            .await
            .context("load TxFlow instruments")?;
        let cancel = CancellationToken::new();
        let connected = Arc::default();
        let stream = Stream {
            connected: Arc::clone(&connected),
            config: self.config.clone(),
            specs: specs.iter().map(|spec| (spec.index, *spec)).collect(),
            sender: self.sender.clone(),
            cancel: cancel.clone(),
        };
        for (_, id) in self.demand.borrow().iter() {
            anyhow::ensure!(
                specs.iter().any(|spec| spec.id == *id),
                "subscribed market {id} is no longer listed"
            );
        }
        let task = stream.connect_and_run(self.demand.subscribe()).await?;
        for instrument in instruments {
            self.sender
                .send(DataEvent::Data(instrument.into()))
                .map_err(|_| anyhow::anyhow!("TxFlow data receiver closed during bootstrap"))?;
        }
        log::info!("Loaded {} TxFlow perpetual instruments", specs.len());
        self.specs = specs
            .into_iter()
            .map(|spec| (spec.id, spec))
            .collect::<HashMap<_, _>>()
            .into();
        self.session = Some(Session {
            connected,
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
            "TxFlow depth requires L2 MBP"
        );
        self.add_demand(&cmd.instrument_ids, Channel::Depth)
    }

    fn unsubscribe_book_deltas(&mut self, cmd: &UnsubscribeBookDeltas) -> anyhow::Result<()> {
        self.remove_demand(&cmd.instrument_ids, Channel::Depth)
    }

    fn request_instruments(&self, request: RequestInstruments) -> anyhow::Result<()> {
        anyhow::ensure!(
            request.venue.is_none_or(|requested| requested == venue()),
            "requested instrument venue differs from TxFlow"
        );
        let client = request.client_id.unwrap_or(self.client_id);
        self.definitions(
            request.request_id,
            request.start.is_some() || request.end.is_some(),
            move |instruments, received| {
                Ok(DataResponse::Instruments(InstrumentsResponse::new(
                    request.request_id,
                    client,
                    venue(),
                    instruments,
                    None,
                    None,
                    received,
                    request.params,
                )))
            },
        )
    }

    fn request_instrument(&self, request: RequestInstrument) -> anyhow::Result<()> {
        let id = request.single_instrument_id()?;
        let client = request.client_id.unwrap_or(self.client_id);
        self.definitions(
            request.request_id,
            request.start.is_some() || request.end.is_some(),
            move |instruments, received| {
                let instrument = instruments
                    .into_iter()
                    .find(|item| item.id() == id)
                    .with_context(|| format!("unknown TxFlow instrument {id}"))?;
                Ok(DataResponse::Instrument(Box::new(InstrumentResponse::new(
                    request.request_id,
                    client,
                    id,
                    instrument,
                    None,
                    None,
                    received,
                    request.params,
                ))))
            },
        )
    }

    fn request_book_snapshot(&self, request: RequestBookSnapshot) -> anyhow::Result<()> {
        let id = request.single_instrument_id()?;
        let spec = *self
            .specs
            .get(&id)
            .with_context(|| format!("unknown TxFlow instrument {id}"))?;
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
}
