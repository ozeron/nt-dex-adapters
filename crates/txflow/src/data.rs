//! Nautilus lifecycle, requests and live subscription demand. Stream demand goes to the
//! WebSocket task; instrument status and bars go to the REST poller. `l2BookDepth` is fixed at
//! 200 levels per side by the venue, so a requested book depth is accepted and not enforced.
//! `request_trades` returns at most the latest 300 REST trades, whose IDs differ from the node
//! stream's. `request_bars` reads LAST EXTERNAL candles; without a start it reads `limit` bars
//! (default 1,000) back from the end, and the interval still forming is left out.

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
            BarsResponse, BookResponse, DataRequestFailed, DataResponse, InstrumentResponse,
            InstrumentsResponse, RequestBars, RequestBookSnapshot, RequestInstrument,
            RequestInstruments, RequestTrades, SubscribeBars, SubscribeBookDeltas,
            SubscribeBookDepth, SubscribeFundingRates, SubscribeIndexPrices,
            SubscribeInstrumentStatus, SubscribeMarkPrices, SubscribeQuotes, SubscribeTrades,
            TradesResponse, UnsubscribeBars, UnsubscribeBookDeltas, UnsubscribeBookDepth,
            UnsubscribeFundingRates, UnsubscribeIndexPrices, UnsubscribeInstrumentStatus,
            UnsubscribeMarkPrices, UnsubscribeQuotes, UnsubscribeTrades,
        },
    },
};
use nautilus_core::{
    UUID4, UnixNanos, datetime::datetime_to_unix_nanos, time::get_atomic_clock_realtime,
};
use nautilus_model::{
    data::{BarType, DEPTH10_LEN},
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
    parse::{TickSpec, candle_interval},
    poll::{Poller, Polls},
    recovery::RECOVERY_DELAY,
    websocket::{Channel, Demand, Stream},
};

const DEFAULT_BARS: usize = 1_000;

#[derive(Debug)]
struct Session {
    connected: Arc<AtomicBool>,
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
pub struct TxflowDataClient {
    client_id: ClientId,
    config: TxflowDataClientConfig,
    http: TxflowHttpClient,
    sender: EventSender<DataEvent>,
    specs: Arc<HashMap<InstrumentId, TickSpec>>,
    demand: watch::Sender<Demand>,
    polls: watch::Sender<Polls>,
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
            polls: watch::Sender::new(Polls::default()),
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

    fn spec(&self, id: InstrumentId) -> anyhow::Result<TickSpec> {
        self.specs
            .get(&id)
            .copied()
            .with_context(|| format!("unknown or delisted TxFlow instrument {id}"))
    }

    fn update_polls(&self, update: impl FnOnce(&mut Polls)) -> anyhow::Result<()> {
        self.session()?;
        self.polls.send_if_modified(|polls| {
            let before = polls.clone();
            update(polls);
            *polls != before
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
        self.polls.send_replace(Polls::default());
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
            http: self.http.clone(),
            recovery_delay: RECOVERY_DELAY,
            specs: specs.iter().map(|spec| (spec.index, *spec)).collect(),
            sender: self.sender.clone(),
            cancel: cancel.clone(),
        };
        let watched: Vec<InstrumentId> = {
            let polls = self.polls.borrow();
            polls
                .status
                .iter()
                .copied()
                .chain(polls.bars.iter().map(BarType::instrument_id))
                .collect()
        };
        for id in self
            .demand
            .borrow()
            .iter()
            .map(|(_, id)| *id)
            .chain(watched)
        {
            anyhow::ensure!(
                specs.iter().any(|spec| spec.id == id),
                "subscribed market {id} is no longer listed"
            );
        }
        let poller = Poller {
            http: self.http.clone(),
            specs: specs.iter().map(|spec| (spec.id, *spec)).collect(),
            sender: self.sender.clone(),
            status_every: Duration::from_secs(self.config.instrument_status_poll_secs),
        };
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
            task: get_runtime().spawn(task),
            poller: get_runtime().spawn(poller.run(self.polls.subscribe(), cancel.clone())),
            cancel,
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

    fn subscribe_book_depth(&mut self, cmd: SubscribeBookDepth) -> anyhow::Result<()> {
        anyhow::ensure!(
            cmd.book_type == BookType::L2_MBP,
            "TxFlow depth requires L2 MBP"
        );
        anyhow::ensure!(
            cmd.depth.is_none_or(|depth| depth.get() <= DEPTH10_LEN),
            "TxFlow book depth is published as the top {DEPTH10_LEN} levels"
        );
        self.add_demand(&cmd.instrument_ids, Channel::Depth10)
    }

    fn unsubscribe_book_depth(&mut self, cmd: &UnsubscribeBookDepth) -> anyhow::Result<()> {
        self.remove_demand(&cmd.instrument_ids, Channel::Depth10)
    }

    fn subscribe_instrument_status(
        &mut self,
        cmd: SubscribeInstrumentStatus,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            !cmd.instrument_ids.is_empty(),
            "TxFlow subscription has no instruments"
        );
        for &id in &cmd.instrument_ids {
            self.spec(id)?;
        }
        self.update_polls(|polls| polls.status.extend(cmd.instrument_ids.iter().copied()))
    }

    fn unsubscribe_instrument_status(
        &mut self,
        cmd: &UnsubscribeInstrumentStatus,
    ) -> anyhow::Result<()> {
        self.polls.send_if_modified(|polls| {
            let before = polls.status.len();
            for id in &cmd.instrument_ids {
                polls.status.remove(id);
            }
            before != polls.status.len()
        });
        Ok(())
    }

    fn subscribe_bars(&mut self, cmd: SubscribeBars) -> anyhow::Result<()> {
        anyhow::ensure!(
            !cmd.bar_types.is_empty(),
            "TxFlow subscription has no bar types"
        );
        for bar_type in &cmd.bar_types {
            candle_interval(bar_type)?;
            self.spec(bar_type.instrument_id())?;
        }
        self.update_polls(|polls| polls.bars.extend(cmd.bar_types.iter().copied()))
    }

    fn unsubscribe_bars(&mut self, cmd: &UnsubscribeBars) -> anyhow::Result<()> {
        self.polls.send_if_modified(|polls| {
            let before = polls.bars.len();
            for bar_type in &cmd.bar_types {
                polls.bars.remove(bar_type);
            }
            before != polls.bars.len()
        });
        Ok(())
    }

    fn request_trades(&self, request: RequestTrades) -> anyhow::Result<()> {
        let id = request.single_instrument_id()?;
        let spec = self.spec(id)?;
        let client = request.client_id.unwrap_or(self.client_id);
        let (start, end) = (
            datetime_to_unix_nanos(request.start),
            datetime_to_unix_nanos(request.end),
        );
        let limit = request.limit.map(NonZeroUsize::get);
        self.response(request.request_id, move |http| async move {
            let mut trades: Vec<_> = http
                .recent_trades(spec)
                .await?
                .into_iter()
                .filter(|t| {
                    start.is_none_or(|s| t.ts_event >= s) && end.is_none_or(|e| t.ts_event <= e)
                })
                .collect();
            if let Some(limit) = limit {
                trades.drain(..trades.len().saturating_sub(limit));
            }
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

    fn request_bars(&self, request: RequestBars) -> anyhow::Result<()> {
        let bar_type = request.single_bar_type()?;
        let (_, length) = candle_interval(&bar_type)?;
        let spec = self.spec(bar_type.instrument_id())?;
        let client = request.client_id.unwrap_or(self.client_id);
        let (start, end) = (
            datetime_to_unix_nanos(request.start),
            datetime_to_unix_nanos(request.end),
        );
        let limit = request
            .limit
            .map(NonZeroUsize::get)
            .or(start.is_none().then_some(DEFAULT_BARS));
        let end_ms = end.unwrap_or_else(now).as_u64() / 1_000_000;
        let count = u64::try_from(limit.unwrap_or(DEFAULT_BARS)).unwrap_or(u64::MAX);
        let start_ms = start.map_or_else(
            || end_ms.saturating_sub(count.saturating_add(1).saturating_mul(length)),
            |s| s.as_u64() / 1_000_000,
        );
        anyhow::ensure!(
            start_ms <= end_ms,
            "TxFlow bar request ends before it starts"
        );
        self.response(request.request_id, move |http| async move {
            let mut bars: Vec<_> = http
                .bars(spec, bar_type, start_ms, end_ms, false)
                .await?
                .into_iter()
                .filter(|bar| {
                    let close = bar.ts_event.as_u64() / 1_000_000;
                    close.saturating_sub(length) >= start_ms && close <= end_ms
                })
                .collect();
            if let Some(limit) = limit {
                bars.drain(..bars.len().saturating_sub(limit));
            }
            Ok(DataResponse::Bars(BarsResponse::new(
                request.request_id,
                client,
                bar_type,
                bars,
                start,
                end,
                now(),
                request.params,
            )))
        })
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
