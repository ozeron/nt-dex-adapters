//! Nautilus lifecycle, requests and live subscription demand. Stream demand goes to the
//! WebSocket task; instrument status and bars go to the REST poller. `l2BookDepth` is fixed at
//! 200 levels per side by the venue, so book deltas accept no depth or 200 only.
//! `request_instrument` serves one instrument per request, because a Nautilus
//! `InstrumentResponse` carries one; use `request_instruments` for several.
//! `request_trades` reads the latest 300 REST trades, whose IDs differ from the node stream's,
//! stamped with `ts_init` at the fill time. It fails rather than return partial history: when all
//! 300 rows are newer than the requested start, or when a request without a start asks for more. `request_bars` reads LAST EXTERNAL candles
//! and matches the bounds against each bar's close; without a start it reads `limit` bars
//! (default 1,000) back from the end, and the interval still forming is left out. With a start,
//! a limit keeps the earliest rows. `subscribe_book_depth` accepts only a depth of ten.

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
    UUID4, UnixNanos, datetime::try_datetime_to_unix_nanos, time::get_atomic_clock_realtime,
};
use nautilus_model::{
    data::{BarType, DEPTH10_LEN, TradeTick},
    enums::BookType,
    identifiers::{ClientId, InstrumentId, Venue},
    instruments::{Instrument, InstrumentAny},
};
use tokio::{sync::watch, task::JoinHandle, time::timeout};
use tokio_util::sync::CancellationToken;

use crate::{
    book::WINDOW,
    common::{Stamps, venue},
    config::TxflowDataClientConfig,
    http::{REST_TRADES, TxflowHttpClient},
    parse::{TickSpec, candle_interval, interval_open},
    poll::{BarSub, Poller, Polls, now_ms},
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
    generation: u64,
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
            generation: 0,
            session: None,
        })
    }

    fn session(&self) -> anyhow::Result<&Session> {
        self.session
            .as_ref()
            .filter(|s| !s.task.is_finished() && !s.cancel.is_cancelled())
            .context("TxFlow data client is disconnected")
    }

    fn add_demand(&mut self, ids: &[InstrumentId], kind: Channel) -> anyhow::Result<()> {
        anyhow::ensure!(!ids.is_empty(), "TxFlow subscription has no instruments");
        self.session()?;
        for id in ids {
            anyhow::ensure!(
                self.specs.contains_key(id),
                "unknown or delisted TxFlow instrument {id}"
            );
        }
        self.generation = self.generation.saturating_add(1);
        let generation = self.generation;
        self.demand.send_if_modified(|current| {
            let before = current.len();
            for &id in ids {
                current.entry((kind, id)).or_insert(generation);
            }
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

    fn update_polls(&mut self, update: impl FnOnce(&mut Polls, u64)) -> anyhow::Result<()> {
        self.session()?;
        self.generation = self.generation.saturating_add(1);
        let generation = self.generation;
        self.polls.send_modify(|polls| update(polls, generation));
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

fn ordered(start: Option<UnixNanos>, end: Option<UnixNanos>) -> anyhow::Result<()> {
    if let (Some(start), Some(end)) = (start, end) {
        anyhow::ensure!(start <= end, "TxFlow request ends before it starts");
    }
    Ok(())
}

fn reaches_back(
    page: &[TradeTick],
    start: Option<UnixNanos>,
    limit: Option<usize>,
) -> anyhow::Result<()> {
    let Some(oldest) = page.first() else {
        return Ok(());
    };
    let short = match start {
        Some(start) => oldest.ts_event >= start,
        None => limit.is_some_and(|limit| limit > page.len()),
    };
    anyhow::ensure!(
        page.len() < REST_TRADES || !short,
        "TxFlow REST holds only the latest {REST_TRADES} trades for {}, back to {}; the request needs older fills",
        oldest.instrument_id,
        oldest.ts_event.to_rfc3339()
    );
    Ok(())
}

fn keep<T>(mut rows: Vec<T>, limit: Option<usize>, from_start: bool) -> Vec<T> {
    if let Some(limit) = limit {
        if from_start {
            rows.truncate(limit);
        } else {
            rows.drain(..rows.len().saturating_sub(limit));
        }
    }
    rows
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
        let stamps = Stamps::default();
        let stream = Stream {
            connected: Arc::clone(&connected),
            config: self.config.clone(),
            stamps: stamps.clone(),
            specs: specs.iter().map(|spec| (spec.index, *spec)).collect(),
            sender: self.sender.clone(),
            cancel: cancel.clone(),
        };
        let watched: Vec<InstrumentId> = {
            let polls = self.polls.borrow();
            polls
                .status
                .keys()
                .copied()
                .chain(polls.bars.keys().map(BarType::instrument_id))
                .collect()
        };
        for id in self
            .demand
            .borrow()
            .keys()
            .map(|&(_, id)| id)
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
            stamps,
        };
        let task = stream.connect_and_run(self.demand.subscribe()).await?;
        let resumed = now_ms();
        self.polls.send_modify(|polls| {
            for (bar_type, sub) in &mut polls.bars {
                if let Ok((_, length)) = candle_interval(bar_type) {
                    sub.first_open = interval_open(resumed, length);
                }
            }
        });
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
        anyhow::ensure!(
            cmd.depth.is_none_or(|depth| depth.get() == WINDOW),
            "TxFlow book deltas cover the venue's {WINDOW}-level window; request no depth or {WINDOW}"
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
            cmd.depth.is_none_or(|depth| depth.get() == DEPTH10_LEN),
            "TxFlow book depth is published as the top {DEPTH10_LEN} levels only"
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
        self.update_polls(|polls, generation| {
            for &id in &cmd.instrument_ids {
                polls.status.insert(id, generation);
            }
        })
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
        let accepted = now_ms();
        let mut subs = Vec::with_capacity(cmd.bar_types.len());
        for &bar_type in &cmd.bar_types {
            let (_, length) = candle_interval(&bar_type)?;
            self.spec(bar_type.instrument_id())?;
            subs.push((bar_type, interval_open(accepted, length)));
        }
        self.update_polls(|polls, generation| {
            for (bar_type, first_open) in subs {
                polls.bars.insert(
                    bar_type,
                    BarSub {
                        generation,
                        first_open,
                    },
                );
            }
        })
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
        let start = request.start.map(try_datetime_to_unix_nanos).transpose()?;
        let end = request.end.map(try_datetime_to_unix_nanos).transpose()?;
        ordered(start, end)?;
        let limit = request.limit.map(NonZeroUsize::get);
        self.response(request.request_id, move |http| async move {
            let page = http.recent_trades(spec).await?;
            reaches_back(&page, start, limit)?;
            let trades = page
                .into_iter()
                .filter(|t| {
                    start.is_none_or(|s| t.ts_event >= s) && end.is_none_or(|e| t.ts_event <= e)
                })
                .collect();
            Ok(DataResponse::Trades(TradesResponse::new(
                request.request_id,
                client,
                id,
                keep(trades, limit, start.is_some()),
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
        let start = request.start.map(try_datetime_to_unix_nanos).transpose()?;
        let end = request.end.map(try_datetime_to_unix_nanos).transpose()?;
        ordered(start, end)?;
        let limit = request
            .limit
            .map(NonZeroUsize::get)
            .or(start.is_none().then_some(DEFAULT_BARS));
        let upper = end.unwrap_or_else(now);
        let end_ms = upper.as_u64() / 1_000_000;
        let first_close = start.map_or_else(
            || {
                let count = u64::try_from(limit.unwrap_or(DEFAULT_BARS)).unwrap_or(u64::MAX);
                end_ms.saturating_sub(count.saturating_mul(length))
            },
            |s| s.as_u64().div_ceil(1_000_000),
        );
        let enough = start.and(limit).map(|n| n.saturating_add(1));
        self.response(request.request_id, move |http| async move {
            let bars = http
                .bars(
                    spec,
                    bar_type,
                    first_close.saturating_sub(length),
                    end_ms,
                    false,
                    enough,
                )
                .await?
                .into_iter()
                .filter(|bar| start.is_none_or(|s| bar.ts_event >= s) && bar.ts_event <= upper)
                .collect();
            Ok(DataResponse::Bars(BarsResponse::new(
                request.request_id,
                client,
                bar_type,
                keep(bars, limit, start.is_some()),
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

#[cfg(test)]
mod tests {
    use super::*;
    use nautilus_common::live::runner::replace_data_event_sender;
    use nautilus_model::{
        enums::AggressorSide,
        identifiers::TradeId,
        types::{Price, Quantity},
    };

    #[test]
    fn a_delta_depth_other_than_the_venue_window_is_refused() -> anyhow::Result<()> {
        let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
        replace_data_event_sender(EventSender::from(tx));
        let mut client =
            TxflowDataClient::new(ClientId::from("TXFLOW"), &TxflowDataClientConfig::default())?;
        let subscribe = |depth| -> anyhow::Result<SubscribeBookDeltas> {
            Ok(SubscribeBookDeltas::new(
                vec![crate::instrument_id("BTC-USDC")?],
                BookType::L2_MBP,
                Some(ClientId::from("TXFLOW")),
                None,
                UUID4::new(),
                UnixNanos::default(),
                NonZeroUsize::new(depth),
                true,
                None,
                None,
            ))
        };
        let refused = client
            .subscribe_book_deltas(subscribe(5)?)
            .err()
            .context("depth 5 was accepted")?;
        assert!(refused.to_string().contains("200"));
        for depth in [0, WINDOW] {
            let error = client
                .subscribe_book_deltas(subscribe(depth)?)
                .err()
                .context("a disconnected client accepted a subscription")?;
            assert!(error.to_string().contains("disconnected"), "{error}");
        }
        Ok(())
    }

    #[test]
    fn a_limit_keeps_the_head_from_a_start_and_the_tail_otherwise() -> anyhow::Result<()> {
        assert_eq!(keep(vec![1, 2, 3, 4], Some(2), true), [1, 2]);
        assert_eq!(keep(vec![1, 2, 3, 4], Some(2), false), [3, 4]);
        assert_eq!(keep(vec![1, 2], None, true), [1, 2]);
        assert!(ordered(Some(2.into()), Some(1.into())).is_err());
        ordered(Some(1.into()), None)
    }

    #[test]
    fn trade_history_older_than_the_rest_window_is_refused() -> anyhow::Result<()> {
        let tick = |ms: u64| -> anyhow::Result<TradeTick> {
            Ok(TradeTick::new(
                crate::instrument_id("BTC-USDC")?,
                Price::from("60000.0"),
                Quantity::from("0.001"),
                AggressorSide::Buy,
                TradeId::new(ms.to_string()),
                UnixNanos::from(ms.saturating_mul(1_000_000)),
                UnixNanos::from(ms.saturating_mul(1_000_000)),
            ))
        };
        let full = (100..400).map(tick).collect::<anyhow::Result<Vec<_>>>()?;
        let at = |ms: u64| Some(UnixNanos::from(ms.saturating_mul(1_000_000)));
        assert!(reaches_back(&full, at(50), None).is_err());
        assert!(reaches_back(&full, at(100), None).is_err());
        reaches_back(&full, at(101), None)?;
        assert!(reaches_back(&full, None, Some(301)).is_err());
        reaches_back(&full, None, Some(300))?;
        reaches_back(&full, None, None)?;
        reaches_back(full.get(..10).unwrap_or_default(), at(50), Some(1_000))
    }
}
