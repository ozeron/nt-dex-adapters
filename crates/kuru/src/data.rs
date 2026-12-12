//! Nautilus lifecycle, REST requests and live subscription demand for public Kuru data.
//! Live books, trades and quotes stream only over the gateway WebSocket. REST serves the market
//! catalog (there is no catalog channel) and explicit instrument, trade and book requests.
//!
//! Historical bars support only 1-MINUTE-LAST-EXTERNAL and omit synthetic minutes. Base volume
//! is summed from finalized REST fills at instrument size precision, with exact high/low checks.
//! Each request is limited to 1,440 minutes.
//!
//! The gateway accepts 16 replay subscriptions per connection, so markets are spread over
//! sockets ("shards") of at most `markets_per_connection` markets. A market stays on the shard
//! that first served it; the first shard opens during `connect`, later shards open on demand and
//! retry with backoff. Each subscription that starts from nothing gets a new generation, so a
//! book or trade stream released and requested again restarts from a fresh snapshot.
//!
//! Instruments load on connect and reload on `instrument_refresh_secs` and on instrument
//! requests. A new market is published and becomes subscribable. A changed definition is
//! published before its spec is swapped, and only then are that market's streams restarted, so
//! no data decoded with a new spec precedes its definition. A delisted or paused market stops
//! streaming but its demand is kept. Ids for another venue are rejected. Books support L2 MBP
//! only; mark, index, funding, depth-10, status and live bar subscriptions are refused.

use std::{
    collections::{HashMap, HashSet, btree_map::Entry},
    num::NonZeroUsize,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use anyhow::Context;
use jiff::Timestamp;
use nautilus_common::{
    clients::DataClient,
    live::{get_runtime, runner::try_get_data_event_sender, sender::EventSender},
    messages::{
        DataEvent,
        data::{
            BarsResponse, BookResponse, DataRequestFailed, DataResponse, InstrumentResponse,
            InstrumentsResponse, RequestBars, RequestBookSnapshot, RequestInstrument,
            RequestInstruments, RequestTrades, SubscribeBars, SubscribeBookDeltas,
            SubscribeBookDepth, SubscribeCustomData, SubscribeFundingRates, SubscribeIndexPrices,
            SubscribeInstrumentClose, SubscribeInstrumentStatus, SubscribeMarkPrices,
            SubscribeQuotes, SubscribeTrades, TradesResponse, UnsubscribeBookDeltas,
            UnsubscribeCustomData, UnsubscribeQuotes, UnsubscribeTrades,
        },
    },
};
use nautilus_core::{
    UUID4, UnixNanos, datetime::try_datetime_to_unix_nanos, time::get_atomic_clock_realtime,
};
use nautilus_model::{
    data::{Bar, BarType},
    enums::{BarAggregation, BookType, PriceType},
    identifiers::{ClientId, InstrumentId, Venue},
    instruments::{Instrument, InstrumentAny},
    types::Quantity,
};
use rust_decimal::Decimal;
use tokio::{
    sync::{mpsc, watch},
    task::JoinHandle,
    time::{sleep, timeout},
};
use tokio_util::sync::CancellationToken;

use crate::{
    common::{MarketSpec, Specs, venue},
    config::KuruDataClientConfig,
    http::KuruHttpClient,
    parse::Listing,
    websocket::{Channel, Demand, Feed, Refresh},
};

type Fanout = Arc<Mutex<Vec<mpsc::UnboundedSender<Refresh>>>>;

#[derive(Debug)]
struct Shard {
    demand: watch::Sender<Demand>,
    task: JoinHandle<()>,
    markets: HashSet<InstrumentId>,
}

#[derive(Debug)]
struct Session {
    shards: Vec<Shard>,
    assigned: HashMap<InstrumentId, usize>,
    generation: AtomicU64,
    fanout: Fanout,
    cancel: CancellationToken,
    refresher: Option<JoinHandle<()>>,
}

impl Drop for Session {
    fn drop(&mut self) {
        self.cancel.cancel();
        for shard in &self.shards {
            shard.task.abort();
        }
        if let Some(task) = &self.refresher {
            task.abort();
        }
    }
}

#[derive(Debug)]
pub struct KuruDataClient {
    client_id: ClientId,
    config: KuruDataClientConfig,
    http: KuruHttpClient,
    sender: EventSender<DataEvent>,
    specs: Specs,
    session: Option<Session>,
}

#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Merge {
    pub added: Vec<InstrumentId>,
    pub changed: Vec<InstrumentId>,
    pub removed: Vec<InstrumentId>,
}

pub(crate) fn merge(current: &HashMap<String, MarketSpec>, listings: &[Listing]) -> Merge {
    let mut out = Merge::default();
    let listed: HashSet<_> = listings.iter().map(|row| row.spec.id).collect();
    for listing in listings {
        match current.get(listing.spec.id.symbol.as_str()) {
            None => out.added.push(listing.spec.id),
            Some(old) if *old != listing.spec => out.changed.push(listing.spec.id),
            Some(_) => {}
        }
    }
    if !listings.is_empty() {
        out.removed = current
            .values()
            .filter(|spec| !listed.contains(&spec.id))
            .map(|spec| spec.id)
            .collect();
    }
    out
}

async fn refresh_listings(
    http: &KuruHttpClient,
    specs: &Specs,
    sender: &EventSender<DataEvent>,
    fanout: &Fanout,
) -> anyhow::Result<Vec<Listing>> {
    let _refresh = specs.refresh_lock.lock().await;
    let listings = http.markets().await?;
    apply_listings(specs, &listings, sender, fanout)?;
    Ok(listings)
}

fn apply_listings(
    specs: &Specs,
    listings: &[Listing],
    sender: &EventSender<DataEvent>,
    fanout: &Fanout,
) -> anyhow::Result<Merge> {
    let mut definitions = specs
        .definitions
        .lock()
        .map_err(|_| anyhow::anyhow!("Kuru definitions lock poisoned"))?;
    let update = specs.write(|current| -> anyhow::Result<Merge> {
        let update = merge(current, listings);
        for listing in listings {
            let mut value = serde_json::to_value(&listing.instrument)?;
            if let Some(fields) = value.as_object_mut() {
                fields.remove("ts_event");
                fields.remove("ts_init");
            }
            let symbol = listing.spec.id.symbol.to_string();
            if definitions.get(&symbol) != Some(&value) {
                sender
                    .send(DataEvent::Data(listing.instrument.clone().into()))
                    .map_err(|_| anyhow::anyhow!("Kuru data receiver closed"))?;
                definitions.insert(symbol.clone(), value);
            }
            current.insert(symbol, listing.spec);
        }
        for id in &update.removed {
            current.remove(id.symbol.as_str());
            definitions.remove(id.symbol.as_str());
        }
        Ok(update)
    })??;
    if !update.changed.is_empty() || !update.removed.is_empty() {
        log::warn!(
            "Kuru definitions changed for {:?} and delisted {:?}",
            update.changed,
            update.removed
        );
    }
    let shards = fanout
        .lock()
        .map_err(|_| anyhow::anyhow!("Kuru shard list poisoned"))?;
    for shard in shards.iter() {
        drop(shard.send(Refresh {
            changed: update.changed.clone(),
        }));
    }
    Ok(update)
}

impl KuruDataClient {
    pub fn new(client_id: ClientId, config: &KuruDataClientConfig) -> anyhow::Result<Self> {
        config.validate()?;
        Ok(Self {
            client_id,
            config: config.clone(),
            http: KuruHttpClient::new(
                &config.url_data,
                &config.url_gateway,
                config.io_timeout_secs,
            )?,
            sender: try_get_data_event_sender().context("Kuru requires a Nautilus data sender")?,
            specs: Specs::default(),
            session: None,
        })
    }

    fn session(&self) -> anyhow::Result<&Session> {
        self.session
            .as_ref()
            .filter(|s| {
                !s.cancel.is_cancelled()
                    && s.shards
                        .first()
                        .is_some_and(|shard| !shard.task.is_finished())
            })
            .context("Kuru data client is disconnected")
    }

    fn spec(&self, id: InstrumentId) -> anyhow::Result<MarketSpec> {
        lookup(&self.specs, id)
    }

    fn feed(&self, cancel: &CancellationToken) -> Feed {
        Feed {
            config: self.config.clone(),
            http: self.http.clone(),
            specs: self.specs.clone(),
            sender: self.sender.clone(),
            cancel: cancel.clone(),
        }
    }

    fn shard_for(&mut self, id: InstrumentId) -> anyhow::Result<usize> {
        let per = self.config.markets_per_connection;
        let feed = {
            let session = self.session()?;
            if let Some(&index) = session.assigned.get(&id) {
                return Ok(index);
            }
            if let Some(index) = session
                .shards
                .iter()
                .position(|shard| shard.markets.len() < per)
            {
                let session = self
                    .session
                    .as_mut()
                    .context("Kuru data client is disconnected")?;
                session
                    .shards
                    .get_mut(index)
                    .context("Kuru shard missing")?
                    .markets
                    .insert(id);
                session.assigned.insert(id, index);
                return Ok(index);
            }
            self.feed(&session.cancel)
        };
        let session = self
            .session
            .as_mut()
            .context("Kuru data client is disconnected")?;
        let (demand, rx) = watch::channel(Demand::new());
        let (refresh, refreshed) = mpsc::unbounded_channel();
        session
            .fanout
            .lock()
            .map_err(|_| anyhow::anyhow!("Kuru shard list poisoned"))?
            .push(refresh);
        let task = get_runtime().spawn(feed.run(None, rx, refreshed));
        let index = session.shards.len();
        session.shards.push(Shard {
            demand,
            task,
            markets: HashSet::from([id]),
        });
        session.assigned.insert(id, index);
        log::info!(
            "Kuru opened connection {} for {id}",
            index.saturating_add(1)
        );
        Ok(index)
    }

    fn add_demand(&mut self, ids: &[InstrumentId], channel: Channel) -> anyhow::Result<()> {
        anyhow::ensure!(!ids.is_empty(), "Kuru subscription has no instruments");
        for &id in ids {
            self.spec(id)?;
        }
        self.session()?;
        for &id in ids {
            let index = self.shard_for(id)?;
            let session = self.session()?;
            let shard = session.shards.get(index).context("Kuru shard missing")?;
            shard.demand.send_if_modified(|current| {
                if let Entry::Vacant(slot) = current.entry((channel, id)) {
                    slot.insert(
                        session
                            .generation
                            .fetch_add(1, Ordering::Relaxed)
                            .wrapping_add(1),
                    );
                    true
                } else {
                    false
                }
            });
        }
        Ok(())
    }

    fn remove_demand(&self, ids: &[InstrumentId], channel: Channel) -> anyhow::Result<()> {
        anyhow::ensure!(!ids.is_empty(), "Kuru subscription has no instruments");
        let Ok(session) = self.session() else {
            return Ok(());
        };
        for id in ids {
            if let Some(shard) = session
                .assigned
                .get(id)
                .and_then(|&index| session.shards.get(index))
            {
                shard
                    .demand
                    .send_if_modified(|current| current.remove(&(channel, *id)).is_some());
            }
        }
        Ok(())
    }

    fn response<F, Fut>(&self, request_id: UUID4, run: F) -> anyhow::Result<()>
    where
        F: FnOnce(KuruHttpClient) -> Fut + Send + 'static,
        Fut: Future<Output = anyhow::Result<DataResponse>> + Send,
    {
        let cancel = self.session()?.cancel.clone();
        let http = self.http.clone();
        let sender = self.sender.clone();
        get_runtime().spawn(async move {
            let result = tokio::select! {
                biased;
                () = cancel.cancelled() => Err(anyhow::anyhow!("Kuru session disconnected")),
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
                cancel.cancel();
                log::warn!("could not deliver Kuru request {request_id}: {error}");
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
        let sender = self.sender.clone();
        let fanout = self.session()?.fanout.clone();
        self.response(request_id, move |http| async move {
            let listings = refresh_listings(&http, &specs, &sender, &fanout).await?;
            response(
                listings.into_iter().map(|row| row.instrument).collect(),
                now(),
            )
        })
    }
}

type Bounds = (Option<UnixNanos>, Option<UnixNanos>);

fn bounds(start: Option<Timestamp>, end: Option<Timestamp>) -> anyhow::Result<Bounds> {
    Ok((
        start.map(try_datetime_to_unix_nanos).transpose()?,
        end.map(try_datetime_to_unix_nanos).transpose()?,
    ))
}

fn validate_bar_type(bar_type: BarType) -> anyhow::Result<()> {
    let spec = bar_type.spec();
    anyhow::ensure!(
        bar_type.is_externally_aggregated()
            && !bar_type.is_composite()
            && spec.step.get() == 1
            && spec.aggregation == BarAggregation::Minute
            && spec.price_type == PriceType::Last,
        "Kuru supports only 1-MINUTE-LAST-EXTERNAL bars"
    );
    Ok(())
}

type BarMinute = (
    Decimal,
    nautilus_model::types::Price,
    nautilus_model::types::Price,
);

fn base_minutes(
    trades: Vec<nautilus_model::data::TradeTick>,
) -> anyhow::Result<HashMap<u64, BarMinute>> {
    let mut minutes = HashMap::<u64, BarMinute>::new();
    let mut keys = HashSet::new();
    for trade in trades {
        anyhow::ensure!(
            keys.insert(trade.trade_id),
            "duplicate bar trade {}",
            trade.trade_id
        );
        let entry = minutes
            .entry(trade.ts_event.as_u64() / 1_000_000_000 / 60)
            .or_insert((Decimal::ZERO, trade.price, trade.price));
        entry.0 = entry
            .0
            .checked_add(trade.size.as_decimal())
            .context("bar volume overflow")?;
        entry.1 = entry.1.max(trade.price);
        entry.2 = entry.2.min(trade.price);
    }
    Ok(minutes)
}

fn candle_bar(
    candle: &crate::http::Candle,
    minute: Option<BarMinute>,
    spec: &MarketSpec,
    bar_type: BarType,
    start: Option<UnixNanos>,
    upper: UnixNanos,
) -> anyhow::Result<Option<Bar>> {
    let second = 1_000_000_000;
    let close = candle
        .open_time
        .checked_add(60)
        .and_then(|secs| secs.checked_mul(second))
        .context("Kuru candle close time overflow")?;
    let event = UnixNanos::from(close);
    if candle.synthetic {
        anyhow::ensure!(
            minute.is_none(),
            "synthetic candle has trades at {}",
            candle.open_time
        );
        return Ok(None);
    }
    let (volume, high, low) = minute.context("traded candle lacks REST trades")?;
    anyhow::ensure!(
        high == candle.high && low == candle.low,
        "candle high/low disagree with trades at {}",
        candle.open_time
    );
    if start.is_some_and(|s| event < s) || event > upper {
        return Ok(None);
    }
    Ok(Some(Bar::new_checked(
        bar_type,
        candle.open,
        candle.high,
        candle.low,
        candle.close,
        Quantity::from_decimal_dp(volume, spec.step.precision)?,
        event,
        event,
    )?))
}

async fn historical_bars(
    http: &KuruHttpClient,
    spec: &MarketSpec,
    bar_type: BarType,
    start: Option<UnixNanos>,
    upper: UnixNanos,
    limit: Option<usize>,
) -> anyhow::Result<Vec<Bar>> {
    validate_bar_type(bar_type)?;
    anyhow::ensure!(
        start.is_none_or(|s| s <= upper),
        "Kuru bar range is reversed"
    );
    let second = 1_000_000_000;
    let upper_secs = upper.as_u64() / second;
    if upper_secs < 60 {
        return Ok(Vec::new());
    }
    let from = start
        .map_or_else(
            || {
                upper_secs.saturating_sub(
                    u64::try_from(limit.unwrap_or(1000))
                        .unwrap_or(u64::MAX)
                        .saturating_mul(60),
                )
            },
            |s| (s.as_u64() / second).saturating_sub(60),
        )
        .checked_div(60)
        .context("minute divisor")?
        .saturating_mul(60);
    let to = (upper_secs.saturating_sub(60) / 60).saturating_mul(60);
    if from > to {
        return Ok(Vec::new());
    }
    anyhow::ensure!(
        to.saturating_sub(from) < 1440 * 60,
        "Kuru bar requests are limited to 1440 minutes"
    );
    let trade_end = to
        .checked_add(59)
        .and_then(|v| v.checked_mul(second))
        .context("bar trade end overflow")?;
    let trade_start = from
        .checked_mul(second)
        .context("bar trade start overflow")?;
    let (candles, trades) = tokio::try_join!(
        http.candles(spec, from, to),
        http.trades(spec, Some(trade_start.into()), Some(trade_end.into()), None),
    )?;
    let mut minutes = base_minutes(trades)?;
    let mut bars = Vec::new();
    for candle in candles {
        let minute = minutes.remove(&(candle.open_time / 60));
        if let Some(bar) = candle_bar(&candle, minute, spec, bar_type, start, upper)? {
            bars.push(bar);
        }
    }
    anyhow::ensure!(minutes.is_empty(), "REST trades have no matching candles");
    if let Some(limit) = limit {
        if start.is_some() {
            bars.truncate(limit);
        } else {
            bars.drain(..bars.len().saturating_sub(limit));
        }
    }
    Ok(bars)
}

fn lookup(specs: &Specs, id: InstrumentId) -> anyhow::Result<MarketSpec> {
    anyhow::ensure!(id.venue == venue(), "{id} is not a Kuru instrument");
    specs
        .get(id.symbol.as_str())?
        .with_context(|| format!("unknown Kuru instrument {id}"))
}

fn now() -> UnixNanos {
    get_atomic_clock_realtime().get_time_ns()
}

#[async_trait::async_trait(?Send)]
impl DataClient for KuruDataClient {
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
        anyhow::ensure!(!self.sender.is_closed(), "Kuru data receiver closed");
        let listings = self.http.markets().await.context("load Kuru markets")?;
        let cancel = CancellationToken::new();
        self.specs = Specs::default();
        let fanout: Fanout = Arc::default();
        apply_listings(&self.specs, &listings, &self.sender, &fanout)?;
        let (demand, rx) = watch::channel(Demand::new());
        let (refresh, refreshed) = mpsc::unbounded_channel();
        fanout
            .lock()
            .map_err(|_| anyhow::anyhow!("Kuru shard list poisoned"))?
            .push(refresh);
        let task = self.feed(&cancel).connect_and_run(rx, refreshed).await?;
        log::info!("Loaded {} Kuru spot markets", listings.len());
        let reload_task = Some({
            let period = Duration::from_secs(if self.config.instrument_refresh_secs == 0 {
                u64::MAX
            } else {
                self.config.instrument_refresh_secs
            });
            let (http, specs, sender, fanout, cancel) = (
                self.http.clone(),
                self.specs.clone(),
                self.sender.clone(),
                fanout.clone(),
                cancel.clone(),
            );
            get_runtime().spawn(async move {
                loop {
                    tokio::select! {
                        () = cancel.cancelled() => break,
                        () = sleep(period), if period.as_secs() != u64::MAX => {},
                        () = specs.refresh_requested.notified() => {},
                    }
                    if sender.is_closed() {
                        cancel.cancel();
                        break;
                    }
                    let result = tokio::select! {
                        () = cancel.cancelled() => break,
                        result = refresh_listings(&http, &specs, &sender, &fanout) => result,
                    };
                    if let Err(error) = result {
                        log::warn!("Kuru market refresh failed: {error:#}");
                    }
                }
            })
        });
        self.session = Some(Session {
            shards: vec![Shard {
                demand,
                task: get_runtime().spawn(task),
                markets: HashSet::new(),
            }],
            assigned: HashMap::new(),
            generation: AtomicU64::new(0),
            fanout,
            cancel,
            refresher: reload_task,
        });
        Ok(())
    }

    async fn disconnect(&mut self) -> anyhow::Result<()> {
        self.stop()?;
        if let Some(mut session) = self.session.take() {
            for shard in &mut session.shards {
                if let Ok(join) = timeout(Duration::from_secs(2), &mut shard.task).await {
                    join?;
                }
            }
        }
        Ok(())
    }

    fn subscribe(&mut self, cmd: SubscribeCustomData) -> anyhow::Result<()> {
        let id = crate::level_detail::subscription_id(&cmd.data_type)?;
        self.add_demand(&[id], Channel::Detail)
    }

    fn unsubscribe(&mut self, cmd: &UnsubscribeCustomData) -> anyhow::Result<()> {
        let id = crate::level_detail::subscription_id(&cmd.data_type)?;
        self.remove_demand(&[id], Channel::Detail)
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

    fn subscribe_book_deltas(&mut self, cmd: SubscribeBookDeltas) -> anyhow::Result<()> {
        anyhow::ensure!(
            cmd.book_type == BookType::L2_MBP,
            "Kuru books require L2 MBP"
        );
        if let Some(depth) = cmd.depth {
            log::info!("Kuru l2Delta streams full depth; requested depth {depth} is ignored");
        }
        self.add_demand(&cmd.instrument_ids, Channel::Depth)
    }

    fn unsubscribe_book_deltas(&mut self, cmd: &UnsubscribeBookDeltas) -> anyhow::Result<()> {
        self.remove_demand(&cmd.instrument_ids, Channel::Depth)
    }

    fn subscribe_book_depth(&mut self, _cmd: SubscribeBookDepth) -> anyhow::Result<()> {
        anyhow::bail!("Kuru has no depth-10 stream; subscribe to book deltas")
    }

    fn subscribe_mark_prices(&mut self, _cmd: SubscribeMarkPrices) -> anyhow::Result<()> {
        anyhow::bail!("Kuru spot markets have no mark price")
    }

    fn subscribe_index_prices(&mut self, _cmd: SubscribeIndexPrices) -> anyhow::Result<()> {
        anyhow::bail!("Kuru spot markets have no index price")
    }

    fn subscribe_funding_rates(&mut self, _cmd: SubscribeFundingRates) -> anyhow::Result<()> {
        anyhow::bail!("Kuru spot markets have no funding rate")
    }

    fn subscribe_bars(&mut self, cmd: SubscribeBars) -> anyhow::Result<()> {
        anyhow::bail!("Kuru has no live bar stream for {:?}", cmd.bar_types)
    }

    fn subscribe_instrument_status(
        &mut self,
        _cmd: SubscribeInstrumentStatus,
    ) -> anyhow::Result<()> {
        anyhow::bail!("Kuru has no instrument status stream")
    }

    fn subscribe_instrument_close(&mut self, _cmd: SubscribeInstrumentClose) -> anyhow::Result<()> {
        anyhow::bail!("Kuru has no instrument close stream")
    }

    fn request_instruments(&self, request: RequestInstruments) -> anyhow::Result<()> {
        let client = request.client_id.unwrap_or(self.client_id);
        let (start, end) = bounds(request.start, request.end)?;
        self.definitions(request.request_id, move |instruments, received| {
            Ok(DataResponse::Instruments(InstrumentsResponse::new(
                request.request_id,
                client,
                venue(),
                instruments,
                start,
                end,
                received,
                request.params,
            )))
        })
    }

    fn request_instrument(&self, request: RequestInstrument) -> anyhow::Result<()> {
        let ids = request.instrument_ids.clone();
        anyhow::ensure!(
            !ids.is_empty(),
            "Kuru instrument request has no instruments"
        );
        for id in &ids {
            anyhow::ensure!(id.venue == venue(), "{id} is not a Kuru instrument");
        }
        let client = request.client_id.unwrap_or(self.client_id);
        let (start, end) = bounds(request.start, request.end)?;
        self.definitions(request.request_id, move |instruments, received| {
            let mut found: Vec<_> = instruments
                .into_iter()
                .filter(|item| ids.contains(&item.id()))
                .collect();
            for id in &ids {
                anyhow::ensure!(
                    found.iter().any(|item| item.id() == *id),
                    "unknown Kuru instrument {id}"
                );
            }
            if let [id] = ids.as_slice() {
                let instrument = found.pop().context("Kuru instrument missing")?;
                return Ok(DataResponse::Instrument(Box::new(InstrumentResponse::new(
                    request.request_id,
                    client,
                    *id,
                    instrument,
                    start,
                    end,
                    received,
                    request.params,
                ))));
            }
            Ok(DataResponse::Instruments(InstrumentsResponse::new(
                request.request_id,
                client,
                venue(),
                found,
                start,
                end,
                received,
                request.params,
            )))
        })
    }

    fn request_book_snapshot(&self, request: RequestBookSnapshot) -> anyhow::Result<()> {
        let id = request.single_instrument_id()?;
        let spec = self.spec(id)?;
        let depth = request.depth.map(NonZeroUsize::get);
        let client = request.client_id.unwrap_or(self.client_id);
        self.response(request.request_id, move |http| async move {
            let book = http.book(&spec, depth).await?;
            Ok(DataResponse::Book(BookResponse::new(
                request.request_id,
                client,
                id,
                book,
                None,
                None,
                now(),
                request.params,
            )))
        })
    }

    fn request_bars(&self, request: RequestBars) -> anyhow::Result<()> {
        let bar_type = request.single_bar_type()?;
        validate_bar_type(bar_type)?;
        let spec = self.spec(bar_type.instrument_id())?;
        let (start, end) = bounds(request.start, request.end)?;
        anyhow::ensure!(
            start.zip(end).is_none_or(|(s, e)| s <= e),
            "Kuru bar range is reversed"
        );
        let upper = end.unwrap_or_else(now).min(now());
        let limit = request.limit.map(NonZeroUsize::get);
        let client = request.client_id.unwrap_or(self.client_id);
        self.response(request.request_id, move |http| async move {
            let data = historical_bars(&http, &spec, bar_type, start, upper, limit).await?;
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

    fn request_trades(&self, request: RequestTrades) -> anyhow::Result<()> {
        anyhow::ensure!(
            !request.instrument_ids.is_empty(),
            "Kuru trade request has no instruments"
        );
        let specs = request
            .instrument_ids
            .iter()
            .map(|&id| self.spec(id))
            .collect::<anyhow::Result<Vec<_>>>()?;
        let ids = request.instrument_ids.clone();
        let (start, end) = bounds(request.start, request.end)?;
        let limit = request.limit.map(NonZeroUsize::get);
        let client = request.client_id.unwrap_or(self.client_id);
        self.response(request.request_id, move |http| async move {
            let mut data = Vec::new();
            for spec in &specs {
                data.extend(http.trades(spec, start, end, limit).await?);
            }
            data.sort_by_key(|tick| tick.ts_init);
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
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fixtures;

    fn bar_trade_body(times: &[u64]) -> anyhow::Result<String> {
        let (_, raw) = fixtures::text("rest-trades-WETH.jsonl")?;
        let mut wire: serde_json::Value = serde_json::from_str(&raw)?;
        let template = wire
            .get("data")
            .and_then(serde_json::Value::as_array)
            .and_then(|rows| rows.first())
            .context("trade template")?
            .clone();
        let mut rows = Vec::new();
        for &time in times {
            for (offset, price) in [(0_u64, "14399900"), (1, "14400100")] {
                let mut row = template.clone();
                row["blockTimestamp"] = serde_json::json!(time);
                row["tradeId"] = serde_json::json!(time.saturating_add(offset).to_string());
                row["price"] = serde_json::json!(price);
                row["filledSize"] = serde_json::json!("10000000000");
                rows.push(row);
            }
        }
        rows.reverse();
        wire["data"] = serde_json::json!(rows);
        wire["pagination"] = serde_json::Value::Null;
        Ok(wire.to_string())
    }

    #[test]
    fn historical_trades_survive_engine_bounds() -> anyhow::Result<()> {
        let spec = fixtures::spec("WETHUSDC")?;
        let (received, raw) = fixtures::text("rest-trades-WETH.jsonl")?;
        let mut data: Vec<_> = crate::parse::rest_trades(raw.as_bytes(), &spec, received)?
            .trades
            .into_iter()
            .map(|(_, tick)| tick)
            .collect();
        data.sort_by_key(|tick| tick.ts_init);
        let start = data.first().context("first")?.ts_event;
        let end = data.last().context("last")?.ts_event;
        let count = data.len();
        let mut response = DataResponse::Trades(TradesResponse::new(
            UUID4::new(),
            ClientId::from("KURU"),
            vec![spec.id],
            data,
            Some(start),
            Some(end),
            now(),
            None,
        ));
        response.trim_to_bounds();
        assert_eq!(response.record_count(), Some(count));
        Ok(())
    }

    #[test]
    fn minimum_only_change_publishes_without_stream_restart() -> anyhow::Result<()> {
        let mut listings = fixtures::markets()?.listings;
        let specs = Specs::default();
        let (tx, mut rx) = mpsc::unbounded_channel();
        let sender = EventSender::from(tx);
        let fanout = Arc::default();
        apply_listings(&specs, &listings, &sender, &fanout)?;
        while rx.try_recv().is_ok() {}
        let listing = listings.first_mut().context("listing")?;
        let InstrumentAny::CurrencyPair(pair) = &mut listing.instrument else {
            anyhow::bail!("pair");
        };
        pair.min_notional = Some(nautilus_model::types::Money::new(25.0, pair.quote_currency));
        let id = pair.id;
        let update = apply_listings(&specs, &listings, &sender, &fanout)?;
        assert_eq!(update.changed.len(), 0);
        let DataEvent::Data(nautilus_model::data::Data::Instrument(pair)) = rx.try_recv()? else {
            anyhow::bail!("instrument");
        };
        assert_eq!(pair.id(), id);
        assert_eq!(
            pair.min_notional().context("minimum")?.as_decimal(),
            Decimal::from(25)
        );
        assert!(rx.try_recv().is_err());
        apply_listings(&specs, &listings, &sender, &fanout)?;
        assert!(rx.try_recv().is_err());
        Ok(())
    }

    #[tokio::test]
    async fn bars_reject_unbounded_history_before_http() -> anyhow::Result<()> {
        let http = KuruHttpClient::new("http://127.0.0.1:1", "http://127.0.0.1:1", 1)?;
        let result = historical_bars(
            &http,
            &fixtures::spec("WETHUSDC")?,
            "WETHUSDC.KURU-1-MINUTE-LAST-EXTERNAL".parse()?,
            Some(0.into()),
            90_000_000_000_000.into(),
            None,
        )
        .await;
        assert!(
            result
                .err()
                .context("expected error")?
                .to_string()
                .contains("1440 minutes")
        );
        Ok(())
    }

    #[test]
    fn bars_reject_candle_trade_disagreement_and_duplicate_fills() -> anyhow::Result<()> {
        let spec = fixtures::spec("WETHUSDC")?;
        let high = spec.price(14_400_100)?;
        let low = spec.price(14_399_900)?;
        let candle = crate::http::Candle {
            open_time: 120,
            open: high,
            high,
            low,
            close: low,
            quote_volume: Decimal::ONE,
            synthetic: false,
        };
        let bar_type = "WETHUSDC.KURU-1-MINUTE-LAST-EXTERNAL".parse()?;
        assert!(
            candle_bar(
                &candle,
                Some((Decimal::ONE, high, high)),
                &spec,
                bar_type,
                None,
                180_000_000_000.into()
            )
            .is_err()
        );
        let (_, raw) = fixtures::text("rest-trades-WETH.jsonl")?;
        let tick = crate::parse::rest_trades(raw.as_bytes(), &spec, now())?
            .trades
            .first()
            .context("fill")?
            .1;
        assert!(base_minutes(vec![tick, tick]).is_err());
        Ok(())
    }

    #[tokio::test]
    async fn concurrent_refreshes_cannot_fetch_or_install_out_of_order() -> anyhow::Result<()> {
        use tokio::{
            io::{AsyncReadExt, AsyncWriteExt},
            net::TcpListener,
        };
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("http://{}", listener.local_addr()?);
        let http = KuruHttpClient::new(&url, &url, 2)?;
        let specs = Specs::default();
        let (tx, mut rx) = mpsc::unbounded_channel();
        let sender = EventSender::from(tx);
        let fanout: Fanout = Arc::default();
        let spawn = || {
            let (http, specs, sender, fanout) =
                (http.clone(), specs.clone(), sender.clone(), fanout.clone());
            tokio::spawn(async move { refresh_listings(&http, &specs, &sender, &fanout).await })
        };
        let first = spawn();
        let (mut socket, _) = listener.accept().await?;
        let mut request = Vec::new();
        while !request.ends_with(b"\r\n\r\n") {
            anyhow::ensure!(socket.read_buf(&mut request).await? > 0, "short request");
        }
        let second = spawn();
        assert!(
            timeout(Duration::from_millis(50), listener.accept())
                .await
                .is_err()
        );
        let (_, body) = fixtures::text("markets.jsonl")?;
        socket
            .write_all(
                format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                )
                .as_bytes(),
            )
            .await?;
        first.await??;
        while rx.try_recv().is_ok() {}
        let (mut socket, _) = listener.accept().await?;
        let mut request = Vec::new();
        while !request.ends_with(b"\r\n\r\n") {
            anyhow::ensure!(socket.read_buf(&mut request).await? > 0, "short request");
        }
        let body = body.replace("10000000000000000000", "25000000000000000000");
        socket
            .write_all(
                format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                )
                .as_bytes(),
            )
            .await?;
        second.await??;
        let mut count = 0;
        while let Ok(DataEvent::Data(nautilus_model::data::Data::Instrument(pair))) = rx.try_recv()
        {
            assert_eq!(
                pair.min_notional().context("minimum")?.as_decimal(),
                Decimal::from(25)
            );
            count += 1;
        }
        assert_eq!(count, 10);
        Ok(())
    }

    #[test]
    fn merge_reports_added_changed_and_delisted_markets() -> anyhow::Result<()> {
        let all = fixtures::markets()?.listings;
        let mut current = HashMap::new();
        let first = merge(&current, &all);
        assert_eq!(first.added.len(), 10);
        for row in &all {
            current.insert(row.spec.id.symbol.to_string(), row.spec);
        }
        let weth = crate::instrument_id("WETHUSDC")?;
        let mon = crate::instrument_id("MONUSDC")?;
        let mut next: Vec<Listing> = all
            .iter()
            .filter(|row| row.spec.id != mon)
            .cloned()
            .collect();
        next.iter_mut()
            .find(|row| row.spec.id == weth)
            .context("WETH")?
            .spec
            .tick_raw = 1000;
        let update = merge(&current, &next);
        assert_eq!(update.added, []);
        assert_eq!(update.changed, [weth]);
        assert_eq!(update.removed, [mon]);
        assert_eq!(
            merge(&current, &[]).removed,
            [],
            "an empty list delists nothing"
        );
        Ok(())
    }

    #[test]
    fn other_venues_and_pre_epoch_bounds_are_rejected() -> anyhow::Result<()> {
        let specs = Specs::default();
        let all = fixtures::markets()?.listings;
        specs.write(|current| {
            for row in &all {
                current.insert(row.spec.id.symbol.to_string(), row.spec);
            }
        })?;
        assert!(lookup(&specs, "WETHUSDC.KURU".parse()?).is_ok());
        assert!(lookup(&specs, "WETHUSDC.OTHER".parse()?).is_err());
        assert!(lookup(&specs, "NOPEUSDC.KURU".parse()?).is_err());
        assert_eq!(bounds(None, None)?, (None, None));
        assert!(bounds(None, Some("1969-12-31T23:59:59Z".parse()?)).is_err());
        Ok(())
    }
    #[tokio::test]
    async fn historical_bars_select_close_times_and_sum_base_volume() -> anyhow::Result<()> {
        use tokio::{
            io::{AsyncReadExt, AsyncWriteExt},
            net::TcpListener,
        };
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("http://{}", listener.local_addr()?);
        let server = tokio::spawn(async move {
            let mut requests = Vec::new();
            for _ in 0..6 {
                let (mut socket, _) = listener.accept().await?;
                let mut request = Vec::new();
                while !request.ends_with(b"\r\n\r\n") {
                    anyhow::ensure!(socket.read_buf(&mut request).await? > 0, "short request");
                }
                let is_trades = String::from_utf8_lossy(&request).contains("/trades?");
                requests.push(String::from_utf8(request)?);
                let body = r#"{"data":{"t":[120,180,240,300],"o":["14400000","14400000","14400000","14400000"],"h":["14400100","14400000","14400100","14400100"],"l":["14399900","14400000","14399900","14399900"],"c":["14400000","14400000","14400000","14400000"],"v":["1234567891234567890","0","2000000000000000000","3000000000000000000"]}}"#;
                let body = if is_trades {
                    bar_trade_body(&[120, 240, 300])?
                } else {
                    body.to_owned()
                };
                socket.write_all(format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).as_bytes()).await?;
            }
            anyhow::Ok(requests)
        });
        let http = KuruHttpClient::new(&url, &url, 5)?;
        let spec = fixtures::spec("WETHUSDC")?;
        let bar_type = "WETHUSDC.KURU-1-MINUTE-LAST-EXTERNAL".parse()?;
        let ns = |s: u64| UnixNanos::from(s.saturating_mul(1_000_000_000));
        let bars = historical_bars(&http, &spec, bar_type, Some(ns(180)), ns(360), None).await?;
        assert_eq!(
            bars.iter().map(|b| b.ts_event).collect::<Vec<_>>(),
            [ns(180), ns(300), ns(360)]
        );
        let first = bars.first().context("first bar")?;
        assert_eq!(first.volume.precision, spec.step.precision);
        assert_eq!(
            first.volume,
            Quantity::from_decimal_dp(Decimal::from(2), spec.step.precision)?
        );
        assert_eq!(first.ts_init, first.ts_event);
        let limited = historical_bars(
            &http,
            &spec,
            bar_type,
            Some(ns(180).as_u64().saturating_add(1).into()),
            ns(360),
            Some(1),
        )
        .await?;
        assert_eq!(limited.len(), 1);
        assert_eq!(limited.first().context("limited bar")?.ts_event, ns(300));
        let latest = historical_bars(&http, &spec, bar_type, None, ns(360), Some(4)).await?;
        assert_eq!(latest.len(), 3);
        let requests = server.await??;
        assert!(
            requests
                .first()
                .context("request")?
                .contains("from=120&to=300")
        );
        assert!(
            historical_bars(&http, &spec, bar_type, Some(ns(400)), ns(360), None)
                .await
                .is_err()
        );
        assert_eq!(
            historical_bars(&http, &spec, bar_type, None, ns(59), None).await?,
            []
        );
        Ok(())
    }

    #[test]
    fn bars_reject_unsupported_specs() -> anyhow::Result<()> {
        for suffix in [
            "5-MINUTE-LAST-EXTERNAL",
            "1-MINUTE-BID-EXTERNAL",
            "1-MINUTE-LAST-INTERNAL",
            "1-SECOND-LAST-EXTERNAL",
        ] {
            assert!(validate_bar_type(format!("WETHUSDC.KURU-{suffix}").parse()?).is_err());
        }
        Ok(())
    }
    #[tokio::test]
    async fn request_bars_survives_engine_bounds_with_base_volume() -> anyhow::Result<()> {
        use tokio::{
            io::{AsyncReadExt, AsyncWriteExt},
            net::TcpListener,
        };
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("http://{}", listener.local_addr()?);
        let server = tokio::spawn(async move {
            for _ in 0..2 {
                let (mut socket, _) = listener.accept().await?;
                let mut request = Vec::new();
                while !request.ends_with(b"\r\n\r\n") {
                    anyhow::ensure!(socket.read_buf(&mut request).await? > 0, "short request");
                }
                let body = r#"{"data":{"t":[120],"o":["14400000"],"h":["14400100"],"l":["14399900"],"c":["14400000"],"v":["1234567891234567890"]}}"#;
                let body = if String::from_utf8_lossy(&request).contains("/trades?") {
                    bar_trade_body(&[120])?
                } else {
                    body.to_owned()
                };
                socket
                .write_all(
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    )
                    .as_bytes(),
                )
                .await?;
            }
            anyhow::Ok(())
        });
        let (sender, mut receiver) = mpsc::unbounded_channel();
        let (demand, _) = watch::channel(Demand::new());
        let specs = Specs::default();
        let spec = fixtures::spec("WETHUSDC")?;
        specs.write(|current| {
            current.insert(spec.id.symbol.to_string(), spec);
        })?;
        let mut client = KuruDataClient {
            client_id: ClientId::from("KURU"),
            config: KuruDataClientConfig::default(),
            http: KuruHttpClient::new(&url, &url, 5)?,
            sender: EventSender::from(sender),
            specs,
            session: Some(Session {
                shards: vec![Shard {
                    demand,
                    task: tokio::spawn(std::future::pending()),
                    markets: HashSet::new(),
                }],
                assigned: HashMap::new(),
                generation: AtomicU64::new(0),
                fanout: Arc::default(),
                cancel: CancellationToken::new(),
                refresher: None,
            }),
        };
        let bar_type = "WETHUSDC.KURU-1-MINUTE-LAST-EXTERNAL".parse()?;
        let request_id = UUID4::new();
        client.request_bars(RequestBars::new(
            bar_type,
            Some("1970-01-01T00:03:00Z".parse()?),
            Some("1970-01-01T00:03:00Z".parse()?),
            NonZeroUsize::new(1),
            None,
            request_id,
            now(),
            None,
        ))?;
        let event = timeout(Duration::from_secs(5), receiver.recv())
            .await?
            .context("response")?;
        let DataEvent::Response(DataResponse::Bars(response)) = event else {
            anyhow::bail!("expected bars response, received {event:?}");
        };
        assert_eq!(response.correlation_id, request_id);
        assert_eq!(response.bar_type, bar_type);
        assert_eq!(response.data.len(), 1);
        let bar = response.data.first().context("bar")?;
        assert_eq!(bar.ts_event, UnixNanos::from(180_000_000_000));
        assert_eq!(bar.volume.precision, spec.step.precision);
        let mut trimmed = DataResponse::Bars(response.clone());
        trimmed.trim_to_bounds();
        assert_eq!(trimmed.record_count(), Some(1));
        assert!(
            client
                .subscribe_bars(SubscribeBars::new(
                    bar_type,
                    Some(client.client_id),
                    None,
                    UUID4::new(),
                    now(),
                    None,
                    None
                ))
                .is_err()
        );
        server.await??;
        client.disconnect().await?;
        Ok(())
    }
}
