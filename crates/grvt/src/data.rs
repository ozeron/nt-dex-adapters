//! Nautilus lifecycle, REST requests and live subscription demand for public GRVT data.
//! `book.d` always streams full depth, so a requested depth only bounds REST snapshots.
//! Instrument requests return fresh listings. New listings become subscribable at once. Changed
//! and delisted markets are handed to the live feed, which swaps the spec, publishes the new
//! definition and only then resubscribes that market, so no data decoded with a new spec precedes
//! its definition. Delisted markets stop streaming and can no longer be subscribed. Demand is
//! kept. Each subscription that starts from nothing gets a new generation, so a book or trade
//! stream released and requested again restarts from a fresh snapshot even when the two changes
//! coalesce. Ids for another venue are rejected. Instrument and trade requests may name several
//! instruments. A request bound that cannot be expressed in Unix nanoseconds is rejected rather
//! than dropped. External bars are only available through `request_bars`.

use std::{
    collections::{HashSet, btree_map::Entry},
    num::NonZeroUsize,
    sync::atomic::{AtomicU64, Ordering},
    time::Duration,
};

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
            SubscribeBars, SubscribeBookDeltas, SubscribeFundingRates, SubscribeIndexPrices,
            SubscribeMarkPrices, SubscribeQuotes, SubscribeTrades, TradesResponse,
            UnsubscribeBookDeltas, UnsubscribeFundingRates, UnsubscribeIndexPrices,
            UnsubscribeMarkPrices, UnsubscribeQuotes, UnsubscribeTrades,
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
    websocket::{Demand, Feed, Refresh, Specs},
};

#[derive(Debug)]
struct Session {
    demand: watch::Sender<Demand>,
    generation: AtomicU64,
    refresh: mpsc::UnboundedSender<Refresh>,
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
        lookup(&self.specs, id)
    }

    fn add_demand(&self, ids: &[InstrumentId], kind: Channel) -> anyhow::Result<()> {
        anyhow::ensure!(!ids.is_empty(), "GRVT subscription has no instruments");
        for &id in ids {
            self.spec(id)?;
        }
        let session = self.session()?;
        session.demand.send_if_modified(|current| {
            let mut added = false;
            for &id in ids {
                if let Entry::Vacant(slot) = current.entry((kind, id)) {
                    slot.insert(
                        session
                            .generation
                            .fetch_add(1, Ordering::Relaxed)
                            .wrapping_add(1),
                    );
                    added = true;
                }
            }
            added
        });
        Ok(())
    }

    fn remove_demand(&self, ids: &[InstrumentId], kind: Channel) -> anyhow::Result<()> {
        anyhow::ensure!(!ids.is_empty(), "GRVT subscription has no instruments");
        if !self.is_connected() {
            return Ok(());
        }
        self.session()?.demand.send_if_modified(|current| {
            let mut removed = false;
            for &id in ids {
                removed |= current.remove(&(kind, id)).is_some();
            }
            removed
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
            let update = merge_specs(&specs, &listings)?;
            if !update.changed.is_empty() || !update.removed.is_empty() {
                log::warn!(
                    "GRVT definitions changed for {:?} and delisted {:?}",
                    update
                        .changed
                        .iter()
                        .map(|row| row.spec.id)
                        .collect::<Vec<_>>(),
                    update.removed
                );
                refresh
                    .send(update)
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

pub(crate) fn merge_specs(specs: &Specs, listings: &[Listing]) -> anyhow::Result<Refresh> {
    let mut current = specs
        .write()
        .map_err(|_| anyhow::anyhow!("GRVT specs lock poisoned"))?;
    let mut update = Refresh::default();
    let mut listed = HashSet::new();
    for listing in listings {
        let spec = listing.spec;
        listed.insert(spec.id.symbol);
        match current.get(spec.id.symbol.as_str()) {
            None => drop(current.insert(spec.id.symbol.to_string(), spec)),
            Some(old) if !same_spec(old, &spec) => update.changed.push(listing.clone()),
            Some(_) => {}
        }
    }
    if !listings.is_empty() {
        update.removed = current
            .values()
            .filter(|spec| !listed.contains(&spec.id.symbol))
            .map(|spec| spec.id)
            .collect();
    }
    Ok(update)
}

fn bound<T: std::fmt::Display>(
    value: Option<T>,
    nanos: Option<UnixNanos>,
) -> anyhow::Result<Option<UnixNanos>> {
    match (value, nanos) {
        (Some(time), None) => anyhow::bail!("GRVT request bound {time} is before the Unix epoch"),
        (_, nanos) => Ok(nanos),
    }
}

fn lookup(specs: &Specs, id: InstrumentId) -> anyhow::Result<TickSpec> {
    anyhow::ensure!(id.venue == venue(), "{id} is not a GRVT instrument");
    specs
        .read()
        .map_err(|_| anyhow::anyhow!("GRVT specs lock poisoned"))?
        .get(id.symbol.as_str())
        .copied()
        .with_context(|| format!("unknown GRVT instrument {id}"))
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
            http: self.http.clone(),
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
            generation: AtomicU64::new(0),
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

    fn subscribe_bars(&mut self, cmd: SubscribeBars) -> anyhow::Result<()> {
        anyhow::bail!(
            "GRVT has no live bar stream for {:?}; use request_bars",
            cmd.bar_types
        )
    }

    fn request_instruments(&self, request: RequestInstruments) -> anyhow::Result<()> {
        let client = request.client_id.unwrap_or(self.client_id);
        let (start, end) = (
            bound(request.start, datetime_to_unix_nanos(request.start))?,
            bound(request.end, datetime_to_unix_nanos(request.end))?,
        );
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
            "GRVT instrument request has no instruments"
        );
        for id in &ids {
            anyhow::ensure!(id.venue == venue(), "{id} is not a GRVT instrument");
        }
        let client = request.client_id.unwrap_or(self.client_id);
        let (start, end) = (
            bound(request.start, datetime_to_unix_nanos(request.start))?,
            bound(request.end, datetime_to_unix_nanos(request.end))?,
        );
        self.definitions(request.request_id, move |instruments, received| {
            let mut found = instruments
                .into_iter()
                .filter(|item| ids.contains(&item.id()))
                .collect::<Vec<_>>();
            for id in &ids {
                anyhow::ensure!(
                    found.iter().any(|item| item.id() == *id),
                    "unknown GRVT instrument {id}"
                );
            }
            if let [id] = ids.as_slice() {
                let instrument = found.pop().context("GRVT instrument missing")?;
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
        let start = bound(request.start, datetime_to_unix_nanos(request.start))?;
        let end = bound(request.end, datetime_to_unix_nanos(request.end))?;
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
        let start = bound(request.start, datetime_to_unix_nanos(request.start))?;
        let end = bound(request.end, datetime_to_unix_nanos(request.end))?;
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
        let start = bound(request.start, datetime_to_unix_nanos(request.start))?;
        let end = bound(request.end, datetime_to_unix_nanos(request.end))?;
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

#[cfg(test)]
mod tests {
    use super::*;

    fn listings() -> anyhow::Result<Vec<Listing>> {
        let row: serde_json::Value = serde_json::from_str(
            include_str!("../test_data/all-instruments.jsonl")
                .lines()
                .next()
                .context("fixture")?,
        )?;
        let raw = row
            .get("raw")
            .and_then(serde_json::Value::as_str)
            .context("raw")?;
        crate::parse::instruments(raw.as_bytes(), UnixNanos::default())
    }

    #[test]
    fn refresh_adds_new_markets_and_hands_changes_and_delistings_to_the_feed() -> anyhow::Result<()>
    {
        let all = listings()?;
        let specs = Specs::default();
        let first = merge_specs(&specs, &all)?;
        assert!(first.changed.is_empty() && first.removed.is_empty());
        let btc = crate::instrument_id("BTC_USDT_Perp")?;
        let eth = crate::instrument_id("ETH_USDT_Perp")?;
        let mut next: Vec<Listing> = all
            .iter()
            .filter(|row| row.spec.id != btc)
            .cloned()
            .collect();
        let row = next
            .iter_mut()
            .find(|row| row.spec.id == eth)
            .context("ETH")?;
        let before = row.spec;
        row.spec.min_size = "0.1".parse().map_err(anyhow::Error::msg)?;
        let update = merge_specs(&specs, &next)?;
        assert_eq!(update.removed, [btc]);
        assert_eq!(
            update
                .changed
                .iter()
                .map(|row| row.spec.id)
                .collect::<Vec<_>>(),
            [eth]
        );
        assert!(
            same_spec(&lookup(&specs, eth)?, &before),
            "the feed swaps a changed spec after publishing its definition"
        );
        assert!(
            lookup(&specs, btc).is_ok(),
            "the feed removes a delisted spec"
        );
        assert_eq!(merge_specs(&specs, &[])?.removed, []);
        Ok(())
    }

    #[test]
    fn other_venues_and_pre_epoch_bounds_are_rejected() -> anyhow::Result<()> {
        let specs = Specs::default();
        merge_specs(&specs, &listings()?)?;
        assert!(lookup(&specs, "BTC_USDT_Perp.GRVT".parse()?).is_ok());
        assert!(lookup(&specs, "BTC_USDT_Perp.OTHER".parse()?).is_err());
        let epoch = UnixNanos::default();
        assert_eq!(bound::<&str>(None, None)?, None);
        assert_eq!(
            bound(Some("1970-01-01T00:00:00Z"), Some(epoch))?,
            Some(epoch)
        );
        assert!(bound(Some("1969-12-31T23:59:59Z"), None).is_err());
        Ok(())
    }
}
