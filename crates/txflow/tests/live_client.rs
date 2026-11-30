//! Exercise requests and REST-polled and streamed subscriptions against public `TxFlow` mainnet.
//! The stream test keeps an L2 book from the published deltas and checks the 200-level window,
//! crossing, and that every top-ten depth matches that book. It runs for about 75 seconds.
//! The tests take turns because the Nautilus data sender is process-wide.

use std::{collections::HashSet, num::NonZeroUsize, time::Duration};

use anyhow::Context;
use nautilus_common::{
    clients::DataClient,
    live::{runner::replace_data_event_sender, sender::EventSender},
    messages::{
        DataEvent,
        data::{
            DataResponse, RequestBars, RequestTrades, SubscribeBars, SubscribeBookDeltas,
            SubscribeBookDepth, SubscribeInstrumentStatus,
        },
    },
};
use nautilus_core::{UUID4, UnixNanos};
use nautilus_model::{
    data::{BarType, Data},
    enums::{BookType, MarketStatusAction},
    identifiers::{ClientId, InstrumentId},
    orderbook::OrderBook,
};
use nt_dex_txflow::{config::TxflowDataClientConfig, data::TxflowDataClient, instrument_id};
use tokio::{
    sync::mpsc,
    time::{Instant, timeout},
};

const INTERVALS: [&str; 11] = [
    "1-MINUTE",
    "3-MINUTE",
    "5-MINUTE",
    "15-MINUTE",
    "30-MINUTE",
    "1-HOUR",
    "2-HOUR",
    "4-HOUR",
    "8-HOUR",
    "12-HOUR",
    "1-DAY",
];

static SENDER: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn client() -> anyhow::Result<(TxflowDataClient, mpsc::UnboundedReceiver<DataEvent>)> {
    let (sender, receiver) = mpsc::unbounded_channel();
    replace_data_event_sender(EventSender::from(sender));
    let client =
        TxflowDataClient::new(ClientId::from("TXFLOW"), &TxflowDataClientConfig::default())?;
    Ok((client, receiver))
}

#[tokio::test]
#[ignore = "requires public TxFlow mainnet"]
async fn live_bar_and_trade_requests() -> anyhow::Result<()> {
    let _sender = SENDER.lock().await;
    let (mut client, mut receiver) = client()?;
    client.connect().await?;
    let id = instrument_id("BTC-USDC")?;
    let mut outstanding = HashSet::new();
    for interval in INTERVALS {
        let bar_type: BarType = format!("{id}-{interval}-LAST-EXTERNAL").parse()?;
        let request_id = UUID4::new();
        client.request_bars(RequestBars::new(
            bar_type,
            None,
            None,
            NonZeroUsize::new(40),
            None,
            request_id,
            UnixNanos::default(),
            None,
        ))?;
        outstanding.insert(request_id);
    }
    let trades_id = UUID4::new();
    client.request_trades(RequestTrades::new(
        id,
        None,
        None,
        NonZeroUsize::new(25),
        None,
        trades_id,
        UnixNanos::default(),
        None,
    ))?;
    outstanding.insert(trades_id);
    while !outstanding.is_empty() {
        let event = timeout(Duration::from_secs(30), receiver.recv())
            .await?
            .context("receiver closed")?;
        match event {
            DataEvent::RequestFailed(failure) => {
                anyhow::bail!("request {} failed: {}", failure.request_id, failure.reason)
            }
            DataEvent::Response(DataResponse::Bars(response)) => {
                anyhow::ensure!(outstanding.remove(&response.correlation_id));
                let bars = &response.data;
                anyhow::ensure!(
                    bars.len() == 40,
                    "{} bars for {}",
                    bars.len(),
                    response.bar_type
                );
                anyhow::ensure!(
                    bars.windows(2)
                        .all(|pair| matches!(pair, [a, b] if a.ts_event < b.ts_event)),
                    "unordered bars for {}",
                    response.bar_type
                );
            }
            DataEvent::Response(DataResponse::Trades(response)) => {
                anyhow::ensure!(outstanding.remove(&response.correlation_id));
                anyhow::ensure!(response.data.len() == 25);
            }
            _ => {}
        }
    }
    client.disconnect().await
}

struct Books {
    markets: Vec<(InstrumentId, OrderBook)>,
    deltas: usize,
    depths: usize,
}

impl Books {
    fn book(&mut self, id: InstrumentId) -> anyhow::Result<&mut OrderBook> {
        self.markets
            .iter_mut()
            .find(|(book_id, _)| *book_id == id)
            .map(|(_, book)| book)
            .context("unexpected market")
    }

    fn on(&mut self, data: &Data) -> anyhow::Result<()> {
        match data {
            Data::BookDeltas(batch) => {
                self.deltas = self.deltas.saturating_add(1);
                let book = self.book(batch.instrument_id)?;
                book.apply_deltas(batch)?;
                let (bids, asks) = (book.bids(None).count(), book.asks(None).count());
                anyhow::ensure!(bids <= 200 && asks <= 200, "window exceeded: {bids}/{asks}");
                if let (Some(bid), Some(ask)) = (book.best_bid_price(), book.best_ask_price()) {
                    anyhow::ensure!(
                        bid < ask,
                        "crossed {} at {}",
                        batch.instrument_id,
                        batch.sequence
                    );
                }
            }
            Data::BookDepth(depth) => {
                self.depths = self.depths.saturating_add(1);
                let book = self.book(depth.instrument_id)?;
                let top = |levels: Vec<_>| {
                    levels
                        .into_iter()
                        .map(|level: &nautilus_model::orderbook::BookLevel| {
                            (level.price.value, level.size())
                        })
                        .collect::<Vec<_>>()
                };
                let ours = (
                    top(book.bids(Some(10)).collect()),
                    top(book.asks(Some(10)).collect()),
                );
                let theirs = (
                    depth
                        .bids
                        .iter()
                        .map(|o| (o.price, o.size.as_f64()))
                        .collect::<Vec<_>>(),
                    depth
                        .asks
                        .iter()
                        .map(|o| (o.price, o.size.as_f64()))
                        .collect::<Vec<_>>(),
                );
                anyhow::ensure!(
                    ours == theirs,
                    "depth differs from book at {}",
                    depth.sequence
                );
            }
            _ => {}
        }
        Ok(())
    }
}

fn subscribe(
    client: &mut TxflowDataClient,
    ids: &[InstrumentId],
    bar_type: BarType,
) -> anyhow::Result<()> {
    let venue_client = Some(ClientId::from("TXFLOW"));
    client.subscribe_book_deltas(SubscribeBookDeltas::new(
        ids.to_vec(),
        BookType::L2_MBP,
        venue_client,
        None,
        UUID4::new(),
        UnixNanos::default(),
        None,
        true,
        None,
        None,
    ))?;
    client.subscribe_book_depth(SubscribeBookDepth::new(
        ids.to_vec(),
        BookType::L2_MBP,
        venue_client,
        None,
        UUID4::new(),
        UnixNanos::default(),
        NonZeroUsize::new(10),
        false,
        None,
        None,
    ))?;
    client.subscribe_instrument_status(SubscribeInstrumentStatus::new(
        ids.to_vec(),
        venue_client,
        None,
        UUID4::new(),
        UnixNanos::default(),
        None,
        None,
    ))?;
    client.subscribe_bars(SubscribeBars::new(
        bar_type,
        venue_client,
        None,
        UUID4::new(),
        UnixNanos::default(),
        None,
        None,
    ))?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires public TxFlow mainnet"]
async fn live_book_depth_status_and_bars() -> anyhow::Result<()> {
    let _sender = SENDER.lock().await;
    let (mut client, mut receiver) = client()?;
    client.connect().await?;
    let ids = ["BTC-USDC", "ETH-USDC", "SOL-USDC"]
        .into_iter()
        .map(instrument_id)
        .collect::<anyhow::Result<Vec<_>>>()?;
    let bar_type: BarType = "BTC-USDC.TXFLOW-1-MINUTE-LAST-EXTERNAL".parse()?;
    subscribe(&mut client, &ids, bar_type)?;
    let mut books = Books {
        markets: ids
            .iter()
            .map(|&id| (id, OrderBook::new(id, BookType::L2_MBP)))
            .collect(),
        deltas: 0,
        depths: 0,
    };
    let mut statuses = Vec::new();
    let mut bars = Vec::new();
    let until = Instant::now()
        .checked_add(Duration::from_secs(75))
        .context("deadline")?;
    while Instant::now() < until {
        let Ok(event) = timeout(Duration::from_secs(5), receiver.recv()).await else {
            continue;
        };
        let Some(DataEvent::Data(data)) = event else {
            continue;
        };
        books.on(&data)?;
        match data {
            Data::InstrumentStatus(status) => statuses.push(status),
            Data::Bar(bar) => bars.push(bar),
            _ => {}
        }
    }
    client.disconnect().await?;
    println!(
        "deltas {} depths {} statuses {} bars {}",
        books.deltas,
        books.depths,
        statuses.len(),
        bars.len()
    );
    anyhow::ensure!(
        books.deltas > 100 && books.depths > 10,
        "too little book traffic"
    );
    anyhow::ensure!(
        statuses.len() == ids.len()
            && statuses
                .iter()
                .all(|s| s.action == MarketStatusAction::Trading),
        "statuses {statuses:?}"
    );
    anyhow::ensure!(
        bars.iter().all(|bar| bar.bar_type == bar_type) && !bars.is_empty(),
        "bars {bars:?}"
    );
    Ok(())
}
