//! Exercise requests and REST-polled and streamed subscriptions against public `TxFlow` mainnet.
//! The stream test runs a Nautilus `LiveNode`, so every subscription goes through the data engine
//! with deltas managed and top-ten depth unmanaged, as the engine requires for one book. BTC gets
//! deltas first and ETH depth first; 15 seconds in, each gets the other feed, so both join orders
//! meet a live book. SOL gets both at once. Every market's first delta batch must be a snapshot.
//! The actor keeps an L2 book from the deltas and checks the 200-level window, crossing, and that
//! each top-ten depth after that book's snapshot matches it. It runs for about 75 seconds.
//! The tests take turns because the Nautilus data sender is process-wide.

use std::{
    collections::{BTreeMap, BTreeSet, HashSet},
    num::NonZeroUsize,
    time::Duration,
};

use anyhow::Context;
use nautilus_common::{
    actor::{DataActor, DataActorConfig, DataActorCore},
    clients::DataClient,
    enums::Environment,
    live::{get_runtime, runner::replace_data_event_sender, sender::EventSender},
    messages::{
        DataEvent,
        data::{DataResponse, RequestBars, RequestTrades},
    },
    nautilus_actor,
    timer::TimeEvent,
};
use nautilus_core::{UUID4, UnixNanos};
use nautilus_live::node::{LiveNode, NodeRunMode};
use nautilus_model::{
    data::{Bar, BarType, Data, InstrumentStatus, OrderBookDeltas, OrderBookDepth},
    enums::{BookAction, BookType, MarketStatusAction},
    identifiers::{ActorId, ClientId, InstrumentId, TraderId},
    orderbook::{BookLevel, OrderBook},
};
use nt_dex_txflow::{
    TXFLOW, config::TxflowDataClientConfig, data::TxflowDataClient,
    factories::TxflowDataClientFactory, instrument_id,
};
use tokio::{sync::mpsc, time::timeout};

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

#[derive(Debug)]
struct Watcher {
    core: DataActorCore,
    deltas_first: InstrumentId,
    depth_first: InstrumentId,
    both: InstrumentId,
    bar_type: BarType,
    seen: mpsc::UnboundedSender<Data>,
}

nautilus_actor!(Watcher);

const DEPTH: Option<NonZeroUsize> = NonZeroUsize::new(10);

impl DataActor for Watcher {
    fn on_start(&mut self) -> anyhow::Result<()> {
        let client = Some(ClientId::from(TXFLOW));
        let all = [self.deltas_first, self.depth_first, self.both];
        self.subscribe_book_deltas(
            [self.deltas_first, self.both],
            BookType::L2_MBP,
            None,
            client,
            true,
            None,
        );
        self.subscribe_book_depth(
            [self.depth_first, self.both],
            BookType::L2_MBP,
            DEPTH,
            client,
            false,
            None,
        );
        self.subscribe_instrument_status(all, client, None);
        self.subscribe_bars(self.bar_type, client, None);
        let join = self
            .clock()
            .timestamp_ns()
            .as_u64()
            .saturating_add(15_000_000_000);
        self.clock()
            .set_time_alert_ns("join", join.into(), None, None)
    }

    fn on_stop(&mut self) -> anyhow::Result<()> {
        Ok(())
    }

    fn on_time_event(&mut self, _event: &TimeEvent) -> anyhow::Result<()> {
        let client = Some(ClientId::from(TXFLOW));
        self.subscribe_book_depth(
            [self.deltas_first],
            BookType::L2_MBP,
            DEPTH,
            client,
            false,
            None,
        );
        self.subscribe_book_deltas(
            [self.depth_first],
            BookType::L2_MBP,
            None,
            client,
            true,
            None,
        );
        Ok(())
    }

    fn on_book_deltas(&mut self, deltas: &OrderBookDeltas) -> anyhow::Result<()> {
        self.seen.send(Data::BookDeltas(Box::new(deltas.clone())))?;
        Ok(())
    }

    fn on_book_depth(&mut self, depth: &OrderBookDepth) -> anyhow::Result<()> {
        self.seen.send(Data::BookDepth(Box::new(depth.clone())))?;
        Ok(())
    }

    fn on_instrument_status(&mut self, status: &InstrumentStatus) -> anyhow::Result<()> {
        self.seen.send(Data::InstrumentStatus(*status))?;
        Ok(())
    }

    fn on_bar(&mut self, bar: &Bar) -> anyhow::Result<()> {
        self.seen.send(Data::Bar(*bar))?;
        Ok(())
    }
}

#[derive(Default)]
struct Books {
    markets: BTreeMap<InstrumentId, OrderBook>,
    depth_markets: BTreeSet<InstrumentId>,
    deltas: usize,
    depths: usize,
    compared: usize,
}

fn top(levels: Vec<&BookLevel>) -> Vec<(nautilus_model::types::Price, f64)> {
    levels
        .into_iter()
        .map(|level| (level.price.value, level.size()))
        .collect()
}

impl Books {
    fn on(&mut self, data: &Data) -> anyhow::Result<()> {
        match data {
            Data::BookDeltas(batch) => {
                self.deltas = self.deltas.saturating_add(1);
                let id = batch.instrument_id;
                if !self.markets.contains_key(&id) {
                    anyhow::ensure!(
                        batch.deltas.first().map(|delta| delta.action) == Some(BookAction::Clear),
                        "the first {id} delta batch at {} is not a snapshot",
                        batch.sequence
                    );
                }
                let book = self
                    .markets
                    .entry(id)
                    .or_insert_with(|| OrderBook::new(id, BookType::L2_MBP));
                book.apply_deltas(batch)?;
                let (bids, asks) = (book.bids(None).count(), book.asks(None).count());
                anyhow::ensure!(bids <= 200 && asks <= 200, "window exceeded: {bids}/{asks}");
                if let (Some(bid), Some(ask)) = (book.best_bid_price(), book.best_ask_price()) {
                    anyhow::ensure!(bid < ask, "crossed {id} at {}", batch.sequence);
                }
            }
            Data::BookDepth(depth) => {
                self.depths = self.depths.saturating_add(1);
                self.depth_markets.insert(depth.instrument_id);
                let Some(book) = self.markets.get(&depth.instrument_id) else {
                    return Ok(());
                };
                self.compared = self.compared.saturating_add(1);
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
                    "{} depth differs from the book at {}",
                    depth.instrument_id,
                    depth.sequence
                );
            }
            _ => {}
        }
        Ok(())
    }
}

#[test]
#[ignore = "requires public TxFlow mainnet"]
fn live_book_depth_status_and_bars_through_the_engine() -> anyhow::Result<()> {
    get_runtime().block_on(async {
        let _sender = SENDER.lock().await;
        let ids = ["BTC-USDC", "ETH-USDC", "SOL-USDC"]
            .into_iter()
            .map(instrument_id)
            .collect::<anyhow::Result<Vec<_>>>()?;
        let bar_type: BarType = "BTC-USDC.TXFLOW-1-MINUTE-LAST-EXTERNAL".parse()?;
        let mut node = LiveNode::builder(TraderId::from("TXFLOW-TESTER-001"), Environment::Live)?
            .with_delay_post_stop_secs(0)
            .with_delay_shutdown_secs(0)
            .add_data_client(
                Some(TXFLOW.to_owned()),
                Box::new(TxflowDataClientFactory),
                Box::new(TxflowDataClientConfig::default()),
            )?
            .build()?;
        let (seen, mut events) = mpsc::unbounded_channel();
        node.add_actor(Watcher {
            core: DataActorCore::new(DataActorConfig {
                actor_id: Some(ActorId::from("TXFLOW-WATCHER")),
                ..Default::default()
            }),
            deltas_first: ids[0],
            depth_first: ids[1],
            both: ids[2],
            bar_type,
            seen,
        })?;
        let handle = node.handle();
        let stop = async {
            tokio::time::sleep(Duration::from_secs(75)).await;
            handle.stop();
            anyhow::Ok(())
        };
        tokio::try_join!(node.run_with_mode(NodeRunMode::Hosted), stop)?;
        let mut books = Books::default();
        let (mut statuses, mut bars) = (Vec::new(), Vec::new());
        while let Ok(data) = events.try_recv() {
            books.on(&data)?;
            match data {
                Data::InstrumentStatus(status) => statuses.push(status),
                Data::Bar(bar) => bars.push(bar),
                _ => {}
            }
        }
        println!(
            "deltas {} depths {} compared {} statuses {} bars {}",
            books.deltas,
            books.depths,
            books.compared,
            statuses.len(),
            bars.len()
        );
        anyhow::ensure!(
            books.markets.len() == ids.len(),
            "deltas reached {:?}",
            books.markets.keys().collect::<Vec<_>>()
        );
        anyhow::ensure!(
            books.depth_markets.len() == ids.len(),
            "depth reached {:?}",
            books.depth_markets
        );
        anyhow::ensure!(
            books.deltas > 100 && books.compared > 10,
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
    })
}
