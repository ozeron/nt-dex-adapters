//! Run the Kuru data client against mainnet and check what it publishes.
//!
//! Every active market is subscribed to books, trades and quotes over sockets of four markets.
//! Each book must start with a `Clear`, end every batch with `F_LAST` and never cross. While the
//! feed runs, the gateway REST book is read every few seconds. Trades and deltas share one
//! `marketSeq` domain, so the published book in force at the REST `market_seq` (the last batch at
//! or below it, once a later batch proves nothing else came between) must equal it level by
//! level. Trades must be unique, and
//! the trades of each complete second between the first and last live trade must equal the
//! venue's REST history for that span. `KURU_LIVE_SECS` sets the run length (default 120).
//! Run with `cargo test -p nt-dex-kuru --test integration live_client:: -- --ignored --nocapture`.

#![allow(
    clippy::too_many_lines,
    clippy::arithmetic_side_effects,
    reason = "one end-to-end live scenario counting events"
)]

use std::{
    collections::{BTreeMap, BTreeSet, HashMap, VecDeque},
    time::Duration,
};

use anyhow::Context;
use nautilus_common::{
    clients::DataClient,
    live::{runner::replace_data_event_sender, sender::EventSender},
    messages::{
        DataEvent,
        data::{SubscribeBookDeltas, SubscribeQuotes, SubscribeTrades},
    },
};
use nautilus_core::{UUID4, UnixNanos};
use nautilus_model::{
    data::Data,
    enums::{BookAction, BookType, RecordFlag},
    identifiers::{ClientId, InstrumentId},
    orderbook::OrderBook,
};
use nt_dex_kuru::{config::KuruDataClientConfig, data::KuruDataClient, http::KuruHttpClient};
use rust_decimal::Decimal;
use tokio::{sync::mpsc, time::Instant};

type Levels = (Vec<(Decimal, Decimal)>, Vec<(Decimal, Decimal)>);

fn levels(book: &OrderBook) -> Levels {
    (
        book.bids_as_map(None).into_iter().collect(),
        book.asks_as_map(None).into_iter().collect(),
    )
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires public Kuru mainnet"]
async fn live_feed_matches_the_venue() -> anyhow::Result<()> {
    let seconds: u64 = std::env::var("KURU_LIVE_SECS")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(120);
    let (sender, mut receiver) = mpsc::unbounded_channel();
    replace_data_event_sender(EventSender::from(sender));
    let config = KuruDataClientConfig {
        markets_per_connection: 4,
        ..KuruDataClientConfig::default()
    };
    let http = KuruHttpClient::new(&config.url_data, &config.url_gateway, 10)?;
    let listings = http.markets().await?;
    let specs: HashMap<InstrumentId, _> =
        listings.iter().map(|row| (row.spec.id, row.spec)).collect();
    let ids: Vec<InstrumentId> = specs.keys().copied().collect();
    let client_id = ClientId::from("KURU");
    let mut client = KuruDataClient::new(client_id, &config)?;
    client.connect().await?;
    let now = UnixNanos::default();
    client.subscribe_book_deltas(SubscribeBookDeltas::new(
        ids.clone(),
        BookType::L2_MBP,
        Some(client_id),
        None,
        UUID4::new(),
        now,
        None,
        false,
        None,
        None,
    ))?;
    client.subscribe_trades(SubscribeTrades::new(
        ids.clone(),
        Some(client_id),
        None,
        UUID4::new(),
        now,
        None,
        None,
    ))?;
    client.subscribe_quotes(SubscribeQuotes::new(
        ids.clone(),
        Some(client_id),
        None,
        UUID4::new(),
        now,
        None,
        None,
    ))?;

    let (checks_tx, mut checks) = mpsc::unbounded_channel();
    let probe = {
        let http = http.clone();
        let specs = specs.clone();
        tokio::spawn(async move {
            loop {
                for spec in specs.values() {
                    if let Ok((_, seq, book)) = http.sequenced_book(spec, None).await {
                        drop(checks_tx.send((spec.id, seq, levels(&book))));
                    }
                }
                tokio::time::sleep(Duration::from_secs(5)).await;
            }
        })
    };

    let mut books: HashMap<InstrumentId, OrderBook> = HashMap::new();
    let mut history: HashMap<InstrumentId, VecDeque<(u64, Levels)>> = HashMap::new();
    let mut pending: Vec<(InstrumentId, u64, Levels)> = Vec::new();
    let mut trades: HashMap<InstrumentId, BTreeMap<String, UnixNanos>> = HashMap::new();
    let mut counts: BTreeMap<&str, usize> = BTreeMap::new();
    let (mut matched, mut compared) = (0_usize, 0_usize);
    let deadline = Instant::now() + Duration::from_secs(seconds);
    loop {
        tokio::select! {
            () = tokio::time::sleep_until(deadline) => break,
            Some(check) = checks.recv() => pending.push(check),
            event = receiver.recv() => {
                let Some(DataEvent::Data(data)) = event else { continue };
                match data {
                    Data::BookDeltas(batch) => {
                        *counts.entry("book batches").or_default() += 1;
                        let id = batch.instrument_id;
                        let first = batch.deltas.first().context("empty batch")?;
                        anyhow::ensure!(
                            books.contains_key(&id) || first.action == BookAction::Clear,
                            "{id} did not start with a snapshot"
                        );
                        let book = books
                            .entry(id)
                            .or_insert_with(|| OrderBook::new(id, BookType::L2_MBP));
                        anyhow::ensure!(
                            batch.deltas.last().is_some_and(|d| RecordFlag::F_LAST.matches(d.flags)),
                            "{id} batch without F_LAST"
                        );
                        if first.action == BookAction::Clear {
                            *counts.entry("snapshots").or_default() += 1;
                        }
                        book.apply_deltas(&batch)?;
                        if let (Some(bid), Some(ask)) = (book.best_bid_price(), book.best_ask_price()) {
                            anyhow::ensure!(bid < ask, "{id} crossed at {bid} >= {ask}");
                        }
                        let rows = history.entry(id).or_default();
                        rows.push_back((batch.sequence, levels(book)));
                        if rows.len() > 5_000 {
                            rows.pop_front();
                        }
                    }
                    Data::Trade(tick) => {
                        *counts.entry("trades").or_default() += 1;
                        let previous = trades
                            .entry(tick.instrument_id)
                            .or_default()
                            .insert(tick.trade_id.to_string(), tick.ts_event);
                        anyhow::ensure!(previous.is_none(), "duplicate trade {}", tick.trade_id);
                    }
                    Data::Quote(quote) => {
                        *counts.entry("quotes").or_default() += 1;
                        anyhow::ensure!(quote.bid_price < quote.ask_price, "crossed quote {quote}");
                    }
                    _ => {}
                }
            }
        }
        pending.retain(|(id, seq, rest)| {
            let Some(rows) = history.get(id) else {
                return true;
            };
            if rows.back().is_none_or(|(last, _)| last <= seq) {
                return true;
            }
            let Some(index) = rows.iter().rposition(|(sequence, _)| sequence <= seq) else {
                return false;
            };
            let ours = &rows[index].1;
            compared += 1;
            if ours == rest {
                matched += 1;
            } else {
                eprintln!("{id} at {seq}: published {ours:?} != gateway {rest:?}");
            }
            false
        });
    }
    probe.abort();
    client.disconnect().await?;
    eprintln!("{counts:?}; book checkpoints matched {matched} of {compared}");
    anyhow::ensure!(
        books.len() == ids.len(),
        "only {} of {} books arrived",
        books.len(),
        ids.len()
    );
    anyhow::ensure!(
        compared > 0 && matched == compared,
        "book checkpoints matched {matched} of {compared}"
    );

    let mut reconciled = 0;
    for (id, live) in &trades {
        let (Some(first), Some(last)) = (live.values().min(), live.values().max()) else {
            continue;
        };
        let second = 1_000_000_000;
        let start = UnixNanos::from(first.as_u64() + second);
        let end = UnixNanos::from(last.as_u64().saturating_sub(second));
        if start > end {
            continue;
        }
        let rest: BTreeSet<String> = http
            .trades(&specs[id], Some(start), Some(end), None)
            .await?
            .into_iter()
            .map(|tick| tick.trade_id.to_string())
            .collect();
        let ours: BTreeSet<String> = live
            .iter()
            .filter(|&(_, at)| *at >= start && *at <= end)
            .map(|(trade, _)| trade.clone())
            .collect();
        anyhow::ensure!(
            ours == rest,
            "{id} trades differ: live {ours:?} REST {rest:?}"
        );
        reconciled += ours.len();
    }
    eprintln!("reconciled {reconciled} trades with REST history");
    Ok(())
}
