//! Captured guest price frames through the parser and a live WebSocket client.

use std::time::Duration;

use anyhow::Context;
use futures_util::{SinkExt, StreamExt};
use nautilus_common::{
    clients::DataClient,
    live::{runner::replace_data_event_sender, sender::EventSender},
    messages::{
        DataEvent,
        data::{SubscribeMarkPrices, UnsubscribeMarkPrices},
    },
};
use nautilus_core::{UUID4, UnixNanos};
use nautilus_model::{
    data::{Data, MarkPriceUpdate},
    identifiers::ClientId,
};
use nt_dex_variational::{
    Market, VARIATIONAL, config::VariationalDataClientConfig, data::VariationalDataClient,
    parse::parse_ws_mark,
};
use serde_json::Value;
use tokio::{
    net::{TcpListener, TcpStream},
    sync::mpsc,
    time::timeout,
};
use tokio_tungstenite::{WebSocketStream, accept_async, tungstenite::Message};

const START: &str = include_str!("../test_data/ws-prices-start.jsonl");
const RECONNECT: &str = include_str!("../test_data/ws-prices-reconnect.jsonl");
const WAIT: Duration = Duration::from_secs(6);

fn captured(session: &str, market: Market) -> anyhow::Result<String> {
    for line in session.lines() {
        let row: Value = serde_json::from_str(line)?;
        if row.get("direction").and_then(Value::as_str) != Some("recv") {
            continue;
        }
        let body = row
            .get("body")
            .and_then(Value::as_str)
            .context("no capture body")?;
        if parse_ws_mark(body.as_bytes(), UnixNanos::default())?.is_some_and(|(id, _)| id == market)
        {
            return Ok(body.to_owned());
        }
    }
    anyhow::bail!("capture has no {market:?} mark")
}

#[test]
fn price_frames_preserve_mark_identity_and_pricing_time() -> anyhow::Result<()> {
    let received = UnixNanos::new(1_795_706_360_900_000_000);
    for (market, price, timestamp) in [
        (Market::Btc, "60114.63", "2026-11-26T15:19:10.009019Z"),
        (Market::Nvda, "148.893", "2026-11-26T15:19:10.380277Z"),
        (Market::Pepe1000, "0.003405", "2026-11-26T15:19:09.406559Z"),
    ] {
        let body = captured(START, market)?;
        let (source, mark) = parse_ws_mark(body.as_bytes(), received)?.context("missing mark")?;
        assert_eq!(source, market);
        assert_eq!(mark.instrument_id, market.id());
        assert_eq!(mark.value.as_decimal(), price.parse()?);
        assert_eq!(mark.value.precision, 16);
        assert_eq!(
            mark.ts_event,
            timestamp
                .parse::<UnixNanos>()
                .map_err(|e| anyhow::anyhow!("{e}"))?
        );
        assert_eq!(mark.ts_init, received);
    }

    let mark = captured(START, Market::Btc)?;
    let unknown = mark.replace("P-BTC-USDC-3600", "P-BTC-USDC-28800");
    assert!(parse_ws_mark(unknown.as_bytes(), received)?.is_none());
    let bad_time = mark.replace("2026-11-26T15:19:10.009019Z", "123");
    assert!(parse_ws_mark(bad_time.as_bytes(), received).is_err());
    Ok(())
}

async fn peer(listener: &TcpListener) -> anyhow::Result<WebSocketStream<TcpStream>> {
    let (socket, _) = timeout(WAIT, listener.accept()).await??;
    Ok(accept_async(socket).await?)
}

async fn control(peer: &mut WebSocketStream<TcpStream>) -> anyhow::Result<Value> {
    let message = timeout(WAIT, peer.next())
        .await?
        .context("socket closed")??;
    Ok(serde_json::from_str(message.to_text()?)?)
}

async fn mark(events: &mut mpsc::UnboundedReceiver<DataEvent>) -> anyhow::Result<MarkPriceUpdate> {
    let event = timeout(WAIT, events.recv())
        .await?
        .context("events closed")?;
    let DataEvent::Data(Data::MarkPrice(mark)) = event else {
        anyhow::bail!("unexpected event {event:?}");
    };
    Ok(mark)
}

fn subscriptions(markets: &[Market]) -> SubscribeMarkPrices {
    SubscribeMarkPrices::new(
        markets.iter().copied().map(Market::id).collect::<Vec<_>>(),
        Some(ClientId::new(VARIATIONAL)),
        None,
        UUID4::new(),
        UnixNanos::default(),
        None,
        None,
    )
}

#[tokio::test]
async fn multiplexed_marks_restore_demand_and_deduplicate_after_reconnect() -> anyhow::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let (sender, mut events) = mpsc::unbounded_channel();
    replace_data_event_sender(EventSender::from(sender));
    let config = VariationalDataClientConfig {
        url_ws: format!("ws://{}/prices", listener.local_addr()?),
        ..Default::default()
    };
    let mut client = VariationalDataClient::new(ClientId::new(VARIATIONAL), &config)?;
    let (connected, first) = tokio::join!(client.connect(), peer(&listener));
    connected?;
    let mut first = first?;
    client.subscribe_mark_prices(subscriptions(&Market::ALL))?;
    let original = control(&mut first).await?;
    let outgoing: Value = START
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .find(|line| line.get("direction").and_then(Value::as_str) == Some("send"))
        .context("missing captured subscription")?;
    let expected: Value = serde_json::from_str(
        outgoing
            .get("body")
            .and_then(Value::as_str)
            .context("missing captured subscription body")?,
    )?;
    assert_eq!(original, expected);
    first.send(Message::Ping("probe".into())).await?;
    let pong = timeout(WAIT, first.next())
        .await?
        .context("missing pong")??;
    assert_eq!(pong, Message::Pong("probe".into()));

    let btc = captured(START, Market::Btc)?;
    first.send(Message::text(btc.clone())).await?;
    first.send(Message::text(btc.clone())).await?;
    first
        .send(Message::text(captured(START, Market::Nvda)?))
        .await?;
    let observed = mark(&mut events).await?;
    assert_eq!(observed.instrument_id, Market::Btc.id());
    assert_eq!(mark(&mut events).await?.instrument_id, Market::Nvda.id());
    drop(first);

    let mut second = peer(&listener).await?;
    assert_eq!(control(&mut second).await?, original);
    second.send(Message::text(btc)).await?;
    second
        .send(Message::text(captured(RECONNECT, Market::Btc)?))
        .await?;
    assert!(mark(&mut events).await?.ts_event > observed.ts_event);

    let nvda = Market::Nvda.id();
    let unsubscribe = UnsubscribeMarkPrices::new(
        nvda,
        None,
        Some(nvda.venue),
        UUID4::new(),
        UnixNanos::default(),
        None,
        None,
    );
    client.unsubscribe_mark_prices(&unsubscribe)?;
    let removed = control(&mut second).await?;
    assert_eq!(
        removed.get("action").and_then(Value::as_str),
        Some("unsubscribe")
    );
    let instruments = removed
        .get("instruments")
        .and_then(Value::as_array)
        .context("missing unsubscribe instruments")?;
    assert_eq!(instruments.len(), 1);
    assert_eq!(
        instruments
            .first()
            .and_then(|row| row.get("underlying"))
            .and_then(Value::as_str),
        Some("NVDA")
    );
    second
        .send(Message::text(captured(RECONNECT, Market::Nvda)?))
        .await?;
    second
        .send(Message::text(captured(RECONNECT, Market::Pepe1000)?))
        .await?;
    assert_eq!(
        mark(&mut events).await?.instrument_id,
        Market::Pepe1000.id()
    );
    client.disconnect().await?;
    assert!(client.is_disconnected());
    Ok(())
}
