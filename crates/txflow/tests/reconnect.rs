//! Loopback sessions exercise demand restoration, mixed REST and socket ordering and shutdown.

use std::time::Duration;

use anyhow::Context;
use futures_util::{SinkExt, StreamExt};
use nautilus_common::{
    clients::DataClient,
    live::{runner::replace_data_event_sender, sender::EventSender},
    messages::{
        DataEvent,
        data::{SubscribeInstrumentStatus, SubscribeMarkPrices, SubscribeTrades},
    },
};
use nautilus_core::UUID4;
use nautilus_model::{
    data::{
        Data::{Instrument, InstrumentStatus, MarkPrice},
        HasTsInit,
    },
    identifiers::ClientId,
};
use nt_dex_txflow::{config::TxflowDataClientConfig, data::TxflowDataClient, instrument_id};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::mpsc,
    time::timeout,
};
use tokio_tungstenite::{WebSocketStream, accept_async, tungstenite::Message};

fn raw(fixture: &str) -> anyhow::Result<String> {
    #[derive(serde::Deserialize)]
    struct Capture {
        raw: String,
    }
    Ok(serde_json::from_str::<Capture>(fixture)?.raw)
}

async fn metadata_request(http: &TcpListener) -> anyhow::Result<TcpStream> {
    let (mut socket, _) = http.accept().await?;
    let mut request = Vec::new();
    while !request.ends_with(b"}") {
        anyhow::ensure!(
            socket.read_buf(&mut request).await? > 0,
            "incomplete metadata request"
        );
    }
    assert!(String::from_utf8_lossy(&request).contains("perpMeta"));
    Ok(socket)
}

async fn reply(mut socket: TcpStream, body: &str) -> anyhow::Result<()> {
    let response = format!(
        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    socket.write_all(response.as_bytes()).await?;
    Ok(())
}

#[tokio::test]
async fn explicit_reconnect_restores_trade_subscription() -> anyhow::Result<()> {
    let http = TcpListener::bind("127.0.0.1:0").await?;
    let ws = TcpListener::bind("127.0.0.1:0").await?;
    let config = TxflowDataClientConfig {
        url_http: format!("http://{}", http.local_addr()?),
        url_ws: format!("ws://{}", ws.local_addr()?),
        ..Default::default()
    };
    let http_task = tokio::spawn(async move {
        let body = raw(include_str!("../test_data/perpMeta.jsonl"))?;
        for _ in 0..2 {
            reply(metadata_request(&http).await?, &body).await?;
        }
        anyhow::Ok(())
    });
    let (sub, mut seen) = mpsc::unbounded_channel();
    let ws_task = tokio::spawn(async move {
        for epoch in 0..2 {
            let (socket, _) = ws.accept().await?;
            let mut socket = accept_async(socket).await?;
            while let Some(Ok(Message::Text(frame))) = socket.next().await {
                let msg: serde_json::Value = serde_json::from_str(&frame)?;
                if msg["method"] == "ping" {
                    socket.send(Message::text(r#"{"method":"PONG"}"#)).await?;
                } else {
                    assert_eq!(
                        msg["subscription"],
                        serde_json::json!({"type":"trades","coin":"1"})
                    );
                    sub.send(epoch)?;
                    if epoch == 1 {
                        socket.close(None).await?;
                        break;
                    }
                }
            }
        }
        anyhow::Ok(())
    });
    let (sender, _events) = mpsc::unbounded_channel();
    replace_data_event_sender(EventSender::from(sender));
    let client_id = ClientId::from("TXFLOW");
    let mut client = TxflowDataClient::new(client_id, &config)?;
    client.connect().await?;
    client.subscribe_trades(SubscribeTrades::new(
        instrument_id("BTC-USDC")?,
        Some(client_id),
        None,
        UUID4::new(),
        0.into(),
        None,
        None,
    ))?;
    assert_eq!(timeout(Duration::from_secs(2), seen.recv()).await?, Some(0));
    client.disconnect().await?;
    client.connect().await?;
    assert_eq!(timeout(Duration::from_secs(2), seen.recv()).await?, Some(1));
    timeout(Duration::from_secs(2), async {
        while client.is_connected() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .context("client remained connected after venue close")?;
    client.disconnect().await?;
    http_task.await??;
    ws_task.await??;
    Ok(())
}

#[tokio::test]
async fn rest_and_socket_publish_in_stamp_order_and_stop_together() -> anyhow::Result<()> {
    timeout(Duration::from_secs(8), mixed_session()).await?
}

async fn wait_for_marks(socket: &mut WebSocketStream<TcpStream>) -> anyhow::Result<()> {
    loop {
        let frame = socket.next().await.context("expected subscription")??;
        let msg: serde_json::Value = serde_json::from_str(frame.to_text()?)?;
        if msg.get("method").and_then(serde_json::Value::as_str) == Some("ping") {
            socket.send(Message::text(r#"{"method":"PONG"}"#)).await?;
        } else {
            assert_eq!(
                msg.pointer("/subscription/type")
                    .and_then(serde_json::Value::as_str),
                Some("allAssetCtxs")
            );
            return Ok(());
        }
    }
}

async fn mixed_session() -> anyhow::Result<()> {
    let http = TcpListener::bind("127.0.0.1:0").await?;
    let ws = TcpListener::bind("127.0.0.1:0").await?;
    let config = TxflowDataClientConfig {
        url_http: format!("http://{}", http.local_addr()?),
        url_ws: format!("ws://{}", ws.local_addr()?),
        ..Default::default()
    };
    let metadata = raw(include_str!("../test_data/perpMeta.jsonl"))?;
    let marks = Message::text(raw(include_str!("../test_data/allAssetCtxs.jsonl"))?);
    let (sender, mut events) = mpsc::unbounded_channel();
    replace_data_event_sender(EventSender::from(sender));
    let client_id = ClientId::from("TXFLOW");
    let mut client = TxflowDataClient::new(client_id, &config)?;
    let ((), mut socket) = tokio::try_join!(client.connect(), async {
        reply(metadata_request(&http).await?, &metadata).await?;
        anyhow::Ok(accept_async(ws.accept().await?.0).await?)
    })?;
    while let Ok(event) = events.try_recv() {
        assert!(matches!(event, DataEvent::Data(Instrument(_))));
    }
    let ids = [instrument_id("BTC-USDC")?, instrument_id("ETH-USDC")?];
    client.subscribe_mark_prices(SubscribeMarkPrices::new(
        ids,
        Some(client_id),
        None,
        UUID4::new(),
        0.into(),
        None,
        None,
    ))?;
    wait_for_marks(&mut socket).await?;
    let status = || {
        SubscribeInstrumentStatus::new(
            ids,
            Some(client_id),
            None,
            UUID4::new(),
            0.into(),
            None,
            None,
        )
    };
    let mut previous = 0.into();
    for _ in 0..3 {
        client.subscribe_instrument_status(status())?;
        let pending = metadata_request(&http).await?;
        socket.send(marks.clone()).await?;
        for _ in ids {
            let Some(DataEvent::Data(MarkPrice(mark))) = events.recv().await else {
                anyhow::bail!("socket must keep publishing while the REST poll waits")
            };
            assert!(mark.ts_init > previous);
            previous = mark.ts_init;
        }
        tokio::try_join!(reply(pending, &metadata), async {
            socket.send(marks.clone()).await?;
            anyhow::Ok(())
        })?;
        let mut batch = Vec::new();
        for _ in 0..4 {
            let Some(DataEvent::Data(data)) = events.recv().await else {
                anyhow::bail!("expected a mark or status")
            };
            assert!(data.ts_init() > previous);
            previous = data.ts_init();
            batch.push(data);
        }
        assert!(matches!(
            batch.as_slice(),
            [
                InstrumentStatus(_),
                InstrumentStatus(_),
                MarkPrice(_),
                MarkPrice(_)
            ] | [
                MarkPrice(_),
                MarkPrice(_),
                InstrumentStatus(_),
                InstrumentStatus(_)
            ]
        ));
    }
    client.subscribe_instrument_status(status())?;
    let pending = metadata_request(&http).await?;
    client.disconnect().await?;
    assert!(client.is_disconnected());
    let _ = reply(pending, &metadata).await;
    while let Some(Ok(frame)) = socket.next().await {
        if frame.is_close() {
            break;
        }
    }
    assert!(events.try_recv().is_err());
    Ok(())
}

#[test]
fn historical_definition_requests_explain_the_venue_limit() -> anyhow::Result<()> {
    use nautilus_common::messages::data::{RequestInstrument, RequestInstruments};
    use nautilus_core::UnixNanos;
    let (sender, _events) = mpsc::unbounded_channel();
    replace_data_event_sender(EventSender::from(sender));
    let client_id = ClientId::from("TXFLOW");
    let client = TxflowDataClient::new(client_id, &TxflowDataClientConfig::default())?;
    let end = Some(UnixNanos::from(1).to_datetime_utc());
    let one = client.request_instrument(RequestInstrument::new(
        instrument_id("BTC-USDC")?,
        None,
        end,
        Some(client_id),
        UUID4::new(),
        0.into(),
        None,
    ));
    let all = client.request_instruments(RequestInstruments::new(
        None,
        end,
        Some(client_id),
        None,
        UUID4::new(),
        0.into(),
        None,
    ));
    for result in [one, all] {
        assert!(
            result
                .err()
                .context("accepted historical request")?
                .to_string()
                .contains("historical")
        );
    }
    Ok(())
}

#[test]
fn explicit_client_cannot_return_instruments_for_another_venue() -> anyhow::Result<()> {
    use nautilus_common::messages::data::RequestInstruments;
    use nautilus_model::identifiers::Venue;
    let (sender, _events) = mpsc::unbounded_channel();
    replace_data_event_sender(EventSender::from(sender));
    let id = ClientId::from("TXFLOW");
    let client = TxflowDataClient::new(id, &TxflowDataClientConfig::default())?;
    let request = RequestInstruments::new(
        None,
        None,
        Some(id),
        Some(Venue::new("OTHER")),
        UUID4::new(),
        0.into(),
        None,
    );
    let error = client
        .request_instruments(request)
        .err()
        .context("accepted foreign venue")?;
    assert!(error.to_string().contains("venue"));
    Ok(())
}
