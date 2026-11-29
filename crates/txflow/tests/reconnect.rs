//! Explicit client reconnect must restore the subscriptions retained by the data engine.

use std::time::Duration;

use anyhow::Context;
use futures_util::{SinkExt, StreamExt};
use nautilus_common::{
    clients::DataClient,
    live::{runner::replace_data_event_sender, sender::EventSender},
    messages::data::SubscribeTrades,
};
use nautilus_core::UUID4;
use nautilus_model::identifiers::ClientId;
use nt_dex_txflow::{config::TxflowDataClientConfig, data::TxflowDataClient, instrument_id};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    sync::mpsc,
    time::timeout,
};
use tokio_tungstenite::{accept_async, tungstenite::Message};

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
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("../test_data/perpMeta.jsonl"))?;
        let body = fixture["raw"].as_str().context("raw metadata")?;
        for _ in 0..2 {
            let (mut socket, _) = http.accept().await?;
            let mut request = Vec::new();
            while !request.ends_with(b"}") {
                anyhow::ensure!(
                    socket.read_buf(&mut request).await? > 0,
                    "incomplete metadata request"
                );
            }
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
