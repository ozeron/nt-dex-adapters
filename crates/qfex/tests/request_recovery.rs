//! Mock venue coverage for history bounds, missing books and changed instrument definitions.

use anyhow::Context;
use futures_util::StreamExt;
use nautilus_common::{
    clients::DataClient,
    live::{runner::replace_data_event_sender, sender::EventSender},
    messages::{
        DataEvent,
        data::{
            DataResponse, RequestBars, RequestBookSnapshot, RequestFundingRates, RequestInstruments,
        },
    },
};
use nautilus_core::{UUID4, UnixNanos};
use nautilus_model::{data::BarType, identifiers::ClientId};
use nt_dex_qfex::{config::QfexDataClientConfig, data::QfexDataClient, instrument_id};
use serde::Deserialize;
use std::time::Duration;
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
    sync::mpsc,
    time::timeout,
};

#[derive(Deserialize)]
struct Fixture {
    raw: String,
}

async fn terminal(receiver: &mut mpsc::UnboundedReceiver<DataEvent>) -> anyhow::Result<DataEvent> {
    timeout(Duration::from_secs(3), async {
        loop {
            let event = receiver.recv().await.context("event channel closed")?;
            if !matches!(event, DataEvent::Data(_)) {
                return Ok(event);
            }
        }
    })
    .await?
}

async fn bounded_history(
    client: &QfexDataClient,
    receiver: &mut mpsc::UnboundedReceiver<DataEvent>,
) -> anyhow::Result<()> {
    let bar: BarType = "US500-USD.QFEX-1-MINUTE-LAST-EXTERNAL".parse()?;
    let utc = |ns: u64| Some(UnixNanos::from(ns).to_datetime_utc());
    let bars = UUID4::new();
    client.request_bars(RequestBars::new(
        bar,
        utc(1_795_600_860_000_000_000),
        utc(1_795_600_920_000_000_000),
        None,
        None,
        bars,
        UnixNanos::default(),
        None,
    ))?;
    let DataEvent::Response(mut response) = terminal(receiver).await? else {
        anyhow::bail!("expected bars")
    };
    response.trim_to_bounds();
    let DataResponse::Bars(response) = response else {
        anyhow::bail!("expected bars")
    };
    assert_eq!(response.correlation_id, bars);
    assert_eq!(response.data.len(), 2);

    let funding = UUID4::new();
    client.request_funding_rates(RequestFundingRates::new(
        bar.instrument_id(),
        utc(1_795_600_800_000_000_000),
        utc(1_795_604_400_000_000_000),
        None,
        None,
        funding,
        UnixNanos::default(),
        None,
    ))?;
    let DataEvent::Response(mut response) = terminal(receiver).await? else {
        anyhow::bail!("expected rates")
    };
    response.trim_to_bounds();
    let DataResponse::FundingRates(response) = response else {
        anyhow::bail!("expected rates")
    };
    assert_eq!(response.correlation_id, funding);
    assert_eq!(response.data.len(), 2);
    Ok(())
}

#[tokio::test]
async fn missing_book_and_changed_tick_complete_requests_and_reconnect() -> anyhow::Result<()> {
    let http = TcpListener::bind("127.0.0.1:0").await?;
    let ws = TcpListener::bind("127.0.0.1:0").await?;
    let config = QfexDataClientConfig {
        url_http: format!("http://{}", http.local_addr()?),
        url_ws: format!("ws://{}", ws.local_addr()?),
        ..Default::default()
    };
    let server = tokio::spawn(async move {
        let fixture: Fixture =
            serde_json::from_str(include_str!("../test_data/refdata-US500-USD.jsonl"))?;
        let bars: Fixture = serde_json::from_str(include_str!("../test_data/rest-candles.jsonl"))?;
        let rates: Fixture = serde_json::from_str(include_str!("../test_data/rest-funding.jsonl"))?;
        let mut changed: serde_json::Value = serde_json::from_str(&fixture.raw)?;
        changed["data"][0]["tick_size"] = "0.0001".into();
        let updated = changed.to_string();
        for (path, status, body) in [
            ("/refdata", "200 OK", fixture.raw.as_str()),
            ("/candles/US500-USD", "200 OK", &bars.raw),
            ("/funding/US500-USD", "200 OK", &rates.raw),
            ("/md/orderbook/US500-USD", "404 Not Found", "{}"),
            ("/refdata", "200 OK", &updated),
            ("/refdata", "200 OK", &updated),
            ("/refdata", "200 OK", &updated),
        ] {
            let (mut socket, _) = http.accept().await?;
            let mut lines = BufReader::new(&mut socket).lines();
            let request = lines.next_line().await?.context("missing HTTP request")?;
            assert!(request.starts_with(&format!("GET {path}?")), "{request}");
            while lines.next_line().await?.is_some_and(|s| !s.is_empty()) {}
            socket.write_all(format!("HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).as_bytes()).await?;
        }
        anyhow::Ok(())
    });
    let sockets = tokio::spawn(async move {
        for _ in 0..2 {
            let (tcp, _) = ws.accept().await?;
            let mut socket = tokio_tungstenite::accept_async(tcp).await?;
            while let Some(Ok(_)) = socket.next().await {}
        }
        anyhow::Ok(())
    });
    let (sender, mut receiver) = mpsc::unbounded_channel();
    replace_data_event_sender(EventSender::from(sender));
    let client_id = ClientId::from("QFEX");
    let mut client = QfexDataClient::new(client_id, &config)?;
    client.connect().await?;
    bounded_history(&client, &mut receiver).await?;
    let id = instrument_id("US500-USD")?;
    let book = UUID4::new();
    client.request_book_snapshot(RequestBookSnapshot::new(
        id,
        None,
        None,
        book,
        UnixNanos::default(),
        None,
    ))?;
    let DataEvent::RequestFailed(failure) = terminal(&mut receiver).await? else {
        anyhow::bail!("expected missing book")
    };
    assert_eq!(failure.request_id, book);
    assert!(failure.reason.contains("404"));
    assert!(failure.response.is_none());
    assert!(client.is_connected());
    let refresh = |req| {
        RequestInstruments::new(
            None,
            None,
            Some(client_id),
            None,
            req,
            UnixNanos::default(),
            None,
        )
    };
    let first = UUID4::new();
    client.request_instruments(refresh(first))?;
    let DataEvent::RequestFailed(failure) = terminal(&mut receiver).await? else {
        anyhow::bail!("expected changed tick failure")
    };
    assert_eq!(failure.request_id, first);
    assert!(failure.reason.contains("reconnect"));
    assert!(client.is_disconnected());
    client.connect().await?;
    let second = UUID4::new();
    client.request_instruments(refresh(second))?;
    let DataEvent::Response(DataResponse::Instruments(result)) = terminal(&mut receiver).await?
    else {
        anyhow::bail!("expected refreshed instruments")
    };
    assert_eq!(result.correlation_id, second);
    assert!(client.is_connected());
    client.disconnect().await?;
    server.await??;
    sockets.await??;
    Ok(())
}
