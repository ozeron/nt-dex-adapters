//! The Nautilus data client against a loopback HTTP peer with scripted responses.

use std::time::Duration;

use anyhow::Context;
use nautilus_common::{
    clients::DataClient,
    live::{runner::replace_data_event_sender, sender::EventSender},
    messages::{
        DataEvent,
        data::{SubscribeMarkPrices, UnsubscribeMarkPrices},
    },
};
use nautilus_core::{UUID4, UnixNanos, time::get_atomic_clock_realtime};
use nautilus_model::{
    data::{Data, MarkPriceUpdate},
    identifiers::{ClientId, InstrumentId, Symbol},
};
use nt_dex_variational::{
    Market, VARIATIONAL,
    config::{VariationalDataClientConfig, VariationalTransport},
    data::VariationalDataClient,
    parse::parse_btc_mark,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    sync::{mpsc, oneshot},
    task::JoinHandle,
    time::{Instant, timeout},
};

const CAPTURE: &str = include_str!("../test_data/stats-recovery.json");
const RATE_LIMIT: &str = include_str!("../test_data/stats-rate-limited.json");
const WAIT: Duration = Duration::from_secs(8);

struct Request {
    at: Instant,
    reply: oneshot::Sender<(&'static str, &'static str, &'static str)>,
}

struct Peer {
    client: VariationalDataClient,
    events: mpsc::UnboundedReceiver<DataEvent>,
    incoming: mpsc::Receiver<Request>,
    task: JoinHandle<anyhow::Result<()>>,
}

impl Drop for Peer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn serve(socket: TcpStream, requests: mpsc::Sender<Request>) -> anyhow::Result<()> {
    let mut socket = BufReader::new(socket);
    let mut line = String::new();
    socket.read_line(&mut line).await?;
    anyhow::ensure!(line == "GET /metadata/v2/stats HTTP/1.1\r\n", "{line:?}");
    loop {
        line.clear();
        if socket.read_line(&mut line).await? == 0 || line == "\r\n" {
            break;
        }
        anyhow::ensure!(!line.to_ascii_lowercase().starts_with("authorization:"));
    }
    let (reply, pending) = oneshot::channel();
    requests
        .send(Request {
            at: Instant::now(),
            reply,
        })
        .await?;
    let (status, headers, body) = pending.await?;
    let response = format!(
        "HTTP/1.1 {status}\r\nContent-Length: {}\r\nContent-Type: application/json\r\nConnection: close\r\n{headers}\r\n{body}",
        body.len()
    );
    socket.write_all(response.as_bytes()).await?;
    Ok(())
}

impl Peer {
    async fn new() -> anyhow::Result<Self> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let config = VariationalDataClientConfig {
            transport: VariationalTransport::Rest,
            base_url_http: format!("http://{}", listener.local_addr()?),
            http_timeout_secs: 1,
            poll_interval_secs: 1,
            ..Default::default()
        };
        let (requests, incoming) = mpsc::channel(4);
        let task = tokio::spawn(async move {
            loop {
                let (socket, _) = listener.accept().await?;
                let requests = requests.clone();
                tokio::spawn(async move {
                    if let Err(error) = serve(socket, requests).await {
                        log::debug!("mock Omni exchange ended: {error}");
                    }
                });
            }
        });
        let (sender, events) = mpsc::unbounded_channel();
        replace_data_event_sender(EventSender::from(sender));
        let client = VariationalDataClient::new(ClientId::new(VARIATIONAL), &config)?;
        Ok(Self {
            client,
            events,
            incoming,
            task,
        })
    }

    async fn request(&mut self) -> anyhow::Result<Request> {
        next_request(&mut self.incoming).await
    }

    async fn mark(&mut self) -> anyhow::Result<MarkPriceUpdate> {
        let event = timeout(WAIT, self.events.recv())
            .await?
            .context("event channel closed")?;
        let DataEvent::Data(Data::MarkPrice(mark)) = event else {
            anyhow::bail!("expected typed mark event, got {event:?}");
        };
        Ok(mark)
    }
}

async fn next_request(requests: &mut mpsc::Receiver<Request>) -> anyhow::Result<Request> {
    timeout(WAIT, requests.recv())
        .await?
        .context("request channel closed")
}

impl Request {
    fn respond(
        self,
        status: &'static str,
        headers: &'static str,
        body: &'static str,
    ) -> anyhow::Result<Instant> {
        self.reply
            .send((status, headers, body))
            .map_err(|_| anyhow::anyhow!("peer stopped waiting"))?;
        Ok(self.at)
    }

    fn success(self) -> anyhow::Result<Instant> {
        self.respond("200 OK", "", CAPTURE)
    }
}

fn subscribe(id: InstrumentId) -> SubscribeMarkPrices {
    SubscribeMarkPrices::new(
        id,
        None,
        Some(id.venue),
        UUID4::new(),
        UnixNanos::default(),
        None,
        None,
    )
}

fn unsubscribe() -> UnsubscribeMarkPrices {
    let id = Market::Btc.id();
    UnsubscribeMarkPrices::new(
        id,
        None,
        Some(id.venue),
        UUID4::new(),
        UnixNanos::default(),
        None,
        None,
    )
}

#[tokio::test]
async fn bootstrap_and_polls_honor_cooldown_and_recover_from_timeout() -> anyhow::Result<()> {
    let mut peer = Peer::new().await?;
    let btc = Market::Btc.id();
    peer.client.start()?;
    let (connected, rejected_at) = tokio::join!(peer.client.connect(), async {
        next_request(&mut peer.incoming).await?.respond(
            "429 Too Many Requests",
            "",
            r#"{"error":"rate_limited","retry_after_seconds":2}"#,
        )
    });
    assert!(connected.is_err());
    assert!(peer.client.is_disconnected());

    let (connected, ready_at) = tokio::join!(peer.client.connect(), async {
        next_request(&mut peer.incoming).await?.success()
    });
    connected?;
    assert!(ready_at?.duration_since(rejected_at?) >= Duration::from_secs(2));
    assert!(peer.client.is_connected());
    let trades = nautilus_common::messages::data::SubscribeTrades::new(
        btc,
        None,
        Some(btc.venue),
        UUID4::new(),
        UnixNanos::default(),
        None,
        None,
    );
    assert!(peer.client.subscribe_trades(trades).is_err());
    let other = InstrumentId::new(Symbol::new("ETH-PERP"), btc.venue);
    assert!(peer.client.subscribe_mark_prices(subscribe(other)).is_err());
    assert!(
        peer.client
            .subscribe_mark_prices(subscribe(Market::Nvda.id()))
            .is_err()
    );
    assert!(
        timeout(Duration::from_millis(1100), peer.incoming.recv())
            .await
            .is_err()
    );
    assert!(peer.events.try_recv().is_err());

    peer.client.subscribe_mark_prices(subscribe(btc))?;
    peer.client.subscribe_mark_prices(subscribe(btc))?;
    let limited_at =
        peer.request()
            .await?
            .respond("429 Too Many Requests", "Retry-After: 2\r\n", RATE_LIMIT)?;
    let stalled = peer.request().await?;
    assert!(stalled.at.duration_since(limited_at) >= Duration::from_secs(2));

    let earliest = get_atomic_clock_realtime().get_time_ns();
    let recovered_at = peer.request().await?.success()?;
    assert!(recovered_at.duration_since(stalled.at) >= Duration::from_secs(2));
    let mark = peer.mark().await?;
    assert!(mark.ts_init >= earliest);
    assert!(mark.ts_init <= get_atomic_clock_realtime().get_time_ns());
    let expected = parse_btc_mark(CAPTURE.as_bytes(), mark.ts_init)?;
    assert_eq!(mark.instrument_id, expected.instrument_id);
    assert_eq!(mark.value, expected.value);
    assert_eq!(mark.ts_event, expected.ts_event);

    peer.client.disconnect().await?;
    assert!(peer.client.is_disconnected());
    Ok(())
}

#[tokio::test]
async fn resubscribing_drops_in_flight_observation_and_keeps_later_repeated_values()
-> anyhow::Result<()> {
    let mut peer = Peer::new().await?;
    let btc = Market::Btc.id();
    let (connected, request) = tokio::join!(peer.client.connect(), async {
        next_request(&mut peer.incoming).await?.success()
    });
    connected?;
    request?;

    peer.client.subscribe_mark_prices(subscribe(btc))?;
    let obsolete = peer.request().await?;
    peer.client.unsubscribe_mark_prices(&unsubscribe())?;
    peer.client.subscribe_mark_prices(subscribe(btc))?;
    obsolete.success()?;
    let fresh = peer.request().await?;
    assert!(peer.events.try_recv().is_err());
    fresh.success()?;
    let first = peer.mark().await?;

    peer.request().await?.success()?;
    let repeat = peer.mark().await?;
    assert_eq!(first.value, repeat.value);
    assert!(repeat.ts_init > first.ts_init);

    let in_flight = peer.request().await?;
    peer.client.unsubscribe_mark_prices(&unsubscribe())?;
    peer.client.unsubscribe_mark_prices(&unsubscribe())?;
    in_flight.success()?;
    assert!(
        timeout(Duration::from_millis(1100), peer.incoming.recv())
            .await
            .is_err()
    );
    assert!(peer.events.try_recv().is_err());
    peer.client.stop()?;
    peer.client.reset()?;
    peer.client.dispose()?;
    assert!(peer.client.is_disconnected());
    Ok(())
}
