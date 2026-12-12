//! Socket tests of the Kuru feed against a scripted local gateway. REST is used only by trade
//! recovery, against a local stub whose watermark is 900. Frames are built with
//! `fixtures::encode`; WETH prices are raw pp integers on a 100 tick.

use nautilus_model::{
    data::Data,
    enums::{BookAction, OrderSide},
};
use std::sync::Arc;

use serde_json::Value;
use tokio::{net::TcpListener, task::JoinHandle};
use tokio_tungstenite::accept_async;

use super::*;
use crate::fixtures::{encode, spec};

const WETH: &str = "WETHUSDC";
const MON: &str = "MONUSDC";
const EPOCH: u64 = 15;

fn specs() -> anyhow::Result<Specs> {
    let specs = Specs::default();
    let (weth, mon) = (spec(WETH)?, spec(MON)?);
    specs.write(|map| {
        map.insert(WETH.to_owned(), weth);
        map.insert(MON.to_owned(), mon);
    })?;
    Ok(specs)
}

fn feed(
    url_ws: String,
    heartbeat_secs: u64,
    cancel: &CancellationToken,
) -> anyhow::Result<(Feed, mpsc::UnboundedReceiver<DataEvent>)> {
    let http = std::net::TcpListener::bind("127.0.0.1:0")?;
    http.set_nonblocking(true)?;
    let url_data = format!("http://{}", http.local_addr()?);
    let http = TcpListener::from_std(http)?;
    let stop = cancel.clone();
    tokio::spawn(async move {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        loop {
            let accepted =
                tokio::select! { () = stop.cancelled() => break, result = http.accept() => result };
            let Ok((mut socket, _)) = accepted else {
                break;
            };
            let mut request = Vec::new();
            while !request.ends_with(b"\r\n\r\n") {
                if socket.read_buf(&mut request).await.unwrap_or_default() == 0 {
                    break;
                }
            }
            let body = r#"{"feedEpoch":15,"marketSeq":"900","data":[],"pagination":null}"#;
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = socket.write_all(response.as_bytes()).await;
        }
    });
    let (tx, events) = mpsc::unbounded_channel();
    let config = KuruDataClientConfig {
        url_ws,
        url_data,
        io_timeout_secs: 2,
        heartbeat_secs,
        pong_timeout_secs: 1,
        ..KuruDataClientConfig::default()
    };
    Ok((
        Feed {
            http: KuruHttpClient::new(
                &config.url_data,
                &config.url_gateway,
                config.io_timeout_secs,
            )?,
            config,
            specs: specs()?,
            sender: EventSender::from(tx),
            cancel: cancel.clone(),
        },
        events,
    ))
}

struct Server(WebSocketStream<TcpStream>);

impl Server {
    async fn accept(listener: &TcpListener) -> anyhow::Result<Self> {
        let (tcp, _) = timeout(Duration::from_secs(5), listener.accept()).await??;
        Ok(Self(accept_async(tcp).await?))
    }

    async fn request(&mut self) -> anyhow::Result<Value> {
        timeout(Duration::from_secs(5), async {
            loop {
                let message = self.0.next().await.context("missing request")??;
                if message.is_text() {
                    return Ok(serde_json::from_str(message.to_text()?)?);
                }
            }
        })
        .await?
    }

    async fn sub(&mut self, topic: &str) -> anyhow::Result<(u64, Value)> {
        loop {
            let request = self.request().await?;
            if request["op"] == "sub" {
                anyhow::ensure!(request["t"] == topic, "expected {topic}, got {request}");
                return Ok((request["id"].as_u64().context("id")?, request));
            }
        }
    }

    async fn ack(&mut self, id: u64) -> anyhow::Result<()> {
        self.text(json!({"op":"ack","feedEpoch":EPOCH,"id":id}))
            .await
    }

    async fn text(&mut self, value: Value) -> anyhow::Result<()> {
        Ok(self.0.send(Message::text(value.to_string())).await?)
    }

    async fn binary(&mut self, bytes: Vec<u8>) -> anyhow::Result<()> {
        Ok(self.0.send(Message::binary(bytes)).await?)
    }

    async fn subscribed(&mut self, topic: &str) -> anyhow::Result<(u64, Value)> {
        let (id, request) = self.sub(topic).await?;
        self.ack(id).await?;
        Ok((id, request))
    }

    fn drain(mut self) -> JoinHandle<()> {
        tokio::spawn(async move {
            while let Some(Ok(message)) = self.0.next().await {
                if message.is_close() {
                    break;
                }
            }
        })
    }
}

struct Client {
    events: mpsc::UnboundedReceiver<DataEvent>,
    demand: watch::Sender<Demand>,
    cancel: CancellationToken,
    task: JoinHandle<()>,
}

impl Client {
    async fn start(channels: &[(Channel, &str)]) -> anyhow::Result<(TcpListener, Self)> {
        Self::start_view(channels, KuruView::Finalized).await
    }

    async fn start_view(
        channels: &[(Channel, &str)],
        view: KuruView,
    ) -> anyhow::Result<(TcpListener, Self)> {
        Self::start_with(channels, view, None).await
    }

    async fn start_with(
        channels: &[(Channel, &str)],
        view: KuruView,
        url_data: Option<String>,
    ) -> anyhow::Result<(TcpListener, Self)> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let cancel = CancellationToken::new();
        let (mut feed, events) = feed(format!("ws://{}", listener.local_addr()?), 30, &cancel)?;
        if let Some(url) = url_data {
            feed.http = KuruHttpClient::new(&url, &feed.config.url_gateway, 2)?;
        }
        feed.config.view = view;
        feed.config.trade_view = view;
        let demand = channels
            .iter()
            .zip(1..)
            .map(|(&(channel, symbol), generation)| {
                Ok(((channel, crate::instrument_id(symbol)?), generation))
            })
            .collect::<anyhow::Result<Demand>>()?;
        let (demand, rx) = watch::channel(demand);
        let (refresh, refreshed) = mpsc::unbounded_channel::<Refresh>();
        let task = tokio::spawn(async move {
            if let Ok(run) = feed.connect_and_run(rx, refreshed).await {
                run.await;
            }
            drop(refresh);
        });
        Ok((
            listener,
            Self {
                events,
                demand,
                cancel,
                task,
            },
        ))
    }

    async fn next(&mut self) -> anyhow::Result<Data> {
        match timeout(Duration::from_secs(5), self.events.recv()).await? {
            Some(DataEvent::Data(data)) => Ok(data),
            other => anyhow::bail!("unexpected event {other:?}"),
        }
    }

    async fn book(&mut self) -> anyhow::Result<(BookAction, u64, usize)> {
        let Data::BookDeltas(batch) = self.next().await? else {
            anyhow::bail!("expected a book batch")
        };
        let first = batch.deltas.first().context("empty batch")?;
        Ok((first.action, batch.sequence, batch.deltas.len()))
    }

    async fn trades(&mut self, count: usize) -> anyhow::Result<Vec<String>> {
        let mut ids = Vec::new();
        for _ in 0..count {
            let Data::Trade(tick) = self.next().await? else {
                anyhow::bail!("expected a trade")
            };
            ids.push(tick.trade_id.to_string());
        }
        Ok(ids)
    }

    async fn quiet(&mut self) -> bool {
        timeout(Duration::from_millis(300), self.events.recv())
            .await
            .is_err()
    }

    async fn stop(self) -> anyhow::Result<()> {
        self.cancel.cancel();
        Ok(self.task.await?)
    }
}

fn snapshot(sub: u64, epoch: u64, seq: u64) -> anyhow::Result<Vec<u8>> {
    Ok(encode::snapshot(
        sub,
        epoch,
        &spec(WETH)?,
        seq,
        &[(14_400_000, 1_000), (14_399_900, 2_000)],
        &[(14_400_100, 1_500)],
    ))
}

fn delta(sub: u64, seq: u64, prev: u64, price: i64, size: u128) -> anyhow::Result<Vec<u8>> {
    Ok(encode::delta(
        sub,
        EPOCH,
        &spec(WETH)?,
        seq,
        prev,
        &[(OrderSide::Buy, price, size)],
    ))
}

fn in_block(mut frame: Vec<u8>, block: u64) -> anyhow::Result<Vec<u8>> {
    frame
        .get_mut(68..76)
        .context("short replayable frame")?
        .copy_from_slice(&block.to_be_bytes());
    Ok(frame)
}

async fn held_http(release: Arc<tokio::sync::Notify>) -> anyhow::Result<String> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("http://{}", listener.local_addr()?);
    tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            let mut request = Vec::new();
            while !request.ends_with(b"\r\n\r\n") {
                if socket.read_buf(&mut request).await.unwrap_or_default() == 0 {
                    break;
                }
            }
            release.notified().await;
            let body = r#"{"feedEpoch":15,"marketSeq":"900","data":[],"pagination":null}"#;
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = socket.write_all(response.as_bytes()).await;
        }
    });
    Ok(url)
}

fn trades(sub: u64, seq: u64, prev: u64, ids: &[(u64, u64)]) -> anyhow::Result<Vec<u8>> {
    let rows: Vec<_> = ids
        .iter()
        .map(|&(id, time)| (id, 0, OrderSide::Sell, 14_400_000, 1_000, time))
        .collect();
    Ok(encode::trades(sub, EPOCH, &spec(WETH)?, seq, prev, &rows))
}

#[tokio::test]
async fn book_starts_from_snapshot_and_a_gap_resumes_from_the_cursor() -> anyhow::Result<()> {
    let (listener, mut client) = Client::start(&[(Channel::Depth, WETH)]).await?;
    let mut server = Server::accept(&listener).await?;
    let (id, request) = server.subscribed("l2Delta@f").await?;
    assert_eq!(request["m"], spec(WETH)?.address.to_string());
    assert!(
        request.get("seq").is_none(),
        "a new book starts from a snapshot"
    );
    server.binary(snapshot(id, EPOCH, 100)?).await?;
    server.binary(delta(id, 104, 98, 14_399_800, 500)?).await?;
    server.binary(delta(id, 104, 98, 14_399_800, 500)?).await?;
    server.binary(delta(id, 110, 107, 14_399_700, 500)?).await?;
    let unsub = server.request().await?;
    assert_eq!(unsub, json!({"op":"unsub","id":id}));
    let (resumed, request) = server.subscribed("l2Delta@f").await?;
    assert_eq!(
        (request["feedEpoch"].as_u64(), request["seq"].as_u64()),
        (Some(EPOCH), Some(104))
    );
    server.binary(delta(id, 112, 104, 14_399_600, 500)?).await?;
    server
        .binary(delta(resumed, 107, 104, 14_399_500, 500)?)
        .await?;
    server
        .binary(delta(resumed, 110, 107, 14_399_700, 500)?)
        .await?;
    let mut seen = Vec::new();
    for _ in 0..4 {
        let (action, sequence, _) = client.book().await?;
        seen.push((action, sequence));
    }
    assert_eq!(
        seen,
        [
            (BookAction::Clear, 100),
            (BookAction::Update, 104),
            (BookAction::Update, 107),
            (BookAction::Update, 110),
        ],
        "the replay fills the gap without clearing the book"
    );
    assert!(client.quiet().await, "the retired subscription is ignored");
    assert!(
        timeout(Duration::from_millis(100), listener.accept())
            .await
            .is_err(),
        "the socket must stay up"
    );
    client.stop().await
}

#[tokio::test]
async fn market_resync_restarts_the_book_from_a_fresh_snapshot() -> anyhow::Result<()> {
    let (listener, mut client) = Client::start(&[(Channel::Depth, WETH)]).await?;
    let mut server = Server::accept(&listener).await?;
    let (id, _) = server.subscribed("l2Delta@f").await?;
    server.binary(snapshot(id, EPOCH, 100)?).await?;
    server
        .text(json!({"op":"resync","feedEpoch":EPOCH,"t":"l2Delta@f",
            "m":spec(WETH)?.address.to_string().to_uppercase().replace("0X", "0x"),"seq":5000}))
        .await?;
    let (fresh, request) = server.subscribed("l2Delta@f").await?;
    assert!(request.get("seq").is_none());
    server.binary(snapshot(fresh, EPOCH + 1, 3)?).await?;
    let (first, first_seq, _) = client.book().await?;
    let (second, second_seq, levels) = client.book().await?;
    assert_eq!((first, second), (BookAction::Clear, BookAction::Clear));
    assert_eq!(levels, 4);
    assert!(
        second_seq > first_seq,
        "sequence grows across the new epoch"
    );
    client.stop().await
}

#[tokio::test]
async fn crossing_delta_is_withheld_and_the_book_restarts() -> anyhow::Result<()> {
    let (listener, mut client) = Client::start(&[(Channel::Depth, WETH)]).await?;
    let mut server = Server::accept(&listener).await?;
    let (id, _) = server.subscribed("l2Delta@f").await?;
    server.binary(snapshot(id, EPOCH, 100)?).await?;
    server.binary(delta(id, 101, 100, 14_400_200, 500)?).await?;
    let (fresh, request) = server.subscribed("l2Delta@f").await?;
    assert!(request.get("seq").is_none());
    server.binary(snapshot(fresh, EPOCH, 102)?).await?;
    assert_eq!(client.book().await?.0, BookAction::Clear);
    assert_eq!(
        client.book().await?.0,
        BookAction::Clear,
        "the crossing delta is never published"
    );
    client.stop().await
}

#[tokio::test]
async fn fresh_snapshot_behind_the_published_book_is_requested_again() -> anyhow::Result<()> {
    let (listener, mut client) = Client::start(&[(Channel::Depth, WETH)]).await?;
    let mut server = Server::accept(&listener).await?;
    let (id, _) = server.subscribed("l2Delta@f").await?;
    server.binary(snapshot(id, EPOCH, 100)?).await?;
    server.binary(delta(id, 120, 100, 14_399_800, 500)?).await?;
    server
        .text(json!({"op":"resync","feedEpoch":EPOCH,"t":"l2Delta@f","m":spec(WETH)?.address.to_string()}))
        .await?;
    let (stale, _) = server.subscribed("l2Delta@f").await?;
    server.binary(snapshot(stale, EPOCH, 110)?).await?;
    let (fresh, _) = server.subscribed("l2Delta@f").await?;
    server.binary(snapshot(fresh, EPOCH, 130)?).await?;
    let mut seen = Vec::new();
    for _ in 0..3 {
        let (action, sequence, _) = client.book().await?;
        seen.push((action, sequence));
    }
    assert_eq!(
        seen,
        [
            (BookAction::Clear, 100),
            (BookAction::Update, 120),
            (BookAction::Clear, 130)
        ]
    );
    client.stop().await
}

#[tokio::test]
async fn reconnect_resumes_book_and_trades_from_their_cursors() -> anyhow::Result<()> {
    let (listener, mut client) =
        Client::start(&[(Channel::Depth, WETH), (Channel::Trades, WETH)]).await?;
    let mut server = Server::accept(&listener).await?;
    let (book, _) = server.subscribed("l2Delta@f").await?;
    let (trade, request) = server.subscribed("trades@f").await?;
    assert!(request.get("seq").is_none(), "new trades start live");
    server.binary(snapshot(book, EPOCH, 100)?).await?;
    server
        .binary(delta(book, 104, 100, 14_399_800, 500)?)
        .await?;
    server
        .binary(trades(trade, 205, 200, &[(8, 2_000)])?)
        .await?;
    assert_eq!(client.book().await?.0, BookAction::Clear);
    assert_eq!(client.book().await?.1, 104);
    assert_eq!(client.trades(1).await?, ["8-0"]);
    drop(server);
    let mut server = Server::accept(&listener).await?;
    let mut cursors = Vec::new();
    let mut ids = Vec::new();
    for topic in ["l2Delta@f", "trades@f"] {
        let (id, request) = server.subscribed(topic).await?;
        cursors.push((request["feedEpoch"].as_u64(), request["seq"].as_u64()));
        ids.push(id);
    }
    assert_eq!(
        cursors,
        [(Some(EPOCH), Some(104)), (Some(EPOCH), Some(205))]
    );
    server
        .binary(delta(ids[0], 106, 104, 14_399_700, 500)?)
        .await?;
    server
        .binary(trades(ids[1], 209, 201, &[(8, 2_000), (9, 2_001)])?)
        .await?;
    assert_eq!(
        client.book().await?,
        (BookAction::Update, 106, 1),
        "no clear after a reconnect"
    );
    assert_eq!(
        client.trades(1).await?,
        ["9-0"],
        "the replayed duplicate is dropped"
    );
    assert!(client.quiet().await);
    client.stop().await
}

#[tokio::test]
async fn trade_gap_replays_and_resync_resubscribes_on_the_socket() -> anyhow::Result<()> {
    let weth = spec(WETH)?;
    let (listener, mut client) = Client::start(&[(Channel::Trades, WETH)]).await?;
    let mut server = Server::accept(&listener).await?;
    let (id, _) = server.subscribed("trades@f").await?;
    server.binary(trades(id, 205, 200, &[(8, 2_000)])?).await?;
    server.binary(trades(id, 230, 220, &[(10, 2_002)])?).await?;
    assert_eq!(server.request().await?, json!({"op":"unsub","id":id}));
    let (resumed, request) = server.subscribed("trades@f").await?;
    assert_eq!(
        (request["feedEpoch"].as_u64(), request["seq"].as_u64()),
        (Some(EPOCH), Some(205)),
        "a gap replays from the last cursor"
    );
    server
        .binary(trades(resumed, 220, 205, &[(9, 2_001)])?)
        .await?;
    server
        .binary(trades(resumed, 230, 220, &[(10, 2_002)])?)
        .await?;
    assert_eq!(client.trades(3).await?, ["8-0", "9-0", "10-0"]);
    server
        .text(json!({"op":"resync","feedEpoch":EPOCH,"t":"trades@f","m":weth.address.to_string()}))
        .await?;
    let (fresh, request) = server.subscribed("trades@f").await?;
    assert!(
        request.get("seq").and_then(Value::as_u64) == Some(900),
        "a resync bridges REST coverage with its watermark"
    );
    server
        .binary(trades(fresh, 901, 900, &[(10, 2_002), (11, 2_003)])?)
        .await?;
    assert_eq!(
        client.trades(1).await?,
        ["11-0"],
        "retained trades are not republished"
    );
    assert!(client.quiet().await);
    client.stop().await
}

#[tokio::test]
async fn quotes_publish_only_changes_and_need_both_sides() -> anyhow::Result<()> {
    let weth = spec(WETH)?;
    let (listener, mut client) = Client::start(&[(Channel::Quotes, WETH)]).await?;
    let mut server = Server::accept(&listener).await?;
    let (id, request) = server.subscribed("bbo@f@50").await?;
    assert!(request.get("seq").is_none());
    let bid = Some((14_400_000, 1_000));
    server
        .binary(encode::bbo(id, EPOCH, &weth, 1, bid, None))
        .await?;
    server
        .binary(encode::bbo(id, EPOCH, &weth, 2, bid, Some((14_400_100, 5))))
        .await?;
    server
        .binary(encode::bbo(id, EPOCH, &weth, 3, bid, Some((14_400_100, 5))))
        .await?;
    server
        .binary(encode::bbo(id, EPOCH, &weth, 4, bid, Some((14_400_200, 5))))
        .await?;
    for ask in ["1440.01", "1440.02"] {
        let Data::Quote(quote) = client.next().await? else {
            anyhow::bail!("expected a quote");
        };
        assert_eq!(quote.ask_price.to_string(), ask);
    }
    assert!(client.quiet().await);
    client.stop().await
}

#[tokio::test]
async fn released_and_requested_again_book_restarts_from_a_snapshot() -> anyhow::Result<()> {
    let (listener, mut client) = Client::start(&[(Channel::Depth, WETH)]).await?;
    let mut server = Server::accept(&listener).await?;
    let (id, _) = server.subscribed("l2Delta@f").await?;
    server.binary(snapshot(id, EPOCH, 100)?).await?;
    assert_eq!(client.book().await?.0, BookAction::Clear);
    let weth = crate::instrument_id(WETH)?;
    client.demand.send_modify(|demand| {
        demand.insert((Channel::Depth, weth), 99);
    });
    assert_eq!(server.request().await?, json!({"op":"unsub","id":id}));
    let (fresh, request) = server.subscribed("l2Delta@f").await?;
    assert!(
        request.get("seq").is_none(),
        "a new generation never resumes"
    );
    server.binary(snapshot(fresh, EPOCH, 150)?).await?;
    assert_eq!(client.book().await?.0, BookAction::Clear);
    client.demand.send_modify(|demand| {
        demand.clear();
    });
    assert_eq!(server.request().await?, json!({"op":"unsub","id":fresh}));
    client.stop().await
}

#[derive(Clone, Copy, Debug)]
enum Peer {
    NoAck,
    NoSnapshot,
    NoPong,
    Rejected,
}

async fn served(peer: Peer) -> anyhow::Result<Option<anyhow::Error>> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let cancel = CancellationToken::new();
    let (feed, _events) = feed(format!("ws://{}", listener.local_addr()?), 1, &cancel)?;
    let server = tokio::spawn(async move {
        let mut server = Server::accept(&listener).await?;
        let (id, _) = server.sub("l2Delta@f").await?;
        match peer {
            Peer::NoAck => {}
            Peer::NoSnapshot => server.ack(id).await?,
            Peer::NoPong => {
                server.ack(id).await?;
                server.binary(snapshot(id, EPOCH, 1)?).await?;
                sleep(Duration::from_secs(10)).await;
            }
            Peer::Rejected => {
                server
                    .text(
                        json!({"op":"err","feedEpoch":EPOCH,"id":id,"c":"bad_options",
                        "msg":"too many replay subscriptions"}),
                    )
                    .await?;
            }
        }
        server.drain().await?;
        anyhow::Ok(())
    });
    let (_demand, mut rx) = watch::channel(Demand::from([((Channel::Depth, spec(WETH)?.id), 1)]));
    let (_refresh, mut refreshed) = mpsc::unbounded_channel();
    let socket = feed.open().await?;
    let result = timeout(
        Duration::from_secs(5),
        feed.serve(socket, &mut rx, &mut refreshed, &mut Streams::default()),
    )
    .await;
    server.abort();
    Ok(result.ok().and_then(Result::err))
}

#[tokio::test]
async fn unhealthy_sockets_fail_so_the_feed_reconnects() -> anyhow::Result<()> {
    for (peer, expected) in [
        (Peer::NoAck, "Ack timeout"),
        (Peer::NoSnapshot, "Snapshot timeout"),
        (Peer::NoPong, "heartbeat"),
        (Peer::Rejected, "Ack timeout"),
    ] {
        let error = served(peer)
            .await?
            .with_context(|| format!("{peer:?}: unhealthy socket stayed up"))?;
        assert!(error.to_string().contains(expected), "{peer:?}: {error}");
    }
    Ok(())
}

#[tokio::test]
async fn tentative_lifecycle_keeps_chain_and_drop_reseeds_only_its_market() -> anyhow::Result<()> {
    let view = KuruView::Proposed;
    let (listener, mut client) =
        Client::start_view(&[(Channel::Depth, WETH), (Channel::Depth, MON)], view).await?;
    let mut server = Server::accept(&listener).await?;
    let (first, request) = server.subscribed("l2Delta@p").await?;
    let (second, other) = server.subscribed("l2Delta@p").await?;
    let weth = spec(WETH)?;
    let mon = spec(MON)?;
    let (w, m) = if request["m"] == weth.address.to_string() {
        (first, second)
    } else {
        (second, first)
    };
    assert_ne!(request["m"], other["m"]);
    server
        .binary(encode::view(snapshot(w, EPOCH, 10)?, view))
        .await?;
    server
        .binary(encode::view(
            encode::snapshot(m, EPOCH, &mon, 10, &[(100, 10)], &[(200, 10)]),
            view,
        ))
        .await?;
    client.book().await?;
    client.book().await?;
    server
        .binary(encode::lifecycle(w, EPOCH, &weth, 11, 10, 1, view))
        .await?;
    server
        .binary(encode::view(delta(w, 12, 11, 14_400_000, 900)?, view))
        .await?;
    assert_eq!(client.book().await?.1, 12);
    server
        .binary(encode::lifecycle(w, EPOCH, &weth, 13, 12, 5, view))
        .await?;
    let (fresh, request) = server.subscribed("l2Delta@p").await?;
    assert!(request.get("seq").is_none());
    server
        .binary(encode::view(
            encode::delta(m, EPOCH, &mon, 11, 10, &[(OrderSide::Buy, 100, 20)]),
            view,
        ))
        .await?;
    assert_eq!(client.book().await?.1, 11);
    server
        .binary(encode::view(snapshot(fresh, EPOCH, 14)?, view))
        .await?;
    assert_eq!(client.book().await?.0, BookAction::Clear);
    server.drain();
    client.stop().await
}

#[tokio::test]
async fn wrong_view_restarts_and_trade_drop_keeps_dedup() -> anyhow::Result<()> {
    let view = KuruView::Proposed;
    let (listener, mut client) = Client::start_view(&[(Channel::Trades, WETH)], view).await?;
    let mut server = Server::accept(&listener).await?;
    let (id, _) = server.subscribed("trades@p").await?;
    server
        .binary(encode::view(trades(id, 10, 0, &[(1, 100)])?, view))
        .await?;
    assert_eq!(client.trades(1).await?, ["1-0"]);
    server
        .binary(encode::lifecycle(id, EPOCH, &spec(WETH)?, 11, 10, 5, view))
        .await?;
    server
        .binary(encode::view(
            trades(id, 12, 11, &[(1, 100), (2, 101)])?,
            view,
        ))
        .await?;
    assert_eq!(client.trades(1).await?, ["2-0"]);
    server
        .text(json!({"op":"resub", "id":id, "r":"publication_gap"}))
        .await?;
    let (replay, cursor) = server.subscribed("trades@p").await?;
    assert_eq!(cursor["seq"], 12);
    server
        .binary(encode::view(
            trades(replay, 13, 12, &[(1, 100), (2, 101)])?,
            view,
        ))
        .await?;
    server.binary(trades(replay, 14, 13, &[(3, 102)])?).await?;
    let (fresh, request) = server.subscribed("trades@p").await?;
    assert!(request.get("seq").is_none());
    server
        .binary(encode::view(
            trades(fresh, 15, 13, &[(1, 100), (2, 101), (3, 102)])?,
            view,
        ))
        .await?;
    assert_eq!(client.trades(1).await?, ["3-0"]);
    assert!(client.quiet().await);
    server.drain();
    client.stop().await
}

#[test]
fn topics_select_book_quote_and_trade_views_independently() {
    for view in [KuruView::Proposed, KuruView::Voted, KuruView::Finalized] {
        let config = KuruDataClientConfig {
            view,
            ..KuruDataClientConfig::default()
        };
        assert_eq!(
            Channel::Depth.topic(&config),
            format!("l2Delta@{}", view.suffix())
        );
        assert_eq!(
            Channel::Quotes.topic(&config),
            format!("bbo@{}@50", view.suffix())
        );
        assert_eq!(Channel::Trades.topic(&config), "trades@f");
    }
}

#[tokio::test]
async fn level_detail_demand_shares_depth_and_publishes_extended_snapshots() -> anyhow::Result<()> {
    let (listener, mut client) =
        Client::start(&[(Channel::Depth, WETH), (Channel::Detail, WETH)]).await?;
    let mut server = Server::accept(&listener).await?;
    let (depth, _) = server.subscribed("l2Delta@f").await?;
    let (detail, request) = server.subscribed("l2Book@f@300").await?;
    assert_eq!(request["e"], true);
    assert_eq!(request["n"], 200);
    server.binary(snapshot(depth, EPOCH, 10)?).await?;
    client.book().await?;
    server
        .binary(encode::extended_snapshot(
            detail,
            &spec(WETH)?,
            KuruView::Finalized,
        ))
        .await?;
    let Data::Custom(custom) = client.next().await? else {
        anyhow::bail!("expected detail");
    };
    let value = custom
        .data
        .as_any()
        .downcast_ref::<crate::level_detail::KuruLevelDetail>()
        .context("detail type")?;
    assert!(value.is_snapshot);
    assert_eq!(value.active_orders, 2);
    assert_eq!(value.active, spec(WETH)?.size(600)?);
    assert_eq!(value.passive, spec(WETH)?.size(400)?);
    server
        .binary(delta(depth, 11, 10, 14_400_000, 900)?)
        .await?;
    client.book().await?;
    let Data::Custom(custom) = client.next().await? else {
        anyhow::bail!("expected detail");
    };
    let value = custom
        .data
        .as_any()
        .downcast_ref::<crate::level_detail::KuruLevelDetail>()
        .context("detail type")?;
    assert!(!value.is_snapshot);
    assert_eq!(value.active, spec(WETH)?.size(900)?);
    server.drain();
    client.stop().await
}

#[tokio::test]
async fn voted_quotes_use_the_configured_topic() -> anyhow::Result<()> {
    let (listener, mut client) =
        Client::start_view(&[(Channel::Quotes, WETH)], KuruView::Voted).await?;
    let mut server = Server::accept(&listener).await?;
    let (id, _) = server.subscribed("bbo@v@50").await?;
    server
        .binary(encode::view(
            encode::bbo(
                id,
                EPOCH,
                &spec(WETH)?,
                10,
                Some((14_400_000, 900)),
                Some((14_400_100, 800)),
            ),
            KuruView::Voted,
        ))
        .await?;
    assert!(matches!(client.next().await?, Data::Quote(_)));
    server.drain();
    client.stop().await
}

#[tokio::test]
async fn detail_only_demand_publishes_no_plain_books_and_releases_both_streams()
-> anyhow::Result<()> {
    let (listener, mut client) = Client::start(&[(Channel::Detail, WETH)]).await?;
    let mut server = Server::accept(&listener).await?;
    let (depth, _) = server.subscribed("l2Delta@f").await?;
    let (detail, _) = server.subscribed("l2Book@f@300").await?;
    server.binary(snapshot(depth, EPOCH, 10)?).await?;
    assert!(client.quiet().await);
    server
        .binary(encode::extended_snapshot(
            detail,
            &spec(WETH)?,
            KuruView::Finalized,
        ))
        .await?;
    assert!(matches!(client.next().await?, Data::Custom(_)));
    client.demand.send_replace(Demand::new());
    for _ in 0..2 {
        let request = server.request().await?;
        assert_eq!(request["op"], "unsub");
    }
    server
        .binary(delta(depth, 11, 10, 14_400_000, 600)?)
        .await?;
    assert!(client.quiet().await);
    server.drain();
    client.stop().await
}

#[tokio::test]
async fn finalized_bootstrap_bridges_tentative_deltas_and_reseeds_behind_published()
-> anyhow::Result<()> {
    for (view, resync) in [(KuruView::Proposed, false), (KuruView::Voted, true)] {
        let (listener, mut client) = Client::start_view(&[(Channel::Depth, WETH)], view).await?;
        let mut server = Server::accept(&listener).await?;
        let topic = format!("l2Delta@{}", view.suffix());
        let (id, _) = server.subscribed(&topic).await?;
        server.binary(snapshot(id, EPOCH, 100)?).await?;
        assert_eq!(client.book().await?, (BookAction::Clear, 100, 4));
        server
            .binary(encode::view(delta(id, 110, 99, 14_400_000, 900)?, view))
            .await?;
        assert_eq!(client.book().await?.1, 110);
        if resync {
            server
                .text(json!({"op":"resync", "t":topic, "m":spec(WETH)?.address.to_string()}))
                .await?;
        } else {
            server
                .binary(encode::lifecycle(
                    id,
                    EPOCH,
                    &spec(WETH)?,
                    111,
                    110,
                    5,
                    view,
                ))
                .await?;
        }
        let (fresh, request) = server.subscribed(&topic).await?;
        assert!(request.get("seq").is_none());
        server.binary(snapshot(fresh, EPOCH, 90)?).await?;
        let (action, sequence, _) = client.book().await?;
        assert_eq!(action, BookAction::Clear);
        assert_eq!(sequence, 111);
        server
            .binary(encode::view(delta(fresh, 95, 89, 14_400_000, 800)?, view))
            .await?;
        assert_eq!(client.book().await?.1, 116);
        server.binary(snapshot(fresh, EPOCH, 120)?).await?;
        let (_, request) = server.subscribed(&topic).await?;
        assert!(
            request.get("seq").is_none(),
            "later finalized snapshot must be rejected"
        );
        server.drain();
        client.stop().await?;
    }
    Ok(())
}

#[tokio::test]
async fn subscription_errors_quarantine_only_the_refused_key() -> anyhow::Result<()> {
    let (listener, mut client) =
        Client::start(&[(Channel::Depth, WETH), (Channel::Depth, MON)]).await?;
    let mut server = Server::accept(&listener).await?;
    let (first, request) = server.subscribed("l2Delta@f").await?;
    let (second, other) = server.subscribed("l2Delta@f").await?;
    let (healthy, refused) = if request["m"] == spec(WETH)?.address.to_string() {
        (first, second)
    } else {
        assert_eq!(other["m"], spec(WETH)?.address.to_string());
        (second, first)
    };
    server
        .text(
            json!({"op":"err","feedEpoch":EPOCH,"id":refused,"c":"bad_market","msg":"not served"}),
        )
        .await?;
    assert_eq!(server.request().await?, json!({"op":"unsub","id":refused}));
    server
        .text(json!({"op":"err","feedEpoch":EPOCH,"id":refused,"c":"bad_options","msg":"retired"}))
        .await?;
    server
        .text(json!({"op":"err","feedEpoch":EPOCH,"id":99999,"c":"bad_market","msg":"unknown"}))
        .await?;
    server.binary(snapshot(healthy, EPOCH, 100)?).await?;
    assert_eq!(client.book().await?.0, BookAction::Clear);
    let (_, retry) = server.subscribed("l2Delta@f").await?;
    assert_eq!(retry["m"], spec(MON)?.address.to_string());
    client.stop().await
}

#[tokio::test]
async fn restart_limit_invalidates_before_refusing_the_restart() -> anyhow::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let cancel = CancellationToken::new();
    let (feed, _events) = feed(format!("ws://{}", listener.local_addr()?), 30, &cancel)?;
    let (socket, server) = tokio::join!(feed.open(), Server::accept(&listener));
    let mut socket = socket?;
    let _server = server?;
    let key = (Channel::Depth, spec(WETH)?.id);
    let mut streams = Streams::default();
    streams.active.insert(key, 1);
    let mut state = State::new();
    state.cursor = Some((EPOCH, 100));
    state.book = Some(OrderBook::new(key.1, BookType::L2_MBP));
    streams.states.insert(key, state);
    let mut conn = Connection::default();
    conn.resyncs.insert(key, vec![Instant::now(); MAX_RESYNCS]);
    assert!(
        feed.restart(&mut socket, key, "crossed", true, &mut conn, &mut streams)
            .await
            .is_err()
    );
    let state = streams.states.get(&key).context("state")?;
    assert!(state.cursor.is_none());
    assert!(state.book.is_none());
    cancel.cancel();
    Ok(())
}

#[tokio::test]
async fn receiver_loss_cancels_the_session_on_idle_health_tick() -> anyhow::Result<()> {
    let (listener, client) = Client::start(&[(Channel::Depth, WETH)]).await?;
    let mut server = Server::accept(&listener).await?;
    server.subscribed("l2Delta@f").await?;
    let Client {
        events,
        demand: _demand,
        cancel,
        task,
    } = client;
    drop(events);
    timeout(Duration::from_secs(3), task).await??;
    assert!(cancel.is_cancelled());
    Ok(())
}

#[tokio::test]
async fn cursorless_reconnect_bridges_rest_even_before_the_first_fill() -> anyhow::Result<()> {
    let (listener, mut client) = Client::start(&[(Channel::Trades, WETH)]).await?;
    let mut server = Server::accept(&listener).await?;
    let (_, first) = server.subscribed("trades@f").await?;
    assert!(first.get("seq").is_none());
    drop(server);
    let mut server = Server::accept(&listener).await?;
    let (id, request) = server.subscribed("trades@f").await?;
    assert_eq!(request["seq"], 900);
    server.binary(trades(id, 905, 899, &[(50, 2_000)])?).await?;
    assert_eq!(client.trades(1).await?, ["50-0"]);
    client.stop().await
}

#[tokio::test]
async fn obsolete_subscription_cannot_decode_or_publish_a_new_definition() -> anyhow::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let cancel = CancellationToken::new();
    let (feed, mut events) = feed(format!("ws://{}", listener.local_addr()?), 30, &cancel)?;
    let (socket, server) = tokio::join!(feed.open(), Server::accept(&listener));
    let mut socket = socket?;
    let _server = server?;
    let old = spec(WETH)?;
    let key = (Channel::Depth, old.id);
    let mut streams = Streams::default();
    streams.states.insert(key, State::new());
    streams.books.insert(old.id);
    let mut conn = Connection::default();
    feed.request(&mut socket, key, None, &mut conn, &mut streams)
        .await?;
    let id = *conn.ids.get(&key).context("id")?;
    conn.subs.get_mut(&id).context("sub")?.phase = Phase::Snapshot;
    let mut replacement = old;
    replacement.size_scale = replacement.size_scale.saturating_sub(1);
    feed.specs.write(|map| {
        map.insert(WETH.to_owned(), replacement);
    })?;
    assert_eq!(conn.subs.get(&id).context("sub")?.spec, old);
    assert_eq!(
        feed.binary(&snapshot(id, EPOCH, 100)?, &mut conn, &mut streams)
            .len(),
        0
    );
    assert!(events.try_recv().is_err());
    assert!(streams.states.get(&key).context("state")?.cursor.is_none());
    cancel.cancel();
    Ok(())
}

#[tokio::test]
async fn address_replacement_resets_market_state_but_preserves_book_sequences() -> anyhow::Result<()>
{
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let cancel = CancellationToken::new();
    let (feed, mut events) = feed(format!("ws://{}", listener.local_addr()?), 30, &cancel)?;
    let (socket, server) = tokio::join!(feed.open(), Server::accept(&listener));
    let mut socket = socket?;
    let _server = server?;
    let old = spec(WETH)?;
    let mut replacement = old;
    *replacement.address.0.first_mut().context("address")? ^= 1;
    feed.specs.write(|map| {
        map.insert(WETH.to_owned(), replacement);
    })?;
    let mut streams = Streams::default();
    streams.books.insert(old.id);
    assert!(
        streams
            .detail_cursors
            .entry(old.id)
            .or_default()
            .accept(EPOCH, 500, true)
    );
    for channel in [Channel::Depth, Channel::Trades] {
        let mut state = State::new();
        state.address = Some(old.address);
        state.started = true;
        state.cursor = Some((EPOCH, 100));
        state.published = Some((EPOCH, 100));
        state.seen.insert((8, 0));
        state.sequencer.snapshot(EPOCH, 100);
        streams.states.insert((channel, old.id), state);
    }
    let mut conn = Connection::default();
    for channel in [Channel::Depth, Channel::Trades] {
        let key = (channel, old.id);
        feed.subscribe(&mut socket, key, &mut conn, &mut streams)
            .await?;
        let state = streams.states.get(&key).context("state")?;
        assert!(state.cursor.is_none());
        assert!(state.published.is_none());
        assert!(!state.seen.contains((8, 0)));
    }
    assert!(
        !streams.detail_cursors.contains_key(&old.id),
        "the replacement market's level detail is not compared with the old market's cut"
    );
    let id = *conn.ids.get(&(Channel::Depth, old.id)).context("id")?;
    conn.subs.get_mut(&id).context("sub")?.phase = Phase::Snapshot;
    let frame = encode::snapshot(
        id,
        EPOCH,
        &replacement,
        1,
        &[(14_400_000, 1000)],
        &[(14_400_100, 1000)],
    );
    feed.binary(&frame, &mut conn, &mut streams);
    let DataEvent::Data(Data::BookDeltas(batch)) = events.try_recv()? else {
        anyhow::bail!("book");
    };
    assert!(batch.sequence > 100);
    cancel.cancel();
    Ok(())
}

#[tokio::test]
async fn rest_backfill_orders_and_deduplicates_before_cursor_handoff() -> anyhow::Result<()> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let url = format!("http://{}", listener.local_addr()?);
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await?;
        let mut request = Vec::new();
        while !request.ends_with(b"\r\n\r\n") {
            anyhow::ensure!(
                socket.read_buf(&mut request).await? > 0,
                "short HTTP request"
            );
        }
        let (_, body) = crate::fixtures::text("rest-trades-WETH.jsonl")?;
        let mut wire: Value = serde_json::from_str(&body)?;
        wire["pagination"] = Value::Null;
        let body = wire.to_string();
        socket
            .write_all(
                format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                )
                .as_bytes(),
            )
            .await?;
        anyhow::Ok(())
    });
    let cancel = CancellationToken::new();
    let (mut feed, mut events) = feed(String::new(), 30, &cancel)?;
    let (_, body) = crate::fixtures::text("rest-trades-WETH.jsonl")?;
    let spec = spec(WETH)?;
    let page = parse::rest_trades(body.as_bytes(), &spec, now())?;
    let mut state = State::new();
    state.seen.insert(page.trades.first().context("first")?.0);
    feed.http = KuruHttpClient::new(&url, &feed.config.url_gateway, 2)?;
    let (fills, cursor) = backfill(&feed.http, &spec, 0).await?;
    feed.publish_backfill(&spec, &mut state, fills)?;
    assert_eq!(Some(cursor), page.cursor);
    let mut ticks = Vec::new();
    while let Ok(DataEvent::Data(Data::Trade(tick))) = events.try_recv() {
        ticks.push(tick);
    }
    assert_eq!(ticks.len(), page.trades.len().saturating_sub(1));
    assert!(
        ticks
            .windows(2)
            .all(|pair| pair
                .first()
                .zip(pair.last())
                .is_some_and(|(first, last)| first.ts_event <= last.ts_event
                    && first.ts_init <= last.ts_init))
    );
    server.await??;
    cancel.cancel();
    Ok(())
}

#[tokio::test]
async fn failed_publication_cancels_the_session_immediately() -> anyhow::Result<()> {
    let cancel = CancellationToken::new();
    let (feed, events) = feed(String::new(), 30, &cancel)?;
    drop(events);
    let (_, raw) = crate::fixtures::text("rest-trades-WETH.jsonl")?;
    let tick = parse::rest_trades(raw.as_bytes(), &spec(WETH)?, now())?
        .trades
        .first()
        .context("fill")?
        .1;
    assert!(feed.emit(Data::Trade(tick)).is_err());
    assert!(cancel.is_cancelled());
    Ok(())
}

#[tokio::test]
async fn book_blocks_give_trades_a_socket_resume_point() -> anyhow::Result<()> {
    let (listener, mut client) =
        Client::start(&[(Channel::Depth, WETH), (Channel::Trades, WETH)]).await?;
    let mut server = Server::accept(&listener).await?;
    let (book, _) = server.subscribed("l2Delta@f").await?;
    let (_, first) = server.subscribed("trades@f").await?;
    assert!(
        first.get("seq").is_none(),
        "the first trade stream starts live"
    );
    server.binary(snapshot(book, EPOCH, 100)?).await?;
    client.book().await?;
    sleep(FLOOR_SETTLE.saturating_add(Duration::from_millis(100))).await;
    for (seq, block) in [(101, 10), (102, 11), (103, 12)] {
        server
            .binary(in_block(
                delta(book, seq, seq - 1, 14_399_800, 500)?,
                block,
            )?)
            .await?;
        client.book().await?;
    }
    drop(server);
    let mut server = Server::accept(&listener).await?;
    let (_, book) = server.subscribed("l2Delta@f").await?;
    assert_eq!(book["seq"], 103);
    let (_, trades) = server.subscribed("trades@f").await?;
    assert_eq!(
        (trades["feedEpoch"].as_u64(), trades["seq"].as_u64()),
        (Some(EPOCH), Some(102)),
        "a quiet market resumes trades from the last completed book block, not REST (900)"
    );
    client.stop().await
}

#[tokio::test]
async fn book_frames_before_the_settle_window_do_not_set_a_floor() -> anyhow::Result<()> {
    let (listener, mut client) =
        Client::start(&[(Channel::Depth, WETH), (Channel::Trades, WETH)]).await?;
    let mut server = Server::accept(&listener).await?;
    let (book, _) = server.subscribed("l2Delta@f").await?;
    server.subscribed("trades@f").await?;
    server.binary(snapshot(book, EPOCH, 100)?).await?;
    client.book().await?;
    for (seq, block) in [(101, 10), (102, 11), (103, 12)] {
        server
            .binary(in_block(
                delta(book, seq, seq - 1, 14_399_800, 500)?,
                block,
            )?)
            .await?;
        client.book().await?;
    }
    drop(server);
    let mut server = Server::accept(&listener).await?;
    server.subscribed("l2Delta@f").await?;
    let (_, trades) = server.subscribed("trades@f").await?;
    assert_eq!(
        trades["seq"], 900,
        "replay-time book frames fall back to REST"
    );
    client.stop().await
}

#[tokio::test]
async fn rest_backfill_runs_beside_the_reader() -> anyhow::Result<()> {
    let release = Arc::new(tokio::sync::Notify::new());
    let url = held_http(Arc::clone(&release)).await?;
    let (listener, mut client) = Client::start_with(
        &[(Channel::Depth, MON), (Channel::Trades, WETH)],
        KuruView::Finalized,
        Some(url),
    )
    .await?;
    let mon = spec(MON)?;
    let mut server = Server::accept(&listener).await?;
    let (book, _) = server.subscribed("l2Delta@f").await?;
    server.subscribed("trades@f").await?;
    server
        .binary(encode::snapshot(
            book,
            EPOCH,
            &mon,
            100,
            &[(650_000, 1_000)],
            &[(650_100, 1_000)],
        ))
        .await?;
    client.book().await?;
    drop(server);
    let mut server = Server::accept(&listener).await?;
    let (book, request) = server.subscribed("l2Delta@f").await?;
    assert_eq!(request["seq"], 100);
    server
        .binary(encode::delta(
            book,
            EPOCH,
            &mon,
            101,
            100,
            &[(OrderSide::Buy, 649_900, 700)],
        ))
        .await?;
    assert_eq!(
        client.book().await?,
        (BookAction::Update, 101, 1),
        "another market keeps streaming while WETH trades wait for REST"
    );
    release.notify_one();
    let (_, trades) = server.subscribed("trades@f").await?;
    assert_eq!(trades["seq"], 900, "trades resume at the REST watermark");
    client.stop().await
}

#[tokio::test]
async fn backfill_for_a_replaced_definition_restarts_recovery() -> anyhow::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let cancel = CancellationToken::new();
    let (feed, mut events) = feed(format!("ws://{}", listener.local_addr()?), 30, &cancel)?;
    let (socket, server) = tokio::join!(feed.open(), Server::accept(&listener));
    let (mut socket, mut server) = (socket?, server?);
    let old = spec(WETH)?;
    let key = (Channel::Trades, old.id);
    let mut streams = Streams::default();
    streams.active.insert(key, 1);
    let mut state = State::new();
    state.started = true;
    state.address = Some(old.address);
    streams.states.insert(key, state);
    let (tx, mut rx) = mpsc::unbounded_channel();
    let mut conn = Connection::default();
    conn.recovered = Some(tx);
    let mut replacement = old;
    replacement.tick_raw = replacement.tick_raw.saturating_mul(10);
    feed.specs.write(|map| {
        map.insert(WETH.to_owned(), replacement);
    })?;
    let obsolete = Recovered {
        key,
        spec: old,
        result: Ok((Vec::new(), (EPOCH, 800))),
    };
    feed.recovered(&mut socket, obsolete, &mut conn, &mut streams)
        .await?;
    assert!(
        conn.pending.contains_key(&key),
        "recovery restarts for the new definition"
    );
    let done = timeout(Duration::from_secs(5), rx.recv())
        .await?
        .context("recovery result")?;
    assert_eq!(done.spec, replacement);
    feed.recovered(&mut socket, done, &mut conn, &mut streams)
        .await?;
    let (_, request) = server.sub("trades@f").await?;
    assert_eq!(
        request["seq"], 900,
        "the stream resumes at the fresh REST watermark"
    );
    assert!(events.try_recv().is_err());
    cancel.cancel();
    Ok(())
}
