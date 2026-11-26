//! Opt-in Omni catalog recording and data-only mark replay.
//! A replay actor verifies every delivered mark against the catalog row. The
//! public endpoint lacks instrument increments, so replay uses no matching
//! venue and reads marks by instrument ID without a fabricated definition.

use std::{
    collections::{BTreeMap, BTreeSet},
    fs::OpenOptions,
    io::Write,
    path::Path,
    sync::{Arc, Mutex},
    time::Duration,
    vec::IntoIter,
};

use anyhow::Context;
use log::LevelFilter;
use nautilus_backtest::{config::BacktestEngineConfig, engine::BacktestEngine};
use nautilus_common::{
    actor::{DataActor, DataActorConfig, DataActorCore},
    enums::Environment,
    logging::logger::LoggerConfig,
    nautilus_actor,
};
use nautilus_core::{DurationNanos, UnixNanos, time::get_atomic_clock_realtime};
use nautilus_live::node::LiveNode;
use nautilus_model::{
    data::{Data, MarkPriceUpdate},
    identifiers::{ClientId, InstrumentId, TraderId},
};
use nt_dex_variational::{
    Market, VARIATIONAL,
    config::{VariationalDataClientConfig, VariationalTransport},
    factories::VariationalDataClientFactory,
};

#[derive(Debug)]
struct MarkObserver {
    core: DataActorCore,
    counts: Arc<Mutex<BTreeMap<InstrumentId, usize>>>,
    ids: Vec<InstrumentId>,
    receipt_time_only: bool,
    replay: Option<IntoIter<MarkPriceUpdate>>,
}

nautilus_actor!(MarkObserver);

impl DataActor for MarkObserver {
    fn on_start(&mut self) -> anyhow::Result<()> {
        self.subscribe_mark_prices(self.ids.clone(), Some(ClientId::new(VARIATIONAL)), None);
        Ok(())
    }

    fn on_stop(&mut self) -> anyhow::Result<()> {
        self.unsubscribe_mark_prices(self.ids.clone(), Some(ClientId::new(VARIATIONAL)), None);
        Ok(())
    }

    fn on_mark_price(&mut self, mark: &MarkPriceUpdate) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.ids.contains(&mark.instrument_id)
                && (!self.receipt_time_only || mark.ts_event == mark.ts_init),
            "unexpected Omni mark identity or timestamp: {mark:?}"
        );
        if let Some(rows) = &mut self.replay {
            let row = rows.next().context("replay delivered an extra Omni mark")?;
            anyhow::ensure!(
                *mark == row && mark.value.precision == row.value.precision,
                "replay mark {mark:?} differs from catalog row {row:?}"
            );
        }
        let mut counts = self
            .counts
            .lock()
            .map_err(|_| anyhow::anyhow!("Omni counts lock poisoned"))?;
        let count = counts.entry(mark.instrument_id).or_default();
        *count = count.saturating_add(1);
        Ok(())
    }
}

fn marks(
    catalog_dir: &str,
    ids: &[InstrumentId],
    start: Option<UnixNanos>,
    end: Option<UnixNanos>,
) -> anyhow::Result<Vec<MarkPriceUpdate>> {
    crate::open_catalog(catalog_dir).query(
        Some(ids.iter().map(ToString::to_string).collect()),
        start,
        end,
        None,
        None,
        true,
    )
}

fn observer(
    counts: Arc<Mutex<BTreeMap<InstrumentId, usize>>>,
    ids: Vec<InstrumentId>,
    receipt_time_only: bool,
    replay: Option<IntoIter<MarkPriceUpdate>>,
) -> MarkObserver {
    let config = DataActorConfig {
        log_events: false,
        log_commands: false,
        ..Default::default()
    };
    MarkObserver {
        core: DataActorCore::new(config),
        counts,
        ids,
        receipt_time_only,
        replay,
    }
}

pub(crate) async fn record(catalog_dir: &str, args: &[&str]) -> anyhow::Result<()> {
    let mut config = VariationalDataClientConfig::default();
    let mut duration = None;
    let mut markets = BTreeSet::new();
    let mut args = args.iter().copied();
    while let Some(arg) = args.next() {
        match arg {
            "--minutes" => {
                let minutes: u64 = args
                    .next()
                    .context("missing Omni recording duration")?
                    .parse()?;
                let seconds = minutes
                    .checked_mul(60)
                    .filter(|&value| value > 0)
                    .context("invalid Omni recording duration")?;
                duration = Some(Duration::from_secs(seconds));
            }
            "--debug-frames" => config.debug_frames = true,
            "--rest" => config.transport = VariationalTransport::Rest,
            ticker => {
                let market = Market::from_ticker(&ticker.to_ascii_uppercase())
                    .with_context(|| format!("unsupported Omni perpetual {ticker}"))?;
                markets.insert(market);
            }
        }
    }

    if markets.is_empty() {
        markets.insert(Market::Btc);
    }
    anyhow::ensure!(
        config.transport != VariationalTransport::Rest || markets == BTreeSet::from([Market::Btc]),
        "Omni REST mode supports BTC-PERP"
    );
    let ids = markets.into_iter().map(Market::id).collect();
    record_marks(catalog_dir, config, duration, ids).await
}

async fn record_marks(
    catalog_dir: &str,
    config: VariationalDataClientConfig,
    duration: Option<Duration>,
    ids: Vec<InstrumentId>,
) -> anyhow::Result<()> {
    let catalog_dir = catalog_dir.trim_end_matches('/');
    anyhow::ensure!(
        !catalog_dir.is_empty(),
        "give a dedicated Omni catalog directory"
    );
    let staging_dir = format!("{catalog_dir}.staging");
    let staging = Path::new(&staging_dir);
    std::fs::create_dir_all(catalog_dir)?;
    std::fs::create_dir_all(staging)?;
    let transport = config.transport;
    anyhow::ensure!(
        crate::record::staged_files(staging)?.is_empty(),
        "staging contains earlier files in {staging_dir}; use a clean catalog path"
    );
    verify_catalog_source(Path::new(catalog_dir), transport)?;
    let streaming =
        crate::record::streaming_config(catalog_dir, Duration::from_mins(15), &staging_dir)?;
    let logging = LoggerConfig {
        stdout_level: if config.debug_frames {
            LevelFilter::Debug
        } else {
            LevelFilter::Info
        },
        ..Default::default()
    };
    let mut node = LiveNode::builder(TraderId::from("OMNI-RECORDER-001"), Environment::Live)?
        .with_logging(logging)
        .with_delay_post_stop_secs(2)
        .with_streaming_config(streaming)
        .add_data_client(
            Some(VARIATIONAL.to_owned()),
            Box::new(VariationalDataClientFactory),
            Box::new(config),
        )?
        .build()?;
    let counts = Arc::new(Mutex::new(BTreeMap::new()));
    node.add_actor(observer(
        Arc::clone(&counts),
        ids.clone(),
        transport == VariationalTransport::Rest,
        None,
    ))?;

    let handle = node.handle();
    let stop = duration.map(|limit| {
        tokio::spawn(async move {
            tokio::time::sleep(limit).await;
            handle.stop();
        })
    });
    let started_at = get_atomic_clock_realtime().get_time_ns();
    let result = node.run().await;
    if let Some(stop) = stop {
        stop.abort();
    }
    node.dispose();
    result?;
    anyhow::ensure!(
        crate::record::staged_files(staging)?.is_empty(),
        "Omni Feather staging files remain in {staging_dir}"
    );

    let received = counts
        .lock()
        .map_err(|_| anyhow::anyhow!("Omni counts lock poisoned"))?;
    let mut stored = BTreeMap::<_, usize>::new();
    for mark in marks(catalog_dir, &ids, Some(started_at), None)? {
        let count = stored.entry(mark.instrument_id).or_default();
        *count = count.saturating_add(1);
    }
    for id in &ids {
        let delivered = received.get(id).copied().unwrap_or_default();
        let saved = stored.get(id).copied().unwrap_or_default();
        anyhow::ensure!(
            delivered > 0 && delivered == saved,
            "Omni {id} actor received {delivered} marks and catalog readback found {saved}"
        );
        log::info!("Recorded and verified {saved} Omni marks for {id} in {catalog_dir}");
    }
    Ok(())
}

fn verify_catalog_source(catalog: &Path, transport: VariationalTransport) -> anyhow::Result<()> {
    let marker = catalog.join("omni-mark-source.txt");
    let source = transport.catalog_source();
    match std::fs::read_to_string(&marker) {
        Ok(existing) => {
            anyhow::ensure!(
                existing.trim() == source,
                "Omni catalog source is {}. Give {source} a separate catalog path.",
                existing.trim()
            );
            return Ok(());
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    anyhow::ensure!(
        transport == VariationalTransport::Rest || !catalog.join("data/mark_prices").exists(),
        "existing Omni marks lack source metadata. Give the WebSocket a separate catalog path."
    );
    let mut file = OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(marker)?;
    writeln!(file, "{source}")?;
    Ok(())
}

pub(crate) fn replay(catalog_dir: &str, day: Option<&str>) -> anyhow::Result<()> {
    let start = day
        .map(|day| {
            format!("{day}T00:00:00Z")
                .parse::<UnixNanos>()
                .map_err(|error| anyhow::anyhow!("invalid UTC day {day}: {error}"))
        })
        .transpose()?;
    let end = start
        .map(|start| {
            start
                .checked_add(DurationNanos::new(86_399_999_999_999))
                .context("UTC day exceeds the catalog timestamp range")
        })
        .transpose()?;
    let ids = Market::ALL.map(Market::id);
    let rows = marks(catalog_dir, &ids, start, end)?;
    anyhow::ensure!(
        !rows.is_empty(),
        "catalog contains no Omni marks for the requested window"
    );
    anyhow::ensure!(
        rows.is_sorted_by(|left, right| left.ts_init < right.ts_init),
        "Omni replay requires unique receipt timestamps"
    );
    let first = rows.first().context("missing first Omni mark")?.ts_init;
    let last = rows.last().context("missing last Omni mark")?.ts_init;
    let expected = rows.len();
    let data = rows.iter().copied().map(Data::MarkPrice).collect();
    let mut engine = BacktestEngine::new(BacktestEngineConfig::builder().build())?;
    engine.add_data(data, None, false, true)?;
    let ids = rows
        .iter()
        .map(|mark| mark.instrument_id)
        .collect::<BTreeSet<_>>();
    let counts = Arc::new(Mutex::new(BTreeMap::new()));
    engine.add_actor(observer(
        Arc::clone(&counts),
        ids.into_iter().collect(),
        false,
        Some(rows.into_iter()),
    ))?;
    engine.run(None, None, None, false)?;
    let delivered: usize = counts
        .lock()
        .map_err(|_| anyhow::anyhow!("Omni counts lock poisoned"))?
        .values()
        .sum();
    anyhow::ensure!(
        delivered == expected,
        "replayed {delivered} of {expected} Omni marks"
    );
    log::info!(
        "Replayed {delivered} Omni marks between {} and {}",
        first.to_rfc3339(),
        last.to_rfc3339()
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::{SinkExt, StreamExt};
    use tokio::{
        io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
        net::TcpListener,
    };
    use tokio_tungstenite::{accept_async, tungstenite::Message};

    const SNAPSHOT_A: &str =
        include_str!("../../../crates/variational/test_data/stats-recovery.json");
    const SNAPSHOT_B: &str =
        include_str!("../../../crates/variational/test_data/stats-cached-rfq.json");

    #[tokio::test]
    async fn recorded_marks_promote_and_replay_without_an_instrument_definition()
    -> anyhow::Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let config = VariationalDataClientConfig {
            transport: VariationalTransport::Rest,
            base_url_http: format!("http://{}", listener.local_addr()?),
            poll_interval_secs: 1,
            ..Default::default()
        };
        let peer: tokio::task::JoinHandle<anyhow::Result<()>> = tokio::spawn(async move {
            let mut bodies = [SNAPSHOT_A, SNAPSHOT_B].into_iter().cycle();
            loop {
                let (socket, _) = listener.accept().await?;
                let mut socket = BufReader::new(socket);
                let mut line = String::new();
                while socket.read_line(&mut line).await? > 0 && line != "\r\n" {
                    line.clear();
                }
                let body = bodies.next().context("missing mock response")?;
                let header = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                socket.write_all(header.as_bytes()).await?;
                socket.write_all(body.as_bytes()).await?;
            }
        });

        let root = tempfile::tempdir()?;
        let catalog = root.path().join("catalog");
        let catalog = catalog.to_str().context("catalog path is not UTF-8")?;
        let recorded = record_marks(
            catalog,
            config,
            Some(Duration::from_secs(4)),
            vec![Market::Btc.id()],
        )
        .await;
        peer.abort();
        recorded?;
        let rows = marks(catalog, &[Market::Btc.id()], None, None)?;
        anyhow::ensure!(rows.len() >= 2);
        for (mark, expected) in rows.iter().zip(
            [
                611_585_508_998_187_000_000_i128,
                611_009_774_590_062_000_000,
            ]
            .into_iter()
            .cycle(),
        ) {
            assert_eq!(mark.instrument_id, Market::Btc.id());
            assert_eq!(mark.value.raw(), expected);
            assert_eq!(mark.ts_init, mark.ts_event);
        }
        replay(catalog, None)?;
        Ok(())
    }
    #[tokio::test]
    async fn websocket_catalog_preserves_venue_and_receipt_times() -> anyhow::Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let config = VariationalDataClientConfig {
            url_ws: format!("ws://{}/prices", listener.local_addr()?),
            ..Default::default()
        };
        let peer = tokio::spawn(async move {
            let (socket, _) = listener.accept().await?;
            let mut socket = accept_async(socket).await?;
            let first = socket.next().await.context("missing subscribe")??;
            anyhow::ensure!(first.to_text()?.contains("NVDA"));
            let frame = r#"{"channel":"instrument_price:P-RWA/EQY-NVDA-USDC","pricing":{"price":"148.893","timestamp":"2026-11-26T15:19:10.380277Z"}}"#;
            socket.send(Message::text(frame)).await?;
            socket.send(Message::text(frame)).await?;
            while let Some(message) = socket.next().await {
                if message?.is_close() {
                    break;
                }
            }
            Ok::<_, anyhow::Error>(())
        });

        let root = tempfile::tempdir()?;
        let catalog = root.path().join("catalog");
        let path = catalog.to_str().context("catalog path is not UTF-8")?;
        let id = Market::Nvda.id();
        let recorded = record_marks(path, config, Some(Duration::from_secs(2)), vec![id]).await;
        peer.abort();
        recorded?;
        let rows = marks(path, &[id], None, None)?;
        assert_eq!(rows.len(), 1);
        let mark = rows.first().context("missing NVDA mark")?;
        assert_eq!(mark.instrument_id, id);
        assert_eq!(mark.value.raw(), 1_488_930_000_000_000_000);
        assert_eq!(
            mark.ts_event,
            UnixNanos::from("2026-11-26T15:19:10.380277Z")
        );
        assert!(mark.ts_init > mark.ts_event);
        assert!(verify_catalog_source(&catalog, VariationalTransport::Rest).is_err());
        replay(path, None)?;
        Ok(())
    }
}
