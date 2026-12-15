//! QFEX public market data recording and catalog readback.

mod reference;

use crate::{
    replay::{Order, Replay},
    snapshot::{Mode, Observer, Snapshots},
};

use anyhow::Context;
use nautilus_model::{
    data::{DataRef, NautilusDataType},
    instruments::InstrumentAny,
};
use nt_dex_qfex::{
    QFEX, config::QfexDataClientConfig, factories::QfexDataClientFactory, http::QfexHttpClient,
    instrument_id, parse::TickSpec,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    time::Duration,
};

const STREAMS: &[NautilusDataType] = &[
    NautilusDataType::TradeTick,
    NautilusDataType::QuoteTick,
    NautilusDataType::OrderBookDelta,
    NautilusDataType::MarkPriceUpdate,
    NautilusDataType::IndexPriceUpdate,
    NautilusDataType::FundingRateUpdate,
    NautilusDataType::Bar,
];

pub(crate) async fn record(dir: &str, args: &[&str]) -> anyhow::Result<()> {
    let mut args = args.iter().copied();
    let mut ids = BTreeSet::new();
    let mut config = QfexDataClientConfig::default();
    let mut duration = None;
    while let Some(arg) = args.next() {
        match arg {
            "--seconds" => {
                let secs = args
                    .next()
                    .context("--seconds requires a duration")?
                    .parse()?;
                anyhow::ensure!(secs > 0, "duration must be positive");
                duration = Some(Duration::from_secs(secs));
            }
            "--rotate-seconds" => {
                config.rotation_secs = Some(
                    args.next()
                        .context("--rotate-seconds requires a duration")?
                        .parse()?,
                );
            }
            "--debug-frames" => config.debug_frames = true,
            symbol => {
                ids.insert(instrument_id(symbol)?);
            }
        }
    }
    if ids.is_empty() {
        ids.insert(instrument_id("US500-USD")?);
    }
    let dir = dir.trim_end_matches('/');
    let streaming = crate::record::fresh_streaming(dir)?;
    let quarantined = config.quarantined.clone();
    let mut node = crate::record::node(
        "QFEX-RECORDER-001",
        streaming,
        config.debug_frames,
        Box::new(QfexDataClientFactory),
        Box::new(config),
    )?;
    let depth = ids.iter().map(|&id| (id, 20)).collect::<BTreeMap<_, _>>();
    node.add_actor(Observer::new(
        ids.iter().copied().collect(),
        depth.clone(),
        Mode::Subscribe,
    ))?;
    let bars = ids
        .iter()
        .map(|id| format!("{id}-1-MINUTE-LAST-EXTERNAL").parse())
        .collect::<Result<Vec<_>, _>>()?;
    node.add_actor(reference::ReferenceFeeds::new(
        ids.iter().copied().collect(),
        bars,
        None,
    ))?;
    crate::record::run(&mut node, dir, duration, &quarantined).await?;
    let mut catalog = crate::open_catalog(dir);
    crate::replay::definitions(&mut catalog, &ids)?;
    let mut snapshots = Snapshots::changes(depth);
    crate::replay::scan_catalog(&mut catalog, &[NautilusDataType::OrderBookDelta], |row| {
        let DataRef::BookDeltas(book) = row else {
            anyhow::bail!("unexpected QFEX catalog row");
        };
        snapshots.check(book)
    })?;
    snapshots.finish()
}

pub(crate) fn replay(dir: &str) -> anyhow::Result<()> {
    let mut replay = Replay::open(dir, QFEX, STREAMS, Order::PerStream)?;
    let depth = replay
        .book_ids
        .iter()
        .map(|&id| (id, 20))
        .collect::<BTreeMap<_, _>>();
    replay.engine.add_actor(reference::ReferenceFeeds::new(
        replay.ids.clone(),
        replay.bars.clone(),
        Some(replay.expected.clone()),
    ))?;
    let total = crate::snapshot::replay(replay, Snapshots::changes(depth))?;
    log::info!("Replayed and matched {total} QFEX events");
    Ok(())
}

pub(crate) async fn book(symbol: &str, depth: Option<usize>) -> anyhow::Result<()> {
    let config = QfexDataClientConfig::default();
    let client = QfexHttpClient::new(&config.url_http, config.io_timeout_secs)?;
    let id = instrument_id(symbol)?;
    let spec = client
        .instruments()
        .await?
        .iter()
        .find_map(|instrument| match instrument {
            InstrumentAny::CryptoPerpetual(contract) if contract.id == id => {
                Some(TickSpec::from(contract))
            }
            _ => None,
        })
        .with_context(|| format!("unknown QFEX instrument {id}"))?;
    let book = client.book(spec, depth).await?;
    let bids: Vec<_> = book
        .bids(None)
        .map(|level| {
            [
                level.price.value.to_string(),
                level.size_decimal().to_string(),
            ]
        })
        .collect();
    let asks: Vec<_> = book
        .asks(None)
        .map(|level| {
            [
                level.price.value.to_string(),
                level.size_decimal().to_string(),
            ]
        })
        .collect();
    println!(
        "{}",
        serde_json::json!({"instrument_id": id.to_string(), "ts_event_ns": book.ts_last.as_u64(), "bids": bids, "asks": asks})
    );
    Ok(())
}
