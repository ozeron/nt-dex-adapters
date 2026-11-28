//! QFEX public market data recording and catalog readback.

pub(crate) mod reference;

use anyhow::Context;
use log::LevelFilter;
use nautilus_common::{enums::Environment, logging::logger::LoggerConfig};
use nautilus_live::node::LiveNode;
use nautilus_model::{data::NautilusDataType, identifiers::TraderId, instruments::InstrumentAny};
use nt_dex_qfex::{
    QFEX, config::QfexDataClientConfig, factories::QfexDataClientFactory, http::QfexHttpClient,
    instrument_id, parse::TickSpec,
};
use std::{collections::BTreeSet, path::Path, time::Duration};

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
    let staging = format!("{dir}.staging");
    anyhow::ensure!(
        !Path::new(&staging).exists(),
        "staging directory already exists"
    );
    crate::ondo::fresh_directory(dir)?;
    crate::ondo::fresh_directory(&staging)?;
    let streaming = crate::record::streaming_config(dir, Duration::from_mins(15), &staging)?;
    let logging = LoggerConfig {
        stdout_level: if config.debug_frames {
            LevelFilter::Debug
        } else {
            LevelFilter::Info
        },
        ..Default::default()
    };
    let mut node = LiveNode::builder(TraderId::from("QFEX-RECORDER-001"), Environment::Live)?
        .with_logging(logging)
        .with_delay_post_stop_secs(2)
        .with_streaming_config(streaming)
        .add_data_client(
            Some(QFEX.to_owned()),
            Box::new(QfexDataClientFactory),
            Box::new(config),
        )?
        .build()?;
    node.add_actor(crate::ondo::Observer::recording(
        ids.iter().copied().collect(),
        20,
    ))?;
    let bars = ids
        .iter()
        .map(|id| format!("{id}-1-MINUTE-LAST-EXTERNAL").parse())
        .collect::<Result<Vec<_>, _>>()?;
    node.add_actor(reference::ReferenceFeeds::new(
        ids.iter().copied().collect(),
        bars,
    ))?;
    let handle = node.handle();
    let stop = duration.map(|d| {
        tokio::spawn(async move {
            tokio::time::sleep(d).await;
            handle.stop();
        })
    });
    let result = node.run().await;
    if let Some(stop) = stop {
        stop.abort();
    }
    node.dispose();
    result?;
    anyhow::ensure!(
        crate::record::staged_files(Path::new(&staging))?.is_empty(),
        "unpromoted QFEX files"
    );
    verify_books(dir, ids)
}

fn verify_books(
    dir: &str,
    ids: BTreeSet<nautilus_model::identifiers::InstrumentId>,
) -> anyhow::Result<()> {
    let mut catalog = crate::open_catalog(dir);
    for id in ids {
        let symbol = id.to_string();
        let first = catalog
            .query_first_timestamp(&NautilusDataType::OrderBookDelta.into(), Some(&symbol))?
            .with_context(|| format!("no QFEX book recorded for {id}"))?;
        let books = catalog.order_book_deltas(
            Some(vec![symbol]),
            Some(first.into()),
            Some(first.saturating_add(1).into()),
        )?;
        anyhow::ensure!(!books.is_empty(), "QFEX book readback failed for {id}");
    }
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
