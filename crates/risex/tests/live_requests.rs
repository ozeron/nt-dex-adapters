//! Exercise the public Nautilus request/response path against `RISEx` mainnet.
//! Responses are trimmed to their bounds as the data engine trims them before delivery.
//! Run with `cargo test -p nt-dex-risex --test integration live_requests:: -- --ignored`.

#![allow(clippy::too_many_lines, reason = "one end-to-end request scenario")]

use std::{collections::HashSet, num::NonZeroUsize, time::Duration};

use anyhow::Context;
use nautilus_common::{
    clients::DataClient,
    live::{runner::replace_data_event_sender, sender::EventSender},
    messages::{
        DataEvent,
        data::{
            DataResponse, RequestBars, RequestBookSnapshot, RequestFundingRates,
            RequestInstruments, RequestTrades,
        },
    },
};
use nautilus_core::{UUID4, UnixNanos};
use nautilus_model::{data::BarType, identifiers::ClientId};
use nt_dex_risex::{config::RisexDataClientConfig, data::RisexDataClient, instrument_id};
use tokio::{sync::mpsc, time::timeout};

const HOUR: u64 = 3_600_000_000_000;

#[tokio::test]
#[ignore = "requires public RISEx mainnet"]
async fn live_rest_requests() -> anyhow::Result<()> {
    let (sender, mut receiver) = mpsc::unbounded_channel();
    replace_data_event_sender(EventSender::from(sender));
    let id = instrument_id("BTC")?;
    let hourly: BarType = "BTC-PERP.RISEX-1-HOUR-LAST-EXTERNAL".parse()?;
    let mut client =
        RisexDataClient::new(ClientId::from("RISEX"), &RisexDataClientConfig::default())?;
    client.connect().await?;
    let [
        instruments_id,
        book_id,
        full_id,
        bars_id,
        hour_id,
        funding_id,
        trades_id,
    ] = std::array::from_fn(|_| UUID4::new());
    client.request_instruments(RequestInstruments::new(
        None,
        None,
        Some(ClientId::from("RISEX")),
        None,
        instruments_id,
        UnixNanos::default(),
        None,
    ))?;
    client.request_book_snapshot(RequestBookSnapshot::new(
        id,
        NonZeroUsize::new(3),
        None,
        book_id,
        UnixNanos::default(),
        None,
    ))?;
    client.request_book_snapshot(RequestBookSnapshot::new(
        id,
        None,
        None,
        full_id,
        UnixNanos::default(),
        None,
    ))?;
    client.request_bars(RequestBars::new(
        hourly,
        Some("2026-11-28T00:00:01Z".parse()?),
        Some("2026-11-29T00:00:00Z".parse()?),
        None,
        None,
        bars_id,
        UnixNanos::default(),
        None,
    ))?;
    client.request_bars(RequestBars::new(
        hourly,
        Some("2026-11-28T01:00:00Z".parse()?),
        Some("2026-11-28T01:00:00Z".parse()?),
        None,
        None,
        hour_id,
        UnixNanos::default(),
        None,
    ))?;
    client.request_funding_rates(RequestFundingRates::new(
        id,
        Some("2026-11-28T00:00:00Z".parse()?),
        Some("2026-11-28T23:59:59Z".parse()?),
        None,
        None,
        funding_id,
        UnixNanos::default(),
        None,
    ))?;
    client.request_trades(RequestTrades::new(
        id,
        Some("2026-11-28T12:00:00Z".parse()?),
        Some("2026-11-28T12:05:00Z".parse()?),
        None,
        None,
        trades_id,
        UnixNanos::default(),
        None,
    ))?;

    let mut outstanding = HashSet::from([
        instruments_id,
        book_id,
        full_id,
        bars_id,
        hour_id,
        funding_id,
        trades_id,
    ]);
    let responses = async {
        while !outstanding.is_empty() {
            let event = receiver
                .recv()
                .await
                .context("RISEx data receiver closed")?;
            if let DataEvent::RequestFailed(failure) = &event {
                anyhow::bail!("request {} failed: {}", failure.request_id, failure.reason);
            }
            let DataEvent::Response(mut response) = event else {
                continue;
            };
            response.trim_to_bounds();
            let correlation_id = match response {
                DataResponse::Instruments(r) => {
                    assert!(r.data.len() > 50);
                    r.correlation_id
                }
                DataResponse::Book(r) if r.correlation_id == full_id => {
                    let levels = r.data.bids(None).count() + r.data.asks(None).count();
                    assert!(levels > 100, "full book has more than 50 levels a side");
                    r.correlation_id
                }
                DataResponse::Book(r) => {
                    assert_eq!(r.data.bids(None).count(), 3);
                    assert_eq!(r.data.asks(None).count(), 3);
                    r.correlation_id
                }
                DataResponse::Bars(r) if r.correlation_id == hour_id => {
                    let closes: Vec<u64> = r.data.iter().map(|b| b.ts_event.as_u64()).collect();
                    assert_eq!(closes, [1_795_827_600_000_000_000], "a single closed hour");
                    r.correlation_id
                }
                DataResponse::Bars(r) => {
                    let closes: Vec<u64> = r.data.iter().map(|b| b.ts_event.as_u64()).collect();
                    assert_eq!(closes.len(), 24, "one closed bar per hour of the day");
                    assert!(
                        closes
                            .windows(2)
                            .all(|w| matches!(w, [a, b] if b - a == HOUR))
                    );
                    assert_eq!(closes.first().copied(), Some(1_795_827_600_000_000_000));
                    r.correlation_id
                }
                DataResponse::FundingRates(r) => {
                    assert_eq!(r.data.len(), 24, "hourly settlements over the day");
                    assert!(r.data.iter().all(|rate| rate.interval == Some(60)));
                    let hour_ten = r
                        .data
                        .iter()
                        .find(|rate| {
                            rate.ts_event.as_u64() / HOUR == 1_795_860_000_000_000_000 / HOUR
                        })
                        .context("missing 10:00 settlement")?;
                    assert_eq!(hour_ten.rate.to_string(), "-0.000011880823943138");
                    r.correlation_id
                }
                DataResponse::Trades(r) => {
                    assert!(!r.data.is_empty());
                    let unique: HashSet<_> = r.data.iter().map(|t| t.trade_id).collect();
                    assert_eq!(unique.len(), r.data.len());
                    r.correlation_id
                }
                _ => anyhow::bail!("unexpected response"),
            };
            anyhow::ensure!(outstanding.remove(&correlation_id), "duplicate response");
        }
        anyhow::Ok(())
    };
    timeout(Duration::from_secs(60), responses).await??;
    client.disconnect().await
}
