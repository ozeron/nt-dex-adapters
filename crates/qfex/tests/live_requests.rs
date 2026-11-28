//! Exercise the public Nautilus request/response path against QFEX mainnet.

use anyhow::Context;
use nautilus_common::{
    clients::DataClient,
    live::{runner::replace_data_event_sender, sender::EventSender},
    messages::{
        DataEvent,
        data::{DataResponse, RequestBars, RequestBookSnapshot, RequestFundingRates},
    },
};
use nautilus_core::{UUID4, UnixNanos};
use nautilus_model::{data::BarType, identifiers::ClientId};
use nt_dex_qfex::{config::QfexDataClientConfig, data::QfexDataClient, instrument_id};
use std::{collections::HashSet, num::NonZeroUsize, time::Duration};
use tokio::{sync::mpsc, time::timeout};

#[tokio::test]
#[ignore = "requires public QFEX mainnet"]
async fn live_rest_requests() -> anyhow::Result<()> {
    let (sender, mut receiver) = mpsc::unbounded_channel();
    replace_data_event_sender(EventSender::from(sender));
    let id = instrument_id("US500-USD")?;
    let ty: BarType = "US500-USD.QFEX-1-MINUTE-LAST-EXTERNAL".parse()?;
    let mut client = QfexDataClient::new(ClientId::from("QFEX"), &QfexDataClientConfig::default())?;
    client.connect().await?;
    let book_id = UUID4::new();
    let bars_id = UUID4::new();
    let funding_id = UUID4::new();
    client.request_book_snapshot(RequestBookSnapshot::new(
        id,
        NonZeroUsize::new(3),
        None,
        book_id,
        UnixNanos::default(),
        None,
    ))?;
    let start = Some("2026-11-27T00:01:00Z".parse()?);
    let end = Some("2026-11-28T00:00:00Z".parse()?);
    client.request_bars(RequestBars::new(
        ty,
        start,
        end,
        None,
        None,
        bars_id,
        UnixNanos::default(),
        None,
    ))?;
    let hour = Some("2026-11-25T10:00:00Z".parse()?);
    client.request_funding_rates(RequestFundingRates::new(
        id,
        hour,
        hour,
        NonZeroUsize::new(1),
        None,
        funding_id,
        UnixNanos::default(),
        None,
    ))?;

    let mut outstanding = HashSet::from([book_id, bars_id, funding_id]);
    let responses = async {
        while !outstanding.is_empty() {
            let event = receiver.recv().await.context("QFEX data receiver closed")?;
            if let DataEvent::RequestFailed(failure) = &event {
                anyhow::ensure!(
                    failure.request_id == book_id
                        && failure.reason == "QFEX /md/orderbook/US500-USD returned 404"
                        && failure.response.is_none(),
                    "request {} failed: {}",
                    failure.request_id,
                    failure.reason
                );
                anyhow::ensure!(outstanding.remove(&book_id), "duplicate book completion");
                continue;
            }
            let DataEvent::Response(response) = event else {
                continue;
            };
            let correlation_id = match response {
                DataResponse::Book(r) => {
                    assert_eq!(r.instrument_id, id);
                    assert_eq!(r.data.bids(None).count(), 3);
                    assert_eq!(r.data.asks(None).count(), 3);
                    assert_eq!(r.correlation_id, book_id);
                    r.correlation_id
                }
                DataResponse::Bars(r) => {
                    assert_eq!(r.bar_type, ty);
                    let bars = &r.data;
                    assert_eq!(bars.len(), 1440);
                    assert!(bars.windows(2).all(|pair| matches!(pair, [a,b] if b.ts_event.as_u64().checked_sub(a.ts_event.as_u64()) == Some(60_000_000_000))));
                    assert_eq!(r.correlation_id, bars_id);
                    r.correlation_id
                }
                DataResponse::FundingRates(r) => {
                    assert_eq!(r.instrument_id, id);
                    assert_eq!(r.data.len(), 1);
                    assert_eq!(
                        r.data.first().context("missing rate")?.rate.to_string(),
                        "0.00000531"
                    );
                    assert_eq!(r.correlation_id, funding_id);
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
