//! Anonymous `TxFlow` `POST /info` reads: listings, a one-off book and one-minute candle statistics
//! (`[start_ms, end_ms)`) used to reconcile recorded trade counts. Cloudflare in front of the API
//! rejects requests without a User-Agent, so one is always sent.

use std::collections::HashMap;

use anyhow::Context;
use nautilus_core::{UnixNanos, time::get_atomic_clock_realtime};
use nautilus_model::{instruments::InstrumentAny, orderbook::OrderBook};
use nautilus_network::http::HttpClient;
use serde_json::json;
use url::Url;

use crate::parse::{self, CandleStat, TickSpec};

const API_VERSION: &str = "2026-08-16";

#[derive(Clone, Debug)]
pub struct TxflowHttpClient {
    info: Url,
    client: HttpClient,
}

impl TxflowHttpClient {
    pub fn new(base: &str, timeout_secs: u64) -> anyhow::Result<Self> {
        let headers = HashMap::from([
            ("content-type".to_owned(), "application/json".to_owned()),
            ("x-api-version".to_owned(), API_VERSION.to_owned()),
            (
                "user-agent".to_owned(),
                concat!("nt-dex-txflow/", env!("CARGO_PKG_VERSION")).to_owned(),
            ),
        ]);
        Ok(Self {
            info: Url::parse(base)
                .context("invalid TxFlow HTTP endpoint")?
                .join("/info")?,
            client: HttpClient::builder()
                .headers(headers)
                .timeout_secs(timeout_secs)
                .build()?,
        })
    }

    async fn post(&self, body: &serde_json::Value) -> anyhow::Result<(Vec<u8>, UnixNanos)> {
        let response = self
            .client
            .post(
                self.info.to_string(),
                None,
                None,
                Some(serde_json::to_vec(body)?),
                None,
                None,
            )
            .await?;
        let received = get_atomic_clock_realtime().get_time_ns();
        anyhow::ensure!(
            response.status.is_success(),
            "TxFlow /info {} returned {}",
            body.get("type").unwrap_or(&serde_json::Value::Null),
            response.status.as_u16()
        );
        Ok((response.body.to_vec(), received))
    }

    pub async fn instruments(&self) -> anyhow::Result<(Vec<InstrumentAny>, Vec<TickSpec>)> {
        let (body, received) = self
            .post(&json!({"type": "perpMeta", "includeDelisted": false}))
            .await?;
        parse::instruments(&body, received)
    }

    pub async fn book(&self, spec: TickSpec, depth: Option<usize>) -> anyhow::Result<OrderBook> {
        anyhow::ensure!(depth != Some(0), "TxFlow REST depth must be positive");
        let (body, _) = self
            .post(&json!({"type": "l2Book", "coin": spec.index.to_string()}))
            .await?;
        parse::rest_book(&body, spec, depth)
    }

    pub async fn minute_stats(
        &self,
        spec: TickSpec,
        start_ms: u64,
        end_ms: u64,
    ) -> anyhow::Result<Vec<CandleStat>> {
        let coin = spec.index.to_string();
        let mut bars = Vec::new();
        for (start, end) in candle_windows(start_ms, end_ms)? {
            let (body, _) = self
                .post(&json!({"type":"candleSnapshot", "req":{
                "coin": coin, "interval":"1m", "startTime":start, "endTime":end}}))
                .await?;
            bars.extend(minute_page(&body, &coin, start, end)?);
        }
        Ok(bars)
    }
}

fn candle_windows(start: u64, end: u64) -> anyhow::Result<impl Iterator<Item = (u64, u64)>> {
    const MAX_WINDOW_MS: u64 = 3_000 * 60_000;
    anyhow::ensure!(
        start <= end && start.is_multiple_of(60_000) && end.is_multiple_of(60_000),
        "expected complete UTC minutes"
    );
    Ok((start..end)
        .step_by(usize::try_from(MAX_WINDOW_MS)?)
        .map(move |first| (first, first.saturating_add(MAX_WINDOW_MS).min(end))))
}

fn minute_page(
    body: &[u8],
    coin: &str,
    start_ms: u64,
    end_ms: u64,
) -> anyhow::Result<Vec<CandleStat>> {
    let mut bars = parse::candles(body)?;
    bars.sort_unstable_by_key(|bar| bar.open_ms);
    let mut expected = start_ms;
    for bar in &bars {
        anyhow::ensure!(
            bar.coin == coin
                && bar.interval == "1m"
                && bar.open_ms == expected
                && bar.close_ms.checked_add(1) == expected.checked_add(60_000)
                && !bar.volume.is_sign_negative(),
            "invalid or missing TxFlow candle for {coin} at {expected}"
        );
        expected = expected
            .checked_add(60_000)
            .context("TxFlow candle time overflow")?;
    }
    anyhow::ensure!(
        expected == end_ms,
        "incomplete TxFlow candle coverage for {coin} from {start_ms} to {end_ms}"
    );
    Ok(bars)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn long_candle_queries_use_adjacent_bounded_windows() -> anyhow::Result<()> {
        assert_eq!(
            candle_windows(60_000, 180_120_000)?.collect::<Vec<_>>(),
            [(60_000, 180_060_000), (180_060_000, 180_120_000)]
        );
        Ok(())
    }

    #[test]
    fn minute_page_requires_one_matching_bar_for_every_minute() -> anyhow::Result<()> {
        let fixture: serde_json::Value =
            serde_json::from_str(include_str!("../test_data/rest-candleSnapshot.jsonl"))?;
        let mut reply: serde_json::Value =
            serde_json::from_str(fixture["raw"].as_str().context("raw")?)?;
        let (start, end) = (1_795_977_720_000, 1_795_978_020_000);
        let bytes = serde_json::to_vec(&reply)?;
        assert_eq!(minute_page(&bytes, "1", start, end)?.len(), 5);
        assert!(minute_page(&bytes, "2", start, end).is_err());
        for (key, value) in [
            ("i", json!("5m")),
            ("T", json!(start)),
            ("t", json!(start + 60_000)),
        ] {
            let mut bad = reply.clone();
            bad["data"][0][key] = value;
            assert!(minute_page(&serde_json::to_vec(&bad)?, "1", start, end).is_err());
        }
        reply["data"].as_array_mut().context("candle array")?.pop();
        assert!(minute_page(&serde_json::to_vec(&reply)?, "1", start, end).is_err());
        Ok(())
    }
}
