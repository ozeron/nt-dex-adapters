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
        let (body, _) = self
            .post(&json!({"type": "candleSnapshot", "req": {
                "coin": spec.index.to_string(), "interval": "1m",
                "startTime": start_ms, "endTime": end_ms}}))
            .await?;
        parse::candles(&body)
    }
}
