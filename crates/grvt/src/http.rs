//! Anonymous GRVT `full/v1` REST client: instruments, book snapshots and paged history.
//! History pages walk backwards from `end` with the venue cursor until `start` or `limit`.

use std::collections::{BTreeMap, HashMap};

use anyhow::Context;
use nautilus_core::{UnixNanos, time::get_atomic_clock_realtime};
use nautilus_model::{
    data::{BarType, FundingRateUpdate, TradeTick},
    orderbook::OrderBook,
};
use nautilus_network::http::{HttpClient, HttpResponse};
use serde_json::{Value, json};
use url::Url;

use crate::{
    parse::{self, Listing, TickSpec},
    rest::{self, Candle},
};

const PAGE: usize = 1000;
const DEFAULT_ROWS: usize = 500;

#[derive(Clone, Debug)]
pub struct GrvtHttpClient {
    base: Url,
    client: HttpClient,
}

impl GrvtHttpClient {
    pub fn new(base: &str, timeout_secs: u64) -> anyhow::Result<Self> {
        Ok(Self {
            base: Url::parse(base).context("invalid GRVT HTTP endpoint")?,
            client: HttpClient::builder().timeout_secs(timeout_secs).build()?,
        })
    }

    async fn post(&self, path: &str, body: &Value) -> anyhow::Result<(HttpResponse, UnixNanos)> {
        let url = self.base.join(&format!("/full/v1/{path}"))?;
        let headers = HashMap::from([("Content-Type".to_owned(), "application/json".to_owned())]);
        let response = self
            .client
            .post(
                url.to_string(),
                None,
                Some(headers),
                Some(serde_json::to_vec(body)?),
                None,
                None,
            )
            .await?;
        let received = get_atomic_clock_realtime().get_time_ns();
        anyhow::ensure!(
            response.status.is_success(),
            "GRVT {path} returned {}: {}",
            response.status.as_u16(),
            String::from_utf8_lossy(&response.body)
        );
        Ok((response, received))
    }

    pub async fn instruments(&self) -> anyhow::Result<Vec<Listing>> {
        let (response, received) = self
            .post(
                "all_instruments",
                &json!({"kind": ["PERPETUAL"], "is_active": true}),
            )
            .await?;
        parse::instruments(&response.body, received)
    }

    pub async fn book(&self, spec: TickSpec, depth: Option<usize>) -> anyhow::Result<OrderBook> {
        let wire_depth = match depth {
            None => 500,
            Some(0) => anyhow::bail!("GRVT REST depth must be positive"),
            Some(n) => [10, 50, 100, 500]
                .into_iter()
                .find(|&allowed| allowed >= n)
                .context("GRVT REST depth is capped at 500")?,
        };
        let (response, _) = self
            .post(
                "book",
                &json!({"instrument": spec.id.symbol.as_str(), "depth": wire_depth}),
            )
            .await?;
        rest::book(&response.body, spec, depth)
    }

    async fn history<K: Ord, T>(
        &self,
        path: &str,
        body: Value,
        start: Option<UnixNanos>,
        end: Option<UnixNanos>,
        limit: Option<usize>,
        parse: impl Fn(&[u8], UnixNanos) -> anyhow::Result<(Vec<(K, UnixNanos, T)>, Option<String>)>,
    ) -> anyhow::Result<Vec<T>> {
        let wanted = limit.unwrap_or(if start.is_some() {
            usize::MAX
        } else {
            DEFAULT_ROWS
        });
        let Value::Object(mut body) = body else {
            anyhow::bail!("GRVT request body must be an object");
        };
        if let Some(start) = start {
            body.insert("start_time".into(), json!(start.as_u64().to_string()));
        }
        if let Some(end) = end {
            body.insert("end_time".into(), json!(end.as_u64().to_string()));
        }
        let mut rows = BTreeMap::new();
        loop {
            body.insert(
                "limit".into(),
                json!(wanted.saturating_sub(rows.len()).clamp(1, PAGE)),
            );
            let (response, received) = self.post(path, &Value::Object(body.clone())).await?;
            let (page, next) = parse(&response.body, received)?;
            let before = rows.len();
            for (key, time, row) in page {
                if start.is_none_or(|s| time >= s) && end.is_none_or(|e| time <= e) {
                    rows.insert(key, row);
                }
            }
            match next {
                Some(cursor) if rows.len() < wanted && rows.len() > before => {
                    body.insert("cursor".into(), json!(cursor));
                }
                _ => break,
            }
        }
        let skip = rows.len().saturating_sub(wanted);
        Ok(rows.into_values().skip(skip).collect())
    }

    pub async fn trades(
        &self,
        spec: TickSpec,
        start: Option<UnixNanos>,
        end: Option<UnixNanos>,
        limit: Option<usize>,
    ) -> anyhow::Result<Vec<TradeTick>> {
        let rows = self
            .history(
                "trade_history",
                json!({"instrument": spec.id.symbol.as_str()}),
                start,
                end,
                limit,
                |body, received| {
                    let (ticks, next) = rest::trades(body, spec, received)?;
                    let rows = ticks
                        .into_iter()
                        .map(|tick| {
                            Ok((
                                parse::trade_key(tick.trade_id.as_str())?,
                                tick.ts_event,
                                tick,
                            ))
                        })
                        .collect::<anyhow::Result<_>>()?;
                    Ok((rows, next))
                },
            )
            .await?;
        Ok(rows)
    }

    pub async fn candles(
        &self,
        spec: TickSpec,
        bar_type: BarType,
        start: Option<UnixNanos>,
        end: Option<UnixNanos>,
        limit: Option<usize>,
    ) -> anyhow::Result<Vec<Candle>> {
        anyhow::ensure!(
            bar_type.instrument_id() == spec.id,
            "GRVT bar type and instrument differ"
        );
        let (interval, _) = rest::bar_interval(bar_type)?;
        self.history(
            "kline",
            json!({"instrument": spec.id.symbol.as_str(), "interval": interval, "type": "TRADE"}),
            start,
            end,
            limit,
            |body, received| {
                let (rows, next) = rest::candles(body, spec, bar_type, received)?;
                Ok((
                    rows.into_iter()
                        .map(|row| (row.open_time, row.open_time, row))
                        .collect(),
                    next,
                ))
            },
        )
        .await
    }

    pub async fn funding(
        &self,
        spec: TickSpec,
        start: Option<UnixNanos>,
        end: Option<UnixNanos>,
        limit: Option<usize>,
    ) -> anyhow::Result<Vec<FundingRateUpdate>> {
        self.history(
            "funding",
            json!({"instrument": spec.id.symbol.as_str()}),
            start,
            end,
            limit,
            |body, received| {
                let (rows, next) = rest::funding(body, spec, received)?;
                Ok((
                    rows.into_iter()
                        .map(|row| (row.ts_event, row.ts_event, row))
                        .collect(),
                    next,
                ))
            },
        )
        .await
    }
}
