//! Anonymous GRVT `full/v1` REST client: instruments, book snapshots and paged history.
//! History pages walk backwards from `end` with the venue cursor until `start` or `limit`. A page
//! whose rows were all filtered out (for example the open candle) still follows its cursor; an
//! empty page or a row older than `start` ends the walk. A cursor repeated before the request is
//! satisfied fails it rather than returning partial history. Bars requested by close time query
//! the venue by open time one interval earlier.

use std::collections::{BTreeMap, HashMap, HashSet};

use anyhow::Context;
use futures_util::{StreamExt, TryStreamExt};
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
    rest::{self, BarWindow, Candle, Page},
};

const PAGE: usize = 1000;
const DEFAULT_ROWS: usize = 500;
const CONCURRENT_REQUESTS: usize = 4;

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
        query: (Option<UnixNanos>, Option<UnixNanos>),
        keep: (Option<UnixNanos>, Option<UnixNanos>),
        limit: Option<usize>,
        parse: impl Fn(&[u8]) -> anyhow::Result<Page<K, T>>,
    ) -> anyhow::Result<Vec<T>> {
        let (start, end) = keep;
        let wanted = limit.unwrap_or(if start.is_some() {
            usize::MAX
        } else {
            DEFAULT_ROWS
        });
        let Value::Object(mut body) = body else {
            anyhow::bail!("GRVT request body must be an object");
        };
        if let Some(from) = query.0 {
            body.insert("start_time".into(), json!(from.as_u64().to_string()));
        }
        if let Some(to) = query.1 {
            body.insert("end_time".into(), json!(to.as_u64().to_string()));
        }
        let mut rows = BTreeMap::new();
        let mut cursors = HashSet::new();
        loop {
            body.insert(
                "limit".into(),
                json!(wanted.saturating_sub(rows.len()).clamp(1, PAGE)),
            );
            let (response, _) = self.post(path, &Value::Object(body.clone())).await?;
            let page = parse(&response.body)?;
            let mut older = false;
            for (key, time, row) in page.rows {
                older |= start.is_some_and(|s| time < s);
                if start.is_none_or(|s| time >= s) && end.is_none_or(|e| time <= e) {
                    rows.insert(key, row);
                }
            }
            match page.next {
                Some(cursor) if rows.len() < wanted && page.raw > 0 && !older => {
                    anyhow::ensure!(
                        cursors.insert(cursor.clone()),
                        "GRVT {path} repeated cursor {cursor} before the history was complete"
                    );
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
        self.history(
            "trade_history",
            json!({"instrument": spec.id.symbol.as_str()}),
            (start, end),
            (start, end),
            limit,
            |body| rest::trades(body, spec),
        )
        .await
    }

    pub async fn trades_for(
        &self,
        specs: &[TickSpec],
        start: Option<UnixNanos>,
        end: Option<UnixNanos>,
        limit: Option<usize>,
    ) -> anyhow::Result<Vec<TradeTick>> {
        let requests: Vec<_> = specs
            .iter()
            .map(|&spec| self.trades(spec, start, end, limit))
            .collect();
        let pages: Vec<Vec<TradeTick>> = futures_util::stream::iter(requests)
            .buffered(CONCURRENT_REQUESTS)
            .try_collect()
            .await?;
        let mut data: Vec<TradeTick> = pages.into_iter().flatten().collect();
        data.sort_by_key(|tick| (tick.ts_init, tick.instrument_id));
        Ok(data)
    }

    pub async fn candles(
        &self,
        spec: TickSpec,
        bar_type: BarType,
        window: (Option<UnixNanos>, Option<UnixNanos>),
        limit: Option<usize>,
        by: BarWindow,
    ) -> anyhow::Result<Vec<Candle>> {
        anyhow::ensure!(
            bar_type.instrument_id() == spec.id,
            "GRVT bar type and instrument differ"
        );
        let (interval, span) = rest::bar_interval(bar_type)?;
        let opens = |time: Option<UnixNanos>| match by {
            BarWindow::Open => time,
            BarWindow::Close => time.map(|t| UnixNanos::from(t.as_u64().saturating_sub(span))),
        };
        self.history(
            "kline",
            json!({"instrument": spec.id.symbol.as_str(), "interval": interval, "type": "TRADE"}),
            (opens(window.0), opens(window.1)),
            window,
            limit,
            |body| rest::candles(body, spec, bar_type, by),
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
            (start, end),
            (start, end),
            limit,
            |body| rest::funding(body, spec),
        )
        .await
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::sync::{Arc, Mutex};

    use nautilus_core::datetime::NANOSECONDS_IN_MINUTE;

    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
    };

    use super::*;
    use crate::fixtures::synthetic as spec;

    pub(crate) type Seen = Arc<Mutex<Vec<(String, Value)>>>;

    pub(crate) async fn mock(
        reply: impl Fn(&str, &Value) -> Value + Send + Sync + 'static,
    ) -> anyhow::Result<(String, Seen)> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let base = format!("http://{}", listener.local_addr()?);
        let seen = Seen::default();
        let log = Arc::clone(&seen);
        tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                let mut buffer = Vec::new();
                let mut chunk = [0_u8; 4096];
                let (path, body) = loop {
                    let Ok(read) = socket.read(&mut chunk).await else {
                        return;
                    };
                    buffer.extend_from_slice(chunk.get(..read).unwrap_or_default());
                    let text = String::from_utf8_lossy(&buffer).to_string();
                    let Some((head, body)) = text.split_once("\r\n\r\n") else {
                        continue;
                    };
                    let length = head
                        .lines()
                        .find_map(|line| {
                            let (name, value) = line.split_once(':')?;
                            name.eq_ignore_ascii_case("content-length")
                                .then(|| value.trim().parse::<usize>().ok())?
                        })
                        .unwrap_or(0);
                    if body.len() >= length {
                        let path = head.split_whitespace().nth(1).unwrap_or("").to_owned();
                        break (path, serde_json::from_str(body).unwrap_or(Value::Null));
                    }
                };
                let response = reply(&path, &body).to_string();
                if let Ok(mut seen) = log.lock() {
                    seen.push((path, body));
                }
                let http = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{response}",
                    response.len()
                );
                let _ = socket.write_all(http.as_bytes()).await;
            }
        });
        Ok((base, seen))
    }

    const T0: u64 = 1_796_032_800_000_000_000;

    fn candle(open: u64, close: u64) -> Value {
        json!({"open_time": open.to_string(), "close_time": close.to_string(), "open": "100.0",
            "high": "101.0", "low": "99.0", "close": "100.5", "volume_b": "0.000552948",
            "trades": 1, "instrument": "BTC_USDT_Perp"})
    }

    #[tokio::test]
    async fn bars_follow_cursors_past_the_open_candle_and_window_on_close() -> anyhow::Result<()> {
        let minute = NANOSECONDS_IN_MINUTE;
        let (base, seen) = mock(move |_, body| {
            if body.get("cursor").is_none() {
                json!({"result": [candle(T0 + 2 * minute, T0 + 2 * minute + 7)], "next": "c1"})
            } else {
                json!({"result": [candle(T0 + minute, T0 + 2 * minute), candle(T0, T0 + minute),
                    candle(T0 - minute, T0)], "next": "c2"})
            }
        })
        .await?;
        let http = GrvtHttpClient::new(&base, 5)?;
        let btc = spec("BTC_USDT_Perp")?;
        let bar_type: BarType = "BTC_USDT_Perp.GRVT-1-MINUTE-LAST-EXTERNAL".parse()?;
        let window = (
            Some(UnixNanos::from(T0 + minute)),
            Some(UnixNanos::from(T0 + 2 * minute)),
        );
        let bars = http
            .candles(btc, bar_type, window, None, BarWindow::Close)
            .await?;
        let closes: Vec<_> = bars.iter().map(|c| c.bar.ts_event.as_u64()).collect();
        assert_eq!(closes, [T0 + minute, T0 + 2 * minute]);
        let first = seen
            .lock()
            .map_err(|_| anyhow::anyhow!("lock"))?
            .first()
            .cloned();
        let (_, body) = first.context("request")?;
        assert_eq!(body.get("start_time"), Some(&json!(T0.to_string())));
        assert_eq!(
            body.get("end_time"),
            Some(&json!((T0 + minute).to_string()))
        );
        let latest = http
            .candles(btc, bar_type, (None, None), Some(1), BarWindow::Close)
            .await?;
        assert_eq!(
            latest.len(),
            1,
            "limit 1 must skip the open candle and follow the cursor"
        );
        Ok(())
    }

    #[tokio::test]
    async fn repeated_cursor_fails_instead_of_returning_partial_history() -> anyhow::Result<()> {
        let (base, _) = mock(|_, body| {
            let n = if body.get("cursor").is_none() { 2 } else { 1 };
            json!({"result": [{"event_time": (T0 + n).to_string(), "instrument": "BTC_USDT_Perp",
                "is_taker_buyer": true, "size": "0.001", "price": "100.0",
                "trade_id": format!("{n}-1")}], "next": "same"})
        })
        .await?;
        let http = GrvtHttpClient::new(&base, 5)?;
        let error = http
            .trades(spec("BTC_USDT_Perp")?, None, None, Some(3))
            .await
            .err()
            .context("a cursor cycle returned partial history")?;
        assert!(error.to_string().contains("repeated cursor"), "{error}");
        Ok(())
    }

    #[tokio::test]
    async fn multi_instrument_trades_merge_in_time_order() -> anyhow::Result<()> {
        let (base, _) = mock(|_, body| {
            let symbol = body.get("instrument").and_then(Value::as_str).unwrap_or("");
            let rows: Vec<Value> = (0..2_u64)
                .map(|n| {
                    let offset = if symbol == "BTC_USDT_Perp" {
                        2 * n
                    } else {
                        2 * n + 1
                    };
                    json!({"event_time": (T0 + offset).to_string(), "instrument": symbol,
                        "is_taker_buyer": n == 0, "size": "0.000552948", "price": "100.0",
                        "trade_id": format!("{}-1", 10 + offset)})
                })
                .collect();
            json!({"result": rows, "next": ""})
        })
        .await?;
        let http = GrvtHttpClient::new(&base, 5)?;
        let specs = [spec("BTC_USDT_Perp")?, spec("ETH_USDT_Perp")?];
        let ticks = http
            .trades_for(
                &specs,
                Some(UnixNanos::from(T0)),
                Some(UnixNanos::from(T0 + 10)),
                None,
            )
            .await?;
        let order: Vec<_> = ticks
            .iter()
            .map(|t| (t.ts_init.as_u64() - T0, t.instrument_id.symbol.to_string()))
            .collect();
        assert_eq!(order.len(), 4);
        assert!(order.windows(2).all(|pair| pair[0].0 < pair[1].0));
        assert_eq!(order.first().map(|o| o.1.as_str()), Some("BTC_USDT_Perp"));
        assert_eq!(order.get(1).map(|o| o.1.as_str()), Some("ETH_USDT_Perp"));
        Ok(())
    }
}
