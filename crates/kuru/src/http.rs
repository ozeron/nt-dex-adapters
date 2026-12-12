//! Anonymous Kuru REST reads: the market catalog and finalized trade history from the Data Source
//! API, one-minute quote-volume candles, and the current book from the Exchange Gateway. Every request sends a User-Agent (bare
//! clients are refused with 403). Each host has its own quota shared by every clone of the
//! client, and a 429 is retried after its `Retry-After` (or an exponential backoff when longer),
//! up to three times.
//!
//! Trade history walks pages newest first with the opaque cursor until it reaches `start`, the
//! requested count, or the last page; it is returned oldest first. A cursor repeated before the
//! walk ends fails the request instead of returning partial history. The live feed never reads
//! REST data; these reads serve the market catalog and explicit Nautilus requests.
//! Gateway books hold at most 200 levels per side and come with their `(feedEpoch, marketSeq)`.
//! Candles are read in windows containing at most 5000 one-minute bucket opens. Prices stay on
//! the native tick; volume is quote units scaled by 1e18, and zero-volume carry-forward buckets
//! are flagged synthetic. Missing buckets remain missing for reconciliation to reject.

use std::{collections::HashMap, num::NonZeroU32, time::Duration};

use anyhow::Context;
use nautilus_core::{UnixNanos, time::get_atomic_clock_realtime};
use nautilus_model::types::Price;
use nautilus_model::{data::TradeTick, enums::BookType, orderbook::OrderBook};
use nautilus_network::{http::HttpClient, ratelimiter::quota::Quota};
use rust_decimal::Decimal;
use serde::Deserialize;
use url::Url;

use crate::{
    common::MarketSpec,
    parse::{self, Listing, Snapshot},
};

const DATA_KEY: &str = "kuru-data";
const GATEWAY_KEY: &str = "kuru-gateway";
const PER_SECOND: NonZeroU32 = NonZeroU32::new(10).expect("non-zero");
const RATE_LIMIT_RETRIES: u32 = 3;
const PAGE: usize = 1000;
const DEFAULT_TRADES: usize = 1000;
const MAX_DEPTH: usize = 200;
const SECOND: u64 = 1_000_000_000;

const CANDLE_LIMIT: u64 = 5000;
const MINUTE: u64 = 60;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Candle {
    pub open_time: u64,
    pub open: Price,
    pub high: Price,
    pub low: Price,
    pub close: Price,
    pub quote_volume: Decimal,
    pub synthetic: bool,
}

#[derive(Debug, Deserialize)]
struct CandleColumns {
    t: Vec<u64>,
    o: Vec<String>,
    h: Vec<String>,
    l: Vec<String>,
    c: Vec<String>,
    v: Vec<String>,
}

#[derive(Debug, Deserialize)]
struct CandleResponse {
    data: CandleColumns,
}

pub fn parse_candles(body: &[u8], spec: &MarketSpec) -> anyhow::Result<Vec<Candle>> {
    let columns = serde_json::from_slice::<CandleResponse>(body)
        .context("invalid Kuru candles response")?
        .data;
    let len = columns.t.len();
    anyhow::ensure!(
        [
            columns.o.len(),
            columns.h.len(),
            columns.l.len(),
            columns.c.len(),
            columns.v.len()
        ]
        .into_iter()
        .all(|n| n == len),
        "unequal Kuru candle column lengths"
    );
    let mut out = Vec::with_capacity(len);
    for (((((time, open), high), low), close), volume) in columns
        .t
        .into_iter()
        .zip(columns.o)
        .zip(columns.h)
        .zip(columns.l)
        .zip(columns.c)
        .zip(columns.v)
    {
        anyhow::ensure!(time.is_multiple_of(MINUTE), "unaligned Kuru candle {time}");
        anyhow::ensure!(
            out.last().is_none_or(|c: &Candle| c.open_time < time),
            "Kuru candles not strictly oldest first"
        );
        let (open, high, low, close) = (
            spec.price(open.parse()?)?,
            spec.price(high.parse()?)?,
            spec.price(low.parse()?)?,
            spec.price(close.parse()?)?,
        );
        anyhow::ensure!(
            low <= open && low <= close && high >= open && high >= close,
            "invalid Kuru candle OHLC at {time}"
        );
        let raw: i128 = volume.parse().context("invalid Kuru quote volume")?;
        anyhow::ensure!(raw >= 0, "negative Kuru quote volume");
        let quote_volume = Decimal::try_from_i128_with_scale(raw, 18)?;
        let synthetic = quote_volume.is_zero();
        anyhow::ensure!(
            !synthetic || (open == high && open == low && open == close),
            "zero-volume Kuru candle does not carry forward one price"
        );
        out.push(Candle {
            open_time: time,
            open,
            high,
            low,
            close,
            quote_volume,
            synthetic,
        });
    }
    Ok(out)
}

#[derive(Clone, Debug)]
pub struct KuruHttpClient {
    data: Url,
    gateway: Url,
    client: HttpClient,
}

impl KuruHttpClient {
    pub fn new(data: &str, gateway: &str, timeout_secs: u64) -> anyhow::Result<Self> {
        let headers = HashMap::from([(
            "user-agent".to_owned(),
            concat!("nt-dex-kuru/", env!("CARGO_PKG_VERSION")).to_owned(),
        )]);
        let quota = || Quota::per_second(PER_SECOND).context("invalid Kuru quota");
        Ok(Self {
            data: Url::parse(data).context("invalid Kuru data endpoint")?,
            gateway: Url::parse(gateway).context("invalid Kuru gateway endpoint")?,
            client: HttpClient::builder()
                .headers(headers)
                .header_keys(vec!["retry-after".to_owned()])
                .keyed_quotas(vec![
                    (DATA_KEY.to_owned(), quota()?),
                    (GATEWAY_KEY.to_owned(), quota()?),
                ])
                .timeout_secs(timeout_secs)
                .build()?,
        })
    }

    async fn get(&self, url: Url, key: &str) -> anyhow::Result<(Vec<u8>, UnixNanos)> {
        let mut attempt = 0_u32;
        let response = loop {
            let response = self
                .client
                .get(
                    url.to_string(),
                    None,
                    None,
                    None,
                    Some(vec![key.to_owned()]),
                )
                .await?;
            if response.status.as_u16() != 429 || attempt >= RATE_LIMIT_RETRIES {
                break response;
            }
            let wait = retry_after(&response.headers).max(Duration::from_secs(1 << attempt));
            log::warn!(
                "Kuru {} rate limited; retrying in {}s",
                url.path(),
                wait.as_secs()
            );
            tokio::time::sleep(wait).await;
            attempt = attempt.saturating_add(1);
        };
        let received = get_atomic_clock_realtime().get_time_ns();
        anyhow::ensure!(
            response.status.is_success(),
            "Kuru {} returned {}: {}",
            url.path(),
            response.status.as_u16(),
            String::from_utf8_lossy(&response.body)
        );
        Ok((response.body.to_vec(), received))
    }

    pub async fn markets(&self) -> anyhow::Result<Vec<Listing>> {
        let mut listings = Vec::new();
        let mut cursor: Option<String> = None;
        let mut seen = std::collections::HashSet::new();
        loop {
            let mut url = self.data.join("/api/v1/markets")?;
            url.query_pairs_mut()
                .append_pair("status", "active")
                .append_pair("limit", "500");
            if let Some(cursor) = &cursor {
                url.query_pairs_mut().append_pair("cursor", cursor);
            }
            let (body, received) = self.get(url, DATA_KEY).await?;
            let page = parse::markets(&body, received)?;
            for reason in &page.rejected {
                log::warn!("Kuru market skipped: {reason}");
            }
            listings.extend(page.listings);
            match page.next {
                Some(next) if seen.insert(next.clone()) => cursor = Some(next),
                Some(next) => anyhow::bail!("Kuru market cursor {next} repeated"),
                None => break,
            }
        }
        anyhow::ensure!(!listings.is_empty(), "Kuru returned no active markets");
        let mut symbols = std::collections::HashSet::new();
        for listing in &listings {
            anyhow::ensure!(
                symbols.insert(listing.spec.id),
                "Kuru symbol {} maps to more than one market",
                listing.spec.id
            );
        }
        Ok(listings)
    }

    pub(crate) async fn trades_page(
        &self,
        spec: &MarketSpec,
        from: Option<u64>,
        to: Option<u64>,
        limit: usize,
        cursor: Option<&str>,
    ) -> anyhow::Result<parse::TradesPage> {
        let mut url = self
            .data
            .join(&format!("/api/v1/markets/{}/trades", spec.address))?;
        url.query_pairs_mut()
            .append_pair("limit", &limit.clamp(1, PAGE).to_string());
        if let Some(from) = from {
            url.query_pairs_mut().append_pair("from", &from.to_string());
        }
        if let Some(to) = to {
            url.query_pairs_mut().append_pair("to", &to.to_string());
        }
        if let Some(cursor) = cursor {
            url.query_pairs_mut().append_pair("cursor", cursor);
        }
        let (body, received) = self.get(url, DATA_KEY).await?;
        parse::rest_trades(&body, spec, received)
    }

    pub async fn trades(
        &self,
        spec: &MarketSpec,
        start: Option<UnixNanos>,
        end: Option<UnixNanos>,
        limit: Option<usize>,
    ) -> anyhow::Result<Vec<TradeTick>> {
        let wanted = limit.unwrap_or(if start.is_some() {
            usize::MAX
        } else {
            DEFAULT_TRADES
        });
        let from = start.map(|at| at.as_u64() / SECOND);
        let to = end.map(|at| at.as_u64().div_ceil(SECOND));
        if let (Some(from), Some(to)) = (from, to) {
            anyhow::ensure!(from < to, "Kuru trade window must end after it starts");
        }
        let mut out = Vec::new();
        let mut next: Option<String> = None;
        let mut seen = std::collections::HashSet::new();
        loop {
            let page = self
                .trades_page(
                    spec,
                    from,
                    to,
                    wanted.saturating_sub(out.len()),
                    next.as_deref(),
                )
                .await?;
            let rows = page.trades.len();
            for (_, tick) in page.trades {
                let inside = start.is_none_or(|start| tick.ts_event >= start)
                    && end.is_none_or(|end| tick.ts_event <= end);
                if inside {
                    out.push(tick);
                }
            }
            if out.len() >= wanted || rows == 0 {
                break;
            }
            match page.next {
                Some(cursor) if seen.insert(cursor.clone()) => next = Some(cursor),
                Some(cursor) => anyhow::bail!("Kuru trade cursor {cursor} repeated"),
                None => break,
            }
        }
        out.truncate(wanted);
        out.sort_by_key(|tick| tick.ts_init);
        Ok(out)
    }

    pub async fn candles(
        &self,
        spec: &MarketSpec,
        from_secs: u64,
        to_secs: u64,
    ) -> anyhow::Result<Vec<Candle>> {
        anyhow::ensure!(
            from_secs <= to_secs,
            "Kuru candle window ends before it starts"
        );
        let mut from = from_secs;
        let mut out = Vec::new();
        loop {
            let to = from
                .saturating_add(CANDLE_LIMIT.saturating_mul(MINUTE).saturating_sub(1))
                .min(to_secs);
            let mut url = self
                .data
                .join(&format!("/api/v1/markets/{}/candles", spec.address))?;
            url.query_pairs_mut()
                .append_pair("interval", "1m")
                .append_pair("from", &from.to_string())
                .append_pair("to", &to.to_string())
                .append_pair("limit", &CANDLE_LIMIT.to_string());
            let (body, _) = self.get(url, DATA_KEY).await?;
            let candles = parse_candles(&body, spec)?;
            anyhow::ensure!(
                candles.iter().all(|c| (from..=to).contains(&c.open_time)),
                "Kuru candles outside requested window"
            );
            out.extend(candles);
            if to == to_secs {
                break;
            }
            from = to.checked_add(1).context("Kuru candle time overflow")?;
        }
        Ok(out)
    }

    pub(crate) async fn depth(
        &self,
        spec: &MarketSpec,
    ) -> anyhow::Result<(u64, Snapshot, UnixNanos)> {
        let mut url = self.gateway.join("/api/depth")?;
        url.query_pairs_mut()
            .append_pair("symbol", spec.id.symbol.as_str())
            .append_pair("levels", &MAX_DEPTH.to_string());
        let (body, received) = self.get(url, GATEWAY_KEY).await?;
        let (epoch, snapshot) = parse::rest_depth(&body)?;
        Ok((epoch, snapshot, received))
    }

    pub async fn book(&self, spec: &MarketSpec, depth: Option<usize>) -> anyhow::Result<OrderBook> {
        Ok(self.sequenced_book(spec, depth).await?.2)
    }

    pub async fn sequenced_book(
        &self,
        spec: &MarketSpec,
        depth: Option<usize>,
    ) -> anyhow::Result<(u64, u64, OrderBook)> {
        anyhow::ensure!(depth != Some(0), "Kuru book depth must be positive");
        let (epoch, mut snapshot, received) = self.depth(spec).await?;
        if let Some(depth) = depth {
            snapshot.bids.truncate(depth);
            snapshot.asks.truncate(depth);
        }
        let mut book = OrderBook::new(spec.id, BookType::L2_MBP);
        book.apply_deltas(&snapshot.deltas(spec, snapshot.seq, received)?)?;
        Ok((epoch, snapshot.seq, book))
    }
}

fn retry_after(headers: &HashMap<String, String>) -> Duration {
    headers
        .iter()
        .find(|(name, _)| name.eq_ignore_ascii_case("retry-after"))
        .and_then(|(_, value)| value.trim().parse::<u64>().ok())
        .map_or(Duration::ZERO, Duration::from_secs)
}

#[cfg(test)]
mod tests {
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
    };

    use super::*;
    use crate::fixtures;

    async fn serve(
        replies: Vec<(&'static str, &'static str, String)>,
    ) -> anyhow::Result<(String, tokio::task::JoinHandle<anyhow::Result<Vec<String>>>)> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("http://{}", listener.local_addr()?);
        let server = tokio::spawn(async move {
            let mut requests = Vec::new();
            for (status, extra, body) in replies {
                let (mut socket, _) = listener.accept().await?;
                let mut request = Vec::new();
                while !request.ends_with(b"\r\n\r\n") {
                    anyhow::ensure!(socket.read_buf(&mut request).await? > 0, "short request");
                }
                requests.push(String::from_utf8_lossy(&request).into_owned());
                let reply = format!(
                    "HTTP/1.1 {status}\r\n{extra}Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                socket.write_all(reply.as_bytes()).await?;
            }
            Ok(requests)
        });
        Ok((url, server))
    }

    #[tokio::test]
    async fn rate_limited_reads_wait_and_send_a_user_agent() -> anyhow::Result<()> {
        let (_, markets) = fixtures::text("markets.jsonl")?;
        let (url, server) = serve(vec![
            (
                "429 Too Many Requests",
                "Retry-After: 1\r\n",
                "{}".to_owned(),
            ),
            ("200 OK", "", markets),
        ])
        .await?;
        let http = KuruHttpClient::new(&url, &url, 5)?;
        let started = std::time::Instant::now();
        assert_eq!(http.markets().await?.len(), 10);
        assert!(started.elapsed() >= Duration::from_secs(1));
        let requests = server.await??;
        assert!(
            requests[1]
                .to_ascii_lowercase()
                .contains("user-agent: nt-dex-kuru/")
        );
        assert!(requests[1].contains("status=active"));
        Ok(())
    }

    #[tokio::test]
    async fn trade_history_pages_until_start_and_returns_oldest_first() -> anyhow::Result<()> {
        let spec = fixtures::spec("WETHUSDC")?;
        let row = |id: u64, time: u64| {
            format!(
                r#"{{"tradeId":"{id}","recordIdx":0,"marketAddress":"{}","isBuy":true,"price":"14400000","filledSize":"100","blockTimestamp":{time}}}"#,
                spec.address
            )
        };
        let first = format!(
            r#"{{"feedEpoch":15,"marketSeq":"900","data":[{},{}],"pagination":{{"nextCursor":"p2"}}}}"#,
            row(12, 1_000_020),
            row(11, 1_000_010)
        );
        let second = format!(
            r#"{{"feedEpoch":15,"marketSeq":"901","data":[{}],"pagination":{{"nextCursor":null}}}}"#,
            row(10, 1_000_000)
        );
        let (url, server) = serve(vec![("200 OK", "", first), ("200 OK", "", second)]).await?;
        let http = KuruHttpClient::new(&url, &url, 5)?;
        let history = http
            .trades(&spec, Some(UnixNanos::from(1_000_000 * SECOND)), None, None)
            .await?;
        assert_eq!(
            history
                .iter()
                .map(|tick| tick.trade_id.to_string())
                .collect::<Vec<_>>(),
            ["10-0", "11-0", "12-0"]
        );
        let requests = server.await??;
        assert!(requests[0].contains("from=1000000"));
        assert!(requests[1].contains("cursor=p2"));
        Ok(())
    }

    #[tokio::test]
    async fn repeated_cursor_fails_instead_of_returning_partial_history() -> anyhow::Result<()> {
        let spec = fixtures::spec("WETHUSDC")?;
        let page = format!(
            r#"{{"feedEpoch":15,"marketSeq":"900","data":[{{"tradeId":"1","recordIdx":0,"marketAddress":"{}","isBuy":false,"price":"14400000","filledSize":"100","blockTimestamp":5}}],"pagination":{{"nextCursor":"same"}}}}"#,
            spec.address
        );
        let (url, server) = serve(vec![("200 OK", "", page.clone()), ("200 OK", "", page)]).await?;
        let http = KuruHttpClient::new(&url, &url, 5)?;
        assert!(
            http.trades(&spec, Some(UnixNanos::from(1)), None, None)
                .await
                .is_err()
        );
        server.await??;
        Ok(())
    }

    fn candle_body() -> String {
        r#"{"data":{"t":[120,180],"o":["14400000","14400000"],"h":["14400100","14400000"],"l":["14399900","14400000"],"c":["14400000","14400000"],"v":["1234567890123456789","0"]}}"#.to_owned()
    }

    #[test]
    fn candles_preserve_native_prices_quote_volume_and_synthetic_minutes() -> anyhow::Result<()> {
        let spec = fixtures::spec("WETHUSDC")?;
        let candles = parse_candles(candle_body().as_bytes(), &spec)?;
        assert_eq!(candles.len(), 2);
        assert_eq!(candles[0].open, Price::from("1440.00"));
        assert_eq!(
            candles[0].quote_volume,
            "1.234567890123456789".parse::<Decimal>()?
        );
        assert!(!candles[0].synthetic);
        assert!(candles[1].synthetic);
        Ok(())
    }

    #[test]
    fn malformed_candles_fail_instead_of_truncating_or_rounding() -> anyhow::Result<()> {
        let spec = fixtures::spec("WETHUSDC")?;
        for (old, new) in [
            ("120,180", "120"),
            ("120,180", "120,120"),
            ("120,180", "121,180"),
            ("14400100", "14400101"),
            ("14399900", "14400200"),
            ("1234567890123456789", "-1"),
            ("1234567890123456789", "0"),
        ] {
            assert!(
                parse_candles(candle_body().replace(old, new).as_bytes(), &spec).is_err(),
                "accepted replacement {old} -> {new}"
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn candles_window_at_the_venue_limit_and_check_response_bounds() -> anyhow::Result<()> {
        let spec = fixtures::spec("WETHUSDC")?;
        let empty = r#"{"data":{"t":[],"o":[],"h":[],"l":[],"c":[],"v":[]}}"#.to_owned();
        let (url, server) =
            serve(vec![("200 OK", "", empty), ("200 OK", "", candle_body())]).await?;
        let http = KuruHttpClient::new(&url, &url, 5)?;
        assert!(http.candles(&spec, 0, 300_060).await.is_err());
        let requests = server.await??;
        assert!(requests[0].contains("interval=1m&from=0&to=299999&limit=5000"));
        assert!(requests[1].contains("from=300000&to=300060&limit=5000"));
        Ok(())
    }

    #[tokio::test]
    async fn candles_join_adjacent_windows_without_losing_boundary_minutes() -> anyhow::Result<()> {
        let spec = fixtures::spec("WETHUSDC")?;
        let first = candle_body();
        let second = first.replace("120,180", "300000,300060");
        let (url, server) = serve(vec![("200 OK", "", first), ("200 OK", "", second)]).await?;
        let http = KuruHttpClient::new(&url, &url, 5)?;
        let candles = http.candles(&spec, 0, 300_060).await?;
        assert_eq!(
            candles.iter().map(|c| c.open_time).collect::<Vec<_>>(),
            [120, 180, 300_000, 300_060]
        );
        server.await??;
        Ok(())
    }

    #[tokio::test]
    async fn candles_include_both_bounds_and_send_a_user_agent() -> anyhow::Result<()> {
        let spec = fixtures::spec("WETHUSDC")?;
        let (url, server) = serve(vec![("200 OK", "", candle_body())]).await?;
        let http = KuruHttpClient::new(&url, &url, 5)?;
        assert_eq!(http.candles(&spec, 120, 180).await?.len(), 2);
        let requests = server.await??;
        assert!(requests[0].contains("from=120&to=180&limit=5000"));
        assert!(
            requests[0]
                .to_ascii_lowercase()
                .contains("user-agent: nt-dex-kuru/")
        );
        assert!(http.candles(&spec, 181, 180).await.is_err());
        Ok(())
    }

    #[test]
    fn retry_after_reads_whole_seconds() {
        let headers = HashMap::from([("Retry-After".to_owned(), " 3 ".to_owned())]);
        assert_eq!(retry_after(&headers), Duration::from_secs(3));
        assert_eq!(retry_after(&HashMap::new()), Duration::ZERO);
    }
}
