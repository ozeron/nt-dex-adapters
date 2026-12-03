//! Anonymous `RISEx` REST: market definitions, book snapshots and trade history.
//! The venue's CDN rejects requests without a user agent, so one is always sent.
//! Trade history pages hold at most 1,000 rows; `trades` follows pages until a short one. Pages
//! list trades newest first, so the rows are reversed into venue order, sorted by numeric
//! `(block, log)` with fills of one log kept in venue order, and deduplicated by venue ID; two
//! venue IDs sharing one trade ID fail the request.
//! `/v1/orderbook` returns 50 levels per side unless `limit` is given; a request without a depth
//! asks for 10,000 and fails if the venue's per-side totals show the book was still cut.
//! Candles are requested 1,000 intervals at a time, each page starting on an interval open so
//! no candle falls between two pages, and only closed intervals are returned.
//! Without a start, bars and settled funding return the latest `limit` rows (default 256).
//! The venue truncates time filters to whole seconds and treats the end as exclusive, so every
//! request asks for one more second and the rows are filtered to the exact range locally. A
//! candle range shorter than one interval is rejected, so a single candle asks for a whole one.

use std::collections::{HashMap, HashSet};

use anyhow::Context;
use nautilus_core::{UnixNanos, time::get_atomic_clock_realtime};
use nautilus_model::{
    data::{Bar, BarType, FundingRateUpdate, TradeTick},
    identifiers::TradeId,
    orderbook::OrderBook,
};
use nautilus_network::http::{HttpClient, HttpResponse};
use url::Url;

use crate::{
    parse::{self, Listing, MarketSnapshot, MarketSpec, VenueTrade},
    rest,
};

const PAGE_ROWS: usize = 1000;
const MAX_PAGES: usize = 1000;
const CANDLE_PAGE: u64 = 1000;
const FULL_BOOK: usize = 10_000;
const DEFAULT_ROWS: u64 = 256;
const SECOND: u64 = 1_000_000_000;

#[derive(Clone, Debug)]
pub struct RisexHttpClient {
    base: Url,
    client: HttpClient,
}

impl RisexHttpClient {
    pub fn new(base: &str, timeout_secs: u64) -> anyhow::Result<Self> {
        Ok(Self {
            base: Url::parse(base).context("invalid RISEx HTTP endpoint")?,
            client: HttpClient::builder()
                .headers(HashMap::from([(
                    "user-agent".to_owned(),
                    concat!("nt-dex-risex/", env!("CARGO_PKG_VERSION")).to_owned(),
                )]))
                .timeout_secs(timeout_secs)
                .build()?,
        })
    }

    async fn get(&self, url: Url) -> anyhow::Result<(HttpResponse, UnixNanos)> {
        let response = self
            .client
            .get(url.to_string(), None, None, None, None)
            .await?;
        let received = get_atomic_clock_realtime().get_time_ns();
        anyhow::ensure!(
            response.status.is_success(),
            "RISEx {} returned {}",
            url.path(),
            response.status.as_u16()
        );
        Ok((response, received))
    }

    pub async fn markets(&self) -> anyhow::Result<Vec<Listing>> {
        Ok(self.market_snapshot().await?.listings)
    }

    pub async fn market_snapshot(&self) -> anyhow::Result<MarketSnapshot> {
        let (response, received) = self.get(self.base.join("/v1/markets")?).await?;
        parse::market_snapshot(&response.body, received)
    }

    pub async fn bars(
        &self,
        spec: MarketSpec,
        bar_type: BarType,
        start: Option<UnixNanos>,
        end: Option<UnixNanos>,
        limit: Option<usize>,
    ) -> anyhow::Result<Vec<Bar>> {
        anyhow::ensure!(
            bar_type.instrument_id() == spec.id,
            "RISEx bar type and instrument differ"
        );
        let interval = rest::bar_interval(bar_type)?;
        let now = now();
        let end = end.map_or(now, |end| end.as_u64().min(now));
        let tail = start.is_none();
        let count = limit
            .map(u64::try_from)
            .transpose()?
            .unwrap_or(DEFAULT_ROWS);
        let start = start.map_or_else(
            || end.saturating_sub(interval.width.saturating_mul(count)),
            |start| start.as_u64(),
        );
        anyhow::ensure!(start <= end, "invalid RISEx bar range");
        let mut rows = std::collections::BTreeMap::new();
        for (from, to) in candle_pages(start, end, interval.width) {
            let mut url = self.base.join(&format!(
                "/v1/markets/id/{}/trading-view-data",
                spec.market_id
            ))?;
            url.query_pairs_mut()
                .append_pair("interval", &interval.width.to_string())
                .append_pair("from", &from.to_string())
                .append_pair("to", &to.to_string())
                .append_pair("price_source", interval.source);
            let (response, received) = self.get(url).await?;
            for bar in rest::candles(&response.body, spec, bar_type, received)? {
                let close = bar.ts_event.as_u64();
                if (start..=end).contains(&close) && close <= received.as_u64() {
                    rows.insert(close, bar);
                }
            }
        }
        let take = limit.unwrap_or(usize::MAX);
        let skip = if tail {
            rows.len().saturating_sub(take)
        } else {
            0
        };
        Ok(rows.into_values().skip(skip).take(take).collect())
    }

    pub async fn funding(
        &self,
        spec: MarketSpec,
        start: Option<UnixNanos>,
        end: Option<UnixNanos>,
        limit: Option<usize>,
    ) -> anyhow::Result<Vec<FundingRateUpdate>> {
        let now = now();
        let end = end.map_or(now, |end| end.as_u64().min(now));
        let tail = start.is_none();
        let count = limit
            .map(u64::try_from)
            .transpose()?
            .unwrap_or(DEFAULT_ROWS);
        let start = start.map_or_else(
            || end.saturating_sub(rest::HOUR.saturating_mul(count)),
            |start| start.as_u64(),
        );
        anyhow::ensure!(start <= end, "invalid RISEx funding range");
        let mut rows = std::collections::BTreeMap::new();
        for page in 1..=MAX_PAGES {
            let mut url = self.base.join(&format!(
                "/v1/markets/id/{}/funding-rate-history",
                spec.market_id
            ))?;
            url.query_pairs_mut()
                .append_pair("start_time", &start.to_string())
                .append_pair("end_time", &end.saturating_add(SECOND).to_string())
                .append_pair("limit", &PAGE_ROWS.to_string())
                .append_pair("page", &page.to_string());
            let (response, received) = self.get(url).await?;
            let batch = rest::settlements(&response.body, spec, received)?;
            for rate in batch.rates {
                if (start..=end).contains(&rate.ts_event.as_u64()) {
                    rows.insert(rate.ts_event, rate);
                }
            }
            if !batch.has_next_page {
                let take = limit.unwrap_or(usize::MAX);
                let skip = if tail {
                    rows.len().saturating_sub(take)
                } else {
                    0
                };
                return Ok(rows.into_values().skip(skip).take(take).collect());
            }
        }
        anyhow::bail!(
            "RISEx funding history for {} exceeds {MAX_PAGES} pages",
            spec.id
        )
    }

    pub async fn book(&self, spec: MarketSpec, depth: Option<usize>) -> anyhow::Result<OrderBook> {
        anyhow::ensure!(depth != Some(0), "RISEx book depth must be positive");
        let mut url = self.base.join("/v1/orderbook")?;
        url.query_pairs_mut()
            .append_pair("market_id", &spec.market_id.to_string())
            .append_pair("limit", &depth.unwrap_or(FULL_BOOK).to_string());
        let (response, received) = self.get(url).await?;
        parse::rest_book(&response.body, spec, depth, received)
    }

    pub async fn trades(
        &self,
        spec: MarketSpec,
        start: UnixNanos,
        end: UnixNanos,
    ) -> anyhow::Result<Vec<TradeTick>> {
        Ok(self
            .venue_trades(spec, start, end)
            .await?
            .into_iter()
            .map(|trade| trade.tick)
            .collect())
    }

    pub async fn venue_trades(
        &self,
        spec: MarketSpec,
        start: UnixNanos,
        end: UnixNanos,
    ) -> anyhow::Result<Vec<VenueTrade>> {
        anyhow::ensure!(start <= end, "invalid RISEx trade window");
        let mut out = Vec::new();
        for page in 1..=MAX_PAGES {
            let mut url = self
                .base
                .join(&format!("/v1/markets/id/{}/trade-history", spec.market_id))?;
            url.query_pairs_mut()
                .append_pair("start_time", &start.as_u64().to_string())
                .append_pair("end_time", &end.as_u64().saturating_add(SECOND).to_string())
                .append_pair("limit", &PAGE_ROWS.to_string())
                .append_pair("page", &page.to_string());
            let (response, received) = self.get(url).await?;
            let rows = parse::rest_trades(&response.body, spec, received)?;
            let full = rows.len() >= PAGE_ROWS;
            out.extend(
                rows.into_iter()
                    .filter(|t| (start..=end).contains(&t.tick.ts_event)),
            );
            if !full {
                return chronological(out);
            }
        }
        anyhow::bail!(
            "RISEx trade history for {} exceeds {MAX_PAGES} pages",
            spec.id
        )
    }
}

fn now() -> u64 {
    get_atomic_clock_realtime().get_time_ns().as_u64()
}

fn chronological(mut rows: Vec<VenueTrade>) -> anyhow::Result<Vec<VenueTrade>> {
    rows.reverse();
    rows.sort_by_key(|trade| (trade.block, trade.log));
    let mut venue_ids = HashSet::new();
    let mut ids: HashMap<TradeId, String> = HashMap::new();
    let mut out = Vec::with_capacity(rows.len());
    for trade in rows {
        if !venue_ids.insert(trade.venue_id.clone()) {
            continue;
        }
        if let Some(other) = ids.insert(trade.tick.trade_id, trade.venue_id.clone()) {
            anyhow::bail!(
                "RISEx trade ID {} collides for venue IDs {other} and {}",
                trade.tick.trade_id,
                trade.venue_id
            );
        }
        out.push(trade);
    }
    Ok(out)
}

fn candle_pages(start: u64, end: u64, width: u64) -> Vec<(u64, u64)> {
    let mut pages = Vec::new();
    let mut open = start
        .div_ceil(width)
        .saturating_mul(width)
        .saturating_sub(width);
    let last_open = end.saturating_sub(width);
    while open <= last_open {
        let page_end = open
            .saturating_add(width.saturating_mul(CANDLE_PAGE.saturating_sub(1)))
            .min(last_open);
        pages.push((
            open,
            page_end
                .saturating_add(SECOND)
                .max(open.saturating_add(width)),
        ));
        open = page_end.saturating_add(width);
    }
    pages
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn history_sorts_by_block_and_log_number() -> anyhow::Result<()> {
        #[derive(serde::Deserialize)]
        struct Capture {
            ts_recv_ns: u64,
            raw: String,
        }
        let markets = include_str!("../test_data/markets.jsonl");
        let market: Capture = serde_json::from_str(markets.lines().next().unwrap_or_default())?;
        let spec = parse::markets(market.raw.as_bytes(), market.ts_recv_ns.into())?
            .into_iter()
            .find(|listing| listing.spec.market_id == 2)
            .map(|listing| listing.spec)
            .ok_or_else(|| anyhow::anyhow!("missing ETH"))?;
        let row: Capture = serde_json::from_str(include_str!("../test_data/rest-trades.jsonl"))?;
        let page = parse::rest_trades(row.raw.as_bytes(), spec, row.ts_recv_ns.into())?;
        let mut doubled = page.clone();
        doubled.extend(page.iter().cloned());
        let history = chronological(doubled)?;
        assert_eq!(history.len(), page.len());
        let keys: Vec<_> = history.iter().map(|t| (t.block, t.log)).collect();
        assert!(keys.is_sorted());
        assert_eq!(keys.last(), Some(&(28_371_552, 1102)));
        let mut clash = page
            .first()
            .cloned()
            .ok_or_else(|| anyhow::anyhow!("empty page"))?;
        clash.venue_id.push('x');
        let mut colliding = page;
        colliding.push(clash);
        assert!(chronological(colliding).is_err());
        Ok(())
    }

    #[test]
    fn candle_pages_cover_every_interval_once() {
        let minute = 60 * SECOND;
        let base = 1_795_827_600 * SECOND;
        for (start, intervals) in [(base + 30 * SECOND, 1500), (base, 2500), (base + 1, 1)] {
            let end = base + intervals * minute;
            let pages = candle_pages(start, end, minute);
            let mut covered = Vec::new();
            for (from, to) in &pages {
                assert_eq!(from % minute, 0);
                covered.extend((*from..*to).step_by(usize::try_from(minute).unwrap()));
            }
            let first = start.div_ceil(minute) * minute - minute;
            let wanted: Vec<_> = (first..=end - minute)
                .step_by(usize::try_from(minute).unwrap())
                .collect();
            assert_eq!(covered, wanted, "start {start}, {intervals} intervals");
        }
    }
}
