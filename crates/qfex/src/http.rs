//! Anonymous QFEX REST snapshots and time-bounded historical market data.

use crate::{
    parse::{self, TickSpec},
    rest,
};
use anyhow::Context;
use nautilus_core::{UnixNanos, datetime::unix_nanos_to_iso8601, time::get_atomic_clock_realtime};
use nautilus_model::{
    data::{Bar, BarType, FundingRateUpdate},
    instruments::InstrumentAny,
    orderbook::OrderBook,
};
use nautilus_network::http::{HttpClient, HttpResponse};
use std::collections::BTreeMap;
use url::Url;

const WINDOW_ROWS: u64 = 256;

#[derive(Clone, Debug)]
pub struct QfexHttpClient {
    base: Url,
    client: HttpClient,
}

impl QfexHttpClient {
    pub fn new(base: &str, timeout_secs: u64) -> anyhow::Result<Self> {
        Ok(Self {
            base: Url::parse(base).context("invalid Qfex HTTP endpoint")?,
            client: HttpClient::builder().timeout_secs(timeout_secs).build()?,
        })
    }

    async fn get(&self, mut url: Url) -> anyhow::Result<(HttpResponse, UnixNanos)> {
        url.query_pairs_mut()
            .append_pair("api_version", "2026-10-30");
        let response = self
            .client
            .get(url.to_string(), None, None, None, None)
            .await?;
        let received = get_atomic_clock_realtime().get_time_ns();
        anyhow::ensure!(
            response.status.is_success(),
            "QFEX {} returned {}",
            url.path(),
            response.status.as_u16()
        );
        Ok((response, received))
    }

    pub async fn instruments(&self) -> anyhow::Result<Vec<InstrumentAny>> {
        let (response, received) = self.get(self.base.join("/refdata")?).await?;
        parse::instruments(&response.body, received)
    }

    pub async fn book(&self, spec: TickSpec, depth: Option<usize>) -> anyhow::Result<OrderBook> {
        anyhow::ensure!(depth != Some(0), "QFEX REST depth must be positive");
        let url = self
            .base
            .join(&format!("/md/orderbook/{}", spec.id.symbol))?;
        let (response, _) = self.get(url).await?;
        rest::book(&response.body, spec, depth)
    }

    pub(crate) async fn bars(
        &self,
        spec: TickSpec,
        bar_type: BarType,
        start: Option<UnixNanos>,
        end: Option<UnixNanos>,
        limit: Option<usize>,
    ) -> anyhow::Result<Vec<Bar>> {
        anyhow::ensure!(
            bar_type.instrument_id() == spec.id,
            "QFEX bar type and instrument differ"
        );
        let (name, span) = rest::bar_interval(bar_type)?;
        let mut url = self.base.join(&format!("/candles/{}", spec.id.symbol))?;
        url.query_pairs_mut().append_pair("resolution", name);
        self.history(
            url,
            Window::new(start, end, limit, span, span)?,
            |body, received| {
                Ok(rest::candles(body, spec, bar_type, received)?
                    .into_iter()
                    .map(|r| (r.ts_event, r))
                    .collect())
            },
        )
        .await
    }

    pub(crate) async fn funding(
        &self,
        spec: TickSpec,
        start: Option<UnixNanos>,
        end: Option<UnixNanos>,
        limit: Option<usize>,
    ) -> anyhow::Result<Vec<FundingRateUpdate>> {
        let mut url = self.base.join(&format!("/funding/{}", spec.id.symbol))?;
        url.query_pairs_mut().append_pair("intervalMinutes", "60");
        self.history(
            url,
            Window::new(start, end, limit, rest::HOUR, 0)?,
            |body, received| {
                Ok(rest::rates(body, spec, received)?
                    .into_iter()
                    .map(|r| (r.ts_event, r))
                    .collect())
            },
        )
        .await
    }

    async fn history<T>(
        &self,
        url: Url,
        range: Window,
        parse: impl Fn(&[u8], UnixNanos) -> anyhow::Result<Vec<(UnixNanos, T)>>,
    ) -> anyhow::Result<Vec<T>> {
        let mut rows = BTreeMap::new();
        let minute_floor = |time: u64| time.saturating_sub(time % rest::MINUTE);
        let mut cursor = minute_floor(range.start.saturating_sub(range.offset));
        let until = minute_floor(range.end.saturating_sub(range.offset))
            .checked_add(rest::MINUTE)
            .context("QFEX history upper bound overflow")?;
        while cursor < until {
            let next = cursor
                .saturating_add(range.span.saturating_mul(WINDOW_ROWS))
                .min(until);
            let mut page = url.clone();
            page.query_pairs_mut()
                .append_pair("fromISO", &unix_nanos_to_iso8601(cursor.into()))
                .append_pair("toISO", &unix_nanos_to_iso8601(next.into()));
            let (response, received) = self.get(page).await?;
            for (time, value) in parse(&response.body, received)? {
                if (range.start..=range.end).contains(&time.as_u64()) {
                    anyhow::ensure!(
                        rows.insert(time, value).is_none(),
                        "duplicate QFEX history timestamp {time}"
                    );
                }
            }
            cursor = next;
            if !range.tail && range.limit.is_some_and(|n| rows.len() >= n) {
                break;
            }
        }
        let discard = if range.tail {
            rows.len().saturating_sub(range.limit.unwrap_or(usize::MAX))
        } else {
            0
        };
        Ok(rows
            .into_values()
            .skip(discard)
            .take(range.limit.unwrap_or(usize::MAX))
            .collect())
    }
}

#[derive(Clone, Copy)]
struct Window {
    start: u64,
    end: u64,
    span: u64,
    offset: u64,
    tail: bool,
    limit: Option<usize>,
}

impl Window {
    fn new(
        start: Option<UnixNanos>,
        end: Option<UnixNanos>,
        limit: Option<usize>,
        span: u64,
        offset: u64,
    ) -> anyhow::Result<Self> {
        let now = get_atomic_clock_realtime().get_time_ns().as_u64();
        let end = end.map_or(now, |end| end.as_u64().min(now));
        let tail = start.is_none();
        let count = limit.map(u64::try_from).transpose()?.unwrap_or(WINDOW_ROWS);
        let start = start.map_or_else(
            || end.saturating_sub(span.saturating_mul(count)),
            |start| start.as_u64(),
        );
        anyhow::ensure!(start <= end, "invalid QFEX history range");
        Ok(Self {
            start,
            end,
            span,
            offset,
            tail,
            limit,
        })
    }
}
