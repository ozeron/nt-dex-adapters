//! Paced anonymous REST metadata and bounded cursor queries.

use std::{collections::HashSet, fmt, sync::Arc, time::Duration};

use anyhow::Context;
use nautilus_core::{UnixNanos, time::get_atomic_clock_realtime};
use nautilus_model::{data::TradeTick, identifiers::TradeId, instruments::InstrumentAny};
use nautilus_network::http::{HttpClient, HttpResponse};
use tokio::{
    sync::Mutex,
    time::{Instant, sleep, sleep_until, timeout},
};
use url::Url;

use crate::parse::{self, TickSpec};

const PAGE_SIZE: usize = 1_000;
const MAX_PAGES: usize = 32;
const REQUEST_SPACING: Duration = Duration::from_millis(125);
const RECOVERY_DEADLINE: Duration = Duration::from_secs(25);

#[derive(Debug)]
struct HttpFailure {
    path: String,
    status: u16,
}

impl fmt::Display for HttpFailure {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "Ondo GET {} returned {}", self.path, self.status)
    }
}

impl std::error::Error for HttpFailure {}

#[derive(Clone, Debug)]
pub struct OndoHttpClient {
    base: Url,
    client: HttpClient,
    next_request: Arc<Mutex<Instant>>,
}

impl OndoHttpClient {
    pub fn new(base: &str, timeout_secs: u64) -> anyhow::Result<Self> {
        Ok(Self {
            base: Url::parse(base).context("invalid Ondo HTTP endpoint")?,
            client: HttpClient::builder()
                .timeout_secs(timeout_secs)
                .header_keys(vec!["retry-after".to_owned()])
                .build()?,
            next_request: Arc::new(Mutex::new(Instant::now())),
        })
    }

    async fn wait_slot(&self) -> anyhow::Result<()> {
        loop {
            let slot = {
                let mut next = self.next_request.lock().await;
                let now = Instant::now();
                if now >= *next {
                    *next = now
                        .checked_add(REQUEST_SPACING)
                        .context("Ondo request spacing overflow")?;
                    return Ok(());
                }
                *next
            };
            sleep_until(slot).await;
        }
    }

    async fn get(&self, url: Url) -> anyhow::Result<HttpResponse> {
        self.wait_slot().await?;
        let result = self
            .client
            .get(url.to_string(), None, None, None, None)
            .await?;
        if result.status.as_u16() == 429 {
            let delay = result
                .headers
                .get("retry-after")
                .and_then(|value| value.parse::<u32>().ok())
                .map_or(Duration::from_secs(2), |secs| {
                    Duration::from_secs(u64::from(secs))
                });
            let mut next = self.next_request.lock().await;
            *next = (*next).max(
                Instant::now()
                    .checked_add(delay)
                    .context("Ondo retry deadline overflow")?,
            );
        }
        if !result.status.is_success() {
            return Err(HttpFailure {
                path: url.path().to_owned(),
                status: result.status.as_u16(),
            }
            .into());
        }
        Ok(result)
    }

    pub async fn instruments(&self) -> anyhow::Result<Vec<InstrumentAny>> {
        let response = self.get(self.base.join("/v1/markets")?).await?;
        parse::instruments(&response.body, get_atomic_clock_realtime().get_time_ns())
    }

    async fn trades_page(
        &self,
        spec: TickSpec,
        limit: usize,
        cursor: Option<&str>,
    ) -> anyhow::Result<(Vec<TradeTick>, Option<String>)> {
        let mut url = self.base.join("/v1/perps/trades")?;
        {
            let mut query = url.query_pairs_mut();
            query.append_pair("market", spec.id.symbol.as_str());
            query.append_pair("limit", &limit.to_string());
            if let Some(value) = cursor {
                query.append_pair("cursor", value);
            }
        }
        let response = self.get(url).await?;
        let received = get_atomic_clock_realtime().get_time_ns();
        let (ticks, next) = parse::rest_trades(&response.body, spec, received)?;
        anyhow::ensure!(
            next.is_none() || next.as_deref() != cursor,
            "Ondo trade cursor repeated"
        );
        Ok((ticks, next))
    }

    pub(crate) async fn history(
        &self,
        spec: TickSpec,
        start: Option<UnixNanos>,
        end: Option<UnixNanos>,
        limit: usize,
    ) -> anyhow::Result<Vec<TradeTick>> {
        let mut cursor = None;
        let mut seen = HashSet::new();
        let mut ticks = Vec::new();
        for _ in 0..MAX_PAGES {
            let remaining = limit.saturating_sub(ticks.len());
            let page_size = if start.is_none() && end.is_none() {
                remaining.min(PAGE_SIZE)
            } else {
                PAGE_SIZE
            };
            let (page, next) = self.trades_page(spec, page_size, cursor.as_deref()).await?;
            let mut done = next.is_none();
            for tick in page {
                if start.is_some_and(|start| tick.ts_event < start) {
                    done = true;
                    break;
                }
                if end.is_none_or(|end| tick.ts_event <= end) && seen.insert(tick.trade_id) {
                    ticks.push(tick);
                    if ticks.len() == limit {
                        done = true;
                        break;
                    }
                }
            }
            if done {
                ticks.reverse();
                return Ok(ticks);
            }
            cursor = next;
        }
        anyhow::bail!(
            "Ondo trade request exceeded {MAX_PAGES} pages for {}",
            spec.id
        )
    }

    pub(crate) async fn recover(
        &self,
        spec: TickSpec,
        anchor: TradeId,
        first_live: TradeTick,
    ) -> anyhow::Result<Vec<TradeTick>> {
        timeout(RECOVERY_DEADLINE, async {
            loop {
                match self.recover_visible(spec, anchor, first_live).await {
                    Ok(Some(ticks)) => return Ok(ticks),
                    Ok(None) => {}
                    Err(error)
                        if error.downcast_ref::<HttpFailure>().is_some_and(|failure| {
                            matches!(failure.status, 408 | 429 | 500..=599)
                        }) =>
                    {
                        log::debug!("transient Ondo recovery failure: {error}");
                    }
                    Err(error) => return Err(error),
                }
                sleep(Duration::from_millis(500)).await;
            }
        })
        .await
        .context("Ondo REST did not bridge the reconnect within the deadline")?
    }

    async fn recover_visible(
        &self,
        spec: TickSpec,
        anchor: TradeId,
        first_live: TradeTick,
    ) -> anyhow::Result<Option<Vec<TradeTick>>> {
        let mut cursor = None;
        let mut seam = false;
        let mut ticks = Vec::new();
        for _ in 0..MAX_PAGES {
            let (page, next) = self.trades_page(spec, PAGE_SIZE, cursor.as_deref()).await?;
            for mut tick in page {
                if tick.trade_id == anchor {
                    if seam {
                        ticks.reverse();
                        return Ok(Some(ticks));
                    }
                    return Ok(None);
                }
                if seam {
                    tick.ts_init = first_live.ts_init;
                    ticks.push(tick);
                } else if tick.trade_id == first_live.trade_id {
                    anyhow::ensure!(
                        (tick.price, tick.size, tick.aggressor_side, tick.ts_event)
                            == (
                                first_live.price,
                                first_live.size,
                                first_live.aggressor_side,
                                first_live.ts_event
                            ),
                        "Ondo REST disagrees with the WebSocket reconnect trade"
                    );
                    seam = true;
                } else if tick.ts_event < first_live.ts_event {
                    return Ok(None);
                }
            }
            if next.is_none() {
                break;
            }
            cursor = next;
        }
        anyhow::ensure!(
            !seam,
            "Ondo reconnect anchor {anchor} was absent from bounded REST history"
        );
        Ok(None)
    }
}
