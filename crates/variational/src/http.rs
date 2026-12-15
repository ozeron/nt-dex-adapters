//! Public stats transport. A per-client pacer survives subscription and session
//! changes. It honors the greater of the configured spacing and the venue's
//! cooldown, measured from response receipt.

use std::{
    sync::Arc,
    time::{Duration, SystemTime},
};

use anyhow::Context;
use nautilus_common::{live::sender::EventSender, messages::DataEvent};
use nautilus_core::time::get_atomic_clock_realtime;
use nautilus_model::data::{Data, MarkPriceUpdate};
use nautilus_network::http::{HttpClient, HttpClientError, HttpRedirectPolicy, parse_retry_after};
use serde::Deserialize;
use tokio::{
    sync::{Mutex, MutexGuard, watch},
    time::Instant,
};

use crate::{
    Market,
    common::Markets,
    config::VariationalDataClientConfig,
    parse::{ParseError, parse_btc_mark},
};

const STATS_PATH: &str = "/metadata/v2/stats";

#[derive(Debug, thiserror::Error)]
enum StatsError {
    #[error("GET {STATS_PATH} failed: {0}")]
    Transport(#[from] HttpClientError),
    #[error("GET {STATS_PATH} returned HTTP {0}")]
    Http(u16),
    #[error("GET {STATS_PATH} returned HTTP 429, cooling down for {0:?}")]
    RateLimited(Duration),
    #[error(transparent)]
    Parse(#[from] ParseError),
}

#[derive(Deserialize)]
struct RateLimit {
    retry_after_seconds: u64,
}

#[derive(Debug)]
struct Pace {
    since: Instant,
    wait: Duration,
}

#[derive(Clone, Debug)]
pub(crate) struct StatsClient {
    url: String,
    http: HttpClient,
    interval: Duration,
    pace: Arc<Mutex<Pace>>,
    debug_frames: bool,
    quarantined: nt_dex_support::quality::Quarantined,
}

impl StatsClient {
    pub(crate) fn new(config: &VariationalDataClientConfig) -> anyhow::Result<Self> {
        anyhow::ensure!(
            config.poll_interval_secs > 0,
            "Omni needs at least one second between polls"
        );
        anyhow::ensure!(
            config.http_timeout_secs > 0,
            "Omni HTTP timeout must be positive"
        );
        let http = HttpClient::builder()
            .timeout_secs(config.http_timeout_secs)
            .header_keys(vec!["retry-after".to_owned()])
            .redirect_policy(HttpRedirectPolicy::Reject)
            .build()?;
        Ok(Self {
            url: format!("{}{STATS_PATH}", config.base_url_http.trim_end_matches('/')),
            http,
            interval: Duration::from_secs(config.poll_interval_secs),
            pace: Arc::new(Mutex::new(Pace {
                since: Instant::now(),
                wait: Duration::ZERO,
            })),
            debug_frames: config.debug_frames,
            quarantined: config.quarantined.clone(),
        })
    }

    pub(crate) async fn verify_btc(&self) -> anyhow::Result<()> {
        self.fetch(self.ready().await)
            .await
            .context("failed to verify Omni BTC-PERP")?;
        Ok(())
    }

    pub(crate) async fn run(
        self,
        mut demand: watch::Receiver<Markets>,
        sender: EventSender<DataEvent>,
    ) {
        while demand
            .wait_for(|markets| markets.contains(&Market::Btc))
            .await
            .is_ok()
            && !sender.is_closed()
        {
            let pace = tokio::select! {
                biased;
                _ = demand.changed() => continue,
                pace = self.ready() => pace,
            };
            let result = self.fetch(pace).await;
            let subscribed = demand.borrow();
            if subscribed.is_empty() || demand.has_changed().unwrap_or(true) {
                continue;
            }
            let mark = match result {
                Ok(mark) => mark,
                Err(error) => {
                    if !matches!(error, StatsError::Parse(_)) || self.quarantined.add() {
                        log::warn!("Omni mark poll failed: {error}");
                    }
                    continue;
                }
            };
            if sender.send(DataEvent::Data(Data::MarkPrice(mark))).is_err() {
                break;
            }
        }
    }

    async fn ready(&self) -> MutexGuard<'_, Pace> {
        let pace = self.pace.lock().await;
        tokio::time::sleep(pace.wait.saturating_sub(pace.since.elapsed())).await;
        pace
    }

    async fn fetch(&self, mut pace: MutexGuard<'_, Pace>) -> Result<MarkPriceUpdate, StatsError> {
        *pace = Pace {
            since: Instant::now(),
            wait: self.interval,
        };
        let result = self
            .http
            .get(self.url.clone(), None, None, None, None)
            .await;
        let received_at = get_atomic_clock_realtime().get_time_ns();
        pace.since = Instant::now();
        let response = result?;
        let status = response.status.as_u16();
        if self.debug_frames {
            log::debug!(
                "Omni stats status={status} received_ns={} body={}",
                received_at.as_u64(),
                String::from_utf8_lossy(&response.body)
            );
        }
        if status == 429 {
            let body_delay = serde_json::from_slice::<RateLimit>(&response.body)
                .ok()
                .map(|reply| Duration::from_secs(reply.retry_after_seconds));
            let header_delay = response.headers.get("retry-after").and_then(|value| {
                let now = SystemTime::now().try_into().ok()?;
                parse_retry_after(value.trim(), now)
            });
            let venue_delay = body_delay
                .max(header_delay)
                .unwrap_or(Duration::from_secs(10));
            pace.wait = self.interval.max(venue_delay);
            return Err(StatsError::RateLimited(pace.wait));
        }
        if !response.status.is_success() {
            return Err(StatsError::Http(status));
        }
        Ok(parse_btc_mark(&response.body, received_at)?)
    }
}
