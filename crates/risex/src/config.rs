//! Public `RISEx` transport configuration.
//! `markets_secs` is how often `/v1/markets` is polled for listings, definition changes and open
//! interest.

#[derive(Clone, Debug)]
pub struct RisexDataClientConfig {
    pub url_http: String,
    pub url_ws: String,
    pub io_timeout_secs: u64,
    pub heartbeat_secs: u64,
    pub pong_timeout_secs: u64,
    pub markets_secs: u64,
    pub debug_frames: bool,
    pub quarantined: nt_dex_support::quality::Quarantined,
}

impl Default for RisexDataClientConfig {
    fn default() -> Self {
        Self {
            url_http: "https://api.rise.trade".to_owned(),
            url_ws: "wss://ws.rise.trade/ws".to_owned(),
            io_timeout_secs: 10,
            heartbeat_secs: 15,
            pong_timeout_secs: 5,
            markets_secs: 60,
            debug_frames: false,
            quarantined: nt_dex_support::quality::Quarantined::default(),
        }
    }
}

impl RisexDataClientConfig {
    pub(crate) fn validate(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            (1..=120).contains(&self.io_timeout_secs)
                && (1..=50).contains(&self.heartbeat_secs)
                && (1..=30).contains(&self.pong_timeout_secs)
                && (5..=3600).contains(&self.markets_secs),
            "invalid RISEx transport deadlines"
        );
        Ok(())
    }
}
