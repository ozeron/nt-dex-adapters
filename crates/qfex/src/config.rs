//! Public QFEX transport configuration.

#[derive(Clone, Debug)]
pub struct QfexDataClientConfig {
    pub url_http: String,
    pub url_ws: String,
    pub io_timeout_secs: u64,
    pub heartbeat_secs: u64,
    pub pong_timeout_secs: u64,
    pub rotation_secs: Option<u64>,
    pub debug_frames: bool,
    pub quarantined: nt_dex_support::quality::Quarantined,
}

impl Default for QfexDataClientConfig {
    fn default() -> Self {
        Self {
            url_http: "https://api.qfex.com".to_owned(),
            url_ws: "wss://mds.qfex.com".to_owned(),
            io_timeout_secs: 10,
            heartbeat_secs: 10,
            pong_timeout_secs: 2,
            rotation_secs: None,
            debug_frames: false,
            quarantined: nt_dex_support::quality::Quarantined::default(),
        }
    }
}

impl QfexDataClientConfig {
    pub(crate) fn validate(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            (1..=120).contains(&self.io_timeout_secs)
                && (1..=60).contains(&self.heartbeat_secs)
                && (1..=60).contains(&self.pong_timeout_secs)
                && self
                    .rotation_secs
                    .is_none_or(|secs| (1..=86400).contains(&secs)),
            "invalid Qfex transport deadlines"
        );
        Ok(())
    }
}
