//! Public `TxFlow` transport configuration.
//! The gateway closes a socket that sends nothing for about 16 seconds, so the JSON ping
//! interval must stay below that. `stale_book_secs` resubscribes a book that stopped updating.
//! `instrument_status_poll_secs` sets how often `perpMeta` is read for halts and delistings.
//! `quarantined` counts dropped venue messages across every clone of the config.

use crate::Quarantined;

#[derive(Clone, Debug)]
pub struct TxflowDataClientConfig {
    pub url_http: String,
    pub url_ws: String,
    pub io_timeout_secs: u64,
    pub heartbeat_secs: u64,
    pub pong_timeout_secs: u64,
    pub stale_book_secs: u64,
    pub instrument_status_poll_secs: u64,
    pub debug_frames: bool,
    pub quarantined: Quarantined,
}

impl Default for TxflowDataClientConfig {
    fn default() -> Self {
        Self {
            url_http: "https://rpc.txflow.com".to_owned(),
            url_ws: "wss://rpc.txflow.com/ws".to_owned(),
            io_timeout_secs: 10,
            heartbeat_secs: 10,
            pong_timeout_secs: 5,
            stale_book_secs: 60,
            instrument_status_poll_secs: 60,
            debug_frames: false,
            quarantined: Quarantined::default(),
        }
    }
}

impl TxflowDataClientConfig {
    pub(crate) fn validate(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            (1..=120).contains(&self.io_timeout_secs)
                && (1..=15).contains(&self.heartbeat_secs)
                && (1..=60).contains(&self.pong_timeout_secs)
                && (1..=3600).contains(&self.stale_book_secs)
                && (1..=3600).contains(&self.instrument_status_poll_secs),
            "invalid TxFlow transport deadlines"
        );
        Ok(())
    }
}
