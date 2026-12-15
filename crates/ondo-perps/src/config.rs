//! Transport configuration for public linear perpetuals. A book depth of zero
//! requests Ondo's unlimited ungrouped snapshot. The full-market limit bounds
//! admission per connection and the row budget bounds expansion per depth message.

pub const MAX_BOOK_DEPTH: u16 = 100;

#[derive(Clone, Debug)]
pub struct OndoDataClientConfig {
    pub url_http: String,
    pub url_ws: String,
    pub io_timeout_secs: u64,
    pub heartbeat_secs: u64,
    pub book_depth: u16,
    pub max_full_depth_markets: usize,
    pub depth_rows_per_message: usize,
    pub debug_frames: bool,
    pub quarantined: nt_dex_support::quality::Quarantined,
}

impl Default for OndoDataClientConfig {
    fn default() -> Self {
        Self {
            url_http: "https://api.ondoperps.xyz".to_owned(),
            url_ws: "wss://api.ondoperps.xyz/ws".to_owned(),
            io_timeout_secs: 10,
            heartbeat_secs: 15,
            book_depth: 10,
            max_full_depth_markets: 16,
            depth_rows_per_message: 4_096,
            debug_frames: false,
            quarantined: nt_dex_support::quality::Quarantined::default(),
        }
    }
}

impl OndoDataClientConfig {
    pub(crate) fn validate(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            (1..=120).contains(&self.io_timeout_secs) && (1..=60).contains(&self.heartbeat_secs),
            "invalid Ondo transport deadlines"
        );
        anyhow::ensure!(self.book_depth <= MAX_BOOK_DEPTH, "invalid Ondo depth");
        anyhow::ensure!(
            self.depth_rows_per_message > 0,
            "Ondo depth row budget must be positive"
        );
        Ok(())
    }
}
