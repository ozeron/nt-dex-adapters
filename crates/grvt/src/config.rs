//! Public GRVT mainnet transport configuration.
//! `book_rate_ms` is the `v1.book.d` publish interval (50, 100, 500 or 1000 ms);
//! `trade_snapshot` is the `v1.trade` replay length (50, 200, 500 or 1000 trades).

#[derive(Clone, Debug)]
pub struct GrvtDataClientConfig {
    pub url_http: String,
    pub url_ws: String,
    pub io_timeout_secs: u64,
    pub heartbeat_secs: u64,
    pub pong_timeout_secs: u64,
    pub connections: usize,
    pub redundant_books: Vec<String>,
    pub book_rate_ms: u16,
    pub trade_snapshot: u16,
    pub debug_frames: bool,
    pub quarantined: nt_dex_support::quality::Quarantined,
}

impl Default for GrvtDataClientConfig {
    fn default() -> Self {
        Self {
            url_http: "https://market-data.grvt.io".to_owned(),
            url_ws: "wss://market-data.grvt.io/ws/full".to_owned(),
            io_timeout_secs: 10,
            heartbeat_secs: 10,
            pong_timeout_secs: 5,
            connections: 3,
            redundant_books: ["BTC_USDT_Perp", "ETH_USDT_Perp", "SOL_USDT_Perp"]
                .map(str::to_owned)
                .to_vec(),
            book_rate_ms: 100,
            trade_snapshot: 500,
            debug_frames: false,
            quarantined: nt_dex_support::quality::Quarantined::default(),
        }
    }
}

impl GrvtDataClientConfig {
    pub(crate) fn validate(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            (1..=8).contains(&self.connections),
            "GRVT connections must be 1..=8"
        );
        for symbol in &self.redundant_books {
            crate::instrument_id(symbol)?;
        }
        anyhow::ensure!(
            (1..=120).contains(&self.io_timeout_secs)
                && (1..=60).contains(&self.heartbeat_secs)
                && (1..=60).contains(&self.pong_timeout_secs),
            "invalid GRVT transport deadlines"
        );
        anyhow::ensure!(
            matches!(self.book_rate_ms, 50 | 100 | 500 | 1000),
            "GRVT book delta rate must be 50, 100, 500 or 1000 ms"
        );
        anyhow::ensure!(
            matches!(self.trade_snapshot, 50 | 200 | 500 | 1000),
            "GRVT trade snapshot must be 50, 200, 500 or 1000"
        );
        Ok(())
    }
}
