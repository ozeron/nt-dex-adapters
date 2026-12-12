//! Public Kuru transport configuration (mainnet by default, `testnet()` for Monad testnet).
//! `view` selects books and quotes; `trade_view` independently selects trades (both finalized
//! by default). `bbo_interval_ms` is the `bbo@<view>@<ms>` coalescing period used for quotes.
//! `markets_per_connection` bounds each socket: the gateway accepts 16 replay subscriptions per
//! connection, and every market needs two (`l2Delta` and a resumed `trades`), so at most 8.
//! `instrument_refresh_secs` reloads the market list on a timer; zero disables it.
//! Proposed and voted views are tentative. Proposed trades cannot be retracted once published.

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum KuruView {
    #[default]
    Finalized,
    Voted,
    Proposed,
}

impl KuruView {
    pub const fn suffix(self) -> &'static str {
        match self {
            Self::Finalized => "f",
            Self::Voted => "v",
            Self::Proposed => "p",
        }
    }

    pub const fn wire(self) -> u8 {
        match self {
            Self::Finalized => 3,
            Self::Voted => 2,
            Self::Proposed => 1,
        }
    }

    pub(crate) fn from_wire(value: u8) -> anyhow::Result<Self> {
        match value {
            1 => Ok(Self::Proposed),
            2 => Ok(Self::Voted),
            3 => Ok(Self::Finalized),
            _ => anyhow::bail!("unknown Kuru view {value}"),
        }
    }
}

#[derive(Clone, Debug)]
pub struct KuruDataClientConfig {
    pub view: KuruView,
    pub trade_view: KuruView,
    pub url_data: String,
    pub url_gateway: String,
    pub url_ws: String,
    pub io_timeout_secs: u64,
    pub heartbeat_secs: u64,
    pub pong_timeout_secs: u64,
    pub bbo_interval_ms: u32,
    pub markets_per_connection: usize,
    pub instrument_refresh_secs: u64,
    pub debug_frames: bool,
}

impl Default for KuruDataClientConfig {
    fn default() -> Self {
        Self::network("mainnet")
    }
}

impl KuruDataClientConfig {
    pub fn testnet() -> Self {
        Self::network("testnet")
    }

    fn network(network: &str) -> Self {
        Self {
            view: KuruView::Finalized,
            trade_view: KuruView::Finalized,
            url_data: format!("https://api.{network}.kuru.io"),
            url_gateway: format!("https://gateway.{network}.kuru.io"),
            url_ws: format!("wss://gateway.{network}.kuru.io/ws"),
            io_timeout_secs: 10,
            heartbeat_secs: 10,
            pong_timeout_secs: 5,
            bbo_interval_ms: 50,
            markets_per_connection: 8,
            instrument_refresh_secs: 3600,
            debug_frames: false,
        }
    }

    pub(crate) fn validate(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            (1..=120).contains(&self.io_timeout_secs)
                && (1..=60).contains(&self.heartbeat_secs)
                && (1..=60).contains(&self.pong_timeout_secs),
            "invalid Kuru transport deadlines"
        );
        anyhow::ensure!(
            (1..=60_000).contains(&self.bbo_interval_ms),
            "Kuru BBO interval must be 1 to 60000 ms"
        );
        anyhow::ensure!(
            (1..=8).contains(&self.markets_per_connection),
            "Kuru allows 1 to 8 markets per connection"
        );
        anyhow::ensure!(
            self.instrument_refresh_secs == 0 || self.instrument_refresh_secs >= 60,
            "Kuru instrument refresh must be 0 (off) or at least 60 seconds"
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_are_valid_and_limits_are_enforced() {
        assert!(KuruDataClientConfig::default().validate().is_ok());
        assert!(KuruDataClientConfig::testnet().url_ws.contains("testnet"));
        let mut config = KuruDataClientConfig {
            markets_per_connection: 9,
            ..KuruDataClientConfig::default()
        };
        assert!(config.validate().is_err());
        config.markets_per_connection = 8;
        config.bbo_interval_ms = 0;
        assert!(config.validate().is_err());
        config.bbo_interval_ms = 50;
        config.instrument_refresh_secs = 10;
        assert!(config.validate().is_err());
    }
}
