//! Configuration for Omni's guest price socket and public stats endpoint.

const WS_URL: &str = "wss://omni-ws-server.prod.ap-northeast-1.variational.io/prices";
const HTTP_URL: &str = "https://omni-client-api.prod.ap-northeast-1.variational.io";

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum VariationalTransport {
    #[default]
    WebSocket,
    Rest,
}

impl VariationalTransport {
    pub fn catalog_source(self) -> &'static str {
        match self {
            Self::WebSocket => "omni-websocket-prices",
            Self::Rest => "omni-rest-v2-stats",
        }
    }
}

#[derive(Clone, Debug)]
pub struct VariationalDataClientConfig {
    pub transport: VariationalTransport,
    pub url_ws: String,
    pub ws_timeout_secs: u64,
    pub base_url_http: String,
    pub http_timeout_secs: u64,
    pub poll_interval_secs: u64,
    pub debug_frames: bool,
    pub quarantined: nt_dex_support::quality::Quarantined,
}

impl Default for VariationalDataClientConfig {
    fn default() -> Self {
        Self {
            transport: VariationalTransport::default(),
            url_ws: WS_URL.to_owned(),
            ws_timeout_secs: 15,
            base_url_http: HTTP_URL.to_owned(),
            http_timeout_secs: 15,
            poll_interval_secs: 30,
            debug_frames: false,
            quarantined: nt_dex_support::quality::Quarantined::default(),
        }
    }
}
