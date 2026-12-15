//! Private Mosaiq REST reads for the execution client, and the local exchange write budget.
//!
//! `Http` reads only the account of its trading API key: requests never pass `user`, and every
//! response must name the configured account. The base URL is the fixed production origin or a
//! literal loopback origin for tests. Requests use rustls, a Bearer header marked sensitive, no
//! proxy and no redirects; a non-200 status or a non-`ok` envelope is an error that carries only
//! the HTTP status, the venue `code` and `detail`, and `retryAfterMs` (`ApiError`), never the
//! token, the body or the `msg`. Bodies are capped at `MAX_BODY` bytes.
//!
//! Paged reads (`openOrders`, `userFills` with `order=asc`) follow `nextCursor` while `hasMore`
//! is true and return only a complete walk: a missing, oversized or repeated cursor, a malformed
//! page, a row of another account, or more than the page cap fails the whole call. Open-order
//! pages are live reads, not one snapshot, so callers reconcile them with `orderUpdates`. Orders
//! are deduplicated by `orderId` and fills by `(venue, fillId)`. Fill windows are inclusive Unix
//! milliseconds, must satisfy `start <= end <= MAX_MS`, and every fill's `createdAtMs` must fall
//! inside the window. Rows within a page may be out of `createdAtMs` order, as documented.
//!
//! `Budget` mirrors the account exchange budget (`limit` units, refilling `limit` per minute, at
//! most `limit` held) in integer nanosecond-scaled units. Every write frame costs one unit;
//! `fastCancel` is never used, so a cancel also costs one. An ordinary write must leave `reserve`
//! units for cancels; a cancel may spend the reserve. `throttle` applies a venue `retryAfterMs`
//! (capped at one minute): writes fail until it passes and the bucket refills from empty after
//! it. Nothing blocks or sleeps; a refused `take` reports how long to wait.

use std::{
    collections::HashSet,
    fmt,
    net::IpAddr,
    time::{Duration, Instant},
};

use anyhow::{Context, anyhow, bail, ensure};
use reqwest::{
    Client, Response, StatusCode,
    header::{ACCEPT, AUTHORIZATION, HeaderValue},
    redirect::Policy,
};
use serde_json::Value;
use url::{Host, Url};

const PRODUCTION: &str = "https://production.mosaiq.0d.finance";
const PAGE_LIMIT: usize = 500;
const ORDER_PAGES: usize = 100;
const FILL_PAGES: usize = 400;
const MAX_CURSOR: usize = 1024;
const MAX_BODY: usize = 33_554_432;
const MAX_TIMEOUT: Duration = Duration::from_mins(2);
const MAX_MS: u64 = 4_102_444_800_000;
const MAX_LIMIT: u64 = 1_000_000;
const MAX_THROTTLE: Duration = Duration::from_mins(1);
const NANOS_PER_MINUTE: u128 = 60_000_000_000;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ApiError {
    pub(crate) status: u16,
    pub(crate) code: String,
    pub(crate) detail: String,
    pub(crate) retry_after_ms: Option<u64>,
}

impl fmt::Display for ApiError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "mosaiq HTTP {} {}/{}",
            self.status, self.code, self.detail
        )?;
        if let Some(ms) = self.retry_after_ms {
            write!(f, " retry after {ms} ms")?;
        }
        Ok(())
    }
}

impl std::error::Error for ApiError {}

#[derive(Clone)]
pub(crate) struct Http {
    client: Client,
    base: Url,
    auth: HeaderValue,
    user: String,
}

impl fmt::Debug for Http {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Http")
            .field("base", &self.base.as_str())
            .field("user", &self.user)
            .field("auth", &"<redacted>")
            .finish_non_exhaustive()
    }
}

impl Http {
    pub(crate) fn new(
        base: &str,
        token: &str,
        user: &str,
        timeout: Duration,
    ) -> anyhow::Result<Self> {
        let (base, production) = parse_base(base)?;
        ensure!(
            !token.is_empty() && token.len() <= 512 && token.bytes().all(|b| b.is_ascii_graphic()),
            "Mosaiq API key must be 1 to 512 visible ASCII characters"
        );
        let mut auth = HeaderValue::from_str(&format!("Bearer {token}"))
            .map_err(|_| anyhow!("Mosaiq API key is not a valid header value"))?;
        auth.set_sensitive(true);
        ensure!(
            is_address(user),
            "Mosaiq user must be a 0x-prefixed 20-byte hex address"
        );
        ensure!(
            !timeout.is_zero() && timeout <= MAX_TIMEOUT,
            "Mosaiq HTTP timeout must be within (0, {MAX_TIMEOUT:?}]"
        );
        let client = Client::builder()
            .use_rustls_tls()
            .https_only(production)
            .redirect(Policy::none())
            .no_proxy()
            .timeout(timeout)
            .connect_timeout(timeout)
            .user_agent("nt-dex-mosaiq")
            .build()
            .map_err(|e| anyhow!("building Mosaiq HTTP client: {e}"))?;
        Ok(Self {
            client,
            base,
            auth,
            user: user.to_ascii_lowercase(),
        })
    }

    pub(crate) async fn state(&self) -> anyhow::Result<Value> {
        let data = self.get("/v1/clearinghouseState", &[]).await?;
        let user = data
            .get("userData")
            .context("clearinghouseState without userData")?;
        self.check_account(user, "user")?;
        Ok(data)
    }

    pub(crate) async fn orders(&self, cloid: Option<&str>) -> anyhow::Result<Vec<Value>> {
        let mut query = vec![("limit", PAGE_LIMIT.to_string())];
        if let Some(cloid) = cloid {
            ensure!(
                is_cloid(cloid),
                "cloid must be a 0x-prefixed 16-byte hex string"
            );
            query.push(("cloid", cloid.to_owned()));
        }
        let mut seen = HashSet::new();
        let mut orders = Vec::new();
        self.walk("/v1/openOrders", &query, "openOrders", ORDER_PAGES, |row| {
            let id = str_field(&row, "orderId")?;
            if let Some(cloid) = cloid {
                let got = str_field(&row, "cloid")?;
                ensure!(
                    got.eq_ignore_ascii_case(cloid),
                    "openOrders returned another cloid"
                );
            }
            if seen.insert(id.to_owned()) {
                orders.push(row);
            }
            Ok(())
        })
        .await?;
        Ok(orders)
    }

    pub(crate) async fn fills(&self, start_ms: u64, end_ms: u64) -> anyhow::Result<Vec<Value>> {
        ensure!(
            start_ms <= end_ms && end_ms <= MAX_MS,
            "fill window must satisfy start <= end <= {MAX_MS} ms"
        );
        let query = vec![
            ("startTime", start_ms.to_string()),
            ("endTime", end_ms.to_string()),
            ("order", "asc".to_owned()),
            ("limit", PAGE_LIMIT.to_string()),
        ];
        let mut seen = HashSet::new();
        let mut fills = Vec::new();
        self.walk("/v1/userFills", &query, "userFills", FILL_PAGES, |row| {
            let key = (
                str_field(&row, "venue")?.to_owned(),
                str_field(&row, "fillId")?.to_owned(),
            );
            let at = row
                .get("createdAtMs")
                .and_then(Value::as_u64)
                .context("fill without integer createdAtMs")?;
            ensure!(
                (start_ms..=end_ms).contains(&at),
                "fill outside the requested window"
            );
            if seen.insert(key) {
                fills.push(row);
            }
            Ok(())
        })
        .await?;
        Ok(fills)
    }

    pub(crate) async fn limits(&self) -> anyhow::Result<(u64, u64)> {
        let data = self.get("/v1/rateLimits", &[]).await?;
        self.check_account(&data, "account")?;
        let limit = data
            .get("limit")
            .and_then(Value::as_u64)
            .context("rateLimits without limit")?;
        let remaining = data
            .get("remaining")
            .and_then(Value::as_u64)
            .context("rateLimits without remaining")?;
        ensure!(
            limit > 0 && limit <= MAX_LIMIT && remaining <= limit,
            "rateLimits out of range"
        );
        Ok((limit, remaining))
    }

    async fn walk(
        &self,
        path: &str,
        query: &[(&str, String)],
        rows_key: &str,
        max_pages: usize,
        mut each: impl FnMut(Value) -> anyhow::Result<()>,
    ) -> anyhow::Result<()> {
        let mut cursors = HashSet::new();
        let mut cursor: Option<String> = None;
        for _ in 0..max_pages {
            let mut page_query = query.to_vec();
            if let Some(cursor) = &cursor {
                page_query.push(("cursor", cursor.clone()));
            }
            let mut data = self.get(path, &page_query).await?;
            self.check_account(&data, "user")?;
            let Some(Value::Array(rows)) = data.get_mut(rows_key).map(Value::take) else {
                bail!("{path} page without {rows_key} array");
            };
            ensure!(rows.len() <= PAGE_LIMIT, "{path} page exceeds limit");
            let more = data
                .get("hasMore")
                .and_then(Value::as_bool)
                .with_context(|| format!("{path} page without hasMore"))?;
            for row in rows {
                ensure!(row.is_object(), "{path} row is not an object");
                each(row)?;
            }
            if !more {
                return Ok(());
            }
            let next = data
                .get("nextCursor")
                .and_then(Value::as_str)
                .filter(|c| !c.is_empty() && c.len() <= MAX_CURSOR)
                .with_context(|| format!("{path} hasMore without valid nextCursor"))?;
            ensure!(cursors.insert(next.to_owned()), "{path} repeated cursor");
            cursor = Some(next.to_owned());
        }
        bail!("{path} exceeded {max_pages} pages; narrow the request")
    }

    async fn get(&self, path: &str, query: &[(&str, String)]) -> anyhow::Result<Value> {
        let mut url = self.base.join(path).context("building Mosaiq URL")?;
        if !query.is_empty() {
            url.query_pairs_mut()
                .extend_pairs(query.iter().map(|(k, v)| (*k, v.as_str())));
        }
        let response = self
            .client
            .get(url)
            .header(AUTHORIZATION, self.auth.clone())
            .header(ACCEPT, "application/json")
            .send()
            .await
            .map_err(|e| anyhow!("mosaiq GET {path}: {}", e.without_url()))?;
        let status = response.status();
        let body = read_capped(response)
            .await
            .with_context(|| format!("mosaiq GET {path}: reading body"))?;
        let envelope: Option<Value> = serde_json::from_slice(&body).ok();
        let ok = envelope
            .as_ref()
            .and_then(|e| e.get("status"))
            .and_then(Value::as_str)
            == Some("ok");
        if status != StatusCode::OK || !ok {
            let error = envelope.as_ref().and_then(|e| e.get("data"));
            let text = |key: &str| {
                error
                    .and_then(|e| e.get(key))
                    .and_then(Value::as_str)
                    .map_or_else(|| "unknown".to_owned(), sanitize)
            };
            return Err(ApiError {
                status: status.as_u16(),
                code: text("code"),
                detail: text("detail"),
                retry_after_ms: error
                    .and_then(|e| e.get("retryAfterMs"))
                    .and_then(Value::as_u64),
            }
            .into());
        }
        match envelope.and_then(|mut e| e.get_mut("data").map(Value::take)) {
            Some(data @ Value::Object(_)) => Ok(data),
            _ => bail!("mosaiq GET {path}: envelope without data object"),
        }
    }

    fn check_account(&self, data: &Value, key: &str) -> anyhow::Result<()> {
        let got = data
            .get(key)
            .and_then(Value::as_str)
            .with_context(|| format!("response without {key}"))?;
        ensure!(
            got.eq_ignore_ascii_case(&self.user),
            "response names another account"
        );
        Ok(())
    }
}

#[derive(Debug, Clone)]
pub(crate) struct Budget {
    limit: u64,
    reserve: u64,
    scaled: u128,
    at: Instant,
    blocked_until: Option<Instant>,
}

impl Budget {
    pub(crate) fn new(
        limit: u64,
        remaining: u64,
        reserve: u64,
        now: Instant,
    ) -> anyhow::Result<Self> {
        ensure!(
            limit > 0 && limit <= MAX_LIMIT,
            "budget limit must be within 1..={MAX_LIMIT}"
        );
        ensure!(remaining <= limit, "budget remaining exceeds limit");
        ensure!(reserve < limit, "cancel reserve must be below the limit");
        Ok(Self {
            limit,
            reserve,
            scaled: u128::from(remaining).saturating_mul(NANOS_PER_MINUTE),
            at: now,
            blocked_until: None,
        })
    }

    pub(crate) fn take(&mut self, cancel: bool, now: Instant) -> anyhow::Result<()> {
        if let Some(until) = self.blocked_until {
            ensure!(
                now >= until,
                "exchange writes throttled; retry in {} ms",
                until
                    .saturating_duration_since(now)
                    .as_millis()
                    .saturating_add(1)
            );
            self.blocked_until = None;
        }
        self.refill(now);
        let units = if cancel {
            1
        } else {
            self.reserve.saturating_add(1)
        };
        let need = u128::from(units).saturating_mul(NANOS_PER_MINUTE);
        if self.scaled < need {
            let wait_ns = need
                .saturating_sub(self.scaled)
                .div_ceil(u128::from(self.limit));
            bail!(
                "exchange budget exhausted; retry in {} ms",
                wait_ns.div_ceil(1_000_000)
            );
        }
        self.scaled = self.scaled.saturating_sub(NANOS_PER_MINUTE);
        Ok(())
    }

    pub(crate) fn throttle(&mut self, delay: Duration, now: Instant) {
        let until = now.checked_add(delay.min(MAX_THROTTLE)).unwrap_or(now);
        let until = self.blocked_until.map_or(until, |prev| prev.max(until));
        self.blocked_until = Some(until);
        self.scaled = 0;
        self.at = self.at.max(until);
    }

    fn refill(&mut self, now: Instant) {
        if now > self.at {
            let added = now
                .duration_since(self.at)
                .as_nanos()
                .saturating_mul(u128::from(self.limit));
            let capacity = u128::from(self.limit).saturating_mul(NANOS_PER_MINUTE);
            self.scaled = self.scaled.saturating_add(added).min(capacity);
            self.at = now;
        }
    }
}

fn parse_base(base: &str) -> anyhow::Result<(Url, bool)> {
    ensure!(
        !base.ends_with('/'),
        "Mosaiq base URL must not end with '/'"
    );
    let url = Url::parse(base).map_err(|_| anyhow!("invalid Mosaiq base URL"))?;
    ensure!(
        url.username().is_empty()
            && url.password().is_none()
            && url.path() == "/"
            && url.query().is_none()
            && url.fragment().is_none(),
        "Mosaiq base URL must be a bare origin"
    );
    if base == PRODUCTION {
        return Ok((url, true));
    }
    let loopback = match url.host() {
        Some(Host::Ipv4(ip)) => IpAddr::V4(ip).is_loopback(),
        Some(Host::Ipv6(ip)) => IpAddr::V6(ip).is_loopback(),
        _ => false,
    };
    ensure!(
        url.scheme() == "http" && loopback,
        "Mosaiq base URL must be {PRODUCTION} or a literal loopback origin"
    );
    Ok((url, false))
}

async fn read_capped(mut response: Response) -> anyhow::Result<Vec<u8>> {
    if response
        .content_length()
        .is_some_and(|n| !usize::try_from(n).is_ok_and(|n| n <= MAX_BODY))
    {
        bail!("body exceeds {MAX_BODY} bytes");
    }
    let mut body = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|e| anyhow!("{}", e.without_url()))?
    {
        ensure!(
            body.len().saturating_add(chunk.len()) <= MAX_BODY,
            "body exceeds {MAX_BODY} bytes"
        );
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

fn str_field<'a>(row: &'a Value, key: &str) -> anyhow::Result<&'a str> {
    row.get(key)
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .with_context(|| format!("row without {key}"))
}

fn sanitize(text: &str) -> String {
    text.chars()
        .filter(|c| c.is_ascii_alphanumeric() || *c == '_')
        .take(64)
        .collect()
}

fn is_hex_id(text: &str, digits: usize) -> bool {
    text.strip_prefix("0x")
        .is_some_and(|hex| hex.len() == digits && hex.bytes().all(|b| b.is_ascii_hexdigit()))
}

fn is_address(text: &str) -> bool {
    is_hex_id(text, 40)
}

fn is_cloid(text: &str) -> bool {
    is_hex_id(text, 32)
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use anyhow::Context;
    use serde_json::{Value, json};
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpListener,
        task::JoinHandle,
    };

    use super::{ApiError, Budget, Http};

    const USER: &str = "0x00000000000000000000000000000000000000a1";
    const TOKEN: &str = "secret-token-123";
    const SECOND: Duration = Duration::from_secs(1);

    fn at(t0: Instant, ms: u64) -> Instant {
        t0.checked_add(Duration::from_millis(ms)).unwrap_or(t0)
    }

    async fn serve(
        replies: Vec<(u16, &'static str, String)>,
    ) -> anyhow::Result<(Http, JoinHandle<Vec<String>>)> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let base = format!("http://{}", listener.local_addr()?);
        let task = tokio::spawn(async move {
            let mut heads = Vec::new();
            for (status, headers, body) in replies {
                let Ok((mut socket, _)) = listener.accept().await else {
                    break;
                };
                let mut head = Vec::new();
                let mut buf = [0_u8; 1024];
                while !head.windows(4).any(|w| w == b"\r\n\r\n") {
                    match socket.read(&mut buf).await {
                        Ok(0) | Err(_) => break,
                        Ok(n) => head.extend_from_slice(buf.get(..n).unwrap_or_default()),
                    }
                }
                heads.push(String::from_utf8_lossy(&head).into_owned());
                let reply = format!(
                    "HTTP/1.1 {status} X\r\ncontent-type: application/json\r\n{headers}content-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = socket.write_all(reply.as_bytes()).await;
                let _ = socket.shutdown().await;
            }
            heads
        });
        Ok((Http::new(&base, TOKEN, USER, SECOND)?, task))
    }

    fn ok(data: &Value) -> (u16, &'static str, String) {
        (
            200,
            "",
            json!({"status": "ok", "data": data, "server_time_ms": 1}).to_string(),
        )
    }

    fn page(
        key: &str,
        rows: &Value,
        next: Option<&str>,
        more: bool,
    ) -> (u16, &'static str, String) {
        ok(&json!({"user": USER, key: rows, "nextCursor": next, "hasMore": more}))
    }

    fn order(id: &str) -> Value {
        json!({"orderId": id, "cloid": "0x00000000000000000000000000000002", "status": "open"})
    }

    fn fill(venue: &str, id: &str, at: u64) -> Value {
        json!({"fillId": id, "venue": venue, "createdAtMs": at, "size": "0.01"})
    }

    #[tokio::test]
    async fn orders_walk_pages_with_bearer_and_no_user() -> anyhow::Result<()> {
        let (http, task) = serve(vec![
            page(
                "openOrders",
                &json!([order("a"), order("b")]),
                Some("c1"),
                true,
            ),
            page(
                "openOrders",
                &json!([order("b"), order("c")]),
                Some("c1x"),
                false,
            ),
        ])
        .await?;
        let orders = http.orders(None).await?;
        assert_eq!(orders.len(), 3);
        let heads = task.await?;
        assert!(
            heads
                .first()
                .is_some_and(|h| h.starts_with("GET /v1/openOrders?limit=500 "))
        );
        assert!(
            heads
                .get(1)
                .is_some_and(|h| h.contains("limit=500&cursor=c1 "))
        );
        assert!(
            heads
                .iter()
                .all(|h| h.contains(&format!("authorization: Bearer {TOKEN}")))
        );
        assert!(heads.iter().all(|h| !h.contains("user=")));
        Ok(())
    }

    #[tokio::test]
    async fn orders_check_cloid_and_reject_bad_cursors() -> anyhow::Result<()> {
        let (http, task) =
            serve(vec![page("openOrders", &json!([order("a")]), None, false)]).await?;
        assert!(http.orders(Some("0x2")).await.is_err());
        assert!(
            http.orders(Some("0x00000000000000000000000000000003"))
                .await
                .is_err()
        );
        assert!(
            task.await?
                .first()
                .is_some_and(|h| h.contains("cloid=0x00000000000000000000000000000003"))
        );

        let (http, task) = serve(vec![
            page("openOrders", &json!([order("a")]), Some("c1"), true),
            page("openOrders", &json!([]), Some("c1"), true),
        ])
        .await?;
        assert!(http.orders(None).await.is_err());
        task.await?;

        let (http, task) =
            serve(vec![page("openOrders", &json!([order("a")]), None, true)]).await?;
        assert!(http.orders(None).await.is_err());
        task.await?;

        let other = json!({"user": "0x00000000000000000000000000000000000000b2", "openOrders": [], "hasMore": false});
        let (http, task) = serve(vec![ok(&other)]).await?;
        assert!(http.orders(None).await.is_err());
        task.await?;
        Ok(())
    }

    #[tokio::test]
    async fn fills_dedup_by_venue_and_id_within_window() -> anyhow::Result<()> {
        let (http, task) = serve(vec![
            page(
                "userFills",
                &json!([fill("lighter", "1", 20), fill("hyperliquid", "1", 10)]),
                Some("u1"),
                true,
            ),
            page(
                "userFills",
                &json!([fill("lighter", "1", 20), fill("lighter", "2", 30)]),
                Some("u2"),
                false,
            ),
        ])
        .await?;
        assert_eq!(http.fills(10, 30).await?.len(), 3);
        let heads = task.await?;
        assert!(
            heads
                .first()
                .is_some_and(|h| h.contains("?startTime=10&endTime=30&order=asc&limit=500 "))
        );

        let (http, task) = serve(vec![page(
            "userFills",
            &json!([fill("lighter", "1", 31)]),
            None,
            false,
        )])
        .await?;
        assert!(http.fills(10, 30).await.is_err());
        task.await?;
        assert!(http.fills(31, 30).await.is_err());
        Ok(())
    }

    #[tokio::test]
    async fn errors_keep_code_and_retry_but_not_secrets() -> anyhow::Result<()> {
        let body = json!({"status": "error", "data": {"code": "rate_limited", "detail": "rate_limited", "msg": TOKEN, "retryAfterMs": 350}});
        let (http, task) = serve(vec![(429, "", body.to_string())]).await?;
        let error = http.limits().await.err().context("expected error")?;
        let api = error
            .downcast_ref::<ApiError>()
            .context("expected ApiError")?;
        assert_eq!((api.status, api.retry_after_ms), (429, Some(350)));
        assert_eq!(api.code, "rate_limited");
        assert!(!format!("{error:#} {http:?}").contains(TOKEN));
        task.await?;

        let (http, task) = serve(vec![
            (302, "location: /v1/rateLimits\r\n", String::new()),
            ok(&json!({"limit": 1200, "remaining": 5, "account": USER})),
        ])
        .await?;
        assert!(http.limits().await.is_err());
        task.abort();
        Ok(())
    }

    #[tokio::test]
    async fn state_and_limits_check_account() -> anyhow::Result<()> {
        let upper = USER.to_ascii_uppercase().replacen("0X", "0x", 1);
        let (http, task) = serve(vec![
            ok(&json!({"userData": {"user": upper}, "assetData": {}})),
            ok(&json!({"limit": 1200, "remaining": 1160, "account": USER})),
            ok(&json!({"limit": 1200, "remaining": 1201, "account": USER})),
            ok(&json!({"limit": 1200, "remaining": 5, "account": "0x00000000000000000000000000000000000000b2"})),
        ])
        .await?;
        assert!(http.state().await?.get("assetData").is_some());
        assert_eq!(http.limits().await?, (1200, 1160));
        assert!(http.limits().await.is_err());
        assert!(http.limits().await.is_err());
        task.await?;
        Ok(())
    }

    #[test]
    fn new_rejects_unsafe_configuration() {
        assert!(Http::new("https://production.mosaiq.0d.finance", TOKEN, USER, SECOND).is_ok());
        assert!(Http::new("http://[::1]:9", TOKEN, USER, SECOND).is_ok());
        for base in [
            "https://production.mosaiq.0d.finance/",
            "http://production.mosaiq.0d.finance",
            "https://staging.mosaiq.0d.finance",
            "http://localhost:9",
            "http://127.0.0.1:9/v1",
            "https://127.0.0.1:9",
        ] {
            assert!(Http::new(base, TOKEN, USER, SECOND).is_err(), "{base}");
        }
        let base = "http://127.0.0.1:9";
        assert!(Http::new(base, "", USER, SECOND).is_err());
        assert!(Http::new(base, "a b", USER, SECOND).is_err());
        assert!(Http::new(base, TOKEN, "0x01", SECOND).is_err());
        assert!(Http::new(base, TOKEN, USER, Duration::ZERO).is_err());
    }

    #[test]
    fn budget_keeps_cancel_reserve_and_refills() -> anyhow::Result<()> {
        let t0 = Instant::now();
        assert!(Budget::new(0, 0, 0, t0).is_err());
        assert!(Budget::new(10, 11, 0, t0).is_err());
        assert!(Budget::new(10, 10, 10, t0).is_err());

        let mut budget = Budget::new(60, 3, 2, t0)?;
        budget.take(false, t0)?;
        assert!(budget.take(false, t0).is_err());
        budget.take(true, t0)?;
        budget.take(true, t0)?;
        assert!(budget.take(true, t0).is_err());
        let t3 = at(t0, 3000);
        budget.take(false, t3)?;
        assert!(budget.take(false, t3).is_err());

        let mut full = Budget::new(60, 60, 0, t0)?;
        let later = at(t0, 3_600_000);
        for _ in 0..60 {
            full.take(false, later)?;
        }
        assert!(full.take(true, later).is_err());
        Ok(())
    }

    #[test]
    fn budget_throttle_blocks_then_refills_from_empty() -> anyhow::Result<()> {
        let t0 = Instant::now();
        let mut budget = Budget::new(60, 60, 0, t0)?;
        budget.throttle(Duration::from_millis(500), t0);
        budget.throttle(Duration::from_millis(100), t0);
        assert!(budget.take(true, at(t0, 400)).is_err());
        assert!(budget.take(true, at(t0, 600)).is_err());
        budget.take(true, at(t0, 1500))?;
        budget.throttle(Duration::from_hours(24), t0);
        assert!(budget.take(true, at(t0, 62000)).is_ok());
        Ok(())
    }
}
