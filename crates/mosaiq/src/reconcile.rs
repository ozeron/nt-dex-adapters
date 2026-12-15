//! Shared identity and report conversion for private streams and paginated REST.
//! A hash is never reversed. Only orders known to this client or restored from
//! its Nautilus account cache are associated with a local client order ID.

use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, RwLock},
};

use anyhow::{Context, ensure};
use nautilus_common::messages::execution::{GenerateFillReports, GenerateOrderStatusReports};
use nautilus_core::{UnixNanos, time::get_atomic_clock_realtime};
use nautilus_live::ExecutionEventEmitter;
use nautilus_model::{
    identifiers::{ClientOrderId, InstrumentId, VenueOrderId},
    orders::{Order, OrderAny},
    reports::{FillReport, OrderStatusReport, PositionStatusReport},
};
use serde_json::{Value, json};

use crate::{MosaiqExecutionClientConfig, http::Http, reports};

pub(crate) fn now() -> UnixNanos {
    get_atomic_clock_realtime().get_time_ns()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Local {
    id: ClientOrderId,
    instrument: InstrumentId,
    post_only: bool,
    reduce_only: bool,
}

#[derive(Debug, Default)]
struct Ids {
    active: HashMap<String, Local>,
    closed: HashMap<String, Local>,
    recent: VecDeque<String>,
}

impl Ids {
    fn get(&self, key: &str) -> Option<&Local> {
        self.active.get(key).or_else(|| self.closed.get(key))
    }

    fn finish(&mut self, key: &str) {
        if let Some((key, value)) = self.active.remove_entry(key) {
            self.recent.push_back(key.clone());
            self.closed.insert(key, value);
            if self.recent.len() > 8192
                && let Some(old) = self.recent.pop_front()
            {
                self.closed.remove(&old);
            }
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct Broker {
    pub config: Arc<MosaiqExecutionClientConfig>,
    pub http: Http,
    pub events: ExecutionEventEmitter,
    ids: Arc<RwLock<Ids>>,
}

impl Broker {
    pub(crate) fn new(
        config: MosaiqExecutionClientConfig,
        events: ExecutionEventEmitter,
    ) -> anyhow::Result<Self> {
        config.validate()?;
        let http = Http::new(&config.base, &config.token, &config.user, config.timeout)?;
        Ok(Self {
            config: Arc::new(config),
            http,
            events,
            ids: Arc::default(),
        })
    }

    pub(crate) fn cloid(&self, id: ClientOrderId) -> String {
        let mut h = blake3::Hasher::new_derive_key("nt-dex-mosaiq cloid v1");
        for s in [
            self.config.user.to_ascii_lowercase().as_str(),
            self.events.trader_id().as_str(),
            id.as_str(),
        ] {
            h.update(s.as_bytes()).update(&[0]);
        }
        let mut hex = h.finalize().to_hex().to_string();
        hex.truncate(32);
        format!("0x{hex}")
    }

    pub(crate) fn remember(
        &self,
        key: String,
        order: &OrderAny,
        restore: bool,
    ) -> anyhow::Result<()> {
        let id = order.client_order_id();
        let local = Local {
            id,
            instrument: order.instrument_id(),
            post_only: order.is_post_only(),
            reduce_only: order.is_reduce_only(),
        };
        let mut ids = self
            .ids
            .write()
            .map_err(|_| anyhow::anyhow!("order mapping unavailable"))?;
        if let Some(old) = ids.get(&key) {
            ensure!(
                restore && old == &local,
                "duplicate or conflicting client order id"
            );
            if order.is_closed() {
                ids.finish(&key);
            }
        } else if order.is_closed() {
            ids.active.insert(key.clone(), local);
            ids.finish(&key);
        } else {
            ids.active.insert(key, local);
        }
        Ok(())
    }

    pub(crate) fn finish(&self, key: &str) -> anyhow::Result<()> {
        self.ids
            .write()
            .map_err(|_| anyhow::anyhow!("order mapping unavailable"))?
            .finish(key);
        Ok(())
    }

    pub(crate) fn check_known(&self, key: &str, order: &OrderAny) -> anyhow::Result<()> {
        let ids = self
            .ids
            .read()
            .map_err(|_| anyhow::anyhow!("order mapping unavailable"))?;
        let local = ids
            .active
            .get(key)
            .context("unknown Mosaiq order, reconcile before modifying or cancelling")?;
        ensure!(
            local.id == order.client_order_id() && local.instrument == order.instrument_id(),
            "Mosaiq order identity mismatch"
        );
        Ok(())
    }

    fn local(&self, row: &Value, instrument: InstrumentId) -> anyhow::Result<Option<Local>> {
        let Some(key) = row.get("cloid").and_then(Value::as_str) else {
            return Ok(None);
        };
        let ids = self
            .ids
            .read()
            .map_err(|_| anyhow::anyhow!("order mapping unavailable"))?;
        let local = ids.get(key).copied();
        ensure!(
            local.is_none_or(|v| v.instrument == instrument),
            "cloid route mismatch"
        );
        Ok(local)
    }

    pub(crate) fn order(&self, mut row: Value) -> anyhow::Result<Option<OrderStatusReport>> {
        let route = self.config.resolve(&row)?;
        let local = self.local(&row, route.instrument_id)?;
        if let Some(meta) = local {
            if row.get("tif").is_none() {
                row.as_object_mut().context("missing order")?.insert(
                    "tif".into(),
                    json!(if meta.post_only { "Alo" } else { "Ioc" }),
                );
            }
            row.as_object_mut()
                .context("missing order")?
                .insert("reduceOnly".into(), json!(meta.reduce_only));
        } else if row.get("tif").is_none()
            && row.get("price").is_some()
            && !matches!(
                row.get("status").and_then(Value::as_str),
                Some("open" | "partially_filled")
            )
        {
            log::warn!("untracked Mosaiq limit update lacks time in force, reconcile fills");
            return Ok(None);
        }
        reports::order(
            &row,
            route,
            self.config.account_id,
            local.map(|v| v.id),
            now(),
        )
    }

    pub(crate) fn fill(&self, row: &Value) -> anyhow::Result<FillReport> {
        let route = self.config.resolve(row)?;
        reports::fill(
            row,
            route,
            self.config.account_id,
            self.local(row, route.instrument_id)?.map(|v| v.id),
            now(),
        )
    }

    pub(crate) fn account(&self, data: &Value, at: UnixNanos) -> anyhow::Result<()> {
        let (balances, margins) = reports::balances(data)?;
        let info = data.get("quota").map(|q| {
            nautilus_core::Params::new(
                [("mosaiq_quota".to_string(), q.clone())]
                    .into_iter()
                    .collect(),
            )
        });
        self.events
            .try_emit_account_state(balances, margins, true, at, info)
    }

    pub(crate) async fn lookup(
        &self,
        instrument: Option<InstrumentId>,
        client: Option<ClientOrderId>,
        venue_id: Option<VenueOrderId>,
    ) -> anyhow::Result<Option<OrderStatusReport>> {
        ensure!(
            client.is_some() || venue_id.is_some(),
            "order lookup needs an identifier"
        );
        let key = client.map(|id| self.cloid(id));
        for row in self.http.orders(key.as_deref()).await? {
            if let Some(mut report) = self.order(row)?
                && instrument.is_none_or(|v| report.instrument_id == v)
                && venue_id.is_none_or(|v| report.venue_order_id == v)
            {
                if client.is_some() {
                    report.client_order_id = client;
                }
                return Ok(Some(report));
            }
        }
        Ok(None)
    }

    pub(crate) async fn orders(
        &self,
        cmd: &GenerateOrderStatusReports,
    ) -> anyhow::Result<Vec<OrderStatusReport>> {
        let mut result = Vec::new();
        for row in self.http.orders(None).await? {
            if let Some(report) = self.order(row)?
                && cmd.instrument_id.is_none_or(|v| v == report.instrument_id)
                && cmd.end.is_none_or(|end| report.ts_last <= end)
            {
                result.push(report);
            }
        }
        Ok(result)
    }

    pub(crate) async fn fills(&self, cmd: &GenerateFillReports) -> anyhow::Result<Vec<FillReport>> {
        let end = cmd.end.unwrap_or_else(now);
        let start = cmd.start.unwrap_or_default();
        ensure!(start <= end, "invalid fill range");
        let mut result = Vec::new();
        for row in self.http.fills(start.as_millis(), end.as_millis()).await? {
            let f = self.fill(&row)?;
            if cmd.instrument_id.is_none_or(|v| f.instrument_id == v)
                && cmd.venue_order_id.is_none_or(|v| f.venue_order_id == v)
                && (start..=end).contains(&f.ts_event)
            {
                result.push(f);
            }
        }
        Ok(result)
    }

    pub(crate) async fn positions(
        &self,
        id: Option<InstrumentId>,
    ) -> anyhow::Result<Vec<PositionStatusReport>> {
        let state = self.http.state().await?;
        let rows = state
            .pointer("/userData/positions")
            .and_then(Value::as_array)
            .context("missing positions")?;
        let mut result = Vec::new();
        for row in rows {
            let route = self.config.resolve(row)?;
            if id.is_none_or(|v| v == route.instrument_id) {
                result.push(reports::position(
                    row,
                    route,
                    self.config.account_id,
                    now(),
                )?);
            }
        }
        Ok(result)
    }
}
