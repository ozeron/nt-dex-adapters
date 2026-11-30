//! Trade continuity across reconnects. The node does not replay trades on subscribe, and REST
//! `/info trades` gives the same fill a different `tid`, so fills are matched by content: time,
//! side, price, size and both users, counted with repeats. The transaction hash is left out:
//! REST may send it as null while the node always sends one, and a `TradeTick` does not carry
//! it, so identical fills are interchangeable. A `Mark` keeps, per market, the time of the last
//! published trade and the fills already published at that time. Until the first fill it holds
//! the local subscription time; the first fill moves it to venue time, even backwards, so a
//! clock ahead of the venue cannot hide fills.
//! After a reconnect the stream holds new node trades for `RECOVERY_DELAY`, because REST listed
//! fills 0.8 to 2.6 s after the node sent them. It then reads the latest 300 REST trades,
//! publishes in time order those at or after the mark that were neither published nor held, and
//! releases the held trades. When all 300 rows are at or after the mark, older fills may be
//! missing and `backfill` reports it. Recovered trades keep their REST `tid`. The mark moves only
//! when a whole REST page decodes, so a failed read can be retried. The recovered fills are kept
//! on the mark so a node copy processed after the REST reply is dropped rather than repeated.
//! Held fills persist across reconnects until they are released.

use std::{collections::HashMap, time::Duration};

use nautilus_core::UnixNanos;
use nautilus_model::data::TradeTick;
use rust_decimal::Decimal;

use crate::parse::{TickSpec, WireTrade, info_data};

pub(crate) const RECOVERY_DELAY: Duration = Duration::from_secs(5);
pub(crate) const REST_TRADES: usize = 300;
pub(crate) const RECOVERY_ATTEMPTS: u8 = 3;

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub(crate) struct TradeKey {
    time: u64,
    buy: bool,
    px: Decimal,
    sz: Decimal,
    users: Vec<String>,
}

impl TradeKey {
    pub(crate) fn of(row: &WireTrade<'_>) -> anyhow::Result<Self> {
        Ok(Self {
            time: row.time,
            buy: row.side == "B",
            px: Decimal::from_str_exact(row.px)?,
            sz: Decimal::from_str_exact(row.sz)?,
            users: row.users.iter().map(|user| (*user).to_owned()).collect(),
        })
    }
}

#[derive(Debug, Default)]
pub(crate) struct Mark {
    time: u64,
    anchored: bool,
    at_time: HashMap<TradeKey, u32>,
    recovered: HashMap<TradeKey, u32>,
}

impl Mark {
    pub(crate) fn since(time: u64) -> Self {
        Self {
            time,
            ..Self::default()
        }
    }

    pub(crate) fn take_recovered(&mut self, key: &TradeKey) -> bool {
        match self.recovered.get_mut(key) {
            Some(count) if *count > 0 => {
                *count = count.saturating_sub(1);
                true
            }
            _ => false,
        }
    }

    pub(crate) fn record(&mut self, key: &TradeKey) {
        if !self.anchored || key.time > self.time {
            self.anchored = true;
            self.time = key.time;
            self.at_time.clear();
        }
        if key.time == self.time {
            let count = self.at_time.entry(key.clone()).or_default();
            *count = count.saturating_add(1);
        }
    }
}

#[derive(Debug)]
pub(crate) struct Held {
    pub(crate) key: TradeKey,
    pub(crate) tick: TradeTick,
}

#[derive(Debug)]
pub(crate) struct Backfill {
    pub(crate) trades: Vec<TradeTick>,
    pub(crate) may_miss_after: Option<u64>,
}

pub(crate) fn backfill(
    mark: &mut Mark,
    body: &[u8],
    spec: TickSpec,
    held: &[Held],
    received: UnixNanos,
) -> anyhow::Result<Backfill> {
    let mut rows: Vec<WireTrade> = info_data(body)?;
    anyhow::ensure!(
        rows.iter().all(|row| row.instrument_id == Some(spec.index)),
        "TxFlow REST trades do not all belong to {}",
        spec.id
    );
    rows.sort_by_key(|row| (row.time, row.tid));
    let may_miss_after = rows
        .first()
        .filter(|oldest| rows.len() >= REST_TRADES && oldest.time >= mark.time)
        .map(|_| mark.time);
    let mut skip = mark.at_time.clone();
    for row in held {
        let count = skip.entry(row.key.clone()).or_default();
        *count = count.saturating_add(1);
    }
    let mut found = Vec::new();
    for row in rows.iter().filter(|row| row.time >= mark.time) {
        let key = TradeKey::of(row)?;
        if let Some(count) = skip.get_mut(&key)
            && *count > 0
        {
            *count = count.saturating_sub(1);
            continue;
        }
        found.push((row.tick(spec, received)?, key));
    }
    let mut recovered: HashMap<TradeKey, u32> = HashMap::new();
    for (_, key) in &found {
        mark.record(key);
        let count = recovered.entry(key.clone()).or_default();
        *count = count.saturating_add(1);
    }
    mark.recovered = recovered;
    Ok(Backfill {
        trades: found.into_iter().map(|(tick, _)| tick).collect(),
        may_miss_after,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use anyhow::Context;
    use serde_json::json;

    fn btc() -> anyhow::Result<TickSpec> {
        Ok(TickSpec {
            id: crate::instrument_id("BTC-USDC")?,
            index: 1,
            tick: "0.1".parse().map_err(anyhow::Error::msg)?,
            lot: "0.0001".parse().map_err(anyhow::Error::msg)?,
        })
    }

    fn row(tid: u64, time: u64, px: &str, hash: &str) -> serde_json::Value {
        json!({"coin":"BTC","symbol":"BTC-USDC","instrumentId":1,"side":"B","px":px,"sz":"0.0010",
            "time":time,"hash":hash,"tid":tid,"users":["0xa","0xb"]})
    }

    fn key(time: u64, px: &str, hash: &str) -> anyhow::Result<TradeKey> {
        let node = row(7, time, px, hash).to_string();
        TradeKey::of(&serde_json::from_str(&node)?)
    }

    #[test]
    fn rest_fills_fill_the_outage_without_repeating_published_or_held_trades() -> anyhow::Result<()>
    {
        let spec = btc()?;
        let mut mark = Mark::since(0);
        mark.record(&key(100, "60000.0", "0x1")?);
        let held_key = key(400, "60003.0", "0x4")?;
        let tick = {
            let node = row(9, 400, "60003.0", "0x4").to_string();
            serde_json::from_str::<WireTrade>(&node)?.tick(spec, 0.into())?
        };
        let held = [Held {
            key: held_key,
            tick,
        }];
        let body = json!({"success":true,"code":0,"data":[
            row(5004, 400, "60003.00", "0x4"),
            row(5003, 300, "60002.0", "0x3"),
            row(5002, 100, "60001.0", "0x2"),
            row(5001, 100, "60000.0", "0x1"),
            row(5000, 90, "59999.0", "0x0"),
        ]});
        let out = backfill(
            &mut mark,
            &serde_json::to_vec(&body)?,
            spec,
            &held,
            5.into(),
        )?;
        let ids: Vec<_> = out.trades.iter().map(|t| t.trade_id.to_string()).collect();
        assert_eq!(ids, ["5002", "5003"]);
        assert_eq!(out.may_miss_after, None);
        assert_eq!(mark.time, 300);
        Ok(())
    }

    #[test]
    fn repeated_identical_fills_are_counted_not_collapsed() -> anyhow::Result<()> {
        let spec = btc()?;
        let mut mark = Mark::since(0);
        mark.record(&key(100, "60000.0", "0x1")?);
        let body = json!({"success":true,"code":0,"data":[
            row(5002, 100, "60000.0", "0x1"), row(5001, 100, "60000.0", "0x1")]});
        let out = backfill(&mut mark, &serde_json::to_vec(&body)?, spec, &[], 5.into())?;
        assert_eq!(out.trades.len(), 1);
        Ok(())
    }

    #[test]
    fn a_page_that_fails_to_decode_leaves_the_mark_for_a_retry() -> anyhow::Result<()> {
        let spec = btc()?;
        let mut mark = Mark::since(50);
        let body = json!({"success":true,"code":0,"data":[
            row(5001, 100, "60000.0", "0x1"), row(5002, 200, "60000.05", "0x2")]});
        assert!(backfill(&mut mark, &serde_json::to_vec(&body)?, spec, &[], 5.into()).is_err());
        assert_eq!(mark.time, 50);
        let body = json!({"success":true,"code":0,"data":[
            row(5001, 100, "60000.0", "0x1"), row(5002, 200, "60000.1", "0x2")]});
        let out = backfill(&mut mark, &serde_json::to_vec(&body)?, spec, &[], 5.into())?;
        assert_eq!(out.trades.len(), 2);
        assert!(mark.take_recovered(&key(200, "60000.1", "0x2")?));
        assert!(!mark.take_recovered(&key(200, "60000.1", "0x2")?));
        Ok(())
    }

    #[test]
    fn a_rest_fill_without_a_hash_matches_its_node_copy() -> anyhow::Result<()> {
        let spec = btc()?;
        let mut mark = Mark::since(0);
        mark.record(&key(100, "60000.0", "0x1")?);
        let mut hashless = row(5001, 100, "60000.0", "0x1");
        hashless["hash"] = serde_json::Value::Null;
        let body =
            json!({"success":true,"code":0,"data":[row(5002, 200, "60001.0", "0x2"), hashless]});
        let out = backfill(&mut mark, &serde_json::to_vec(&body)?, spec, &[], 5.into())?;
        let ids: Vec<_> = out.trades.iter().map(|t| t.trade_id.to_string()).collect();
        assert_eq!(ids, ["5002"]);
        Ok(())
    }

    #[test]
    fn the_first_fill_moves_a_local_subscription_mark_to_venue_time() -> anyhow::Result<()> {
        let spec = btc()?;
        let mut mark = Mark::since(105);
        mark.record(&key(100, "60000.0", "0x1")?);
        let body = json!({"success":true,"code":0,"data":[
            row(5002, 104, "60001.0", "0x2"), row(5001, 100, "60000.0", "0x1")]});
        let out = backfill(&mut mark, &serde_json::to_vec(&body)?, spec, &[], 5.into())?;
        let ids: Vec<_> = out.trades.iter().map(|t| t.trade_id.to_string()).collect();
        assert_eq!(ids, ["5002"]);
        Ok(())
    }

    #[test]
    fn a_full_page_starting_at_the_mark_reports_possible_loss() -> anyhow::Result<()> {
        let spec = btc()?;
        let mut mark = Mark::since(0);
        mark.record(&key(1000, "60000.0", "0x9")?);
        let rows: Vec<_> = (0..300_u64)
            .map(|i| row(9000 + i, 1000, "60000.0", "0x9"))
            .collect();
        let body = json!({"success":true,"code":0,"data":rows});
        let out = backfill(&mut mark, &serde_json::to_vec(&body)?, spec, &[], 5.into())?;
        assert_eq!(out.may_miss_after, Some(1000));
        Ok(())
    }

    #[test]
    fn a_full_window_newer_than_the_mark_reports_possible_loss() -> anyhow::Result<()> {
        let spec = btc()?;
        let mut mark = Mark::since(10);
        let rows: Vec<_> = (0..300_u64)
            .map(|i| row(9000 + i, 1000 + i, "60000.0", "0x9"))
            .collect();
        let body = json!({"success":true,"code":0,"data":rows});
        let out = backfill(&mut mark, &serde_json::to_vec(&body)?, spec, &[], 5.into())?;
        assert_eq!(out.may_miss_after, Some(10));
        assert_eq!(out.trades.len(), REST_TRADES);
        let wrong = json!({"success":true,"code":0,"data":[{"instrumentId":2,"coin":"ETH","side":"B",
            "px":"1.0","sz":"1","time":20,"hash":"0x","tid":1}]});
        assert!(backfill(&mut mark, &serde_json::to_vec(&wrong)?, spec, &[], 5.into()).is_err());
        let first = out.trades.first().context("recovered")?;
        assert_eq!(first.trade_id.to_string(), "9000");
        Ok(())
    }
}
