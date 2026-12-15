//! Pure conversions from Mosaiq user-data JSON rows to `NautilusTrader` reports.
//!
//! Inputs are `serde_json::Value` rows from `GET /v1/openOrders`, `GET /v1/userFills`,
//! `GET /v1/clearinghouseState` and the user-data WebSocket topics `orderUpdates`,
//! `userFills` and `clearinghouseState` (`userData` chunk). The caller picks the
//! [`crate::Route`] for the row and resolves the client order ID; every function
//! checks that the row's asset (`a` or `coin`) and `venue` match that route.
//!
//! Decimals arrive as JSON strings or JSON numbers. With `serde_json`'s
//! `arbitrary_precision` a number keeps its literal text, so both parse exactly.
//! Quantities never round: a size with more decimals than the route's size
//! precision is an error. Prices keep every digit, widening the price precision
//! when a row carries more decimals than the route (settlement and takeover fills
//! can be priced at an oracle price). Fees are exact USDC.
//!
//! Order status mapping. `accepted` is `Submitted`: Mosaiq launched the venue send,
//! nothing proves the order rests. `open` and `partially_filled` are `Accepted` or
//! `PartiallyFilled` by `filledSize`. `filled` is `Filled` and needs
//! `filledSize == size`. `cancelled` is `Canceled`. `failed` is `Rejected` with no
//! fill, else `Canceled` with its fills. `uncertain`, `not_on_book`, and any final
//! status while `reconciliationPending` is true give `Ok(None)`: the row asserts no
//! state, so the caller must wait for a later row or reconcile through
//! `openOrders` and `userFills`. An unknown status is an error.
//!
//! Time in force. `GET /v1/openOrders` rows carry `tif`; `orderUpdates` rows do not.
//! Before calling [`order`], the caller may set `row["tif"]` to the original `t`
//! (`"Alo"` or `"Ioc"`) and `row["reduceOnly"]` to the original flag when it placed
//! the order itself. Without `tif`, a limit row that rests (`open` or
//! `partially_filled`) is `Alo`, since Mosaiq rests no other limit order; any other
//! limit row without `tif` is an error. A market order is IOC. Neither source
//! carries `reduceOnly`, so it is false unless the caller sets it.
//!
//! Fill identity. `(venue, fillId)` identifies a fill. The trade ID is
//! `{venue}:{fillId}` when that fits the 36 characters of a `TradeId`, else `~`
//! followed by 35 hex digits of a BLAKE3 hash of venue and fill ID. That covers the
//! long Lighter internal-cross IDs (`xc:{taker}:{maker}:{m|t}`). The commission is
//! `fees.exchange + fees.mosaiq + fees.priority` in USDC. A fill without `fees`
//! (old rows, or a live row whose fees arrive in a later update) reports zero
//! commission; a spot fill (`fees.feeToken`) is an error.
//!
//! Balances. One USDC balance: total is `marginSummary.totalCashUsdc`, free is
//! `withdrawableUsdc` clamped to `[0, total]`, or zero while `withdrawableUsdc` is
//! null because Mosaiq cannot price the account. One account-wide margin entry
//! from `initialMarginUsed` and `maintenanceMarginUsed`. Balance amounts round to
//! the USDC currency precision.

use std::str::FromStr;

use anyhow::{Context, anyhow, bail, ensure};
use nautilus_core::UnixNanos;
use nautilus_model::{
    enums::{LiquiditySide, OrderSide, OrderStatus, OrderType, PositionSide, TimeInForce},
    identifiers::{AccountId, ClientOrderId, TradeId, VenueOrderId},
    reports::{FillReport, OrderStatusReport, PositionStatusReport},
    types::{AccountBalance, Currency, MarginBalance, Money, Price, Quantity},
};
use rust_decimal::Decimal;
use serde_json::Value;

use crate::Route;

const TRADE_ID_MAX: usize = 36;
const HASH_HEX_LEN: usize = 35;
const NANOS_PER_MILLI: u64 = 1_000_000;

pub(crate) fn order(
    row: &Value,
    route: &Route,
    account: AccountId,
    client: Option<ClientOrderId>,
    now: UnixNanos,
) -> anyhow::Result<Option<OrderStatusReport>> {
    check_route(row, route)?;
    let venue_order_id = VenueOrderId::new_checked(str_field(row, "orderId")?)?;
    let status = str_field(row, "status")?;
    let pending = match opt(row, "reconciliationPending") {
        None => false,
        Some(v) => v
            .as_bool()
            .ok_or_else(|| anyhow!("reconciliationPending is not a boolean"))?,
    };

    let quantity = qty(dec_field(row, "size")?, route.size_precision, "size")?;
    let filled = qty(
        dec_field(row, "filledSize")?,
        route.size_precision,
        "filledSize",
    )?;
    ensure!(
        filled <= quantity,
        "filledSize {filled} exceeds size {quantity} on order {venue_order_id}"
    );
    let has_fill = filled.is_positive();

    let order_status = match status {
        "uncertain" | "not_on_book" => return Ok(None),
        "filled" | "cancelled" | "failed" if pending => return Ok(None),
        "accepted" | "open" | "partially_filled" if has_fill => OrderStatus::PartiallyFilled,
        "accepted" => OrderStatus::Submitted,
        "open" | "partially_filled" => OrderStatus::Accepted,
        "filled" => {
            ensure!(
                filled == quantity,
                "order {venue_order_id} is filled with filledSize {filled} below size {quantity}"
            );
            OrderStatus::Filled
        }
        "cancelled" => OrderStatus::Canceled,
        "failed" if has_fill => OrderStatus::Canceled,
        "failed" => OrderStatus::Rejected,
        other => bail!("unknown order status {other:?} on order {venue_order_id}"),
    };
    let price = match opt(row, "p").or_else(|| opt(row, "price")) {
        Some(v) => Some(px(dec(v, "price")?, route.price_precision)?),
        None => None,
    };
    let (order_type, time_in_force, post_only) =
        kind(row, status, price.is_some()).with_context(|| format!("order {venue_order_id}"))?;
    let reduce_only = match opt(row, "reduceOnly") {
        None => false,
        Some(v) => v
            .as_bool()
            .ok_or_else(|| anyhow!("reduceOnly is not a boolean"))?,
    };

    let mut report = OrderStatusReport::new(
        account,
        route.instrument_id,
        client,
        venue_order_id,
        Some(side(row)?),
        order_type,
        time_in_force,
        order_status,
        quantity,
        filled,
        ms_field(row, "createdAtMs")?,
        ms_field(row, "updatedAtMs")?,
        now,
        None,
    )
    .with_post_only(post_only)
    .with_reduce_only(reduce_only);
    if let Some(price) = price {
        report = report.with_price(price);
    }
    if let Some(v) = opt(row, "avgFillPrice") {
        report = report.with_avg_px(dec(v, "avgFillPrice")?);
    }
    if matches!(order_status, OrderStatus::Canceled | OrderStatus::Rejected)
        && let Some(reason) = end_reason(row)?
    {
        report = report.with_cancel_reason(reason);
    }
    Ok(Some(report))
}

pub(crate) fn fill(
    row: &Value,
    route: &Route,
    account: AccountId,
    client: Option<ClientOrderId>,
    now: UnixNanos,
) -> anyhow::Result<FillReport> {
    check_route(row, route)?;
    let fill_id = str_field(row, "fillId")?;
    let liquidity_side = match str_field(row, "liquidityRole")? {
        "maker" => LiquiditySide::Maker,
        "taker" => LiquiditySide::Taker,
        other => bail!("unknown liquidityRole {other:?} on fill {fill_id}"),
    };
    let size = qty(dec_field(row, "size")?, route.size_precision, "size")?;
    let price = px(dec_field(row, "price")?, route.price_precision)?;
    ensure!(
        size.is_positive() && price.as_decimal() > Decimal::ZERO,
        "nonpositive fill size or price"
    );
    Ok(FillReport::new(
        account,
        route.instrument_id,
        VenueOrderId::new_checked(str_field(row, "orderId")?)?,
        trade_id(&route.venue, fill_id)?,
        side(row)?,
        size,
        price,
        commission(row)?,
        liquidity_side,
        client,
        None,
        ms_field(row, "createdAtMs")?,
        now,
        None,
    ))
}

pub(crate) fn position(
    row: &Value,
    route: &Route,
    account: AccountId,
    now: UnixNanos,
) -> anyhow::Result<PositionStatusReport> {
    check_route(row, route)?;
    let szi = dec_field(row, "szi")?;
    let side = if szi.is_zero() {
        PositionSide::Flat
    } else if szi.is_sign_positive() {
        PositionSide::Long
    } else {
        PositionSide::Short
    };
    let quantity = qty(szi.abs(), route.size_precision, "szi")?;
    let avg_px_open = match (side, opt(row, "entryPx")) {
        (PositionSide::Flat, _) | (_, None) => None,
        (_, Some(v)) => Some(dec(v, "entryPx")?),
    };
    let report = PositionStatusReport::new(
        account,
        route.instrument_id,
        side,
        quantity,
        now,
        now,
        None,
        None,
        avg_px_open,
    );
    Ok(if avg_px_open.is_some() {
        report.with_avg_px_open_precision(route.price_precision)
    } else {
        report
    })
}

pub(crate) fn balances(
    user_data: &Value,
) -> anyhow::Result<(Vec<AccountBalance>, Vec<MarginBalance>)> {
    if let Some(kind) = opt_str(user_data, "type")? {
        ensure!(
            kind == "userData",
            "expected a userData chunk, got {kind:?}"
        );
    }
    let summary = field(user_data, "marginSummary")?;
    let usdc = Currency::USDC();
    let total = dec_field(summary, "totalCashUsdc")?;
    let free = match opt(user_data, "withdrawableUsdc") {
        Some(v) => dec(v, "withdrawableUsdc")?,
        None => Decimal::ZERO,
    };
    let balance = AccountBalance::from_total_and_free(total, free, usdc)?;
    let margin = MarginBalance::new_checked(
        Money::from_decimal(dec_field(summary, "initialMarginUsed")?, usdc)?,
        Money::from_decimal(dec_field(summary, "maintenanceMarginUsed")?, usdc)?,
        None,
    )?;
    Ok((vec![balance], vec![margin]))
}

fn kind(row: &Value, status: &str, priced: bool) -> anyhow::Result<(OrderType, TimeInForce, bool)> {
    let slippage = opt(row, "slippage").is_some();
    match (opt_str(row, "orderKind")?, priced, slippage) {
        (Some("market") | None, false, true) => {
            return Ok((OrderType::Market, TimeInForce::Ioc, false));
        }
        (Some("limit") | None, true, false) => {}
        (kind, _, _) => bail!("orderKind {kind:?} with price {priced} and slippage {slippage}"),
    }
    let (tif, post_only) = match opt_str(row, "tif")? {
        Some("Alo") => (TimeInForce::Gtc, true),
        Some("Ioc") => (TimeInForce::Ioc, false),
        Some(other) => bail!("unknown tif {other:?}"),
        None if matches!(status, "open" | "partially_filled") => (TimeInForce::Gtc, true),
        None => bail!(
            "limit order with status {status} has no tif; set row[\"tif\"] from the placement"
        ),
    };
    Ok((OrderType::Limit, tif, post_only))
}

fn check_route(row: &Value, route: &Route) -> anyhow::Result<()> {
    let asset = match opt(row, "a") {
        Some(_) => str_field(row, "a")?,
        None => str_field(row, "coin")?,
    };
    let venue = str_field(row, "venue")?;
    ensure!(
        asset == route.asset && venue == route.venue,
        "row {asset}@{venue} does not match route {}@{}",
        route.asset,
        route.venue
    );
    Ok(())
}

fn side(row: &Value) -> anyhow::Result<OrderSide> {
    match str_field(row, "b")? {
        "buy" => Ok(OrderSide::Buy),
        "sell" => Ok(OrderSide::Sell),
        other => bail!("unknown side {other:?}"),
    }
}

fn end_reason(row: &Value) -> anyhow::Result<Option<String>> {
    if let Some(failure) = opt(row, "failure") {
        let detail = str_field(failure, "detail")?;
        return Ok(Some(match opt_str(failure, "reason")? {
            Some(reason) if !reason.is_empty() => format!("{detail}: {reason}"),
            _ => detail.to_owned(),
        }));
    }
    if let Some(cause) = opt_str(row, "cancelCause")? {
        return Ok(Some(cause.to_owned()));
    }
    Ok(opt(row, "neverOnVenue")
        .and_then(Value::as_bool)
        .filter(|never| *never)
        .map(|_| "never_on_venue".to_owned()))
}

fn commission(row: &Value) -> anyhow::Result<Money> {
    let usdc = Currency::USDC();
    let Some(fees) = opt(row, "fees") else {
        return Ok(Money::zero(usdc));
    };
    ensure!(
        opt(fees, "feeToken").is_none(),
        "fill has a spot fee token; only perp fills are supported"
    );
    let mut total = dec_field(fees, "exchange")?;
    for key in ["mosaiq", "priority"] {
        if let Some(v) = opt(fees, key) {
            total = total
                .checked_add(dec(v, key)?)
                .ok_or_else(|| anyhow!("fee sum overflows"))?;
        }
    }
    Ok(Money::from_decimal_exact(total, usdc)?)
}

fn trade_id(venue: &str, fill_id: &str) -> anyhow::Result<TradeId> {
    ensure!(!fill_id.is_empty(), "empty fillId");
    let plain = format!("{venue}:{fill_id}");
    if plain.len() <= TRADE_ID_MAX && plain.bytes().all(|b| b.is_ascii_graphic()) {
        return Ok(TradeId::new_checked(plain)?);
    }
    let mut hasher = blake3::Hasher::new();
    hasher.update(venue.as_bytes());
    hasher.update(&[0]);
    hasher.update(fill_id.as_bytes());
    let hex = hasher.finalize().to_hex();
    let digest = hex
        .get(..HASH_HEX_LEN)
        .ok_or_else(|| anyhow!("short BLAKE3 digest"))?;
    Ok(TradeId::new_checked(format!("~{digest}"))?)
}

fn qty(value: Decimal, precision: u8, name: &str) -> anyhow::Result<Quantity> {
    ensure!(!value.is_sign_negative(), "{name} {value} is negative");
    ensure!(
        value.normalize().scale() <= u32::from(precision),
        "{name} {value} has more than {precision} decimals"
    );
    Ok(Quantity::from_decimal_dp(value, precision)?)
}

fn px(value: Decimal, precision: u8) -> anyhow::Result<Price> {
    let scale = u8::try_from(value.normalize().scale()).context("price scale")?;
    Ok(Price::from_decimal_dp(value, precision.max(scale))?)
}

fn dec(value: &Value, name: &str) -> anyhow::Result<Decimal> {
    let text = match value {
        Value::String(s) => s.clone(),
        Value::Number(n) => n.to_string(),
        other => bail!("{name} is not a decimal: {other}"),
    };
    ensure!(
        !text.is_empty()
            && text
                .bytes()
                .all(|b| b.is_ascii_digit() || b".-+eE".contains(&b)),
        "{name} {text:?} is not a decimal"
    );
    let parsed = if text.contains(['e', 'E']) {
        Decimal::from_scientific(&text)
    } else {
        Decimal::from_str_exact(&text)
    };
    parsed.with_context(|| format!("{name} {text:?} is not an exact decimal"))
}

fn dec_field(row: &Value, key: &str) -> anyhow::Result<Decimal> {
    dec(field(row, key)?, key)
}

fn ms_field(row: &Value, key: &str) -> anyhow::Result<UnixNanos> {
    let value = field(row, key)?;
    let ms = match value {
        Value::String(s) => u64::from_str(s).ok(),
        _ => value.as_u64(),
    }
    .ok_or_else(|| anyhow!("{key} is not a millisecond timestamp: {value}"))?;
    ms.checked_mul(NANOS_PER_MILLI)
        .map(UnixNanos::from)
        .ok_or_else(|| anyhow!("{key} {ms} overflows nanoseconds"))
}

fn opt<'a>(row: &'a Value, key: &str) -> Option<&'a Value> {
    row.get(key).filter(|v| !v.is_null())
}

fn opt_str<'a>(row: &'a Value, key: &str) -> anyhow::Result<Option<&'a str>> {
    opt(row, key)
        .map(|v| v.as_str().ok_or_else(|| anyhow!("{key} is not a string")))
        .transpose()
}

fn field<'a>(row: &'a Value, key: &str) -> anyhow::Result<&'a Value> {
    opt(row, key).ok_or_else(|| anyhow!("missing {key}"))
}

fn str_field<'a>(row: &'a Value, key: &str) -> anyhow::Result<&'a str> {
    field(row, key)?
        .as_str()
        .ok_or_else(|| anyhow!("{key} is not a string"))
}

#[cfg(test)]
mod tests {
    use nautilus_model::identifiers::InstrumentId;
    use serde_json::json;

    use super::*;

    fn route() -> Route {
        Route {
            instrument_id: InstrumentId::from("BTC-USDC-PERP-LIGHTER.MOSAIQ"),
            venue: "lighter".to_owned(),
            asset: "BTC".to_owned(),
            venue_symbol: "BTC".to_owned(),
            price_precision: 1,
            size_precision: 5,
        }
    }

    fn account() -> AccountId {
        AccountId::from("MOSAIQ-001")
    }

    fn now() -> UnixNanos {
        UnixNanos::from(1_780_000_000_500_000_000_u64)
    }

    fn rest_open() -> Value {
        json!({
            "orderId": "8f20b2e6-8b7a-4a0b-bf3d-6fb70c622f76",
            "cloid": "0x00000000000000000000000000000002",
            "a": "BTC", "venue": "lighter", "b": "buy",
            "orderKind": "limit", "status": "open",
            "size": "1", "filledSize": "0", "remainingSize": "1",
            "p": "65000", "tif": "Alo",
            "createdAtMs": 1_780_000_000_000_u64, "updatedAtMs": 1_780_000_000_100_u64
        })
    }

    fn ws(status: &str, filled: &str) -> Value {
        json!({
            "orderId": "0b0f9c0e-6d4e-4a1b-9f37-2c5d8e1a4b02",
            "cloid": "0x00000000000000000000000000000002",
            "a": "BTC", "venue": "lighter", "b": "sell",
            "status": status, "size": "0.5", "price": "64000.5",
            "filledSize": filled, "reconciliationPending": false,
            "createdAtMs": 1_788_646_148_000_u64, "updatedAtMs": 1_788_646_149_400_u64
        })
    }

    fn run(row: &Value) -> anyhow::Result<Option<OrderStatusReport>> {
        order(row, &route(), account(), None, now())
    }

    fn status(row: &Value) -> Option<OrderStatus> {
        run(row).ok().flatten().map(|r| r.order_status)
    }

    #[test]
    fn rest_open_alo_is_accepted_post_only_gtc() -> anyhow::Result<()> {
        let client = ClientOrderId::from("O-1");
        let r = order(&rest_open(), &route(), account(), Some(client), now())?
            .ok_or_else(|| anyhow!("no report"))?;
        assert_eq!(r.order_status, OrderStatus::Accepted);
        assert_eq!(r.order_type, OrderType::Limit);
        assert_eq!(r.time_in_force, TimeInForce::Gtc);
        assert!(r.post_only);
        assert!(!r.reduce_only);
        assert_eq!(r.client_order_id, Some(client));
        assert_eq!(
            r.venue_order_id.as_str(),
            "8f20b2e6-8b7a-4a0b-bf3d-6fb70c622f76"
        );
        assert_eq!(r.price, Some(Price::from("65000.0")));
        assert_eq!(r.quantity, Quantity::from("1.00000"));
        assert_eq!(
            r.ts_accepted,
            UnixNanos::from(1_780_000_000_000_000_000_u64)
        );
        assert_eq!(r.ts_last, UnixNanos::from(1_780_000_000_100_000_000_u64));
        assert_eq!(r.ts_init, now());
        Ok(())
    }

    #[test]
    fn status_mapping_is_conservative() {
        assert_eq!(status(&ws("open", "0")), Some(OrderStatus::Accepted));
        assert_eq!(
            status(&ws("open", "0.1")),
            Some(OrderStatus::PartiallyFilled)
        );
        assert_eq!(
            status(&ws("partially_filled", "0.1")),
            Some(OrderStatus::PartiallyFilled)
        );
        let mut filled = ws("filled", "0.5");
        filled["tif"] = json!("Ioc");
        assert_eq!(status(&filled), Some(OrderStatus::Filled));
        assert!(run(&ws("filled", "0.5")).is_err());
        assert!(run(&ws("uncertain", "0")).is_ok_and(|r| r.is_none()));
        assert!(run(&ws("not_on_book", "0.1")).is_ok_and(|r| r.is_none()));
        assert!(run(&ws("filled", "0.4")).is_err());
        assert!(run(&ws("open", "0.6")).is_err());
        assert!(run(&ws("expired", "0")).is_err());
    }

    #[test]
    fn accepted_is_submitted_not_resting() {
        let mut row = ws("accepted", "0");
        row["tif"] = json!("Ioc");
        assert_eq!(status(&row), Some(OrderStatus::Submitted));
    }

    #[test]
    fn pending_rows_never_report_a_final_status() {
        for s in ["filled", "cancelled", "failed"] {
            let mut row = ws(s, "0.5");
            row["reconciliationPending"] = json!(true);
            row["tif"] = json!("Alo");
            assert!(run(&row).is_ok_and(|r| r.is_none()), "{s}");
        }
        let mut row = ws("open", "0");
        row["reconciliationPending"] = json!(true);
        assert_eq!(status(&row), Some(OrderStatus::Accepted));
    }

    #[test]
    fn ws_limit_without_tif_needs_augmentation_unless_resting() -> anyhow::Result<()> {
        let r = run(&ws("open", "0"))?.ok_or_else(|| anyhow!("no report"))?;
        assert_eq!((r.time_in_force, r.post_only), (TimeInForce::Gtc, true));
        assert!(run(&ws("cancelled", "0")).is_err());
        let mut row = ws("cancelled", "0.1");
        row["tif"] = json!("Ioc");
        row["reduceOnly"] = json!(true);
        let r = run(&row)?.ok_or_else(|| anyhow!("no report"))?;
        assert_eq!(r.order_status, OrderStatus::Canceled);
        assert_eq!(
            (r.time_in_force, r.post_only, r.reduce_only),
            (TimeInForce::Ioc, false, true)
        );
        Ok(())
    }

    #[test]
    fn market_order_is_ioc_without_price() -> anyhow::Result<()> {
        let mut row = ws("failed", "0");
        row.as_object_mut().map(|o| o.remove("price"));
        row["slippage"] = json!("0.01");
        row["failure"] = json!({
            "code": "temporarily_unavailable", "detail": "execution_price_unavailable",
            "reason": "no fresh venue price"
        });
        let r = run(&row)?.ok_or_else(|| anyhow!("no report"))?;
        assert_eq!(r.order_type, OrderType::Market);
        assert_eq!(r.time_in_force, TimeInForce::Ioc);
        assert_eq!(r.order_status, OrderStatus::Rejected);
        assert_eq!(r.price, None);
        assert_eq!(
            r.cancel_reason.as_deref(),
            Some("execution_price_unavailable: no fresh venue price")
        );
        Ok(())
    }

    #[test]
    fn failed_with_fills_is_canceled_keeping_fills() -> anyhow::Result<()> {
        let mut row = ws("failed", "0.2");
        row["tif"] = json!("Ioc");
        row["avgFillPrice"] = json!("64000.25");
        let r = run(&row)?.ok_or_else(|| anyhow!("no report"))?;
        assert_eq!(r.order_status, OrderStatus::Canceled);
        assert_eq!(r.filled_qty, Quantity::from("0.20000"));
        assert_eq!(r.avg_px, Some(Decimal::from_str("64000.25")?));
        Ok(())
    }

    #[test]
    fn cancel_reason_uses_cause_or_never_on_venue() -> anyhow::Result<()> {
        let mut row = ws("cancelled", "0");
        row["tif"] = json!("Alo");
        row["cancelCause"] = json!("liquidation");
        let r = run(&row)?.ok_or_else(|| anyhow!("no report"))?;
        assert_eq!(r.cancel_reason.as_deref(), Some("liquidation"));
        row.as_object_mut().map(|o| o.remove("cancelCause"));
        row["neverOnVenue"] = json!(true);
        let r = run(&row)?.ok_or_else(|| anyhow!("no report"))?;
        assert_eq!(r.cancel_reason.as_deref(), Some("never_on_venue"));
        Ok(())
    }

    #[test]
    fn route_mismatch_and_inconsistent_kind_are_errors() {
        let mut row = rest_open();
        row["venue"] = json!("hyperliquid");
        assert!(run(&row).is_err());
        let mut row = rest_open();
        row["a"] = json!("ETH");
        assert!(run(&row).is_err());
        let mut row = rest_open();
        row["slippage"] = json!("0.01");
        assert!(run(&row).is_err());
        let mut row = rest_open();
        row["orderKind"] = json!("market");
        assert!(run(&row).is_err());
    }

    #[test]
    fn quantities_never_round() {
        let mut row = rest_open();
        row["size"] = json!("1.000001");
        assert!(run(&row).is_err());
        row["size"] = json!("1.000010000");
        assert!(run(&row).is_ok());
        row["size"] = json!("-1");
        assert!(run(&row).is_err());
    }

    #[test]
    fn decimals_accept_strings_numbers_and_exponents() -> anyhow::Result<()> {
        let v: Value =
            serde_json::from_str(r#"{"a":"0.1","b":0.1,"c":1e-7,"d":12345678901234567.5}"#)?;
        assert_eq!(dec(&v["a"], "a")?, Decimal::from_str("0.1")?);
        assert_eq!(dec(&v["b"], "b")?, Decimal::from_str("0.1")?);
        assert_eq!(dec(&v["c"], "c")?, Decimal::from_str("0.0000001")?);
        assert_eq!(
            dec(&v["d"], "d")?,
            Decimal::from_str("12345678901234567.5")?
        );
        assert!(dec(&json!(true), "x").is_err());
        assert!(dec(&json!("1_0"), "x").is_err());
        Ok(())
    }

    fn fill_row() -> Value {
        json!({
            "fillId": "123456",
            "orderId": "2a4d4983-9057-4da9-bcd7-0aa0e4185bb0",
            "cloid": "0x00000000000000000000000000000001",
            "a": "BTC", "venue": "lighter", "b": "buy",
            "size": "0.01", "price": "65000", "liquidityRole": "maker",
            "fees": { "exchange": "0.0234", "mosaiq": "0", "priority": "0.000000001" },
            "createdAtMs": 1_780_000_100_000_u64
        })
    }

    #[test]
    fn fill_maps_fields_and_exact_fees() -> anyhow::Result<()> {
        let f = fill(&fill_row(), &route(), account(), None, now())?;
        assert_eq!(f.trade_id.as_str(), "lighter:123456");
        assert_eq!(
            f.venue_order_id.as_str(),
            "2a4d4983-9057-4da9-bcd7-0aa0e4185bb0"
        );
        assert_eq!(f.order_side, OrderSide::Buy);
        assert_eq!(f.liquidity_side, LiquiditySide::Maker);
        assert_eq!(f.last_qty, Quantity::from("0.01000"));
        assert_eq!(f.last_px, Price::from("65000.0"));
        assert_eq!(f.commission.as_decimal(), Decimal::from_str("0.023400001")?);
        assert_eq!(f.commission.currency, Currency::USDC());
        assert_eq!(f.ts_event, UnixNanos::from(1_780_000_100_000_000_000_u64));
        Ok(())
    }

    #[test]
    fn nonpositive_fills_are_errors() {
        for (field, value) in [("size", "0"), ("price", "-1")] {
            let mut row = fill_row();
            row[field] = json!(value);
            assert!(fill(&row, &route(), account(), None, now()).is_err());
        }
    }

    #[test]
    fn fill_ids_are_scoped_per_venue_and_hash_long_ids() -> anyhow::Result<()> {
        let xc = "xc:0192a3b4-7c1e-7e10-9d52-2f4b0a0c9a01:0192a3b4-7c1e-7e10-9d52-2f4b0a0c9a02:m";
        let a = trade_id("lighter", xc)?;
        assert_eq!(a.as_str().len(), TRADE_ID_MAX);
        assert!(a.as_str().starts_with('~'));
        assert_eq!(a, trade_id("lighter", xc)?);
        assert_ne!(a, trade_id("lighter", &xc.replace(":m", ":t"))?);
        assert_ne!(a, trade_id("lighter:robinhood", xc)?);
        assert_ne!(trade_id("lighter", "1")?, trade_id("hyperliquid", "1")?);
        assert!(trade_id("lighter", "").is_err());
        Ok(())
    }

    #[test]
    fn fill_without_fees_is_zero_and_spot_fees_fail() -> anyhow::Result<()> {
        let mut row = fill_row();
        row.as_object_mut().map(|o| o.remove("fees"));
        let f = fill(&row, &route(), account(), None, now())?;
        assert!(f.commission.is_zero());
        row["fees"] = json!({ "exchange": "0.000196", "feeToken": "HYPE", "mosaiq": "0" });
        assert!(fill(&row, &route(), account(), None, now()).is_err());
        Ok(())
    }

    #[test]
    fn settlement_fill_keeps_off_tick_price() -> anyhow::Result<()> {
        let mut row = fill_row();
        row["fillId"] = json!("ls:5d1e7a52-6c43-8f0e-9a4b-2f11d0c3b7e8");
        row["price"] = json!("775.4213");
        let f = fill(&row, &route(), account(), None, now())?;
        assert_eq!(f.last_px.as_decimal(), Decimal::from_str("775.4213")?);
        assert_eq!(f.last_px.precision, 4);
        row["size"] = json!("0.000001");
        assert!(fill(&row, &route(), account(), None, now()).is_err());
        Ok(())
    }

    #[test]
    fn positions_from_json_numbers() -> anyhow::Result<()> {
        let row: Value = serde_json::from_str(
            r#"{"coin":"BTC","venue":"lighter","entryPx":64000.0,"szi":-0.5,
                "positionValue":32500,"unrealizedPnl":500,"unrealizedFunding":0}"#,
        )?;
        let p = position(&row, &route(), account(), now())?;
        assert_eq!(p.position_side, PositionSide::Short);
        assert_eq!(p.quantity, Quantity::from("0.50000"));
        assert_eq!(p.signed_decimal_qty, Decimal::from_str("-0.5")?);
        assert_eq!(p.avg_px_open, Some(Decimal::from(64_000)));
        assert_eq!(p.avg_px_open_precision, Some(1));
        let flat = json!({"coin":"BTC","venue":"lighter","entryPx":0,"szi":0});
        let p = position(&flat, &route(), account(), now())?;
        assert_eq!(p.position_side, PositionSide::Flat);
        assert_eq!(p.avg_px_open, None);
        let wrong = json!({"coin":"BTC","venue":"hyperliquid","entryPx":1,"szi":1});
        assert!(position(&wrong, &route(), account(), now()).is_err());
        let fine = json!({"coin":"BTC","venue":"lighter","entryPx":1,"szi":0.000_001});
        assert!(position(&fine, &route(), account(), now()).is_err());
        Ok(())
    }

    #[test]
    fn balances_from_user_data() -> anyhow::Result<()> {
        let user: Value = serde_json::from_str(
            r#"{"type":"userData","messageType":"snapshot","user":"0x1",
                "positions":[],"marginSummary":{"accountValue":10500.0,"totalCashUsdc":10000.0,
                "availableFunds":8657.6,"excessLiquidity":10093.75,"initialMarginUsed":1842.4,
                "maintenanceMarginUsed":406.25,"grossNotional":32500.0,"cushion":0.9613,
                "leverage":3.095},"withdrawableUsdc":"8657.6","liquidation":null}"#,
        )?;
        let (b, m) = balances(&user)?;
        let [b] = b.as_slice() else {
            bail!("one balance")
        };
        assert_eq!(b.total.as_decimal(), Decimal::from(10_000));
        assert_eq!(b.free.as_decimal(), Decimal::from_str("8657.6")?);
        assert_eq!(b.locked.as_decimal(), Decimal::from_str("1342.4")?);
        let [m] = m.as_slice() else {
            bail!("one margin")
        };
        assert_eq!(m.initial.as_decimal(), Decimal::from_str("1842.4")?);
        assert_eq!(m.maintenance.as_decimal(), Decimal::from_str("406.25")?);
        assert_eq!(m.instrument_id, None);

        let mut unpriced = user.clone();
        unpriced["withdrawableUsdc"] = Value::Null;
        let (b, _) = balances(&unpriced)?;
        assert!(b.first().is_some_and(|b| b.free.is_zero()));

        let mut chunk = user;
        chunk["type"] = json!("marketData");
        assert!(balances(&chunk).is_err());
        Ok(())
    }
}
