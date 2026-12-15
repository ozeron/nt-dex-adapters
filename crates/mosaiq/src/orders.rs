//! Pure translation of Nautilus orders into one Mosaiq write item.
//!
//! [`place`], [`modify`] and [`cancel`] each return the single inner item of
//! `orders[]`. The caller wraps it as `{type, orders: [item]}`, owns the wire,
//! maps the client order id to `cloid`, and turns answers into events. Nothing
//! here touches the network or a clock.
//!
//! Routes cover core perps only: venue `hyperliquid` (no `hyperliquid:<dex>`)
//! and venue `lighter` (no `lighter:robinhood`). `state` is `data` of
//! `GET /v1/clearinghouseState`. Every check reads the exact venue row of
//! `assetData.universe[name = asset].venues[venue = venue]`, never the loose
//! asset-level envelope. The row must match `venueSymbol`, `instrumentType`
//! `perp`, and the route's size and price decimals.
//!
//! Admission follows the documented order rules, so a refusal happens here
//! before the wire:
//!
//! * Lifecycle `trading` takes every order, `reduce_only` takes reduce-only
//!   orders, and every other or unknown state takes none. A venue that is not
//!   `online` takes nothing. A venue `recovering` takes nothing, and a `halted`
//!   one takes reduce-only orders. An account under liquidation takes no place
//!   or modify.
//! * A limit order is post-only `Gtc` (sent as `Alo`) or plain `Ioc` (sent as
//!   `Ioc`). Mosaiq has no resting non-post-only limit, so a plain `Gtc` is
//!   refused, as are `Fok`, `Gtd`, `Day` and the auction forces. A Lighter
//!   `Alo` sent without `expiresInMs` lives at most 30 days on the venue.
//! * A market order is a bounded IOC and needs an explicit slippage fraction in
//!   `(0, 0.5]`. Its time in force is `Ioc` or `Gtc`; the remainder never
//!   rests. The slippage argument is ignored for limit orders.
//! * `reduceOnly` and `Alo` need `supportsReduceOnly` and `supportsPostOnly` on
//!   the venue row.
//! * Prices and sizes are never rounded. A value off `tickSize`,
//!   `sizeIncrement`, `priceDecimals` or `sizeDecimals` is refused, as is a
//!   size outside `minBaseAmount`/`maxBaseAmount`. A limit notional above
//!   `maxLimitNotional` is refused. A limit notional below `minNotional` is
//!   refused except for a reduce-only `Ioc`, which Mosaiq may close as dust.
//!   Market notional is left to Mosaiq, which prices it at send time.
//! * Stops, triggers, emulation, contingencies (OCO, OTO, OUO, parent and
//!   linked ids), quote quantities, display quantities and expire times are
//!   refused.
//!
//! A place takes an order still local or in flight (`Initialized`,
//! `Released`, `Submitted`). A modify takes only a resting post-only `Gtc`
//! limit the venue acknowledged (`Accepted`, `PartiallyFilled`,
//! `PendingUpdate`), keeps side and time in force, and always sends both `p`
//! and `s`. The new quantity is the Nautilus total, filled part included, and
//! must exceed `filled_qty`. Its `s` follows each venue's own modify:
//! Hyperliquid replaces the order, so `s` is the total minus `filled_qty`, the
//! size that rests from now on; Lighter keeps the order, so `s` is the total.
//! A fill that lands on Hyperliquid while the modify is in flight adds to the
//! filled size and the new order still rests at `s`. The minimum notional
//! applies to `s × p` on both venues, because Hyperliquid cancels an order
//! whose modify falls below it.
//!
//! A cancel names the venue and `cloid` only; `fastCancel` is the caller's.

use anyhow::{Context, Result, bail, ensure};
use nautilus_model::{
    enums::{OrderSide, OrderStatus, OrderType, TimeInForce},
    instruments::{Instrument, InstrumentAny},
    orders::{Order, OrderAny},
    types::{Price, Quantity},
};
use rust_decimal::Decimal;
use serde_json::{Map, Value, json};

use crate::Route;

const HYPERLIQUID: &str = "hyperliquid";
const LIGHTER: &str = "lighter";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Venue {
    Hyperliquid,
    Lighter,
}

#[derive(Debug, Copy, Clone)]
pub(crate) struct Market {
    size_decimals: u32,
    size_increment: Option<Decimal>,
    price_decimals: Option<u32>,
    tick_size: Option<Decimal>,
    min_base: Option<Decimal>,
    max_base: Option<Decimal>,
    min_notional: Option<Decimal>,
    max_limit_notional: Option<Decimal>,
    supports_reduce_only: bool,
    supports_post_only: bool,
    reduce_only_only: bool,
}

impl Market {
    pub(crate) fn paper(instrument: &InstrumentAny) -> Self {
        Self {
            size_decimals: instrument.size_precision().into(),
            size_increment: Some(instrument.size_increment().as_decimal()),
            price_decimals: Some(instrument.price_precision().into()),
            tick_size: Some(instrument.price_increment().as_decimal()),
            min_base: instrument.min_quantity().map(|q| q.as_decimal()),
            max_base: instrument.max_quantity().map(|q| q.as_decimal()),
            min_notional: instrument.min_notional().map(|n| n.as_decimal()),
            max_limit_notional: instrument.max_notional().map(|n| n.as_decimal()),
            supports_reduce_only: false,
            supports_post_only: true,
            reduce_only_only: false,
        }
    }
}

pub(crate) fn place(
    route: &Route,
    state: &Value,
    order: &OrderAny,
    cloid: &str,
    slippage: Option<Decimal>,
) -> Result<Value> {
    place_item(route, market(route, state)?, order, cloid, slippage)
}

pub(crate) fn place_item(
    route: &Route,
    market: Market,
    order: &OrderAny,
    cloid: &str,
    slippage: Option<Decimal>,
) -> Result<Value> {
    venue(route)?;
    check_cloid(cloid)?;
    check_instrument(route, order)?;
    ensure!(
        matches!(
            order.status(),
            OrderStatus::Initialized | OrderStatus::Released | OrderStatus::Submitted
        ),
        "cannot place order in status {}",
        order.status()
    );
    check_plain(order)?;
    let reduce_only = order.is_reduce_only();
    check_reduce_only(route, &market, reduce_only)?;

    let size = order.quantity().as_decimal();
    check_size(&market, size)?;

    let mut item = Map::new();
    item.insert("a".into(), json!(route.asset));
    item.insert("b".into(), json!(side(order.order_side())));
    item.insert("s".into(), json!(plain(size)));

    match order.order_type() {
        OrderType::Limit => {
            let price = order
                .price()
                .context("limit order has no price")?
                .as_decimal();
            check_price(&market, price)?;
            let tif = limit_tif(order.time_in_force(), order.is_post_only())?;
            if tif == "Alo" {
                ensure!(
                    market.supports_post_only,
                    "{} on {} does not support post-only orders",
                    route.asset,
                    route.venue
                );
            }
            let enforce_min = !(reduce_only && tif == "Ioc");
            check_limit_notional(&market, price, size, enforce_min)?;
            item.insert("p".into(), json!(plain(price)));
            item.insert("t".into(), json!(tif));
        }
        OrderType::Market => {
            ensure!(
                matches!(order.time_in_force(), TimeInForce::Ioc | TimeInForce::Gtc),
                "market order time in force {} is unsupported; use IOC or GTC",
                order.time_in_force()
            );
            let slippage = slippage.context("market order needs an explicit slippage cap")?;
            ensure!(
                slippage > Decimal::ZERO && slippage <= Decimal::new(5, 1),
                "slippage {slippage} is outside (0, 0.5]"
            );
            item.insert("slippage".into(), json!(plain(slippage)));
        }
        other => bail!("order type {other} is unsupported; use LIMIT or MARKET"),
    }

    item.insert("venue".into(), json!(route.venue));
    item.insert("c".into(), json!(cloid));
    if reduce_only {
        item.insert("reduceOnly".into(), json!(true));
    }
    Ok(Value::Object(item))
}

pub(crate) fn modify(
    route: &Route,
    state: &Value,
    order: &OrderAny,
    cloid: &str,
    quantity: Option<Quantity>,
    price: Option<Price>,
) -> Result<Value> {
    modify_item(route, market(route, state)?, order, cloid, quantity, price)
}

pub(crate) fn modify_item(
    route: &Route,
    market: Market,
    order: &OrderAny,
    cloid: &str,
    quantity: Option<Quantity>,
    price: Option<Price>,
) -> Result<Value> {
    let venue = venue(route)?;
    check_cloid(cloid)?;
    check_instrument(route, order)?;
    ensure!(
        order.order_type() == OrderType::Limit,
        "cannot modify a {} order",
        order.order_type()
    );
    ensure!(
        order.time_in_force() == TimeInForce::Gtc && order.is_post_only(),
        "only a resting post-only GTC order can be modified"
    );
    ensure!(
        matches!(
            order.status(),
            OrderStatus::Accepted | OrderStatus::PartiallyFilled | OrderStatus::PendingUpdate
        ),
        "cannot modify order in status {}",
        order.status()
    );
    check_reduce_only(route, &market, order.is_reduce_only())?;

    let current_price = order.price().context("limit order has no price")?;
    let new_price = price.unwrap_or(current_price).as_decimal();
    let total = quantity.unwrap_or(order.quantity()).as_decimal();
    ensure!(
        total != order.quantity().as_decimal() || new_price != current_price.as_decimal(),
        "modify changes neither price nor quantity"
    );
    let filled = order.filled_qty().as_decimal();
    ensure!(
        total > filled,
        "new quantity {total} must exceed the filled quantity {filled}"
    );
    let size = match venue {
        Venue::Hyperliquid => total
            .checked_sub(filled)
            .context("remaining size overflows")?,
        Venue::Lighter => total,
    };
    check_size(&market, size)?;
    check_price(&market, new_price)?;
    check_limit_notional(&market, new_price, size, true)?;

    Ok(json!({
        "a": route.asset,
        "b": side(order.order_side()),
        "p": plain(new_price),
        "s": plain(size),
        "venue": route.venue,
        "c": cloid,
    }))
}

pub(crate) fn cancel(route: &Route, cloid: &str) -> Result<Value> {
    venue(route)?;
    check_cloid(cloid)?;
    Ok(json!({ "venue": route.venue, "c": cloid }))
}

fn venue(route: &Route) -> Result<Venue> {
    match route.venue.as_str() {
        HYPERLIQUID => Ok(Venue::Hyperliquid),
        LIGHTER => Ok(Venue::Lighter),
        other => bail!("venue {other} is not a supported core perp venue"),
    }
}

fn check_cloid(cloid: &str) -> Result<()> {
    let hex = cloid
        .strip_prefix("0x")
        .with_context(|| format!("cloid {cloid} does not start with 0x"))?;
    ensure!(
        hex.len() == 32
            && hex
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)),
        "cloid {cloid} is not 32 lowercase hex characters"
    );
    ensure!(hex.bytes().any(|b| b != b'0'), "cloid must not be zero");
    Ok(())
}

fn check_instrument(route: &Route, order: &OrderAny) -> Result<()> {
    ensure!(
        order.instrument_id() == route.instrument_id,
        "order instrument {} does not match route {}",
        order.instrument_id(),
        route.instrument_id
    );
    Ok(())
}

fn check_plain(order: &OrderAny) -> Result<()> {
    ensure!(
        order.emulation_trigger().is_none(),
        "emulated orders are unsupported"
    );
    ensure!(
        order.contingency_type().is_none()
            && order.parent_order_id().is_none()
            && order.linked_order_ids().is_none_or(<[_]>::is_empty),
        "contingent orders are unsupported"
    );
    ensure!(
        !order.is_quote_quantity(),
        "quote quantity orders are unsupported"
    );
    ensure!(
        order.display_qty().is_none_or(|d| d == order.quantity()),
        "display quantity is unsupported"
    );
    ensure!(order.expire_time().is_none(), "expire time is unsupported");
    Ok(())
}

fn check_reduce_only(route: &Route, market: &Market, reduce_only: bool) -> Result<()> {
    if reduce_only {
        ensure!(
            market.supports_reduce_only,
            "{} on {} does not support reduce-only orders",
            route.asset,
            route.venue
        );
    } else {
        ensure!(
            !market.reduce_only_only,
            "{} on {} takes reduce-only orders only",
            route.asset,
            route.venue
        );
    }
    Ok(())
}

fn limit_tif(tif: TimeInForce, post_only: bool) -> Result<&'static str> {
    match (tif, post_only) {
        (TimeInForce::Gtc, true) => Ok("Alo"),
        (TimeInForce::Ioc, false) => Ok("Ioc"),
        (TimeInForce::Gtc, false) => {
            bail!("Mosaiq has no resting non-post-only limit; use post-only GTC or IOC")
        }
        (TimeInForce::Ioc, true) => bail!("post-only IOC never executes"),
        (tif, _) => bail!("limit time in force {tif} is unsupported; use post-only GTC or IOC"),
    }
}

fn side(side: OrderSide) -> &'static str {
    match side {
        OrderSide::Buy => "buy",
        OrderSide::Sell => "sell",
    }
}

fn plain(value: Decimal) -> String {
    value.normalize().to_string()
}

fn check_size(market: &Market, size: Decimal) -> Result<()> {
    ensure!(size > Decimal::ZERO, "size {size} must be positive");
    ensure!(
        size.normalize().scale() <= market.size_decimals,
        "size {size} has more than {} decimals",
        market.size_decimals
    );
    if let Some(increment) = market.size_increment {
        ensure!(
            on_grid(size, increment)?,
            "size {size} is not a multiple of {increment}"
        );
    }
    if let Some(min) = market.min_base {
        ensure!(size >= min, "size {size} is below the minimum {min}");
    }
    if let Some(max) = market.max_base {
        ensure!(size <= max, "size {size} is above the maximum {max}");
    }
    Ok(())
}

fn check_price(market: &Market, price: Decimal) -> Result<()> {
    ensure!(price > Decimal::ZERO, "price {price} must be positive");
    if let Some(decimals) = market.price_decimals {
        ensure!(
            price.normalize().scale() <= decimals,
            "price {price} has more than {decimals} decimals"
        );
    }
    if let Some(tick) = market.tick_size {
        ensure!(
            on_grid(price, tick)?,
            "price {price} is not a multiple of {tick}"
        );
    }
    Ok(())
}

fn check_limit_notional(
    market: &Market,
    price: Decimal,
    size: Decimal,
    enforce_min: bool,
) -> Result<()> {
    let notional = price.checked_mul(size).context("notional overflows")?;
    if enforce_min && let Some(min) = market.min_notional {
        ensure!(
            notional >= min,
            "notional {notional} is below the minimum {min}"
        );
    }
    if let Some(max) = market.max_limit_notional {
        ensure!(
            notional <= max,
            "notional {notional} is above the maximum {max}"
        );
    }
    Ok(())
}

fn on_grid(value: Decimal, step: Decimal) -> Result<bool> {
    let rem = value.checked_rem(step).context("grid check overflows")?;
    Ok(rem.is_zero())
}

fn market(route: &Route, state: &Value) -> Result<Market> {
    ensure!(
        state
            .pointer("/userData/liquidation")
            .is_none_or(Value::is_null),
        "account is being liquidated"
    );
    let mut reduce_only_only = venue_gate(route, state)?;

    let asset = array(state, "/assetData/universe")?
        .iter()
        .find(|a| a.get("name").and_then(Value::as_str) == Some(route.asset.as_str()))
        .with_context(|| format!("asset {} is not in the catalog", route.asset))?;
    let row = asset
        .get("venues")
        .and_then(Value::as_array)
        .with_context(|| format!("asset {} has no venues", route.asset))?
        .iter()
        .find(|v| v.get("venue").and_then(Value::as_str) == Some(route.venue.as_str()))
        .with_context(|| format!("{} is not listed on {}", route.asset, route.venue))?;

    let symbol = text(row, "venueSymbol")?;
    ensure!(
        symbol == route.venue_symbol,
        "venue symbol {symbol} does not match route {}",
        route.venue_symbol
    );
    let kind = text(row, "instrumentType")?;
    ensure!(
        kind == "perp",
        "{} on {} is {kind}, not perp",
        route.asset,
        route.venue
    );

    let lifecycle = row
        .pointer("/lifecycle/state")
        .and_then(Value::as_str)
        .context("venue row has no lifecycle state")?;
    match lifecycle {
        "trading" => {}
        "reduce_only" => reduce_only_only = true,
        other => bail!("{} on {} is {other}", route.asset, route.venue),
    }

    let c = row
        .get("constraints")
        .context("venue row has no constraints")?;
    let size_decimals = count(c, "sizeDecimals")?.context("constraints have no sizeDecimals")?;
    ensure!(
        size_decimals == u32::from(route.size_precision),
        "catalog sizeDecimals {size_decimals} does not match route {}",
        route.size_precision
    );
    let price_decimals = count(c, "priceDecimals")?;
    if let Some(decimals) = price_decimals {
        ensure!(
            decimals == u32::from(route.price_precision),
            "catalog priceDecimals {decimals} does not match route {}",
            route.price_precision
        );
    }
    let size_increment = step(c, "sizeIncrement")?;
    let tick_size = step(c, "tickSize")?;

    Ok(Market {
        size_decimals,
        size_increment,
        price_decimals,
        tick_size,
        min_base: decimal(c, "minBaseAmount")?,
        max_base: decimal(c, "maxBaseAmount")?,
        min_notional: decimal(c, "minNotional")?,
        max_limit_notional: decimal(c, "maxLimitNotional")?,
        supports_reduce_only: flag(c, "supportsReduceOnly")?,
        supports_post_only: flag(c, "supportsPostOnly")?,
        reduce_only_only,
    })
}

fn venue_gate(route: &Route, state: &Value) -> Result<bool> {
    let status = array(state, "/venueData/meta/venues")?
        .iter()
        .find(|v| v.get("venue").and_then(Value::as_str) == Some(route.venue.as_str()))
        .with_context(|| format!("venue {} has no status", route.venue))
        .and_then(|v| text(v, "status"))?;
    ensure!(status == "online", "venue {} is {status}", route.venue);

    let Some(recovery) = state.pointer("/venueData/meta/recovery") else {
        return Ok(false);
    };
    let entries = recovery
        .as_array()
        .context("venue recovery is not an array")?;
    let mut reduce_only_only = false;
    for entry in entries
        .iter()
        .filter(|e| e.get("venue").and_then(Value::as_str) == Some(route.venue.as_str()))
    {
        match text(entry, "phase")? {
            "active" => {}
            "halted" => reduce_only_only = true,
            other => bail!("venue {} is {other}", route.venue),
        }
    }
    Ok(reduce_only_only)
}

fn array<'a>(state: &'a Value, pointer: &str) -> Result<&'a Vec<Value>> {
    state
        .pointer(pointer)
        .and_then(Value::as_array)
        .with_context(|| format!("state has no array at {pointer}"))
}

fn text<'a>(object: &'a Value, key: &str) -> Result<&'a str> {
    object
        .get(key)
        .and_then(Value::as_str)
        .with_context(|| format!("`{key}` is missing or not a string"))
}

fn count(object: &Value, key: &str) -> Result<Option<u32>> {
    match object.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(value) => value
            .as_u64()
            .and_then(|n| u32::try_from(n).ok())
            .map(Some)
            .with_context(|| format!("`{key}` is not a small unsigned integer: {value}")),
    }
}

fn decimal(object: &Value, key: &str) -> Result<Option<Decimal>> {
    match object.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(text)) => Decimal::from_str_exact(text)
            .map(Some)
            .with_context(|| format!("`{key}` is not an exact decimal: {text}")),
        Some(other) => bail!("`{key}` is not a decimal string: {other}"),
    }
}

fn step(object: &Value, key: &str) -> Result<Option<Decimal>> {
    let value = decimal(object, key)?;
    if let Some(step) = value {
        ensure!(step > Decimal::ZERO, "`{key}` {step} is not positive");
    }
    Ok(value)
}

fn flag(object: &Value, key: &str) -> Result<bool> {
    match object.get(key) {
        None | Some(Value::Null) => Ok(false),
        Some(Value::Bool(value)) => Ok(*value),
        Some(other) => bail!("`{key}` is not a boolean: {other}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nautilus_model::{
        enums::{ContingencyType, LiquiditySide},
        identifiers::{ClientOrderId, InstrumentId},
        instruments::{InstrumentAny, stubs::crypto_perpetual_ethusdt},
        orders::{
            OrderTestBuilder,
            stubs::{OrderFilledTestBuilder, TestOrderStubs},
        },
    };

    const CLOID: &str = "0x0000000000000000000000000000abcd";

    fn route(venue: &str) -> Route {
        Route {
            instrument_id: InstrumentId::from("ETHUSDT-PERP.BINANCE"),
            venue: venue.to_string(),
            asset: "ETH".to_string(),
            price_precision: 2,
            size_precision: 3,
            venue_symbol: "ETH".to_string(),
        }
    }

    fn row(venue: &str, lifecycle: &str) -> Value {
        json!({
            "venue": venue,
            "venueSymbol": "ETH",
            "instrumentType": "perp",
            "status": "active",
            "constraints": {
                "sizeDecimals": 3,
                "sizeIncrement": "0.001",
                "priceDecimals": 2,
                "tickSize": "0.01",
                "minNotional": "10",
                "maxBaseAmount": "1000",
                "maxLimitNotional": "1000000",
                "supportsReduceOnly": true,
                "supportsPostOnly": true
            },
            "lifecycle": { "state": lifecycle, "listing": 1 }
        })
    }

    fn state(lifecycle: &str) -> Value {
        json!({
            "assetData": { "universe": [{
                "name": "ETH",
                "szDecimals": 4,
                "constraints": { "sizeDecimals": 4, "supportsReduceOnly": true },
                "venues": [row("hyperliquid", lifecycle), row("lighter", lifecycle)]
            }]},
            "venueData": { "meta": { "venues": [
                { "venue": "hyperliquid", "status": "online" },
                { "venue": "lighter", "status": "online" }
            ]}},
            "marketData": { "marketCtxs": [] },
            "userData": { "liquidation": null }
        })
    }

    fn dec(text: &str) -> Decimal {
        Decimal::from_str_exact(text).unwrap()
    }

    fn limit(side: OrderSide, qty: &str, px: &str) -> OrderTestBuilder {
        let mut builder = OrderTestBuilder::new(OrderType::Limit);
        builder
            .instrument_id(InstrumentId::from("ETHUSDT-PERP.BINANCE"))
            .client_order_id(ClientOrderId::from("O-1"))
            .side(side)
            .quantity(Quantity::from(qty))
            .price(Price::from(px));
        builder
    }

    fn alo(qty: &str, px: &str) -> OrderAny {
        limit(OrderSide::Buy, qty, px)
            .time_in_force(TimeInForce::Gtc)
            .post_only(true)
            .build()
    }

    fn market_order(tif: TimeInForce) -> OrderAny {
        OrderTestBuilder::new(OrderType::Market)
            .instrument_id(InstrumentId::from("ETHUSDT-PERP.BINANCE"))
            .side(OrderSide::Sell)
            .quantity(Quantity::from("0.500"))
            .time_in_force(tif)
            .build()
    }

    fn partially_filled(order: &OrderAny, filled: &str) -> OrderAny {
        let instrument = InstrumentAny::CryptoPerpetual(crypto_perpetual_ethusdt());
        let mut order = TestOrderStubs::make_accepted_order(order);
        let fill = OrderFilledTestBuilder::new(&order, &instrument)
            .last_qty(Quantity::from(filled))
            .last_px(Price::from("2000.00"))
            .liquidity_side(LiquiditySide::Maker)
            .build();
        order.apply(fill).unwrap();
        order
    }

    fn error(result: Result<Value>) -> String {
        format!("{:#}", result.unwrap_err())
    }

    #[test]
    fn post_only_gtc_limit_places_as_alo() {
        let item = place(
            &route("hyperliquid"),
            &state("trading"),
            &alo("1.250", "2000.50"),
            CLOID,
            None,
        )
        .unwrap();
        assert_eq!(
            item,
            json!({
                "a": "ETH", "b": "buy", "s": "1.25", "p": "2000.5", "t": "Alo",
                "venue": "hyperliquid", "c": CLOID
            })
        );
    }

    #[test]
    fn reduce_only_ioc_places_below_min_notional() {
        let order = limit(OrderSide::Sell, "0.001", "2000.00")
            .time_in_force(TimeInForce::Ioc)
            .reduce_only(true)
            .build();
        let item = place(&route("lighter"), &state("trading"), &order, CLOID, None).unwrap();
        assert_eq!(
            item,
            json!({
                "a": "ETH", "b": "sell", "s": "0.001", "p": "2000", "t": "Ioc",
                "venue": "lighter", "c": CLOID, "reduceOnly": true
            })
        );
    }

    #[test]
    fn plain_ioc_below_min_notional_is_refused() {
        let order = limit(OrderSide::Buy, "0.001", "2000.00")
            .time_in_force(TimeInForce::Ioc)
            .build();
        let err = error(place(
            &route("lighter"),
            &state("trading"),
            &order,
            CLOID,
            None,
        ));
        assert!(err.contains("below the minimum 10"), "{err}");
    }

    #[test]
    fn market_order_carries_its_slippage_and_no_price() {
        let item = place(
            &route("hyperliquid"),
            &state("trading"),
            &market_order(TimeInForce::Ioc),
            CLOID,
            Some(dec("0.0100")),
        )
        .unwrap();
        assert_eq!(
            item,
            json!({
                "a": "ETH", "b": "sell", "s": "0.5", "slippage": "0.01",
                "venue": "hyperliquid", "c": CLOID
            })
        );
    }

    #[test]
    fn market_order_needs_slippage_in_range() {
        let order = market_order(TimeInForce::Gtc);
        let state = state("trading");
        let route = route("hyperliquid");
        assert!(error(place(&route, &state, &order, CLOID, None)).contains("slippage cap"));
        for bad in ["0", "0.5001", "-0.01"] {
            let err = error(place(&route, &state, &order, CLOID, Some(dec(bad))));
            assert!(err.contains("outside (0, 0.5]"), "{bad}: {err}");
        }
        assert!(place(&route, &state, &order, CLOID, Some(dec("0.5"))).is_ok());
        let fok = market_order(TimeInForce::Fok);
        assert!(error(place(&route, &state, &fok, CLOID, Some(dec("0.01")))).contains("FOK"));
    }

    #[test]
    fn unsupported_limit_time_in_force_is_refused() {
        let state = state("trading");
        let route = route("hyperliquid");
        let gtc = limit(OrderSide::Buy, "1.000", "2000.00")
            .time_in_force(TimeInForce::Gtc)
            .build();
        assert!(error(place(&route, &state, &gtc, CLOID, None)).contains("non-post-only"));
        for tif in [TimeInForce::Fok, TimeInForce::Day] {
            let order = limit(OrderSide::Buy, "1.000", "2000.00")
                .time_in_force(tif)
                .build();
            assert!(place(&route, &state, &order, CLOID, None).is_err(), "{tif}");
        }
    }

    #[test]
    fn off_grid_values_are_refused_not_rounded() {
        let state = state("trading");
        let route = route("hyperliquid");
        let price = alo("1.000", "2000.005");
        assert!(error(place(&route, &state, &price, CLOID, None)).contains("more than 2 decimals"));
        let size = alo("1.0005", "2000.00");
        assert!(error(place(&route, &state, &size, CLOID, None)).contains("more than 3 decimals"));
        let mut coarse = state.clone();
        coarse["assetData"]["universe"][0]["venues"][0]["constraints"]["tickSize"] = json!("0.5");
        let tick = alo("1.000", "2000.25");
        assert!(error(place(&route, &coarse, &tick, CLOID, None)).contains("multiple of 0.5"));
        let big = alo("1000.001", "1.00");
        assert!(error(place(&route, &state, &big, CLOID, None)).contains("above the maximum"));
    }

    #[test]
    fn lifecycle_and_venue_gates_admit_only_allowed_orders() {
        let route = route("lighter");
        let open = alo("1.000", "2000.00");
        let closing = limit(OrderSide::Sell, "1.000", "2000.00")
            .time_in_force(TimeInForce::Gtc)
            .post_only(true)
            .reduce_only(true)
            .build();

        let reduce = state("reduce_only");
        assert!(error(place(&route, &reduce, &open, CLOID, None)).contains("reduce-only"));
        assert!(place(&route, &reduce, &closing, CLOID, None).is_ok());

        for lifecycle in ["halted", "settling", "settled", "unheard_of"] {
            assert!(place(&route, &state(lifecycle), &closing, CLOID, None).is_err());
        }

        let mut halted = state("trading");
        halted["venueData"]["meta"]["recovery"] =
            json!([{ "venue": "lighter", "phase": "halted" }]);
        assert!(place(&route, &halted, &open, CLOID, None).is_err());
        assert!(place(&route, &halted, &closing, CLOID, None).is_ok());

        let mut recovering = state("trading");
        recovering["venueData"]["meta"]["recovery"] =
            json!([{ "venue": "lighter", "phase": "recovering" }]);
        assert!(place(&route, &recovering, &closing, CLOID, None).is_err());

        let mut offline = state("trading");
        offline["venueData"]["meta"]["venues"][1]["status"] = json!("offline");
        assert!(error(place(&route, &offline, &open, CLOID, None)).contains("offline"));

        let mut liquidating = state("trading");
        liquidating["userData"]["liquidation"] = json!({ "id": "x" });
        assert!(error(place(&route, &liquidating, &closing, CLOID, None)).contains("liquidated"));
    }

    #[test]
    fn capability_flags_gate_post_only_and_reduce_only() {
        let route = route("hyperliquid");
        let mut state = state("trading");
        let constraints = &mut state["assetData"]["universe"][0]["venues"][0]["constraints"];
        constraints["supportsPostOnly"] = json!(false);
        constraints
            .as_object_mut()
            .unwrap()
            .remove("supportsReduceOnly");
        assert!(
            error(place(&route, &state, &alo("1.000", "2000.00"), CLOID, None))
                .contains("post-only")
        );
        let reduce = limit(OrderSide::Sell, "1.000", "2000.00")
            .time_in_force(TimeInForce::Ioc)
            .reduce_only(true)
            .build();
        assert!(error(place(&route, &state, &reduce, CLOID, None)).contains("reduce-only"));
    }

    #[test]
    fn route_must_match_the_exact_catalog_row() {
        let state = state("trading");
        let order = alo("1.000", "2000.00");
        for venue in ["hyperliquid:xyz", "lighter:robinhood", "Hyperliquid"] {
            assert!(
                place(&route(venue), &state, &order, CLOID, None).is_err(),
                "{venue}"
            );
        }
        let mut symbol = route("hyperliquid");
        symbol.venue_symbol = "ETH-PERP".to_string();
        assert!(error(place(&symbol, &state, &order, CLOID, None)).contains("venue symbol"));
        let mut precision = route("hyperliquid");
        precision.size_precision = 4;
        assert!(error(place(&precision, &state, &order, CLOID, None)).contains("sizeDecimals"));
        let mut instrument = route("hyperliquid");
        instrument.instrument_id = InstrumentId::from("BTCUSDT-PERP.BINANCE");
        assert!(error(place(&instrument, &state, &order, CLOID, None)).contains("does not match"));
        let mut spot = state.clone();
        spot["assetData"]["universe"][0]["venues"][0]["instrumentType"] = json!("spot");
        assert!(place(&route("hyperliquid"), &spot, &order, CLOID, None).is_err());
    }

    #[test]
    fn unrepresentable_orders_are_refused() {
        let state = state("trading");
        let route = route("hyperliquid");
        let oto = limit(OrderSide::Buy, "1.000", "2000.00")
            .time_in_force(TimeInForce::Gtc)
            .post_only(true)
            .contingency_type(ContingencyType::Oto)
            .linked_order_ids(vec![ClientOrderId::from("O-2")])
            .build();
        assert!(error(place(&route, &state, &oto, CLOID, None)).contains("contingent"));
        let quote = limit(OrderSide::Buy, "1.000", "2000.00")
            .time_in_force(TimeInForce::Gtc)
            .post_only(true)
            .quote_quantity(true)
            .build();
        assert!(error(place(&route, &state, &quote, CLOID, None)).contains("quote quantity"));
        let stop = OrderTestBuilder::new(OrderType::StopMarket)
            .instrument_id(InstrumentId::from("ETHUSDT-PERP.BINANCE"))
            .side(OrderSide::Sell)
            .quantity(Quantity::from("1.000"))
            .trigger_price(Price::from("1900.00"))
            .build();
        assert!(
            error(place(&route, &state, &stop, CLOID, Some(dec("0.01")))).contains("STOP_MARKET")
        );
        let accepted = TestOrderStubs::make_accepted_order(&alo("1.000", "2000.00"));
        assert!(error(place(&route, &state, &accepted, CLOID, None)).contains("ACCEPTED"));
    }

    #[test]
    fn cloid_must_be_lowercase_nonzero_hex() {
        let route = route("hyperliquid");
        for bad in [
            "0x0000000000000000000000000000ABCD",
            "0x00000000000000000000000000000000",
            "0000000000000000000000000000abcd00",
            "0x0000000000000000000000000000abc",
        ] {
            assert!(cancel(&route, bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn cancel_names_venue_and_cloid() {
        assert_eq!(
            cancel(&route("lighter"), CLOID).unwrap(),
            json!({ "venue": "lighter", "c": CLOID })
        );
        assert!(cancel(&route("lighter:robinhood"), CLOID).is_err());
    }

    #[test]
    fn hyperliquid_modify_sends_the_remaining_size() {
        let order = partially_filled(&alo("1.000", "2000.00"), "0.400");
        let state = state("trading");
        let route = route("hyperliquid");
        let grow = modify(
            &route,
            &state,
            &order,
            CLOID,
            Some(Quantity::from("1.500")),
            None,
        );
        assert_eq!(
            grow.unwrap(),
            json!({ "a": "ETH", "b": "buy", "p": "2000", "s": "1.1", "venue": "hyperliquid", "c": CLOID })
        );
        let reprice = modify(
            &route,
            &state,
            &order,
            CLOID,
            None,
            Some(Price::from("1999.99")),
        );
        assert_eq!(reprice.unwrap()["s"], json!("0.6"));
    }

    #[test]
    fn lighter_modify_sends_the_total_size() {
        let order = partially_filled(&alo("1.000", "2000.00"), "0.400");
        let state = state("trading");
        let route = route("lighter");
        let grow = modify(
            &route,
            &state,
            &order,
            CLOID,
            Some(Quantity::from("1.500")),
            None,
        );
        assert_eq!(grow.unwrap()["s"], json!("1.5"));
        let reprice = modify(
            &route,
            &state,
            &order,
            CLOID,
            None,
            Some(Price::from("1999.99")),
        );
        let item = reprice.unwrap();
        assert_eq!(item["s"], json!("1"));
        assert_eq!(item["p"], json!("1999.99"));
    }

    #[test]
    fn modify_refuses_sizes_at_or_below_the_filled_quantity() {
        let order = partially_filled(&alo("1.000", "2000.00"), "0.400");
        let state = state("trading");
        for venue in ["hyperliquid", "lighter"] {
            let err = error(modify(
                &route(venue),
                &state,
                &order,
                CLOID,
                Some(Quantity::from("0.400")),
                None,
            ));
            assert!(err.contains("must exceed the filled"), "{venue}: {err}");
        }
    }

    #[test]
    fn hyperliquid_modify_checks_min_notional_on_the_new_order() {
        let order = partially_filled(&alo("1.000", "2000.00"), "0.995");
        let state = state("trading");
        let shrink = Some(Price::from("1999.00"));
        let err = error(modify(
            &route("hyperliquid"),
            &state,
            &order,
            CLOID,
            None,
            shrink,
        ));
        assert!(err.contains("below the minimum"), "{err}");
        assert!(modify(&route("lighter"), &state, &order, CLOID, None, shrink).is_ok());
    }

    #[test]
    fn modify_needs_an_acknowledged_resting_post_only_order() {
        let trading = state("trading");
        let route = route("hyperliquid");
        let new_price = Some(Price::from("1999.00"));
        let local = alo("1.000", "2000.00");
        assert!(
            error(modify(&route, &trading, &local, CLOID, None, new_price)).contains("INITIALIZED")
        );
        let accepted = TestOrderStubs::make_accepted_order(&local);
        assert!(error(modify(&route, &trading, &accepted, CLOID, None, None)).contains("neither"));
        let ioc = TestOrderStubs::make_accepted_order(
            &limit(OrderSide::Buy, "1.000", "2000.00")
                .time_in_force(TimeInForce::Ioc)
                .build(),
        );
        assert!(modify(&route, &trading, &ioc, CLOID, None, new_price).is_err());
        let market = market_order(TimeInForce::Ioc);
        assert!(
            error(modify(&route, &trading, &market, CLOID, None, new_price)).contains("MARKET")
        );
        assert!(
            modify(
                &route,
                &state("reduce_only"),
                &accepted,
                CLOID,
                None,
                new_price
            )
            .is_err()
        );
    }
}
