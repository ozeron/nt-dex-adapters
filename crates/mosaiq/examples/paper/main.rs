//! Exercise the local Nautilus execution engine with live public BTC quotes and trades.
//! No broker connection, credentials or exchange writes. Run in its own process.

mod feed;

use std::{
    io::{self, Write},
    time::Duration,
};

use anyhow::{Context, Result, bail, ensure};
use feed::Feed;
use nautilus_model::{
    data::Data,
    enums::{OrderSide, OrderStatus, OrderType, TimeInForce},
    identifiers::{ClientOrderId, InstrumentId, TraderId},
    instruments::Instrument,
    orders::{Order, OrderTestBuilder},
    types::{Currency, Money, Quantity},
};
use nt_dex_mosaiq::paper::{PaperConfig, PaperSession};
use rust_decimal::Decimal;
use tokio::time::{Instant, timeout, timeout_at};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    let id = match args.next().as_deref() {
        Some("lighter") => "BTC-PERP.LIGHTER",
        Some("hyperliquid") => "BTC-USD-PERP.HYPERLIQUID",
        _ => bail!("usage: paper <lighter|hyperliquid> [seconds]"),
    };
    let seconds = args
        .next()
        .map(|s| s.parse::<u64>())
        .transpose()?
        .unwrap_or(15);
    ensure!(
        args.next().is_none() && (1..=600).contains(&seconds),
        "expected 1 to 600 seconds"
    );
    rustls::crypto::ring::default_provider()
        .install_default()
        .map_err(|_| anyhow::anyhow!("TLS provider already installed"))?;
    writeln!(
        io::stdout(),
        "PAPER {id} | public data only | local execution"
    )?;
    let mut feed = timeout(
        Duration::from_secs(45),
        Feed::connect(InstrumentId::from(id)),
    )
    .await
    .context("feed connect timed out")??;
    let result = run(&mut feed, Duration::from_secs(seconds)).await;
    let closed = timeout(Duration::from_secs(10), feed.close()).await;
    result?;
    closed.context("feed disconnect timed out")?
}

async fn run(feed: &mut Feed, duration: Duration) -> Result<()> {
    let id = feed.instrument.id();
    let trader_id = TraderId::from("PAPER-001");
    let config = PaperConfig::vanilla(id)?;
    let mut sim = PaperSession::new(trader_id, feed.instrument.clone(), config)?;
    let size = Quantity::from_decimal_dp(Decimal::new(1, 3), feed.instrument.size_precision())?;
    let first = timeout(Duration::from_secs(30), async {
        loop {
            if let Data::Quote(q) = feed.next().await? {
                sim.on_quote(&q)?;
                if q.bid_price < q.ask_price && q.bid_size.is_positive() && q.ask_size.is_positive()
                {
                    return Ok::<_, anyhow::Error>(q);
                }
            }
        }
    })
    .await
    .context("no usable quote in 30 seconds")??;
    writeln!(
        io::stdout(),
        "bid={} ask={} maker_bps={} taker_bps={}",
        first.bid_price,
        first.ask_price,
        config.maker_bps,
        config.taker_bps
    )?;
    let maker = ClientOrderId::from("PAPER-ALO");
    let taker = ClientOrderId::from("PAPER-IOC");
    for (cid, px, tif) in [
        (taker, first.ask_price, TimeInForce::Ioc),
        (maker, first.bid_price, TimeInForce::Gtc),
    ] {
        let o = OrderTestBuilder::new(OrderType::Limit)
            .trader_id(trader_id)
            .ts_init(nautilus_core::time::get_atomic_clock_realtime().get_time_ns())
            .instrument_id(id)
            .client_order_id(cid)
            .side(OrderSide::Buy)
            .quantity(size)
            .price(px)
            .post_only(tif == TimeInForce::Gtc)
            .time_in_force(tif)
            .build();
        let events = sim.submit(&o)?;
        let cached = sim.order(cid)?;
        ensure!(
            if cid == taker {
                cached.filled_qty().is_positive() && cached.is_closed()
            } else {
                cached.status() == OrderStatus::Accepted
            },
            "unexpected {cid} state: {events:?}"
        );
    }
    let amended = size
        .checked_add(feed.instrument.size_increment())
        .context("size overflow")?;
    let update = sim.modify(maker, Some(amended), None)?;
    ensure!(
        sim.order(maker)?.quantity() == amended,
        "amend failed: {update:?}"
    );
    let mut quotes = 1_u64;
    let mut trades = 0_u64;
    let deadline = Instant::now()
        .checked_add(duration)
        .context("invalid duration")?;
    while let Ok(event) = timeout_at(deadline, feed.next()).await {
        match event? {
            Data::Quote(q) => {
                sim.on_quote(&q)?;
                quotes = quotes.saturating_add(1);
            }
            Data::Trade(t) => {
                sim.on_trade(&t)?;
                trades = trades.saturating_add(1);
            }
            _ => bail!("unexpected feed event"),
        }
        if Instant::now() >= deadline {
            break;
        }
    }
    if sim.order(maker)?.is_open() {
        sim.cancel(maker)?;
    }
    writeln!(io::stdout(), "quotes={quotes} trades={trades}")?;
    report(&sim, [taker, maker])?;
    ensure!(quotes > 1, "no quote updates during sample");
    ensure!(trades > 0, "no trades during sample");
    Ok(())
}

fn report(sim: &PaperSession, ids: [ClientOrderId; 2]) -> Result<()> {
    for cid in ids {
        let o = sim.order(cid)?;
        ensure!(o.is_closed(), "paper order {cid} still open");
        let fees = o
            .commissions()
            .get(&Currency::USDC())
            .map_or(Decimal::ZERO, Money::as_decimal);
        writeln!(
            io::stdout(),
            "{cid} {} filled={}/{} limit={} fees_usdc={fees}",
            o.status(),
            o.filled_qty(),
            o.quantity(),
            o.price().context("missing price")?
        )?;
    }
    Ok(())
}
