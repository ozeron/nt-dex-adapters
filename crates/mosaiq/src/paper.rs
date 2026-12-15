//! Single-instrument, in-memory execution for live native quotes and prints.
//! The private engine only registers the simulator. No credential, URL or live
//! client is accepted. Run it in a separate process from any trading node.
//! Uses native tick/lot and notional limits, not broker margin or risk state.
//! Fees are per fill in USDC. The defaults model Vanilla tier 0 in December 2026.

use std::{
    cell::RefCell,
    rc::Rc,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, bail, ensure};
use nautilus_common::{
    cache::{Cache, CacheView},
    clients::ExecutionClient,
    live::LiveClock,
    messages::{
        ExecutionEvent,
        execution::{CancelOrder, ModifyOrder, SubmitOrder, TradingCommand},
    },
};
use nautilus_core::{Params, UUID4, UnixNanos, time::get_atomic_clock_realtime};
use nautilus_execution::engine::ExecutionEngine;
use nautilus_live::ExecutionEventEmitter;
use nautilus_model::{
    accounts::AccountAny,
    data::{QuoteTick, TradeTick},
    enums::{AccountType, LiquiditySide, OmsType, OrderStatus, TimeInForce},
    events::OrderEventAny,
    identifiers::{
        AccountId, ClientId, ClientOrderId, InstrumentId, TradeId, TraderId, Venue, VenueOrderId,
    },
    instruments::{Instrument, InstrumentAny},
    orders::{Order, OrderAny},
    types::{AccountBalance, Currency, MarginBalance, Money, Price, Quantity},
};
use rust_decimal::Decimal;
use tokio::sync::mpsc::{self, UnboundedReceiver};

use crate::{
    Route,
    http::Budget,
    matching::{Book, Match},
    orders::{self, Market},
    reconcile::now,
};

#[derive(Debug, Clone, Copy)]
pub struct PaperConfig {
    pub maker_bps: Decimal,
    pub taker_bps: Decimal,
    pub max_quote_age: Duration,
    pub units_per_minute: u64,
    pub cancel_reserve: u64,
}

impl PaperConfig {
    pub fn vanilla(id: InstrumentId) -> Result<Self> {
        let (maker, taker) = match id.venue.as_str() {
            "LIGHTER" => (40, 280),
            "HYPERLIQUID" => (96, 320),
            _ => bail!("expected LIGHTER or HYPERLIQUID"),
        };
        Ok(Self {
            maker_bps: Decimal::new(maker, 2),
            taker_bps: Decimal::new(taker, 2),
            max_quote_age: Duration::from_secs(2),
            units_per_minute: 1200,
            cancel_reserve: 20,
        })
    }
}

#[derive(Debug)]
struct State {
    book: Book,
    budget: Budget,
    sequence: u64,
}

impl State {
    fn next_id(&mut self) -> Result<u64> {
        self.sequence = self
            .sequence
            .checked_add(1)
            .context("paper sequence exhausted")?;
        Ok(self.sequence)
    }
}

#[derive(Debug, Clone)]
struct Client {
    cache: CacheView,
    events: ExecutionEventEmitter,
    route: Route,
    config: PaperConfig,
    market: Market,
    state: Rc<RefCell<State>>,
}

impl Client {
    fn order(&self, id: ClientOrderId) -> Result<OrderAny> {
        Ok(self.cache.try_borrow()?.try_order_owned(&id)?)
    }

    fn fill(&self, o: &OrderAny, venue: VenueOrderId, m: &Match, ts: UnixNanos) -> Result<()> {
        ensure!(
            m.id == o.client_order_id() && m.quantity <= o.leaves_qty(),
            "paper fill exceeds remaining order"
        );
        let bps = match m.liquidity {
            LiquiditySide::Maker => self.config.maker_bps,
            LiquiditySide::Taker => self.config.taker_bps,
            LiquiditySide::NoLiquiditySide => bail!("paper fill missing liquidity side"),
        };
        let fee = m
            .price
            .as_decimal()
            .checked_mul(m.quantity.as_decimal())
            .and_then(|v| v.checked_mul(bps))
            .and_then(|v| v.checked_div(Decimal::from(10_000)))
            .context("paper fee overflow")?;
        let trade =
            TradeId::new_checked(format!("paper-{}", self.state.try_borrow_mut()?.next_id()?))?;
        let usdc = Currency::USDC();
        self.events.emit_order_filled(
            o,
            venue,
            None,
            trade,
            m.quantity,
            m.price,
            usdc,
            Some(Money::from_decimal(fee, usdc)?),
            m.liquidity,
            ts,
        );
        Ok(())
    }

    fn place(&self, o: &OrderAny, ts: UnixNanos) -> Result<(VenueOrderId, Option<Match>)> {
        let mut state = self.state.try_borrow_mut()?;
        let key = format!("0x{:032x}", state.next_id()?);
        orders::place_item(&self.route, self.market, o, &key, None)?;
        let venue = VenueOrderId::new_checked(key)?;
        state.budget.take(false, Instant::now())?;
        let matched = state.book.place(o, ts, self.config.max_quote_age)?;
        Ok((venue, matched))
    }

    fn change(
        &self,
        o: &OrderAny,
        cmd: &ModifyOrder,
        venue: VenueOrderId,
        ts: UnixNanos,
    ) -> Result<()> {
        orders::modify_item(
            &self.route,
            self.market,
            o,
            venue.as_str(),
            cmd.quantity,
            cmd.price,
        )?;
        let total = cmd.quantity.unwrap_or(o.quantity());
        let price = cmd
            .price
            .or_else(|| o.price())
            .context("missing paper limit")?;
        let remaining = total
            .checked_sub(o.filled_qty())
            .context("invalid paper size")?;
        let mut state = self.state.try_borrow_mut()?;
        state.budget.take(false, Instant::now())?;
        state.book.modify(
            o.client_order_id(),
            price,
            remaining,
            ts,
            self.config.max_quote_age,
        )?;
        self.events
            .emit_order_updated(o, venue, total, Some(price), None, None, ts);
        Ok(())
    }
}

impl ExecutionClient for Client {
    fn client_id(&self) -> ClientId {
        ClientId::from("MOSAIQ-PAPER")
    }
    fn account_id(&self) -> AccountId {
        self.events.account_id()
    }
    fn venue(&self) -> Venue {
        self.route.instrument_id.venue
    }
    fn oms_type(&self) -> OmsType {
        OmsType::Netting
    }
    fn is_connected(&self) -> bool {
        true
    }
    fn start(&mut self) -> Result<()> {
        Ok(())
    }
    fn stop(&mut self) -> Result<()> {
        Ok(())
    }
    fn get_account(&self) -> Option<AccountAny> {
        None
    }
    fn generate_account_state(
        &self,
        _balances: Vec<AccountBalance>,
        _margins: Vec<MarginBalance>,
        _reported: bool,
        _ts: UnixNanos,
        _info: Option<Params>,
    ) -> Result<()> {
        bail!("paper execution does not model broker balances")
    }

    fn submit_order(&self, cmd: SubmitOrder) -> Result<()> {
        let o = self.order(cmd.client_order_id)?;
        let ts = now();
        let (venue, matched) = match self.place(&o, ts) {
            Ok(v) => v,
            Err(e) => {
                self.events.emit_order_denied(&o, &e.to_string());
                return Ok(());
            }
        };
        self.events.try_emit_order_submitted(&o)?;
        self.events.emit_order_accepted(&o, venue, ts);
        if let Some(m) = &matched {
            self.fill(&o, venue, m, ts)?;
        }
        if o.time_in_force() == TimeInForce::Ioc
            && matched.is_none_or(|m| m.quantity < o.quantity())
        {
            self.events.emit_order_canceled(&o, Some(venue), ts);
        }
        Ok(())
    }

    fn modify_order(&self, cmd: ModifyOrder) -> Result<()> {
        let o = self.order(cmd.client_order_id)?;
        let venue = o.venue_order_id().context("missing venue order id")?;
        let ts = now();
        if let Err(e) = self.change(&o, &cmd, venue, ts) {
            self.events
                .emit_order_modify_denied(&o, &e.to_string(), ts, Some(cmd.command_id));
        }
        Ok(())
    }

    fn cancel_order(&self, cmd: CancelOrder) -> Result<()> {
        let o = self.order(cmd.client_order_id)?;
        let venue = o.venue_order_id().context("missing venue order id")?;
        orders::cancel(&self.route, venue.as_str())?;
        let mut state = self.state.try_borrow_mut()?;
        match state
            .budget
            .take(true, Instant::now())
            .and_then(|()| state.book.cancel(cmd.client_order_id))
        {
            Ok(()) => self.events.emit_order_canceled(&o, Some(venue), now()),
            Err(e) => self.events.emit_order_cancel_denied(
                &o,
                &e.to_string(),
                now(),
                Some(cmd.command_id),
            ),
        }
        Ok(())
    }
}

#[derive(Debug)]
pub struct PaperSession {
    engine: ExecutionEngine,
    client: Client,
    rx: UnboundedReceiver<ExecutionEvent>,
}

impl PaperSession {
    pub fn new(trader: TraderId, instrument: InstrumentAny, config: PaperConfig) -> Result<Self> {
        let id = instrument.id();
        let suffix = match id.venue.as_str() {
            "LIGHTER" => "-PERP",
            "HYPERLIQUID" => "-USD-PERP",
            _ => bail!("unsupported paper venue"),
        };
        let base = id
            .symbol
            .as_str()
            .strip_suffix(suffix)
            .context("expected a perpetual instrument")?;
        ensure!(
            !base.contains(':')
                && !base.is_empty()
                && matches!(instrument, InstrumentAny::CryptoPerpetual(_))
                && !instrument.is_inverse()
                && instrument.settlement_currency() == Currency::USDC()
                && instrument.multiplier().as_decimal() == Decimal::ONE,
            "expected a linear core USDC perp"
        );
        ensure!(
            !config.max_quote_age.is_zero()
                && [config.maker_bps, config.taker_bps]
                    .iter()
                    .all(|v| v.abs() <= Decimal::from(10_000)),
            "invalid paper fees or max quote age"
        );
        let route = Route {
            instrument_id: id,
            asset: base.to_owned(),
            venue_symbol: base.to_owned(),
            venue: id.venue.as_str().to_lowercase(),
            price_precision: instrument.price_precision(),
            size_precision: instrument.size_precision(),
        };
        let cache = Rc::new(RefCell::new(Cache::default()));
        let market = Market::paper(&instrument);
        let book = Book::new(instrument.size_precision());
        cache.borrow_mut().add_instrument(instrument)?;
        let (tx, rx) = mpsc::unbounded_channel();
        let mut events = ExecutionEventEmitter::new(
            get_atomic_clock_realtime(),
            trader,
            AccountId::from("MOSAIQ-PAPER"),
            AccountType::Margin,
            Some(Currency::USDC()),
        );
        events.set_sender(tx);
        let budget = Budget::new(
            config.units_per_minute,
            config.units_per_minute,
            config.cancel_reserve,
            Instant::now(),
        )?;
        let client = Client {
            cache: cache.clone().into(),
            events,
            route,
            config,
            market,
            state: Rc::new(RefCell::new(State {
                book,
                budget,
                sequence: 0,
            })),
        };
        let mut engine =
            ExecutionEngine::new(Rc::new(RefCell::new(LiveClock::new(None))), cache, None);
        engine.register_client(Box::new(client.clone()))?;
        engine.register_venue_routing(client.client_id(), id.venue)?;
        Ok(Self { engine, client, rx })
    }

    fn drain(&mut self) -> Result<Vec<OrderEventAny>> {
        let mut events = Vec::new();
        while let Ok(event) = self.rx.try_recv() {
            let ExecutionEvent::Order(event) = event else {
                bail!("unexpected paper event")
            };
            self.engine.process(&event);
            events.push(event);
        }
        Ok(events)
    }

    pub fn order(&self, id: ClientOrderId) -> Result<OrderAny> {
        self.client.order(id)
    }

    pub fn on_quote(&mut self, quote: &QuoteTick) -> Result<()> {
        ensure!(
            quote.instrument_id == self.client.route.instrument_id,
            "wrong paper instrument"
        );
        self.client.state.try_borrow_mut()?.book.quote(quote)
    }

    pub fn on_trade(&mut self, trade: &TradeTick) -> Result<Vec<OrderEventAny>> {
        ensure!(
            trade.instrument_id == self.client.route.instrument_id,
            "wrong paper instrument"
        );
        let matches = self.client.state.try_borrow_mut()?.book.trade(trade)?;
        for m in matches {
            let order = self.order(m.id)?;
            self.client.fill(
                &order,
                order.venue_order_id().context("missing venue id")?,
                &m,
                trade.ts_event,
            )?;
        }
        self.drain()
    }

    fn execute(&mut self, cmd: TradingCommand) -> Result<Vec<OrderEventAny>> {
        self.engine.execute(cmd);
        let events = self.drain()?;
        ensure!(!events.is_empty(), "paper engine did not accept command");
        Ok(events)
    }

    pub fn submit(&mut self, o: &OrderAny) -> Result<Vec<OrderEventAny>> {
        ensure!(
            o.instrument_id() == self.client.route.instrument_id
                && o.trader_id() == self.client.events.trader_id(),
            "wrong paper instrument or trader"
        );
        ensure!(
            o.status() == OrderStatus::Initialized
                && self
                    .client
                    .cache
                    .try_borrow()?
                    .order(&o.client_order_id())
                    .is_none(),
            "duplicate or noninitial paper order"
        );
        self.execute(TradingCommand::SubmitOrder(SubmitOrder::from_order(
            o,
            o.trader_id(),
            Some(self.client.client_id()),
            None,
            UUID4::new(),
            now(),
        )))
    }

    pub fn modify(
        &mut self,
        id: ClientOrderId,
        quantity: Option<Quantity>,
        price: Option<Price>,
    ) -> Result<Vec<OrderEventAny>> {
        let o = self.order(id)?;
        ensure!(o.is_open(), "paper order is not open");
        self.execute(TradingCommand::ModifyOrder(ModifyOrder::new(
            o.trader_id(),
            Some(self.client.client_id()),
            o.strategy_id(),
            o.instrument_id(),
            id,
            o.venue_order_id(),
            quantity,
            price,
            None,
            UUID4::new(),
            now(),
            None,
            None,
        )))
    }

    pub fn cancel(&mut self, id: ClientOrderId) -> Result<Vec<OrderEventAny>> {
        let o = self.order(id)?;
        ensure!(o.is_open(), "paper order is not open");
        self.execute(TradingCommand::CancelOrder(CancelOrder::new(
            o.trader_id(),
            Some(self.client.client_id()),
            o.strategy_id(),
            o.instrument_id(),
            id,
            o.venue_order_id(),
            UUID4::new(),
            now(),
            None,
            None,
        )))
    }
}
