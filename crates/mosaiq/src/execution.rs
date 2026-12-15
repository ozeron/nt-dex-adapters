//! Nautilus owns the order cache. Only owned snapshots cross into the IO task.
//! Route by explicit client ID while retaining native market data instrument IDs.

use std::{cell::RefCell, rc::Rc, time::Instant};

use anyhow::{Context, ensure};
use async_trait::async_trait;
use nautilus_common::{
    cache::CacheView,
    clients::{ExecutionClient, ExecutionReportTask},
    clock::Clock,
    factories::{ClientConfig, ExecutionClientFactory},
    live::{get_runtime, runner::try_get_exec_event_sender},
    messages::{
        ExecutionReport,
        execution::{
            BatchCancelOrders, CancelAllOrders, CancelOrder, GenerateFillReports,
            GenerateOrderStatusReport, GenerateOrderStatusReports, GeneratePositionStatusReports,
            ModifyOrder, QueryAccount, QueryOrder, SubmitOrder, SubmitOrderList,
        },
    },
};
use nautilus_core::{Params, UnixNanos, time::get_atomic_clock_realtime};
use nautilus_live::ExecutionEventEmitter;
use nautilus_model::{
    accounts::AccountAny,
    enums::{AccountType, OmsType, OrderStatus},
    identifiers::{
        AccountId, ClientId, ClientOrderId, InstrumentId, StrategyId, TraderId, Venue, VenueOrderId,
    },
    orders::{Order, OrderAny},
    reports::{FillReport, OrderStatusReport, PositionStatusReport},
    types::{AccountBalance, Currency, MarginBalance},
};
use tokio::{sync::mpsc, task::JoinHandle, time::timeout};
use tokio_util::sync::CancellationToken;

use crate::{
    MosaiqExecutionClientConfig,
    reconcile::{Broker, now},
    websocket::{Action, Command, Session},
};

#[derive(Debug, Default, Clone, Copy)]
pub struct MosaiqExecutionClientFactory;

impl ExecutionClientFactory for MosaiqExecutionClientFactory {
    fn create(
        &self,
        trader_id: TraderId,
        name: &str,
        config: &dyn ClientConfig,
        cache: CacheView,
        _clock: Rc<RefCell<dyn Clock>>,
    ) -> anyhow::Result<Box<dyn ExecutionClient>> {
        let config = config
            .as_any()
            .downcast_ref::<MosaiqExecutionClientConfig>()
            .context("expected MosaiqExecutionClientConfig")?;
        Ok(Box::new(MosaiqExecutionClient::new(
            trader_id,
            ClientId::new_checked(name)?,
            config.clone(),
            cache,
        )?))
    }
    fn name(&self) -> &'static str {
        "MOSAIQ"
    }
    fn config_type(&self) -> &'static str {
        "MosaiqExecutionClientConfig"
    }
}

#[derive(Debug)]
pub struct MosaiqExecutionClient {
    client_id: ClientId,
    cache: CacheView,
    broker: Broker,
    tx: Option<mpsc::Sender<Box<Command>>>,
    shutdown: CancellationToken,
    worker: Option<JoinHandle<()>>,
}

impl MosaiqExecutionClient {
    pub fn new(
        trader: TraderId,
        client_id: ClientId,
        config: MosaiqExecutionClientConfig,
        cache: CacheView,
    ) -> anyhow::Result<Self> {
        let mut events = ExecutionEventEmitter::new(
            get_atomic_clock_realtime(),
            trader,
            config.account_id,
            AccountType::Margin,
            Some(Currency::USDC()),
        );
        if let Some(sender) = try_get_exec_event_sender() {
            events.set_sender(sender);
        }
        Ok(Self {
            client_id,
            cache,
            broker: Broker::new(config, events)?,
            tx: None,
            shutdown: CancellationToken::new(),
            worker: None,
        })
    }

    fn cached(
        &self,
        id: ClientOrderId,
        instrument: InstrumentId,
        strategy: StrategyId,
        venue: Option<VenueOrderId>,
    ) -> anyhow::Result<OrderAny> {
        let cache = self.cache.try_borrow()?;
        ensure!(
            cache.client_id(&id).is_none_or(|v| *v == self.client_id),
            "order belongs to another execution client"
        );
        let order = cache.try_order_owned(&id)?;
        ensure!(
            order.trader_id() == self.broker.events.trader_id()
                && order.strategy_id() == strategy
                && order.instrument_id() == instrument,
            "command does not match cached order"
        );
        ensure!(
            order.account_id().is_none_or(|v| v == self.account_id())
                && venue.is_none_or(|v| Some(v) == order.venue_order_id()),
            "wrong account or venue order id"
        );
        ensure!(!order.is_closed(), "order is closed");
        Ok(order)
    }

    fn queue(&self, order: OrderAny, action: Action) {
        let command = Box::new(Command {
            order,
            action,
            queued: Instant::now(),
        });
        let permit = (|| {
            ensure!(self.broker.config.writes_enabled, "Mosaiq writes disabled");
            self.broker.config.route(command.order.instrument_id())?;
            self.tx
                .as_ref()
                .context("Mosaiq disconnected")?
                .try_reserve()
                .context("Mosaiq queue full or disconnected")
        })();
        match permit {
            Ok(p) => p.send(command),
            Err(e) => command.deny(&self.broker, &e.to_string()),
        }
    }

    fn query(
        &self,
        job: impl Future<Output = anyhow::Result<()>> + Send + 'static,
    ) -> anyhow::Result<()> {
        ensure!(self.is_connected(), "Mosaiq disconnected");
        let stop = self.shutdown.clone();
        get_runtime().spawn(async move {
            tokio::select! {
                ()=stop.cancelled()=>{},
                result=job=>if let Err(e)=result {log::error!("Mosaiq query failed: {e}");}
            }
        });
        Ok(())
    }
}

impl Drop for MosaiqExecutionClient {
    fn drop(&mut self) {
        self.shutdown.cancel();
    }
}

#[async_trait(?Send)]
impl ExecutionClient for MosaiqExecutionClient {
    fn client_id(&self) -> ClientId {
        self.client_id
    }
    fn account_id(&self) -> AccountId {
        self.broker.config.account_id
    }
    fn venue(&self) -> Venue {
        self.account_id().get_issuer()
    }
    fn handles_order_venue(&self, venue: Venue) -> bool {
        self.broker
            .config
            .routes
            .iter()
            .any(|r| r.instrument_id.venue == venue)
    }
    fn oms_type(&self) -> OmsType {
        OmsType::Netting
    }
    fn get_account(&self) -> Option<AccountAny> {
        self.cache
            .try_borrow()
            .ok()?
            .account_owned(&self.account_id())
    }
    fn retain_unresolved_submissions(&self) -> bool {
        true
    }
    fn requires_authoritative_fills(&self) -> bool {
        true
    }
    fn provides_bulk_position_coverage(&self, _id: InstrumentId) -> bool {
        false
    }
    fn is_connected(&self) -> bool {
        self.tx.as_ref().is_some_and(|tx| !tx.is_closed())
    }
    fn generate_account_state(
        &self,
        balances: Vec<AccountBalance>,
        margins: Vec<MarginBalance>,
        reported: bool,
        ts_event: UnixNanos,
        info: Option<Params>,
    ) -> anyhow::Result<()> {
        self.broker
            .events
            .try_emit_account_state(balances, margins, reported, ts_event, info)
    }

    fn start(&mut self) -> anyhow::Result<()> {
        self.broker.events.set_sender(
            try_get_exec_event_sender().context("missing Nautilus execution event sender")?,
        );
        Ok(())
    }

    fn stop(&mut self) -> anyhow::Result<()> {
        self.shutdown.cancel();
        self.tx = None;
        Ok(())
    }
    fn reset(&mut self) -> anyhow::Result<()> {
        self.stop()
    }
    fn dispose(&mut self) -> anyhow::Result<()> {
        self.stop()
    }

    async fn disconnect(&mut self) -> anyhow::Result<()> {
        self.stop()?;
        if let Some(worker) = self.worker.take() {
            worker.await?;
        }
        Ok(())
    }

    async fn connect(&mut self) -> anyhow::Result<()> {
        if self.is_connected() {
            return Ok(());
        }
        self.disconnect().await?;
        ensure!(
            self.broker.events.is_initialized(),
            "execution sender not installed"
        );
        {
            let cache = self.cache.try_borrow()?;
            for o in cache.orders(None, None, None, Some(&self.account_id()), None) {
                if o.trader_id() == self.broker.events.trader_id()
                    && cache.client_id(&o.client_order_id()) == Some(&self.client_id)
                    && self.broker.config.route(o.instrument_id()).is_ok()
                {
                    self.broker
                        .remember(self.broker.cloid(o.client_order_id()), &o, true)?;
                }
            }
        }
        let mut session = timeout(
            self.broker.config.timeout,
            Session::open(self.broker.clone()),
        )
        .await??;
        let (tx, mut rx) = mpsc::channel(256);
        self.shutdown = CancellationToken::new();
        let stop = self.shutdown.clone();
        let broker = self.broker.clone();
        self.worker = Some(get_runtime().spawn(async move {
            tokio::select! {
                biased;
                () = stop.cancelled() => {},
                result = session.run(&mut rx) => {
                    if let Err(e) = result {
                        log::error!("Mosaiq session ended, reconcile outstanding orders: {e}");
                    }
                }
            }
            rx.close();
            stop.cancel();
            while let Some(cmd) = rx.recv().await {
                cmd.deny(&broker, "session ended before send");
            }
        }));
        self.tx = Some(tx);
        Ok(())
    }

    fn submit_order(&self, cmd: SubmitOrder) -> anyhow::Result<()> {
        let o = self.cached(
            cmd.client_order_id,
            cmd.instrument_id,
            cmd.strategy_id,
            None,
        )?;
        ensure!(
            matches!(o.status(), OrderStatus::Initialized | OrderStatus::Released),
            "refusing to replay an in-flight order"
        );
        self.queue(o, Action::Place);
        Ok(())
    }

    fn submit_order_list(&self, cmd: SubmitOrderList) -> anyhow::Result<()> {
        for init in cmd.order_inits {
            let o = self.cached(
                init.client_order_id,
                init.instrument_id,
                init.strategy_id,
                None,
            )?;
            self.broker
                .events
                .emit_order_denied(&o, "Mosaiq order lists unsupported");
        }
        Ok(())
    }

    fn modify_order(&self, cmd: ModifyOrder) -> anyhow::Result<()> {
        let o = self.cached(
            cmd.client_order_id,
            cmd.instrument_id,
            cmd.strategy_id,
            cmd.venue_order_id,
        )?;
        if cmd.trigger_price.is_some() {
            self.broker.events.emit_order_modify_denied(
                &o,
                "trigger price unsupported",
                now(),
                Some(cmd.command_id),
            );
            return Ok(());
        }
        self.queue(o, Action::Modify(cmd.quantity, cmd.price, cmd.command_id));
        Ok(())
    }

    fn cancel_order(&self, cmd: CancelOrder) -> anyhow::Result<()> {
        let o = self.cached(
            cmd.client_order_id,
            cmd.instrument_id,
            cmd.strategy_id,
            cmd.venue_order_id,
        )?;
        self.queue(o, Action::Cancel(cmd.command_id));
        Ok(())
    }

    fn batch_cancel_orders(&self, cmd: BatchCancelOrders) -> anyhow::Result<()> {
        let mut error = None;
        for cancel in cmd.cancels {
            if let Err(e) = self.cancel_order(cancel) {
                error = Some(e);
            }
        }
        error.map_or(Ok(()), Err)
    }

    fn cancel_all_orders(&self, cmd: CancelAllOrders) -> anyhow::Result<()> {
        self.broker.config.route(cmd.instrument_id)?;
        let cache = self.cache.try_borrow()?;
        let orders = cache.orders_open(
            None,
            Some(&cmd.instrument_id),
            Some(&cmd.strategy_id),
            Some(&self.account_id()),
            cmd.order_side,
        );
        let in_flight = cache.orders_inflight(
            None,
            Some(&cmd.instrument_id),
            Some(&cmd.strategy_id),
            Some(&self.account_id()),
            cmd.order_side,
        );
        for o in orders
            .into_iter()
            .chain(in_flight.into_iter().filter(|o| !o.is_open()))
        {
            if !o.is_pending_cancel()
                && cache.client_id(&o.client_order_id()) == Some(&self.client_id)
                && o.trader_id() == self.broker.events.trader_id()
            {
                self.queue(o.cloned(), Action::Cancel(cmd.command_id));
            }
        }
        Ok(())
    }

    fn query_account(&self, cmd: QueryAccount) -> anyhow::Result<()> {
        ensure!(cmd.account_id == self.account_id(), "wrong Mosaiq account");
        let b = self.broker.clone();
        self.query(async move {
            let state = b.http.state().await?;
            b.account(state.get("userData").context("missing userData")?, now())
        })
    }

    fn query_order(&self, cmd: QueryOrder) -> anyhow::Result<()> {
        let b = self.broker.clone();
        self.query(async move {
            if let Some(report) = b
                .lookup(
                    Some(cmd.instrument_id),
                    Some(cmd.client_order_id),
                    cmd.venue_order_id,
                )
                .await?
            {
                b.events
                    .try_send_execution_report(ExecutionReport::Order(Box::new(report)))?;
            }
            Ok(())
        })
    }

    async fn generate_order_status_report(
        &self,
        cmd: &GenerateOrderStatusReport,
    ) -> anyhow::Result<Option<OrderStatusReport>> {
        self.broker
            .lookup(cmd.instrument_id, cmd.client_order_id, cmd.venue_order_id)
            .await
    }
    async fn generate_order_status_reports(
        &self,
        cmd: &GenerateOrderStatusReports,
    ) -> anyhow::Result<Vec<OrderStatusReport>> {
        self.broker.orders(cmd).await
    }
    async fn generate_fill_reports(
        &self,
        cmd: GenerateFillReports,
    ) -> anyhow::Result<Vec<FillReport>> {
        self.broker.fills(&cmd).await
    }
    async fn generate_position_status_reports(
        &self,
        cmd: &GeneratePositionStatusReports,
    ) -> anyhow::Result<Vec<PositionStatusReport>> {
        self.broker.positions(cmd.instrument_id).await
    }

    fn generate_order_status_report_task(
        &self,
        cmd: &GenerateOrderStatusReport,
    ) -> Option<ExecutionReportTask<Option<OrderStatusReport>>> {
        let b = self.broker.clone();
        let cmd = cmd.clone();
        Some(ExecutionReportTask::new(
            async move {
                b.lookup(cmd.instrument_id, cmd.client_order_id, cmd.venue_order_id)
                    .await
            },
            Ok,
        ))
    }
    fn generate_order_status_reports_task(
        &self,
        cmd: &GenerateOrderStatusReports,
    ) -> Option<ExecutionReportTask<Vec<OrderStatusReport>>> {
        let b = self.broker.clone();
        let cmd = cmd.clone();
        Some(ExecutionReportTask::new(
            async move { b.orders(&cmd).await },
            Ok,
        ))
    }
    fn generate_fill_reports_task(
        &self,
        cmd: &GenerateFillReports,
    ) -> Option<ExecutionReportTask<Vec<FillReport>>> {
        let b = self.broker.clone();
        let cmd = cmd.clone();
        Some(ExecutionReportTask::new(
            async move { b.fills(&cmd).await },
            Ok,
        ))
    }
    fn generate_position_status_reports_task(
        &self,
        cmd: &GeneratePositionStatusReports,
    ) -> Option<ExecutionReportTask<Vec<PositionStatusReport>>> {
        let b = self.broker.clone();
        let instrument = cmd.instrument_id;
        Some(ExecutionReportTask::new(
            async move { b.positions(instrument).await },
            Ok,
        ))
    }
}
