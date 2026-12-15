//! Prepare planned socket replacements while the active socket keeps publishing.
//! `Output` publishes each book as the levels that changed since the last published book for
//! that depth subscription. A new epoch (reconnect or handover) forgets every published book, so
//! the first book of each socket is a full snapshot.

use super::{
    Channel, Data, DataEvent, Demand, Duration, EventSender, HashMap, Instant, Message, SinkExt,
    Socket, Source, Stream, StreamExt, SubscriptionHealth, json, sleep, timeout,
};
use anyhow::Context;
use nautilus_model::identifiers::{InstrumentId, TradeId};
use nt_dex_support::levels::ChangedLevels;
use std::collections::{HashSet, VecDeque};

const CAPACITY: usize = 65536;

pub(super) struct Ready {
    pub started: Instant,
    pub socket: Socket,
    pub sequence: Option<u64>,
    pub health: SubscriptionHealth,
    pub bootstrap: Vec<Data>,
}

impl Stream {
    pub(super) async fn replacement(&self, demand: &Demand) -> anyhow::Result<Ready> {
        let Some(secs) = self.config.rotation_secs.filter(|_| !demand.is_empty()) else {
            return std::future::pending().await;
        };
        sleep(Duration::from_secs(secs)).await;
        timeout(
            Duration::from_secs(self.config.io_timeout_secs),
            self.prepare(demand),
        )
        .await?
    }

    async fn prepare(&self, demand: &Demand) -> anyhow::Result<Ready> {
        let started = Instant::now();
        let mut socket = self.open().await?;
        let mut health = SubscriptionHealth::default();
        let mut books = HashSet::new();
        for &(channel, id) in demand.keys() {
            if channel == Channel::Depth {
                books.insert(id);
            }
            health.pending.insert((channel, id), Instant::now());
            socket.send(Message::text(json!({"type":"subscribe","channels":[channel.wire()],"symbols":[id.symbol.as_str()]}).to_string())).await?;
        }
        let challenge = b"qfex-handover";
        socket
            .send(Message::Ping(challenge.to_vec().into()))
            .await?;
        let mut pong = false;
        let mut sequence = None;
        let mut bootstrap = Vec::new();
        while !pong || !health.pending.is_empty() || !books.is_empty() {
            match socket.next().await.context("replacement socket ended")?? {
                Message::Text(text) => {
                    if let Some(data) = self.frame(
                        &text,
                        demand,
                        &mut sequence,
                        &mut health,
                        Source::Replacement,
                    )? {
                        if let Data::BookDeltas(book) = &data {
                            books.remove(&book.instrument_id);
                        }
                        anyhow::ensure!(bootstrap.len() < CAPACITY, "replacement buffer filled");
                        bootstrap.push(data);
                    }
                }
                Message::Pong(payload) if payload.as_ref() == challenge => pong = true,
                Message::Ping(_) => socket.flush().await?,
                Message::Close(_) => anyhow::bail!("replacement closed"),
                _ => {}
            }
        }
        Ok(Ready {
            started,
            socket,
            sequence,
            health,
            bootstrap,
        })
    }
}

#[derive(Default)]
pub(super) struct Output {
    trades: HashSet<(InstrumentId, TradeId)>,
    order: VecDeque<(InstrumentId, TradeId)>,
    epoch_base: u64,
    last_book_sequence: u64,
    last_eviction: Option<Instant>,
    latest: HashMap<(Channel, InstrumentId), nautilus_core::UnixNanos>,
    levels: ChangedLevels,
}

impl Output {
    pub(super) fn new_epoch(&mut self) {
        self.epoch_base = self.last_book_sequence;
        self.levels.reset();
    }

    pub(super) fn history_overflowed_since(&self, since: Instant) -> bool {
        self.last_eviction.is_some_and(|time| time >= since)
    }

    pub(super) fn publish(
        &mut self,
        sender: &EventSender<DataEvent>,
        mut data: Data,
        demand: &Demand,
    ) -> anyhow::Result<()> {
        let observation = match &data {
            Data::Trade(t) => {
                let key = (t.instrument_id, t.trade_id);
                if !self.trades.insert(key) {
                    return Ok(());
                }
                self.order.push_back(key);
                if self.order.len() > CAPACITY
                    && let Some(old) = self.order.pop_front()
                {
                    self.trades.remove(&old);
                    self.last_eviction = Some(Instant::now());
                }
                None
            }
            Data::BookDeltas(b) => Some((Channel::Depth, b.instrument_id, b.ts_event)),
            Data::Quote(q) => Some((Channel::Quotes, q.instrument_id, q.ts_event)),
            Data::MarkPrice(m) => Some((Channel::Mark, m.instrument_id, m.ts_event)),
            Data::IndexPrice(i) => Some((Channel::Index, i.instrument_id, i.ts_event)),
            Data::FundingRate(f) => Some((Channel::Funding, f.instrument_id, f.ts_event)),
            _ => None,
        };
        if let Some((channel, id, time)) = observation {
            let latest = self.latest.entry((channel, id)).or_default();
            if time < *latest {
                return Ok(());
            }
            *latest = time;
        }
        if let Data::BookDeltas(book) = &mut data {
            let sequence = self
                .epoch_base
                .checked_add(book.sequence)
                .context("QFEX book sequence overflow")?;
            book.sequence = sequence;
            for row in &mut book.deltas {
                row.sequence = sequence;
            }
            self.last_book_sequence = sequence;
            let want = demand
                .get(&(Channel::Depth, book.instrument_id))
                .with_context(|| {
                    format!("QFEX book without depth demand for {}", book.instrument_id)
                })?;
            let Some(changed) = self.levels.next((**book).clone(), want.generation)? else {
                return Ok(());
            };
            **book = changed;
        }
        sender
            .send(DataEvent::Data(data))
            .map_err(|_| anyhow::anyhow!("QFEX receiver closed"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parse::{TickSpec, WireBook, instruments, specs};
    use nautilus_core::UnixNanos;
    use nautilus_model::{
        data::OrderBookDeltas,
        enums::{BookAction, BookType},
        orderbook::OrderBook,
    };
    use serde_json::Value;
    use tokio::sync::mpsc;

    #[derive(serde::Deserialize)]
    struct Capture {
        ts_recv_ns: UnixNanos,
        raw: String,
    }

    fn capture(line: &str) -> anyhow::Result<(Value, UnixNanos)> {
        let row: Capture = serde_json::from_str(line)?;
        Ok((serde_json::from_str(&row.raw)?, row.ts_recv_ns))
    }

    fn spec() -> anyhow::Result<TickSpec> {
        let row: Capture = serde_json::from_str(include_str!("../../test_data/refdata.jsonl"))?;
        specs(&instruments(row.raw.as_bytes(), row.ts_recv_ns)?)
            .remove("AAPL-USD")
            .context("missing AAPL definition")
    }

    struct Harness {
        spec: TickSpec,
        output: Output,
        demand: Demand,
        sender: EventSender<DataEvent>,
        events: mpsc::UnboundedReceiver<DataEvent>,
        replayed: OrderBook,
        rows: usize,
    }

    impl Harness {
        fn new() -> anyhow::Result<Self> {
            let spec = spec()?;
            let (tx, events) = mpsc::unbounded_channel();
            Ok(Self {
                spec,
                output: Output::default(),
                demand: Demand::from([(
                    (Channel::Depth, spec.id),
                    super::super::Want {
                        limit: Some(20),
                        generation: 0,
                    },
                )]),
                sender: EventSender::from(tx),
                events,
                replayed: OrderBook::new(spec.id, BookType::L2_MBP),
                rows: 0,
            })
        }

        fn publish(
            &mut self,
            book: &Value,
            received: UnixNanos,
        ) -> anyhow::Result<Option<OrderBookDeltas>> {
            let text = book.to_string();
            let source =
                serde_json::from_str::<WireBook>(&text)?.snapshot(self.spec, received, 20)?;
            self.output.publish(
                &self.sender,
                Data::BookDeltas(Box::new(source.clone())),
                &self.demand,
            )?;
            let published = match self.events.try_recv() {
                Ok(DataEvent::Data(Data::BookDeltas(batch))) => Some(*batch),
                Ok(_) => anyhow::bail!("unexpected QFEX event"),
                Err(_) => None,
            };
            if let Some(batch) = &published {
                self.rows = self.rows.saturating_add(batch.deltas.len());
                self.replayed.apply_deltas(batch)?;
            }
            let mut expected = OrderBook::new(self.spec.id, BookType::L2_MBP);
            expected.apply_deltas(&source)?;
            let ladder = |book: &OrderBook| {
                book.bids(None)
                    .chain(book.asks(None))
                    .flat_map(|level| {
                        level
                            .iter()
                            .map(|order| (order.side, order.price, order.size))
                    })
                    .collect::<Vec<_>>()
            };
            assert_eq!(ladder(&self.replayed), ladder(&expected));
            Ok(published)
        }
    }

    fn edit(book: &Value, sequence: u64, change: impl FnOnce(&mut Value)) -> Value {
        let mut book = book.clone();
        book["sequence"] = sequence.into();
        change(&mut book);
        book
    }

    fn actions(batch: &OrderBookDeltas) -> Vec<(BookAction, String)> {
        batch
            .deltas
            .iter()
            .map(|row| (row.action, row.order.price.to_string()))
            .collect()
    }

    #[test]
    fn captured_books_publish_changed_levels_and_restart_from_snapshots() -> anyhow::Result<()> {
        let mut harness = Harness::new()?;
        let (startup, received) = capture(include_str!("../../test_data/startup-level2.jsonl"))?;
        let first = harness
            .publish(&startup, received)?
            .context("missing startup book")?;
        assert_eq!(first.deltas.len(), 41);
        assert_eq!(
            first.deltas.first().map(|row| row.action),
            Some(BookAction::Clear)
        );
        assert_eq!(harness.publish(&edit(&startup, 2, |_| {}), received)?, None);
        let changed = edit(&startup, 3, |book| {
            book["bid"][0][1] = "9.7".into();
            if let Some(asks) = book["ask"].as_array_mut() {
                asks.pop();
            }
        });
        let diff = harness
            .publish(&changed, received)?
            .context("missing changed levels")?;
        assert_eq!(
            actions(&diff),
            [
                (BookAction::Delete, "358.81".to_owned()),
                (BookAction::Update, "358.30".to_owned())
            ]
        );
        assert_eq!(diff.sequence, 3);
        assert_eq!(
            diff.deltas.iter().map(|row| row.flags).collect::<Vec<_>>(),
            [0, 128]
        );

        harness.output.new_epoch();
        let (reconnect, received) =
            capture(include_str!("../../test_data/reconnect-level2.jsonl"))?;
        assert_eq!(reconnect["bid"], startup["bid"]);
        let resent = harness
            .publish(&reconnect, received)?
            .context("missing reconnect book")?;
        assert_eq!(
            resent.deltas.first().map(|row| row.action),
            Some(BookAction::Clear)
        );
        assert_eq!(resent.sequence, 4);

        harness.demand.insert(
            (Channel::Depth, harness.spec.id),
            super::super::Want {
                limit: Some(20),
                generation: 1,
            },
        );
        let resubscribed = harness
            .publish(&edit(&reconnect, 2, |_| {}), received)?
            .context("missing resubscribed book")?;
        assert_eq!(resubscribed.deltas.len(), 41);
        Ok(())
    }

    #[test]
    fn zero_price_bid_is_added_and_deleted_like_any_displayed_level() -> anyhow::Result<()> {
        let mut harness = Harness::new()?;
        let (zero, received) = capture(include_str!("../../test_data/level2-AAPL-zero-bid.jsonl"))?;
        let first = harness
            .publish(&zero, received)?
            .context("missing zero-bid book")?;
        assert_eq!(first.deltas.len(), 38);
        let without = edit(&zero, 1_353_140, |book| {
            if let Some(bids) = book["bid"].as_array_mut() {
                bids.pop();
            }
        });
        let removed = harness
            .publish(&without, received)?
            .context("missing removal")?;
        assert_eq!(actions(&removed), [(BookAction::Delete, "0.00".to_owned())]);
        let restored = harness
            .publish(&edit(&zero, 1_353_141, |_| {}), received)?
            .context("missing restore")?;
        assert_eq!(actions(&restored), [(BookAction::Add, "0.00".to_owned())]);
        assert_eq!(
            restored
                .deltas
                .first()
                .map(|row| row.order.size.to_string()),
            Some("36.05000000".to_owned())
        );
        assert_eq!(harness.rows, 40);
        Ok(())
    }
}
