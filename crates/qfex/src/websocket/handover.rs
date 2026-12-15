//! Prepare planned socket replacements while the active socket keeps publishing.

use super::{
    Channel, Data, DataEvent, Demand, Duration, EventSender, HashMap, Instant, Message, SinkExt,
    Socket, Source, Stream, StreamExt, SubscriptionHealth, json, sleep, timeout,
};
use anyhow::Context;
use nautilus_model::identifiers::{InstrumentId, TradeId};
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
}

impl Output {
    pub(super) fn new_epoch(&mut self) {
        self.epoch_base = self.last_book_sequence;
    }

    pub(super) fn history_overflowed_since(&self, since: Instant) -> bool {
        self.last_eviction.is_some_and(|time| time >= since)
    }

    pub(super) fn publish(
        &mut self,
        sender: &EventSender<DataEvent>,
        mut data: Data,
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
        }
        sender
            .send(DataEvent::Data(data))
            .map_err(|_| anyhow::anyhow!("QFEX receiver closed"))
    }
}
