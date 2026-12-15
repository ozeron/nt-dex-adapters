//! A pool of WebSocket connections sharing one output channel.
//!
//! The venue caps the streams on one connection, so subscriptions are spread
//! over as many connections as they need. The assignment follows the Binance
//! futures client: skip streams that are already open, open connections
//! until there is room, then put each stream on the first connection with
//! space. A connection keeps its streams across reconnects and is not closed
//! when it empties.
//!
//! Unlike the Binance client, a stream the venue refuses, or whose
//! `SUBSCRIBE` was never sent, is taken off its connection and handed back
//! to the caller to try again.

use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    time::Duration,
};

use crate::config::AsterDataClientConfig;
use ahash::AHashMap;
use nautilus_core::{UnixNanos, time::AtomicTime};
use nautilus_network::{
    Message, RECONNECTED,
    ratelimiter::quota::Quota,
    websocket::{MessageHandler, TransportBackend, WebSocketClient, WebSocketConfig},
};
use serde::Deserialize;
use serde_json::json;
use tokio::sync::mpsc::UnboundedSender;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use ustr::Ustr;

const CONTROL_KEY: &str = "control";
const CONTROL_PERIOD: Duration = Duration::from_millis(300);
const CONTROL_MESSAGE_BYTES: usize = 3_000;
const HEARTBEAT_SECS: u64 = 20;

pub(crate) type PoolFrame = (usize, UnixNanos, Instant, Message);

struct Ingress {
    queued: AtomicUsize,
    limit: usize,
    failed: AtomicBool,
    cancel: CancellationToken,
    losses: nt_dex_support::quality::Quarantined,
}

impl Ingress {
    fn bytes(message: &Message) -> usize {
        message
            .as_bytes()
            .len()
            .saturating_add(size_of::<PoolFrame>())
    }

    fn admit(&self, message: &Message) -> bool {
        if self.failed.load(Ordering::Acquire) {
            self.losses.dropped();
            return false;
        }
        let bytes = Self::bytes(message);
        let previous = self.queued.fetch_add(bytes, Ordering::Relaxed);
        if previous.saturating_add(bytes) <= self.limit {
            return true;
        }
        self.queued.fetch_sub(bytes, Ordering::Relaxed);
        self.losses.dropped();
        if !self.failed.swap(true, Ordering::AcqRel) {
            log::error!(
                "Aster ingress exceeded {} bytes, stopping session",
                self.limit
            );
            self.cancel.cancel();
        }
        false
    }

    fn release(&self, message: &Message) {
        self.queued
            .fetch_sub(Self::bytes(message), Ordering::Relaxed);
    }
}

#[derive(Deserialize)]
struct ControlReply {
    id: Option<u64>,
    error: Option<serde_json::Value>,
    code: Option<i64>,
}

struct Slot {
    socket: WebSocketClient,
    reconnects: ReconnectEpoch,
    streams: Vec<String>,
}

#[derive(Debug, Default)]
struct ReconnectEpoch {
    received: Arc<AtomicU64>,
    consumed: u64,
}

impl ReconnectEpoch {
    fn fence(&self) -> ReconnectFence {
        ReconnectFence {
            received: Arc::clone(&self.received),
            epoch: self.consumed,
        }
    }
}

#[derive(Debug)]
pub(crate) struct ReconnectFence {
    received: Arc<AtomicU64>,
    epoch: u64,
}

impl ReconnectFence {
    pub(crate) fn is_current(&self) -> bool {
        self.received.load(Ordering::Acquire) == self.epoch
    }

    pub(crate) fn matches(&self, other: &Self) -> bool {
        self.epoch == other.epoch && Arc::ptr_eq(&self.received, &other.received)
    }
}

fn control_chunks(streams: &[String]) -> Vec<&[String]> {
    let mut chunks = Vec::new();
    let mut rest = streams;
    while !rest.is_empty() {
        let mut bytes = 0_usize;
        let mut count = 0_usize;
        for stream in rest {
            bytes = bytes.saturating_add(stream.len()).saturating_add(3);
            if count > 0 && bytes > CONTROL_MESSAGE_BYTES {
                break;
            }
            count = count.saturating_add(1);
        }
        let (chunk, tail) = rest.split_at(count);
        chunks.push(chunk);
        rest = tail;
    }
    chunks
}

pub(crate) struct StreamPool {
    url: String,
    max_streams: usize,
    max_connections: usize,
    slots: Vec<Slot>,
    frames: UnboundedSender<PoolFrame>,
    ingress: Arc<Ingress>,
    clock: &'static AtomicTime,
    control_key: [Ustr; 1],
    next_request_id: u64,
    pending: AHashMap<u64, (usize, Vec<String>)>,
}

impl StreamPool {
    pub(crate) fn new(
        config: &AsterDataClientConfig,
        cancel: CancellationToken,
        frames: UnboundedSender<PoolFrame>,
        clock: &'static AtomicTime,
    ) -> Self {
        Self {
            url: format!("{}/stream", config.base_url_ws.trim_end_matches('/')),
            max_streams: config.max_streams_per_connection,
            max_connections: config.max_connections,
            slots: Vec::new(),
            frames,
            ingress: Arc::new(Ingress {
                queued: AtomicUsize::default(),
                limit: config.ingress_buffer_bytes,
                failed: AtomicBool::default(),
                cancel,
                losses: config.quarantined.clone(),
            }),
            clock,
            control_key: [Ustr::from(CONTROL_KEY)],
            next_request_id: 0,
            pending: AHashMap::new(),
        }
    }

    pub(crate) const fn capacity(max_streams: usize, max_connections: usize) -> usize {
        max_streams.saturating_mul(max_connections)
    }

    pub(crate) fn reconnect_fence(&self, stream: &str) -> Option<ReconnectFence> {
        self.slots
            .iter()
            .find(|slot| slot.streams.iter().any(|open| open == stream))
            .map(|slot| slot.reconnects.fence())
    }

    pub(crate) fn connections(&self) -> usize {
        self.slots.len()
    }

    pub(crate) fn queued_frame_bytes(&self) -> usize {
        self.ingress.queued.load(Ordering::Relaxed)
    }

    pub(crate) fn frame_received(&self, message: &Message) {
        self.ingress.release(message);
    }

    fn free(&self) -> usize {
        self.slots
            .iter()
            .map(|slot| self.max_streams.saturating_sub(slot.streams.len()))
            .sum()
    }

    pub(crate) async fn open_connection(&mut self) -> anyhow::Result<()> {
        let index = self.slots.len();
        let frames = self.frames.clone();
        let ingress = Arc::clone(&self.ingress);
        let clock = self.clock;
        let reconnects = ReconnectEpoch::default();
        let counter = Arc::clone(&reconnects.received);
        let handler: MessageHandler = Arc::new(move |message: Message| {
            if matches!(&message, Message::Text(text) if text.as_ref() == RECONNECTED.as_bytes()) {
                counter.fetch_add(1, Ordering::AcqRel);
            }
            let received_at = clock.get_time_ns();
            if ingress.admit(&message)
                && let Err(error) = frames.send((index, received_at, Instant::now(), message))
            {
                ingress.release(&error.0.3);
            }
        });
        let config = WebSocketConfig {
            url: self.url.clone(),
            headers: Vec::new(),
            heartbeat_interval_secs: Some(HEARTBEAT_SECS),
            heartbeat_payload: None,
            connect_timeout_ms: Some(10_000),
            reconnect_delay_initial_ms: Some(500),
            reconnect_delay_max_ms: Some(5_000),
            reconnect_backoff_factor: Some(2.0),
            reconnect_jitter_ms: Some(250),
            reconnect_max_attempts: None,
            heartbeat_timeout_secs: None,
            idle_timeout_ms: None,
            writer_capacity: None,
            backend: TransportBackend::default(),
            proxy_url: None,
            max_message_size_bytes: None,
            max_frame_size_bytes: None,
        };
        let keyed_quotas = Quota::with_period(CONTROL_PERIOD)
            .map(|quota| (CONTROL_KEY.to_owned(), quota))
            .into_iter()
            .collect();
        let socket = WebSocketClient::builder()
            .config(config)
            .message_handler(handler)
            .keyed_quotas(keyed_quotas)
            .connect()
            .await
            .map_err(|error| {
                anyhow::anyhow!("failed to connect Aster WebSocket {index}: {error}")
            })?;
        self.slots.push(Slot {
            socket,
            reconnects,
            streams: Vec::new(),
        });
        log::info!("Aster WebSocket connection {index} opened");
        Ok(())
    }

    async fn send(&mut self, slot: usize, method: &str, streams: &[String]) -> usize {
        let mut sent = 0_usize;
        for chunk in control_chunks(streams) {
            self.next_request_id = self.next_request_id.wrapping_add(1);
            let id = self.next_request_id;
            let request = json!({ "method": method, "params": chunk, "id": id });
            let Some(socket) = self.slots.get(slot).map(|slot| &slot.socket) else {
                break;
            };
            if let Err(error) = socket
                .send_text(request.to_string(), Some(&self.control_key))
                .await
            {
                log::error!("Aster {method} on connection {slot} failed: {error}");
                break;
            }
            if method == "SUBSCRIBE" {
                self.pending.insert(id, (slot, chunk.to_vec()));
            }
            sent = sent.saturating_add(chunk.len());
        }
        sent
    }

    pub(crate) async fn subscribe(&mut self, streams: &[String]) -> Vec<String> {
        let new: Vec<String> = streams
            .iter()
            .filter(|stream| !self.slots.iter().any(|slot| slot.streams.contains(stream)))
            .cloned()
            .collect();
        if new.is_empty() {
            return Vec::new();
        }

        while self.free() < new.len() && self.slots.len() < self.max_connections {
            if let Err(error) = self.open_connection().await {
                log::error!("{error:#}");
                break;
            }
        }

        let mut counts: Vec<usize> = self.slots.iter().map(|slot| slot.streams.len()).collect();
        let mut batches: Vec<Vec<String>> = vec![Vec::new(); self.slots.len()];
        let mut unplaced = Vec::new();
        for stream in new {
            let slot = counts.iter().position(|count| *count < self.max_streams);
            match slot.and_then(|slot| Some((counts.get_mut(slot)?, batches.get_mut(slot)?))) {
                Some((count, batch)) => {
                    *count = count.saturating_add(1);
                    batch.push(stream);
                }
                None => unplaced.push(stream),
            }
        }

        for (slot, mut batch) in batches.into_iter().enumerate() {
            if batch.is_empty() {
                continue;
            }
            let sent = self.send(slot, "SUBSCRIBE", &batch).await;
            unplaced.extend(batch.split_off(sent.min(batch.len())));
            if let Some(slot) = self.slots.get_mut(slot) {
                slot.streams.extend(batch);
            }
        }
        unplaced
    }

    pub(crate) async fn unsubscribe(&mut self, streams: &[String]) {
        let closing: Vec<(usize, Vec<String>)> = self
            .slots
            .iter_mut()
            .enumerate()
            .filter_map(|(index, slot)| {
                let (closing, kept) = std::mem::take(&mut slot.streams)
                    .into_iter()
                    .partition::<Vec<_>, _>(|stream| streams.contains(stream));
                slot.streams = kept;
                (!closing.is_empty()).then_some((index, closing))
            })
            .collect();
        for (slot, closing) in closing {
            self.send(slot, "UNSUBSCRIBE", &closing).await;
        }
    }

    pub(crate) async fn resubscribe(&mut self, slot: usize) -> (Vec<String>, Vec<String>) {
        self.pending.retain(|_, (owner, _)| *owner != slot);
        let streams = self
            .slots
            .get_mut(slot)
            .map(|slot| {
                slot.reconnects.consumed = slot.reconnects.consumed.wrapping_add(1);
                slot.streams.clone()
            })
            .unwrap_or_default();
        let sent = self.send(slot, "SUBSCRIBE", &streams).await;
        let unsent = streams.get(sent..).unwrap_or_default().to_vec();
        if let Some(slot) = self.slots.get_mut(slot) {
            slot.streams.truncate(sent);
        }
        (streams, unsent)
    }

    pub(crate) fn on_reply(&mut self, slot: usize, text: &str) -> Vec<String> {
        let Ok(reply) = serde_json::from_str::<ControlReply>(text) else {
            log::warn!("Aster sent an unrecognised control frame on connection {slot}");
            return Vec::new();
        };
        let refused = reply.error.is_some() || reply.code.is_some();
        let request = reply.id.and_then(|id| self.pending.remove(&id));
        if !refused {
            return Vec::new();
        }
        log::error!(
            "Aster refused a control request on connection {slot}, code={:?}",
            reply.code
        );
        let Some((owner, streams)) = request else {
            return Vec::new();
        };
        if let Some(slot) = self.slots.get_mut(owner) {
            slot.streams.retain(|stream| !streams.contains(stream));
        }
        streams
    }

    pub(crate) async fn close(&mut self) {
        for slot in self.slots.drain(..) {
            slot.socket.disconnect().await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn snapshot_fences_use_the_session_generation_while_reconnects_are_queued() {
        let mut epoch = ReconnectEpoch::default();
        let queued = epoch.fence();
        assert!(queued.is_current());
        assert!(queued.matches(&epoch.fence()));
        assert!(!queued.matches(&ReconnectEpoch::default().fence()));
        epoch.received.store(2, Ordering::Release);
        assert!(!queued.is_current());
        assert!(!epoch.fence().is_current());
        epoch.consumed = 1;
        assert!(!epoch.fence().is_current());
        epoch.consumed = 2;
        assert!(epoch.fence().is_current());
        assert!(!queued.is_current());
        assert!(!queued.matches(&epoch.fence()));
    }

    #[test]
    fn control_messages_stay_under_the_venue_limit() {
        let streams: Vec<String> = (0..200)
            .map(|n| format!("symbol{n:04}usdt@depth@100ms"))
            .collect();
        let chunks = control_chunks(&streams);
        assert!(chunks.len() > 1);
        assert_eq!(chunks.iter().map(|chunk| chunk.len()).sum::<usize>(), 200);
        for chunk in &chunks {
            let request = json!({ "method": "SUBSCRIBE", "params": chunk, "id": u64::MAX });
            assert!(request.to_string().len() < 4_000);
        }
        assert_eq!(chunks.concat(), streams);
    }

    #[test]
    fn a_single_oversized_stream_is_still_sent() {
        let streams = vec!["x".repeat(5_000), "y".to_owned()];
        let chunks = control_chunks(&streams);
        assert_eq!(chunks.len(), 2);
        assert_eq!(control_chunks(&[]).len(), 0);
    }
}
