---
name: build-data-connectors
description: Checklist and known failure modes for a public market-data connector in nt-dex-adapters (NautilusTrader adapter crate plus record, replay and reconcile node commands). Use it to start, extend, review or qualify a venue connector.
---

# Build data connectors

Scope: one public, data-only venue connector. It has a crate `crates/<venue>` and the node commands `record-<venue>`, `replay-<venue>` and `reconcile-<venue>`.

Read these first:
- `AGENTS.md`: the per-venue steps and repository rules.
- `docs/connector-checklist.jsonl`: the full NautilusTrader adapter checklist.
- `crates/grvt` and `bins/node/src/grvt.rs`: the reference for structure.

## Rules

- Do one venue on one branch.
- Use public endpoints only. Do not add order or account code.
- Put Rust comments only in the leading `//!` file header.
- Put `nautilus-*` versions only in the root `Cargo.toml`.
- In shared files (root `Cargo.toml`, `README.md`, `bins/node/src/main.rs`), only add lines. Other venue branches change the same places.
- Run `scripts/gate.sh` before each commit.
- Do not push. Push only when the user tells you to.

## Steps

1. **Capture.** Record raw public frames for 3 hours or more. Keep the sent requests, the connection ID, the receive time of each frame, and a marker at each disconnect. Copy small fixtures to `crates/<venue>/test_data/` with time, source and channel.
2. **Protocol notes.** From the docs and the captures, write down the sequence fields, snapshot rules, heartbeat, rate limits, time units, ID formats and value units. Example: funding can be a percent or a fraction. If the docs and the captures differ, use the captures and record the difference.
3. **Instruments.** Load them from REST. Get price and size precision from the venue increments. Compare increments as decimals, not as strings. Reject a symbol that maps to more than one market. Refresh on a timer. Publish a changed definition before data that uses it.
4. **Parser** (`parse.rs`). Input: bytes and receive time. Output: Nautilus data. Do not use the network or the clock. Test each fixture.
5. **Sync** (`sync.rs`). Put sequence, snapshot and trade-continuity rules in pure functions. Unit-test every rule.
6. **WebSocket.** Subscribe, send heartbeats, reconnect with exponential backoff, and resync only the stream that has a gap. Put the raw-frame dump behind an opt-in flag that is off by default.
7. **Data client, config, factory.** Keep the node data-only. Validate the config. Return an error for each unsupported subscription. The default `subscribe_bars` returns Ok, so override it when bars are not live.
8. **Record, replay, reconcile.** Record into the streaming catalog. Replay it through a backtest. Reconcile it against venue REST data.
9. **Qualify.** Do a 24-hour run (see "Done when"). Then mark the venue complete in `README.md`.

## Things to watch

### Books
- Never publish a crossed book. Hold the batch and resubscribe that market only.
- Before you apply a delta, check the previous and the current sequence number.
- After each subscribe or reconnect, start from a snapshot. Do this also when the venue merges updates.
- After a reconnect, the snapshot can be older than the last book you published. Reject it and try again.
- Set a deadline while you wait for a snapshot.
- Keep book sequence numbers increasing across reconnects.
- Skip placeholder levels, for example a zero price.
- Set `F_LAST` on the last delta of each batch. In replay, fail when a batch has no last delta.

### Trades
- Remove duplicates by venue trade ID. Validate a trade before you add it to the duplicate cache.
- After a reconnect, fill the gap from REST trade history. Hold live trades until the fill is done, then release them in time order.
- A trade snapshot can come in many frames. Wait for all frames, with an idle deadline, before you go live.
- WebSocket and REST trade IDs can be different. Check this on mainnet.

### Subscriptions and state
- Keep state per (stream, instrument). Give each subscription a generation number. Reset state only when the subscription ends.
- A subscribe during reconnect backoff must start new state.
- A change or delisting of one market must not stop other markets.
- Use one rate limiter for each venue host. Obey `Retry-After`.
- Stop poll results when the user unsubscribes.
- Stop the feed when the Nautilus event channel closes.

### Time and history
- Set `ts_event` from venue time and `ts_init` from receive time. Publish in `ts_init` order for each stream.
- Convert request bounds with `try_datetime_to_unix_nanos`. Reject times before 1970.
- Return only closed bars. Select bars by close time. Page from interval open times. Obey the venue page limit.
- If a history cursor repeats before the request is complete, return an error. Do not return partial history.

### Recording and replay
- At shutdown, actors stop but the catalog writer continues. Count recorded rows with message-bus subscriptions on pattern `*`, not with actor handlers.
- Fail the recording when a requested market writes no data.
- Write the evidence file (counts and digests) only when the recording passes.
- Replay in 15-minute `ts_init` windows to limit memory.
- Fail the replay when an actor rejects a row or when the counts differ from the evidence.

### Reconciliation
- Compare trade count and volume for each complete UTC minute with venue candles and the venue trade list.
- Use the recorded time span of each market.
- Treat missing coverage as a failure.

### Long runs
- Start runs longer than 30 minutes in detached tmux: `tmux new-session -d -s <name> "caffeinate -i <script>"`. T3 Code kills the processes of a session 30 minutes after the session becomes idle. `nohup` does not prevent this.
- Make the wrapper script write a start line and the exit code of each step.

## Done when

- `scripts/gate.sh` passes.
- Each fix has a test that fails without the fix.
- A 24-hour record, replay and reconcile run exits 0, with no crossed books, no unexplained gaps, and trades that match the venue.
- The README section lists the data types, the verification run and the open gaps.
- An independent review has no open findings.
