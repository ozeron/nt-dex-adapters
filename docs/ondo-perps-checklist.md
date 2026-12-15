# Ondo Perps market-data connector checklist

Scope the connector to public data for USD-settled linear perpetuals. Follow the [per-venue checklist](../AGENTS.md) and log evidence against the applicable [NautilusTrader checks](connector-checklist.jsonl). Apply each `skip_when` condition against the connector's capabilities and keep checks pending where evidence is missing.

**2026-11-26 status.** Ondo development started after the local Variational merge (`fad89d9`). This slice registers an opt-in public data client for trades, top-of-book quotes, and ungrouped L2 replacement snapshots. Live catalog readback and full-day historical trade replay are verified. A full UTC day of live quotes and depth remains a separate qualification item. [Venue order](../README.md#milestones)

## Scope and capture

- [x] Register `nt-dex-ondo-perps` and its data client factory in the workspace.
- [x] Verify anonymous production REST metadata and public WebSocket subscriptions, starting with live `US500-USD.P` trades. Record advertised limits, observed subscription behavior, and remaining gaps below.
- [x] Save raw trade responses spanning more than a UTC day and live WebSocket examples of startup, history, steady state, and reconnect. Include UTC receive stamps and provenance in the [fixture inventory](../crates/ondo-perps/test_data/README.md).
- [x] Record two hours of live US500 data and compare metadata across the U.S. cash open.
- [ ] Compare metadata across an underlying-market closure and capture market pauses if observed.

## Instruments and parsing

- [x] Map enabled USD perpetuals and their exact price and size grids from `/v1/markets`. Preserve the `.P` symbol and exclude spot and disabled entries. [Market metadata](https://docs.ondoperps.xyz/api-reference/markets/get-markets)
- [x] Decode trades, quotes, and ungrouped depth with explicit receive timestamps. Test identical trade event times, signed clock ordering, and shorter replacement snapshots using captured fixtures.
- [ ] Verify mark and funding semantics before enabling those channels. [Funding rates](https://docs.ondoperps.xyz/funding-rates)

## Transport and data client

- [x] Implement public subscriptions, application ping/pong, reconnect, trade deduplication, and snapshot replacement. Raw payload logging defaults off.
- [x] Add configuration, a data-only client, fresh REST instrument requests, bounded historical trade requests, and the node factory.

## Catalog and qualification

- [x] Stream live instruments, quotes, trades and depth to the NautilusTrader catalog, verify promotion, and replay it through a data-only backtest.
- [x] Import and replay a full UTC day of US500 trades. Reconcile trade IDs and exact values against the captured REST pages and minute OHLCV against venue history.
- [ ] Qualify a full UTC day of live quotes and depth, and complete the applicable DataTester and recovery checks before marking the venue complete.

## Run the connector

```sh
cargo test --locked -p nt-dex-ondo-perps
cargo run --release --locked -p nt-dex-node -- record-ondo captures/ondo-perps/catalog-live --seconds 60 --depth=full US500-USD.P BTC-USD.P
cargo run --release --locked -p nt-dex-node -- record-ondo captures/ondo-perps/catalog-mixed --seconds 60 --depth=7 --depth-for=BTC-USD.P:full US500-USD.P
cargo run --release --locked -p nt-dex-node -- replay-ondo captures/ondo-perps/catalog-live
cargo run --release --locked -p nt-dex-node -- import-ondo-trades captures/ondo-perps/catalog-day crates/ondo-perps/test_data/markets.jsonl captures/ondo-perps/history-20261123T130836Z.jsonl US500-USD.P 2026-11-22
cargo run --release --locked -p nt-dex-node -- replay-ondo captures/ondo-perps/catalog-day
scripts/gate.sh
```

Give each recording or import a new catalog directory. `record-ondo` defaults to US500 trades and quotes. Add `--depth` for ten ungrouped levels per side, `--depth=N` for an explicit cap from 1 to 100, or `--depth=full` for all levels the venue publishes. `--depth=0` is equivalent to `--depth=full`. Use `--depth-for=SYMBOL:N` or `--depth-for=SYMBOL:full` to include a symbol with its own depth. Add `--debug-frames` for raw payloads and local receive timestamps.

The recorder writes `ondo-depth.json` next to the catalog data with the resolved depth by instrument. A null entry means depth is off, zero means full venue coverage, and a positive value is the cap per side. Readback and replay check depth coverage and caps using that file. Earlier catalogs and historical trade imports can replay without it. The live recorder also checks actor counts, instrument coverage, snapshot boundaries, and crossed books after Feather promotion. The historical importer requires a continuous cursor chain that brackets the whole UTC day. It uses reconstructed event time for `ts_init` during historical replay because those REST pages were captured later.

### Low-latency path

One `TCP_NODELAY` WebSocket decodes borrowed JSON fields, converts native decimal grids, and sends each event to Nautilus as it arrives. There is no extra sampling timer or adapter-side batching. Quotes come from `topOfBooksPerps`. In the two-hour US500 capture, median positive gaps between payload timestamps were 60 ms for quotes and 256 ms for depth. L2 snapshots carry sequence zero because the venue exposes no sequence. Each valid snapshot clears and replaces its observed book. A one-sided native top-of-book frame yields no quote.

`SubscribeBookDeltas.depth` sets a positive cap per instrument. With no explicit depth, the client uses `book_depth`, which defaults to 10 and accepts zero for Ondo's unlimited mode. The same socket groups subscriptions by channel and limit. To change an instrument's active limit, unsubscribe and subscribe again. The client serializes acknowledgement-bearing operations per market. A retired subscription stops publishing even if the same limit is requested again. A missing or mismatched acknowledgement reconnects the socket and restores current demand. The first valid snapshot establishes the book for the confirmed subscription. In the 39-second simultaneous US500 and BTC capture, limits 0, 10, and 100 each delivered 151 snapshots per market at a median 256 ms gap. Limits 0 and 100 returned identical books throughout that sample.

`max_full_depth_markets` defaults to 16 per connection. `depth_rows_per_message` defaults to 4,096 decoded rows, counting the clear row as well as price levels. A malformed, unrepresentable, or over-budget snapshot is rejected whole. The connector logs the affected book as stale and the next valid replacement restores it while other market data continues to flow. A malformed depth message whose market cannot be identified marks the active depth subscriptions stale. The limits bound admission and per-message expansion.

The socket sends an application ping every 15 seconds and reconnects on a missed pong. It subscribes with zero startup trade history. After reconnect, the first live trade and the last delivered trade ID bracket a paced REST cursor walk. While this runs, the affected market buffers up to 8,192 live trades. Quotes and depth keep flowing. Backfilled trades use the first post-reconnect trade's receipt timestamp for replay ordering, with original venue event times preserved. If the bounded walk cannot verify the join, the client logs a coverage gap and resumes with the buffered live trades. A full buffer forces a reconnect. A new connection obtains a replacement L2 snapshot directly from the socket.

Explicit instrument requests fetch fresh metadata. The stream's instrument grids come from its startup metadata, so restart the client to apply listing or increment changes. Bounded historical trade requests accept a single instrument, an optional inclusive time window, and a maximum of 32,000 returned rows or 32 cursor pages.

### Changed levels

Ondo resends each subscribed book about every 256 ms whether or not it changed. Since 2026-12-15 the connector publishes a full snapshot (Clear plus every level, `F_SNAPSHOT`) only for the first book on each connection and after each subscribe, limit change or resubscribe. Later books publish only the changed levels: Delete for a price that left the book, Update for a new size, Add for a new price, with `F_LAST` on the last row. An identical book publishes nothing. A full snapshot is also sent when a diff would not be smaller. Ondo depth has no venue sequence, so each valid book takes the next local sequence, increasing across reconnects. A rejected or over-budget book publishes nothing, and the next valid book is compared with the last one published. The shared logic is `ChangedLevels` in [levels.rs](../crates/support/src/levels.rs).

Two recorders ran side by side for 5 minutes on 2026-12-15, the previous release and this one, with full depth for BTC, ETH, US500 and NVDA and 10 levels for BNB. The previous release wrote 731,867 book rows in 5,770 snapshots. Replaying those snapshots through `ChangedLevels` rebuilt the source book exactly after all 5,770 books and produced 61,447 rows (11.9x fewer), the same count the new recorder wrote. The new catalog showed no crossed states, and `replay-ondo` matched all 14,219 events. Older catalogs of full snapshots still pass the readback and replay checks.

### Production implementation evidence

The release recorder loaded 84 instruments from production REST and recorded US500 and BTC on 2026-11-26. The 75-second run promoted eight trades, 57 quotes, and 579 L2 snapshots. Receipt-to-actor latency had a p95 bucket upper bound of 1,024 µs for each stream on this host. The p99 buckets were 1,024 µs for trades and quotes and 2,048 µs for depth. This measures local dispatch on a small holiday sample. It excludes venue publication time, network transit, and disk promotion.

In a separate 40-second run with raw frames enabled, an independent Parquet read matched one trade, 20 quotes, and all 6,426 delta rows in 306 snapshots against the active WebSocket window. That comparison covered instrument identity, both nanosecond timestamps, exact prices and sizes, trade IDs and sides, and snapshot actions and flags. Four frames received after unsubscribe remained in the raw log. Catalog replay delivered the live sample through the backtest actor. Logs and catalogs are under the local `captures/ondo-perps/implementation-20261126/` directory.

On 2026-11-27, a 75-second release run with `--depth=full` loaded 84 perpetual definitions and recorded US500 and BTC. An independent comparison against the active raw WebSocket frames matched all 43 trades, 1,005 quotes, and 100,007 delta rows across 546 snapshots, including the exact fractional BTC price in 242 snapshots. The backtest delivered every trade, quote, and snapshot. A separate 40-second run with `--depth=7` matched and replayed 7 trades, 566 quotes, and 288 snapshots with seven levels per side. The raw logs, catalogs, and audit are local in `captures/ondo-perps/full-depth-20261127T120737Z/` and `captures/ondo-perps/capped-depth-20261127T120828Z/`.

After the depth lifecycle rework, a 75-second release run loaded 84 definitions and recorded full BTC and seven-level US500 depth on one connection. Both markets delivered 290 snapshots. The wire audit matched the acknowledged limits to the catalog manifest and matched all 60,209 depth rows, 457 quotes, and 14 trades to the native payloads. The backtest delivered every event. The earlier full-depth catalog also replayed without a manifest. The new catalog, wire audit, and replay logs are local in `captures/ondo-perps/depth-rework-20261127T183343Z/`.

## Verified production protocol

Anonymous HTTPS `GET /v1/markets` returned 200 and anonymous `wss://api.ondoperps.xyz/ws` upgraded with 101. WebSocket commands and responses are JSON text. Public subscriptions accept explicit `markets` arrays. A single socket accepted six public channels for US500, and a single trades subscription accepted US500, BTC, and NVDA with three startup trades per market. An invalid market returned `type: "error"`. Kline accepted one market with `resolution: "1"` and returned an error for two markets. The maximum number of markets, subscriptions, and parallel sockets remains unverified. The sandbox REST metadata and WebSocket acknowledgement also worked anonymously. Its fees and disabled-market flags differed from production. Sandbox events and qualification are outside the initial scope. [Connect](https://docs.ondoperps.xyz/api-reference/connection/connect) · [Environments](https://docs.ondoperps.xyz/api-reference/integration_guide.md#sandbox-vs-production)

The venue documents a 32 KB maximum inbound WebSocket message, 25 requests/s with burst 50, and an idle timeout of 180 seconds. The published standard REST ceiling for endpoints without an override is 10 requests/s with burst 60, with variation by account and environment. The capture used low-rate reads and did not exhaust the ceilings. REST metadata advertised `Cache-Control: public, max-age=30`, and edge-cached responses were observed. Anonymous default Python HTTP requests received edge 403s where curl and the Rust transport returned 200. The Rust client paces REST requests at eight per second and honors a numeric `Retry-After` on HTTP 429. [REST limits](https://docs.ondoperps.xyz/api-reference/spot-api-guide.md#10-rate-limits) · [Markets payloads](../crates/ondo-perps/test_data/markets.jsonl)

An application `{"op":"ping"}` received `type: "pong"`, including during a live session using a 25-second interval. A no-subscription socket closed after 180.685 seconds without a close frame. An active trades subscription stayed open through a 205-second observation with no client ping. Use periodic application pings and a bounded pong deadline. Unsubscribing with the same channel and parameters produced `type: "unsubscribed"` on the probe sockets. [Transport fixtures](../crates/ondo-perps/test_data/transport.jsonl) · [Ping](https://docs.ondoperps.xyz/api-reference/connection/ping)

### Instruments and session state

`result.perps.tradingPairs` contained 97 unique `.P` IDs with quote `USD`. The separate `result.spot.tradingPairs` contained 28 entries. All 97 perps reported `tradingState: "TRADING"` and 13 also had `disabled: true`. Use both fields for eligibility. Preserve `market` as the exchange symbol, including `.P`, and keep `underlyingMarket`, UI display names, and TradingView IDs out of exchange symbol resolution.

For `US500-USD.P`, `pair.base = US500`, `pair.quote = USD`, price tick `quoteIncrement = 0.01`, and size lot `baseIncrement = 0.001`. The production record had `tradingState: "TRADING"` and omitted `disabled`. `/v1/perps/contracts` reported `contractType: "linear"`, `disabled: false`, `isClosed: false`, and `reduceOnly: false`. The market documentation specifies USD settlement. Model this as base US500, quote and settlement USD, and retain the increments as exact decimals.

BTC metadata reports a one-dollar order tick and a `0.0001` size lot. Both REST and WebSocket depth on 2026-11-27 published a bid at `51521.1`. A four-second full-depth probe across all 84 enabled markets delivered 1,023 snapshots and found this single distinct off-grid level. Keep the numerical BTC tick at one dollar and represent prices with one decimal place so Nautilus can record and replay the exact book. Trades and quotes still check the reported increments. [Captured BTC snapshot](../crates/ondo-perps/test_data/btc-full-depth.jsonl)

US500 traded before and after the 14:30 UTC U.S. cash open on 2026-11-23. Its full market metadata entry was identical in 42 samples before the open and 18 afterward. It reported `TRADING` throughout. REST history also contains trades for every UTC hour of Sunday 2026-11-22, including before the Sunday evening underlying session opens. `schedule` contains New York hours and holiday overrides. Use live venue state for status decisions. Metadata comparisons across the underlying's close, restricted states, and venue pauses are pending. [Metadata and contracts fixtures](../crates/ondo-perps/test_data/markets.jsonl) · [Markets](https://docs.ondoperps.xyz/markets) · [Extended hours](https://docs.ondoperps.xyz/weekend-trading)

### Two-hour US500 production capture

One anonymous socket carried all six public channels from 13:07:52 to 15:07:52 UTC on 2026-11-23. The socket stayed connected and returned all 288 application pongs. Every adjacent pair of the 361 REST trade checkpoints shared trade IDs. The final checkpoint extended past the last WebSocket fill.

Across the observed live trade window, WebSocket and REST contained the same 5,418 fills, with zero duplicate WebSocket IDs, event-time inversions, or field mismatches. All 55,941 top-of-book updates and all 27,760 depth snapshots were two-sided and uncrossed. Two depth frames returned nine and eight bids under the same ten-level subscription. [Local capture inventory](../crates/ondo-perps/test_data/README.md#full-local-captures)

### Live instrument and model test

An isolated Rust probe built against the workspace's NautilusTrader RC9 libraries validated a fresh two-minute production capture starting at 13:20:53 UTC on 2026-11-23. It constructed the 84 enabled linear USD perps, loaded them into NautilusTrader's instrument cache, and looked each one up by its canonical ID. The ID string round-trip preserved `.P`. Both market reads agreed on eligibility and increments for the enabled instruments. The contracts endpoint corroborated linear USD contracts and disabled flags for all 97 perp listings. The probe excluded 13 disabled perps and all 28 spot listings.

| Symbol | Price tick | Size lot | Live trades | Live quotes |
| --- | ---: | ---: | ---: | ---: |
| `US500-USD.P` | 0.01 | 0.001 | 109 | 733 |
| `BTC-USD.P` | 1 | 0.0001 | 56 | 695 |
| `NVDA-USD.P` | 0.01 | 0.01 | 10 | 917 |

All 175 `TradeTick`s and 2,345 `QuoteTick`s resolved through the cache and matched the published price and size grids with exact decimals. The quotes were two-sided and uncrossed. The probe parsed venue event times at nanosecond resolution, supplied local receive times separately, and saw acknowledgements for subscription and unsubscribe on both channels. Periodic REST checkpoints matched all 175 live fills field for field, with no extra REST fills inside each symbol's observed live trade time range. Offline negative controls rejected an off-grid price and an unlisted symbol.

The earlier isolated probe source, raw capture, and JSON summary are local under `captures/ondo-perps/`. [Local capture inventory](../crates/ondo-perps/test_data/README.md#full-local-captures)

### Trades, startup, and replay inputs

- Omitting `numPastTrades` and setting it to zero both yielded an acknowledgement followed by live-only updates in the probe. Requesting five yielded an immediate five-trade history batch with oldest-first event times, then live updates. Requesting 200 yielded 100 historical trades. Both history and live arrive as `type: "update"` with a `data` array and identical trade fields. An array can contain several fills at the same event time. The wire has no history flag or sequence.
- Use the opaque trade `id` with instrument identity as the deduplication key. Captured IDs were 32-character lowercase hex strings, stable across REST, live WebSocket and startup history. Use `aggressor_side` as taker side and read price, size, and cost from their decimal strings. Equal event times or price/size combinations can represent distinct fills.
- Parse trade `time` as UTC RFC 3339 with up to nine fractional digits and preserve nanoseconds in `ts_event`. The envelope `timestamp` is the venue frame time. Pass local receipt Unix nanoseconds explicitly for `ts_init` at the parsing boundary. In the two-hour capture, 439 fills had venue event times ahead of local receipt by up to 35.877 ms. Preserve both timestamps and accept this clock ordering. REST cursors are opaque. Pages are newest first, including page boundaries that split the same timestamp. Use the cursor and ID to preserve each fill.
- For the first live path, request zero history. Buffer live updates while querying REST on reconnect and reconcile until a known prior ID is found. Deduplicate the overlap by ID and surface a coverage gap if the anchor cannot be reached. In a deliberate 9.906-second disconnect, the 100-trade reconnect batch repeated all 12 observed trades from the old socket and included all 17 fills seen during the gap by a separate live socket. The replacement depth subscription also supplied a fresh snapshot.
- The local raw cursor walk retrieved 41 pages of 1,000 unique fills from 2026-11-23 13:08:36Z back to 2026-11-21 22:20:59Z. For `[2026-11-22T00:00:00Z, 2026-11-23T00:00:00Z)`, all 14,677 imported trade IDs, event timestamps, exact prices, sizes and aggressor sides matched the raw REST pages in Parquet. Their OHLC matched all 1,158 active one-minute TradingView bars, and base volume matched all 1,440 bars, including 282 zero-volume minutes. Total base volume was 1,538.786. The Nautilus backtest delivered all 14,677 catalog trades.

[Trade fixtures](../crates/ondo-perps/test_data/README.md#trades) · [REST trades](https://docs.ondoperps.xyz/api-reference/market-data/get-trades) · [TradingView history](https://docs.ondoperps.xyz/api-reference/market-data/get-price-history-tradingview)

### Depth and quotes

`depthBooksPerps` sent an immediate snapshot and then repeated independent replacement snapshots. Every payload supplied sorted ask and bid arrays of decimal-string price/size pairs with a market and a snapshot `time`. There was no sequence or checksum. Replacing both sides retires prices omitted from a subsequent snapshot. The next valid frame after reconnect can rebuild the book within the selected depth.

The default and `limit: 0` matched in all 32 same-time comparisons. The probe observed 100 asks and 59–61 bids and did not establish an absolute venue cap. `limit: 3` matched the ungrouped top three levels on each side in all 32 comparisons. `depthLevels: "0.1"` and `"1"` grouped asks upward and bids downward and summed sizes within each bucket. Both groups matched the corresponding sums from ungrouped data at all 32 shared snapshot times for each increment.

REST `GET /v1/perps/depth?market=US500-USD.P&depth=10` supplied the same ungrouped level format. The initial paired fixture has identical ten levels on each side, with the WebSocket snapshot 59,999,981 ns later by payload time. In the two-hour capture, 11 of 12 REST and WebSocket depth pairs with identical payload `time` had identical levels. Likewise, 166 of 167 depth and native top-of-book pairs with identical payload `time` matched at the best levels. The mismatches show that a shared timestamp cannot identify the same book state across feeds. REST and WebSocket expose no shared sequence to align them. The native `topOfBooksPerps` channel supplies one level per side for `QuoteTick`. When evaluating depth, keep grouping off for executable L2 prices, replace state atomically, and carry the subscribed depth as a coverage bound. [Initial depth fixtures](../crates/ondo-perps/test_data/depth.jsonl) · [Live edge cases](../crates/ondo-perps/test_data/live-edge-cases.jsonl) · [Depth channel](https://docs.ondoperps.xyz/api-reference/public-channels/subscribe:-perps-depth-book) · [REST depth](https://docs.ondoperps.xyz/api-reference/market-data/get-order-book-depth)

## Capability matrix

| Data type | Anonymous venue evidence | Connector scope |
| --- | --- | --- |
| Instruments | `/v1/markets`, corroborated by `/v1/perps/contracts` | Production USD-settled linear perps. Start with US500. |
| Trades | `tradesPerps`, cursor-paginated `/v1/perps/trades` with up to 1,000 returned in a page | Live `TradeTick`, bounded historical requests and reconnect reconciliation. |
| Quotes | `topOfBooksPerps`, two-sided prices and sizes observed | Live native `QuoteTick`. Historical quotes are outside scope. |
| Depth | `depthBooksPerps` and `/v1/perps/depth` | Opt-in WebSocket L2 replacement snapshots via `OrderBookDeltas`. REST depth serves as probe evidence. |
| Mark and oracle | `markPricesPerps` publishes `markPrice`, `oraclePrice`, `lastExternalPrice` and `lastUpdatedTime`. The docs describe an internally derived oracle during extended sessions. | Mark is a candidate. Verify oracle versus contracts `indexPrice` and status transitions before assigning a Nautilus index mapping. Preserve oracle precision. |
| Funding | `fundingRatesPerps` gives decimal `rate`, a forward `intervalEnds` and recent premium samples. `/v1/perps/contracts` separates last completed `fundingRate` and estimated `nextFundingRate`. | Live estimate is a candidate. Confirm the boundary and timestamp contract before publishing. No settled history is in scope. |
| Bars | `kLinePerps` emitted provisional and closed candles (`x`) with Unix seconds (`t`, `s`, `e`) and numeric OHLCV. A close can arrive after the bar's end. UDF history returned data for `US500USD.P` from `/v1/perps/symbol_info`. Anonymous `/v1/perps/candles` returned 401 `auth_missing`. | Use UDF bars as an independent trade aggregate. Bar projection is deferred. |
| Volume and open interest | Anonymous `/v1/perps/volume` and `/v1/perps/open_interest` returned snapshots. | Scope evidence only. |

The Rust client covers public market data. Spot, accounts, private streams, execution, Python bindings, options, and DeFi pools are outside its scope. [Other WebSocket fixtures](../crates/ondo-perps/test_data/other-ws.jsonl) · [Reference REST fixtures](../crates/ondo-perps/test_data/reference-rest.jsonl) · [Mark mechanics](https://docs.ondoperps.xyz/weekend-trading) · [Funding mechanics](https://docs.ondoperps.xyz/funding-rates) · [Contracts](https://docs.ondoperps.xyz/api-reference/market-data/get-contracts)

## Evidence by NautilusTrader checklist ID

| ID | Status and evidence |
| --- | --- |
| `NT-P0.1`, `NT-P0.3`, `NT-P0.4`, `NT-P0-EXIT` | Scope recorded above. First path is REST instrument to a live US500 trade to streaming catalog, promotion, readback, and replay. Independent venue bar data is available. |
| `NT-P0.2` | Public/private boundary, production/sandbox differences, documented limits, and observed venue constraints recorded. US500 metadata was stable across the cash open. Load ceilings and underlying-market closures are open. |
| `NT-P0.5`, `NT-P6.1`, `NT-P6.2` | Workspace member, opt-in configuration and factory exercised through `nt-dex-node record-ondo`. |
| `NT-P1.3`, `NT-P1.7`, `NT-TEST-FIXTURES`, `NT-P2.1`, `NT-P2.2`, `NT-P2.3`, `NT-DATA-TIMESTAMPS` | Fixture tests check 84 enabled definitions, US500/BTC/NVDA increments, shorter depth states and venue clocks leading local receipt. The live node publishes definitions from production REST. The loopback checks prove fresh metadata and request correlation. |
| `NT-P3.1`, `NT-P3.2`, `NT-P3.5`, `NT-WS-RECOVERY`, `NT-P7.5` | Captured and loopback evidence covers zero-history subscriptions, reconnect, cursor pagination, missing anchors, duplicate IDs, and quote delivery during trade recovery. Wider fault coverage and exact DataTester cases remain open. |
| `NT-P3.4`, `NT-BOOK-SNAPSHOT`, `NT-BOOK-ORACLE` | Captured snapshots replace omitted prices. Loopback covers rapid reuse of a retired cap, a missing ACK with reconnect and cap restoration, and per-market rejection of malformed, crossed, and over-budget books while quotes continue. Live full and capped catalog replay checks boundaries and crossed books and matches every delta row to the wire. REST comparisons are observational because a shared venue sequence is unavailable. The exact L0–L4 validation and DataTester book suite remain open. |
| `NT-P7.1`, `NT-P7.2`, `NT-P7.4`, `NT-P8.1` | Fixture and loopback tests, live capture-to-catalog field reconciliation, and a release-build dispatch-latency sample are recorded. A sustained high-load benchmark remains open. |
| `TC-D01`, `TC-D03`, `TC-D10`, `TC-D11`, `TC-D14`, `TC-D20`, `TC-D30`, `TC-D31`, `TC-D70`, `TC-D73` | Relevant to the implemented capabilities. Live delivery and loopback evidence exist. Exact DataTester cases remain pending. |
| `TC-D12`, `TC-D13` | Dedicated depth subscription and REST book request types are outside this slice. The live L2 path uses replacement deltas. |
| `NT-P6.3`, `NT-P6.4`, `NT-P6.5`, `NT-P7.3`, `TC-D62`, `TC-D63`, `TC-D74`, `TC-D75` | Out of scope under the no-Python, no-options, and no-DeFi predicates. |
| `TC-D21`, `TC-D40`, `TC-D41`, `TC-D50`, `TC-D51`, `TC-D52`, `TC-D53`, `TC-D60`, `TC-D61` | The initial slice excludes historical quotes, bars, mark, index, funding, status, and close events. Check each unsupported-capability predicate against the implemented surface at conformance time. |
| `NT-P7.6`, `NT-P9.5`, `NT-P9-EXIT` | `scripts/gate.sh` passed. Full-day trade backtest and live catalog proof recorded. Full-day live quote/depth evidence and hand review are pending. |

The remaining checks are pending or require a capability decision at conformance time. In particular, `TC-D20` and `TC-D73` have no documented skip condition.
