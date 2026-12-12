# Kuru (Spot V2, Monad) — docs snapshot and protocol notes

Pulled 2026-12-11 from <https://docs.kuru.io>. Each page was fetched as Markdown by appending `.md` to its sitemap URL. `llms.txt` is stale and lists only the V1 pages.

| Path | Contents |
| --- | --- |
| `pages/api/` | Exchange Gateway WS and REST, Data Source REST, and market-data guides. Relay (order submission) pages were not pulled |
| `pages/{introduction,deployments,contracts,sdk,accounts}/` | Background: networks, contracts, the TS SDK, and the account model |
| `specs/` | `api/exchange/asyncapi.yaml`, `api/exchange/openapi.yaml`, `api/data-source/openapi.yaml` |
| `reference/exchange-ws-decoder.ts` | Binary decoder source taken from the source map of `@toxicflow-labs/ts-sdk@0.3.1` (`dist/exchange-ws`). This is the only place the tuple byte layouts are spelled out |

**Scope: Kuru is spot only.** These docs include no perpetuals, funding, mark price, or index price. Instruments map to `CurrencyPair`, not `CryptoPerpetual`.

## Endpoints (mainnet; replace `mainnet` with `testnet` for testnet)

| Surface | URL |
| --- | --- |
| Data Source REST (catalog, finalized history) | `https://api.mainnet.kuru.io/api/v1/...` |
| Exchange Gateway REST (current projections) | `https://gateway.mainnet.kuru.io/api/...` |
| Exchange Gateway WS | `wss://gateway.mainnet.kuru.io/ws` |

The V1 docs describe `exchange.kuru.io` with Binance-style `mon_usdc@depth` streams and string prices. That is the old API. Do not use it.

## Instruments

- Call `GET /api/v1/markets?status=active` and follow `pagination.nextCursor`. A market is identified by its lowercase 20-byte `marketAddress`. `symbol` looks like `WETHUSDC`.
- Prices are integers in **pp** units: `price = raw / pricePrecision`. For example, `pricePrecision = "10000"` and `lastPrice = "14381100"` give 1438.11.
- Sizes are integers in **sp** units: `size = raw / sizePrecision`, which is a power of ten per market (for example `1e10` for WETH and `1e6` for XAUt0).
- `tickSize` is in native pp units, so `price_increment = tickSize / pricePrecision`. For example, 100/10000 = 0.01.
- The minimum order is notional, not size: `minQuoteNotionalX18` (1e18-scaled quote; 10e18 = 10 USDC).
- Fees are given as `takerFeePps` and `makerFeePps`. The unit is unverified; the 100000 seen live may be 1e-7 units, which would mean 1 bp.
- `status` is `active` or `paused`.

## WebSocket protocol

- Control messages are JSON text frames: `{"op":"sub","id":N,"t":"<topic>","m":"<addr>"[,"feedEpoch":E,"seq":S]}`. The parser is strict and rejects unknown keys. Other ops are `unsub` and `ping`. Responses are `ack`, `pong`, `err` (with a `c` code), `resync`, and `resub`, and every response carries `feedEpoch`.
- The Gateway sends a native WS Ping every 15 s. Answer it with Pong. An app-level `{"op":"ping","ts":...}` is optional.
- Data frames are binary: an **8-byte big-endian subscription id** followed by a `KXMD` payload. Every integer is **big-endian**.
- Header (payload bytes 0..16): `KXMD`, version=1, kind, view (1=proposed, 2=voted, 3=finalized), flags, and a u64 `feedEpoch`.
- Kinds: 1=l2Book, 2=l2Delta, 3=trades, 4=lifecycle, 5=bbo, 6=allMids, 7–9=user streams.
- Replayable market prefix (kinds 2, 3, 4): `marketAddress[20]` @16, `marketSeq` u64 @36, `previousMarketSeq` u64 @44 (0 means null), and `globalSeq` u64 @52. For kinds 2 and 3 these are followed by `blockNumber` u64 @60, `blockId[32]` @68, and `count` u32 @100. Tuples start at @104.
- **l2Delta tuple, 61 bytes:** side u8 (1=buy, 2=sell), price i64 pp, totalBaseAfter u128, activeBaseAfter u128, passiveBaseAfter u128, and activeOrderCountAfter u32. Each tuple carries the level's absolute size after the change. `totalBaseAfter == 0` deletes the level.
- **trades tuple, 43 bytes:** tradeId u64, recordIndex u16, takerSide u8, price i64 pp, baseFilled u128, and blockTimestamp u64 in **seconds**. A fill is identified by `(market, tradeId, recordIndex)`.
- **l2Book** (kind 1): flags 1 means compact levels (i128 price + u128 size, 32 bytes) and flags 2 means extended levels (68 bytes). It has a non-replayable market context (address, marketSeq, globalSeq; **no** prev), a state-head block, the duration, the max depth, the grouping, and bid and ask counts. See `decodeL2Book` in the reference decoder.
- Record from **finalized** `@f` topics: `l2Delta@f`, `trades@f`, `bbo@f[@ms]`, `l2Book@f@<ms>`, and `allMids@f`. Finalized market streams carry no lifecycle frames. `@p` and `@v` are lower latency but reorgable, and they need `branchDropped` handling.

## Sync rules

- **Book:** `sub l2Delta@f` without `seq` first sends a compact `l2Book` bootstrap (kind 1) on the same subscription id. It then replays retained deltas and goes live. Install the snapshot, then apply the deltas.
- **Continuity:** the stream is sparse. Each frame's `previousMarketSeq` must equal the last accepted `marketSeq`. Never use `seq - 1`. When replaying after cursor R, the first frame must satisfy `marketSeq > R` and have prev ≤ R or null.
- **Epoch:** a cursor is the pair `(feedEpoch, marketSeq)`. If a frame has a different epoch, drop the state and bootstrap again. On reconnect, a `feed_epoch_mismatch` error means you must discard the cursor and resubscribe without `seq`.
- **`resync`** (market) has no `id`. It names the topic `t` and market `m`. Discard that market's state and resubscribe; for L2, resubscribe without `seq`.
- **`resub`** names a subscription `id` whose publisher side is gone (`upstream_closed` or `publication_gap`). Recreate only that subscription, using a new id and the last applied cursor.
- **Trades:** `trades@f` with `seq` replays retained fills after the cursor. To bridge REST and WS: `GET /api/v1/markets/{addr}/trades` returns `feedEpoch` and `marketSeq`. Install that page, then `sub trades@f` with that cursor. Without `seq`, a new subscription starts live and supplies no retained history. Deduplicate resumed and REST fills by fill identity.

## Reconciliation sources (Data Source REST)

- `GET /api/v1/markets/{addr}/trades`: fills newest first, `limit` ≤ 1000, opaque `cursor`, `from`/`to` in Unix seconds (inclusive), `isBuy` is the taker side.
- `GET .../candles`: intervals `1s,1m,5m,1h,6h,1d`. Volume `v` is **quote volume ×1e18**, not base volume. Empty buckets are **synthetic carry-forward candles** with zero volume, so filter them out before you compare counts. The response does not include trade counts.
- Candle volume is the sum of **settled** per-fill quote amounts, not reported price × size. Over 10 minutes on 10 markets (2026-12-11), 29 of 83 traded minutes differed from Σ price × size, by at most 0.000099996 USDC per trade, in both directions. Candle high and low equal the trade prices exactly. `reconcile-kuru` therefore requires exact trade parity with REST trades, exact candle high/low, and candle volume within 0.0001 quote units per trade.
- Nautilus `request_bars` supports only `1-MINUTE-LAST-EXTERNAL`. It skips synthetic minutes, stamps each bar at its close time (open + 60 s), and selects and limits by close time. Bar volume is **base quantity**, summed from finalized REST trades at the instrument's size precision. Candle high/low must agree exactly with those fills; synthetic candles with fills and traded candles without fills fail the request. Requests are bounded to **1,440 minutes**; split longer ranges into separate requests. Historical bars use close time for both `ts_event` and `ts_init`, and historical trade ticks use block time for both, so Nautilus's `ts_init` bounds retain past data. Live bar subscriptions are refused.
- Markets also report `volume24h` (quote ×1e18) and `tradeCount24h`.

## Verified live (2026-12-11, WETHUSDC `0x8121…ee7a`, 10 s)

- An `ack` came first, then one kind=1 flags=1 bootstrap (925 bytes), then deltas. The live epoch was `15`.
- Delta frame length was `104 + 61·count`. Sequences were sparse (`prev=2598858 → seq=2598862`).
- No trades arrived in the 10 s window, so the trade layout is still unverified live.

## Learned from captures and probes (2026-12-11)

- **Replay subscription limit: 16 per connection.** Every `l2Delta` subscription counts (it replays retained deltas after its snapshot), and so does every `trades` subscription with a cursor. The 17th is refused with `{"op":"err","c":"bad_options","msg":"too many replay subscriptions"}`. Subscriptions keep their slot after the replay ends. `trades` without a cursor, `bbo` and `l2Book` do not count. The adapter therefore puts at most 8 markets on one socket.
- REST requests without a User-Agent get 403 (`Python-urllib` is refused). Gateway `/api/depth` accepts `levels` up to 200. The live books are shallow, about 14 levels a side.
- Every delta frame carries one level. Applying 40,114 frames one at a time never crossed a book, so each frame is published as its own batch with `F_LAST`.
- Every captured price sits on the market tick.
- `trades@f` without a cursor sent no history in a 20 s probe of three active markets; it starts live, as the trades page says. Recovery after an outage therefore needs a resume point; see the trade recovery notes below.
- Tentative views (measured 120 s, 10 markets, 1,124 paired blocks): `@p` leads `@f` by a median 598 ms and `@v` by 308 ms; no `branchDropped` was seen. A tentative `l2Delta@p`/`@v` subscription still opens with a **finalized** compact `l2Book` snapshot; the tentative deltas that follow bridge it normally (`seq` above it, `prev` at or below it). Only finalized market streams omit lifecycle frames (kind 4); tentative streams interleave them in the same `previousMarketSeq` chain.
- `l2Book@<view>@<ms>` accepts only 300, 500 and 1000 ms (50 ms is rejected). Extended snapshots (`e=true`) carry active size, passive (AMM band) size and order count per level, which compact bootstraps omit.
- Trades reach the socket 0–1 s after their block time. In a live run of the adapter, the published books matched the gateway REST book at the same `market_seq` in 158 of 158 checks, and the live trades equalled the REST history for the same seconds.
- **4-hour capture** (16:39–20:39 UTC, 10 markets, 17 connections, 101 cursor resumes): replaying it through the production parser and chain rules found no unexplained gap, no duplicate and no crossed book. Book checks: 2,227 of 2,227 linked REST checkpoints matched exactly. Trades: all 3,670 captured fills equalled REST history over the capture's complete seconds. There was one market `resync` on `trades@f`. One socket **stalled**: its finalized frames fell about 110 sequence numbers (about 3 s) behind REST, then it died on a keepalive ping timeout (`1011`) 10 s later. Two REST checkpoints from that window can't be verified: the book was replaced by a fresh snapshot on the next socket, so no linked delta shows what happened between them. A pong deadline is what catches such a stall; the adapter's default is 5 s.

## Open questions to settle from captures

- The units of `takerFeePps` and `makerFeePps`.
- Whether a fill can split across frames, and how `recordIndex` and `tradeId` relate to `blockTimestamp` ordering. The timestamp is a block time in seconds, so `ts_event` has 1 s resolution.
- The connection limit per IP is not documented. The `bad_options` "connection limit" error and `unsupported` for control-rate limits have not been seen yet.
- The REST rate limits for `api.mainnet.kuru.io`. The 1200 req/min token bucket in the docs is from the V1 exchange API.

## Review-fix probes (2026-12-11)

- **Any market sequence works as a trade cursor** (2026-12-12, WETH): `trades@f` with `seq` = REST `marketSeq` − 3,000 (not a trade sequence, about 7.5 min back) replayed 4 fills, all after the cursor and all equal to REST. Cursors ~30,000 back and older got `resync`: the gateway retained only back to `seq` 2727447, about 16,000 sequences or roughly 40 min on WETH. Retention is a sequence window, so it lasts longer in time on quieter markets.
- **Block order across topics:** within one connection, the gateway sends a block's `l2Delta` frames before its `trades` frames. In the 4-hour capture, 1,682 of 3,666 trade frames arrived after a book frame with a higher `seq` (by up to 73), but never after a book frame of a later block. Only 5 trade frames fell inside replay bursts, so the order is not assumed during replay.
- **Trade recovery in the adapter:** trades resume on the socket from the last trade sequence, or from a floor taken from the market's book. Once a book delta of block B arrives, the last book sequence of block B−1 is a safe trade cursor. The floor counts only blocks that start at least 5 s after both subscriptions were acknowledged on that socket, and only when the book and trade views match. REST is used only when no resume point exists: after a `resync` (beyond retention), an epoch change, or for a market with trades but no book stream. A separate task pages finalized REST fills from the coverage start minus two seconds while only that market's trades wait; the socket reader and the other markets keep streaming. Unseen fills are published in event-time order, then the stream resumes at the REST `(feedEpoch, marketSeq)` watermark. Unproven coverage (tentative views, REST failure) logs the market and interval.
- Subscription IDs bind immutable decoding specs. Refresh fetch/install operations share one async lock, and replacing specs plus publishing definitions is fenced against old socket publications. Minimum-notional-only changes publish definitions without restarting streams. Market address replacements clear market-specific cursors, duplicate caches and snapshot checks while retaining the monotonic output sequencer.
- ID-specific refusals quarantine only that subscription, request a catalog refresh and retry with exponential delay from two to 32 seconds. Unknown or retired IDs are ignored; connection-wide errors reconnect the socket. Closed output receivers cancel the shared session.
- Capture replay checks only markets named by sent subscriptions. Both capture and catalog reconciliation compare unique trade identities and full `(price, size, aggressor side, ts_event)` tuples before candle aggregation. Catalog replay seeds the first definition per instrument ID and replays subsequent definitions by timestamp.
