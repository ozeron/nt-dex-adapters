# Variational Omni market-data connector

**Qualification pending.** This branch implements the first data-only slice. The repository's [milestone order](../README.md#milestones) calls for qualification and hand review of Aster before Variational integration. Aster's [data reference](data.md#known-limits) still lists full-day catalog replay and venue reconciliation as pending. The integration base has no recorded Aster qualification or hand-review receipt.

## Public API and scope

Production Omni documents anonymous JSON REST `GET /metadata/v2/stats`. The legacy v1 endpoint can serve incomplete or stale fields and loses the perpetual/swap distinction. The v2 limits are 10 requests per 10 seconds per IP and 1,000 per minute globally, shared with v1. HTTP 429 returns a JSON `retry_after_seconds` delay. Variational plans to retire the anonymous stats API. Its replacement is in signed testnet early access and documents `/v1/instruments` and `/v1/tickers`. Mainnet is listed as coming soon. [Legacy API specification](https://docs.variational.io/technical-documentation/api.md) · [Signed API overview](https://docs.variational.io/api-documentation/overview.md)

| Public data | Meaning and connector behavior |
| --- | --- |
| WebSocket marks | The default recorder uses the guest app's `/prices` WebSocket. `pricing.price` maps to `MarkPriceUpdate` for `BTC-PERP.VARIATIONAL`, `NVDA-PERP.VARIATIONAL`, and `1000PEPE-PERP.VARIATIONAL`. These are display-precision venue marks. |
| REST marks | `--rest` uses official stats `mark_price` for `BTC-PERP.VARIATIONAL`. This source provides the more precise mark. The recorder keeps REST and WebSocket in separate catalogs. |
| Timestamps and precision | WebSocket `ts_event` is `pricing.timestamp` (RFC 3339, nanoseconds). `ts_init` is local receipt time. The socket repeats pricing timestamps. The client emits only strictly newer times per market, including after resubscription on a reconnect. REST uses body receipt time for both fields. Each projection stores exact decimals at fixed 16-place Nautilus precision and rejects finer values. |
| Instrument definition | Stats confirms the ticker, perpetual class and USDC denomination. Both feeds lack authoritative price/size increments. With verified specs, crypto perps could map to `CryptoPerpetual` and an equity perp like NVDA to `PerpetualContract` with `AssetClass::Equity`. The connector delivers marks by ID. |
| L2, quotes and trades | Omni uses an RFQ counterparty model without an order book. The public REST API exposes bid and ask indications at the minimum size and 1k, 100k, and 1m USDC notionals. They may be cached for up to 600 seconds and have their own `quotes.updated_at`. Keep them as raw or custom RFQ data with the tier and timestamp. There are no public depth, executable top-of-book, or trade-print feeds confirmed for projecting `OrderBookDeltas`, `QuoteTick`, or `TradeTick`. |
| Underlying price | The guest frame also carries `pricing.underlying_price`. It is a candidate for `IndexPriceUpdate` once the identity and timestamp semantics are verified across crypto and TradFi listings. The connector projects the mark only. |
| Status | The guest `/market_status` socket exposes underlying-keyed lifecycle pairs. A contract-qualified mapping is needed before emitting `InstrumentStatus`. |
| Funding | REST perpetual `funding.last` reports the current rate and `next` the next interval estimate. An estimate projection could use `interval_rate`, the interval and the next payment time in `FundingRateUpdate`. Historical settlement rows require an authoritative payment source. The guest socket's `interest_rate` and the wire key's `3600` have no verified funding mapping. Swaps have separate long/short terms and lifecycle. |
| Open interest and volume | Platform open interest is double-sided. Per-listing long and short interest are trader-side USDC figures. Reported volume is a rolling 24-hour USDC aggregate. Raw or custom statistics can preserve those measures. |

[Omni price definitions](https://docs.variational.io/omni/trading/quoted-index-and-mark-prices.md) · [Funding rates](https://docs.variational.io/omni/trading/funding-rates.md) · [Portfolio exports](https://docs.variational.io/technical-documentation/trade-and-transfer-history.md) · [RFQ market structure](https://docs.variational.io/omni/about-omni.md)

The guest price channel was live-probed with all three perpetuals on one connection. BTC and PEPE use `P-BTC-USDC-3600` and `P-1000PEPE-USDC-3600`. NVDA uses `P-RWA/EQY-NVDA-USDC`. The `3600` part selects a wire instrument. REST reported 28,800-second funding intervals in a previous observation. The public API specification covers REST. The guest socket is used by the web app and carries no published API stability contract. [Wire evidence](../crates/variational/test_data/README.md) · [Public API specification](https://docs.variational.io/technical-documentation/api.md)

## Run the slice

```sh
cargo test --locked -p nt-dex-variational
cargo run --locked -p nt-dex-node -- record-variational captures/variational/ws --minutes 5 BTC-PERP NVDA-PERP 1000PEPE-PERP
cargo run --locked -p nt-dex-node -- replay-variational captures/variational/ws
cargo run --locked -p nt-dex-node -- record-variational captures/variational/rest --minutes 5 --rest BTC-PERP
scripts/gate.sh
```

The default symbol is `BTC-PERP`. The WebSocket multiplexes supported subscriptions. It reads Omni's application heartbeats, answers protocol pings, and reopens with bounded backoff after an interruption. On reconnect it sends current demand and keeps the last pricing time for each market. The client closes the socket when the last market is removed. The source has no book, sequence IDs, or replay cursor. Pricing during a disconnect is unobserved.

The REST mode uses a serial poll with 30-second spacing and a 15-second timeout by default. On 429 it uses the greatest of the configured interval, JSON hint and applicable `Retry-After` header. It waits at least ten seconds if both hints are missing.

Use separate catalog paths for sources. The recorder writes `omni-mark-source.txt` and checks it before appending. Existing REST catalogs are still readable. `--debug-frames` logs raw public messages with local receipt nanoseconds and is off by default. On clean shutdown Feather is sealed and promoted to Parquet, and the recorder checks delivered and stored counts for each requested instrument. Replay accepts an optional UTC date and checks every delivered mark against the stored row in Nautilus's data-only backtest engine.

## Capture and qualification evidence

- [x] Workspace crate, current public API, supported mark mapping, raw 429 and recovery examples, cached RFQ fields, and guest socket observations. [Fixture provenance](../crates/variational/test_data/README.md)
- [x] Live multiplexed WebSocket catalog and replay on 2026-11-26. A three-minute run received 177 raw mark frames per market. Catalog readback matched all 374 emitted rows to the raw mark value, instrument identity, pricing timestamp and receipt timestamp, including 143 BTC, 127 NVDA and 104 1000PEPE rows. The per-market timestamp filter suppressed 157 repeated or older frames. Feather promotion left no staged data files. Local evidence is under `captures/variational/ws-rebuild/`.
- [x] Initial REST streaming catalog and UTC-window replay. `nt-dex-node record-variational captures/variational/live-catalog --minutes 4 --debug-frames` ran on 2026-11-23 from 13:07 to 13:11 UTC. After bootstrap, five of seven polls returned 429. The two successful subscribed polls reached the actor and Parquet. An independent PyArrow read matched both `BTC-PERP.VARIATIONAL` rows to the raw HTTP bodies by receipt nanosecond and exact mark value. The equal mark of `61180.4282567543` was preserved at `1795439393673577000` and `1795439424221989000`. Feather staging had no leftover data files. `replay-variational captures/variational/live-catalog 2026-11-23` delivered both rows in a Nautilus data-only backtest. Local evidence is under `captures/variational/` in `live-run.log`, `live-replay.log` and `live-reconciliation.json`.
- [x] `scripts/gate.sh` passed Rust comment placement, formatting, workspace Clippy with warnings denied, 105 tests, and cargo-deny after the WebSocket rebuild. The node tests exercise REST and WebSocket catalog promotion and backtest replay against loopback peers.
- [x] Simplified client smoke test on 2026-11-26. The full gate passed again. A one-minute live run recorded 112 marks (43 BTC, 34 NVDA, 35 1000PEPE). Independent catalog readback matched every price, instrument ID, and timestamp to the raw frames. The data-only backtest replayed all 112 marks. Evidence is under `captures/variational/simplify-live.mQTtTn/`.
- [x] Aster short regression. With `ASTER_CAPTURE` set to the existing 30-minute capture, `cargo test --locked -p nt-dex-aster --test replay -- --nocapture` processed 105,691 raw records and reconciled 84 symbol-minutes with venue klines. The raw test is one qualification input. Full-day Aster catalog replay and hand review remain pending.
- [ ] Multi-hour capture. The initial anonymous REST probe spanned 12:57:37–13:07:22 UTC on 2026-11-23, with 7 HTTP 200 and 13 HTTP 429 across 20 attempts. The worktree's `captures/variational/http-probe/capture.jsonl` records each attempt. The rate limits occurred even at 30-second spacing.
- [ ] Instrument definition, increment metadata, and a fill-capable replay await an authoritative public instrument source.
- [ ] Full-day catalog replay and venue reconciliation await a complete UTC-day capture. Stats supplies current observations without historical marks, trade counts or sequence IDs. Crossed-book and trade reconciliation require streams Omni does not provide in the documented public API.

### Follow-up production smoke test, 2026-11-23

A fresh production stats response confirmed one exact `BTC-PERP` listing with `contract_type: perpetual`. Its fields were ticker, name, mark, volume, open interest, funding, spread, and indicative RFQs. Instrument tick and lot sizes were absent.

The Omni web app calls `/metadata/supported_assets`, `/metadata/config` and `/metadata/v2/risk_limits` through its `/api` routes. Anonymous probes got HTTP 403 Cloudflare challenges on the web app and 404 on the production public API host. An anonymous `/api/quotes/simple` request for an indicative 0.01 BTC quote got the same challenge. The web client refers to a side-specific RFQ `min_qty_tick`, so the presence of that field in the app does not establish a usable instrument definition from the public API. [Official API access](https://help.variational.io/en/articles/14766804-variational-api-access) The probe file is `captures/variational/followup/probes/http-summary.json`.

The guest market-status socket reported `["BTC","open"]`. The price socket returned 20 price frames across two connections for wire key `P-BTC-USDC-3600`. A separate socket rejected `28800` with `invalid instrument in request`, while the successful REST listing reported a 28,800-second funding interval. The WebSocket interval parameter belongs to the subscription key. Its price and status payloads contain no tick or lot size. The socket probe file is `captures/variational/followup/probes/guest-summary.json`.

A seven-minute `record-variational` run connected on the first attempt at 13:15 UTC. After bootstrap, 4 of 13 polls succeeded and 9 returned 429. All four observations promoted to Parquet and independently matched the raw JSON bodies by listing identity, receipt nanosecond, and decimal price. The repeated price was preserved at four distinct receipt times. Replay for the UTC date delivered all four from 13:18:57.086037 to 13:21:30.569498 UTC. The catalog contains zero instrument definition rows, and staging was empty after promotion. The four connector tests and the node catalog replay test passed again. The local run, reconciliation, summary, and replay are saved under `captures/variational/followup/`.

### BTC-PERP precision sample, 2026-11-23

An exact decimal check used 17 successful public stats snapshots, including two fresh successes and four fresh 429s between 13:28 and 13:31 UTC. Deduplicating the RFQ snapshots by `quotes.updated_at` left 104 BTC bid and ask indications across 13 quote timestamps and four size tiers. All fit a `0.01 USDC` grid, and the greatest common divisor of their observed price differences was `0.01`. The 54 fresh guest price frames had the same grid. Public REST marks included ten fractional places. The cents grid describes published indications and guest prices within the sampled range. A finer execution increment is compatible with these observations. Raw tier data contained only `bid` and `ask`, leaving base quantities unobserved. The receipt and analysis are under `captures/variational/precision-probe/`. [Public API fields](https://docs.variational.io/technical-documentation/api.md#quote-fields)

The unofficial TypeScript client reads `qty_limits.bid.min_qty_tick` and `qty_limits.ask.min_qty_tick` from each RFQ and caches them by instrument and side. Its August 13 fixture for an RFQ of `0.001 BTC` shows a `0.000001 BTC` increment and a `0.000002 BTC` minimum on both sides. The original repository and a fork ship the same fixture. It supplies one historical RFQ observation, with current and market-wide applicability unverified. The client's config schema identifies its precision requirements as display rules. [Client source](https://github.com/deepugami/variational/blob/635b8943998aff9c5527049863bb2e17404cb3ed/src/client.ts#L667-L673) · [BTC fixture](https://github.com/deepugami/variational/blob/635b8943998aff9c5527049863bb2e17404cb3ed/test/fixtures/quote-simple-btc.json#L8-L24) · [Config schema](https://github.com/deepugami/variational/blob/635b8943998aff9c5527049863bb2e17404cb3ed/src/schemas.ts#L503-L510)

### Full-listing mark precision audit, 2026-11-23

Across the same 17 snapshots, 3,177 of 9,792 perpetual marks (32.4%) exceeded Nautilus's 16-decimal limit after trailing zeros were removed. This affected 204 of 576 perpetuals. For 114 perpetuals, every sampled mark exceeded the limit. `1000PEPE-PERP` exceeded it in all 17 snapshots and reached 18 decimal places. `SPELL-PERP` reached 19, with `0.0000604861870726384`. All sampled BTC marks fit. The machine-readable audit is `captures/variational/precision-probe/universe-results.json`.

A hypothetical half-even conversion to 16 decimal places changed these marks by at most `5e-17 USDC` and about `1e-8 bps` in this sample. The current recorder checks emitted rows against stored rows after parsing, so poll rejections can be absent from that count. Full-listing coverage would need an explicit precision policy and per-symbol reconciliation between observed, emitted, and rejected marks.

## NautilusTrader checklist results

IDs and skip conditions come from the [shared checklist](connector-checklist.jsonl). Results apply to the WebSocket mark slice unless noted.

| IDs | Evidence and status |
| --- | --- |
| NT-P0.1–NT-P0.5, NT-P0-EXIT, NT-P6.1, NT-P6.2, NT-P6-EXIT, NT-P9.1–NT-P9.4 | Scope, limits, workspace registration, configuration, factory, and run and replay instructions. |
| NT-P1.1–NT-P1.4, NT-P1.9, NT-P1-EXIT, NT-P3.3, NT-P3.5, NT-P3-EXIT, NT-P7.1, NT-P7.2, NT-P7.5, NT-TEST-FIXTURES, NT-TEST-BOUNDARIES | `cargo test --locked -p nt-dex-variational` verifies the exact REST path, bootstrap, 429 hints, timeout recovery, duplicate subscriptions, obsolete in-flight suppression, repeated values, and unsubscribe. |
| NT-P2.3, NT-DATA-TIMESTAMPS, NT-DATA-DISPATCH | Captured keys map to canonical instrument IDs. Fixture and catalog tests compare identifier, exact decimal price, venue pricing time, and local receipt time. |
| NT-LIFECYCLE-START, NT-LIFECYCLE-CONNECT, NT-LIFECYCLE-DISCONNECT, NT-LIFECYCLE-STOP, NT-LIFECYCLE-RESET, NT-LIFECYCLE-DISPOSE, NT-DATA-BOOTSTRAP, NT-TASK-SHUTDOWN | Loopback tests cover readiness, retry after failed REST bootstrap, disconnect, stop and repeated teardown. The WebSocket task closes its active connection on the final unsubscribe and waits for demand. |
| NT-P2.1, NT-P2.2, NT-P2.4, NT-P2-EXIT, NT-DATA-INSTRUMENT-FRESHNESS, NT-DATA-RESPONSE, TC-D01, TC-D03 | Blocked by unavailable instrument metadata. Stats confirms the BTC ticker and perpetual class. |
| TC-D50, TC-D70 | Mark delivery and mark unsubscribe are exercised. Exact DataTester cases remain pending. TC-D50 requires a loaded derivative definition and TC-D70 lists active quote, trade, or book subscriptions. |
| NT-P7.4, NT-P7-EXIT, NT-P8.1–NT-P8.4, NT-P8-EXIT, NT-P9.5, NT-P9-EXIT, NT-LIVE-BACKPRESSURE | Pending wider acceptance, performance or fuzz evidence, consumer and handler fault tests, and final qualification. |
| TC-D20, TC-D30, TC-D73 | The checklist supplies no skip condition. Public stats supplies indicative RFQs and aggregate volume, which block quote and trade tests. The shared internally aggregated bar prerequisite for retirement cleanup is unavailable for marks alone. |
| NT-P1.5–NT-P1.8, NT-P3.1, NT-WS-RECOVERY | Captured startup and reconnect fixtures prove typed parsing. The loopback WebSocket peer verifies subscription, Ping/Pong, reconnect with active subscriptions, duplicate suppression and unsubscribe. Wider live recovery coverage remains pending. |
| NT-P3.2, NT-P3.4, NT-BOOK-FORMAT, NT-BOOK-OWNERSHIP, NT-BOOK-SNAPSHOT, NT-BOOK-ORACLE, NT-BOOK-L0–NT-BOOK-L4, all NT-BOOK-FAULT IDs, TC-D10–TC-D14, TC-D21, TC-D31 | Skip conditions hold for absent book or history capabilities. Omni's public API exposes RFQ indications with no order book. Account CSVs provide private history. |
| NT-P5.3, NT-P5.5, NT-P5-EXIT, NT-P6.3–NT-P6.5, NT-P7.3, NT-DATA-POLLED-STATUS | Skip conditions hold for additional projections, Python, and polled status. This Rust slice projects marks. |
| NT-P5.4 | The default WebSocket and optional REST modes own independent sessions. The recorder checks source metadata before appending so both mark semantics remain readable. |
| TC-D02, TC-D40, TC-D41, TC-D51–TC-D53, TC-D60–TC-D63, TC-D71, TC-D72, TC-D74, TC-D75 | Their unsupported-capability skip conditions hold. The client exposes marks. The guest status and underlying-price fields are available for further verification. Funding terms stay in raw captures. The client exposes no custom request or subscription parameters. |
| NT-P7.6 | Specification gaps and unsupported mappings are recorded above with API and capture evidence. |
