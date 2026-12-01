# nt-dex-adapters

Out-of-tree Rust market-data clients for NautilusTrader perpetual futures. Aster is the first venue. Later venues are added one at a time, each as its own crate once the previous venue is qualified. Strategies live in a separate private repository that can depend on these crates.

| Path | Purpose |
| --- | --- |
| `crates/aster` | Aster adapter: instruments, parsers, book sync, live data client. The reference for later venue crates |
| `crates/variational` | Local candidate for Omni perpetual WebSocket marks. [Scope and qualification](docs/variational-checklist.md) |
| `crates/ondo-perps` | Ondo public WebSocket trades, top-of-book quotes, and optional L2 snapshots. [Usage and evidence](docs/ondo-perps-checklist.md) |
| `crates/qfex` | QFEX public BBO, displayed books, trades, mark/index prices, funding and candles |
| `crates/txflow` | TxFlow public perpetual BBO, sequenced 200-level books and top-ten depth, trades with outage recovery, mark/oracle prices, funding, instrument status and bars |
| `bins/node` | `nt-dex-node`: live recording, Parquet catalog import and inspection, and venue-specific replay |
| `tools/capture` | `nt-dex-capture`: records raw public feed sessions to JSONL for fixtures and replay tests |
| `scripts/gate.sh` | Check Rust comment placement, format, lint, test, and audit the workspace |
| `AGENTS.md` | Per-venue build and qualification checklist |
| `docs/connector-checklist.jsonl` | Reusable NautilusTrader market-data implementation and conformance checks |
| `docs/data.md` | What the recorded catalog contains and how to read it: book sync, prices, funding, timestamps |

## Dev loop

```sh
cargo check          # venue crate only (default-members)
cargo test           # venue crate only
bacon                # re-check on every save (`bacon clippy`, `bacon test`)

cargo run -p nt-dex-capture -- --minutes 30                 # record a raw session to captures/aster/
cargo test -p nt-dex-aster --test replay -- --nocapture     # replay it through the adapter, check against the venue
cargo run -p nt-dex-aster --example data_tester BTCUSDT     # live smoke test inside a LiveNode
cargo run -p nt-dex-node -- import-capture <capture> <dir>  # capture -> Parquet catalog
cargo run --release -p nt-dex-node -- record <dir> --minutes 5 BTCUSDT ETHUSDT  # live feed -> Parquet catalog
cargo run --release -p nt-dex-node -- record <dir> --all     # every trading instrument
cargo run --release -p nt-dex-node -- record-ondo <dir> --seconds 60 --depth=full US500-USD.P
cargo run --release -p nt-dex-node -- replay-ondo <dir>
cargo test -p nt-dex-aster --test live_client               # data client against a mock venue on real sockets
cargo run -p nt-dex-aster --example book_stress -- preflight 15   # compare L2 with a separate live top-20 stream
cargo run -p nt-dex-aster --example book_stress -- recovery 10 1  # one round of live recovery checks, about 46 seconds
cargo run -p nt-dex-node -- summary <dir>                   # read the catalog back
scripts/gate.sh      # comment placement, fmt, clippy, tests, and cargo-deny
```

Install the two helper tools with `brew install bacon cargo-deny`. Lints are set to `warn` in `Cargo.toml` so they never block the edit loop; the gate runs clippy with `-D warnings`. Use `cargo build --profile debugging` when a debugger needs full debug info; the default dev profile keeps only line tables.

The venue crates stay free of persistence dependencies so the inner loop is fast; only `bins/node` enables `nautilus-live`'s `streaming` feature. The first `--workspace` build compiles about 600 crates, optimised, and takes about five minutes; after that the 30-minute capture replays in about two seconds.

The replay test uses `$ASTER_CAPTURE` or the newest file in `captures/aster/` and passes without checking anything when there is none. It rebuilds each book with NautilusTrader's `OrderBook`, compares it with the venue's own depth snapshots taken during the session, and reconciles per-minute trade volume and counts against the venue's klines.

`book_stress recovery` takes seconds per phase and an optional round count. Each round checks resubscribe, reconnect, and a sequence gap, with six seconds of settling and silence checks. `recovery 15 11` takes about ten minutes and verifies repeated recovery.

## Rust and NautilusTrader

The workspace pins the published NautilusTrader **2.0 RC9** Rust crates to `0.68.0` and selects Rust `1.99.1`. Add NautilusTrader dependencies through `[workspace.dependencies]`. The venue crates use the high-precision model, matching the default of the three built-in adapters. [RC9 release](https://github.com/nautechsystems/nautilus_trader/releases/tag/v2.0.0rc9)

## Connector checklist

The JSONL covers market-data implementation phases, runtime contracts, book recovery and validation, and every RC9 data test case. Each record links to the pinned upstream section. Phase steps use review criteria derived from the guide. [Connector checklist](docs/connector-checklist.jsonl)

Each line has a stable `id`, a `kind` (`implementation`, `conformance`, or `data_test_case`), a `group`, an `action`, and `pass_criteria`. Data test cases also include the prerequisite and expected event sequence. Use `skip_when` against the connector's intended capabilities, and record results and evidence by `id`. A `null` value means the check has no documented skip condition.

### Data test cases with no skip condition

```sh
jq -c 'select(.kind == "data_test_case" and .skip_when == null)' docs/connector-checklist.jsonl
```

Book validation levels are cumulative. See the repository's capture and replay requirements in [AGENTS.md](AGENTS.md).

## Milestones

1. **Aster capture and parser.** Done: capture tool, fixtures in `crates/aster/test_data/`, parsers, and book sync, validated by replay against a 30-minute session. The wire format follows Binance futures, with two differences that matter: update ids are venue-global, so only `pu == previous u` detects a gap, and precision comes from `pricePrecision`/`quantityPrecision` because `tickSize` is zero-padded or coarser on some symbols. [Aster futures API](https://docs.asterdex.com/for-developers/aster-api/api-documentation) · [Binance futures adapter](https://github.com/nautechsystems/nautilus_trader/tree/v2.0.0rc9/crates/adapters/binance/src/futures)
2. **Aster live client.** Built: data client, factory, and the `data_tester` example. Streams are spread over a pool of connections the way the Binance futures client does it (first fit, 200 streams each, up to 20 connections), with two differences the venue forces: a control message is kept under 3,000 bytes because the venue closes the connection above about 4 KB, and a stream the venue refuses is tried again. Book snapshots are paced to the venue's request weight, so subscribing to every book takes about seven minutes to sync. The client reloads instruments and funding intervals every hour and publishes what changed. Subscribing to mark, index, or funding publishes all three. Mark and index prices are stored at eight decimals, not instrument precision: rounding to the tick loses up to 64 bps on low-priced symbols and hides the basis on about one symbol in seven. Funding updates on the stream are the venue's running estimate with the interval and next funding time; `request_funding_rates` returns settled payments. `tests/live_client.rs` runs the client against a mock venue over real HTTP and WebSocket connections. Trades are published from the venue's individual `<symbol>@trade` stream, with the venue trade id as `TradeId`; ids are consecutive per symbol, so repeats are dropped and jumps are logged as missed trades. `request_trades` returns up to the venue's latest 1000 trades. What each recorded data type means, including book depth, is in `docs/data.md`. Still open: `request_bars`, `request_book_snapshot`, and subscribing to instruments listed after start. [Lighter adapter](https://github.com/nautechsystems/nautilus_trader/tree/v2.0.0rc9/crates/adapters/lighter)
3. **Catalog node.** Importing a capture works, and `record` streams the live Aster feed through Feather staging (`<dir>.staging`) into the Parquet catalog: instruments, book deltas, trades, quotes, mark and index prices, and funding rates with interval and next funding time. `summary` reads all of them back and counts crossed books. Next, wire `bins/node` to the built-in Lighter, Hyperliquid, and Binance perpetuals data clients alongside Aster. Subscribe explicitly to the chosen instruments and event types. Use NautilusTrader streaming with a local Feather staging path and a Parquet catalog. Check that the catalog returns each subscribed venue's data after promotion, then use those events to exercise replay. [RC9 streaming guide](https://github.com/nautechsystems/nautilus_trader/blob/v2.0.0rc9/docs/how_to/stream_parquet_catalog.md)
4. **Next venues.** Follow the `AGENTS.md` checklist for Variational, Ondoperps, QFEX, RiseX, and TxFlow, in that order. The [Variational candidate](docs/variational-checklist.md) has opt-in WebSocket recording and replay for BTC, NVDA, and 1000PEPE marks. The [Ondo connector](docs/ondo-perps-checklist.md) records trades, quotes, and replacement L2 snapshots.


## QFEX market data

Record public data for the selected symbols into a fresh Nautilus streaming catalog. The default symbol is `US500-USD`. The recorder subscribes to six WebSocket channels and one-minute closed candles for each symbol. Use `--debug-frames` to log raw public WebSocket frames.

```sh
cargo run -p nt-dex-node -- record-qfex /tmp/qfex-sample --seconds 120 US500-USD AAPL-USD
cargo run -p nt-dex-node -- summary /tmp/qfex-sample
cargo run -p nt-dex-node -- replay-qfex /tmp/qfex-sample
cargo run -p nt-dex-node -- qfex-book US500-USD 5
```

| QFEX source | Nautilus data | Behavior |
| --- | --- | --- |
| REST `/refdata` | `CryptoPerpetual` | Active contracts retain native symbols, price and quantity increments, order size limits, quote currency and USDC settlement currency. |
| WS `bbo` | `QuoteTick` | Each two-sided pulse contains the current displayed best bid and ask, including sizes. Identical consecutive quotes are preserved. An empty side produces no quote. |
| WS `level2` | `OrderBookDeltas` | A snapshot replaces up to 20 displayed price levels **per side** about every 500 ms. A clear followed by the bids and asks reconstructs the book. A client can request 1–20 levels; the recorder uses 20. |
| WS `trade` | `TradeTick` | Public `NEW` and `LIQUIDATION` executions preserve ID, aggressor, price, size and timestamp. The native tick omits the execution-type label. |
| WS `mark_price` and `underlier` | `MarkPriceUpdate` and `IndexPriceUpdate` | The index value is QFEX’s underlier reference price. Both retain sub-tick values; the native index event omits the venue’s source label. |
| WS `funding` | `FundingRateUpdate` | The decimal rate is the current implied rate for the hourly window. Startup can repeat an old estimate. The event retains the original venue time and the local receipt time. The wire countdown is approximate, so the exact next settlement timestamp is unset. |
| REST `/candles/{symbol}` | `Bar` | Live subscriptions and history use closed external LAST bars. The venue’s WebSocket candle revises the open interval and reports USD turnover. REST provides base quantity, which can be zero even with positive USD turnover. |
| REST `/funding/{symbol}` | `FundingRatesResponse` | Historical, forward-filled hourly rates use the venue’s window-start timestamps. Account funding payments require a separate authenticated API. |
| REST `/md/orderbook/{symbol}` | `BookResponse` | A one-off displayed L2 snapshot uses the venue timestamp. It skips zero-size levels before applying the requested depth. Omit depth to return all displayed positive levels in the response. |

A failed REST request emits a Nautilus request failure with the original request ID. A 404 book response means the snapshot is unavailable. If a fresh instrument request detects a listing, tick, or lot change, the client disconnects. Reconnect the data client and restore subscriptions to use the new definitions.

**Planned WebSocket handover.** For the Rust recorder, add `--rotate-seconds 3600` to `record-qfex` to opt into hourly rotation. The active socket continues publishing while its replacement connects. Promotion requires matching Pong, subscription acknowledgements, and a validated snapshot for each requested L2 book. A failed candidate leaves the active socket in service. Native wire sequences are checked per connection; catalog book sequences add the previous connection’s last published book sequence at each cutover. The connector checks recent trade IDs for duplicates (65,536 entries). An unexpected failure before a replacement is ready can still leave a gap.

For Python raw capture, run `python3 scripts/capture_qfex.py sample.jsonl.gz US500-USD AAPL-USD --seconds 120 --rotate-seconds 30` with Python 3.11+ and `websockets>=14`. The gzip archive preserves both connections’ original frames, including duplicate trades during overlap. Each row carries a connection ID; `active` marks promotion and `interruption` records an observed fault. Use instrument and trade ID when reconciling prints. Omit the rotation interval in either recorder to keep a healthy connection open.

**BBO and depth.** Both WebSocket feeds publish snapshots. The BBO feed can repeat while the four top-of-book values are unchanged. The L2 feed contains displayed aggregate size per price. Private resting liquidity and intra-pulse changes are invisible. The socket sequence spans subscribed market-data channels. The default heartbeat sends a WebSocket Ping every ten seconds and allows two seconds for its matching Pong. Quiet BBO and L2 channels log a stale warning. On a sequence gap, missing subscription acknowledgement, or heartbeat timeout, the client reconnects and restores subscriptions. Missed trades during the outage can remain missing. [BBO](https://docs.qfex.com/websocket/channels/mds/bbo.md) · [L2](https://docs.qfex.com/websocket/channels/mds/orderbook.md) · [Public trade rules](https://docs.qfex.com/websocket/channels/mds/trades.md)

**Candle subscriptions and requests.** Use Nautilus `subscribe_bars` or `request_bars` with a standard external LAST bar type. Supported steps are 1, 5, 15 and 30 minutes, 1 and 4 hours, 1 day and 1 week. Weeks start Monday UTC. The event timestamp is the interval close, and the initialization timestamp is the local REST receipt. Live polling starts with the first close after subscription and retries delayed responses. `request_bars` and `request_funding_rates` accept start, end and limit. Without a start or limit, the adapter queries the most recent 256 intervals. The public live request test covers a paginated 1,440-bar day, an hourly funding window and a three-level REST book. [Candles](https://docs.qfex.com/api-reference/rest/market-data/candles.md) · [Funding history](https://docs.qfex.com/api-reference/rest/market-data/funding-historic.md) · [REST book](https://docs.qfex.com/api-reference/rest/market-data/order-book.md)

**Comparison with the public Rust adapter.** Both connectors consume native BBO, convert `level2` snapshots to deltas, and expose mark, underlier, implied funding, REST books and closed REST candles. The public adapter targets Nautilus 0.67 and also exposes a fixed ten-level depth object. This workspace targets 0.68 and keeps native IDs such as `AAPL-USD.QFEX` and the existing streaming catalog format. Open interest, min/max prices, market stats and streamed reference-data changes remain outside this connector’s coverage. [Public adapter at the reviewed revision](https://github.com/chai-rs/nautilus-qfex/tree/fa2aa9beab61aadf645968ddfcacbe8cd7b011cc)

**Verification.** A 90-second US500-USD and SKHYNIX-KRW catalog replay delivered 354 native quotes, 354 book snapshots, 102 trades, 178 marks, 99 index prices, 5 funding updates and 2 closed bars. The books had zero crossed states. Over a separate US500 capture window all 69 BBOs, 69 books, 49 trades, 35 marks, 19 underliers and the funding observation matched the catalog. Both bars matched REST OHLC and base quantity. Full-day qualification of the expanded feed set is pending.

## TxFlow market data

Record public perpetual data from TxFlow mainnet (`rpc.txflow.com`) into a fresh Nautilus streaming catalog. The default markets are `BTC-USDC` and `ETH-USDC`; names are the venue's `perpMeta` names, such as `BTC-USDC.TXFLOW`. The recorder subscribes trades, quotes, L2 deltas, mark, index and funding for each market. The data client also serves top-ten depth, instrument status, bars and recent trades, which the recorder does not store. Use `--debug-frames` to log raw public WebSocket frames; otherwise a quarantined frame is logged with its channel, market and error only. A recording fails unless every requested market has a book snapshot in the catalog and, for every market and feed, the catalog holds at least as many rows as the recorder's actor received. Every item the client publishes gets a distinct `ts_init` in publication order, at or after its receive time. `replay-txflow` requires distinct stamps, checks each delivery against the next catalog row in that merged order, and fails on a crossed book it can verify; sequence discontinuities are reported apart, because an empty wire delta leaves no catalog row. Catalogs recorded before 2026-11-30 have shared stamps and fail the order check.

```sh
cargo run -p nt-dex-node -- record-txflow /tmp/txflow-sample --seconds 600 BTC-USDC ETH-USDC SOL-USDC
cargo run -p nt-dex-node -- summary /tmp/txflow-sample
cargo run -p nt-dex-node -- replay-txflow /tmp/txflow-sample     # book checks plus backtest replay
cargo run -p nt-dex-node -- reconcile-txflow /tmp/txflow-sample  # trades vs venue one-minute candles
python3 scripts/capture_txflow.py sample.jsonl.gz 1 2 --seconds 600  # raw frames by perpMeta index
```

| TxFlow source | Nautilus data | Behavior |
| --- | --- | --- |
| `POST /info` `perpMeta` | `CryptoPerpetual` | Listed (non-delisted) contracts keep the venue name, `priceTick`, `basePrecision` as size and lot increment, `maxLimitOrderSize` as max quantity, USDC quote and settlement. A negative `szDecimals` (DOGE, PEPE) gives lots of 10 or more. Halted contracts are still listed. |
| `POST /info` `perpMeta` with delisted rows | `InstrumentStatus` | Polled every 60 s (`instrument_status_poll_secs`). `delisted` is `NOT_AVAILABLE_FOR_TRADING`, `haltTrading` is `HALT`, otherwise `TRADING`. A subscription gets the current status at once, then changes only; one removed while a read is in flight gets nothing further. |
| WS `l2BookDepth` | `OrderBookDeltas`, `OrderBookDepth10` | A 200-level snapshot becomes a Clear followed by Adds. A delta becomes Updates and Deletes (`sz` 0) with the venue `seq`. The venue keeps a 200-level window per side and sends no delete when a level leaves it, so the client deletes levels beyond 200 per side in the same batch. The top ten levels with order counts `n` are published when they change; depth accepts only ten levels and deltas only no depth or 200. Deltas and top ten share one subscription, so with Nautilus one of the two must be `managed=false`. Each subscription carries the generation it was added in, so a deltas consumer that joins a live book, even one removed and added again before the stream reads the change, triggers a resubscription and gets no delta before the next snapshot. A frame that leaves the book crossed is refused and the book is resubscribed. The venue also sends unprompted snapshots every 0.2–10 s. A `{"px":"0","sz":"0"}` ask placeholder in busy deltas is skipped. |
| WS `bbo` | `QuoteTick` | Venue best bid and ask with sizes and the venue timestamp. A one-sided book produces no quote. |
| WS `trades` (node `/ws`) | `TradeTick` | Each fill keeps `tid` as `TradeId`, taker side, price, size and venue time. Several fills can share one transaction hash. Fills missed during an outage are read back from REST `trades` and keep their REST `tid`; publication-order stamps keep replay in the live order. |
| `POST /info` `trades` | `TradesResponse` | `request_trades` returns at most the latest 300 fills for one instrument, with REST IDs and `ts_init` at the fill time, because Nautilus trims a response to the requested range by `ts_init`. Fills in one millisecond are ordered by `tid`. With a start, a limit keeps the earliest fills; without one, the latest. A null `hash`, which the venue documents for REST, is accepted. |
| WS `allAssetCtxs` | `MarkPriceUpdate`, `IndexPriceUpdate`, `FundingRateUpdate` | All markets at one block about every 3 s, filtered to subscribed instruments. `oraclePx` is the index. Funding is published **in percent** per hourly settlement and is divided by 100. `nextFundingTime` is kept. `blockTime` is the event time. |
| `POST /info` `l2Book` | `BookResponse` | `request_book_snapshot` with optional depth. |
| `POST /info` `candleSnapshot` | `Bar`, `BarsResponse`, reconciliation | `1m`, `3m`, `5m`, `15m`, `30m`, `1h`, `2h`, `4h`, `8h`, `12h` and `1d` as `LAST`-`EXTERNAL` bars stamped at the interval close; quiet intervals have zero volume. `request_bars` matches start and end against the close time, leaves out the forming interval, and defaults to the latest 1,000 bars without a start; with a start, a limit keeps the earliest bars and stops reading once it has them. A live subscription starts with the interval forming when it was accepted. Bars are read 2 s after each close. A missing candle, whether a later one arrived or the page was empty, is waited for three times, 5 s apart, before it is skipped with a warning, and a subscription removed during a catch-up stops at the next bar; in four one-minute closes on BTC, ETH and SOL every candle was final 1 s after close and unchanged at 30 s. Reconciliation uses the per-minute trade count `n` and base volume `v`. |

**Wire behavior verified against captures.** `/ws` never acknowledges a subscription, so health comes from a JSON `{"method":"ping"}` every 10 s (the gateway drops a socket silent for about 16 s), a 5 s PONG deadline that any received frame extends, and each book's own frames. A lagging node queues its PONG behind the backlog, so a connection still delivering late frames is kept; book frames 3 s behind venue time log a warning until they catch up. The capture showed consecutive `seq` values per instrument on each connection. It does **not** carry across connections: BTC started at 802941 on one socket and 704896 on a later one. The client requires each delta to name the last accepted frame in `prevSeq` and to advance `seq`. Published sequences keep rising across reconnects: a snapshot that would not pass the last published sequence shifts that book's sequences past it, because Nautilus warns on every update below a book's highest sequence. A broken link triggers a resubscription. The client retries after 60 s without an accepted book frame, including while waiting for a snapshot. A transport failure or heartbeat loss reconnects with backoff and restores every subscription. Trades are de-duplicated by `tid` (last 65,536) across reconnects. The node does not replay trades on subscribe. The node tape shares its `tid` counter across instruments, and REST uses different IDs for the same fills. For example, the first BTC fill in `trades.jsonl` has node `tid` 200100334471 and REST `tid` 400500216000002. Outage recovery therefore matches fills by content, counted with repeats: time, side, price, size and both users. The transaction hash is left out because REST may send it as null while the node always sends one, and a `TradeTick` does not carry it. Until a market's first fill, its watermark is the local subscription time; the first fill moves it to venue time, so a local clock ahead of the venue cannot hide outage fills. A trade subscription removed and added again starts afresh and drops fills or REST reads held for the previous one. After a reconnect the client holds new node trades for 5 s, reads the latest 300 REST trades, publishes those after the last published fill that it has neither published nor held, then releases the held trades. Held fills survive a further disconnect. A failed REST read is retried twice, 5 s apart, before the held trades are released without it. A node copy of a recovered fill that arrives after the REST reply is dropped. It warns when all 300 rows are at or after the last published fill. `activeAssetCtx` is not used: the node serves only the last coin subscribed on a socket. Cloudflare rejects HTTP requests without a User-Agent, so the client sends one. The venue allows 50 `/info` requests per second per IP and answers 429 with `Retry-After`; all of one client's reads share a 40 per second quota, and a 429 is retried up to three times after `Retry-After` or an exponential backoff, whichever is longer.

**Comparison with the Hyperliquid adapter.** The wire shapes follow Hyperliquid (`l2Book` levels of `px`/`sz`/`n`, `tid`, `side` `A`/`B`, `activeAssetCtx`). There are four differences. TxFlow funding is in percent where Hyperliquid's is a decimal. TxFlow publishes `nextFundingTime` and `blockTime`, which this adapter keeps; Hyperliquid's parser stamps receive time. `coin` in requests is the numeric `perpMeta` index. TxFlow adds the sequenced `l2BookDepth` feed, which is used here instead of Hyperliquid-style `l2Book` snapshots.

**Verification.**
- A 30-minute recording of BTC, ETH, SOL and HYPE (2026-11-29 19:13–19:43 UTC) replayed all 20,362 catalog events through a data-only backtest, each matched against its catalog row. The 9,400 book batches, including 658 snapshots, had 0 crossed states and 0 sequence gaps.
- Using the first and last catalog receive times across all recorded feeds for each market, 116 complete UTC market-minutes matched the venue candles in count and base volume. BTC had 553 trades, ETH 54, SOL 56 and HYPE 76. Trades are assigned to minutes by venue event time.
- That run predates the placeholder fix and resubscribed 8 books after rejecting placeholder frames. Each resumed at a fresh venue snapshot. Catalog sequence checks restart at snapshots. Empty wire deltas also leave no catalog row, so a catalog alone cannot establish wire continuity.
- A 10-minute rerun with the fix (19:44–19:54 UTC) logged no quarantined frames and replayed 6,396 events with 0 crossed states and 0 gaps. Its 199 trades in 36 complete market-minutes matched the venue counts and volumes.
- Across all 237 markets, 9,480 REST book levels, 71,100 REST trades and every mark and oracle price were on tick and lot.
- In a 52-minute raw capture, the book rebuilt from `l2BookDepth` matched the independent 20-level `l2Book` push on 15,168 of 15,804 time-aligned frames (96%). The two channels have independent push times. The cause of individual mismatches remains unverified.
- Deep book (2026-11-29, live BTC, ETH and two quieter markets). Without trimming, the rebuilt book grew past 200 levels per side, and the extra levels were absent from venue snapshots. Trimmed to 200 per side, it equalled the unprompted venue snapshot with the same `seq` in 82 of 100 comparisons. In the other 18 the snapshot's `time` was later than the delta's, and all 18 matched after the next delta.
- Trade identity. In a 2-hour capture, 2,532 of 2,547 node fills inside the polled REST window had a REST fill with the same content; that count compared distinct keys, and 56 node fills repeated another fill's key. A 7-minute BTC, ETH and SOL capture on 2026-11-30, counted with repeats as recovery does, matched all 128 node fills and all 128 REST fills. REST listed new fills 0.8–2.6 s after the node sent them (12 BTC fills), hence the 5 s hold.
- Two 10-minute recordings of BTC, ETH, SOL and HYPE on 2026-11-30 (23:01–23:11 and 23:14–23:25 UTC). The node dropped three times with a heartbeat timeout; before the first drop it delivered fills 5–8 s late. Recovery read back 0, then 7 BTC, 2 SOL and 5 HYPE fills in the first run, and 4 BTC, 1 ETH and 1 HYPE in the second. In the first run the venue restarted sequences lower after the second drop, and Nautilus logged about 217,000 out-of-order book warnings; the second run, with sequences kept rising, logged none. Replay matched 11,895 and 10,030 events in publication order with 0 crossed states and 0 sequence discontinuities. Reconciliation matched every complete minute for ETH, SOL and HYPE (9 and 8 per market). BTC differed in one minute per run by one fill (0.3239 BTC at 23:04, 0.1529 BTC at 23:17) that the venue's REST trade list includes and its candle omits; for both minutes the recording matched the REST trade list in count and volume, so `reconcile-txflow` now checks a differing minute against the venue trade list when that list still covers it, and passes the minute only if the list matches the recording.
- Feed lag (2026-12-01). In the 2026-11-30 recordings every channel fell behind venue time together, rising from about 2 s to 8 s while frames kept arriving, and each drop came when the queued PONG missed its 5 s deadline. An independent Python reader run beside the recorder for 4 minutes on 2026-12-01 saw the same lag (p99 0.32 s against 0.30 s), and the client's frame path handled about 10,500 frames a second in a dev build, against a live median of about 520 delta rows a second, so the backlog was upstream of the client. The client now keeps such a connection.
- A 10-minute recording on 2026-12-01 (21:05–21:15 UTC) logged no warnings and no reconnects, replayed 8,950 events in publication order with 0 crossed states and 0 sequence discontinuities, and matched the venue candles in all 36 complete market-minutes.
- `cargo test -p nt-dex-txflow --test live_client -- --ignored` (2026-11-30) runs the book test through a Nautilus `LiveNode`: 471 delta batches and 366 depth updates on BTC, ETH and SOL, with both join orders exercised on live books and every market's first delta batch a snapshot; 313 depth updates were compared with the actor's own book and all matched. All three statuses were `TRADING` and one live bar arrived.
- `cargo test -p nt-dex-txflow --test live_client -- --ignored` (2026-11-29): `request_bars` returned 40 closed bars for each of the 11 intervals and `request_trades` 25 fills. Over 75 s on BTC, ETH and SOL, the book built from published deltas never exceeded 200 levels or crossed, all 158 depth updates equalled its top ten, all three statuses were `TRADING`, and one live one-minute bar arrived. A rerun on 2026-11-30, after the review fixes and with depth unmanaged, checked 485 delta batches and 391 depth updates the same way.

**Open.**
- Full-day qualification has not been run.
- Live outage recovery has been seen in three short outages only, checked through minute reconciliation; no outage has yet exceeded the 300-fill REST window.
- The cause of the node's 2–8 s backlogs on 2026-11-30 is upstream of the client and unknown; with the longer liveness rule they should now delay data rather than drop it, which has not yet been seen live.
- The venue's one-minute candles omitted one large BTC fill in each 2026-11-30 run that its REST trade list includes. Reconciliation can only fall back on that list for about the last 300 trades of a market, so it has to run soon after recording.
- Trade recovery covers at most the latest 300 REST fills per market, and a fill REST has not listed 5 s after reconnecting is missed.
- An explicit `disconnect` and `connect` restores subscriptions but starts trades afresh; only a reconnect inside one session recovers missed fills.
- `request_trades` and `request_instrument` take one instrument per request; a Nautilus `InstrumentResponse` carries one instrument, and `request_instruments` returns them all.
- `request_funding_rates`, open interest and the `/api-ws` ticker are not exposed. Outcome markets and the `/ws-rtds` crypto price relay are out of scope.
