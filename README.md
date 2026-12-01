# nt-dex-adapters

Out-of-tree Rust market-data clients for NautilusTrader perpetual futures. Aster is the first venue. Later venues are added one at a time, each as its own crate once the previous venue is qualified. Strategies live in a separate private repository that can depend on these crates.

| Path | Purpose |
| --- | --- |
| `crates/aster` | Aster adapter: instruments, parsers, book sync, live data client. The reference for later venue crates |
| `crates/variational` | Local candidate for Omni perpetual WebSocket marks. [Scope and qualification](docs/variational-checklist.md) |
| `crates/ondo-perps` | Ondo public WebSocket trades, top-of-book quotes, and optional L2 snapshots. [Usage and evidence](docs/ondo-perps-checklist.md) |
| `crates/qfex` | QFEX public BBO, displayed books, trades, mark/index prices, funding and candles |
| `crates/grvt` | GRVT public full-depth books, trades, quotes, mark/index prices, funding, klines and trade history |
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


## GRVT market data

GRVT mainnet public data only, with no authentication and no execution. The adapter uses the `full` JSON encoding at `wss://market-data.grvt.io/ws/full` and `https://market-data.grvt.io/full/v1/*`. Instrument IDs keep the native names, for example `BTC_USDT_Perp.GRVT`. The recorder defaults to BTC, ETH and SOL. Use `--debug-frames` to log raw public frames.

```sh
python3 scripts/capture_grvt.py captures/grvt/session.jsonl.gz BTC_USDT_Perp ETH_USDT_Perp SOL_USDT_Perp --seconds 3600
scripts/supervise_capture_grvt.sh 10800 BTC_USDT_Perp ETH_USDT_Perp SOL_USDT_Perp   # restarts into a new archive until the window ends
cargo run -p nt-dex-node -- record-grvt /tmp/grvt-sample --seconds 600
cargo run -p nt-dex-node -- summary /tmp/grvt-sample
cargo run -p nt-dex-node -- replay-grvt /tmp/grvt-sample
cargo run -p nt-dex-node -- reconcile-grvt /tmp/grvt-sample
```

| GRVT source | Nautilus data | Behavior |
| --- | --- | --- |
| REST `all_instruments` | `CryptoPerpetual` | 184 active USDT-settled perpetuals, including stock, ETF, commodity and pre-IPO markets. `tick_size` sets the price increment. Sizes use `base_decimals` (3, 6 or 9): fills and candle volumes can be finer than `min_size`. For example, BTC trade `224714403-1` was 0.000552948 and a 3-week BTC candle had a volume of 35644.391552948. `min_size` is the lot and minimum quantity only. `min_notional` is included. The funding interval is 4 h or 8 h. An instrument request returns fresh listings and may name several instruments. New markets become subscribable at once. For a changed tick, step, minimum or funding interval, the feed swaps the spec, publishes the new definition and only then resubscribes that market's live streams. A delisted market is unsubscribed and can no longer be subscribed. Instrument ids for another venue are rejected. |
| WS `v1.book.d@100` | `OrderBookDeltas` | A full-depth snapshot arrives first, then changed levels only, with size `0` removing a level. The snapshot becomes a Clear plus Adds. Each delta frame is one batch ending in `F_LAST`. Every batch is applied to a local book first. A batch that would cross it is withheld and resubscribes that selector. `book.d` has no depth limit, so a requested subscription depth is ignored. |
| WS `v1.trade@500` | `TradeTick` | Keeps the venue trade ID (`execution-fill`), aggressor, price, size and `event_time`. RPI and RFQ prints are public trades and are kept. |
| WS `v1.mini.d@0` | `QuoteTick`, `MarkPriceUpdate`, `IndexPriceUpdate` | The raw mini ticker sends only the fields that changed. Fields are merged per instrument, and a quote is published when the two-sided top of book changes. Mark and index use GRVT's nine published decimals at precision 9. A quote-only subscriber never parses mark or index fields. |
| WS `v1.ticker.d@1000` | `FundingRateUpdate` | `funding_rate` is in percentage points, so it is divided by 100. The stream docs say "centibeeps", but the REST funding history documents percent and carries the same values. The update includes the interval and `next_funding_time` and is published when either changes. |
| REST `book`, `trade_history`, `kline`, `funding` | `BookResponse`, `TradesResponse`, `BarsResponse`, `FundingRatesResponse` | History pages backwards through the venue cursor and keeps following it past pages whose rows were all filtered out. Each row's `ts_init` is its event time, or the close for a bar, because Nautilus trims responses to the request bounds on `ts_init`. Bars are closed external LAST klines stamped at interval close, from 1 minute to 4 weeks. A bar request's bounds apply to the close, so the venue is queried by open one interval earlier. The open candle is skipped. A trade request may name several instruments; each is fetched and the rows are merged in time order. A cursor repeated before a request is satisfied fails the request instead of returning partial history, and a bound before the Unix epoch is rejected. |

**Sequencing and recovery.** Every subscription asks for `use_global_sequence_number`, as GRVT's developer guide recommends. Sequence numbers are then exchange event numbers, and every frame carries `prev_sequence_number`. Each selector accepts only the reply to its latest subscribe request, matched by JSON-RPC id, so a retired request's reply and snapshot are skipped. The reply's `latest_sequence_number` stamps the snapshot, and its `num_snapshots` declares how many sequence-0 frames follow; zero completes the snapshot at once. The first delta's `prev` must be at or below the stamp, and each later `prev` must equal the last accepted sequence. A sequence at or below the last one is a duplicate and is dropped. The following re-subscribe only that selector on the same socket, while other markets and streams keep flowing:
- a broken chain;
- a delta before the declared snapshot is complete;
- an undeclared snapshot frame;
- a book, mini, ticker or live trade frame that does not decode;
- a book batch that would cross;
- a book snapshot anchored below the last published sequence.

Every selector named in one reply is handled. Stream state is kept per stream and instrument and survives reconnects, so trades recover across one and an unchanged funding rate is not published again. Book and trade demand carries a generation: when a subscription is released and requested again, even if both changes coalesce or happen during reconnect backoff, the subscription is retired and starts over, so the book restarts from a snapshot and trades start a new watermark. Retiring is the only way stream state is reset.

Frames from the old subscription that arrive before the new reply are skipped; the mainnet fixture `resync-ETH.jsonl` shows two of them. The new book snapshot starts with a Clear. Because the numbers are exchange-wide, catalog book sequences stay ordered across resubscriptions and reconnects without an offset. A resubscription snapshot may repeat the last sequence when the book did not change. The feed reconnects with backoff and subscribes everything again after any of these:
- more than three resubscriptions of one subscription within a minute;
- a missing reply, or a missing book, mini or ticker snapshot, after the I/O timeout, or a trade snapshot with no frame for three I/O timeouts;
- a missing Pong to the 10-second Ping;
- a close.

Each trade subscription replays up to 500 trades in its snapshot, held until the snapshot completes. Before the first complete snapshot, only prints at or after the first subscribe request are published, so trades from before the subscription never are; that boundary compares the venue's event time with the local clock. Afterwards, every print above the highest trade ID seen is published, which recovers an outage. A completed snapshot that does not reach back to the last seen trade (or to the first request) leaves a hole: an outage longer than the snapshot, or a first snapshot cut off by a reconnect. The feed fetches the hole from `trade_history` (up to 50,000 prints) and publishes it first; snapshot and live prints wait until then, so trades stay in ID order. A failed fill is logged and the held prints are published. A trade snapshot payload that fails validation is logged with its raw frame and dropped before it can move the watermark; a live one resubscribes so the snapshot recovers it.

**Evidence and reconciliation.** `record-grvt` counts every delivery per instrument and stream and digests each stream. The counts come from message-bus taps that subscribe to every data topic exactly like the catalog writer and stay subscribed until the node is disposed, so they see the same rows the writer does while the node shuts down; an actor's own handlers stop at shutdown while the writer keeps writing, which made one recording in five fail its check before. Trades, quotes, marks, index prices and funding use an order-independent digest of their values, precisions, `ts_event` and `ts_init`. Book batches use an ordered digest that also covers batch and delta times; a Clear contributes only its action and flags. The evidence names the requested instruments and the required streams (books, quotes, marks, index prices, funding). `grvt-evidence.json` is written only when every requested instrument has every required stream, no other instrument appears, and the catalog matches exactly; otherwise `grvt-evidence.failed.json` is written and the command fails. Verification reads the catalog once per stream in bounded chunks and keeps only per-instrument state. `replay-grvt` applies the same check to the catalog, so a failed recording, a lost stream or batch, or one changed value fails. It then replays the catalog through a streaming backtest in 15-minute windows, so a full-day catalog never sits in memory (a 10-minute catalog peaked at 143 MB instead of 245 MB), and what the backtest delivers must match the evidence by value as well. `reconcile-grvt` runs that check first, keeps the trades it read, and takes its instruments and window from the evidence: the whole minutes inside the book coverage all instruments share. It fetches up to three instruments at once, each fetching `trade_history` and klines together. It compares each recorded trade with `trade_history` by ID, price, size, aggressor and event time, rejects duplicate catalog IDs, and compares kline trade counts for every whole minute. A minute without a kline is a difference if either side has trades in it, and is reported as unverified otherwise. The raw capture script archives sent requests and tracks each selector with the adapter's snapshot rules, matching replies by request ID. A failed `all_instruments` request records an `interruption` and is retried inside the capture instead of ending the run. It exits 3 unless every requested selector became ready and was still ready at the deadline, and its JSON `session_end` reports each selector's acknowledgement, readiness and gaps. The supervisor forwards TERM, INT and HUP to the capture, waits for it to close its archive, and exits with the last run's code (128 plus the signal number after a stop). `scripts/test_capture_grvt.py` and `scripts/test_supervise_capture_grvt.sh` test both scripts. The selector rules are shared cases in `crates/grvt/test_data/selector-cases.jsonl`, which both the adapter's tests and the Python test run.

**Prior art.** No code was borrowed. The upstream RFC ([nautilus_trader#4871](https://github.com/nautechsystems/nautilus_trader/issues/4871)) was closed as not planned. The community prototype branch it links returned 404 when this adapter was built. Its one documented lesson, payload drift, is handled by ignoring unknown fields and accepting numeric fields as strings or numbers. The docs site blocks some IPs through Cloudflare, but the API hosts did not.

**Comparison with existing connectors.** The following were reviewed for protocol handling only; no code was copied:
- [GRVT's official SDKs](https://developers.grvt.io/) (Python `grvt`, TypeScript, Go, and the Rust crate [`grvt` 0.1.0](https://crates.io/crates/grvt), all in preview): these are generated from GRVT's API contract and cover every call and stream, including signed orders. They use global sequence numbers and the `prev_sequence_number` chain, and on a gap they re-subscribe the broken selector. This adapter follows the same rules. The SDKs do not replay missed public trades. They offer a history-paging helper and mark its continuity as unproven. They emit raw frames rather than Nautilus data. NautilusTrader has reserved the crate name `nautilus-grvt` (0.0.0, no code).
- [CCXT `grvt`](https://github.com/ccxt/ccxt/blob/master/python/ccxt/pro/grvt.py) (all languages, including Rust `ccxt-pro`): defaults to `v1.book.d@500` and resets the book on sequence 0. Deltas are applied without a gap check. It divides `funding_rate` by 100, which matches the reading here.
- [Hummingbot `grvt_perpetual`](https://github.com/hummingbot/hummingbot/tree/master/hummingbot/connector/derivative/grvt_perpetual): uses `book.d@100` and `trade@50` and sequences book diffs by `event_time`. It treats the `v1.trade` snapshot as live trades, so every connect replays 50 old prints. It reads the deprecated `funding_rate_8h_curr` unchanged.
- [GRVT's Python SDK](https://github.com/gravity-technologies/grvt-pysdk/blob/main/src/pysdk/grvt_ccxt_ws.py): reconnects on transport failure but does not check sequence numbers.

This adapter is stricter than CCXT, Hummingbot and grvt-pysdk on sequence gaps and duplicates, and it is the only one that recovers missed trades from the trade snapshot.

**Verification.** On 2026-11-29 a 20-minute `record-grvt` run (20:37–20:57 UTC) recorded the following for BTC, ETH and SOL:
- 435,785 book deltas in 21,711 batches, 15,581 quotes, 36 trades, 3,272 marks, 3,296 index prices and 18 funding updates.
- `summary` found 0 crossed book states and 0 deltas out of venue order.
- `replay-grvt` rebuilt every book incrementally with no crossed state, delivered every trade, quote and book batch through a backtest, and matched every mark, index and funding row.
- `reconcile-grvt` covered the 19 whole minutes inside the window. All 35 recorded trades matched `trade_history` trade IDs exactly, with no missing or extra trades, and matched kline trade counts minute by minute.

A supervised 3-hour raw capture (2026-11-29 22:44 to 2026-11-30 01:44 UTC, same three markets) recorded 808,145 consecutive deltas on one connection, with no gaps, duplicates or reconnects. Replaying its 250,940 `book.d` frames gave 0 crossed books. All 902 live trades in the 179 whole minutes matched `trade_history` IDs exactly (BTC 236, ETH 400, SOL 266) and matched kline trade counts in every minute. Both runs used per-connection sequence numbers. After the switch to global sequence numbers, a 10-minute `record-grvt` run on 2026-11-30 (12:01–12:11 UTC) recorded 322,691 deltas, 32,217 quotes, 94 trades, 2,011 marks, 1,967 index prices and 35 funding updates. `summary` found 0 crossed books and 0 deltas out of order, and `replay-grvt` passed. `reconcile-grvt` matched all 89 trades in the 9 whole minutes to `trade_history` IDs (BTC 24, ETH 35, SOL 30), with kline counts equal in every minute. After the review fixes, a 10-minute `record-grvt` run on 2026-11-30 (23:07–23:17 UTC) delivered the following for BTC, ETH and SOL:
- 234,466 book deltas in 14,550 batches, 39,878 quotes, 57 trades, 2,117 marks, 2,105 index prices and 3 funding updates.
- The catalog matched the live evidence for every count and book digest.
- `summary` found 0 crossed books and 0 deltas out of order.
- `replay-grvt` re-checked the evidence and replayed every row; with the mark files removed it fails. This run used the earlier count-only evidence format, which the current `replay-grvt` no longer reads.
- `reconcile-grvt` matched all 54 trades in the 9 whole minutes (BTC 25, ETH 16, SOL 13) to `trade_history` by ID, price, size, aggressor and event time, with no duplicates. Klines existed for all 9 minutes and every count matched.

In an earlier run that evening, GRVT stopped answering pings at 23:04:35 and the feed reconnected. That run's evidence check failed on a digest bug, since fixed (a stored Clear carries the instrument precisions). Its catalog still reconciled 40 of 40 trades across the reconnect.

After the second review's fixes, a 10-minute `record-grvt` run on 2026-12-01 (19:36:52–19:46:49 UTC, a quieter market) delivered the following for BTC, ETH and SOL:
- 260,588 book deltas in 12,700 batches, 7,532 quotes, 31 trades, 1,951 marks, 2,069 index prices and 7 funding updates, with no reconnect or resubscription.
- The catalog matched the live evidence for every stream's count and value digest.
- `summary` found 0 crossed books and 0 deltas out of order.
- `replay-grvt` passed. On a copy with one ETH mark changed to the previous value, it fails.
- `reconcile-grvt` matched all 31 trades in the 9 whole minutes (BTC 22, ETH 2, SOL 7) to `trade_history` by ID, price, size, aggressor and event time, with no duplicates. Klines existed for all 9 minutes and every count matched.

After the production clean-up (per-stream feed state, trade hole fill, bus-tap evidence and streaming replay), a 10-minute `record-grvt` run on 2026-12-01 (22:17–22:27 UTC) delivered the following for BTC, ETH and SOL:
- 254,202 book deltas in 11,415 batches, 12,720 quotes, 18 trades, 1,951 marks, 2,054 index prices and 10 funding updates, with no reconnect or resubscription.
- The catalog matched the live evidence for every stream's count and value digest.
- `summary` found 0 crossed books and 0 deltas out of order.
- `replay-grvt` passed, and what the streaming backtest delivered matched the evidence by value; it peaked at 146 MB. Before this run, 8 consecutive 45-second recordings all passed the evidence check (about one in five failed before the bus taps).
- `reconcile-grvt` matched all 18 trades in the 9 whole minutes (BTC 6, ETH 2, SOL 10) to `trade_history` by ID, price, size, aggressor and event time, with no duplicates. Klines existed for all 9 minutes and every count matched.

Gap, duplicate, same-socket resubscription, retired replies, crossing batches, changed and delisted definitions, coalesced re-requests, snapshots behind the published book, replies resubscribing several selectors, stalled trade snapshots, escalation to reconnect, trade recovery, interrupted and empty trade snapshots, rejected trades, missing reply, missing snapshot and missing Pong are covered by mock-socket tests. Bar windows and multi-instrument trades are covered by mock-HTTP tests. Two mainnet fixtures are also used. GRVT trades are sparse: about 2 per minute across all three markets.

**Open.**
- Full-day qualification has not been run; the longest qualified window is 3 hours.
- Live reconnects on 2026-11-30 (a connection reset and a heartbeat timeout) recovered, and trades reconciled across the second. A gap-triggered resubscription has not happened live; mock tests and a captured manual resubscription cover it.
- Live `subscribe_bars` is refused; `request_bars` returns closed klines.
- A trade hole is filled from `trade_history` only up to 50,000 prints, and a second hole that opens while a fill is running is logged but not filled. Neither has happened live; both are covered by tests.
- RPI and RFQ flags are not carried on `TradeTick`.
- The `lite` encoding is not used.

