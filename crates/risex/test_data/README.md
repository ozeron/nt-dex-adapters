# RISEx public fixtures

Captured on 2026-11-29 (about 18:34 UTC) with `scripts/capture_risex.py` against mainnet `wss://ws.rise.trade/ws` and `https://api.rise.trade`. Each JSONL row includes the local Unix receive time in nanoseconds, the source URL, the connection number, the channel, and the original response text in `raw`.

- `markets.jsonl` is the full `/v1/markets` response at the start of the capture: 62 markets, including the inactive duplicates `DOGE/USDC` (13) and `SNDK/USDC` (21).
- `startup-orderbook.jsonl` and `reconnect-orderbook.jsonl` are the ETH/USDC (market 2) snapshot and the next 39 updates on the first and second connection. The capture client closed the first socket after 20 seconds. Every update's CRC32 matches the book rebuilt from these rows.
- `startup-subscribed.jsonl` holds the four acknowledgements of the first connection. The `orderbook` snapshots were written before their acknowledgement.
- `subscribe-ticker-rejected.jsonl` comes from a separate probe connection a minute earlier. The venue rejects a `ticker` channel with `"status":"error"` while still sending `"type":"subscribed"`.
- `trades.jsonl`, `oracle.jsonl` and `expected-funding.jsonl` are consecutive public updates for BTC/USDC (1) and ETH/USDC (2). Oracle prices are wei strings with 18 decimals.
- `rest-trades.jsonl` is `/v1/markets/id/2/trade-history` for the same 40 seconds. Its 16 trade IDs, block numbers, log indexes, prices and sizes all match the streamed trades.

Added on 2026-11-29 (about 18:41 UTC) for candles, settled funding and the system channel:

- `system.jsonl` is the `system` snapshot and its acknowledgement. The channel takes no market filter and acknowledges "all markets". The snapshot carries the maintenance mode, phase, window and message, plus an optional market warning with its own window.
- `rest-candles.jsonl` is `/v1/markets/id/1/trading-view-data` for five BTC/USDC minutes with `PRICE_SOURCE_LAST`, `PRICE_SOURCE_MID` and `PRICE_SOURCE_MARK`, one row each. `time` is the candle open in nanoseconds; LAST prices sit on the tick, MID prices on half ticks and MARK prices carry 18 decimals.
- `rest-funding.jsonl` is `/v1/markets/id/1/funding-rate-history` for the preceding six hours: six hourly settlements with their period bounds and settlement block time.
- `rest-book.jsonl` is `/v1/orderbook?market_id=1&limit=3`, captured on 2026-11-29 about 20:50 UTC. The venue cut each side to three levels and still reported the full totals (209 bids, 180 asks) as strings.
