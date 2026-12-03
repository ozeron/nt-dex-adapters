# TxFlow public fixtures

Captured from mainnet (`rpc.txflow.com`) on 2026-11-29 between 18:33 and 18:46 UTC with `scripts/capture_txflow.py`. Each JSONL row has the source URL, channel, local Unix receive time in nanoseconds, and the original response text in `raw`.

- `perpMeta.jsonl` is the `includeDelisted:false` reply filtered to BTC, ETH, SOL, DOGE (negative `szDecimals`), PEPE (nine-decimal tick) and TWLO (`haltTrading:true`). The full reply listed 237 perpetuals.
- `l2BookDepth.jsonl` contains the first 28 BTC-USDC frames of one connection: the startup snapshot (200 levels per side), deltas, and an unprompted mid-stream snapshot. `l2Book.jsonl` is the independent 20-level `l2Book` push from the same connection. Its top 20 levels equal the book rebuilt from the depth frames.
- `reconnect-l2BookDepth.jsonl` is the first BTC-USDC frame of an earlier connection. Its snapshot `seq` (802941) is higher than the later connection's (704896), so sequences do not carry across connections.
- `delta-zero-price-ask.jsonl` (BTC-USDC, 18:40 UTC) is a delta whose asks start with a `{"px":"0.0","sz":"0.0000","n":0}` placeholder. The raw capture contained 16 such entries in 52 minutes, always first on the ask side of a delta. The book rebuilt with the placeholder skipped matched the next `l2Book` push on 14 of 15 such frames.
- `bbo.jsonl`, `trades.jsonl` (node `/ws` stream, four fills sharing one transaction hash) and `allAssetCtxs.jsonl` (all 237 markets at one block) are single frames.
- `rest-l2Book.jsonl` and `rest-candleSnapshot.jsonl` exercise the `/info` request parsers. The candle rows carry the venue's per-minute trade count `n`.
