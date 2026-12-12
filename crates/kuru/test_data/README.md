# Kuru public fixtures

Captured from Kuru Spot V2 mainnet on 2026-12-11 between 16:39 and 17:05 UTC with `scripts/capture_kuru.py`. Rows are JSONL with the local Unix receive time in nanoseconds (`ts_recv_ns`), the `source` URL, the capture `connection`, the `channel` (topic or REST name), and the payload. Text payloads keep their original text in `raw`. Binary gateway frames keep their bytes as lowercase hex in `raw_hex`: an 8-byte big-endian subscription id, then the `KXMD` payload. Rows with `"sent": true` are subscribe requests. Everything is public; no credentials are involved.

- `markets.jsonl`: `GET https://api.mainnet.kuru.io/api/v1/markets?status=active&limit=500`. It lists 10 active USDC spot markets. Price precisions are 1e3, 1e4 and 1e8, size precisions 1e6, 1e8 and 1e10, and every tick is 100 in native pp units, so WETH has a 0.01 tick, CBBTC 0.1 and MON 0.000001. `minQuoteNotionalX18` is 10e18, which is 10 USDC.
- `startup-book-WETH.jsonl`: `wss://gateway.mainnet.kuru.io/ws` with `{"op":"sub","t":"l2Delta@f","m":"0x8121…ee7a"}` and no cursor. The gateway answers with a compact `l2Book` frame (kind 1, flags 1) and then deltas (kind 2) with one 61-byte level per frame. The first delta bridges the snapshot: its `previousMarketSeq` is below the snapshot's `marketSeq` and its own sequence is above it. Later deltas link exactly but sparsely (for example 2615305 → 2615309), because trades share the market's sequence domain.
- `trades.jsonl`: the first eight `trades@f` frames of the capture, for several markets. Each carries 43-byte fills with the block time in whole seconds.
- `bbo-WETH.jsonl`: one `bbo@f@1000` frame (kind 5) with both sides present.
- `rest-depth-WETH.jsonl`: `GET https://gateway.mainnet.kuru.io/api/depth?symbol=WETHUSDC&levels=200`. The book comes with its `feedEpoch` and `market_seq`. Levels above 200 are rejected ("levels outside supported bounds").
- `rest-trades-WETH.jsonl`: `GET https://api.mainnet.kuru.io/api/v1/markets/0x8121…ee7a/trades?limit=5`, fetched at 17:05 UTC. Rows are newest first with `feedEpoch` and `marketSeq` as the replay cursor; `filledSize` is the size of that fill.

- `resume-book.jsonl`: extracted unchanged from the running `captures/kuru/kuru-20261211T163937Z.jsonl.gz` at 18:35 UTC on 2026-12-11. The rows themselves were captured at 17:09:39.153–17:09:39.350 UTC from `wss://gateway.mainnet.kuru.io/ws`, channel `l2Delta@f`, connection 3, subscription 31. The cursor is `(feedEpoch=15, seq=2240812)`; the first retained frame bridges to 2240816, followed by contiguous sparse-chain frames 2240817–2240819 as the subscription catches up. The protocol has no replay/live boundary flag. The fast tests accept that bridge and reject a deliberately dropped frame. No `gap` or `interruption` row exists in the partial capture inspected at 18:35 UTC; no gap fixture is fabricated.

The ignored `capture_replay::capture_matches_depth_and_trades` crate test (`cargo test -p nt-dex-kuru --lib capture_replay -- --ignored`) takes an absolute `KURU_CAPTURE` gzip JSONL path. It freezes the file length and tolerates a missing gzip trailer, so it can replay a running capture. It checks every checkpoint with captured book coverage, compares a checkpoint exactly only when the next book frame is a delta linked to the rebuilt book. It reports separately the checkpoints taken before bootstrap and those with no linked successor (followed by a fresh snapshot after a dead socket, or by the end of the capture), and reconciles REST trades over complete captured seconds once the terminal REST section exists. This wire replay is not the catalog/day-backtest qualification.

## lifecycle-WETH.hex

`lifecycle-WETH.hex` is one full binary socket message (including subscription ID), captured
2026-12-11T18:09:34Z from `wss://gateway.mainnet.kuru.io/ws`, `l2Delta@p`, WETHUSDC market
`0x8121ee960066e4344a213f9ac7502395502aee7a`. Captured with Python websockets 14.2
by subscribing without a cursor and saving the first kind-4 message. No credentials.
