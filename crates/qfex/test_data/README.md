# QFEX public fixtures

Captured on 2026-11-28. Each JSONL row includes the source URL, channel, local Unix receive time in nanoseconds, and the original response text in `raw`.

- The AAPL-USD startup and reconnect frames came from two separate connections subscribing to `level2` and `trade`. The capture client deliberately closed the first socket. The first book on the replacement socket was a complete displayed snapshot with sequence 1.
- The standalone US500-USD trade came from a wildcard public trade subscription. Its native execution ID, side, size, price, and venue timestamp are in the payload.
- The three reference responses came from the anonymous ticker-filtered `/refdata` endpoint.

- `mds-prices.jsonl` contains native two-sided BBO, mark price, underlier and implied funding from the same US500 market-data connection. The underlier carries sub-tick precision. The funding bootstrap has an older venue timestamp.
- `candles-ws.jsonl` illustrates revisions to the open candle. `candles-rest.jsonl` preserves a closed REST response with separate base quantity and USD turnover.
- `rest-book.jsonl`, `rest-candles.jsonl` and `rest-funding.jsonl` exercise the request parsers, including zero-size depth levels and hourly funding windows.

- `refdata-IBIT-USD.jsonl` (captured 2026-11-29) publishes a 0.01 lot, but `trade-IBIT-off-lot.jsonl` (2026-11-29 08:25 UTC, also seen live on the Fly recorder) prints a 28.399 trade. The adapter declares a 0.001 size increment for IBIT and keeps 0.01 as the order lot.
- `level2-AAPL-zero-bid.jsonl` (live Fly recorder, 2026-11-30 01:00 UTC): a `level2` book whose lowest displayed bid is `["0","36.05"]`. The same 36.05 bid at price 0 recurred in 1,550 AAPL frames from 2026-11-30 to 2026-12-02, visible only when fewer than 20 other bid levels were displayed. The adapter keeps it as a zero-price level rather than quarantining the whole book.
- `trade-sub-lot.jsonl` (live Fly recorder, 2026-11-30 to 2026-12-02): four public trades finer than the published 0.001 lot: ANTHROPIC-USD 5.696484, 0.000516 and 0.000544, and SKHY-USD 0.00041497. Three are `LIQUIDATION` executions. The public `/taker-volume/{symbol}` 1-minute totals for the same minutes carry the same remainders, so the sizes are real. A scan of 327k symbol-minutes (30 markets, 2026-11-26 to 2026-12-03) found no fill finer than 8 decimals.
