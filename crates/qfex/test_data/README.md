# QFEX public fixtures

Captured on 2026-11-28. Each JSONL row includes the source URL, channel, local Unix receive time in nanoseconds, and the original response text in `raw`.

- The AAPL-USD startup and reconnect frames came from two separate connections subscribing to `level2` and `trade`. The capture client deliberately closed the first socket. The first book on the replacement socket was a complete displayed snapshot with sequence 1.
- The standalone US500-USD trade came from a wildcard public trade subscription. Its native execution ID, side, size, price, and venue timestamp are in the payload.
- The three reference responses came from the anonymous ticker-filtered `/refdata` endpoint.

- `mds-prices.jsonl` contains native two-sided BBO, mark price, underlier and implied funding from the same US500 market-data connection. The underlier carries sub-tick precision. The funding bootstrap has an older venue timestamp.
- `candles-ws.jsonl` illustrates revisions to the open candle. `candles-rest.jsonl` preserves a closed REST response with separate base quantity and USD turnover.
- `rest-book.jsonl`, `rest-candles.jsonl` and `rest-funding.jsonl` exercise the request parsers, including zero-size depth levels and hourly funding windows.

- `refdata-IBIT-USD.jsonl` (captured 2026-11-29) publishes a 0.01 lot, but `trade-IBIT-off-lot.jsonl` (2026-11-29 08:25 UTC, also seen live on the Fly recorder) prints a 28.399 trade. The adapter declares a 0.001 size increment for IBIT and keeps 0.01 as the order lot.
