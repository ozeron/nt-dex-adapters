# Public Omni wire captures

Captured from production on 2026-11-23 UTC, from this worktree's host. REST files are the complete, byte-for-byte bodies from anonymous curl requests. The WebSocket JSONL stores each unmodified text frame in `body` alongside its local receipt time and URL. No timestamp fields were added to the payloads.

## Public REST stats

Source endpoint [GET /metadata/v2/stats](https://omni-client-api.prod.ap-northeast-1.variational.io/metadata/v2/stats). The first successful body contains 594 listings, 576 perpetuals and 18 swaps. BTC-PERP had the highest reported 24-hour volume. [API specification](https://docs.variational.io/technical-documentation/api.md)

| Fixture | Request UTC | Receipt UTC | Status | Observation |
| --- | --- | --- | --- | --- |
| `stats-rate-limited.json` | 12:57:37.243265 | 12:57:37.553415 | 429 | `rate_limited` with a one-second retry delay |
| `stats-recovery.json` | 12:58:07.558992 | 12:58:08.099571 | 200 | BTC mark `61100.9774590062`. RFQ timestamp `12:58:02.597956935Z` |
| `stats-cached-rfq.json` | 12:58:38.101040 | 12:58:39.004100 | 200 | BTC mark `61158.5508998187`. RFQ timestamp still `12:58:02.597956935Z` |

The two BTC bodies have distinct mark prices and the same RFQ timestamp and tier prices. The first successful response also contains `USFNG-SWAP` with separate long/short funding and no `quotes` field.

## Omni web-app sockets

Both routes on `omni-ws-server.prod.ap-northeast-1.variational.io` accepted a WebSocket upgrade (HTTP 101) with the public Omni origin and no credentials. They appear in the guest app and have no contract in the public API specification.

- `guest-prices.jsonl` records two heartbeats and five price frames. The probe sent `{"action":"subscribe","instruments":[{"underlying":"BTC","instrument_type":"perpetual_future","settlement_asset":"USDC","funding_interval_s":3600}]}`. The channel `instrument_price:P-BTC-USDC-3600` carries decimal price strings and a pricing timestamp that repeated in two frames. Its identifier contains 3600 while `BTC-PERP` stats reported a funding interval of 28800. The two sources have independent timestamps and identities.
- `guest-market-status.jsonl` records the initial list of status pairs. The BTC row is `["BTC","open"]`. The snapshot lacks the REST contract-type suffix, instrument increments, and per-row timestamps. Only startup was observed.

## Multiplexed WebSocket captures

On 2026-11-26, `ws-prices-start.jsonl` and `ws-prices-reconnect.jsonl` captured fresh anonymous connections to `/prices`. Each includes the HTTP 101 upgrade, the client subscribe payload, and unmodified server text with local UTC receipt time. Both connections received marks for `BTC-PERP`, `NVDA-PERP`, and `1000PEPE-PERP`. Their keys and instrument objects differ between crypto and equities. The startup capture contains repeated pricing timestamps for NVDA and 1000PEPE. Source and raw payloads appear in each JSONL file.
