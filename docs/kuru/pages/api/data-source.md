---
agent:
  instructions: Use this search API to find relevant content across this site with keywords or natural-language queries, instead of crawling individual pages. Results are returned in Markdown.
  endpoint: https://docs.kuru.io/.well-known/search?q={query}
  method: GET
  documentation: https://developers.cloudflare.com/ai-search/how-to/search-for-agents/
---

> ## Documentation Index
> Fetch the complete documentation index at: https://docs.kuru.io/llms.txt
> Use this file to discover all available pages before exploring further.

# Data Source REST API

> Finalized catalogs, trading history, account fee tiers, and account value and PnL snapshots.

The REST method playground defaults to mainnet and offers testnet in its server dropdown:

```text theme={null}
Mainnet (default): https://api.mainnet.kuru.io
Testnet: https://api.testnet.kuru.io
```

It exposes finalized exchange data under `/api/v1`. Catalog resources use a
`feedEpoch: null` envelope because they are not WebSocket replay cuts. Market
and user datasets return the committed `feedEpoch` and the corresponding
`marketSeq` or `globalUserSeq` when a replay cursor is available.

> [card] [Markets](https://docs.kuru.io/api/data-source/reference/markets.md)
>
> Browse spot markets and trailing 24-hour summaries.

> [card] [Market details](https://docs.kuru.io/api/data-source/reference/market.md)
>
> Read one market's tokens and trading configuration.

> [card] [Market trades](https://docs.kuru.io/api/data-source/reference/market-trades.md)
>
> Read finalized fills and obtain the market WebSocket join cursor.

> [card] [Tokens](https://docs.kuru.io/api/data-source/reference/tokens.md)
>
> Browse supported token metadata.

> [card] [Token details](https://docs.kuru.io/api/data-source/reference/token.md)
>
> Read one supported token.

> [card] [Candles](https://docs.kuru.io/api/data-source/reference/candles.md)
>
> Query historical OHLCV candles.

> [card] [Resolve user](https://docs.kuru.io/api/data-source/reference/resolve-user.md)
>
> Resolve a wallet address to its Kuru user ID.

> [card] [User orders](https://docs.kuru.io/api/data-source/reference/user-orders.md)
>
> Read open orders or find orders by client order ID.

> [card] [User balances](https://docs.kuru.io/api/data-source/reference/user-balances.md)
>
> Read all finalized balances or select one token.

> [card] [User trades](https://docs.kuru.io/api/data-source/reference/user-trades.md)
>
> Read finalized maker and taker trades with fees and PnL.

> [card] [Order events](https://docs.kuru.io/api/data-source/reference/order-events.md)
>
> Read order creation, complete maker fills, cancellation, and RAB reduction history.

> [card] [User fee tier](https://docs.kuru.io/api/data-source/reference/user-fee-tier.md)
>
> Read assigned maker and taker fee rates, with exchange defaults when no active assignment exists.

> [card] [Account value and PnL snapshots](https://docs.kuru.io/api/data-source/reference/account-value-snapshots.md)
>
> Read hourly history and the latest indexed account value and PnL in USDC.

Fee tiers and account-value snapshots return `feedEpoch` as a decimal string
(or `null` before initialization), without a replay sequence. An epoch of `"0"`
is valid for a fresh feed. These endpoints are not WebSocket replay bootstraps.

## REST to WebSocket handoff

For market trades, pair `feedEpoch` with `marketSeq` and subscribe to the
matching finalized market stream. For user orders, balances, or trades, pair
`feedEpoch` with `globalUserSeq` and subscribe to the matching finalized user
stream. Install the REST data first, then request replay from that exact cursor.

Both cursor fields may be `null` before the current feed epoch has materialized
that scope. In that case the response remains valid finalized data, but it is
not a WebSocket replay bootstrap.

## Response envelopes

Catalog collections return:

```json theme={null}
{"feedEpoch":null,"data":[],"pagination":{"nextCursor":null}}
```

Catalog resources return:

```json theme={null}
{"feedEpoch":null,"data":{}}
```

Candles return `t`, `o`, `h`, `l`, `c`, and `v` arrays at the top level, alongside
`feedEpoch` and `marketSeq`. See [Get candles](https://docs.kuru.io/api/data-source/reference/candles.md)
for units and progress semantics.

Errors include a request ID for support and tracing:

```json theme={null}
{
  "feedEpoch": null,
  "error": {"code": "BadRequest", "message": "invalid request"},
  "requestId": "01J..."
}
```


This documentation is built and hosted on [Mintlify](https://mintlify.com), a developer documentation platform.