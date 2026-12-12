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

# Reading Market Data

> Load markets, charts, trades, and a live order book.

Use Data Source REST for catalogs and historical data. Use Exchange Gateway for the current book and live streams. [API Overview](https://docs.kuru.io/api/introduction.md) lists the service endpoints.

## Markets and charts

Load the [market catalog](https://docs.kuru.io/api/data-source/reference/markets.md), then the selected [market's metadata](https://docs.kuru.io/api/data-source/reference/market.md). Keep its precision and token-decimal settings with your application state.

Use [candles](https://docs.kuru.io/api/data-source/reference/candles.md) for historical OHLCV. Use [market trades](https://docs.kuru.io/api/data-source/reference/market-trades.md) for individual executions. Catalog responses do not provide a WebSocket replay cut.

### Select markets for your network

Query `GET /api/v1/markets?status=active` on the selected network to discover
enabled, active markets. Follow `pagination.nextCursor` to retrieve additional
pages. Use each result's `marketAddress`, `pricePrecision`, and `sizePrecision`;
do not reuse market addresses across networks.

## Order book

Subscribe to finalized `l2Delta@f` for the chosen market without a replay cursor. The Gateway first supplies an authoritative L2 snapshot, then deltas. Install the snapshot before applying updates.

Do not bootstrap this stream by guessing a cursor from an unrelated REST response. The [L2 delta reference](https://docs.kuru.io/api/exchange/websocket-reference/l2-delta.md) owns its exact snapshot and update rules.

For a simpler display that replaces the whole book periodically, use [L2 book snapshots](https://docs.kuru.io/api/exchange/websocket-reference/l2-book.md).

## Trade history into live trades

Load market trades from Data Source. When both `feedEpoch` and `marketSeq` are present, install the REST result and request replay after that cut on the matching finalized market stream.

Keep the epoch with the sequence. A null cursor cannot serve as a replay bootstrap. Follow the endpoint's semantics rather than treating a null value as zero.

## Reconnects and gaps

Persist a cursor only after applying its data. Validate predecessor links, not arithmetic sequence adjacency. On `resync`, discard the affected derived state and bootstrap as instructed. On `resub`, recreate the removed subscription using the last durably applied cursor where supported.

See [WebSocket API](https://docs.kuru.io/api/exchange/websocket.md) for control messages and binary envelopes. Decoder package availability is documented in [SDK Installation](https://docs.kuru.io/sdk/installation.md).


This documentation is built and hosted on [Mintlify](https://mintlify.com), a developer documentation platform.