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

# Get L2 order book

> Read a bounded order-book snapshot from a retained projection view.

Returns bids from highest to lowest price and asks from lowest to highest price.

**symbol** `string` *required*

Configured market symbol. Matching is case-insensitive.

**levels** `integer` (default: 20)

Number of levels per side, from `1` through `200`.

**state** `string` (default: finalized)

`proposed`, `voted`, or `finalized`. Short forms `p`, `v`, and `f` are also
accepted.

**feedEpoch** `integer` *required*

Epoch namespace for `market_seq` and `global_seq`.

**data** `object` *required*

Bounded L2 snapshot.

**symbol** `string` *required*

Requested market symbol.

**market\_id** `string` *required*

Lowercase market contract address resolved from `symbol`.

**state** `string` *required*

Requested state.

**served\_view** `string` *required*

Projection view that served the request.

**market\_seq** `integer` *required*

Market sequence represented by the snapshot.

**global\_seq** `integer` *required*

Global sequence represented by the snapshot.

**bids** `array` *required*

Bid levels ordered by descending price. Each level contains native pp
`price` and native size-precision `total_base` integer strings.

**asks** `array` *required*

Ask levels ordered by ascending price. Each level contains native pp
`price` and native size-precision `total_base` integer strings.

```json 200 theme={null}
{
  "feedEpoch": 0,
  "data": {
    "symbol": "WETHUSDC",
    "market_id": "0x8121ee960066e4344a213f9ac7502395502aee7a",
    "state": "finalized",
    "served_view": "finalized",
    "market_seq": 0,
    "global_seq": 20001,
    "bids": [],
    "asks": []
  }
}
```


## OpenAPI

````yaml api/exchange/openapi.yaml GET /api/depth
openapi: 3.1.0
info:
  title: Kuru Exchange Gateway API
  version: 1.0.0
servers:
  - url: https://gateway.mainnet.kuru.io
    description: Monad mainnet (default)
  - url: https://gateway.testnet.kuru.io
    description: Monad testnet
security: []
paths:
  /api/depth:
    get:
      summary: Get L2 book
      operationId: getDepth
      parameters:
        - name: symbol
          in: query
          required: true
          schema:
            type: string
            example: WETHUSDC
        - name: levels
          in: query
          schema:
            type: integer
            default: 20
        - name: state
          in: query
          schema:
            type: string
            default: finalized
      responses:
        '200':
          description: L2 book

````

This documentation is built and hosted on [Mintlify](https://mintlify.com), a developer documentation platform.