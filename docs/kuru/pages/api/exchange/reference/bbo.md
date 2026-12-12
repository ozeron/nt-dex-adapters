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

# Get best bid and offer

> Read the top of book from a retained projection view.

**symbol** `string` *required*

Configured market symbol. Matching is case-insensitive.

**state** `string` (default: finalized)

`proposed`, `voted`, or `finalized`. Short forms `p`, `v`, and `f` are also
accepted.

**feedEpoch** `integer` *required*

Epoch namespace for `market_seq` and `global_seq`.

**data** `object` *required*

Top-of-book snapshot.

**symbol** `string` *required*

Requested market symbol.

**market\_id** `string` *required*

Lowercase market contract address resolved from `symbol`.

**state** `string` *required*

Requested state.

**served\_view** `string` *required*

Projection view that served the request.

**market\_seq** `integer` *required*

Market sequence represented by the response.

**global\_seq** `integer` *required*

Global sequence represented by the response.

**bid** `object | null` *required*

Best bid, or `null` when the bid side is empty. A populated side contains
native pp `price` and native size-precision `total_base` integer strings.

**ask** `object | null` *required*

Best ask, or `null` when the ask side is empty. A populated side contains
native pp `price` and native size-precision `total_base` integer strings.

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
    "bid": null,
    "ask": null
  }
}
```


## OpenAPI

````yaml api/exchange/openapi.yaml GET /api/bbo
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
  /api/bbo:
    get:
      summary: Get best bid and offer
      operationId: getBbo
      parameters:
        - name: symbol
          in: query
          required: true
          schema:
            type: string
            example: WETHUSDC
        - name: state
          in: query
          schema:
            type: string
            default: finalized
      responses:
        '200':
          description: Best bid and offer

````

This documentation is built and hosted on [Mintlify](https://mintlify.com), a developer documentation platform.