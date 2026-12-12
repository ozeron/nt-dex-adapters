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

# Get token details

> Read metadata for one supported token.

**tokenAddress** `string` *required*

Lowercase 20-byte token contract address.

**feedEpoch** `null` *required*

Token metadata is not an Exchange Gateway replay cut.

**data** `object` *required*

The complete token metadata object documented by
[List tokens](https://docs.kuru.io/api/data-source/reference/tokens.md).

```json 200 theme={null}
{
  "feedEpoch": null,
  "data": {
    "tokenAddress": "0xb711d972876ae19481ffd1ab2047b8e5e31bee5f",
    "name": "Kuru Test WETH",
    "symbol": "WETH",
    "decimals": 18,
    "logoUrl": null,
    "description": null,
    "websiteUrl": null,
    "verified": false,
    "contractRenounced": false,
    "isErc20": true,
    "isMintable": true,
    "isStrict": false,
    "firstPoolAddress": null
  }
}
```


## OpenAPI

````yaml api/data-source/openapi.yaml GET /api/v1/tokens/{tokenAddress}
openapi: 3.1.0
info:
  title: Kuru Data Source API
  version: 1.0.0
servers:
  - url: https://api.mainnet.kuru.io
    description: Monad mainnet (default)
  - url: https://api.testnet.kuru.io
    description: Monad testnet
security: []
paths:
  /api/v1/tokens/{tokenAddress}:
    get:
      summary: Get token
      operationId: getToken
      parameters:
        - name: tokenAddress
          in: path
          required: true
          schema:
            type: string
            example: '0x754704bc059f8c67012fed69bc8a327a5aafb603'
      responses:
        '200':
          description: Token details

````

This documentation is built and hosted on [Mintlify](https://mintlify.com), a developer documentation platform.