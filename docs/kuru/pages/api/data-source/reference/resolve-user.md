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

# Resolve user address

> Resolve a wallet address to its numeric Kuru user ID.

**userAddress** `string` *required*

Lowercase 20-byte wallet address.

A valid address that has not been registered returns `userId: null`. A malformed
address returns `400 BadRequest`.

```json 200 theme={null}
{
  "feedEpoch": null,
  "data": {
    "userAddress": "0xfa0fff2fefdcb57c1a14d9e357feca7d999f2d1e",
    "userId": "2"
  }
}
```


## OpenAPI

````yaml api/data-source/openapi.yaml GET /api/v1/users/by-address/{userAddress}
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
  /api/v1/users/by-address/{userAddress}:
    get:
      summary: Resolve user
      operationId: resolveUser
      parameters:
        - name: userAddress
          in: path
          required: true
          schema:
            type: string
      responses:
        '200':
          description: User mapping

````

This documentation is built and hosted on [Mintlify](https://mintlify.com), a developer documentation platform.