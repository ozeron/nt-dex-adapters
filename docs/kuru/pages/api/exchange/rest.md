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

# Exchange Gateway REST API

> Current projected books, balances, and open orders.

The REST method playground defaults to mainnet and offers testnet in its server dropdown:

```text theme={null}
Mainnet (default): https://gateway.mainnet.kuru.io
Testnet: https://gateway.testnet.kuru.io
```

It exposes the latest retained proposed, voted, and finalized projections.
Market history and candles are served by the
[Data Source REST API](https://docs.kuru.io/api/data-source.md).

> [card] [L2 order book](https://docs.kuru.io/api/exchange/reference/l2-book.md)
>
> Read a bounded finalized order-book snapshot.

> [card] [Best bid and offer](https://docs.kuru.io/api/exchange/reference/bbo.md)
>
> Read the current top of book.

> [card] [User balances](https://docs.kuru.io/api/exchange/reference/user-balances.md)
>
> Read all current spot balances in the retained snapshot.

> [card] [User open orders](https://docs.kuru.io/api/exchange/reference/user-orders.md)
>
> Read a user's current open-order snapshot.

## Projection states

`/api/depth`, `/api/bbo`, and the user snapshot routes accept `proposed`,
`voted`, or `finalized`. Short forms `p`, `v`, and `f` are also accepted.

## Numeric units

* Addresses are lowercase `0x`-prefixed 20-byte values.
* User IDs are unsigned decimal path values.
* Book sequence cursors are JSON integers.
* Book prices are native pp integer strings; sizes are native sp integer strings.
* Order prices are signed native pp integer strings; sizes remain native market size-precision integers.
* Base sizes use the market's native `sizePrecision` domain.
* Token balances use the token's native decimal domain.
* Percentage fields are decimal ratios: `"0.01"` means one percent.

Never parse these quantities through binary floating point.

User orders and balances are bounded snapshots rather than paginated
collections. Each returns at most 2,000 entries and sets `truncated` when
additional entries were omitted.

## Errors

Errors use one envelope:

```json theme={null}
{
  "feedEpoch": 7,
  "error": {
    "code": "BadRequest",
    "message": "limit must be between 1 and 500"
  }
}
```

Stable codes are `BadRequest`, `NotFound`, `Unsupported`, `RateLimited`, and
`Internal`.


This documentation is built and hosted on [Mintlify](https://mintlify.com), a developer documentation platform.