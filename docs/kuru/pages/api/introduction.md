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

# API Overview

> Reference for Kuru Exchange, Data Source, and Relay APIs.

The REST playground defaults to **Monad mainnet**. Select testnet in its server dropdown before testing there. Use the corresponding [mainnet deployment](https://docs.kuru.io/deployments/mainnet.md) or [testnet deployment](https://docs.kuru.io/deployments/testnet.md) addresses, chain ID, wallet signatures, and JWT. Changing the server does not transform values already entered into a request. Response examples illustrate the schema. Use addresses and account IDs from your selected network, and use cursors from actual responses.

Use Relay to submit signed actions, Data Source for catalogs and finalized history, and Exchange Gateway for current projections and live updates.

* [Submitting trades](https://docs.kuru.io/sdk/relay-onboarding.md): account permission, authentication, signing, and Relay submission.
* [Reading market data](https://docs.kuru.io/api/market-data.md): markets, charts, trade history, and live books.
* [Following account activity](https://docs.kuru.io/api/account-activity.md): balances, orders, and fills.

## Service endpoints

Kuru exposes these API surfaces on both networks:

| Surface | Mainnet | Testnet |
| - | - | - |
| Relay REST | `https://relay.mainnet.kuru.io` | `https://relay.testnet.kuru.io` |
| Relay WebSocket | `wss://relay.mainnet.kuru.io/relay/ws` | `wss://relay.testnet.kuru.io/relay/ws` |
| Data Source REST | `https://api.mainnet.kuru.io` | `https://api.testnet.kuru.io` |
| Exchange Gateway REST | `https://gateway.mainnet.kuru.io` | `https://gateway.testnet.kuru.io` |
| Exchange Gateway WebSocket | `wss://gateway.mainnet.kuru.io/ws` | `wss://gateway.testnet.kuru.io/ws` |

The Data Source API returns finalized indexed data. Replay-capable endpoints
include a `feedEpoch` and market or user sequence for continuing on the matching
Exchange Gateway WebSocket stream. Catalog responses do not provide replay cursors.
Exchange Gateway REST exposes the current retained projection views directly. Relay APIs separately handle authenticated
submission and delivery of signed trading-wallet actions.

For direct onchain integration, use the [TypeScript SDK](https://docs.kuru.io/sdk/overview.md) or [Contract Reference](https://docs.kuru.io/contracts/overview.md). For SDK-backed sponsored submissions, use [Trading-wallet signing](https://docs.kuru.io/sdk/trading-wallet.md) and [Relay](https://docs.kuru.io/sdk/relay.md).


This documentation is built and hosted on [Mintlify](https://mintlify.com), a developer documentation platform.