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

# Testnet Setup

> Prepare a wallet, test assets, and the right integration versions.

Use Monad testnet, chain ID `10143`, with a dedicated test wallet. The [deployment reference](https://docs.kuru.io/deployments/testnet.md) contains the current AccountCore, market, token, and wallet addresses.

## Fund your wallet

You need testnet MON for transactions you submit yourself and the test assets used by your chosen market. The current deployment uses admin-mintable dummy ERC-20s and has no public token faucet. Request those assets from your Kuru integration contact.

## Choose your route

For a first contract integration, install the [reviewed SDK release](https://docs.kuru.io/sdk/installation.md) and follow [First Trade](https://docs.kuru.io/sdk/quickstart.md). Direct transactions do not require a hosted Relay login.

For sponsored trading, follow [Delegated Trading with Relay](https://docs.kuru.io/sdk/relay-onboarding.md).

For frontend data, start with [Reading Market Data](https://docs.kuru.io/api/market-data.md) and [Account Activity](https://docs.kuru.io/api/account-activity.md).

## Before sending a transaction

Check the chain ID, target proxy, token decimals, market precision, and current market state. Read available funds and live permissions. Await successful receipts, then reconcile the resulting balance and order state.


This documentation is built and hosted on [Mintlify](https://mintlify.com), a developer documentation platform.