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

# Getting Started

> Mainnet and testnet access, and what you need before your first trade.

Kuru is deployed on Monad mainnet and testnet. The public Spot V2 frontend is live for trading, including [One Click Trading](https://docs.kuru.io/accounts/one-click-trading.md). Developers can also integrate through the APIs and SDK. The interactive REST playground defaults to **mainnet**, where signed writes may submit real transactions; switch it to testnet before experimenting.

You can explore [Spot Trading](https://docs.kuru.io/introduction/spot.md), [Order Types](https://docs.kuru.io/matching-engine/order-types.md), and [Accounts](https://docs.kuru.io/accounts/overview.md) before setting up an integration.

## Choose a network

Use the [mainnet deployment](https://docs.kuru.io/deployments/mainnet.md) and live market catalog for production integrations. Use [testnet setup](https://docs.kuru.io/deployments/setup.md) and [testnet deployments](https://docs.kuru.io/deployments/testnet.md) for rehearsal. Keep contract addresses, chain IDs, assets, JWTs, and signatures on the same network.

## Preparing for testnet

You will need a dedicated test wallet, testnet MON for transactions you submit yourself, and Kuru test assets for the market you want to trade. Testnet tokens are not the production versions of those assets.

The [testnet setup guide](https://docs.kuru.io/deployments/setup.md) identifies the network, deployment, and funding prerequisites. The current deployment uses admin-mintable test tokens and has no public token faucet. Confirm token access with your Kuru integration contact before starting the tutorial.

## Your first integration

Developers can follow [First Trade](https://docs.kuru.io/sdk/quickstart.md) to deposit assets, place a limit order, check the result, and cancel its unfilled remainder. The tutorial uses testnet; switch to mainnet configuration only when you intend to trade production assets.

For a bot or application that uses a separate trading signer and sponsored gas, continue with [Delegated Trading with Relay](https://docs.kuru.io/sdk/relay-onboarding.md).

## Before placing an order

Understand which asset you are buying or selling, how much of your balance the order needs, and what happens if it fills only partially. [Balances and Open Orders](https://docs.kuru.io/accounts/balances-and-reservations.md) walks through an example.


This documentation is built and hosted on [Mintlify](https://mintlify.com), a developer documentation platform.