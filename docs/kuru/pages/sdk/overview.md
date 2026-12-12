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

# Developer Overview

> Choose a starting point for building on Kuru.

Use these guides to implement the concepts described in the [general docs](https://docs.kuru.io/introduction/spot.md). The TypeScript SDK builds contract calls, prepares signatures, submits supported Relay requests, and decodes onchain events.

## Start here

> [card] [First trade](https://docs.kuru.io/sdk/quickstart.md)
>
> Configure a client, fund an account, place an order, and cancel it.

> [card] [Delegated trading](https://docs.kuru.io/sdk/relay-onboarding.md)
>
> Authorize a secondary signer and connect it to Relay.

> [card] [Market and account data](https://docs.kuru.io/sdk/data.md)
>
> Choose REST reads and WebSocket subscriptions.

> [card] [Contract architecture](https://docs.kuru.io/contracts/overview.md)
>
> Understand custody, execution, and signed-action boundaries.

## SDK responsibilities

The SDK accepts caller-provided viem public and wallet clients. `kuru.account` handles account operations; `kuru.spot` handles market operations. Lower-level request builders support applications that separate construction, signing, and submission.

Your application owns transaction confirmation, order reconciliation, nonce allocation, and strategy decisions. A returned transaction hash is not a confirmed order.

## Advanced integrations

Use the [method reference](https://docs.kuru.io/sdk/method-reference.md) for callable SDK surfaces, [contract reference](https://docs.kuru.io/contracts/overview.md) for direct calls, and [indexing guide](https://docs.kuru.io/indexing/overview.md) if you need to reconstruct state yourself.

Package compatibility and the distinction between the published release and the reviewed release are covered in [Installation](https://docs.kuru.io/sdk/installation.md).


This documentation is built and hosted on [Mintlify](https://mintlify.com), a developer documentation platform.