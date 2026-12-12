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

# Spot Trading

> Understand markets, prices, and buying and selling tokens.

Spot trading exchanges the assets themselves. Buying WETH on the WETH/USDC market spends USDC and adds WETH to your balance. Selling WETH does the reverse.

## Markets and prices

Each market pairs two assets. In WETH/USDC, WETH is the asset being bought or sold, and USDC is the asset used to price and pay for it.

A price of 2,500 means one WETH costs 2,500 USDC. Buying 0.1 WETH at that price costs 250 USDC before fees.

## The order book

The order book contains buy and sell orders at different prices. Buy orders specify what buyers are willing to pay; sell orders specify what sellers are willing to accept.

A trade occurs when an incoming order can match available liquidity at an acceptable price. An order can fill immediately, fill partially, or remain open waiting for another trader. Its behavior depends on its price, the available liquidity, and the order type you select.

## Choosing your price

A limit order sets the highest price you will pay when buying or the lowest price you will accept when selling.

For example, a limit order to buy WETH at 2,500 USDC can execute at 2,500 or lower. It will not buy at 2,510. Any unfilled amount can remain on the order book, depending on the order's settings.

Other settings let you require immediate execution or ensure your order only adds liquidity. See [Order Types](https://docs.kuru.io/matching-engine/order-types.md).

## Funds committed to orders

Open orders reserve the funds needed to execute them. Those funds are unavailable for another order or withdrawal while reserved.

When an order fills, the corresponding funds are exchanged. Canceling its unfilled portion makes the remaining reserved funds available again.

Continue to [Accounts](https://docs.kuru.io/accounts/overview.md) for funding and balances, or [How Orders Match](https://docs.kuru.io/matching-engine/overview.md) for execution rules.


This documentation is built and hosted on [Mintlify](https://mintlify.com), a developer documentation platform.