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

# Balances and Open Orders

> Understand which funds are available, reserved, or committed to liquidity.

Depositing assets increases your available trading balance. Placing an order or providing passive liquidity commits some of that balance until the action is completed or unwound.

| Balance category | What it means | Available to withdraw? |
| - | - | - |
| Available | Funds that are not committed to orders or liquidity | Subject to withdrawal capacity and checks |
| Reserved for orders | Funds backing the unfilled portion of open orders | After the reservation is released |
| Passive liquidity | Inventory committed to a liquidity position | After removing it from the position |

## What an order reserves

A sell order reserves the asset being sold. A buy order reserves the payment asset and the maker-fee allowance needed if it fills.

The reservation prevents the same funds from backing multiple orders. It does not mean the trade has already happened.

## A partial-fill example

Suppose you deposit 1,000 USDC and place a resting order to buy 0.2 WETH at 2,500 USDC. For this example, assume no fees.

| Step | Available USDC | Reserved USDC | WETH received |
| - | -: | -: | -: |
| Deposit | 1,000 | 0 | 0 |
| Place the order | 500 | 500 | 0 |
| 0.1 WETH fills | 500 | 250 | 0.1 |
| Cancel the remainder | 750 | 0 | 0.1 |

With fees, the reservation and final balance also reflect the applicable charge. See [Fees](https://docs.kuru.io/matching-engine/fees.md).

## Passive liquidity is separate

Providing passive liquidity moves assets out of available balance into a position. That inventory is not an open-order reservation. It can change composition as traders buy and sell against the position.

A balance display that adds only available and reserved funds does not include passive-position inventory. Index [passive-band events](https://docs.kuru.io/matching-engine/passive-liquidity.md) separately when reconciling market-wide liquidity.

For integration details, use [Accounts and Funding](https://docs.kuru.io/sdk/accounts.md) and the [balance API](https://docs.kuru.io/api/data-source/reference/user-balances.md).


This documentation is built and hosted on [Mintlify](https://mintlify.com), a developer documentation platform.