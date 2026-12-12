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

# WithdrawalLimiter

> Capacity, price validation, and owner-approved payouts.

AccountCore owns balances and payouts. Its bound WithdrawalLimiter owns ordinary global USD capacity and token price-source reads. Every payout is synchronous and all-or-nothing.

## Ordinary capacity

Withdrawals consume the oldest unexpired deposit credit first, then a capped allowance that accrues per second. Credit expires after 24 hours and is consumed once. Deposits do not refill the allowance; trades, fees, internal transfers, and unsolicited token transfers create no credit.

`capacityUsd18` and `ratePerSecondUsd18` are configuration units. Flow valuation and the available bucket use USD36. Convert configuration to USD36 by multiplying by `1e18`. A configuration update first accrues under the old settings, then clamps to the new capacity; raising capacity grants no new credit.

## Prices and custody

Each supported token has a configured price source. Deposits and ordinary or approved withdrawals require a positive, fresh, nonfuture price. Mainnet uses the [mainnet price-source bindings](https://docs.kuru.io/deployments/mainnet.md#price-sources), including Chainlink feeds for MON, USDC, WETH, and cbBTC and Kuru-published references for the other assets. Testnet uses [Kraken-backed ManualPriceSource contracts](https://docs.kuru.io/deployments/testnet.md#price-sources) with a 300-second maximum age. A source's existence does not prove its latest quote is currently usable.

Standard nonrebasing assets with exact custody receipts and debits are supported. Pricing and token amount precision are distinct; deposits round down and withdrawals round up when valuation must discard precision. Native MON uses the zero-address sentinel.

Global or token withdrawal freezes block ordinary and approved payouts. Protocol pause also blocks deposits. Time continues passing during a freeze or pause; resuming grants no additional credit.

## Previews

`previewWithdrawal` reports valuation and capacity at the read state. It does not check every caller permission, reserve funds, reserve capacity, guarantee the recipient transfer, or guarantee the eventual transaction will succeed. Query free balance and permissions separately and simulate the exact payout.

## Authority-approved payout

The root owner signs `ApprovedWithdrawal(address account,address token,address recipient,uint256 amount,uint256 nonce,uint256 deadline,uint64 authorityEpoch)` using AccountCore's version-1 domain. Here `account` is the root owner address. A delegate cannot substitute its signature for the owner's signature.

The dedicated authority submits `fulfillApprovedWithdrawal`. The payout bypasses deposit credit and drip consumption, but preserves pricing, free-balance, freeze, pause, nonce, deadline, and transfer checks. Children must transfer funds to the root first. The approved-withdrawal nonce and authority epoch are separate from trading authorization epochs.

See the [source specification](https://github.com/Kuru-Labs/kuru-contracts-perps/blob/42ef525/docs/Withdrawals.md) for exact arithmetic and source validation. The [mainnet](https://docs.kuru.io/deployments/mainnet.md) and [testnet](https://docs.kuru.io/deployments/testnet.md) deployment pages identify their respective limiters; do not assume a documented configuration value is live capacity.


This documentation is built and hosted on [Mintlify](https://mintlify.com), a developer documentation platform.