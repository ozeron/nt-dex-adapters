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

# Accounts

> How your wallet, trading balance, and orders fit together.

A Kuru account keeps track of your trading balances, open orders, and liquidity positions. Your wallet controls the account and authorizes actions such as depositing, trading, and withdrawing.

## Wallet balance and trading balance

Assets in your wallet are separate from assets deposited into Kuru. Depositing moves assets into the exchange's smart contracts and credits your trading account. Withdrawing moves available assets out of the exchange.

Your account balance can be used across markets that accept the same asset. You do not need a separate deposit for every order book.

## Available and committed funds

Some of your balance may be committed to open orders or passive liquidity. Only available funds can be used for a new action or withdrawn.

For example, a buy order reserves the asset you are spending. Canceling its unfilled remainder releases that reservation. See [Balances and Open Orders](https://docs.kuru.io/accounts/balances-and-reservations.md).

## Separating strategies

[Subaccounts](https://docs.kuru.io/accounts/subaccounts.md) let you maintain separate balances and orders under one owner. This can help you keep the funds used by one strategy separate from another.

## Letting a bot trade

You can give another wallet permission to act for your account. This is useful for a trading bot or an application that signs trading actions on your behalf.

Permissions determine what that wallet can do. Read [Trading Permissions](https://docs.kuru.io/accounts/signers-and-permissions.md) before granting access.

To begin funding an account, see [Deposits and Withdrawals](https://docs.kuru.io/accounts/deposits-and-withdrawals.md).


This documentation is built and hosted on [Mintlify](https://mintlify.com), a developer documentation platform.