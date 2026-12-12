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

# One Click Trading

> Trade with a passkey wallet without approving every order in your main wallet.

One Click Trading lets you place and cancel orders without signing a wallet transaction in your main wallet each time. It uses a passkey wallet powered by [Mera](https://www.category.xyz/blogs/mera-crypto-onboarding-with-only-a-passkey-on-any-network), developed by Category Labs.

## How it works

When you enable One Click Trading:

1. **Create a passkey wallet.** Kuru creates a Mera wallet secured by your device's passkey. You can use Face ID, Touch ID, or your device PIN to unlock it, depending on your device.
2. **Authorize trading.** Your main wallet grants the passkey wallet trading permission for seven days.
3. **Set up trading access.** Kuru configures a trading API key for the passkey wallet, which acts as an authorized signer for your account.
4. **Trade with one click.** Place and cancel orders without manually approving each transaction in your main wallet.

## Permissions and security

* **Trading only:** The passkey wallet can trade on your behalf, but cannot withdraw funds.
* **Seven-day authorization:** The trading permission expires after seven days. Renew it to keep using One Click Trading.
* **Main-wallet control:** Your main wallet retains ownership of the account and can revoke the passkey wallet's trading permission.

Trading permission can still change the value and composition of your holdings. For the full permission scope and revocation behavior, see [Trading Permissions](https://docs.kuru.io/accounts/signers-and-permissions.md).


This documentation is built and hosted on [Mintlify](https://mintlify.com), a developer documentation platform.