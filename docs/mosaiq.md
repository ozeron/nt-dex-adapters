# Mosaiq execution on NautilusTrader RC9

Use **one execution client per Mosaiq account**. Keep the existing Lighter and Hyperliquid public data clients and their native instrument IDs. Send both venues' orders through the same broker client when they share collateral. Two execution clients representing the same account would each see the full USDC balance and independently spend the same write budget.

The Rust crate targets NautilusTrader 0.68.0. It is experimental. Loopback tests use synthetic messages. The recorder in `bins/node` stays data-only. The execution client does not subscribe to Mosaiq's paid market-data feeds.

## Testing without live orders

The [Mosaiq API documentation](https://docs.mosaiq.broker/) lists a production API. As of December 15, 2026, we found no published broker testnet. Native venue testnets cannot verify Mosaiq's routing, account permissions or reconciliation.

### Paper execution on public data

Run either command without any credentials. The last argument sets the sample length in seconds, from 1 to 600, with a default of 15.

```sh
cargo run --locked -p nt-dex-mosaiq --example paper -- lighter 15
env -u HYPERLIQUID_PK cargo run --locked -p nt-dex-mosaiq --example paper -- hyperliquid 15
```

Each process loads one native BTC perp, subscribes to public quotes and trades, and registers only a local simulator with a private Nautilus execution engine. The Hyperliquid example refuses to start with `HYPERLIQUID_PK` set because its native data client can load that credential. The example never connects to Mosaiq. It buys 0.001 BTC on paper with an IOC at the ask, posts a bid for the same size, increases the bid by one lot and cancels any remaining bid at the end. It prints feed counts, cached order states, filled sizes and simulated commissions. A quiet sample with no trades or no quote updates fails the feed check.

For custom inputs use `nt_dex_mosaiq::paper::PaperSession` in a standalone process. Feed it native `QuoteTick` and `TradeTick` events using `on_quote` and `on_trade`. Call `submit`, `modify` and `cancel` for local execution. Read cached state with `order`. Use the instrument's full size precision and synchronize the host clock with venue time.

- New orders and changes need a valid quote received within two seconds by default. IOC limits consume only the displayed opposite top size and cancel the remainder. Each new quote refreshes available size.
- Post-only GTC orders reject crossing prices. A maker fill requires an opposing trade strictly through the limit with both exchange and receive times after placement or modification. One print's volume is shared in price and time order. Amending loses queue priority. A quote move or a trade at the limit gives no fill.
- `PaperConfig::vanilla` uses published tier 0 maker and taker rates in bps, 0.40 and 2.80 for Lighter and 0.96 and 3.20 for Hyperliquid. Override these for your fee tier. Each session starts with a separate simulated 1,200-unit minute budget and a 20-unit cancel reserve.

Use the results to check order handling and fee arithmetic. The simulator omits market and reduce-only orders, broker margin, shared account usage, network latency, external queue position, internal crosses and funding. Paper fills cannot establish live execution quality or profitability.

### Read-only production account check

Provision a dedicated Mosaiq `read_only` key and its wallet or subaccount address through your secret manager as `MOSAIQ_READ_ONLY_API_KEY` and `MOSAIQ_USER`. The test ignores generic trading keys. It cannot verify the permissions of a key supplied in the read-only variable.

```sh
cargo test --locked -p nt-dex-mosaiq --lib readonly::production_read_only -- --ignored --exact --nocapture
```

This opt-in test discovers supported core perp routes from the account catalog, reads positions, open orders and the last 24 hours of fills, and checks startup snapshots on the private user socket. It verifies account identity and the USDC account report, prints counts and disconnects. The run times out after 90 seconds. An exposure on an unsupported route can fail reconciliation. It never opens the write socket or calls the trading-only rate limit endpoint. It does not test write permissions, sustained streaming or recovery after a disconnect.

Run `cargo test --locked -p nt-dex-mosaiq` for offline coverage of both paths, including a loopback server that checks the exact requested endpoints and rejects account mismatches.

## Wiring

Enable the `node` feature of `nautilus-live` in the trading application and register the factory there. For each perp, load the native instrument and cross-check the exact row under `assetData.universe[].venues[]` in [clearinghouse state](https://docs.mosaiq.broker/api/clearinghouse-state). The decimals below illustrate the shape of the configuration. Verify them and the venue symbols against the account's current catalog. Include every market with existing orders, fills in the reconciliation window or positions.

```rust
use nautilus_live::{builder::LiveNodeBuilder, config::RoutingConfig};
use nautilus_model::identifiers::{AccountId, InstrumentId};
use nt_dex_mosaiq::{MosaiqExecutionClientConfig, MosaiqExecutionClientFactory, Route};

fn route_execution(builder: LiveNodeBuilder) -> anyhow::Result<LiveNodeBuilder> {
    let routes = vec![
        Route {
            instrument_id: InstrumentId::from("BTC-PERP.LIGHTER"),
            venue: "lighter".into(),
            asset: "BTC".into(),
            venue_symbol: "BTC".into(),
            price_precision: 1,
            size_precision: 5,
        },
        Route {
            instrument_id: InstrumentId::from("BTC-USD-PERP.HYPERLIQUID"),
            venue: "hyperliquid".into(),
            asset: "BTC".into(),
            venue_symbol: "BTC".into(),
            price_precision: 1,
            size_precision: 5,
        },
    ];
    let config = MosaiqExecutionClientConfig::new(
        AccountId::from("MOSAIQ-001"),
        std::env::var("MOSAIQ_USER")?,
        std::env::var("MOSAIQ_API_KEY")?,
        routes,
    );
    builder.add_exec_client_with_routing(
        Some("MOSAIQ".into()),
        Box::new(MosaiqExecutionClientFactory),
        Box::new(config),
        RoutingConfig {
            default: false,
            venues: Some(vec!["LIGHTER".into(), "HYPERLIQUID".into()]),
        },
    )
}
```

The example keeps `writes_enabled = false`. Use a read-only key for observation and a dedicated account with no unrelated trading. The API key must belong to the configured wallet or subaccount. The client sends the bearer token in authenticated headers to fixed production origins. It never needs a venue signing key. Keep the wallet, account ID, trader ID and client ID stable across restarts.

Explicit venue routes apply to **all orders on those venues**. For a side-by-side comparison, run isolated nodes or route explicitly by client ID, with distinct accounts and separate risk budgets. Keep the same native instrument, synchronized public data and strategy inputs in both runs. Do not send duplicate live orders as a benchmark.

## What Nautilus sees

| Operation | Mosaiq mapping | Constraint |
| --- | --- | --- |
| Account | One margin account, net position per native instrument | USDC cash balance, withdrawable free cash, account-wide initial and maintenance margin. The broker owns pooled risk calculations. |
| Place | One `place` item on the [write socket](https://docs.mosaiq.broker/api/exchange-websocket) | Post-only GTC becomes `Alo`. Plain IOC becomes `Ioc`. Lighter can expire a resting order after 30 days. |
| Market | Bounded immediate execution | Requires explicit `market_slippage` as a fraction in (0, 0.5]. An unfilled remainder cannot rest. |
| Modify | Same public client order ID and side, both price and size | After 0.3 filled on an order with new total 1.0, send 0.7 on Hyperliquid and 1.0 on Lighter. Concurrent fills can change the eventual Hyperliquid total. |
| Cancel | Single `cancel` targeting the original public client order ID | Batch and strategy-scoped cancel-all fan out over individual orders. Cancel-all uses cached open and in-flight orders. No account-wide mass cancel. |
| Acknowledgement | Frame ID correlates the write answer. The broker order ID becomes the Nautilus venue order ID on confirmation. | An accepted write only confirms handoff. The ID returned by a cancel belongs to the cancel request. |
| Order state | [Private order updates](https://docs.mosaiq.broker/api/websocket) | Only venue evidence establishes a resting or terminal state. Ambiguous statuses and pending terminal rows stay unresolved. |
| Fills | The private fill stream and [REST fill history](https://docs.mosaiq.broker/api/user-fills) | Deduplicate by venue and fill ID. Long IDs use a stable digest. Time is Mosaiq recording time. A late fill can complete a deferred partial cancellation. |
| Reconciliation | [Open orders](https://docs.mosaiq.broker/api/open-orders), paginated fills, and current positions | There is no complete closed-order history here. Absence from the book proves neither a cancellation nor a flat position. |

The broker client order ID is a deterministic 128-bit digest of wallet, trader ID and Nautilus client order ID. Never reuse a client order ID. Persist the Nautilus cache to recover the reverse mapping and the original order flags. Untracked terminal limit rows without time in force cannot be reconstructed. Stops, linked lists, arbitrary resting GTC, spot, outcomes, HIP-3 and Robinhood routes are outside this client.

## Quotas and loss of connectivity

- Before enabling the write socket, the client reads [the account budget](https://docs.mosaiq.broker/api/rate-limits). The default 1,200 units/minute refills at 20 units/second. Each frame here costs one unit. The local bucket reserves 20 units for cancellations by default. Local denials never sleep or retry. A rate-limit answer with `retryAfterMs` pauses the bucket.
- The broker separately counts requests per traded USDC across the owner's accounts and venues over 24 hours. Inspect `AccountState.info["mosaiq_quota"]` and `byVenue` when available. Missing quota data means unknown. The adapter exposes this metric without assuming a fixed penalty threshold.
- Other processes can consume account or IP capacity. The client caps outstanding frames at 128 ordinary and 128 cancels locally. It cannot reserve the shared IP allowance of 2,000 WebSocket messages/minute or 600 HTTP requests/minute. Keep one writer per account. The broker enforces open-order and risk caps.
- A possibly sent write or duplicate ID puts the current session into cancel-only mode. A broken socket, invalid account, missing answer or heartbeat timeout ends the session. No automatic resend, reconnect or account-wide cancel-on-disconnect occurs. **Orders can remain live.**
- Keep strategies stopped during recovery. Reconnect, use Nautilus mass reconciliation with a lookback covering the outage, and compare all open orders, positions and fills to the last durable state. The initial snapshots contain only 20 recent orders and 20 recent fills. Verify every unresolved submission before resuming. Keep independent access to broker cancellation.

## Comparing execution quality

Measure elapsed time from strategy decision to socket send, broker answer, first confirmed rest or fill, and confirmed cancellation separately. Use the same monotonic clock for local timestamps. Compare median and p99 latency, rejects, quota consumption per filled USDC, fill rate, inventory-adjusted P&L, and signed markouts against the same native mid at 1, 5 and 30 seconds. Include missed quotes and partial fills. Lighter internal crosses can produce private Mosaiq fills without a direct venue print.

Use actual `fees.exchange + fees.mosaiq + fees.priority` in USDC. As of December 15, 2026 the [published Lighter schedule](https://docs.mosaiq.broker/concepts/fees) lists Vanilla tier 0 at 0.40 maker and 2.80 taker bps, and Pro at 0.28 and 2.26 bps. On January 1, 2027 the announced Pro taker rate becomes 2.46 bps and a $1,000 monthly minimum applies, offset by positive net Mosaiq fees. Verify the account plan and overrides before projecting costs.

Missing fees initially produce zero commission. A later fee-only update does not create another fill or retroactively correct the original commission. Reconcile those costs from the latest REST history before comparing P&L. Check funding and billing separately. The in-memory index retains active and unresolved orders plus 8,192 closed identities. The stream remembers the latest 8,192 trade IDs and 4,096 partial cancellations. Long-run memory, reconnect gaps, latency, fee corrections and live venue behavior still need qualification.
