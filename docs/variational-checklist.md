# Variational market-data connector checklist

This connector covers public market data for Omni perpetuals. Follow the [per-venue checklist](../AGENTS.md) and record applicable [NautilusTrader checks](connector-checklist.jsonl) by ID with the command, evidence, and result. For each unsupported capability, cite the venue evidence and the relevant `skip_when` condition. Keep checks pending when evidence is missing.

## Scope and capture

- [x] Register [`nt-dex-variational`](../crates/variational/Cargo.toml) in the workspace.
- [ ] Verify the current public API, starting with `GET /metadata/v2/stats`. Document supported instruments, fields, timestamps, caching, poll limits, and any public streaming endpoints. Check what the API exposes for marks, funding, open interest, volume, RFQ indications, trades, and depth. [Variational API](https://docs.variational.io/technical-documentation/api.md)
- [ ] Choose one liquid perpetual and one confirmed data type for the first end-to-end slice. Start with the mark price if the instrument and timestamp semantics are supported. Establish which funding fields represent an estimate or a settlement and what the venue's size-tiered RFQ indications represent. [Omni price definitions](https://docs.variational.io/omni/trading/quoted-index-and-mark-prices.md)
- [ ] Capture a few hours of public responses. Save representative raw payloads in `crates/variational/test_data/` with UTC capture time, endpoint, HTTP status, and provenance. Include normal responses and observed staleness or recovery examples where available. Preserve numeric strings and distinguish venue timestamps from receive time.

## Instruments and parsing

- [ ] Verify stable instrument identity, perpetual versus swap classification, lifecycle, tick size, lot size, and precision against documented metadata and captures. Record any missing metadata before constructing the Nautilus instrument.
- [ ] Parse raw payloads with explicit receive timestamps and fixture-backed tests. Publish only data types with verified NautilusTrader mappings. Keep size-tiered RFQ indications out of top-of-book quotes and order-book deltas. Require settlement evidence before publishing funding history.

## Transport and data client

- [ ] Implement the documented public transport. For REST polling, verify rate limiting, timeouts, HTTP 429 backoff, recovery, and cached responses. For any supported WebSocket, verify subscription recovery and applicable sequence handling. Leave raw payload logging off by default.
- [ ] Add configuration, a data-only client, and its factory using Lighter as the NautilusTrader interface reference. Verify instrument delivery, subscription lifecycle, timestamps, and recovery through the normal client entry points.

## Catalog and qualification

- [ ] Stream the supported events into the NautilusTrader catalog. Read them back after promotion and compare instrument IDs, timestamps, and values with the raw captures.
- [ ] Replay one day from the catalog and run a backtest over it. Reconcile supported data with the venue for the same instruments and UTC window. Apply gap, crossed-book, and trade-count checks where the verified feed supports them.
- [ ] Record replay evidence, results by NautilusTrader check ID, and known gaps. Run `scripts/gate.sh` before hand review.
