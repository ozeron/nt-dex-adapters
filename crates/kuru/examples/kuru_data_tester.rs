//! Live smoke test: runs the Kuru data client inside a `LiveNode` with `NautilusTrader`'s
//! `DataTester` actor, which subscribes to books, quotes and trades and logs what arrives.
//! Stop it with Ctrl-C.
//!
//! Run with: `cargo run -p nt-dex-kuru --example kuru_data_tester [SYMBOL...]` (default `WETHUSDC`).

use log::LevelFilter;
use nautilus_common::{enums::Environment, logging::logger::LoggerConfig};
use nautilus_live::node::LiveNode;
use nautilus_model::identifiers::{ClientId, TraderId};
use nautilus_testkit::testers::{DataTester, DataTesterConfig};
use nt_dex_kuru::{
    KURU, config::KuruDataClientConfig, factories::KuruDataClientFactory, instrument_id,
};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let mut symbols: Vec<String> = std::env::args().skip(1).collect();
    if symbols.is_empty() {
        symbols.push("WETHUSDC".to_owned());
    }
    let instrument_ids = symbols
        .iter()
        .map(|symbol| instrument_id(symbol))
        .collect::<anyhow::Result<Vec<_>>>()?;
    let log_config = LoggerConfig {
        stdout_level: LevelFilter::Info,
        ..Default::default()
    };
    let mut node = LiveNode::builder(TraderId::from("TESTER-001"), Environment::Live)?
        .with_name("KURU-DATA-TESTER-001".to_owned())
        .with_logging(log_config)
        .with_delay_post_stop_secs(2)
        .add_data_client(
            Some(KURU.to_owned()),
            Box::new(KuruDataClientFactory),
            Box::new(KuruDataClientConfig::default()),
        )?
        .build()?;
    let tester_config = DataTesterConfig::builder()
        .client_id(ClientId::new(KURU))
        .instrument_ids(instrument_ids)
        .request_instruments(true)
        .subscribe_book_deltas(true)
        .manage_book(true)
        .subscribe_quotes(true)
        .subscribe_trades(true)
        .build()?;
    node.add_actor(DataTester::new(tester_config))?;
    node.run().await?;
    Ok(())
}
