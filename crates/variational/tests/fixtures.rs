//! Captured Omni v2 stats project exact decimal marks at body receipt.

use nautilus_core::UnixNanos;
use nautilus_model::identifiers::InstrumentId;
use nt_dex_variational::parse::{ParseError, parse_btc_mark};
use rust_decimal::Decimal;

const RECOVERY: &[u8] = include_bytes!("../test_data/stats-recovery.json");
const CACHED_RFQ: &[u8] = include_bytes!("../test_data/stats-cached-rfq.json");

#[test]
fn captured_marks_use_receipt_and_keep_precision() -> anyhow::Result<()> {
    let btc: InstrumentId = "BTC-PERP.VARIATIONAL".parse()?;
    for (body, received_ns, value) in [
        (RECOVERY, 1_795_438_688_099_571_000_u64, "61100.9774590062"),
        (
            CACHED_RFQ,
            1_795_438_719_004_100_000_u64,
            "61158.5508998187",
        ),
    ] {
        let received = UnixNanos::from(received_ns);
        let mark = parse_btc_mark(body, received)?;
        assert_eq!(mark.instrument_id, btc);
        assert_eq!(mark.value.as_decimal(), Decimal::from_str_exact(value)?);
        assert_eq!(mark.value.precision, 16);
        assert_eq!(mark.ts_event, received);
        assert_eq!(mark.ts_init, received);
    }
    Ok(())
}

#[test]
fn rejects_ambiguous_identity_and_unrepresentable_prices() {
    let when = UnixNanos::new(1);
    let valid = r#"{"ticker":"BTC-PERP","contract_type":"perpetual","mark_price":"61000"}"#;
    let missing =
        br#"{"listings":[{"ticker":"BTC-SWAP","contract_type":"swap","mark_price":"61000"}]}"#;
    assert!(matches!(
        parse_btc_mark(missing, when),
        Err(ParseError::MissingListing)
    ));
    let duplicate = format!(r#"{{"listings":[{valid},{valid}]}}"#);
    assert!(matches!(
        parse_btc_mark(duplicate.as_bytes(), when),
        Err(ParseError::DuplicateListing)
    ));
    let wrong_type = valid.replace("perpetual", "swap");
    let wrong_type = format!(r#"{{"listings":[{wrong_type}]}}"#);
    assert!(matches!(
        parse_btc_mark(wrong_type.as_bytes(), when),
        Err(ParseError::ContractType(_))
    ));

    for value in [
        r#""0""#,
        r#""-1""#,
        r#""61000.12345678901234567""#,
        "61000",
        "null",
    ] {
        let body = format!(
            r#"{{"listings":[{{"ticker":"BTC-PERP","contract_type":"perpetual","mark_price":{value}}}]}}"#
        );
        assert!(matches!(
            parse_btc_mark(body.as_bytes(), when),
            Err(ParseError::InvalidMark(_))
        ));
    }
    assert!(matches!(
        parse_btc_mark(b"{", when),
        Err(ParseError::Decode(_))
    ));
}
