//! Nautilus numeric equality ignores display precision. Both are part of a market definition.

use nautilus_model::types::{Price, Quantity};

pub fn same_price(a: Price, b: Price) -> bool {
    a.raw() == b.raw() && a.precision == b.precision
}

pub fn same_size(a: Quantity, b: Quantity) -> bool {
    a.raw() == b.raw() && a.precision == b.precision
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn includes_precision_as_well_as_value() {
        for (lhs, rhs, same) in [
            ("0.1", "0.1", true),
            ("0.1", "0.2", false),
            ("0.1", "0.10", false),
        ] {
            assert_eq!(same_price(Price::from(lhs), Price::from(rhs)), same);
            assert_eq!(same_size(Quantity::from(lhs), Quantity::from(rhs)), same);
        }
    }
}
