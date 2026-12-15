//! Reject unsupported market data commands explicitly. RC9 logs and returns success by default.
//! Managed interval snapshots pass their display depth through to the underlying L2 subscription.
//! A feed of full deltas can supply a managed book from which Nautilus extracts that depth.

use nautilus_model::enums::BookType;

pub fn require_l2(book_type: BookType) -> anyhow::Result<()> {
    anyhow::ensure!(
        book_type == BookType::L2_MBP,
        "book requires L2 MBP, got {book_type}"
    );
    Ok(())
}

pub fn require_full_book(
    cmd: &nautilus_common::messages::data::SubscribeBookDeltas,
) -> anyhow::Result<()> {
    require_l2(cmd.book_type)?;
    anyhow::ensure!(
        cmd.depth.is_none() || cmd.managed,
        "only managed snapshots support a depth limit on this full book feed"
    );
    Ok(())
}

#[macro_export]
macro_rules! unsupported_subscriptions {
    ($($method:ident: $command:ident),+ $(,)?) => {
        $(
            fn $method(&mut self, _: nautilus_common::messages::data::$command) -> anyhow::Result<()> {
                anyhow::bail!("{} does not support {}", self.client_id(), stringify!($command))
            }
        )+
    };
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn managed_snapshot_can_use_the_full_book_feed() -> anyhow::Result<()> {
        let mut cmd = nautilus_common::messages::data::SubscribeBookDeltas::new(
            "BTC.TEST".parse::<nautilus_model::identifiers::InstrumentId>()?,
            BookType::L2_MBP,
            None,
            Some(nautilus_model::identifiers::Venue::new("TEST")),
            nautilus_core::UUID4::new(),
            0.into(),
            std::num::NonZeroUsize::new(10),
            true,
            None,
            None,
        );
        require_full_book(&cmd)?;
        cmd.managed = false;
        assert!(require_full_book(&cmd).is_err());
        cmd.depth = None;
        require_full_book(&cmd)
    }

    #[test]
    fn only_aggregated_depth_is_supported() {
        assert!(require_l2(BookType::L2_MBP).is_ok());
        assert!(require_l2(BookType::L3_MBO).is_err());
        assert!(require_l2(BookType::L1_MBP).is_err());
    }
}
