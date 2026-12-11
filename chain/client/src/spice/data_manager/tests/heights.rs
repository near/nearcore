use crate::spice::data_manager::heights::ChainHeights;

#[test]
fn the_highest_processed_height_only_rises() {
    let mut heights = ChainHeights::default();
    assert_eq!(heights.highest_processed(), None);

    heights.update_highest_processed(10);
    heights.update_highest_processed(7);
    assert_eq!(heights.highest_processed(), Some(10));

    heights.update_highest_processed(12);
    assert_eq!(heights.highest_processed(), Some(12));
}
