use crate::spice::data_manager::by_height::ByHeight;

fn heights(map: &ByHeight<&str, u32>) -> Vec<u64> {
    map.heights_in(..).collect()
}

#[test]
fn removing_a_heights_last_entry_drops_the_height() {
    let mut map = ByHeight::default();
    map.insert(5, "a", 1);
    map.insert(5, "b", 2);

    assert_eq!(map.remove(5, &"a"), Some(1));
    assert_eq!(heights(&map), [5]);
    assert_eq!(map.remove(5, &"b"), Some(2));
    assert_eq!(heights(&map), [] as [u64; 0]);
    assert_eq!(map.remove(5, &"b"), None);
}

#[test]
fn retaining_no_entry_at_a_height_drops_the_height() {
    let mut map = ByHeight::default();
    map.insert(5, "a", 1);
    map.insert(5, "b", 2);
    map.insert(6, "a", 3);

    map.retain_at(5, |key, _| *key == "a");
    assert_eq!(map.at(5).collect::<Vec<_>>(), [(&"a", &1)]);
    map.retain_at(5, |_, _| false);
    assert_eq!(heights(&map), [6]);
}

#[test]
fn pruning_below_a_height_keeps_the_entries_at_and_above_it() {
    let mut map = ByHeight::default();
    for height in 4..=6 {
        map.insert(height, "a", 1);
    }

    map.prune_below(5);
    assert_eq!(heights(&map), [5, 6]);
    assert_eq!(map.get(4, &"a"), None);
}

#[test]
fn taking_below_a_height_returns_those_entries_and_keeps_the_rest() {
    let mut map = ByHeight::default();
    map.insert(4, "a", 1);
    map.insert(5, "b", 2);
    map.insert(6, "c", 3);

    let mut taken: Vec<_> = map.take_below(6).collect();
    taken.sort();
    assert_eq!(taken, [("a", 1), ("b", 2)]);
    assert_eq!(heights(&map), [6]);
}

#[test]
fn get_or_insert_with_keeps_an_existing_value() {
    let mut map = ByHeight::default();
    *map.get_or_insert_with(5, "a", || 1) += 10;

    assert_eq!(*map.get_or_insert_with(5, "a", || 100), 11);
    assert_eq!(map.len(), 1);
}
