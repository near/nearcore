use lru::LruCache;
use near_primitives::hash::CryptoHash;
use near_primitives::network::PeerId;
use near_primitives::types::BlockHeight;
use std::num::NonZeroUsize;

/// Memory budget for the per-peer map, about 512 KB with ML-DSA peer ids. Not tied
/// to `max_num_peers`: `retain_peers` keeps the map to connected peers, so it fills
/// only if more than this many ids record between two network info pushes.
const MAX_VERIFIED_PEERS: NonZeroUsize = NonZeroUsize::new(256).unwrap();
const MAX_VERIFIED_HEADERS: NonZeroUsize = NonZeroUsize::new(32).unwrap();

/// Highest block height each peer is *verified* to have reached, via a relayed
/// block whose approvals we checked against a known epoch's validators (>2/3
/// stake).
pub struct VerifiedPeerHeights {
    /// Kept to connected peers by `retain_peers`. The LRU cap bounds it if that
    /// stops running.
    by_peer: LruCache<PeerId, BlockHeight>,
    /// Highest height recorded since the head last reached it. It outlives the
    /// peer that proved it: `retain_peers` and LRU eviction leave it alone.
    highest: Option<BlockHeight>,
    /// Headers whose approvals already verified; bounds the signature checks
    /// to one pass per distinct header, however many peers relay or replay it.
    verified_header_hashes: LruCache<CryptoHash, ()>,
}

impl Default for VerifiedPeerHeights {
    fn default() -> Self {
        Self {
            by_peer: LruCache::new(MAX_VERIFIED_PEERS),
            highest: None,
            verified_header_hashes: LruCache::new(MAX_VERIFIED_HEADERS),
        }
    }
}

impl VerifiedPeerHeights {
    /// Record `height` for `peer_id` if the header is verified: by an earlier
    /// call, or established now by `verify_approvals` (invoked at most once
    /// per distinct header). Keeps the highest height per peer. Only a recorded
    /// height marks the peer as recently used, so a rejected claim evicts nothing.
    pub fn record_if_verified(
        &mut self,
        peer_id: &PeerId,
        header_hash: &CryptoHash,
        height: BlockHeight,
        verify_approvals: impl FnOnce() -> bool,
    ) {
        if self.get(peer_id).is_some_and(|verified| verified >= height) {
            return;
        }
        if !self.verified_header_hashes.contains(header_hash) {
            if !verify_approvals() {
                return;
            }
            self.verified_header_hashes.put(*header_hash, ());
        }
        self.by_peer.put(peer_id.clone(), height);
        self.highest = self.highest.max(Some(height));
    }

    fn get(&self, peer_id: &PeerId) -> Option<BlockHeight> {
        self.by_peer.peek(peer_id).copied()
    }

    /// An entry at or below `head_height` can't show a peer ahead of us, so it
    /// reads as absent however long it stays in the map.
    pub fn get_above(&self, peer_id: &PeerId, head_height: BlockHeight) -> Option<BlockHeight> {
        self.get(peer_id).filter(|height| *height > head_height)
    }

    /// Highest height any peer is verified to have reached. Each recorded height
    /// is backed by a header approved by >2/3 of a known epoch's stake, so it
    /// holds as evidence of chain progress even after that peer leaves.
    pub fn max_height_across_peers(&self) -> Option<BlockHeight> {
        self.highest
    }

    /// Drops what the head has caught up to.
    pub fn prune_at_or_below(&mut self, height: BlockHeight) {
        self.remove_where(|_, recorded| recorded <= height);
        if self.highest.is_some_and(|highest| highest <= height) {
            self.highest = None;
        }
    }

    /// Drops the entries of peers `keep` rejects. Leaves the highest height alone.
    pub fn retain_peers(&mut self, mut keep: impl FnMut(&PeerId) -> bool) {
        self.remove_where(|peer_id, _| !keep(peer_id));
    }

    /// `LruCache` has no `retain`.
    fn remove_where(&mut self, mut remove: impl FnMut(&PeerId, BlockHeight) -> bool) {
        let to_remove: Vec<PeerId> = self
            .by_peer
            .iter()
            .filter(|(peer_id, recorded)| remove(peer_id, **recorded))
            .map(|(peer_id, _)| peer_id.clone())
            .collect();
        for peer_id in to_remove {
            self.by_peer.pop(&peer_id);
        }
    }

    /// Number of peers with a recorded height.
    pub fn num_peers(&self) -> usize {
        self.by_peer.len()
    }

    /// Most peers the map holds at once.
    pub fn capacity(&self) -> usize {
        self.by_peer.cap().get()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use near_crypto::{KeyType, SecretKey};
    use std::cell::Cell;
    use std::collections::{HashMap, HashSet};

    fn peer(seed: &str) -> PeerId {
        PeerId::new(SecretKey::from_seed(KeyType::ED25519, seed).public_key())
    }

    fn header_hash(seed: &[u8]) -> CryptoHash {
        CryptoHash::hash_bytes(seed)
    }

    #[test]
    fn record_keeps_max_height_per_peer() {
        let mut heights = VerifiedPeerHeights::default();
        let p = peer("a");
        heights.record_if_verified(&p, &header_hash(b"h10"), 10, || true);
        heights.record_if_verified(&p, &header_hash(b"h5"), 5, || true);
        assert_eq!(heights.get(&p), Some(10));
    }

    #[test]
    fn failed_verification_records_nothing() {
        let mut heights = VerifiedPeerHeights::default();
        let p = peer("a");
        heights.record_if_verified(&p, &header_hash(b"h10"), 10, || false);
        assert_eq!(heights.get(&p), None);
    }

    #[test]
    fn known_header_skips_verification() {
        let mut heights = VerifiedPeerHeights::default();
        let (p1, p2) = (peer("a"), peer("b"));
        let hash = header_hash(b"h10");
        heights.record_if_verified(&p1, &hash, 10, || true);
        heights.record_if_verified(&p2, &hash, 10, || panic!("must not re-verify"));
        assert_eq!(heights.get(&p2), Some(10));
    }

    #[test]
    fn already_verified_height_skips_verification() {
        let mut heights = VerifiedPeerHeights::default();
        let p = peer("a");
        heights.record_if_verified(&p, &header_hash(b"h10"), 10, || true);
        heights.record_if_verified(&p, &header_hash(b"other"), 10, || {
            panic!("must not verify below already verified height")
        });
        assert_eq!(heights.get(&p), Some(10));
    }

    #[test]
    fn get_above_hides_entries_at_or_below_head() {
        let mut heights = VerifiedPeerHeights::default();
        let p = peer("a");
        heights.record_if_verified(&p, &header_hash(b"h10"), 10, || true);
        assert_eq!(heights.get_above(&p, 9), Some(10));
        assert_eq!(heights.get_above(&p, 10), None);
        assert_eq!(heights.get_above(&p, 11), None);
    }

    #[test]
    fn prune_at_or_below_drops_caught_up_entries() {
        let mut heights = VerifiedPeerHeights::default();
        let (p1, p2) = (peer("a"), peer("b"));
        heights.record_if_verified(&p1, &header_hash(b"h10"), 10, || true);
        heights.record_if_verified(&p2, &header_hash(b"h20"), 20, || true);
        heights.prune_at_or_below(10);
        assert_eq!(heights.get(&p1), None);
        assert_eq!(heights.get(&p2), Some(20));
    }

    fn peers(prefix: &str, count: usize) -> Vec<PeerId> {
        (0..count).map(|i| peer(&format!("{prefix}{i}"))).collect()
    }

    /// Fills the map to capacity with fresh peers at `height`, the first one least
    /// recently used.
    fn fill_to_capacity(heights: &mut VerifiedPeerHeights, height: BlockHeight) -> Vec<PeerId> {
        let filler = peers("filler", heights.capacity());
        let hash = header_hash(&height.to_le_bytes());
        for p in &filler {
            heights.record_if_verified(p, &hash, height, || true);
        }
        assert_eq!(heights.num_peers(), heights.capacity());
        filler
    }

    #[test]
    fn map_is_bounded_by_capacity() {
        let mut heights = VerifiedPeerHeights::default();
        let relayers = peers("relayer", 4 * heights.capacity());
        let hash = header_hash(b"h10");
        let verifications = Cell::new(0);
        for p in &relayers {
            heights.record_if_verified(p, &hash, 10, || {
                verifications.set(verifications.get() + 1);
                true
            });
        }
        assert_eq!(verifications.get(), 1);
        assert_eq!(heights.num_peers(), heights.capacity());
        assert_eq!(heights.max_height_across_peers(), Some(10));
        assert_eq!(heights.get(relayers.last().unwrap()), Some(10));
        assert_eq!(heights.get(&relayers[0]), None);
    }

    #[test]
    fn retain_peers_drops_departed_keeps_highest() {
        let mut heights = VerifiedPeerHeights::default();
        let (p1, p2) = (peer("a"), peer("b"));
        heights.record_if_verified(&p1, &header_hash(b"h10"), 10, || true);
        heights.record_if_verified(&p2, &header_hash(b"h20"), 20, || true);
        heights.retain_peers(|p| *p == p1);
        assert_eq!(heights.get(&p1), Some(10));
        assert_eq!(heights.get(&p2), None);
        assert_eq!(heights.num_peers(), 1);
        assert_eq!(heights.max_height_across_peers(), Some(20));
    }

    /// Models the network info push: every `PUSH_EVERY` records, only `connected`
    /// is retained. Without the retain, `connected` would be evicted as least
    /// recently used once `capacity()` other ids record.
    #[test]
    fn connected_peer_survives_churn() {
        const PUSH_EVERY: usize = 40;
        let mut heights = VerifiedPeerHeights::default();
        let connected = peer("connected");
        heights.record_if_verified(&connected, &header_hash(b"h10"), 10, || true);
        let churn = peers("churn", 1000);
        assert!(churn.len() > heights.capacity());
        let hash = header_hash(b"h11");
        for (i, p) in churn.iter().enumerate() {
            heights.record_if_verified(p, &hash, 11, || true);
            assert!(heights.num_peers() <= PUSH_EVERY + 1);
            if (i + 1).is_multiple_of(PUSH_EVERY) {
                heights.retain_peers(|p| *p == connected);
            }
        }
        assert_eq!(heights.get(&connected), Some(10));
        assert_eq!(heights.max_height_across_peers(), Some(11));
    }

    #[test]
    fn highest_survives_eviction() {
        let mut heights = VerifiedPeerHeights::default();
        let top = peer("top");
        heights.record_if_verified(&top, &header_hash(b"h100"), 100, || true);
        fill_to_capacity(&mut heights, 50);
        assert_eq!(heights.get(&top), None);
        assert_eq!(heights.max_height_across_peers(), Some(100));
    }

    #[test]
    fn prune_clears_highest_once_head_reaches_it() {
        let mut heights = VerifiedPeerHeights::default();
        let (p1, p2) = (peer("a"), peer("b"));
        heights.record_if_verified(&p1, &header_hash(b"h20"), 20, || true);
        heights.record_if_verified(&p2, &header_hash(b"h15"), 15, || true);
        // `highest` is cleared by the head, not by the entry that set it leaving.
        heights.retain_peers(|p| *p == p2);
        heights.prune_at_or_below(19);
        assert_eq!(heights.max_height_across_peers(), Some(20));
        assert_eq!(heights.num_peers(), 0);
        heights.prune_at_or_below(20);
        assert_eq!(heights.max_height_across_peers(), None);
        heights.record_if_verified(&p1, &header_hash(b"h25"), 25, || true);
        assert_eq!(heights.max_height_across_peers(), Some(25));
        assert_eq!(heights.get(&p1), Some(25));
    }

    #[test]
    fn higher_record_marks_peer_recently_used() {
        let mut heights = VerifiedPeerHeights::default();
        let filler = fill_to_capacity(&mut heights, 10);
        heights.record_if_verified(&filler[0], &header_hash(b"h11"), 11, || true);
        heights.record_if_verified(&peer("newcomer"), &header_hash(b"h11"), 11, || true);
        assert_eq!(heights.get(&filler[0]), Some(11));
        assert_eq!(heights.get(&filler[1]), None);
    }

    #[test]
    fn rejected_claim_changes_nothing() {
        let mut heights = VerifiedPeerHeights::default();
        let filler = fill_to_capacity(&mut heights, 10);
        let least_recent = &filler[0];
        let bad_hash = header_hash(b"bad20");

        heights.record_if_verified(least_recent, &bad_hash, 20, || false);
        heights.record_if_verified(&peer("outsider"), &bad_hash, 20, || false);
        assert_eq!(heights.num_peers(), heights.capacity());
        assert_eq!(heights.get(least_recent), Some(10));
        assert_eq!(heights.get(&peer("outsider")), None);
        assert_eq!(heights.max_height_across_peers(), Some(10));

        // The rejected claim did not mark `least_recent` as used, so the next
        // record still evicts it.
        heights.record_if_verified(&peer("newcomer"), &header_hash(b"h11"), 11, || true);
        assert_eq!(heights.get(least_recent), None);
        assert_eq!(heights.get(&filler[1]), Some(10));
    }

    /// The highest height must not depend on `retain_peers` or eviction: after
    /// each step of a pseudo-random sequence it equals the maximum of a map that
    /// never drops a peer. Each header hash has one height and one verification
    /// result, as on chain.
    #[test]
    fn max_matches_unbounded_model() {
        const STEPS: usize = 20_000;
        // Recorded heights lie in `head..head + HEIGHT_SPREAD`.
        const HEIGHT_SPREAD: u64 = 512;
        let mut heights = VerifiedPeerHeights::default();
        let pool = peers("pool", 3 * heights.capacity());
        let mut model: HashMap<usize, BlockHeight> = HashMap::new();
        let mut state: u64 = 0x5eed;
        let mut next = |bound: u64| {
            state = state.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            (state >> 33) % bound
        };
        let verifies = |height: BlockHeight| !height.is_multiple_of(7);
        let mut head: BlockHeight = 0;
        let (mut saw_full, mut saw_retain_drop, mut saw_clear) = (false, false, false);

        for _ in 0..STEPS {
            match next(1000) {
                0..900 => {
                    let i = next(pool.len() as u64) as usize;
                    let height = head + next(HEIGHT_SPREAD);
                    heights.record_if_verified(
                        &pool[i],
                        &header_hash(&height.to_le_bytes()),
                        height,
                        || verifies(height),
                    );
                    if verifies(height) && model.get(&i).is_none_or(|recorded| *recorded < height) {
                        model.insert(i, height);
                    }
                }
                900..998 => {
                    // An occasional jump past every recorded height clears the highest.
                    head += if next(100) == 0 { HEIGHT_SPREAD } else { next(4) };
                    let had_highest = heights.max_height_across_peers().is_some();
                    heights.prune_at_or_below(head);
                    model.retain(|_, recorded| *recorded > head);
                    saw_clear |= had_highest && heights.max_height_across_peers().is_none();
                }
                _ => {
                    let modulus = 2 + next(4);
                    let connected: HashSet<&PeerId> =
                        pool.iter().step_by(modulus as usize).collect();
                    let before = heights.num_peers();
                    heights.retain_peers(|p| connected.contains(p));
                    saw_retain_drop |= heights.num_peers() < before;
                }
            }
            saw_full |= heights.num_peers() == heights.capacity();
            assert!(heights.num_peers() <= heights.capacity());
            assert_eq!(heights.max_height_across_peers(), model.values().copied().max());
        }
        assert!(
            saw_full && saw_retain_drop && saw_clear,
            "{saw_full} {saw_retain_drop} {saw_clear}"
        );
    }
}
