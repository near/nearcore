use lru::LruCache;
use near_primitives::hash::CryptoHash;
use near_primitives::network::PeerId;
use near_primitives::types::BlockHeight;
use std::collections::HashMap;
use std::num::NonZeroUsize;

/// Highest block height each peer is *verified* to have reached, via a relayed
/// block approved by >2/3 of the stake of the epoch of the node's trusted tip
/// or the next one.
pub struct VerifiedPeerHeights {
    by_peer: HashMap<PeerId, BlockHeight>,
    /// Headers whose approvals already verified, so the caller checks each
    /// distinct header once, however many peers relay or replay it.
    verified_header_hashes: LruCache<CryptoHash, ()>,
}

impl Default for VerifiedPeerHeights {
    fn default() -> Self {
        Self {
            by_peer: HashMap::new(),
            verified_header_hashes: LruCache::new(NonZeroUsize::new(32).unwrap()),
        }
    }
}

impl VerifiedPeerHeights {
    /// Whether the header's approvals already verified. Says nothing about
    /// whether the header's epoch is still trusted, so check that first.
    pub fn is_header_verified(&self, header_hash: &CryptoHash) -> bool {
        self.verified_header_hashes.contains(header_hash)
    }

    /// Records that `peer_id` relayed the header `header_hash` at `height`,
    /// whose approvals verified. Keeps the highest height per peer.
    pub fn record(&mut self, peer_id: &PeerId, header_hash: CryptoHash, height: BlockHeight) {
        self.verified_header_hashes.put(header_hash, ());
        let peer_height = self.get(peer_id);
        if peer_height >= Some(height) {
            return;
        }
        self.by_peer.insert(peer_id.clone(), height);
    }

    /// Highest height `peer_id` is verified to have reached, if any.
    pub fn get(&self, peer_id: &PeerId) -> Option<BlockHeight> {
        self.by_peer.get(peer_id).copied()
    }

    /// An entry at or below `head_height` can't show a peer ahead of us, so it
    /// reads as absent however long it stays in the map.
    pub fn get_above(&self, peer_id: &PeerId, head_height: BlockHeight) -> Option<BlockHeight> {
        self.get(peer_id).filter(|height| *height > head_height)
    }

    /// Highest height any peer is verified to have reached. Each recorded height
    /// is backed by a header approved by >2/3 of a trusted epoch's stake, so it
    /// holds as evidence of chain progress even after that peer leaves.
    pub fn max_height_across_peers(&self) -> Option<BlockHeight> {
        self.by_peer.values().copied().max()
    }

    /// Bounds the map as the head advances and peers churn.
    pub fn prune_at_or_below(&mut self, height: BlockHeight) {
        self.by_peer.retain(|_, recorded| *recorded > height);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use near_crypto::{KeyType, SecretKey};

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
        heights.record(&p, header_hash(b"h10"), 10);
        heights.record(&p, header_hash(b"h5"), 5);
        assert_eq!(heights.get(&p), Some(10));
        assert_eq!(heights.get(&peer("b")), None);
    }

    #[test]
    fn recorded_header_is_verified_for_every_peer() {
        let mut heights = VerifiedPeerHeights::default();
        let hash = header_hash(b"h10");
        assert!(!heights.is_header_verified(&hash));
        heights.record(&peer("a"), hash, 10);
        assert!(heights.is_header_verified(&hash));
        assert!(!heights.is_header_verified(&header_hash(b"other")));
    }

    #[test]
    fn get_above_hides_entries_at_or_below_head() {
        let mut heights = VerifiedPeerHeights::default();
        let p = peer("a");
        heights.record(&p, header_hash(b"h10"), 10);
        assert_eq!(heights.get_above(&p, 9), Some(10));
        assert_eq!(heights.get_above(&p, 10), None);
        assert_eq!(heights.get_above(&p, 11), None);
    }

    #[test]
    fn prune_at_or_below_drops_caught_up_entries() {
        let mut heights = VerifiedPeerHeights::default();
        let (p1, p2) = (peer("a"), peer("b"));
        heights.record(&p1, header_hash(b"h10"), 10);
        heights.record(&p2, header_hash(b"h20"), 20);
        heights.prune_at_or_below(10);
        assert_eq!(heights.get(&p1), None);
        assert_eq!(heights.get(&p2), Some(20));
    }
}
