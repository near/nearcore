use lru::LruCache;
use near_primitives::hash::CryptoHash;
use near_primitives::network::PeerId;
use near_primitives::types::{BlockHeight, EpochId};
use std::collections::HashMap;
use std::num::NonZeroUsize;

/// Height and epoch of a block whose approvals we checked against its epoch's
/// validators (>2/3 stake).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifiedBlockInfo {
    pub height: BlockHeight,
    pub epoch_id: EpochId,
}

/// Highest block each peer is *verified* to have reached, via a relayed block
/// whose approvals we checked against a known epoch's validators (>2/3 stake).
pub struct VerifiedPeerHeights {
    by_peer: HashMap<PeerId, VerifiedBlockInfo>,
    /// Headers whose approvals already verified; bounds the signature checks
    /// to one pass per distinct header, however many peers relay or replay it.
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
    /// Record `info` for `peer_id` if the header is verified: by an earlier
    /// call, or established now by `verify_approvals` (invoked at most once
    /// per distinct header). Keeps the highest block per peer.
    pub fn record_if_verified(
        &mut self,
        peer_id: &PeerId,
        header_hash: &CryptoHash,
        info: VerifiedBlockInfo,
        verify_approvals: impl FnOnce() -> bool,
    ) {
        if self.get(peer_id).is_some_and(|verified| verified.height >= info.height) {
            return;
        }
        if !self.verified_header_hashes.contains(header_hash) {
            if !verify_approvals() {
                return;
            }
            self.verified_header_hashes.put(*header_hash, ());
        }
        self.by_peer.insert(peer_id.clone(), info);
    }

    fn get(&self, peer_id: &PeerId) -> Option<&VerifiedBlockInfo> {
        self.by_peer.get(peer_id)
    }

    /// An entry at or below `head_height` can't show a peer ahead of us, so it
    /// reads as absent however long it stays in the map.
    pub fn get_above(&self, peer_id: &PeerId, head_height: BlockHeight) -> Option<BlockHeight> {
        self.get(peer_id).map(|info| info.height).filter(|height| *height > head_height)
    }

    /// Highest block any peer is verified to have reached. Each recorded block
    /// is approved by >2/3 of a known epoch's stake, so it holds as evidence of
    /// chain progress even after that peer leaves.
    pub fn highest_across_peers(&self) -> Option<VerifiedBlockInfo> {
        self.by_peer.values().max_by_key(|info| info.height).cloned()
    }

    /// Bounds the map as the head advances and peers churn.
    pub fn prune_at_or_below(&mut self, height: BlockHeight) {
        self.by_peer.retain(|_, recorded| recorded.height > height);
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

    fn info(height: BlockHeight) -> VerifiedBlockInfo {
        VerifiedBlockInfo { height, epoch_id: EpochId::default() }
    }

    fn height(heights: &VerifiedPeerHeights, peer_id: &PeerId) -> Option<BlockHeight> {
        heights.get(peer_id).map(|info| info.height)
    }

    #[test]
    fn record_keeps_max_height_per_peer() {
        let mut heights = VerifiedPeerHeights::default();
        let p = peer("a");
        heights.record_if_verified(&p, &header_hash(b"h10"), info(10), || true);
        heights.record_if_verified(&p, &header_hash(b"h5"), info(5), || true);
        assert_eq!(height(&heights, &p), Some(10));
    }

    #[test]
    fn failed_verification_records_nothing() {
        let mut heights = VerifiedPeerHeights::default();
        let p = peer("a");
        heights.record_if_verified(&p, &header_hash(b"h10"), info(10), || false);
        assert_eq!(height(&heights, &p), None);
    }

    #[test]
    fn known_header_skips_verification() {
        let mut heights = VerifiedPeerHeights::default();
        let (p1, p2) = (peer("a"), peer("b"));
        let hash = header_hash(b"h10");
        heights.record_if_verified(&p1, &hash, info(10), || true);
        heights.record_if_verified(&p2, &hash, info(10), || panic!("must not re-verify"));
        assert_eq!(height(&heights, &p2), Some(10));
    }

    #[test]
    fn already_verified_height_skips_verification() {
        let mut heights = VerifiedPeerHeights::default();
        let p = peer("a");
        heights.record_if_verified(&p, &header_hash(b"h10"), info(10), || true);
        heights.record_if_verified(&p, &header_hash(b"other"), info(10), || {
            panic!("must not verify below already verified height")
        });
        assert_eq!(height(&heights, &p), Some(10));
    }

    #[test]
    fn get_above_hides_entries_at_or_below_head() {
        let mut heights = VerifiedPeerHeights::default();
        let p = peer("a");
        heights.record_if_verified(&p, &header_hash(b"h10"), info(10), || true);
        assert_eq!(heights.get_above(&p, 9), Some(10));
        assert_eq!(heights.get_above(&p, 10), None);
        assert_eq!(heights.get_above(&p, 11), None);
    }

    #[test]
    fn prune_at_or_below_drops_caught_up_entries() {
        let mut heights = VerifiedPeerHeights::default();
        let (p1, p2) = (peer("a"), peer("b"));
        heights.record_if_verified(&p1, &header_hash(b"h10"), info(10), || true);
        heights.record_if_verified(&p2, &header_hash(b"h20"), info(20), || true);
        heights.prune_at_or_below(10);
        assert_eq!(height(&heights, &p1), None);
        assert_eq!(height(&heights, &p2), Some(20));
    }
}
