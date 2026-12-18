use lru::LruCache;
use near_chain::Chain;
use near_primitives::block::Tip;
use near_primitives::hash::CryptoHash;
use near_primitives::network::PeerId;
use near_primitives::types::{BlockHeight, EpochId};
use std::collections::HashMap;
use std::num::NonZeroUsize;

/// Highest block height each peer is *verified* to have reached, via a relayed
/// block approved by >2/3 of the stake of the epoch of the node's trusted tip
/// or the next one.
pub struct VerifiedPeerHeights {
    by_peer: HashMap<PeerId, VerifiedHeight>,
    /// Headers whose approvals already verified, so the caller checks each
    /// distinct header once, however many peers relay or replay it.
    verified_header_hashes: LruCache<CryptoHash, ()>,
}

/// A peer's verified height and the epoch of the header that proved it.
struct VerifiedHeight {
    height: BlockHeight,
    epoch_id: EpochId,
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

    /// Records that `peer_id` relayed the header `header_hash` at `height` in
    /// `epoch_id`, whose approvals verified. Keeps the highest height the peer
    /// proved in an epoch `trusted_tip` trusts, so an entry from any other
    /// epoch is replaced.
    pub fn record(
        &mut self,
        peer_id: &PeerId,
        header_hash: CryptoHash,
        height: BlockHeight,
        epoch_id: EpochId,
        trusted_tip: &Tip,
    ) {
        self.verified_header_hashes.put(header_hash, ());
        let peer_height = self.get(peer_id, trusted_tip);
        if peer_height >= Some(height) {
            return;
        }
        let verified = VerifiedHeight { height, epoch_id };
        self.by_peer.insert(peer_id.clone(), verified);
    }

    /// Highest height `peer_id` is verified to have reached in an epoch
    /// `trusted_tip` trusts, if any. An entry from any other epoch proves
    /// nothing (see `prune`), so it reads as absent however long it stays in
    /// the map.
    pub fn get(&self, peer_id: &PeerId, trusted_tip: &Tip) -> Option<BlockHeight> {
        let verified = self.by_peer.get(peer_id)?;
        if !Chain::is_trusted_epoch(&verified.epoch_id, trusted_tip) {
            return None;
        }
        Some(verified.height)
    }

    /// Like `get`, but only a height above `head_height`. An entry at or below
    /// `head_height` can't show a peer ahead of us, so it reads as absent too.
    pub fn get_above(
        &self,
        peer_id: &PeerId,
        head_height: BlockHeight,
        trusted_tip: &Tip,
    ) -> Option<BlockHeight> {
        let height = self.get(peer_id, trusted_tip)?;
        if height <= head_height {
            return None;
        }
        Some(height)
    }

    /// Highest height any peer is verified to have reached in an epoch
    /// `trusted_tip` trusts. Each such height is backed by a header approved
    /// by >2/3 of that epoch's stake, so it holds as evidence of chain progress
    /// even after that peer leaves. Entries from any other epoch are skipped
    /// whether or not they were pruned yet.
    pub fn max_height_across_peers(&self, trusted_tip: &Tip) -> Option<BlockHeight> {
        let trusted_heights = self
            .by_peer
            .values()
            .filter(|verified| Chain::is_trusted_epoch(&verified.epoch_id, trusted_tip))
            .map(|verified| verified.height);
        trusted_heights.max()
    }

    /// Drops entries at or below `head_height`, which no longer show a peer
    /// ahead, and entries proved in an epoch `trusted_tip` does not trust. The
    /// latter were recorded while the node trusted an older tip, such as
    /// genesis before epoch sync, and that epoch's keys may be compromised.
    pub fn prune(&mut self, head_height: BlockHeight, trusted_tip: &Tip) {
        self.by_peer.retain(|_, verified| {
            let is_ahead = verified.height > head_height;
            let is_trusted = Chain::is_trusted_epoch(&verified.epoch_id, trusted_tip);
            is_ahead && is_trusted
        });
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

    fn epoch(seed: &[u8]) -> EpochId {
        EpochId(CryptoHash::hash_bytes(seed))
    }

    fn tip(height: BlockHeight, epoch_id: EpochId, next_epoch_id: EpochId) -> Tip {
        Tip {
            height,
            last_block_hash: CryptoHash::default(),
            prev_block_hash: CryptoHash::default(),
            epoch_id,
            next_epoch_id,
        }
    }

    #[test]
    fn record_keeps_max_height_per_peer() {
        let mut heights = VerifiedPeerHeights::default();
        let p = peer("a");
        let trusted_tip = tip(1, epoch(b"e"), epoch(b"next"));
        heights.record(&p, header_hash(b"h10"), 10, epoch(b"e"), &trusted_tip);
        heights.record(&p, header_hash(b"h5"), 5, epoch(b"e"), &trusted_tip);
        assert_eq!(heights.get(&p, &trusted_tip), Some(10));
        assert_eq!(heights.get(&peer("b"), &trusted_tip), None);
    }

    /// A peer's entry from an epoch that is no longer trusted does not hide a
    /// lower height the peer proves in a trusted epoch.
    #[test]
    fn record_replaces_entry_from_untrusted_epoch() {
        let mut heights = VerifiedPeerHeights::default();
        let p = peer("a");
        let old_tip = tip(1, epoch(b"old"), epoch(b"e"));
        heights.record(&p, header_hash(b"h_old"), 1000, epoch(b"old"), &old_tip);
        let trusted_tip = tip(10, epoch(b"e"), epoch(b"next"));
        heights.record(&p, header_hash(b"h_e"), 20, epoch(b"e"), &trusted_tip);
        assert_eq!(heights.get(&p, &trusted_tip), Some(20));
    }

    #[test]
    fn recorded_header_is_verified_for_every_peer() {
        let mut heights = VerifiedPeerHeights::default();
        let hash = header_hash(b"h10");
        let trusted_tip = tip(1, epoch(b"e"), epoch(b"next"));
        assert!(!heights.is_header_verified(&hash));
        heights.record(&peer("a"), hash, 10, epoch(b"e"), &trusted_tip);
        assert!(heights.is_header_verified(&hash));
        assert!(!heights.is_header_verified(&header_hash(b"other")));
    }

    #[test]
    fn get_above_hides_entries_at_or_below_head() {
        let mut heights = VerifiedPeerHeights::default();
        let p = peer("a");
        let trusted_tip = tip(9, epoch(b"e"), epoch(b"next"));
        heights.record(&p, header_hash(b"h10"), 10, epoch(b"e"), &trusted_tip);
        assert_eq!(heights.get_above(&p, 9, &trusted_tip), Some(10));
        assert_eq!(heights.get_above(&p, 10, &trusted_tip), None);
        assert_eq!(heights.get_above(&p, 11, &trusted_tip), None);
    }

    /// The readers skip entries from untrusted epochs on their own, without a
    /// `prune` in between.
    #[test]
    fn reads_hide_entries_from_untrusted_epochs() {
        let mut heights = VerifiedPeerHeights::default();
        let (p1, p2, p3) = (peer("a"), peer("b"), peer("c"));
        let old_tip = tip(10, epoch(b"old"), epoch(b"e"));
        let trusted_tip = tip(10, epoch(b"e"), epoch(b"next"));
        heights.record(&p1, header_hash(b"h_old"), 1000, epoch(b"old"), &old_tip);
        heights.record(&p2, header_hash(b"h_e"), 20, epoch(b"e"), &old_tip);
        heights.record(&p3, header_hash(b"h_next"), 30, epoch(b"next"), &trusted_tip);

        // Once the trusted tip moves on, no reader returns the old epoch's
        // entry.
        assert_eq!(heights.get(&p1, &trusted_tip), None);
        assert_eq!(heights.get_above(&p1, 10, &trusted_tip), None);
        assert_eq!(heights.get_above(&p2, 10, &trusted_tip), Some(20));
        assert_eq!(heights.get_above(&p3, 10, &trusted_tip), Some(30));
        assert_eq!(heights.max_height_across_peers(&trusted_tip), Some(30));

        // The entry is still in the map: a tip that trusts the old epoch
        // reads it.
        assert_eq!(heights.get(&p1, &old_tip), Some(1000));
        assert_eq!(heights.get_above(&p1, 10, &old_tip), Some(1000));
        assert_eq!(heights.max_height_across_peers(&old_tip), Some(1000));
    }

    #[test]
    fn prune_drops_caught_up_entries() {
        let mut heights = VerifiedPeerHeights::default();
        let (p1, p2) = (peer("a"), peer("b"));
        let trusted_tip = tip(10, epoch(b"e"), epoch(b"next"));
        heights.record(&p1, header_hash(b"h10"), 10, epoch(b"e"), &trusted_tip);
        heights.record(&p2, header_hash(b"h20"), 20, epoch(b"e"), &trusted_tip);
        heights.prune(10, &trusted_tip);
        assert_eq!(heights.get(&p1, &trusted_tip), None);
        assert_eq!(heights.get(&p2, &trusted_tip), Some(20));
    }

    #[test]
    fn prune_drops_entries_from_untrusted_epochs() {
        let mut heights = VerifiedPeerHeights::default();
        let (p1, p2, p3) = (peer("a"), peer("b"), peer("c"));
        let old_tip = tip(10, epoch(b"old"), epoch(b"e"));
        let trusted_tip = tip(10, epoch(b"e"), epoch(b"next"));
        heights.record(&p1, header_hash(b"h_old"), 1000, epoch(b"old"), &old_tip);
        heights.record(&p2, header_hash(b"h_e"), 20, epoch(b"e"), &old_tip);
        heights.record(&p3, header_hash(b"h_next"), 30, epoch(b"next"), &trusted_tip);
        heights.prune(10, &trusted_tip);
        // The old epoch's entry is gone even for a tip that trusts that epoch.
        assert_eq!(heights.get(&p1, &old_tip), None);
        assert_eq!(heights.get(&p2, &trusted_tip), Some(20));
        assert_eq!(heights.get(&p3, &trusted_tip), Some(30));
        assert_eq!(heights.max_height_across_peers(&trusted_tip), Some(30));
    }
}
