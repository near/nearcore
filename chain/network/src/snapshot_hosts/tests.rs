use crate::network_protocol::{
    MAX_SHARDS_PER_SNAPSHOT_HOST_INFO, SnapshotHostInfoV1, SnapshotHostInfoV2,
    SnapshotHostInfoVerificationError, testonly as data,
};
use crate::snapshot_hosts::{Config, SnapshotHostInfoError, SnapshotHostsCache, priority_score};
use crate::testonly::assert_is_superset;
use crate::testonly::{AsSet as _, Rng, make_rng};
use crate::types::SnapshotHostInfo;
use futures::FutureExt;
use futures::future::join_all;
use itertools::Itertools;
use near_crypto::SecretKey;
use near_o11y::testonly::init_test_logger;
use near_primitives::hash::CryptoHash;
use near_primitives::network::PeerId;
use near_primitives::state_part::StatePartIndex;
use near_primitives::types::EpochHeight;
use near_primitives::types::ShardId;
use parking_lot::Mutex;
use rayon::ThreadPoolBuilder;
use std::cmp::Reverse;
use std::collections::{HashMap, HashSet};
use std::pin::pin;
use std::sync::Arc;

fn make_snapshot_host_info_for(
    peer_id: &PeerId,
    sync_hash: CryptoHash,
    epoch_height: EpochHeight,
    shards: Vec<ShardId>,
    secret_key: &SecretKey,
) -> SnapshotHostInfo {
    let addr = "192.0.2.1:24567".parse().unwrap();
    SnapshotHostInfo::new(peer_id.clone(), sync_hash, epoch_height, shards, addr, secret_key)
}

/// Makes an info whose sync hash is derived from its epoch height.
fn make_snapshot_host_info(
    peer_id: &PeerId,
    epoch_height: EpochHeight,
    shards: Vec<ShardId>,
    secret_key: &SecretKey,
) -> SnapshotHostInfo {
    let sync_hash = CryptoHash::hash_borsh(epoch_height);
    make_snapshot_host_info_for(peer_id, sync_hash, epoch_height, shards, secret_key)
}

fn unwrap<'a, T: std::hash::Hash + std::cmp::Eq, E: std::fmt::Debug>(
    v: &'a (T, Option<E>),
) -> &'a T {
    if let Some(err) = &v.1 {
        panic!("unexpected error: {err:?}");
    }
    &v.0
}

fn sid_vec(v: &[u64]) -> Vec<ShardId> {
    v.iter().cloned().map(Into::into).collect_vec()
}

/// Shard listings built from `(shard_id, hosts)` pairs.
fn shard_map(entries: &[(u64, &[&PeerId])]) -> HashMap<ShardId, HashSet<PeerId>> {
    entries
        .iter()
        .map(|(shard_id, peers)| {
            (ShardId::new(*shard_id), peers.iter().map(|&peer_id| peer_id.clone()).collect())
        })
        .collect()
}

/// The shard listings that `hosts` give while `sync_hash` is being synced.
fn index_of(
    hosts: &[Arc<SnapshotHostInfo>],
    sync_hash: CryptoHash,
) -> HashMap<ShardId, HashSet<PeerId>> {
    let mut index: HashMap<ShardId, HashSet<PeerId>> = HashMap::new();
    for info in hosts.iter().filter(|info| info.sync_hash() == sync_hash) {
        for shard_id in info.shards() {
            index.entry(*shard_id).or_default().insert(info.peer_id().clone());
        }
    }
    index
}

/// Checks that the cache lists `want` by shard, and that `want` matches its stored infos.
#[track_caller]
fn assert_shard_hosts(
    cache: &SnapshotHostsCache,
    sync_hash: CryptoHash,
    want: HashMap<ShardId, HashSet<PeerId>>,
) {
    assert_eq!(cache.shard_hosts(), want);
    assert_eq!(index_of(&cache.get_hosts(), sync_hash), want);
}

/// Keys ordered by the priority score of their peer for the given part, highest first.
fn keys_by_priority(
    rng: &mut Rng,
    n: usize,
    shard_id: ShardId,
    part_idx: StatePartIndex,
) -> Vec<SecretKey> {
    let mut keys = (0..n).map(|_| data::make_secret_key(rng)).collect_vec();
    keys.sort_by_cached_key(|key| {
        Reverse(priority_score(&PeerId::new(key.public_key()), shard_id, part_idx))
    });
    keys
}

/// Inserts `infos`, which must all be accepted.
async fn insert_all(cache: &SnapshotHostsCache, infos: &[Arc<SnapshotHostInfo>]) {
    let res = cache.insert(infos.to_vec(), HashSet::new).await;
    assert_eq!(infos.iter().collect::<HashSet<_>>(), unwrap(&res).as_set());
}

#[tokio::test]
async fn happy_path() {
    init_test_logger();
    let mut rng = make_rng(2947294234);
    let rng = &mut rng;

    let key0 = data::make_secret_key(rng);
    let key1 = data::make_secret_key(rng);
    let key2 = data::make_secret_key(rng);

    let peer0 = PeerId::new(key0.public_key());
    let peer1 = PeerId::new(key1.public_key());
    let peer2 = PeerId::new(key2.public_key());

    let config = Config { snapshot_hosts_cache_size: 100, part_selection_cache_batch_size: 1 };
    let cache = SnapshotHostsCache::new(config);
    assert_eq!(cache.get_hosts().len(), 0); // initially empty

    // initial insert
    let info0 = Arc::new(make_snapshot_host_info(&peer0, 123, sid_vec(&[0, 1, 2, 3]), &key0));
    let info1 = Arc::new(make_snapshot_host_info(&peer1, 123, sid_vec(&[2]), &key1));
    let res = cache.insert(vec![info0.clone(), info1.clone()], HashSet::new).await;
    assert_eq!([&info0, &info1].as_set(), unwrap(&res).as_set());
    assert_eq!([&info0, &info1].as_set(), cache.get_hosts().iter().collect::<HashSet<_>>());

    // second insert with various types of updates
    let info0new = Arc::new(make_snapshot_host_info(&peer0, 124, sid_vec(&[1, 3]), &key0));
    let info1old = Arc::new(make_snapshot_host_info(&peer1, 122, sid_vec(&[0, 1, 2, 3]), &key1));
    let info2 = Arc::new(make_snapshot_host_info(&peer2, 123, sid_vec(&[2]), &key2));
    let res =
        cache.insert(vec![info0new.clone(), info1old.clone(), info2.clone()], HashSet::new).await;
    assert_eq!([&info0new, &info2].as_set(), unwrap(&res).as_set());
    assert_eq!(
        [&info0new, &info1, &info2].as_set(),
        cache.get_hosts().iter().collect::<HashSet<_>>()
    );
}

#[tokio::test]
async fn invalid_signature() {
    init_test_logger();
    let mut rng = make_rng(2947294234);
    let rng = &mut rng;

    let key0 = data::make_secret_key(rng);
    let key1 = data::make_secret_key(rng);

    let peer0 = PeerId::new(key0.public_key());
    let peer1 = PeerId::new(key1.public_key());

    let config = Config { snapshot_hosts_cache_size: 100, part_selection_cache_batch_size: 1 };
    let cache = SnapshotHostsCache::new(config);

    let shards = sid_vec(&[0, 1, 2, 3]);
    let info0_invalid_sig = Arc::new(make_snapshot_host_info(&peer0, 1, shards.clone(), &key1));
    let info1 = Arc::new(make_snapshot_host_info(&peer1, 1, shards, &key1));
    let res = cache.insert(vec![info0_invalid_sig.clone(), info1.clone()], HashSet::new).await;
    // invalid signature => InvalidSignature
    assert_eq!(
        Some(SnapshotHostInfoError::VerificationError(
            SnapshotHostInfoVerificationError::InvalidSignature
        )),
        res.1
    );
    // Partial update is allowed in case an error is encountered.
    // The valid info1 may or may not be processed before the invalid info0 is detected
    // due to parallelization, so we check for superset rather than strict equality.
    assert_is_superset(&[&info1].as_set(), &res.0.as_set());
    // Partial update should match the state.
    assert_eq!(res.0.as_set(), cache.get_hosts().iter().collect::<HashSet<_>>());
}

#[tokio::test]
async fn too_many_shards() {
    init_test_logger();
    let mut rng = make_rng(2947294234);
    let rng = &mut rng;

    let key0 = data::make_secret_key(rng);
    let key1 = data::make_secret_key(rng);

    let peer0 = PeerId::new(key0.public_key());
    let peer1 = PeerId::new(key1.public_key());

    let config = Config { snapshot_hosts_cache_size: 100, part_selection_cache_batch_size: 1 };
    let cache = SnapshotHostsCache::new(config);

    // info0 is valid
    let info0 = Arc::new(make_snapshot_host_info(&peer0, 1, sid_vec(&[0, 1, 2, 3]), &key0));

    // info1 is invalid - it has more shard ids than MAX_SHARDS_PER_SNAPSHOT_HOST_INFO
    let too_many_shards: Vec<ShardId> =
        (0..(MAX_SHARDS_PER_SNAPSHOT_HOST_INFO as u64 + 1)).into_iter().map(Into::into).collect();
    let info1 = Arc::new(make_snapshot_host_info(&peer1, 1, too_many_shards, &key1));

    // info1.verify() should fail
    let expected_error =
        SnapshotHostInfoVerificationError::TooManyShards(MAX_SHARDS_PER_SNAPSHOT_HOST_INFO + 1);
    assert_eq!(info1.verify(), Err(expected_error.clone()));

    // Inserting should return the expected error (TooManyShards)
    let res = cache.insert(vec![info0.clone(), info1.clone()], HashSet::new).await;
    assert_eq!(Some(SnapshotHostInfoError::VerificationError(expected_error)), res.1);
    // Partial update is allowed in case an error is encountered.
    // The valid info0 may or may not be processed before the invalid info1 is detected
    // due to parallelization, so we check for superset rather than strict equality.
    assert_is_superset(&[&info0].as_set(), &res.0.as_set());
    // Partial update should match the state.
    assert_eq!(res.0.as_set(), cache.get_hosts().iter().collect::<HashSet<_>>());
}

#[tokio::test]
async fn duplicate_peer_id() {
    init_test_logger();
    let mut rng = make_rng(2947294234);
    let rng = &mut rng;

    let key0 = data::make_secret_key(rng);
    let peer0 = PeerId::new(key0.public_key());

    let config = Config { snapshot_hosts_cache_size: 100, part_selection_cache_batch_size: 1 };
    let cache = SnapshotHostsCache::new(config);

    let info00 = Arc::new(make_snapshot_host_info(&peer0, 1, sid_vec(&[0, 1, 2, 3]), &key0));
    let info01 = Arc::new(make_snapshot_host_info(&peer0, 2, sid_vec(&[0, 3]), &key0));
    let res = cache.insert(vec![info00.clone(), info01.clone()], HashSet::new).await;
    // duplicate peer ids => DuplicatePeerId
    assert_eq!(Some(SnapshotHostInfoError::DuplicatePeerId), res.1);
    // this type of malicious behavior is detected before verification even begins;
    // no partial data is stored
    assert_eq!(0, cache.get_hosts().len());
}

/// The contents of `info`, which must be V2.
fn into_v2(info: SnapshotHostInfo) -> SnapshotHostInfoV2 {
    match info {
        SnapshotHostInfo::V2(info) => info,
        SnapshotHostInfo::V1(_) => panic!("expected a V2 info"),
    }
}

/// The copy of `info` relayed by an older node, which drops the fields it doesn't know.
fn strip_new_fields(info: &SnapshotHostInfoV2) -> SnapshotHostInfo {
    SnapshotHostInfo::V1(SnapshotHostInfoV1 {
        peer_id: info.peer_id.clone(),
        sync_hash: info.sync_hash,
        epoch_height: info.epoch_height,
        shards: info.shards.clone(),
        signature: info.legacy_signature.clone().unwrap(),
    })
}

#[tokio::test]
async fn signed_info_replaces_stripped_copy() {
    init_test_logger();
    let mut rng = make_rng(2947294234);
    let key = data::make_secret_key(&mut rng);
    let peer = PeerId::new(key.public_key());
    let config = Config { snapshot_hosts_cache_size: 100, part_selection_cache_batch_size: 1 };
    let cache = SnapshotHostsCache::new(config);

    let signed = into_v2(make_snapshot_host_info(&peer, 1, vec![ShardId::new(0)], &key));
    let stripped = Arc::new(strip_new_fields(&signed));
    let signed = Arc::new(SnapshotHostInfo::V2(signed));

    // A stripped copy is accepted and relayed while it is all we have.
    let res = cache.insert(vec![stripped.clone()], HashSet::new).await;
    assert_eq!(unwrap(&res), &vec![stripped.clone()]);
    // The signed copy replaces it and is relayed once.
    let res = cache.insert(vec![signed.clone()], HashSet::new).await;
    assert_eq!(unwrap(&res), &vec![signed.clone()]);
    for info in [&stripped, &signed] {
        let res = cache.insert(vec![info.clone()], HashSet::new).await;
        assert!(unwrap(&res).is_empty());
    }
    assert_eq!(cache.get_host_info(&peer), Some(signed));
}

#[tokio::test]
async fn info_without_legacy_signature_is_dropped() {
    init_test_logger();
    let mut rng = make_rng(2947294234);
    let key = data::make_secret_key(&mut rng);
    let peer = PeerId::new(key.public_key());
    let config = Config { snapshot_hosts_cache_size: 100, part_selection_cache_batch_size: 1 };
    let cache = SnapshotHostsCache::new(config);

    let info = into_v2(make_snapshot_host_info(&peer, 1, vec![ShardId::new(0)], &key));
    let info = SnapshotHostInfo::V2(SnapshotHostInfoV2 { legacy_signature: None, ..info });
    // Dropped without an error, so the sender is not banned.
    let res = cache.insert(vec![Arc::new(info)], HashSet::new).await;
    assert!(unwrap(&res).is_empty());
    assert_eq!(0, cache.get_hosts().len());
}

#[tokio::test]
async fn all_signatures_are_verified() {
    init_test_logger();
    let mut rng = make_rng(2947294234);
    let key = data::make_secret_key(&mut rng);
    let peer = PeerId::new(key.public_key());
    let config = Config { snapshot_hosts_cache_size: 100, part_selection_cache_batch_size: 1 };
    let cache = SnapshotHostsCache::new(config);

    let info = into_v2(make_snapshot_host_info(&peer, 1, vec![ShardId::new(0)], &key));
    // Carries valid signatures, but over a different snapshot.
    let other = into_v2(make_snapshot_host_info(&peer, 2, vec![ShardId::new(0)], &key));
    let bad_signature = SnapshotHostInfoV2 { signature: other.signature.clone(), ..info.clone() };
    // Older nodes ban whoever relays an invalid legacy signature, even when `signature` is valid.
    let bad_legacy_signature =
        SnapshotHostInfoV2 { legacy_signature: other.legacy_signature, ..info };
    for info in [
        SnapshotHostInfo::V2(bad_signature),
        strip_new_fields(&bad_legacy_signature),
        SnapshotHostInfo::V2(bad_legacy_signature),
    ] {
        let res = cache.insert(vec![Arc::new(info)], HashSet::new).await;
        assert_eq!(
            Some(SnapshotHostInfoError::VerificationError(
                SnapshotHostInfoVerificationError::InvalidSignature
            )),
            res.1
        );
        assert_eq!(0, cache.get_hosts().len());
    }
}

#[tokio::test]
async fn test_full_cache_keeps_known_hosts() {
    init_test_logger();
    let mut rng = make_rng(2947294234);
    let rng = &mut rng;

    let key0 = data::make_secret_key(rng);
    let key1 = data::make_secret_key(rng);
    let key2 = data::make_secret_key(rng);

    let peer0 = PeerId::new(key0.public_key());
    let peer1 = PeerId::new(key1.public_key());
    let peer2 = PeerId::new(key2.public_key());

    let config = Config { snapshot_hosts_cache_size: 2, part_selection_cache_batch_size: 1 };
    let cache = SnapshotHostsCache::new(config);

    // initial inserts to capacity
    let info0 = Arc::new(make_snapshot_host_info(&peer0, 123, sid_vec(&[0, 1, 2, 3]), &key0));
    let res = cache.insert(vec![info0.clone()], HashSet::new).await;
    assert_eq!([&info0].as_set(), unwrap(&res).as_set());
    assert_eq!([&info0].as_set(), cache.get_hosts().iter().collect::<HashSet<_>>());

    let info1 = Arc::new(make_snapshot_host_info(&peer1, 123, sid_vec(&[2]), &key1));
    let res = cache.insert(vec![info1.clone()], HashSet::new).await;
    assert_eq!([&info1].as_set(), unwrap(&res).as_set());
    assert_eq!([&info0, &info1].as_set(), cache.get_hosts().iter().collect::<HashSet<_>>());

    // Activate the sync hash so that the shard-specific host caches are populated.
    // All hosts here share epoch height 123, hence the same sync hash.
    let sync_hash = CryptoHash::hash_borsh(123u64);
    cache.select_host_for_header(&sync_hash, ShardId::new(2));
    let both_listed =
        shard_map(&[(0, &[&peer0]), (1, &[&peer0]), (2, &[&peer0, &peer1]), (3, &[&peer0])]);
    assert_shard_hosts(&cache, sync_hash, both_listed.clone());

    // A new host gets no slot: nothing is stored, so nothing is returned for broadcasting.
    let info2 = Arc::new(make_snapshot_host_info(&peer2, 123, sid_vec(&[1, 3]), &key2));
    let res = cache.insert(vec![info2.clone()], HashSet::new).await;
    assert!(unwrap(&res).is_empty());
    assert_eq!([&info0, &info1].as_set(), cache.get_hosts().iter().collect::<HashSet<_>>());
    assert_shard_hosts(&cache, sync_hash, both_listed);

    // A known host still renews its info in place. The new info names another sync hash, so
    // the host is no longer listed.
    let info1_new = Arc::new(make_snapshot_host_info(&peer1, 124, sid_vec(&[2]), &key1));
    let res = cache.insert(vec![info1_new.clone()], HashSet::new).await;
    assert_eq!([&info1_new].as_set(), unwrap(&res).as_set());
    assert_eq!([&info0, &info1_new].as_set(), cache.get_hosts().iter().collect::<HashSet<_>>());
    assert_shard_hosts(
        &cache,
        sync_hash,
        shard_map(&[(0, &[&peer0]), (1, &[&peer0]), (2, &[&peer0]), (3, &[&peer0])]),
    );
}

#[tokio::test]
async fn test_infos_without_slot_are_not_verified() {
    init_test_logger();
    let mut rng = make_rng(2947294234);
    let rng = &mut rng;

    let key0 = data::make_secret_key(rng);
    let key1 = data::make_secret_key(rng);

    let peer0 = PeerId::new(key0.public_key());
    let peer1 = PeerId::new(key1.public_key());

    let config = Config { snapshot_hosts_cache_size: 1, part_selection_cache_batch_size: 1 };
    let cache = SnapshotHostsCache::new(config);

    // info0 takes the only free slot. info1 has an invalid signature, but there is no slot
    // left for it, so it is dropped without being verified and no error is reported.
    let info0 = Arc::new(make_snapshot_host_info(&peer0, 123, sid_vec(&[0]), &key0));
    let info1_invalid_sig = Arc::new(make_snapshot_host_info(&peer1, 123, sid_vec(&[0]), &key0));
    let res = cache.insert(vec![info0.clone(), info1_invalid_sig], HashSet::new).await;
    assert_eq!([&info0].as_set(), unwrap(&res).as_set());
    assert_eq!([&info0].as_set(), cache.get_hosts().iter().collect::<HashSet<_>>());
}

#[tokio::test]
async fn test_replayed_batch_is_ignored() {
    init_test_logger();
    let mut rng = make_rng(2947294234);
    let rng = &mut rng;

    let config = Config { snapshot_hosts_cache_size: 2, part_selection_cache_batch_size: 1 };
    let cache = SnapshotHostsCache::new(config);

    // A batch with more new hosts than free slots.
    let batch = (0..5)
        .map(|_| {
            let key = data::make_secret_key(rng);
            let peer = PeerId::new(key.public_key());
            Arc::new(make_snapshot_host_info(&peer, 123, sid_vec(&[0]), &key))
        })
        .collect_vec();

    // Only what fits is stored, and only what is stored is returned for broadcasting.
    let res = cache.insert(batch.clone(), HashSet::new).await;
    assert_eq!(2, unwrap(&res).len());
    assert_eq!(res.0.as_set(), cache.get_hosts().iter().collect::<HashSet<_>>());

    // Replaying the batch, or receiving an echo of what was broadcast, changes nothing.
    let res = cache.insert(batch, HashSet::new).await;
    assert!(unwrap(&res).is_empty());
    assert_eq!(2, cache.get_hosts().len());
}

#[tokio::test]
async fn test_reserved_hosts_do_not_need_free_slot() {
    init_test_logger();
    let mut rng = make_rng(2947294234);
    let rng = &mut rng;

    let key0 = data::make_secret_key(rng);
    let key1 = data::make_secret_key(rng);
    let key2 = data::make_secret_key(rng);
    let key3 = data::make_secret_key(rng);

    let peer0 = PeerId::new(key0.public_key());
    let peer1 = PeerId::new(key1.public_key());
    let peer2 = PeerId::new(key2.public_key());
    let peer3 = PeerId::new(key3.public_key());

    let config = Config { snapshot_hosts_cache_size: 1, part_selection_cache_batch_size: 1 };
    let cache = SnapshotHostsCache::new(config);

    // info0 takes the only unreserved slot.
    let info0 = Arc::new(make_snapshot_host_info(&peer0, 123, sid_vec(&[0]), &key0));
    let res = cache.insert(vec![info0.clone()], HashSet::new).await;
    assert_eq!([&info0].as_set(), unwrap(&res).as_set());

    // A validator's host and this node's own info are admitted all the same.
    let validators: HashSet<_> = [peer1.clone()].into_iter().collect();
    let info1 = Arc::new(make_snapshot_host_info(&peer1, 123, sid_vec(&[0]), &key1));
    let res = cache.insert(vec![info1.clone()], || validators.clone()).await;
    assert_eq!([&info1].as_set(), unwrap(&res).as_set());
    let my_info = Arc::new(make_snapshot_host_info(&peer3, 123, sid_vec(&[0]), &key3));
    cache.insert_skip_verify(my_info.clone());

    // They don't take unreserved slots, which stay full.
    let info2 = Arc::new(make_snapshot_host_info(&peer2, 123, sid_vec(&[0]), &key2));
    let res = cache.insert(vec![info2], || validators.clone()).await;
    assert!(unwrap(&res).is_empty());
    assert_eq!(
        [&info0, &info1, &my_info].as_set(),
        cache.get_hosts().iter().collect::<HashSet<_>>()
    );
}

#[tokio::test]
async fn test_validator_holds_one_reserved_slot() {
    init_test_logger();
    let mut rng = make_rng(2947294234);
    let rng = &mut rng;

    let config = Config { snapshot_hosts_cache_size: 1, part_selection_cache_batch_size: 1 };
    let cache = SnapshotHostsCache::new(config);

    // An ordinary host takes the only unreserved slot.
    let ordinary_key = data::make_secret_key(rng);
    let ordinary_peer = PeerId::new(ordinary_key.public_key());
    let ordinary =
        Arc::new(make_snapshot_host_info(&ordinary_peer, 123, sid_vec(&[0]), &ordinary_key));
    let res = cache.insert(vec![ordinary.clone()], HashSet::new).await;
    assert_eq!([&ordinary].as_set(), unwrap(&res).as_set());

    // A validator points its AccountData at one fresh node after another, and each node
    // publishes an info while it is listed.
    let keys = (0..16).map(|_| data::make_secret_key(rng)).collect_vec();
    let peers = keys.iter().map(|key| PeerId::new(key.public_key())).collect_vec();
    let infos = keys
        .iter()
        .zip(&peers)
        .map(|(key, peer)| Arc::new(make_snapshot_host_info(peer, 123, sid_vec(&[0]), key)))
        .collect_vec();
    for (peer, info) in peers.iter().zip(&infos) {
        let res = cache.insert(vec![info.clone()], || [peer.clone()].into_iter().collect()).await;
        assert_eq!([info].as_set(), unwrap(&res).as_set());
    }

    // Only the listed node keeps a reserved slot. The ones before it were dropped.
    assert_eq!([&ordinary, &infos[15]].as_set(), cache.get_hosts().iter().collect::<HashSet<_>>());

    // A dropped node can't renew its way back in without a free slot.
    let renewal = Arc::new(make_snapshot_host_info(&peers[1], 124, sid_vec(&[0]), &keys[1]));
    let res = cache.insert(vec![renewal], || [peers[15].clone()].into_iter().collect()).await;
    assert!(unwrap(&res).is_empty());
    assert_eq!(2, cache.get_hosts().len());
}

#[tokio::test]
async fn test_concurrent_inserts_keep_one_reserved_slot_per_validator() {
    init_test_logger();
    let mut rng = make_rng(2947294234);
    let rng = &mut rng;

    // No unreserved slots, so a node is stored only while its validator lists it.
    let config = Config { snapshot_hosts_cache_size: 0, part_selection_cache_batch_size: 1 };
    let cache = SnapshotHostsCache::new(config);
    let cache = &cache;

    // A validator moves from node to node while inserts are in flight, and each insert carries
    // the node that was listed when it started.
    let keys = (0..16).map(|_| data::make_secret_key(rng)).collect_vec();
    let infos = keys
        .iter()
        .map(|key| {
            let peer = PeerId::new(key.public_key());
            Arc::new(make_snapshot_host_info(&peer, 123, sid_vec(&[0]), key))
        })
        .collect_vec();
    let validators = &Mutex::new(HashSet::new());
    let inserts = infos.iter().map(|info| async move {
        *validators.lock() = [info.peer_id().clone()].into_iter().collect();
        cache.insert(vec![info.clone()], || validators.lock().clone()).await
    });
    join_all(inserts).await;

    // However the inserts interleave, only the node listed last keeps a reserved slot.
    assert_eq!([&infos[15]].as_set(), cache.get_hosts().iter().collect::<HashSet<_>>());
}

#[tokio::test]
async fn test_validator_move_during_verification_keeps_new_node() {
    init_test_logger();
    let mut rng = make_rng(2947294234);
    let rng = &mut rng;

    // No unreserved slots, so a node is stored only while its validator lists it.
    let config = Config { snapshot_hosts_cache_size: 0, part_selection_cache_batch_size: 1 };
    let cache = SnapshotHostsCache::new(config);

    let key1 = data::make_secret_key(rng);
    let key2 = data::make_secret_key(rng);
    let peer1 = PeerId::new(key1.public_key());
    let peer2 = PeerId::new(key2.public_key());
    let info1 = Arc::new(make_snapshot_host_info(&peer1, 123, sid_vec(&[0]), &key1));
    let info2 = Arc::new(make_snapshot_host_info(&peer2, 123, sid_vec(&[0]), &key2));

    // Start node1's insert on a single-worker Rayon pool, so verification cannot run
    // until the first poll returns.
    let validators = Mutex::new([peer1].into_iter().collect::<HashSet<_>>());
    let mut slow_insert = pin!(cache.insert(vec![info1], || validators.lock().clone()));
    let pool = ThreadPoolBuilder::new().num_threads(1).build().unwrap();
    pool.install(|| assert!(slow_insert.as_mut().now_or_never().is_none()));

    // Meanwhile the validator moves to node2, whose info takes the reserved slot.
    *validators.lock() = [peer2].into_iter().collect();
    let res = cache.insert(vec![info2.clone()], || validators.lock().clone()).await;
    assert_eq!([&info2].as_set(), unwrap(&res).as_set());

    // Once verified, the slow insert sees that node1 is no longer listed: it neither evicts
    // node2 nor stores node1.
    let res = slow_insert.await;
    assert!(unwrap(&res).is_empty());
    assert_eq!([&info2].as_set(), cache.get_hosts().iter().collect::<HashSet<_>>());
}

#[tokio::test]
async fn test_discard_frees_slots() {
    init_test_logger();
    let mut rng = make_rng(2947294234);
    let rng = &mut rng;

    let key0 = data::make_secret_key(rng);
    let key1 = data::make_secret_key(rng);

    let peer0 = PeerId::new(key0.public_key());
    let peer1 = PeerId::new(key1.public_key());

    let config = Config { snapshot_hosts_cache_size: 1, part_selection_cache_batch_size: 1 };
    let cache = SnapshotHostsCache::new_with_epoch_retention_window(config, 1);

    let info0 = Arc::new(make_snapshot_host_info(&peer0, 123, sid_vec(&[0]), &key0));
    let info1 = Arc::new(make_snapshot_host_info(&peer1, 125, sid_vec(&[0]), &key1));
    cache.insert(vec![info0], HashSet::new).await;
    let res = cache.insert(vec![info1.clone()], HashSet::new).await;
    assert!(unwrap(&res).is_empty());

    // A host that stops publishing ages out, and its slot goes to the next new host.
    cache.set_current_epoch_height(125);
    let res = cache.insert(vec![info1.clone()], HashSet::new).await;
    assert_eq!([&info1].as_set(), unwrap(&res).as_set());
    assert_eq!([&info1].as_set(), cache.get_hosts().iter().collect::<HashSet<_>>());
}

#[tokio::test]
async fn test_epoch_window() {
    init_test_logger();
    let mut rng = make_rng(2947294234);
    let rng = &mut rng;

    let keys = (0..5).map(|_| data::make_secret_key(rng)).collect_vec();
    let peers = keys.iter().map(|key| PeerId::new(key.public_key())).collect_vec();

    let config = Config { snapshot_hosts_cache_size: 10, part_selection_cache_batch_size: 1 };
    let cache = SnapshotHostsCache::new_with_epoch_retention_window(config, 1);

    let info = |i: usize, epoch_height: EpochHeight| {
        Arc::new(make_snapshot_host_info(&peers[i], epoch_height, sid_vec(&[0]), &keys[i]))
    };

    // Until the epoch of the latest block header is known, infos for any epoch are accepted.
    let res = cache.insert(vec![info(0, 1000)], HashSet::new).await;
    assert_eq!(1, unwrap(&res).len());

    // Once it is known, infos outside the window around it are discarded...
    cache.set_current_epoch_height(123);
    assert!(cache.get_hosts().is_empty());

    // ...and no longer accepted. The window keeps one older epoch and one newer.
    let oldest = info(1, 122);
    let newest = info(2, 124);
    let res = cache
        .insert(vec![oldest.clone(), newest.clone(), info(3, 121), info(4, 125)], HashSet::new)
        .await;
    assert_eq!([&oldest, &newest].as_set(), unwrap(&res).as_set());

    // Infos outside the window are dropped before their signatures are checked.
    let too_new_invalid_sig =
        Arc::new(make_snapshot_host_info(&peers[3], 125, sid_vec(&[0]), &keys[4]));
    let res = cache.insert(vec![too_new_invalid_sig], HashSet::new).await;
    assert!(unwrap(&res).is_empty());
}

#[tokio::test]
async fn test_renewal_across_sync_hashes() {
    init_test_logger();
    let mut rng = make_rng(2947294234);
    let rng = &mut rng;

    let key0 = data::make_secret_key(rng);
    let peer0 = PeerId::new(key0.public_key());

    let config = Config { snapshot_hosts_cache_size: 100, part_selection_cache_batch_size: 1 };
    let cache = SnapshotHostsCache::new(config);

    let info0 = Arc::new(make_snapshot_host_info(&peer0, 123, sid_vec(&[0, 1]), &key0));
    let res = cache.insert(vec![info0.clone()], HashSet::new).await;
    assert_eq!([&info0].as_set(), unwrap(&res).as_set());
    let sync_hash = info0.sync_hash();
    cache.select_host_for_header(&sync_hash, ShardId::new(0));
    assert_shard_hosts(&cache, sync_hash, shard_map(&[(0, &[&peer0]), (1, &[&peer0])]));

    // A host keeps one snapshot. Once it renews to another sync hash, it can't serve the
    // snapshot being synced, so it is no longer listed.
    let info0_other = Arc::new(make_snapshot_host_info(&peer0, 124, sid_vec(&[0, 1]), &key0));
    let res = cache.insert(vec![info0_other.clone()], HashSet::new).await;
    assert_eq!([&info0_other].as_set(), unwrap(&res).as_set());
    assert_shard_hosts(&cache, sync_hash, HashMap::new());

    // A later info for the synced hash lists it again, under that info's shards.
    let info0_back =
        Arc::new(make_snapshot_host_info_for(&peer0, sync_hash, 125, sid_vec(&[1, 2]), &key0));
    let res = cache.insert(vec![info0_back.clone()], HashSet::new).await;
    assert_eq!([&info0_back].as_set(), unwrap(&res).as_set());
    assert_shard_hosts(&cache, sync_hash, shard_map(&[(1, &[&peer0]), (2, &[&peer0])]));
}

#[tokio::test]
async fn test_discard_removes_shard_hosts() {
    init_test_logger();
    let mut rng = make_rng(2947294234);
    let rng = &mut rng;

    let key0 = data::make_secret_key(rng);
    let peer0 = PeerId::new(key0.public_key());

    let config = Config { snapshot_hosts_cache_size: 100, part_selection_cache_batch_size: 1 };
    let cache = SnapshotHostsCache::new_with_epoch_retention_window(config, 1);

    let info0 = Arc::new(make_snapshot_host_info(&peer0, 123, sid_vec(&[0, 1]), &key0));
    let res = cache.insert(vec![info0.clone()], HashSet::new).await;
    assert_eq!([&info0].as_set(), unwrap(&res).as_set());
    let sync_hash = info0.sync_hash();
    cache.select_host_for_header(&sync_hash, ShardId::new(0));
    assert_shard_hosts(&cache, sync_hash, shard_map(&[(0, &[&peer0]), (1, &[&peer0])]));

    // Advancing the epoch past the retention window discards peer0, which must
    // also disappear from the shard caches.
    cache.set_current_epoch_height(125);
    assert!(cache.get_hosts().is_empty());
    assert_eq!(cache.shard_hosts(), HashMap::new());
}

#[tokio::test]
async fn test_discard_after_renewal_removes_shard_hosts() {
    init_test_logger();
    let mut rng = make_rng(2947294234);
    let rng = &mut rng;

    let key0 = data::make_secret_key(rng);
    let peer0 = PeerId::new(key0.public_key());

    let config = Config { snapshot_hosts_cache_size: 100, part_selection_cache_batch_size: 1 };
    let cache = SnapshotHostsCache::new_with_epoch_retention_window(config, 1);

    let sync_hash = CryptoHash::hash_borsh(0u64);
    cache.set_current_epoch_height(10);
    cache.select_host_for_header(&sync_hash, ShardId::new(0));

    let info0 =
        Arc::new(make_snapshot_host_info_for(&peer0, sync_hash, 10, sid_vec(&[0, 1]), &key0));
    let res = cache.insert(vec![info0.clone()], HashSet::new).await;
    assert_eq!([&info0].as_set(), unwrap(&res).as_set());
    let info0_new =
        Arc::new(make_snapshot_host_info_for(&peer0, sync_hash, 11, sid_vec(&[2, 3]), &key0));
    let res = cache.insert(vec![info0_new.clone()], HashSet::new).await;
    assert_eq!([&info0_new].as_set(), unwrap(&res).as_set());
    assert_shard_hosts(&cache, sync_hash, shard_map(&[(2, &[&peer0]), (3, &[&peer0])]));

    // Discarding the host leaves no listings, not even empty ones.
    cache.set_current_epoch_height(13);
    assert!(cache.get_hosts().is_empty());
    assert_eq!(cache.shard_hosts(), HashMap::new());
}

#[tokio::test]
async fn test_renewal_replaces_shard_hosts() {
    init_test_logger();
    let mut rng = make_rng(2947294234);
    let rng = &mut rng;

    let key0 = data::make_secret_key(rng);
    let peer0 = PeerId::new(key0.public_key());

    let config = Config { snapshot_hosts_cache_size: 1, part_selection_cache_batch_size: 1 };
    let cache = SnapshotHostsCache::new(config);

    // A local state request makes `sync_hash` the hash whose hosts are listed by shard.
    let sync_hash = CryptoHash::hash_borsh(0u64);
    cache.set_current_epoch_height(10);
    cache.select_host_for_header(&sync_hash, ShardId::new(0));

    // Each renewal names the same sync hash and shards no earlier info named. Only the
    // latest info's shards stay listed.
    let max_shards = MAX_SHARDS_PER_SNAPSHOT_HOST_INFO as u64;
    for (i, epoch_height) in (10..13).enumerate() {
        cache.set_current_epoch_height(epoch_height);
        let first_shard = i as u64 * max_shards;
        let shards = (first_shard..first_shard + max_shards).map(ShardId::new).collect_vec();
        let info = Arc::new(make_snapshot_host_info_for(
            &peer0,
            sync_hash,
            epoch_height + 1,
            shards.clone(),
            &key0,
        ));
        let res = cache.insert(vec![info.clone()], HashSet::new).await;
        assert_eq!([&info].as_set(), unwrap(&res).as_set(), "current epoch {epoch_height}");

        let shard_hosts = cache.shard_hosts();
        assert_eq!(
            shard_hosts.len(),
            MAX_SHARDS_PER_SNAPSHOT_HOST_INFO,
            "current epoch {epoch_height}"
        );
        let want: HashMap<_, _> =
            shards.into_iter().map(|shard_id| (shard_id, HashSet::from([peer0.clone()]))).collect();
        assert_eq!(shard_hosts, want, "current epoch {epoch_height}");
    }
}

#[tokio::test]
async fn test_renewal_keeps_other_hosts() {
    init_test_logger();
    let mut rng = make_rng(2947294234);
    let rng = &mut rng;

    let key_a = data::make_secret_key(rng);
    let key_b = data::make_secret_key(rng);
    let peer_a = PeerId::new(key_a.public_key());
    let peer_b = PeerId::new(key_b.public_key());

    let config = Config { snapshot_hosts_cache_size: 100, part_selection_cache_batch_size: 1 };
    let cache = SnapshotHostsCache::new(config);

    let sync_hash = CryptoHash::hash_borsh(0u64);
    cache.set_current_epoch_height(10);
    cache.select_host_for_header(&sync_hash, ShardId::new(0));

    let info_a =
        Arc::new(make_snapshot_host_info_for(&peer_a, sync_hash, 10, sid_vec(&[0, 1, 4]), &key_a));
    let info_b =
        Arc::new(make_snapshot_host_info_for(&peer_b, sync_hash, 10, sid_vec(&[0, 3]), &key_b));
    let res = cache.insert(vec![info_a.clone(), info_b.clone()], HashSet::new).await;
    assert_eq!([&info_a, &info_b].as_set(), unwrap(&res).as_set());
    assert_shard_hosts(
        &cache,
        sync_hash,
        shard_map(&[(0, &[&peer_a, &peer_b]), (1, &[&peer_a]), (3, &[&peer_b]), (4, &[&peer_a])]),
    );

    // Peer A's renewal drops shards 0 and 4 and keeps shard 1. Peer B still hosts shard 0.
    let info_a_new =
        Arc::new(make_snapshot_host_info_for(&peer_a, sync_hash, 11, sid_vec(&[1, 2]), &key_a));
    let res = cache.insert(vec![info_a_new.clone()], HashSet::new).await;
    assert_eq!([&info_a_new].as_set(), unwrap(&res).as_set());
    assert_shard_hosts(
        &cache,
        sync_hash,
        shard_map(&[(0, &[&peer_b]), (1, &[&peer_a]), (2, &[&peer_a]), (3, &[&peer_b])]),
    );
}

#[tokio::test]
async fn test_duplicate_shard_ids() {
    init_test_logger();
    let mut rng = make_rng(2947294234);
    let rng = &mut rng;

    let key_a = data::make_secret_key(rng);
    let key_b = data::make_secret_key(rng);
    let peer_a = PeerId::new(key_a.public_key());
    let peer_b = PeerId::new(key_b.public_key());

    let config = Config { snapshot_hosts_cache_size: 100, part_selection_cache_batch_size: 1 };
    let cache = SnapshotHostsCache::new(config);

    let sync_hash = CryptoHash::hash_borsh(0u64);
    cache.select_host_for_header(&sync_hash, ShardId::new(0));

    // Peer A names shard 0, which peer B also hosts, and shard 1, which it hosts alone, twice
    // each.
    let info_a = Arc::new(make_snapshot_host_info_for(
        &peer_a,
        sync_hash,
        10,
        sid_vec(&[0, 0, 1, 1]),
        &key_a,
    ));
    let info_b =
        Arc::new(make_snapshot_host_info_for(&peer_b, sync_hash, 10, sid_vec(&[0]), &key_b));
    insert_all(&cache, &[info_a, info_b]).await;
    assert_shard_hosts(&cache, sync_hash, shard_map(&[(0, &[&peer_a, &peer_b]), (1, &[&peer_a])]));

    let info_a_new =
        Arc::new(make_snapshot_host_info_for(&peer_a, sync_hash, 11, sid_vec(&[1]), &key_a));
    insert_all(&cache, &[info_a_new]).await;
    assert_shard_hosts(&cache, sync_hash, shard_map(&[(0, &[&peer_b]), (1, &[&peer_a])]));
}

#[tokio::test]
async fn test_unlisted_validator_leaves_shard_hosts() {
    init_test_logger();
    let mut rng = make_rng(2947294234);
    let rng = &mut rng;

    let key_v = data::make_secret_key(rng);
    let key_w = data::make_secret_key(rng);
    let peer_v = PeerId::new(key_v.public_key());
    let peer_w = PeerId::new(key_w.public_key());

    // No unreserved slots, so a node is stored only while its validator lists it.
    let config = Config { snapshot_hosts_cache_size: 0, part_selection_cache_batch_size: 1 };
    let cache = SnapshotHostsCache::new(config);

    let sync_hash = CryptoHash::hash_borsh(0u64);
    cache.select_host_for_header(&sync_hash, ShardId::new(0));

    let info_v =
        Arc::new(make_snapshot_host_info_for(&peer_v, sync_hash, 10, sid_vec(&[0]), &key_v));
    let res = cache.insert(vec![info_v.clone()], || [peer_v.clone()].into_iter().collect()).await;
    assert_eq!([&info_v].as_set(), unwrap(&res).as_set());
    assert_shard_hosts(&cache, sync_hash, shard_map(&[(0, &[&peer_v])]));

    // The validator moves to node W. Node V is dropped when W's info is stored.
    let info_w =
        Arc::new(make_snapshot_host_info_for(&peer_w, sync_hash, 10, sid_vec(&[1]), &key_w));
    let res = cache.insert(vec![info_w.clone()], || [peer_w.clone()].into_iter().collect()).await;
    assert_eq!([&info_w].as_set(), unwrap(&res).as_set());
    assert_eq!([&info_w].as_set(), cache.get_hosts().iter().collect::<HashSet<_>>());
    assert_shard_hosts(&cache, sync_hash, shard_map(&[(1, &[&peer_w])]));
}

#[tokio::test]
async fn test_own_renewal_replaces_shard_hosts() {
    init_test_logger();
    let mut rng = make_rng(2947294234);
    let rng = &mut rng;

    let key = data::make_secret_key(rng);
    let peer = PeerId::new(key.public_key());

    let config = Config { snapshot_hosts_cache_size: 0, part_selection_cache_batch_size: 1 };
    let cache = SnapshotHostsCache::new(config);

    let sync_hash = CryptoHash::hash_borsh(0u64);
    cache.select_host_for_header(&sync_hash, ShardId::new(0));

    let my_info =
        Arc::new(make_snapshot_host_info_for(&peer, sync_hash, 10, sid_vec(&[0, 1]), &key));
    cache.insert_skip_verify(my_info.clone());
    assert_eq!(cache.get_host_info(&peer), Some(my_info));
    assert_shard_hosts(&cache, sync_hash, shard_map(&[(0, &[&peer]), (1, &[&peer])]));

    let my_info_new =
        Arc::new(make_snapshot_host_info_for(&peer, sync_hash, 11, sid_vec(&[2]), &key));
    cache.insert_skip_verify(my_info_new.clone());
    assert_eq!(cache.get_host_info(&peer), Some(my_info_new));
    assert_shard_hosts(&cache, sync_hash, shard_map(&[(2, &[&peer])]));
}

#[tokio::test]
async fn test_shard_sets_shrink_when_hosts_leave() {
    init_test_logger();
    let mut rng = make_rng(2947294234);
    let rng = &mut rng;

    let num_hosts = 100;
    let keys = (0..num_hosts).map(|_| data::make_secret_key(rng)).collect_vec();
    let peers = keys.iter().map(|key| PeerId::new(key.public_key())).collect_vec();

    let config =
        Config { snapshot_hosts_cache_size: num_hosts as u32, part_selection_cache_batch_size: 1 };
    let cache = SnapshotHostsCache::new(config);

    let sync_hash = CryptoHash::hash_borsh(0u64);
    let shard_0 = ShardId::new(0);
    cache.select_host_for_header(&sync_hash, shard_0);

    let host_info = |i: usize, epoch_height: EpochHeight, shards: &[u64]| {
        Arc::new(make_snapshot_host_info_for(
            &peers[i],
            sync_hash,
            epoch_height,
            sid_vec(shards),
            &keys[i],
        ))
    };
    let infos = (0..num_hosts).map(|i| host_info(i, 10, &[0])).collect_vec();
    insert_all(&cache, &infos).await;
    assert!(cache.shard_hosts_capacity(shard_0).unwrap() >= num_hosts);

    // All hosts but two move to shard 1, one at a time.
    for i in 2..num_hosts {
        insert_all(&cache, &[host_info(i, 11, &[1])]).await;
    }
    let want = HashMap::from([
        (shard_0, peers[..2].iter().cloned().collect()),
        (ShardId::new(1), peers[2..].iter().cloned().collect()),
    ]);
    assert_shard_hosts(&cache, sync_hash, want);

    // Shard 0's set no longer holds room for 100 hosts. The bound is loose because the set
    // decides how far to round its capacity up.
    let capacity = cache.shard_hosts_capacity(shard_0).unwrap();
    assert!(capacity <= 16, "capacity {capacity}");
}

#[tokio::test]
async fn test_selector_admits_replacement_host() {
    init_test_logger();
    let mut rng = make_rng(2947294234);
    let rng = &mut rng;

    let key_a = data::make_secret_key(rng);
    let key_b = data::make_secret_key(rng);
    let peer_a = PeerId::new(key_a.public_key());
    let peer_b = PeerId::new(key_b.public_key());

    let config = Config { snapshot_hosts_cache_size: 2, part_selection_cache_batch_size: 1 };
    let cache = SnapshotHostsCache::new_with_epoch_retention_window(config, 1);

    let sync_hash = CryptoHash::hash_borsh(0u64);
    let shard_id = ShardId::new(0);
    let select = || cache.select_host_for_part(&sync_hash, shard_id, 0);
    cache.set_current_epoch_height(10);

    let info_a =
        Arc::new(make_snapshot_host_info_for(&peer_a, sync_hash, 9, sid_vec(&[0]), &key_a));
    insert_all(&cache, &[info_a]).await;
    assert_eq!(select(), Some(peer_a.clone()));

    // Peer B joins, then peer A ages out. The shard again has one host.
    let info_b =
        Arc::new(make_snapshot_host_info_for(&peer_b, sync_hash, 10, sid_vec(&[0]), &key_b));
    insert_all(&cache, &[info_b]).await;
    cache.set_current_epoch_height(11);
    assert_shard_hosts(&cache, sync_hash, shard_map(&[(0, &[&peer_b])]));
    for _ in 0..3 {
        assert_eq!(select(), Some(peer_b.clone()));
    }
}

#[tokio::test]
async fn test_selector_keeps_request_counts() {
    init_test_logger();
    let mut rng = make_rng(2947294234);

    let shard_id = ShardId::new(0);
    let part_idx = 0;
    let keys = keys_by_priority(&mut rng, 3, shard_id, part_idx);
    let peers = keys.iter().map(|key| PeerId::new(key.public_key())).collect_vec();

    let config = Config { snapshot_hosts_cache_size: 3, part_selection_cache_batch_size: 3 };
    let cache = SnapshotHostsCache::new_with_epoch_retention_window(config, 1);

    let sync_hash = CryptoHash::hash_borsh(0u64);
    let select = || cache.select_host_for_part(&sync_hash, shard_id, part_idx);
    cache.set_current_epoch_height(10);

    // Host 1's info is an epoch older than the others.
    let infos = [(0, 10), (1, 9), (2, 10)].map(|(i, epoch_height)| {
        Arc::new(make_snapshot_host_info_for(
            &peers[i],
            sync_hash,
            epoch_height,
            sid_vec(&[0]),
            &keys[i],
        ))
    });
    insert_all(&cache, &infos).await;
    // Each host is tried once in priority order, then host 0 again.
    for i in [0, 1, 2, 0] {
        assert_eq!(select(), Some(peers[i].clone()), "want host {i}");
    }

    // Host 1 ages out. Host 2 has been tried fewer times than host 0, so it goes next.
    cache.set_current_epoch_height(11);
    assert_shard_hosts(&cache, sync_hash, shard_map(&[(0, &[&peers[0], &peers[2]])]));
    for i in [2, 0, 2] {
        assert_eq!(select(), Some(peers[i].clone()), "want host {i}");
    }
}

#[tokio::test]
async fn test_selector_drops_host_that_renews_away() {
    init_test_logger();
    let mut rng = make_rng(2947294234);

    let shard_id = ShardId::new(0);
    let part_idx = 0;
    let keys = keys_by_priority(&mut rng, 2, shard_id, part_idx);
    let peers = keys.iter().map(|key| PeerId::new(key.public_key())).collect_vec();

    let config = Config { snapshot_hosts_cache_size: 2, part_selection_cache_batch_size: 2 };
    let cache = SnapshotHostsCache::new(config);

    let sync_hash = CryptoHash::hash_borsh(0u64);
    let select = || cache.select_host_for_part(&sync_hash, shard_id, part_idx);
    let host_info = |i: usize, epoch_height: EpochHeight, shards: &[u64]| {
        Arc::new(make_snapshot_host_info_for(
            &peers[i],
            sync_hash,
            epoch_height,
            sid_vec(shards),
            &keys[i],
        ))
    };

    insert_all(&cache, &[host_info(0, 10, &[0]), host_info(1, 10, &[0])]).await;
    for i in [0, 1] {
        assert_eq!(select(), Some(peers[i].clone()), "want host {i}");
    }

    // Host 0 renews and moves to shard 1. It is still stored, but no longer hosts shard 0.
    insert_all(&cache, &[host_info(0, 11, &[1])]).await;
    assert_shard_hosts(&cache, sync_hash, shard_map(&[(0, &[&peers[1]]), (1, &[&peers[0]])]));
    for _ in 0..3 {
        assert_eq!(select(), Some(peers[1].clone()));
    }

    // Once host 1 moves too, shard 0 has no hosts.
    insert_all(&cache, &[host_info(1, 11, &[1])]).await;
    assert_shard_hosts(&cache, sync_hash, shard_map(&[(1, &[&peers[0], &peers[1]])]));
    assert_eq!(select(), None);
}

// In each test, we will have a list of these, where they will indicate the function we
// should call on the SnapshotHostsCache, and in the case of CallSelect, also the return value
// we should expect to get, in this case expressed as the rank of the returned PeerId by priority score
#[derive(Debug)]
enum SelectPeerAction {
    // CallSelect(epoch_height, wanted)
    CallSelect(EpochHeight, Option<usize>),
    /// CallSetEpoch(epoch_height) Sets the current epoch height for the cache.
    CallSetEpoch(EpochHeight),
    /// InsertHosts(hosts, epoch_height, expected_insert_count) Inserts the given hosts into the cache for the given epoch height.
    InsertHosts(&'static [usize], EpochHeight, usize),
    /// CheckNumberOfHosts(expected_number_of_hosts) Checks that the number of hosts in the cache is equal to the expected number of hosts.
    CheckNumberOfHosts(usize),
}

struct SelectPeerTest {
    name: &'static str,
    num_peers: usize,
    part_selection_cache_batch_size: u32,
    actions: &'static [SelectPeerAction],
}

const FIRST_EPOCH_HEIGHT: EpochHeight = 123;

static SELECT_PEER_CASES: &[SelectPeerTest] = &[
    SelectPeerTest {
        name: "test_select_peer_2_peers",
        num_peers: 2,
        part_selection_cache_batch_size: 1,
        actions: &[
            SelectPeerAction::CallSelect(FIRST_EPOCH_HEIGHT, None),
            SelectPeerAction::InsertHosts(&[0, 1], FIRST_EPOCH_HEIGHT, 2),
            SelectPeerAction::CheckNumberOfHosts(2),
            SelectPeerAction::CallSetEpoch(FIRST_EPOCH_HEIGHT),
            SelectPeerAction::CallSelect(FIRST_EPOCH_HEIGHT, Some(0)),
            SelectPeerAction::CallSelect(FIRST_EPOCH_HEIGHT, Some(1)),
            SelectPeerAction::CallSelect(FIRST_EPOCH_HEIGHT, Some(0)),
        ],
    },
    SelectPeerTest {
        name: "test_select_peer_3_peers",
        num_peers: 3,
        part_selection_cache_batch_size: 1,
        actions: &[
            SelectPeerAction::CallSelect(FIRST_EPOCH_HEIGHT, None),
            SelectPeerAction::CallSelect(FIRST_EPOCH_HEIGHT, None),
            SelectPeerAction::InsertHosts(&[1, 2], FIRST_EPOCH_HEIGHT, 2),
            SelectPeerAction::CheckNumberOfHosts(2),
            SelectPeerAction::CallSetEpoch(FIRST_EPOCH_HEIGHT),
            SelectPeerAction::CallSelect(FIRST_EPOCH_HEIGHT, Some(1)),
            SelectPeerAction::CallSelect(FIRST_EPOCH_HEIGHT, Some(2)),
            SelectPeerAction::CallSelect(FIRST_EPOCH_HEIGHT, Some(1)),
            SelectPeerAction::InsertHosts(&[0], FIRST_EPOCH_HEIGHT, 1),
            SelectPeerAction::CheckNumberOfHosts(3),
            SelectPeerAction::CallSelect(FIRST_EPOCH_HEIGHT, Some(0)),
            // Now 0 and 2 have been returned once and 1 has been returned twice.
            // We should go back to 0 and 2 once each, when each peer will have been returned twice.
            // Then after that it's just a normal looking round robin
            SelectPeerAction::CallSelect(FIRST_EPOCH_HEIGHT, Some(0)),
            SelectPeerAction::CallSelect(FIRST_EPOCH_HEIGHT, Some(2)),
            SelectPeerAction::CallSelect(FIRST_EPOCH_HEIGHT, Some(0)),
            SelectPeerAction::CallSelect(FIRST_EPOCH_HEIGHT, Some(1)),
            SelectPeerAction::CallSelect(FIRST_EPOCH_HEIGHT, Some(2)),
        ],
    },
    SelectPeerTest {
        name: "test_select_peer_5_peers",
        num_peers: 5,
        part_selection_cache_batch_size: 2,
        actions: &[
            SelectPeerAction::CallSelect(FIRST_EPOCH_HEIGHT, None),
            SelectPeerAction::InsertHosts(&[2, 3], FIRST_EPOCH_HEIGHT, 2),
            SelectPeerAction::CallSetEpoch(FIRST_EPOCH_HEIGHT),
            SelectPeerAction::CallSelect(FIRST_EPOCH_HEIGHT, Some(2)),
            SelectPeerAction::CallSelect(FIRST_EPOCH_HEIGHT, Some(3)),
            SelectPeerAction::InsertHosts(&[0, 1, 4], FIRST_EPOCH_HEIGHT, 3),
            SelectPeerAction::CheckNumberOfHosts(5),
            SelectPeerAction::CallSelect(FIRST_EPOCH_HEIGHT, Some(0)),
            SelectPeerAction::CallSelect(FIRST_EPOCH_HEIGHT, Some(1)),
            SelectPeerAction::CallSelect(FIRST_EPOCH_HEIGHT, Some(4)),
            SelectPeerAction::CallSelect(FIRST_EPOCH_HEIGHT, Some(0)),
        ],
    },
    SelectPeerTest {
        name: "test_select_peer_5_peers_insert_older",
        num_peers: 5,
        part_selection_cache_batch_size: 2,
        actions: &[
            SelectPeerAction::CallSelect(FIRST_EPOCH_HEIGHT, None),
            SelectPeerAction::InsertHosts(&[2, 3], FIRST_EPOCH_HEIGHT, 2),
            SelectPeerAction::CallSetEpoch(FIRST_EPOCH_HEIGHT),
            SelectPeerAction::CallSelect(FIRST_EPOCH_HEIGHT, Some(2)),
            SelectPeerAction::CallSelect(FIRST_EPOCH_HEIGHT, Some(3)),
            SelectPeerAction::InsertHosts(&[3, 1, 4], FIRST_EPOCH_HEIGHT, 2),
            SelectPeerAction::CheckNumberOfHosts(4),
            SelectPeerAction::CallSelect(FIRST_EPOCH_HEIGHT, Some(1)),
            SelectPeerAction::CallSelect(FIRST_EPOCH_HEIGHT, Some(4)),
            SelectPeerAction::CallSelect(FIRST_EPOCH_HEIGHT, Some(1)),
        ],
    },
    SelectPeerTest {
        name: "test_select_insert_new_epoch_hosts",
        num_peers: 5,
        part_selection_cache_batch_size: 2,
        actions: &[
            SelectPeerAction::CallSelect(FIRST_EPOCH_HEIGHT, None),
            SelectPeerAction::InsertHosts(&[2, 3], FIRST_EPOCH_HEIGHT, 2),
            SelectPeerAction::CallSetEpoch(FIRST_EPOCH_HEIGHT),
            SelectPeerAction::CallSelect(FIRST_EPOCH_HEIGHT, Some(2)),
            SelectPeerAction::CallSelect(FIRST_EPOCH_HEIGHT, Some(3)),
            SelectPeerAction::InsertHosts(&[1, 4], FIRST_EPOCH_HEIGHT + 1, 2),
            SelectPeerAction::CheckNumberOfHosts(4),
            SelectPeerAction::CallSelect(FIRST_EPOCH_HEIGHT, Some(2)),
            SelectPeerAction::CallSelect(FIRST_EPOCH_HEIGHT, Some(3)),
            SelectPeerAction::CallSetEpoch(FIRST_EPOCH_HEIGHT + 2),
            SelectPeerAction::CheckNumberOfHosts(2),
            SelectPeerAction::CallSelect(FIRST_EPOCH_HEIGHT + 1, Some(1)),
            SelectPeerAction::CallSelect(FIRST_EPOCH_HEIGHT + 1, Some(4)),
            SelectPeerAction::CallSelect(FIRST_EPOCH_HEIGHT + 1, Some(1)),
        ],
    },
    SelectPeerTest {
        name: "test_select_insert_old_epoch_hosts",
        num_peers: 5,
        part_selection_cache_batch_size: 2,
        actions: &[
            SelectPeerAction::CallSelect(FIRST_EPOCH_HEIGHT, None),
            SelectPeerAction::InsertHosts(&[2, 3], FIRST_EPOCH_HEIGHT, 2),
            SelectPeerAction::CheckNumberOfHosts(2),
            SelectPeerAction::CallSetEpoch(FIRST_EPOCH_HEIGHT),
            SelectPeerAction::CallSelect(FIRST_EPOCH_HEIGHT, Some(2)),
            SelectPeerAction::CallSelect(FIRST_EPOCH_HEIGHT, Some(3)),
            SelectPeerAction::InsertHosts(&[3, 1, 4], FIRST_EPOCH_HEIGHT - 2, 0),
            SelectPeerAction::CheckNumberOfHosts(2),
            SelectPeerAction::CallSelect(FIRST_EPOCH_HEIGHT, Some(2)),
            SelectPeerAction::CallSelect(FIRST_EPOCH_HEIGHT, Some(3)),
            SelectPeerAction::CallSelect(FIRST_EPOCH_HEIGHT, Some(2)),
        ],
    },
    SelectPeerTest {
        name: "test_number_of_hosts",
        num_peers: 7,
        part_selection_cache_batch_size: 2,
        actions: &[
            SelectPeerAction::InsertHosts(&[0, 1], FIRST_EPOCH_HEIGHT - 1, 2),
            SelectPeerAction::InsertHosts(&[2, 3], FIRST_EPOCH_HEIGHT, 2),
            SelectPeerAction::InsertHosts(&[4, 5], FIRST_EPOCH_HEIGHT + 1, 2),
            SelectPeerAction::InsertHosts(&[5, 6], FIRST_EPOCH_HEIGHT + 2, 2),
            SelectPeerAction::CheckNumberOfHosts(7),
            // The window is one epoch either side of the current one: 5 and 6 are too new.
            SelectPeerAction::CallSetEpoch(FIRST_EPOCH_HEIGHT),
            SelectPeerAction::CheckNumberOfHosts(5),
            SelectPeerAction::CallSetEpoch(FIRST_EPOCH_HEIGHT + 1),
            SelectPeerAction::CheckNumberOfHosts(3),
            SelectPeerAction::CallSetEpoch(FIRST_EPOCH_HEIGHT + 2),
            SelectPeerAction::CheckNumberOfHosts(1),
            SelectPeerAction::CallSetEpoch(FIRST_EPOCH_HEIGHT + 3),
            SelectPeerAction::CheckNumberOfHosts(0),
        ],
    },
];

async fn run_select_peer_test(
    test_name: &'static str,
    actions: &[SelectPeerAction],
    keys: &[SecretKey],
    part_idx: StatePartIndex,
    part_selection_cache_batch_size: u32,
) {
    let config =
        Config { snapshot_hosts_cache_size: keys.len() as u32, part_selection_cache_batch_size };
    let cache = SnapshotHostsCache::new_with_epoch_retention_window(config, 1);

    tracing::debug!(test_name, "start");

    for action in actions {
        tracing::debug!(test_name, ?action, "run");
        match action {
            SelectPeerAction::InsertHosts(hosts, epoch_height, expected_insert_count) => {
                let new_hosts = make_snapshot_hosts_info(hosts, keys, *epoch_height);
                let requested_insert_count = new_hosts.len();
                let (res, err) = cache.insert(new_hosts, HashSet::new).await;
                assert_eq!(
                    res.len(),
                    *expected_insert_count,
                    "{test_name} insert should return the expected number of hosts"
                );
                assert!(requested_insert_count == *expected_insert_count || err.is_none());
            }
            SelectPeerAction::CallSetEpoch(epoch_height) => {
                cache.set_current_epoch_height(*epoch_height);
            }
            SelectPeerAction::CallSelect(epoch_height, wanted) => {
                let sync_hash = CryptoHash::hash_borsh(epoch_height);
                let peer = cache.select_host_for_part(&sync_hash, ShardId::new(0), part_idx);
                let wanted = match wanted {
                    Some(idx) => Some(PeerId::new(keys[*idx].public_key())),
                    None => None,
                };
                assert!(peer == wanted, "{test_name} got: {:?} want: {:?}", peer, wanted);
            }
            SelectPeerAction::CheckNumberOfHosts(expected_number_of_hosts) => {
                assert_eq!(cache.get_hosts().len(), *expected_number_of_hosts);
            }
        }
    }
}

fn make_snapshot_hosts_info(
    hosts: &[usize],
    keys: &[SecretKey],
    epoch_height: EpochHeight,
) -> Vec<Arc<SnapshotHostInfo>> {
    hosts
        .iter()
        .map(|&host| {
            let key = &keys[host];
            let peer_id = PeerId::new(key.public_key());
            Arc::new(make_snapshot_host_info(&peer_id, epoch_height, sid_vec(&[0, 1, 2, 3]), key))
        })
        .collect()
}

#[tokio::test]
async fn test_select_peer() {
    init_test_logger();
    let mut rng = make_rng(2947294234);
    let part_id = 0;
    let num_peers = SELECT_PEER_CASES.iter().map(|t| t.num_peers).max().unwrap();
    let keys = keys_by_priority(&mut rng, num_peers, ShardId::new(0), part_id);

    for t in SELECT_PEER_CASES {
        run_select_peer_test(
            t.name,
            &t.actions,
            &keys[..t.num_peers],
            part_id,
            t.part_selection_cache_batch_size,
        )
        .await;
    }
}
