use crate::setup::builder::TestLoopBuilder;
use crate::setup::network_rules::NetworkRequestsMatcher;
use crate::utils::account::{create_account_id, create_validator_id};
use assert_matches::assert_matches;
use near_async::time::Duration;
use near_network::types::NetworkRequests;
use near_o11y::testonly::init_test_logger;
use near_primitives::spice::partial_data::{
    SpiceCodedDataIdentifier, SpiceDataBody, SpiceDataIdentifier,
};
use near_primitives::types::{Balance, Gas, SpiceChunkId};
use near_primitives::views::FinalExecutionStatus;
use parking_lot::Mutex;
use std::collections::HashSet;
use std::sync::Arc;

/// Size of the storage proof garbage, in the runtime's megabytes of 1_000_000 bytes.
const GARBAGE_SIZE_MBS: u64 = 20;

#[test]
#[cfg_attr(not(feature = "protocol_feature_spice"), ignore)]
fn test_spice_large_witness_is_certified() {
    init_test_logger();

    // Setup: two producers and two chunk validators that track no shard. The producers hold less
    // than 2/3 of the stake, so certifying a chunk needs an endorsement made from its witness.
    let num_producers = 2;
    let num_chunk_validators = 2;
    // `validators` names the producers first, then the chunk validators.
    let chunk_validator_accounts: Vec<_> =
        (num_producers..num_producers + num_chunk_validators).map(create_validator_id).collect();
    let user = create_account_id("user");
    let mut env = TestLoopBuilder::new()
        .validators(num_producers, num_chunk_validators)
        .add_user_account(&user, Balance::from_near(10))
        .build();
    let large_witness_chunks: Arc<Mutex<Vec<SpiceChunkId>>> = Arc::new(Mutex::new(Vec::new()));
    for index in 0..env.node_datas.len() {
        let large_witness_chunks = large_witness_chunks.clone();
        env.node_network(index).observe_messages(
            NetworkRequestsMatcher::new(|request| {
                matches!(request, NetworkRequests::SpicePartialData { .. })
            }),
            move |request| {
                let NetworkRequests::SpicePartialData { partial_data, .. } = request else {
                    return;
                };
                let SpiceDataIdentifier::Coded(SpiceCodedDataIdentifier::Witness {
                    block_hash,
                    shard_id,
                }) = partial_data.id()
                else {
                    return;
                };
                let SpiceDataBody::Coded { commitment, .. } = partial_data.body();
                if commitment.encoded_length > GARBAGE_SIZE_MBS * 1_000_000 {
                    let chunk_id = SpiceChunkId { block_hash: *block_hash, shard_id: *shard_id };
                    large_witness_chunks.lock().push(chunk_id);
                }
            },
        );
    }
    let witness_endorsed_chunks: Arc<Mutex<HashSet<SpiceChunkId>>> =
        Arc::new(Mutex::new(HashSet::new()));
    for account_id in &chunk_validator_accounts {
        let witness_endorsed_chunks = witness_endorsed_chunks.clone();
        env.node_network_for_account(account_id).observe_messages(
            NetworkRequestsMatcher::new(|request| {
                matches!(request, NetworkRequests::SpiceChunkEndorsement(..))
            }),
            move |request| {
                let NetworkRequests::SpiceChunkEndorsement(_, endorsement) = request else {
                    return;
                };
                witness_endorsed_chunks.lock().insert(endorsement.chunk_id().clone());
            },
        );
    }

    // Apply: the runtime records the garbage into the storage proof before it looks up the code,
    // so the call fails on the missing contract but its chunk's witness carries the garbage.
    let tx = env.validator().tx_call(
        &user,
        &user,
        &format!("internal_record_storage_garbage_{GARBAGE_SIZE_MBS}"),
        vec![],
        Balance::ZERO,
        Gas::from_teragas(300),
    );
    let outcome = env.validator_runner().execute_tx(tx, Duration::seconds(20)).unwrap();
    assert_matches!(outcome.status, FinalExecutionStatus::Failure(_));

    // Check: a chunk validator endorsed the chunk from its large witness, and certification moved
    // past it.
    let height = env.validator().head().height;
    env.validator_runner().run_until_certified(height + 5);
    let large_witness_chunks = large_witness_chunks.lock().clone();
    assert!(!large_witness_chunks.is_empty(), "no witness over {GARBAGE_SIZE_MBS} MB was sent");
    let witness_endorsed_chunks = witness_endorsed_chunks.lock();
    for chunk_id in &large_witness_chunks {
        assert!(
            witness_endorsed_chunks.contains(chunk_id),
            "no endorsement from the witness of {chunk_id:?}"
        );
    }
}
