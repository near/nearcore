# Economics

`This is under heavy development`

## Units

| Name | Value |
| - | - |
| yoctoNEAR | smallest indivisible amount of native currency *NEAR*. |
| NEAR | `10**24` yoctoNEAR |
| block | smallest on-chain unit of time |
| gas | unit to measure usage of blockchain |

## General Parameters

| Name | Value |
| - | - |
| `INITIAL_SUPPLY` | `10**33` yoctoNEAR |
| `MIN_GAS_PRICE` | `10**8` yoctoNEAR (0.0001 NEAR per Tgas) |
| `MAX_GAS_PRICE` | `20 * MIN_GAS_PRICE` = `2 * 10**9` yoctoNEAR |
| `REWARD_PCT_PER_YEAR` | `0.025` |
| `EPOCH_LENGTH` | `43,200` blocks |
| `TREASURY_PCT` | `0.1` |
| `TREASURY_ACCOUNT_ID` | `treasury.near` on mainnet (genesis field `protocol_treasury_account`) |
| `CONTRACT_PCT` | `0.3` up to protocol version 86, `0` from protocol version 87 |
| `ADJ_FEE` | `0.01` |
| `NUM_BLOCK_PRODUCER_SEATS` | `100` |
| `NUM_CHUNK_PRODUCER_SEATS` | `100` |
| `NUM_CHUNK_VALIDATOR_SEATS` | `500` |
| `ONLINE_THRESHOLD_MIN` | `0.9` |
| `ONLINE_THRESHOLD_MAX` | `0.99` |
| `BLOCK_PRODUCER_KICKOUT_THRESHOLD` | `0.8` |
| `CHUNK_PRODUCER_KICKOUT_THRESHOLD` | `0.8` |
| `CHUNK_VALIDATOR_KICKOUT_THRESHOLD` | `0.7` |

## General Variables

| Name | Description | Initial value |
| - | - | - |
| `totalSupply[t]` | Total supply of NEAR at given epoch[t] | `INITIAL_SUPPLY` |
| `gasPrice[t]` | The cost of 1 unit of *gas* in NEAR tokens (see Transaction Fees section below) | Genesis `min_gas_price` (`10**9` yoctoNEAR on mainnet) |
| `storageAmountPerByte[t]` | Runtime parameter `storage_amount_per_byte`. It is `10**19` yoctoNEAR (1 NEAR per 100 kB) from protocol version 42 and does not change after that. | `10**20` yoctoNEAR on mainnet |

## Issuance

The protocol sets a ceiling for the maximum issuance of tokens, and dynamically decreases this issuance depending on the amount of total fees in the system.

| Name | Description |
| - | - |
| `reward[t]` | `totalSupply[t]` * `REWARD_PCT_PER_YEAR` * `epochTime[t]` / `NUM_SECONDS_IN_A_YEAR` |
| `minted[t]` | The amount minted in epoch[t]. It is the treasury reward plus the rewards that validators earned, so it is at most `reward[t]`. See [Validator Rewards Calculation](#validator-rewards-calculation). |
| `epochFee[t]` | The tokens burnt in epoch[t], such as transaction fees. |
| `issuance[t]` | The net change of the total supply in epoch[t], `issuance[t] = minted[t] - epochFee[t]` |

Where `totalSupply[t]` is the total number of tokens in the system at a given time *t* and `epochTime[t]` is the
duration of the epoch in seconds.
If `epochFee[t] > minted[t]` the issuance is negative, thus the `totalSupply[t]` decreases in given epoch.

## Transaction Fees

Each transaction before inclusion must buy gas enough to cover the cost of bandwidth and execution.

Gas unifies execution and bytes of bandwidth usage of blockchain. Each WASM instruction or pre-compiled function gets assigned an amount of gas based on measurements on common-denominator computer. Same goes for weighting the used bandwidth based on general unified costs.

Gas is priced dynamically in `NEAR` tokens. At each block `t`, we update `gasPrice[t] = gasPrice[t - 1] * (1 + (gasUsed[t - 1] / gasLimit[t - 1] - 0.5) * ADJ_FEE)`.
The result is limited to the range from `MIN_GAS_PRICE` to `MAX_GAS_PRICE`.
If block `t - 1` included no new chunks, the gas price does not change.

Here `gasUsed[t]` is the sum of the gas used by the new chunks in block `t`.
For each new chunk, its gas used is the gas that transactions and receipts burnt when the previous chunk of the same shard was applied.
`gasLimit[t]` is the sum of the gas limits of the new chunks in block `t`.
The gas limit of a shard is fixed. It is 1000 Tgas (`10**15` gas) on mainnet. Chunk producers cannot change it.

## State Stake

Amount of `NEAR` on the account represents right for this account to take portion of the blockchain's overall global state. Transactions fail if account doesn't have enough balance to cover the storage required for given account.

```python
def check_storage_cost(account):
    # Compute requiredAmount given size of the account.
    requiredAmount = sizeOf(account) * storageAmountPerByte
    return Ok() if account.amount + account.locked >= requiredAmount else Error(requiredAmount)

# Check when transaction is received to verify that it is valid.
def verify_transaction(tx, signer_account):
    # ...
    # Updates signer's account with the amount it will have after executing this tx.
    update_post_amount(signer_account, tx)
    result = check_storage_cost(signer_account)
    # If enough balance OR account is been deleted by the owner.
    if not result.ok() or DeleteAccount(tx.signer_id) in tx.actions:
        assert LackBalanceForState(signer_id: tx.signer_id, amount: result.err())

# After account touched / changed, we check it still has enough balance to cover it's storage.
def on_account_change(block_height, account):
    # ... execute transaction / receipt changes ...
    # Validate post-condition and revert if it fails.
    result = check_storage_cost(sender_account)
    if not result.ok():
        assert LackBalanceForState(signer_id: tx.signer_id, amount: result.err())
```

Where `sizeOf(account)` includes size of `account_id`, `account` structure and size of all the data stored under the account.

## Validators

NEAR validators provide their resources in exchange for a reward `epochReward[t]`, where [t] represents the considered epoch

| Name | Description |
| - | - |
| `epochReward[t]` | `= coinbaseReward[t] * (1 - TREASURY_PCT)`. This is the most that validators can earn in epoch[t], shared by stake and scaled by uptime. It equals `validator_reward_pool[t]` in [Validator Rewards Calculation](#validator-rewards-calculation). The part that validators do not earn is not minted. Validators do not receive transaction fees (see [Contract Rewards](#contract-rewards)). |
| `coinbaseReward[t]` | The reward budget of epoch[t]. It is the part of a yearly budget of `REWARD_PCT_PER_YEAR` of the total supply, in proportion to the duration of the epoch. It equals `total_reward[t]` in [Validator Rewards Calculation](#validator-rewards-calculation). |


### Validator Selection

```rust
struct Proposal {
    account_id: AccountId,
    stake: Balance,
    public_key: PublicKey,
}
```

During the epoch, outcome of staking transactions produce `proposals`, which are collected, in the form of `Proposal`s.
There is one type of proposal. The same proposals select block producers, chunk producers and chunk validators. See [Selecting Chunk and Block Producers](../ChainSpec/SelectingBlockProducers.md)
for more information.
At the end of every epoch `T`, next algorithm gets executed to determine validators for epoch `T + 2`:

1. For every validator in `epoch[T]` determine `num_blocks_produced`, `num_chunks_produced` and `num_endorsements_produced` based on what they produced during the epoch.
2. Remove validators of `epoch[T]` by the [kickout rules](#kickout-rules) below.
3. Collect `proposals`. Also include every validator of epoch `T + 1` that step 2 did not remove. A validator whose proposal has zero stake is removed. For each remaining validator of epoch `T + 1`, take the stake of its new proposal, or its current stake if it made no new proposal, and add its reward for `epoch[T]`. A proposal from an account that is not a validator of epoch `T + 1` keeps its proposed stake, and no reward is added to it.
4. Use the chunk/block producer selection algorithms outlined in [Selecting Chunk and Block Producers](../ChainSpec/SelectingBlockProducers.md).

#### Kickout rules

Step 2 removes validators that produced too little, and block producers that signaled an old protocol version.
The stake exemption and the keep-one rule below protect validators only from removals for producing too little.
They do not apply to the protocol version rule or to validators that unstake (see step 3).

**Performance thresholds.** A validator is removed for producing too little in `epoch[T]` if:

- `num_blocks_produced < num_blocks_expected * BLOCK_PRODUCER_KICKOUT_THRESHOLD` or `num_chunks_produced < num_chunks_expected * CHUNK_PRODUCER_KICKOUT_THRESHOLD`;
- or it was not expected to produce any blocks or chunks, and `num_endorsements_produced < num_endorsements_expected * CHUNK_VALIDATOR_KICKOUT_THRESHOLD`.

**Stake exemption.** Some validators are exempt from the performance removals, so that one epoch does not remove too much stake when many validators are below the thresholds.
The epoch config parameter `validator_max_kickout_stake_perc` sets the limit. It is 30 on mainnet.
Validators are sorted by online ratio, from the best to the worst.
The online ratio here is the mean of the block, chunk and endorsement production ratios, counting only the roles where the validator was expected to produce something.
Unlike the reward calculation below, this rule uses the endorsement ratio as it is.
Validators with the same online ratio are ordered by stake, higher stake first, and then by account ID in descending order.
In this order, validators are exempt until the exempt stake is at least `100 - validator_max_kickout_stake_perc` percent of the total stake of `epoch[T]` (70% on mainnet).
A validator that was kicked out in the previous epoch cannot be exempt.

**Keep-one rule.** If every validator of `epoch[T]` is either removed for producing too little or was kicked out in the previous epoch, one validator is kept.
It is the validator with the most produced blocks among the validators that were not kicked out in the previous epoch.
On a tie, the validator that comes first in the validator list is kept.
If every validator was kicked out in the previous epoch, no validator is kept.

**Protocol version rule.** Block producers are also removed if the last block they produced in `epoch[T]` signaled a protocol version lower than the protocol version chosen for epoch `T + 2`.
Proposals that such a validator makes in epoch `T + 1` are ignored.

**Early chunk producer exclusion.** From protocol version 87, a chunk producer can also lose its chunk slots during the epoch.
The check starts when the last final block is at least 1000 blocks into the epoch. It uses the produced and missed chunk counts up to that block.
A chunk producer is excluded on a shard if it has missed at least 100 chunks on that shard in this epoch and produced less than 80% of its expected chunks there.
While it is excluded, its chunk slots on that shard go to the other chunk producers of the shard.
The excluded set is computed again for every block, so it can change during the epoch.
At least one chunk producer is always kept for each shard. If every chunk producer of a shard would be excluded, the one with the highest ratio of produced to expected chunks stays eligible, even if it was excluded before.
The end-of-epoch stake exemption, and the rule that keeps one validator when all validators would be kicked out, do not apply to early exclusion.
The excluded producer stays a validator until the end of the epoch. The end-of-epoch performance thresholds above then decide whether step 2 of the validator selection removes it.

### Validator Rewards Calculation

Note: all calculations are done in Rational numbers.

Total reward every epoch `t` is equal to:

```python
total_reward[t] = floor(totalSupply * max_inflation_rate * epoch_duration / NUM_SECONDS_IN_A_YEAR)
```

Here `max_inflation_rate` is the yearly inflation rate from the epoch config. It is 1/40 (2.5%) on mainnet.
`totalSupply` is taken from the last block in the epoch.
`epoch_duration` is the time in seconds from the last block of the previous epoch to the last block of this epoch.
`NUM_SECONDS_IN_A_YEAR` is `31,536,000` (365 days).
Block timestamps are in nanoseconds.
The code uses the duration in nanoseconds and divides by `NUM_SECONDS_IN_A_YEAR * 10**9`. So only the final result is rounded down.

After that a fraction of the reward goes to the treasury and the remaining amount will be used for computing validator rewards:

```python
treasury_reward[t] = floor(total_reward[t] * protocol_reward_rate)
validator_reward_pool[t] = total_reward[t] - treasury_reward[t]
```

`protocol_reward_rate` is `TREASURY_PCT`. It is 1/10 on mainnet.
The treasury gets `treasury_reward[t]` in every epoch, regardless of what the validators earn.

Validators removed for producing too few blocks, chunks or chunk endorsements (see [Kickout rules](#kickout-rules)) get no reward.
Validators kicked out for other reasons, such as an old protocol version, are rewarded by the same rules as other validators.
For all other validators, uptime is the mean of the block, chunk and chunk endorsement ratios, adjusted with the `ONLINE_THRESHOLD_MIN` and `ONLINE_THRESHOLD_MAX` parameters.
Only the roles where the validator was expected to produce something are counted.
The endorsement ratio counts as 1 if it is at least `CHUNK_VALIDATOR_KICKOUT_THRESHOLD`, and as 0 otherwise:

```python
ratios = []
if num_blocks_expected[t][j] > 0:
    ratios.append(num_blocks_produced[t][j] / num_blocks_expected[t][j])
if num_chunks_expected[t][j] > 0:
    ratios.append(num_chunks_produced[t][j] / num_chunks_expected[t][j])
if num_endorsements_expected[t][j] > 0:
    endorsement_ratio = num_endorsements_produced[t][j] / num_endorsements_expected[t][j]
    ratios.append(1 if endorsement_ratio >= CHUNK_VALIDATOR_KICKOUT_THRESHOLD else 0)
if len(ratios) == 0:
    uptime[t][j] = 0
else:
    pct_online[t][j] = mean(ratios)
    if pct_online[t][j] < ONLINE_THRESHOLD_MIN:
        uptime[t][j] = 0
    else:
        uptime[t][j] = min(1, (pct_online[t][j] - ONLINE_THRESHOLD_MIN) / (ONLINE_THRESHOLD_MAX - ONLINE_THRESHOLD_MIN))
```

Where `num_blocks_expected[t][j]`, `num_chunks_expected[t][j]` and `num_endorsements_expected[t][j]` are the numbers of blocks, chunks and chunk endorsements that validator `j` is expected to produce in the epoch `t`.

The specific `validator[t][j]` reward for epoch `t` is then proportional to the fraction of stake of this validator from total stake:

```python
validator_reward[t][j] = floor(uptime[t][j] * stake[t][j] * validator_reward_pool[t] / total_stake[t])
```

Here `total_stake[t]` is the total stake of all validators of epoch `t`, including the validators that get no reward.
Each validator reward is added to the locked balance (stake) of the validator.

The amount minted for epoch `t` is `treasury_reward[t]` plus the sum of all `validator_reward[t][j]`.
The part of `validator_reward_pool[t]` that validators do not earn is not minted.
The minted amount is added to the total supply in the first block of the next epoch.

### Slashing

NEAR does not slash stake.
A validator that produces too few blocks, chunks or chunk endorsements can be kicked out of the validator set (see [Kickout rules](#kickout-rules)).
A validator kicked out this way gets no reward for that epoch, but its stake is not reduced.

## Protocol Treasury

Treasury account `TREASURY_ACCOUNT_ID` receives fraction of reward every epoch `t`:

```python
# At the end of the epoch, update treasury
def end_of_epoch(..., reward):
    # ...
    accounts[TREASURY_ACCOUNT_ID].amount += treasury_reward[t]
```

## Contract Rewards

Up to protocol version 86, a contract account receives 30% of the gas burnt while executing its functions (`burnt_gas_reward` is 3/10).
The reward is credited to the contract account after applying the corresponding receipt with [`FunctionCallAction`](../RuntimeSpec/Actions.md#functioncallaction).
The gas price used to convert this gas to tokens changed over time:

- Before protocol version 78, the gas price of the current block is used. If this price is higher than the price at which the gas was bought, the extra cost of the burnt gas is taken first from the gas refund and then from the reward.
- From protocol version 78 to 84, the gas price of the receipt is used.
- From protocol version 85, the lower of the gas price of the receipt and the gas price of the current block is used.

If the contract account no longer exists after the receipt is applied, the reward is burnt instead.
From protocol version 87 (nearcore 2.14.0), contracts receive no gas reward, and all gas fees are burnt.

You can read more about:

- [receipts execution](../RuntimeSpec/Receipts.md);
- [runtime fees](../RuntimeSpec/Fees/Fees.md) with description [how gas is charged](../RuntimeSpec/Fees/Fees.md#gas-tracking).
