# Transactions in the Blockchain Layer

A client creates a transaction, computes the transaction hash and signs this hash to get a signed transaction.
Now this signed transaction can be sent to a node.

When a node receives a new signed transaction, it validates the transaction (if the node tracks the shard) and gossips about it to all its peers. Eventually, the valid transaction is added to a transaction pool.

Every validating node has its own transaction pool. The transaction pool maintains transactions that were either not yet discarded, or not yet included onto the chain.

Before producing a chunk, transactions are ordered and validated again. This is done to produce chunks with only valid transactions.

## Transaction ordering

The transaction pool groups signed transactions by `(signer_id, signer_public_key)`.
The `signer_id` is the account ID of the user who signed the transaction, the `signer_public_key` is the public key of the account's access key that was used to sign the transactions.
A transaction signed with a gas key is grouped by `(signer_id, signer_public_key, nonce_index)` instead.
Signed transactions within a group are not ordered.

From protocol version 89, the pool also holds external contract calls.
An external contract call is a transaction with no signer, public key, nonce or signature.
The pool groups external contract calls by the contract they call.
A group of external contract calls keeps them in the order they arrived.

Validators do not check the order of transactions in a chunk. Chunk producers order signed transactions as follows:

- transactions are ordered in batches.
- within a batch all transactions keys should be different.
- a set of transaction keys in each subsequent batch should be a sub-set of keys from the previous batch.
- transactions with the same key should be ordered in strictly increasing order of their corresponding nonces.

Note:

- the order within a batch is undefined. Each node should use a unique secret seed for that ordering to prevent users from finding the lowest keys, and then using that information to take advantage of every node.

External contract calls come after all signed transactions.
A chunk holds at most one external contract call to each contract.

Transaction pool provides a draining structure that allows it to pull transactions in a proper order.

## Transaction validation

A node validates a transaction before adding it to the transaction pool.
A chunk producer validates it again before adding it to a chunk.
The runtime checks each transaction a final time when it applies the chunk, as described in [Validation of chunk transactions](#validation-of-chunk-transactions).

### Before adding to a transaction pool

This is done to quickly filter out transactions that have an invalid signature or are invalid on the latest state.

### Before adding to a chunk

A chunk producer selects the transactions for a chunk. It stops adding signed transactions when it reaches one of these limits:

- the limit on the total gas burnt by the transactions in a chunk. Congestion control can lower this limit.
- the limit on the total size of the transactions in a chunk, `combined_transactions_size_limit`.
- the soft limit on the size of the state read while validating new transactions, `new_transactions_validation_state_size_soft_limit`.
- a time limit that the node operator sets.

External contract calls have separate limits.
They can still be added after the gas limit or the size limit stops the signed transactions.

To order and filter transactions, the chunk producer gets a pool iterator and passes it to the runtime adapter.
The runtime adapter pulls transactions one by one.
The valid transactions are added to the result; invalid transactions are discarded.
Once one of the chunk limits is reached, all the remaining transactions from the iterator are returned back to the pool.

## Pool iterator

Pool Iterator is a trait that iterates over transaction groups until all transaction group are empty.
Pool Iterator returns a mutable reference to a transaction group that implements a draining iterator.
The draining iterator is like a normal iterator, but it removes the returned entity from the group.
It pulls transactions from the group in order from the smallest nonce to largest.

The pool iterator and draining iterators for transaction groups allow the runtime adapter to create proper order.
For every transaction group, the runtime adapter keeps pulling transactions until the valid transaction is found.
If the transaction group becomes empty, then it's skipped.

The runtime adapter may implement the following code to pull all valid transactions:

```rust
let mut valid_transactions = vec![];
let mut pool_iter = pool.pool_iterator();
while let Some(group_iter) = pool_iter.next() {
    while let Some(tx) = group_iter.next() {
        if is_valid(tx) {
            valid_transactions.push(tx);
            break;
        }
    }
}
valid_transactions
```

### Transaction ordering example using pool iterator

Let's say:

- account IDs as uppercase letters (`"A"`, `"B"`, `"C"` ...)
- public keys are lowercase letters (`"a"`, `"b"`, `"c"` ...)
- nonces are numbers (`1`, `2`, `3` ...)

A pool might have group of transactions in the hashmap:

```
transactions: {
  ("A", "a") -> [1, 3, 2, 1, 2]
  ("B", "b") -> [13, 14]
  ("C", "d") -> [7]
  ("A", "c") -> [5, 2, 3]
}
```

There are 3 accounts (`"A"`, `"B"`, `"C"`). Account `"A"` used 2 public keys (`"a"`, `"c"`). Other accounts used 1 public key each.
Transactions within each group may have repeated nonces while in the pool.
That's because the pool doesn't filter transactions with the same nonce, only transactions with the same hash.

For this example, let's say that transactions are valid if the nonce is even and strictly greater than the previous nonce for the same key.

##### Initialization

When `.pool_iterator()` is called, a new `PoolIteratorWrapper` is created and it holds the mutable reference to the pool,
so the pool can't be modified outside of this iterator. The wrapper looks like this:

```
pool: {
    transactions: {
      ("A", "a") -> [1, 3, 2, 1, 2]
      ("B", "b") -> [13, 14]
      ("C", "d") -> [7]
      ("A", "c") -> [5, 2, 3]
    }
}
sorted_groups: [],
```

`sorted_groups` is a queue of sorted transaction groups that were already sorted and pulled from the pool.

##### Transaction #1

The first group to be selected is for key `("A", "a")`, the pool iterator sorts transactions by nonces and returns the mutable references to the group. Sorted nonces are:
`[1, 1, 2, 2, 3]`. Runtime adapter pulls `1`, then `1`, and then `2`. Both transactions with nonce `1` are invalid because of odd nonce.

Transaction with nonce `2` is even, and since we don't know of any previous nonces, it is valid, and therefore added to the list of valid transactions.

Since the runtime adapter found a valid transaction, the transaction group is dropped, and the pool iterator wrapper becomes the following:

```
pool: {
    transactions: {
      ("B", "b") -> [13, 14]
      ("C", "d") -> [7]
      ("A", "c") -> [5, 2, 3]
    }
}
sorted_groups: [
  ("A", "a") -> [2, 3]
],
```

##### Transaction #2

The next group is for key `("B", "b")`, the pool iterator sorts transactions by nonce and returns the mutable references to the group. Sorted nonces are:
`[13, 14]`. Runtime adapter pulls `13`, then `14`. The transaction with nonce `13` is invalid because of odd nonce.

Transaction with nonce `14` is added to the list of valid transactions.

The transaction group is dropped, but it's empty, so the pool iterator drops it completely:

```
pool: {
    transactions: {
      ("C", "d") -> [7]
      ("A", "c") -> [5, 2, 3]
    }
}
sorted_groups: [
  ("A", "a") -> [2, 3]
],
```

##### Transaction #3

The next group is for key `("C", "d")`, the pool iterator sorts transactions by nonces and returns the mutable references to the group. Sorted nonces are:
`[7]`. Runtime adapter pulls `7`. The transaction with nonce `7` is invalid because of odd nonce.

No valid transactions is added for this group.

The transaction group is dropped, it's empty, so the pool iterator drops it completely:

```
pool: {
    transactions: {
      ("A", "c") -> [5, 2, 3]
    }
}
sorted_groups: [
  ("A", "a") -> [2, 3]
],
```

The next group is for key `("A", "c")`, the pool iterator sorts transactions by nonces and returns the mutable references to the group. Sorted nonces are:
`[2, 3, 5]`. Runtime adapter pulls `2`.

It's a valid transaction, so it's added to the list of valid transactions.

Again, the transaction group is dropped, it's empty, so the pool iterator drops it completely:

```
pool: {
    transactions: { }
}
sorted_groups: [
  ("A", "a") -> [2, 3]
  ("A", "c") -> [3, 5]
],
```

##### Transaction #4

The next group is pulled not from the pool, but from the sorted_groups. The key is `("A", "a")`.
It's already sorted, so the iterator returns the mutable reference. Nonces are:
`[2, 3]`. Runtime adapter pulls `2`, then pulls `3`.

The transaction with nonce `2` is invalid, because we've already pulled a transaction #1 from this group and it had nonce `2`.
The new nonce has to be larger than the previous nonce, so this transaction is invalid.

The transaction with nonce `3` is invalid because of odd nonce.

No valid transactions are added for this group.

The transaction group is dropped, it's empty, so the pool iterator drops it completely:

```
pool: {
    transactions: { }
}
sorted_groups: [
  ("A", "c") -> [3, 5]
],
```

The next group is for key `("A", "c")`, with nonces `[3, 5]`.
Runtime adapter pulls `3`, then pulls `5`. Both transactions are invalid, because the nonce is odd.

No transactions are added.

The transaction group is dropped, the pool iterator wrapper becomes empty:

```
pool: {
    transactions: { }
}
sorted_groups: [ ],
```

When runtime adapter tries to pull the next group, the pool iterator returns `None`, so the runtime adapter drops the iterator.

##### Dropping iterator

If the iterator was not fully drained, but some transactions still remained, they would be reinserted back into the pool.

##### Chunk Transactions

Transactions that were pulled from the pool:

```
// First batch
("A", "a", 1),
("A", "a", 1),
("A", "a", 2),
("B", "b", 13),
("B", "b", 14),
("C", "d", 7),
("A", "c", 2),

// Next batch
("A", "a", 2),
("A", "a", 3),
("A", "c", 3),
("A", "c", 5),
```

The valid transactions are:

```
("A", "a", 2),
("B", "b", 14),
("A", "c", 2),
```

In total there were only 3 valid transactions that resulted in one batch.

<a name="order-validation"></a>

### Validation of chunk transactions

Validators do not check the order of transactions in a chunk.

Chunk validators check the new transactions of a chunk against the runtime config of the chunk's protocol version.
They do not check signatures.
A chunk is invalid if one of these is true:

- A signed transaction is larger than `max_transaction_size`, counting its signature.
- The chunk holds an external contract call before protocol version 89.
- An external contract call is larger than `max_transaction_size` or `max_external_call_size`.
- The chunk holds more than one external contract call to the same contract, or more than `max_external_calls_per_chunk` external contract calls in total.
- Its external contract calls together take more than `external_calls_chunk_transactions_size_share` of `combined_transactions_size_limit`.

The runtime does all other checks when it applies the chunk.
For a signed transaction, these checks cover the signature, the expiry, the nonce, the actions, and the protocol features those actions require.
The nonce must be greater than the current nonce of the key.
If the transaction sets `nonce_mode` to `Strict`, the nonce must be exactly one greater.
An external contract call has no signature, nonce or expiry.
From protocol version 74 (nearcore 2.5.0), a transaction that fails a check at apply time does not make the chunk invalid.
From protocol version 74 to 82, the runtime skipped such a transaction, and it got no execution outcome.
From protocol version 83 (nearcore 2.11.0), such a transaction gets a failed execution outcome.

The runtime skips some transactions, and they get no execution outcome:

- From protocol version 85 (nearcore 2.13.0), a transaction whose hash already appeared earlier in the same chunk. For an external contract call, the hash leaves out its optional `state_init` field (see [Block](../DataStructures/Block.md)).
- From protocol version 89 (nearcore 2.15.0), a transaction whose signer is in another shard. For an external contract call, the shard is the shard of the contract's account. Before protocol version 89, such a transaction got a failed execution outcome.
