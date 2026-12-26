#!/usr/bin/env python3

import dataclasses
import json
import os
import pathlib
import sys
import time
import typing
import unittest

import base58
import requests
import requests.exceptions

sys.path.append(str(pathlib.Path(__file__).resolve().parents[2] / 'lib'))

from utils import load_binary_file
from configured_logger import logger
import cluster
import key
import transaction

JsonDict = typing.Dict[str, typing.Any]
BlockIdentifier = typing.Union[str, int, JsonDict]
TxIdentifier = typing.Union[str, JsonDict]


def account_identifier(account_id: str) -> JsonDict:
    return {'address': account_id}


def block_identifier(block_id: BlockIdentifier) -> JsonDict:
    if isinstance(block_id, int):
        return {'index': block_id}
    if isinstance(block_id, str):
        return {'hash': block_id}
    if isinstance(block_id, dict):
        return block_id
    raise TypeError(f'{type(block_id).__name__} is not a block identifier')


def tx_identifier(tx_id: TxIdentifier) -> JsonDict:
    if isinstance(tx_id, str):
        return {'hash': tx_id}
    if isinstance(tx_id, dict):
        return tx_id
    raise TypeError(f'{type(tx_id).__name__} is not a transaction identifier')


class RosettaExecResult:
    identifier: typing.Dict[str, str]
    _rpc: 'RosettaRPC'
    _block_id: BlockIdentifier
    __block: typing.Optional[JsonDict] = None
    __transaction: typing.Optional[JsonDict] = None

    def __init__(self, rpc: 'RosettaRPC', block_id: BlockIdentifier,
                 identifier: typing.Dict[str, str]) -> None:
        self._rpc = rpc
        self._block_id = block_id
        self.identifier = identifier

    @property
    def hash(self) -> str:
        """The Rosetta hash of the transaction identifier.

        This will be a value in ‘<prefix>:<base58-hash>’ format as used in
        Rosetta RPC where prefix is either ‘tx’ for transactions or ‘receipt’
        for receipts.
        """
        return self.identifier['hash']

    @property
    def near_hash(self) -> str:
        """A NEAR transaction hash in base85.

        Compared to `hash` it’s just the `<base58-hash>’ part of the Rosetta
        identifier which is the NEAR transaction or receipt hash (depending on
        what comes before the colon).  This can be used to query NEAR through
        JSON RPC.
        """
        return self.identifier['hash'].split(':')[1]

    def block(self) -> JsonDict:
        """Returns the block in which the transaction was executed.

        When this method or `transaction` method is called the first time, it
        queries the node to find the node which includes the transaction.  The
        return value is memoised so subsequent calls won’t do the querying.

        Returns:
            A Rosetta RPC block data object.
        """
        return self.__get_transaction()[0]

    def transaction(self) -> JsonDict:
        """Returns the transaction details from Rosetta RPC.

        When this method or `block` method is called the first time, it queries
        the node to find the node which includes the transaction.  The return
        value is memoised so subsequent calls won’t do the querying.

        Returns:
            A Rosetta RPC transaction data object.
        """
        return self.__get_transaction()[1]

    def related(self, num: int) -> typing.Optional[JsonDict]:
        """Returns related transaction or None if there aren’t that many.

        The method uses `transaction` method so all comments regarding fetching
        the data from node apply to it as well.

        Returns:
            If the transaction has at least `num+1` related transactions returns
            a new `RosettaExecResult` object which can be used to fetch the
            transaction.  Otherwise, returns None.
        """
        block, transaction = self.__get_transaction()
        related = transaction.get('related_transactions', ())
        if len(related) <= num:
            return None
        return type(self)(self._rpc, block['block_identifier'],
                          related[num]['transaction_identifier'])

    def __get_transaction(self) -> typing.Tuple[JsonDict, JsonDict]:
        """Fetches transaction and its block from the node if not yet retrieved.

        Returns:
            (block, transaction) tuple where first element is Rosetta Block
            object and second Rosetta Transaction object.
        """
        if self.__block and self.__transaction:
            return self.__block, self.__transaction
        timeout = time.monotonic() + 10
        while time.monotonic() < timeout:
            while True:
                try:
                    block = self._rpc.get_block(block_id=self._block_id)
                except requests.exceptions.HTTPError as ex:
                    res = ex.response
                    try:
                        if res.status_code == 500 and res.json()['code'] == 404:
                            break
                    except:
                        pass
                    raise
                if not block:
                    break
                for tx in block['transactions']:
                    if tx['transaction_identifier']['hash'] == self.hash:
                        related = ', '.join(
                            related['transaction_identifier']['hash']
                            for related in tx.get('related_transactions',
                                                  ())) or 'none'
                        logger.info(f'Receipts of {self.hash}: {related}')
                        self.__memoised = (block, tx)
                        return self.__memoised
                self._block_id = int(block['block_identifier']['index']) + 1
            time.sleep(0.25)
        assert False, f'Transaction {self.hash} did not complete in 10 seconds'


class RosettaRPC:
    node: cluster.BaseNode
    href: str
    network_identifier: JsonDict

    def __init__(self,
                 *,
                 node: cluster.BaseNode,
                 host: str = '127.0.0.1',
                 port: int = 5040) -> None:
        self.node = node
        self.href = f'http://{host}:{port}'
        self.network_identifier = self.get_network_identifier()

    def get_network_identifier(self):
        result = requests.post(f'{self.href}/network/list',
                               headers={'content-type': 'application/json'},
                               data=json.dumps({'metadata': {}}))
        result.raise_for_status()
        return result.json()['network_identifiers'][0]

    def rpc(self, path: str, **data: typing.Any) -> JsonDict:
        data['network_identifier'] = self.network_identifier
        result = requests.post(f'{self.href}{path}',
                               headers={'content-type': 'application/json'},
                               data=json.dumps(data, indent=True))
        result.raise_for_status()
        return result.json()

    def exec_operations(self, signer: key.Key,
                        *operations) -> RosettaExecResult:
        """Sends given operations to Construction API.

        Args:
            signer: Account signing the operations.
            operations: List of operations to perform.
        Returns:
            A RosettaExecResult object which can be used to get hash of the
            submitted transaction or wait on the transaction completion.
        """
        height = self.node.get_latest_block().height

        public_key = {
            'hex_bytes': signer.decoded_pk().hex(),
            'curve_type': 'edwards25519'
        }
        options = self.rpc('/construction/preprocess',
                           operations=operations)['options']
        metadata = self.rpc('/construction/metadata',
                            options=options,
                            public_keys=[public_key])['metadata']
        payloads = self.rpc('/construction/payloads',
                            operations=operations,
                            public_keys=[public_key],
                            metadata=metadata)
        payload = payloads['payloads'][0]
        unsigned = payloads['unsigned_transaction']
        signature = signer.sign_bytes(bytearray.fromhex(payload['hex_bytes']))
        signed = self.rpc('/construction/combine',
                          unsigned_transaction=unsigned,
                          signatures=[{
                              'signing_payload': payload,
                              'hex_bytes': signature.hex(),
                              'signature_type': 'ed25519',
                              'public_key': public_key
                          }])['signed_transaction']
        tx = self.rpc('/construction/submit', signed_transaction=signed)
        tx_hash = tx['transaction_identifier']['hash']
        logger.info(f'Transaction hash: {tx_hash}')
        return RosettaExecResult(self, height, tx['transaction_identifier'])

    def transfer(self, *, src: key.Key, dst: key.Key, amount: int,
                 **kw) -> RosettaExecResult:
        currency = {'symbol': 'NEAR', 'decimals': 24}
        return self.exec_operations(
            src, {
                'operation_identifier': {
                    'index': 0
                },
                'type': 'TRANSFER',
                'account': {
                    'address': src.account_id
                },
                'amount': {
                    'value': str(-amount),
                    'currency': currency
                },
            }, {
                'operation_identifier': {
                    'index': 1
                },
                'related_operations': [{
                    'index': 0
                }],
                'type': 'TRANSFER',
                'account': {
                    'address': dst.account_id
                },
                'amount': {
                    'value': str(amount),
                    'currency': currency
                },
            }, **kw)

    def ft_transfer(self, *, src: key.Key, dst: key.Key, amount: int,
                    **kw) -> RosettaExecResult:
        currency = {'symbol': 'NEAR', 'decimals': 24}
        return self.exec_operations(
            src, {
                'operation_identifier': {
                    'index': 0
                },
                'type': 'INITIATE_FUNCTION_CALL',
                'account': {
                    'address': src.account_id
                }
            }, {
                'operation_identifier': {
                    'index': 0
                },
                'type': 'FUNCTION_CALL',
                'account': {
                    'address': src.account_id
                },
                'metadata': {
                    'method_name':
                        'ft_transfer',
                    'args':
                        bytes(
                            json.dumps({
                                'receiver_id': dst.account_id,
                                'amount': 1
                            }), 'utf-8').hex(),
                    'attached_gas':
                        "300000000000000",
                }
            }, **kw)

    def add_full_access_key(self, account: key.Key, public_key_hex: str,
                            **kw) -> RosettaExecResult:
        return self.exec_operations(
            account, {
                "operation_identifier": {
                    "index": 0
                },
                "type": "INITIATE_ADD_KEY",
                "account": {
                    "address": account.account_id
                }
            }, {
                "operation_identifier": {
                    "index": 1
                },
                "related_operations": [{
                    "index": 0
                }],
                "type": "ADD_KEY",
                "account": {
                    "address": account.account_id
                },
                "metadata": {
                    "public_key": {
                        "hex_bytes": public_key_hex,
                        "curve_type": "edwards25519"
                    }
                }
            }, **kw)

    def delete_account(self, account: key.Key, refund_to: key.Key,
                       **kw) -> RosettaExecResult:
        return self.exec_operations(
            account, {
                'operation_identifier': {
                    'index': 0
                },
                'type': 'INITIATE_DELETE_ACCOUNT',
                'account': {
                    'address': account.account_id
                },
            }, {
                'operation_identifier': {
                    'index': 0
                },
                'type': 'DELETE_ACCOUNT',
                'account': {
                    'address': account.account_id
                },
            }, {
                'operation_identifier': {
                    'index': 0
                },
                'type': 'REFUND_DELETE_ACCOUNT',
                'account': {
                    'address': refund_to.account_id
                },
            }, **kw)

    def get_block(self, *, block_id: BlockIdentifier) -> JsonDict:

        def fetch(block_id: BlockIdentifier) -> JsonDict:
            block_id = block_identifier(block_id)
            block = self.rpc('/block', block_identifier=block_id)['block']

            # Sorted by identifier string: block events, receipt:<hash>, tx:<hash>.
            transaction_hashes = [
                tx['transaction_identifier']['hash']
                for tx in block.get('transactions', [])
            ]
            assert transaction_hashes == sorted(transaction_hashes), (
                transaction_hashes)

            return block

        block = fetch(block_id)

        # Verify that fetching block by index and hash produce the same result
        # as well as getting individual transactions produce the same object as
        # the one returned when fetching transactions individually.
        assert block == fetch(block['block_identifier']['index'])
        assert block == fetch(block['block_identifier']['hash'])
        for tx in block['transactions']:
            assert tx == self.get_transaction(
                block_id=block_id, tx_id=tx['transaction_identifier'])

        return block

    def get_transaction(self, *, block_id: BlockIdentifier,
                        tx_id: TxIdentifier) -> JsonDict:
        res = self.rpc('/block/transaction',
                       block_identifier=block_identifier(block_id),
                       transaction_identifier=tx_identifier(tx_id))
        return res['transaction']

    def get_account_balances(self, *, account_id: str) -> JsonDict:
        res = self.rpc('/account/balance',
                       account_identifier=account_identifier(account_id))
        return res['balances']


class RosettaTestCase(unittest.TestCase):
    node = None
    rosetta = None

    def __init__(self, *args, **kw) -> None:
        super().__init__(*args, **kw)
        self.maxDiff = None

    @classmethod
    def setUpClass(cls) -> None:
        cls.node = cluster.start_cluster(1, 0, 1, {}, {}, {
            0: {
                'rosetta_rpc': {
                    'addr': '0.0.0.0:5040',
                    'cors_allowed_origins': ['*']
                },
            }
        })[0]
        cls.rosetta = RosettaRPC(node=cls.node, host=cls.node.rpc_addr()[0])

    @classmethod
    def tearDownClass(cls) -> None:
        cls.node.cleanup()

    def test_zero_balance_account(self) -> None:
        """Tests storage staking requirements for low-storage accounts.

        Creates an implicit account by sending it 1 yoctoNEAR (not enough to
        cover storage). However, the zero-balance allowance established in
        NEP-448 should cover the storage staking requirement. Then, we
        transfer 10**22 yoctoNEAR to the account, which should be enough to
        cover the storage staking requirement for the 6 full-access keys we
        then add to the account, exceeding the zero-balance account allowance.
        """

        test_amount = 10**22
        key_space_cost = 41964925000000000000
        validator = self.node.validator_key
        implicit = key.Key.implicit_account()

        # first transfer 1 yoctoNEAR to create the account
        # not enough to cover storage, but the zero-balance allowance should cover it
        result = self.rosetta.transfer(src=validator, dst=implicit, amount=1)

        block = result.block()
        tx = result.transaction()
        json_res = self.node.get_tx(result.near_hash, implicit.account_id)
        json_res = json_res['result']
        receipt_ids = json_res['transaction_outcome']['outcome']['receipt_ids']
        receipt_id = {'hash': 'receipt:' + receipt_ids[0]}

        # Fetch the receipt through Rosetta RPC.
        result = RosettaExecResult(self.rosetta, block, receipt_id)
        related = result.related(0)

        balances = self.rosetta.get_account_balances(
            account_id=implicit.account_id)

        # even though 1 yoctoNEAR is not enough to cover the storage cost,
        # since the account should be consuming less than 770 bytes of storage,
        # it should be allowed nonetheless.
        self.assertEqual(balances, [{
            'value': '1',
            'currency': {
                'symbol': 'NEAR',
                'decimals': 24
            }
        }])

        # transfer the rest of the amount
        result = self.rosetta.transfer(src=validator,
                                       dst=implicit,
                                       amount=(test_amount - 1))

        block = result.block()
        tx = result.transaction()
        json_res = self.node.get_tx(result.near_hash, implicit.account_id)
        json_res = json_res['result']
        receipt_ids = json_res['transaction_outcome']['outcome']['receipt_ids']
        receipt_id = {'hash': 'receipt:' + receipt_ids[0]}

        # Fetch the receipt through Rosetta RPC.
        result = RosettaExecResult(self.rosetta, block, receipt_id)
        related = result.related(0)

        balances = self.rosetta.get_account_balances(
            account_id=implicit.account_id)

        self.assertEqual(balances, [{
            'value': str(test_amount),
            'currency': {
                'symbol': 'NEAR',
                'decimals': 24
            }
        }])

        # add 6 keys to go over the zero-balance account free storage allowance
        public_keys_hex = [
            "17595386a67d36afc73872e60916f83217d789dc60b5d037563998e6651111cf",
            "7940aac79a425f194621ab5c4e38b7841dddae90b20eaf28f7f78caec911bcf4",
            "0554fffef36614d7c49b3088c4c1fb66613ff05fb30927b582b43aed0b25b549",
            "09d36e25c5a3ac440a798252982dd92b67d8de60894df3177cb4ff30a890cafd",
            "e0ca119be7211f3dfed1768fc9ab235b6af06a205077ef23166dd1cbfd2ac7fc",
            "98f1a49296fb7156980d325a25e1bfeb4f123dd98c90fa0492699c55387f7ef3",
        ]
        for pk in public_keys_hex:
            result = self.rosetta.add_full_access_key(implicit, pk)

            block = result.block()
            tx = result.transaction()
            json_res = self.node.get_tx(result.near_hash, implicit.account_id)
            json_res = json_res['result']
            receipt_ids = json_res['transaction_outcome']['outcome'][
                'receipt_ids']
            receipt_id = {'hash': 'receipt:' + receipt_ids[0]}

            # Fetch the receipt through Rosetta RPC.
            result = RosettaExecResult(self.rosetta, block, receipt_id)
            related = result.related(0)

        # Wait one block for the refund
        self.node.wait_at_least_one_block()

        balances = self.rosetta.get_account_balances(
            account_id=implicit.account_id)

        # no longer a zero-balance account
        self.assertEqual(test_amount - key_space_cost * len(public_keys_hex),
                         int(balances[0]['value']))

    def test_get_block(self) -> None:
        """Tests getting blocks and transactions.

        Fetches the first and second blocks to see if the responses look as they
        should.  Then fetches one transaction from each of those blocks to again
        see if the returned data looks as expected.  Since the exact hashes
        differ each time the test runs, those are assumed to be correct.
        """

        block_0 = self.rosetta.get_block(block_id=0)
        block_0_id = block_0['block_identifier']
        trans_0_id = 'block:' + block_0_id['hash']
        trans_0 = {
            'metadata': {
                'type': 'BLOCK'
            },
            'operations': [{
                'account': {
                    'address': 'near'
                },
                'amount': {
                    'currency': {
                        'decimals': 24,
                        'symbol': 'NEAR'
                    },
                    'value': '1000000000000000000000000000000000'
                },
                'operation_identifier': {
                    'index': 0
                },
                'status': 'SUCCESS',
                'type': 'TRANSFER'
            }, {
                'account': {
                    'address': 'test0'
                },
                'amount': {
                    'currency': {
                        'decimals': 24,
                        'symbol': 'NEAR'
                    },
                    'value': '950000000000000000000000000000000'
                },
                'operation_identifier': {
                    'index': 1
                },
                'status': 'SUCCESS',
                'type': 'TRANSFER'
            }, {
                'account': {
                    'address': 'test0',
                    'sub_account': {
                        'address': 'LOCKED'
                    }
                },
                'amount': {
                    'currency': {
                        'decimals': 24,
                        'symbol': 'NEAR'
                    },
                    'value': '50000000000000000000000000000000'
                },
                'operation_identifier': {
                    'index': 2
                },
                'status': 'SUCCESS',
                'type': 'TRANSFER'
            }],
            'transaction_identifier': {
                'hash': trans_0_id
            }
        }
        self.assertEqual(
            {
                'block_identifier': block_0_id,
                # Genesis block’s parent is genesis block itself.
                'parent_block_identifier': block_0_id,
                'timestamp': block_0['timestamp'],
                'transactions': [trans_0]
            },
            block_0)

        # Getting by hash should work and should return the exact same thing
        block = self.rosetta.get_block(block_id=block_0_id['hash'])
        self.assertEqual(block_0, block)

        # Get transaction from genesis block.
        tr = self.rosetta.get_transaction(block_id=block_0_id, tx_id=trans_0_id)
        self.assertEqual(trans_0, tr)

        # Block at height=1 should have genesis block as parent and only
        # validator update as a single operation.
        block_1 = self.rosetta.get_block(block_id=1)
        block_1_id = block_1['block_identifier']
        trans_1_id = {'hash': 'block-validators-update:' + block_1_id['hash']}
        trans_1 = {
            'metadata': {
                'type': 'TRANSACTION'
            },
            'operations': [],
            'transaction_identifier': trans_1_id,
        }
        self.assertEqual(
            {
                'block_identifier': {
                    'hash': block_1_id['hash'],
                    'index': 1
                },
                'parent_block_identifier':
                    block_0_id,
                'timestamp':
                    block_1['timestamp'],
                'transactions': [{
                    'metadata': {
                        'type': 'TRANSACTION'
                    },
                    'operations': [],
                    'transaction_identifier': trans_1_id
                }]
            }, block_1)

        # Get transaction from the second block
        self.assertEqual(
            trans_1,
            self.rosetta.get_transaction(block_id=block_1_id, tx_id=trans_1_id))

    def test_fungible_token_transfer(self) -> None:
        """Tests sending fungible token transfer.

        First sends some funds from validator’s account to an implicit account,
        then checks how the transaction looks through Data API and finally
        deletes that account refunding the validator account.
        """
        test_amount = 1
        validator = self.node.validator_key
        implicit = key.Key.implicit_account()
        contract_key = self.node.validator_key
        contract = load_binary_file(
            '../runtime/near-test-contracts/res/fungible_token.wasm')

        ### 1. Deploy the ft smart contract
        latest_block_hash = self.node.get_latest_block().hash
        deploy_contract_tx = transaction.sign_deploy_contract_tx(
            contract_key, contract, 10,
            base58.b58decode(latest_block_hash.encode('utf8')))
        deploy_contract_response = (self.node.send_tx_and_wait(
            deploy_contract_tx, 100))
        logger.info(f'Deploying contract: {deploy_contract_response}')

        ### 2. Create implicit account.
        logger.info(f'Creating implicit account: {implicit.account_id}')
        result = self.rosetta.transfer(src=validator,
                                       dst=implicit,
                                       amount=test_amount)
        ### 3. Storage deposit
        account_id_arg = f'"account_id" : "{implicit.account_id}"'
        data = json.dumps({'account_id': implicit.account_id})
        logger.info(f'Account id of implicit: {data}')
        s = f'{{"account_id": "{implicit.account_id}"}}'

        block_hash = self.node.get_latest_block().hash_bytes
        tx = transaction.sign_function_call_tx(contract_key,
                                               contract_key.account_id,
                                               'storage_deposit',
                                               bytes(s,
                                                     'utf-8'), 300000000000000,
                                               1250000000000000000000, 20,
                                               block_hash)
        res = self.node.send_tx_and_wait(tx, 100)
        logger.info(f'Storage deposit: {res}')
        self.node.wait_at_least_one_block()

        ### 4. Rosetta ft_call
        ft_result = self.rosetta.ft_transfer(src=validator,
                                             dst=implicit,
                                             amount=test_amount)
        # logger.info(f'Ft_transfer result: {ft_result}')
        # tx = ft_result.transaction()
        # logger.info(f'Ft_transfer result: {tx}')
        json_res = self.node.get_tx(ft_result.near_hash, implicit.account_id)
        logger.info(f'Tx-result: {json_res}')

    def test_get_block_nonexistent(self) -> None:
        """Tests querying non-existent blocks and transactions.

        Queries for various blocks and transactions which do not exist on the
        chain to see if responses are what they should be.
        """
        block_0 = self.rosetta.get_block(block_id=0)
        block_0_id = block_0['block_identifier']
        trans_0_id = 'block:' + block_0_id['hash']

        block_1 = self.rosetta.get_block(block_id=1)
        block_1_id = block_1['block_identifier']
        trans_1_id = 'block:' + block_1_id['hash']

        def test(want_code, callback, *args, **kw) -> None:
            with self.assertRaises(requests.exceptions.HTTPError) as err:
                callback(*args, **kw)
            self.assertEqual(500, err.exception.response.status_code)
            resp = err.exception.response.json()
            self.assertFalse(resp['retryable'])
            self.assertEqual(want_code, resp['code'])

        # Query for non-existent blocks
        test(404, self.rosetta.get_block, block_id=123456789)
        test(400, self.rosetta.get_block, block_id=-123456789)
        bogus_hash = 'GJ92SsB76CvfaHHdaC4Vsio6xSHT7fR3EEUoK84tFe99'
        test(404, self.rosetta.get_block, block_id=bogus_hash)
        test(400, self.rosetta.get_block, block_id='malformed-hash')

        # Query for non-existent transactions
        test(404,
             self.rosetta.get_transaction,
             block_id=block_0_id,
             tx_id=trans_1_id)
        test(404,
             self.rosetta.get_transaction,
             block_id=block_1_id,
             tx_id=trans_0_id)

    def _get_account_balance(self,
                             account: key.Key,
                             require: bool = True) -> typing.Optional[int]:
        """Returns balance of given account or None if account doesn’t exist.

        Args:
            account: Account to get balance of.
            require: If True, require that the account exists.
        """
        account_id = account.account_id
        result = self.node.get_account(account_id, do_assert=False)
        error = result.get('error')
        if error is None:
            amount = int(result['result']['amount'])
            logger.info(f'Account {account_id} balance: {amount} yocto')
            return amount
        self.assertEqual('UNKNOWN_ACCOUNT', error['cause']['name'],
                         f'Error fetching account {account_id}: {error}')
        if require:
            self.fail(f'Account {account.account_id} does not exist')
        return None

    def test_implicit_account(self) -> None:
        """Tests creating and deleting implicit account

        First sends some funds from validator’s account to an implicit account,
        then checks how the transaction looks through Data API and finally
        deletes that account refunding the validator account.
        """
        test_amount = 10**22
        validator = self.node.validator_key
        implicit = key.Key.implicit_account()

        # The AccountCostIncrease feature purchases the gas attached to a receipt at
        # `min_gas_purchase_price` (gas price was 0 before the feature was enabled) and refunds the
        # difference to the lower burn price. When active this adds a gas-refund receipt to each
        # gas-burning receipt and changes the gas amounts asserted below. The feature is
        # nightly-only for now, so detect it to assert the right shape on both stable and nightly
        # builds.
        min_gas_purchase_price = int(
            self.node.json_rpc(
                'EXPERIMENTAL_protocol_config',
                {'finality': 'final'
                })['result']['runtime_config']['min_gas_purchase_price'])
        account_cost_increase_enabled = min_gas_purchase_price > 0

        # 1. Create implicit account.
        logger.info(f'Creating implicit account: {implicit.account_id}')
        result = self.rosetta.transfer(src=validator,
                                       dst=implicit,
                                       amount=test_amount)
        # Get the transaction through Rosetta RPC.
        block = result.block()
        tx = result.transaction()
        # Also get it from JSON RPC to compare receipt ids.
        json_res = self.node.get_tx(result.near_hash, implicit.account_id)
        json_res = json_res['result']
        receipt_ids = json_res['transaction_outcome']['outcome']['receipt_ids']
        self.assertEqual(1, len(receipt_ids))
        receipt_id = {'hash': 'receipt:' + receipt_ids[0]}

        # There are two operations. The first subtracts `test_amount` from the account and the second one subtracts
        # gas fees
        value = -int(tx['operations'][0]['amount']['value'])
        logger.info(f'Took {value} from validator account')
        self.assertEqual(test_amount, value)
        gas_payment = -int(tx['operations'][1]['amount']['value'])
        self.assertGreater(gas_payment, 0)

        self.assertEqual([{
            'metadata': {
                'execution_status': 'SUCCESS',
                'type': 'TRANSACTION'
            },
            'operations': [{
                'account': {
                    'address': 'test0'
                },
                'amount': {
                    'currency': {
                        'decimals': 24,
                        'symbol': 'NEAR'
                    },
                    'value': str(-value)
                },
                'operation_identifier': {
                    'index': 0
                },
                'status': 'SUCCESS',
                'type': 'TRANSFER',
                'metadata': {
                    'predecessor_id': {
                        'address': 'test0'
                    }
                }
            }, {
                'account': {
                    'address': 'test0'
                },
                'amount': {
                    'currency': {
                        'decimals': 24,
                        'symbol': 'NEAR'
                    },
                    'value': str(-gas_payment)
                },
                'operation_identifier': {
                    'index': 1
                },
                'status': 'SUCCESS',
                'type': 'TRANSFER',
                'metadata': {
                    'predecessor_id': {
                        'address': 'test0'
                    },
                    'transfer_fee_type': 'GAS_PREPAYMENT'
                }
            }],
            'related_transactions': [{
                'direction': 'forward',
                'transaction_identifier': receipt_id,
            }],
            'transaction_identifier': result.identifier,
        }], block['transactions'])

        # Fetch the receipt through Rosetta RPC.
        result = RosettaExecResult(self.rosetta, block, receipt_id)
        related = result.related(0)

        expected_receipt = {
            'transaction_identifier': result.identifier,
            'operations': [{
                'operation_identifier': {
                    'index': 0
                },
                'type': 'TRANSFER',
                'status': 'SUCCESS',
                'metadata': {
                    'predecessor_id': {
                        'address': 'test0'
                    }
                },
                'account': {
                    'address': implicit.account_id,
                },
                'amount': {
                    'value': '10000000000000000000000',
                    'currency': {
                        'symbol': 'NEAR',
                        'decimals': 24
                    }
                }
            }],
            'metadata': {
                'execution_status': 'SUCCESS',
                'type': 'TRANSACTION'
            }
        }
        if account_cost_increase_enabled:
            # The gas attached to the receipt was purchased above the burn price, so the surplus
            # is refunded to the signer in a single new forward receipt.
            gas_refund_ids = json_res['receipts_outcome'][0]['outcome'][
                'receipt_ids']
            self.assertEqual(1, len(gas_refund_ids))
            gas_refund_id = {'hash': 'receipt:' + gas_refund_ids[0]}
            self.assertEqual(gas_refund_id, related.identifier)
            self.assertIsNone(result.related(1))
            expected_receipt['related_transactions'] = [{
                'direction': 'forward',
                'transaction_identifier': gas_refund_id,
            }]
        else:
            # No purchase/burn price difference, so no gas refund.
            self.assertIsNone(related)

        self.assertEqual(expected_receipt, result.transaction())

        if account_cost_increase_enabled:
            # The gas-price surplus is refunded to the signer.
            self.assertEqual(
                {
                    'transaction_identifier': gas_refund_id,
                    'operations': [{
                        'operation_identifier': {
                            'index': 0
                        },
                        'type': 'TRANSFER',
                        'status': 'SUCCESS',
                        'metadata': {
                            'predecessor_id': {
                                'address': 'system'
                            },
                            'transfer_fee_type': 'GAS_REFUND'
                        },
                        'account': {
                            'address': 'test0',
                        },
                        'amount': {
                            'value': '492452918750000000000',
                            'currency': {
                                'symbol': 'NEAR',
                                'decimals': 24
                            }
                        }
                    }],
                    'metadata': {
                        'execution_status': 'SUCCESS',
                        'type': 'TRANSACTION'
                    }
                }, related.transaction())

        # 2. Delete the account.
        logger.info(f'Deleting implicit account: {implicit.account_id}')
        result = self.rosetta.delete_account(implicit, refund_to=validator)

        self.assertEqual(
            test_amount, -sum(
                int(op['amount']['value'])
                for tx in result.block()['transactions']
                for op in tx['operations']))

        json_res = self.node.get_tx(result.near_hash, implicit.account_id)
        json_res = json_res['result']
        receipt_ids = json_res['transaction_outcome']['outcome']['receipt_ids']
        self.assertEqual(1, len(receipt_ids))
        receipt_id = {'hash': 'receipt:' + receipt_ids[0]}

        receipt_ids = json_res['receipts_outcome'][0]['outcome']['receipt_ids']
        receipt_id_2 = {'hash': 'receipt:' + receipt_ids[0]}

        # The delete-account receipt refunds the remaining balance to the beneficiary. With the
        # feature it also emits a gas-price surplus refund; that one is sent to the (now deleted)
        # account, so it has no balance-changing operation and is only referenced, not fetched.
        # Gas burns at the same price as before, so the gas amounts differ between the two modes.
        delete_receipt_related = [{
            'direction': 'forward',
            'transaction_identifier': receipt_id_2
        }]
        if account_cost_increase_enabled:
            self.assertEqual(2, len(receipt_ids))
            delete_receipt_related.append({
                'direction': 'forward',
                'transaction_identifier': {
                    'hash': 'receipt:' + receipt_ids[1]
                }
            })
            gas_prepayment = '-281103350000000000000'
            balance_refund = '9718896650000000000000'
        else:
            self.assertEqual(1, len(receipt_ids))
            gas_prepayment = '-51109700000000000000'
            balance_refund = '9948890300000000000000'

        self.assertEqual(
            {
                'metadata': {
                    'execution_status': 'SUCCESS',
                    'type': 'TRANSACTION'
                },
                'operations': [{
                    'account': {
                        'address': implicit.account_id,
                    },
                    'amount': {
                        'currency': {
                            'decimals': 24,
                            'symbol': 'NEAR'
                        },
                        'value': gas_prepayment
                    },
                    'operation_identifier': {
                        'index': 0
                    },
                    'status': 'SUCCESS',
                    'type': 'TRANSFER',
                    'metadata': {
                        'predecessor_id': {
                            'address': implicit.account_id
                        },
                        'transfer_fee_type': 'GAS_PREPAYMENT'
                    }
                }],
                'related_transactions': [{
                    'direction': 'forward',
                    'transaction_identifier': receipt_id,
                }],
                'transaction_identifier': result.identifier
            }, result.transaction())

        # Fetch the receipt
        result = RosettaExecResult(self.rosetta, block, receipt_id)
        self.assertEqual(
            {
                'metadata': {
                    'execution_status': 'SUCCESS',
                    'type': 'TRANSACTION'
                },
                'operations': [{
                    'account': {
                        'address': implicit.account_id,
                    },
                    'amount': {
                        'currency': {
                            'decimals': 24,
                            'symbol': 'NEAR'
                        },
                        'value': '-' + balance_refund
                    },
                    'operation_identifier': {
                        'index': 0
                    },
                    'status': 'SUCCESS',
                    'type': 'TRANSFER'
                }],
                'related_transactions': delete_receipt_related,
                'transaction_identifier': receipt_id
            }, result.transaction())

        # Fetch receipt’s receipt (the balance refund to the beneficiary).
        result = RosettaExecResult(self.rosetta, block, receipt_id_2)
        self.assertEqual(
            {
                'metadata': {
                    'execution_status': 'SUCCESS',
                    'type': 'TRANSACTION'
                },
                'operations': [{
                    'account': {
                        'address': 'test0'
                    },
                    'amount': {
                        'currency': {
                            'decimals': 24,
                            'symbol': 'NEAR'
                        },
                        'value': balance_refund
                    },
                    'operation_identifier': {
                        'index': 0
                    },
                    'status': 'SUCCESS',
                    'type': 'TRANSFER',
                    'metadata': {
                        'predecessor_id': {
                            'address': "system"
                        },
                        'transfer_fee_type': 'GAS_REFUND'
                    }
                }],
                'transaction_identifier': receipt_id_2
            }, result.transaction())


if __name__ == '__main__':
    unittest.main()
