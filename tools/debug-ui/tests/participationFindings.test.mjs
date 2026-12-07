import { test } from 'node:test';
import assert from 'node:assert/strict';
import { participationFindings } from '../src/participationFindings.ts';

test('distinguishes a shortfall, a missing count and inconsistent counters', () => {
    const result = participationFindings([{
        account_id: 'fixture.near',
        num_produced_blocks: 3, num_expected_blocks: 5,
        num_produced_chunks: 0,
        num_produced_endorsements: 2, num_expected_endorsements: 1,
    }]);
    assert.deepEqual(result.map(row => row.status), ['shortfall', 'unknown', 'inconsistent']);
    assert.equal(result[1].expected, null);
});

test('zero assignments are not failures and malformed rows are unavailable', () => {
    const row = {
        account_id: 'fixture.near',
        num_produced_blocks: 0, num_expected_blocks: 0,
        num_produced_chunks: 1, num_expected_chunks: 1,
        num_produced_endorsements: 0, num_expected_endorsements: 0,
    };
    assert.deepEqual(participationFindings([row]), []);
    assert.equal(participationFindings([row, row]), null);
    assert.equal(participationFindings(undefined), null);
    assert.equal(participationFindings([{}]), null);
});
