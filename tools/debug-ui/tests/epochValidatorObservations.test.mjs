import assert from 'node:assert/strict';
import test from 'node:test';
import { buildEpochObservationReport, canExportEpochObservations } from '../src/epochValidatorObservations.ts';

const current = {
    epoch_id: 'current',
    epoch_height: 10,
    height: 100,
    block_producers: [{ account_id: 'alice' }],
    validator_info: {
        current_validators: [{
            account_id: 'alice', stake: '100', shards: [0],
            num_produced_blocks: 2, num_expected_blocks: 3,
            num_produced_chunks: 4, num_expected_chunks: 5,
            num_produced_endorsements: 6, num_expected_endorsements: 7,
            public_key: 'secret-marker',
        }],
        next_validators: [], current_proposals: [], prev_epoch_kickout: [],
    },
};
const epochs = [
    { epoch_id: 'next', block_producers: [], validator_info: null },
    current,
    { epoch_id: 'past', block_producers: [{ account_id: 'bob' }], validator_info: null },
];

test('export guard rejects stale, in-flight, mismatched and incomplete responses', () => {
    assert.equal(canExportEpochObservations(epochs, 'current', false, false), true);
    assert.equal(canExportEpochObservations(epochs, null, false, false), true);
    assert.equal(canExportEpochObservations(epochs, 'current', true, false), false);
    assert.equal(canExportEpochObservations(epochs, 'current', false, true), false);
    assert.equal(canExportEpochObservations(epochs, 'other', false, false), false);
    assert.equal(canExportEpochObservations(null, 'current', false, false), false);
    assert.equal(canExportEpochObservations([], 'current', false, false), false);
    assert.equal(canExportEpochObservations([epochs[0], {...current, validator_info: null}], 'current', false, false), false);
});

test('report preserves historical role evidence without inventing participation', () => {
    const data = { status_response: { EpochInfo: epochs }, host: 'private-host', version_tracker: 'private-version' };
    const report = buildEpochObservationReport(data, 'current', 1000, 'head', 2000);
    assert.equal(report.returned_epoch_id, 'current');
    assert.equal(report.chain_head_epoch_id, 'head');
    assert.equal(report.epoch_query_updated_at, new Date(1000).toISOString());
    assert.equal(report.exported_at, new Date(2000).toISOString());
    const alice = report.validators.find(v => v.account_id === 'alice');
    const bob = report.validators.find(v => v.account_id === 'bob');
    assert.deepEqual(alice.current_participation.blocks, { produced: 2, expected: 3 });
    assert.equal(bob.current_participation, null);
    assert.deepEqual(bob.roles_by_epoch[2], { epoch_id: 'past', roles: null, observed_block_producer: true });
    const json = JSON.stringify(report);
    for (const excluded of ['secret-marker', 'private-host', 'private-version', 'public_key', 'version_tracker']) {
        assert.equal(json.includes(excluded), false);
    }
});
