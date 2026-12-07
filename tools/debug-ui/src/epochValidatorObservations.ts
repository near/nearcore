import type { EpochInfoResponse, EpochInfoView, ValidatorKickoutReason } from './api';

export interface ProducedAndExpected {
    produced: number;
    expected: number;
}

interface BlockProducer {
    kind: 'BlockProducer';
}

interface ChunkProducer {
    kind: 'ChunkProducer';
    shards: number[];
}

interface ChunkValidator {
    kind: 'ChunkValidator';
}

export type ValidatorRole = BlockProducer | ChunkProducer | ChunkValidator;

interface CurrentValidatorInfo {
    stake: number;
    shards: number[];
    blocks: ProducedAndExpected;
    chunks: ProducedAndExpected;
    endorsements: ProducedAndExpected;
}

interface NextValidatorInfo {
    stake: number;
    shards: number[];
}

export interface ValidatorInfo {
    accountId: string;
    current: CurrentValidatorInfo | null;
    next: NextValidatorInfo | null;
    proposalStake: number | null;
    kickoutReason: ValidatorKickoutReason | null;
    roles: ValidatorRole[][];
}

export class Validators {
    validators: Map<string, ValidatorInfo> = new Map();

    constructor(private numEpochs: number) {}

    validator(accountId: string): ValidatorInfo {
        if (this.validators.has(accountId)) {
            return this.validators.get(accountId)!;
        }
        const roles = [] as ValidatorRole[][];
        for (let i = 0; i < this.numEpochs; i++) {
            roles.push([]);
        }
        this.validators.set(accountId, {
            accountId,
            current: null,
            next: null,
            proposalStake: null,
            kickoutReason: null,
            roles,
        });
        return this.validators.get(accountId)!;
    }

    addValidatorRole(accountId: string, epochIndex: number, role: ValidatorRole) {
        const validator = this.validator(accountId);
        validator.roles[epochIndex].push(role);
        validator.roles[epochIndex].sort((a, b) => {
            return a.kind.localeCompare(b.kind);
        });
    }

    sorted(): ValidatorInfo[] {
        const validators = [...this.validators.values()];
        function sortingKey(info: ValidatorInfo) {
            if (info.current !== null) {
                return [0, -info.current.stake];
            }
            if (info.next !== null) {
                return [1, -info.next.stake];
            }
            if (info.proposalStake !== null) {
                return [2, -info.proposalStake];
            }
            return [3, 0];
        }
        validators.sort((a, b) => {
            const [ax, ay] = sortingKey(a);
            const [bx, by] = sortingKey(b);
            if (ax == bx) {
                return ay - by;
            }
            return ax - bx;
        });
        return validators;
    }
}

interface ProcessedEpochData {
    validators: Validators;
    maxStake: number;
    totalStake: number;
    maxExpectedBlocks: number;
    maxExpectedChunks: number;
    maxExpectedEndorsements: number;
}

export function processEpochData(epochData: any): ProcessedEpochData {
    let maxStake = 0,
        totalStake = 0,
        maxExpectedBlocks = 0,
        maxExpectedChunks = 0,
        maxExpectedEndorsements = 0;
    const epochs = epochData.status_response.EpochInfo;
    const validators = new Validators(epochs.length);
    const currentValidatorInfo = epochData.status_response.EpochInfo[1].validator_info;

    for (const validatorInfo of currentValidatorInfo.current_validators) {
        const validator = validators.validator(validatorInfo.account_id);
        const stake = parseFloat(validatorInfo.stake);
        validator.current = {
            stake,
            shards: validatorInfo.shards,
            blocks: {
                produced: validatorInfo.num_produced_blocks,
                expected: validatorInfo.num_expected_blocks,
            },
            chunks: {
                produced: validatorInfo.num_produced_chunks,
                expected: validatorInfo.num_expected_chunks,
            },
            endorsements: {
                produced: validatorInfo.num_produced_endorsements,
                expected: validatorInfo.num_expected_endorsements,
            },
        };
        maxStake = Math.max(maxStake, stake);
        totalStake += stake;
        maxExpectedBlocks = Math.max(maxExpectedBlocks, validatorInfo.num_expected_blocks);
        maxExpectedChunks = Math.max(maxExpectedChunks, validatorInfo.num_expected_chunks);
        maxExpectedEndorsements = Math.max(
            maxExpectedEndorsements,
            validatorInfo.num_expected_endorsements
        );
    }

    for (const validatorInfo of currentValidatorInfo.next_validators) {
        const validator = validators.validator(validatorInfo.account_id);
        validator.next = {
            stake: parseFloat(validatorInfo.stake),
            shards: validatorInfo.shards,
        };
        if (validatorInfo.shards.length > 0) {
            validators.addValidatorRole(validator.accountId, 0, {
                kind: 'ChunkProducer',
                shards: validatorInfo.shards,
            });
        }
        validators.addValidatorRole(validator.accountId, 0, {
            kind: 'ChunkValidator',
        });
    }

    for (const proposal of currentValidatorInfo.current_proposals) {
        const validator = validators.validator(proposal.account_id);
        validator.proposalStake = parseFloat(proposal.stake);
    }

    for (const kickout of currentValidatorInfo.prev_epoch_kickout) {
        const validator = validators.validator(kickout.account_id);
        validator.kickoutReason = kickout.reason;
    }

    epochs.forEach((epochInfo: any, index: number) => {
        for (const blockProducer of epochInfo.block_producers) {
            validators.addValidatorRole(blockProducer.account_id, index, { kind: 'BlockProducer' });
        }
        if (epochInfo.validator_info != null) {
            for (const validator of epochInfo.validator_info.current_validators) {
                if (validator.num_expected_chunks > 0) {
                    validators.addValidatorRole(validator.account_id, index, {
                        kind: 'ChunkProducer',
                        shards: validator.shards,
                    });
                }
                if (validator.num_expected_endorsements > 0) {
                    validators.addValidatorRole(validator.account_id, index, {
                        kind: 'ChunkValidator',
                    });
                }
            }
        }
    });

    return {
        validators,
        maxStake,
        totalStake,
        maxExpectedBlocks,
        maxExpectedChunks,
        maxExpectedEndorsements,
    };
}

export function canExportEpochObservations(
    epochs: EpochInfoView[] | null,
    currentEpochId: string | null,
    isFetching: boolean,
    isPreviousData: boolean
): boolean {
    return !isFetching && !isPreviousData && epochs !== null &&
        epochs[1]?.validator_info != null &&
        (currentEpochId === null || epochs[1].epoch_id === currentEpochId);
}

export function buildEpochObservationReport(
    epochData: EpochInfoResponse,
    currentEpochId: string | null,
    dataUpdatedAt: number,
    chainHeadEpochId: string | undefined,
    exportedAt: number = Date.now()
) {
    const epochs = epochData.status_response.EpochInfo;
    const target = epochs[1];
    // Derive roles and participation from the exact query response, not
    // separately updated state or the chain-head version tracker.
    const observations = processEpochData(epochData).validators.sorted().map((v) => ({
        account_id: v.accountId,
        roles_by_epoch: epochs.map((e, index) => ({
            epoch_id: e.epoch_id,
            roles: e.validator_info == null && index !== 0 ? null : v.roles[index],
            observed_block_producer: v.roles[index].some(role => role.kind === 'BlockProducer'),
        })),
        current_participation: v.current ? {
            blocks: v.current.blocks,
            chunks: v.current.chunks,
            endorsements: v.current.endorsements,
            shards: v.current.shards,
        } : null,
        previous_epoch_kickout_reason: v.kickoutReason,
    }));
    return {
        schema_version: 1,
        requested_epoch_id: currentEpochId,
        returned_epoch_id: target.epoch_id,
        epoch_height: target.epoch_height ?? null,
        start_height: target.height ?? null,
        epoch_query_updated_at: new Date(dataUpdatedAt).toISOString(),
        exported_at: new Date(exportedAt).toISOString(),
        chain_head_epoch_id: chainHeadEpochId ?? null,
        chain_head_is_separate_observation: true,
        validators: observations,
    };
}
