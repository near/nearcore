import { useQuery } from '@tanstack/react-query';
import { ReactNode } from 'react';
import {
    ApprovalHistoryEntry,
    ApprovalInner,
    BlockProduction,
    ChunkCollection,
    ChunkProduction,
    ProductionAtHeight,
    TimeValue,
    ValidatorStatus,
    fetchValidatorStatus,
} from './api';
import './ValidatorInfoView.scss';

type ValidatorInfoViewProps = {
    addr: string;
};

export const ValidatorInfoView = ({ addr }: ValidatorInfoViewProps) => {
    const {
        data: response,
        error,
        isLoading,
    } = useQuery(['validatorStatus', addr], () => fetchValidatorStatus(addr));

    if (isLoading) {
        return <div>Loading...</div>;
    }
    if (error) {
        return <div className="error">{(error as Error).stack}</div>;
    }
    if (!response) {
        return <div className="error">No data.</div>;
    }

    const status = response.status_response.ValidatorStatus;
    return (
        <div className="validator-info-view">
            <h1>
                Validator page -{' '}
                {status.validator_name ? (
                    <span>Validator Id: {status.validator_name}</span>
                ) : (
                    <span>NOT A VALIDATOR</span>
                )}
            </h1>
            <BannedChunkProducers banned={status.banned_chunk_producers} />
            <ProductionSection status={status} />
            <ApprovalHistorySection history={status.approval_history} />
        </div>
    );
};

const BannedChunkProducers = ({ banned }: { banned: [string, string[]][] }) => {
    if (banned.length === 0) {
        return null;
    }
    return (
        <div className="banned-chunk-producers">
            {banned.map(([epochId, producers]) => (
                <p key={epochId}>
                    Banned chunk producers for epoch {epochId}: {producers.join(', ')}
                </p>
            ))}
        </div>
    );
};

const ProductionSection = ({ status }: { status: ValidatorStatus }) => {
    const validators = status.validators ?? [];
    const headHeight = status.head_height;
    const validatorName = status.validator_name;
    const shardIds = collectShardIds(status);

    const rowsAbove: [number, ProductionAtHeight][] = [];
    const rowsAtOrBelow: [number, ProductionAtHeight][] = [];
    for (const row of status.production) {
        if (row[0] > headHeight) {
            rowsAbove.push(row);
        } else {
            rowsAtOrBelow.push(row);
        }
    }

    return (
        <div className="production">
            <h2>Production</h2>
            <p className="explanation">
                <b>F</b> is the time when the first approval arrives for a given height.
                <br />
                <b>T</b> is the time when a given block gets a threshold approval (66%).
                <br />
                Shards can either be produced by this validator (marked as &apos;ME&apos;) or
                received from other validators.
                <br />
                Shards that have missing chunks are marked as grey.
                <br />
                We also mark the shard&apos;s arrival time in color. Shards delayed by more than
                150ms after T are marked orange, more than 300ms are marked red.
                <br />
                <b>Approvals</b>
                <br />
                Green field means that the validator endorses the PREVIOUS block.
                <br />
                Grey means that we have no info from the validator.
                <br />
                Other colors mean different amounts of skips.
            </p>
            <table className="production-table">
                <thead>
                    <tr>
                        <th>Height</th>
                        <th>Block production</th>
                        {shardIds.map((id) => (
                            <th key={`shard-${id}`}>Shard {id}</th>
                        ))}
                        <th>Approvals</th>
                        {validators.map(([name]) => (
                            <th key={`v-${name}`} title={name}>
                                {name.substring(0, 7)}
                            </th>
                        ))}
                    </tr>
                </thead>
                <tbody>
                    {rowsAbove.map(([height, entry]) => (
                        <ProductionRow
                            key={`above-${height}`}
                            height={height}
                            entry={entry}
                            shardIds={shardIds}
                            validators={validators}
                            validatorName={validatorName}
                        />
                    ))}
                    <tr>
                        <td colSpan={3 + shardIds.length + validators.length}>
                            <b>HEAD</b>
                        </td>
                    </tr>
                    {rowsAtOrBelow.map(([height, entry]) => (
                        <ProductionRow
                            key={`below-${height}`}
                            height={height}
                            entry={entry}
                            shardIds={shardIds}
                            validators={validators}
                            validatorName={validatorName}
                        />
                    ))}
                </tbody>
            </table>
        </div>
    );
};

// Builds the sorted list of shard IDs to render as columns. Pulls from every
// shard id that actually appears in the data (chunk_production keys and
// chunks_collection_time entries), and falls back to the contiguous
// [0, status.shards) range when no data has shown up yet. Older nodes don't
// include shard_id in ChunkCollection, so we filter out non-numeric values here
// and instead map those entries by array index when rendering a row.
function collectShardIds(status: ValidatorStatus): number[] {
    const ids = new Set<number>();
    for (const [, entry] of status.production) {
        for (const key of Object.keys(entry.chunk_production)) {
            const n = Number(key);
            if (Number.isFinite(n)) ids.add(n);
        }
        for (const c of entry.block_production?.chunks_collection_time ?? []) {
            if (typeof c.shard_id === 'number') ids.add(c.shard_id);
        }
    }
    if (ids.size === 0) {
        for (let i = 0; i < status.shards; i++) {
            ids.add(i);
        }
    }
    return Array.from(ids).sort((a, b) => a - b);
}

type ResolvedCollection = {
    collection: ChunkCollection;
    shardIdInferred: boolean;
};

// Associates every chunks_collection_time entry with a shard id. Modern nodes
// provide shard_id directly; legacy nodes omit it and rely on the array index
// matching the sorted shard-id order, so we fall back to shardIds[index] and
// mark the association as inferred for the UI.
function resolveCollectionsByShard(
    chunks: ChunkCollection[],
    shardIds: number[]
): Map<number, ResolvedCollection> {
    const out = new Map<number, ResolvedCollection>();
    for (let i = 0; i < chunks.length; i++) {
        const c = chunks[i];
        if (typeof c.shard_id === 'number') {
            out.set(c.shard_id, { collection: c, shardIdInferred: false });
        } else if (i < shardIds.length) {
            out.set(shardIds[i], { collection: c, shardIdInferred: true });
        }
    }
    return out;
}

type ProductionRowProps = {
    height: number;
    entry: ProductionAtHeight;
    shardIds: number[];
    validators: [string, number][];
    validatorName: string | null;
};

const ProductionRow = ({
    height,
    entry,
    shardIds,
    validators,
    validatorName,
}: ProductionRowProps) => {
    const approvalInfo = computeApprovalInfo(height, validators, entry.block_production);
    const thresholdTime =
        entry.block_production?.approvals.ready_at != null
            ? parseTime(entry.block_production.approvals.ready_at)
            : null;
    const collectionByShard = resolveCollectionsByShard(
        entry.block_production?.chunks_collection_time ?? [],
        shardIds
    );

    return (
        <tr>
            <td>{height}</td>
            <BlockProductionCell
                production={entry.block_production}
                fastest={approvalInfo.fastestValidator}
                thresholdTime={thresholdTime}
            />
            {shardIds.map((shardId) => {
                const resolved = collectionByShard.get(shardId);
                return (
                    <ChunkCell
                        key={`shard-${shardId}`}
                        collection={resolved?.collection}
                        shardIdInferred={resolved?.shardIdInferred ?? false}
                        chunkProduction={entry.chunk_production[String(shardId)]}
                        thresholdTime={thresholdTime}
                        fastest={approvalInfo.fastestValidator}
                        validatorName={validatorName}
                    />
                );
            })}
            <ApprovalBarCell summary={approvalInfo} />
            {validators.map(([name]) => (
                <ApprovalCell
                    key={`v-${name}`}
                    account={name}
                    height={height}
                    production={entry.block_production}
                    fastest={approvalInfo.fastestValidator}
                />
            ))}
        </tr>
    );
};

type ApprovalInfo = {
    // Map from skip delta (0 = endorsement) to stake.
    byDelta: Map<number, number>;
    missingStake: number;
    fastestValidator: number | null;
    totalStake: number;
};

function computeApprovalInfo(
    height: number,
    allValidators: [string, number][],
    blockProduction: BlockProduction | null
): ApprovalInfo {
    const byDelta = new Map<number, number>();
    let missingStake = 0;
    let fastestValidator: number | null = null;
    let totalStake = 0;
    if (blockProduction != null) {
        const approvals = blockProduction.approvals.approvals;
        for (const [validator, stake] of allValidators) {
            totalStake += stake;
            const approval = approvals[validator];
            if (approval == null) {
                missingStake += stake;
                continue;
            }
            const [inner, timestamp] = approval;
            const delta = approvalSkipDelta(inner, height);
            byDelta.set(delta, (byDelta.get(delta) ?? 0) + stake);
            const ts = parseTime(timestamp);
            if (fastestValidator == null || ts < fastestValidator) {
                fastestValidator = ts;
            }
        }
    } else {
        for (const [, stake] of allValidators) {
            totalStake += stake;
        }
    }
    return { byDelta, missingStake, fastestValidator, totalStake };
}

function approvalSkipDelta(inner: ApprovalInner, height: number): number {
    if ('Endorsement' in inner) {
        return 0;
    }
    return height - inner.Skip;
}

const SKIP_COLORS = [
    'rgba(117, 240, 158, 0.6)',
    'rgba(255, 206, 86, 0.6)',
    'rgba(54, 162, 235, 0.6)',
    'rgba(75, 192, 192, 0.6)',
    'rgba(255, 100, 30, 0.6)',
];

function skipColor(delta: number): string {
    return SKIP_COLORS[delta % SKIP_COLORS.length];
}

const ApprovalBarCell = ({ summary }: { summary: ApprovalInfo }) => {
    if (summary.totalStake === 0) {
        return <td className="approval-bar-cell" />;
    }
    const segments: ReactNode[] = [];
    const deltas = Array.from(summary.byDelta.keys()).sort((a, b) => a - b);
    for (const delta of deltas) {
        const stake = summary.byDelta.get(delta)!;
        const width = (stake / summary.totalStake) * 100;
        const label = delta === 0 ? 'Endorsement' : `Skip ${delta}`;
        segments.push(
            <div
                key={delta}
                className="segment"
                style={{ width: `${width}%`, backgroundColor: skipColor(delta) }}
                title={`${label}: stake ${stake}`}
            />
        );
    }
    if (summary.missingStake > 0) {
        const width = (summary.missingStake / summary.totalStake) * 100;
        segments.push(
            <div
                key="missing"
                className="segment missing"
                style={{ width: `${width}%` }}
                title={`Missing: stake ${summary.missingStake}`}
            />
        );
    }
    return (
        <td className="approval-bar-cell">
            <div className="approval-bar">{segments}</div>
        </td>
    );
};

const BlockProductionCell = ({
    production,
    fastest,
    thresholdTime,
}: {
    production: BlockProduction | null;
    fastest: number | null;
    thresholdTime: number | null;
}) => {
    if (production == null) {
        return <td />;
    }
    const classes = ['block-production-cell'];
    if (!production.block_included) {
        classes.push('block-missing');
    }
    const contents: ReactNode[] = [];
    if (production.block_production_time != null) {
        const produced = parseTime(production.block_production_time);
        if (thresholdTime != null && fastest != null) {
            contents.push(
                <div key="threshold">
                    Approval Threshold T = <b>F + {thresholdTime - fastest} ms</b>
                </div>
            );
        }
        contents.push(<div key="produced">Block produced:</div>);
        contents.push(<div key="at">@{prettyTime(production.block_production_time)}</div>);
        if (fastest != null) {
            contents.push(
                <div key="f">
                    <b>F + {produced - fastest}ms</b>
                </div>
            );
        }
        if (thresholdTime != null) {
            contents.push(
                <div key="t">
                    <b>T + {produced - thresholdTime}ms</b>
                </div>
            );
        }
    } else {
        contents.push(<div key="none">No block produced</div>);
    }
    return <td className={classes.join(' ')}>{contents}</td>;
};

type ChunkCellProps = {
    collection: ChunkCollection | undefined;
    shardIdInferred: boolean;
    chunkProduction: ChunkProduction | undefined;
    thresholdTime: number | null;
    fastest: number | null;
    validatorName: string | null;
};

const ChunkCell = ({
    collection,
    shardIdInferred,
    chunkProduction,
    thresholdTime,
    fastest,
    validatorName,
}: ChunkCellProps) => {
    const classes = ['chunk-cell'];
    const contents: ReactNode[] = [];

    if (collection != null) {
        const isMe = validatorName != null && collection.chunk_producer === validatorName;
        contents.push(
            <div key="producer">{isMe ? <strong>ME</strong> : collection.chunk_producer}</div>
        );
        if (collection.received_time != null) {
            const ts = parseTime(collection.received_time);
            contents.push(<div key="collected">Collected</div>);
            contents.push(<div key="at">@{prettyTime(collection.received_time)}</div>);
            if (fastest != null) {
                contents.push(
                    <div key="f">
                        <b>F + {ts - fastest}ms</b>
                    </div>
                );
            }
            if (thresholdTime != null) {
                const delta = ts - thresholdTime;
                let deltaClass = '';
                if (delta > 300) {
                    deltaClass = 'chunk-delay-red';
                } else if (delta > 150) {
                    deltaClass = 'chunk-delay-orange';
                }
                contents.push(
                    <div key="t" className={deltaClass}>
                        <b>T + {delta}ms</b>
                    </div>
                );
            }
        } else {
            contents.push(<div key="no-chunk">No chunk collected</div>);
        }
        if (!collection.chunk_included) {
            classes.push('chunk-missing');
        }
    }

    const titleAttr = shardIdInferred
        ? 'Shard id inferred from array position (legacy debug payload).'
        : undefined;

    if (chunkProduction != null) {
        if (chunkProduction.chunk_production_time != null) {
            contents.push(
                <div key="prod">Produced @{prettyTime(chunkProduction.chunk_production_time)}</div>
            );
            contents.push(
                <div key="dur">Duration: {chunkProduction.chunk_production_duration_millis}ms</div>
            );
        } else {
            contents.push(
                <div key="missed">
                    <b>MISSED CHUNK PRODUCTION</b>
                </div>
            );
        }
    }

    return (
        <td className={classes.join(' ')} title={titleAttr}>
            {contents}
        </td>
    );
};

const ApprovalCell = ({
    account,
    height,
    production,
    fastest,
}: {
    account: string;
    height: number;
    production: BlockProduction | null;
    fastest: number | null;
}) => {
    if (production == null) {
        return <td />;
    }
    const approval = production.approvals.approvals[account];
    if (approval == null) {
        return <td className="validator-missing" />;
    }
    const [inner, timestamp] = approval;
    const delta = approvalSkipDelta(inner, height);
    const classes = ['approval-cell'];
    const contents: ReactNode[] = [];
    if (delta === 0) {
        classes.push('validator-endorse');
    } else {
        classes.push(`validator-skip-${delta % 5}`);
        contents.push(<div key="skip">Skip {delta}</div>);
    }
    if (fastest != null) {
        const ts = parseTime(timestamp);
        contents.push(<div key="f">F + {ts - fastest}ms</div>);
    }
    return <td className={classes.join(' ')}>{contents}</td>;
};

const ApprovalHistorySection = ({ history }: { history: ApprovalHistoryEntry[] }) => {
    if (history.length === 0) {
        return (
            <div className="approval-history">
                <h2>Approval history</h2>
                <p>No approvals sent.</p>
            </div>
        );
    }
    // Render in reverse (most recent first) and classify rows.
    const reversed = [...history].reverse();
    return (
        <div className="approval-history">
            <h2>Approval history</h2>
            <table>
                <thead>
                    <tr>
                        <th>Time</th>
                        <th>Approval from</th>
                        <th>Approval to</th>
                        <th>Delay</th>
                        <th>Client-actor delay</th>
                    </tr>
                </thead>
                <tbody>
                    {reversed.map((entry, index) => {
                        const next = reversed[index + 1];
                        const classes: string[] = [];
                        if (next != null && next.target_height > entry.target_height) {
                            classes.push('approval-target-rollback');
                        } else if (entry.target_height !== entry.parent_height + 1) {
                            classes.push('approval-skip');
                        } else {
                            classes.push('approval-ok');
                        }
                        const clientActorDelay =
                            entry.timer_started_ago_millis - entry.expected_delay_millis;
                        return (
                            <tr
                                key={`${parseTime(entry.approval_creation_time)}-${index}`}
                                className={classes.join(' ')}>
                                <td>{prettyTime(entry.approval_creation_time)}</td>
                                <td>{entry.parent_height}</td>
                                <td>{entry.target_height}</td>
                                <td>{entry.expected_delay_millis}</td>
                                <td
                                    className={
                                        clientActorDelay > 150 ? 'client-actor-delayed' : undefined
                                    }>
                                    {clientActorDelay}
                                </td>
                            </tr>
                        );
                    })}
                </tbody>
            </table>
        </div>
    );
};

// Accepts either the ISO-8601 string that newer nodes emit or the
// `[year, ordinal_day, h, m, s, ns, off_h, off_m, off_s]` tuple that older
// nodes emit for `near_time::Utc`. Returns epoch-milliseconds, or NaN if the
// value is unrecognizable.
function parseTime(v: TimeValue): number {
    if (typeof v === 'string') return Date.parse(v);
    if (Array.isArray(v) && v.length >= 6) {
        const [year, doy, h, m, s, ns, offH = 0, offM = 0] = v;
        const utcMs =
            Date.UTC(year, 0, 1) +
            (doy - 1) * 86_400_000 +
            h * 3_600_000 +
            m * 60_000 +
            s * 1000 +
            Math.floor(ns / 1_000_000);
        return utcMs - (offH * 60 + offM) * 60_000;
    }
    return NaN;
}

function prettyTime(v: TimeValue): string {
    const time = new Date(parseTime(v));
    const hh = time.getUTCHours();
    const mm = String(time.getUTCMinutes()).padStart(2, '0');
    const ss = String(time.getUTCSeconds()).padStart(2, '0');
    const ms = String(time.getUTCMilliseconds()).padStart(3, '0');
    return `${hh}:${mm}:${ss}.${ms}`;
}
