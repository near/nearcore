import { useQuery } from '@tanstack/react-query';
import { Fragment, ReactNode } from 'react';
import { useSearchParams } from 'react-router-dom';
import { DebugBlockStatus, DebugChunkStatus, fetchBlockStatus } from './api';
import './CongestionControlView.scss';

type CongestionControlViewProps = {
    addr: string;
};

export const CongestionControlView = ({ addr }: CongestionControlViewProps) => {
    const [searchParams] = useSearchParams();
    const heightParam = searchParams.get('height');
    const startingHeight = heightParam != null ? Number(heightParam) : null;
    const {
        data: response,
        error,
        isLoading,
    } = useQuery(['congestionBlockStatus', addr, startingHeight], () =>
        fetchBlockStatus(addr, startingHeight, null, null)
    );

    if (isLoading) {
        return <div>Loading...</div>;
    }
    if (error) {
        return <div className="error">{(error as Error).stack}</div>;
    }

    const blocks = response ? sortBlocks(response.status_response.BlockStatus.blocks) : [];
    const title = startingHeight != null ? `Blocks from ${startingHeight}` : 'Congestion control';
    return (
        <div className="congestion-control-view">
            <h1>{title}</h1>
            <p className="explanation">
                <b>delayed</b>: sum of gas in currently delayed receipts
                <br />
                <b>buffered</b>: sum of gas in currently buffered receipts
                <br />
                <b>receipt</b>: size of borsh-serialized receipts stored in state because they were
                delayed, buffered, postponed, or yielded
                <br />
                <b>allowed</b>: if fully congested, only this shard can forward receipts
            </p>
            <h2>Blocks</h2>
            <BlocksTable blocks={blocks} />
        </div>
    );
};

// Sort descending by block_height; block_timestamp is only a tie-breaker and
// is reduced to a sub-1 fractional part so it can't dominate height.
function sortBlocks(blocks: DebugBlockStatus[]): DebugBlockStatus[] {
    const key = (b: DebugBlockStatus) => b.block_height + ((b.block_timestamp / 1e12) % 1);
    return [...blocks].sort((a, b) => key(b) - key(a));
}

const BlocksTable = ({ blocks }: { blocks: DebugBlockStatus[] }) => {
    const shardIdSet = new Set<number>();
    for (const block of blocks) {
        for (const chunk of block.chunks) {
            shardIdSet.add(chunk.shard_id);
        }
    }
    const shardIds = Array.from(shardIdSet).sort((a, b) => a - b);

    return (
        <table className="blocks-table">
            <tbody>
                <tr>
                    <th>Height</th>
                    {shardIds.map((id) => (
                        <th key={id} colSpan={5}>
                            Shard {id}{' '}
                            (congestion_level/delayed(Tgas)/buffered(Tgas)/receipt(MiB)/allowed(shard))
                        </th>
                    ))}
                </tr>
                {blocks.map((block) => (
                    <BlockRow key={block.block_hash} block={block} shardIds={shardIds} />
                ))}
            </tbody>
        </table>
    );
};

const BlockRow = ({ block, shardIds }: { block: DebugBlockStatus; shardIds: number[] }) => {
    const chunkByShard = new Map<number, DebugChunkStatus>();
    for (const c of block.chunks) {
        chunkByShard.set(c.shard_id, c);
    }
    return (
        <tr>
            <td className="block-height">
                <span>{block.block_height}</span>
            </td>
            {shardIds.map((id) => (
                <ChunkCells key={id} chunk={chunkByShard.get(id)} />
            ))}
        </tr>
    );
};

const ChunkCells = ({ chunk }: { chunk: DebugChunkStatus | undefined }) => {
    if (chunk == null) {
        return (
            <Fragment>
                <NotAvailable />
                <NotAvailable />
                <NotAvailable />
                <NotAvailable />
                <NotAvailable />
            </Fragment>
        );
    }
    const v1 = chunk.congestion_info?.V1;
    return (
        <Fragment>
            <CongestionLevelCell level={chunk.congestion_level} />
            {v1 ? (
                <>
                    <td>{toTgas(v1.delayed_receipts_gas)}</td>
                    <td>{toTgas(v1.buffered_receipts_gas)}</td>
                    <td>{toMiB(v1.receipt_bytes)}</td>
                    <td>{v1.allowed_shard}</td>
                </>
            ) : (
                <>
                    <NotAvailable />
                    <NotAvailable />
                    <NotAvailable />
                    <NotAvailable />
                </>
            )}
        </Fragment>
    );
};

const CongestionLevelCell = ({ level }: { level: number | null | undefined }): ReactNode => {
    if (level == null) return <NotAvailable />;
    return <td>{level.toFixed(2)}</td>;
};

const NotAvailable = () => <td className="not-available">N/A</td>;

const TGAS = 1e12;
const MIB = 1024 ** 2;

function toTgas(gas: number): string {
    return (gas / TGAS).toFixed(2);
}

function toMiB(bytes: number): string {
    return (bytes / MIB).toFixed(2);
}
