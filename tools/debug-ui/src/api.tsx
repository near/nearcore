import { EntityQueryWithParams } from './entity_debug/types';

export interface StatusResponse {
    chain_id: string;
    latest_protocol_version: number;
    node_key: string;
    node_public_key: string;
    protocol_version: number;
    rpc_addr?: string;
    sync_info: StatusSyncInfo;
    uptime_sec: number;
    validator_account_id: string | null;
    validator_public_key: string | null;
    validators: ValidatorInfo[];
    version: BuildInfo;
    detailed_debug_status: DetailedDebugStatus | null;
}

export interface StatusSyncInfo {
    earliest_block_hash: string;
    earliest_block_height: number;
    earliest_block_time: string;
    epoch_id: string;
    epoch_start_height: number;
    latest_block_hash: string;
    latest_block_height: number;
    latest_block_time: string;
    latest_state_root: string;
    syncing: boolean;
}

export interface ValidatorInfo {
    account_id: string;
    is_slashed: boolean;
}

export interface BuildInfo {
    build: string;
    rustc_version: string;
    version: string;
}

export interface DetailedDebugStatus {
    network_info: NetworkInfoView;
    sync_status: string;
    catchup_status: CatchupStatusView[];
    current_head_status: BlockStatusView;
    current_header_head_status: BlockStatusView;
    block_production_delay_millis: number;
}

export interface NetworkInfoView {
    peer_max_count: number;
    num_connected_peers: number;
    connected_peers: PeerInfoView[];
    known_producers: KnownProducerView[];
    tier1_accounts_keys?: string[];
    tier1_accounts_data?: AccountData[];
    tier1_connections?: PeerInfoView[];
}

export interface CatchupStatusView {
    sync_block_hash: string;
    sync_block_height: number;
    shard_sync_status: { [shard_id: number]: string };
    blocks_to_catchup: BlockStatusView[];
}

export interface BlockStatusView {
    height: number;
    hash: string;
}

export interface PeerInfoView {
    addr: string;
    account_id: string | null;
    height: number | null;
    block_hash: string | null;
    is_highest_block_invalid: boolean;
    tracked_shards: number[];
    archival: boolean;
    peer_id: string;
    received_bytes_per_sec: number;
    sent_bytes_per_sec: number;
    last_time_peer_requested_millis: number;
    last_time_received_message_millis: number;
    connection_established_time_millis: number;
    is_outbound_peer: boolean;
    nonce: number;
}

export interface KnownProducerView {
    account_id: string;
    peer_id: string;
    next_hops: string[] | null;
}

export interface PeerAddr {
    addr: string;
    peer_id: string;
}

export interface AccountData {
    peer_id: string;
    proxies: PeerAddr[];
    account_key: string;
    version: number;
    timestamp: string;
}

export type SyncStatusView =
    | 'AwaitingPeers'
    | 'NoSync'
    | {
          EpochSync:
              | 'NotStarted'
              | {
                    InProgress: {
                        source_peer_height: number;
                        source_peer_id: string;
                        attempt_time: string;
                    };
                }
              | 'Done';
      }
    | {
          HeaderSync: {
              start_height: number;
              current_height: number;
              highest_height: number;
          };
      }
    | {
          StateSync: {
              sync_hash: string;
              sync_status: { [shard_id: number]: string };
              download_tasks: string[];
              computation_tasks: string[];
          };
      }
    | {
          BlockSync: {
              start_height: number;
              current_height: number;
              highest_height: number;
          };
      };

export interface DebugBlockStatusData {
    blocks: DebugBlockStatus[];
    missed_heights: MissedHeightInfo[];
    head: string;
    header_head: string;
}

export interface DebugBlockStatus {
    block_hash: string;
    prev_block_hash: string;
    block_height: number;
    block_timestamp: number;
    block_producer: string | null;
    full_block_missing: boolean;
    is_on_canonical_chain: boolean;
    chunks: DebugChunkStatus[];
    processing_time_ms?: number;
    gas_price_ratio: number;
}

export interface MissedHeightInfo {
    block_height: number;
    block_producer: string | null;
}

export interface DebugChunkStatus {
    shard_id: number;
    chunk_hash: string;
    chunk_producer: string | null;
    gas_used: number;
    processing_time_ms?: number;
    endorsement_ratio?: number;
    congestion_level?: number | null;
    congestion_info?: ChunkCongestionInfo | null;
}

export type ChunkCongestionInfo = {
    V1: {
        delayed_receipts_gas: number;
        buffered_receipts_gas: number;
        receipt_bytes: number;
        allowed_shard: number;
    };
};

export interface ShardSizeAndParts {
    shard_id: number;
    shard_index: number;
    shard_size: number;
    state_parts_count: number;
    state_header_exists: boolean;
}

export interface EpochInfoView {
    epoch_height: number;
    epoch_id: string;
    height: number;
    first_block: null | [string, string];
    block_producers: ValidatorInfo[];
    chunk_producers: string[];
    chunk_validators: string[];
    validator_info: EpochValidatorInfo | null;
    protocol_version: number;
    // Newer nodes send self-describing entries. Older nodes send tuples indexed by shard
    // index, which does not identify the shards after a resharding.
    // TODO(#16236): get rid of the tuples variant once all nodes are updated and return the entries
    // in the new format.
    shards_size_and_parts: ShardSizeAndParts[] | [number, number, boolean][];
}

export type NormalizedShardSizes = {
    entries: ShardSizeAndParts[];
    keyedByShardId: boolean;
};

// Both payload shapes are arrays, so they are told apart by their elements: the legacy one
// holds tuples. An empty array is identical either way, so it can take either branch.
function isLegacyShardsSizeAndParts(
    value: EpochInfoView['shards_size_and_parts']
): value is [number, number, boolean][] {
    return Array.isArray(value[0]);
}

// Accepts either payload shape, reporting which one it got so callers can label shards
// accurately instead of silently presenting a shard index as a shard id. Legacy entries get
// `shard_id: -1`; when `keyedByShardId` is false, callers should use `shard_index` instead.
export function normalizeShardsSizeAndParts(
    value: EpochInfoView['shards_size_and_parts']
): NormalizedShardSizes {
    if (isLegacyShardsSizeAndParts(value)) {
        return {
            entries: value.map(([shardSize, statePartsCount, stateHeaderExists], shardIndex) => ({
                shard_id: -1,
                shard_index: shardIndex,
                shard_size: shardSize,
                state_parts_count: statePartsCount,
                state_header_exists: stateHeaderExists,
            })),
            keyedByShardId: false,
        };
    }
    return { entries: value, keyedByShardId: true };
}

export interface EpochValidatorInfo {
    current_validators: CurrentEpochValidatorInfo[];
    next_validators: NextEpochValidatorInfo[];
    current_fishermen: ValidatorStakeView[];
    next_fishermen: ValidatorStakeView[];
    current_proposals: ValidatorStakeView[];
    prev_epoch_kickout: ValidatorKickoutView[];
    epoch_start_height: number;
    epoch_height: number;
}

export interface CurrentEpochValidatorInfo {
    account_id: string;
    public_key: string;
    is_slashed: boolean;
    stake: string;
    shards: number[];
    num_produced_blocks: number;
    num_expected_blocks: number;
    num_produced_chunks: number;
    num_expected_chunks: number;
    num_produced_endorsements: number;
    num_expected_endorsements: number;
}

export interface NextEpochValidatorInfo {
    account_id: string;
    public_key: string;
    stake: string;
    shards: number[];
}

export interface ValidatorStakeView {
    account_id: string;
    public_key: string;
    stake: string;
    validator_stake_struct_version: 'V1' | 'V2';
    // Only in V2: hash of the validator's ML-DSA-65 public key.
    pq_key_hash?: string;
}

export interface ValidatorKickoutView {
    account_id: string;
    reason: ValidatorKickoutReason;
}

export type ValidatorKickoutReason =
    | 'Slashed'
    | { NotEnoughBlocks: { produced: number; expected: number } }
    | { NotEnoughChunks: { produced: number; expected: number } }
    | { NotEnoughChunkEndorsements: { produced: number; expected: number } }
    | 'Unstaked'
    | { NotEnoughStake: { stake: string; threshold: string } }
    | 'DidNotGetASeat';

export interface PeerStoreView {
    peer_states: KnownPeerStateView[];
}

export interface KnownPeerStateView {
    peer_id: string;
    status: string;
    addr: string;
    first_seen: number;
    last_seen: number;
    last_attempt: [number, string] | null;
}

export interface SyncStatusResponse {
    status_response: {
        SyncStatus: SyncStatusView;
    };
}

export interface TrackedShardsResponse {
    status_response: {
        TrackedShards: {
            shards_tracked_this_epoch: boolean[];
            shards_tracked_next_epoch: boolean[];
        };
    };
}

export interface BlockStatusResponse {
    status_response: {
        BlockStatus: DebugBlockStatusData;
    };
}

export interface EpochInfoResponse {
    status_response: {
        EpochInfo: EpochInfoView[];
    };
}

export interface PeerStoreResponse {
    status_response: {
        PeerStore: PeerStoreView;
    };
}

export interface ConnectionInfoView {
    peer_id: string;
    addr: string;
    time_established: number;
    time_connected_until: number;
}

export interface RecentOutboundConnectionsView {
    recent_outbound_connections: ConnectionInfoView[];
}

export interface RecentOutboundConnectionsResponse {
    status_response: {
        RecentOutboundConnections: RecentOutboundConnectionsView;
    };
}

export interface EdgeView {
    peer0: string;
    peer1: string;
    nonce: number;
}

export interface SnapshotHostInfoView {
    peer_id: string;
    sync_hash: string;
    epoch_height: number;
    shards: number[];
}

export interface SnapshotHostsView {
    hosts: SnapshotHostInfoView[];
}

export interface SnapshotHostsResponse {
    status_response: {
        SnapshotHosts: SnapshotHostsView;
    };
}

export type DroppedReason = 'HeightProcessed' | 'TooManyProcessingBlocks';

export type BlockProcessingStatus =
    | 'Orphan'
    | 'WaitingForChunks'
    | 'InProcessing'
    | 'Accepted'
    | { Error: string }
    | { Dropped: DroppedReason }
    | 'Unknown';

export interface BlockProcessingInfo {
    height: number;
    hash: string;
    received_timestamp: string;
    in_progress_ms: number;
    orphaned_ms: number | null;
    missing_chunks_ms: number | null;
    block_status: BlockProcessingStatus;
    chunks_info: ChunkProcessingInfo[] | null;
}

export interface PartCollectionInfo {
    part_owner: string;
    received_time: string | null;
    forwarded_received_time: string | null;
    chunk_received_time: string | null;
}

export type ChunkProcessingStatus = 'NeedToRequest' | 'Requested' | 'Completed';

export interface ChunkProcessingInfo {
    height_created: number;
    shard_id: number;
    chunk_hash: string;
    prev_block_hash: string;
    created_by: string | null;
    status: ChunkProcessingStatus;
    requested_timestamp: string | null;
    completed_timestamp: string | null;
    request_duration: number | null;
    chunk_parts_collection: PartCollectionInfo[];
}

export interface ChainProcessingInfo {
    num_blocks_in_processing: number;
    num_orphans: number;
    num_blocks_missing_chunks: number;
    blocks_info: BlockProcessingInfo[];
    floating_chunks_info: ChunkProcessingInfo[];
}

export interface ChainProcessingStatusResponse {
    status_response: {
        ChainProcessingStatus: ChainProcessingInfo;
    };
}

export type ApprovalInner = { Endorsement: string } | { Skip: number };

// The server used to emit `near_time::Utc` as the `time` crate's default 9-tuple
// `[year, ordinal_day, h, m, s, ns, off_h, off_m, off_s]`; it now serializes
// Utc fields as ISO-8601 strings. Debug-UI accepts both so a frontend deployed
// ahead of the node binary still renders correctly.
export type OffsetDateTimeTuple = [
    number,
    number,
    number,
    number,
    number,
    number,
    number,
    number,
    number
];
export type TimeValue = string | OffsetDateTimeTuple;

export interface ApprovalHistoryEntry {
    parent_height: number;
    target_height: number;
    approval_creation_time: TimeValue;
    timer_started_ago_millis: number;
    expected_delay_millis: number;
}

export interface ChunkCollection {
    shard_id: number;
    chunk_producer: string;
    received_time: TimeValue | null;
    chunk_included: boolean;
}

export interface ApprovalAtHeightStatus {
    approvals: { [account_id: string]: [ApprovalInner, TimeValue] };
    ready_at: TimeValue | null;
}

export interface BlockProduction {
    approvals: ApprovalAtHeightStatus;
    chunks_collection_time: ChunkCollection[];
    block_production_time: TimeValue | null;
    block_included: boolean;
}

export interface ChunkProduction {
    chunk_production_time: TimeValue | null;
    chunk_production_duration_millis: number | null;
}

export interface ProductionAtHeight {
    block_production: BlockProduction | null;
    // Keyed by shard id (serialized as a string by serde).
    chunk_production: { [shard_id: string]: ChunkProduction };
}

export interface ValidatorStatus {
    validator_name: string | null;
    shards: number;
    head_height: number;
    validators: [string, number][] | null;
    approval_history: ApprovalHistoryEntry[];
    production: [number, ProductionAtHeight][];
    banned_chunk_producers: [string, string[]][];
}

export interface ValidatorStatusResponse {
    status_response: {
        ValidatorStatus: ValidatorStatus;
    };
}

export class HttpError extends Error {
    status: number;
    constructor(status: number, message: string) {
        super(message);
        this.status = status;
    }
}

export function isClientError(error: unknown): boolean {
    return error instanceof HttpError && error.status >= 400 && error.status < 500;
}

async function fetchJson<T>(url: string, init?: RequestInit): Promise<T> {
    const response = await fetch(url, init);
    if (!response.ok) {
        const body = await response.text().catch(() => '');
        throw new HttpError(response.status, body || response.statusText);
    }
    return response.json();
}

export function fetchBasicStatus(addr: string): Promise<StatusResponse> {
    return fetchJson(`http://${addr}/status`);
}

export function fetchFullStatus(addr: string): Promise<StatusResponse> {
    return fetchJson(`http://${addr}/debug/api/status`);
}

export function fetchSyncStatus(addr: string): Promise<SyncStatusResponse> {
    return fetchJson(`http://${addr}/debug/api/sync_status`);
}

export function fetchTrackedShards(addr: string): Promise<TrackedShardsResponse> {
    return fetchJson(`http://${addr}/debug/api/tracked_shards`);
}

export function fetchBlockStatus(
    addr: string,
    height: number | null,
    mode: string | null,
    numBlocks: number | null
): Promise<BlockStatusResponse> {
    const params = new URLSearchParams();
    if (height !== null) {
        params.append('starting_height', height.toString());
    }
    if (mode !== null) {
        params.append('mode', mode);
    }
    if (numBlocks !== null) {
        params.append('num_blocks', numBlocks.toString());
    }
    const query = params.toString() ? '?' + params : '';
    return fetchJson(`http://${addr}/debug/api/block_status${query}`);
}

export function fetchEpochInfo(addr: string, epochId: string | null): Promise<EpochInfoResponse> {
    const trailing = epochId ? `/${epochId}` : '';
    return fetchJson(`http://${addr}/debug/api/epoch_info${trailing}`);
}

// Lightweight variant of the recent-epochs list that omits the heavy per-validator
// `validator_info`. Use this for views that only need epoch metadata and
// producer/validator counts (recent epochs, epoch shards, current peers).
export function fetchEpochInfoLight(
    addr: string,
    epochId: string | null
): Promise<EpochInfoResponse> {
    const trailing = epochId ? `/${epochId}` : '';
    return fetchJson(`http://${addr}/debug/api/epoch_info_light${trailing}`);
}

export function fetchPeerStore(addr: string): Promise<PeerStoreResponse> {
    return fetchJson(`http://${addr}/debug/api/peer_store`);
}

export function fetchRecentOutboundConnections(
    addr: string
): Promise<RecentOutboundConnectionsResponse> {
    return fetchJson(`http://${addr}/debug/api/recent_outbound_connections`);
}

export function fetchSnapshotHosts(addr: string): Promise<SnapshotHostsResponse> {
    return fetchJson(`http://${addr}/debug/api/snapshot_hosts`);
}

export function fetchChainProcessingStatus(addr: string): Promise<ChainProcessingStatusResponse> {
    return fetchJson(`http://${addr}/debug/api/chain_processing_status`);
}

export function fetchValidatorStatus(addr: string): Promise<ValidatorStatusResponse> {
    return fetchJson(`http://${addr}/debug/api/validator_status`);
}

export type ClientConfig = Record<string, unknown>;

export function fetchClientConfig(addr: string): Promise<ClientConfig> {
    return fetchJson(`http://${addr}/debug/client_config`);
}

export interface SplitStorageInfoView {
    head_height: number | null;
    final_head_height: number | null;
    cold_head_height: number | null;
    hot_db_kind: string | null;
}

export interface SplitStoreStatusResponse {
    status_response: {
        SplitStoreStatus: SplitStorageInfoView;
    };
}

export function fetchSplitStoreInfo(addr: string): Promise<SplitStoreStatusResponse> {
    return fetchJson(`http://${addr}/debug/api/split_store_info`);
}

export type ApiEntityDataEntryValue = string | ApiEntityData;
export type ApiEntityData = { entries: ApiEntityDataEntry[] };
export type ApiEntityDataEntry = { name: string; value: ApiEntityDataEntryValue };

export function fetchEntity(
    addr: string,
    request: EntityQueryWithParams
): Promise<ApiEntityDataEntryValue> {
    return fetchJson(`http://${addr}/debug/api/entity`, {
        body: JSON.stringify(request),
        headers: {
            'Content-Type': 'application/json',
        },
        method: 'POST',
    });
}

export const INSTRUMENTED_WINDOW_LEN_MS = 500;

export function fetchInstrumentedThreadsView(
    addr: string
): Promise<InstrumentedThreadsViewResponse> {
    return fetchJson(`http://${addr}/debug/api/instrumented_threads`);
}

export interface InstrumentedThreadsViewResponse {
    status_response: {
        InstrumentedThreads: InstrumentedThreads;
    };
}

export interface InstrumentedThreads {
    threads: InstrumentedThread[];
    current_time_unix_ms: number;
    current_time_relative_ms: number;
}

export interface InstrumentedThread {
    thread_name: string;
    active_time_ns: number;
    message_types: string[];
    windows: InstrumentedWindow[];
    active_event: InstrumentedActiveEvent | null;
    queue: { [message_type: string]: number };
}

export interface InstrumentedActiveEvent {
    message_type: number;
    active_for_ns: number;
}

export interface InstrumentedWindow {
    start_time_ms: number;
    end_time_ms: number;
    events: InstrumentedEvent[];
    events_overfilled: boolean;
    summary: InstrumentedWindowSummary;
    dequeue_summary: InstrumentedWindowSummary;
}

export interface InstrumentedEvent {
    m: number;
    s: boolean;
    t: number;
}

export interface InstrumentedWindowSummary {
    message_stats_by_type: MessageStatsForType[];
}

export interface MessageStatsForType {
    m: number;
    c: number;
    t: number;
}
