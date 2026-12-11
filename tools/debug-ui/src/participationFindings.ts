type Metric = 'blocks' | 'chunks' | 'endorsements';
type Finding = {
    accountId: string;
    metric: Metric;
    status: 'shortfall' | 'unknown' | 'inconsistent';
    produced: number | null;
    expected: number | null;
};

const metrics = ['blocks', 'chunks', 'endorsements'] as const;

function safeCount(value: unknown): number | null {
    return typeof value === 'number' && Number.isSafeInteger(value) && value >= 0
        ? value
        : null;
}

// A shortfall is an observation, not a verdict about a validator or its
// eventual kickout. Missing/invalid counters are never treated as zero.
export function participationFindings(rows: unknown): Finding[] | null {
    if (!Array.isArray(rows)) return null;
    const findings: Finding[] = [];
    const seen = new Set<string>();
    for (const row of rows) {
        if (!row || typeof row.account_id !== 'string' || !row.account_id || seen.has(row.account_id)) {
            return null;
        }
        seen.add(row.account_id);
        for (const metric of metrics) {
            const produced = safeCount(row['num_produced_' + metric]);
            const expected = safeCount(row['num_expected_' + metric]);
            const status =
                produced === null || expected === null ? 'unknown'
                : produced > expected ? 'inconsistent'
                : produced < expected ? 'shortfall'
                : null;
            if (status) findings.push({ accountId: row.account_id, metric, status, produced, expected });
        }
    }
    return findings;
}
