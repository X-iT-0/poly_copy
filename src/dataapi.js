/**
 * Polymarket Data API v2 (v1 was retired 2026-11-02 and now returns an error).
 *
 * v2 wraps rows in { data: [...] } and renames fields to snake_case. These
 * helpers normalize rows back to the camelCase shape the RTDS activity socket
 * sends, so every consumer keeps one field vocabulary.
 */

function normActivity(r) {
    return {
        proxyWallet: r.proxy_wallet,
        asset: r.token_id,
        conditionId: r.condition_id,
        side: r.side,
        price: r.price,
        size: r.size,
        usdcSize: r.usdc_size,
        timestamp: r.timestamp,
        transactionHash: r.transaction_hash,
        outcome: r.outcome,
        outcomeIndex: r.outcome_index,
        title: r.title,
        slug: r.slug,
        eventSlug: r.event_slug,
        type: r.type,
    };
}

async function getRows(url, timeoutMs) {
    const res = await fetch(url, { signal: AbortSignal.timeout(timeoutMs) });
    if (!res.ok) throw new Error(`HTTP ${res.status}`);
    const json = await res.json();
    const rows = Array.isArray(json) ? json : json?.data;
    return Array.isArray(rows) ? rows : [];
}

/** Recent TRADE activity for a wallet, normalized to the socket's shape. */
export async function fetchActivity(host, user, limit = 20, timeoutMs = 3_000) {
    const rows = await getRows(`${host}/v2/activity?user=${user}&type=TRADE&limit=${limit}`, timeoutMs);
    return rows.map(normActivity);
}

/** Open positions for a wallet: { asset, size, conditionId } per row. */
export async function fetchPositions(host, user, timeoutMs = 10_000) {
    const rows = await getRows(`${host}/v2/positions?user=${user}&limit=500&sizeThreshold=0.1`, timeoutMs);
    return rows.map((r) => ({
        asset: r.token_id,
        size: Number(r.current_size) || 0,
        conditionId: r.condition_id,
    }));
}
