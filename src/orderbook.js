const EPS = 1e-9;

/**
 * Full L2 book from the CLOB REST API. Levels are re-sorted best-first since
 * the API's ordering is not something to rely on.
 */
export async function fetchBook(clobHost, tokenId, timeoutMs = 3_000) {
    const res = await fetch(`${clobHost}/book?token_id=${encodeURIComponent(tokenId)}`, {
        signal: AbortSignal.timeout(timeoutMs),
    });
    if (!res.ok) throw new Error(`book HTTP ${res.status}`);
    const raw = await res.json();
    const levels = (rows) => (Array.isArray(rows) ? rows : [])
        .map((l) => ({ price: Number(l.price), size: Number(l.size) }))
        .filter((l) => l.price > 0 && l.size > 0);
    return {
        bids: levels(raw.bids).sort((a, b) => b.price - a.price),
        asks: levels(raw.asks).sort((a, b) => a.price - b.price),
        fetchedAt: Date.now(),
    };
}

/**
 * Simulated FAK buy: spend up to `usd` on asks priced at or below `worstPrice`.
 * Whatever the book cannot cover inside the limit is killed, as on the exchange.
 */
export function walkBuy(book, usd, worstPrice) {
    let left = usd;
    let shares = 0;
    let spent = 0;
    let levels = 0;
    for (const l of book.asks) {
        if (left <= EPS || l.price > worstPrice + EPS) break;
        const take = Math.min(left, l.price * l.size);
        shares += take / l.price;
        spent += take;
        left -= take;
        levels++;
    }
    return result(shares, spent, levels, book.asks[0]?.price ?? null, left > 0.005);
}

/** Simulated FAK sell: hit bids at or above `worstPrice` for up to `shares`. */
export function walkSell(book, shares, worstPrice) {
    let left = shares;
    let sold = 0;
    let proceeds = 0;
    let levels = 0;
    for (const l of book.bids) {
        if (left <= EPS || l.price < worstPrice - EPS) break;
        const take = Math.min(left, l.size);
        sold += take;
        proceeds += take * l.price;
        left -= take;
        levels++;
    }
    return result(sold, proceeds, levels, book.bids[0]?.price ?? null, left > 0.005);
}

function result(shares, usd, levels, bestPrice, partial) {
    return {
        shares,
        usd,
        priceAvg: shares > EPS ? usd / shares : 0,
        levels,
        bestPrice,
        partial: shares > EPS && partial,
    };
}
