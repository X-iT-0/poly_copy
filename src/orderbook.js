const EPS = 1e-9;

/**
 * Full L2 book from the CLOB REST API. Levels are re-sorted best-first since
 * the API's ordering is not something to rely on.
 *
 * requestedAt/fetchedAt bracket the request on our clock; serverAt is the
 * book's own timestamp from the exchange, when it sends one.
 */
export async function fetchBook(clobHost, tokenId, timeoutMs = 3_000) {
    const requestedAt = Date.now();
    const res = await fetch(`${clobHost}/book?token_id=${encodeURIComponent(tokenId)}`, {
        signal: AbortSignal.timeout(timeoutMs),
    });
    if (!res.ok) throw new Error(`book HTTP ${res.status}`);
    const raw = await res.json();
    const levels = (rows) => (Array.isArray(rows) ? rows : [])
        .map((l) => ({ price: Number(l.price), size: Number(l.size) }))
        .filter((l) => l.price > 0 && l.size > 0);
    const serverAt = Number(raw.timestamp);
    return {
        bids: levels(raw.bids).sort((a, b) => b.price - a.price),
        asks: levels(raw.asks).sort((a, b) => a.price - b.price),
        requestedAt,
        fetchedAt: Date.now(),
        serverAt: serverAt > 1e12 ? serverAt : null,
    };
}

/**
 * Simulated FAK buy: spend up to `usd` on asks priced at or below `worstPrice`.
 * Whatever the book cannot cover inside the limit is killed, as on the exchange.
 * `walk` lists each level taken as [price, shares].
 */
export function walkBuy(book, usd, worstPrice) {
    let left = usd;
    let shares = 0;
    let spent = 0;
    const walk = [];
    for (const l of book.asks) {
        if (left <= EPS || l.price > worstPrice + EPS) break;
        const take = Math.min(left, l.price * l.size);
        shares += take / l.price;
        spent += take;
        left -= take;
        walk.push([l.price, take / l.price]);
    }
    return result(shares, spent, walk, book.asks[0]?.price ?? null, left > 0.005);
}

/**
 * Simulated FAK buy sized in shares: take up to `shares` from asks priced at or
 * below `worstPrice`, spending no more than `maxUsd`. Whatever the book cannot
 * cover inside the limit is killed, so a thin book gives a partial fill.
 */
export function walkBuyShares(book, shares, worstPrice, maxUsd = Infinity) {
    let left = shares;
    let budget = maxUsd;
    let got = 0;
    let spent = 0;
    const walk = [];
    for (const l of book.asks) {
        if (left <= EPS || budget <= EPS || l.price > worstPrice + EPS) break;
        const take = Math.min(left, l.size, budget / l.price);
        got += take;
        spent += take * l.price;
        left -= take;
        budget -= take * l.price;
        walk.push([l.price, take]);
    }
    return result(got, spent, walk, book.asks[0]?.price ?? null, left > 0.005);
}

/** Simulated FAK sell: hit bids at or above `worstPrice` for up to `shares`. */
export function walkSell(book, shares, worstPrice) {
    let left = shares;
    let sold = 0;
    let proceeds = 0;
    const walk = [];
    for (const l of book.bids) {
        if (left <= EPS || l.price < worstPrice - EPS) break;
        const take = Math.min(left, l.size);
        sold += take;
        proceeds += take * l.price;
        left -= take;
        walk.push([l.price, take]);
    }
    return result(sold, proceeds, walk, book.bids[0]?.price ?? null, left > 0.005);
}

function result(shares, usd, walk, bestPrice, partial) {
    return {
        shares,
        usd,
        priceAvg: shares > EPS ? usd / shares : 0,
        levels: walk.length,
        walk,
        bestPrice,
        partial: shares > EPS && partial,
    };
}

/**
 * What a `side` order with limit `limit` faced: the top `n` levels of both
 * sides, and the liquidity inside the limit (asks <= limit for a buy, bids >=
 * limit for a sell). Small enough to store with every execution.
 */
export function depthAt(book, side, limit, n = 6) {
    const isBuy = side === "BUY";
    let shares = 0;
    let usd = 0;
    let levels = 0;
    for (const l of isBuy ? book.asks : book.bids) {
        if (isBuy ? l.price > limit + EPS : l.price < limit - EPS) break;
        shares += l.size;
        usd += l.size * l.price;
        levels++;
    }
    const top = (rows) => rows.slice(0, n).map((l) => [l.price, l.size]);
    return {
        requestedAt: book.requestedAt ?? null,
        at: book.fetchedAt,
        serverAt: book.serverAt ?? null,
        bestBid: book.bids[0]?.price ?? null,
        bestAsk: book.asks[0]?.price ?? null,
        bids: top(book.bids),
        asks: top(book.asks),
        limit,
        within: { shares, usd, levels },
    };
}

/**
 * Shares REST book snapshots between callers that want the book at the same
 * moment, e.g. the detection snapshot and a 0 ms-delay paper copy: both then
 * see one real book instead of two fetches a few ms apart.
 */
export class BookTap {
    constructor(clobHost, { slackMs = 25, keepMs = 2_000 } = {}) {
        this.clobHost = clobHost;
        this.slackMs = slackMs;
        this.keepMs = keepMs;
        this.last = new Map(); // tokenId -> { startedAt, promise }
    }

    /** A book whose request started no earlier than `notBefore` (ms). */
    get(tokenId, notBefore = Date.now()) {
        const cur = this.last.get(tokenId);
        if (cur && cur.startedAt >= notBefore - this.slackMs) return cur.promise;
        const entry = { startedAt: Date.now(), promise: fetchBook(this.clobHost, tokenId) };
        this.last.set(tokenId, entry);
        const drop = () => {
            const h = setTimeout(() => {
                if (this.last.get(tokenId) === entry) this.last.delete(tokenId);
            }, this.keepMs);
            h.unref?.();
        };
        entry.promise.then(drop, drop);
        return entry.promise;
    }
}
