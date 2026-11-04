/**
 * Polymarket taker fees (docs.polymarket.com/trading/fees):
 *
 *   fee (USDC) = shares × rate × (p × (1 − p))^exponent
 *
 * per match, rounded to 5 decimals. rate/exponent come from the market's own
 * fee schedule (Gamma `feesEnabled` + `feeSchedule`): crypto 0.07, sports
 * 0.05, politics 0.04, geopolitics 0, ... with exponent 1 today. Makers never
 * pay. A buy pays its fee in shares (fewer shares arrive); a sell pays it in
 * USDC (smaller proceeds).
 */

const DAY_MS = 24 * 3600_000;

const round5 = (x) => Math.round(x * 1e5) / 1e5;

/** Fee in USDC for `shares` matched at `price` under schedule `s`. */
export function matchFee(shares, price, s) {
    if (!s?.enabled || !(s.rate > 0) || !(price > 0 && price < 1)) return 0;
    return round5(shares * s.rate * Math.pow(price * (1 - price), s.exponent ?? 1));
}

/**
 * Taker fee on a walked fill (`walk` = [[price, shares], ...] per level).
 * Returns the fee in USDC, and for a buy also in shares (each level's fee
 * converted at that level's price, as the exchange deducts it).
 */
export function takerFee(side, walk, s) {
    let usd = 0;
    let shares = 0;
    for (const [p, q] of walk || []) {
        const f = matchFee(q, p, s);
        usd += f;
        if (side === "BUY" && p > 0) shares += f / p;
    }
    return { usd, shares, rate: s?.enabled ? s.rate : 0, exponent: s?.exponent ?? 1 };
}

/**
 * Per-token fee schedules from the Gamma API, cached. A schedule is fixed
 * for a market's life; the cache only expires so a long-running process
 * eventually drops markets it no longer trades.
 */
export class FeeSchedules {
    constructor(gammaHost, logger) {
        this.host = gammaHost;
        this.log = logger;
        this.cache = new Map(); // tokenId -> { at, promise }
    }

    /** Resolves to { enabled, rate, exponent, feeType } or rejects. */
    get(tokenId) {
        const hit = this.cache.get(tokenId);
        if (hit && Date.now() - hit.at < DAY_MS) return hit.promise;
        const promise = this._fetch(tokenId);
        const entry = { at: Date.now(), promise };
        this.cache.set(tokenId, entry);
        // Never cache a failure: the next fill retries.
        promise.catch(() => {
            if (this.cache.get(tokenId) === entry) this.cache.delete(tokenId);
        });
        return promise;
    }

    async _fetch(tokenId) {
        // Closed markets are excluded unless asked for; a 5-minute market can
        // close between the target's fill and our lookup.
        for (const extra of ["", "&closed=true"]) {
            const res = await fetch(`${this.host}/markets?clob_token_ids=${encodeURIComponent(tokenId)}${extra}`, {
                signal: AbortSignal.timeout(4_000),
            });
            if (!res.ok) throw new Error(`fee schedule HTTP ${res.status}`);
            const rows = await res.json();
            const m = Array.isArray(rows) ? rows[0] : null;
            if (!m) continue;
            const fs = m.feeSchedule || {};
            const rate = Number(fs.rate) || 0;
            return {
                enabled: !!m.feesEnabled && rate > 0,
                rate,
                exponent: Number.isFinite(Number(fs.exponent)) ? Number(fs.exponent) : 1,
                feeType: m.feeType || "",
            };
        }
        throw new Error("market not found for fee schedule");
    }
}
