import fs from "node:fs";
import path from "node:path";

const SETTLE_MS = 120_000; // a fill still missing from a feed after this is "never seen"

/**
 * Feed latency race: for every watched fill, when each feed delivered it.
 *
 * Keyed by tx/token/side so feeds that price the same fill slightly
 * differently still line up. One JSON line per fill goes to
 * logs/feedrace.jsonl once every feed has reported or SETTLE_MS passes.
 */
export class FeedRace {
    constructor(dir, logger, sources = ["ws", "polyedge"]) {
        this.file = path.join(dir, "feedrace.jsonl");
        this.log = logger;
        this.sources = sources;
        this.open = new Map();
        this.closed = new Map(); // key -> closedAt; feeds can re-deliver old fills
        this.totals = { n: 0, both: 0, leads: [], only: Object.fromEntries(sources.map((s) => [s, 0])) };
        this.timer = setInterval(() => this._sweep(), 10_000);
        if (typeof this.timer.unref === "function") this.timer.unref();
    }

    record(p, source) {
        const tx = String(p.transactionHash || p.transaction_hash || "").toLowerCase();
        if (!tx || !p.asset || !p.side) return;
        const key = `${tx}:${p.asset}:${String(p.side).toUpperCase()}`;
        const now = p.rxAt || Date.now();
        if (this.closed.has(key)) return;
        let e = this.open.get(key);
        if (!this.sources.includes(source)) return;
        if (!e) {
            e = {
                tx, asset: String(p.asset), side: String(p.side).toUpperCase(),
                wallet: String(p.proxyWallet || "").toLowerCase(),
                slug: p.slug || "", price: Number(p.price), size: Number(p.size),
                first: source, at: {}, blockTs: null, mempoolTs: null, createdAt: now,
            };
            this.open.set(key, e);
        }
        if (e.at[source] !== undefined) return; // first delivery per feed only
        e.at[source] = now;
        const ts = Number(p.timestamp) || 0;
        const tsMs = ts > 1e12 ? ts : ts * 1000;
        if (source === "polyedge") e.mempoolTs = tsMs || null;
        else if (tsMs && !e.blockTs) e.blockTs = tsMs;
        if (this.sources.every((s) => e.at[s] !== undefined)) this._close(key, e);
    }

    _sweep() {
        const now = Date.now();
        for (const [key, e] of this.open) if (now - e.createdAt > SETTLE_MS) this._close(key, e);
        for (const [key, at] of this.closed) if (now - at > 60 * 60_000) this.closed.delete(key);
    }

    _close(key, e) {
        this.open.delete(key);
        this.closed.set(key, Date.now());
        const [a, b] = this.sources;
        const row = {
            t: new Date(e.createdAt).toISOString(), wallet: e.wallet, side: e.side, slug: e.slug,
            price: e.price, size: e.size, tx: e.tx, first: e.first,
            rx: e.at, blockTs: e.blockTs, mempoolTs: e.mempoolTs,
        };
        this.totals.n++;
        if (e.at[a] !== undefined && e.at[b] !== undefined) {
            row.leadMs = e.at[a] - e.at[b]; // > 0: b (polyedge) delivered first
            this.totals.both++;
            this.totals.leads.push(row.leadMs);
            if (this.totals.leads.length > 5000) this.totals.leads.shift();
            this.log.info(
                `Feed race ${e.side} ${e.slug}: ${row.leadMs >= 0 ? `PolyEdge ahead by ${row.leadMs}ms` : `RTDS ahead by ${-row.leadMs}ms`}`
            );
        } else {
            const only = e.at[a] !== undefined ? a : b;
            row.only = only;
            this.totals.only[only] = (this.totals.only[only] || 0) + 1;
            this.log.info(`Feed race ${e.side} ${e.slug}: only ${only} saw tx ${e.tx.slice(0, 10)}`);
        }
        try { fs.appendFileSync(this.file, JSON.stringify(row) + "\n"); } catch { /* best effort */ }
    }

    summary() {
        const l = [...this.totals.leads].sort((x, y) => x - y);
        const q = (p) => (l.length ? l[Math.min(l.length - 1, Math.floor(p * l.length))] : null);
        return {
            fills: this.totals.n, both: this.totals.both, only: this.totals.only,
            polyedgeFirst: l.filter((x) => x > 0).length,
            medianLeadMs: q(0.5), p10LeadMs: q(0.1), p90LeadMs: q(0.9),
        };
    }

    stop() {
        clearInterval(this.timer);
        for (const [key, e] of this.open) this._close(key, e);
    }
}
