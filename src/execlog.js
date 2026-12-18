import path from "node:path";
import { randomUUID } from "node:crypto";
import { DebouncedJsonStore } from "./persist.js";
import { depthAt } from "./orderbook.js";

export const MAX_EXECS = 300;
const EPS = 1e-6;

/**
 * One row of the target-vs-copy comparison: the target's fill and the book
 * when we detected it, next to what our copy actually got and the book it
 * executed against. Every number comes from the feed, the exchange or a real
 * book snapshot; nothing is estimated.
 *
 * copy.status: pending | filled | partial | failed (order sent, nothing
 * filled) | skipped (no order sent: a rule or limit said no).
 */
export function newExec(t) {
    return {
        id: randomUUID().slice(0, 8),
        side: t.side,
        asset: t.asset,
        slug: t.slug,
        outcome: t.outcome,
        title: t.title || "",
        eventSlug: t.eventSlug || "",
        copyId: null,
        target: {
            price: t.price,
            shares: t.size,
            usd: t.usdSize,
            matchAt: t.matchAt || null, // exchange match time (often whole seconds)
            rxAt: t.rxAt || t.detectedAt || null, // when the feed handed it to us
            source: t.source || "",
            txHash: t.txHash || "",
            book: null,
            bookErr: null,
        },
        copy: {
            status: "pending",
            reason: null,
            dueAt: null,
            orderAt: null,
            at: null,
            limit: null,
            wantUsd: null,
            wantShares: null,
            shares: 0,
            usd: 0,
            priceAvg: null,
            walk: null,
            book: null,
            bookErr: null,
            confirmed: false,
            dryRun: false,
        },
    };
}

/**
 * The detection snapshot (t.detectBook) is taken after the target's order
 * matched, so it shows what was left at their price, not what they took.
 */
export function attachTargetBook(x, t, done) {
    const p = t.detectBook;
    if (!p) return;
    p.then(
        (b) => { x.target.book = depthAt(b, x.side, x.target.price); },
        (e) => { x.target.bookErr = e.message; },
    ).finally(done);
}

/** Mark the copy as sent with its limit and wanted size. */
export function orderExec(x, { at = Date.now(), limit, wantUsd = null, wantShares = null }) {
    Object.assign(x.copy, { orderAt: at, limit, wantUsd, wantShares });
}

/**
 * Record what the copy really got. `book` is the raw book it executed
 * against, when we have one.
 */
export function settleExec(x, fill, book = null) {
    const c = x.copy;
    c.shares = fill.shares || 0;
    c.usd = fill.usd || 0;
    c.priceAvg = c.shares > EPS ? c.usd / c.shares : null;
    c.at = fill.filledAt || fill.repliedAt || fill.at || Date.now();
    if (fill.walk) c.walk = fill.walk;
    c.confirmed = !!fill.confirmed;
    c.dryRun = !!fill.dryRun;
    // Taker fee: { mode, usd, shares (buys pay in shares), rate, exponent }.
    // shares/usd/priceAvg above stay the gross market fill.
    if (fill.fee !== undefined) c.fee = fill.fee;
    if (book && c.limit != null) c.book = depthAt(book, x.side, c.limit);
    if (fill.grossShares != null) {
        // Dry-run live fills report net amounts; compare gross to the target.
        c.shares = fill.grossShares;
        c.usd = fill.grossUsd;
        c.priceAvg = c.shares > EPS ? c.usd / c.shares : null;
    }
    let partial = fill.partial;
    if (partial == null) {
        partial = x.side === "BUY" && c.wantUsd != null
            ? c.usd < c.wantUsd - 0.02
            : c.wantShares != null && c.shares < c.wantShares - 0.02;
    }
    c.status = c.shares <= EPS ? "failed" : partial ? "partial" : "filled";
    if (c.status === "partial") {
        c.reason = x.side === "BUY" && c.wantUsd != null
            ? `filled $${c.usd.toFixed(2)} of $${Number(c.wantUsd).toFixed(2)}`
            : `filled ${c.shares.toFixed(2)} of ${Number(c.wantShares).toFixed(2)} shares`;
    }
}

/** No fill: "failed" when an order went out, "skipped" when none did. */
export function skipExec(x, reason) {
    x.copy.status = x.copy.orderAt ? "failed" : "skipped";
    x.copy.reason = reason;
}

/** Cents worse than the target (positive = we paid more / sold for less). */
export function slipCents(x) {
    const p = x.copy.priceAvg;
    if (p == null || !(x.copy.shares > EPS)) return null;
    return (x.side === "BUY" ? p - x.target.price : x.target.price - p) * 100;
}

export function execStats(list) {
    const s = { total: list.length, pending: 0, filled: 0, partial: 0, failed: 0, skipped: 0, avgSlipCents: null, avgLagMs: null };
    let slip = 0;
    let slipW = 0;
    let lag = 0;
    let lagN = 0;
    for (const x of list) {
        s[x.copy.status] = (s[x.copy.status] || 0) + 1;
        const sc = slipCents(x);
        if (sc != null) {
            // Weight by size so a $1 copy does not count as much as a $1,000 one.
            slip += sc * x.copy.usd;
            slipW += x.copy.usd;
        }
        if (x.copy.at && x.target.rxAt && x.copy.shares > EPS) {
            lag += x.copy.at - x.target.rxAt;
            lagN++;
        }
    }
    if (slipW > 0) s.avgSlipCents = slip / slipW;
    if (lagN) s.avgLagMs = lag / lagN;
    return s;
}

/**
 * The live bot's executions, kept beside its book so the dashboard can show
 * them next to the paper wallets. Records are looked up by the trade object
 * that flows through the copy path.
 */
export class ExecLog {
    constructor(dir, logger) {
        this.log = logger;
        this.store = new DebouncedJsonStore(path.join(dir, "executions.json"), 500);
        const raw = this.store.load(null);
        this.list = Array.isArray(raw?.execs) ? raw.execs : [];
        for (const x of this.list) {
            if (x.copy?.status === "pending") skipExec(x, "bot restarted before the copy finished");
        }
        this._byTrade = new WeakMap();
        this._listeners = new Set();
    }

    onChange(fn) {
        this._listeners.add(fn);
    }

    _changed() {
        this.store.schedule({ execs: this.list });
        for (const fn of this._listeners) {
            try { fn(); } catch { /* never break trading */ }
        }
    }

    flush() {
        this.store.schedule({ execs: this.list });
        this.store.flushSync();
    }

    start(t) {
        const x = newExec(t);
        this.list.push(x);
        if (this.list.length > MAX_EXECS) this.list.splice(0, this.list.length - MAX_EXECS);
        this._byTrade.set(t, x);
        this._changed();
        return x;
    }

    /** Once t.detectBook is set (off the order path). */
    attachBook(t) {
        const x = this._byTrade.get(t);
        if (x) attachTargetBook(x, t, () => this._changed());
    }

    _with(t, fn) {
        const x = this._byTrade.get(t);
        if (!x) return;
        try { fn(x); } catch (e) { this.log.warn(`exec log: ${e.message}`); }
        this._changed();
    }

    order(t, opts) {
        this._with(t, (x) => orderExec(x, opts));
    }

    /** `book` is a raw book or a promise of one (filled in when it lands). */
    filled(t, fill, book = null) {
        this._with(t, (x) => {
            settleExec(x, fill, book && typeof book.then !== "function" ? book : null);
            if (book && typeof book.then === "function") {
                book.then(
                    (b) => { x.copy.book = depthAt(b, x.side, x.copy.limit); },
                    (e) => { x.copy.bookErr = e.message; },
                ).finally(() => this._changed());
            }
        });
    }

    /** Exchange-confirmed numbers replace the order reply's. */
    confirmed(t, fill) {
        this._with(t, (x) => {
            if (!(fill?.shares > 0)) return;
            settleExec(x, { ...fill, walk: fill.walk || x.copy.walk, partial: null });
            x.copy.confirmed = true;
        });
    }

    skipped(t, reason) {
        this._with(t, (x) => {
            if (x.copy.status !== "pending") return;
            skipExec(x, reason);
        });
    }

    view(limit = 150) {
        return {
            id: "live",
            stats: execStats(this.list),
            execs: limit > 0 ? this.list.slice(-limit).reverse() : [],
        };
    }
}
