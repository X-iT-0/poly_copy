import path from "node:path";
import { fmt } from "./logger.js";
import { DebouncedJsonStore } from "./persist.js";

const EPS = 1e-6;

function isFlatShareMap(raw) {
    if (!raw || typeof raw !== "object") return false;
    const vals = Object.values(raw);
    return vals.length > 0 && typeof vals[0] === "number";
}

/**
 * Tracks our open positions (for matched buy/sell PnL logs) and each target's
 * share counts (for proportional sells). Persisted to state.json so restarts
 * don't lose open positions.
 *
 * Target-keyed maps (`targetShares`, `targetCopiedUsd`, `copiedShares`) are
 * `{ [targetAddress]: { [asset]: number } }` so two wallets in the same
 * market do not mix sell fractions.
 *
 * For FIXED copy mode, `targetCopiedUsd` stores the target's buy USD that we
 * actually mirrored, so sells scale as: ourPos * (targetSellUsd / targetCopiedUsd).
 */
export class Book {
    constructor(dir, logger, targetAddresses = []) {
        this.store = new DebouncedJsonStore(path.join(dir, "state.json"), 200);
        this.log = logger;
        this.legacyTarget = (targetAddresses[0] || "").toLowerCase();
        this.positions = {};
        this.targetShares = {};
        this.targetCopiedUsd = {};
        this.copiedShares = {};
        this._reserved = {}; // in-flight sell shares, not persisted
        this._reservedBuyUsd = {}; // in-flight buy USD, not persisted
        this.realizedPnl = 0;
        this._load();
    }

    _load() {
        const raw = this.store.load(null);
        if (!raw) return;
        try {
            this.positions = raw.positions || {};
            this.targetShares = this._migrateNested(raw.targetShares);
            this.targetCopiedUsd = this._migrateNested(raw.targetCopiedUsd);
            this.copiedShares = this._migrateNested(raw.copiedShares);
            this.realizedPnl = Number(raw.realizedPnl) || 0;
            const n = Object.keys(this.positions).length;
            if (n > 0) this.log.info(`Restored ${n} open position(s) from state.json`);
            if (this.realizedPnl !== 0) this.log.info(`Restored realized PnL ${fmt.pnl(this.realizedPnl)}`);
        } catch (e) {
            this.log.warn(`Could not read state.json (${e.message}), starting fresh`);
        }
    }

    _migrateNested(raw) {
        if (!raw || typeof raw !== "object") return {};
        if (isFlatShareMap(raw)) {
            return this.legacyTarget ? { [this.legacyTarget]: { ...raw } } : {};
        }
        return raw;
    }

    _save() {
        this.store.schedule({
            positions: this.positions,
            targetShares: this.targetShares,
            targetCopiedUsd: this.targetCopiedUsd,
            copiedShares: this.copiedShares,
            realizedPnl: this.realizedPnl,
        });
    }

    /** Shutdown save: blocking, so the last close is never lost. */
    flush() {
        this.store.flushSync();
    }

    _wallet(t) {
        return String(t.target || t.wallet || this.legacyTarget || "").toLowerCase();
    }

    _getNested(map, target, asset) {
        return (map[target] && map[target][asset]) || 0;
    }

    _setNested(map, target, asset, value) {
        if (!target) return;
        if (!map[target]) map[target] = {};
        if (!(value > EPS)) {
            delete map[target][asset];
            if (Object.keys(map[target]).length === 0) delete map[target];
        } else {
            map[target][asset] = value;
        }
    }

    _addNested(map, target, asset, delta) {
        this._setNested(map, target, asset, this._getNested(map, target, asset) + delta);
    }

    _clearAsset(map, asset) {
        for (const target of Object.keys(map)) {
            if (map[target]?.[asset] == null) continue;
            delete map[target][asset];
            if (Object.keys(map[target]).length === 0) delete map[target];
        }
    }

    _sumAsset(map, asset) {
        let n = 0;
        for (const target of Object.keys(map)) n += map[target]?.[asset] || 0;
        return n;
    }

    onTargetTrade(t) {
        const target = this._wallet(t);
        const cur = this._getNested(this.targetShares, target, t.asset);
        const next = t.side === "BUY" ? cur + t.size : Math.max(0, cur - t.size);
        this._setNested(this.targetShares, target, t.asset, next);
        this._save();
    }

    /**
     * Fraction of this target's position this sell is.
     * `targetShares` is still the pre-sell holding (onTargetTrade runs after).
     * Target sells 50% of 1000 → 0.5, so we sell 50% of shares we hold
     * for that target — not 500/(1000+500).
     */
    targetSellFraction(t) {
        const target = this._wallet(t);
        const held = this._getNested(this.targetShares, target, t.asset);
        const sold = Number(t.size) || 0;
        const before = held > EPS ? held : sold;
        if (before <= EPS) return 1;
        return Math.min(1, sold / before);
    }

    noteCopiedTargetBuy(target, asset, targetUsd) {
        this._addNested(this.targetCopiedUsd, String(target || "").toLowerCase(), asset, targetUsd);
        this._save();
    }

    noteCopiedShares(target, asset, shares) {
        this._addNested(this.copiedShares, String(target || "").toLowerCase(), asset, shares);
        this._save();
    }

    fixedSellFraction(t) {
        const target = this._wallet(t);
        const basis = this._getNested(this.targetCopiedUsd, target, t.asset);
        if (basis <= EPS) return 1;
        return Math.min(1, t.usdSize / basis);
    }

    /**
     * Shares of OUR position to sell for this target's exit.
     * Only shares we booked from that target's buys. Another wallet in the
     * same token is left untouched.
     */
    sharesToSell(target, asset, fraction) {
        const wallet = String(target || "").toLowerCase();
        const attributed = this._getNested(this.copiedShares, wallet, asset);
        if (!(attributed > EPS) || !(fraction > 0)) return 0;
        return attributed * Math.min(1, fraction);
    }

    /**
     * Atomically reserve shares for an in-flight sell so two targets can
     * post at once without overselling the combined position.
     */
    takeSellShares(target, asset, fraction) {
        let shares = this.sharesToSell(target, asset, fraction);
        const pos = this.positions[asset];
        const available = Math.max(0, (pos?.shares || 0) - (this._reserved[asset] || 0));
        if (shares > available) shares = available;
        if (!(shares > EPS)) return 0;
        this._reserved[asset] = (this._reserved[asset] || 0) + shares;
        return shares;
    }

    releaseReserved(asset, shares) {
        if (!(shares > 0)) return;
        const next = (this._reserved[asset] || 0) - shares;
        if (next <= EPS) delete this._reserved[asset];
        else this._reserved[asset] = next;
    }

    /** USD already in this token + USD reserved by in-flight copies. */
    committedUsd(asset) {
        const held = this.positions[asset]?.costUsd || 0;
        return held + (this._reservedBuyUsd[asset] || 0);
    }

    /**
     * Reserve USD for a copy buy so parallel targets cannot stack past maxUsd
     * on the same token. Returns the amount to send (0 = skip).
     */
    takeBuyUsd(asset, wantUsd, maxUsd, minUsd) {
        const room = maxUsd - this.committedUsd(asset);
        if (room < minUsd - EPS) return 0;
        let take = Math.min(wantUsd, room);
        if (take < minUsd - EPS) return 0;
        this._reservedBuyUsd[asset] = (this._reservedBuyUsd[asset] || 0) + take;
        return take;
    }

    releaseBuyUsd(asset, usd) {
        if (!(usd > 0)) return;
        const next = (this._reservedBuyUsd[asset] || 0) - usd;
        if (next <= EPS) delete this._reservedBuyUsd[asset];
        else this._reservedBuyUsd[asset] = next;
    }

    copiedTargetUsd(target, asset) {
        return this._getNested(this.targetCopiedUsd, String(target || "").toLowerCase(), asset);
    }

    applyCopiedTargetSell(target, asset, sellUsd) {
        const wallet = String(target || "").toLowerCase();
        const cur = this._getNested(this.targetCopiedUsd, wallet, asset);
        if (cur <= EPS) return;
        this._setNested(this.targetCopiedUsd, wallet, asset, cur - sellUsd);
        this._save();
    }

    position(tokenId) {
        return this.positions[tokenId] || null;
    }

    recordBuy(t, shares, usd, priceAvg) {
        const p = this.positions[t.asset] || { slug: t.slug, outcome: t.outcome, title: t.title, shares: 0, costUsd: 0 };
        p.shares += shares;
        p.costUsd += usd;
        p.slug = t.slug || p.slug;
        p.outcome = t.outcome || p.outcome;
        p.conditionId = t.conditionId || p.conditionId;
        p.eventSlug = t.eventSlug || p.eventSlug;
        this.positions[t.asset] = p;
        const wallet = this._wallet(t);
        if (wallet) this._addNested(this.copiedShares, wallet, t.asset, shares);
        this._save();

        this.log.trade(`${p.slug} : ${p.outcome} : ${this._vs(t, priceAvg, usd)} : BUY`);
        return {
            shares,
            usd,
            priceAvg,
            pos: { slug: p.slug, outcome: p.outcome, title: p.title, eventSlug: p.eventSlug, shares: p.shares, costUsd: p.costUsd },
        };
    }

    /**
     * Replace a preliminary buy with the confirmed fill. No-op if the
     * position was already sold or the shares are gone.
     */
    adjustBuy(asset, wallet, prevShares, prevUsd, nextShares, nextUsd) {
        const p = this.positions[asset];
        if (!p || p.shares <= EPS) return null;
        const ns = Math.max(0, Number(nextShares) || 0);
        const nu = Math.max(0, Number(nextUsd) || 0);
        p.shares = Math.max(0, p.shares - prevShares + ns);
        p.costUsd = Math.max(0, p.costUsd - prevUsd + nu);
        const w = String(wallet || "").toLowerCase();
        if (w) this._addNested(this.copiedShares, w, asset, ns - prevShares);
        if (p.shares <= EPS) {
            delete this.positions[asset];
            this._clearAsset(this.targetCopiedUsd, asset);
            this._clearAsset(this.copiedShares, asset);
            this._save();
            return { slug: p.slug, outcome: p.outcome, title: p.title, eventSlug: p.eventSlug, shares: 0, costUsd: 0 };
        }
        this._save();
        return { slug: p.slug, outcome: p.outcome, title: p.title, eventSlug: p.eventSlug, shares: p.shares, costUsd: p.costUsd };
    }

    recordSell(tokenId, sharesSold, proceedsUsd, priceAvg, t) {
        const p = this.positions[tokenId];
        if (!p || p.shares <= EPS) return null;

        // Never book more than we hold. Scale the proceeds by the same factor,
        // or the PnL would credit us for shares we never owned.
        if (sharesSold > p.shares) {
            proceedsUsd *= p.shares / sharesSold;
            sharesSold = p.shares;
        }
        const openAvg = p.costUsd / p.shares;
        const basisUsd = openAvg * sharesSold;
        const pnl = proceedsUsd - basisUsd;

        p.shares -= sharesSold;
        p.costUsd -= basisUsd;
        this.releaseReserved(tokenId, sharesSold);
        const trade = t && typeof t === "object" ? t : { target: t };
        const wallet = String(trade.target || "").toLowerCase();
        if (wallet) this._addNested(this.copiedShares, wallet, tokenId, -sharesSold);
        // Only forget the position once the shares are actually gone; a cheap
        // position still holds real shares that still resolve.
        if (p.shares <= EPS) {
            delete this.positions[tokenId];
            this._clearAsset(this.targetCopiedUsd, tokenId);
            this._clearAsset(this.copiedShares, tokenId);
        } else if (p.costUsd < 0) {
            p.costUsd = 0;
        }

        this.realizedPnl += pnl;
        this._save();

        const vs = trade.price != null
            ? this._vs(trade, priceAvg, proceedsUsd)
            : `RESOLVE ${fmt.cents(openAvg)}c $${fmt.usd(basisUsd)} VS ${fmt.clock(Date.now())} ${fmt.cents(priceAvg)}c $${fmt.usd(proceedsUsd)}`;
        const tradeLine = `${p.slug} : ${p.outcome} : ${vs} : SELL : PnL : ${fmt.pnl(pnl)}`;
        this.log.trade(tradeLine);
        this.log.result(`${tradeLine} | Total : ${fmt.pnl(this.realizedPnl)}`);

        const remaining = this.positions[tokenId]
            ? { shares: this.positions[tokenId].shares, costUsd: this.positions[tokenId].costUsd }
            : { shares: 0, costUsd: 0 };

        return {
            pnl,
            basisUsd,
            proceedsUsd,
            remaining,
            pos: { slug: p.slug, outcome: p.outcome, title: p.title, eventSlug: p.eventSlug },
        };
    }

    /** ` [Target 005] 11:16:17.000 99c $555.00 VS 11:16:17.324 99c $5.55` */
    _vs(t, botPrice, botUsd) {
        const n = fmt.targetTag(t);
        const tTime = t?.timestamp != null ? fmt.clock(t.timestamp) : "--:--:--.---";
        const tPrice = t?.price != null ? `${fmt.cents(t.price)}c` : "?c";
        const tUsd = t?.usdSize != null ? `$${fmt.usd(t.usdSize)}` : "$?";
        return `${n} ${tTime} ${tPrice} ${tUsd} VS ${fmt.clock(Date.now())} ${fmt.cents(botPrice)}c $${fmt.usd(botUsd)}`;
    }

    openPositions() {
        return Object.entries(this.positions).map(([tokenId, p]) => ({ tokenId, ...p }));
    }

    /**
     * Mark-to-market of open positions. Mid if both sides exist, else bid/ask,
     * else cost basis.
     */
    markValue(priceFeed) {
        let v = 0;
        for (const [tokenId, p] of Object.entries(this.positions)) {
            if (!(p.shares > EPS)) continue;
            const b = priceFeed?.get?.(tokenId);
            const bid = Number(b?.bestBid);
            const ask = Number(b?.bestAsk);
            let px = null;
            if (Number.isFinite(bid) && Number.isFinite(ask)) px = (bid + ask) / 2;
            else if (Number.isFinite(bid)) px = bid;
            else if (Number.isFinite(ask)) px = ask;
            v += px != null ? p.shares * px : (Number(p.costUsd) || 0);
        }
        return v;
    }
}
