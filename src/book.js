import path from "node:path";
import { randomUUID } from "node:crypto";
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
        // `lot` identifies this position's lifetime; `keep` is the fraction of
        // every share bought so far that sells have not taken (average cost
        // sells the same fraction of each buy). adjustBuy uses both to split a
        // late fill correction between what is still held and what was sold.
        if (!p.lot) p.lot = randomUUID().slice(0, 8);
        if (!(p.keep > 0)) p.keep = 1;
        const lot = p.lot;
        const keepAtBuy = p.keep;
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
            lot,
            keepAtBuy,
            pos: {
                slug: p.slug, outcome: p.outcome, title: p.title, eventSlug: p.eventSlug,
                conditionId: p.conditionId, shares: p.shares, costUsd: p.costUsd,
            },
        };
    }

    _posView(asset, meta) {
        const p = this.positions[asset];
        return {
            slug: meta.slug, outcome: meta.outcome, title: meta.title, eventSlug: meta.eventSlug,
            shares: p?.shares || 0,
            costUsd: p?.costUsd || 0,
        };
    }

    _forget(asset) {
        delete this.positions[asset];
        this._clearAsset(this.targetCopiedUsd, asset);
        this._clearAsset(this.copiedShares, asset);
    }

    /** Re-open (or top up) a position for shares we really hold but the book had already closed out. */
    _restoreShares(asset, meta, shares, costUsd, wallet) {
        const p = this.positions[asset] || {
            slug: meta.slug, outcome: meta.outcome, title: meta.title, eventSlug: meta.eventSlug,
            conditionId: meta.conditionId, shares: 0, costUsd: 0, lot: randomUUID().slice(0, 8), keep: 1,
        };
        p.shares += shares;
        p.costUsd += costUsd;
        this.positions[asset] = p;
        if (wallet) this._addNested(this.copiedShares, wallet, asset, shares);
    }

    /** Remove shares (and their basis at the open average) that we never really held. */
    _dropShares(asset, shares, wallet) {
        const p = this.positions[asset];
        if (!p || !(p.shares > EPS)) return;
        const take = Math.min(shares, p.shares);
        p.costUsd = Math.max(0, p.costUsd - (p.costUsd / p.shares) * take);
        p.shares -= take;
        if (wallet) this._addNested(this.copiedShares, wallet, asset, -take);
        if (p.shares <= EPS) this._forget(asset);
    }

    _correction(meta, delta, why) {
        if (Math.abs(delta) < 0.005) return;
        const line = `${meta.slug} : ${meta.outcome} : PnL correction ${fmt.pnl(delta)} (${why})`;
        this.log.trade(line);
        this.log.result(`${line} | Total : ${fmt.pnl(this.realizedPnl)}`);
    }

    /**
     * Replace a preliminary buy with the exchange-confirmed fill.
     *
     * Sells may already have taken part of this buy at the preliminary cost.
     * Under average cost they took the fraction 1 - keepNow/keepAtBuy of it,
     * so that part of the cost difference belongs in realized PnL and only the
     * rest moves the open position's basis. The share difference is shares we
     * really hold (or do not), so it always lands on the position.
     *
     * Returns the updated position view, or null when nothing changed.
     */
    adjustBuy(asset, wallet, rec, nextShares, nextUsd) {
        const ns = Math.max(0, Number(nextShares) || 0);
        const nu = Math.max(0, Number(nextUsd) || 0);
        const dShares = ns - rec.shares;
        const dUsd = nu - rec.usd;
        if (Math.abs(dShares) <= EPS && Math.abs(dUsd) <= EPS) return null;
        const w = String(wallet || "").toLowerCase();
        const p = this.positions[asset];
        const sameLot = !!p && p.lot === rec.lot;
        const held = sameLot ? Math.min(1, Math.max(0, p.keep / rec.keepAtBuy)) : 0;

        if (sameLot) p.costUsd = Math.max(0, p.costUsd + dUsd * held);
        const soldPart = dUsd * (1 - held);
        this.realizedPnl -= soldPart;

        if (dShares > EPS) {
            if (sameLot) {
                p.shares += dShares;
                if (w) this._addNested(this.copiedShares, w, asset, dShares);
            } else {
                // Already closed out in the book, but these shares are real.
                this._restoreShares(asset, rec.pos, dShares, 0, w);
            }
        } else if (dShares < -EPS && sameLot) {
            p.shares = Math.max(0, p.shares + dShares);
            if (w) this._addNested(this.copiedShares, w, asset, dShares);
            if (p.shares <= EPS) this._forget(asset);
        }
        this._save();
        this._correction(rec.pos, -soldPart, "confirmed buy cost on shares already sold");
        return this._posView(asset, rec.pos);
    }

    /**
     * Replace a preliminary sell with the exchange-confirmed fill. The
     * proceeds difference is realized PnL. A share difference means we really
     * sold fewer (or more) shares than booked, so their basis moves back onto
     * (or off) the position at the average cost the sell used.
     *
     * Returns the realized PnL change.
     */
    adjustSell(asset, wallet, rec, prevShares, prevUsd, nextShares, nextUsd) {
        const ns = Math.max(0, Number(nextShares) || 0);
        const nu = Math.max(0, Number(nextUsd) || 0);
        const notSold = prevShares - ns; // > 0: we still hold these
        const dUsd = nu - prevUsd;
        if (Math.abs(notSold) <= EPS && Math.abs(dUsd) <= EPS) return 0;
        const unitBasis = prevShares > EPS ? rec.basisUsd / prevShares : 0;
        const w = String(wallet || "").toLowerCase();
        const delta = dUsd + unitBasis * notSold;
        this.realizedPnl += delta;
        if (notSold > EPS) this._restoreShares(asset, rec.pos, notSold, unitBasis * notSold, w);
        else if (notSold < -EPS) this._dropShares(asset, -notSold, w);
        this._save();
        this._correction(rec.pos, delta, "confirmed sell fill");
        return delta;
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

        p.keep = (p.keep > 0 ? p.keep : 1) * (1 - sharesSold / p.shares);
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
            shares: sharesSold,
            basisUsd,
            proceedsUsd,
            remaining,
            pos: { slug: p.slug, outcome: p.outcome, title: p.title, eventSlug: p.eventSlug, conditionId: p.conditionId },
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
     * Mark-to-market of open positions at the best bid: what selling now would
     * actually fetch. The mid overstated thin books (30c/70c marked at 50c).
     * No bid seen yet falls back to cost basis.
     */
    markValue(priceFeed) {
        let v = 0;
        for (const [tokenId, p] of Object.entries(this.positions)) {
            if (!(p.shares > EPS)) continue;
            const b = priceFeed?.get?.(tokenId);
            const bid = b?.bestBid != null ? Number(b.bestBid) : NaN;
            v += Number.isFinite(bid) ? p.shares * bid : (Number(p.costUsd) || 0);
        }
        return v;
    }
}
