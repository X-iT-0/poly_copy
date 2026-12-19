import { loadConfig } from "./config.js";
import { Logger, fmt } from "./logger.js";
import { Book } from "./book.js";
import { Executor } from "./executor.js";
import { TargetWatcher } from "./watcher.js";
import { PriceFeed } from "./prices.js";
import { UserFeed } from "./userfeed.js";
import { SeenSet } from "./seen.js";
import { Telegram } from "./telegram.js";
import { SimEngine } from "./sim.js";
import { UiServer } from "./server.js";
import { BookTap } from "./orderbook.js";
import { ExecLog } from "./execlog.js";
import { FeeSchedules } from "./fees.js";
import { fetchPositions } from "./dataapi.js";
import { PolyEdgeFeed } from "./polyedge.js";
import { FeedRace } from "./feedrace.js";

const cfg = loadConfig();
const log = new Logger("logs");
const book = new Book("logs", log, cfg.targetAddresses);
const fillSeen = new SeenSet("logs", log);
const executor = new Executor(cfg, log);
const telegram = new Telegram(cfg, log);
const sim = new SimEngine(cfg, log, "logs");
const bookTap = new BookTap(cfg.clobHost);
const execLog = new ExecLog("logs", log);
sim.setBookTap(bookTap);
const feeSchedules = new FeeSchedules(cfg.gammaHost, log);
sim.setFeeSchedules(feeSchedules);
sim.setNotifier((n) => telegram.simFill(n));
if (cfg.dryRun) executor.setFeeSchedules(feeSchedules);
let watcher = null;
let polyedge = null;
/**
 * Wallets for the PolyEdge stream, best first (the plan caps how many):
 * POLYEDGE_WALLETS when set, else live targets, then running dashboard
 * wallets, then paused ones.
 */
const polyedgeWallets = () => (cfg.polyedgeWallets.length
    ? cfg.polyedgeWallets
    : [...cfg.targetSet, ...sim.runningAddresses(), ...cfg.watchSet]);
let race = null;
let lastCoverage = "";

/** Say which watched wallets PolyEdge does not cover: those may be copied late or missed. */
function reportCoverage() {
    if (!polyedge) return;
    const covered = new Set(polyedge.addresses);
    const names = sim.namesByAddress();
    const label = (a) => `${(names.get(a) || [cfg.targetSet.has(a) ? "live target" : "watched"]).join(" / ")} (${a.slice(0, 6)}…${a.slice(-4)})`;
    const out = [...cfg.watchSet].filter((a) => !covered.has(a));
    const line = out.map(label).join(", ");
    if (line === lastCoverage) return;
    lastCoverage = line;
    if (out.length) {
        log.warn(
            `PolyEdge covers ${covered.size} of ${cfg.watchSet.size} wallet(s) (plan limit ${cfg.polyedgeMaxAddresses}). ` +
            `RTDS only, trades may be missed: ${line}`
        );
    } else {
        log.info(`PolyEdge covers all ${covered.size} watched wallet(s)`);
    }
}

/** Feeds listen to the live targets plus every dashboard copy wallet's target. */
function syncWatchSet() {
    // POLYEDGE_WALLETS are watched too, so both feeds race on the same wallets.
    const next = new Set([...cfg.targetSet, ...sim.addresses(), ...cfg.polyedgeWallets]);
    const same = next.size === cfg.watchSet.size && [...next].every((a) => cfg.watchSet.has(a));
    if (!same) {
        cfg.watchSet.clear();
        for (const a of next) cfg.watchSet.add(a);
        log.info(`Watching ${cfg.watchSet.size} wallet(s) (${cfg.targetSet.size} live, rest simulated)`);
        watcher?.refreshWallets();
    }
    // Re-rank even when the set is unchanged: pausing a wallet frees its slot.
    polyedge?.setAddresses(polyedgeWallets()); // reportCoverage() runs once the stream is updated
}
telegram.setBalanceSource(async () => {
    const cash = await executor.cashUsd({ refresh: true });
    if (cash == null) return null;
    return { cash, equity: cash + book.markValue(executor.priceFeed) };
});

function shortAddr(addr) {
    const a = String(addr || "");
    return a.length > 12 ? `${a.slice(0, 6)}…${a.slice(-4)}` : a;
}

// One lane per (target, token). Targets never wait on each other.
// Same-target sells still wait for that target's in-flight copies on the token.
const laneQueues = new Map();
const lastBuyAt = new Map();
const settling = new Set(); // tokenIds currently being closed via resolution

function laneKey(target, asset) {
    return `${String(target || "").toLowerCase()}|${asset}`;
}

/**
 * Per-target, per-token ordering.
 *
 * Buys fire immediately and in parallel across every target and every fill.
 * Sells wait only on that same target's in-flight work on that token, so
 * target B never sits behind target A's round-trip.
 *
 * Settlements wait for every lane on the token, since they close the
 * combined position.
 */
function enqueueLane(target, asset, fn, parallel = false) {
    const key = laneKey(target, asset);
    const prev = laneQueues.get(key) || Promise.resolve();
    let started;
    if (parallel) {
        try { started = Promise.resolve(fn()); }
        catch (e) { started = Promise.reject(e); }
    } else {
        started = prev.then(fn);
    }
    const guarded = started.catch((e) => log.error(`[${asset.slice(0, 10)}..] ${e.stack || e.message}`));
    laneQueues.set(key, Promise.allSettled([prev, guarded]).then(() => {}));
}

function waitAssetLanes(asset) {
    const waits = [];
    const suffix = `|${asset}`;
    for (const [key, p] of laneQueues) {
        if (key.endsWith(suffix)) waits.push(p);
    }
    return waits.length ? Promise.allSettled(waits) : Promise.resolve();
}

function lagNote(t) {
    if (!t?.detectedAt) return "";
    return ` | ${Date.now() - t.detectedAt}ms`;
}

function targetLine(t) {
    return (
        `${fmt.targetTag(t)} ${shortAddr(t.target)} ${t.side} ${fmt.shares(t.size)} ` +
        `@ ${fmt.cents(t.price)}c ($${fmt.usd(t.usdSize)}) | ${t.slug} : ${t.outcome} [${t.source}]${lagNote(t)}`
    );
}

function skipCopy(t, reason) {
    const detail = t
        ? `${fmt.targetTag(t)} ${shortAddr(t.target)} ${t.side} ${fmt.shares(t.size)} @ ${fmt.cents(t.price)}c $${fmt.usd(t.usdSize)} | ${t.slug} : ${t.outcome}`
        : "";
    log.skip(reason, detail);
    if (t) execLog.skipped(t, reason);
}

function onTargetTrade(t) {
    const live = cfg.targetSet.has(t.target);
    // Paper wallets and the detection book snapshot run after the live order
    // is on its way, never before it.
    setImmediate(() => {
        // Not enumerable: the trade object is logged and persisted elsewhere.
        Object.defineProperty(t, "detectBook", { value: bookTap.get(t.asset), configurable: true });
        if (live) execLog.attachBook(t);
        try { sim.onTargetTrade(t); } catch (e) { log.error(`Sim ${e.stack || e.message}`); }
    });
    // Dashboard-only targets are watched for the simulator, never copied live.
    if (!live) return;
    execLog.start(t);

    const sizing = cfg.sizingFor(t.target);
    t.n = sizing?.index;
    if (cfg.fixed) {
        t.copyLabel = `$${fmt.usd(cfg.fixedAmount)}`;
    } else if (cfg.byShares && sizing) {
        t.copyLabel = `${sizing.sharePercent}% sh`;
    } else if (sizing) {
        const p = sizing.percentFor(t.usdSize);
        t.copyPct = sizing.finalPercent !== 100 ? p * (sizing.finalPercent / 100) : p;
    }

    executor.warm(t.asset, t.conditionId);

    const failed = (e) => {
        execLog.skipped(t, `error: ${e.message}`);
        throw e;
    };
    if (t.side === "BUY") {
        enqueueLane(t.target, t.asset, () => copyBuy(t).catch(failed), true);
        book.onTargetTrade(t);
    } else {
        const shareFraction = book.targetSellFraction(t);
        book.onTargetTrade(t);
        enqueueLane(t.target, t.asset, () => copySell(t, shareFraction).catch(failed));
    }
}

async function copyBuy(t) {
    const isSmall = t.usdSize < cfg.minTargetBuyUsd;
    if (isSmall && !cfg.copySmallBuys) {
        skipCopy(t, `target size $${fmt.usd(t.usdSize)} below $${cfg.minTargetBuyUsd} minimum`);
        return;
    }
    const sizing = cfg.sizingFor(t.target);
    const minSharePrice = sizing.minSharePrice ?? 0;
    const maxSharePrice = sizing.maxSharePrice ?? 1;
    if (t.price < minSharePrice || t.price > maxSharePrice) {
        skipCopy(t, `price ${fmt.cents(t.price)}c outside [${fmt.cents(minSharePrice)}c, ${fmt.cents(maxSharePrice)}c]`);
        return;
    }

    // if (!cfg.fixed) {
    //     const last = lastBuyAt.get(t.asset) || 0;
    //     if (Date.now() - last < cfg.buyCooldownMs) {
    //         log.info(`Skip buy: cooldown (another fill of the same target order)`);
    //         return;
    //     }
    // }

    lastBuyAt.set(t.asset, Date.now());

    if (cfg.byShares) return copyBuyShares(t, sizing, maxSharePrice, isSmall);

    let usd;
    if (cfg.fixed) {
        usd = cfg.fixedAmount;
    } else {
        const percent = sizing.percentFor(t.usdSize);
        usd = t.usdSize * (percent / 100) * (sizing.finalPercent / 100);
        if (usd > cfg.maxPositionUsd) usd = cfg.maxPositionUsd;
        if (usd < cfg.minPositionUsd || isSmall) usd = cfg.minPositionUsd;
    }

    const committed = book.committedUsd(t.asset);
    const taken = book.takeBuyUsd(t.asset, usd, cfg.maxPositionUsd, cfg.minPositionUsd);
    if (!(taken > 0)) {
        skipCopy(t, `position already $${fmt.usd(committed)} / max $${fmt.usd(cfg.maxPositionUsd)}`);
        return;
    }
    usd = taken;
    fillSeen.markCopied(t);
    const worstPrice = Math.min(0.999, maxSharePrice, t.price + cfg.maxSlippageCents / 100);
    let copyNote;
    if (cfg.fixed) {
        copyNote =
            `Copying fixed $${fmt.usd(usd)} from ${shortAddr(t.target)} ` +
            `(target was $${fmt.usd(t.usdSize)}) | FAK <= ${fmt.cents(worstPrice)}c`;
    } else {
        const percent = sizing.percentFor(t.usdSize);
        const finalNote = sizing.finalPercent !== 100 ? ` x final ${sizing.finalPercent}%` : "";
        const bumpNote = isSmall ? ` (bumped from $${fmt.usd(t.usdSize)} dust)` : "";
        const capNote = committed > 0 ? ` (room $${fmt.usd(cfg.maxPositionUsd - committed)})` : "";
        copyNote =
            `Copying ${shortAddr(t.target)} ${percent}%${finalNote} of $${fmt.usd(t.usdSize)} ` +
            `-> $${fmt.usd(usd)}${bumpNote}${capNote} | FAK <= ${fmt.cents(worstPrice)}c`;
    }
    let fill;
    try {
        t.orderAt = Date.now();
        execLog.order(t, { at: t.orderAt, limit: worstPrice, wantUsd: Math.floor(usd * 100) / 100 });
        fill = await executor.buy(t.asset, usd, worstPrice, t.price);
    } catch (e) {
        book.releaseBuyUsd(t.asset, usd);
        log.info(targetLine(t));
        log.info(`${copyNote}${lagNote(t)}`);
        throw e;
    }
    if (!fill) {
        book.releaseBuyUsd(t.asset, usd);
        setImmediate(() => {
            log.info(targetLine(t));
            log.info(`${copyNote}${lagNote(t)}`);
            skipCopy(t, executor.lastOrderNote || "buy did not fill");
        });
        return;
    }
    book.releaseBuyUsd(t.asset, usd);
    if (fill.tentative) {
        setImmediate(() => finalizeTentative("BUY", t, fill, copyNote));
        return;
    }
    t.filledAt = fill.repliedAt || Date.now();
    const rec = book.recordBuy(t, fill.shares, fill.usd, fill.priceAvg);
    if (cfg.fixed) book.noteCopiedTargetBuy(t.target, t.asset, t.usdSize);
    // Logs + Telegram + fill confirm never sit on the next FAK.
    setImmediate(() => reportCopy("BUY", t, fill, rec, copyNote));
}

/**
 * SIZE_MODE=shares: buy SHARE_PERCENT of the target's shares (at least
 * MIN_SHARES) with a FAK limit at target price + slippage. A thin book fills
 * what it has inside the limit; the rest is killed. MAX_POSITION_USD still
 * caps the spend, reserved at the limit price (the most it can cost).
 */
async function copyBuyShares(t, sizing, maxSharePrice, isSmall) {
    const worstPrice = Math.min(0.999, maxSharePrice, t.price + cfg.maxSlippageCents / 100);
    const ratioShares = (t.size || 0) * (sizing.sharePercent / 100);
    let shares = Math.max(cfg.minShares, ratioShares);
    const wantUsd = shares * worstPrice;

    const committed = book.committedUsd(t.asset);
    const taken = book.takeBuyUsd(t.asset, wantUsd, cfg.maxPositionUsd, 1); // CLOB minimum order is $1
    if (!(taken > 0)) {
        skipCopy(t, `position already $${fmt.usd(committed)} / max $${fmt.usd(cfg.maxPositionUsd)}`);
        return;
    }
    if (taken < wantUsd - 1e-9) shares = taken / worstPrice;
    shares = Math.floor(shares * 100) / 100;
    fillSeen.markCopied(t);

    const bumpNote = ratioShares < cfg.minShares ? ` (bumped to min ${fmt.shares(cfg.minShares)} sh)` : isSmall ? " (dust)" : "";
    const capNote = taken < wantUsd - 1e-9 ? ` (capped at $${fmt.usd(taken)} by MAX_POSITION_USD)` : "";
    const copyNote =
        `Copying ${shortAddr(t.target)} ${sizing.sharePercent}% of ${fmt.shares(t.size)} sh ` +
        `-> ${fmt.shares(shares)} sh${bumpNote}${capNote} | FAK <= ${fmt.cents(worstPrice)}c`;
    let fill;
    try {
        t.orderAt = Date.now();
        execLog.order(t, { at: t.orderAt, limit: worstPrice, wantShares: shares });
        fill = await executor.buyShares(t.asset, shares, worstPrice, t.price);
    } catch (e) {
        book.releaseBuyUsd(t.asset, taken);
        log.info(targetLine(t));
        log.info(`${copyNote}${lagNote(t)}`);
        throw e;
    }
    book.releaseBuyUsd(t.asset, taken);
    if (!fill) {
        setImmediate(() => {
            log.info(targetLine(t));
            log.info(`${copyNote}${lagNote(t)}`);
            skipCopy(t, executor.lastOrderNote || "buy did not fill");
        });
        return;
    }
    if (fill.tentative) {
        setImmediate(() => finalizeTentative("BUY", t, fill, copyNote));
        return;
    }
    t.filledAt = fill.repliedAt || Date.now();
    const rec = book.recordBuy(t, fill.shares, fill.usd, fill.priceAvg);
    setImmediate(() => reportCopy("BUY", t, fill, rec, copyNote));
}

async function copySell(t, shareFraction) {
    const pos = book.position(t.asset);
    if (!pos || pos.shares <= 0) {
        skipCopy(t, "no open position to sell");
        return;
    }

    let fraction;
    if (cfg.fixed) {
        fraction = book.fixedSellFraction(t);
    } else if (cfg.sellMode === "full") {
        fraction = 1;
    } else {
        fraction = shareFraction;
    }

    const shares = book.takeSellShares(t.target, t.asset, fraction);
    if (shares <= 0) {
        skipCopy(t, book.sharesToSell(t.target, t.asset, 1) <= 0
            ? "no copied shares from this target"
            : "sell sized to 0 shares");
        return;
    }
    const mirrored = cfg.fixed ? book.copiedTargetUsd(t.target, t.asset) : 0;
    const worstPrice = Math.max(0.001, t.price - cfg.maxSlippageCents / 100);
    let fill;
    try {
        t.orderAt = Date.now();
        execLog.order(t, { at: t.orderAt, limit: worstPrice, wantShares: Math.floor(shares * 100) / 100 });
        fill = await executor.sell(t.asset, shares, worstPrice, t.price);
    } catch (e) {
        book.releaseReserved(t.asset, shares);
        log.info(targetLine(t));
        throw e;
    }
    if (!fill) {
        book.releaseReserved(t.asset, shares);
        setImmediate(() => {
            log.info(targetLine(t));
            skipCopy(t, executor.lastOrderNote || "sell did not fill");
        });
        return;
    }
    if (fill.tentative) {
        // Keep the reservation until the confirmed size is known;
        // finalizeTentative releases it either way.
        setImmediate(() => finalizeTentative("SELL", t, fill, null, shares));
        return;
    }
    if (fill.shares < shares) book.releaseReserved(t.asset, shares - fill.shares);
    t.filledAt = fill.repliedAt || Date.now();
    const rec = book.recordSell(t.asset, fill.shares, fill.usd, fill.priceAvg, t);
    if (!rec) book.releaseReserved(t.asset, fill.shares);
    if (cfg.fixed) book.applyCopiedTargetSell(t.target, t.asset, t.usdSize);
    const sellNote =
        `Selling ${fmt.shares(shares)} / ${fmt.shares(pos.shares)} shares ` +
        `from ${shortAddr(t.target)} ` +
        `(${(fraction * 100).toFixed(1)}%` +
        (cfg.fixed ? ` of pos; target sold $${fmt.usd(t.usdSize)} / mirrored $${fmt.usd(mirrored)}` : "") +
        `) | ${t.slug} : ${t.outcome}`;
    setImmediate(() => reportCopy("SELL", t, fill, rec, sellNote));
}

function reportCopy(side, t, fill, rec, copyNote) {
    log.info(targetLine(t));
    if (copyNote) log.info(`${copyNote}${lagNote(t)}`);
    if (t.rxAt) {
        const done = t.filledAt || Date.now();
        log.info(
            `timing parse=${t.detectedAt - t.rxAt}ms ` +
            `detect→order=${(t.orderAt || done) - t.rxAt}ms ` +
            `sign=${fill?.signMs ?? "?"}ms ` +
            `post=${fill?.postMs ?? "?"}ms ` +
            `roundtrip=${done - (t.orderAt || done)}ms ` +
            `total=${done - t.rxAt}ms | ${t.slug} : ${t.outcome}`
        );
    }
    if (fill) {
        log.info(`Fill ${side} order ${fill.orderID || ""}: ${fmt.shares(fill.shares)} shares / $${fmt.usd(fill.usd)} (status ${fill.status || "matched"})`);
        // Dry run walked a real book; a live order gets the snapshot taken as
        // it was sent (shared with the detection fetch, so no extra request).
        execLog.filled(t, fill, fill.book || bookTap.get(t.asset, t.orderAt || Date.now()));
    }
    if (side === "BUY") {
        // Confirm always, not only when Telegram asks, so the book's numbers
        // never depend on whether alerts are configured.
        const confirmed = confirmAndAdjust("BUY", t, fill, rec);
        telegram.filled({
            t,
            fill,
            pos: rec.pos,
            prepare: () => confirmed,
        });
        executor.priceFeed?.watch(t.asset);
    } else if (rec) {
        const confirmed = confirmAndAdjust("SELL", t, fill, rec);
        telegram.closed({
            t,
            fill,
            pos: rec.pos,
            pnl: rec.pnl,
            totalPnl: book.realizedPnl,
            remaining: rec.remaining,
            basisUsd: rec.basisUsd,
            prepare: () => confirmed,
        });
    }
}

async function finalizeTentative(side, t, fill, copyNote, reservedShares = 0) {
    let confirmed = null;
    try {
        confirmed = await executor.confirmFill(fill, side);
    } catch (e) {
        log.warn(`Confirm ${side} ${fill.orderID || ""}: ${e.message}`);
    }
    if (!confirmed?.confirmed || !(confirmed.shares > 0)) {
        book.releaseReserved(t.asset, reservedShares);
        log.info(targetLine(t));
        if (copyNote) log.info(`${copyNote}${lagNote(t)}`);
        skipCopy(t, `delayed FAK never matched (${fill.orderID || "no id"})`);
        return { skipAlert: true };
    }
    const done = { ...confirmed, status: "matched", confirmed: true, tentative: false };
    t.filledAt = (done.repliedAt && done.repliedAt >= (t.orderAt || 0))
        ? done.repliedAt
        : (done.filledAt && done.filledAt >= (t.orderAt || 0) ? done.filledAt : Date.now());
    if (side === "BUY") {
        const rec = book.recordBuy(t, done.shares, done.usd, done.priceAvg);
        if (cfg.fixed) book.noteCopiedTargetBuy(t.target, t.asset, t.usdSize);
        reportCopy("BUY", t, done, rec, copyNote);
        return;
    }
    const rec = book.recordSell(t.asset, done.shares, done.usd, done.priceAvg, t);
    // recordSell released what it booked; free whatever else was reserved.
    book.releaseReserved(t.asset, reservedShares - (rec?.shares || 0));
    if (cfg.fixed) book.applyCopiedTargetSell(t.target, t.asset, t.usdSize);
    reportCopy("SELL", t, done, rec, copyNote);
}

/**
 * Swap the preliminary fill for the exchange-confirmed one and book any
 * difference into the position and realized PnL. Dry run confirms at once.
 * Never rejects: the result also feeds the Telegram alert.
 */
async function confirmAndAdjust(side, t, fill, rec) {
    let confirmed = null;
    try {
        confirmed = await executor.confirmFill(fill, side);
    } catch (e) {
        log.warn(`Confirm ${side} ${fill.orderID || ""}: ${e.message}`);
    }
    if (confirmed?.confirmed && !confirmed.dryRun) execLog.confirmed(t, confirmed);
    let pos = rec.pos;
    let pnl = rec.pnl;
    // What the book recorded (a sell may have been clamped to our holding).
    const bookedShares = side === "BUY" ? rec.shares : rec.shares ?? fill.shares;
    const bookedUsd = side === "BUY" ? rec.usd : rec.proceedsUsd ?? fill.usd;
    if (
        confirmed?.confirmed &&
        confirmed.shares > 0 &&
        (Math.abs(confirmed.shares - bookedShares) > 1e-6 || Math.abs(confirmed.usd - bookedUsd) > 1e-6)
    ) {
        if (side === "BUY") {
            const adjusted = book.adjustBuy(t.asset, t.target, rec, confirmed.shares, confirmed.usd);
            if (adjusted) pos = adjusted;
        } else {
            pnl += book.adjustSell(t.asset, t.target, rec, bookedShares, bookedUsd, confirmed.shares, confirmed.usd);
        }
        log.info(
            `Confirmed ${side} ${fill.orderID || ""}: ${fmt.shares(confirmed.shares)} shares / $${fmt.usd(confirmed.usd)} ` +
            `@ ${fmt.cents(confirmed.priceAvg)}c (booked ${fmt.shares(bookedShares)} / $${fmt.usd(bookedUsd)})`
        );
    }
    const now = book.position(t.asset);
    return {
        t,
        fill: confirmed || fill,
        pos,
        pnl,
        totalPnl: book.realizedPnl,
        remaining: side === "SELL" ? { shares: now?.shares || 0, costUsd: now?.costUsd || 0 } : rec.remaining,
        basisUsd: rec.basisUsd,
    };
}

/** Instant settle from market WS `market_resolved` events. */
function onMarketResolved(tokenId, price) {
    sim.onResolved(tokenId, price);
    if (settling.has(tokenId)) return;
    const pos = book.position(tokenId);
    if (!pos || pos.shares <= 0) return;
    settling.add(tokenId);
    waitAssetLanes(tokenId)
        .then(() => enqueueLane("", tokenId, async () => {
            try {
                const p = book.position(tokenId);
                if (!p || p.shares <= 0) return;
                const shares = p.shares;
                log.info(`Market resolved → close ${p.slug} : ${p.outcome} @ ${fmt.cents(price)}c`);
                const rec = book.recordSell(tokenId, shares, shares * price, price);
                if (rec) {
                    telegram.redeemed({
                        t: { slug: p.slug, eventSlug: p.eventSlug, outcome: p.outcome, title: p.title },
                        fill: { shares, usd: shares * price, priceAvg: price },
                        pos: rec.pos,
                        pnl: rec.pnl,
                        totalPnl: book.realizedPnl,
                        remaining: rec.remaining,
                        basisUsd: rec.basisUsd,
                    });
                }
            } finally {
                settling.delete(tokenId);
            }
        }))
        .catch((e) => {
            settling.delete(tokenId);
            log.error(`Settle ${tokenId.slice(0, 10)}.. ${e.stack || e.message}`);
        });
}

// REST fallback for resolutions the WS misses.
async function checkResolutions() {
    for (const pos of book.openPositions()) {
        if (!pos.conditionId || settling.has(pos.tokenId)) continue;
        try {
            const m = await executor.client.getMarket(pos.conditionId);
            if (!m?.closed || !Array.isArray(m.tokens)) continue;
            if (!m.tokens.some((tk) => tk.winner)) continue;
            const mine = m.tokens.find((tk) => tk.token_id === pos.tokenId);
            if (!mine) continue;
            onMarketResolved(pos.tokenId, mine.winner ? 1 : 0);
        } catch { /* retry next cycle */ }
    }
}

async function seedOneTarget(addr) {
    const rows = await fetchPositions(cfg.dataApiHost, addr);
    let n = 0;
    for (const r of rows) {
        if (r.asset && Number(r.size) > 0) {
            book._setNested(book.targetShares, addr, r.asset, Number(r.size));
            // Prime metadata + book stream now, so a copy of this market
            // later is sign+POST with no REST round-trip in the way.
            executor.warm(r.asset, r.conditionId);
            n++;
        }
    }
    return n;
}

async function seedTargetPositions() {
    const counts = await Promise.all(cfg.targetAddresses.map(async (addr) => {
        try {
            const n = await seedOneTarget(addr);
            log.info(`Seeded ${n} position(s) from ${shortAddr(addr)} for proportional sell tracking`);
            return n;
        } catch (e) {
            log.warn(`Could not seed ${shortAddr(addr)} (${e.message}); proportional sells fall back to full close`);
            return 0;
        }
    }));
    if (counts.some((n) => n > 0)) book._save();
}

const startedAt = Date.now();

async function main() {
    log.info("======================================================");
    log.info(`Polymarket copy bot starting | ${cfg.targets.length} live target(s) | ${sim.wallets.size} simulated copy wallet(s)`);
    for (const t of cfg.targets) {
        const sizing = cfg.fixed
            ? `fixed $${cfg.fixedAmount} per buy`
            : cfg.byShares
                ? `${t.describe()} | min ${cfg.minShares} sh | position max $${cfg.maxPositionUsd}`
                : `${t.describe()} | position $${cfg.minPositionUsd}-$${cfg.maxPositionUsd}`;
        log.info(`  target ${t.index} ${t.address} | ${sizing} | price ${fmt.cents(t.minSharePrice)}c-${fmt.cents(t.maxSharePrice)}c`);
    }
    let sellMode = cfg.sellMode;
    if (cfg.fixed) sellMode = "proportional to mirrored target buy USD";
    log.info(`slippage ${cfg.maxSlippageCents}c | sell mode ${sellMode}`);
    log.info(
        cfg.passiveMode
            ? `execution PATIENT | never worse than the target's fill price | work resting order ${cfg.passiveWaitMs}ms | fallback ${cfg.passiveFallback}`
            : `execution FAST | FAK on the Polymarket activity feed | limit = target price + ${cfg.maxSlippageCents}c`
    );
    if (cfg.maxSlippageCents >= 25) {
        log.warn(
            `MAX_SLIPPAGE_CENTS=${cfg.maxSlippageCents} means the aggressive path has effectively NO price ` +
            `protection (buy up to 99.9c, sell down to 0.1c). Passive mode ignores it, but it still bounds ` +
            `the PASSIVE_FALLBACK=${cfg.passiveFallback} path.`
        );
    }
    if (cfg.dryRun) log.warn("DRY_RUN is ON - no real orders will be placed. Set DRY_RUN=false in .env to go live.");
    if (telegram.enabled) {
        log.info(`Telegram alerts on | ${cfg.telegramChatIds.length} chat(s)`);
    } else {
        log.warn("Telegram alerts off — set TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID to enable");
    }

    await executor.init();

    // Our own order/trade events, for instant passive-fill detection.
    const users = new UserFeed(log, executor.creds);
    executor.setUserFeed(users);
    if (!cfg.dryRun) users.start();

    const prices = new PriceFeed(log, onMarketResolved);
    executor.setPriceFeed(prices);
    sim.setPriceFeed(prices);
    prices.start();

    // Re-watch any restored open positions so we get live BBO + resolution.
    for (const pos of book.openPositions()) {
        prices.watch(pos.tokenId);
        executor.warm(pos.tokenId, pos.conditionId);
    }

    await seedTargetPositions();
    await sim.seedAll();
    sim.bootstrap(cfg.targets.map((t) => t.address));
    syncWatchSet();
    sim.onAddressesChanged(syncWatchSet);

    watcher = new TargetWatcher(cfg, log, onTargetTrade, fillSeen);
    if (cfg.polyedgeKey) {
        race = new FeedRace("logs", log, ["ws", "polyedge"]);
        watcher.setRace(race);
        polyedge = new PolyEdgeFeed(cfg, log, (p, source) => watcher.ingest(p, source));
        polyedge.onSynced = reportCoverage;
        polyedge.setAddresses(polyedgeWallets());
        polyedge.start();
        setInterval(() => {
            const s = race.summary();
            if (s.fills) {
                log.info(
                    `Feed race so far: ${s.both} fill(s) seen by both, PolyEdge first on ${s.polyedgeFirst}, ` +
                    `median lead ${s.medianLeadMs}ms (p10 ${s.p10LeadMs} / p90 ${s.p90LeadMs}) | ` +
                    `only RTDS ${s.only.ws}, only PolyEdge ${s.only.polyedge}`
                );
            }
        }, 15 * 60_000).unref();
    }
    watcher.start();
    if (!polyedge) {
        log.warn(
            "Target feed: Polymarket RTDS only. RTDS carries only part of Polymarket's trades, so many " +
            "wallets' trades never arrive. Set POLYEDGE_KEY in .env."
        );
    } else if (cfg.polyedgeTrade) {
        log.info("Target feed: PolyEdge mempool stream (copies trigger on pending trades) + Polymarket RTDS, first feed wins");
    } else {
        log.warn("Target feed: Polymarket RTDS triggers copies; PolyEdge is timed only (POLYEDGE_TRADE=false)");
    }
    setInterval(() => {
        checkResolutions().catch(() => {});
        sim.checkResolutions().catch(() => {});
    }, 60_000);

    let ui = null;
    if (cfg.uiPort > 0) {
        ui = new UiServer(cfg, log, sim, execLog, () => ({
            dryRun: cfg.dryRun,
            liveTargets: cfg.targetAddresses,
            watching: cfg.watchSet.size,
            feed: {
                name: !polyedge ? "Polymarket RTDS only"
                    : cfg.polyedgeTrade ? `PolyEdge ${polyedge.wanted.length}/${cfg.watchSet.size} + RTDS`
                        : "RTDS (PolyEdge compare)",
                // PolyEdge is the feed copies depend on, when it trades.
                healthy: polyedge && cfg.polyedgeTrade ? polyedge.healthy : !!watcher?.wsHealthy,
                // Covered = what the stream really filters, once it has connected.
                polyedge: polyedge ? { healthy: polyedge.healthy, covered: polyedge.stats.connects ? polyedge.addresses : [], race: race?.summary() } : null,
            },
            startedAt,
        }));
        ui.start();
    }
    log.info(`Watching ${cfg.watchSet.size} wallet(s)... (Ctrl+C to stop)`);

    const shutdown = () => {
        log.info("Shutting down");
        ui?.stop();
        watcher?.stop();
        polyedge?.stop();
        race?.stop();
        executor.stop();
        // Never leave a passive order resting in the book after we exit.
        executor.cancelOpen()
            .catch((e) => log.warn(`Cancel on shutdown failed: ${e.message}`))
            .finally(() => {
                prices.stop();
                users.stop();
                book.flush();
                sim.flush();
                execLog.flush();
                setTimeout(() => process.exit(0), 300);
            });
    };
    process.on("SIGINT", shutdown);
    process.on("SIGTERM", shutdown);
}

main().catch((e) => {
    log.error(e.stack || e.message);
    process.exit(1);
});
