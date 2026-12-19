import path from "node:path";
import { randomUUID } from "node:crypto";
import { fmt } from "./logger.js";
import { DebouncedJsonStore } from "./persist.js";
import { fetchBook, walkBuy, walkBuyShares, walkSell } from "./orderbook.js";
import { fetchPositions } from "./dataapi.js";
import { takerFee } from "./fees.js";
import { MAX_EXECS, newExec, attachTargetBook, orderExec, settleExec, skipExec, execStats } from "./execlog.js";

const EPS = 1e-6;
const MAX_CLOSED_COPIES = 2_000; // per wallet; open copies are never trimmed
const MAX_EVENTS = 300;
const ADDRESS_RE = /^0x[0-9a-f]{40}$/;

export const DEFAULT_SETTINGS = {
    name: "",
    address: "",
    capital: 20000,         // USD deposited into this copy wallet
    delayMs: 0,             // wait after the target fill is detected before copying
    sizeMode: "percent",    // percent (fixed price ratio) | shares (fixed share ratio) | fixed
    copyPercent: 100,       // % of the target's USD size (100 = 1:1), sizeMode = percent
    sharePercent: 100,      // % of the target's share count (50 = 1:2), sizeMode = shares
    fixedUsd: 10,           // USD per copy when sizeMode = fixed
    minTradeUsd: 1,         // USD modes: smaller copies are bumped up; CLOB minimum market order is $1
    minTradeShares: 5,      // share mode: smaller copies are bumped up to this many shares
    maxTradeUsd: 0,         // 0 = no cap
    maxPositionUsd: 0,      // per token, 0 = no cap
    maxSlippageCents: 2,
    priceMin: 0,
    priceMax: 1,
    sellMode: "proportional", // proportional | full
    feeMode: "polymarket",  // polymarket = each market's real taker fee schedule | off
};

function num(v, def) {
    if (v === undefined || v === null || v === "") return def;
    const n = Number(v);
    if (!Number.isFinite(n)) throw new Error(`not a number: ${v}`);
    return n;
}

/** Validate a (partial) settings patch on top of `prev`. Throws on bad input. */
export function normalizeSettings(input, prev = DEFAULT_SETTINGS) {
    const s = { ...prev };
    const i = input || {};
    if (i.name !== undefined) s.name = String(i.name).trim().slice(0, 60);
    if (i.address !== undefined) s.address = String(i.address).trim().toLowerCase();
    for (const k of ["capital", "delayMs", "copyPercent", "sharePercent", "fixedUsd", "minTradeUsd", "minTradeShares", "maxTradeUsd",
        "maxPositionUsd", "maxSlippageCents", "priceMin", "priceMax"]) {
        if (i[k] !== undefined) s[k] = num(i[k], prev[k]);
    }
    if (i.sizeMode !== undefined) s.sizeMode = String(i.sizeMode).toLowerCase();
    if (i.sellMode !== undefined) s.sellMode = String(i.sellMode).toLowerCase();
    if (i.feeMode !== undefined) s.feeMode = String(i.feeMode).toLowerCase();
    delete /** @type {any} */ (s).feeBps; // replaced by feeMode

    if (!ADDRESS_RE.test(s.address)) throw new Error("address must be a 0x wallet address");
    if (!(s.capital >= 0)) throw new Error("capital must be >= 0");
    if (!(s.delayMs >= 0 && s.delayMs <= 600_000)) throw new Error("delay must be 0-600000 ms");
    if (!["percent", "shares", "fixed"].includes(s.sizeMode)) throw new Error("size mode must be percent, shares or fixed");
    if (!["proportional", "full"].includes(s.sellMode)) throw new Error("sell mode must be proportional or full");
    if (!(s.copyPercent > 0)) throw new Error("copy percent must be > 0");
    if (!(s.sharePercent > 0)) throw new Error("share ratio percent must be > 0");
    if (!(s.minTradeShares > 0)) throw new Error("min shares per trade must be > 0");
    if (!(s.fixedUsd >= 1)) throw new Error("fixed amount must be >= $1");
    if (!(s.minTradeUsd >= 1)) throw new Error("min trade must be >= $1 (CLOB minimum)");
    if (!(s.maxTradeUsd === 0 || s.maxTradeUsd >= s.minTradeUsd)) throw new Error("max trade must be 0 (no cap) or >= min trade");
    if (!(s.maxPositionUsd >= 0)) throw new Error("max position must be >= 0");
    if (!(s.maxSlippageCents >= 0 && s.maxSlippageCents <= 99)) throw new Error("slippage must be 0-99 cents");
    if (!(s.priceMin >= 0 && s.priceMax <= 1 && s.priceMin < s.priceMax)) throw new Error("price band must satisfy 0 <= min < max <= 1");
    if (!["polymarket", "off"].includes(s.feeMode)) throw new Error("fees must be polymarket or off");
    if (!s.name) s.name = `${s.address.slice(0, 6)}…${s.address.slice(-4)}`;
    return s;
}

function sleep(ms) {
    return ms > 0 ? new Promise((r) => setTimeout(r, ms)) : Promise.resolve();
}

/**
 * Paper-trading copy wallets, one per (target, settings) pair.
 *
 * Every wallet keeps its own cash, positions and round-trip history, so two
 * wallets following the same target with different delays or sizing can be
 * compared side by side. Fills walk the live CLOB book at the moment the
 * delayed copy would have been sent, so partial fills, slippage and missed
 * trades show up the way they would for real.
 *
 * A "copy" is one round trip on one token: opened by the first copied buy,
 * added to by later buys, reduced by copied sells and closed when the shares
 * are gone (sold out or the market resolves).
 */
export class SimEngine {
    constructor(cfg, logger, dir = "logs") {
        this.cfg = cfg;
        this.log = logger;
        this.store = new DebouncedJsonStore(path.join(dir, "sim.json"), 300);
        this.wallets = new Map();
        this.targetShares = {};  // address -> asset -> shares the target holds
        this._touchedAt = new Map(); // address|asset -> last time a live fill moved it
        this.priceFeed = null;
        this.bookTap = null;
        this.feeSchedules = null;
        this._lanes = new Map(); // walletId|asset -> promise chain
        this._pending = new Map(); // walletId -> Map(key -> pending copy info)
        this._reservedCash = new Map(); // walletId -> USD held for in-flight buys
        this._listeners = new Set();
        this._onAddressesChanged = null;
        this._notify = null; // (event) => void, e.g. Telegram; never awaited
        this.seededTargets = new Set(); // .env targets that already got a wallet once
        this._load();
    }

    // ---------- wiring ----------

    setPriceFeed(feed) {
        this.priceFeed = feed;
        for (const w of this.wallets.values()) {
            for (const asset of Object.keys(w.open)) feed.watch(asset);
        }
    }

    /** Shared snapshots, so a 0 ms copy walks the same book the detection saw. */
    setBookTap(tap) {
        this.bookTap = tap;
    }

    _book(asset, notBefore) {
        return this.bookTap ? this.bookTap.get(asset, notBefore) : fetchBook(this.cfg.clobHost, asset);
    }

    setFeeSchedules(fs) {
        this.feeSchedules = fs;
    }

    /**
     * The market's fee schedule for this wallet, or null for fee-free. Never
     * rejects: a failed lookup is charged no fee and flagged in `error`.
     */
    async _feeSchedule(w, asset) {
        if (w.settings.feeMode === "off") return null;
        if (!this.feeSchedules) return { enabled: false, rate: 0, error: "fee schedules not wired" };
        try {
            return await this.feeSchedules.get(asset);
        } catch (e) {
            this.log.warn(`Sim: fee schedule for ${asset.slice(0, 10)}.. unavailable (${e.message}), no fee charged`);
            return { enabled: false, rate: 0, error: e.message };
        }
    }

    /** fn(walletId|null) after any state change. */
    onChange(fn) {
        this._listeners.add(fn);
        return () => this._listeners.delete(fn);
    }

    /** fn() when the set of followed addresses changes. */
    onAddressesChanged(fn) {
        this._onAddressesChanged = fn;
    }

    addresses() {
        return new Set([...this.wallets.values()].map((w) => w.settings.address));
    }

    /** Targets of wallets that are copying right now (not paused). */
    runningAddresses() {
        return new Set([...this.wallets.values()].filter((w) => w.running).map((w) => w.settings.address));
    }

    /** address -> wallet names, for logs. */
    namesByAddress() {
        const m = new Map();
        for (const w of this.wallets.values()) {
            const a = w.settings.address;
            m.set(a, [...(m.get(a) || []), w.settings.name]);
        }
        return m;
    }

    _changed(walletId = null) {
        this._save();
        for (const fn of this._listeners) {
            try { fn(walletId); } catch { /* listener errors never break trading */ }
        }
    }

    // ---------- persistence ----------

    _load() {
        const raw = this.store.load(null);
        if (!raw) return;
        try {
            for (const w of raw.wallets || []) {
                w.open = w.open || {};
                w.copies = w.copies || [];
                w.events = w.events || [];
                w.execs = w.execs || [];
                for (const x of w.execs) {
                    if (x.copy.status === "pending") skipExec(x, "bot restarted before the copy finished");
                }
                w.settings = { ...DEFAULT_SETTINGS, ...w.settings };
                delete w.settings.feeBps; // replaced by feeMode (real per-market fees)
                this.wallets.set(w.id, w);
            }
            this.targetShares = raw.targetShares || {};
            // Older sim.json only had a "bootstrapped" flag: treat the wallets
            // it holds as the targets already seeded.
            const seeded = Array.isArray(raw.seededTargets)
                ? raw.seededTargets
                : raw.bootstrapped ? [...this.wallets.values()].map((w) => w.settings.address) : [];
            this.seededTargets = new Set(seeded.map((a) => String(a).toLowerCase()));
            if (this.wallets.size) this.log.info(`Restored ${this.wallets.size} simulated copy wallet(s) from sim.json`);
        } catch (e) {
            this.log.warn(`Could not read sim.json (${e.message}), starting with no copy wallets`);
        }
    }

    _save() {
        this.store.schedule({
            wallets: [...this.wallets.values()],
            targetShares: this.targetShares,
            seededTargets: [...this.seededTargets],
        });
    }

    flush() {
        this._save();
        this.store.flushSync();
    }

    // ---------- wallet management ----------

    /**
     * One paused copy wallet for each .env target that has never had one, so
     * targets added to .env later show up too. Each target is seeded once:
     * a wallet deleted in the dashboard stays deleted across restarts.
     */
    bootstrap(addresses) {
        const have = this.addresses();
        let added = 0;
        addresses.forEach((address, i) => {
            const a = String(address).toLowerCase();
            if (this.seededTargets.has(a)) return;
            this.seededTargets.add(a);
            if (have.has(a)) return;
            try {
                this.createWallet({ name: `Copy wallet ${i + 1}`, address: a });
                added++;
            } catch (e) {
                this.log.warn(`Sim: could not create wallet for ${address} (${e.message})`);
            }
        });
        if (added) this.log.info(`Sim: added ${added} paused copy wallet(s) for new .env target(s)`);
        this._save();
    }

    _require(id) {
        const w = this.wallets.get(id);
        if (!w) throw new Error("wallet not found");
        return w;
    }

    createWallet(input, { running = false } = {}) {
        const settings = normalizeSettings(input);
        const w = {
            id: randomUUID().slice(0, 8),
            settings,
            running,
            createdAt: Date.now(),
            deposited: settings.capital,
            cash: settings.capital,
            realizedPnl: 0,
            fees: 0,
            open: {},   // asset -> copy id
            copies: [],
            events: [],
            execs: [],  // target fill vs our copy, one per target fill
        };
        this.wallets.set(w.id, w);
        this._event(w, "info", `Wallet created with $${fmt.usd(settings.capital)}`);
        this._addressesMaybeChanged();
        this.seedTarget(settings.address).catch(() => {});
        this._changed(w.id);
        return w;
    }

    updateWallet(id, patch) {
        const w = this._require(id);
        const next = normalizeSettings(patch, w.settings);
        if (next.address !== w.settings.address && Object.keys(w.open).length) {
            throw new Error("close or reset open copies before changing the target address");
        }
        // Capital is the deposited amount: raising it deposits, lowering it withdraws.
        const delta = next.capital - w.deposited;
        if (Math.abs(delta) > EPS) {
            if (w.cash + delta < -EPS) throw new Error(`cannot withdraw $${fmt.usd(-delta)}, only $${fmt.usd(w.cash)} cash is free`);
            w.cash += delta;
            w.deposited = next.capital;
            this._event(w, "info", `${delta > 0 ? "Deposited" : "Withdrew"} $${fmt.usd(Math.abs(delta))}`);
        }
        const addressChanged = next.address !== w.settings.address;
        w.settings = next;
        this._event(w, "info", "Settings updated");
        if (addressChanged) {
            this._addressesMaybeChanged();
            this.seedTarget(next.address).catch(() => {});
        }
        this._changed(w.id);
        return w;
    }

    setRunning(id, running) {
        const w = this._require(id);
        if (w.running === running) return w;
        w.running = running;
        this._event(w, "info", running ? "Copying started" : "Copying paused");
        if (running) this.seedTarget(w.settings.address).catch(() => {});
        // Running wallets get the limited PolyEdge slots first.
        this._addressesMaybeChanged();
        this._changed(w.id);
        return w;
    }

    resetWallet(id) {
        const w = this._require(id);
        if (this._pending.get(id)?.size) throw new Error("wait for in-flight copies to finish first");
        w.cash = w.deposited;
        w.realizedPnl = 0;
        w.fees = 0;
        w.open = {};
        w.copies = [];
        w.events = [];
        w.execs = [];
        this._event(w, "info", `Wallet reset to $${fmt.usd(w.deposited)}`);
        this._changed(w.id);
        return w;
    }

    deleteWallet(id) {
        this._require(id);
        this.wallets.delete(id);
        this._pending.delete(id);
        this._reservedCash.delete(id);
        this._addressesMaybeChanged();
        this._changed(null);
    }

    _addressesMaybeChanged() {
        try { this._onAddressesChanged?.(); } catch (e) { this.log.warn(`feed refresh failed: ${e.message}`); }
    }

    /** Target's current holdings, so the first copied sell can be sized proportionally. */
    async seedTarget(address) {
        const startedAt = Date.now();
        const rows = await fetchPositions(this.cfg.dataApiHost, address);
        const map = {};
        for (const r of rows) {
            if (r.asset && Number(r.size) > 0) map[r.asset] = Number(r.size);
        }
        // The data-api lags the live feed: never let it overwrite a fill we
        // already counted while this request was in flight.
        const cur = this.targetShares[address] || {};
        for (const asset of new Set([...Object.keys(cur), ...Object.keys(map)])) {
            if ((this._touchedAt.get(`${address}|${asset}`) || 0) < startedAt) continue;
            if (cur[asset] > EPS) map[asset] = cur[asset];
            else delete map[asset];
        }
        this.targetShares[address] = map;
        this._save();
    }

    async seedAll() {
        await Promise.all([...this.addresses()].map((a) => this.seedTarget(a).catch((e) => {
            this.log.warn(`Sim: could not seed ${a.slice(0, 10)}.. (${e.message})`);
        })));
    }

    // ---------- trade flow ----------

    /** Every target fill from the feeds lands here. */
    onTargetTrade(t) {
        const address = String(t.target || "").toLowerCase();
        const held = this.targetShares[address]?.[t.asset] || 0;
        const fraction = t.side === "SELL" ? (held > EPS ? Math.min(1, t.size / held) : 1) : 0;
        if (!this.targetShares[address]) this.targetShares[address] = {};
        this._touchedAt.set(`${address}|${t.asset}`, Date.now());
        const next = t.side === "BUY" ? held + t.size : Math.max(0, held - t.size);
        if (next > EPS) this.targetShares[address][t.asset] = next;
        else delete this.targetShares[address][t.asset];

        let touched = false;
        for (const w of this.wallets.values()) {
            if (w.settings.address !== address || !w.running) continue;
            touched = true;
            this._schedule(w, t, fraction);
        }
        if (touched) {
            // Warm the fee schedule alongside the book so the copy never waits on it.
            this.feeSchedules?.get(t.asset).catch(() => {});
            this._save();
        }
    }

    _schedule(w, t, fraction) {
        const s = w.settings;
        const key = `${t.side}:${t.asset}:${t.txHash || t.timestamp}:${randomUUID().slice(0, 4)}`;
        const detectedAt = t.detectedAt || Date.now();
        const dueAt = detectedAt + s.delayMs;
        const pend = this._pending.get(w.id) || new Map();
        this._pending.set(w.id, pend);
        pend.set(key, { side: t.side, slug: t.slug, outcome: t.outcome, dueAt, targetPrice: t.price });
        this.priceFeed?.watch(t.asset);

        const x = newExec(t);
        x.copy.dueAt = dueAt;
        w.execs.push(x);
        if (w.execs.length > MAX_EXECS) w.execs.splice(0, w.execs.length - MAX_EXECS);
        attachTargetBook(x, t, () => this._changed(w.id));

        this._lane(w.id, t.asset, async () => {
            await sleep(dueAt - Date.now());
            try {
                if (!this.wallets.has(w.id)) return;
                if (t.side === "BUY") await this._buy(w, t, detectedAt, x);
                else await this._sell(w, t, fraction, detectedAt, x);
            } catch (e) {
                skipExec(x, `error: ${e.message}`);
                throw e;
            } finally {
                if (x.copy.status === "pending") skipExec(x, "not copied");
                pend.delete(key);
                this._changed(w.id);
            }
        });
        this._changed(w.id);
    }

    _lane(walletId, asset, fn) {
        const key = `${walletId}|${asset}`;
        const prev = this._lanes.get(key) || Promise.resolve();
        const next = prev.then(fn).catch((e) => {
            const w = this.wallets.get(walletId);
            if (w) this._event(w, "error", e.message);
            this.log.error(`Sim ${walletId} ${asset.slice(0, 10)}.. ${e.stack || e.message}`);
        });
        this._lanes.set(key, next);
        next.finally(() => {
            if (this._lanes.get(key) === next) this._lanes.delete(key);
        });
        return next;
    }

    _copyById(w, id) {
        return w.copies.find((c) => c.id === id) || null;
    }

    _targetInfo(t) {
        return {
            price: t.price,
            size: t.size,
            usd: t.usdSize,
            at: t.timestamp ? (t.timestamp > 1e12 ? t.timestamp : t.timestamp * 1000) : null,
            source: t.source,
            txHash: t.txHash || "",
        };
    }

    /** Called for every simulated fill (buy, sell, resolution). */
    setNotifier(fn) { this._notify = fn; }

    _emitFill(kind, w, c, data) {
        if (!this._notify) return;
        try {
            this._notify({
                kind, wallet: { id: w.id, name: w.settings.name, address: w.settings.address, cash: w.cash, realizedPnl: w.realizedPnl },
                market: { slug: c.slug, eventSlug: c.eventSlug || "", outcome: c.outcome, title: c.title || "" },
                position: { shares: c.shares, costUsd: c.costUsd, closed: c.status === "closed" },
                ...data,
            });
        } catch (e) { this.log.warn(`sim notifier: ${e.message}`); }
    }

    async _buy(w, t, detectedAt, x) {
        const s = w.settings;
        // Link even a skipped or failed add-on buy to the open copy, so the
        // copy lists every target buy, not only the ones we filled.
        if (w.open[t.asset]) x.copyId = w.open[t.asset];
        if (t.price < s.priceMin || t.price > s.priceMax) {
            return this._skip(w, t, `price ${fmt.cents(t.price)}c outside ${fmt.cents(s.priceMin)}-${fmt.cents(s.priceMax)}c`, null, x);
        }
        // Fixed share ratio: size in shares, with USD only as a spending cap.
        // Fixed price ratio / fixed USD: size in USD.
        const byShares = s.sizeMode === "shares";
        const worst = Math.min(0.999, s.priceMax, t.price + s.maxSlippageCents / 100);
        const minUsd = byShares ? 1 : s.minTradeUsd; // CLOB minimum market buy is $1
        let wantShares = 0;
        let usd;
        if (byShares) {
            wantShares = Math.max(s.minTradeShares, (t.size || 0) * (s.sharePercent / 100));
            usd = wantShares * worst; // the most this many shares can cost inside the limit
        } else {
            usd = s.sizeMode === "fixed" ? s.fixedUsd : t.usdSize * (s.copyPercent / 100);
            usd = Math.max(s.minTradeUsd, usd);
        }
        if (s.maxTradeUsd > 0) usd = Math.min(s.maxTradeUsd, usd);

        const openCopy = w.open[t.asset] ? this._copyById(w, w.open[t.asset]) : null;
        if (s.maxPositionUsd > 0) {
            const room = s.maxPositionUsd - (openCopy?.costUsd || 0);
            if (room < minUsd - EPS) {
                return this._skip(w, t, `position $${fmt.usd(openCopy?.costUsd || 0)} at max $${fmt.usd(s.maxPositionUsd)}`, null, x);
            }
            usd = Math.min(usd, room);
        }
        // A buy's fee is paid in shares, so the USDC spent is at most `usd`.
        const free = w.cash - (this._reservedCash.get(w.id) || 0);
        if (usd > free + EPS) {
            if (free < minUsd - EPS) {
                return this._skip(w, t, `not enough cash ($${fmt.usd(Math.max(0, free))} free)`, null, x);
            }
            usd = free;
        }

        this._reservedCash.set(w.id, (this._reservedCash.get(w.id) || 0) + usd);
        orderExec(x, byShares ? { limit: worst, wantShares } : { limit: worst, wantUsd: usd });
        let book;
        let fill;
        let sched;
        try {
            [book, sched] = await Promise.all([this._book(t.asset, x.copy.dueAt), this._feeSchedule(w, t.asset)]);
            fill = byShares ? walkBuyShares(book, wantShares, worst, usd) : walkBuy(book, usd, worst);
        } finally {
            this._reservedCash.set(w.id, Math.max(0, (this._reservedCash.get(w.id) || 0) - usd));
        }
        const fee = takerFee("BUY", fill.walk, sched);
        settleExec(x, { ...fill, at: book.fetchedAt, dryRun: true, fee: this._feeView(fee, sched) }, book);
        if (!(fill.shares > EPS)) {
            const best = fill.bestPrice != null ? `${fmt.cents(fill.bestPrice)}c` : "empty";
            return this._skip(w, t, `no fill: best ask ${best} > limit ${fmt.cents(worst)}c`, null, x);
        }

        // The exchange keeps the fee out of the shares bought.
        const netShares = Math.max(0, fill.shares - fee.shares);
        const feeUsd = fee.usd;
        w.cash -= fill.usd;
        w.fees += feeUsd;

        let c = openCopy;
        if (!c) {
            c = {
                id: randomUUID().slice(0, 8),
                asset: t.asset,
                conditionId: t.conditionId || "",
                slug: t.slug,
                eventSlug: t.eventSlug || "",
                title: t.title || "",
                outcome: t.outcome,
                status: "open",
                openedAt: book.fetchedAt,
                closedAt: null,
                closeReason: null,
                shares: 0,
                costUsd: 0,
                boughtShares: 0,
                boughtUsd: 0,
                soldShares: 0,
                soldUsd: 0,
                realizedPnl: 0,
                fees: 0,
                legs: [],
            };
            w.copies.push(c);
            w.open[t.asset] = c.id;
        }
        c.conditionId = c.conditionId || t.conditionId || "";
        c.shares += netShares;
        c.costUsd += fill.usd;
        c.boughtShares += netShares;
        c.boughtUsd += fill.usd;
        c.fees += feeUsd;
        const leg = this._leg("BUY", t, fill, feeUsd, detectedAt, book.fetchedAt, worst, byShares ? wantShares : usd);
        if (byShares) leg.wantedUnit = "shares";
        leg.feeShares = fee.shares;
        leg.netShares = netShares;
        c.legs.push(leg);
        x.copyId = c.id;

        const partial = !fill.partial ? ""
            : byShares ? ` (partial, wanted ${fmt.shares(wantShares)} sh)` : ` (partial, wanted $${fmt.usd(usd)})`;
        this._event(w, "buy",
            `BUY ${fmt.shares(netShares)} ${c.outcome} @ ${fmt.cents(fill.priceAvg)}c $${fmt.usd(fill.usd)}${partial}` +
            `${this._feeNote(fee, sched, "BUY")} | target ${fmt.cents(t.price)}c $${fmt.usd(t.usdSize)} | ${c.slug}`, c.id);
        this._emitFill("buy", w, c, {
            t, shares: netShares, usd: fill.usd, price: fill.priceAvg, fee: feeUsd, partial: !!fill.partial,
            wanted: byShares ? `${fmt.shares(wantShares)} sh` : `$${fmt.usd(usd)}`, lagMs: leg.lagMs,
        });
    }

    _feeView(fee, sched) {
        if (!sched) return { mode: "off", usd: 0, shares: 0, rate: 0 };
        return { mode: "polymarket", usd: fee.usd, shares: fee.shares, rate: fee.rate, exponent: fee.exponent, error: sched.error || null };
    }

    _feeNote(fee, sched, side) {
        if (!sched) return "";
        if (sched.error) return " | fee: schedule unavailable, none charged";
        if (!(fee.usd > 0)) return " | no fee (fee-free market)";
        return side === "BUY"
            ? ` | fee $${fee.usd.toFixed(5)} = ${fmt.shares(fee.shares)} sh (rate ${fee.rate})`
            : ` | fee $${fee.usd.toFixed(5)} (rate ${fee.rate})`;
    }

    async _sell(w, t, fraction, detectedAt, x) {
        const s = w.settings;
        const c = w.open[t.asset] ? this._copyById(w, w.open[t.asset]) : null;
        if (!c || c.shares <= EPS) return this._skip(w, t, "no open copy to sell", null, x);
        x.copyId = c.id;

        const want = s.sellMode === "full" ? c.shares : c.shares * fraction;
        if (!(want > EPS)) return this._skip(w, t, "sell sized to 0 shares", c.id, x);
        const worst = Math.max(0.001, t.price - s.maxSlippageCents / 100);
        orderExec(x, { limit: worst, wantShares: want });
        const [book, sched] = await Promise.all([this._book(t.asset, x.copy.dueAt), this._feeSchedule(w, t.asset)]);
        const fill = walkSell(book, want, worst);
        // A sell's fee comes out of the USDC proceeds.
        const fee = takerFee("SELL", fill.walk, sched);
        settleExec(x, { ...fill, at: book.fetchedAt, dryRun: true, fee: this._feeView(fee, sched) }, book);
        if (!(fill.shares > EPS)) {
            const best = fill.bestPrice != null ? `${fmt.cents(fill.bestPrice)}c` : "empty";
            return this._skip(w, t, `no fill: best bid ${best} < limit ${fmt.cents(worst)}c`, c.id, x);
        }
        const feeUsd = fee.usd;
        const pnl = this._reduce(w, c, fill.shares, fill.usd - feeUsd, feeUsd);
        c.legs.push(this._leg("SELL", t, fill, feeUsd, detectedAt, book.fetchedAt, worst, want));
        if (c.shares <= EPS) this._close(w, c, "target sold", book.fetchedAt);

        const partial = fill.partial ? ` (partial, wanted ${fmt.shares(want)})` : "";
        this._event(w, "sell",
            `SELL ${fmt.shares(fill.shares)} ${c.outcome} @ ${fmt.cents(fill.priceAvg)}c $${fmt.usd(fill.usd)}${partial}` +
            `${this._feeNote(fee, sched, "SELL")} PnL ${fmt.pnl(pnl)} | target ${fmt.cents(t.price)}c (${(fraction * 100).toFixed(0)}% of its position) | ${c.slug}`, c.id);
        this._emitFill("sell", w, c, {
            t, shares: fill.shares, usd: fill.usd, price: fill.priceAvg, fee: feeUsd, partial: !!fill.partial,
            wanted: `${fmt.shares(want)} sh`, pnl, lagMs: fill.shares > EPS ? book.fetchedAt - (t.rxAt || detectedAt) : null,
        });
    }

    /** Book a reduction of `shares` at net `proceeds`; returns realized PnL. */
    _reduce(w, c, shares, proceeds, feeUsd) {
        const sold = Math.min(shares, c.shares);
        const basis = c.shares > EPS ? c.costUsd * (sold / c.shares) : 0;
        const pnl = proceeds - basis;
        c.shares -= sold;
        c.costUsd = Math.max(0, c.costUsd - basis);
        c.soldShares += sold;
        c.soldUsd += proceeds;
        c.realizedPnl += pnl;
        c.fees += feeUsd;
        w.cash += proceeds;
        w.fees += feeUsd;
        w.realizedPnl += pnl;
        return pnl;
    }

    _close(w, c, reason, at = Date.now()) {
        c.status = "closed";
        c.closeReason = reason;
        c.closedAt = at;
        c.shares = 0;
        c.costUsd = 0;
        if (w.open[c.asset] === c.id) delete w.open[c.asset];
        this._trim(w);
    }

    _trim(w) {
        const closed = w.copies.filter((c) => c.status === "closed");
        if (closed.length <= MAX_CLOSED_COPIES) return;
        const drop = new Set(closed.slice(0, closed.length - MAX_CLOSED_COPIES).map((c) => c.id));
        w.copies = w.copies.filter((c) => !drop.has(c.id));
    }

    _leg(side, t, fill, feeUsd, detectedAt, filledAt, limit, wanted) {
        return {
            side,
            at: filledAt,
            target: this._targetInfo(t),
            detectedAt,
            lagMs: filledAt - (t.rxAt || detectedAt),
            limit,
            wanted,
            shares: fill.shares,
            usd: fill.usd,
            priceAvg: fill.priceAvg,
            levels: fill.levels,
            partial: !!fill.partial,
            fee: feeUsd,
        };
    }

    _skip(w, t, reason, copyId = null, x = null) {
        if (x) skipExec(x, reason);
        this._event(w, "skip",
            `${t.side} skipped: ${reason} | target ${fmt.cents(t.price)}c $${fmt.usd(t.usdSize)} | ${t.slug} : ${t.outcome}`, copyId);
    }

    _event(w, kind, msg, copyId = null) {
        w.events.push({ at: Date.now(), kind, msg, copyId });
        if (w.events.length > MAX_EVENTS) w.events.splice(0, w.events.length - MAX_EVENTS);
    }

    // ---------- resolution ----------

    hasAsset(tokenId) {
        for (const w of this.wallets.values()) if (w.open[tokenId]) return true;
        return false;
    }

    /** Market resolved: winning token pays $1/share, losing token $0. */
    onResolved(tokenId, price) {
        for (const w of this.wallets.values()) {
            if (!w.open[tokenId]) continue;
            this._lane(w.id, tokenId, async () => {
                const c = w.open[tokenId] ? this._copyById(w, w.open[tokenId]) : null;
                if (!c || c.shares <= EPS) return;
                const shares = c.shares;
                const pnl = this._reduce(w, c, shares, shares * price, 0);
                const at = Date.now();
                c.legs.push({
                    side: "RESOLVE", at, target: null, detectedAt: at, lagMs: 0, limit: price,
                    wanted: shares, shares, usd: shares * price, priceAvg: price, levels: 0, partial: false, fee: 0,
                });
                this._close(w, c, price >= 0.5 ? "resolved: won" : "resolved: lost", at);
                this._event(w, "resolve",
                    `RESOLVED ${c.outcome} ${price >= 0.5 ? "WON" : "LOST"} ${fmt.shares(shares)} sh -> $${fmt.usd(shares * price)} ` +
                    `PnL ${fmt.pnl(pnl)} | ${c.slug}`, c.id);
                this._emitFill("resolve", w, c, { shares, usd: shares * price, price, pnl, won: price >= 0.5 });
                this._changed(w.id);
            });
        }
    }

    /** REST fallback for resolutions the market socket missed. */
    async checkResolutions() {
        const byCondition = new Map();
        for (const w of this.wallets.values()) {
            for (const id of Object.values(w.open)) {
                const c = this._copyById(w, id);
                if (c?.conditionId) byCondition.set(c.conditionId, true);
            }
        }
        for (const conditionId of byCondition.keys()) {
            try {
                const res = await fetch(`${this.cfg.clobHost}/markets/${conditionId}`, { signal: AbortSignal.timeout(5_000) });
                if (!res.ok) continue;
                const m = await res.json();
                if (!m?.closed || !Array.isArray(m.tokens) || !m.tokens.some((tk) => tk.winner)) continue;
                for (const tk of m.tokens) {
                    if (this.hasAsset(String(tk.token_id))) this.onResolved(String(tk.token_id), tk.winner ? 1 : 0);
                }
            } catch { /* retry next cycle */ }
        }
    }

    // ---------- views for the UI ----------

    /**
     * Open positions are valued at the best bid: what selling now would fetch.
     * A mid would mark a 30c/70c book at 50c. No bid seen yet = cost basis.
     */
    _mark(asset) {
        const b = this.priceFeed?.get?.(asset);
        const bid = b?.bestBid != null ? Number(b.bestBid) : NaN;
        const ask = b?.bestAsk != null ? Number(b.bestAsk) : NaN;
        return {
            bid: Number.isFinite(bid) ? bid : null,
            ask: Number.isFinite(ask) ? ask : null,
        };
    }

    _openView(w) {
        const out = [];
        for (const id of Object.values(w.open)) {
            const c = this._copyById(w, id);
            if (!c) continue;
            const m = this._mark(c.asset);
            const value = m.bid != null ? c.shares * m.bid : c.costUsd;
            out.push({
                copyId: c.id, asset: c.asset, slug: c.slug, title: c.title, outcome: c.outcome,
                shares: c.shares, costUsd: c.costUsd, avgPrice: c.shares > EPS ? c.costUsd / c.shares : 0,
                mark: m.bid, bid: m.bid, ask: m.ask, value, unrealized: value - c.costUsd, openedAt: c.openedAt,
            });
        }
        return out;
    }

    summary(w) {
        const open = this._openView(w);
        const positionsValue = open.reduce((a, p) => a + p.value, 0);
        const unrealized = open.reduce((a, p) => a + p.unrealized, 0);
        const closed = w.copies.filter((c) => c.status === "closed");
        const wins = closed.filter((c) => c.realizedPnl > EPS).length;
        const losses = closed.filter((c) => c.realizedPnl < -EPS).length;
        const equity = w.cash + positionsValue;
        const pending = [...(this._pending.get(w.id)?.values() || [])];
        return {
            id: w.id,
            settings: w.settings,
            running: w.running,
            createdAt: w.createdAt,
            deposited: w.deposited,
            cash: w.cash,
            positionsValue,
            equity,
            pnl: equity - w.deposited,
            pnlPct: w.deposited > 0 ? ((equity - w.deposited) / w.deposited) * 100 : 0,
            realizedPnl: w.realizedPnl,
            unrealized,
            fees: w.fees,
            openCount: open.length,
            closedCount: closed.length,
            wins,
            losses,
            winRate: closed.length ? (wins / closed.length) * 100 : null,
            pending: pending.sort((a, b) => a.dueAt - b.dueAt),
            execStats: execStats(w.execs),
            lastEvent: w.events[w.events.length - 1] || null,
        };
    }

    detail(id, { copies = 150, events = 150, execs = 150 } = {}) {
        const w = this.wallets.get(id);
        if (!w) return null;
        return {
            ...this.summary(w),
            open: this._openView(w),
            copies: w.copies.slice(-copies).reverse(),
            events: w.events.slice(-events).reverse(),
            execs: w.execs.slice(-execs).reverse(),
        };
    }

    summaries() {
        return [...this.wallets.values()].map((w) => this.summary(w));
    }
}
