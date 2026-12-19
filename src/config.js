// Must be first: populates process.env from .env before anything reads it.
import "./env.js";
// Then route outbound HTTP through PROXY_URL, if set, before any request goes out.
import "./proxy.js";

function req(name) {
    const v = process.env[name];
    if (!v || !v.trim()) throw new Error(`Missing required env var: ${name}`);
    return v.trim();
}

function num(name, def) {
    const v = process.env[name];
    if (v === undefined || v.trim() === "") return def;
    const n = Number(v);
    if (Number.isNaN(n)) throw new Error(`Env var ${name} is not a number: ${v}`);
    return n;
}

function bool(name, def) {
    const v = process.env[name];
    if (v === undefined || v.trim() === "") return def;
    return ["1", "true", "yes", "on"].includes(v.trim().toLowerCase());
}

function envIsSet(name) {
    const v = process.env[name];
    return v !== undefined && v.trim() !== "";
}

// "10:50,50:20,100:10,500:2" -> [{maxUsd:10,percent:50}, ...] sorted by maxUsd
function parseTiers(raw, name) {
    if (!raw || !raw.trim()) return null;
    const parsed = raw.split(",").map((part) => {
        const [maxUsd, percent] = part.split(":").map(Number);
        if (!Number.isFinite(maxUsd) || !Number.isFinite(percent) || maxUsd <= 0 || percent <= 0) {
            throw new Error(`Invalid ${name} entry "${part}" - expected maxUsd:percent, e.g. 10:50`);
        }
        return { maxUsd, percent };
    });
    parsed.sort((a, b) => a.maxUsd - b.maxUsd);
    return parsed;
}

function tiers(name) {
    return parseTiers(process.env[name], name);
}

function percentFor(copyTiers, copyPercent, usd) {
    if (!copyTiers) return copyPercent;
    for (const t of copyTiers) {
        if (usd <= t.maxUsd) return t.percent;
    }
    return copyTiers[copyTiers.length - 1].percent;
}

function makeSizing(copyTiers, copyPercent, finalPercent, sharePercent = 100) {
    if (copyPercent <= 0) throw new Error("COPY_PERCENT must be > 0");
    if (finalPercent <= 0) throw new Error("FINAL_PERCENT must be > 0");
    if (!(sharePercent > 0)) throw new Error("SHARE_PERCENT must be > 0");
    return {
        copyTiers,
        copyPercent,
        finalPercent,
        sharePercent,
        percentFor: (usd) => percentFor(copyTiers, copyPercent, usd),
    };
}

function describeSizing(s) {
    if (s.sizeMode === "shares") return `share ratio ${s.sharePercent}% of target shares`;
    const tiers = s.copyTiers
        ? "tiers " + s.copyTiers.map((t) => `<=$${t.maxUsd}:${t.percent}%`).join(" ")
        : `flat ${s.copyPercent}%`;
    return s.finalPercent !== 100 ? `${tiers} x final ${s.finalPercent}%` : tiers;
}

const MAX_TARGETS = 32;

/**
 * Live (real-money) targets: the comma-separated LIVE_TARGETS list (older name
 * POLYMARKET_TARGET_ADDRESS) and/or TARGET_1 / TARGET_2 / ... slots.
 * Dashboard copy wallets are separate: they live in logs/sim.json and only
 * paper-trade. Sizing is TARGET_N_COPY_* when set,
 * otherwise the global COPY_TIERS / COPY_PERCENT / FINAL_PERCENT defaults.
 * Buy price band is TARGET_N_PRICE_MIN / TARGET_N_PRICE_MAX (defaults 0..1).
 */
function loadTargets(defaultSizing) {
    const byIndex = new Map();

    for (let i = 1; i <= MAX_TARGETS; i++) {
        const raw = (process.env[`TARGET_${i}`] || "").trim();
        if (raw) byIndex.set(i, raw.toLowerCase());
    }

    const listRaw = [process.env.LIVE_TARGETS, process.env.POLYMARKET_TARGET_ADDRESS]
        .map((s) => (s || "").trim()).filter(Boolean).join(",");
    if (listRaw) {
        const parts = listRaw.split(",").map((s) => s.trim().toLowerCase()).filter(Boolean);
        const already = new Set(byIndex.values());
        let slot = 1;
        for (const addr of parts) {
            if (already.has(addr)) continue;
            while (byIndex.has(slot)) slot++;
            byIndex.set(slot, addr);
            already.add(addr);
            slot++;
        }
    }

    // No .env targets is fine: copy wallets can be added from the dashboard,
    // which only paper-trades. Live copying needs at least TARGET_1.
    return [...byIndex.entries()]
        .sort((a, b) => a[0] - b[0])
        .map(([i, address]) => {
            const copyTiers = envIsSet(`TARGET_${i}_COPY_TIERS`)
                ? parseTiers(process.env[`TARGET_${i}_COPY_TIERS`], `TARGET_${i}_COPY_TIERS`)
                : defaultSizing.copyTiers;
            const copyPercent = envIsSet(`TARGET_${i}_COPY_PERCENT`)
                ? num(`TARGET_${i}_COPY_PERCENT`, defaultSizing.copyPercent)
                : defaultSizing.copyPercent;
            const finalPercent = envIsSet(`TARGET_${i}_FINAL_PERCENT`)
                ? num(`TARGET_${i}_FINAL_PERCENT`, defaultSizing.finalPercent)
                : defaultSizing.finalPercent;
            const sharePercent = envIsSet(`TARGET_${i}_SHARE_PERCENT`)
                ? num(`TARGET_${i}_SHARE_PERCENT`, defaultSizing.sharePercent)
                : defaultSizing.sharePercent;
            // Buy price band: PRICE_MIN / PRICE_MAX for every live target,
            // TARGET_N_PRICE_MIN / _MAX to override one.
            const minSharePrice = num(`TARGET_${i}_PRICE_MIN`, num("PRICE_MIN", 0));
            const maxSharePrice = num(`TARGET_${i}_PRICE_MAX`, num("PRICE_MAX", 1));
            if (minSharePrice >= maxSharePrice) {
                throw new Error(`TARGET_${i}_PRICE_MIN must be < TARGET_${i}_PRICE_MAX`);
            }
            const sizing = { ...makeSizing(copyTiers, copyPercent, finalPercent, sharePercent), sizeMode: defaultSizing.sizeMode };
            return {
                index: i,
                address,
                minSharePrice,
                maxSharePrice,
                ...sizing,
                describe: () => describeSizing(sizing),
            };
        });
}

export function loadConfig() {
    // One sizing method for live copies, so the methods cannot mix:
    //   percent = fixed price ratio (% of the target's USD, tiers / final %)
    //   shares  = fixed share ratio (% of the target's share count)
    //   fixed   = FIXED_AMOUNT USD per buy (also FIXED=true, the older switch)
    const fixedFlag = bool("FIXED", false);
    const sizeMode = (process.env.SIZE_MODE || "").trim().toLowerCase() || (fixedFlag ? "fixed" : "percent");
    if (!["percent", "shares", "fixed"].includes(sizeMode)) throw new Error("SIZE_MODE must be percent, shares or fixed");
    if (fixedFlag && sizeMode !== "fixed") throw new Error(`FIXED=true conflicts with SIZE_MODE=${sizeMode}`);
    const defaultSizing = {
        ...makeSizing(
            tiers("COPY_TIERS"),
            num("COPY_PERCENT", 10),
            num("FINAL_PERCENT", 100),
            num("SHARE_PERCENT", 100)
        ),
        sizeMode,
    };
    const targets = loadTargets(defaultSizing);
    const targetAddresses = targets.map((t) => t.address);
    const targetByAddress = new Map(targets.map((t) => [t.address, t]));
    const first = targets[0] || {
        index: 0,
        address: "",
        minSharePrice: 0,
        maxSharePrice: 1,
        ...defaultSizing,
        describe: () => describeSizing(defaultSizing),
    };

    const cfg = {
        privateKey: req("POLYMARKET_PRIVATE_KEY"),
        address: req("POLYMARKET_ADDRESS"),
        // First target — kept for anything that still reads a single address.
        targetAddress: first.address,
        targets,
        targetAddresses,
        targetSet: new Set(targetAddresses),
        // What the feeds listen to: the live targets plus every dashboard copy
        // wallet's target. Mutated at runtime; only targetSet is copied live.
        watchSet: new Set(targetAddresses),
        get watchAddresses() { return [...this.watchSet]; },
        sizingFor: (addr) => targetByAddress.get(String(addr || "").toLowerCase()) || first,
        // Defaults / first-target aliases (single-target call sites).
        copyTiers: first.copyTiers,
        copyPercent: first.copyPercent,
        finalPercent: first.finalPercent,
        percentFor: first.percentFor,

        // ---- copy sizing settings ----
        sizeMode,
        // When true, ignore percent/tiers and always buy FIXED_AMOUNT USD.
        fixed: sizeMode === "fixed",
        // When true, buy SHARE_PERCENT of the target's shares (SIZE_MODE=shares).
        byShares: sizeMode === "shares",
        // Share mode: smaller copies are bumped up to this many shares.
        minShares: num("MIN_SHARES", 5),
        fixedAmount: num("FIXED_AMOUNT", 1),
        // Ignore target buys smaller than this many USD (only when COPY_SMALL_BUYS=false).
        minTargetBuyUsd: num("MIN_TARGET_BUY_USD", 1),
        // When true, still copy target buys below MIN_TARGET_BUY_USD / below our
        // sized amount by bumping our order up to MIN_POSITION_USD.
        // When false, skip those small target buys.
        copySmallBuys: bool("COPY_SMALL_BUYS", true),
        // Clamp of our per-trade open value in USD. Target buys bigger -> we use max,
        // target buys smaller -> we use min.
        minPositionUsd: num("MIN_POSITION_USD", 1),
        maxPositionUsd: num("MAX_POSITION_USD", 25),

        // ---- execution ----
        // Worst-price protection: we accept fills up to this many cents worse
        // than the target's observed fill price.
        maxSlippageCents: num("MAX_SLIPPAGE_CENTS", 2),
        // ---- execution mode ----
        // false (default) = SPEED: the instant the target fills, fire a FAK
        //         market order bounded by MAX_SLIPPAGE_CENTS. Nothing waits,
        //         nothing rests, and we never decline a trade locally.
        // true  = PATIENT: never pay worse than the target's own price - cross
        //         only when the book is already there, else rest a post-only
        //         maker order. Better prices, but misses fast markets.
        passiveMode: bool("PASSIVE_MODE", false),
        // How long to work a resting order before giving up on it.
        passiveWaitMs: num("PASSIVE_WAIT_MS", 1500),
        // REST poll cadence while a passive order rests. The user socket is the
        // fast path; this only backstops it.
        passivePollMs: num("PASSIVE_POLL_MS", 250),
        // What to do when the passive order does not fill in time:
        //   both = cross on either side (default: never skip a target trade)
        //   sell = cross on sells only   none = give up, never chase
        // Crossing means the old FAK sweep bounded by MAX_SLIPPAGE_CENTS, so
        // that setting is what caps how far past the target's price we will pay.
        passiveFallback: (process.env.PASSIVE_FALLBACK || "both").toLowerCase(),

        // proportional: sell the same fraction of our position that the target sold.
        // full: close our whole position on any target sell.
        sellMode: (process.env.SELL_MODE || "proportional").toLowerCase(),
        // One target order can print as several fills; after we copy a buy we
        // ignore further buy fills on the same token for this long.
        buyCooldownMs: num("BUY_COOLDOWN_MS", 1500),
        dryRun: bool("DRY_RUN", true),
        // 0 = EOA, 1 = email/Magic proxy, 2 = browser-wallet Gnosis safe proxy,
        // 3 = deposit wallet (POLY_1271, required for accounts created after Apr 2026).
        // Empty = auto-detect (EOA if the key controls POLYMARKET_ADDRESS, else 2).
        signatureType: process.env.SIGNATURE_TYPE?.trim() === "" || process.env.SIGNATURE_TYPE === undefined
            ? null
            : Number(process.env.SIGNATURE_TYPE),

        // ---- feeds (Polymarket direct, NEX era) ----
        // Ignore fills older than this. Feeds can replay recent history on
        // connect; copying a stale fill means ordering into a market that has
        // already moved or ended.
        maxFillAgeSec: num("MAX_FILL_AGE_SEC", 120),
        rtdsUrl: process.env.RTDS_WS_URL || "wss://ws-live-data.polymarket.com",
        clobHost: process.env.CLOB_HOST || "https://clob.polymarket.com",
        dataApiHost: process.env.DATA_API_HOST || "https://data-api.polymarket.com",
        gammaHost: process.env.GAMMA_HOST || "https://gamma-api.polymarket.com",

        // PolyEdge mempool stream: the primary target feed. Empty key = RTDS only.
        // POLYEDGE_TRADE=true (default) copies from still-pending transactions;
        // false only times it against RTDS (logs/feedrace.jsonl).
        polyedgeKey: (process.env.POLYEDGE_KEY || "").trim(),
        polyedgeUrl: (process.env.POLYEDGE_STREAM_URL || "https://stream.polyedge.dev").trim(),
        polyedgeStreamId: (process.env.POLYEDGE_STREAM_ID || "").trim(),
        polyedgeStreamName: (process.env.POLYEDGE_STREAM_NAME || "poly-copy").trim(),
        polyedgeMaxAddresses: num("POLYEDGE_MAX_ADDRESSES", 3),
        polyedgeTrade: bool("POLYEDGE_TRADE", true),
        // Wallets to stream (comma list). Empty = live targets, then dashboard wallets.
        polyedgeWallets: String(process.env.POLYEDGE_WALLETS || "")
            .split(",").map((s) => s.trim().toLowerCase()).filter(Boolean),

        telegramToken: (process.env.TELEGRAM_BOT_TOKEN || "").trim(),
        telegramChatIds: String(process.env.TELEGRAM_CHAT_ID || "")
            .split(",")
            .map((s) => s.trim())
            .filter(Boolean),
        telegramFillTitle: (process.env.TELEGRAM_FILL_TITLE || "Bot filled").trim(),
        telegramCloseTitle: (process.env.TELEGRAM_CLOSE_TITLE || "Bot closed").trim(),
        // Also send dashboard (paper) wallets' fills, marked SIMULATED.
        telegramSim: bool("TELEGRAM_SIM", true),
        // Which paper events to send: buy, sell, resolve (comma list).
        telegramSimKinds: String(process.env.TELEGRAM_SIM_EVENTS || "buy,sell,resolve")
            .split(",").map((s) => s.trim().toLowerCase()).filter(Boolean),

        // ---- dashboard ----
        // Local web UI for simulated copy wallets, on 127.0.0.1 only. 0 disables it.
        uiPort: num("UI_PORT", 4600),
    };

    if (cfg.fixed && cfg.fixedAmount < 1) throw new Error("FIXED_AMOUNT must be >= 1 (CLOB minimum)");
    if (!(cfg.minShares > 0)) throw new Error("MIN_SHARES must be > 0");
    if (cfg.minPositionUsd < 1) cfg.minPositionUsd = 1; // CLOB minimum market order is $1
    if (cfg.minPositionUsd > cfg.maxPositionUsd) throw new Error("MIN_POSITION_USD must be <= MAX_POSITION_USD");
    if (!["proportional", "full"].includes(cfg.sellMode)) throw new Error("SELL_MODE must be proportional or full");
    if (!["none", "sell", "both"].includes(cfg.passiveFallback)) {
        throw new Error("PASSIVE_FALLBACK must be none, sell or both");
    }
    if (cfg.passiveWaitMs < 0) throw new Error("PASSIVE_WAIT_MS must be >= 0");
    if (cfg.passivePollMs < 50) cfg.passivePollMs = 50;

    return cfg;
}
