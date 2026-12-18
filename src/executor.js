import {
    AssetType, Chain, ClobClient, OrderType, Side,
    isV2Order, orderToJsonV1, orderToJsonV2,
} from "@polymarket/clob-client-v2";
import { createHmac } from "node:crypto";
import { createWalletClient, http } from "viem";
import { privateKeyToAccount } from "viem/accounts";
import { polygon } from "viem/chains";
import { fmt } from "./logger.js";
import { fetchBook, walkBuy, walkBuyShares, walkSell } from "./orderbook.js";
import { takerFee } from "./fees.js";
import { proxyUrl, proxyLabel } from "./proxy.js";

// The CLOB rejects resting (GTC) orders below this size: "Size (1.25) lower
// than the minimum: 5". Market/FAK orders are bound by $1 notional instead, so
// anything smaller than this has to be taken rather than rested.
const MIN_LIMIT_SHARES = 5;

// The CLOB also rejects any order worth under $1: "invalid amount for a
// marketable BUY order ($0.9999), min size: $1". Rounding the share count down
// lands just under it whenever $1 / price is not a clean 2-decimal number.
const MIN_ORDER_USD = 1;

const SIG_NAMES = { 0: "EOA", 1: "POLY_PROXY (email/Magic)", 2: "POLY_GNOSIS_SAFE (browser wallet)", 3: "POLY_1271 (deposit wallet)" };

function decodePolySecret(secret) {
    const normalized = String(secret).replace(/-/g, "+").replace(/_/g, "/");
    return Buffer.from(normalized + "=".repeat((4 - normalized.length % 4) % 4), "base64");
}

function polyL2Hmac(keyBuf, ts, method, path, body) {
    let message = String(ts) + method + path;
    if (body !== undefined) message += body;
    return createHmac("sha256", keyBuf).update(message).digest("base64")
        .replace(/\+/g, "-").replace(/\//g, "_");
}

/**
 * Posts orders to the CLOB as fast as possible.
 *
 * Default execution is PASSIVE: we never pay more than the price the target
 * got. If the book is already at or better than the target's price we cross
 * immediately (capped at the target's price); otherwise we rest a post-only
 * maker order at that price and work it for cfg.passiveWaitMs.
 *
 * Market metadata is prefetched/warmed so the hot path is sign + POST only.
 */
export class Executor {
    constructor(cfg, logger) {
        this.cfg = cfg;
        this.log = logger;
        this.client = null;
        this.metaCache = new Map(); // tokenId -> { tickSize, negRisk }
        this._warming = new Map();  // tokenId -> in-flight warm promise
        this.priceFeed = null;      // optional PriceFeed for live BBO checks
        this.userFeed = null;       // optional UserFeed for real-time fill events
        this.condIds = new Map();   // tokenId -> conditionId (for user-channel subs)
        this.openOrders = new Set(); // our resting orderIds, cancelled on shutdown
        this._hmacKey = null;
        this._l2Address = "";
        this._orderUrl = "";
        this._clobFetch = globalThis.fetch.bind(globalThis);
        this._clobDispatcher = undefined;
        this.lastOrderNote = "";
        this.feeSchedules = null;   // FeeSchedules, for dry-run taker fees
    }

    setPriceFeed(feed) {
        this.priceFeed = feed;
    }

    /** Dry run charges each market's real taker fee; live fills come net from the exchange. */
    setFeeSchedules(fs) {
        this.feeSchedules = fs;
    }

    setUserFeed(feed) {
        this.userFeed = feed;
    }

    async init() {
        const account = privateKeyToAccount(this.cfg.privateKey);
        const derived = account.address.toLowerCase();
        const proxy = this.cfg.address.toLowerCase();

        let signatureType = this.cfg.signatureType;
        if (signatureType === null || Number.isNaN(signatureType)) {
            signatureType = derived === proxy ? 0 : 2;
        }
        const funder = this.cfg.address;
        this.log.info(`Signer ${account.address} | funder ${funder} | signature type ${signatureType} (${SIG_NAMES[signatureType] ?? "custom"})`);

        // Dedicated RPC keep-alive helps Polygon signing stay warm.
        const walletClient = createWalletClient({
            account,
            chain: polygon,
            transport: http(undefined, { batch: true, retryCount: 1, timeout: 8_000 }),
        });
        this.walletClient = walletClient; // the fast order path signs its own headers
        const base = new ClobClient({ host: this.cfg.clobHost, chain: Chain.POLYGON, signer: walletClient });
        const creds = await base.createOrDeriveApiKey();
        if (!creds?.key) throw new Error("Could not create/derive CLOB API credentials - check POLYMARKET_PRIVATE_KEY");
        this.creds = creds;
        this._hmacKey = decodePolySecret(creds.secret);
        this._l2Address = account.address;
        this._orderUrl = `${this.cfg.clobHost}/order`;
        this.log.info(`CLOB API key ready: ${creds.key}`);
        if (proxyUrl) this.log.info(`HTTP via proxy ${proxyLabel}`);

        try {
            const undici = await import("undici");
            const agentOpts = {
                keepAliveTimeout: 30_000,
                keepAliveMaxTimeout: 60_000,
                // Buys fire in parallel across targets; 2 sockets made a burst
                // of FAKs queue behind each other (and the /ok keep-alive).
                connections: 4,
                pipelining: 1,
                connect: { timeout: 3_000 },
            };
            this._clobDispatcher = proxyUrl
                ? new undici.ProxyAgent({ ...agentOpts, uri: proxyUrl })
                : new undici.Agent(agentOpts);
            this._clobFetch = (url, opts) => undici.fetch(url, { ...opts, dispatcher: this._clobDispatcher });
        } catch { /* Node fetch fallback */ }

        this.client = new ClobClient({
            host: this.cfg.clobHost,
            chain: Chain.POLYGON,
            signer: walletClient,
            creds,
            signatureType,
            funderAddress: funder,
            throwOnError: true,
        });

        // Warm CLOB order-version cache so the first live order skips that RTT.
        // resolveVersion is private in the client's typings but safe to call.
        try { await /** @type {any} */ (this.client).resolveVersion(); } catch { /* non-fatal */ }

        // Dedicated keep-alive pool for FAK POST only. Meta/confirm use the
        // client's axios and must not steal this socket.
        this._keepAlive = setInterval(() => {
            this._clobFetch(`${this.cfg.clobHost}/ok`, { signal: AbortSignal.timeout(3_000) })
                .then((r) => r.text())
                .catch(() => { /* the next order will just reconnect */ });
        }, 2_000);
        if (typeof this._keepAlive.unref === "function") this._keepAlive.unref();

        this.prefetchActiveWindows().catch(() => {});
        this._prefetchTimer = setInterval(() => {
            this.prefetchActiveWindows().catch(() => {});
        }, 20_000);
        if (typeof this._prefetchTimer.unref === "function") this._prefetchTimer.unref();

        // Keep CLOB collateral cache in sync with deposits so a FAK is not
        // delayed/killed against a stale $0.xx balance.
        this._cashTimer = setInterval(() => {
            this.cashUsd({ refresh: true }).catch(() => {});
        }, 15_000);
        if (typeof this._cashTimer.unref === "function") this._cashTimer.unref();

        if (!this.cfg.dryRun) {
            try {
                const usd = await this.cashUsd();
                if (usd != null) this.log.info(`USDC balance: $${usd.toFixed(2)}`);
            } catch (e) {
                this.log.warn(`Balance check failed (continuing): ${e.message}`);
            }
        }
    }

    /**
     * Live USDC collateral. Off the order path (Telegram). Refreshes the CLOB
     * cache first so the number is post-fill, not the last cached snapshot.
     */
    async cashUsd({ refresh = true } = {}) {
        if (!refresh && this._lastCashUsd != null) return this._lastCashUsd;
        if (!this.client) return this._lastCashUsd ?? null;
        try {
            const usd = await Promise.race([
                this._fetchCashUsd(refresh),
                new Promise((_, rej) => setTimeout(() => rej(new Error("cash timeout")), 6_000)),
            ]);
            if (usd != null) this._lastCashUsd = usd;
            return usd;
        } catch {
            return this._lastCashUsd ?? null;
        }
    }

    async _fetchCashUsd(refresh = true) {
        if (refresh) {
            try {
                await this.client.updateBalanceAllowance({ asset_type: AssetType.COLLATERAL });
            } catch { /* still try the cached read */ }
        }
        const bal = await this.client.getBalanceAllowance({ asset_type: AssetType.COLLATERAL });
        const usd = Number(bal?.balance) / 1e6;
        return Number.isFinite(usd) ? usd : null;
    }

    /**
     * Fire-and-forget: pull tick/negRisk/fee into caches before we need to trade.
     * Call this the instant a target fill is seen.
     */
    warm(tokenId, conditionId) {
        if (!tokenId || !this.client) return;
        if (conditionId) this.condIds.set(tokenId, conditionId);
        this._ensureMeta(tokenId).catch(() => {});
        // Book/user sockets are not required to POST the copy — subscribe after.
        setImmediate(() => {
            if (conditionId) this.userFeed?.watchMarket(conditionId);
            this.priceFeed?.watch(tokenId);
        });
    }

    _ensureMeta(tokenId) {
        const hit = this.metaCache.get(tokenId);
        if (hit) return Promise.resolve(hit);
        let p = this._warming.get(tokenId);
        if (p) return p;
        p = this._loadMeta(tokenId).finally(() => {
            if (this._warming.get(tokenId) === p) this._warming.delete(tokenId);
        });
        this._warming.set(tokenId, p);
        return p;
    }

    async _meta(tokenId) {
        return this._ensureMeta(tokenId);
    }

    async _loadMeta(tokenId) {
        const cached = this.metaCache.get(tokenId);
        if (cached) return cached;

        const conditionId = this.condIds.get(tokenId);
        if (conditionId) {
            try {
                await this.client.getClobMarketInfo(conditionId);
                const meta = {
                    tickSize: this._tickKey(this.client.tickSizes?.[tokenId] || await this.client.getTickSize(tokenId)),
                    negRisk: tokenId in (this.client.negRisk || {})
                        ? this.client.negRisk[tokenId]
                        : await this.client.getNegRisk(tokenId),
                };
                this.metaCache.set(tokenId, meta);
                this._primeClientMeta(tokenId, meta, conditionId);
                this._cacheSiblings(tokenId);
                return meta;
            } catch { /* fall through */ }
        }

        const liveTick = this.priceFeed?.get(tokenId)?.tickSize;
        const [tickSize, negRisk] = await Promise.all([
            liveTick ? Promise.resolve(liveTick) : this.client.getTickSize(tokenId),
            this.client.getNegRisk(tokenId),
            this.client.getFeeExponent(tokenId).catch(() => 0),
        ]);
        const meta = { tickSize: this._tickKey(tickSize), negRisk };
        this.metaCache.set(tokenId, meta);
        this._primeClientMeta(tokenId, meta, conditionId);
        this._cacheSiblings(tokenId);
        return meta;
    }

    _tickKey(tick) {
        const raw = String(tick ?? "").trim();
        if (raw && raw in { "0.1": 1, "0.01": 1, "0.005": 1, "0.0025": 1, "0.001": 1, "0.0001": 1 }) {
            return raw;
        }
        const n = Number(tick);
        if (!Number.isFinite(n) || n <= 0) return "0.01";
        if (n <= 0.0001) return "0.0001";
        if (n <= 0.001) return "0.001";
        if (n <= 0.0025) return "0.0025";
        if (n <= 0.005) return "0.005";
        if (n <= 0.01) return "0.01";
        return "0.1";
    }

    /** Cached tick/negRisk only — never waits on CLOB. */
    _hotMeta(tokenId) {
        const cached = this.metaCache.get(tokenId);
        if (cached) return cached;
        const live = this.priceFeed?.get(tokenId)?.tickSize;
        const tick = live || this.client?.tickSizes?.[tokenId] || "0.01";
        const known = this.client?.negRisk && Object.prototype.hasOwnProperty.call(this.client.negRisk, tokenId);
        return {
            tickSize: this._tickKey(tick),
            negRisk: known ? this.client.negRisk[tokenId] : false,
        };
    }

    /** @returns {any} */
    _clob() {
        return this.client;
    }

    _primeClientMeta(tokenId, meta, conditionId) {
        const clob = this._clob();
        if (!clob || !tokenId || !meta) return;
        const tick = this._tickKey(meta.tickSize);
        clob.tickSizes[tokenId] = tick;
        clob.negRisk[tokenId] = !!meta.negRisk;
        if (!(tokenId in clob.feeInfos)) {
            clob.feeInfos[tokenId] = { rate: 0, exponent: 0 };
        }
        if (conditionId) clob.tokenConditionMap[tokenId] = conditionId;
    }

    _cacheSiblings(tokenId) {
        const clob = this._clob();
        const cond = clob?.tokenConditionMap?.[tokenId];
        if (!cond) return;
        // Same market, same exchange domain: siblings inherit the order version.
        const orderVersion = this.metaCache.get(tokenId)?.orderVersion;
        for (const [id, mapped] of Object.entries(clob.tokenConditionMap || {})) {
            if (mapped !== cond || this.metaCache.has(id)) continue;
            const meta = {
                tickSize: this._tickKey(clob.tickSizes[id] || "0.01"),
                negRisk: !!clob.negRisk[id],
                orderVersion,
            };
            this.metaCache.set(id, meta);
            this._primeClientMeta(id, meta, cond);
        }
    }

    /**
     * Sign without createMarketOrder() — that path always GET /markets-by-token
     * + /clob-markets for unknown tokens (~80–150ms) before the FAK POST.
     */
    async _signMarketOrder(tokenId, side, amount, price, tick, negRisk, orderVersion) {
        const clob = this._clob();
        const version = orderVersion ?? clob.cachedVersion ?? await clob.resolveVersion();
        // exchangeV3 is one contract for all markets: negRisk never applies.
        if (version === 3) negRisk = false;
        /** @type {any} */
        const orderToSign = {
            tokenID: tokenId,
            side,
            amount,
            price,
            orderType: OrderType.FAK,
        };
        if (version === 1) {
            orderToSign.feeRateBps = clob.feeRates[tokenId] ?? 0;
        }
        return clob.orderBuilder.buildMarketOrder(
            orderToSign,
            { tickSize: this._tickKey(tick), negRisk: !!negRisk },
            version,
        );
    }

    /**
     * Sign a share-sized BUY at a limit price, posted as FAK: the exchange
     * fills up to `size` shares at `price` or better and kills the rest. A
     * market order cannot do this, because it is sized in USD and buys more
     * shares whenever the book is cheaper than the limit.
     */
    async _signLimitFak(tokenId, size, price, tick, negRisk, orderVersion) {
        const clob = this._clob();
        const version = orderVersion ?? clob.cachedVersion ?? await clob.resolveVersion();
        if (version === 3) negRisk = false;
        /** @type {any} */
        const orderToSign = { tokenID: tokenId, side: Side.BUY, price, size };
        if (version === 1) {
            orderToSign.feeRateBps = clob.feeRates[tokenId] ?? 0;
        }
        return clob.orderBuilder.buildOrder(
            orderToSign,
            { tickSize: this._tickKey(tick), negRisk: !!negRisk },
            version,
        );
    }

    /**
     * Current + next 5m/15m crypto windows from Gamma, so the first copy of a
     * new candle is sign+POST with no CLOB metadata RTT.
     */
    async prefetchActiveWindows() {
        const assets = ["btc", "eth", "sol", "xrp", "doge", "hype"];
        const now = Math.floor(Date.now() / 1000);
        const slugs = [];
        for (const mins of [5, 15]) {
            const step = mins * 60;
            const cur = now - (now % step);
            for (const a of assets) {
                slugs.push(`${a}-updown-${mins}m-${cur}`);
                slugs.push(`${a}-updown-${mins}m-${cur + step}`);
            }
        }
        let n = 0;
        const chunk = 8;
        for (let i = 0; i < slugs.length; i += chunk) {
            const got = await Promise.all(slugs.slice(i, i + chunk).map((slug) => this._prefetchSlug(slug)));
            n += got.reduce((a, b) => a + b, 0);
        }
        if (n > 0) this.log.info(`Prefetched ${n} new crypto-window token(s) for FAK`);
    }

    async _prefetchSlug(slug) {
        try {
            const res = await fetch(`https://gamma-api.polymarket.com/markets?slug=${encodeURIComponent(slug)}`, {
                signal: AbortSignal.timeout(4_000),
            });
            if (!res.ok) return 0;
            const rows = await res.json();
            const row = Array.isArray(rows) ? rows[0] : rows;
            if (!row) return 0;
            let tokens = row.clobTokenIds || row.clob_token_ids;
            if (typeof tokens === "string") tokens = JSON.parse(tokens);
            if (!Array.isArray(tokens)) return 0;
            const meta = {
                tickSize: this._tickKey(row.orderPriceMinTickSize || 0.01),
                negRisk: Boolean(row.negRisk),
                // Protocol V2 markets (gamma/book "version":"v2") sign with the
                // exchangeV3 domain; CTF markets stay on the global /version.
                orderVersion: row.version === "v2" ? 3 : undefined,
            };
            const cond = row.conditionId || row.condition_id || "";
            let n = 0;
            for (const tokenId of tokens) {
                if (!tokenId) continue;
                const fresh = !this.metaCache.has(tokenId);
                this.metaCache.set(tokenId, meta);
                if (cond) this.condIds.set(tokenId, cond);
                this._primeClientMeta(tokenId, meta, cond);
                if (fresh) n++;
            }
            return n;
        } catch {
            return 0;
        }
    }

    _clampPrice(price, tickSize) {
        const tick = Number(tickSize);
        return Math.min(1 - tick, Math.max(tick, price));
    }

    /**
     * Copy a target BUY.
     *
     * @param refPrice the price the target itself paid. Passive mode never pays
     *   more than this; worstPrice (the MAX_SLIPPAGE_CENTS cap) is only used by
     *   the legacy aggressive path and by the optional post-timeout fallback.
     */
    async buy(tokenId, usdAmount, worstPrice, refPrice) {
        this.lastOrderNote = "";
        const usd = Math.floor(usdAmount * 100) / 100;
        if (this.cfg.passiveMode && refPrice > 0) {
            return this._passive(tokenId, Side.BUY, usd, refPrice, worstPrice);
        }
        return this._aggressive(tokenId, Side.BUY, usd, worstPrice, null, refPrice);
    }

    /**
     * Copy a target BUY sized in shares (SIZE_MODE=shares): buy up to `shares`
     * at no worse than worstPrice. A thin book fills what it has and the rest
     * is killed, e.g. 70 of 100 wanted shares.
     */
    async buyShares(tokenId, shares, worstPrice, refPrice) {
        this.lastOrderNote = "";
        const size = Math.floor(shares * 100) / 100;
        if (size <= 0) {
            this.lastOrderNote = "buy size rounds to 0 shares";
            return null;
        }
        if (this.cfg.passiveMode && refPrice > 0) {
            return this._passive(tokenId, Side.BUY, size, refPrice, worstPrice, true);
        }
        return this._aggressive(tokenId, Side.BUY, size, worstPrice, null, refPrice, true);
    }

    /**
     * Copy a target SELL.
     * @param refPrice the price the target sold at; passive mode never sells below it.
     */
    async sell(tokenId, shares, worstPrice, refPrice) {
        this.lastOrderNote = "";
        const size = Math.floor(shares * 100) / 100;
        if (size <= 0) {
            this.lastOrderNote = "sell size rounds to 0";
            return null;
        }
        if (this.cfg.passiveMode && refPrice > 0) {
            return this._passive(tokenId, Side.SELL, size, refPrice, worstPrice);
        }
        return this._aggressive(tokenId, Side.SELL, size, worstPrice, null, refPrice);
    }

    /**
     * Passive-first execution.
     *
     * BUY:  cross only when the ask is already <= the target's price (we can
     *       never pay more than the target did); otherwise rest a post-only bid
     *       at that price and work it.
     * SELL: mirror image against the bid.
     */
    async _passive(tokenId, side, amount, refPrice, worstPrice, byShares = false) {
        const isBuy = side === Side.BUY;
        const meta = this.cfg.dryRun ? { tickSize: "0.01", negRisk: false } : await this._meta(tokenId);
        const tick = Number(this.priceFeed?.get(tokenId)?.tickSize || meta.tickSize);
        // Two roundings of the target's price, because they serve opposite ends:
        //  restLimit - conservative (down for a buy), so a resting order never
        //              bids above what the target paid.
        //  takeLimit - toward the market (up for a buy), because the target's
        //              price is an AVERAGE and often sits between ticks: a 39.9c
        //              average means they filled at 39c and 40c, so refusing to
        //              pay 40c loses the trade over 0.1c.
        const restLimit = this._clampPrice(this._roundToTick(refPrice, tick, isBuy), meta.tickSize);
        const takeLimit = this._clampPrice(this._roundToTick(refPrice, tick, !isBuy), meta.tickSize);
        const limit = restLimit;

        const book = this.priceFeed?.get(tokenId);
        const quote = isBuy ? book?.bestAsk : book?.bestBid;
        const marketable = quote != null && (isBuy ? quote <= takeLimit : quote >= takeLimit);

        // Book is already at our price or better: take it now, capped at the
        // target's price. This is the "immediate execution" path.
        if (marketable) {
            this.log.info(
                `Passive ${side}: book ${fmt.cents(quote)}c is at/through target ${fmt.cents(takeLimit)}c - taking now`
            );
            const fill = await this._aggressive(tokenId, side, amount, takeLimit, meta, undefined, byShares);
            if (fill) return fill;
            // Race lost (book moved between the WS tick and our POST) - rest instead.
        }

        // Otherwise rest inside the spread, one tick better than the touch when
        // that is still no worse than the target's price.
        let restPrice = limit;
        const touch = isBuy ? book?.bestBid : book?.bestAsk;
        if (touch != null) {
            const joined = isBuy ? Math.min(limit, touch + tick) : Math.max(limit, touch - tick);
            if (isBuy ? joined <= limit : joined >= limit) restPrice = joined;
        }
        restPrice = this._clampPrice(this._roundToTick(restPrice, tick, isBuy), meta.tickSize);

        // `amount` is USD for a USD-sized buy, shares otherwise.
        const size = isBuy && !byShares ? this._sizeForUsd(amount, restPrice) : amount;
        if (size <= 0) {
            this.log.warn(`Passive ${side} skipped: size rounds to 0 at ${fmt.cents(restPrice)}c`);
            return null;
        }

        // Too small to rest: take it at the target's price instead. We still
        // never pay worse than the target did - we just cannot be the maker.
        const canRest = size >= MIN_LIMIT_SHARES;

        let fill;
        if (this.cfg.dryRun) {
            // A resting order's fill depends on queue position, which a book
            // snapshot cannot tell us. Booking it as filled would invent
            // profit, so dry run treats it as unfilled and goes to the fallback.
            this.log.info(`Passive ${side} (dry run): resting fills are not simulated - treating as unfilled`);
            fill = null;
        } else if (canRest) {
            fill = await this._restAndWork(tokenId, side, size, restPrice, meta, byShares);
        } else {
            this.log.info(
                `Passive ${side}: ${fmt.shares(size)} shares is under the ${MIN_LIMIT_SHARES}-share resting ` +
                `minimum - taking at ${fmt.cents(takeLimit)}c instead`
            );
            fill = await this._aggressive(tokenId, side, amount, takeLimit, meta, undefined, byShares);
        }
        if (fill) return fill;

        // Nothing filled inside the window. Cross only if configured to.
        const allowFallback = this.cfg.passiveFallback === "both" ||
            (this.cfg.passiveFallback === "sell" && !isBuy);
        const why = canRest
            ? `unfilled at ${fmt.cents(restPrice)}c after ${this.cfg.passiveWaitMs}ms`
            : `could not fill at the target's ${fmt.cents(takeLimit)}c`;
        if (!allowFallback) {
            this.log.info(`Passive ${side} ${why} - skipping (PASSIVE_FALLBACK=${this.cfg.passiveFallback})`);
            return null;
        }
        this.log.info(`Passive ${side} ${why} - falling back to aggressive up to ${fmt.cents(worstPrice)}c`);
        return this._aggressive(tokenId, side, amount, worstPrice, meta, undefined, byShares);
    }

    /**
     * Post a post-only maker order and work it for cfg.passiveWaitMs, then
     * cancel whatever is left. Returns the portion that actually filled.
     */
    async _restAndWork(tokenId, side, size, price, meta, byShares = false) {
        let resp;
        try {
            // Protocol V2 markets take the asset as positionID, which routes the
            // client to exchangeV3 signing; CTF markets keep the tokenID path.
            /** @type {import("@polymarket/clob-client-v2").UserOrderV1 | import("@polymarket/clob-client-v2").UserOrderV2} */
            const order = meta.orderVersion === 3
                ? { positionID: tokenId, side, price, size }
                : { tokenID: tokenId, side, price, size };
            resp = await this.client.createAndPostOrder(
                order,
                { tickSize: meta.tickSize, negRisk: meta.negRisk },
                OrderType.GTC,
                true, // postOnly: reject rather than cross, so we are always the maker
            );
        } catch (e) {
            if (this._isCrossingReject(e)) {
                // Book moved onto our price - that means we can take at it.
                this.log.info(`Post-only ${side} would cross at ${fmt.cents(price)}c - taking instead`);
                return this._aggressive(tokenId, side, side === Side.BUY && !byShares ? size * price : size, price, meta, undefined, byShares);
            }
            if (this._isTooSmall(e)) {
                // Market-specific minimum above our constant - take instead.
                this.log.info(`Resting ${side} rejected as too small (${e.message}) - taking at ${fmt.cents(price)}c`);
                return this._aggressive(tokenId, side, side === Side.BUY && !byShares ? size * price : size, price, meta, undefined, byShares);
            }
            // Any other rejection is a rejection, not a crash: log it plainly and
            // let _passive decide whether to fall back.
            this.log.warn(`Resting ${side} ${fmt.shares(size)} @ ${fmt.cents(price)}c rejected: ${e.message}`);
            return null;
        }
        if (!resp || resp.success === false || resp.errorMsg) {
            this.log.warn(`Passive ${side} rejected: ${resp?.errorMsg || "unknown error"}`);
            return null;
        }

        const orderId = resp.orderID;
        this.openOrders.add(orderId);
        this.log.info(`Resting ${side} ${fmt.shares(size)} @ ${fmt.cents(price)}c (order ${orderId})`);

        try {
            const matched = await this._awaitFill(orderId, size, this.cfg.passiveWaitMs);
            return this._fillFromMatched(side, matched, price, orderId);
        } finally {
            this.openOrders.delete(orderId);
            this.userFeed?.forget(orderId);
        }
    }

    /**
     * Wait for a resting order to fill: the user socket reports it the moment
     * it happens, and a REST poll backstops the socket. Cancels the remainder
     * on timeout and re-reads the final matched size.
     */
    async _awaitFill(orderId, size, waitMs) {
        const deadline = Date.now() + waitMs;
        let matched = 0;

        while (Date.now() < deadline) {
            const slice = Math.min(this.cfg.passivePollMs, deadline - Date.now());
            const evt = this.userFeed
                ? await this.userFeed.waitFor(orderId, slice, matched)
                : await new Promise((r) => setTimeout(() => r(null), slice));

            if (evt) {
                matched = Math.max(matched, evt.sizeMatched);
                if (matched >= size - 1e-9 || evt.terminal) return matched;
            }

            const polled = await this._pollMatched(orderId);
            if (polled != null) {
                matched = Math.max(matched, polled.sizeMatched);
                if (matched >= size - 1e-9 || polled.terminal) return matched;
            }
        }

        // Out of time: pull the order, then take one last look for a fill that
        // landed while the cancel was in flight.
        await this._cancel(orderId);
        const final = await this._pollMatched(orderId);
        if (final != null) matched = Math.max(matched, final.sizeMatched);
        const live = this.userFeed?.get(orderId);
        if (live) matched = Math.max(matched, live.sizeMatched);
        return matched;
    }

    async _pollMatched(orderId) {
        try {
            const o = await this.client.getOrder(orderId);
            if (!o) return null;
            const status = String(o.status || "").toUpperCase();
            return {
                sizeMatched: Number(o.size_matched) || 0,
                terminal: status === "MATCHED" || status === "CANCELED" || status === "CANCELLED",
            };
        } catch {
            // Order not queryable (already gone). The socket is authoritative here.
            return null;
        }
    }

    async _cancel(orderId) {
        try {
            await this.client.cancelOrder({ orderID: orderId });
        } catch (e) {
            // Already filled or already gone - nothing to undo.
            this.log.info(`Cancel ${orderId}: ${e.message}`);
        }
    }

    _fillFromMatched(side, matchedShares, price, orderId) {
        const shares = Math.max(0, Number(matchedShares) || 0);
        if (shares <= 0) return null;
        const usd = shares * price;
        this.log.info(
            `Fill ${side} order ${orderId}: ${fmt.shares(shares)} shares / $${fmt.usd(usd)} @ ${fmt.cents(price)}c (maker)`
        );
        return { shares, usd, priceAvg: price };
    }

    stop() {
        clearInterval(this._keepAlive);
        clearInterval(this._prefetchTimer);
        clearInterval(this._cashTimer);
        try { this._clobDispatcher?.close?.(); } catch { /* ignore */ }
    }

    /** Cancel every order we still have resting (shutdown path). */
    async cancelOpen() {
        const ids = [...this.openOrders];
        if (!ids.length) return;
        this.log.info(`Cancelling ${ids.length} resting order(s)`);
        try {
            await this.client.cancelOrders(ids);
        } catch {
            await Promise.all(ids.map((id) => this._cancel(id)));
        }
        this.openOrders.clear();
    }

    _sizeForUsd(usd, price) {
        if (!(price > 0)) return 0;
        // Size rounds to 2dp on every tick size.
        let size = Math.floor((usd / price) * 100) / 100;
        // ...but rounding down must not drop the order under the $1 minimum,
        // so step up to the next 0.01 of size when it does.
        if (size * price < MIN_ORDER_USD) size = Math.ceil((MIN_ORDER_USD / price) * 100) / 100;
        return size;
    }

    /**
     * Size and limit for a share-sized FAK buy. The CLOB rejects a marketable
     * BUY whose USD side (shares x price) has more than 2 decimals, so the
     * size is rounded down to a whole-cent cost. At a 1c-tick price that is
     * whole shares at most, but a fine-tick price like 54.37c needs 100-share
     * steps; then a limit rounded down to 0.1c / 1c is tried too, and the
     * highest limit that keeps >= 90% of the best size wins. Never below the
     * $1 order minimum. Returns { size, price }.
     */
    _shareBuyOrder(shares, price, tickSize) {
        const tick = Number(tickSize) > 0 ? Number(tickSize) : 0.01;
        const want = Math.floor(shares * 100 + 1e-6); // in 1/100 shares
        const gcd = (a, b) => (b ? gcd(b, a % b) : a);
        const sizeAt = (p) => {
            const P = Math.round(p * 10_000); // in 1/10000 $
            const step = 10_000 / gcd(P, 10_000);
            return { P, step, s: Math.floor(want / step) * step };
        };
        const base = this._roundToTick(price, tick, true);
        const prices = [base];
        for (const grid of [0.001, 0.01]) {
            const ratio = grid / tick;
            if (grid > tick && Math.abs(ratio - Math.round(ratio)) < 1e-9) {
                const p = Number((Math.floor(base / grid + 1e-9) * grid).toFixed(6));
                if (p >= tick && !prices.includes(p)) prices.push(p);
            }
        }
        const opts = prices.map((p) => ({ p, ...sizeAt(p) }));
        const best = Math.max(...opts.map((o) => o.s));
        const minUsd = MIN_ORDER_USD * 1e6;
        let pick = opts.find((o) => o.s > 0 && o.s >= 0.9 * best && o.s * o.P >= minUsd);
        if (!pick) {
            // Under $1 at every candidate: bump to the $1 minimum at the
            // candidate where that overshoots the wanted size least.
            pick = opts
                .map((o) => ({ ...o, s: Math.ceil(minUsd / o.P / o.step) * o.step }))
                .sort((a, b) => a.s - b.s || b.p - a.p)[0];
        }
        return { size: pick.s / 100, price: pick.p };
    }

    _roundToTick(price, tick, roundDown) {
        if (!(tick > 0)) return price;
        const steps = roundDown ? Math.floor(price / tick + 1e-9) : Math.ceil(price / tick - 1e-9);
        return Number((steps * tick).toFixed(6));
    }

    _isTooSmall(e) {
        const m = String(e?.message || "").toLowerCase();
        return m.includes("lower than the minimum") || m.includes("size") && m.includes("minimum");
    }

    _isCrossingReject(e) {
        const m = String(e?.message || "").toLowerCase();
        // Live wording: "invalid post-only order: order crosses book".
        return m.includes("post-only") || m.includes("post only") || m.includes("postonly") ||
            m.includes("cross") || m.includes("would match");
    }

    /** The original FAK path: sweep the book up to worstPrice. */
    async _aggressive(tokenId, side, amount, worstPrice, warmMeta, refPrice, byShares = false) {
        const isBuy = side === Side.BUY;

        // No local pre-check. A WS book snapshot is milliseconds stale on fast
        // markets, and declining on it loses trades the exchange would have
        // filled. The FAK limit already caps what we can pay, so post and let
        // the exchange decide; a genuine miss comes back as "no orders found
        // to match", which costs one round-trip and nothing else.

        if (this.cfg.dryRun) return this._dryRunFak(tokenId, isBuy, amount, worstPrice, byShares);
        // Never await CLOB meta on the first POST. Prefetch / a prior fill
        // already seeded tick+negRisk; otherwise assume 0.01 / not neg-risk
        // (crypto up/down). A reject retries once with a live fetch.
        const meta = warmMeta || this._hotMeta(tokenId);
        this._ensureMeta(tokenId).catch(() => {});
        let posted = await this._postSignedFak(tokenId, side, amount, worstPrice, meta, refPrice, byShares);
        if (posted.fail && this._isVersionMismatch(posted.error)) {
            // Wrong exchange domain for this market: flip between the global
            // version and exchangeV3 (v2-book markets), remember what worked.
            const flipped = { ...meta, orderVersion: meta.orderVersion === 3 ? undefined : 3 };
            this.log.warn(`Order version mismatch on ${tokenId.slice(0, 10)}.. - retrying as ${flipped.orderVersion ?? "global"}`);
            posted = await this._postSignedFak(tokenId, side, amount, worstPrice, flipped, refPrice, byShares);
            if (!posted.fail) this.metaCache.set(tokenId, flipped);
        } else if (posted.fail && this._isMetaReject(posted.error) && !warmMeta) {
            const fetched = await this._meta(tokenId);
            if (fetched.tickSize !== meta.tickSize || !!fetched.negRisk !== !!meta.negRisk) {
                posted = await this._postSignedFak(tokenId, side, amount, worstPrice,
                    { ...fetched, orderVersion: fetched.orderVersion ?? meta.orderVersion }, refPrice, byShares);
            }
        }
        if (posted.fill) return posted.fill;
        if (posted.noMatch) {
            this.lastOrderNote = `no liquidity within ${fmt.cents(posted.price)}c limit`;
            this.log.warn(`${isBuy ? "Buy" : "Sell"} killed: ${this.lastOrderNote}`);
            return null;
        }
        this.lastOrderNote = posted.error?.message || "order rejected";
        this.log.warn(`${isBuy ? "Buy" : "Sell"} rejected: ${this.lastOrderNote}`);
        return null;
    }

    /**
     * Dry-run FAK: walk the live CLOB book up to the limit, the way the
     * exchange would match it. Filling at the limit price instead booked every
     * buy at the worst allowed price (99.9c with a wide slippage setting).
     */
    async _dryRunFak(tokenId, isBuy, amount, worstPrice, byShares = false) {
        let book;
        let sched = null;
        let feeError = null;
        try {
            [book, sched] = await Promise.all([
                fetchBook(this.cfg.clobHost, tokenId),
                this.feeSchedules
                    ? this.feeSchedules.get(tokenId).catch((e) => { feeError = e.message; return null; })
                    : null,
            ]);
        } catch (e) {
            this.lastOrderNote = `dry run: order book unavailable (${e.message})`;
            return null;
        }
        if (feeError) this.log.warn(`Dry run: fee schedule for ${tokenId.slice(0, 10)}.. unavailable (${feeError}), no fee charged`);
        if (isBuy && byShares) {
            const o = this._shareBuyOrder(amount, worstPrice, this.priceFeed?.get(tokenId)?.tickSize);
            if (o.size !== amount || o.price !== worstPrice) {
                this.log.info(`Dry-run buy: ${fmt.shares(amount)} sh <= ${fmt.cents(worstPrice)}c sent as ${fmt.shares(o.size)} sh <= ${fmt.cents(o.price)}c (whole-cent cost)`);
            }
            amount = o.size;
            worstPrice = o.price;
        }
        const fill = !isBuy ? walkSell(book, amount, worstPrice)
            : byShares ? walkBuyShares(book, amount, worstPrice) : walkBuy(book, amount, worstPrice);
        if (!(fill.shares > 0)) {
            const best = fill.bestPrice != null ? `${fmt.cents(fill.bestPrice)}c` : "empty book";
            this.lastOrderNote = `no liquidity within ${fmt.cents(worstPrice)}c limit (best ${best}, dry run)`;
            return null;
        }
        if (fill.partial) {
            this.log.info(
                `Dry-run ${isBuy ? "buy" : "sell"} partial: ${isBuy && !byShares ? `$${fmt.usd(fill.usd)} of $${fmt.usd(amount)}` : `${fmt.shares(fill.shares)} of ${fmt.shares(amount)} shares`} ` +
                `within ${fmt.cents(worstPrice)}c`
            );
        }
        // Taker fee as the exchange takes it: a buy receives fewer shares, a
        // sell receives less USDC. shares/usd below are what we really end up
        // with; gross* is the market fill before the fee.
        const fee = takerFee(isBuy ? "BUY" : "SELL", fill.walk, sched);
        const shares = isBuy ? Math.max(0, fill.shares - fee.shares) : fill.shares;
        const usd = isBuy ? fill.usd : Math.max(0, fill.usd - fee.usd);
        const at = Date.now();
        return {
            shares,
            usd,
            priceAvg: shares > 0 ? usd / shares : fill.priceAvg,
            grossShares: fill.shares,
            grossUsd: fill.usd,
            fee: { mode: "polymarket", usd: fee.usd, shares: fee.shares, rate: fee.rate, exponent: fee.exponent, error: feeError },
            status: "matched",
            dryRun: true,
            partial: fill.partial,
            walk: fill.walk,
            book, // the real book this fill walked, for the execution log
            repliedAt: at,
            filledAt: at,
        };
    }

    async _postSignedFak(tokenId, side, amount, worstPrice, meta, refPrice, byShares = false) {
        this._primeClientMeta(tokenId, meta, this.condIds.get(tokenId));
        const tick = this.priceFeed?.get(tokenId)?.tickSize || meta.tickSize;
        let price = this._clampPrice(worstPrice, tick);
        try {
            const t0 = Date.now();
            let signed;
            let requested = amount;
            if (side === Side.BUY && byShares) {
                const o = this._shareBuyOrder(amount, price, tick);
                if (o.size !== amount || o.price !== price) {
                    this.log.info(`Buy ${fmt.shares(amount)} sh <= ${fmt.cents(price)}c sent as ${fmt.shares(o.size)} sh <= ${fmt.cents(o.price)}c (whole-cent cost)`);
                }
                price = o.price;
                signed = await this._signLimitFak(tokenId, o.size, price, tick, meta.negRisk, meta.orderVersion);
                requested = o.size * price; // USD fallback if the reply omits amounts
            } else {
                signed = await this._signMarketOrder(tokenId, side, amount, price, tick, meta.negRisk, meta.orderVersion);
            }
            const signedAt = Date.now();
            const resp = await this._postFast(signed, OrderType.FAK);
            const fill = this._parseFill(resp, side, requested, price, refPrice);
            if (fill) {
                fill.signMs = signedAt - t0;
                fill.postMs = Date.now() - signedAt;
            }
            return { fill, price };
        } catch (e) {
            if (this._isNoMatch(e)) return { noMatch: true, price, error: e };
            return { fail: true, price, error: e };
        }
    }

    _isMetaReject(e) {
        const m = String(e?.message || "").toLowerCase();
        return m.includes("tick") || m.includes("invalid price") || m.includes("neg risk")
            || m.includes("signature") || m.includes("order hash") || m.includes("order version")
            || m.includes("exchange");
    }

    /** NEX rejects an order signed for the wrong exchange domain with this literal. */
    _isVersionMismatch(e) {
        const m = String(e?.message || "").toLowerCase();
        return m.includes("order_version_mismatch") || m.includes("order version");
    }

    /**
     * Off the order path. Polls CLOB trades until a delayed/live FAK has a
     * real match price, or times out and returns the preliminary fill.
     */
    async confirmFill(fill, side, timeoutMs = 8_000) {
        const repliedAt = fill?.repliedAt || Date.now();
        if (!fill || this.cfg.dryRun || !this.client) {
            return { ...fill, confirmed: true, confirmedAt: repliedAt, filledAt: repliedAt };
        }
        const status = String(fill.status || "").toLowerCase();
        const needsPrice = status === "delayed" || status === "live";
        const needsTx = !fill.txHash;
        if (!needsPrice && !needsTx) {
            return { ...fill, confirmed: true, confirmedAt: repliedAt, filledAt: fill.filledAt || repliedAt };
        }

        const deadline = Date.now() + timeoutMs;
        let last = null;
        while (Date.now() <= deadline) {
            last = await this._confirmedFromExchange(fill, side);
            if (last?.txHash && (!needsPrice || last.confirmed)) {
                return this._mergeConfirmed(fill, last, repliedAt);
            }
            if (!needsPrice && last?.txHash) {
                return this._mergeConfirmed(fill, last, repliedAt);
            }
            await new Promise((r) => setTimeout(r, 250));
        }
        return this._mergeConfirmed(fill, last, repliedAt, !needsPrice || Boolean(last?.confirmed));
    }

    _mergeConfirmed(fill, last, repliedAt, confirmed = true) {
        const tradeAt = last?.filledAt;
        const filledAt = Number.isFinite(tradeAt) && tradeAt >= (fill?.repliedAt || repliedAt || 0)
            ? tradeAt
            : (fill?.repliedAt || repliedAt);
        return {
            ...fill,
            ...last,
            confirmed,
            confirmedAt: Date.now(),
            repliedAt: fill?.repliedAt || repliedAt,
            filledAt,
        };
    }

    async _confirmedFromExchange(fill, side) {
        const ids = [...(fill.tradeIDs || [])];
        if (fill.orderID && !ids.length) {
            try {
                const o = await this.client.getOrder(fill.orderID);
                if (Array.isArray(o?.associate_trades)) ids.push(...o.associate_trades);
            } catch { /* try trades below */ }
        }
        if (!ids.length) return null;

        const pages = await Promise.all(
            ids.map((id) => this.client.getTrades({ id }, true).catch(() => []))
        );
        const trades = pages.flat().filter((t) => {
            const st = String(t?.status || "").toUpperCase();
            return t && (st === "MATCHED" || st === "CONFIRMED" || st === "MINED");
        });
        if (!trades.length) return null;

        let shares = 0;
        let usd = 0;
        let filledAt = NaN;
        let txHash = fill.txHash || "";
        const walk = []; // [price, shares] per matched trade
        for (const t of trades) {
            const size = Number(t.size) || 0;
            const price = Number(t.price) || 0;
            if (size > 0 && price > 0) {
                shares += size;
                usd += size * price;
                walk.push([price, size]);
            }
            const hash = t.transaction_hash || t.transactionHash || "";
            if (hash) txHash = hash;
            const mt = tradeTimeMs(t);
            if (Number.isFinite(mt)) filledAt = Number.isFinite(filledAt) ? Math.max(filledAt, mt) : mt;
        }
        if (!(shares > 0) || !(usd > 0)) {
            return txHash ? { txHash, confirmed: false } : null;
        }
        return {
            shares,
            usd,
            priceAvg: usd / shares,
            status: "matched",
            confirmed: true,
            filledAt: Number.isFinite(filledAt) ? filledAt : (fill.repliedAt || Date.now()),
            txHash: txHash || undefined,
            side,
            walk: walk.sort((a, b) => (side === Side.BUY ? a[0] - b[0] : b[0] - a[0])),
        };
    }

    /**
     * POST a signed order and return as soon as the exchange answers.
     *
     * The client's own postOrder() then calls resolveTransactionsHashes(),
     * which polls getTrades() every 250ms (up to 30s) purely to attach the
     * settlement transaction hash. The fill is already done by then and we
     * never read that hash - _parseFill only wants makingAmount/takingAmount -
     * so waiting for it just delays the next copy. Measured on this box: the
     * POST is ~20ms, the polling adds 150ms+.
     */
    async _postFast(signedOrder, orderType) {
        const body = JSON.stringify(
            isV2Order(signedOrder)
                ? orderToJsonV2(signedOrder, this.creds.key, orderType, false, false)
                : orderToJsonV1(signedOrder, this.creds.key, orderType, false, false)
        );
        const ts = Math.floor(Date.now() / 1000);
        const headers = {
            POLY_ADDRESS: this._l2Address,
            POLY_SIGNATURE: polyL2Hmac(this._hmacKey, ts, "POST", "/order", body),
            POLY_TIMESTAMP: `${ts}`,
            POLY_API_KEY: this.creds.key,
            POLY_PASSPHRASE: this.creds.passphrase,
            "Content-Type": "application/json",
        };
        const res = await this._clobFetch(this._orderUrl, {
            method: "POST",
            headers,
            body,
            signal: AbortSignal.timeout(10_000),
        });
        const json = await res.json().catch(() => null);
        if (!res.ok || !json) {
            throw new Error(json?.error || json?.errorMsg || `HTTP ${res.status}`);
        }
        if (json.error) throw new Error(json.error);
        return json;
    }

    _isNoMatch(e) {
        return typeof e?.message === "string" && e.message.includes("no orders found to match");
    }

    _parseFill(resp, side, requested, limitPrice, refPrice) {
        if (!resp || resp.success === false || resp.errorMsg) {
            this.lastOrderNote = resp?.errorMsg || `order rejected (status ${resp?.status || "?"})`;
            this.log.warn(`Order rejected: ${this.lastOrderNote}`);
            return null;
        }
        const making = Number(resp.makingAmount);
        const taking = Number(resp.takingAmount);
        let shares;
        let usd;
        if (side === Side.BUY) {
            usd = Number.isFinite(making) && making > 0 ? making : requested;
            shares = Number.isFinite(taking) && taking > 0 ? taking : usd / limitPrice;
        } else {
            shares = Number.isFinite(making) && making > 0 ? making : requested;
            usd = Number.isFinite(taking) && taking > 0 ? taking : shares * limitPrice;
        }
        if (shares <= 0 || usd <= 0) {
            this.lastOrderNote = `order ${resp.orderID || ""} did not fill (status ${resp.status})`;
            this.log.warn(`Order ${resp.orderID || ""} did not fill (status ${resp.status})`);
            return null;
        }
        let priceAvg = usd / shares;
        // Delayed FAK replies size the fill at the limit price, not the match.
        // Book the target's price as a placeholder; confirmFill() replaces it
        // off-path with the real match before Telegram is sent.
        const status = String(resp.status || "").toLowerCase();
        if ((status === "delayed" || status === "live") && refPrice > 0) {
            const tick = 0.01;
            const echoedLimit = side === Side.BUY
                ? priceAvg >= limitPrice - tick
                : priceAvg <= limitPrice + tick;
            const better = side === Side.BUY
                ? refPrice < priceAvg - 1e-6
                : refPrice > priceAvg + 1e-6;
            if (echoedLimit && better) {
                priceAvg = refPrice;
                if (side === Side.BUY) shares = usd / refPrice;
                else usd = shares * refPrice;
            }
        }
        const repliedAt = Date.now();
        const tentative = status === "delayed" || status === "live";
        return {
            shares,
            usd,
            priceAvg,
            orderID: resp.orderID,
            status: resp.status,
            tentative,
            tradeIDs: Array.isArray(resp.tradeIDs) ? resp.tradeIDs.filter(Boolean) : [],
            txHash: Array.isArray(resp.transactionsHashes) ? resp.transactionsHashes.find(Boolean) : "",
            repliedAt,
            filledAt: repliedAt,
        };
    }
}

function tradeTimeMs(t) {
    const raw = t?.match_time_nano || t?.match_time || t?.last_update;
    if (raw == null || raw === "") return NaN;
    if (typeof raw === "number" && Number.isFinite(raw)) {
        if (raw > 1e17) return raw / 1e6;
        if (raw > 1e12) return raw;
        if (raw > 1e9) return raw * 1000;
        return raw * 1000;
    }
    const n = Number(raw);
    if (Number.isFinite(n)) {
        if (n > 1e17) return n / 1e6;
        if (n > 1e12) return n;
        if (n > 1e9) return n * 1000;
        return n * 1000;
    }
    const parsed = Date.parse(raw);
    return Number.isFinite(parsed) ? parsed : NaN;
}
