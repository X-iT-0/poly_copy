import WebSocket from "ws";
import { getAddress } from "viem";

const PING_MS = 10_000;
const STALE_MS = 45_000;
const PING_JSON = JSON.stringify({ action: "ping" });

function fillShares(d) {
    const n = d.shares_normalized;
    if (n > 0) return +n;
    const size = d.size;
    if (size > 0 && size < 1e5) return +size;
    const raw = d.shares;
    if (raw > 0) return raw >= 1_000 ? raw / 1e6 : +raw;
    return 0;
}

function fillAsset(d) {
    return d.token_id || d.tokenId || d.asset_id || d.asset || "";
}

function fillSide(s) {
    if (s === "BUY" || s === "buy") return "BUY";
    if (s === "SELL" || s === "sell") return "SELL";
    return "";
}

function fillTimeMs(raw) {
    if (raw == null || raw === "") return 0;
    const n = Number(raw);
    if (!Number.isFinite(n) || n <= 0) {
        const parsed = Date.parse(raw);
        return Number.isFinite(parsed) ? parsed : 0;
    }
    if (n > 1e17) return n / 1e6;
    if (n > 1e12) return n;
    if (n > 1e9) return n * 1000;
    return n * 1000;
}

function firstFillTimeMs(...vals) {
    for (const raw of vals) {
        const ms = fillTimeMs(raw);
        if (ms > 0) return ms;
    }
    return 0;
}

/**
 * Primary target feed: PolyNode's decoded mempool stream.
 *
 * Official copy-trading path: subscribe to pending `fills` for the target
 * wallets. Each event is one matched order, decoded from calldata while the
 * settlement tx is still in the Polygon mempool (typically 3-5s before the
 * block). That is the earliest public signal of a target fill — CLOB matches
 * are off-chain, then the operator submits the settlement; we copy as soon as
 * that pending tx is decoded, not after confirmation.
 *
 * `fills` and `settlements` are the same speed; `fills` is one flat event per
 * trade (`user` = the wallet that owns that fill). Nested `settlement.trades[]`
 * is still accepted if the server sends that shape. Always match `user`/`maker`,
 * never `taker` (taker is the counterparty: opposite token, complement price).
 *
 * Confirmed copies of the same trade are unused (`seen` already owns the
 * pending one). RTDS is not used when a PolyNode key is set.
 */
export class PolyNodeWatcher {
    constructor(cfg, logger, onTrade, seen) {
        this.cfg = cfg;
        this.log = logger;
        this.onTrade = onTrade;
        this.seen = seen;
        this.ws = null;
        this.stopped = false;
        this._reconnectDelay = 10;
        this._reconnectTimer = null;
        this._lastEventMs = 0;
        this._live = false; // true after the first successful subscribe
        this._stalePingAt = 0;
        this.healthy = false;
        this.stats = { events: 0, mine: 0, pending: 0, stale: 0 };
        this._needles = [];
        this._buildNeedles();
    }

    _buildNeedles() {
        const needles = [];
        for (const addr of this.cfg.watchAddresses) {
            needles.push(addr);
            try {
                const checksummed = getAddress(addr);
                if (checksummed !== addr) needles.push(checksummed);
            } catch { /* keep lowercase */ }
        }
        this._needles = needles;
    }

    /** Watched wallets changed (dashboard): resubscribe with the new list. */
    refreshWallets() {
        this._buildNeedles();
        if (this.stopped || !this.cfg.polynodeKey) return;
        if (this.cfg.watchSet.size === 0) {
            this._dropSocket(true);
            this.healthy = false;
            return;
        }
        this._connect();
    }

    start() {
        if (!this.cfg.polynodeKey) return false;
        this._connect();
        this.watchdog = setInterval(() => {
            if (this.stopped) return;
            // Still handshaking: let handshakeTimeout / close handler decide.
            if (this.ws && this.ws.readyState === WebSocket.CONNECTING) return;
            if (!this.ws || this.ws.readyState !== WebSocket.OPEN) {
                if (!this._reconnectTimer) this._connect();
                return;
            }
            if (Date.now() - (this.lastMsgAt || 0) <= STALE_MS) {
                this._stalePingAt = 0;
                return;
            }
            if (this.ws.readyState === WebSocket.OPEN && !this._stalePingAt) {
                this._stalePingAt = Date.now();
                try { this.ws.send(PING_JSON); } catch { /* drop below */ }
                return;
            }
            if (this._stalePingAt && Date.now() - this._stalePingAt < 8_000) return;
            this.healthy = false;
            this._stalePingAt = 0;
            this.log.warn(`PolyNode silent for ${STALE_MS / 1000}s, reconnecting`);
            this.lastMsgAt = Date.now();
            this._dropSocket();
            this._connect();
        }, 5_000);
        return true;
    }

    stop() {
        this.stopped = true;
        clearInterval(this.pingTimer);
        clearInterval(this.watchdog);
        clearTimeout(this._reconnectTimer);
        this._dropSocket(true);
    }

    _dropSocket(silent = false) {
        const ws = this.ws;
        this.ws = null;
        if (!ws) return;
        if (silent) {
            try { ws.removeAllListeners(); } catch { /* ignore */ }
        }
        // Closing a CONNECTING socket emits "error" (closed before the
        // connection was established). Without a listener Node throws it as
        // an uncaught exception and the whole bot exits.
        ws.on("error", () => { /* dropped socket */ });
        try { ws.close(); } catch { /* ignore */ }
        try { ws.terminate(); } catch { /* ignore */ }
    }

    _connect() {
        if (this.stopped) return;
        this._dropSocket(true);
        // An empty wallet filter would subscribe to every fill on Polymarket.
        if (this.cfg.watchSet.size === 0) return;
        // The key is a query parameter, so it must never reach the logs.
        const url = `${this.cfg.polynodeWsUrl}?key=${encodeURIComponent(this.cfg.polynodeKey)}`;
        this.log.info(`Connecting to PolyNode ${this.cfg.polynodeWsUrl} ...`);
        const ws = new WebSocket(url, {
            perMessageDeflate: false,
            skipUTF8Validation: true,
            handshakeTimeout: 5_000,
        });
        this.ws = ws;

        ws.on("open", () => {
            try {
                const sock = ws._socket;
                if (sock) {
                    sock.setNoDelay(true);
                    sock.setKeepAlive(true, 5_000);
                }
            } catch { /* optional TCP tweaks */ }
            this._reconnectDelay = 10;
            this.healthy = true;
            this.lastMsgAt = Date.now();
            // One subscribe = one PolyNode connection slot. `fills` pending is
            // the same speed as settlements, one flat event per target trade.
            ws.send(JSON.stringify({
                action: "subscribe",
                type: "fills",
                filters: this._filters(),
            }));
            clearInterval(this.pingTimer);
            this.pingTimer = setInterval(() => {
                if (ws.readyState === WebSocket.OPEN) ws.send(PING_JSON);
            }, PING_MS);
        });

        const markAlive = () => {
            this.lastMsgAt = Date.now();
            this._stalePingAt = 0;
            this.healthy = true;
        };
        ws.on("ping", markAlive);
        ws.on("pong", markAlive);

        ws.on("message", (data) => {
            const rxAt = Date.now();
            this.lastMsgAt = rxAt;
            this._stalePingAt = 0;
            this.healthy = true;
            const text = typeof data === "string" ? data : data.toString();
            if (!text || text.charCodeAt(0) !== 123) return;
            const n = text.length;
            if (n < 80) {
                if (text.includes("heartbeat") || text.includes("pong")) return;
            } else if (text.includes("\"user\"") || text.includes("\"maker\"") || text.includes("\"trades\"")) {
                let mentioned = false;
                for (let i = 0; i < this._needles.length; i++) {
                    if (text.includes(this._needles[i])) { mentioned = true; break; }
                }
                if (!mentioned) return;
            }
            let msg;
            try { msg = JSON.parse(text); } catch { return; }
            this._onMessage(msg, rxAt);
        });

        ws.on("error", (err) => this.log.warn(`PolyNode socket error: ${err.message}`));
        ws.on("close", (code) => {
            clearInterval(this.pingTimer);
            if (this.ws === ws) {
                this.ws = null;
                this.healthy = false;
            }
            if (this.stopped || this.ws) return;
            const delay = this._reconnectDelay;
            this.log.warn(`PolyNode disconnected (${code}), reconnecting in ${delay}ms`);
            this._reconnectDelay = Math.min(50, Math.max(10, this._reconnectDelay * 2));
            clearTimeout(this._reconnectTimer);
            this._reconnectTimer = setTimeout(() => {
                this._reconnectTimer = null;
                this._connect();
            }, delay);
        });
    }

    /**
     * Pending-only: confirmed copies of the same fill are unused (deduped)
     * and still count as transferred bytes.
     *
     * Look back 4s of still-pending settlements so a restart does not miss
     * an in-flight mempool tx (that gap used to let RTDS copy 2–3 blocks late).
     */
    _filters() {
        const now = Date.now();
        const filters = {
            wallets: this.cfg.watchAddresses,
            status: "pending",
            snapshot_count: 20,
        };
        // In-flight mempool txs only (still pending). Wide enough to survive a
        // restart; _emitFill drops anything that already has a block number.
        const floor = now - 8_000;
        filters.since = this._lastEventMs > floor ? this._lastEventMs : floor;
        return filters;
    }

    _onMessage(msg, rxAt) {
        if (msg.type === "heartbeat" || msg.type === "pong") return;
        if (msg.type === "subscribed") {
            this._live = true;
            this.log.info(`PolyNode subscribed (${msg.subscription_type || "fills"}) pending for ${this.cfg.watchSet.size} wallet(s)`);
            return;
        }
        if (msg.type === "error") {
            this.log.warn(`PolyNode error: ${msg.code || ""} ${msg.message || ""}`.trim());
            return;
        }
        if (msg.type === "snapshot" && Array.isArray(msg.events)) {
            for (const ev of msg.events) this._onEnvelope(ev, rxAt);
            return;
        }
        if (Array.isArray(msg.events)) {
            for (const ev of msg.events) this._onEnvelope(ev, rxAt);
            return;
        }
        this._onEnvelope(msg, rxAt);
    }

    _onEnvelope(msg, rxAt) {
        if (!msg || !msg.data) return;
        if (typeof msg.timestamp === "number" && msg.timestamp > 1e12) {
            this._lastEventMs = msg.timestamp;
        } else {
            this._lastEventMs = rxAt || Date.now();
        }
        const d = msg.data;
        const eventAt = typeof msg.timestamp === "number" && msg.timestamp > 1e12
            ? msg.timestamp
            : rxAt;
        if (msg.type === "settlement" || Array.isArray(d.trades)) {
            const rows = d.trades;
            if (Array.isArray(rows)) {
                for (const row of rows) this._emitFill(row, row.maker || row.user, rxAt, d, eventAt);
            }
            return;
        }
        if (msg.type && msg.type !== "event") return;
        this._emitFill(d, d.user || d.maker, rxAt, null, eventAt);
    }

    _emitFill(d, walletRaw, rxAt, parent, eventAt) {
        this.stats.events++;
        const wallet = walletRaw ? String(walletRaw).toLowerCase() : "";
        if (!this.cfg.watchSet.has(wallet)) return;

        const side = fillSide(d.side);
        if (!side) return;

        const asset = String(fillAsset(d) || parent?.token_id || "");
        const price = +d.price;
        const size = fillShares(d);
        if (!asset || !(price > 0) || !(size > 0)) return;

        // Target buy = the fill's own clock, never PolyNode/our detect time.
        // data.timestamp is Unix seconds (PolyNode fills docs). detected_at /
        // envelope timestamp are when the pending tx was seen — that is Detected.
        const matchAt = firstFillTimeMs(
            d.match_time_nano, parent?.match_time_nano,
            d.match_time, parent?.match_time,
            d.filled_at, parent?.filled_at,
            d.clob_timestamp, parent?.clob_timestamp,
            d.timestamp, parent?.timestamp,
        );
        const detectMs = fillTimeMs(d.detected_at || parent?.detected_at) || eventAt || rxAt || Date.now();
        const ts = matchAt || detectMs;
        const nowSec = Math.floor((rxAt || Date.now()) / 1000);
        const ageSec = nowSec - Math.floor(ts / 1000);
        const maxAge = this.cfg.maxFillAgeSec ?? 120;
        if (maxAge > 0 && ageSec > maxAge) {
            this.stats.stale++;
            this.log.skip(
                `stale fill (${Math.round(ageSec / 60)}min old, max ${maxAge}s)`,
                `${d.market_slug || parent?.market_slug || ""}`
            );
            return;
        }

        const block = d.block_number !== undefined ? d.block_number : parent?.block_number;
        const pending = block === null || block === undefined
            || String(d.status || parent?.status || "").toLowerCase() === "pending";
        // Confirmed fills are 2–3 blocks late. Keep them only when PEAK is on.
        if (!pending && !this.cfg.peakEnable) return;
        // Snapshot can replay "pending" rows that already confirmed.
        if (pending && eventAt && rxAt - eventAt > 8_000) return;
        const parsedAt = Date.now();
        const trade = {
            target: wallet,
            asset,
            conditionId: d.condition_id || d.conditionId || parent?.condition_id || "",
            side,
            price,
            size,
            usdSize: d.usdcSize > 0 ? +d.usdcSize : price * size,
            slug: d.market_slug || parent?.market_slug || d.condition_id || asset.slice(0, 12),
            eventSlug: d.event_slug || parent?.event_slug || "",
            outcome: d.token_label || d.outcome || "?",
            title: d.title || parent?.market_title || parent?.title || "",
            timestamp: matchAt || ts,
            matchAt: matchAt || undefined,
            eventAt: eventAt || undefined,
            txHash: d.tx_hash || parent?.tx_hash || d.order_hash || "",
            rxAt: rxAt || parsedAt,
            detectedAt: rxAt || parsedAt,
            source: pending ? "polynode-pending" : "polynode",
        };

        if (!this.seen.claim(trade)) return;
        this.stats.mine++;
        if (pending) this.stats.pending++;
        try {
            this.onTrade(trade);
        } catch (e) {
            this.log.error(`onTrade ${e.stack || e.message}`);
        }
    }
}
