import WebSocket from "ws";

const MARKET_WS = "wss://ws-subscriptions-clob.polymarket.com/ws/market";
const PING_MS = 10_000;
const STALE_MS = 30_000;

/**
 * Live top-of-book + tick-size + resolution feed for tokens we care about.
 * Used to fail-fast when the book has already moved past our slippage limit,
 * and to settle positions the instant a market resolves (no REST poll wait).
 */
export class PriceFeed {
    constructor(logger, onResolved) {
        this.log = logger;
        this.onResolved = onResolved; // (tokenId, winnerPrice 0|1) => void
        this.books = new Map(); // tokenId -> { bestBid, bestAsk, tickSize, updatedAt }
        this.subscribed = new Set();
        this.ws = null;
        this.stopped = false;
        this._reconnectDelay = 200;
        this._pendingSub = new Set();
    }

    start() {
        this._connect();
        this.watchdog = setInterval(() => {
            if (this.stopped || !this.ws) return;
            if (Date.now() - (this.lastMsgAt || 0) > STALE_MS) {
                try { this.ws.terminate(); } catch { /* ignore */ }
            }
        }, 5_000);
    }

    stop() {
        this.stopped = true;
        clearInterval(this.pingTimer);
        clearInterval(this.watchdog);
        try { this.ws?.close(); } catch { /* ignore */ }
    }

    /** Begin streaming this token (idempotent, fire-and-forget). */
    watch(tokenId) {
        if (!tokenId || this.subscribed.has(tokenId)) return;
        this.subscribed.add(tokenId);
        this._pendingSub.add(tokenId);
        this._flushSubscribe();
    }

    get(tokenId) {
        return this.books.get(tokenId) || null;
    }

    /**
     * Best executable price for a FAK order, capped by our slippage limit.
     * Returns null if live book says we cannot fill within the limit.
     */
    limitFor(tokenId, side, worstPrice) {
        const b = this.books.get(tokenId);
        if (!b) return worstPrice; // no live data yet — use slippage cap
        if (side === "BUY") {
            if (b.bestAsk == null) return worstPrice;
            if (b.bestAsk > worstPrice) return null; // book already past limit
            return worstPrice; // FAK walks the book up to worstPrice
        }
        if (b.bestBid == null) return worstPrice;
        if (b.bestBid < worstPrice) return null;
        return worstPrice;
    }

    _connect() {
        if (this.stopped) return;
        const ws = new WebSocket(MARKET_WS, {
            perMessageDeflate: false, // book snapshots are large; CPU < latency
            skipUTF8Validation: true,
            handshakeTimeout: 5_000,
        });
        this.ws = ws;

        ws.on("open", () => {
            try {
                const sock = ws._socket;
                if (sock) {
                    sock.setNoDelay(true); // a held book tick = a mispriced take/rest call
                    sock.setKeepAlive(true, 5_000);
                }
            } catch { /* optional TCP tweaks */ }
            this._reconnectDelay = 200;
            this.lastMsgAt = Date.now();
            clearInterval(this.pingTimer);
            this.pingTimer = setInterval(() => {
                if (ws.readyState === WebSocket.OPEN) ws.send("PING");
            }, PING_MS);
            // Resubscribe everything after reconnect.
            this._pendingSub = new Set(this.subscribed);
            this._flushSubscribe();
        });

        ws.on("message", (raw) => {
            this.lastMsgAt = Date.now();
            const text = raw.toString();
            if (!text || text === "PONG") return;
            let msg;
            try { msg = JSON.parse(text); } catch { return; }
            // Server may send a single event or an array.
            if (Array.isArray(msg)) {
                for (const m of msg) this._onEvent(m);
            } else {
                this._onEvent(msg);
            }
        });

        ws.on("error", () => { /* close handler reconnects */ });
        ws.on("close", () => {
            clearInterval(this.pingTimer);
            if (this.stopped) return;
            const delay = this._reconnectDelay;
            this._reconnectDelay = Math.min(5_000, this._reconnectDelay * 2);
            setTimeout(() => this._connect(), delay);
        });
    }

    _flushSubscribe() {
        if (!this.ws || this.ws.readyState !== WebSocket.OPEN) return;
        if (this._pendingSub.size === 0) return;
        const ids = [...this._pendingSub];
        this._pendingSub.clear();
        this.ws.send(JSON.stringify({
            type: "market",
            assets_ids: ids,
            custom_feature_enabled: true,
        }));
    }

    _book(tokenId) {
        let b = this.books.get(tokenId);
        if (!b) {
            b = { bestBid: null, bestAsk: null, tickSize: null, updatedAt: 0 };
            this.books.set(tokenId, b);
        }
        return b;
    }

    _onEvent(msg) {
        const type = msg.event_type || msg.type;
        if (!type) return;

        if (type === "best_bid_ask") {
            const tokenId = msg.asset_id || msg.tokenId || msg.payload?.tokenId;
            if (!tokenId) return;
            const b = this._book(tokenId);
            const bid = msg.best_bid ?? msg.payload?.bestBid;
            const ask = msg.best_ask ?? msg.payload?.bestAsk;
            if (bid != null && bid !== "") b.bestBid = Number(bid);
            if (ask != null && ask !== "") b.bestAsk = Number(ask);
            b.updatedAt = Date.now();
            return;
        }

        if (type === "price_change") {
            const changes = msg.price_changes || msg.payload?.price_changes || [];
            for (const c of changes) {
                const tokenId = c.asset_id || c.tokenId;
                if (!tokenId) continue;
                const b = this._book(tokenId);
                if (c.best_bid != null && c.best_bid !== "") b.bestBid = Number(c.best_bid);
                if (c.best_ask != null && c.best_ask !== "") b.bestAsk = Number(c.best_ask);
                b.updatedAt = Date.now();
            }
            return;
        }

        if (type === "book") {
            const tokenId = msg.asset_id || msg.payload?.asset_id;
            if (!tokenId) return;
            const bids = msg.bids || msg.payload?.bids || [];
            const asks = msg.asks || msg.payload?.asks || [];
            const b = this._book(tokenId);
            if (bids.length) b.bestBid = Math.max(...bids.map((x) => Number(x.price ?? x[0])));
            if (asks.length) b.bestAsk = Math.min(...asks.map((x) => Number(x.price ?? x[0])));
            b.updatedAt = Date.now();
            return;
        }

        if (type === "tick_size_change") {
            const tokenId = msg.asset_id || msg.payload?.asset_id;
            const tick = msg.new_tick_size ?? msg.payload?.new_tick_size;
            if (tokenId && tick != null) {
                const b = this._book(tokenId);
                b.tickSize = String(tick);
                b.updatedAt = Date.now();
            }
            return;
        }

        if (type === "market_resolved") {
            const winning = msg.winning_asset_id || msg.payload?.winning_asset_id;
            const assets = msg.assets_ids || msg.payload?.assets_ids || [];
            if (!this.onResolved) return;
            for (const id of assets) {
                this.onResolved(String(id), String(id) === String(winning) ? 1 : 0);
            }
            // Some payloads only include the winner — mark loser unknown; REST fallback handles it.
            if (winning && !assets.length) this.onResolved(String(winning), 1);
        }
    }
}
