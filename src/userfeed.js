import WebSocket from "ws";

const USER_WS = "wss://ws-subscriptions-clob.polymarket.com/ws/user";
const PING_MS = 10_000;
const STALE_MS = 30_000;

/**
 * Real-time feed of OUR OWN order/trade events from the CLOB user channel.
 *
 * Resting (passive) orders fill after the POST returns, so the HTTP response
 * cannot tell us how much was matched. This socket reports it the instant it
 * happens; Executor also polls getOrder() as a backstop, so a protocol change
 * here degrades latency but never correctness.
 */
export class UserFeed {
    constructor(logger, creds) {
        this.log = logger;
        this.creds = creds;
        this.markets = new Set();     // conditionIds we are subscribed to
        this.matched = new Map();     // orderId -> { sizeMatched, terminal }
        this.waiters = new Map();     // orderId -> Set<fn>
        this.ws = null;
        this.stopped = false;
        this._reconnectDelay = 200;
        this.connected = false;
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

    /**
     * Subscribe to a market's user events. The channel takes the market list at
     * subscribe time, so a new market means re-sending the auth frame.
     */
    watchMarket(conditionId) {
        if (!conditionId || this.markets.has(conditionId)) return;
        this.markets.add(conditionId);
        this._subscribe();
    }

    /** Fill state seen so far for an order, or null if we have heard nothing. */
    get(orderId) {
        return this.matched.get(orderId) || null;
    }

    /**
     * Resolves as soon as the socket knows more about this order than the
     * caller does - more size matched than `known`, or a terminal state.
     * Events that landed between calls are returned immediately rather than
     * waiting for the next one.
     */
    waitFor(orderId, timeoutMs, known = 0) {
        return new Promise((resolve) => {
            const existing = this.matched.get(orderId);
            if (existing && (existing.terminal || existing.sizeMatched > known)) return resolve(existing);

            let done = false;
            const finish = (v) => {
                if (done) return;
                if (v && !v.terminal && v.sizeMatched <= known) return; // nothing new yet
                done = true;
                clearTimeout(timer);
                this.waiters.get(orderId)?.delete(finish);
                resolve(v);
            };
            const timer = setTimeout(() => finish(null), timeoutMs);
            if (!this.waiters.has(orderId)) this.waiters.set(orderId, new Set());
            this.waiters.get(orderId).add(finish);
        });
    }

    /** Drop bookkeeping for an order we are done with. */
    forget(orderId) {
        this.matched.delete(orderId);
        this.waiters.delete(orderId);
    }

    _note(orderId, sizeMatched, terminal) {
        if (!orderId) return;
        const prev = this.matched.get(orderId);
        const state = {
            sizeMatched: Math.max(Number(sizeMatched) || 0, prev?.sizeMatched || 0),
            terminal: terminal || prev?.terminal || false,
        };
        this.matched.set(orderId, state);
        const waiters = this.waiters.get(orderId);
        if (waiters) for (const fn of [...waiters]) fn(state);
    }

    _connect() {
        if (this.stopped) return;
        const ws = new WebSocket(USER_WS, {
            perMessageDeflate: false,
            skipUTF8Validation: true,
            handshakeTimeout: 5_000,
        });
        this.ws = ws;

        ws.on("open", () => {
            try {
                const sock = ws._socket;
                if (sock) {
                    sock.setNoDelay(true); // fill events gate the passive wait loop
                    sock.setKeepAlive(true, 5_000);
                }
            } catch { /* optional TCP tweaks */ }
            this._reconnectDelay = 200;
            this.lastMsgAt = Date.now();
            this.connected = true;
            this._subscribe();
            clearInterval(this.pingTimer);
            this.pingTimer = setInterval(() => {
                if (ws.readyState === WebSocket.OPEN) ws.send("PING");
            }, PING_MS);
        });

        ws.on("message", (raw) => {
            this.lastMsgAt = Date.now();
            const text = raw.toString();
            if (!text || text === "PONG" || text[0] === "P") return;
            let msg;
            try { msg = JSON.parse(text); } catch { return; }
            if (Array.isArray(msg)) {
                for (const m of msg) this._onEvent(m);
            } else {
                this._onEvent(msg);
            }
        });

        ws.on("error", () => { /* close handler reconnects */ });
        ws.on("close", () => {
            this.connected = false;
            clearInterval(this.pingTimer);
            if (this.stopped) return;
            const delay = this._reconnectDelay;
            this._reconnectDelay = Math.min(5_000, this._reconnectDelay * 2);
            setTimeout(() => this._connect(), delay);
        });
    }

    _subscribe() {
        if (!this.ws || this.ws.readyState !== WebSocket.OPEN) return;
        this.ws.send(JSON.stringify({
            auth: {
                apiKey: this.creds.key,
                secret: this.creds.secret,
                passphrase: this.creds.passphrase,
            },
            type: "user",
            markets: [...this.markets],
        }));
    }

    _onEvent(msg) {
        const type = msg.event_type || msg.type;
        if (!type) return;

        if (type === "order") {
            // PLACEMENT / UPDATE / CANCELLATION carry the running size_matched.
            const id = msg.id || msg.order_id || msg.orderID;
            const action = String(msg.type || msg.action || "").toUpperCase();
            const terminal = action === "CANCELLATION" ||
                String(msg.status || "").toUpperCase() === "MATCHED";
            this._note(id, msg.size_matched, terminal);
            return;
        }

        if (type === "trade") {
            // We may be the taker, or sit inside maker_orders as a resting order.
            const status = String(msg.status || "").toUpperCase();
            const dead = status === "FAILED" || status === "RETRYING";
            if (!dead) {
                this._note(msg.taker_order_id, msg.size, false);
                for (const mk of msg.maker_orders || []) {
                    this._note(mk.order_id, mk.matched_amount, false);
                }
            }
        }
    }
}
