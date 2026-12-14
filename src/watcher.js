import WebSocket from "ws";
import { getAddress } from "viem";
import { SeenSet } from "./seen.js";

const PING_INTERVAL_MS = 5_000;
const STALE_MS = 12_000;

/**
 * Streams the target wallet's fills in real time via RTDS, with a light REST
 * poll as failover. Dedup is in-memory; disk persistence is debounced so the
 * hot path never blocks on writeFileSync.
 */
export class TargetWatcher {
    constructor(cfg, logger, onTrade, seen = null, dir = "logs") {
        this.cfg = cfg;
        this.log = logger;
        this.onTrade = onTrade;
        // Shared with the PolyNode feed so a fill is only ever copied once.
        this.seen = seen || new SeenSet(dir, logger);
        this.ws = null;
        this.pingTimer = null;
        this.pollTimer = null;
        this.stopped = false;
        this.startTimeSec = Math.floor(Date.now() / 1000);
        this._reconnectDelay = 50;
        this.wsHealthy = false;
        // The activity topic is a firehose (~50 msgs/s, ~200 wallets). Addresses
        // arrive EIP-55 checksummed, so match both forms case-exactly and skip
        // JSON.parse entirely for traffic that never mentions a target.
        this._needles = [];
        this.refreshWallets();
    }

    /** Rebuild the cheap-reject needles after the watched wallets change. */
    refreshWallets() {
        const needles = [];
        for (const addr of this.cfg.watchAddresses) {
            needles.push(addr);
            try {
                const checksummed = getAddress(addr);
                if (checksummed !== addr) needles.push(checksummed);
            } catch { /* not a valid address; the wallet check below still guards us */ }
        }
        this._needles = needles;
    }

    start() {
        this._connect();
        if (this.cfg.pollIntervalMs > 0) {
            // Poll slower while WS is healthy; jump back to configured interval if not.
            this.pollTimer = setInterval(() => this._poll().catch(() => {}), this.cfg.pollIntervalMs);
        }
        this.gcTimer = setInterval(() => this.seen.gc(), 60_000);

        this.lastMsgAt = Date.now();
        this.watchdogTimer = setInterval(() => {
            if (this.stopped || !this.ws) return;
            if (Date.now() - this.lastMsgAt > STALE_MS) {
                this.wsHealthy = false;
                this.log.warn(`RTDS silent for ${STALE_MS / 1000}s, forcing reconnect`);
                this.lastMsgAt = Date.now();
                try { this.ws.terminate(); } catch { /* ignore */ }
            }
        }, 2_000);
    }

    stop() {
        this.stopped = true;
        clearInterval(this.pingTimer);
        clearInterval(this.pollTimer);
        clearInterval(this.gcTimer);
        clearInterval(this.watchdogTimer);
        this.seen.flush();
        try { this.ws?.close(); } catch { /* ignore */ }
    }

    _connect() {
        if (this.stopped) return;
        this.log.info(`Connecting to RTDS ${this.cfg.rtdsUrl} ...`);
        const ws = new WebSocket(this.cfg.rtdsUrl, {
            perMessageDeflate: false, // lower latency, less CPU on the firehose
            skipUTF8Validation: true, // JSON.parse re-validates; skip the double pass
            handshakeTimeout: 5_000,
        });
        this.ws = ws;

        ws.on("open", () => {
            try {
                const sock = ws._socket;
                if (sock) {
                    sock.setNoDelay(true); // don't let Nagle hold a target fill
                    sock.setKeepAlive(true, 5_000);
                }
            } catch { /* optional TCP tweaks */ }
            this._reconnectDelay = 50;
            this.wsHealthy = true;
            this.lastMsgAt = Date.now();
            this.log.info("RTDS connected, subscribing to activity feed");
            ws.send(JSON.stringify({
                action: "subscribe",
                subscriptions: [
                    { topic: "activity", type: "orders_matched" },
                    { topic: "activity", type: "trades" },
                ],
            }));
            clearInterval(this.pingTimer);
            this.pingTimer = setInterval(() => {
                // A text "ping" is ignored by this server; a protocol ping frame
                // is answered, which is what keeps the connection alive.
                if (ws.readyState === WebSocket.OPEN) ws.ping();
            }, PING_INTERVAL_MS);
        });

        ws.on("pong", () => {
            this.lastMsgAt = Date.now();
            this.wsHealthy = true;
        });

        ws.on("message", (data) => {
            this.lastMsgAt = Date.now();
            this.wsHealthy = true;
            // Prefer buffer slice without full string copy when possible.
            const text = typeof data === "string" ? data : data.toString();
            if (!text || text[0] !== "{") return;
            // Cheap reject before the expensive parse: almost every message on
            // this feed belongs to somebody else.
            let mentioned = false;
            for (const n of this._needles) {
                if (text.includes(n)) { mentioned = true; break; }
            }
            if (!mentioned) return;
            let msg;
            try { msg = JSON.parse(text); } catch { return; }
            if (msg.topic !== "activity" || !msg.payload) return;
            this._handle(msg.payload, "ws");
        });

        ws.on("error", (err) => this.log.warn(`RTDS error: ${err.message}`));
        ws.on("close", () => {
            clearInterval(this.pingTimer);
            this.wsHealthy = false;
            if (this.stopped) return;
            const delay = this._reconnectDelay;
            this.log.warn(`RTDS disconnected, reconnecting in ${delay}ms`);
            this._reconnectDelay = Math.min(2_000, this._reconnectDelay * 2);
            setTimeout(() => this._connect(), delay);
        });
    }

    async _poll() {
        // When the socket is healthy the poll is only a safety net — skip most ticks.
        if (this.wsHealthy && Math.random() > 0.35) return;
        await Promise.all(this.cfg.watchAddresses.map((addr) => this._pollUser(addr)));
    }

    async _pollUser(addr) {
        const url = `${this.cfg.dataApiHost}/activity?user=${addr}&type=TRADE&limit=20`;
        const res = await fetch(url, { signal: AbortSignal.timeout(3_000) });
        if (!res.ok) return;
        const rows = await res.json();
        if (!Array.isArray(rows)) return;
        for (const r of rows) {
            if ((r.timestamp || 0) < this.startTimeSec) continue;
            this._handle(r, "poll");
        }
    }

    _handle(p, source) {
        const wallet = (p.proxyWallet || p.user || "").toLowerCase();
        if (!this.cfg.watchSet.has(wallet)) return;
        if (!p.asset || !p.side || !p.price || !p.size) return;

        const side = String(p.side).toUpperCase();
        if (side !== "BUY" && side !== "SELL") return;

        const price = Number(p.price);
        const size = Number(p.size);
        const trade = {
            target: wallet,
            asset: String(p.asset),
            conditionId: p.conditionId || "",
            side,
            price,
            size,
            usdSize: p.usdcSize !== undefined ? Number(p.usdcSize) : price * size,
            slug: p.slug || p.eventSlug || p.conditionId || p.asset.slice(0, 12),
            eventSlug: p.eventSlug || "",
            outcome: p.outcome || `#${p.outcomeIndex ?? "?"}`,
            title: p.title || "",
            timestamp: Number(p.timestamp) || Math.floor(Date.now() / 1000),
            matchAt: Number(p.timestamp) > 0
                ? (Number(p.timestamp) > 1e12 ? Number(p.timestamp) : Number(p.timestamp) * 1000)
                : undefined,
            txHash: p.transactionHash || p.transaction_hash || "",
            rxAt: Date.now(),
            detectedAt: Date.now(),
            source,
        };
        // Pending mempool fills must win the same-block race. When PEAK is
        // off, ignore already-blocked buys entirely. When PEAK is on, wait
        // briefly so PolyNode pending can claim first; only then copy late.
        if (side === "BUY" && this.cfg.polynodeKey) {
            if (!this.cfg.peakEnable) return;
            setTimeout(() => {
                if (this.stopped) return;
                if (this.seen.claimedBy(trade, "polynode")) return;
                if (!this.seen.claim(trade)) return;
                this.onTrade(trade);
            }, 1500);
            return;
        }

        if (!this.seen.claim(trade)) return;
        this.onTrade(trade);
    }
}
