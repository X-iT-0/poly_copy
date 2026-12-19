import WebSocket from "ws";
import { getAddress } from "viem";
import { SeenSet } from "./seen.js";

const PING_INTERVAL_MS = 5_000;
const STALE_MS = 12_000;

/**
 * Target fills from the push feeds: the PolyEdge mempool stream (primary,
 * via ingest()) and the Polymarket RTDS activity socket. There is no REST
 * poll: the data API shows a trade several seconds after it lands, which is
 * too late to copy. Dedup is in-memory; disk persistence is debounced so the
 * hot path never blocks on writeFileSync.
 */
export class TargetWatcher {
    constructor(cfg, logger, onTrade, seen = null, dir = "logs") {
        this.cfg = cfg;
        this.log = logger;
        this.onTrade = onTrade;
        // Shared dedup set: RTDS and PolyEdge report the same fills.
        this.seen = seen || new SeenSet(dir, logger);
        this.ws = null;
        this.pingTimer = null;
        this.stopped = false;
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

    /** Optional latency race recorder (FeedRace); every feed's delivery is timed. */
    setRace(race) { this.race = race; }

    /** Entry point for extra feeds (PolyEdge) so they share filtering and dedup. */
    ingest(p, source) { this._handle(p, source); }

    _handle(p, source) {
        const rxAt = p.rxAt || Date.now();
        const wallet = (p.proxyWallet || p.user || "").toLowerCase();
        if (!this.cfg.watchSet.has(wallet)) return;
        if (!p.asset || !p.side || !p.price || !p.size) return;
        this.race?.record({ ...p, proxyWallet: wallet, rxAt }, source);
        // POLYEDGE_TRADE=false: PolyEdge is only timed, RTDS alone triggers copies.
        if (source === "polyedge" && !this.cfg.polyedgeTrade) return;

        // Feeds can replay recent fills on reconnect; a stale copy orders into
        // a market that has already moved or ended.
        const maxAge = this.cfg.maxFillAgeSec ?? 120;
        const tsSec = Number(p.timestamp) || 0;
        if (maxAge > 0 && tsSec > 0) {
            const fillSec = tsSec > 1e12 ? Math.floor(tsSec / 1000) : tsSec;
            if (Math.floor(Date.now() / 1000) - fillSec > maxAge) return;
        }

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
            rxAt,
            detectedAt: rxAt,
            source,
            pending: !!p.pending,
        };
        // Feeds report the same fill with slightly different prices, so the
        // first feed to claim a tx/token/side owns it.
        if (!this.seen.claim(trade, source === "polyedge" ? "polyedge" : "polymarket")) return;
        this.onTrade(trade);
    }
}
