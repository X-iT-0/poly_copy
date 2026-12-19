/**
 * PolyEdge mempool stream (https://polyedge.dev): target fills seen while the
 * transaction is still pending, before it lands in a block.
 *
 * One SSE stream filtered server-side to the watched wallets. Each `tx` frame
 * is one matched transaction (taker + makers); every fill that belongs to a
 * watched wallet is normalized to the same shape the RTDS activity socket
 * sends and handed to `onFill(payload, "polyedge")`.
 *
 * The stream is found by POLYEDGE_STREAM_ID, else by POLYEDGE_STREAM_NAME
 * (created when missing). The bot rewrites that stream's address list to its
 * watch list, so never point it at a stream another tool depends on.
 */

const HEARTBEAT_TIMEOUT_MS = 60_000; // docs: heartbeat every 30s, reconnect after 60s of silence
const MICRO = 1e6;

export class PolyEdgeFeed {
    constructor(cfg, logger, onFill) {
        this.cfg = cfg;
        this.log = logger;
        this.onFill = onFill;
        this.base = cfg.polyedgeUrl.replace(/\/+$/, "");
        this.streamId = cfg.polyedgeStreamId || "";
        this.addresses = [];      // what the server currently filters on
        this.wanted = [];         // what we want it to filter on
        this.healthy = false;
        this.stopped = false;
        this.abort = null;
        this.lastMsgAt = 0;
        this.retryMs = 1_000;
        this.syncTimer = null;
        this.stats = { frames: 0, fills: 0, connects: 0 };
        this.onSynced = null; // () => void after the stream's wallet list changed
    }

    get enabled() { return !!this.cfg.polyedgeKey; }

    _headers(json = false) {
        const h = { "X-PolyEdge-Key": this.cfg.polyedgeKey };
        if (json) h["Content-Type"] = "application/json";
        return h;
    }

    async _api(method, path, body) {
        const res = await fetch(`${this.base}${path}`, {
            method,
            headers: this._headers(body !== undefined),
            body: body !== undefined ? JSON.stringify(body) : undefined,
            signal: AbortSignal.timeout(10_000),
        });
        const text = await res.text();
        let json = null;
        try { json = text ? JSON.parse(text) : null; } catch { /* keep text */ }
        if (!res.ok) {
            const msg = json?.message || json?.error || text.slice(0, 200);
            throw Object.assign(new Error(`PolyEdge ${method} ${path}: HTTP ${res.status} ${msg}`), { status: res.status });
        }
        return json;
    }

    /**
     * Watched wallets in priority order (live targets first). Plans cap the
     * address count, so only the first POLYEDGE_MAX_ADDRESSES are streamed.
     */
    setAddresses(ordered) {
        const seen = new Set();
        const list = [];
        for (const a of ordered) {
            const x = String(a || "").toLowerCase();
            if (!/^0x[0-9a-f]{40}$/.test(x) || seen.has(x)) continue;
            seen.add(x);
            list.push(x);
        }
        const max = this.cfg.polyedgeMaxAddresses;
        if (max > 0 && list.length > max) {
            this.log.warn(`PolyEdge: plan limit ${max} address(es); streaming ${max} of ${list.length} (live targets first)`);
            list.length = max;
        }
        this.wanted = list;
        if (!this.streamId || this.stopped) return;
        clearTimeout(this.syncTimer);
        this.syncTimer = setTimeout(() => this._syncAddresses().catch((e) => this.log.warn(e.message)), 1_000);
    }

    async _syncAddresses() {
        const want = this.wanted;
        const same = want.length === this.addresses.length && want.every((a) => this.addresses.includes(a));
        if (same) {
            try { this.onSynced?.(); } catch { /* reporting only */ }
            return;
        }
        // POLYEDGE_MAX_ADDRESSES may be above the plan's real limit: on a limit
        // error drop the lowest-priority wallet and try again.
        let list = [...want];
        for (;;) {
            try {
                const s = await this._api("PUT", `/streams/${this.streamId}/subscription`, { addresses: list, tags: [], series: [] });
                this.addresses = (s?.addresses || list).map((a) => a.toLowerCase());
                break;
            } catch (e) {
                const limit = e.status >= 400 && e.status < 500 && /limit|max|exceed|quota|too many/i.test(e.message);
                if (!limit || list.length <= 1) throw e;
                list = list.slice(0, -1);
                this.log.warn(`PolyEdge: plan refused ${list.length + 1} wallets (${e.message}); trying ${list.length}`);
            }
        }
        if (list.length < want.length) this.wanted = list; // coverage reports what really streams
        this.log.info(`PolyEdge: stream now filters ${this.addresses.length} wallet(s)`);
        try { this.onSynced?.(); } catch { /* reporting only */ }
    }

    async _ensureStream() {
        if (this.streamId) {
            const { data = [] } = (await this._api("GET", "/streams")) || {};
            const s = data.find((x) => x.id === this.streamId);
            if (!s) throw new Error(`PolyEdge: stream ${this.streamId} (POLYEDGE_STREAM_ID) not found on this key`);
            this.addresses = (s.addresses || []).map((a) => a.toLowerCase());
            return s;
        }
        const name = this.cfg.polyedgeStreamName;
        const { data = [] } = (await this._api("GET", "/streams")) || {};
        let s = data.find((x) => x.name === name);
        if (!s) {
            try {
                s = await this._api("POST", "/streams", { name, addresses: this.wanted, tags: [], series: [] });
                this.log.info(`PolyEdge: created stream "${name}" (${s.id})`);
            } catch (e) {
                if (e.status === 403) {
                    const others = data.map((x) => `"${x.name}" ${x.id}`).join(", ");
                    throw Object.assign(new Error(
                        `PolyEdge: cannot create stream "${name}" (${e.message}). Your plan's stream slot is ` +
                        `taken by ${others || "another stream"}. Delete it in the PolyEdge console, or set ` +
                        `POLYEDGE_STREAM_ID to let the bot take that stream over (its address list will be replaced).`
                    ), { status: 403 });
                }
                throw e;
            }
        }
        this.streamId = s.id;
        this.addresses = (s.addresses || []).map((a) => a.toLowerCase());
        return s;
    }

    start() {
        if (!this.enabled) return;
        this._run().catch((e) => this.log.error(`PolyEdge stopped: ${e.message}`));
        this.watchdog = setInterval(() => {
            if (this.abort && Date.now() - this.lastMsgAt > HEARTBEAT_TIMEOUT_MS) {
                this.log.warn("PolyEdge: no heartbeat for 60s, reconnecting");
                this.healthy = false;
                this.abort.abort();
            }
        }, 5_000);
    }

    stop() {
        this.stopped = true;
        clearInterval(this.watchdog);
        clearTimeout(this.syncTimer);
        this.healthy = false;
        try { this.abort?.abort(); } catch { /* ignore */ }
    }

    async _run() {
        while (!this.stopped) {
            try {
                await this._ensureStream();
                await this._syncAddresses();
                await this._listen();
                this.retryMs = 1_000;
                this._lastErr = "";
            } catch (e) {
                if (this.stopped) return;
                this.healthy = false;
                // Auth, quota and daily connection-time errors will not clear in a second.
                const slow = e.status === 401 || e.status === 403 || e.status === 429;
                this.retryMs = slow ? Math.max(60_000, this.retryMs * 2) : Math.min(30_000, this.retryMs * 2);
                this.retryMs = Math.min(this.retryMs, 10 * 60_000);
                // Same error again: one short line instead of the full explanation.
                if (e.message === this._lastErr) this.log.warn(`PolyEdge still unavailable; retrying in ${Math.round(this.retryMs / 1000)}s`);
                else this.log.warn(`${e.message}; retrying in ${Math.round(this.retryMs / 1000)}s`);
                this._lastErr = e.message;
            }
            if (!this.stopped) await new Promise((r) => setTimeout(r, this.retryMs));
        }
    }

    async _listen() {
        const ctl = new AbortController();
        this.abort = ctl;
        const res = await fetch(`${this.base}/streams/${this.streamId}`, {
            headers: { ...this._headers(), Accept: "text/event-stream", "Cache-Control": "no-cache" },
            signal: ctl.signal,
        });
        if (!res.ok || !res.body) {
            const text = await res.text().catch(() => "");
            throw Object.assign(new Error(`PolyEdge connect: HTTP ${res.status} ${text.slice(0, 200)}`), { status: res.status });
        }
        this.stats.connects++;
        this.healthy = true;
        this.lastMsgAt = Date.now();
        this.log.info(`PolyEdge mempool stream connected (${this.addresses.length} wallet(s))`);

        const decoder = new TextDecoder();
        let buf = "";
        try {
            for await (const chunk of res.body) {
                this.lastMsgAt = Date.now();
                buf += decoder.decode(chunk, { stream: true });
                let cut;
                while ((cut = buf.search(/\r?\n\r?\n/)) >= 0) {
                    const frame = buf.slice(0, cut);
                    buf = buf.slice(cut + (buf[cut] === "\r" ? 4 : 2));
                    this._frame(frame);
                }
            }
        } catch (e) {
            if (this.stopped) return;
            if (e.name !== "AbortError") throw e;
        } finally {
            this.healthy = false;
            this.abort = null;
        }
        if (!this.stopped) throw new Error("PolyEdge stream closed by server");
    }

    _frame(frame) {
        let event = "message";
        const data = [];
        for (const line of frame.split(/\r?\n/)) {
            if (!line || line[0] === ":") continue; // ": heartbeat"
            const i = line.indexOf(":");
            const field = i < 0 ? line : line.slice(0, i);
            const value = i < 0 ? "" : line.slice(i + 1).replace(/^ /, "");
            if (field === "event") event = value;
            else if (field === "data") data.push(value);
        }
        if (event !== "tx" || !data.length) return;
        const rxAt = Date.now();
        let tx;
        try { tx = JSON.parse(data.join("\n")); } catch { return; }
        this.stats.frames++;
        for (const p of toFills(tx, this.cfg.watchSet)) {
            this.stats.fills++;
            p.rxAt = rxAt;
            this.onFill(p, "polyedge");
        }
    }
}

/** Every fill in a PolyEdge LiveTransaction that belongs to a watched wallet, in RTDS activity shape. */
export function toFills(tx, watchSet) {
    const m = tx?.market || {};
    const parties = [tx?.taker, ...(Array.isArray(tx?.makers) ? tx.makers : [])].filter(Boolean);
    const seenMs = Date.parse(tx?.timestamp || "") || Date.now();
    const out = [];
    for (const f of parties) {
        const addr = String(f.user?.address || "").toLowerCase();
        if (!watchSet.has(addr)) continue;
        const shares = Number(f.shares) / MICRO;
        const usdc = Number(f.usdc) / MICRO;
        if (!(shares > 0) || !(usdc > 0)) continue;
        const idx = Number(f.token_ids_index);
        out.push({
            proxyWallet: addr,
            asset: String(m.token_ids?.[idx] ?? ""),
            conditionId: m.condition_id || "",
            side: String(f.side || "").toUpperCase(),
            price: Math.round((usdc / shares) * 1e6) / 1e6,
            size: shares,
            usdcSize: usdc,
            timestamp: seenMs, // ms: when PolyEdge saw it pending, not block time
            transactionHash: tx.tx_hash || "",
            outcome: f.outcome || m.outcomes?.[idx] || "",
            outcomeIndex: idx,
            title: m.question || "",
            slug: m.slug || "",
            eventSlug: m.event_slug || "",
            pending: true,
        });
    }
    return out;
}
