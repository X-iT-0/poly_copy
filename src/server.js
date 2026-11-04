import http from "node:http";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { WebSocketServer } from "ws";

// src/ when run directly, dist/src/ under pm2 (tsc does not copy ui/).
const HERE = path.dirname(fileURLToPath(import.meta.url));
const UI_FILE = [path.join(HERE, "..", "ui", "index.html"), path.join(HERE, "..", "..", "ui", "index.html")]
    .find((f) => fs.existsSync(f)) || path.join(HERE, "..", "ui", "index.html");
const PUSH_MS = 400;     // coalesce bursts of changes into one push
const TICK_MS = 2_000;   // re-push marks so equity moves with the book
const MAX_BODY = 64 * 1024;

/**
 * Dashboard server. Binds to 127.0.0.1 only: the process holds a private key,
 * so the API is never reachable from the network. Host/Origin are checked too,
 * which stops a malicious web page from driving it via DNS rebinding.
 */
export class UiServer {
    constructor(cfg, logger, sim, execLog, status) {
        this.cfg = cfg;
        this.log = logger;
        this.sim = sim;
        this.execLog = execLog; // the live bot's target-vs-copy executions
        this.status = status; // () => bot/feed status object
        this.clients = new Set();
        this._dirty = false;
        this._timer = null;
    }

    start() {
        const port = this.cfg.uiPort;
        this.allowedHosts = new Set([`127.0.0.1:${port}`, `localhost:${port}`]);
        this.server = http.createServer((req, res) => {
            this._route(req, res).catch((e) => this._json(res, 500, { error: e.message }));
        });
        this.wss = new WebSocketServer({ noServer: true });
        this.server.on("upgrade", (req, socket, head) => {
            if (req.url !== "/ws" || !this._trusted(req)) {
                socket.destroy();
                return;
            }
            this.wss.handleUpgrade(req, socket, head, (ws) => this._onClient(ws));
        });
        this.server.on("error", (e) => this.log.error(`Dashboard server: ${e.message}`));
        this.server.listen(port, "127.0.0.1", () => {
            this.log.info(`Dashboard on http://127.0.0.1:${port}`);
        });
        this.sim.onChange(() => this._schedulePush());
        this.execLog?.onChange(() => this._schedulePush());
        this.ticker = setInterval(() => this._schedulePush(), TICK_MS);
    }

    stop() {
        clearInterval(this.ticker);
        clearTimeout(this._timer);
        for (const ws of this.clients) {
            try { ws.close(); } catch { /* ignore */ }
        }
        try { this.server?.close(); } catch { /* ignore */ }
    }

    _trusted(req) {
        if (!this.allowedHosts.has(String(req.headers.host || ""))) return false;
        const origin = req.headers.origin;
        if (!origin) return true; // same-origin GETs and non-browser clients
        try {
            return this.allowedHosts.has(new URL(origin).host);
        } catch {
            return false;
        }
    }

    // ---------- push ----------

    _onClient(ws) {
        ws.selected = null;
        this.clients.add(ws);
        ws.on("close", () => this.clients.delete(ws));
        ws.on("error", () => this.clients.delete(ws));
        ws.on("message", (raw) => {
            let msg;
            try { msg = JSON.parse(String(raw)); } catch { return; }
            if (msg?.type === "select") {
                ws.selected = typeof msg.id === "string" ? msg.id : null;
                this._send(ws);
            }
        });
        this._send(ws);
    }

    _schedulePush() {
        if (this._timer || this.clients.size === 0) return;
        this._timer = setTimeout(() => {
            this._timer = null;
            const summary = this._summary();
            for (const ws of this.clients) this._send(ws, summary);
        }, PUSH_MS);
    }

    _summary() {
        return {
            status: this.status(),
            wallets: this.sim.summaries(),
            live: this.execLog ? { stats: this.execLog.view(0).stats } : null,
            now: Date.now(),
        };
    }

    _detail(id, limit) {
        if (id === "live") return this.execLog ? this.execLog.view(limit) : null;
        return this.sim.detail(id, limit ? { copies: limit, events: limit, execs: limit } : undefined);
    }

    _send(ws, summary = this._summary()) {
        if (ws.readyState !== 1) return;
        const detail = ws.selected ? this._detail(ws.selected) : null;
        try { ws.send(JSON.stringify({ type: "state", ...summary, detail })); } catch { /* dropped client */ }
    }

    // ---------- http ----------

    async _route(req, res) {
        if (!this._trusted(req)) return this._json(res, 403, { error: "forbidden" });
        const url = new URL(req.url, "http://local");
        const parts = url.pathname.split("/").filter(Boolean);

        if (req.method === "GET" && url.pathname === "/") {
            const html = await fs.promises.readFile(UI_FILE);
            res.writeHead(200, {
                "content-type": "text/html; charset=utf-8",
                "cache-control": "no-store",
                "x-frame-options": "DENY",
            });
            return res.end(html);
        }
        if (parts[0] !== "api") return this._json(res, 404, { error: "not found" });

        if (req.method === "GET" && url.pathname === "/api/state") {
            return this._json(res, 200, this._summary());
        }
        if (req.method === "GET" && parts[1] === "wallets" && parts[2] && parts.length === 3) {
            const d = this._detail(parts[2], 2_000);
            return d ? this._json(res, 200, d) : this._json(res, 404, { error: "wallet not found" });
        }

        if (req.method !== "GET") {
            // A JSON content type cannot be sent by a plain HTML form, which
            // blocks cross-site form posts on top of the Origin check.
            if (!String(req.headers["content-type"] || "").startsWith("application/json")) {
                return this._json(res, 415, { error: "content-type must be application/json" });
            }
        }

        try {
            if (req.method === "POST" && url.pathname === "/api/wallets") {
                const body = await this._body(req);
                const w = this.sim.createWallet(body, { running: !!body.running });
                return this._json(res, 201, this.sim.summary(w));
            }
            if (parts[1] === "wallets" && parts[2]) {
                const id = parts[2];
                const action = parts[3];
                if (req.method === "PATCH" && !action) {
                    const w = this.sim.updateWallet(id, await this._body(req));
                    return this._json(res, 200, this.sim.summary(w));
                }
                if (req.method === "DELETE" && !action) {
                    this.sim.deleteWallet(id);
                    return this._json(res, 200, { ok: true });
                }
                if (req.method === "POST" && action === "start") return this._json(res, 200, this.sim.summary(this.sim.setRunning(id, true)));
                if (req.method === "POST" && action === "pause") return this._json(res, 200, this.sim.summary(this.sim.setRunning(id, false)));
                if (req.method === "POST" && action === "reset") return this._json(res, 200, this.sim.summary(this.sim.resetWallet(id)));
            }
        } catch (e) {
            return this._json(res, e.message === "wallet not found" ? 404 : 400, { error: e.message });
        }
        return this._json(res, 404, { error: "not found" });
    }

    _body(req) {
        return new Promise((resolve, reject) => {
            let size = 0;
            const chunks = [];
            req.on("data", (c) => {
                size += c.length;
                if (size > MAX_BODY) {
                    reject(new Error("body too large"));
                    req.destroy();
                    return;
                }
                chunks.push(c);
            });
            req.on("end", () => {
                if (!chunks.length) return resolve({});
                try { resolve(JSON.parse(Buffer.concat(chunks).toString("utf8"))); }
                catch { reject(new Error("invalid JSON")); }
            });
            req.on("error", reject);
        });
    }

    _json(res, code, obj) {
        if (res.headersSent) return;
        res.writeHead(code, { "content-type": "application/json", "cache-control": "no-store" });
        res.end(JSON.stringify(obj));
    }
}
