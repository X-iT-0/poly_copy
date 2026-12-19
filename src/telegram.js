import { fmt } from "./logger.js";

function esc(s) {
    return String(s ?? "")
        .replace(/&/g, "&amp;")
        .replace(/</g, "&lt;")
        .replace(/>/g, "&gt;");
}

function slugOf(p) {
    return p?.eventSlug || p?.slug || "";
}

function links(p) {
    const s = slugOf(p);
    if (!s || /^0x/.test(s) || s.length < 3) return "";
    const enc = encodeURIComponent(s);
    return (
        `\n<a href="https://www.future.news/event/${enc}">future.news</a>` +
        ` · <a href="https://polymarket.com/event/${enc}">Polymarket</a>`
    );
}

const GREEN = "🟢";
const RED = "🔴";
const ALERT = "⚠️";
const SLIP_ALERT_CENTS = 10;

function pnlIcon(pnl) {
    const n = Number(pnl);
    if (!Number.isFinite(n) || n === 0) return "";
    return n > 0 ? GREEN : RED;
}

function slipAlert(targetPrice, botPrice) {
    if (targetPrice == null || botPrice == null) return "";
    const diff = Math.abs(Number(targetPrice) - Number(botPrice)) * 100;
    return diff > SLIP_ALERT_CENTS ? ALERT : "";
}

function lead(icons) {
    const s = icons.filter(Boolean).join("");
    return s ? `${s} ` : "";
}

function toMs(input) {
    if (input instanceof Date) return input.getTime();
    if (typeof input === "number" && Number.isFinite(input)) {
        return input > 1e12 ? input : input * 1000;
    }
    return NaN;
}

function delayMs(from, to) {
    const a = toMs(from);
    const b = toMs(to);
    if (!Number.isFinite(a) || !Number.isFinite(b)) return null;
    return Math.max(0, Math.round(b - a));
}

function fmtDelay(ms) {
    if (ms == null || !Number.isFinite(ms)) return "—";
    return `${Math.round(ms)}ms`;
}

/** CLOB trade match_time is often Unix seconds and can be BEFORE FAK sent. */
function fakFilledAt(t, fill) {
    const sent = toMs(t?.orderAt);
    const candidates = [fill?.repliedAt, fill?.filledAt, fill?.confirmedAt, t?.filledAt];
    const after = [];
    for (const c of candidates) {
        const ms = toMs(c);
        if (!Number.isFinite(ms)) continue;
        if (!Number.isFinite(sent) || ms >= sent) after.push(ms);
    }
    if (after.length) return Math.min(...after);
    return toMs(fill?.repliedAt) || toMs(fill?.confirmedAt) || toMs(t?.filledAt);
}

function clockOrDash(input) {
    const ms = toMs(input);
    return Number.isFinite(ms) ? fmt.clock(ms) : "--:--:--.---";
}

function polyTx(hash) {
    const h = String(hash || "").trim();
    if (!/^0x[0-9a-fA-F]{16,}$/.test(h)) return "—";
    const short = `${h.slice(0, 10)}…${h.slice(-6)}`;
    return `<a href="https://polygonscan.com/tx/${esc(h)}">${esc(short)}</a>`;
}

/**
 * Fire-and-forget Telegram alerts. Never awaited on the order path.
 */
export class Telegram {
    constructor(cfg, logger) {
        this.log = logger;
        this.token = (cfg.telegramToken || "").trim();
        this.chats = (cfg.telegramChatIds || []).filter(Boolean);
        this.fillTitle = cfg.telegramFillTitle || "Bot filled";
        this.closeTitle = cfg.telegramCloseTitle || "Bot closed";
        this.wallet = cfg.address;
        this.enabled = Boolean(this.token && this.chats.length);
        // Every message says which engine produced it, so a paper fill is
        // never mistaken for real money.
        this.liveTag = cfg.dryRun ? "🧪 <b>LIVE BOT · DRY RUN</b> (no real order)" : "💵 <b>LIVE</b> (real order)";
        this.simEnabled = cfg.telegramSim !== false;
        this.simKinds = new Set(cfg.telegramSimKinds || ["buy", "sell", "resolve"]);
        this._queue = Promise.resolve();
        this.getBalances = null;
    }

    setBalanceSource(fn) {
        this.getBalances = fn;
    }

    filled(payload) { this._alert(payload, async (p) => this._tag(await this._buyText(p))); }
    closed(payload) { this._alert(payload, async (p) => this._tag(await this._sellText(p, false))); }
    redeemed(payload) { this._alert(payload, async (p) => this._tag(await this._sellText(p, true))); }

    _tag(text) { return text ? `${this.liveTag}\n${text}` : text; }

    /** A dashboard (paper) wallet's fill. Clearly marked SIMULATED. */
    simFill(n) {
        if (!this.enabled || !this.simEnabled || !this.simKinds.has(n.kind)) return;
        this._enqueue(async () => this._simText(n));
    }

    _simText(n) {
        const w = n.wallet || {};
        const m = n.market || {};
        const verb = n.kind === "buy" ? "BUY" : n.kind === "sell" ? "SELL" : n.won ? "RESOLVED · WON" : "RESOLVED · LOST";
        const icon = n.kind === "buy" ? "🟦" : n.kind === "sell" ? "🟨" : n.won ? GREEN : RED;
        const cents = (p) => (p == null ? "?" : `${(Number(p) * 100).toFixed(1)}¢`);
        const lines = [
            `🧪 <b>SIMULATED</b> (paper wallet, no real order)`,
            `${icon} <b>${verb}</b> · ${esc(w.name || "copy wallet")}`,
            `Target: <code>${esc(w.address || "")}</code>`,
            "",
            `<b>${esc(m.slug || "?")}</b>`,
            `Outcome: ${esc(m.outcome || "?")}`,
        ];
        if (n.kind === "resolve") {
            lines.push(`Paid out ${fmt.shares(n.shares)} sh → $${fmt.usd(n.usd)}`);
        } else {
            lines.push(
                `Filled: ${fmt.shares(n.shares)} sh @ ${cents(n.price)} = $${fmt.usd(n.usd)}` +
                (n.partial ? ` (partial, wanted ${esc(n.wanted || "?")})` : "")
            );
            if (n.t) lines.push(`Target: ${fmt.shares(n.t.size)} sh @ ${cents(n.t.price)} = $${fmt.usd(n.t.usdSize)}`);
            if (n.fee > 0) lines.push(`Fee: $${Number(n.fee).toFixed(4)}`);
            if (n.lagMs != null) lines.push(`Copy lag: ${fmtDelay(n.lagMs)}`);
        }
        if (n.pnl != null) lines.push(`${pnlIcon(n.pnl)} PnL: ${fmt.pnl(n.pnl)}`.trim());
        lines.push(
            n.position?.closed ? "Position: closed" : `Position: ${fmt.shares(n.position?.shares || 0)} sh, cost $${fmt.usd(n.position?.costUsd || 0)}`,
            `Paper cash: $${fmt.usd(w.cash || 0)} · realized PnL ${fmt.pnl(w.realizedPnl || 0)}`
        );
        return lines.join("\n") + links({ slug: m.slug, eventSlug: m.eventSlug });
    }

    /**
     * Confirm + send happen off the order path. `prepare()` starts immediately
     * so two fills can confirm in parallel; only the Telegram POST is queued.
     */
    _alert(payload, render) {
        if (!this.enabled) return;
        const ready = payload.prepare
            ? payload.prepare().catch((e) => {
                this.log.warn(`Telegram prepare: ${e.message}`);
                return payload;
            })
            : Promise.resolve(payload);
        this._enqueue(async () => {
            const p = await ready;
            if (!p || p.skipAlert) return "";
            return render(p);
        });
    }

    _enqueue(fn) {
        if (!this.enabled) return;
        this._queue = this._queue
            .then(async () => {
                const text = await fn();
                if (!text) return;
                const wait = (this._lastPostAt || 0) + 1_050 - Date.now();
                if (wait > 0) await new Promise((r) => setTimeout(r, wait));
                await this._post(text);
                this._lastPostAt = Date.now();
            })
            .catch((e) => this.log.warn(`Telegram: ${e.message}`));
    }

    async _post(text) {
        const url = `https://api.telegram.org/bot${this.token}/sendMessage`;
        await Promise.all(this.chats.map(async (chat_id) => {
            const res = await fetch(url, {
                method: "POST",
                headers: { "Content-Type": "application/json" },
                body: JSON.stringify({
                    chat_id,
                    text,
                    parse_mode: "HTML",
                    disable_web_page_preview: true,
                }),
                signal: AbortSignal.timeout(8_000),
            });
            if (!res.ok) {
                const body = await res.text().catch(() => "");
                throw new Error(`HTTP ${res.status} ${body.slice(0, 160)}`);
            }
        }));
    }

    async _header(t, market, alert = "") {
        const name = t?.n ? esc(fmt.targetTag(t)) : "";
        const tag = name
            ? `${name}${alert ? ` ${alert}` : ""}\n`
            : alert ? `${alert}\n` : "";
        const targetLine = t?.target ? `Target: <code>${esc(t.target)}</code>\n` : "";
        return (
            `${tag}` +
            targetLine +
            `Wallet: <code>${esc(this.wallet)}</code>\n` +
            await this._balanceLines() +
            `\n<b>${esc(market.slug || "?")}</b>\n` +
            `Outcome: ${esc(market.outcome || "?")}` +
            (market.title ? `\n${esc(market.title)}` : "")
        );
    }

    async _balanceLines() {
        if (!this.getBalances) return "";
        try {
            const b = await this.getBalances();
            if (!b || b.cash == null || !Number.isFinite(Number(b.cash))) return "";
            const cash = Number(b.cash);
            const equity = b.equity != null && Number.isFinite(Number(b.equity))
                ? Number(b.equity)
                : cash;
            return `Cash: $${fmt.usd(cash)}\nPnL incl.: $${fmt.usd(equity)}\n`;
        } catch {
            return "";
        }
    }

    _timingBlock(t, fill, botPrice, botUsd) {
        const targetAt = t?.matchAt;
        const sentAt = t?.orderAt;
        const filledAt = fakFilledAt(t, fill);
        const detectedAt = t?.rxAt || t?.detectedAt;
        const targetBuy = targetAt != null
            ? `\nTarget buy  ${clockOrDash(targetAt)}` +
              (t?.price != null ? `  ${fmt.cents(t.price)}c  $${fmt.usd(t.usdSize)}` : "")
            : "";
        const detected = detectedAt != null
            ? `\nDetected    ${clockOrDash(detectedAt)}`
            : "";
        const sent = `\nFAK sent    ${clockOrDash(sentAt)}`;
        const filled =
            `\nFAK filled  ${clockOrDash(filledAt)}  ${fmt.cents(botPrice)}c  $${fmt.usd(botUsd)}` +
            (fill?.confirmed === false ? "  (unconfirmed)" : "");
        const delays = [
            ` target buy -> detected : ${fmtDelay(delayMs(targetAt, detectedAt))}`,
            ` detected -> FAK sent  : ${fmtDelay(delayMs(detectedAt, sentAt))}`,
            ` FAK sent -> FAK filled : ${fmtDelay(delayMs(sentAt, filledAt))}`,
            ` Sum : target buy -> FAK filled : ${fmtDelay(delayMs(targetAt, filledAt))}`,
        ].join("\n");
        const txs =
            `\n\nTarget tx  ${polyTx(t?.txHash)}` +
            `\nBot tx     ${polyTx(fill?.txHash)}`;
        return targetBuy + detected + sent + filled + `\n\nLatency\n${delays}` + txs;
    }

    _vsBlock(t, fill, botPrice, botUsd) {
        if (t?.orderAt || fill?.filledAt || fill?.repliedAt) {
            return this._timingBlock(t, fill, botPrice, botUsd);
        }
        if (t?.price == null) {
            return `\nTarget: —\nBot:    ${fmt.clock(Date.now())}  ${fmt.cents(botPrice)}c  $${fmt.usd(botUsd)}`;
        }
        return (
            `\nTarget  ${fmt.clock(t.timestamp)}  ${fmt.cents(t.price)}c  $${fmt.usd(t.usdSize)}` +
            `\nBot     ${fmt.clock(Date.now())}  ${fmt.cents(botPrice)}c  $${fmt.usd(botUsd)}`
        );
    }

    async _buyText({ t, fill, pos }) {
        const avg = pos.shares > 0 ? pos.costUsd / pos.shares : fill.priceAvg;
        const alert = slipAlert(t?.price, fill.priceAvg);
        return (
            `${esc(this.fillTitle)}\n\n` +
            `${await this._header(t, { slug: pos.slug || t.slug, outcome: pos.outcome || t.outcome, title: t.title }, alert)}\n` +
            this._vsBlock(t, fill, fill.priceAvg, fill.usd) +
            `\n\nPosition: ${fmt.shares(pos.shares)} shares @ ${fmt.cents(avg)}c  ($${fmt.usd(pos.costUsd)})` +
            `\nThis fill: ${fmt.shares(fill.shares)} shares  $${fmt.usd(fill.usd)}` +
            links({ slug: t.eventSlug || t.slug || pos.slug, eventSlug: t.eventSlug })
        );
    }

    async _sellText({ t, fill, pos, pnl, totalPnl, remaining, basisUsd }, redeem) {
        const kind = redeem ? "REDEEM" : "SELL";
        const title = this.closeTitle;
        const market = {
            slug: pos?.slug || t?.slug,
            outcome: pos?.outcome || t?.outcome,
            title: t?.title || pos?.title,
        };
        const botUsd = fill?.usd ?? 0;
        const botPrice = fill?.priceAvg ?? 0;
        const left = remaining?.shares > 0
            ? `\nRemaining: ${fmt.shares(remaining.shares)} shares @ ${fmt.cents(remaining.costUsd / remaining.shares)}c  ($${fmt.usd(remaining.costUsd)})`
            : `\nRemaining: flat`;
        const vs = redeem && t?.price == null
            ? `\nResolved @ ${fmt.cents(botPrice)}c  $${fmt.usd(botUsd)}` +
              (basisUsd != null ? `  (basis $${fmt.usd(basisUsd)})` : "")
            : this._vsBlock(t, fill, botPrice, botUsd);
        const mark = pnlIcon(pnl);
        return (
            `${lead([mark])}${esc(title)}\n\n` +
            `${await this._header(t, market)}\n` +
            vs +
            `\n\n${kind}: ${fmt.shares(fill?.shares || 0)} shares  $${fmt.usd(botUsd)}` +
            `\nPnL: ${mark ? mark + " " : ""}${fmt.pnl(pnl)}  |  Total: ${fmt.pnl(totalPnl)}` +
            left +
            links({ slug: t?.eventSlug || t?.slug || market.slug, eventSlug: t?.eventSlug || pos?.eventSlug })
        );
    }
}
