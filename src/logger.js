import fs from "node:fs";
import path from "node:path";

// All displayed times are US Eastern, matching Polymarket's own UI/market
// naming (e.g. "December 14, 3:50AM-3:55AM ET" windows).
const ET_FMT = new Intl.DateTimeFormat("en-US", {
    timeZone: "America/New_York",
    year: "numeric", month: "2-digit", day: "2-digit",
    hour: "2-digit", minute: "2-digit", second: "2-digit",
    hourCycle: "h23",
});

function etParts(d) {
    const o = {};
    for (const part of ET_FMT.formatToParts(d)) o[part.type] = part.value;
    return o;
}

function ts() {
    const d = new Date();
    const o = etParts(d);
    const ms = String(d.getMilliseconds()).padStart(3, "0");
    return `${o.year}-${o.month}-${o.day} ${o.hour}:${o.minute}:${o.second}.${ms} ET`;
}

export class Logger {
    constructor(dir) {
        fs.mkdirSync(dir, { recursive: true });
        this.botStream = fs.createWriteStream(path.join(dir, "bot.log"), { flags: "a" });
        // trades.log contains ONLY matched buy/sell lines
        this.tradeStream = fs.createWriteStream(path.join(dir, "trades.log"), { flags: "a" });
        // result.log tracks per-close PnL and running total
        this.resultStream = fs.createWriteStream(path.join(dir, "result.log"), { flags: "a" });
        this.skipStream = fs.createWriteStream(path.join(dir, "skipped.log"), { flags: "a" });
    }

    _write(level, msg) {
        const line = `[${ts()}] ${level} ${msg}`;
        console.log(line);
        this.botStream.write(line + "\n");
    }

    /**
     * Copy skipped (filter, cap, no fill, …). skipped.log + console + bot.log.
     * `reason` is why; `detail` is optional market/target context.
     */
    skip(reason, detail = "") {
        const body = detail ? `${reason} | ${detail}` : reason;
        const line = `[${ts()}] ${body}`;
        console.log(line);
        this.skipStream.write(line + "\n");
        this.botStream.write(`[${ts()}] SKIP  ${body}\n`);
    }

    info(msg) { this._write("INFO ", msg); }
    warn(msg) { this._write("WARN ", msg); }
    error(msg) { this._write("ERROR", msg); }

    /** Buy/sell log lines - mirrored to console, bot.log and trades.log */
    trade(msg) {
        const line = `[${ts()}] ${msg}`;
        console.log(line);
        this.tradeStream.write(line + "\n");
        this.botStream.write(`[${ts()}] TRADE ${msg}\n`);
    }

    /** PnL result lines - mirrored to console, bot.log and result.log */
    result(msg) {
        const line = `[${ts()}] ${msg}`;
        console.log(line);
        this.resultStream.write(line + "\n");
        this.botStream.write(`[${ts()}] RESULT ${msg}\n`);
    }
}

export const fmt = {
    cents(price) {
        const c = price * 100;
        return (Math.round(c * 10) / 10).toString();
    },
    usd(x) {
        return x.toFixed(2);
    },
    pnl(x) {
        const v = Math.round(x * 100) / 100;
        return `${v >= 0 ? "+" : "-"}$${Math.abs(v).toFixed(2)}`;
    },
    shares(x) {
        return (Math.round(x * 100) / 100).toString();
    },
    /**
     * `[Target 008]` or `[Target 008 - 1%]` when copy ratio is known.
     * Pass the trade object (`t`) or a numeric index.
     */
    targetTag(tOrN, pct) {
        const isObj = tOrN && typeof tOrN === "object";
        const i = Number(isObj ? tOrN.n : tOrN);
        const idx = !Number.isFinite(i) || i <= 0 ? "???" : String(Math.trunc(i)).padStart(3, "0");
        let extra = "";
        if (isObj && tOrN.copyLabel) extra = tOrN.copyLabel;
        else {
            const p = isObj ? tOrN.copyPct : pct;
            if (p != null && Number.isFinite(Number(p))) {
                const n = Number(p);
                extra = `${Number.isInteger(n) ? n : Math.round(n * 100) / 100}%`;
            }
        }
        return extra ? `[Target ${idx} - ${extra}]` : `[Target ${idx}]`;
    },
    /** HH:MM:SS.mmm in US Eastern time, like Polymarket's own clocks. */
    clock(input) {
        const d = input instanceof Date ? input
            : typeof input === "number"
                ? new Date(input > 1e12 ? input : input * 1000)
                : new Date();
        if (Number.isNaN(d.getTime())) return "--:--:--.---";
        const o = etParts(d);
        return `${o.hour}:${o.minute}:${o.second}.${String(d.getMilliseconds()).padStart(3, "0")}`;
    },
};
