import path from "node:path";
import { DebouncedJsonStore } from "./persist.js";

const SEEN_TTL_MS = 7 * 24 * 60 * 60_000;

/**
 * Fill-level dedup shared by every feed.
 *
 * The same fill arrives from the PolyEdge mempool stream and from the
 * Polymarket activity socket. Whichever gets there first wins; the rest are
 * dropped. Keys are built from the transaction hash so both sources agree.
 */
export class SeenSet {
    constructor(dir = "logs", logger = null) {
        this.store = new DebouncedJsonStore(path.join(dir, "seen.json"), 500);
        this.log = logger;
        this.seen = new Map();
        this.owners = new Map();   // tx:token:side -> feed family that owns it
        this.ownerExp = new Map();
        this.copied = new Set();   // actually FAKed — late feeds must not re-copy
        this._persistTimer = null;
        this._load();
    }

    _load() {
        const raw = this.store.load({});
        const now = Date.now();
        let n = 0;
        for (const [k, v] of Object.entries(raw || {})) {
            if (k.startsWith("own:")) {
                const [family, exp] = String(v).split("|");
                if (Number(exp) > now) {
                    this.owners.set(k, family);
                    this.ownerExp.set(k, Number(exp));
                }
                continue;
            }
            if (Number(v) > now) {
                this.seen.set(k, Number(v));
                n++;
            }
        }
        if (n > 0) this.log?.info(`Restored ${n} seen trade key(s) (dedup)`);
    }

    _persist() {
        const obj = {};
        for (const [k, exp] of this.seen) obj[k] = exp;
        for (const [k, family] of this.owners) obj[k] = `${family}|${this.ownerExp.get(k)}`;
        this.store.schedule(obj);
    }

    _schedulePersist() {
        if (this._persistTimer) return;
        this._persistTimer = setTimeout(() => {
            this._persistTimer = null;
            this._persist();
        }, 500);
        if (typeof this._persistTimer.unref === "function") this._persistTimer.unref();
    }

    /** Key for one individual fill. */
    key({ txHash, asset, side, price, size, timestamp }) {
        const fill = `${Number(price).toFixed(4)}:${Number(size).toFixed(2)}`;
        if (txHash) return `tx:${txHash}:${asset}:${side}:${fill}`;
        return `ft:${timestamp}:${asset}:${side}:${fill}`;
    }

    _ownerKey(parts) {
        return parts.txHash ? `own:${parts.txHash}:${parts.asset}:${parts.side}` : "";
    }

    /** Call after we actually fire a copy so a late feed cannot double-buy. */
    markCopied(parts) {
        this.copied.add(this.key(parts));
        const owner = this._ownerKey(parts);
        if (owner) this.copied.add(owner);
    }

    /**
     * True if this fill is new, recording it in the same step. The first feed
     * to report a tx/token/side owns it; once markCopied() ran, nobody copies
     * again.
     */
    claim(parts, family = "polymarket") {
        const exp = Date.now() + SEEN_TTL_MS;
        const k = this.key(parts);
        const owner = this._ownerKey(parts);

        if (this.copied.has(k) || (owner && this.copied.has(owner))) return false;

        if (owner) {
            const held = this.owners.get(owner);
            // Another feed already reported this tx/token/side: it is the same fill.
            if (held && held !== family) return false;
            if (!held) {
                this.owners.set(owner, family);
                this.ownerExp.set(owner, exp);
            }
        }

        if (this.seen.has(k)) return false;
        this.seen.set(k, exp);
        this._schedulePersist();
        return true;
    }

    gc() {
        const now = Date.now();
        let changed = false;
        for (const [k, exp] of this.seen) {
            if (exp < now) {
                this.seen.delete(k);
                changed = true;
            }
        }
        for (const [k, exp] of this.ownerExp) {
            if (exp < now) {
                this.ownerExp.delete(k);
                this.owners.delete(k);
                changed = true;
            }
        }
        if (changed) this._schedulePersist();
    }

    flush() {
        clearTimeout(this._persistTimer);
        this._persistTimer = null;
        this._persist();
        this.store.flushSync();
    }
}
