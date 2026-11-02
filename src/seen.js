import path from "node:path";
import { DebouncedJsonStore } from "./persist.js";

const SEEN_TTL_MS = 7 * 24 * 60 * 60_000;

/**
 * Fill-level dedup shared by every feed.
 *
 * The same fill arrives from PolyNode (pending, seconds early), from the
 * Polymarket socket, and from the REST poll. Whichever gets there first wins;
 * the rest are dropped. Keys are built from the transaction hash so all three
 * sources agree on them.
 */
export class SeenSet {
    constructor(dir = "logs", logger = null) {
        this.store = new DebouncedJsonStore(path.join(dir, "seen.json"), 500);
        this.log = logger;
        this.seen = new Map();
        this.owners = new Map();   // tx:token:side -> feed family that owns it
        this.ownerExp = new Map();
        this.copied = new Set();   // actually FAKed — late feeds must not re-copy
        this.fillFamily = new Map();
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

    /**
     * Which feed a fill came from. PolyNode reports every leg of a match
     * separately; the Polymarket feeds report the match as one aggregated row
     * at an average price. Same trade, different numbers - so per-fill keys
     * alone would let the same trade through twice.
     */
    _family(source) {
        return String(source || "").startsWith("polynode") ? "polynode" : "polymarket";
    }

    _ownerKey(parts) {
        return parts.txHash ? `own:${parts.txHash}:${parts.asset}:${parts.side}` : "";
    }

    /** True if this tx/token/side was already claimed by `family`. */
    claimedBy(parts, family) {
        const owner = this._ownerKey(parts);
        if (owner && this.owners.get(owner) === family) return true;
        const k = this.key(parts);
        return this.fillFamily.get(k) === family;
    }

    /** Call after we actually fire a copy so PEAK cannot double-buy. */
    markCopied(parts) {
        this.copied.add(this.key(parts));
        const owner = this._ownerKey(parts);
        if (owner) this.copied.add(owner);
    }

    /**
     * True if this fill is new, recording it in the same step.
     *
     * PolyNode pending always wins over RTDS/poll so a same-block copy can
     * still fire after a late feed noticed the tx. Late feeds never steal
     * from pending. Once markCopied() ran, nobody copies again.
     */
    claim(parts) {
        const exp = Date.now() + SEEN_TTL_MS;
        const family = this._family(parts.source);
        const isPending = parts.source === "polynode-pending";
        const k = this.key(parts);
        const owner = this._ownerKey(parts);

        if (this.copied.has(k) || (owner && this.copied.has(owner))) return false;

        if (owner) {
            const claimed = this.owners.get(owner);
            if (claimed && claimed !== family) {
                const steal = isPending && claimed === "polymarket";
                if (!steal) return false;
            }
            this.owners.set(owner, family);
            this.ownerExp.set(owner, exp);
        }

        if (this.seen.has(k) && !isPending) return false;
        this.seen.set(k, exp);
        this.fillFamily.set(k, family);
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
