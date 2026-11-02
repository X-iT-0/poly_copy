import fs from "node:fs";
import path from "node:path";

/**
 * Debounced JSON writer. Mutate state in memory freely; disk sync happens
 * off the order hot-path so writeFileSync never stalls signing/posting.
 */
export class DebouncedJsonStore {
    constructor(file, delayMs = 250) {
        this.file = file;
        this.delayMs = delayMs;
        this._timer = null;
        this._pending = null;
        this._writing = false;
        this._dirty = false;
        fs.mkdirSync(path.dirname(file), { recursive: true });
    }

    load(fallback) {
        try {
            if (!fs.existsSync(this.file)) return fallback;
            return JSON.parse(fs.readFileSync(this.file, "utf8"));
        } catch {
            return fallback;
        }
    }

    schedule(data) {
        this._pending = data;
        this._dirty = true;
        if (this._timer) return;
        this._timer = setTimeout(() => this.flush(), this.delayMs);
        // Don't keep the process alive solely for a pending save.
        if (typeof this._timer.unref === "function") this._timer.unref();
    }

    /**
     * Blocking write, for shutdown. flush() only *starts* an async write, so a
     * process that exits promptly after it can lose the last state change -
     * which would make result.log's running total regress on restart.
     */
    flushSync() {
        clearTimeout(this._timer);
        this._timer = null;
        if (!this._dirty || this._pending === null) return;
        this._dirty = false;
        try {
            fs.writeFileSync(this.file, JSON.stringify(this._pending));
        } catch { /* nothing useful to do while exiting */ }
    }

    flush() {
        clearTimeout(this._timer);
        this._timer = null;
        if (!this._dirty || this._pending === null) return;
        if (this._writing) {
            // Another write in flight; retry shortly.
            this._timer = setTimeout(() => this.flush(), 50);
            if (typeof this._timer.unref === "function") this._timer.unref();
            return;
        }
        const payload = JSON.stringify(this._pending);
        this._dirty = false;
        this._writing = true;
        const tmp = this.file + ".tmp";
        fs.promises.writeFile(tmp, payload)
            .then(() => fs.promises.rename(tmp, this.file))
            .catch(() => {
                // Fallback: direct write if rename fails on Windows mid-crash.
                try { fs.writeFileSync(this.file, payload); } catch { /* ignore */ }
            })
            .finally(() => {
                this._writing = false;
                if (this._dirty) this.flush();
            });
    }
}
