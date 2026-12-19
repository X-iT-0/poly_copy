/**
 * Feed speed test: Polymarket RTDS vs the PolyEdge mempool stream, side by side.
 * Places no orders and does not change the PolyEdge stream's address list.
 *
 *   npm run feedrace -- [--minutes 20] [--stream <id>] [--wallets 0xa,0xb] [--add 0xc]
 *
 * Wallets default to whatever the PolyEdge stream already filters on.
 * --add puts extra wallets on the stream for the test only; the stream's
 * original wallet list is restored when the test ends (or on Ctrl+C). Results
 * go to logs/feedrace-test/feedrace.jsonl and a summary prints at the end.
 */
import fs from "node:fs";
import { TargetWatcher } from "../src/watcher.js";
import { SeenSet } from "../src/seen.js";
import { PolyEdgeFeed } from "../src/polyedge.js";
import { FeedRace } from "../src/feedrace.js";

const arg = (name, def) => {
    const i = process.argv.indexOf(`--${name}`);
    return i > 0 ? process.argv[i + 1] : def;
};
const minutes = Number(arg("minutes", 20));
const key = (process.env.POLYEDGE_KEY || "").trim();
if (!key) { console.error("POLYEDGE_KEY is not set in .env"); process.exit(1); }

const dir = "logs/feedrace-test";
fs.mkdirSync(dir, { recursive: true });
const stamp = () => new Date().toLocaleTimeString("en-US", { timeZone: "America/New_York", hour12: false });
const log = {
    info: (m) => console.log(`${stamp()} ${m}`),
    warn: (m) => console.log(`${stamp()} WARN ${m}`),
    error: (m) => console.log(`${stamp()} ERROR ${m}`),
};

const base = (process.env.POLYEDGE_STREAM_URL || "https://stream.polyedge.dev").replace(/\/+$/, "");
const list = await (await fetch(`${base}/streams`, { headers: { "X-PolyEdge-Key": key } })).json();
const streams = list?.data || [];
const stream = streams.find((s) => s.id === (arg("stream") || process.env.POLYEDGE_STREAM_ID)) || streams[0];
if (!stream) { console.error("No PolyEdge stream on this key. Create one in the console first."); process.exit(1); }
const original = stream.addresses.map((a) => a.toLowerCase());
const added = (arg("add") || "").split(",").map((s) => s.trim().toLowerCase()).filter((a) => /^0x[0-9a-f]{40}$/.test(a) && !original.includes(a));
const putAddresses = async (addresses) => {
    const res = await fetch(`${base}/streams/${stream.id}/subscription`, {
        method: "PUT",
        headers: { "X-PolyEdge-Key": key, "Content-Type": "application/json" },
        body: JSON.stringify({ addresses, tags: stream.tags || [], series: stream.series || [] }),
    });
    if (!res.ok) throw new Error(`PolyEdge update: HTTP ${res.status} ${(await res.text()).slice(0, 200)}`);
    return (await res.json()).addresses;
};
let restored = !added.length;
const restore = async () => {
    if (restored) return;
    restored = true;
    try {
        const back = await putAddresses(original);
        log.info(`Restored stream "${stream.name}" wallets: ${back.join(", ")}`);
    } catch (e) {
        log.error(`${e.message} - restore by hand: ${original.join(",")}`);
    }
};
if (added.length) {
    const now = await putAddresses([...original, ...added]);
    stream.addresses = now;
    log.info(`Stream "${stream.name}" temporarily filters: ${now.join(", ")}`);
    for (const sig of ["SIGINT", "SIGTERM"]) process.on(sig, () => restore().finally(() => process.exit(1)));
}
const wallets = (arg("wallets") || (added.length ? added : stream.addresses).join(",")).split(",").map((s) => s.trim().toLowerCase()).filter(Boolean);
fs.rmSync(`${dir}/feedrace.jsonl`, { force: true });
const missing = wallets.filter((w) => !stream.addresses.map((a) => a.toLowerCase()).includes(w));
if (missing.length) log.warn(`stream "${stream.name}" does not filter ${missing.join(", ")}: PolyEdge cannot see those`);

const cfg = {
    watchSet: new Set(wallets),
    get watchAddresses() { return [...this.watchSet]; },
    rtdsUrl: process.env.RTDS_WS_URL || "wss://ws-live-data.polymarket.com",
    dataApiHost: "https://data-api.polymarket.com",
    maxFillAgeSec: 0,
    polyedgeKey: key,
    polyedgeUrl: base,
    polyedgeStreamId: stream.id,
    polyedgeStreamName: stream.name,
    polyedgeMaxAddresses: 0,
    polyedgeTrade: false,
};

const race = new FeedRace(dir, log, ["ws", "polyedge"]);
const watcher = new TargetWatcher(cfg, log, () => {}, new SeenSet(dir, null), dir);
watcher.setRace(race);
const pe = new PolyEdgeFeed(cfg, log, (p, src) => watcher.ingest(p, src));
pe._syncAddresses = async () => {}; // read-only: leave the stream's filter as it is
watcher.start();
pe.start();
log.info(`Racing RTDS vs PolyEdge stream "${stream.name}" for ${minutes} min on ${wallets.length} wallet(s)`);

setTimeout(async () => {
    pe.stop();
    watcher.stop();
    race.stop();
    const s = race.summary();
    console.log("\n=== RESULT ===");
    console.log(`fills seen: ${s.fills} | by both: ${s.both} | PolyEdge first: ${s.polyedgeFirst} | only RTDS: ${s.only.ws} | only PolyEdge: ${s.only.polyedge}`);
    if (s.both) console.log(`PolyEdge lead (ms, + = PolyEdge earlier): median ${s.medianLeadMs}, p10 ${s.p10LeadMs}, p90 ${s.p90LeadMs}`);
    console.log(`PolyEdge frames ${pe.stats.frames}, connects ${pe.stats.connects}. Rows: ${dir}/feedrace.jsonl`);
    await restore();
    setTimeout(() => process.exit(0), 300);
}, minutes * 60_000);
