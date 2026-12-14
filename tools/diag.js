// Diagnostic: raw RTDS firehose stats + target hits. Run: node --env-file=.env tools/diag.js
import WebSocket from "ws";

const targets = new Set(
    String(process.env.POLYMARKET_TARGET_ADDRESS || "")
        .split(",")
        .map((s) => s.trim().toLowerCase())
        .filter(Boolean)
);
for (let i = 1; i <= 32; i++) {
    const addr = (process.env[`TARGET_${i}`] || "").trim().toLowerCase();
    if (addr) targets.add(addr);
}
const ws = new WebSocket("wss://ws-live-data.polymarket.com");
let count = 0;
const byType = {};

ws.on("open", () => {
    console.log("connected");
    ws.send(JSON.stringify({
        action: "subscribe",
        subscriptions: [
            { topic: "activity", type: "orders_matched" },
            { topic: "activity", type: "trades" },
        ],
    }));
    setInterval(() => ws.readyState === WebSocket.OPEN && ws.send("ping"), 5000);
});

ws.on("message", (d) => {
    const text = d.toString();
    if (!text.startsWith("{")) { console.log("non-json:", text.slice(0, 80)); return; }
    let m;
    try { m = JSON.parse(text); } catch { return; }
    count++;
    byType[`${m.topic}/${m.type}`] = (byType[`${m.topic}/${m.type}`] || 0) + 1;
    const p = m.payload || {};
    const wallet = (p.proxyWallet || p.user || "").toLowerCase();
    if (targets.has(wallet)) {
        console.log(`TARGET HIT ${wallet} [${m.type}] ${p.side} ${p.size} @ ${p.price} ${p.slug} tx=${(p.transactionHash || "").slice(0, 14)}`);
    }
});

ws.on("close", (c, r) => console.log("closed", c, r.toString()));
ws.on("error", (e) => console.log("error", e.message));

setInterval(() => console.log(`--- ${new Date().toLocaleString("en-US", { timeZone: "America/New_York", hour12: false })} ET total=${count}`, JSON.stringify(byType)), 15000);
