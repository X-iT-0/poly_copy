// Debug utility: prints the target wallet's live fills without trading.
// Run: npm run listen
import { loadConfig } from "../src/config.js";
import { Logger, fmt } from "../src/logger.js";
import { TargetWatcher } from "../src/watcher.js";

const cfg = loadConfig();
const log = new Logger("logs");

log.info(`Listening for trades from ${cfg.targetAddresses.join(", ")} (no orders will be placed)`);
const watcher = new TargetWatcher(cfg, log, (t) => {
    log.info(`>>> ${t.target} ${t.side} ${fmt.shares(t.size)} @ ${fmt.cents(t.price)}c ($${fmt.usd(t.usdSize)}) | ${t.slug} : ${t.outcome} [${t.source}]`);
});
watcher.start();
