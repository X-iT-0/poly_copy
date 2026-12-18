import axios from "axios";
import { HttpsProxyAgent } from "https-proxy-agent";
import { ProxyAgent, setGlobalDispatcher } from "undici";

/**
 * Optional outbound HTTP proxy (PROXY_URL), applied process-wide on import.
 *
 * Accepts `http://user:pass@host:port` or the vendor shorthand
 * `host:port:user:pass` / `host:port`.
 *
 * Covered: global fetch (viem RPC, data-api, gamma, telegram, book polls) via
 * undici's global dispatcher, and the CLOB client's axios calls (API-key
 * derivation, order version, posts). The executor's fast order path builds
 * its own ProxyAgent from `proxyUrl`. WebSocket feeds stay direct: they are
 * read-only and not geoblocked, and the extra hop would only add latency.
 */
function parseProxyUrl(raw) {
    const v = (raw ?? "").trim();
    if (!v) return "";
    if (/^[a-z][a-z0-9+.-]*:\/\//i.test(v)) return v;
    const [host, port, user, pass] = v.split(":");
    if (!host || !port) throw new Error(`PROXY_URL is not a valid proxy: ${v}`);
    const auth = user ? `${encodeURIComponent(user)}:${encodeURIComponent(pass ?? "")}@` : "";
    return `http://${auth}${host}:${port}`;
}

/** Normalized proxy URL, or "" when no proxy is configured. */
export const proxyUrl = parseProxyUrl(process.env.PROXY_URL);

/** host:port of the proxy, without credentials, for logs. */
export const proxyLabel = proxyUrl ? new URL(proxyUrl).host : "";

if (proxyUrl) {
    setGlobalDispatcher(new ProxyAgent({ uri: proxyUrl, keepAliveTimeout: 30_000 }));
    // axios's built-in proxy does not tunnel HTTPS properly; hand it a CONNECT
    // agent and turn its own proxy handling off.
    const agent = new HttpsProxyAgent(new URL(proxyUrl), { keepAlive: true });
    axios.defaults.httpAgent = agent;
    axios.defaults.httpsAgent = agent;
    axios.defaults.proxy = false;
}
