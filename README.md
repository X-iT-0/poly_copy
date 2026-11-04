# poly-coopy - Polymarket copy-trading bot

Mirrors every buy/sell of one or more target wallets in real time.

- **Language:** Node.js (v22+). Best fit for Windows here: the official Polymarket CLOB client is TypeScript/JS, and Node's event loop handles the WebSocket feed and order posting with minimal latency and no build step.
- **Feed:** Polymarket Real-Time Data Socket (`wss://ws-live-data.polymarket.com`, `activity` topic, `orders_matched` + `trades`). A light REST poll of the data-api runs as a safety net for dropped socket messages.
- **Execution:** signed FAK (fill-and-kill) market orders posted straight to the CLOB. Market metadata (tick size, neg-risk, fee rate) is prefetched and cached per token, so repeat trades on a market are a single sign + POST.

## Setup

```powershell
npm install
npm start
```

`DRY_RUN=true` is the default - the bot logs what it *would* do without placing orders. Set `DRY_RUN=false` in `.env` to trade for real.

## Running under pm2

```bash
npm run build
pm2 start ecosystem.config.cjs
pm2 logs copy
```

The bot loads `.env` itself (`src/env.js`), so pm2, systemd and cron all work
without passing `--env-file`. Variables already set in the environment win over
`.env`, so `pm2 restart copy --update-env` can override any setting.

To just watch the target's live activity without any trading logic:

```powershell
npm run listen
```

## Feeds: PolyNode first

With `POLYNODE_KEY` set, the primary feed is PolyNode's decoded mempool stream -
the target's fills arrive **before** the transaction confirms on Polygon.
The socket asks only for **pending** fills (confirmed copies of the same trade
are unused) and skips the historical snapshot on connect, so billed transfer
stays on live target activity.
Measured against the Polymarket activity socket on the same wallet, PolyNode was
first on 39/39 transactions with a median lead of **2.2 seconds**.

The Polymarket socket and the REST poll keep running as backups. A shared dedup
set means whichever feed sees a fill first is the one that gets copied.

That dedup works at the transaction level, not just per fill: PolyNode reports
every leg of a match separately while the Polymarket feeds report one aggregated
row at an average price, so a `(transaction, token, side)` tuple is owned by the
feed that reports it first and the others are locked out of it.

Two things to know:

- Fills are copied while still **pending**, so in principle a copied trade could
  fail to confirm. That is the trade being made for the head start.
- Only the target's own signed orders are copied. The wallet filter delivers the
  whole settlement bundle, and the counterparty view of a fill carries the
  opposite token and the complement price (a 70c buy of Down looks like a 30c
  sell of Up), which would otherwise copy as a phantom trade in the wrong
  direction.

| Variable | Meaning | Default |
| --- | --- | --- |
| `POLYNODE_KEY` | PolyNode API key; unset = Polymarket feeds only | - |
| `POLYNODE_WS_URL` | Override the socket endpoint | `wss://ws.polynode.dev/ws` |

## Execution: fast by default

The instant a target fill is seen, the bot signs and posts a **FAK market order**
with a limit of `target price + MAX_SLIPPAGE_CENTS`. Nothing waits and nothing
rests. It never declines a trade locally either - a WebSocket book snapshot is
milliseconds stale on fast markets, so the order is posted and the exchange
decides; a real miss returns "no orders found to match".

Copies of the same token run in parallel, so a target order that prints as
several fills is mirrored at once rather than one round-trip at a time. Sells
and settlements still wait for every buy in flight on that token, since they
read the position.

`MAX_SLIPPAGE_CENTS` is the only thing standing between you and a bad fill. At
`100` there is no protection at all (buy to 99.9c, sell to 0.1c) and the bot
warns about it at startup; something like `3` fills nearly everything while
still refusing a runaway book.

### Patient mode (`PASSIVE_MODE=true`)

Optional alternative that never pays worse than the target did: cross only when
the book is already at/through the target's price, otherwise rest a *post-only*
maker order there and work it for `PASSIVE_WAIT_MS`. Better prices, but it
misses fast markets - and the CLOB will not rest an order below 5 shares or $1,
so small copies are taken rather than rested.

| Variable | Meaning | Default |
| --- | --- | --- |
| `PASSIVE_MODE` | `true` = patient/maker-first instead of immediate FAK | `false` |
| `PASSIVE_WAIT_MS` | How long to work a resting order before cancelling | `1500` |
| `PASSIVE_POLL_MS` | REST poll cadence backstopping the user socket | `250` |
| `PASSIVE_FALLBACK` | Cross after a passive timeout: `none`, `sell`, `both` | `both` |

Nothing needs to be added to `.env` - the defaults apply as-is.

## Dashboard: simulated copy wallets

While the bot runs, open **http://127.0.0.1:4600** (`UI_PORT`, `0` disables it).
Each *copy wallet* paper-trades one target wallet with its own settings and books:

- **Deposit** - starting capital. Raising it later deposits, lowering it withdraws.
- **Copy delay** - how long after the target's fill is detected before the copy is sent.
- **Sizing** - % of the target's trade or a fixed USD amount, clamped by min/max per trade
  and a max per market, plus slippage limit, share-price band and sell mode.
- **Fees** - on by default: each fill pays Polymarket's real taker fee,
  `shares × rate × p × (1 − p)` per matched level (rounded to 5 decimals), with `rate`
  read from the market's own fee schedule (Gamma `feeSchedule`: crypto 0.07, sports
  0.03-0.05, politics 0.04, geopolitics free...). As on the exchange, a buy pays the fee in
  shares (you receive fewer) and a sell pays it in USDC (smaller proceeds). The dry-run live
  bot charges the same fees, so its book and Telegram PnL are net of fees too.
- **Start / Pause / Reset / Delete**, all live - no restart needed. Wallets added here are
  subscribed on the feed immediately.

Fills are simulated against the **real CLOB order book at the moment the delayed copy
fires**: asks (or bids) are walked level by level up to the slippage limit, so a thin or
moved book gives a partial fill or no fill, exactly as a FAK would. Each round trip on a
market is one *copy* row - opened by the first copied buy, reduced by copied sells, closed
when the target exits or the market resolves - with target vs. our price, lag, and PnL.

The **Executions** tab lists every target fill next to the copy made from it: the target's
price, shares and USD, and the real book when we detected the fill. Polymarket matches
off-chain, so that book is already *after* the target's own fill and shows what was left at
their price. Next to it: our copy's status (filled / partial / failed / skipped / pending),
price, shares, the levels it took, and the real book it executed against. Click a row for
both books side by side and the difference in price, shares, USD and time. The live
bot keeps the same records for its own orders in `logs/executions.json`.

Paper wallets never place orders and are separate from the live bot: live copying still
uses only the `.env` targets (`TARGET_1`...). Each `.env` target gets one paused wallet
the first time it appears. State lives in `logs/sim.json`. The server binds to `127.0.0.1` only,
since the process holds your private key; reach it remotely through an SSH tunnel
(`ssh -L 4600:127.0.0.1:4600 server`), never by exposing the port.

## Settings (`.env`)

| Variable | Meaning |
| --- | --- |
| `TARGET_1`, `TARGET_2`, … | Wallet to copy. Add another `TARGET_N` block per extra wallet |
| `TARGET_N_COPY_TIERS` | That target's tiered copy % by buy size, `maxUsd:percent` pairs (e.g. `10:50,50:20,100:10,500:2`) |
| `TARGET_N_COPY_PERCENT` | That target's flat % fallback when its `COPY_TIERS` is empty |
| `TARGET_N_FINAL_PERCENT` | That target's scale after the tier percent; `100` = unchanged, `50` = buy half of the tier amount |
| `TARGET_N_PRICE_MIN` / `TARGET_N_PRICE_MAX` | That target's buy-price band ($/share). Unset = `0`..`1` (no filter) |
| `MIN_TARGET_BUY_USD` | Ignore target buys smaller than this (dust filter) |
| `MIN_POSITION_USD` / `MAX_POSITION_USD` | `MAX` is the total open value per token. Further copies of that token are skipped once at cap |
| `PEAK_ENABLE` | `true` = also copy PolyNode fills after the target tx is already in a block. `false` = pending only (same-block). RTDS is off when `POLYNODE_KEY` is set |
| `MAX_SLIPPAGE_CENTS` | Accept fills up to this many cents worse than the target's price |
| `SELL_MODE` | `proportional` (sell the fraction the target sold) or `full` (close everything) |
| `BUY_COOLDOWN_MS` | One target order can print as several fills; ignore repeat buy fills on the same token for this long |
| `SIGNATURE_TYPE` | 0 = EOA, 1 = email/Magic proxy, 2 = browser-wallet proxy; empty = auto-detect |
| `DRY_RUN` | `true` = simulate, `false` = live |
| `TELEGRAM_BOT_TOKEN` / `TELEGRAM_CHAT_ID` | Optional. Alerts on bot fill, close, and redeem. Multiple chat ids, comma-separated |
| `TELEGRAM_FILL_TITLE` / `TELEGRAM_CLOSE_TITLE` | Telegram message titles for buys vs sells/redeems |

## Logs

- `logs/trades.log` - **buy/sell lines only**. Each line is target vs bot (number, time, price, amount). Sells keep realized PnL:

```text
[2026-07-18 18:40:12.101] btc-updown-5m-1784412900 : Up : [Target 001] 18:40:11.880 62c $250.00 VS 18:40:12.101 62c $25.00 : BUY
[2026-07-18 18:44:03.870] btc-updown-5m-1784412900 : Up : [Target 001] 18:44:03.610 71c $250.00 VS 18:44:03.870 71c $28.63 : SELL : PnL : +$3.63
```

The close line is target sell vs bot sell, then realized PnL. Resolution closes use `RESOLVE` instead of `T#`. Partial closes log the fraction that was sold; the remainder keeps its average open price.

- `logs/bot.log` - full activity (target trades seen, fills, skips, errors).
- `logs/state.json` - open positions, survives restarts.

## Notes

- Wallet, API and target settings come from `.env` (`POLYMARKET_PRIVATE_KEY`, `POLYMARKET_ADDRESS`, `TARGET_1` / `TARGET_2` / …). Each target has its own `TARGET_N_COPY_TIERS`, `TARGET_N_COPY_PERCENT`, `TARGET_N_FINAL_PERCENT`, and `TARGET_N_PRICE_MIN` / `TARGET_N_PRICE_MAX`.
- Your wallet must already have USDC on Polygon and Polymarket allowances set (any account that has traded on polymarket.com does).
- Buys are sized from the target's fill value, clamped to your min/max; sells mirror the target's exit (proportional or full).
