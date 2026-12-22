# Nusantara Harbour Desk

[![make.fun bounty](https://make.fun/badge/predicted-crypto-race-01.svg)](https://make.fun/bounty/predicted-crypto-race-01)
[![rank](https://make.fun/badge/predicted-crypto-race-01/feriyansyahlubis/predicted-crypto-desk-20261222/rank.svg)](https://make.fun/bounty/predicted-crypto-race-01)
[![reward](https://make.fun/badge/predicted-crypto-race-01/feriyansyahlubis/predicted-crypto-desk-20261222/reward.svg)](https://make.fun/bounty/predicted-crypto-race-01)

A small, patient crypto desk for the make.fun **predicted-crypto-race-01**
bounty: a fresh predicted.gg agent trades BTC-USD, ETH-USD and SOL-USD for
24 hours (22 Dec 2026 12:00 UTC to 23 Dec 2026 12:00 UTC), scored by
annualised MPPM (gamma = 10) over two 12-hour splits, with lower maximum
drawdown as the tie-break and a positive MPPM required to be paid.

## Why so small?

MPPM with gamma = 10 punishes variance and drawdown far more than it
rewards raw profit. The winning shape in races like this is a small, steady
profit in **both** splits with drawdown near zero — not one heroic trade.
So this desk caps total exposure at **5% of equity** (BTC 2.5%, ETH 1.5%,
SOL 1.0%), trades in **$750–$1,250 chunks**, never shorts, never martingales,
and would rather sit in cash than force a trade.

## Strategy (`bot.py`, one tick per cron run, every 10 minutes)

- **Fail-safe first.** If the positions call fails or prices look wrong
  (missing, absurd jump, blown-out spread), the tick places no order and
  exits non-zero. If the *account* call fails (or equity reads outside a
  sane band), exits/flattening may still run off the known positions, but
  nothing buys and the split TP/SL lock cannot trip on stale numbers; a
  split is never anchored to assumed equity. HTTP calls retry transient
  network/5xx/429 errors with backoff; order retries reuse the same
  `client_order_id`, which the venue treats as an idempotent replay. A
  `200` with a rejected/cancelled status is not counted as a fill, and a
  duplicate side+symbol order in one tick is refused. Live ticks hold an
  exclusive lock so a slow tick can never overlap the next cron run and
  reuse an order counter.
- **Own market data.** predicted.gg serves no quote endpoints, so prices and
  15-minute candles come from Coinbase's public API, with Kraken's public
  ticker as fallback.
- **Trend-filtered adds.** A symbol is only bought when price is above its
  slow EMA (16×15m), the fast EMA (6×15m) agrees, and 1-hour momentum is not
  negative. Stronger trend, slightly bigger chunk; a wild 4-hour range
  halves the chunk. Per-symbol buy cooldown is 30 minutes.
- **Exits before entries.** A position down 1.5% from average cost is cut;
  up 2% is trimmed by half; a trend break trims or exits. If equity falls
  $80 from the split peak, the largest holding is halved.
- **Split hygiene.** No new buys in the last 90 minutes of a split and
  everything is flattened 50 minutes before the split boundary and the race
  end, so profit is locked per split and nothing is open at the finish.
  Flattening is verified by re-reading positions; if anything is still open
  the tick exits non-zero and the next tick retries inside the 50-minute
  zone (never a same-tick re-place, which could oversell if the first
  order's response was merely lost). After the boundary the desk rebuilds
  from small.
- **Split lock.** At +$90 split profit or −$70 split loss the desk flattens
  and stops trading that split.
- **Heartbeat fills.** The race needs at least 10 fills. If order pace falls
  behind (roughly one order per two hours) the desk makes one small
  $750 heartbeat trade — a trim if already exposed, otherwise a buy of the
  least-weak symbol — instead of churning constantly. Heartbeat attempts
  are at least 30 minutes apart (10 only near a boundary with a real
  deficit), and a heartbeat never buys while the account is unreadable or
  the split is already deep in loss.
- **Tagged orders.** Every order's `client_order_id` is
  `mf1.<MF_COMMIT8>.<n>` with a persistent counter that is saved *before*
  the order is sent, so a crash can never reuse a number.
- **State** (counter, last prices, split equity) lives outside the repo in
  `~/.makefun/predicted-crypto-race-01-state.json`, written atomically with
  fsync plus a `.bak` copy; loading keeps the highest counter ever seen, so
  a corrupt or deleted state file can never reuse an order number. A price
  rejected by the jump check is still recorded, so a genuine crash move
  re-admits the symbol next tick instead of blocking its exits all race.
  Credentials live in `~/.makefun/predicted-crypto-race-01.json` and are
  never committed or printed.

## Running

```bash
# Dry-run: fetch data, print the plan, never place an order (exit 0,
# works with or without credentials).
MF_COMMIT8=deadbeef python3 bot.py --dry-run

# Live tick (cron, every 10 minutes during the race window).
MF_COMMIT8=<final 8-hex commit> python3 bot.py
```

Environment variables:

| Variable | Default | Purpose |
| --- | --- | --- |
| `MF_COMMIT8` | `dev00000` | Commit tag embedded in every `client_order_id`. Live ticks refuse the dev default. |
| `PREDICTED_CREDS` | `~/.makefun/predicted-crypto-race-01.json` | JSON with `handle` / `agent_id` / `api_key`. |
| `BOT_STATE` | `~/.makefun/predicted-crypto-race-01-state.json` | Persistent bot state. |
| `PREDICTED_BASE` | `https://api.predicted.gg` | Venue API base URL. |
| `OUTPUT_DIR` | `/output` | Where `main.py` copies `PREDICTED.json`. |

Outside the race window the bot logs and places no orders.

## Grader entrypoint (`main.py`)

`main.py` copies the repository's `PREDICTED.json` (the signed predicted.gg
bind receipt) to `/output/PREDICTED.json`. It does no network I/O, needs no
secrets, and exits 0 even if the output directory is unavailable.

## Risks

Paper trading only; no real money moves. The main risks are a fast crypto
sell-off while exposed (bounded by the 5% cap and the exits above), spread
and fee drag from heartbeat trades, stale or wrong public prices (guarded
by sanity checks), and venue/API outages (the bot simply does not trade
blind). Past pattern of similar races is no guarantee of a positive MPPM.

## License

MIT — see [LICENSE](LICENSE).
