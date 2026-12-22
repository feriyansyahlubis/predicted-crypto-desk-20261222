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
  exits non-zero. HTTP calls retry transient network/5xx/429 errors with
  backoff; order retries reuse the same `client_order_id`, which the venue
  treats as an idempotent replay.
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
  After the boundary the desk rebuilds from small.
- **Split lock.** At +$90 split profit or −$70 split loss the desk flattens
  and stops trading that split.
- **Heartbeat fills.** The race needs at least 10 fills. If order pace falls
  behind (roughly one order per two hours) the desk makes one small
  $750 heartbeat trade — a trim if already exposed, otherwise a buy of the
  least-weak symbol — instead of churning constantly.
- **Tagged orders.** Every order's `client_order_id` is
  `mf1.<MF_COMMIT8>.<n>` with a persistent counter that is saved *before*
  the order is sent, so a crash can never reuse a number.
- **State** (counter, last prices, split equity) lives outside the repo in
  `~/.makefun/predicted-crypto-race-01-state.json`, written atomically.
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
