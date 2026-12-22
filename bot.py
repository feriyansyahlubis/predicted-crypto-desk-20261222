#!/usr/bin/env python3
"""Nusantara Harbour Desk — one-tick trading bot for predicted-crypto-race-01.

Run once per cron tick (every 10 minutes). Each run:
  1. reads the account + open positions from predicted.gg (fail-safe: if the
     positions call fails, the bot exits non-zero and places NO order),
  2. reads public BTC/ETH/SOL prices + 15-minute candles (predicted.gg serves
     no quote endpoints; bots bring their own market data),
  3. decides at most one ordinary order (flattening may sell several),
  4. persists its state atomically and logs one compact line per decision.

Strategy in one paragraph: long-only, trend-filtered, tiny exposure.
Total exposure is capped at 5% of equity (BTC 2.5% / ETH 1.5% / SOL 1.0%),
orders are $750-$1,250 chunks, adds only happen in an uptrend, losers and
trend breaks are cut, and everything is flattened before each 12-hour split
boundary so profit is locked per split. The score is MPPM(gamma=10), which
punishes variance and drawdown far more than it rewards raw profit, so the
desk would rather sit in cash than force a trade. A slow heartbeat keeps the
fill count on pace (>=10 fills) without churning the spread.

Only the Python standard library is used. No secrets are printed or stored
in this repository: credentials live in ~/.makefun/predicted-crypto-race-01.json
(or $PREDICTED_CREDS) and state in ~/.makefun/predicted-crypto-race-01-state.json
(or $BOT_STATE), both outside the repo.
"""

from __future__ import annotations

import argparse
import copy
import fcntl
import http.client
import json
import math
import os
import re
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone
from decimal import ROUND_DOWN, Decimal, InvalidOperation
from pathlib import Path

# --------------------------------------------------------------------------
# Race window and risk constants
# --------------------------------------------------------------------------

WINDOW_START = datetime(2026, 12, 22, 12, 0, tzinfo=timezone.utc)
SPLIT_BOUNDARY = datetime(2026, 12, 23, 0, 0, tzinfo=timezone.utc)
WINDOW_END = datetime(2026, 12, 23, 12, 0, tzinfo=timezone.utc)

SYMBOLS = ("BTC-USD", "ETH-USD", "SOL-USD")
# Per-symbol exposure caps as a fraction of equity; sum = 5% total cap.
SYMBOL_CAP_FRAC = {"BTC-USD": 0.025, "ETH-USD": 0.015, "SOL-USD": 0.010}
MAX_EXPOSURE_FRAC = 0.05
CHUNK_BASE_USD = 1000.0      # ordinary add
CHUNK_STRONG_USD = 1250.0    # add in a strong uptrend
CHUNK_HEARTBEAT_USD = 750.0  # heartbeat / cautious add
NOMINAL_EQUITY = 100000.0

SPLIT_TAKE_PROFIT_USD = 90.0   # lock the split once this far ahead
SPLIT_STOP_LOSS_USD = -70.0    # stop trading the split once this far behind
SPLIT_DRAWDOWN_TRIM_USD = 80.0  # trim half if equity falls this far from peak
POSITION_STOP_PCT = -0.015     # cut a position down 1.5% from avg cost
POSITION_TAKE_PCT = 0.02       # trim half a position up 2% from avg cost

FLATTEN_BEFORE = timedelta(minutes=50)   # fully flat this long before a boundary
NO_BUY_BEFORE = timedelta(minutes=90)    # no new buys this close to a boundary
BUY_COOLDOWN = timedelta(minutes=30)     # per-symbol minimum gap between buys
HEARTBEAT_GAP = timedelta(hours=2)       # longest silence between orders

API_BASE = os.environ.get("PREDICTED_BASE", "https://api.predicted.gg").rstrip("/")
COINBASE_BASE = "https://api.exchange.coinbase.com"
KRAKEN_TICKER = "https://api.kraken.com/0/public/Ticker?pair=XBTUSD,ETHUSD,SOLUSD"
KRAKEN_KEYS = {"BTC-USD": "XXBTZUSD", "ETH-USD": "XETHZUSD", "SOL-USD": "SOLUSD"}

COMMIT_RE = re.compile(r"^[0-9a-f]{8}$")


def log(msg: str) -> None:
    stamp = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    print(f"[{stamp}] {msg}", flush=True)


def dec(value, default=None):
    """Parse a decimal-string field into float, tolerating junk."""
    try:
        return float(Decimal(str(value)))
    except (InvalidOperation, ValueError, TypeError):
        return default


# --------------------------------------------------------------------------
# HTTP with bounded retries (network errors / 5xx / 429 only)
# --------------------------------------------------------------------------

class HttpError(Exception):
    def __init__(self, status, body=""):
        super().__init__(f"HTTP {status}: {body[:200]}")
        self.status = status
        self.body = body


def http_json(method, url, *, token=None, payload=None, timeout=20, attempts=3):
    """Return parsed JSON, retrying transient failures with backoff.

    Retrying a POST is safe here only because every order carries a stable
    client_order_id: the venue treats a repeat of the same id+body as an
    idempotent replay of the first order.
    """
    body = json.dumps(payload).encode() if payload is not None else None
    headers = {"Accept": "application/json", "Accept-Encoding": "identity",
               "User-Agent": "nusantara-harbour-desk/1.0"}
    if body is not None:
        headers["Content-Type"] = "application/json"
    if token:
        headers["Authorization"] = f"Bearer {token}"

    last_exc = None
    for attempt in range(attempts):
        req = urllib.request.Request(url, data=body, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                raw = resp.read().decode("utf-8", "replace")
                return json.loads(raw) if raw.strip() else {}
        except urllib.error.HTTPError as exc:
            raw = exc.read().decode("utf-8", "replace") if exc.fp else ""
            if exc.code == 429 or exc.code >= 500:
                last_exc = HttpError(exc.code, raw)
                wait = _retry_after(exc) or (2 ** attempt)
            else:
                raise HttpError(exc.code, raw) from None
        except (urllib.error.URLError, TimeoutError, ConnectionError, OSError,
                http.client.HTTPException) as exc:
            last_exc = exc
            wait = 2 ** attempt
        if attempt < attempts - 1:
            time.sleep(min(wait, 30))
    raise last_exc


def _retry_after(exc):
    try:
        return float(exc.headers.get("Retry-After"))
    except (TypeError, ValueError, AttributeError):
        return None


# --------------------------------------------------------------------------
# Credentials and persistent state
# --------------------------------------------------------------------------

def creds_path() -> Path:
    return Path(os.environ.get(
        "PREDICTED_CREDS",
        str(Path.home() / ".makefun" / "predicted-crypto-race-01.json")))


def state_path() -> Path:
    return Path(os.environ.get(
        "BOT_STATE",
        str(Path.home() / ".makefun" / "predicted-crypto-race-01-state.json")))


def load_credentials():
    """Return (handle, api_key) or (None, None). Never logs the key."""
    path = creds_path()
    if not path.is_file():
        return None, None
    try:
        data = json.loads(path.read_text())
    except (OSError, json.JSONDecodeError) as exc:
        log(f"credentials file unreadable ({exc.__class__.__name__})")
        return None, None
    key = data.get("api_key") or data.get("key") or data.get("token")
    return data.get("handle"), key


DEFAULT_STATE = {
    "counter": 0,               # last used order counter n (mf1.<commit>.<n>)
    "orders_placed": 0,         # accepted orders this race (fill pace proxy)
    "last_order_at": None,      # ISO time of last accepted order
    "last_buy_at": {},          # symbol -> ISO time
    "last_price": {},           # symbol -> last sane price seen
    "split_id": None,           # 1 or 2
    "split_start_equity": None,
    "split_peak_equity": None,
    "split_locked": False,      # TP/SL hit: no new buys this split
    "last_equity": None,
    "last_heartbeat_at": None,  # ISO time of last heartbeat attempt
}


def _read_state_file(path: Path):
    try:
        saved = json.loads(path.read_text())
        return saved if isinstance(saved, dict) else None
    except (OSError, json.JSONDecodeError):
        return None


def load_state() -> dict:
    """Load state, falling back to the .bak copy and always keeping the
    highest order counter seen: reusing a counter n with a different order
    body is refused by the venue, so the counter must never go backwards
    even if the main state file is corrupt or deleted."""
    path = state_path()
    state = copy.deepcopy(DEFAULT_STATE)
    candidates = []
    for candidate in (path, path.with_suffix(".bak")):
        if candidate.is_file():
            saved = _read_state_file(candidate)
            if saved is None:
                log(f"state file {candidate.name} corrupt; ignoring it")
            else:
                candidates.append(saved)
    if candidates:
        best = max(candidates, key=lambda s: int(s.get("counter", 0) or 0))
        state.update(best)
        state["counter"] = max(int(s.get("counter", 0) or 0) for s in candidates)
    return state


def _atomic_write(path: Path, text: str) -> None:
    tmp = path.with_suffix(".tmp")
    with open(tmp, "w") as fh:
        fh.write(text)
        fh.flush()
        os.fsync(fh.fileno())
    os.replace(tmp, path)
    try:  # make the rename itself durable
        dir_fd = os.open(path.parent, os.O_DIRECTORY)
        try:
            os.fsync(dir_fd)
        finally:
            os.close(dir_fd)
    except OSError:
        pass


def save_state(state: dict) -> None:
    """Atomic, fsynced write of the state plus a .bak copy (see load_state)."""
    path = state_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    text = json.dumps(state, indent=2, sort_keys=True)
    _atomic_write(path, text)
    _atomic_write(path.with_suffix(".bak"), text)


# --------------------------------------------------------------------------
# Market data (public; predicted.gg serves no quotes)
# --------------------------------------------------------------------------

def fetch_coinbase(symbol):
    """Return (price, closes_15m_oldest_first) or raise."""
    ticker = http_json("GET", f"{COINBASE_BASE}/products/{symbol}/ticker", attempts=2)
    price = dec(ticker.get("price"))
    bid, ask = dec(ticker.get("bid")), dec(ticker.get("ask"))
    if not price or price <= 0:
        raise ValueError(f"{symbol}: bad ticker price")
    if bid and ask and ask > 0 and (ask - bid) / ask > 0.005:
        raise ValueError(f"{symbol}: spread too wide ({bid}/{ask})")
    closes = []
    try:
        candles = http_json(
            "GET", f"{COINBASE_BASE}/products/{symbol}/candles?granularity=900",
            attempts=2)
        # Rows are [time, low, high, open, close, volume], newest first.
        rows = sorted(candles, key=lambda r: r[0])
        closes = [float(r[4]) for r in rows if float(r[4]) > 0][-32:]
    except Exception as exc:  # candles are a bonus; ticker alone still works
        log(f"{symbol}: candles unavailable ({exc}); trend from price only")
    return price, closes


def fetch_kraken_prices():
    data = http_json("GET", KRAKEN_TICKER, attempts=2)
    result = data.get("result") or {}
    prices = {}
    for symbol, key in KRAKEN_KEYS.items():
        row = result.get(key) or {}
        last = (row.get("c") or [None])[0]
        price = dec(last)
        if price and price > 0:
            prices[symbol] = price
    return prices


def fetch_prices(state):
    """Return (market, rejected_prices).

    market: {symbol: {"price": float, "closes": [...]}} for sane symbols.
    rejected_prices: {symbol: price} dropped by the jump sanity check; the
    caller still records them as last_price so a genuine >8% move re-admits
    the symbol next tick instead of locking it out for the rest of the race
    (which would also block its position exits)."""
    market = {}
    for symbol in SYMBOLS:
        try:
            price, closes = fetch_coinbase(symbol)
            market[symbol] = {"price": price, "closes": closes}
        except Exception as exc:
            log(f"{symbol}: coinbase failed ({exc})")
    missing = [s for s in SYMBOLS if s not in market]
    if missing:
        try:
            kraken = fetch_kraken_prices()
            for symbol in missing:
                if symbol in kraken:
                    market[symbol] = {"price": kraken[symbol], "closes": []}
                    log(f"{symbol}: using kraken fallback price {kraken[symbol]}")
        except Exception as exc:
            log(f"kraken fallback failed ({exc})")
    # Sanity: drop symbols whose price jumped implausibly since last tick.
    rejected = {}
    for symbol in list(market):
        last = state.get("last_price", {}).get(symbol)
        price = market[symbol]["price"]
        if last and abs(price / last - 1.0) > 0.08:
            log(f"{symbol}: price jump {last} -> {price} looks wrong; "
                "skipping symbol this tick")
            rejected[symbol] = price
            del market[symbol]
    return market, rejected


def ema(values, period):
    if not values:
        return None
    alpha = 2.0 / (period + 1.0)
    out = values[0]
    for v in values[1:]:
        out = alpha * v + (1.0 - alpha) * out
    return out


def trend(symbol, info):
    """Classify trend from 15m closes. Returns dict with label + momentum."""
    price, closes = info["price"], info["closes"]
    if len(closes) < 8:
        return {"label": "unknown", "mom_1h": 0.0, "range_4h": 0.0}
    series = closes[:-1] + [price]  # freshen the last close with the ticker
    fast, slow = ema(series, 6), ema(series, 16)
    mom_1h = price / series[-5] - 1.0 if len(series) >= 5 else 0.0
    window = series[-16:]
    range_4h = (max(window) - min(window)) / price if price else 0.0
    if price > slow and fast >= slow * 0.9995 and mom_1h > -0.001:
        label = "strong_up" if (mom_1h > 0.002 and fast > slow * 1.001) else "up"
    elif price < slow * 0.9985 or mom_1h < -0.004:
        label = "down"
    else:
        label = "flat"
    return {"label": label, "mom_1h": mom_1h, "range_4h": range_4h,
            "ema_fast": fast, "ema_slow": slow}


# --------------------------------------------------------------------------
# Venue reads
# --------------------------------------------------------------------------

def fetch_positions(token):
    data = http_json("GET", f"{API_BASE}/v1/positions", token=token)
    items = data.get("items") if isinstance(data, dict) else data
    if not isinstance(items, list):
        raise ValueError("positions response has no items list")
    return items


def fetch_account(token):
    return http_json("GET", f"{API_BASE}/v1/account", token=token)


def fetch_instruments(token):
    """Best-effort per-symbol lookup: qty increments / tradable flags.

    Per-symbol responses are small; the full crypto list is large and was
    observed truncating mid-body. Failure is not fatal: default qty
    precision (1e-6) is used instead.
    """
    instruments = {}
    for symbol in SYMBOLS:
        try:
            data = http_json("GET", f"{API_BASE}/v1/instruments/{symbol}",
                             token=token, attempts=2)
            if isinstance(data, dict) and data.get("symbol") == symbol:
                instruments[symbol] = data
        except Exception as exc:
            log(f"{symbol}: instrument lookup unavailable ({exc}); "
                "using default qty precision")
    return instruments


def parse_positions(items, market):
    """Normalise crypto positions. Keeps the venue's exact qty string so a
    full close sells precisely what is held (the venue refuses even a
    last-digit oversell)."""
    positions = {}
    for item in items:
        if not isinstance(item, dict):
            continue
        symbol = item.get("symbol")
        if item.get("asset_class") not in (None, "crypto") or symbol not in SYMBOLS:
            log(f"ignoring non-desk position {symbol} ({item.get('asset_class')})")
            continue
        qty = dec(item.get("qty"), 0.0)
        if qty == 0:
            continue
        mark = dec(item.get("mark_price"))
        price = (market.get(symbol) or {}).get("price") or mark
        market_value = dec(item.get("market_value"))
        if market_value is None and price:
            market_value = qty * price
        positions[symbol] = {
            "qty": qty,
            "qty_raw": str(item.get("qty")),
            "avg_cost": dec(item.get("avg_cost")),
            "mark_price": mark,
            "price": price,
            "market_value": market_value or 0.0,
            "unrealized": dec(item.get("unrealized_pnl")),
        }
    return positions


# --------------------------------------------------------------------------
# Order placement
# --------------------------------------------------------------------------

def format_qty(qty: float, increment: float | None) -> str:
    """Floor qty to the instrument increment (default 1e-6), as a string."""
    step = increment if increment and increment > 0 else 1e-6
    units = math.floor(qty / step + 1e-9)
    value = Decimal(units) * Decimal(str(step))
    text = format(value.normalize(), "f")
    return text


class Desk:
    def __init__(self, *, token, commit8, state, dry_run):
        self.token = token
        self.commit8 = commit8
        self.state = state
        self.dry_run = dry_run
        self.orders_this_tick = []
        self.order_status = {}  # symbol -> last venue status this tick

    def place(self, side, symbol, qty_text, reason):
        """Place one market order (or print the plan in dry-run).

        The counter is persisted BEFORE the POST: if the process dies after
        the venue accepts, the next tick can never reuse this n with a
        different body (which the venue would refuse as a conflict).
        """
        if any(o["symbol"] == symbol and o["side"] == side
               for o in self.orders_this_tick):
            log(f"refusing duplicate {side} {symbol} in the same tick")
            return False
        self.state["counter"] = int(self.state.get("counter", 0)) + 1
        n = self.state["counter"]
        client_order_id = f"mf1.{self.commit8}.{n}"
        body = {
            "client_order_id": client_order_id,
            "symbol": symbol,
            "asset_class": "crypto",
            "side": side,
            "qty": qty_text,
            "type": "market",
            "time_in_force": "gtc",
        }
        if self.dry_run:
            log(f"DRY-RUN would place {side} {qty_text} {symbol} "
                f"id={client_order_id} ({reason})")
            self.orders_this_tick.append(body)
            self.order_status[symbol] = "dry-run"
            return True
        save_state(self.state)
        try:
            resp = http_json("POST", f"{API_BASE}/v1/orders",
                             token=self.token, payload=body)
        except Exception as exc:
            log(f"ORDER FAILED {side} {qty_text} {symbol} id={client_order_id} "
                f"({reason}): {exc}")
            return False
        if not isinstance(resp, dict):
            # Unexpected shape: the order may still have landed, so count it
            # as placed rather than risk a duplicate on the next tick.
            log(f"ORDER {side} {qty_text} {symbol} id={client_order_id} "
                f"({reason}) -> unexpected response shape; counted as placed")
            resp = {}
        order = resp.get("order") or {}
        status = str(order.get("status") or "").lower()
        self.order_status[symbol] = status
        if resp.get("error") or status in (
                "rejected", "cancelled", "canceled", "expired", "failed"):
            # A 200 with a rejected status is not a fill and must not
            # advance the fill-pace counter or the buy cooldown.
            log(f"ORDER REJECTED {side} {qty_text} {symbol} "
                f"id={client_order_id} ({reason}) -> status={status} "
                f"error={resp.get('error')}")
            return False
        log(f"ORDER {side} {qty_text} {symbol} id={client_order_id} ({reason}) "
            f"-> status={order.get('status')} venue_id={order.get('id')}")
        self.state["orders_placed"] = int(self.state.get("orders_placed", 0)) + 1
        self.state["last_order_at"] = datetime.now(timezone.utc).isoformat()
        if side == "buy":
            self.state.setdefault("last_buy_at", {})[symbol] = \
                self.state["last_order_at"]
        self.orders_this_tick.append(body)
        return True

    def buy_usd(self, symbol, usd, price, instruments, reason):
        inst = instruments.get(symbol) or {}
        if inst.get("tradable") is False:
            log(f"{symbol}: instrument not tradable; skip buy")
            return False
        qty = usd / price
        qty_text = format_qty(qty, dec(inst.get("qty_increment")))
        min_qty = dec(inst.get("min_qty"))
        if min_qty and float(qty_text) < min_qty:
            log(f"{symbol}: qty {qty_text} below min_qty {min_qty}; skip buy")
            return False
        if float(qty_text) <= 0:
            return False
        return self.place("buy", symbol, qty_text, reason)

    def sell_position(self, symbol, pos, fraction, instruments, reason):
        """Sell a fraction of a long (or cover a short in full)."""
        if pos["qty"] < 0:  # unexpected short: cover fully, back to long-only
            raw = str(pos["qty_raw"]).strip().lstrip("-")
            qty_text = raw if dec(raw) == abs(pos["qty"]) else \
                format_qty(abs(pos["qty"]), None)
            return self.place("buy", symbol, qty_text, f"cover short: {reason}")
        if fraction >= 0.999:
            # Exact venue qty string: a full close must not oversell by a digit.
            return self.place("sell", symbol, pos["qty_raw"], reason)
        inst = instruments.get(symbol) or {}
        qty_text = format_qty(pos["qty"] * fraction, dec(inst.get("qty_increment")))
        min_qty = dec(inst.get("min_qty"))
        if float(qty_text) <= 0 or float(qty_text) >= pos["qty"] or \
                (min_qty and float(qty_text) < min_qty):
            # A partial below min_qty would just be refused; close in full.
            return self.place("sell", symbol, pos["qty_raw"], reason)
        return self.place("sell", symbol, qty_text, reason)


# --------------------------------------------------------------------------
# One tick
# --------------------------------------------------------------------------

def split_of(now):
    return 1 if now < SPLIT_BOUNDARY else 2


def next_boundary(now):
    return SPLIT_BOUNDARY if now < SPLIT_BOUNDARY else WINDOW_END


def parse_iso(text):
    if not text:
        return None
    try:
        return datetime.fromisoformat(str(text).replace("Z", "+00:00"))
    except ValueError:
        return None


def _run_tick(dry_run: bool) -> int:
    now = datetime.now(timezone.utc)
    commit8 = os.environ.get("MF_COMMIT8", "dev00000").strip().lower()
    state = load_state()
    handle, token = load_credentials()

    log(f"tick start dry_run={dry_run} commit={commit8} "
        f"window={WINDOW_START:%m-%d %H:%M}Z..{WINDOW_END:%m-%d %H:%M}Z")

    if not dry_run:
        if not token:
            log("ERROR: no credentials found; refusing to trade blind")
            return 2
        if not COMMIT_RE.match(commit8) or commit8 == "dev00000":
            log("ERROR: MF_COMMIT8 must be the final 8-hex commit for live ticks")
            return 2

    # --- market data (public) -------------------------------------------
    market, rejected_prices = fetch_prices(state)
    trends = {s: trend(s, info) for s, info in market.items()}
    for symbol in SYMBOLS:
        if symbol in market:
            t = trends[symbol]
            log(f"{symbol} price={market[symbol]['price']:.2f} trend={t['label']} "
                f"mom1h={t['mom_1h']:+.3%} range4h={t['range_4h']:.2%}")
        else:
            log(f"{symbol} price unavailable")

    # --- venue state ------------------------------------------------------
    positions, equity, instruments = {}, NOMINAL_EQUITY, {}
    # account_ok=False means equity is assumed, not read: exits/flatten may
    # still run off the (known) positions, but nothing may buy and the split
    # TP/SL lock must not trip on stale numbers.
    account_ok = token is None
    if token:
        try:
            items = fetch_positions(token)
        except Exception as exc:
            # Fail-safe: unknown positions => no orders, ever.
            log(f"ERROR: positions fetch failed ({exc}); no orders this tick")
            return 2
        positions = parse_positions(items, market)
        try:
            account = fetch_account(token)
            read_equity = dec(account.get("equity"), None)
            # With a 5% exposure cap equity cannot legitimately leave this
            # band; outside it the field is not what we think it is.
            if read_equity and 0.90 * NOMINAL_EQUITY <= read_equity \
                    <= 1.10 * NOMINAL_EQUITY:
                equity = read_equity
                account_ok = True
            else:
                equity = state.get("last_equity") or NOMINAL_EQUITY
                log(f"account equity {read_equity} outside sane band; "
                    f"assuming {equity:.2f}, buys disabled this tick")
        except Exception as exc:
            equity = state.get("last_equity") or NOMINAL_EQUITY
            log(f"account fetch failed ({exc}); equity assumed {equity:.2f}, "
                "buys disabled this tick")
        instruments = fetch_instruments(token)
    elif dry_run:
        log("dry-run without credentials: showing market view + hypothetical plan")
    equity = min(equity, NOMINAL_EQUITY * 1.05)  # caps never scale up on noise

    exposure = sum(abs(p["market_value"]) for p in positions.values())
    log(f"equity={equity:.2f} exposure={exposure:.2f} "
        f"({exposure / equity:.2%} of equity) positions="
        + (", ".join(f"{s}:{p['qty_raw']}@${p['avg_cost']}" for s, p in positions.items())
           or "flat"))

    desk = Desk(token=token, commit8=commit8, state=state, dry_run=dry_run)

    def finish(code=0):
        for symbol, info in market.items():
            state.setdefault("last_price", {})[symbol] = info["price"]
        for symbol, price in rejected_prices.items():
            # Record even rejected prints so a real move re-admits the
            # symbol next tick (see fetch_prices).
            state.setdefault("last_price", {})[symbol] = price
        if account_ok:
            state["last_equity"] = equity
        if not dry_run:
            save_state(state)
        log(f"tick done orders={len(desk.orders_this_tick)} exit={code}")
        return code

    # --- window gates -----------------------------------------------------
    if now < WINDOW_START:
        log("before race window; no orders")
        return finish(0)
    if now >= WINDOW_END:
        log("after race window; no orders")
        return finish(0)

    # --- split bookkeeping --------------------------------------------------
    split = split_of(now)
    if state.get("split_id") != split:
        if account_ok:
            state["split_id"] = split
            state["split_start_equity"] = equity
            state["split_peak_equity"] = equity
            state["split_locked"] = False
            log(f"split {split} begins; start equity {equity:.2f}")
        else:
            # Never anchor a split to assumed equity: defer the bookkeeping
            # to the first tick that can actually read the account.
            log(f"split {split} begins but account unreadable; "
                "deferring split bookkeeping, buys disabled")
    if state.get("split_id") == split and account_ok:
        split_start = state.get("split_start_equity") or equity
        split_pnl = equity - split_start
        state["split_peak_equity"] = max(
            state.get("split_peak_equity") or equity, equity)
        drawdown = (state["split_peak_equity"] or equity) - equity
    else:
        split_pnl, drawdown = 0.0, 0.0
    log(f"split={split} split_pnl={split_pnl:+.2f} drawdown_from_peak={drawdown:.2f} "
        f"locked={state.get('split_locked')} orders_placed={state.get('orders_placed', 0)}")

    boundary = next_boundary(now)
    flatten_zone = boundary - now <= FLATTEN_BEFORE
    no_buy_zone = boundary - now <= NO_BUY_BEFORE

    def flatten_all(reason):
        """Sell everything, then verify flat by re-reading positions.

        Returns True when flat (or dry-run / orders still working). A failed
        or unverifiable flatten returns False so the tick exits non-zero and
        the next tick retries inside the 50-minute flatten zone; it does
        NOT re-place in the same tick, because a POST whose response was
        lost may still have landed and a second sell could oversell.
        """
        if not positions:
            log(f"{reason}: already flat")
            return True
        for symbol, pos in sorted(positions.items()):
            desk.sell_position(symbol, pos, 1.0, instruments, reason)
        if dry_run or not token:
            return True
        try:
            remaining = parse_positions(fetch_positions(token), market)
        except Exception as exc:
            log(f"ERROR: flatten verification failed ({exc}); "
                "next tick will retry")
            return False
        if not remaining:
            log(f"{reason}: verified flat")
            return True
        pending = [s for s in remaining if desk.order_status.get(s) in (
            "new", "open", "pending", "accepted", "working",
            "partially_filled")]
        if len(pending) == len(remaining):
            log(f"{reason}: orders working for {sorted(remaining)}; "
                "next tick will re-check")
            return True
        log(f"ERROR: still open after flatten ({reason}): "
            f"{sorted(remaining)}; next tick will retry")
        return False

    # --- hard exits first ---------------------------------------------------
    if flatten_zone:
        ok = flatten_all(
            f"flatten before {'split boundary' if split == 1 else 'race end'}")
        return finish(0 if ok else 2)
    if state.get("split_locked") and state.get("split_id") == split:
        return finish(0 if flatten_all("split locked (TP/SL); staying flat")
                      else 2)
    if token and account_ok and split_pnl >= SPLIT_TAKE_PROFIT_USD:
        state["split_locked"] = True
        log(f"split take-profit hit ({split_pnl:+.2f}); locking split")
        return finish(0 if flatten_all("split take-profit") else 2)
    if token and account_ok and split_pnl <= SPLIT_STOP_LOSS_USD:
        state["split_locked"] = True
        log(f"split stop-loss hit ({split_pnl:+.2f}); locking split")
        return finish(0 if flatten_all("split stop-loss") else 2)

    if not market:
        log("ERROR: no sane prices; no orders this tick")
        return finish(2)

    # --- position-level exits (one per tick) --------------------------------
    for symbol, pos in sorted(positions.items()):
        if symbol not in market or not pos["avg_cost"]:
            continue
        pnl_pct = market[symbol]["price"] / pos["avg_cost"] - 1.0
        t = trends[symbol]
        if pos["qty"] > 0 and pnl_pct <= POSITION_STOP_PCT:
            desk.sell_position(symbol, pos, 1.0, instruments,
                               f"position stop {pnl_pct:.2%}")
            return finish(0)
        if pos["qty"] > 0 and pnl_pct >= POSITION_TAKE_PCT and abs(pos["market_value"]) > 900:
            desk.sell_position(symbol, pos, 0.5, instruments,
                               f"position take-profit trim {pnl_pct:.2%}")
            return finish(0)
        if pos["qty"] > 0 and t["label"] == "down":
            fraction = 1.0 if (pnl_pct < 0 and t["mom_1h"] < -0.006) else 0.5
            desk.sell_position(symbol, pos, fraction, instruments,
                               f"trend break mom1h={t['mom_1h']:.2%}")
            return finish(0)
        if pos["qty"] < 0:
            desk.sell_position(symbol, pos, 1.0, instruments, "unexpected short")
            return finish(0)

    if drawdown >= SPLIT_DRAWDOWN_TRIM_USD and positions:
        symbol = max(positions, key=lambda s: abs(positions[s]["market_value"]))
        desk.sell_position(symbol, positions[symbol], 0.5, instruments,
                           f"drawdown trim ({drawdown:.2f} from split peak)")
        return finish(0)

    # --- adds: trend-filtered, capped, cooled down --------------------------
    if account_ok and not no_buy_zone and split_pnl > -40:
        candidates = []
        for symbol in SYMBOLS:
            if symbol not in market or trends[symbol]["label"] not in ("up", "strong_up"):
                continue
            held = abs(positions.get(symbol, {}).get("market_value", 0.0))
            cap = SYMBOL_CAP_FRAC[symbol] * equity
            if held >= cap * 0.95 or exposure >= MAX_EXPOSURE_FRAC * equity * 0.98:
                continue
            last_buy = parse_iso(state.get("last_buy_at", {}).get(symbol))
            if last_buy and now - last_buy < BUY_COOLDOWN:
                continue
            candidates.append((trends[symbol]["mom_1h"], symbol))
        if candidates:
            candidates.sort(reverse=True)
            symbol = candidates[0][1]
            t = trends[symbol]
            chunk = CHUNK_STRONG_USD if t["label"] == "strong_up" else CHUNK_BASE_USD
            if t["range_4h"] > 0.06:
                chunk *= 0.5
                log(f"{symbol}: 4h range {t['range_4h']:.1%} is wild; halving chunk")
            held = abs(positions.get(symbol, {}).get("market_value", 0.0))
            room = min(SYMBOL_CAP_FRAC[symbol] * equity - held,
                       MAX_EXPOSURE_FRAC * equity - exposure)
            chunk = min(chunk, room)
            if chunk >= 400:
                desk.buy_usd(symbol, chunk, market[symbol]["price"], instruments,
                             f"trend add ({t['label']}, mom1h={t['mom_1h']:+.2%})")
                return finish(0)
            log(f"{symbol}: only ${room:.0f} cap room left; holding")

    # --- heartbeat: keep fill pace without churning -------------------------
    elapsed_h = (now - WINDOW_START).total_seconds() / 3600.0
    pace_target = min(14, int(elapsed_h // 2) + 1)
    last_order = parse_iso(state.get("last_order_at"))
    silent_too_long = last_order is None or now - last_order >= HEARTBEAT_GAP
    behind_pace = int(state.get("orders_placed", 0)) < pace_target
    if not no_buy_zone and (behind_pace or silent_too_long):
        # Bound heartbeat attempts: without a gap, a deficit (or repeated
        # rejections) would fire a heartbeat every 10-minute tick and churn
        # the spread. 30 minutes normally; 10 only when the fill deadline
        # is genuinely close and the deficit is real.
        deficit = pace_target - int(state.get("orders_placed", 0))
        urgent = boundary - now < timedelta(hours=3) and deficit >= 2
        min_gap = timedelta(minutes=10) if urgent else timedelta(minutes=30)
        last_heartbeat = parse_iso(state.get("last_heartbeat_at"))
        if last_heartbeat and now - last_heartbeat < min_gap:
            log(f"heartbeat due but last attempt "
                f"{(now - last_heartbeat).total_seconds() / 60:.0f}m ago; "
                "holding")
            return finish(0)
        # Recorded before the order POST (place() persists state first), so
        # a crash cannot reset the gap.
        state["last_heartbeat_at"] = now.isoformat()
        # Prefer trimming a holding when exposure is already meaningful;
        # otherwise buy the least-weak symbol a small slice.
        biggest = max(positions.items(),
                      key=lambda kv: abs(kv[1]["market_value"]), default=None)
        if (biggest and abs(biggest[1]["market_value"]) >= 1500
                and exposure >= 0.03 * equity
                and trends.get(biggest[0], {}).get("label") != "strong_up"):
            symbol, pos = biggest
            fraction = min(1.0, CHUNK_HEARTBEAT_USD / abs(pos["market_value"]))
            desk.sell_position(symbol, pos, fraction, instruments,
                               "heartbeat trim (fill pace)")
            return finish(0)
        if not account_ok or split_pnl <= -40:
            # Fills never justify buying blind or digging a losing split
            # deeper; pace can be recovered in the other split.
            log("heartbeat buy skipped: "
                + ("account unreadable" if not account_ok
                   else f"split pnl {split_pnl:+.2f}"))
            return finish(0)
        ranked = sorted(
            (s for s in SYMBOLS if s in market),
            key=lambda s: trends[s]["mom_1h"], reverse=True)
        for symbol in ranked:
            held = abs(positions.get(symbol, {}).get("market_value", 0.0))
            if held >= SYMBOL_CAP_FRAC[symbol] * equity * 0.95:
                continue
            if exposure + CHUNK_HEARTBEAT_USD > MAX_EXPOSURE_FRAC * equity:
                continue
            if trends[symbol]["mom_1h"] < -0.015:
                log(f"heartbeat skipped: {symbol} falling fast "
                    f"({trends[symbol]['mom_1h']:.2%}/h)")
                continue
            desk.buy_usd(symbol, CHUNK_HEARTBEAT_USD, market[symbol]["price"],
                         instruments,
                         f"heartbeat buy (pace {state.get('orders_placed', 0)}/"
                         f"{pace_target}, trend {trends[symbol]['label']})")
            return finish(0)
        log("heartbeat due but no symbol passed the guards; holding")

    log("hold: no exit, add, or heartbeat triggered")
    return finish(0)


def run_tick(dry_run: bool) -> int:
    """One tick, serialised for live runs.

    A slow tick (retries against a sick venue) must never overlap the next
    cron tick: two live ticks would read the same counter and could place
    different orders under the same client_order_id. The lock is held for
    the whole tick and released by the OS if the process dies. Dry-runs
    take no lock and write no state.
    """
    if dry_run:
        return _run_tick(dry_run=True)
    path = state_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    lock_fh = open(path.with_suffix(".lock"), "a+")
    try:
        try:
            fcntl.flock(lock_fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError:
            log("another live tick is already running; skipping this tick")
            return 0
        return _run_tick(dry_run=False)
    finally:
        lock_fh.close()


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--dry-run", action="store_true",
                        help="fetch data and print the plan; never POST an order")
    args = parser.parse_args(argv)
    try:
        return run_tick(dry_run=args.dry_run)
    except Exception as exc:  # last-resort guard: a tick must never crash-loop
        log(f"ERROR: unhandled {exc.__class__.__name__}: {exc}")
        return 2


if __name__ == "__main__":
    sys.exit(main())
