#!/usr/bin/env python3
"""
TREND RIDER — Inverse of Reversal Sniper
==========================================
When Reversal Sniper V1 would buy the CHEAP side (betting on reversal),
this bot buys the EXPENSIVE side (betting trend continues).

Reversal Sniper V1: 5% WR → inverse should be ~95% WR
Reversal Sniper V2: 5% WR → inverse should be ~95% WR

Strategy:
  - Wait for one side to drop below $0.25 (same trigger as reversal sniper)
  - When Coinbase shows "reversal" signal → BUY THE EXPENSIVE SIDE instead
  - Expensive side at $0.75-$0.95 → hold to $1.00 for 5-25% return
  - SL at $0.49 (trend reversed for real)

Math:
  Win at $0.80 entry: +$0.20/sh (25%)
  Win at $0.90 entry: +$0.10/sh (11%)
  Loss (SL at $0.49): -$0.31 to -$0.41/sh
  At 95% WR: massively profitable

Uses same signals as Reversal Sniper V1 (tick-based).
Uses IRONCLAD execution engine.
"""

import asyncio
import json
import time
import os
import sys
from datetime import datetime, timezone
from collections import deque

try:
    import aiohttp
except ImportError:
    import subprocess
    subprocess.check_call([sys.executable, "-m", "pip", "install", "aiohttp", "-q"])
    import aiohttp

try:
    from dotenv import load_dotenv
except ImportError:
    import subprocess
    subprocess.check_call([sys.executable, "-m", "pip", "install", "python-dotenv", "-q"])
    from dotenv import load_dotenv

load_dotenv()

CLOB_AVAILABLE = False
try:
    from py_clob_client.client import ClobClient
    from py_clob_client.clob_types import OrderArgs, OrderType
    from py_clob_client.order_builder.constants import BUY, SELL
    CLOB_AVAILABLE = True
except ImportError:
    pass

# ── Config ─────────────────────────────────────────────
STARTING_BANKROLL = 100.0
BET_PCT = 0.10
MAX_BET = 200.0
FAK_FLOOR = 0.05

# Same trigger as Reversal Sniper: one side must be cheap
CHEAP_MAX = 0.25
CHEAP_MIN = 0.05

# But we buy the OTHER (expensive) side
EXPENSIVE_MIN = 0.75        # Minimum price for the trending side
EXPENSIVE_MAX = 0.95        # Don't buy above this (too close to $1, no edge)

# Reversal detection (same as V1 — when this fires, V1 buys cheap, we buy expensive)
REVERSAL_TICKS = 5
REVERSAL_MOVE = 10.0
REVERSAL_WINDOW = 10.0

# Stop loss — only if trend actually reverses
SL_PRICE = 0.49

MIN_WINDOW_ELAPSED = 30
MAX_WINDOW_ELAPSED = 240
COOLDOWN = 60.0
MAX_TRADES_PER_WINDOW = 1
DRAWDOWN_PAUSE = 0.90

USDC_CONTRACT = "0x2791Bca1f2de4661ED88A30C99A7a9449Aa84174"
CLOB_HOST = "https://clob.polymarket.com"
CHAIN_ID = 137
PRIVATE_KEY = os.getenv("POLYMARKET_PRIVATE_KEY", "")
FUNDER_ADDRESS = os.getenv("POLYMARKET_FUNDER_ADDRESS", "")
SIGNATURE_TYPE = int(os.getenv("SIGNATURE_TYPE", "0"))
PROXY_WALLET = os.getenv("POLYMARKET_PROXY_WALLET", FUNDER_ADDRESS)
TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "")
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "")

PAPER_MODE = os.getenv("TREND_LIVE", "0") != "1"
ASSETS = ["BTC", "SOL"]

os.makedirs("logs", exist_ok=True)
BOT_NAME = "TREND-RIDER"
LOG_FILE = "logs/trend_rider_trades.jsonl"
SUMMARY_FILE = "logs/trend_rider_summary.json"


def ts():
    return datetime.now(timezone.utc).strftime("%H:%M:%S")

def log_msg(msg):
    print(f"  [{ts()}] {msg}", flush=True)

def snap_price(price):
    return round(max(0.01, min(0.99, round(price * 100) / 100)), 2)

def atomic_write_json(path, data):
    tmp_path = path + ".tmp"
    with open(tmp_path, "w") as f:
        json.dump(data, f, indent=2)
    os.replace(tmp_path, path)


async def send_telegram(msg):
    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID:
        return
    try:
        data = json.dumps({"chat_id": TELEGRAM_CHAT_ID, "text": msg, "parse_mode": "HTML"}).encode()
        async with aiohttp.ClientSession() as s:
            async with s.post(f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage",
                              data=data, headers={"Content-Type": "application/json"},
                              timeout=aiohttp.ClientTimeout(total=10)):
                pass
    except Exception:
        pass


# ── Coinbase Feed (same as Reversal Sniper V1) ────────
class CoinbaseFeed:
    def __init__(self):
        self.price = 0.0
        self.last_update = 0.0
        self._history = deque(maxlen=1000)
        self._tick_dirs = deque(maxlen=20)
        self.connected = False
        self.tick_count = 0
        self.window_open_price = 0.0
        self.current_window = 0
        self._prev_price = 0.0

    def get_reversal_signal(self, current_trend_dir):
        """Same logic as V1 — detect when Coinbase briefly moves against trend."""
        if len(self._history) < 10:
            return False, 0

        now = time.time()
        cutoff = now - REVERSAL_WINDOW
        old_price = None
        for t, p in self._history:
            if t >= cutoff:
                old_price = p
                break

        if old_price is None or old_price == 0:
            return False, 0

        move = self.price - old_price
        reversal_dir = "down" if current_trend_dir == "up" else "up"
        consecutive = 0
        for d in reversed(self._tick_dirs):
            if d == reversal_dir:
                consecutive += 1
            else:
                break

        if reversal_dir == "down" and move < -REVERSAL_MOVE and consecutive >= REVERSAL_TICKS:
            return True, abs(move)
        if reversal_dir == "up" and move > REVERSAL_MOVE and consecutive >= REVERSAL_TICKS:
            return True, abs(move)

        return False, 0

    def _check_window(self):
        window = int(time.time()) // 300
        if window != self.current_window:
            self.current_window = window
            self.window_open_price = self.price
            if self.price > 0:
                log_msg(f"[CB] New window — open ${self.price:,.2f}")

    async def run(self):
        while True:
            try:
                async with aiohttp.ClientSession() as session:
                    async with session.ws_connect(
                        "wss://ws-feed.exchange.coinbase.com",
                        timeout=aiohttp.ClientTimeout(total=30),
                        heartbeat=15,
                    ) as ws:
                        sub = json.dumps({
                            "type": "subscribe",
                            "product_ids": ["BTC-USD"],
                            "channels": ["ticker"]
                        })
                        await ws.send_str(sub)
                        self.connected = True
                        log_msg("[COINBASE] Connected to BTC-USD stream")

                        async for msg in ws:
                            if msg.type == aiohttp.WSMsgType.TEXT:
                                try:
                                    data = json.loads(msg.data)
                                    if data.get("type") == "ticker":
                                        p = float(data.get("price", 0))
                                        if p > 0:
                                            if self._prev_price > 0:
                                                if p > self._prev_price:
                                                    self._tick_dirs.append("up")
                                                elif p < self._prev_price:
                                                    self._tick_dirs.append("down")
                                            self._prev_price = p
                                            self.price = p
                                            self.last_update = time.time()
                                            self._history.append((time.time(), p))
                                            self.tick_count += 1
                                            self._check_window()
                                except Exception:
                                    pass
                            elif msg.type in (aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR):
                                break
            except Exception as e:
                log_msg(f"[COINBASE] {e}")
            self.connected = False
            await asyncio.sleep(2)


# ── Market Discovery ───────────────────────────────────
class MarketFinder:
    def __init__(self):
        self.markets = {}

    async def refresh_all(self):
        for asset in ASSETS:
            try:
                now = int(time.time())
                window_start = (now // 300) * 300
                prefix = asset.lower()
                slug = f"{prefix}-updown-5m-{window_start}"
                async with aiohttp.ClientSession() as s:
                    async with s.get(f"https://gamma-api.polymarket.com/markets?slug={slug}",
                                     timeout=aiohttp.ClientTimeout(total=10)) as r:
                        if r.status == 200:
                            data = await r.json()
                            if data and isinstance(data, list) and len(data) > 0:
                                m = data[0]
                                tokens = json.loads(m["clobTokenIds"]) if isinstance(m["clobTokenIds"], str) else m["clobTokenIds"]
                                outcomes = json.loads(m["outcomes"]) if isinstance(m["outcomes"], str) else m["outcomes"]
                                up = tokens[0] if outcomes[0] == "Up" else tokens[1]
                                down = tokens[1] if outcomes[0] == "Up" else tokens[0]
                                self.markets[asset] = {
                                    "up": up, "down": down,
                                    "question": m.get("question", ""),
                                    "window_start": window_start,
                                }
            except Exception as e:
                log_msg(f"[MKT] {asset}: {e}")


async def get_book(token_id):
    try:
        async with aiohttp.ClientSession() as s:
            async with s.get(f"https://clob.polymarket.com/book?token_id={token_id}",
                             timeout=aiohttp.ClientTimeout(total=5)) as r:
                if r.status == 200:
                    data = await r.json()
                    bids = data.get("bids", [])
                    asks = data.get("asks", [])
                    bb = max((float(b["price"]) for b in bids), default=0)
                    ba = min((float(a["price"]) for a in asks), default=0)
                    return {"bid": bb, "ask": ba}
    except Exception:
        pass
    return None


# ── Execution Engine (from IRONCLAD) ───────────────────
class ExecutionEngine:
    def __init__(self, client):
        self.client = client
        self._lock = asyncio.Lock()

    async def buy_maker(self, token_id, price, size):
        async with self._lock:
            if not self.client:
                return None
            try:
                bid_price = snap_price(price)
                args = OrderArgs(price=bid_price, size=size, side=BUY, token_id=token_id)
                signed = self.client.create_order(args)
                resp = self.client.post_order(signed, OrderType.GTC)
                oid = resp.get("orderID") or resp.get("order_id") if resp else None
                if oid:
                    return {"order_id": oid, "price": bid_price, "size": size, "token_id": token_id}
            except Exception as e:
                log_msg(f"[BID] err: {e}")
            return None

    async def emergency_sell(self, token_id, size, reason="SL"):
        async with self._lock:
            if not self.client:
                return False
            try:
                self.client.update_balance_allowance(int(size * 1_000_000))
            except Exception:
                pass
            for attempt in range(5):
                try:
                    sell_size = round(size - attempt * 0.5, 2)
                    if sell_size < 0.5:
                        sell_size = 0.5
                    floor = snap_price(FAK_FLOOR + attempt * 0.01)
                    args = OrderArgs(price=floor, size=sell_size, side=SELL, token_id=token_id)
                    signed = self.client.create_order(args)
                    resp = self.client.post_order(signed, OrderType.FAK)
                    oid = resp.get("orderID") or resp.get("order_id") if resp else None
                    if oid:
                        return True
                except Exception as e:
                    if "balance" in str(e).lower():
                        try:
                            self.client.update_balance_allowance(int(sell_size * 0.9 * 1_000_000))
                        except Exception:
                            pass
                    await asyncio.sleep(0.3)
            return False


# ── Trend Rider Bot ────────────────────────────────────
class TrendRiderBot:
    def __init__(self):
        self.mf = MarketFinder()
        self.coinbase = CoinbaseFeed()
        self.client = None
        self.engine = None
        self.bankroll = STARTING_BANKROLL
        self.peak = STARTING_BANKROLL
        self.max_dd = 0
        self.wins = 0
        self.losses = 0
        self.trade_count = 0
        self.start_time = time.time()
        self.paused = False
        self.log_file = open(LOG_FILE, "a")
        self.last_trade_time = 0
        self.trades_this_window = 0
        self.current_window = 0
        self.signals_detected = 0
        self.position = None

    def init_clob(self):
        if PAPER_MODE:
            log_msg("[CLOB] PAPER MODE — no real orders")
            return
        if not CLOB_AVAILABLE or not PRIVATE_KEY:
            log_msg("[CLOB] No client — paper mode")
            return
        try:
            self.client = ClobClient(CLOB_HOST, key=PRIVATE_KEY, chain_id=CHAIN_ID,
                                     signature_type=SIGNATURE_TYPE, funder=FUNDER_ADDRESS)
            self.client.set_api_creds(self.client.create_or_derive_api_creds())
            self.engine = ExecutionEngine(self.client)
            log_msg("[CLOB] Auth OK — LIVE execution ready")
        except Exception as e:
            log_msg(f"[CLOB] Auth fail: {e}")

    async def run(self):
        log_msg("[TREND] Waiting for Coinbase feed...")
        while not self.coinbase.connected or self.coinbase.price == 0:
            await asyncio.sleep(0.5)
        log_msg(f"[TREND] Coinbase live: BTC ${self.coinbase.price:,.2f}")

        while True:
            try:
                if self.paused:
                    await asyncio.sleep(5)
                    continue

                now = time.time()
                current_window = int(now) // 300
                if current_window != self.current_window:
                    self.current_window = current_window
                    self.trades_this_window = 0
                    await self.mf.refresh_all()

                if self.position:
                    await self._manage_position()
                    await asyncio.sleep(0.5)
                    continue

                window_start = (int(now) // 300) * 300
                window_elapsed = now - window_start
                if window_elapsed < MIN_WINDOW_ELAPSED or window_elapsed > MAX_WINDOW_ELAPSED:
                    await asyncio.sleep(0.5)
                    continue

                if now - self.last_trade_time < COOLDOWN:
                    await asyncio.sleep(0.5)
                    continue

                if self.trades_this_window >= MAX_TRADES_PER_WINDOW:
                    await asyncio.sleep(1)
                    continue

                for asset in ASSETS:
                    if asset not in self.mf.markets:
                        continue
                    await self._scan_for_trend(asset, self.mf.markets[asset])
                    if self.position:
                        break

                await asyncio.sleep(0.3)

            except Exception as e:
                log_msg(f"[MAIN] {e}")
                await asyncio.sleep(2)

    async def _scan_for_trend(self, asset, mkt):
        """Same trigger as reversal sniper, but buy the OPPOSITE (expensive/trending) side."""
        up_book, down_book = await asyncio.gather(
            get_book(mkt["up"]), get_book(mkt["down"]))
        if not up_book or not down_book:
            return

        up_ask = up_book["ask"]
        down_ask = down_book["ask"]

        # Find the cheap side (same as reversal sniper)
        cheap_side = None
        trend_dir = None
        expensive_side = None
        expensive_token = None
        expensive_ask = 0

        if CHEAP_MIN <= up_ask <= CHEAP_MAX:
            # UP is cheap → trend is DOWN → buy DOWN (the expensive/trending side)
            cheap_side = "UP"
            trend_dir = "down"
            expensive_side = "DOWN"
            expensive_token = mkt["down"]
            expensive_ask = down_ask
        elif CHEAP_MIN <= down_ask <= CHEAP_MAX:
            # DOWN is cheap → trend is UP → buy UP (the expensive/trending side)
            cheap_side = "DOWN"
            trend_dir = "up"
            expensive_side = "UP"
            expensive_token = mkt["up"]
            expensive_ask = up_ask

        if not cheap_side:
            return

        # Check expensive side is in our range
        if expensive_ask < EXPENSIVE_MIN or expensive_ask > EXPENSIVE_MAX:
            return

        self.signals_detected += 1

        # Same reversal detection as V1 — when V1 would buy cheap, we buy expensive
        is_reversing, strength = self.coinbase.get_reversal_signal(trend_dir)

        if not is_reversing:
            return

        # INVERSE: buy the trending/expensive side
        entry_price = snap_price(expensive_ask)
        bet = min(self.bankroll * BET_PCT, MAX_BET)
        shares = round(bet / entry_price, 2)
        if shares < 1:
            return

        self.trade_count += 1
        self.trades_this_window += 1
        tid = self.trade_count
        potential = round((1.00 - entry_price) / entry_price * 100, 0)

        log_msg(f"[TREND] #{tid} {asset} {expensive_side} @ ${entry_price:.2f} ({shares}sh) "
                f"| V1 would buy {cheap_side} — we ride trend | +{potential}% potential")

        if self.engine:
            order = await self.engine.buy_maker(expensive_token, entry_price, shares)
            if not order:
                return
        else:
            log_msg(f"[PAPER] #{tid} Simulated buy {shares}sh {expensive_side} @ ${entry_price:.2f}")

        self.last_trade_time = time.time()
        self.position = {
            "id": tid,
            "asset": asset,
            "side": expensive_side,
            "token_id": expensive_token,
            "entry_price": entry_price,
            "shares": shares,
            "entry_time": time.time(),
            "btc_at_entry": self.coinbase.price,
            "reversal_strength": strength,
            "question": mkt["question"],
        }

    async def _manage_position(self):
        """Hold to resolution or SL."""
        pos = self.position
        if not pos:
            return

        token_id = pos["token_id"]
        book = await get_book(token_id)
        if not book:
            return

        bid = book["bid"]
        entry = pos["entry_price"]
        shares = pos["shares"]

        # WIN
        if bid >= 0.95:
            pnl = round(shares * (1.00 - entry), 4)
            self._close_position("WIN", pnl, 1.00)
            return

        # SL — trend actually reversed
        if bid <= SL_PRICE:
            sl_fee = round(shares * bid * 0.018, 4)
            pnl = round(shares * (bid - entry) - sl_fee, 4)
            if self.engine:
                await self.engine.emergency_sell(token_id, shares, "SL")
            self._close_position("SL", pnl, bid)
            return

        # Window ended — wait for resolution
        window_end = (int(pos["entry_time"]) // 300 + 1) * 300
        if time.time() > window_end + 30:
            for _ in range(60):
                book = await get_book(token_id)
                if book and book["bid"] >= 0.95:
                    pnl = round(shares * (1.00 - entry), 4)
                    self._close_position("WIN", pnl, 1.00)
                    return
                if book and book["bid"] <= 0.05:
                    pnl = round(-shares * entry, 4)
                    self._close_position("LOSS", pnl, 0.0)
                    return
                await asyncio.sleep(1)

            book = await get_book(token_id)
            final_bid = book["bid"] if book else 0
            if final_bid > 0.5:
                pnl = round(shares * (1.00 - entry), 4)
                self._close_position("WIN-LATE", pnl, 1.00)
            else:
                pnl = round(-shares * entry, 4)
                self._close_position("LOSS", pnl, 0.0)

    def _close_position(self, result, pnl, exit_price):
        pos = self.position
        if not pos:
            return

        if PAPER_MODE or not self.engine:
            self.bankroll = round(self.bankroll + pnl, 4)

        if pnl > 0.01:
            self.wins += 1
        else:
            self.losses += 1

        if self.bankroll > self.peak:
            self.peak = self.bankroll
        dd = (self.peak - self.bankroll) / self.peak * 100 if self.peak > 0 else 0
        if dd > self.max_dd:
            self.max_dd = dd
        if dd >= DRAWDOWN_PAUSE * 100 and not self.paused:
            self.paused = True
            log_msg(f"[RISK] PAUSED — DD {dd:.0f}%")

        total = self.wins + self.losses
        wr = self.wins / total * 100 if total else 0
        elapsed = time.time() - pos["entry_time"]
        ret_pct = round(pnl / (pos["shares"] * pos["entry_price"]) * 100, 1) if pnl != 0 else 0

        log_msg(f"[DONE] #{pos['id']} {pos['asset']} {pos['side']} {result} | "
                f"P&L ${pnl:+.2f} ({ret_pct:+.0f}%) | bank ${self.bankroll:.2f} | "
                f"{self.wins}W/{self.losses}L ({wr:.0f}%)")

        try:
            self.log_file.write(json.dumps({
                "id": pos["id"], "asset": pos["asset"], "side": pos["side"],
                "result": result, "entry_price": pos["entry_price"],
                "exit_price": exit_price, "shares": pos["shares"],
                "pnl": pnl, "return_pct": ret_pct, "bankroll": self.bankroll,
                "btc_at_entry": pos["btc_at_entry"],
                "reversal_strength": pos["reversal_strength"],
                "hold_seconds": round(elapsed, 1),
                "question": pos["question"],
                "time": datetime.now(timezone.utc).isoformat(),
            }) + "\n")
            self.log_file.flush()
        except Exception:
            pass

        self._write_summary()
        self.position = None

        icon = "🟢" if pnl > 0 else "🔴"
        asyncio.create_task(send_telegram(
            f"{icon} <b>{BOT_NAME} #{pos['id']}</b>\n"
            f"{pos['asset']} {pos['side']} @ ${pos['entry_price']:.2f} → {result}\n"
            f"P&L: ${pnl:+.2f} ({ret_pct:+.0f}%) | Bank: ${self.bankroll:.2f}\n"
            f"{self.wins}W/{self.losses}L ({wr:.0f}%)"))

    def _write_summary(self):
        elapsed = (time.time() - self.start_time) / 60
        total = self.wins + self.losses
        wr = self.wins / total * 100 if total else 0
        summary = {
            "bot": BOT_NAME,
            "elapsed_minutes": round(elapsed, 1),
            "trades": total, "wins": self.wins, "losses": self.losses,
            "win_rate": round(wr, 1),
            "bankroll": round(self.bankroll, 2),
            "peak": round(self.peak, 2),
            "pnl_total": round(self.bankroll - STARTING_BANKROLL, 2),
            "max_dd": round(self.max_dd, 1),
            "signals_detected": self.signals_detected,
            "expensive_range": f"${EXPENSIVE_MIN}-${EXPENSIVE_MAX}",
            "sl_price": SL_PRICE,
            "btc_price": round(self.coinbase.price, 2),
            "assets": ASSETS,
            "updated": datetime.now(timezone.utc).isoformat(),
        }
        atomic_write_json(SUMMARY_FILE, summary)

    def print_status(self):
        elapsed = (time.time() - self.start_time) / 60
        total = self.wins + self.losses
        wr = self.wins / total * 100 if total else 0
        pnl = self.bankroll - STARTING_BANKROLL
        bet = min(self.bankroll * BET_PCT, MAX_BET)

        print(f"\n  [{ts()}] {'='*60}")
        print(f"  {BOT_NAME} | {elapsed:.0f}min | {'PAUSED' if self.paused else 'LIVE' if self.engine else 'PAPER'}")
        print(f"  Strategy: INVERSE of Reversal Sniper — ride trend, don't fade it")
        print(f"  Buy expensive side (${EXPENSIVE_MIN}-${EXPENSIVE_MAX}) when V1 would buy cheap")
        print(f"  SL: ${SL_PRICE} | Hold to $1.00 | Maker 0% fee")
        print(f"  BTC: ${self.coinbase.price:,.2f} | Coinbase: {'OK' if self.coinbase.connected else 'DOWN'}")
        print(f"  Bank: ${self.bankroll:.2f} (${pnl:+.2f}) | Peak: ${self.peak:.2f} | DD: {self.max_dd:.0f}%")
        print(f"  Bet: ${bet:.2f} | Trades: {total} ({self.wins}W/{self.losses}L) WR: {wr:.0f}%")
        print(f"  Signals: {self.signals_detected}")
        if self.position:
            pos = self.position
            held = time.time() - pos["entry_time"]
            print(f"  OPEN: #{pos['id']} {pos['asset']} {pos['side']} @ ${pos['entry_price']:.2f} ({held:.0f}s)")
        print()


async def run_status(bot):
    while True:
        await asyncio.sleep(60)
        bot.print_status()


async def main():
    print("=" * 65)
    print(f"  {BOT_NAME} — Inverse of Reversal Sniper (Ride the Trend)")
    print("=" * 65)
    print(f"  When V1 buys cheap (${CHEAP_MIN}-${CHEAP_MAX}), we buy expensive (${EXPENSIVE_MIN}-${EXPENSIVE_MAX})")
    print(f"  V1 is 5% WR → this should be ~95% WR")
    print(f"  SL ${SL_PRICE} | Hold to $1.00 | Maker 0% fee")
    print(f"  Assets: {', '.join(ASSETS)} | Bankroll: ${STARTING_BANKROLL} | Bet: {int(BET_PCT*100)}%")
    print()

    bot = TrendRiderBot()
    bot.init_clob()
    bot._write_summary()

    log_msg(f"[INIT] {'LIVE' if bot.engine else 'PAPER'} mode — Bank: ${bot.bankroll:.2f}")

    asyncio.create_task(send_telegram(
        f"📈 <b>{BOT_NAME}</b>\n"
        f"Inverse reversal — ride trend\n"
        f"Buy ${EXPENSIVE_MIN}-${EXPENSIVE_MAX} | SL ${SL_PRICE}\n"
        f"Bank: ${bot.bankroll:.2f}"))

    await asyncio.gather(
        bot.coinbase.run(),
        bot.run(),
        run_status(bot))


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\nStopped.")
