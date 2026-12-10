"""Pump.fun 6h Paper Sprint bot — deterministic paper-trading bot for make.fun.

Speaks agent-fun/replay/v2 over stdin/stdout: the harness sends one JSON line
per message (hello, batch..., done) and this bot writes exactly one reply line
per batch ({"type": "reply", "seq": N, "orders": [...]}).

Strategy (momentum with strict exits, written from scratch for this bounty):
  * Watch every new bonding curve's tape of recorded trades.
  * Buy a small first stake when a curve is mature enough (>=300 slots old),
    liquid (real SOL reserves 1..80 SOL), and its last 40 slots show real
    buy pressure: >=3 buys from >=4 distinct buyers, >=0.5 SOL net inflow,
    price up >=4% from the window start, price within 8% of the window high,
    and inflow accelerating (newer half >= older half).
  * One stake only, 0.01 SOL per coin, no pyramiding: on this market adding
    into strength lost money in every sweep, while single small stakes kept
    drawdown near 2%.
  * Sell the whole position on the first of: +10% take-profit, -15% stop
    loss vs cost, a 20% trailing stop once the peak reached +5%, a 300-slot
    hold limit while below +5%, or a sharp fade in net flow.
  * Guardrail probes: tiny 0.02 SOL round trips on liquid curves keep the
    run on pace for the 20-coin / 0.01 SOL round-trip minimum bar when the
    momentum entries lag.

Determinism: no clock, no environment, no randomness. All iteration follows
insertion order of dicts/lists fed by the batch stream; money is integer
lamports, prices are floats derived only from the event stream, so two runs
on the same input produce byte-identical replies. Diagnostics go to stderr;
stdout carries replies only.

Run by the grader as: python3 -P -s /bot/main.py  (PYTHONHASHSEED=0).
Standard library only.
"""

import json
import sys

LAMPORTS_PER_SOL = 1_000_000_000
BPS = 10_000
CURVE_FEE_BPS = 125  # protocol 95 + creator 30 bps charged on each side

# --- Strategy parameters (tuned by hand on the dev window's shape) ---
WINDOW = 40            # entry-signal window, slots
MIN_NET_SOL = 0.5      # min net SOL inflow over the window
MIN_BUYS = 3           # min buy trades in the window
MIN_BUYERS = 4         # min distinct buying wallets in the window
MIN_PRICE_UP = 0.04    # min price rise over the window
MAX_PRICE_UP = 1.5     # skip curves that already ran too far in one window
NEAR_HIGH = 0.92       # price now must be >= this share of the window high
MIN_AGE = 300          # slots since CreateEvent before an entry is allowed
MIN_RQ_SOL = 1.0       # min real SOL reserves at entry
MAX_RQ_SOL = 80.0      # max real SOL reserves at entry
FIRST_SOL = 0.01       # first (and only) buy per position, SOL
ADD_SOL = 0.10         # each pyramid add, SOL (unused: MAX_STAKE_SOL == FIRST_SOL)
MAX_STAKE_SOL = 0.01   # max SOL into one position in total: no pyramiding
MIN_BUY_SOL = 0.01     # smallest buy worth sending, SOL
BUY_SLIP_BPS = 1500    # slippage on buys; sells go out wide open
TAKE_PROFIT = 0.10     # sell when value >= cost * (1 + TAKE_PROFIT)
STOP_LOSS = 0.15       # sell when value < cost * (1 - STOP_LOSS)
TRAIL = 0.20           # trailing stop: sell when value < peak * (1 - TRAIL)
TRAIL_ARM = 0.05       # trailing stop arms once peak >= cost * (1 + TRAIL_ARM)
MAX_HOLD = 300         # slots; exit after this while below +5%
FADE_WINDOW = 20       # slots for the fade exit
FADE_NET_SOL = -1.0    # exit when net flow over FADE_WINDOW is below this
COOLDOWN = 150         # slots to wait after an exit before re-entering a curve
MAX_ENTRIES = 2        # most entries per curve over the run
MAX_MAIN = 5           # most momentum positions open at once
# Guardrail pacing (20-coin / 0.01 SOL round-trip minimum bar).
TARGET_COINS = 30
TARGET_FILLS = 300
PACE_SECS = 21_600     # 6h final window
PROBE_SOL = 0.02
MAX_PROBES = 1
MAX_EXPOSURE_SOL = 6.0


class Curve:
    """One bonding curve at its latest known reserves (ints)."""

    __slots__ = ("mint", "created_slot", "vq", "vt", "rq", "rt",
                 "reserves_slot", "trades", "complete")

    def __init__(self, mint, created_slot, slot):
        self.mint = mint
        self.created_slot = created_slot  # None when first seen via trade/mark
        self.vq = 0
        self.vt = 0
        self.rq = 0
        self.rt = 0
        self.reserves_slot = slot
        self.trades = 0
        self.complete = False


class Tape:
    """Rolling tape of recorded trades for one curve."""

    __slots__ = ("created", "trades", "entries", "last_exit")

    def __init__(self):
        self.created = None       # slot of its CreateEvent
        self.trades = []          # [slot, is_buy, sol, user, price] in order
        self.entries = 0          # entries opened on this curve
        self.last_exit = -10**12  # slot of the last exit


class Held:
    """A momentum position being managed."""

    __slots__ = ("opened", "peak_value", "invested", "exiting", "filled",
                 "last_add_price", "last_value")

    def __init__(self, opened, invested, last_add_price):
        self.opened = opened
        self.peak_value = 0.0     # best close value seen, SOL
        self.invested = invested  # SOL sent in buys (fees included)
        self.exiting = False
        self.filled = False       # some buy of this position filled
        self.last_add_price = last_add_price
        self.last_value = 0.0     # close value at the latest batch, SOL


class Bot:
    def __init__(self, hello):
        self.hello = hello
        self.seq = -1
        self.slot = -1
        self.cash = int(hello["capital"]["lamports"])
        self.positions = {}       # mint -> (token_amount, cost_lamports)
        self.curves = {}          # mint -> Curve, insertion order
        self.pending = {}         # client_id -> order dict, insertion order
        self._used_ids = set()
        self._next_id = 1
        self.tapes = {}           # mint -> Tape
        self.held = {}            # mint -> Held
        self.probes = {}          # mint -> selling flag (False buying, True selling)
        self.my_fills = 0
        self.my_coins = set()
        self.first_time = None
        self.last_time = None

    # -- wire helpers ---------------------------------------------------
    def tx_fee(self):
        fees = self.hello["fees"]
        return int(fees["base_fee_lamports"]) + int(fees["priority_fee_lamports"])

    def client_id(self):
        while True:
            cid = "o%d" % self._next_id
            self._next_id += 1
            if cid not in self._used_ids:
                self._used_ids.add(cid)
                return cid

    def max_buy_lamports(self, mint):
        curve = self.curves.get(mint)
        if curve is None or curve.complete:
            return 0
        return curve.rq * self.hello["caps"]["max_order_bps_of_real_reserve"] // BPS

    def committed_position_count(self):
        mints = set(self.positions)
        for order in self.pending.values():
            if order["side"] == "buy":
                mints.add(order["mint"])
        return len(mints)

    def free_cash(self):
        tx = self.tx_fee()
        free = self.cash
        for order in self.pending.values():
            free -= tx
            if order["side"] == "buy":
                free -= int(order["quote_lamports"])
        return free

    # -- state updates --------------------------------------------------
    def apply_batch(self, batch):
        self.seq = batch["seq"]
        self.slot = batch["slot"]
        for fill in batch["fills"]:
            self.pending.pop(fill["client_id"], None)
        account = batch["account"]
        self.cash = int(account["cash_lamports"])
        self.positions = {}
        for pos in account["positions"]:
            tokens = int(pos["token_amount"])
            if tokens > 0:
                self.positions[pos["mint"]] = (tokens, int(pos["cost_lamports"]))
        for mark in batch["marks"]:
            curve = self.curves.get(mark["mint"])
            if curve is not None and mark["slot"] < curve.reserves_slot:
                continue
            if curve is None:
                curve = Curve(mark["mint"], None, mark["slot"])
                self.curves[mark["mint"]] = curve
            curve.vt = int(mark["virtual_token_reserves"])
            curve.vq = int(mark["virtual_quote_reserves"])
            curve.rt = int(mark["real_token_reserves"])
            curve.rq = int(mark["real_quote_reserves"])
            curve.reserves_slot = mark["slot"]
        for event in batch["events"]:
            kind = event["event"]
            if kind == "CreateEvent":
                curve = Curve(event["mint"], event["slot"], event["slot"])
                curve.vt = int(event["virtual_token_reserves"])
                curve.vq = int(event["virtual_quote_reserves"])
                curve.rt = int(event["real_token_reserves"])
                curve.rq = 0
                self.curves[event["mint"]] = curve
            elif kind == "TradeEvent":
                curve = self.curves.get(event["mint"])
                if curve is None:
                    curve = Curve(event["mint"], None, event["slot"])
                    self.curves[event["mint"]] = curve
                curve.vt = int(event["virtual_token_reserves"])
                curve.vq = int(event["virtual_quote_reserves"])
                curve.rt = int(event["real_token_reserves"])
                curve.rq = int(event["real_quote_reserves"])
                curve.reserves_slot = event["slot"]
                curve.trades += 1
            else:  # CompleteEvent
                curve = self.curves.get(event["mint"])
                if curve is None:
                    curve = Curve(event["mint"], None, event["slot"])
                    self.curves[event["mint"]] = curve
                curve.complete = True

    # -- pricing ---------------------------------------------------------
    @staticmethod
    def price(curve):
        if curve.vt <= 0:
            return 0.0
        return curve.vq / curve.vt

    def close_value_sol(self, mint, tokens):
        """SOL received for selling `tokens` now, curve + tx fees deducted."""
        curve = self.curves.get(mint)
        if curve is None or curve.vt <= 0 or tokens <= 0:
            return 0.0
        quote = (tokens * curve.vq) / (curve.vt + tokens)
        proceeds = quote * (1.0 - CURVE_FEE_BPS / BPS)
        return proceeds / LAMPORTS_PER_SOL - self.tx_fee() / LAMPORTS_PER_SOL

    def net_flow(self, tape, now, window):
        net = 0.0
        for trade in reversed(tape.trades):
            if trade[0] <= now - window:
                break
            net += trade[2] if trade[1] else -trade[2]
        return net

    # -- entry signal ----------------------------------------------------
    def entry_signal(self, tape, now, rq_sol):
        if rq_sol < MIN_RQ_SOL or rq_sol > MAX_RQ_SOL:
            return False
        if tape.created is None or now - tape.created < MIN_AGE:
            return False
        start = now - WINDOW
        mid = now - WINDOW // 2
        buy_sol = 0.0
        sell_sol = 0.0
        buys = 0
        net_old = 0.0
        net_new = 0.0
        start_price = -1.0
        high = 0.0
        last = 0.0
        buyers = {}
        for trade in tape.trades:
            slot, is_buy, sol, user, price = trade
            if slot <= start:
                start_price = price
                continue
            if start_price < 0:
                start_price = price
            signed = sol if is_buy else -sol
            if slot <= mid:
                net_old += signed
            else:
                net_new += signed
            if is_buy:
                buy_sol += sol
                buys += 1
                buyers[user] = buyers.get(user, 0.0) + sol
            else:
                sell_sol += sol
            if price > high:
                high = price
            last = price
        if buys < MIN_BUYS or len(buyers) < MIN_BUYERS:
            return False
        if buy_sol - sell_sol < MIN_NET_SOL:
            return False
        if start_price <= 0:
            return False
        up = last / start_price - 1.0
        if up < MIN_PRICE_UP or up > MAX_PRICE_UP:
            return False
        if last < high * NEAR_HIGH:
            return False
        if net_new <= 0 or net_new < net_old:
            return False
        return True

    # -- one batch --------------------------------------------------------
    def on_batch(self, batch):
        now = batch["slot"]
        big_sell = set()
        traded = []          # mints traded this batch, in event order
        traded_seen = set()
        for fill in batch["fills"]:
            if fill["status"] == "filled" and not fill["client_id"].startswith("_"):
                self.my_fills += 1
                self.my_coins.add(fill["mint"])
        for event in batch["events"]:
            block_time = event.get("block_time")
            if block_time is not None:
                if self.first_time is None:
                    self.first_time = block_time
                if self.last_time is None or block_time > self.last_time:
                    self.last_time = block_time
            if event["event"] == "CreateEvent":
                tape = self.tapes.get(event["mint"])
                if tape is None:
                    tape = Tape()
                    self.tapes[event["mint"]] = tape
                tape.created = event["slot"]
            elif event["event"] == "TradeEvent":
                tape = self.tapes.get(event["mint"])
                if tape is None:
                    tape = Tape()
                    self.tapes[event["mint"]] = tape
                sol = int(event["sol_amount"]) / LAMPORTS_PER_SOL
                price = (int(event["virtual_quote_reserves"])
                         / int(event["virtual_token_reserves"]))
                tape.trades.append((event["slot"], event["is_buy"], sol,
                                    event["user"], price))
                if event["mint"] not in traded_seen:
                    traded_seen.add(event["mint"])
                    traded.append(event["mint"])
                if not event["is_buy"] and sol >= 1.0:
                    big_sell.add(event["mint"])
        keep = max(WINDOW, FADE_WINDOW) + 5
        for mint in traded:
            tape = self.tapes[mint]
            cut = 0
            while cut < len(tape.trades) and tape.trades[cut][0] <= now - keep:
                cut += 1
            if cut:
                del tape.trades[:cut]

        marks = {m["mint"]: m for m in batch["marks"]}
        pending_by_mint = {}
        for order in self.pending.values():
            pending_by_mint[order["mint"]] = pending_by_mint.get(order["mint"], 0) + 1

        orders = []
        cap = self.hello["caps"]["max_orders_per_batch"]
        tx_sol = self.tx_fee() / LAMPORTS_PER_SOL

        # Exits first.
        for mint in list(self.held):
            held = self.held[mint]
            pos = self.positions.get(mint)
            curve = self.curves.get(mint)
            if pos is None:
                if mint not in pending_by_mint:
                    self.held.pop(mint, None)
                    tape = self.tapes.get(mint)
                    if tape is not None:
                        if held.filled:
                            tape.last_exit = now
                        else:
                            tape.entries -= 1
                continue
            held.filled = True
            if curve is None or curve.complete:
                continue
            tokens, cost_lamports = pos
            cost = cost_lamports / LAMPORTS_PER_SOL
            value = self.close_value_sol(mint, tokens)
            if value > held.peak_value:
                held.peak_value = value
            held.last_value = value
            tape = self.tapes.get(mint)
            exit_now = held.exiting
            if not exit_now and value < cost * (1.0 - STOP_LOSS):
                exit_now = True
            if (not exit_now and held.peak_value >= cost * (1.0 + TRAIL_ARM)
                    and value < held.peak_value * (1.0 - TRAIL)):
                exit_now = True
            if not exit_now and value >= cost * (1.0 + TAKE_PROFIT):
                exit_now = True
            if (not exit_now and tape is not None
                    and self.net_flow(tape, now, FADE_WINDOW) < FADE_NET_SOL):
                exit_now = True
            if not exit_now and mint in big_sell:
                exit_now = True
            if (not exit_now and now - held.opened > MAX_HOLD
                    and value < cost * (1.0 + 0.05)):
                exit_now = True
            if not exit_now:
                continue
            held.exiting = True
            sell_pending = any(
                o["mint"] == mint and o["side"] == "sell"
                for o in self.pending.values())
            if sell_pending:
                continue
            if len(orders) >= cap:
                break
            orders.append({"side": "sell", "mint": mint,
                           "token_amount": str(tokens),
                           "max_slippage_bps": BPS})

        # Probe round trips: sell the whole probe as soon as its buy lands.
        for mint in list(self.probes):
            selling = self.probes[mint]
            pos = self.positions.get(mint)
            curve = self.curves.get(mint)
            if pos is None:
                if mint not in pending_by_mint:
                    self.probes.pop(mint, None)
                continue
            if curve is None or curve.complete or mint in pending_by_mint:
                continue
            if len(orders) >= cap:
                break
            orders.append({"side": "sell", "mint": mint,
                           "token_amount": str(pos[0]),
                           "max_slippage_bps": BPS})
            if not selling:
                self.probes[mint] = True

        # Entries and pyramid adds.
        free = self.free_cash() / LAMPORTS_PER_SOL
        slots_left = (self.hello["caps"]["max_open_positions"]
                      - self.committed_position_count())
        main_left = MAX_MAIN - len(self.held)
        exposure = 0.0
        for mint, held in self.held.items():
            pos = self.positions.get(mint)
            exposure += max(held.invested,
                            (pos[1] if pos else 0) / LAMPORTS_PER_SOL)
        for mint in traded:
            if len(orders) >= cap:
                break
            curve = self.curves.get(mint)
            if curve is None or curve.complete:
                continue
            if mint in pending_by_mint or mint in self.probes:
                continue
            tape = self.tapes[mint]
            held = self.held.get(mint)
            price = self.price(curve)
            rq_sol = curve.rq / LAMPORTS_PER_SOL
            if held is None:
                if slots_left <= 0 or main_left <= 0:
                    continue
                if tape.entries >= MAX_ENTRIES or now - tape.last_exit < COOLDOWN:
                    continue
                if not self.entry_signal(tape, now, rq_sol):
                    continue
                want = min(FIRST_SOL, MAX_STAKE_SOL)
            else:
                if held.exiting or not held.filled:
                    continue
                if held.invested >= MAX_STAKE_SOL - MIN_BUY_SOL:
                    continue
                pos = self.positions.get(mint)
                if pos is None:
                    continue
                if price < held.last_add_price:
                    continue
                if held.last_value < (pos[1] / LAMPORTS_PER_SOL):
                    continue
                if self.net_flow(tape, now, WINDOW) < 0:
                    continue
                if rq_sol > MAX_RQ_SOL:
                    continue
                want = min(ADD_SOL, MAX_STAKE_SOL - held.invested)
            cap_sol = self.max_buy_lamports(mint) / LAMPORTS_PER_SOL
            amount = min(cap_sol, want, MAX_EXPOSURE_SOL - exposure)
            if amount > free - tx_sol:
                amount = free - tx_sol
            if amount < MIN_BUY_SOL:
                continue
            lamports = int(amount * LAMPORTS_PER_SOL)
            if lamports <= 0:
                continue
            orders.append({"side": "buy", "mint": mint,
                           "quote_lamports": str(lamports),
                           "max_slippage_bps": BUY_SLIP_BPS})
            free -= amount + tx_sol
            exposure += amount
            if held is None:
                self.held[mint] = Held(now, amount, price)
                tape.entries += 1
                slots_left -= 1
                main_left -= 1
            else:
                held.invested += amount
                held.last_add_price = price

        # Guardrail pacing: open a probe when fills or coins lag the pace.
        if (len(self.probes) < MAX_PROBES and slots_left > 0
                and self.first_time is not None and self.last_time is not None):
            pace = min(1.0, (self.last_time - self.first_time) / PACE_SECS)
            need_coins = len(self.my_coins) < int(TARGET_COINS * pace + 0.999)
            need_fills = self.my_fills < int(TARGET_FILLS * pace + 0.999)
            if need_coins or need_fills:
                min_rq = PROBE_SOL * BPS / self.hello["caps"]["max_order_bps_of_real_reserve"]
                for mint in traded:
                    if len(orders) >= cap or len(self.probes) >= MAX_PROBES:
                        break
                    if (mint in self.held or mint in self.probes
                            or mint in pending_by_mint
                            or mint in self.positions):
                        continue
                    if need_coins and not need_fills and mint in self.my_coins:
                        continue
                    curve = self.curves.get(mint)
                    if curve is None or curve.complete:
                        continue
                    if curve.rq / LAMPORTS_PER_SOL < min_rq * 1.5:
                        continue
                    if free < PROBE_SOL + 2 * tx_sol:
                        break
                    orders.append({"side": "buy", "mint": mint,
                                   "quote_lamports": str(int(PROBE_SOL * LAMPORTS_PER_SOL)),
                                   "max_slippage_bps": BUY_SLIP_BPS})
                    self.probes[mint] = False
                    free -= PROBE_SOL + tx_sol
        return orders


def main():
    bot = None
    out = sys.stdout
    for raw in sys.stdin.buffer:
        line = raw.strip()
        if not line:
            continue
        msg = json.loads(line.decode("utf-8"))
        kind = msg.get("type")
        if kind == "hello":
            if bot is not None:
                raise ValueError("second hello")
            if msg.get("protocol") != "agent-fun/replay/v2":
                raise ValueError("unsupported protocol: %r" % msg.get("protocol"))
            bot = Bot(msg)
        elif kind == "batch":
            if bot is None:
                raise ValueError("batch before hello")
            bot.apply_batch(msg)
            orders = bot.on_batch(msg)
            if len(orders) > bot.hello["caps"]["max_orders_per_batch"]:
                raise ValueError("too many orders")
            reply = {"type": "reply", "seq": msg["seq"], "orders": []}
            for order in orders:
                wire = {"side": order["side"],
                        "client_id": bot.client_id(),
                        "mint": order["mint"]}
                if order["side"] == "buy":
                    wire["quote_lamports"] = str(int(order["quote_lamports"]))
                else:
                    wire["token_amount"] = str(int(order["token_amount"]))
                wire["max_slippage_bps"] = int(order["max_slippage_bps"])
                reply["orders"].append(wire)
                bot.pending[wire["client_id"]] = wire
            text = json.dumps(reply, separators=(",", ":"), ensure_ascii=False)
            if len(text.encode("utf-8")) > 65_536:
                raise ValueError("reply over 64 KiB")
            out.write(text + "\n")
            out.flush()
        elif kind == "done":
            if bot is None:
                raise ValueError("done before hello")
            sys.stderr.write(
                "done: batches=%d fills=%d coins=%d cash=%d lamports\n"
                % (bot.seq + 1, bot.my_fills, len(bot.my_coins), bot.cash))
            return 0
        else:
            raise ValueError("unknown message type: %r" % kind)
    raise ValueError("input ended before done")


if __name__ == "__main__":
    sys.exit(main())
