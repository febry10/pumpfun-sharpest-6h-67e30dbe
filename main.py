"""Surge & Shepherd — a Pump.fun paper-trading bot for make.fun replay v2.

Thesis: in a 6-hour sprint the winners are young bonding-curve coins whose
real SOL reserve is ramping fast on broad retail flow — many distinct
buyers, little sell pressure, no dominant whale. A loose strict filter
catches more of those runners than a tight one, and the money is made by
pressing them: up to five fast adds of 0.50 SOL while the position is in
profit and the reserve is still climbing, then a wide exit (far
take-profit plus trailing stop) so a rare runner can pay for the many
small stop-outs. A buy-volume acceleration filter was tried and REJECTED:
any threshold >= 1.0 blocks the runners and turns the dev score negative,
so it stays in the code disabled (ENTRY_MIN_ACCEL = 0.0).

Guardrail shepherding: the final window needs round trips on at least 20
coins in 6 hours. The bot tracks the stream's block_time and its own entry
rate; if entries lag the pace that lands ~25 coins in 6 hours, it also
takes small, fast-exiting "shepherd" entries — but only on coins already
older than the strict entry window, so a shepherd can never steal a slot
from a coin that might still earn a full strict stake, and only while at
least three position slots are free.

Deterministic: the only clock is block_time from the event stream; no
randomness, no network, no wall clock. Python 3.13 standard library only;
the replay wire protocol lives in vendor/makefun_bot.py. Each hello starts
a fresh run; every batch of orders the bot emits is a pure function of
the events seen so far.
"""

import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "vendor"))

import makefun_bot  # noqa: E402

LAMPORTS = makefun_bot.LAMPORTS_PER_SOL

# --- strict entry: young coin, surging reserve, accelerating buys --------
ENTRY_MIN_AGE = 4
ENTRY_MAX_AGE = 140
ENTRY_MIN_REAL = 6.0
ENTRY_MAX_REAL = 50.0
RAMP_SPAN = 70
ENTRY_MIN_RAMP = 1.35
ACCEL_SPAN = 30              # slots per half-window for buy-volume accel
ENTRY_MIN_ACCEL = 0.0
ENTRY_MIN_BUYERS = 14
ENTRY_MIN_BUYS = 18
ENTRY_MAX_SELL_FRAC = 0.2
ENTRY_MAX_WHALE_FRAC = 0.3
ENTRY_MIN_TRADE = 0.03
ENTRY_MAX_TRADE = 4.0
ENTRY_STAKE = 0.65           # SOL per strict entry (before 1% reserve cap)
ENTRY_MIN_STAKE = 0.05

# --- adds: only into a profitable, still-climbing position ---------------
ADD_SIZE = 0.5
ADD_LIMIT = 5
ADD_MIN_GAIN = 1.0
ADD_MIN_RAMP = 1.1
ADD_SPACING = 8
ADD_MAX_COST = 2.6

# --- exits ----------------------------------------------------------------
EXIT_TAKE_PROFIT = 6.0
EXIT_STOP_LOSS = 0.9
EXIT_TRAIL_ARM = 1.8
EXIT_TRAIL_KEEP = 0.75
EXIT_MAX_HOLD = 300
EXIT_STALE_AFTER = 130
EXIT_STALE_GAIN = 1.03
EXIT_COLLAPSE = 0.68

# --- shepherd pacing: old-coin fillers only, to reach 20+ coins ----------
PACE_PER_HOUR = 4.2          # target entries per hour of stream time
PACE_WARMUP_HOURS = 0.5      # ignore pacing before this much stream time
SHEPHERD_MIN_AGE = 141       # strictly above the strict window: no cannibalism
SHEPHERD_MAX_AGE = 400
SHEPHERD_MIN_REAL = 3.0
SHEPHERD_MAX_REAL = 80.0
SHEPHERD_MIN_RAMP = 1.15
SHEPHERD_MIN_BUYERS = 8
SHEPHERD_MIN_BUYS = 10
SHEPHERD_MAX_SELL_FRAC = 0.40
SHEPHERD_MAX_WHALE_FRAC = 0.45
SHEPHERD_STAKE = 0.015
SHEPHERD_TAKE_PROFIT = 1.40
SHEPHERD_STOP_LOSS = 0.90
SHEPHERD_MAX_HOLD = 80
SHEPHERD_MIN_FREE = 3        # free position slots required

BUY_SLIPPAGE = 1500          # bps
SELL_SLIPPAGE = 3000         # bps

# Per-mint flow ledger, only for coins whose CreateEvent we saw.
# mint -> {born, buyers {user: lamports}, n_buys, buy_vol, sell_vol,
#          last_trade_sol, reserves [(slot, real)], buys [(slot, lamports)]}
ledger = {}
# Mints ever entered (one entry per coin, never re-enter).
touched_mints = set()
# Open positions. mint -> {flavour, buys, last_add_slot, opened_slot,
#                          best_gain, best_real}
open_book = {}
stream_opened_at = None
entries_total = 0


def fresh_ledger(slot):
    return {
        "born": slot,
        "buyers": {},
        "n_buys": 0,
        "buy_vol": 0,
        "sell_vol": 0,
        "last_trade_sol": 0.0,
        "reserves": [],
        "buys": [],
    }


def note_trade(rec, event):
    """Fold one TradeEvent into a coin's flow ledger."""
    amount = int(event.get("quote_amount") or event.get("sol_amount") or 0)
    slot = event["slot"]
    if event.get("is_buy"):
        who = event.get("user") or ""
        rec["buyers"][who] = rec["buyers"].get(who, 0) + amount
        rec["n_buys"] += 1
        rec["buy_vol"] += amount
        rec["last_trade_sol"] = amount / LAMPORTS
        rec["buys"].append((slot, amount))
    else:
        rec["sell_vol"] += amount
    real = int(event.get("real_quote_reserves") or 0)
    trail = rec["reserves"]
    if trail and trail[-1][0] == slot:
        trail[-1] = (slot, real)
    else:
        trail.append((slot, real))
    # Keep only what the ramp / acceleration windows can still use.
    horizon = slot - RAMP_SPAN - 2 * ACCEL_SPAN - 20
    cut = 0
    while cut < len(trail) and trail[cut][0] < horizon:
        cut += 1
    if cut:
        del trail[:cut]
    cut = 0
    while cut < len(rec["buys"]) and rec["buys"][cut][0] < horizon:
        cut += 1
    if cut:
        del rec["buys"][:cut]


def reserve_growth(rec, slot, real_now):
    """Real-reserve multiple over roughly the last RAMP_SPAN slots."""
    trail = rec["reserves"]
    if len(trail) < 2:
        return 0.0
    want = slot - RAMP_SPAN
    base = None
    for sample_slot, sample_real in trail:
        if sample_slot <= want:
            base = (sample_slot, sample_real)
        else:
            break
    if base is None:
        if slot - trail[0][0] < 40:
            return 0.0
        base = trail[0]
    if base[1] <= 0:
        return 0.0
    return real_now / base[1]


def buy_acceleration(rec, slot):
    """Buy volume in the last ACCEL_SPAN slots vs the ACCEL_SPAN before."""
    recent = 0
    prior = 0
    edge = slot - ACCEL_SPAN
    floor = slot - 2 * ACCEL_SPAN
    for when, amount in rec["buys"]:
        if when < floor:
            continue
        if when > edge:
            recent += amount
        else:
            prior += amount
    if prior <= 0:
        return 0.0 if recent <= 0 else 99.0
    return recent / prior


def flow_clean(rec, min_buyers, min_buys, max_sell, max_whale):
    """Broad retail flow: enough buyers/trades, little selling, no whale."""
    if len(rec["buyers"]) < min_buyers or rec["n_buys"] < min_buys:
        return False
    total = rec["buy_vol"] + rec["sell_vol"]
    if total <= 0 or rec["buy_vol"] <= 0:
        return False
    if rec["sell_vol"] / total > max_sell:
        return False
    biggest = max(rec["buyers"].values())
    return biggest / rec["buy_vol"] <= max_whale


def strict_match(rec, slot, real_sol, ramp, accel):
    age = slot - rec["born"]
    if not ENTRY_MIN_AGE <= age <= ENTRY_MAX_AGE:
        return False
    if not ENTRY_MIN_REAL <= real_sol <= ENTRY_MAX_REAL:
        return False
    if ramp < ENTRY_MIN_RAMP or accel < ENTRY_MIN_ACCEL:
        return False
    if not ENTRY_MIN_TRADE <= rec["last_trade_sol"] <= ENTRY_MAX_TRADE:
        return False
    return flow_clean(
        rec, ENTRY_MIN_BUYERS, ENTRY_MIN_BUYS,
        ENTRY_MAX_SELL_FRAC, ENTRY_MAX_WHALE_FRAC,
    )


def shepherd_match(rec, slot, real_sol, ramp):
    age = slot - rec["born"]
    if not SHEPHERD_MIN_AGE <= age <= SHEPHERD_MAX_AGE:
        return False
    if not SHEPHERD_MIN_REAL <= real_sol <= SHEPHERD_MAX_REAL:
        return False
    if ramp < SHEPHERD_MIN_RAMP:
        return False
    return flow_clean(
        rec, SHEPHERD_MIN_BUYERS, SHEPHERD_MIN_BUYS,
        SHEPHERD_MAX_SELL_FRAC, SHEPHERD_MAX_WHALE_FRAC,
    )


def gain_now(state, mint):
    """Curve price / average entry price for a held mint, else None."""
    holding = state.positions.get(mint)
    curve = state.curves.get(mint)
    if holding is None or curve is None:
        return None
    if holding.token_amount <= 0 or curve.virtual_token_reserves <= 0:
        return None
    entry_price = holding.cost_lamports / holding.token_amount
    if entry_price <= 0:
        return None
    spot = curve.virtual_quote_reserves / curve.virtual_token_reserves
    return spot / entry_price


def handle_batch(state, batch):
    global stream_opened_at, entries_total
    slot = batch["slot"]
    caps = state.hello["caps"]
    orders = []
    candidates = []

    for event in batch["events"]:
        mint = event["mint"]
        kind = event["event"]
        when = event.get("block_time")
        if stream_opened_at is None and when:
            stream_opened_at = when
        if kind == "CreateEvent":
            if mint not in ledger:
                ledger[mint] = fresh_ledger(event["slot"])
        elif kind == "TradeEvent":
            rec = ledger.get(mint)
            if rec is not None:
                note_trade(rec, event)
                if mint not in touched_mints:
                    candidates.append(mint)

    # Bound memory on a long window: drop ledgers far past entry age that
    # we neither hold nor track in the book. Deterministic scan order.
    if len(ledger) > 4000:
        drop = [
            m for m, r in ledger.items()
            if slot - r["born"] > SHEPHERD_MAX_AGE + 60
            and m not in state.positions
            and m not in open_book
        ]
        for m in drop:
            del ledger[m]

    selling = {
        p.order["mint"] for p in state.pending.values() if p.order["side"] == "sell"
    }
    buying = {
        p.order["mint"] for p in state.pending.values() if p.order["side"] == "buy"
    }

    # --- manage open positions: exits first, then adds -------------------
    for mint in list(open_book):
        holding = state.positions.get(mint)
        curve = state.curves.get(mint)
        if holding is None:
            if mint not in buying:
                del open_book[mint]
            continue
        if curve is None or curve.complete or mint in selling:
            continue
        pos = open_book[mint]
        gain = gain_now(state, mint)
        if gain is None:
            continue
        pos["best_gain"] = max(pos["best_gain"], gain)
        pos["best_real"] = max(pos["best_real"], curve.real_quote_reserves)
        held = slot - pos["opened_slot"]
        shepherd = pos["flavour"] == "shepherd"

        if shepherd:
            should_sell = (
                gain >= SHEPHERD_TAKE_PROFIT
                or gain <= SHEPHERD_STOP_LOSS
                or held >= SHEPHERD_MAX_HOLD
            )
        else:
            should_sell = (
                gain >= EXIT_TAKE_PROFIT
                or gain <= EXIT_STOP_LOSS
                or held >= EXIT_MAX_HOLD
                or (held >= EXIT_STALE_AFTER and gain < EXIT_STALE_GAIN)
                or (
                    pos["best_gain"] >= EXIT_TRAIL_ARM
                    and gain <= pos["best_gain"] * EXIT_TRAIL_KEEP
                )
                or (
                    pos["best_real"] > 0
                    and curve.real_quote_reserves < pos["best_real"] * EXIT_COLLAPSE
                )
            )
        if should_sell:
            orders.append({
                "side": "sell",
                "mint": mint,
                "token_amount": holding.token_amount,
                "max_slippage_bps": SELL_SLIPPAGE,
            })
            continue

        # Add only into a profitable strict position whose reserve still climbs.
        if (
            not shepherd
            and pos["buys"] <= ADD_LIMIT
            and mint not in buying
            and gain >= ADD_MIN_GAIN
            and slot - pos["last_add_slot"] >= ADD_SPACING
            and holding.cost_lamports < ADD_MAX_COST * LAMPORTS
            and len(orders) < caps["max_orders_per_batch"]
        ):
            rec = ledger.get(mint)
            ramp = (
                reserve_growth(rec, slot, curve.real_quote_reserves)
                if rec is not None else 0.0
            )
            if ramp >= ADD_MIN_RAMP:
                room = state.max_buy_lamports(mint)
                size = min(int(ADD_SIZE * LAMPORTS), room)
                if (
                    size >= int(ENTRY_MIN_STAKE * LAMPORTS)
                    and state.free_cash_lamports() >= size + state.tx_fee_lamports()
                ):
                    orders.append({
                        "side": "buy",
                        "mint": mint,
                        "quote_lamports": size,
                        "max_slippage_bps": BUY_SLIPPAGE,
                    })
                    pos["buys"] += 1
                    pos["last_add_slot"] = slot

    # --- new entries -------------------------------------------------------
    # Are we behind the entry pace the 20-coin guardrail needs?
    behind = False
    latest_time = None
    for event in batch["events"]:
        if event.get("block_time"):
            latest_time = event["block_time"]
    if stream_opened_at is not None and latest_time is not None:
        hours = (latest_time - stream_opened_at) / 3600.0
        if hours >= PACE_WARMUP_HOURS:
            behind = entries_total < PACE_PER_HOUR * hours

    seen = set()
    for mint in candidates:
        if mint in seen or mint in touched_mints:
            continue
        seen.add(mint)
        if len(orders) >= caps["max_orders_per_batch"]:
            break
        used = state.committed_position_count() + sum(
            1 for o in orders if o["side"] == "buy" and o["mint"] not in open_book
        )
        if used >= caps["max_open_positions"]:
            break
        rec = ledger.get(mint)
        curve = state.curves.get(mint)
        if rec is None or curve is None or curve.complete:
            continue
        real_sol = curve.real_quote_reserves / LAMPORTS
        ramp = reserve_growth(rec, slot, curve.real_quote_reserves)

        flavour = None
        stake = 0.0
        if strict_match(rec, slot, real_sol, ramp, buy_acceleration(rec, slot)):
            flavour, stake = "strict", ENTRY_STAKE
        elif (
            behind
            and caps["max_open_positions"] - used >= SHEPHERD_MIN_FREE
            and shepherd_match(rec, slot, real_sol, ramp)
        ):
            flavour, stake = "shepherd", SHEPHERD_STAKE
        if flavour is None:
            continue

        room = state.max_buy_lamports(mint)
        size = min(int(stake * LAMPORTS), room)
        floor = (
            int(ENTRY_MIN_STAKE * LAMPORTS)
            if flavour == "strict" else int(0.011 * LAMPORTS)
        )
        if size < floor:
            continue
        already = sum(o.get("quote_lamports", 0) for o in orders if o["side"] == "buy")
        if state.free_cash_lamports() - already < size + state.tx_fee_lamports():
            continue
        orders.append({
            "side": "buy",
            "mint": mint,
            "quote_lamports": size,
            "max_slippage_bps": BUY_SLIPPAGE,
        })
        touched_mints.add(mint)
        entries_total += 1
        open_book[mint] = {
            "flavour": flavour,
            "buys": 1,
            "last_add_slot": slot,
            "opened_slot": slot,
            "best_gain": 1.0,
            "best_real": curve.real_quote_reserves,
        }

    return orders[: caps["max_orders_per_batch"]]


if __name__ == "__main__":
    makefun_bot.run(handle_batch)
