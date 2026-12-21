"""Point-in-time backtest of the bot's EXACT strategy (app.evaluate_chain + monitor rules), fetched from MT5 at startup.

Same functions as live: stoch_env, fvg_zones, swings, get_1d_week_bias, evaluate_chain. At every closed M5 bar the closed-bar
windows of every timeframe are rebuilt (same TF_BARS window sizes as live) and evaluate_chain is called on them.
Also runs the user's SMA(12)/SMA(48) cross snippet (stop-and-reverse on M5) as a baseline.

Simplifications (reported in the result): one trade per chain at a time (no burst / zone stacking), no commission/swap,
bars are bid prices with the current spread added on the ask side, SL checked before TP inside a bar, margin not modelled,
lots sized from the broker's tick value and skipped below the minimum lot exactly like live.
"""
import bisect
import json
import math
import os
import threading
import time
import traceback

BT = {"status": "idle", "progress": 0.0, "started": None, "finished": None, "error": None, "result": None}
_lock = threading.Lock()
OUT_FILE = os.path.join("/data" if os.path.isdir("/data") else "/tmp", "backtest.json")


class _Tick:
    def __init__(self, bid, ask):
        self.bid, self.ask = bid, ask


# ---------------------------------------------------------------------------------------------------------
def _chunked_rates(app, mt5, sym, tf, want):
    """copy_rates_from_pos in chunks (newest first) until `want` bars or the broker runs out of history.
    The terminal returns nothing for very large requests, so start at 5000 and halve on failure."""
    chunks, got, pos, size = [], 0, 0, 5000
    while got < want and size >= 250:
        n = min(size, want - got)
        try:
            r = mt5.copy_rates_from_pos(sym, app.tf_const(mt5, tf), pos, n)
        except Exception:
            r = None
        if r is None or len(r) == 0:
            size //= 2          # retry the same window with a smaller request
            time.sleep(1)
            continue
        chunks.append(r)
        got += len(r)
        pos += len(r)
        if len(r) < n:
            break
    out = []
    for r in reversed(chunks):  # oldest chunk first
        out.extend(list(r))
    return out


def fetch(app, mt5, sym, days):
    """Pull as much history as needed for `days` of M5 trading plus the live indicator warm-up (broker may have less)."""
    m5n = int(days * 288 * 0.75) + 1200   # weekdays only ~ 5/7 of 288 bars/day
    counts = {"M5": m5n, "M15": m5n // 3 + 400, "M30": m5n // 6 + 500, "H1": m5n // 12 + 300, "H4": m5n // 48 + 300, "D1": days + 400}
    data = {}
    for tf, n in counts.items():
        rates = _chunked_rates(app, mt5, sym, tf, n)
        if len(rates) < 70:
            raise RuntimeError(f"not enough {tf} history for {sym}")
        data[tf] = app._closed(app.unpack_candles(rates))  # drop the forming bar
    return data


def _server_offset_h(t_last):
    """Broker bar time is 'server time as UTC'; estimate its hour offset from the newest bar if the market is live."""
    age = time.time() - t_last
    if age < 1800:  # market open: newest bar opened <= ~10 min ago
        return round((t_last - (time.time() - 150)) / 3600.0)
    return 0


# ---------------------------------------------------------------------------------------------------------
def precompute_signals(app, data, meta, days, progress=None):
    """Setups depend only on the data (not on the portfolio), so evaluate every chain once per closed M5 bar and reuse for
    every scenario. Uses the exact live evaluate_chain on point-in-time windows."""
    t5, o5, h5, l5, c5 = data["M5"]
    spread = meta.get("spread_price", 0.0)
    offset_s = meta.get("server_offset_h", 0) * 3600
    k0 = max(bisect.bisect_left(t5, t5[-1] - days * 86400), 120)
    chains = app.XAU_CHAINS
    tfs_needed = {tf for ch in chains for tf in (*ch["tfs"], ch["entry"], ch["sltf"])}
    secs = app.TF_SECS
    sigs, total = {}, max(len(t5) - k0, 1)
    for k in range(k0, len(t5)):
        now = t5[k] + 300
        local_h = int(((now - offset_s) / 3600.0 + app.UTC_OFFSET_H) % 24)
        if not (app.WINDOW_START_H <= local_h < app.WINDOW_END_H):
            continue
        cache = {}
        for tf in tfs_needed:
            d = data[tf]
            n = bisect.bisect_right(d[0], now - secs[tf])
            a = max(0, n - app.TF_BARS[tf])
            cache[tf] = tuple(x[a:n] for x in d)
        tick = _Tick(c5[k], c5[k] + spread)
        found = []
        for ch in chains:
            try:
                s_, _rep = app.evaluate_chain(None, meta["sym"], ch, None, tick, cache, now_ts=now)
            except Exception:
                s_ = None
            if s_:
                found.append(s_)
        if found:
            sigs[k] = found
        if progress and k % 100 == 0:
            progress((k - k0) / total * 0.5)
        time.sleep(0)
    return sigs, k0


def simulate(app, data, meta, sigs, k0, start_balance, sc, slope_cache):
    """Live-faithful portfolio simulation of open_setup_trades / monitor_positions for one scenario `sc`:
    {name, burst, slip, comm, real (min lot + margin + 1000-lot cap)}."""
    t5, o5, h5, l5, c5 = data["M5"]
    n5 = len(t5)
    spread, slip, comm = meta.get("spread_price", 0.0), sc.get("slip", 0.0), sc.get("comm", 0.0)
    ts, tv = meta["tick_size"], meta["tick_value"]
    real = sc.get("real", True)
    vmin, vmax, vstep = (meta["vmin"], min(meta["vmax"], 1000.0), meta["vstep"]) if real else (1e-6, 1e9, 1e-6)
    mpl = meta.get("margin_per_price_lot", 0.0)  # margin per lot = mpl * price
    secs = app.TF_SECS

    balance = float(start_balance)
    peak_eq, max_dd, blown = balance, 0.0, None
    open_tr, zones = [], {}
    burst = {"BUY": False, "SELL": False}
    trades, skipped = [], {"min_lot": 0, "margin": 0, "zone_gate": 0, "disabled": 0, "caps": 0}
    kinds = {"solo": 0, "burst": 0, "fixed": 0, "ml_reentry": 0}
    uid = [0]
    queue = []   # spec Part 5: ML-profit re-entry queue [{zkey, dir, tp, r, ...}]
    ml_re = bool(sc.get("ml_reentry"))
    offset_s = meta.get("server_offset_h", 0) * 3600
    win_off = sc.get("window_offset_h")   # None = app default (UTC + TRADE_UTC_OFFSET_HOURS); a number = hours added to broker server time

    def in_window(now):
        if win_off is None:
            h = int(((now - offset_s) / 3600.0 + app.UTC_OFFSET_H) % 24)
        else:
            h = int((now / 3600.0 + win_off) % 24)
        return app.WINDOW_START_H <= h < app.WINDOW_END_H

    def slope(tf, now):
        d = data[tf]
        n = bisect.bisect_right(d[0], now - secs[tf])
        key = (tf, n)
        if key not in slope_cache:
            a = max(0, n - app.TF_BARS[tf])
            se = app.stoch_env(d[2][a:n], d[3][a:n], d[4][a:n])
            slope_cache[key] = se["slope"] if se else None
        return slope_cache[key]

    def floating(tr, px_bid):
        d = (px_bid - tr["entry"]) if tr["dir"] == "BUY" else (tr["entry"] - (px_bid + spread))
        return d / ts * tv * tr["vol"]

    def close(tr, exit_px, why, k):
        nonlocal balance
        d = (exit_px - tr["entry"]) if tr["dir"] == "BUY" else (tr["entry"] - exit_px)
        pnl = d / ts * tv * tr["vol"] - comm * tr["vol"]
        balance += pnl
        open_tr.remove(tr)
        trades.append({"chain": tr["chain"], "dir": tr["dir"], "kind": tr["kind"], "open_t": tr["t"], "close_t": t5[k], "entry": round(tr["entry"], 2),
                       "exit": round(exit_px, 2), "r": round(d / tr["risk_dist"], 3), "pnl": round(pnl, 2), "lots": tr["vol"], "why": why})
        if ml_re:
            if why == "TP" or (why == "SL" and pnl < 0):
                queue[:] = [q for q in queue if q["zkey"] != tr["zkey"]]
            elif why == "ML" and pnl > 0:
                queue.append({"zkey": tr["zkey"], "dir": tr["dir"], "tp": tr["tp"], "r": tr["r"], "chain": tr["chain"], "trail": tr["trail"],
                              "ltf": tr["ltf"], "kind": tr["kind"], "base_risk": tr["base_risk"]})
        z = zones.setdefault(tr["zkey"], {})
        if pnl < 0 and why == "SL" and not any(o["zkey"] == tr["zkey"] for o in open_tr):
            if tr["fixed"]:
                z["disabled"] = True
            else:
                z["sl_hit"] = True

    def place(kind, risk_money, d, entry, sl, tp, r, chain, trail, ltf, zk, base_risk, k, cl):
        """Size (risk -> lots, min lot, margin) and open one position. Returns False if it was skipped."""
        risk_dist = abs(entry - sl)
        lpl = risk_dist / ts * tv
        if lpl <= 0:
            return False
        vol = min(vmax, math.floor(risk_money / lpl / vstep + 1e-9) * vstep)
        if vol < vmin - 1e-12:
            skipped["min_lot"] += 1
            return False
        if real and mpl > 0:
            used = sum(mpl * o["entry"] * o["vol"] for o in open_tr)
            free = balance + sum(floating(o, cl) for o in open_tr) - used
            while mpl * entry * vol > free * 0.95:
                vol = math.floor((vol - vstep) / vstep + 1e-9) * vstep
                if vol < vmin - 1e-12:
                    break
            if vol < vmin - 1e-12:
                skipped["margin"] += 1
                return False
        uid[0] += 1
        open_tr.append({"id": uid[0], "chain": chain, "dir": d, "entry": entry, "sl": sl, "tp": tp, "r": r, "risk_dist": risk_dist, "trail": trail,
                        "stage": 0, "ltf": ltf, "zkey": zk, "t": t5[k], "vol": round(vol, 8), "kind": kind, "solo": kind != "burst",
                        "fixed": kind == "fixed", "base_risk": base_risk})
        kinds[kind] += 1
        return True

    for k in range(k0, n5):
        now = t5[k] + 300
        hi, lo, cl = h5[k], l5[k], c5[k]
        for tr in list(open_tr):
            if tr["dir"] == "BUY":
                if lo <= tr["sl"]:
                    close(tr, tr["sl"] - slip, "SL", k); continue
                if hi >= tr["tp"]:
                    close(tr, tr["tp"], "TP", k); continue
            else:
                if hi + spread >= tr["sl"]:
                    close(tr, tr["sl"] + slip, "SL", k); continue
                if lo + spread <= tr["tp"]:
                    close(tr, tr["tp"], "TP", k); continue
            sl_ = slope(tr["ltf"], now)
            if sl_ is not None and ((tr["dir"] == "BUY" and sl_ < 0) or (tr["dir"] == "SELL" and sl_ > 0)):
                close(tr, (cl - slip) if tr["dir"] == "BUY" else (cl + spread + slip), "ML", k); continue
            if tr["trail"]:
                r, entry = tr["r"], tr["entry"]
                prof = (hi - entry) if tr["dir"] == "BUY" else (entry - (lo + spread))
                sign = 1 if tr["dir"] == "BUY" else -1
                if prof >= 1.0 * r and tr["stage"] < 2:
                    tr["sl"], tr["stage"] = entry, 2
                elif prof >= 0.75 * r and tr["stage"] < 1:
                    tr["sl"], tr["stage"] = entry + sign * 0.5 * r, 1
        for d_ in ("BUY", "SELL"):
            if not any(o["dir"] == d_ for o in open_tr):
                burst[d_] = False
        flt = sum(floating(o, cl) for o in open_tr)
        equity = balance + flt
        peak_eq = max(peak_eq, equity)
        if peak_eq > 0:
            max_dd = max(max_dd, (peak_eq - equity) / peak_eq * 100.0)
        if equity <= 0:  # stop-out: account blown
            blown = {"t": t5[k], "equity": round(equity, 2)}
            for tr in list(open_tr):
                close(tr, cl if tr["dir"] == "BUY" else cl + spread, "STOPOUT", k)
            balance = max(balance, 0.0)
            break

        if ml_re and queue:
            for q in list(queue):
                d = q["dir"]
                passed = (hi >= q["tp"]) if d == "BUY" else (lo + spread <= q["tp"])
                if passed:                       # TP level already passed -> the sticky note is void
                    queue.remove(q); continue
                if not in_window(now):
                    continue
                sl_ = slope(q["ltf"], now)
                if sl_ is None or (d == "BUY" and sl_ <= 0) or (d == "SELL" and sl_ >= 0):
                    continue
                if len(open_tr) >= app.MAX_OPEN_POSITIONS:
                    break
                entry = (cl + spread + slip) if d == "BUY" else (cl - slip)
                if (d == "BUY" and q["tp"] <= entry) or (d == "SELL" and q["tp"] >= entry):
                    queue.remove(q); continue
                sl_px = entry - q["r"] if d == "BUY" else entry + q["r"]      # same r_dist as the original trade
                base = q["base_risk"]
                money = (app.FIXED_SL_C if q["kind"] == "fixed" else
                         balance * (base if q["kind"] == "burst" else min(app.SOLO_RISK_CAP_PCT, base)) / 100.0)
                queue.remove(q)
                place("ml_reentry", money, d, entry, sl_px, q["tp"], q["r"], q["chain"], q["trail"], q["ltf"], q["zkey"], base, k, cl)

        for s_ in sigs.get(k, ()):
            zk = s_["zkey"]
            zone = zones.setdefault(zk, {})
            if zone.get("disabled"):
                skipped["disabled"] += 1; continue
            zone_trades = [o for o in open_tr if o["zkey"] == zk]
            if zone_trades and not (all(floating(o, cl) > 0 for o in zone_trades) and (s_["ht_strong"] or s_["lt_strong"])):
                skipped["zone_gate"] += 1; continue
            if len(open_tr) >= app.MAX_OPEN_POSITIONS:
                skipped["caps"] += 1; continue
            d = s_["action"]
            same = [o for o in open_tr if o["dir"] == d]
            profit_other = any(floating(o, cl) > 0 and o["chain"] != s_["chain"] for o in same)
            plan = []
            if sc.get("burst", True) and len(same) >= 2 and profit_other:
                n = 1 if burst[d] else 4
                plan = [("burst", balance * s_["base_risk"] / 100.0)] * n
            else:
                if sum(1 for o in open_tr if o["solo"]) >= app.MAX_SOLO_POSITIONS:
                    skipped["caps"] += 1; continue
                if zone.get("sl_hit"):
                    if zone.get("reentry_used"):
                        skipped["disabled"] += 1; continue
                    plan = [("fixed", app.FIXED_SL_C)]
                else:
                    plan = [("solo", balance * min(app.SOLO_RISK_CAP_PCT, s_["base_risk"]) / 100.0)]
            entry = (s_["entry"] + slip) if d == "BUY" else (s_["entry"] - slip)
            for kind, risk_money in plan:
                if len(open_tr) >= app.MAX_OPEN_POSITIONS:
                    break
                if not place(kind, risk_money, d, entry, s_["sl"], s_["tp"], s_["r_dist"], s_["chain"], s_["trail"], s_["ltf"], zk,
                             s_["base_risk"], k, cl):
                    break
                if kind == "fixed":
                    zone["reentry_used"] = True
                if kind == "burst":
                    burst[d] = True

    for tr in list(open_tr):
        close(tr, c5[n5 - 1] if tr["dir"] == "BUY" else c5[n5 - 1] + spread, "OPEN", n5 - 1)
    return _summarise(trades, start_balance, balance, max_dd, blown, skipped, kinds, sc, t5[k0], t5[-1])


def _stats(rows):
    if not rows:
        return {"trades": 0}
    rs = [t["r"] for t in rows]
    return {"trades": len(rows), "win_rate_pct": round(100.0 * sum(1 for r in rs if r > 0) / len(rs), 1), "avg_r": round(sum(rs) / len(rs), 3),
            "total_r": round(sum(rs), 2), "exits": {w: sum(1 for t in rows if t["why"] == w) for w in ("TP", "SL", "ML", "OPEN", "STOPOUT")}}


def _summarise(trades, start, end, max_dd, blown, skipped, kinds, sc, t_first, t_last):
    by_chain = {n: _stats([t for t in trades if t["chain"] == n]) for n in sorted({t["chain"] for t in trades})}
    by_kind = {n: _stats([t for t in trades if t["kind"] == n]) for n in kinds if kinds[n]}
    return {"scenario": sc, "start_balance": round(start, 2), "end_balance": round(end, 2),
            "return_pct": round((end - start) / start * 100.0, 2) if start else None, "max_drawdown_pct": round(max_dd, 2),
            "blown": blown, "opened": kinds, "skipped": skipped, "all": _stats(trades), "by_kind": by_kind, "by_chain": by_chain,
            "last_trades": trades[-12:], "from_server_t": t_first, "to_server_t": t_last}


SCENARIOS = [
    {"name": "A_ideal_burst_no_costs_fractional_lots", "burst": True, "slip": 0.0, "comm": 0.0, "real": False},
    {"name": "B_real_broker_burst_no_costs", "burst": True, "slip": 0.0, "comm": 0.0, "real": True},
    {"name": "C_real_broker_burst_slippage_commission", "burst": True, "slip": 0.2, "comm": 7.0, "real": True},
    {"name": "D_real_broker_NO_burst_slippage_commission", "burst": False, "slip": 0.2, "comm": 7.0, "real": True},
    {"name": "E_SPEC_ML_reentry_ideal_no_costs", "burst": True, "slip": 0.0, "comm": 0.0, "real": False, "ml_reentry": True},
    {"name": "F_SPEC_ML_reentry_real_broker_no_costs", "burst": True, "slip": 0.0, "comm": 0.0, "real": True, "ml_reentry": True},
    {"name": "G_SPEC_ML_reentry_real_broker_slippage_commission", "burst": True, "slip": 0.2, "comm": 7.0, "real": True, "ml_reentry": True},
]


# ---------------------------------------------------------------------------------------------------------
def sma_baseline(data, sym_meta, days):
    """User's snippet: SMA12/SMA48 cross on M5 closes, BUY when fast crosses above slow, SELL when below; stop-and-reverse."""
    t, o, h, l, c = data["M5"]
    n = len(c)
    k0 = max(bisect.bisect_left(t, t[-1] - days * 86400), 60)
    pre = [0.0]
    for v in c:
        pre.append(pre[-1] + v)

    def sma(p, i):
        return (pre[i + 1] - pre[i + 1 - p]) / p

    spread = sym_meta.get("spread_price", 0.0)
    pos, entry, rows = None, 0.0, []
    for i in range(k0, n):
        fast, slow, pf, ps = sma(12, i), sma(48, i), sma(12, i - 1), sma(48, i - 1)
        sig = "BUY" if (pf <= ps and fast > slow) else "SELL" if (pf >= ps and fast < slow) else None
        if sig and sig != pos:
            if pos:
                ex = c[i] if pos == "BUY" else c[i] + spread
                rows.append((ex - entry) if pos == "BUY" else (entry - ex))
            pos = sig
            entry = c[i] + spread if sig == "BUY" else c[i]
    if pos:
        ex = c[-1] if pos == "BUY" else c[-1] + spread
        rows.append((ex - entry) if pos == "BUY" else (entry - ex))
    if not rows:
        return {"trades": 0}
    cum, peak, dd = 0.0, 0.0, 0.0
    for r in rows:
        cum += r; peak = max(peak, cum); dd = max(dd, peak - cum)
    return {"strategy": "SMA(12)/SMA(48) cross, M5, stop-and-reverse (user's snippet)", "trades": len(rows),
            "win_rate_pct": round(100.0 * sum(1 for r in rows if r > 0) / len(rows), 1), "total_price_points": round(sum(rows), 2),
            "avg_points_per_trade": round(sum(rows) / len(rows), 3), "max_drawdown_points": round(dd, 2)}


# ---------------------------------------------------------------------------------------------------------
_CACHE = {}


def run_scenarios(app, slip=None, comm=None, progress=None):
    """Simulate every scenario on the cached data/signals (fast; no MT5 needed)."""
    c = _CACHE
    scs = [dict(sc) for sc in SCENARIOS]
    for sc in scs:
        if sc["slip"] and slip is not None:
            sc["slip"] = float(slip)
        if sc["comm"] and comm is not None:
            sc["comm"] = float(comm)
    slope_cache, results = {}, {}
    for i, sc in enumerate(scs):
        results[sc["name"]] = simulate(app, c["data"], c["meta"], c["sigs"], c["k0"], c["balance"], sc, slope_cache)
        if progress:
            progress((i + 1) / len(scs))
    return results


def resim(app, slip=None, comm=None):
    """Re-run all scenarios on the data cached by the last full run."""
    if not _CACHE or BT["status"] in ("fetching", "running"):
        return False
    BT.update(status="running", progress=0.0)
    try:
        res = dict(BT["result"] or {})
        res["scenarios"] = run_scenarios(app, slip, comm, progress=lambda p: BT.update(progress=round(p, 3)))
        BT.update(status="done", progress=1.0, finished=time.time(), result=res)
    except Exception as e:
        BT.update(status="error", error=str(e))
        app.log_event("ERROR", "BACKTEST", f"resim failed: {e}", {"trace": traceback.format_exc()})
    return True


def resim_async(app, slip=None, comm=None):
    if not _CACHE or _lock.locked() or BT["status"] in ("fetching", "running"):
        return False
    threading.Thread(target=resim, args=(app, slip, comm), daemon=True).start()
    return True


def run_job(app, days=None, sym=None, slip=None, comm=None):
    """Fetch history from MT5 and run all scenarios + baseline. One run at a time."""
    if not _lock.acquire(blocking=False):
        return False
    try:
        days = max(2, min(int(days or app._env_float("BT_DAYS", 365)), 500))
        sym = sym or (app.XAU_BASE + app.SYMBOL_SUFFIX)
        BT.update(status="fetching", progress=0.0, started=time.time(), finished=None, error=None, result=None)
        mt5 = app.connect_and_login()
        try:
            mt5.symbol_select(sym, True)
            info = acct = tick = None
            for _ in range(12):   # right after a terminal restart symbol_info can report tick_value/spread 0 for a while
                info, acct, tick = mt5.symbol_info(sym), mt5.account_info(), mt5.symbol_info_tick(sym)
                if info and float(info.trade_tick_value or 0) > 0 and tick and float(tick.ask) > 0:
                    break
                time.sleep(10)
            tvv = float(info.trade_tick_value or 0)
            if tvv <= 0:   # still unknown: contract_size * tick_size, x100 for a cent (USC) account
                cs = float(getattr(info, "trade_contract_size", 0) or 100.0)
                tvv = cs * float(info.trade_tick_size) * (100.0 if str(getattr(acct, "currency", "")).upper() == "USC" else 1.0)
            spr = float(info.spread) * float(info.point)
            meta = {"sym": sym, "tick_size": float(info.trade_tick_size), "tick_value": tvv,
                    "vmin": float(info.volume_min), "vmax": float(info.volume_max), "vstep": float(info.volume_step or info.volume_min),
                    "spread_price": spr if spr > 0 else 0.30}   # typical gold spread if the live one is not quoting
            balance = float(acct.balance)
            try:
                px = float(tick.ask) if tick and float(tick.ask) > 0 else 2400.0
                m = mt5.order_calc_margin(mt5.ORDER_TYPE_BUY, sym, 1.0, px)
                meta["margin_per_price_lot"] = float(m) / px if m else 0.1
            except Exception:
                meta["margin_per_price_lot"] = 0.1
            data = fetch(app, mt5, sym, days)
        finally:
            app.close_mt5(mt5)
        meta["server_offset_h"] = _server_offset_h(data["M5"][0][-1] + 300)
        have_days = round((data["M5"][0][-1] - data["M5"][0][0]) / 86400.0, 1)
        eff_days = int(min(days, max(have_days - 12, 2)))  # keep ~12 days of warm-up before the first simulated bar
        BT.update(status="running", progress=0.0)
        sigs, k0 = precompute_signals(app, data, meta, eff_days, progress=lambda p: BT.update(progress=round(p, 3)))
        _CACHE.update(data=data, meta=meta, sigs=sigs, k0=k0, balance=balance)
        BT.update(progress=0.55)
        results = run_scenarios(app, slip, comm, progress=lambda p: BT.update(progress=round(0.55 + 0.45 * p, 3)))
        res = {"symbol": sym, "days_requested": days, "days_simulated": eff_days, "history_days_available": have_days,
               "signal_bars": len(sigs), "scenarios": results, "baseline_sma12_48": sma_baseline(data, meta, eff_days),
               "bars": {tf: len(v[0]) for tf, v in data.items()}, "sym_meta": meta,
               "notes": ["slippage (price points) applied to market fills: entries, SL and momentum exits; TP fills at the limit",
                         "commission = account-currency per lot, round turn; cent account lot = 1/100 standard so 7 = about $7 per 100-oz lot",
                         "scenario A ignores min lot / margin / 1000-lot cap (fractional lots) = closest to an idealised JS/Python backtest",
                         "burst, zone, solo-cap, fixed 5c re-entry, 150-position cap, trailing and momentum exit follow app.py exactly",
                         "SL checked before TP inside a bar; bid-based bars, spread added on the ask side"]}
        BT.update(status="done", progress=1.0, finished=time.time(), result=res)
        try:
            with open(OUT_FILE, "w") as f:
                json.dump({"finished": BT["finished"], "result": res}, f)
        except Exception:
            pass
    except Exception as e:
        BT.update(status="error", error=str(e), finished=time.time())
        app.log_event("ERROR", "BACKTEST", f"backtest failed: {e}", {"trace": traceback.format_exc()})
    finally:
        _lock.release()
    return True


def startup_job(app, delay=90):
    """Runs once shortly after boot, after the terminal has synced; retries on failure."""
    time.sleep(delay)
    for _ in range(3):
        run_job(app)
        if BT["status"] == "done":
            app.log_event("INFO", "BACKTEST", "startup backtest finished", {k: v["return_pct"] for k, v in BT["result"]["scenarios"].items()})
            return
        time.sleep(60)


def start_async(app, days=None, slip=None, comm=None):
    if _lock.locked():
        return False
    threading.Thread(target=run_job, args=(app, days, None, slip, comm), daemon=True).start()
    return True
