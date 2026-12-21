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
def fetch(app, mt5, sym, days):
    """Pull enough history of every timeframe for `days` of M5 trading plus the live indicator warm-up."""
    m5n = int(days * 288 * 1.45) + 1200
    counts = {"M5": m5n, "M15": m5n // 3 + 400, "M30": m5n // 6 + 500, "H1": m5n // 12 + 300, "H4": m5n // 48 + 300, "D1": 400}
    data = {}
    for tf, n in counts.items():
        rates = None
        for c in (n, int(n * 0.7), int(n * 0.4), 300):
            try:
                rates = mt5.copy_rates_from_pos(sym, app.tf_const(mt5, tf), 0, c)
            except Exception:
                rates = None
            if rates is not None and len(rates) >= 70:
                break
        if rates is None or len(rates) < 70:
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
def run(app, data, sym_meta, days, start_balance, progress=None):
    t5, o5, h5, l5, c5 = data["M5"]
    n5 = len(t5)
    spread = sym_meta.get("spread_price", 0.0)
    tick_size, tick_val = sym_meta["tick_size"], sym_meta["tick_value"]
    vmin, vmax, vstep = sym_meta["vmin"], sym_meta["vmax"], sym_meta["vstep"]
    offset_s = sym_meta.get("server_offset_h", 0) * 3600
    cutoff = t5[-1] - days * 86400
    k0 = max(bisect.bisect_left(t5, cutoff), 120)
    chains = app.XAU_CHAINS
    tfs_needed = {tf for ch in chains for tf in (*ch["tfs"], ch["entry"], ch["sltf"])}
    lists = {tf: data[tf] for tf in tfs_needed | {"M5"}}
    secs = app.TF_SECS

    def window(tf, now):
        d = lists[tf]
        n = bisect.bisect_right(d[0], now - secs[tf])
        a = max(0, n - app.TF_BARS[tf])
        return tuple(x[a:n] for x in d), n

    equity = float(start_balance)
    peak, max_dd = equity, 0.0
    open_tr = {}            # chain name -> trade dict
    zones = {}              # zkey -> {"sl_hit":bool,"reentry_used":bool,"disabled":bool}
    trades, skipped = [], {"min_lot": 0, "zone": 0}
    sig_per_chain = {c["name"]: 0 for c in chains}

    def close(tr, exit_px, why, k):
        nonlocal equity, peak, max_dd
        d = (exit_px - tr["entry"]) if tr["dir"] == "BUY" else (tr["entry"] - exit_px)
        pnl, rr = d / tick_size * tick_val * tr["vol"], d / tr["r"]
        equity += pnl
        peak = max(peak, equity)
        max_dd = max(max_dd, (peak - equity) / peak * 100.0 if peak > 0 else 0.0)
        trades.append({"chain": tr["chain"], "dir": tr["dir"], "open_t": tr["t"], "close_t": t5[k], "entry": round(tr["entry"], 2),
                       "exit": round(exit_px, 2), "r": round(rr, 3), "pnl": round(pnl, 2), "lots": tr["vol"], "why": why, "kind": tr["kind"]})
        if rr < 0 and why == "SL":
            z = zones.setdefault(tr["zkey"], {})
            if tr["kind"] == "fixed":
                z["disabled"] = True
            else:
                z["sl_hit"] = True
        open_tr.pop(tr["chain"], None)

    total_steps = max(n5 - k0, 1)
    for k in range(k0, n5):
        now = t5[k] + 300
        hi, lo, cl = h5[k], l5[k], c5[k]
        # ---- manage open trades with this just-closed bar
        for name, tr in list(open_tr.items()):
            if tr["dir"] == "BUY":
                if lo <= tr["sl"]:
                    close(tr, tr["sl"], "SL", k); continue
                if hi >= tr["tp"]:
                    close(tr, tr["tp"], "TP", k); continue
            else:
                if hi + spread >= tr["sl"]:
                    close(tr, tr["sl"], "SL", k); continue
                if lo + spread <= tr["tp"]:
                    close(tr, tr["tp"], "TP", k); continue
            w, _ = window(tr["ltf"], now)
            se = app.stoch_env(w[2], w[3], w[4])
            if se and ((tr["dir"] == "BUY" and se["slope"] < 0) or (tr["dir"] == "SELL" and se["slope"] > 0)):
                close(tr, cl if tr["dir"] == "BUY" else cl + spread, "ML", k); continue
            if tr["trail"]:
                r, entry = tr["r"], tr["entry"]
                prof = (hi - entry) if tr["dir"] == "BUY" else (entry - (lo + spread))
                sign = 1 if tr["dir"] == "BUY" else -1
                if prof >= 1.0 * r and tr["stage"] < 2:
                    tr["sl"], tr["stage"] = entry, 2
                elif prof >= 0.75 * r and tr["stage"] < 1:
                    tr["sl"], tr["stage"] = entry + sign * 0.5 * r, 1
        # ---- new entries only inside the trading window
        local_h = int(((t5[k] + 300 - offset_s) / 3600.0 + app.UTC_OFFSET_H) % 24)
        if app.WINDOW_START_H <= local_h < app.WINDOW_END_H:
            cache = {tf: window(tf, now)[0] for tf in tfs_needed}
            tick = _Tick(cl, cl + spread)
            for ch in chains:
                if ch["name"] in open_tr:
                    continue
                try:
                    s, _rep = app.evaluate_chain(None, sym_meta["sym"], ch, None, tick, cache, now_ts=now)
                except Exception:
                    s = None
                if not s:
                    continue
                sig_per_chain[ch["name"]] += 1
                z = zones.setdefault(s["zkey"], {})
                if z.get("disabled") or (z.get("sl_hit") and z.get("reentry_used")):
                    skipped["zone"] += 1
                    continue
                kind, risk_money = "solo", equity * min(app.SOLO_RISK_CAP_PCT, s["base_risk"]) / 100.0
                if z.get("sl_hit"):
                    kind, risk_money = "fixed", app.FIXED_SL_C
                lpl = s["r_dist"] / tick_size * tick_val
                vol = min(vmax, math.floor(risk_money / lpl / vstep + 1e-9) * vstep) if lpl > 0 else 0
                trade = {"chain": ch["name"], "dir": s["action"], "entry": s["entry"], "sl": s["sl"], "tp": s["tp"], "r": s["r_dist"],
                         "trail": s["trail"], "stage": 0, "ltf": s["ltf"], "zkey": s["zkey"], "t": t5[k]}
                if vol < vmin - 1e-12:
                    skipped["min_lot"] += 1
                    trade.update(vol=0.0, kind="theory")  # unsized: only used for R statistics
                else:
                    if kind == "fixed":
                        z["reentry_used"] = True
                    trade.update(vol=round(vol, 8), kind=kind)
                open_tr[ch["name"]] = trade
        if progress and k % 50 == 0:
            progress((k - k0) / total_steps)
        time.sleep(0)  # let the live engine / HTTP threads run

    for tr in list(open_tr.values()):  # still open at the end: mark to the last close
        close(tr, c5[-1] if tr["dir"] == "BUY" else c5[-1] + spread, "OPEN", n5 - 1)
    return _summarise(trades, start_balance, equity, max_dd, skipped, sig_per_chain, days, t5[k0], t5[-1], sym_meta, app)


def _stats(rows):
    if not rows:
        return {"trades": 0}
    rs = [t["r"] for t in rows]
    wins = [r for r in rs if r > 0]
    return {"trades": len(rows), "win_rate_pct": round(100.0 * len(wins) / len(rs), 1), "avg_r": round(sum(rs) / len(rs), 3),
            "total_r": round(sum(rs), 2), "best_r": round(max(rs), 2), "worst_r": round(min(rs), 2),
            "exits": {w: sum(1 for t in rows if t["why"] == w) for w in ("TP", "SL", "ML", "OPEN")}}


def _summarise(trades, start, end, max_dd, skipped, sig, days, t_first, t_last, meta, app):
    real = [t for t in trades if t["kind"] != "theory"]
    by_chain = {}
    for name in sorted({t["chain"] for t in trades} | set(sig)):
        by_chain[name] = {"signals": sig.get(name, 0), "all_signals_R": _stats([t for t in trades if t["chain"] == name]),
                          "sized_trades": _stats([t for t in real if t["chain"] == name])}
    return {"symbol": meta["sym"], "days": days, "from_server_t": t_first, "to_server_t": t_last,
            "start_balance": round(start, 2), "end_balance": round(end, 2), "return_pct": round((end - start) / start * 100.0, 2),
            "max_drawdown_pct": round(max_dd, 2), "sized_trades": _stats(real), "all_signals_unsized": _stats(trades),
            "skipped": skipped,
            "skipped_note": "min_lot = signal valid but the broker's minimum lot would risk more than the risk cap (live skips these); "
                            "'all_signals_unsized' still shows how those trades would have done in R",
            "by_chain": by_chain, "last_trades": trades[-25:],
            "assumptions": ["one trade per chain at a time (no burst/zone stacking)", "no commission/swap/slippage; spread = current spread",
                            "SL checked before TP inside a bar", "margin not modelled",
                            "zone rule modelled: after an SL loss one fixed 5c re-entry, then the zone is disabled",
                            f"trading window {app.WINDOW_START_H}:00-{app.WINDOW_END_H - 1}:59 local, server offset {meta.get('server_offset_h', 0)}h"]}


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
def run_job(app, days=None, sym=None):
    """Fetch history from MT5 and run both backtests. One run at a time."""
    if not _lock.acquire(blocking=False):
        return False
    try:
        days = max(2, min(int(days or app._env_float("BT_DAYS", 14)), 60))
        sym = sym or (app.XAU_BASE + app.SYMBOL_SUFFIX)
        BT.update(status="fetching", progress=0.0, started=time.time(), finished=None, error=None, result=None)
        mt5 = app.connect_and_login()
        try:
            mt5.symbol_select(sym, True)
            info, acct = mt5.symbol_info(sym), mt5.account_info()
            meta = {"sym": sym, "tick_size": float(info.trade_tick_size), "tick_value": float(info.trade_tick_value),
                    "vmin": float(info.volume_min), "vmax": float(info.volume_max), "vstep": float(info.volume_step or info.volume_min),
                    "spread_price": float(info.spread) * float(info.point)}
            balance = float(acct.balance)
            data = fetch(app, mt5, sym, days)
        finally:
            app.close_mt5(mt5)
        meta["server_offset_h"] = _server_offset_h(data["M5"][0][-1] + 300)
        BT.update(status="running", progress=0.0)
        res = run(app, data, meta, days, balance, progress=lambda p: BT.update(progress=round(p, 3)))
        res["baseline_sma12_48"] = sma_baseline(data, meta, days)
        res["bars"] = {tf: len(v[0]) for tf, v in data.items()}
        res["sym_meta"] = meta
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
            app.log_event("INFO", "BACKTEST", "startup backtest finished", {"return_pct": BT["result"].get("return_pct")})
            return
        time.sleep(60)


def start_async(app, days=None):
    if _lock.locked():
        return False
    threading.Thread(target=run_job, args=(app, days), daemon=True).start()
    return True
