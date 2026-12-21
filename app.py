import math
import os
import json
import rpyc
import sys
import backtest
import threading
import traceback
import time as time_module
from mt5linux import MetaTrader5
from collections import deque
from datetime import datetime, time, timezone, timedelta
from flask import Flask, jsonify, request


app = Flask(__name__)

# MT5 structs come back over RPyC as netrefs/types that json can't encode; fall back to str() instead of a 500.
app.json.default = lambda o: str(o)


def _plain(obj):
    """Copy an MT5 namedtuple (RPyC netref) into a plain dict *before* the connection is closed."""
    if obj is None:
        return None
    if isinstance(obj, (list, tuple)) and not hasattr(obj, "_asdict"):
        return [_plain(x) for x in obj]
    if isinstance(obj, dict):
        return {str(k): _plain(v) if isinstance(v, (dict, list, tuple)) else v for k, v in obj.items()}
    d = obj._asdict()
    return {str(k): (v if isinstance(v, (int, float, str, bool, type(None))) else str(v)) for k, v in dict(d).items()}

# --- CONFIGURATIONS & SAFETY LOCKS ---
BASE_SYMBOLS = ["BTCUSD", "XAUUSD", "GBPUSD", "EURUSD", "AUDUSD"]
SYMBOL_SUFFIX = os.environ.get("SYMBOL_SUFFIX", "")
MAGIC_NUMBER = 202601

# Trading window (UTC, Mon-Fri) and risk tiers. All overridable from Railway variables.
def _env_float(name, default):
    try:
        return float(os.environ.get(name, default))
    except (TypeError, ValueError):
        return float(default)


# --- Railway variables (all optional; defaults shown) ---
# RISK_NORMAL_PCT=40   % of equity risked per trade on the normal pairs 1D-4H, 4H-30M, 1H-15M
# RISK_SPECIAL_PCT=50  % of equity risked per trade on the special 1D-4H-30M alignment
# ENV_DEVIATION_PCT=0.1  Envelope(14) deviation % (MT5 default)
# STOCH_TF=HTF         timeframe the Stochastic is read on: HTF (first TF of the chain) or LTF
# MIN_RR=1.0           minimum reward:risk for the HTF take-profit
# No trade-count limits (unlimited). SAME_SYMBOL_COOLDOWN_MIN=30 (0 = off) only spaces out new trades on one symbol.

# Strategy parameters (fixed by the strategy spec)
STOCH_K, STOCH_D, STOCH_SLOW = 21, 3, 3
ENV_PERIOD = 14
# HTF = POI (FVG) + take profit, LTF = entry + stop loss. Special chain is checked first.
MIN_SL_POINTS = {"XAUUSD": 300, "BTCUSD": 15000, "EURUSD": 50, "GBPUSD": 50, "AUDUSD": 50}  # minimum stop distance (points)
# TEMPORARY live test: set TEST_ALL_HOURS=1 to trade 24/7 (incl. weekends). Remove the variable to restore the 06-18 UTC Mon-Fri window.

# Login details come only from Railway variables. No defaults live in the code.
MISSING_ENV = [n for n in ("MT5_ACCOUNT_ID", "MT5_PASSWORD", "MT5_SERVER", "API_SECRET") if not os.environ.get(n, "").strip()]
try:
    ACCOUNT_ID = int(os.environ.get("MT5_ACCOUNT_ID", "").strip() or 0)
except ValueError:
    ACCOUNT_ID = 0
    MISSING_ENV.append("MT5_ACCOUNT_ID (not a number)")
PASSWORD = os.environ.get("MT5_PASSWORD", "")
SERVER = os.environ.get("MT5_SERVER", "")
API_SECRET = os.environ.get("API_SECRET", "")
MT5_PATH = "C:\\Program Files\\MetaTrader 5\\terminal64.exe"

# Persistent memory: use the mounted Railway volume (/data) when present, so learning survives restarts.
_DEFAULT_STATE = "/data/strategy_lab_state.json" if os.path.isdir("/data") else "/tmp/strategy_lab_state.json"
STATE_FILE = os.environ.get("STRATEGY_STATE_PATH", _DEFAULT_STATE)

scan_lock = threading.Lock()
state_lock = threading.Lock()
EVENT_LOGS = deque(maxlen=250)


# --- STRUCTURED LOGGING & ERROR HELPERS ---
def log_event(level, category, message, extra=None):
    now_str = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    entry = {
        "timestamp_utc": now_str,
        "level": level.upper(),
        "category": category.upper(),
        "message": message,
        "details": extra or {}
    }
    EVENT_LOGS.appendleft(entry)
    detail_str = f" | {json.dumps(extra)}" if extra else ""
    print(f"[{now_str} UTC] [{level.upper()}] [{category.upper()}] {message}{detail_str}", flush=True)


def load_state():
    with state_lock:
        if os.path.exists(STATE_FILE):
            try:
                with open(STATE_FILE, "r", encoding="utf-8") as f:
                    data = json.load(f)
                    base = default_state()
                    base.update(data)
                    return base
            except Exception as e:
                log_event("ERROR", "STATE", f"Failed reading state file, resetting: {e}")
                try:
                    os.replace(STATE_FILE, STATE_FILE + ".corrupt")
                except Exception:
                    pass
        return default_state()


def save_state(state):
    with state_lock:
        try:
            os.makedirs(os.path.dirname(STATE_FILE) or ".", exist_ok=True)
            tmp_path = STATE_FILE + ".tmp"
            with open(tmp_path, "w", encoding="utf-8") as f:
                json.dump(state, f, indent=2)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp_path, STATE_FILE)
        except Exception as e:
            log_event("ERROR", "STATE", f"Failed saving state file: {e}")


# --- MT5 CONNECTION & CLEAN ERROR HANDLING ---
def create_mt5_client(host="127.0.0.1", port=18812, retries=3, timeout=30):
    last_err = None
    orig_connect = rpyc.classic.connect

    def _connect_with_timeout(h, p, *args, **kwargs):
        conn = orig_connect(h, p, *args, **kwargs)
        try:
            if hasattr(conn, "_config") and isinstance(conn._config, dict):
                conn._config["sync_request_timeout"] = timeout
        except Exception:
            pass
        return conn

    rpyc.classic.connect = _connect_with_timeout
    try:
        for attempt in range(1, retries + 1):
            try:
                return MetaTrader5(host=host, port=port)
            except Exception as exc:
                last_err = exc
                if "result expired" in str(exc).lower() and attempt < retries:
                    time_module.sleep(2)
                    continue
                raise
    finally:
        rpyc.classic.connect = orig_connect
    raise last_err


def connect_rpyc_with_retry(host="127.0.0.1", port=18812, retries=3, timeout=30):
    last_err = None
    for attempt in range(1, retries + 1):
        try:
            conn = rpyc.classic.connect(host, port)
            if hasattr(conn, "_config") and isinstance(conn._config, dict):
                conn._config["sync_request_timeout"] = timeout
            return conn
        except Exception as exc:
            last_err = exc
            if "result expired" in str(exc).lower() and attempt < retries:
                time_module.sleep(2)
                continue
            raise
    raise last_err


def get_mt5():
    """Connects to the local mt5linux bridge with a 120s RPyC sync timeout."""
    mt5 = create_mt5_client(host="127.0.0.1", port=18812, retries=3, timeout=120)
    try:
        conn = getattr(mt5, "_MetaTrader5__conn", None)
        if conn is not None and hasattr(conn, "_config"):
            conn._config["sync_request_timeout"] = 120
    except Exception:
        pass
    return mt5
                              

def connect_and_login(retries=4, retry_delay=3):
    """Connects to mt5linux, initializes MT5, and logs into the configured account/server."""
    if not (ACCOUNT_ID and PASSWORD and SERVER):
        raise RuntimeError(f"Missing Railway variables: {', '.join(MISSING_ENV) or 'MT5 login'}")
    last_err = None
    for attempt in range(1, retries + 1):
        mt5 = None
        try:
            mt5 = get_mt5()
            # Odd attempts launch/attach by path; even attempts attach to the
            # terminal already started by start.sh (avoids a second instance
            # fighting over the portable data folder).
            init_kwargs = {"timeout": 60000}
            if attempt % 2 == 1:
                init_kwargs["path"] = MT5_PATH
                init_kwargs["portable"] = True
            if ACCOUNT_ID and PASSWORD:
                init_kwargs["login"] = int(ACCOUNT_ID)
                init_kwargs["password"] = PASSWORD
                init_kwargs["server"] = SERVER

            init_ok = mt5.initialize(**init_kwargs)
            if not init_ok:
                err = mt5.last_error()
                last_err = tuple(err) if err else ("NO_ERROR_TUPLE",)
                close_mt5(mt5)
                log_event(
                    "WARN",
                    "MT5_INIT",
                    f"MT5 initialize attempt {attempt}/{retries} failed: {last_err}",
                    {"attempt": attempt}
                )
            else:
                if ACCOUNT_ID and PASSWORD:
                    logged_in = mt5.login(login=int(ACCOUNT_ID), password=PASSWORD, server=SERVER)
                    if not logged_in:
                        err = mt5.last_error()
                        last_err = tuple(err) if err else ("LOGIN_FAILED",)
                        close_mt5(mt5)
                        log_event(
                            "WARN",
                            "MT5_LOGIN",
                            f"MT5 login attempt {attempt}/{retries} failed: {last_err}",
                            {"attempt": attempt}
                        )
                    else:
                        return mt5
                else:
                    return mt5
        except Exception as e:
            last_err = f"{e} | {traceback.format_exc().splitlines()[-1]}"
            close_mt5(mt5)
            log_event(
                "WARN",
                "MT5_INIT",
                f"MT5 connection attempt {attempt}/{retries} raised: {last_err}",
                {"attempt": attempt, "trace": traceback.format_exc()}
            )

        if attempt < retries:
            time_module.sleep(retry_delay)

    raise RuntimeError(f"MT5 Login Failed after {retries} attempts: {last_err}")


def close_mt5(mt5, shutdown=False):
    """Closes this client's RPyC socket. The shared terminal session is NOT shut down (that would cut the engine's session)."""
    if mt5 is None:
        return
    if shutdown:
        try:
            mt5.shutdown()
        except Exception:
            pass
    try:
        if hasattr(mt5, "_MetaTrader5__conn") and mt5._MetaTrader5__conn is not None:
            mt5._MetaTrader5__conn.close()
    except Exception:
        pass


def log_trade_to_console(symbol, action, entry, sl, tp, rationale):
    log_event(
        "INFO",
        "SIGNAL",
        f"{symbol} {action} @ {round(float(entry), 5)}",
        {
            "sl": round(float(sl), 5),
            "tp": round(float(tp), 5),
            "rationale": rationale
        }
    )


# --- PERSISTENT STATE ---













def _loss_per_lot(sym_info, entry, sl, mt5=None, order_type=None):
    """Account-currency loss for 1 lot if price moves from entry to sl.
    Uses the live trade_tick_value/trade_tick_size from symbol_info; when mt5 is given it is cross-checked against
    order_calc_profit and the LARGER (more conservative) figure wins, so contract multipliers can't under-size risk."""
    tick_size = float(getattr(sym_info, "trade_tick_size", 0) or 0)
    tick_value = float(getattr(sym_info, "trade_tick_value_loss", 0) or getattr(sym_info, "trade_tick_value", 0) or 0)
    if tick_size <= 0 or tick_value <= 0:
        return 0.0
    lpl = abs(float(entry) - float(sl)) / tick_size * tick_value
    if mt5 is not None and order_type is not None:
        try:
            pnl = mt5.order_calc_profit(order_type, sym_info.name, 1.0, float(entry), float(sl))
            if pnl is not None and abs(float(pnl)) > lpl:
                lpl = abs(float(pnl))
        except Exception:
            pass
    return lpl








def min_sl_check(sym_info, broker_symbol, price, sl):
    """(ok, reason): reject stops tighter than the per-symbol minimum distance (in points)."""
    base = broker_symbol[:-len(SYMBOL_SUFFIX)] if SYMBOL_SUFFIX and broker_symbol.endswith(SYMBOL_SUFFIX) else broker_symbol
    need = MIN_SL_POINTS.get(base.upper())
    point = float(getattr(sym_info, "point", 0) or 0)
    if need is None or point <= 0:
        return True, ""
    have = abs(float(price) - float(sl)) / point
    if have < need:
        return False, f"SL distance {round(have)} points is below the {need}-point minimum for {base}"
    return True, ""






def get_open_ea_positions(mt5, broker_symbol=None):
    """Returns all open positions belonging to this EA's MAGIC_NUMBER."""
    positions = mt5.positions_get(symbol=broker_symbol) if broker_symbol else mt5.positions_get()
    if not positions:
        return []
    return [pos for pos in positions if pos.magic == MAGIC_NUMBER]




# --- ORDER EXECUTION & MODIFICATION ---




# --- CRT DAILY BIAS, HTF POI TARGETING & TIGHT LTF ENTRY ---
def unpack_candles(rates):
    """Extracts OHLC arrays from MT5 rate tuples (index: 1=open, 2=high, 3=low, 4=close)."""
    opens = [float(c[1]) for c in rates]
    highs = [float(c[2]) for c in rates]
    lows = [float(c[3]) for c in rates]
    closes = [float(c[4]) for c in rates]
    times = [int(c[0]) for c in rates]
    return times, opens, highs, lows, closes


# ===================================================================================================
#  THE ONLY STRATEGY: XAUUSD multi-timeframe FVG + Stochastic(21,3,3) + Envelope(14) + swings(w=3) + 1D weekly bias
#  Startup: 5.00-lot starter trade on the lowest-spread pair -> closes at >= +0.01c net -> then the normal strategy.
# ===================================================================================================
XAU_BASE = "XAUUSD"
UTC_OFFSET_H = _env_float("TRADE_UTC_OFFSET_HOURS", 1)   # your local time = UTC + this (default UTC+1)
WINDOW_START_H, WINDOW_END_H = 6, 18                     # trade only 06:00-17:59 LOCAL time
SOLO_RISK_CAP_PCT = 15.0
FIXED_SL_C = 5.0                                         # fixed risk (account cents) for the single zone re-entry
MAX_OPEN_POSITIONS = 150
MAX_SOLO_POSITIONS = 5
STARTER_LOTS = 5.0
STARTER_TARGET_C = 0.01
STARTER_MAX_MINUTES = _env_float("STARTER_MAX_MINUTES", 120)  # safety: force-close the starter if it never reaches +0.01c
SWING_W = 3
TF_SECS = {"M5": 300, "M15": 900, "M30": 1800, "H1": 3600, "H4": 14400, "D1": 86400}
TF_BARS = {"M5": 1100, "M15": 400, "M30": 500, "H1": 300, "H4": 300, "D1": 300}
FVG_DAYS = {"HTF": 7, "MTF": 5, "LTF": 3}
# tfs = (HTF, [MTF,] LTF). Entry + SL on the LTF, TP on the HTF/LTF swing. trail / max_rr / weekly per the spec.
XAU_CHAINS = [
    {"name": "4H-30M", "tfs": ("H4", "M30"), "entry": "M5", "sltf": "M30", "risk": 5.0, "trail": False, "weekly": False, "max_rr": None},
    {"name": "1H-15M", "tfs": ("H1", "M15"), "entry": "M5", "sltf": "M15", "risk": 5.0, "trail": False, "weekly": False, "max_rr": None},
    {"name": "30M-5M", "tfs": ("M30", "M5"), "entry": "M5", "sltf": "M30", "risk": 5.0, "trail": False, "weekly": False, "max_rr": None},
    {"name": "1D-4H-30M", "tfs": ("D1", "H4", "M30"), "entry": "M15", "sltf": "M30", "risk": 10.0, "trail": True, "weekly": True, "max_rr": None},
    {"name": "4H-30M-15M", "tfs": ("H4", "M30", "M15"), "entry": "M5", "sltf": "M15", "risk": 10.0, "trail": False, "weekly": False, "max_rr": 1.0},
]
MIN_SL_PRICE = 2.5   # minimum stop distance in price points (XAUUSD $)


def local_now():
    return datetime.now(timezone.utc) + timedelta(hours=UTC_OFFSET_H)


def is_market_open():
    """True inside the active trade window 06:00-17:59 in YOUR local time (UTC + TRADE_UTC_OFFSET_HOURS)."""
    return WINDOW_START_H <= local_now().hour < WINDOW_END_H


def tf_const(mt5, name):
    return getattr(mt5, "TIMEFRAME_" + name)


def get_tf_rates(mt5, broker_symbol, tf_name):
    """All bars the strategy needs for one timeframe; steps down if the broker has fewer."""
    want = TF_BARS[tf_name]
    for count in (want, int(want * 0.7), 150, 80):
        try:
            rates = mt5.copy_rates_from_pos(broker_symbol, tf_const(mt5, tf_name), 0, count)
        except Exception:
            rates = None
        if rates is not None and len(rates) >= 70:
            return unpack_candles(rates)
    return None


def _closed(data):
    return tuple(x[:-1] for x in data)  # drop the still-forming bar: every rule uses closed bars only (causal)


# ---- Indicators ---------------------------------------------------------------------------------------
def _sma_series(vals, n):
    out = [None] * len(vals)
    for i in range(n - 1, len(vals)):
        w = vals[i - n + 1:i + 1]
        if None not in w:
            out[i] = sum(w) / n
    return out


def stochastic(highs, lows, closes, k=STOCH_K, slowing=STOCH_SLOW):
    """main_line = SMA(100*(close-ll)/(hh-ll), 3) with ll/hh = rolling min(low)/max(high) over 21."""
    raw = [None] * len(closes)
    for i in range(k - 1, len(closes)):
        hh, ll = max(highs[i - k + 1:i + 1]), min(lows[i - k + 1:i + 1])
        raw[i] = 100.0 * (closes[i] - ll) / (hh - ll) if hh > ll else 50.0
    return _sma_series(raw, slowing)


def stoch_env(h, l, c):
    """Returns dict(main, slope, env_mid, env_slope, strong_buy, strong_sell) on the last closed bar, or None."""
    main = stochastic(h, l, c)
    mid = _sma_series(main, ENV_PERIOD)  # Envelope(14) on the Stochastic series
    if len(main) < 4 or main[-1] is None or main[-3] is None or mid[-1] is None or mid[-3] is None:
        return None
    env_slope = mid[-1] - mid[-3]
    return {"main": main[-1], "slope": main[-1] - main[-3], "env_mid": mid[-1], "env_slope": env_slope,
            "strong_buy": mid[-1] * 1.001 < main[-1] and env_slope > 0,
            "strong_sell": mid[-1] * 0.999 > main[-1] and env_slope < 0}


# ---- FVG, swings, weekly bias -------------------------------------------------------------------------
def fvg_zones(t, h, l, direction, days):
    """3-candle FVGs of `direction` formed within `days` days of the last closed bar, newest first.
    Bullish: high[i-2] < low[i] -> [high[i-2], low[i]]. Bearish: low[i-2] > high[i] -> [high[i], low[i-2]]."""
    cutoff = t[-1] - days * 86400
    out = []
    for i in range(len(t) - 1, 1, -1):
        if t[i] < cutoff:
            break
        if direction == "BUY" and h[i - 2] < l[i]:
            out.append({"low": h[i - 2], "high": l[i], "t": t[i]})
        elif direction == "SELL" and l[i - 2] > h[i]:
            out.append({"low": h[i], "high": l[i - 2], "t": t[i]})
    return out


def swings(h, l, w=SWING_W):
    """Confirmed fractal highs/lows over 2w+1 bars (a swing is only known w bars later, so no future bars are used)."""
    hi, lo = [], []
    for j in range(w, len(h) - w):
        if h[j] >= max(h[j - w:j]) and h[j] > max(h[j + 1:j + w + 1]):
            hi.append((j, h[j]))
        if l[j] <= min(l[j - w:j]) and l[j] < min(l[j + 1:j + w + 1]):
            lo.append((j, l[j]))
    return hi, lo


def get_1d_week_bias(t, o, h, l, c, now=None):
    """Weekly bias from the last two COMPLETED weekly candles built from D1 (w2 = 2 weeks ago, w1 = last week)."""
    weeks, order = {}, []
    cur = (datetime.fromtimestamp(now, timezone.utc) if now else datetime.now(timezone.utc)).isocalendar()[:2]
    for i in range(len(t)):
        key = datetime.fromtimestamp(t[i], timezone.utc).isocalendar()[:2]
        if key == cur:
            continue
        if key not in weeks:
            weeks[key] = {"o": o[i], "h": h[i], "l": l[i], "c": c[i]}
            order.append(key)
        else:
            w = weeks[key]
            w["h"], w["l"], w["c"] = max(w["h"], h[i]), min(w["l"], l[i]), c[i]
    if len(order) < 2:
        return None
    w2, w1 = weeks[order[-2]], weeks[order[-1]]
    if w1["c"] > w2["c"]:
        return "SELL" if w1["h"] > w2["h"] else "BUY"
    if w1["c"] < w2["c"]:
        return "BUY" if w1["l"] < w2["l"] else "SELL"
    return None


# ---- Signal chains ------------------------------------------------------------------------------------
def evaluate_chain(mt5, sym, chain, sym_info, tick, cache, min_sl=MIN_SL_PRICE, now_ts=None):
    """One chain. HTF (<=7d), LTF (<=3d) and, if present, MTF (<=5d) FVGs of the trade direction must overlap the Entry-TF
    candle, with stoch_slope > 0 (buy) / < 0 (sell) on the Entry TF. SL from SL_TF swings, TP from HTF/LTF swings."""
    tfs = chain["tfs"]
    htf, ltf, etf, sltf = tfs[0], tfs[-1], chain["entry"], chain["sltf"]
    mtf = tfs[1] if len(tfs) == 3 else None
    rep = {"chain": chain["name"], "bias": None, "reason": None}
    for tf in set(tfs) | {etf, sltf}:
        if tf not in cache:
            d = get_tf_rates(mt5, sym, tf)
            cache[tf] = _closed(d) if d is not None else None
        if cache[tf] is None:
            rep["reason"] = f"not enough {tf} bars"
            return None, rep
    t, o, h, l, c = cache[etf]
    se = stoch_env(h, l, c)
    if not se:
        rep["reason"] = f"not enough {etf} bars for Stoch/Env"
        return None, rep
    rep.update({"main": round(se["main"], 2), "slope": round(se["slope"], 2)})
    if se["slope"] == 0:
        rep["reason"] = "stoch_slope is 0"
        return None, rep
    direction = "BUY" if se["slope"] > 0 else "SELL"
    rep["bias"] = direction
    if chain["weekly"]:
        wb = get_1d_week_bias(*cache["D1"], now=now_ts)
        rep["week_bias"] = wb
        if wb != direction:
            rep["reason"] = f"1D weekly bias {wb} does not match {direction}"
            return None, rep
    bar_lo, bar_hi = l[-1], h[-1]  # the Entry-TF candle
    zones = {}
    for role, tf in (("HTF", htf), ("MTF", mtf), ("LTF", ltf)):
        if tf is None:
            continue
        tt, _o, hh, ll, _c = cache[tf]
        z = next((z for z in fvg_zones(tt, hh, ll, direction, FVG_DAYS[role]) if z["low"] <= bar_hi and z["high"] >= bar_lo), None)
        if not z:
            rep["reason"] = f"no {direction} {tf} FVG ({FVG_DAYS[role]}d) overlapping the {etf} entry candle"
            return None, rep
        zones[role] = {"tf": tf, **z}
    hse = stoch_env(cache[htf][2], cache[htf][3], cache[htf][4])
    lse = stoch_env(cache[ltf][2], cache[ltf][3], cache[ltf][4])
    key = "strong_buy" if direction == "BUY" else "strong_sell"
    ht_strong, lt_strong = bool(hse and hse[key]), bool(lse and lse[key])
    rep.update({"ht_strong": ht_strong, "lt_strong": lt_strong})
    entry = float(tick.ask) if direction == "BUY" else float(tick.bid)
    sl_hi, sl_lo = swings(cache[sltf][2], cache[sltf][3])
    lt_hi, lt_lo = swings(cache[ltf][2], cache[ltf][3])
    ht_hi, ht_lo = swings(cache[htf][2], cache[htf][3])
    if direction == "BUY":
        sl = sl_lo[-1][1] if sl_lo and sl_lo[-1][1] < entry else bar_lo * 0.999   # last confirmed SL_TF swing low
        src = ht_hi if ht_strong else lt_hi
        tp = src[-1][1] if src else None
        ok = tp is not None and sl < entry < tp
    else:
        sl = sl_hi[-1][1] if sl_hi and sl_hi[-1][1] > entry else bar_hi * 1.001
        src = ht_lo if ht_strong else lt_lo
        tp = src[-1][1] if src else None
        ok = tp is not None and tp < entry < sl
    if not ok:
        rep["reason"] = "swing TP/SL order check failed (buy: sl < entry < tp, sell: tp < entry < sl)"
        return None, rep
    r_dist = abs(entry - sl)
    if r_dist < min_sl:
        rep["reason"] = f"stop distance {round(r_dist, 2)} is below the {min_sl}-point minimum"
        return None, rep
    if chain["max_rr"] is not None and abs(tp - entry) > chain["max_rr"] * r_dist:
        tp = entry + chain["max_rr"] * r_dist if direction == "BUY" else entry - chain["max_rr"] * r_dist
    hz = zones["HTF"]
    setup = {"action": direction, "entry": entry, "sl": sl, "tp": tp, "r_dist": r_dist, "rr": round(abs(tp - entry) / r_dist, 2),
             "chain": chain["name"], "trail": chain["trail"], "ht_strong": ht_strong, "lt_strong": lt_strong, "ltf": etf,
             "base_risk": chain["risk"], "zones": zones,
             "zkey": f"{sym}|{chain['name']}|{direction}|{hz['t']}|{zones['LTF']['t']}|{round(hz['low'], 2)}-{round(hz['high'], 2)}"}
    rep["setup"] = setup
    return setup, rep


def xau_setups(mt5, sym):
    """Every chain that currently has a valid setup + a report for each chain."""
    sym_info, tick = mt5.symbol_info(sym), mt5.symbol_info_tick(sym)
    if not sym_info or not tick:
        return [], [{"reason": "symbol info / tick unavailable"}]
    cache, setups, reports = {}, [], []
    for chain in XAU_CHAINS:
        try:
            setup, rep = evaluate_chain(mt5, sym, chain, sym_info, tick, cache)
        except Exception as exc:
            setup, rep = None, {"chain": chain["name"], "reason": f"error: {exc}"}
        reports.append(rep)
        if setup:
            setups.append(setup)
    return setups, reports


def scan_symbol(mt5, broker_symbol, day_bias=None):
    """Dry-run helper for the routes: (first setup or None, reports)."""
    setups, reports = xau_setups(mt5, broker_symbol)
    return (setups[0] if setups else None), reports


def stored_day_bias(sym):
    return None


# ---- Sizing & orders ----------------------------------------------------------------------------------
def size_lots(mt5, sym_info, order_type, price, sl, risk_money):
    """Lots so that a stop-out loses `risk_money` (account currency, i.e. cents here), from the broker's live tick value.
    Floored to the volume step; below volume_min -> (None, reason) (never rounded up past the risk cap); capped at volume_max."""
    lpl = _loss_per_lot(sym_info, price, sl, mt5, order_type)
    if lpl <= 0:
        return None, "cannot compute loss per lot (missing tick value/size)"
    vmin, vmax = float(sym_info.volume_min), float(sym_info.volume_max)
    step = float(sym_info.volume_step) or vmin
    vol = min(vmax, 1000.0, math.floor(risk_money / lpl / step + 1e-9) * step)
    if vol < vmin - 1e-12:
        return None, f"lot {round(risk_money / lpl, 4)} for risk {round(risk_money, 2)} is below the minimum {vmin} (min lot would risk {round(vmin * lpl, 2)})"
    acct = mt5.account_info()
    margin = mt5.order_calc_margin(order_type, sym_info.name, vol, price)
    while margin is not None and acct is not None and margin > float(acct.margin_free) * 0.95:
        vol = math.floor((vol - step) / step + 1e-9) * step
        if vol < vmin - 1e-12:
            return None, "not enough free margin for the minimum lot"
        margin = mt5.order_calc_margin(order_type, sym_info.name, vol, price)
    return round(vol, 8), {"risk_money": round(risk_money, 2), "loss_per_lot": round(lpl, 4), "volume": round(vol, 8)}


def send_order(mt5, sym, action, volume, sl=0.0, tp=0.0, comment="XAUFVG"):
    """Market order. sl/tp 0 = none. Returns dict(success, order, deal, price, volume)."""
    try:
        mt5.symbol_select(sym, True)
        sym_info, tick = mt5.symbol_info(sym), mt5.symbol_info_tick(sym)
        if not sym_info or not tick:
            return {"success": False, "error": "No live symbol/tick data found"}
        is_buy = action.upper() == "BUY"
        price = float(tick.ask) if is_buy else float(tick.bid)
        d = sym_info.digits
        base = {"action": mt5.TRADE_ACTION_DEAL, "symbol": sym, "volume": float(volume),
                "type": mt5.ORDER_TYPE_BUY if is_buy else mt5.ORDER_TYPE_SELL, "price": round(price, d),
                "sl": round(float(sl), d) if sl else 0.0, "tp": round(float(tp), d) if tp else 0.0,
                "deviation": 30, "magic": MAGIC_NUMBER, "comment": comment[:31], "type_time": mt5.ORDER_TIME_GTC}
        last = None
        for filling in (mt5.ORDER_FILLING_IOC, mt5.ORDER_FILLING_FOK, mt5.ORDER_FILLING_RETURN):
            req = dict(base)
            req["type_filling"] = filling
            res = mt5.order_send(req)
            if res is None:
                continue
            if res.retcode == mt5.TRADE_RETCODE_DONE:
                return {"success": True, "order": res.order, "deal": getattr(res, "deal", 0), "price": res.price, "volume": volume}
            last = {"success": False, "retcode": res.retcode, "comment": res.comment}
            if res.retcode != 10030:
                return last
        return last or {"success": False, "error": f"Order rejected by MT5: {mt5.last_error()}"}
    except Exception as e:
        log_event("ERROR", "EXECUTION", f"Trade send exception on {sym}: {e}")
        return {"success": False, "error": str(e)}


def send_headway_mt5_trade(mt5, broker_symbol, action, sl, tp, comment="Railway EA", risk_pct=None, fixed_volume=None):
    """Connectivity-test wrapper (/force-trade): fixed volume only."""
    if fixed_volume is None:
        return {"success": False, "error": "fixed_volume required"}
    return send_order(mt5, broker_symbol, action, fixed_volume, sl, tp, comment)


def close_position(mt5, pos, comment="XAUFVG close"):
    try:
        tick = mt5.symbol_info_tick(pos.symbol)
        is_buy = pos.type == mt5.POSITION_TYPE_BUY
        sym_info = mt5.symbol_info(pos.symbol)
        base = {"action": mt5.TRADE_ACTION_DEAL, "symbol": pos.symbol, "volume": pos.volume,
                "type": mt5.ORDER_TYPE_SELL if is_buy else mt5.ORDER_TYPE_BUY, "position": pos.ticket,
                "price": round(float(tick.bid if is_buy else tick.ask), sym_info.digits), "deviation": 30,
                "magic": MAGIC_NUMBER, "comment": comment[:31], "type_time": mt5.ORDER_TIME_GTC}
        for filling in (mt5.ORDER_FILLING_IOC, mt5.ORDER_FILLING_FOK, mt5.ORDER_FILLING_RETURN):
            req = dict(base)
            req["type_filling"] = filling
            res = mt5.order_send(req)
            if res is not None and res.retcode == mt5.TRADE_RETCODE_DONE:
                return True
        return False
    except Exception as e:
        log_event("ERROR", "CLOSE", f"close {getattr(pos, 'ticket', '?')} failed: {e}")
        return False


def modify_sl(mt5, pos, new_sl):
    try:
        d = mt5.symbol_info(pos.symbol).digits
        res = mt5.order_send({"action": mt5.TRADE_ACTION_SLTP, "position": pos.ticket, "symbol": pos.symbol,
                              "sl": round(float(new_sl), d), "tp": pos.tp})
        return res is not None and res.retcode == mt5.TRADE_RETCODE_DONE
    except Exception as e:
        log_event("ERROR", "TRAIL", f"modify {pos.ticket} failed: {e}")
        return False


# ---- Live engine ---------------------------------------------------------------------------------------
def new_xau_state():
    return {"starter": {"phase": "pending"}, "zones": {}, "pos": {}, "burst": {"BUY": False, "SELL": False}}


def spread_cost_per_lot(sym_info):
    """Spread cost for 1 lot in account currency = spread points * point / tick_size * tick_value."""
    tick_size = float(getattr(sym_info, "trade_tick_size", 0) or 0)
    tick_val = float(getattr(sym_info, "trade_tick_value", 0) or 0)
    point, spread = float(getattr(sym_info, "point", 0) or 0), float(getattr(sym_info, "spread", 0) or 0)
    if tick_size <= 0 or tick_val <= 0 or point <= 0:
        return None
    return spread * point / tick_size * tick_val


LAST_PAIR_SCAN = {}
_PAIR_CACHE = {"t": 0.0, "res": None}
PAIR_SCAN_EVERY = 120  # seconds; the full scan subscribes to every symbol, so it is cached


def lowest_spread_symbol(mt5, max_check=15):
    """Scan EVERY tradable symbol the broker offers; return the one with the lowest REAL spread cost per lot
    (live ask-bid * tick_value / tick_size). Unsubscribed symbols report spread 0 and no ticks, so every tradable symbol is
    subscribed first, given a few seconds to quote, then read. A symbol counts only if its tick is within 10 min of the newest
    tick seen (tick times are broker-server time, not UTC). Non-chosen symbols are unsubscribed again.
    Cached for PAIR_SCAN_EVERY seconds. Returns (symbol, {symbol: cost}); diagnostics in LAST_PAIR_SCAN."""
    if _PAIR_CACHE["res"] is not None and time_module.time() - _PAIR_CACHE["t"] < PAIR_SCAN_EVERY:
        return _PAIR_CACHE["res"]
    diag = {"symbols": 0, "tradable": 0, "quoting": 0, "fresh": 0, "scan_seconds": None, "sample": []}
    t0 = time_module.time()
    try:
        allsyms = mt5.symbols_get() or []
    except Exception as exc:
        allsyms = []
        diag["error"] = f"symbols_get: {exc}"
    diag["symbols"] = len(allsyms)
    full = int(getattr(mt5, "SYMBOL_TRADE_MODE_FULL", 4))
    names = []
    for si in allsyms:
        try:
            if int(getattr(si, "trade_mode", 0)) == full:
                names.append(si.name)
        except Exception:
            continue
    diag["tradable"] = len(names)
    for n in names:
        try:
            mt5.symbol_select(n, True)
        except Exception:
            pass
    time_module.sleep(4)  # let quotes arrive
    quotes = []
    for n in names:
        try:
            tick = mt5.symbol_info_tick(n)
            if not tick or float(tick.bid) <= 0 or float(tick.ask) <= 0 or float(tick.ask) < float(tick.bid):
                continue
            si = mt5.symbol_info(n)
            ts, tv = float(getattr(si, "trade_tick_size", 0) or 0), float(getattr(si, "trade_tick_value", 0) or 0)
            if ts <= 0 or tv <= 0:
                continue
            quotes.append((n, float(tick.time), (float(tick.ask) - float(tick.bid)) / ts * tv))
        except Exception:
            continue
    diag["quoting"] = len(quotes)
    rows, best = {}, None
    if quotes:
        newest = max(q[1] for q in quotes)
        fresh = sorted((q for q in quotes if newest - q[1] <= 600), key=lambda q: q[2])
        diag["fresh"] = len(fresh)
        for n, _tt, cost in fresh[:max_check]:
            rows[n] = round(cost, 4)
        best = fresh[0][0] if fresh else None
        diag["sample"] = [{"name": n, "cost": round(c, 4)} for n, _t, c in fresh[:5]]
    keep = set(rows) | {b + SYMBOL_SUFFIX for b in BASE_SYMBOLS}
    for n in names:
        if n not in keep:
            try:
                mt5.symbol_select(n, False)
            except Exception:
                pass
    diag["scan_seconds"] = round(time_module.time() - t0, 1)
    LAST_PAIR_SCAN.clear(); LAST_PAIR_SCAN.update(diag)
    _PAIR_CACHE.update(t=time_module.time(), res=(best, rows))  # cache misses too, so a closed market is not rescanned every cycle
    return best, rows


def _pos_by_ticket(mt5):
    return {int(p.ticket): p for p in get_open_ea_positions(mt5)}


def handle_closed(mt5, x, ticket, meta):
    """A tracked trade vanished: if it lost on its SL, update the zone re-entry rule."""
    try:
        deals = mt5.history_deals_get(position=int(ticket)) or []
    except Exception:
        deals = []
    outs = [d for d in deals if d.entry == 1]
    pnl = sum(float(d.profit) + float(getattr(d, "swap", 0)) + float(getattr(d, "commission", 0)) for d in deals)
    hit_sl = any(getattr(d, "reason", None) == 4 for d in outs)  # DEAL_REASON_SL
    zone = x["zones"].setdefault(meta["zkey"], {})
    zone_has_open = any(m["zkey"] == meta["zkey"] for tk, m in x["pos"].items() if str(tk) != str(ticket))
    if pnl < 0 and hit_sl and not zone_has_open:
        if meta.get("fixed"):
            zone["disabled"] = True
            log_event("INFO", "ZONE", f"{meta['zkey']} re-entry lost on SL -> zone disabled")
        else:
            zone["sl_hit"] = True
            log_event("INFO", "ZONE", f"{meta['zkey']} lost on SL -> one fixed {FIXED_SL_C}c re-entry allowed")
    log_event("INFO", "TRADE_CLOSED", f"{meta['chain']} {meta['dir']} #{ticket} closed pnl {round(pnl, 2)}{' (SL)' if hit_sl else ''}")


def monitor_positions(mt5, x):
    open_pos = _pos_by_ticket(mt5)
    for tk, meta in list(x["pos"].items()):
        if int(tk) not in open_pos:
            handle_closed(mt5, x, tk, meta)
            x["pos"].pop(tk, None)
    slope_cache = {}
    for tk, meta in list(x["pos"].items()):
        pos = open_pos.get(int(tk))
        if not pos:
            continue
        key = (meta["sym"], meta["ltf"])
        if key not in slope_cache:
            d = get_tf_rates(mt5, meta["sym"], meta["ltf"])
            se = stoch_env(*_closed(d)[2:5]) if d is not None else None
            slope_cache[key] = se["slope"] if se else None
        slope = slope_cache[key]
        # Momentum-loss exit
        if slope is not None and ((meta["dir"] == "BUY" and slope < 0) or (meta["dir"] == "SELL" and slope > 0)):
            if close_position(mt5, pos, "XAUFVG ML exit"):
                log_event("INFO", "ML_EXIT", f"{meta['chain']} {meta['dir']} #{tk} closed on Stochastic momentum loss (zone {meta['zkey']})")
                x["pos"].pop(tk, None)
            continue
        # Trailing stop (1D-4H-30M)
        if meta.get("trail"):
            r, entry = meta["r_dist"], meta["entry"]
            prof = (float(pos.price_current) - entry) if meta["dir"] == "BUY" else (entry - float(pos.price_current))
            sign = 1 if meta["dir"] == "BUY" else -1
            if prof >= 1.0 * r and meta["stage"] < 2:
                if modify_sl(mt5, pos, entry):
                    meta["stage"] = 2
                    log_event("INFO", "TRAIL", f"#{tk} +1.0R -> SL to entry")
            elif prof >= 0.75 * r and meta["stage"] < 1:
                if modify_sl(mt5, pos, entry + sign * 0.5 * r):
                    meta["stage"] = 1
                    log_event("INFO", "TRAIL", f"#{tk} +0.75R -> SL to entry -/+ 0.5R")
    for d in ("BUY", "SELL"):
        if not any(m["dir"] == d for m in x["pos"].values()):
            x["burst"][d] = False


def run_starter(mt5, x):
    st = x["starter"]
    if st["phase"] == "open":
        pos = _pos_by_ticket(mt5).get(int(st["ticket"]))
        if pos is None:
            st.update(phase="done", note="closed externally")
            return
        net = float(pos.profit) + float(getattr(pos, "swap", 0)) + float(getattr(pos, "commission", 0))
        aged = (time_module.time() - st["opened"]) / 60.0 > STARTER_MAX_MINUTES
        if net >= STARTER_TARGET_C or aged:
            if close_position(mt5, pos, "XAUFVG starter close"):
                st.update(phase="done", pnl=round(net, 4), volume=st["volume"], closed_utc=datetime.now(timezone.utc).isoformat(),
                          note="target reached" if net >= STARTER_TARGET_C else f"force-closed after {STARTER_MAX_MINUTES} min")
                log_event("INFO", "STARTER", f"starter closed, net {round(net, 4)}c, {st['volume']} lots -> normal strategy starts", st)
        return
    if st["phase"] != "pending" or not is_market_open():
        return
    sym, costs = lowest_spread_symbol(mt5)
    if not sym:
        return
    sym_info = mt5.symbol_info(sym)
    tick = mt5.symbol_info_tick(sym)
    chain = next(c for c in XAU_CHAINS if c["name"] == "30M-5M")
    min_sl = MIN_SL_PRICE if sym.upper().startswith("XAU") else 10 * float(sym_info.point)
    try:
        s, rep = evaluate_chain(mt5, sym, chain, sym_info, tick, {}, min_sl=min_sl)
    except Exception as exc:
        s, rep = None, {"reason": f"error: {exc}"}
    st["last_check"] = {"symbol": sym, "reason": rep.get("reason")}
    if not s:
        return
    order_type = mt5.ORDER_TYPE_BUY if s["action"] == "BUY" else mt5.ORDER_TYPE_SELL
    vol = min(STARTER_LOTS, float(sym_info.volume_max))
    margin = mt5.order_calc_margin(order_type, sym, vol, s["entry"])
    acct = mt5.account_info()
    if margin is None or acct is None or margin > float(acct.margin_free):
        st.update(phase="skipped", note=f"{vol} lots needs margin {margin}, free margin {getattr(acct, 'margin_free', None)}")
        log_event("WARN", "STARTER", f"starter on {sym} impossible ({st['note']}); skipping to the normal strategy", {"spread_costs": costs})
        return
    res = send_order(mt5, sym, s["action"], vol, 0.0, 0.0, "XAUFVG starter")
    log_event("INFO", "STARTER", f"starter {s['action']} {vol} lots {sym} (lowest spread pair)", {"result": res, "spread_costs": costs})
    if res.get("success"):
        st.update(phase="open", ticket=int(res.get("order")), symbol=sym, volume=vol, opened=time_module.time())
    else:
        st.update(phase="skipped", note=f"order rejected: {res}")


def open_setup_trades(mt5, x, s, sym_info):
    """Applies the sizing rules: solo (<=15%, max 5), fixed 5.0c zone re-entry, burst-4 compounding."""
    zk = s["zkey"]
    zone = x["zones"].setdefault(zk, {})
    if zone.get("disabled"):
        return
    open_pos = _pos_by_ticket(mt5)
    zone_trades = [tk for tk, m in x["pos"].items() if m["zkey"] == zk and int(tk) in open_pos]
    if zone_trades:
        # zone already has an open trade: only add if ALL existing zone trades are in profit AND (ht_strong OR lt_strong)
        if not (all(float(open_pos[int(tk)].profit) > 0 for tk in zone_trades) and (s["ht_strong"] or s["lt_strong"])):
            return
    if len(open_pos) >= MAX_OPEN_POSITIONS:
        return
    d = s["action"]
    order_type = mt5.ORDER_TYPE_BUY if d == "BUY" else mt5.ORDER_TYPE_SELL
    same = [(tk, m) for tk, m in x["pos"].items() if m["dir"] == d and int(tk) in open_pos]
    profit_other = any(float(open_pos[int(tk)].profit) > 0 and m["chain"] != s["chain"] for tk, m in same)
    balance = float(mt5.account_info().balance)
    plan = []
    if len(same) >= 2 and profit_other:
        n = 1 if x["burst"][d] else 4
        plan = [("burst", balance * s["base_risk"] / 100.0)] * n
    else:
        if sum(1 for m in x["pos"].values() if m.get("solo")) >= MAX_SOLO_POSITIONS:
            return
        if zone.get("sl_hit"):
            if zone.get("reentry_used"):
                return
            plan = [("fixed", FIXED_SL_C)]
        else:
            plan = [("solo", balance * min(SOLO_RISK_CAP_PCT, s["base_risk"]) / 100.0)]
    for kind, risk_money in plan:
        if len(_pos_by_ticket(mt5)) >= MAX_OPEN_POSITIONS:
            return
        vol, detail = size_lots(mt5, sym_info, order_type, s["entry"], s["sl"], risk_money)
        if vol is None:
            log_event("WARN", "RISK_SIZING", f"{s['chain']} {d} skipped: {detail}")
            return
        log_trade_to_console(sym_info.name, d, s["entry"], s["sl"], s["tp"],
                             f"XAU {s['chain']} {kind} | RR {s['rr']} | HTF strong {s['ht_strong']} | zones {s['zones']}")
        res = send_order(mt5, sym_info.name, d, vol, s["sl"], s["tp"], f"XAUFVG {s['chain']} {kind}")
        log_event("INFO", "EXECUTION", f"{sym_info.name} {kind} {d} {vol} lots", {"sizing": detail, "result": res})
        if not res.get("success"):
            return
        pid = res.get("order")
        try:
            dl = mt5.history_deals_get(ticket=int(res.get("deal"))) if res.get("deal") else None
            if dl:
                pid = dl[0].position_id or pid
        except Exception:
            pass
        x["pos"][str(int(pid))] = {"zkey": zk, "chain": s["chain"], "dir": d, "entry": s["entry"], "sl": s["sl"], "tp": s["tp"],
                                   "r_dist": s["r_dist"], "trail": s["trail"], "stage": 0, "solo": kind != "burst",
                                   "fixed": kind == "fixed", "ltf": s["ltf"], "sym": sym_info.name}
        if kind == "fixed":
            zone["reentry_used"] = True
        if kind == "burst":
            x["burst"][d] = True


def default_state():
    return {"xau": new_xau_state(), "last_scan": None}


_engine_mt5 = None   # persistent MT5 session reused by every cycle (the bot "stares" at the market continuously)


def _engine_session():
    """Reuse the live MT5 session; reconnect only if it is gone (a route's shutdown() or a terminal restart can kill it)."""
    global _engine_mt5
    if _engine_mt5 is not None:
        try:
            if _engine_mt5.account_info() is not None:
                return _engine_mt5
        except Exception:
            pass
        close_mt5(_engine_mt5)
        _engine_mt5 = None
        log_event("WARN", "ENGINE", "MT5 session lost - reconnecting")
    _engine_mt5 = connect_and_login()
    return _engine_mt5


def run_cycle():
    """One engine pass: exits/trailing -> starter -> new entries (entries only inside 06:00-17:59 local time)."""
    global _engine_mt5
    if not scan_lock.acquire(blocking=False):
        return
    try:
        state = load_state()
        x = state.setdefault("xau", new_xau_state())
        for k, v in new_xau_state().items():
            x.setdefault(k, v)
        if not is_market_open() and not x["pos"] and x["starter"]["phase"] != "open":
            return  # nothing to manage and outside the window: stay idle
        before = json.dumps(x, sort_keys=True, default=str)
        mt5 = _engine_session()
        monitor_positions(mt5, x)
        run_starter(mt5, x)
        if is_market_open() and x["starter"]["phase"] in ("done", "skipped"):
            sym = XAU_BASE + SYMBOL_SUFFIX
            if mt5.symbol_select(sym, True):
                sym_info = mt5.symbol_info(sym)
                setups, _ = xau_setups(mt5, sym)
                for s in setups:
                    open_setup_trades(mt5, x, s, sym_info)
        if json.dumps(x, sort_keys=True, default=str) != before or time_module.time() - _last_save[0] > 30:
            state["last_scan"] = datetime.now(timezone.utc).isoformat()
            save_state(state)
            _last_save[0] = time_module.time()
    except Exception as e:
        log_event("ERROR", "ENGINE", f"cycle failed: {e}", {"trace": traceback.format_exc()})
        close_mt5(_engine_mt5)
        _engine_mt5 = None
    finally:
        scan_lock.release()


_last_save = [0.0]


background_scan_and_trade = run_cycle


def auto_scheduler_loop():
    """Engine polls the market continuously: one persistent MT5 session, a pass every LOOP_SECONDS (default 2)."""
    time_module.sleep(30)
    gap = max(0.5, _env_float("LOOP_SECONDS", 2))
    while True:
        t0 = time_module.time()
        run_cycle()
        time_module.sleep(max(0.2, gap - (time_module.time() - t0)))



# ===================================================================================================
#  THE ONLY STRATEGY: Stochastic(21,3,3) bias + Envelope(14) readiness + HTF/LTF Fair Value Gaps
# ===================================================================================================






# ---- Indicators -------------------------------------------------------------------------------------






# ---- Fair Value Gaps ---------------------------------------------------------------------------------






# ---- Step 1: daily bias with CRT (Candle Range Theory), computed at 00:00 UTC (then every 4h for symbols with no D1 signal) --------












# ---- Strategy chain evaluation ------------------------------------------------------------------------




# ---- Sizing & execution --------------------------------------------------------------------------------




# ---- Scanner & scheduler -------------------------------------------------------------------------------










# ChartTactix timeframe pairing: Daily POI -> H1 entry, H4 POI -> M15 entry, H1 POI -> M5 entry.












# ---- ChartTactix extras: W/M formation, order flow, IRL->ERL bias, SMT models (bullish form; bearish = mirrored) ----


















# --- 5-MIN DISCOVERY LAB & 14-DAY SHADOW VALIDATOR (1:10 & 1:50 RR) ---








# --- LIVE EXECUTION OF PROMOTED STRATEGIES + LEARNING FROM LIVE RESULTS ---






# --- TIMEFRAME ROLES & SELF-CHECK ---
# What each chart timeframe is used for, and how many bars that job needs at minimum.
TIMEFRAME_ROLES = [
    ("D1",  "TIMEFRAME_D1",  80,   "HTF of 1D-4H-30M; weekly bias source"),
    ("H4",  "TIMEFRAME_H4",  80,   "HTF of 4H-30M and 4H-30M-15M; MTF of 1D-4H-30M"),
    ("H1",  "TIMEFRAME_H1",  80,   "HTF of 1H-15M"),
    ("M30", "TIMEFRAME_M30", 120,  "HTF of 30M-5M; LTF of 4H-30M and 1D-4H-30M; MTF of 4H-30M-15M"),
    ("M15", "TIMEFRAME_M15", 120,  "LTF of 1H-15M and 4H-30M-15M"),
    ("M5",  "TIMEFRAME_M5",  120,  "LTF of 30M-5M"),
]


def check_all_timeframes(mt5, symbols=None):
    """Fetches the minimum bars each timeframe needs for every symbol. Returns a report dict."""
    report = {}
    for base_symbol in (symbols or BASE_SYMBOLS):
        broker_symbol = f"{base_symbol}{SYMBOL_SUFFIX}"
        sym_report = {}
        try:
            selected = bool(mt5.symbol_select(broker_symbol, True))
        except Exception as e:
            selected = False
            sym_report["error"] = str(e)
        sym_report["symbol_selected"] = selected
        if selected:
            for tf_name, tf_attr, needed, role in TIMEFRAME_ROLES:
                try:
                    rates = mt5.copy_rates_from_pos(broker_symbol, getattr(mt5, tf_attr), 0, needed)
                    got = 0 if rates is None else len(rates)
                    sym_report[tf_name] = {"bars": got, "needed": needed, "ok": got >= needed, "role": role}
                except Exception as e:
                    sym_report[tf_name] = {"bars": 0, "needed": needed, "ok": False, "role": role, "error": str(e)}
        report[broker_symbol] = sym_report
    return report


def log_timeframe_check(mt5):
    """Logs one [TF_CHECK] line per symbol, WARN if any timeframe is short of bars."""
    report = check_all_timeframes(mt5)
    for broker_symbol, sym in report.items():
        if not sym.get("symbol_selected"):
            log_event("WARN", "TF_CHECK", f"{broker_symbol} could not be selected in Market Watch", sym)
            continue
        parts = []
        all_ok = True
        for tf_name, _, _, _ in TIMEFRAME_ROLES:
            r = sym.get(tf_name, {})
            all_ok = all_ok and r.get("ok", False)
            parts.append(f"{tf_name}={r.get('bars', 0)}/{r.get('needed')}{'' if r.get('ok') else ' FAIL'}")
        log_event("INFO" if all_ok else "WARN", "TF_CHECK", f"{broker_symbol} " + " ".join(parts))
    return report








if MISSING_ENV:
    log_event("ERROR", "CONFIG", f"Missing Railway variables: {', '.join(MISSING_ENV)}. Trading and login are disabled until they are set.")

threading.Thread(target=auto_scheduler_loop, daemon=True).start()
threading.Thread(target=backtest.startup_job, args=(sys.modules[__name__],), daemon=True).start()


# --- AUTH & FLASK ENDPOINTS ---
def is_authorized():
    """Validates API key passed via query string (?key=...) or X-API-Key header."""
    token = request.args.get("key") or request.headers.get("X-API-Key")
    return bool(API_SECRET) and token == API_SECRET








@app.route("/", methods=["GET"])
def status():
    return jsonify({
        "status": "XAUUSD multi-timeframe FVG + Stoch(21,3,3) + Env(14) EA",
        "market_open": is_market_open(),
        "trading_hours": f"06:00-17:59 local (UTC{UTC_OFFSET_H:+g})",
        "local_time": f"{local_now():%Y-%m-%d %H:%M}",
        "starter": (load_state().get("xau") or {}).get("starter"),
        "missing_env": MISSING_ENV,
        "utc_time": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
        "last_scan": load_state().get("last_scan"),
        "chains": [c["name"] for c in XAU_CHAINS],
    }), 200


@app.route("/risk-config", methods=["GET"])
def strategy_config():
    if not is_authorized():
        return jsonify({"error": "Unauthorized"}), 401
    return jsonify({
        "window_local": "06:00-17:59", "UTC_OFFSET_H": UTC_OFFSET_H, "chain_risk_pct": {c["name"]: c["risk"] for c in XAU_CHAINS}, "solo_cap_pct": SOLO_RISK_CAP_PCT,
        "fixed_reentry_c": FIXED_SL_C, "max_open": MAX_OPEN_POSITIONS, "max_solo": MAX_SOLO_POSITIONS,
        "starter": {"lots": STARTER_LOTS, "target_c": STARTER_TARGET_C, "max_minutes": STARTER_MAX_MINUTES},
        "stoch": [STOCH_K, STOCH_D, STOCH_SLOW], "env_period": ENV_PERIOD, "swing_w": SWING_W, "fvg_days": FVG_DAYS,
        "chains": XAU_CHAINS, "MIN_SL_POINTS": MIN_SL_POINTS, "state": load_state().get("xau"),
    }), 200




@app.route("/strategy-scan", methods=["GET"])
def strategy_scan():
    """Dry run: evaluates every symbol and chain, places NO orders."""
    if not is_authorized():
        return jsonify({"error": "Unauthorized"}), 401
    mt5, out = None, {}
    try:
        mt5 = connect_and_login()
        for b in BASE_SYMBOLS:
            sym = b + SYMBOL_SUFFIX
            try:
                mt5.symbol_select(sym, True)
                setup, reports = scan_symbol(mt5, sym, stored_day_bias(sym))
                out[sym] = _plain({"setup": setup, "chains": reports})
            except Exception as exc:
                out[sym] = {"error": str(exc)}
    except Exception as exc:
        return jsonify({"error": str(exc)}), 200
    finally:
        close_mt5(mt5)
    return jsonify(out), 200


@app.route("/account", methods=["GET"])
def account_status():
    if not is_authorized():
        return jsonify({"error": "Unauthorized"}), 401
    mt5 = None
    try:
        mt5 = connect_and_login()
        info = mt5.account_info()
        if not info:
            return jsonify({"success": False, "error": "Unable to retrieve account_info"}), 500
        return jsonify({
            "success": True,
            "login": info.login,
            "server": info.server,
            "currency": info.currency,
            "balance": info.balance,
            "equity": info.equity,
            "margin": info.margin,
            "free_margin": info.margin_free,
            "profit": info.profit,
            "leverage": info.leverage
        }), 200
    except Exception as e:
        log_event("ERROR", "API_ACCOUNT", str(e))
        return jsonify({"success": False, "error": str(e)}), 500
    finally:
        close_mt5(mt5)


@app.route("/positions", methods=["GET"])
def open_positions_route():
    if not is_authorized():
        return jsonify({"error": "Unauthorized"}), 401
    mt5 = None
    try:
        mt5 = connect_and_login()
        positions = get_open_ea_positions(mt5)
        formatted = []
        for p in positions:
            formatted.append({
                "ticket": p.ticket,
                "symbol": p.symbol,
                "type": "BUY" if p.type == mt5.POSITION_TYPE_BUY else "SELL",
                "volume": p.volume,
                "open_price": p.price_open,
                "current_price": p.price_current,
                "sl": p.sl,
                "tp": p.tp,
                "profit": p.profit,
                "comment": p.comment
            })
        return jsonify({
            "success": True,
            "count": len(formatted),
            "positions": formatted
        }), 200
    except Exception as e:
        log_event("ERROR", "API_POSITIONS", str(e))
        return jsonify({"success": False, "error": str(e)}), 500
    finally:
        close_mt5(mt5)


@app.route("/logs", methods=["GET"])
def view_logs():
    if not is_authorized():
        return jsonify({"error": "Unauthorized"}), 401
    limit = min(int(request.args.get("limit", 50)), 250)
    level_filter = request.args.get("level", "").upper()
    logs = list(EVENT_LOGS)
    if level_filter:
        logs = [l for l in logs if l["level"] == level_filter]
    return jsonify({
        "success": True,
        "count": len(logs[:limit]),
        "logs": logs[:limit]
    }), 200


@app.route("/timeframes", methods=["GET"])
def timeframes_route():
    if not is_authorized():
        return jsonify({"error": "Unauthorized"}), 401
    mt5 = None
    try:
        mt5 = connect_and_login()
        return jsonify({
            "roles": {n: r for n, _, _, r in TIMEFRAME_ROLES},
            "report": check_all_timeframes(mt5),
        }), 200
    except Exception as e:
        log_event("ERROR", "API_TIMEFRAMES", str(e))
        return jsonify({"success": False, "error": str(e)}), 500
    finally:
        close_mt5(mt5)




@app.route("/scan-all-pairs", methods=["GET", "POST"])
def auto_scan_all_pairs():
    if not is_authorized():
        return jsonify({"error": "Unauthorized"}), 401

    if not is_market_open():
        return jsonify({
            "status": "Blocked",
            "reason": f"Outside trading hours (06:00-17:59 local, UTC{UTC_OFFSET_H:+g})"
        }), 200

    threading.Thread(target=background_scan_and_trade, daemon=True).start()
    return jsonify({
        "status": "Scan initiated",
        "timestamp": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    }), 200


@app.route("/force-trade", methods=["GET"])
def force_test_trade():
    if not is_authorized():
        return jsonify({"error": "Unauthorized"}), 401

    if not ACCOUNT_ID or not PASSWORD:
        return jsonify({
            "success": False,
            "error": "MT5_ACCOUNT_ID or MT5_PASSWORD is missing in environment variables"
        }), 200

    mt5 = None
    try:
        log_event("INFO", "FORCE_TRADE", "Starting force-trade MT5 connection...")
        mt5 = connect_and_login()
        base_symbol = "BTCUSD"
        broker_symbol = f"{base_symbol}{SYMBOL_SUFFIX}"
        if not mt5.symbol_select(broker_symbol, True):
            return jsonify({"success": False, "error": f"Symbol {broker_symbol} not found"}), 200

        tick = mt5.symbol_info_tick(broker_symbol)
        if not tick:
            return jsonify({"success": False, "error": "No live tick data"}), 200

        entry_price = float(tick.ask)
        stop_loss = entry_price - 300.0
        take_profit = entry_price + 600.0

        log_trade_to_console(broker_symbol, "BUY", entry_price, stop_loss, take_profit, "Manual force-trade test")
        si = mt5.symbol_info(broker_symbol)
        trade_result = send_headway_mt5_trade(mt5, broker_symbol, "BUY", stop_loss, take_profit, comment="Force Test", fixed_volume=float(si.volume_min))  # connectivity test: minimum lot, not 40%

        return jsonify({
            "forced_symbol": broker_symbol,
            "entry": entry_price,
            "sl": stop_loss,
            "tp": take_profit,
            "execution": trade_result
        }), 200
    except Exception as e:
        log_event("ERROR", "FORCE_TRADE", str(e))
        return jsonify({"success": False, "error": str(e)}), 200
    finally:
        close_mt5(mt5)


@app.route("/close-force-trades", methods=["GET"])
def close_force_trades():
    """Closes only positions opened by /force-trade (comment 'Force Test')."""
    if not is_authorized():
        return jsonify({"error": "Unauthorized"}), 401
    mt5 = None
    results = []
    try:
        mt5 = connect_and_login()
        for pos in get_open_ea_positions(mt5):
            if "Force Test" not in str(pos.comment):
                continue
            tick = mt5.symbol_info_tick(pos.symbol)
            is_buy = int(pos.type) == int(mt5.POSITION_TYPE_BUY)
            ok, retcode = False, None
            for filling in (mt5.ORDER_FILLING_IOC, mt5.ORDER_FILLING_FOK, mt5.ORDER_FILLING_RETURN):
                res = mt5.order_send({
                    "action": mt5.TRADE_ACTION_DEAL,
                    "symbol": pos.symbol,
                    "volume": float(pos.volume),
                    "type": mt5.ORDER_TYPE_SELL if is_buy else mt5.ORDER_TYPE_BUY,
                    "position": int(pos.ticket),
                    "price": float(tick.bid) if is_buy else float(tick.ask),
                    "deviation": 30,
                    "magic": MAGIC_NUMBER,
                    "comment": "Close force test",
                    "type_time": mt5.ORDER_TIME_GTC,
                    "type_filling": filling,
                })
                retcode = getattr(res, "retcode", None)
                if res is not None and retcode == mt5.TRADE_RETCODE_DONE:
                    ok = True
                    break
            results.append({"ticket": int(pos.ticket), "closed": ok, "retcode": retcode})
            log_event("INFO", "FORCE_TRADE", f"Close force-test ticket {pos.ticket}: {'closed' if ok else 'failed'}", {"retcode": retcode})
        return jsonify({"success": True, "results": results}), 200
    except Exception as e:
        log_event("ERROR", "FORCE_TRADE", str(e))
        return jsonify({"success": False, "error": str(e), "results": results}), 200
    finally:
        close_mt5(mt5)




def _grab_screen_png():
    """PNG bytes of the virtual display (:99). Tries Pillow, then ImageMagick `import`."""
    import io
    import subprocess
    display = os.environ.get("DISPLAY", ":99")
    errors = []
    try:
        from PIL import ImageGrab
        img = ImageGrab.grab(xdisplay=display)
        buf = io.BytesIO()
        img.save(buf, "PNG")
        return buf.getvalue(), errors
    except Exception as e:
        errors.append(f"pillow: {e}")
    try:
        out = subprocess.run(["import", "-display", display, "-window", "root", "png:-"],
                             capture_output=True, timeout=15)
        if out.returncode == 0 and out.stdout:
            return out.stdout, errors
        errors.append(f"import: {out.stderr.decode(errors='ignore')[:200]}")
    except Exception as e:
        errors.append(f"import: {e}")
    return None, errors


@app.route("/debug/login", methods=["GET"])
def debug_login():
    """Read-only login diagnostics (no secrets): credential shape, terminal logs, network reachability.
    Open: /debug/login?key=API_SECRET"""
    if not is_authorized():
        return jsonify({"error": "Unauthorized"}), 401
    import glob, re, socket, subprocess
    rep = {}
    raw_pw, raw_srv, raw_id = os.environ.get("MT5_PASSWORD", ""), os.environ.get("MT5_SERVER", ""), os.environ.get("MT5_ACCOUNT_ID", "")
    rep["credentials_shape"] = {
        "account_id": {"digits": bool(raw_id.strip().isdigit()), "len": len(raw_id), "has_whitespace": raw_id != raw_id.strip()},
        "password": {"len": len(raw_pw), "has_leading_trailing_ws": raw_pw != raw_pw.strip(), "has_quotes": any(c in raw_pw for c in "\"'"),
                     "starts_with": raw_pw[:1] if raw_pw[:1] in "_-" else "(alnum)", "non_ascii": any(ord(c) > 127 for c in raw_pw)},
        "server": {"value": raw_server_repr(raw_srv)},
    }
    rep["terminal_process"] = subprocess.run("pgrep -af terminal64 | head -3", shell=True, capture_output=True, text=True).stdout.strip()
    base = "/root/.wine/drive_c/Program Files/MetaTrader 5"
    logs = {}
    hosts = set()
    for f in sorted(glob.glob(base + "/logs/*.log"))[-2:] + sorted(glob.glob(base + "/Logs/*.log"))[-2:]:
        try:
            txt = open(f, "rb").read().decode("utf-16", errors="ignore") if open(f, "rb").read(2) in (b"\xff\xfe", b"\xfe\xff") else open(f, "rb").read().decode("utf-8", errors="ignore")
        except Exception as e:
            txt = f"read error: {e}"
        lines = txt.splitlines()
        logs[os.path.basename(f)] = [re.sub(r"(?i)(password\W+)\S+", r"\1***", l) for l in lines[-60:]]
        for l in lines:
            for m in re.findall(r"\b(\d{1,3}(?:\.\d{1,3}){3}):(\d+)", l):
                hosts.add(m)
    rep["terminal_logs_tail"] = logs
    net = []
    for h, prt in sorted(hosts)[:12]:
        t0 = time_module.time()
        try:
            socket.create_connection((h, int(prt)), timeout=4).close()
            net.append({"host": f"{h}:{prt}", "ok": True, "ms": int((time_module.time() - t0) * 1000)})
        except Exception as e:
            net.append({"host": f"{h}:{prt}", "ok": False, "err": str(e)})
    rep["tcp_reachability_from_log_hosts"] = net
    try:
        out = subprocess.run("find '/root/.wine/drive_c/Program Files' /root/.wine/drive_c/users /root/.wine/drive_c/ProgramData /tmp -type f -size +300k -printf '%s %TT %p\\n' 2>/dev/null | head -60; ls -la '" + base + "' | head -60", shell=True, capture_output=True, text=True, timeout=20).stdout
        rep["recent_big_files"] = out.splitlines()
    except Exception as e:
        rep["recent_big_files"] = [str(e)]
    try:
        rep["setup_log_tail"] = open("/tmp/mt5_setup.log", errors="ignore").read()[-1500:].splitlines()
        rep["setup_procs"] = subprocess.run("pgrep -af 'mt5setup|setup' | head", shell=True, capture_output=True, text=True).stdout.splitlines()
        rep["mt5_dir_new"] = subprocess.run("find /root/.wine/drive_c -path '*MetaTrader*' -newer /tmp/mt5setup.exe -type f | head -30; ls /root/.wine/drive_c/users/root/AppData/Local /root/.wine/drive_c/users/root/Temp 2>&1 | head -30", shell=True, capture_output=True, text=True).stdout.splitlines()
    except Exception as e:
        rep["setup_log_tail"] = [str(e)]
    rep["servers_dat_bytes"] = os.path.getsize(base + "/Config/servers.dat") if os.path.exists(base + "/Config/servers.dat") else None
    rep["config_files"] = sorted(os.listdir(base + "/Config")) if os.path.isdir(base + "/Config") else None
    try:
        c = create_mt5_client(retries=1, timeout=20)
        ok = c.initialize(path=MT5_PATH, portable=True, timeout=30000)
        rep["init_without_credentials"] = {"ok": bool(ok), "last_error": [str(x) for x in c.last_error()]}
        if ok:
            ti = c.terminal_info()
            rep["terminal_info"] = {k: getattr(ti, k, None) for k in ("connected", "trade_allowed", "build", "company", "name")} if ti else None
            ai = c.account_info()
            rep["already_logged_in_account"] = getattr(ai, "login", None) if ai else None
        close_mt5(c)
    except Exception as e:
        rep["init_without_credentials"] = {"error": str(e)}
    return jsonify(rep)


def raw_server_repr(v):
    return repr(v)


@app.route("/screenshot", methods=["GET"])
def debug_screen():
    """Screenshot of the virtual display (MT5 terminal). Open: /screenshot?key=API_SECRET"""
    if not is_authorized():
        return jsonify({"error": "Unauthorized"}), 401
    data, errors = _grab_screen_png()
    if data is None:
        return jsonify({"error": "screenshot failed", "display": os.environ.get("DISPLAY", ":99"), "details": errors}), 500
    return app.response_class(data, mimetype="image/png", headers={"Cache-Control": "no-store"})


@app.route("/All-screenshot", methods=["GET"])
def all_screenshot():
    """One page with everything: MT5 screen image, account, open trades, closed trades, strategy scan, timeframes, logs, config.
    Open: /All-screenshot?key=API_SECRET  (read-only, places no orders)"""
    if not is_authorized():
        return jsonify({"error": "Unauthorized"}), 401
    import base64
    import html as _h

    def table(rows, cols):
        if not rows:
            return "<p class=m>none</p>"
        head = "".join(f"<th>{_h.escape(str(c))}</th>" for c in cols)
        body = "".join("<tr>" + "".join(f"<td>{_h.escape(str(r.get(c, '')))}</td>" for c in cols) + "</tr>" for r in rows)
        return f"<table><tr>{head}</tr>{body}</table>"

    sections = []
    png, _errs = _grab_screen_png()
    if png:
        sections.append(("MT5 screen (terminal / trade tab)", f'<img src="data:image/png;base64,{base64.b64encode(png).decode()}">'))
    else:
        sections.append(("MT5 screen", f"<p class=m>screenshot failed: {_h.escape(str(_errs))}</p>"))
    mt5 = None
    try:
        mt5 = connect_and_login()
        info = mt5.account_info()
        if info:
            a = _plain(info)
            keep = ["login", "server", "currency", "balance", "equity", "margin", "margin_free", "profit", "leverage"]
            sections.append(("Account", table([{k: a.get(k) for k in keep}], keep)))
        rows = []
        for p in get_open_ea_positions(mt5):
            rows.append({"symbol": p.symbol, "type": "BUY" if p.type == mt5.POSITION_TYPE_BUY else "SELL", "volume": p.volume,
                         "open": p.price_open, "now": p.price_current, "sl": p.sl, "tp": p.tp, "profit": p.profit, "comment": p.comment})
        sections.append((f"Open trades by this EA ({len(rows)})", table(rows, ["symbol", "type", "volume", "open", "now", "sl", "tp", "profit", "comment"])))
        try:
            now = datetime.now(timezone.utc)
            deals = mt5.history_deals_get(int((now - timedelta(days=7)).timestamp()), int(now.timestamp()) + 86400) or []
            drows = [{"time": datetime.fromtimestamp(d.time, timezone.utc).strftime("%m-%d %H:%M"), "symbol": d.symbol,
                      "type": "BUY" if d.type == 0 else "SELL", "entry": "in" if d.entry == 0 else "out", "volume": d.volume,
                      "price": d.price, "profit": d.profit, "comment": d.comment}
                     for d in deals if d.magic == MAGIC_NUMBER][-40:]
            sections.append((f"Closed/placed deals, last 7 days (last {len(drows)})", table(drows[::-1], ["time", "symbol", "type", "entry", "volume", "price", "profit", "comment"])))
        except Exception as exc:
            sections.append(("Deals history", f"<p class=m>error: {_h.escape(str(exc))}</p>"))
        scan_rows = []
        for b in BASE_SYMBOLS:
            sym = b + SYMBOL_SUFFIX
            try:
                mt5.symbol_select(sym, True)
                setup, reps = scan_symbol(mt5, sym, stored_day_bias(sym))
                for r in reps:
                    scan_rows.append({"symbol": sym, "chain": r.get("chain"), "bias": r.get("bias"), "week": r.get("week_bias"), "ht_strong": r.get("ht_strong"),
                                      "%K": r.get("main"), "slope": r.get("slope"), "result": "SETUP READY" if r.get("setup") else r.get("reason")})
            except Exception as exc:
                scan_rows.append({"symbol": sym, "result": f"error: {exc}"})
        sections.append(("Strategy scan (dry run)", table(scan_rows, ["symbol", "chain", "bias", "week", "ht_strong", "%K", "slope", "result"])))
        try:
            tf = check_all_timeframes(mt5)
            trows = [{"symbol": s_, **{k: f"{v.get('bars')}/{v.get('needed')}" for k, v in d.items() if isinstance(v, dict)}} for s_, d in tf.items()]
            sections.append(("Timeframe bars (D1,H4,H1,M30,M15,M5)", table(trows, ["symbol", "D1", "H4", "H1", "M30", "M15", "M5"])))
        except Exception as exc:
            sections.append(("Timeframes", f"<p class=m>error: {_h.escape(str(exc))}</p>"))
        try:
            sp = starter_probe(mt5)
            flat = {"phase": sp.get("phase"), "window_open": sp.get("window_open"), "chosen_pair": sp.get("chosen_pair"),
                    "30M-5M": (sp.get("chain_30M-5M") or {}).get("reason") or "SETUP READY", "margin_needed": sp.get("margin_needed_for_starter_lots"),
                    "free_margin": sp.get("free_margin"), "verdict": sp.get("verdict")}
            sections.append(("Starter status", table([flat], list(flat))))
        except Exception as exc:
            sections.append(("Starter status", f"<p class=m>error: {_h.escape(str(exc))}</p>"))
    except Exception as exc:
        sections.append(("MT5 connection", f"<p class=m>error: {_h.escape(str(exc))}</p>"))
    finally:
        close_mt5(mt5)
    try:
        bt = backtest.BT
        r = bt.get("result") or {}
        rows = [{"scenario": n, "end_balance": v["end_balance"], "return_%": v["return_pct"], "max_dd_%": v["max_drawdown_pct"],
                 "trades": v["all"].get("trades"), "blown": bool(v["blown"])} for n, v in (r.get("scenarios") or {}).items()]
        rows = rows or [{"scenario": "status: " + str(bt["status"]), "end_balance": bt["progress"], "return_%": bt["error"]}]
        sections.append((f"Backtest ({r.get('days_simulated', '?')} days) - details at /backtest", table(rows, ["scenario", "end_balance", "return_%", "max_dd_%", "trades", "blown"])))
    except Exception as exc:
        sections.append(("Backtest", f"<p class=m>error: {_h.escape(str(exc))}</p>"))
    xs = load_state().get("xau") or {}
    cfg = {"local_time": f"{local_now():%H:%M} (UTC{UTC_OFFSET_H:+g})", "window": "06:00-17:59 local", "chain_risk_pct": {c["name"]: c["risk"] for c in XAU_CHAINS},
           "starter": (xs.get("starter") or {}).get("phase"), "tracked_trades": len(xs.get("pos") or {}), "last_scan": load_state().get("last_scan")}
    sections.append(("Config / status", table([cfg], list(cfg))))
    logs = [{"time": l.get("timestamp_utc"), "level": l.get("level"), "tag": l.get("category"), "message": l.get("message")}
            for l in list(EVENT_LOGS)[:60]]
    sections.append(("Logs (newest first)", table(logs, ["time", "level", "tag", "message"])))
    page = ("<!doctype html><meta name=viewport content='width=device-width,initial-scale=1'><title>PyEA - everything</title>"
            "<style>body{font:13px system-ui;background:#111;color:#ddd;margin:8px}h2{color:#6cf;margin:18px 0 6px}img{max-width:100%}"
            "table{border-collapse:collapse;display:block;overflow-x:auto}td,th{border:1px solid #333;padding:3px 6px;text-align:left;white-space:nowrap}"
            ".m{color:#888}</style><h1>PyEA - " + datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC") + "</h1>"
            + "".join(f"<h2>{_h.escape(t)}</h2>{b}" for t, b in sections))
    return app.response_class(page, mimetype="text/html", headers={"Cache-Control": "no-store"})










def starter_probe(mt5):
    """Read-only: what the starter would do right now (cheapest pair, its 30M-5M verdict, margin for 5 lots)."""
    st = (load_state().get("xau") or {}).get("starter") or {}
    out = {"phase": st.get("phase"), "state": st, "window_open": is_market_open(), "local_time": f"{local_now():%Y-%m-%d %H:%M}",
           "target_lots": STARTER_LOTS, "rule": "cheapest-spread tradable pair (all broker symbols) -> valid 30M-5M setup -> 5 lots, only if margin allows"}
    sym, rows = lowest_spread_symbol(mt5)
    out["cheapest_pairs_spread_cost_per_lot"] = dict(sorted(rows.items(), key=lambda kv: kv[1])[:10])
    out["chosen_pair"] = sym
    out["scan_diagnostics"] = dict(LAST_PAIR_SCAN)
    acct = mt5.account_info()
    out["free_margin"] = float(acct.margin_free) if acct else None
    if not sym:
        out["verdict"] = "no tradable symbol with a fresh tick (market closed?)"
        return out
    info, tick = mt5.symbol_info(sym), mt5.symbol_info_tick(sym)
    chain = next(c for c in XAU_CHAINS if c["name"] == "30M-5M")
    min_sl = MIN_SL_PRICE if sym.upper().startswith("XAU") else 10 * float(info.point)
    s_, rep_ = evaluate_chain(mt5, sym, chain, info, tick, {}, min_sl=min_sl)
    out["chain_30M-5M"] = {k: rep_.get(k) for k in ("bias", "main", "slope", "ht_strong", "lt_strong", "reason")}
    vol = min(STARTER_LOTS, float(info.volume_max))
    margins = {}
    for name, ot in (("BUY", mt5.ORDER_TYPE_BUY), ("SELL", mt5.ORDER_TYPE_SELL)):
        try:
            margins[name] = mt5.order_calc_margin(ot, sym, vol, float(tick.ask if name == "BUY" else tick.bid))
        except Exception:
            margins[name] = None
    out["margin_needed_for_starter_lots"] = {"lots": vol, **margins}
    if s_:
        need = margins.get(s_["action"])
        out["setup"] = {"action": s_["action"], "entry": s_["entry"], "sl": s_["sl"], "tp": s_["tp"], "rr": s_["rr"]}
        out["verdict"] = ("WOULD OPEN" if need is not None and acct and need <= float(acct.margin_free)
                          else f"valid setup but margin {need} > free margin {out['free_margin']} -> starter would be SKIPPED")
    else:
        out["verdict"] = "waiting: no valid 30M-5M setup on the chosen pair"
    return out


@app.route("/starter-status", methods=["GET"])
def starter_status():
    if not is_authorized():
        return jsonify({"error": "Unauthorized"}), 401
    mt5 = None
    try:
        mt5 = connect_and_login()
        return jsonify({"success": True, **starter_probe(mt5)}), 200
    except Exception as e:
        log_event("ERROR", "STARTER_STATUS", str(e))
        return jsonify({"success": False, "error": str(e)}), 500
    finally:
        close_mt5(mt5)


@app.route("/backtest", methods=["GET"])
def backtest_route():
    """Backtest of the exact live strategy on history fetched from MT5 at startup. ?run=1[&days=N] re-runs it (max 60 days)."""
    if not is_authorized():
        return jsonify({"error": "Unauthorized"}), 401
    started = None
    if request.args.get("run"):
        started = backtest.start_async(sys.modules[__name__], request.args.get("days", type=int),
                                       request.args.get("slip", type=float), request.args.get("comm", type=float))
    elif request.args.get("sim"):   # fast re-simulation on the cached data (after a code change to the scenarios)
        started = backtest.resim_async(sys.modules[__name__], request.args.get("slip", type=float), request.args.get("comm", type=float))
    bt = backtest.BT
    return jsonify({"success": True, "status": bt["status"], "progress": bt["progress"], "error": bt["error"], "rerun_started": started,
                    "finished": bt["finished"], "result": bt["result"]}), 200


@app.route("/test-all", methods=["GET"])
def test_all():
    if not is_authorized():
        return jsonify({"error": "Unauthorized"}), 401

    report = {
        "rpyc": {"ok": False},
        "mt5_init": {"ok": False},
        "terminal": None,
        "account": None,
        "symbols": None,
        "trade_readiness": {"ok": False},
        "strategy": None,
    }

    mt5 = None
    try:
        conn = connect_rpyc_with_retry()
        report["rpyc"] = {"ok": True}
        try:
            conn.close()
        except Exception:
            pass

        try:
            mt5 = connect_and_login()  # same init + login path the scheduler uses
            report["mt5_init"] = {"ok": True, "last_error": None}
        except Exception as exc:
            report["mt5_init"] = {"ok": False, "last_error": str(exc)}
            return jsonify(report), 200

        terminal_info = mt5.terminal_info()
        if terminal_info is not None:
            report["terminal"] = _plain(terminal_info)

        account_info = mt5.account_info()
        if account_info is not None:
            report["account"] = _plain(account_info)

        symbols_to_check = [b + SYMBOL_SUFFIX for b in BASE_SYMBOLS if b != "BTCUSD"]  # every traded pair except BTCUSD
        symbol_status = {}
        for sym in symbols_to_check:
            info = mt5.symbol_info(sym)
            symbol_status[sym] = {
                "found": info is not None,
                "visible": bool(info.visible) if info is not None else False,
            }
        report["symbols"] = symbol_status

        trade_allowed = bool(
            terminal_info is not None
            and getattr(terminal_info, "trade_allowed", False)
            and account_info is not None
            and getattr(account_info, "trade_allowed", False)
        )
        report["trade_readiness"] = {"ok": trade_allowed}

        strategy = {}
        for sym in symbols_to_check:
            entry = {}
            try:
                if mt5.symbol_info(sym) is None:
                    entry["error"] = "symbol not found"
                else:
                    mt5.symbol_select(sym, True)
                    setup, reports = scan_symbol(mt5, sym, stored_day_bias(sym))
                    entry["status"] = "SETUP READY" if setup else "no setup (see chains)"
                    entry["setup"] = _plain(setup) if setup else None
                    entry["chains"] = _plain(reports)
            except Exception as exc:
                entry["error"] = str(exc)
            strategy[sym] = entry
        report["strategy"] = strategy

    except Exception as exc:
        report["error"] = str(exc)

    finally:
        close_mt5(mt5)

    return jsonify(report), 200


if __name__ == "__main__":
    port = int(os.environ.get("PORT", 8080))
    app.run(host="0.0.0.0", port=port, debug=False)
