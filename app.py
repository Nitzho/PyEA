import math
import os
import json
import rpyc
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


TRADE_START = time(int(_env_float("TRADE_START_HOUR", 6)), 0)
TRADE_END = time(int(_env_float("TRADE_END_HOUR", 18)), 0)
def _env_first(names, default):
    """First Railway variable in `names` that is set (lets new names replace old ones without breaking them)."""
    for n in names:
        if os.environ.get(n, "").strip():
            return _env_float(n, default)
    return float(default)


def _env_limit(name):
    """Count limit from a variable; empty / 0 / inf / infinity / unlimited / none = no limit (returns None)."""
    v = os.environ.get(name, "").strip().lower()
    if v in ("", "0", "inf", "infinity", "unlimited", "none", "no", "off"):
        return None
    try:
        n = int(float(v))
        return n if n > 0 else None
    except ValueError:
        return None


# --- Railway variables (all optional; defaults shown) ---
# RISK_NORMAL_PCT=40   % of equity risked per trade on the normal pairs 1D-4H, 4H-30M, 1H-15M
# RISK_SPECIAL_PCT=50  % of equity risked per trade on the special 1D-4H-30M alignment
# ENV_DEVIATION_PCT=0.1  Envelope(14) deviation % (MT5 default)
# STOCH_TF=HTF         timeframe the Stochastic is read on: HTF (first TF of the chain) or LTF
# MIN_RR=1.0           minimum reward:risk for the HTF take-profit
# MAX_OPEN_TRADES=unlimited / MAX_TRADES_PER_SYMBOL=unlimited / SAME_SYMBOL_COOLDOWN_MIN=30
MAX_OPEN_TRADES = _env_limit("MAX_OPEN_TRADES")
MAX_TRADES_PER_SYMBOL = _env_limit("MAX_TRADES_PER_SYMBOL")  # None = unlimited
SAME_SYMBOL_COOLDOWN_MIN = _env_float("SAME_SYMBOL_COOLDOWN_MIN", 30)  # min minutes between new trades on one symbol

# Strategy parameters (fixed by the strategy spec)
STOCH_K, STOCH_D, STOCH_SLOW = 21, 3, 3
ENV_PERIOD = 14
ENV_DEVIATION_PCT = _env_float("ENV_DEVIATION_PCT", 0.1)
RISK_NORMAL_PCT = _env_float("RISK_NORMAL_PCT", 40)
RISK_SPECIAL_PCT = _env_float("RISK_SPECIAL_PCT", 50)
STOCH_TF_MODE = os.environ.get("STOCH_TF", "HTF").strip().upper()
MIN_RR = _env_float("MIN_RR", 1.0)
FETCH_BARS = 300
SLTP_BUFFER_POINTS = 10
# HTF = POI (FVG) + take profit, LTF = entry + stop loss. Special chain is checked first.
STRATEGY_CHAINS = [
    {"name": "1D-4H-30M", "tfs": ["D1", "H4", "M30"], "risk": RISK_SPECIAL_PCT, "special": True},
    {"name": "1D-4H", "tfs": ["D1", "H4"], "risk": RISK_NORMAL_PCT, "special": False},
    {"name": "4H-30M", "tfs": ["H4", "M30"], "risk": RISK_NORMAL_PCT, "special": False},
    {"name": "1H-15M", "tfs": ["H1", "M15"], "risk": RISK_NORMAL_PCT, "special": False},
]
MIN_SL_POINTS = {"XAUUSD": 300, "BTCUSD": 15000, "EURUSD": 50, "GBPUSD": 50, "AUDUSD": 50}  # minimum stop distance (points)
# TEMPORARY live test: set TEST_ALL_HOURS=1 to trade 24/7 (incl. weekends). Remove the variable to restore the 06-18 UTC Mon-Fri window.
TEST_ALL_HOURS = os.environ.get("TEST_ALL_HOURS", "").strip().lower() in ("1", "true", "yes")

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


def close_mt5(mt5):
    """Safely closes MT5 session and underlying RPyC socket."""
    if mt5 is None:
        return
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
def default_state():
    return {"traded_setups": {}, "last_scan": None, "crt_bias": {}}



def is_market_open():
    """Trading hours removed: the strategy may scan and trade at any time (the broker rejects orders while closed)."""
    return True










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


def has_open_position(mt5, broker_symbol):
    """True when a new trade on this symbol should wait: it already holds MAX_TRADES_PER_SYMBOL trades (default
    unlimited), or its newest EA trade opened less than SAME_SYMBOL_COOLDOWN_MIN minutes ago."""
    positions = get_open_ea_positions(mt5, broker_symbol)
    if MAX_TRADES_PER_SYMBOL is not None and len(positions) >= MAX_TRADES_PER_SYMBOL:
        return True
    if positions and SAME_SYMBOL_COOLDOWN_MIN > 0:
        newest = max(float(getattr(p, "time", 0) or 0) for p in positions)
        if newest and time_module.time() - newest < SAME_SYMBOL_COOLDOWN_MIN * 60:
            return True
    return False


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
#  THE ONLY STRATEGY: Stochastic(21,3,3) bias + Envelope(14) readiness + HTF/LTF Fair Value Gaps
# ===================================================================================================
TF_NAMES = ("D1", "H4", "H1", "M30", "M15")


def tf_const(mt5, name):
    return getattr(mt5, "TIMEFRAME_" + name)


def get_tf_rates(mt5, broker_symbol, tf_name):
    """Closed + forming bars for one timeframe. Asks for FETCH_BARS and steps down if the broker has less."""
    for count in (FETCH_BARS, 200, 120, 80):
        try:
            rates = mt5.copy_rates_from_pos(broker_symbol, tf_const(mt5, tf_name), 0, count)
        except Exception:
            rates = None
        if rates is not None and len(rates) >= 70:
            return unpack_candles(rates)
    return None


# ---- Indicators -------------------------------------------------------------------------------------
def _sma_series(vals, n):
    out = [None] * len(vals)
    for i in range(n - 1, len(vals)):
        w = vals[i - n + 1:i + 1]
        if None not in w:
            out[i] = sum(w) / n
    return out


def stochastic(highs, lows, closes, k=STOCH_K, d=STOCH_D, slowing=STOCH_SLOW):
    """MT5 Stochastic(k, d, slowing), Low/High, simple MA. Returns (main %K, signal %D) series, None-padded."""
    raw = [None] * len(closes)
    for i in range(k - 1, len(closes)):
        hh, ll = max(highs[i - k + 1:i + 1]), min(lows[i - k + 1:i + 1])
        raw[i] = 100.0 * (closes[i] - ll) / (hh - ll) if hh > ll else 50.0
    main = _sma_series(raw, slowing)
    return main, _sma_series(main, d)


def stoch_state(highs, lows, closes):
    """Direction bias from the last CLOSED bar (arrays here exclude the forming bar):
    Red (%D) above Green (%K) -> SELL, Green above Red -> BUY. Env(14) is applied on the %K series."""
    main, sig = stochastic(highs, lows, closes)
    ma = _sma_series(main, ENV_PERIOD)
    if main[-1] is None or sig[-1] is None or ma[-1] is None:
        return None
    m, s = main[-1], sig[-1]
    upper, lower = ma[-1] * (1 + ENV_DEVIATION_PCT / 100.0), ma[-1] * (1 - ENV_DEVIATION_PCT / 100.0)
    bias, strong = None, False
    if s > m + 1e-9:
        bias, strong = "SELL", (m >= upper and s >= upper)
    elif m > s + 1e-9:
        bias, strong = "BUY", (m <= lower and s <= lower)
    return {"bias": bias, "main": round(m, 2), "signal": round(s, 2), "env_upper": round(upper, 2), "env_lower": round(lower, 2),
            "readiness": "STRONG" if strong else "NORMAL"}


# ---- Fair Value Gaps ---------------------------------------------------------------------------------
def find_fvgs(times, opens, highs, lows, closes, direction, max_age=80):
    """Unmitigated 3-candle FVGs of `direction` (BUY = bullish, SELL = bearish), newest first.
    Arrays end with the still-forming bar; only closed bars form/mitigate zones."""
    last = len(closes) - 2
    zones = []
    for m in range(last - 1, max(1, last - max_age), -1):  # m = middle candle, m+1 must be closed
        if direction == "BUY" and lows[m + 1] > highs[m - 1]:
            lo, hi, ext = highs[m - 1], lows[m + 1], min(lows[m - 1:m + 2])
            if any(closes[x] < lo for x in range(m + 2, last + 1)):
                continue
        elif direction == "SELL" and highs[m + 1] < lows[m - 1]:
            lo, hi, ext = highs[m + 1], lows[m - 1], max(highs[m - 1:m + 2])
            if any(closes[x] > hi for x in range(m + 2, last + 1)):
                continue
        else:
            continue
        zones.append({"low": lo, "high": hi, "ext": ext, "t": times[m]})
    return zones


def _overlaps(a, b):
    return a["low"] <= b["high"] and a["high"] >= b["low"]


def _tp_candidates(data, direction, price):
    """HTF take-profit candidates, nearest first: opposing HTF FVG edge beyond price, then the HTF 24-bar extreme."""
    t, o, h, l, c = data
    if direction == "BUY":
        c1 = [z["low"] for z in find_fvgs(t, o, h, l, c, "SELL") if z["low"] > price] + [max(h[-25:-1])]
        return sorted(x for x in c1 if x > price)
    c1 = [z["high"] for z in find_fvgs(t, o, h, l, c, "BUY") if z["high"] < price] + [min(l[-25:-1])]
    return sorted((x for x in c1 if x < price), reverse=True)


# ---- Step 1: daily bias with CRT (Candle Range Theory), computed at 00:00 UTC (then every 4h for symbols with no D1 signal) --------
BIAS_RESCAN = "D1 daily at 00:00 UTC; symbols without a D1 signal re-scan on H4 CRT every 4 hours (00,04,08,12,16,20 UTC); H1-based bias re-scans hourly"


def _crt_d1(o, h, l, c, tf="D1"):
    """Candle Range Theory (C1 = range candle, C2 = last closed candle, C3 = current). Used on D1 first, then H4."""
    c1h, c1l = h[-3], l[-3]
    c2h, c2l, c2c = h[-2], l[-2], c[-2]
    c3h, c3l, c3c = h[-1], l[-1], c[-1]
    if c2l < c1l and c1l < c2c <= c1h:
        return {"bias": "BUY", "confidence": 88, "reason": f"{tf} CRT: last closed candle swept C1 low and closed back inside the range", "target": c1h}
    if c2h > c1h and c1l <= c2c < c1h:
        return {"bias": "SELL", "confidence": 88, "reason": f"{tf} CRT: last closed candle swept C1 high and closed back inside the range", "target": c1l}
    if c2c > c1h:
        return {"bias": "BUY", "confidence": 78, "reason": f"{tf} CRT: last closed candle closed above C1 high (breakout continuation)", "target": None}
    if c2c < c1l:
        return {"bias": "SELL", "confidence": 78, "reason": f"{tf} CRT: last closed candle closed below C1 low (breakout continuation)", "target": None}
    if c3l < c2l and c3c > c2l:
        return {"bias": "BUY", "confidence": 72, "reason": f"{tf} CRT: current candle swept the previous candle's low and is trading back above it", "target": c2h}
    if c3h > c2h and c3c < c2h:
        return {"bias": "SELL", "confidence": 72, "reason": f"{tf} CRT: current candle swept the previous candle's high and is trading back below it", "target": c2l}
    return None


def _crt_h1(o, h, l, c):
    """H1 fallback, only used when D1 gives no signal: liquidity sweep / range expansion on recent H1 candles."""
    ref_high, ref_low = max(h[-9:-1]), min(l[-9:-1])
    ph, pl, pc, po = h[-2], l[-2], c[-2], o[-2]
    bull = (pl < ref_low or l[-3] < ref_low) and pc > ref_low and pc >= po
    bear = (ph > ref_high or h[-3] > ref_high) and pc < ref_high and pc <= po
    net = c[-2] - c[-7]
    span = sum(h[-15:-1][i] - l[-15:-1][i] for i in range(14)) / 14.0
    if bull or (net > span * 0.6 and pc > po):
        return {"bias": "BUY", "confidence": 65, "reason": "D1 no signal; H1 CRT bullish liquidity sweep / range expansion"}
    if bear or (net < -span * 0.6 and pc < po):
        return {"bias": "SELL", "confidence": 65, "reason": "D1 no signal; H1 CRT bearish liquidity sweep / range expansion"}
    return {"bias": "NEUTRAL", "confidence": 50, "reason": "D1 no signal; inside H1 CRT range without clear directional sweep"}


def crt_daily_bias(mt5, sym):
    """Candle-science bias: D1 CRT first. If D1 gives no signal -> H4 CRT (same rules) for the next 4 hours. Last resort: H1 CRT."""
    d1 = get_tf_rates(mt5, sym, "D1")
    if d1 is not None:
        res = _crt_d1(d1[1], d1[2], d1[3], d1[4], "D1")
        if res:
            res["source"] = "D1"
            return res
    h4 = get_tf_rates(mt5, sym, "H4")
    if h4 is not None:
        res = _crt_d1(h4[1], h4[2], h4[3], h4[4], "H4")
        if res:
            res["source"] = "H4"
            res["reason"] = "D1 no signal; " + res["reason"]
            return res
    h1 = get_tf_rates(mt5, sym, "H1")
    if h1 is None:
        return {"bias": "NEUTRAL", "confidence": 0, "reason": "not enough D1/H4/H1 candles for CRT", "source": "none"}
    res = _crt_h1(h1[1], h1[2], h1[3], h1[4])
    res["source"] = "H1"
    return res


def ensure_daily_bias(mt5, state, force=False):
    """D1 bias is scanned once a day at 00:00 UTC. A symbol whose D1 gave no signal falls to H4 CRT and is RE-SCANNED
    every 4 hours (00,04,08,12,16,20 UTC) until the end of that day; a symbol on the H1 fallback is re-scanned every hour. Saves to state."""
    now = datetime.now(timezone.utc)
    day = f"{now:%Y-%m-%d}"
    slot = f"{day}-{now.hour // 4 * 4:02d}"
    store = state.setdefault("crt_bias", {})
    for base in BASE_SYMBOLS:
        sym = base + SYMBOL_SUFFIX
        cur = store.get(sym) or {}
        if not force:
            if cur.get("source") == "D1" and cur.get("day") == day:
                continue  # D1 signal holds all day
            if cur.get("source") == "H1":
                if cur.get("hour_slot") == f"{day}-{now.hour:02d}":
                    continue  # H1-based bias: re-scanned every hour
            elif cur.get("slot") == slot:
                continue  # already scanned in this 4-hour block
        try:
            mt5.symbol_select(sym, True)
            res = crt_daily_bias(mt5, sym)
            store[sym] = {"bias": res["bias"] or "NEUTRAL", "reason": res["reason"], "confidence": res.get("confidence"),
                          "target": res.get("target"), "source": res.get("source"), "slot": slot, "hour_slot": f"{day}-{now.hour:02d}", "day": day,
                          "scanned_utc": now.strftime("%Y-%m-%d %H:%M:%S")}
            log_event("INFO", "CRT_BIAS", f"{sym} bias {res['bias']} via {res.get('source')} (block {slot} UTC): {res['reason']}")
        except Exception as exc:
            log_event("WARN", "CRT_BIAS", f"{sym} bias error: {exc}")
    save_state(state)


def stored_day_bias(sym):
    return ((load_state().get("crt_bias") or {}).get(sym) or {}).get("bias")


# ---- Strategy chain evaluation ------------------------------------------------------------------------
def evaluate_chain(mt5, broker_symbol, chain, sym_info, cache, day_bias=None):
    """One timeframe chain. Returns (setup or None, report). tfs[0] = HTF (POI + TP), tfs[-1] = LTF (entry + SL).
    For the special 1D-4H-30M chain the H4 FVG must also sit inside the D1 POI and the M30 FVG inside the H4 FVG."""
    tfs = chain["tfs"]
    rep = {"chain": chain["name"], "risk_pct": chain["risk"], "bias": None, "reason": None}
    for tf in tfs:
        if tf not in cache:
            cache[tf] = get_tf_rates(mt5, broker_symbol, tf)
        if cache[tf] is None:
            rep["reason"] = f"not enough {tf} bars"
            return None, rep
    stoch_tf = tfs[0] if STOCH_TF_MODE != "LTF" else tfs[-1]
    t, o, h, l, c = cache[stoch_tf]
    st = stoch_state(h[:-1], l[:-1], c[:-1])
    if not st:
        rep["reason"] = f"not enough {stoch_tf} bars for Stoch/Env"
        return None, rep
    rep.update({"stoch_tf": stoch_tf, **st})
    bias = st["bias"]
    if bias is None:
        rep["reason"] = "Stochastic %K and %D equal - no bias"
        return None, rep
    rep["crt_day_bias"] = day_bias
    if day_bias is not None and bias != day_bias:
        rep["reason"] = f"Stoch bias {bias} conflicts with CRT daily bias {day_bias}"
        return None, rep

    t, o, h, l, c = cache[tfs[0]]
    price = c[-1]
    poi = next((z for z in find_fvgs(t, o, h, l, c, bias) if z["low"] <= price <= z["high"]), None)
    if not poi:
        rep["reason"] = f"no unmitigated {'bullish' if bias == 'BUY' else 'bearish'} {tfs[0]} FVG containing price"
        return None, rep
    rep["htf_poi"] = {"tf": tfs[0], "low": poi["low"], "high": poi["high"]}
    prev, zone = poi, poi
    for k, tf in enumerate(tfs[1:], 1):
        t2, o2, h2, l2, c2 = cache[tf]
        px, is_ltf = c2[-1], k == len(tfs) - 1
        zone = next((z for z in find_fvgs(t2, o2, h2, l2, c2, bias)
                     if _overlaps(z, prev) and (not is_ltf or z["low"] <= px <= z["high"])), None)
        if not zone and is_ltf and prev["low"] <= px <= prev["high"]:
            # Fallback: no LTF FVG, but the LTF Stoch follows the HTF direction with Env readiness (both lines beyond the band).
            lst = stoch_state(h2[:-1], l2[:-1], c2[:-1])
            if lst and lst["bias"] == bias and lst["readiness"] == "STRONG":
                ext = min(l2[-13:-1]) if bias == "BUY" else max(h2[-13:-1])  # extreme of the last 12 closed LTF candles
                zone = {"low": ext, "high": ext, "ext": ext, "t": f"stoch-{t2[-2]}"}
                rep["fallback"] = f"no {tf} FVG; {tf} Stoch {bias} with STRONG Env readiness"
        if not zone:
            rep["reason"] = f"no {tf} {'entry ' if is_ltf else ''}FVG {'with price inside, ' if is_ltf else ''}overlapping the {tfs[k - 1]} zone"
            return None, rep
        prev = zone
    ltf_zone = zone
    point = float(getattr(sym_info, "point", 0) or 0)
    buf = SLTP_BUFFER_POINTS * point
    sl = ltf_zone["ext"] - buf if bias == "BUY" else ltf_zone["ext"] + buf
    entry = cache[tfs[-1]][4][-1]
    risk = abs(entry - sl)
    if risk <= 0:
        rep["reason"] = "zero stop distance"
        return None, rep
    tp = next((x for x in _tp_candidates(cache[tfs[0]], bias, entry) if abs(x - entry) / risk >= MIN_RR), None)
    if tp is None:
        rep["reason"] = f"no {tfs[0]} take-profit target with reward:risk >= {MIN_RR}"
        return None, rep
    setup = {
        "action": bias, "entry": entry, "sl": sl, "tp": tp, "rr": round(abs(tp - entry) / risk, 2),
        "chain": chain["name"], "special": chain["special"], "risk_pct": chain["risk"], "readiness": st["readiness"],
        "htf_zone": rep["htf_poi"], "ltf_zone": {"tf": tfs[-1], "low": ltf_zone["low"], "high": ltf_zone["high"]}, "fallback": rep.get("fallback"),
        "key": f"{broker_symbol}|{bias}|{chain['name']}|{poi['t']}|{ltf_zone['t']}",
    }
    rep["setup"] = setup
    return setup, rep


def scan_symbol(mt5, broker_symbol, day_bias=None):
    """Runs the chains (special 1D-4H-30M first, then 1D-4H, 4H-30M, 1H-15M). First chain with a setup wins."""
    sym_info = mt5.symbol_info(broker_symbol)
    if not sym_info:
        return None, [{"reason": "symbol info unavailable"}]
    cache, reports = {}, []
    for chain in STRATEGY_CHAINS:
        try:
            setup, rep = evaluate_chain(mt5, broker_symbol, chain, sym_info, cache, day_bias)
        except Exception as exc:
            setup, rep = None, {"chain": chain["name"], "reason": f"error: {exc}"}
        reports.append(rep)
        if setup:
            return setup, reports
    return None, reports


# ---- Sizing & execution --------------------------------------------------------------------------------
def calc_volume_for_risk(mt5, sym_info, order_type, price, sl, risk_pct):
    """Lot size so a stop-out loses risk_pct of EQUITY. Rounds DOWN to the volume step, never up to the minimum lot:
    below volume_min -> (None, reason). Capped at volume_max. Returns (volume, detail) or (None, reason)."""
    acct = mt5.account_info()
    if not acct or float(acct.equity) <= 0:
        return None, "no account equity"
    equity = float(acct.equity)
    lpl = _loss_per_lot(sym_info, price, sl, mt5, order_type)  # live tick value/size from symbol_info
    if lpl <= 0:
        return None, "cannot compute loss per lot (missing tick value/size)"
    vmin, vmax = float(sym_info.volume_min), float(sym_info.volume_max)
    step = float(sym_info.volume_step) or vmin
    risk_money = equity * float(risk_pct) / 100.0
    vol = min(vmax, math.floor(risk_money / lpl / step + 1e-9) * step)
    if vol < vmin - 1e-12:
        return None, (f"calculated lot {round(risk_money / lpl, 4)} is below minimum {vmin} "
                      f"(min lot would risk {round(vmin * lpl / equity * 100, 2)}% of equity, target {risk_pct}%)")
    margin = mt5.order_calc_margin(order_type, sym_info.name, vol, price)
    free = float(acct.margin_free)
    while margin is not None and margin > free * 0.95:  # only ever shrinks the lot
        vol = math.floor((vol - step) / step + 1e-9) * step
        if vol < vmin - 1e-12:
            return None, "not enough free margin for the minimum lot"
        margin = mt5.order_calc_margin(order_type, sym_info.name, vol, price)
    vol = round(vol, 8)
    return vol, {"equity": equity, "risk_pct_target": risk_pct, "risk_pct_actual": round(vol * lpl / equity * 100.0, 2),
                 "volume": vol, "loss_per_lot": round(lpl, 4), "margin": margin}


def send_headway_mt5_trade(mt5, broker_symbol, action, sl, tp, comment="Railway EA", risk_pct=None, fixed_volume=None):
    """Sends a market order sized to risk_pct % of equity (entry -> SL distance). fixed_volume (connectivity tests only)
    bypasses sizing."""
    try:
        mt5.symbol_select(broker_symbol, True)
        sym_info = mt5.symbol_info(broker_symbol)
        tick = mt5.symbol_info_tick(broker_symbol)
        if not sym_info or not tick:
            return {"success": False, "error": "No live symbol/tick data found"}

        is_buy = action.upper() == "BUY"
        order_type = mt5.ORDER_TYPE_BUY if is_buy else mt5.ORDER_TYPE_SELL
        price = float(tick.ask) if is_buy else float(tick.bid)
        digits = sym_info.digits
        ok_sl, sl_reason = min_sl_check(sym_info, broker_symbol, price, sl)
        if not ok_sl:
            log_event("WARN", "SL_FILTER", f"{broker_symbol} trade rejected: {sl_reason}")
            return {"success": False, "error": f"stop too tight: {sl_reason}", "final": True}
        open_now = len(get_open_ea_positions(mt5))
        if MAX_OPEN_TRADES is not None and open_now >= MAX_OPEN_TRADES:
            log_event("WARN", "MAX_TRADES", f"{broker_symbol} trade skipped: {open_now} open trades, limit {MAX_OPEN_TRADES}")
            return {"success": False, "error": "max open trades reached"}

        if fixed_volume is not None:
            volume = float(fixed_volume)
        else:
            if risk_pct is None:
                return {"success": False, "error": "no risk_pct given"}
            volume, sizing = calc_volume_for_risk(mt5, sym_info, order_type, price, sl, float(risk_pct))
            if volume is None:
                log_event("WARN", "RISK_SIZING", f"{broker_symbol} trade skipped: {sizing}")
                return {"success": False, "error": f"risk sizing refused: {sizing}", "final": True}
            log_event("INFO", "RISK_SIZING", f"{broker_symbol} sized {volume} lots for {risk_pct}% risk", sizing)

        base_request = {
            "action": mt5.TRADE_ACTION_DEAL, "symbol": broker_symbol, "volume": volume, "type": order_type,
            "price": round(price, digits), "sl": round(float(sl), digits), "tp": round(float(tp), digits),
            "deviation": 30, "magic": MAGIC_NUMBER, "comment": comment[:31], "type_time": mt5.ORDER_TIME_GTC,
        }
        for filling in (mt5.ORDER_FILLING_IOC, mt5.ORDER_FILLING_FOK, mt5.ORDER_FILLING_RETURN):
            req = dict(base_request)
            req["type_filling"] = filling
            result = mt5.order_send(req)
            if result is None:
                continue
            if result.retcode == mt5.TRADE_RETCODE_DONE:
                return {"success": True, "order": result.order, "price": result.price, "volume": volume, "comment": result.comment}
            if result.retcode != 10030:
                return {"success": False, "retcode": result.retcode, "comment": result.comment}
        return {"success": False, "error": f"Order rejected by MT5: {mt5.last_error()}"}
    except Exception as e:
        log_event("ERROR", "EXECUTION", f"Trade send exception on {broker_symbol}: {e}")
        return {"success": False, "error": str(e)}


# ---- Scanner & scheduler -------------------------------------------------------------------------------
def background_scan_and_trade():
    """Scans every symbol with the Stoch/Env/FVG strategy and places trades (40% risk normal, 50% special)."""
    if not scan_lock.acquire(blocking=False):
        log_event("WARN", "SCAN", "Scan already in progress, skipping overlapping run.")
        return
    mt5 = None
    try:
        mt5 = connect_and_login()
        state = load_state()
        ensure_daily_bias(mt5, state)
        traded = state.setdefault("traded_setups", {})
        cutoff = time_module.time() - 14 * 86400
        for k in [k for k, v in traded.items() if v < cutoff]:
            traded.pop(k, None)
        for base_symbol in BASE_SYMBOLS:
            broker_symbol = f"{base_symbol}{SYMBOL_SUFFIX}"
            try:
                if not mt5.symbol_select(broker_symbol, True):
                    log_event("WARN", "SYMBOL", f"{broker_symbol} not found on broker.")
                    continue
                if has_open_position(mt5, broker_symbol):
                    continue
                setup, reports = scan_symbol(mt5, broker_symbol, (state.get('crt_bias', {}).get(broker_symbol) or {}).get('bias'))
                if not setup:
                    continue
                if setup["key"] in traded:
                    continue
                log_trade_to_console(
                    broker_symbol, setup["action"], setup["entry"], setup["sl"], setup["tp"],
                    f"Stoch(21,3,3)+Env(14)+FVG {setup['chain']} | risk {setup['risk_pct']}% | RR {setup['rr']} | "
                    f"readiness {setup['readiness']} | HTF {setup['htf_zone']} | LTF {setup['ltf_zone']}")
                res = send_headway_mt5_trade(
                    mt5, broker_symbol, setup["action"], setup["sl"], setup["tp"],
                    comment=f"STOCHFVG {setup['chain']} {int(setup['risk_pct'])}%", risk_pct=setup["risk_pct"])
                log_event("INFO", "EXECUTION", f"{broker_symbol} execution result", res)
                if res.get("success") or res.get("final"):
                    traded[setup["key"]] = time_module.time()
            except Exception as sym_err:
                log_event("ERROR", "SYMBOL_SCAN", f"Error scanning {broker_symbol}: {sym_err}")
        state["last_scan"] = datetime.now(timezone.utc).isoformat()
        save_state(state)
    except Exception as e:
        log_event("ERROR", "BRIDGE", f"Bridge/Scan connection failed: {e}", {"trace": traceback.format_exc()})
    finally:
        close_mt5(mt5)
        scan_lock.release()


def auto_scheduler_loop():
    """Every 5 minutes (inside the trading window): scan. Every 15 minutes: bar-count self-check."""
    time_module.sleep(35)
    while True:
        now = datetime.now(timezone.utc)
        time_module.sleep((300 - ((now.minute % 5) * 60 + now.second)) + 4)
        if not is_market_open():
            log_event("INFO", "SCHEDULER", "Outside trading window ({:%H:%M}-{:%H:%M} UTC Mon-Fri).".format(TRADE_START, TRADE_END))
            continue
        background_scan_and_trade()
        if datetime.now(timezone.utc).minute % 15 < 5:
            mt5 = None
            try:
                mt5 = connect_and_login()
                log_timeframe_check(mt5)
            except Exception as e:
                log_event("WARN", "TF_CHECK", f"Timeframe self-check failed: {e}")
            finally:
                close_mt5(mt5)








# ChartTactix timeframe pairing: Daily POI -> H1 entry, H4 POI -> M15 entry, H1 POI -> M5 entry.












# ---- ChartTactix extras: W/M formation, order flow, IRL->ERL bias, SMT models (bullish form; bearish = mirrored) ----


















# --- 5-MIN DISCOVERY LAB & 14-DAY SHADOW VALIDATOR (1:10 & 1:50 RR) ---








# --- LIVE EXECUTION OF PROMOTED STRATEGIES + LEARNING FROM LIVE RESULTS ---






# --- TIMEFRAME ROLES & SELF-CHECK ---
# What each chart timeframe is used for, and how many bars that job needs at minimum.
TIMEFRAME_ROLES = [
    ("D1",  "TIMEFRAME_D1",  120, "HTF: POI (FVG) + take profit for 1D-4H and 1D-4H-30M; Stoch(21,3,3)/Env(14) bias"),
    ("H4",  "TIMEFRAME_H4",  120, "1D-4H entry/SL; HTF for 4H-30M; middle zone of 1D-4H-30M"),
    ("H1",  "TIMEFRAME_H1",  120, "HTF for 1H-15M: POI (FVG) + take profit"),
    ("M30", "TIMEFRAME_M30", 120, "LTF entry/SL for 4H-30M and 1D-4H-30M"),
    ("M15", "TIMEFRAME_M15", 120, "LTF entry/SL for 1H-15M"),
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


# --- AUTH & FLASK ENDPOINTS ---
def is_authorized():
    """Validates API key passed via query string (?key=...) or X-API-Key header."""
    token = request.args.get("key") or request.headers.get("X-API-Key")
    return bool(API_SECRET) and token == API_SECRET








@app.route("/", methods=["GET"])
def status():
    return jsonify({
        "status": "Stoch(21,3,3)+Env(14)+FVG EA",
        "market_open": is_market_open(),
        "trading_hours": "none (24/5, always scanning)",
        "missing_env": MISSING_ENV,
        "utc_time": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
        "last_scan": load_state().get("last_scan"),
        "chains": [{"name": c["name"], "risk_pct": c["risk"]} for c in STRATEGY_CHAINS],
    }), 200


@app.route("/risk-config", methods=["GET"])
@app.route("/strategy-config", methods=["GET"])
def strategy_config():
    if not is_authorized():
        return jsonify({"error": "Unauthorized"}), 401
    return jsonify({
        "RISK_NORMAL_PCT": RISK_NORMAL_PCT, "RISK_SPECIAL_PCT": RISK_SPECIAL_PCT, "ENV_DEVIATION_PCT": ENV_DEVIATION_PCT,
        "STOCH_TF": STOCH_TF_MODE, "MIN_RR": MIN_RR, "stoch": [STOCH_K, STOCH_D, STOCH_SLOW], "env_period": ENV_PERIOD,
        "chains": STRATEGY_CHAINS, "MAX_OPEN_TRADES": MAX_OPEN_TRADES, "MAX_TRADES_PER_SYMBOL": MAX_TRADES_PER_SYMBOL,
        "SAME_SYMBOL_COOLDOWN_MIN": SAME_SYMBOL_COOLDOWN_MIN, "MIN_SL_POINTS": MIN_SL_POINTS,
        "BIAS_SCHEDULE": BIAS_RESCAN, "crt_bias": load_state().get("crt_bias", {}),
    }), 200


@app.route("/crt-bias-scan", methods=["GET"])
@app.route("/force-crt-scan", methods=["GET"])
def crt_bias_scan():
    """Forces a CRT daily-bias scan now and stamps it as today's 00:00 UTC bias (trading then uses it). ?force=0 only shows."""
    if not is_authorized():
        return jsonify({"error": "Unauthorized"}), 401
    mt5 = None
    try:
        if request.args.get("force", "1") != "0":
            mt5 = connect_and_login()
            ensure_daily_bias(mt5, load_state(), force=True)
        return jsonify({"BIAS_SCHEDULE": BIAS_RESCAN, "crt_bias": load_state().get("crt_bias", {})}), 200
    except Exception as exc:
        return jsonify({"error": str(exc)}), 200
    finally:
        close_mt5(mt5)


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
            "reason": "Outside trading hours ({:%H:%M}-{:%H:%M} UTC Mon-Fri)".format(TRADE_START, TRADE_END)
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


@app.route("/debug/mt5", methods=["GET"])
def debug_mt5():
    """Terminal diagnostics: wine processes and the tail of the terminal logs."""
    if not is_authorized():
        return jsonify({"error": "Unauthorized"}), 401
    import glob
    import subprocess
    info = {}
    try:
        out = subprocess.run(["ps", "-eo", "pid,etime,args"], capture_output=True, text=True, timeout=10).stdout
        info["processes"] = [l.strip() for l in out.splitlines() if "terminal64" in l or "python.exe" in l or "Xvfb" in l]
    except Exception as e:
        info["processes_error"] = str(e)
    base = "/root/.wine/drive_c/Program Files/MetaTrader 5"
    logs = {}
    for pattern in ("logs/*.log", "MQL5/Logs/*.log", "Logs/*.log"):
        for path in sorted(glob.glob(os.path.join(base, pattern)))[-3:]:
            try:
                with open(path, "rb") as f:
                    data = f.read()[-6000:]
                text = data.decode("utf-16", "ignore") if data[:2] in (b"\xff\xfe", b"\xfe\xff") else data.decode("utf-8", "ignore")
                logs[path.replace(base + "/", "")] = text.splitlines()[-40:]
            except Exception as e:
                logs[path] = [f"read error: {e}"]
    info["logs"] = logs
    try:
        with open("/tmp/mt5_terminal.log", "r", errors="ignore") as f:
            info["wine_terminal_output"] = f.read().splitlines()[-40:]
    except Exception:
        info["wine_terminal_output"] = []
    return jsonify(info), 200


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


@app.route("/screenshot", methods=["GET"])
@app.route("/debug/screen.png", methods=["GET"])
def debug_screen():
    """Screenshot of the virtual display (MT5 terminal). Open: /screenshot?key=API_SECRET"""
    if not is_authorized():
        return jsonify({"error": "Unauthorized"}), 401
    data, errors = _grab_screen_png()
    if data is None:
        return jsonify({"error": "screenshot failed", "display": os.environ.get("DISPLAY", ":99"), "details": errors}), 500
    return app.response_class(data, mimetype="image/png", headers={"Cache-Control": "no-store"})


@app.route("/All-screenshot", methods=["GET"])
@app.route("/all-screenshot", methods=["GET"])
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
            deals = mt5.history_deals_get(now - timedelta(days=7), now) or []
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
                    scan_rows.append({"symbol": sym, "chain": r.get("chain"), "bias": r.get("bias"), "crt_day": r.get("crt_day_bias"), "readiness": r.get("readiness"),
                                      "%K": r.get("main"), "%D": r.get("signal"), "result": "SETUP READY" if r.get("setup") else r.get("reason")})
            except Exception as exc:
                scan_rows.append({"symbol": sym, "result": f"error: {exc}"})
        sections.append(("Strategy scan (dry run)", table(scan_rows, ["symbol", "chain", "bias", "crt_day", "readiness", "%K", "%D", "result"])))
        try:
            tf = check_all_timeframes(mt5)
            trows = [{"symbol": s_, **{k: f"{v.get('bars')}/{v.get('needed')}" for k, v in d.items() if isinstance(v, dict)}} for s_, d in tf.items()]
            sections.append(("Timeframe bars (D1,H4,H1,M30,M15)", table(trows, ["symbol", "D1", "H4", "H1", "M30", "M15"])))
        except Exception as exc:
            sections.append(("Timeframes", f"<p class=m>error: {_h.escape(str(exc))}</p>"))
    except Exception as exc:
        sections.append(("MT5 connection", f"<p class=m>error: {_h.escape(str(exc))}</p>"))
    finally:
        close_mt5(mt5)
    cfg = {"RISK_NORMAL_PCT": RISK_NORMAL_PCT, "RISK_SPECIAL_PCT": RISK_SPECIAL_PCT, "ENV_DEVIATION_PCT": ENV_DEVIATION_PCT,
           "STOCH_TF": STOCH_TF_MODE, "MIN_RR": MIN_RR, "MAX_OPEN_TRADES": MAX_OPEN_TRADES,
           "MAX_TRADES_PER_SYMBOL": MAX_TRADES_PER_SYMBOL, "COOLDOWN_MIN": SAME_SYMBOL_COOLDOWN_MIN, "last_scan": load_state().get("last_scan")}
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


@app.route("/test-rpyc", methods=["GET"])
def test_rpyc_bridge():
    if not is_authorized():
        return jsonify({"error": "Unauthorized"}), 401
    info = {}
    try:
        import rpyc
        info["linux_rpyc_version"] = getattr(rpyc, "__version__", "unknown")
    except Exception as e:
        info["linux_rpyc_error"] = str(e)

    try:
        conn = rpyc.classic.connect("127.0.0.1", 18812)
        wine_rpyc_ver = conn.modules.rpyc.__version__
        wine_mt5_ok = bool(conn.modules.MetaTrader5)
        conn.close()
        info["connect_ok"] = True
        info["wine_rpyc_version"] = wine_rpyc_ver
        info["wine_mt5_imported"] = wine_mt5_ok
    except Exception as e:
        info["connect_ok"] = False
        info["connect_error"] = str(e)
        info["trace"] = traceback.format_exc()

    return jsonify(info), 200


@app.route("/test-mt5-ipc", methods=["GET"])
def test_mt5_ipc():
    if not is_authorized():
        return jsonify({"error": "Unauthorized"}), 401
    mt5 = None
    try:
        mt5 = get_mt5()
        init_ok = mt5.initialize(timeout=30000)
        err = mt5.last_error()
        term = _plain(mt5.terminal_info()) if init_ok and mt5.terminal_info() else None
        acc = _plain(mt5.account_info()) if init_ok and mt5.account_info() else None
        return jsonify({
            "init_ok": init_ok,
            "last_error": err,
            "terminal_info": term,
            "account_info": acc
        }), 200
    except Exception as e:
        return jsonify({
            "success": False,
            "error": str(e),
            "trace": traceback.format_exc()
        }), 200
    finally:
        close_mt5(mt5)


@app.route("/test-mt5-diag", methods=["GET"])
def test_mt5_diag():
    if not is_authorized():
        return jsonify({"error": "Unauthorized"}), 401
    import subprocess
    mt5 = None
    out = {}
    try:
        out["ps"] = subprocess.getoutput("ps -ef")
        if os.path.exists("/tmp/mt5_stdout.log"):
            with open("/tmp/mt5_stdout.log", "r", errors="replace") as f:
                out["mt5_stdout_log"] = f.read()[-2000:]
        mt5 = get_mt5()
        ok_path = mt5.initialize(path=MT5_PATH, timeout=30000)
        out["init_with_path"] = ok_path
        out["err_after_path"] = mt5.last_error()
        if ok_path and mt5.terminal_info():
            out["terminal_info"] = _plain(mt5.terminal_info())
    except Exception as e:
        out["error"] = str(e)
        out["trace"] = traceback.format_exc()
    finally:
        close_mt5(mt5)
    return jsonify(out), 200


@app.route("/test-mt5-init", methods=["GET"])
def test_mt5_init():
    if not is_authorized():
        return jsonify({"error": "Unauthorized"}), 401
    mt5 = None
    res = {}
    try:
        mt5 = get_mt5()
        ok1 = mt5.initialize(path=MT5_PATH, portable=True, timeout=30000)
        res["init_portable_true"] = {"ok": ok1, "err": mt5.last_error()}
        if not ok1:
            ok2 = mt5.initialize(
                path=MT5_PATH,
                login=ACCOUNT_ID,
                password=PASSWORD,
                server=SERVER,
                portable=True,
                timeout=30000
            )
            res["init_with_creds"] = {"ok": ok2, "err": mt5.last_error()}

        log_dir = "/root/.wine/drive_c/Program Files/MetaTrader 5/logs"
        if os.path.isdir(log_dir):
            files = sorted(os.listdir(log_dir))
            if files:
                latest = os.path.join(log_dir, files[-1])
                with open(latest, "r", errors="replace") as f:
                    res["mt5_terminal_log_tail"] = f.read()[-1500:]
    except Exception as e:
        res["error"] = str(e)
        res["trace"] = traceback.format_exc()
    finally:
        close_mt5(mt5)
    return jsonify(res), 200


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
