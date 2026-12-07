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
TRADE_END = time(int(_env_float("TRADE_END_HOUR", 22)), 0)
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


# --- Railway variables for risk (all optional; defaults shown) ---
# MAX_TOTAL_RISK_PCT=35        highest summed risk of ALL open trades (normal setups)
# MAX_TOTAL_RISK_HIGH_PCT=40   highest summed risk of ALL open trades for setups with quality >= QUALITY_HIGH
# MIN_RISK_PER_TRADE_PCT=1 / MAX_RISK_PER_TRADE_PCT=2   per-trade risk range in NORMAL mode (picked from setup quality + market movement)
# HIGH_MIN_RISK_PER_TRADE_PCT=2 / HIGH_MAX_RISK_PER_TRADE_PCT=10   per-trade range after the weekly win-rate gate unlocks HIGH mode
# WEEKLY_WIN_RATE_TARGET=80, WEEKLY_MIN_TRADES=10   the weekly gate
# MAX_OPEN_TRADES=unlimited    max simultaneous EA trades (number, or empty/inf = no limit)
# MAX_TRADES_PER_SYMBOL=unlimited   max simultaneous EA trades on one symbol
# SAME_SYMBOL_COOLDOWN_MIN=30      minutes to wait before another trade on the same symbol
PEAK_RISK_MIN_PCT = _env_first(("MAX_TOTAL_RISK_PCT", "PEAK_RISK_MIN_PCT"), 35)
PEAK_RISK_MAX_PCT = _env_first(("MAX_TOTAL_RISK_HIGH_PCT", "PEAK_RISK_MAX_PCT"), 40)
MAX_OPEN_TRADES = _env_limit("MAX_OPEN_TRADES")
MAX_TRADES_PER_SYMBOL = _env_limit("MAX_TRADES_PER_SYMBOL")  # None = unlimited
SAME_SYMBOL_COOLDOWN_MIN = _env_float("SAME_SYMBOL_COOLDOWN_MIN", 30)  # min minutes between new trades on one symbol (stops duplicate stacking of one setup)
MIN_STRATEGY_WIN_RATE = _env_float("MIN_STRATEGY_WIN_RATE", 90)
# Quality tiers (any time of day): >= HIGH -> total open risk up to PEAK_RISK_MAX_PCT (40),
# >= MIN (but < HIGH) -> up to PEAK_RISK_MIN_PCT (35), below MIN -> no trade.
QUALITY_HIGH = _env_float("QUALITY_HIGH", 90)
QUALITY_MIN = _env_float("QUALITY_MIN", 70)
# TEMPORARY live test: set TEST_ALL_HOURS=1 to trade 24/7 (incl. weekends). Remove the variable to restore the 06-22 UTC Mon-Fri window.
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


# --- PERSISTENT STATE FOR DISCOVERY LAB & TRADE GUARDIAN ---
def default_state():
    return {
        "discovered_strategies": {},
        "shadow_predictions": [],
        "guardian_memory": {},
        "last_5m_scan": None
    }


def is_market_open():
    """Checks if current UTC time is inside the trading window (default Mon-Fri 06:00-22:00 UTC)."""
    if TEST_ALL_HOURS:
        return True
    now = datetime.now(timezone.utc)
    if now.weekday() in (5, 6):
        return False
    return TRADE_START <= now.time() < TRADE_END


DEFAULT_QUALITY = 75.0  # used for trades with no quality score (re-entries, force test)


def total_risk_cap_pct(quality=None):
    """Max summed risk of ALL open EA trades (any time of day): 40% if quality >= 90, 35% if 70-90, 0 below 70."""
    q = DEFAULT_QUALITY if quality is None else float(quality)
    if q >= QUALITY_HIGH:
        return PEAK_RISK_MAX_PCT
    if q >= QUALITY_MIN:
        return PEAK_RISK_MIN_PCT
    return 0.0


def current_risk_pct(quality=None):
    """Target risk for one new trade = the tier cap; send_headway_mt5_trade trims it to what is left under the cap."""
    return total_risk_cap_pct(quality)


def smc_quality(state, symbol, action, crt_bias, entry, sl, tp, model="", wm=False):
    """0-100 quality of an SMC setup: base 60 + up to 15 for reward:risk beyond 2 + 15 if CRT bias agrees.
    Once the symbol has >= 5 closed live SMC trades the score is averaged with its live win rate (continuous learning)."""
    risk = abs(float(entry) - float(sl)) or 1e-9
    rr = abs(float(tp) - float(entry)) / risk
    score = 60.0 + min(15.0, max(0.0, (rr - 2.0) * 5.0)) + (15.0 if crt_bias == action else 0.0)
    st = state.get("smc_stats", {}).get(symbol + ("|CT" if model == "CT" else ""))
    if st and st["wins"] + st["losses"] >= 5:
        live = st["wins"] / (st["wins"] + st["losses"]) * 100.0
        score = 0.5 * score + 0.5 * live
    if model == "CT":
        # ChartTactix tiers: no W/M shape -> still trades but capped at the 35% tier; W/M + quality >= 90 -> 40% tier
        if wm:
            score = max(score, 70.0) + 10.0 if score < QUALITY_HIGH else score
        else:
            score = min(max(score, QUALITY_MIN), QUALITY_HIGH - 0.1)
    return round(score, 1)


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


NORMAL_MIN_RISK_PCT = _env_first(("MIN_RISK_PER_TRADE_PCT", "NORMAL_MIN_RISK_PCT"), 1)
NORMAL_MAX_RISK_PCT = max(NORMAL_MIN_RISK_PCT, _env_first(("MAX_RISK_PER_TRADE_PCT", "NORMAL_MAX_RISK_PCT"), 2))
HIGH_MIN_RISK_PCT = _env_float("HIGH_MIN_RISK_PER_TRADE_PCT", 2)
HIGH_MAX_RISK_PCT = max(HIGH_MIN_RISK_PCT, _env_float("HIGH_MAX_RISK_PER_TRADE_PCT", 10))
WEEKLY_WIN_RATE_TARGET = _env_float("WEEKLY_WIN_RATE_TARGET", 80)  # % of closed trades in the last 7 days that must win
WEEKLY_MIN_TRADES = int(_env_float("WEEKLY_MIN_TRADES", 10))       # sample needed before high-risk can unlock
_weekly_cache = {"t": 0.0, "v": None}


def weekly_performance(mt5, max_age=300):
    """Closed-trade stats of this EA over the last 7 days (cached 5 min)."""
    if _weekly_cache["v"] is not None and time_module.time() - _weekly_cache["t"] < max_age:
        return _weekly_cache["v"]
    now = datetime.now(timezone.utc)
    wins = losses = 0
    gross_win = gross_loss = 0.0
    try:
        deals = mt5.history_deals_get(int((now - timedelta(days=7)).timestamp()), int((now + timedelta(days=1)).timestamp())) or []
        for d in deals:
            if d.magic != MAGIC_NUMBER or d.entry != mt5.DEAL_ENTRY_OUT:
                continue
            p = float(d.profit) + float(getattr(d, "commission", 0) or 0) + float(getattr(d, "swap", 0) or 0)
            if p > 0:
                wins += 1
                gross_win += p
            else:
                losses += 1
                gross_loss += -p
    except Exception as e:
        log_event("WARN", "RISK_MODE", f"Could not read weekly deal history: {e}")
    n = wins + losses
    win_rate = round(wins / n * 100.0, 1) if n else 0.0
    net = round(gross_win - gross_loss, 2)
    high = n >= WEEKLY_MIN_TRADES and win_rate >= WEEKLY_WIN_RATE_TARGET and net > 0
    perf = {
        "mode": "HIGH" if high else "NORMAL",
        "trades_7d": n, "wins": wins, "losses": losses, "win_rate_pct": win_rate,
        "net_profit_7d": net,
        "profit_factor": round(gross_win / gross_loss, 2) if gross_loss > 0 else None,
        "rule": f"HIGH mode (per-trade {HIGH_MIN_RISK_PCT}-{HIGH_MAX_RISK_PCT}%) unlocks when last-7-day win rate >= {WEEKLY_WIN_RATE_TARGET}% over >= {WEEKLY_MIN_TRADES} closed trades with net profit > 0; otherwise NORMAL ({NORMAL_MIN_RISK_PCT}-{NORMAL_MAX_RISK_PCT}% per trade). Total open risk cap {PEAK_RISK_MIN_PCT}% ({PEAK_RISK_MAX_PCT}% for quality >= {QUALITY_HIGH}).",
    }
    if _weekly_cache["v"] is not None and _weekly_cache["v"]["mode"] != perf["mode"]:
        log_event("WARN", "RISK_MODE", f"Risk mode changed {_weekly_cache['v']['mode']} -> {perf['mode']}", perf)
    _weekly_cache.update(t=time_module.time(), v=perf)
    return perf


def dynamic_risk_pct(mt5, broker_symbol, quality=None, lo=None, hi=None):
    """Per-trade risk % of equity inside [lo, hi] (defaults: the NORMAL range). Higher setup quality and a cleaner,
    more trending market (M15 efficiency ratio) push it toward hi; choppy markets toward lo."""
    lo = NORMAL_MIN_RISK_PCT if lo is None else lo
    hi = NORMAL_MAX_RISK_PCT if hi is None else hi
    q = DEFAULT_QUALITY if quality is None else float(quality)
    q_score = (min(max(q, 70.0), 100.0) - 70.0) / 30.0  # 0..1
    er = 0.5
    try:
        rates = mt5.copy_rates_from_pos(broker_symbol, mt5.TIMEFRAME_M15, 0, 22)
        if rates is not None and len(rates) >= 15:
            closes = [float(r[4]) for r in rates][:-1]
            path = sum(abs(closes[i] - closes[i - 1]) for i in range(1, len(closes)))
            er = abs(closes[-1] - closes[0]) / path if path > 0 else 0.0
    except Exception:
        pass
    score = 0.5 * q_score + 0.5 * min(max(er, 0.0), 1.0)
    return round(lo + score * (hi - lo), 2)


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


def open_risk_pct(mt5, equity):
    """Summed risk (% of equity) of this EA's open positions, measured to their stop loss."""
    total = 0.0
    for pos in get_open_ea_positions(mt5):
        if not pos.sl:
            continue
        info = mt5.symbol_info(pos.symbol)
        if info:
            total += _loss_per_lot(info, pos.price_open, pos.sl) * float(pos.volume)
    return (total / equity * 100.0) if equity > 0 else 0.0


def calc_volume_for_risk(mt5, sym_info, order_type, price, sl, risk_pct):
    """Lot size so a stop-out loses ~risk_pct of equity. Returns (volume, detail) or (None, reason)."""
    acct = mt5.account_info()
    if not acct or float(acct.equity) <= 0:
        return None, "no account equity"
    equity = float(acct.equity)
    lpl = _loss_per_lot(sym_info, price, sl, mt5, order_type)
    if lpl <= 0:
        return None, "cannot compute loss per lot"
    vmin = float(sym_info.volume_min)
    vmax = float(sym_info.volume_max)
    step = float(sym_info.volume_step) or vmin
    max_risk = equity * risk_pct / 100.0  # risk budget for this trade (mode-dependent, set by the caller)
    # always round DOWN to the volume step; never clamp up to the minimum lot
    vol = min(vmax, math.floor(max_risk / lpl / step + 1e-9) * step)
    if vol < vmin - 1e-12:
        return None, (f"calculated lot {round(max_risk / lpl, 4)} is below minimum {vmin} "
                      f"(min lot would risk {round(vmin * lpl / equity * 100, 2)}% of equity, budget {risk_pct}%)")
    margin = mt5.order_calc_margin(order_type, sym_info.name, vol, price)
    free = float(acct.margin_free)
    while margin is not None and margin > free * 0.95:
        vol = math.floor((vol - step) / step + 1e-9) * step
        if vol < vmin - 1e-12:
            return None, "not enough free margin for the minimum lot"
        margin = mt5.order_calc_margin(order_type, sym_info.name, vol, price)
    vol = round(vol, 8)
    if vol * lpl > max_risk * 1.0001:
        return None, "sized volume would exceed the risk budget"
    return vol, {
        "equity": equity,
        "risk_pct_target": risk_pct,
        "risk_pct_actual": round(vol * lpl / equity * 100.0, 2),
        "loss_per_lot": round(lpl, 4),
        "volume": vol,
        "margin": margin,
        "open_risk_pct": round(open_risk_pct(mt5, equity), 2),
    }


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
def send_headway_mt5_trade(mt5, broker_symbol, action, sl, tp, comment="Railway SMC EA", risk_pct=None, quality=None):
    """Sends a market order. risk_pct sizes the lot to that % of equity; None keeps the minimum lot."""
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
            return {"success": False, "error": f"stop too tight: {sl_reason}"}
        volume = float(sym_info.volume_min)
        sizing = None
        perf = weekly_performance(mt5)
        if perf["mode"] == "HIGH":
            lo_pt, hi_pt = HIGH_MIN_RISK_PCT, HIGH_MAX_RISK_PCT
        else:
            lo_pt, hi_pt = NORMAL_MIN_RISK_PCT, NORMAL_MAX_RISK_PCT
        risk_pct = dynamic_risk_pct(mt5, broker_symbol, quality, lo_pt, hi_pt)
        open_now = len(get_open_ea_positions(mt5))
        if MAX_OPEN_TRADES is not None and open_now >= MAX_OPEN_TRADES:
            log_event("WARN", "MAX_TRADES", f"{broker_symbol} trade skipped: {open_now} open trades, limit {MAX_OPEN_TRADES}")
            return {"success": False, "error": "max open trades reached"}
        if risk_pct is not None:
            acct = mt5.account_info()
            equity = float(acct.equity) if acct else 0.0
            remaining = total_risk_cap_pct(quality) - open_risk_pct(mt5, equity)
            risk_pct = min(float(risk_pct), remaining)
            if total_risk_cap_pct(quality) <= 0:
                log_event("INFO", "QUALITY", f"{broker_symbol} trade skipped: quality {quality} below {QUALITY_MIN}")
                return {"success": False, "error": "quality below minimum"}
            if risk_pct < lo_pt:
                log_event("WARN", "RISK_CAP", f"{broker_symbol} trade skipped: open trades already use the {total_risk_cap_pct(quality)}% total risk cap")
                return {"success": False, "error": "total open risk cap reached"}
            vol, sizing = calc_volume_for_risk(mt5, sym_info, order_type, price, sl, float(risk_pct))
            if vol is None:
                log_event("WARN", "RISK_SIZING", f"{broker_symbol} trade skipped: {sizing}")
                return {"success": False, "error": f"risk sizing refused: {sizing}"}
            if sizing["open_risk_pct"] + sizing["risk_pct_actual"] > total_risk_cap_pct(quality) + 0.5:
                log_event("WARN", "RISK_CAP", f"{broker_symbol} trade skipped: open risk {sizing['open_risk_pct']}% + new {sizing['risk_pct_actual']}% exceeds cap {total_risk_cap_pct(quality)}%")
                return {"success": False, "error": "total open risk cap reached"}
            volume = vol
            log_event("INFO", "RISK_SIZING", f"{broker_symbol} sized {volume} lots ({perf['mode']} mode, {risk_pct}% target)", sizing)

        base_request = {
            "action": mt5.TRADE_ACTION_DEAL,
            "symbol": broker_symbol,
            "volume": volume,
            "type": order_type,
            "price": round(price, digits),
            "sl": round(float(sl), digits),
            "tp": round(float(tp), digits),
            "deviation": 30,
            "magic": MAGIC_NUMBER,
            "comment": comment[:31],
            "type_time": mt5.ORDER_TIME_GTC,
        }

        for filling in (mt5.ORDER_FILLING_IOC, mt5.ORDER_FILLING_FOK, mt5.ORDER_FILLING_RETURN):
            req = dict(base_request)
            req["type_filling"] = filling
            result = mt5.order_send(req)

            if result is None:
                continue
            if result.retcode == mt5.TRADE_RETCODE_DONE:
                return {
                    "success": True,
                    "order": result.order,
                    "price": result.price,
                    "comment": result.comment
                }
            if result.retcode != 10030:
                return {
                    "success": False,
                    "retcode": result.retcode,
                    "comment": result.comment
                }

        return {"success": False, "error": f"Order rejected by MT5: {mt5.last_error()}"}
    except Exception as e:
        log_event("ERROR", "EXECUTION", f"Trade send exception on {broker_symbol}: {e}")
        return {"success": False, "error": str(e)}


def modify_position_sl_tp(mt5, position, new_sl, new_tp):
    """Updates SL/TP on an open MT5 position."""
    try:
        sym_info = mt5.symbol_info(position.symbol)
        digits = sym_info.digits if sym_info else 5
        req = {
            "action": mt5.TRADE_ACTION_SLTP,
            "symbol": position.symbol,
            "position": position.ticket,
            "sl": round(float(new_sl), digits),
            "tp": round(float(new_tp), digits),
            "magic": MAGIC_NUMBER
        }
        result = mt5.order_send(req)
        if result and result.retcode == mt5.TRADE_RETCODE_DONE:
            return True
        log_event("WARN", "MODIFICATION", f"Failed modifying ticket {position.ticket}", {
            "retcode": getattr(result, "retcode", None),
            "last_error": str(mt5.last_error())
        })
        return False
    except Exception as e:
        log_event("ERROR", "MODIFICATION", f"Exception modifying position {position.ticket}: {e}")
        return False


# --- CRT DAILY BIAS, HTF POI TARGETING & TIGHT LTF ENTRY ---
def unpack_candles(rates):
    """Extracts OHLC arrays from MT5 rate tuples (index: 1=open, 2=high, 3=low, 4=close)."""
    opens = [float(c[1]) for c in rates]
    highs = [float(c[2]) for c in rates]
    lows = [float(c[3]) for c in rates]
    closes = [float(c[4]) for c in rates]
    times = [int(c[0]) for c in rates]
    return times, opens, highs, lows, closes


def detect_h1_crt_bias(mt5, broker_symbol):
    """
    H1 fallback bias, used only when the daily candles give no clear signal:
    - Looks at recent H1 candle ranges and liquidity sweeps + range expansion direction.
    """
    h1_rates = mt5.copy_rates_from_pos(broker_symbol, mt5.TIMEFRAME_H1, 0, 36)
    if h1_rates is None or len(h1_rates) < 12:
        return {"bias": "NEUTRAL", "reason": "Insufficient H1 candles for CRT", "confidence": 0}

    _, opens, highs, lows, closes = unpack_candles(h1_rates)

    ref_high = max(highs[-9:-1])
    ref_low = min(lows[-9:-1])
    prev_h = highs[-2]
    prev_l = lows[-2]
    prev_c = closes[-2]
    prev_o = opens[-2]

    bullish_crt_sweep = (prev_l < ref_low or lows[-3] < ref_low) and prev_c > ref_low and prev_c >= prev_o
    bearish_crt_sweep = (prev_h > ref_high or highs[-3] > ref_high) and prev_c < ref_high and prev_c <= prev_o

    net_move = closes[-2] - closes[-7]
    avg_h1_span = sum(highs[-15:-1][i] - lows[-15:-1][i] for i in range(14)) / 14.0

    if bullish_crt_sweep or (net_move > avg_h1_span * 0.6 and prev_c > prev_o):
        return {
            "bias": "BUY",
            "reason": "H1 CRT bullish liquidity sweep / range expansion",
            "confidence": 85 if bullish_crt_sweep else 75
        }

    if bearish_crt_sweep or (net_move < -avg_h1_span * 0.6 and prev_c < prev_o):
        return {
            "bias": "SELL",
            "reason": "H1 CRT bearish liquidity sweep / range expansion",
            "confidence": 85 if bearish_crt_sweep else 75
        }

    return {"bias": "NEUTRAL", "reason": "Inside H1 CRT range without clear directional sweep", "confidence": 50}


def detect_daily_crt_bias(mt5, broker_symbol):
    """
    Daily Candle Range Theory bias from D1 candles (C1 = range candle, C2 = last closed day, C3 = today).
    - C2 swept C1's low and closed back inside C1's range -> BUY (false breakdown, targets C1 high).
    - C2 swept C1's high and closed back inside C1's range -> SELL.
    - C2 closed beyond C1's high/low (a real breakout close) -> continuation BUY / SELL.
    - Otherwise today (C3) sweeping C2's low and trading back above it -> BUY, sweeping C2's high and back below -> SELL.
    Returns None when the daily candles give no clear signal.
    """
    rates = mt5.copy_rates_from_pos(broker_symbol, mt5.TIMEFRAME_D1, 0, 6)
    if rates is None or len(rates) < 4:
        return None
    _, o, h, l, c = unpack_candles(rates)
    c1h, c1l = h[-3], l[-3]
    c2h, c2l, c2c, c2o = h[-2], l[-2], c[-2], o[-2]
    c3h, c3l, c3c = h[-1], l[-1], c[-1]

    if c2l < c1l and c1l < c2c <= c1h:
        return {"bias": "BUY", "confidence": 88, "reason": "D1 CRT: yesterday swept C1 low and closed back inside the range", "target": c1h}
    if c2h > c1h and c1l <= c2c < c1h:
        return {"bias": "SELL", "confidence": 88, "reason": "D1 CRT: yesterday swept C1 high and closed back inside the range", "target": c1l}
    if c2c > c1h:
        return {"bias": "BUY", "confidence": 78, "reason": "D1 CRT: yesterday closed above C1 high (breakout continuation)", "target": None}
    if c2c < c1l:
        return {"bias": "SELL", "confidence": 78, "reason": "D1 CRT: yesterday closed below C1 low (breakout continuation)", "target": None}
    if c3l < c2l and c3c > c2l:
        return {"bias": "BUY", "confidence": 72, "reason": "D1 CRT: today swept yesterday's low and is trading back above it", "target": c2h}
    if c3h > c2h and c3c < c2h:
        return {"bias": "SELL", "confidence": 72, "reason": "D1 CRT: today swept yesterday's high and is trading back below it", "target": c2l}
    return None


def detect_crt_daily_bias(mt5, broker_symbol):
    """Daily bias: D1 Candle Range Theory first, H1 structure only as a fallback."""
    try:
        daily = detect_daily_crt_bias(mt5, broker_symbol)
    except Exception as e:
        log_event("WARN", "CRT_BIAS", f"{broker_symbol} daily bias failed, using H1 fallback: {e}")
        daily = None
    if daily:
        return daily
    h1 = detect_h1_crt_bias(mt5, broker_symbol)
    h1["reason"] = "D1 inside/no signal; " + h1["reason"]
    h1["confidence"] = min(h1.get("confidence", 50), 65)
    return h1


# ChartTactix timeframe pairing: Daily POI -> H1 entry, H4 POI -> M15 entry, H1 POI -> M5 entry.
CT_TF_PAIRS = [("D1", "H1"), ("H4", "M15"), ("H1", "M5")]


def _tf_const(mt5, name):
    return getattr(mt5, "TIMEFRAME_" + name)


def detect_htf_poi(mt5, broker_symbol, crt_bias="NEUTRAL", tf="H1"):
    """
    Scans candles of timeframe `tf` (default H1) for an active HTF POI (OB + FVG) and an opposing POI/liquidity target.
    """
    h1_rates = mt5.copy_rates_from_pos(broker_symbol, _tf_const(mt5, tf), 0, 48)
    if h1_rates is None or len(h1_rates) < 20:
        return None

    _, opens, highs, lows, closes = unpack_candles(h1_rates)
    current_price = closes[-1]

    bullish_pois = []
    bearish_pois = []

    for i in range(len(closes) - 4, 3, -1):
        if closes[i] < opens[i] and lows[i + 2] > highs[i]:
            bullish_pois.append({
                "low": lows[i],
                "high": max(opens[i], lows[i + 2]),
                "mid": (lows[i] + max(opens[i], lows[i + 2])) / 2.0
            })
        if closes[i] > opens[i] and highs[i + 2] < lows[i]:
            bearish_pois.append({
                "low": min(opens[i], highs[i + 2]),
                "high": highs[i],
                "mid": (min(opens[i], highs[i + 2]) + highs[i]) / 2.0
            })

    allow_buy = crt_bias in ("BUY", "NEUTRAL")
    allow_sell = crt_bias in ("SELL", "NEUTRAL")

    if allow_buy:
        for poi in bullish_pois:
            if poi["low"] <= current_price <= poi["high"]:
                above_targets = [p["mid"] for p in bearish_pois if p["mid"] > current_price * 1.001]
                recent_high = max(highs[-24:-1])
                htf_target = max(above_targets) if above_targets else recent_high
                if htf_target > current_price:
                    return {
                        "tf": tf,
                        "bias": "BUY",
                        "poi_low": poi["low"],
                        "poi_high": poi["high"],
                        "htf_target": htf_target,
                        "confidence": 85
                    }

    if allow_sell:
        for poi in bearish_pois:
            if poi["low"] <= current_price <= poi["high"]:
                below_targets = [p["mid"] for p in bullish_pois if p["mid"] < current_price * 0.999]
                recent_low = min(lows[-24:-1])
                htf_target = min(below_targets) if below_targets else recent_low
                if htf_target < current_price:
                    return {
                        "tf": tf,
                        "bias": "SELL",
                        "poi_low": poi["low"],
                        "poi_high": poi["high"],
                        "htf_target": htf_target,
                        "confidence": 85
                    }

    return None


def _ct_sweep_level(lows, closes, swing_lows, j, last):
    """Liquidity sweep at bar j: wick sweep (low below swing low, close back above) or out-and-in
    (close below, next bar closes back above). Returns (level, is_wick) or (None, False)."""
    for s_idx in reversed([i for i in swing_lows if i < j - 1]):
        lv = lows[s_idx]
        if min(lows[s_idx + 1:j], default=lv + 1) < lv:
            continue  # that low was already taken out before bar j
        if lows[j] < lv and closes[j] >= lv:
            return lv, True
        if closes[j] < lv and j + 1 <= last and closes[j + 1] > lv:
            return lv, False
    return None, False


def _ct_find_bpr(opens, highs, lows, closes, j, level, last):
    """ChartTactix model 2: sweep -> opposing (bearish) FVG disrespected -> new bullish FVG -> overlap = Balanced Price Range.
    Returns the entry dict when price has retraced into the BPR, else None."""
    bull = [(m, highs[m - 1], lows[m + 1]) for m in range(j + 1, last) if lows[m + 1] > highs[m - 1]]
    bear = [(m, highs[m + 1], lows[m - 1]) for m in range(max(1, j - 30), last) if lows[m - 1] > highs[m + 1]]
    for bm, fl, fh in reversed(bull):
        for am, bl, bh in reversed(bear):
            if am >= bm:
                continue
            if not any(closes[x] > bh for x in range(am + 2, bm + 2) if x <= last):
                continue  # opposing FVG not disrespected by a close through it
            lo, hi = max(fl, bl), min(fh, bh)
            if lo >= hi:
                continue
            if any(closes[x] < level for x in range(j, last + 1)) or any(closes[x] < lo for x in range(bm + 2, last + 1)):
                continue
            price = closes[-1]
            if lo <= price <= hi:
                sweep_low = min(lows[j:bm + 2])
                return {"entry": price, "sl": sweep_low, "fvg_low": lo, "fvg_high": hi, "sweep_low": sweep_low, "j": j, "kind": "BPR"}
    return None


def _ct_find_setup(opens, highs, lows, closes, pivot=2, max_age=40):
    """ChartTactix entry model, bullish form: Liquidity Sweep -> Market Structure Shift -> Fair Value Gap -> retracement.
    Arrays are oldest->newest; the last element is the still-forming bar and is used only as the current price.
    Returns {"entry","sl","fvg_low","fvg_high","sweep_low"} or None. Bearish setups call this on mirrored (negated) prices."""
    n = len(closes) - 1  # index of the forming bar; analyse closed bars 0..n-1
    if n < 40:
        return None
    last = n - 1
    bodies = [abs(closes[i] - opens[i]) for i in range(max(0, last - 20), last + 1)]
    avg_body = sum(bodies) / len(bodies) if bodies else 0.0
    if avg_body <= 0:
        return None
    swing_lows = [i for i in range(pivot, last - pivot + 1)
                  if all(lows[i] < lows[i - k] and lows[i] <= lows[i + k] for k in range(1, pivot + 1))]
    swing_highs = [i for i in range(pivot, last - pivot + 1)
                   if all(highs[i] > highs[i - k] and highs[i] >= highs[i + k] for k in range(1, pivot + 1))]
    for j in range(last, max(pivot + 1, last - max_age), -1):
        level, _wick = _ct_sweep_level(lows, closes, swing_lows, j, last)
        if level is None:
            continue
        # structure to break: the most recent swing high before the sweep
        highs_before = [i for i in swing_highs if i < j]
        if not highs_before:
            continue
        break_level = highs[highs_before[-1]]
        k = next((x for x in range(j + 1, last + 1)
                  if closes[x] > break_level and (closes[x] - opens[x]) >= 1.2 * avg_body), None)
        if k is None:
            continue
        # latest bullish FVG created inside the displacement that broke structure
        fvg = None
        for m in range(k, j, -1):  # m is the middle (displacement) bar of the three-bar gap
            if m + 1 <= last and lows[m + 1] > highs[m - 1]:
                fvg = (highs[m - 1], lows[m + 1])
                break
        if not fvg:
            continue
        fvg_low, fvg_high = fvg
        after = range(k + 1, last + 1)
        if any(closes[x] < fvg_low for x in after) or any(closes[x] < level for x in range(j, last + 1)):
            continue  # setup invalidated
        price = closes[-1]
        if not (fvg_low <= price <= fvg_high):
            continue  # not retraced into the FVG yet
        sweep_low = min(lows[j:k + 1])
        return {"entry": price, "sl": sweep_low, "fvg_low": fvg_low, "fvg_high": fvg_high, "sweep_low": sweep_low, "j": j, "kind": "SWEEP-MSS-FVG"}
    for j in range(last, max(pivot + 1, last - max_age), -1):
        level, _wick = _ct_sweep_level(lows, closes, swing_lows, j, last)
        if level is None:
            continue
        bpr = _ct_find_bpr(opens, highs, lows, closes, j, level, last)
        if bpr:
            return bpr
    return None


# ---- ChartTactix extras: W/M formation, order flow, IRL->ERL bias, SMT models (bullish form; bearish = mirrored) ----
CT_FLOW_TF = {"D1": "H4", "H4": "H1", "H1": "M15"}  # intermediate timeframe used to read order flow per POI timeframe
CT_SMT_PAIRS = {"EURUSD": "GBPUSD", "GBPUSD": "EURUSD", "AUDUSD": "EURUSD", "XAUUSD": "XAGUSD", "BTCUSD": "ETHUSD"}


def _ct_wm(lows, j, last):
    """W formation (bullish form): after the sweep at bar j price prints a higher low (second leg of the W)."""
    base = min(lows[j:min(j + 4, last + 1)])
    for x in range(j + 3, last):
        if lows[x] < lows[x - 1] and lows[x] <= lows[x + 1] and lows[x] > base:
            return True
    return False


def _ct_order_flow(opens, highs, lows, closes, lookback=60):
    """Order flow from FVG behaviour: price respecting bullish FVGs / disrespecting bearish ones = BULL, and vice versa."""
    n = len(closes) - 1
    start = max(1, n - lookback)
    score = 0
    for m in range(start, n - 1):
        if lows[m + 1] > highs[m - 1]:  # bullish FVG
            lo, hi = highs[m - 1], lows[m + 1]
            for x in range(m + 2, n):
                if closes[x] < lo:
                    score -= 1  # disrespected
                    break
                if lows[x] <= hi:
                    score += 1  # tapped and held
                    break
        elif highs[m + 1] < lows[m - 1]:  # bearish FVG
            hi, lo = lows[m - 1], highs[m + 1]
            for x in range(m + 2, n):
                if closes[x] > hi:
                    score += 1
                    break
                if highs[x] >= lo:
                    score -= 1
                    break
    return "BULL" if score >= 2 else ("BEAR" if score <= -2 else "NEUTRAL"), score


def detect_irl_erl_bias(mt5, broker_symbol):
    """Internal -> External range liquidity on D1: after price takes external range liquidity (20-day high/low) and
    closes back inside, expect a move back into the range (IRL). Otherwise no opinion."""
    rates = mt5.copy_rates_from_pos(broker_symbol, mt5.TIMEFRAME_D1, 0, 25)
    if rates is None or len(rates) < 15:
        return "NEUTRAL"
    _, o, h, l, c = unpack_candles(rates)
    ext_hi, ext_lo = max(h[-12:-2]), min(l[-12:-2])
    # last closed daily candle swept an external level and closed back inside
    if h[-2] > ext_hi and c[-2] < ext_hi:
        return "SELL"
    if l[-2] < ext_lo and c[-2] > ext_lo:
        return "BUY"
    return "NEUTRAL"


def _ct_smt(a_lows, b_lows, window=24, recent=8):
    """Bullish SMT divergence: A prints a new low in the recent bars while correlated B does not (arrays exclude forming bar)."""
    if len(a_lows) < window or len(b_lows) < window:
        return False
    a_lows, b_lows = a_lows[-window:], b_lows[-window:]
    a_new = min(a_lows[-recent:]) < min(a_lows[:-recent])
    b_new = min(b_lows[-recent:]) < min(b_lows[:-recent])
    return a_new and not b_new


def _ct_find_smt_setup(opens, highs, lows, closes, smt_ok, pivot=2):
    """SMT models (bullish form). After an SMT divergence low at bar j and a market structure shift:
    model 3 -> entry in the inverse FVG (a bearish FVG that price closed through),
    model 4 -> entry in the breaker block (the bearish order block that failed). Returns setup dict or None."""
    if not smt_ok:
        return None
    n = len(closes) - 1
    last = n - 1
    if n < 40:
        return None
    avg_body = sum(abs(closes[i] - opens[i]) for i in range(last - 20, last + 1)) / 21.0
    if avg_body <= 0:
        return None
    window = range(last - 24, last - 1)
    j = min(window, key=lambda i: lows[i])
    swing_highs = [i for i in range(pivot, j - 1) if all(highs[i] > highs[i - q] and highs[i] >= highs[i + q] for q in range(1, pivot + 1))]
    if not swing_highs:
        return None
    break_level = highs[swing_highs[-1]]
    k = next((x for x in range(j + 1, last + 1) if closes[x] > break_level and (closes[x] - opens[x]) >= 1.2 * avg_body), None)
    if k is None:
        return None
    price = closes[-1]
    sl = min(lows[j:k + 1])
    if any(closes[x] < sl for x in range(j, last + 1)):
        return None
    # model 3: inverse FVG
    for m in range(k, max(pivot, j - 30), -1):
        if m + 1 <= last and highs[m + 1] < lows[m - 1]:  # bearish FVG [highs[m+1], lows[m-1]]
            lo, hi = highs[m + 1], lows[m - 1]
            if any(closes[x] > hi for x in range(m + 2, k + 1)) and lo <= price <= hi \
                    and not any(closes[x] < lo for x in range(k + 1, last + 1)):
                return {"entry": price, "sl": sl, "fvg_low": lo, "fvg_high": hi, "sweep_low": sl, "j": j, "kind": "SMT-MSS-IFVG"}
    # model 4: breaker block = last up-candle before the move down into j, now closed above
    b = next((x for x in range(j, max(pivot, j - 12), -1) if closes[x] > opens[x]), None)
    if b is not None:
        lo, hi = opens[b], closes[b]
        if any(closes[x] > highs[b] for x in range(j + 1, k + 1)) and lo <= price <= hi \
                and not any(closes[x] < lo for x in range(k + 1, last + 1)):
            return {"entry": price, "sl": sl, "fvg_low": lo, "fvg_high": hi, "sweep_low": sl, "j": j, "kind": "SMT-MSS-BREAKER"}
    return None


def evaluate_chartactix_entry(mt5, broker_symbol, htf_poi, crt_bias, entry_tf="M5"):
    """ChartTactix SMC (primary model): HTF point of interest for context, then on the paired entry timeframe
    (D1->H1, H4->M15, H1->M5) liquidity sweep + structure shift + FVG (or BPR) retracement inside the POI,
    stop beyond the swept swing, target 1:2 RR."""
    if htf_poi["bias"] not in ("BUY", "SELL"):
        return None
    rates = mt5.copy_rates_from_pos(broker_symbol, _tf_const(mt5, entry_tf), 0, 150)
    if rates is None or len(rates) < 60:
        return None
    sym_info = mt5.symbol_info(broker_symbol)
    if not sym_info:
        return None
    _, o, h, l, c = unpack_candles(rates)
    buf = 10 * sym_info.point
    p_lo, p_hi = htf_poi["poi_low"], htf_poi["poi_high"]
    tol = max(p_hi - p_lo, 0) * 0.25
    htf_target = htf_poi.get("htf_target")

    # SMT divergence vs the correlated symbol (feeds SMT models 3 & 4)
    smt_bull = smt_bear = False
    base = broker_symbol[:-len(SYMBOL_SUFFIX)] if SYMBOL_SUFFIX and broker_symbol.endswith(SYMBOL_SUFFIX) else broker_symbol
    peer = CT_SMT_PAIRS.get(base)
    if peer:
        try:
            peer_sym = peer + SYMBOL_SUFFIX
            if mt5.symbol_select(peer_sym, True):
                prates = mt5.copy_rates_from_pos(peer_sym, _tf_const(mt5, entry_tf), 0, 150)
                if prates is not None and len(prates) >= 40:
                    _, _, ph, pl, _ = unpack_candles(prates)
                    smt_bull = _ct_smt(l[:-1], pl[:-1])
                    smt_bear = _ct_smt([-x for x in h[:-1]], [-x for x in ph[:-1]])
        except Exception:
            pass

    # order flow on the intermediate timeframe must not oppose the trade
    flow, flow_score = "NEUTRAL", 0
    try:
        frates = mt5.copy_rates_from_pos(broker_symbol, _tf_const(mt5, CT_FLOW_TF.get(htf_poi.get("tf", "H1"), "M15")), 0, 120)
        if frates is not None and len(frates) > 40:
            _, fo, fh, fl, fc = unpack_candles(frates)
            flow, flow_score = _ct_order_flow(fo, fh, fl, fc)
    except Exception:
        pass
    if (htf_poi["bias"] == "BUY" and flow == "BEAR") or (htf_poi["bias"] == "SELL" and flow == "BULL"):
        return None

    if htf_poi["bias"] == "BUY":
        setup = _ct_find_setup(o, h, l, c) or _ct_find_smt_setup(o, h, l, c, smt_bull)
        if not setup:
            return None
        # HTF POI -> LTF POI: the sweep must happen in/at the HTF POI and the entry zone must sit inside it
        if not (setup["sweep_low"] <= p_hi + tol and setup["fvg_high"] >= p_lo - tol):
            return None
        wm = _ct_wm(l, setup["j"], len(c) - 2)
        entry, sl = setup["entry"], setup["sl"] - buf
        risk = entry - sl
        if risk <= 0:
            return None
        tp = entry + 2.0 * risk
        if htf_target and htf_target - entry >= 2.0 * risk:
            tp = htf_target  # target the HTF POI's take-profit (opposing POI / liquidity)
    else:
        mo, mh, ml, mc = [-x for x in o], [-x for x in l], [-x for x in h], [-x for x in c]
        mirrored = _ct_find_setup(mo, mh, ml, mc) or _ct_find_smt_setup(mo, mh, ml, mc, smt_bear)
        if not mirrored:
            return None
        if not (-mirrored["sweep_low"] >= p_lo - tol and -mirrored["fvg_high"] <= p_hi + tol):
            return None
        setup = mirrored
        wm = _ct_wm(ml, mirrored["j"], len(c) - 2)  # M formation = mirrored W
        entry, sl = -mirrored["entry"], -mirrored["sl"] + buf
        risk = sl - entry
        if risk <= 0:
            return None
        tp = entry - 2.0 * risk
        if htf_target and entry - htf_target >= 2.0 * risk:
            tp = htf_target
    shape = ("W" if htf_poi["bias"] == "BUY" else "M") if wm else "-"
    return {
        "action": htf_poi["bias"],
        "entry": entry,
        "sl": sl,
        "tp": tp,
        "model": "CT",
        "wm": bool(wm),
        "rationale": (f"ChartTactix {setup.get('kind')}: {htf_poi.get('tf', 'H1')} POI {round(p_lo, sym_info.digits)}-{round(p_hi, sym_info.digits)} "
                      f"-> {entry_tf} | flow:{flow} | shape:{shape} | CRT:{crt_bias} | SL {round(sl, sym_info.digits)} TP(HTF) {round(tp, sym_info.digits)}")
    }


def scan_chartactix(mt5, broker_symbol, crt_bias):
    """Walk the ChartTactix pairs (D1->H1, H4->M15, H1->M5). Returns (poi, setup, report) for the first pair
    with an entry, else (first POI found or None, None, report)."""
    report, first_poi = [], None
    if crt_bias == "NEUTRAL":
        try:
            crt_bias = detect_irl_erl_bias(mt5, broker_symbol)
        except Exception:
            pass
    for poi_tf, entry_tf in CT_TF_PAIRS:
        row = {"poi_tf": poi_tf, "entry_tf": entry_tf, "poi": None, "entry": None}
        try:
            poi = detect_htf_poi(mt5, broker_symbol, crt_bias, tf=poi_tf)
            row["poi"] = poi
            if poi:
                first_poi = first_poi or poi
                setup = evaluate_chartactix_entry(mt5, broker_symbol, poi, crt_bias, entry_tf=entry_tf)
                row["entry"] = setup
                if setup:
                    report.append(row)
                    return poi, setup, report
        except Exception as exc:
            row["error"] = str(exc)
        report.append(row)
    return first_poi, None, report


def evaluate_ltf_smc_entry(mt5, broker_symbol, htf_poi, crt_bias):
    """
    Confirms M15 BOS + FVG with a TIGHT M15 stop loss and a LARGER HTF POI target (min 1:2 RR).
    """
    m15_rates = mt5.copy_rates_from_pos(broker_symbol, mt5.TIMEFRAME_M15, 0, 30)
    if m15_rates is None or len(m15_rates) < 25:
        return None

    _, _, highs, lows, closes = unpack_candles(m15_rates)
    sym_info = mt5.symbol_info(broker_symbol)
    if not sym_info:
        return None

    tight_buffer = 10 * sym_info.point
    entry_price = closes[-2]
    htf_target = htf_poi["htf_target"]

    strong_swing_high = max(highs[-20:-5])
    strong_swing_low = min(lows[-20:-5])

    recent_bos_bullish = any(c > strong_swing_high for c in closes[-5:-1])
    recent_bos_bearish = any(c < strong_swing_low for c in closes[-5:-1])

    fvg_bullish = lows[-2] > highs[-4]
    fvg_bearish = highs[-2] < lows[-4]

    if htf_poi["bias"] == "BUY" and fvg_bullish and recent_bos_bullish:
        tight_sl = min(lows[-4:-1]) - tight_buffer
        risk = entry_price - tight_sl
        reward = htf_target - entry_price
        if risk > 0 and reward >= risk * 2.0:
            return {
                "action": "BUY",
                "entry": entry_price,
                "sl": tight_sl,
                "tp": htf_target,
                "rationale": (
                    f"CRT:{crt_bias} | H1 POI -> HTF TP {round(htf_target, sym_info.digits)} | "
                    f"Tight M15 SL {round(tight_sl, sym_info.digits)}"
                )
            }

    if htf_poi["bias"] == "SELL" and fvg_bearish and recent_bos_bearish:
        tight_sl = max(highs[-4:-1]) + tight_buffer
        risk = tight_sl - entry_price
        reward = entry_price - htf_target
        if risk > 0 and reward >= risk * 2.0:
            return {
                "action": "SELL",
                "entry": entry_price,
                "sl": tight_sl,
                "tp": htf_target,
                "rationale": (
                    f"CRT:{crt_bias} | H1 POI -> HTF TP {round(htf_target, sym_info.digits)} | "
                    f"Tight M15 SL {round(tight_sl, sym_info.digits)}"
                )
            }

    return None


# --- 5-MIN DISCOVERY LAB & 14-DAY SHADOW VALIDATOR (1:10 & 1:50 RR) ---
CANDIDATE_PATTERNS = [
    {"id": "SWEEP_FVG_10R", "rr": 10.0, "sweep_lookback": 12, "impulse_mult": 1.8},
    {"id": "SWEEP_FVG_50R", "rr": 50.0, "sweep_lookback": 20, "impulse_mult": 2.4},
    {"id": "HTF_OB_EXPANSION_10R", "rr": 10.0, "sweep_lookback": 8, "impulse_mult": 1.6},
    {"id": "HTF_OB_EXPANSION_50R", "rr": 50.0, "sweep_lookback": 15, "impulse_mult": 2.2},
    # Extra candidates: any of these that reaches >= 90% over 14 days of shadow trading is promoted to live.
    {"id": "SWEEP_FVG_3R", "rr": 3.0, "sweep_lookback": 12, "impulse_mult": 1.8},
    {"id": "SWEEP_FVG_5R", "rr": 5.0, "sweep_lookback": 12, "impulse_mult": 1.8},
    {"id": "SWEEP_FVG_20R", "rr": 20.0, "sweep_lookback": 16, "impulse_mult": 2.1},
    {"id": "HTF_OB_EXPANSION_3R", "rr": 3.0, "sweep_lookback": 8, "impulse_mult": 1.6},
    {"id": "HTF_OB_EXPANSION_5R", "rr": 5.0, "sweep_lookback": 8, "impulse_mult": 1.6},
    {"id": "HTF_OB_EXPANSION_20R", "rr": 20.0, "sweep_lookback": 12, "impulse_mult": 1.9},
    {"id": "TIGHT_SWEEP_FVG_5R", "rr": 5.0, "sweep_lookback": 6, "impulse_mult": 2.0},
    {"id": "WIDE_SWEEP_FVG_10R", "rr": 10.0, "sweep_lookback": 30, "impulse_mult": 1.5},
]


def fetch_m5_history_with_fallback(mt5, broker_symbol, bar_counts=(6000, 3000, 2000)):
    """Tries fetching M30 history starting at 6000 bars, falling back to 3000, then 2000."""
    for count in bar_counts:
        try:
            rates = mt5.copy_rates_from_pos(broker_symbol, mt5.TIMEFRAME_M30, 0, count)
            if rates is not None and len(rates) >= 100:
                log_event(
                    "INFO",
                    "HISTORY_BARS",
                    f"{broker_symbol} loaded {len(rates)} M30 bars (requested {count})",
                    {"bars_loaded": len(rates), "requested": count}
                )
                return rates, count
            log_event(
                "WARN",
                "HISTORY_FALLBACK",
                f"{broker_symbol} returned insufficient bars at {count}; trying next fallback",
                {"bars_returned": 0 if rates is None else len(rates), "requested": count}
            )
        except Exception as e:
            log_event(
                "WARN",
                "HISTORY_FALLBACK",
                f"{broker_symbol} failed fetching {count} bars ({e}); trying fallback",
                {"requested": count}
            )
    return None, 0


def check_candidate_pattern_signal(rates, pattern_cfg):
    """Evaluates historical/live candles for high-RR institutional sweep + expansion setups."""
    if rates is None or len(rates) < 35:
        return None
    _, _, highs, lows, closes = unpack_candles(rates)
    lb = pattern_cfg["sweep_lookback"]
    rr = pattern_cfg["rr"]
    mult = pattern_cfg["impulse_mult"]

    avg_range = sum(highs[-25:-5][i] - lows[-25:-5][i] for i in range(20)) / 20.0
    if avg_range <= 0:
        return None

    last_range = highs[-2] - lows[-2]
    prior_low = min(lows[-lb - 3:-3])
    prior_high = max(highs[-lb - 3:-3])

    if lows[-3] < prior_low and closes[-3] > prior_low and last_range >= avg_range * mult and lows[-2] > highs[-4]:
        entry = closes[-2]
        sl = lows[-3] - (avg_range * 0.15)
        risk = entry - sl
        if risk > 0:
            return {"action": "BUY", "entry": entry, "sl": sl, "tp": entry + (risk * rr), "rr": rr}

    if highs[-3] > prior_high and closes[-3] < prior_high and last_range >= avg_range * mult and highs[-2] < lows[-4]:
        entry = closes[-2]
        sl = highs[-3] + (avg_range * 0.15)
        risk = sl - entry
        if risk > 0:
            return {"action": "SELL", "entry": entry, "sl": sl, "tp": entry - (risk * rr), "rr": rr}

    return None


def run_5min_discovery_and_shadow_test(mt5, state):
    """
    Runs every 5 minutes (shadow tests only; live orders are placed by execute_promoted_strategies):
    1. Scans M30 candle history (6000 -> 3000 -> 2000 fallback) for 1:10 and 1:50 RR patterns.
    2. Tracks shadow predictions over 14 days.
    3. Promotes patterns with >= 90% accuracy after >= 14 days (minimum 10 resolved trades).
    """
    now = datetime.now(timezone.utc)
    now_iso = now.isoformat()
    state["last_5m_scan"] = now_iso

    for base_symbol in BASE_SYMBOLS:
        broker_symbol = f"{base_symbol}{SYMBOL_SUFFIX}"
        if not mt5.symbol_select(broker_symbol, True):
            continue

        hist_rates, used_bars = fetch_m5_history_with_fallback(mt5, broker_symbol, (6000, 3000, 2000))
        tick = mt5.symbol_info_tick(broker_symbol)
        if hist_rates is None or not tick:
            continue

        for pred in state["shadow_predictions"]:
            if pred["status"] != "OPEN" or pred["symbol"] != broker_symbol:
                continue
            price = float(tick.bid) if pred["action"] == "BUY" else float(tick.ask)
            if pred["action"] == "BUY":
                if price >= pred["tp"]:
                    pred["status"] = "WIN"
                    pred["resolved_at"] = now_iso
                elif price <= pred["sl"]:
                    pred["status"] = "LOSS"
                    pred["resolved_at"] = now_iso
            else:
                if price <= pred["tp"]:
                    pred["status"] = "WIN"
                    pred["resolved_at"] = now_iso
                elif price >= pred["sl"]:
                    pred["status"] = "LOSS"
                    pred["resolved_at"] = now_iso

        for pat in CANDIDATE_PATTERNS:
            pat_key = f"{pat['id']}_{broker_symbol}"
            if pat_key not in state["discovered_strategies"]:
                state["discovered_strategies"][pat_key] = {
                    "pattern_id": pat["id"],
                    "symbol": broker_symbol,
                    "rr": pat["rr"],
                    "created_at": now_iso,
                    "active_live": False,
                    "wins": 0,
                    "losses": 0,
                    "win_rate": 0.0,
                    "last_bars_used": used_bars
                }
            else:
                state["discovered_strategies"][pat_key]["last_bars_used"] = used_bars

            already_tracking = any(
                p["status"] == "OPEN" and p["pat_key"] == pat_key
                for p in state["shadow_predictions"]
            )
            if not already_tracking:
                sig = check_candidate_pattern_signal(hist_rates[-300:], pat)
                if sig:
                    state["shadow_predictions"].append({
                        "pat_key": pat_key,
                        "pattern_id": pat["id"],
                        "symbol": broker_symbol,
                        "action": sig["action"],
                        "entry": sig["entry"],
                        "sl": sig["sl"],
                        "tp": sig["tp"],
                        "rr": sig["rr"],
                        "opened_at": now_iso,
                        "resolved_at": None,
                        "status": "OPEN"
                    })
                    log_event(
                        "INFO",
                        "DISCOVERY_SHADOW",
                        f"New 1:{int(sig['rr'])} shadow prediction logged for {pat_key}",
                        {"action": sig["action"], "entry": sig["entry"], "tp": sig["tp"], "bars_used": used_bars}
                    )

            strat = state["discovered_strategies"][pat_key]
            resolved = [p for p in state["shadow_predictions"] if p["pat_key"] == pat_key and p["status"] in ("WIN", "LOSS")]
            wins = sum(1 for p in resolved if p["status"] == "WIN")
            losses = sum(1 for p in resolved if p["status"] == "LOSS")
            total = wins + losses
            win_rate = round((wins / total) * 100.0, 2) if total > 0 else 0.0

            strat["wins"] = wins
            strat["losses"] = losses
            strat["win_rate"] = win_rate

            created_dt = datetime.fromisoformat(strat["created_at"])
            days_tested = (now - created_dt).total_seconds() / 86400.0

            if not strat["active_live"] and days_tested >= 14.0 and total >= 10 and win_rate >= MIN_STRATEGY_WIN_RATE:
                strat["active_live"] = True
                log_event(
                    "INFO",
                    "STRATEGY_PROMOTED",
                    f"{pat_key} passed 14-day shadow validation ({win_rate}% accuracy) and is now LIVE!",
                    {"rr": strat["rr"], "wins": wins, "losses": losses}
                )


# --- LIVE EXECUTION OF PROMOTED STRATEGIES + LEARNING FROM LIVE RESULTS ---
def try_promoted_strategy_trade(mt5, state, broker_symbol):
    """Places a trade if any promoted (>=90% win rate) strategy signals on M30. Returns True if one was sent."""
    if has_open_position(mt5, broker_symbol):
        return False
    rates = mt5.copy_rates_from_pos(broker_symbol, mt5.TIMEFRAME_M30, 0, 60)
    if rates is None or len(rates) < 35:
        return False
    bar_time = int(rates[-1][0])
    for pat in CANDIDATE_PATTERNS:
        pat_key = f"{pat['id']}_{broker_symbol}"
        meta = state["discovered_strategies"].get(pat_key, {})
        if not meta.get("active_live") or meta.get("win_rate", 0) < MIN_STRATEGY_WIN_RATE:
            continue
        if meta.get("last_exec_bar") == bar_time:
            continue  # already acted on this M30 candle
        sig = check_candidate_pattern_signal(rates, pat)
        if not sig:
            continue
        meta["last_exec_bar"] = bar_time
        lab_q = float(meta.get("win_rate", 0))
        if meta.get("live_wins", 0) + meta.get("live_losses", 0) >= 5:
            lab_q = 0.5 * lab_q + 0.5 * float(meta.get("live_win_rate", lab_q))
        rationale = f"Promoted {pat['id']} (1:{int(sig['rr'])} RR | {meta.get('win_rate')}% win rate)"
        log_trade_to_console(broker_symbol, sig["action"], sig["entry"], sig["sl"], sig["tp"], rationale)
        res = send_headway_mt5_trade(
            mt5, broker_symbol, sig["action"], sig["sl"], sig["tp"],
            comment=f"LAB_{pat['id']}",
            risk_pct=current_risk_pct(lab_q),
            quality=lab_q
        )
        log_event("INFO", "EXECUTION", f"{broker_symbol} Promoted Strategy execution", res)
        return bool(res.get("success"))
    return False


def execute_promoted_strategies(mt5, state):
    """5-minute pass: for each symbol, trade promoted strategies inside the trading window."""
    if not is_market_open():
        return
    for base_symbol in BASE_SYMBOLS:
        broker_symbol = f"{base_symbol}{SYMBOL_SUFFIX}"
        try:
            if mt5.symbol_select(broker_symbol, True):
                try_promoted_strategy_trade(mt5, state, broker_symbol)
        except Exception as e:
            log_event("ERROR", "EXEC_5M", f"{broker_symbol} promoted-strategy pass failed: {e}")


def learn_from_live_results(mt5, state):
    """Feeds closed live LAB_ trades back into each strategy. Demotes (and restarts validation) if live win rate < 90%."""
    now = datetime.now(timezone.utc)
    seen = state.setdefault("live_deals_seen", [])
    try:
        deals = mt5.history_deals_get(int((now - timedelta(days=7)).timestamp()), int((now + timedelta(days=1)).timestamp()))
    except Exception as e:
        log_event("WARN", "LEARN", f"Could not read deal history: {e}")
        return
    if not deals:
        return
    for d in deals:
        try:
            if d.magic != MAGIC_NUMBER or d.entry != mt5.DEAL_ENTRY_OUT or d.ticket in seen:
                continue
            seen.append(d.ticket)
            # the closing deal's comment is set by the broker (e.g. [sl 1.2345]); find the opening deal for our tag
            pat_id = None
            for o in deals:
                if o.position_id == d.position_id and o.entry == mt5.DEAL_ENTRY_IN and str(o.comment).startswith("LAB_"):
                    pat_id = str(o.comment)[4:]
                    break
            if not pat_id:
                opener = next((o for o in deals if o.position_id == d.position_id and o.entry == mt5.DEAL_ENTRY_IN
                               and str(o.comment).startswith("CRT")), None)
                if opener:
                    stat_key = d.symbol + ("|CT" if "CT-SMC" in str(opener.comment) else "")
                    st = state.setdefault("smc_stats", {}).setdefault(stat_key, {"wins": 0, "losses": 0})
                    if float(d.profit) > 0:
                        st["wins"] += 1
                    else:
                        st["losses"] += 1
                    n = st["wins"] + st["losses"]
                    log_event("INFO", "LEARN", f"SMC {stat_key} live result {'WIN' if d.profit > 0 else 'LOSS'} ({round(st['wins']/n*100, 1)}% over {n} live trades)")
                continue
            meta = state["discovered_strategies"].get(f"{pat_id}_{d.symbol}")
            if not meta:
                continue
            won = float(d.profit) > 0
            meta["live_wins"] = meta.get("live_wins", 0) + (1 if won else 0)
            meta["live_losses"] = meta.get("live_losses", 0) + (0 if won else 1)
            total = meta["live_wins"] + meta["live_losses"]
            live_wr = round(meta["live_wins"] / total * 100.0, 2)
            meta["live_win_rate"] = live_wr
            log_event("INFO", "LEARN", f"{pat_id} {d.symbol} live result {'WIN' if won else 'LOSS'} ({live_wr}% over {total} live trades)")
            if meta.get("active_live") and total >= 5 and live_wr < MIN_STRATEGY_WIN_RATE:
                meta["active_live"] = False
                meta["created_at"] = now.isoformat()  # restart the 14-day validation clock
                meta["live_wins"] = meta["live_losses"] = 0
                log_event("WARN", "STRATEGY_DEMOTED", f"{pat_id}_{d.symbol} live win rate {live_wr}% < {MIN_STRATEGY_WIN_RATE}%; back to shadow validation")
        except Exception as e:
            log_event("WARN", "LEARN", f"Deal processing error: {e}")
    del seen[:-500]


# --- ACTIVE TRADE GUARDIAN (SL SWEEP RE-ENTRY + H1 POI TP EXTENSION) ---
def monitor_active_trades_and_reentries(mt5, state):
    """
    Runs every 5 minutes to watch open trades and recently swept SL setups:
    1. Extends TP when an H1 candle closes on an aligned HTF POI with >= 80% confidence.
    2. Re-enters once if a recent EA trade was stopped via SL sweep while bias still holds.
    """
    now = datetime.now(timezone.utc)
    guardian = state["guardian_memory"]

    for base_symbol in BASE_SYMBOLS:
        broker_symbol = f"{base_symbol}{SYMBOL_SUFFIX}"
        if not mt5.symbol_select(broker_symbol, True):
            continue

        open_positions = get_open_ea_positions(mt5, broker_symbol)
        crt_info = detect_crt_daily_bias(mt5, broker_symbol)
        htf_poi = detect_htf_poi(mt5, broker_symbol, crt_info["bias"])
        mem = guardian.get(broker_symbol, {})

        if open_positions:
            pos = open_positions[0]
            direction = "BUY" if pos.type == mt5.POSITION_TYPE_BUY else "SELL"
            mem["last_direction"] = direction
            mem["last_sl"] = pos.sl
            mem["last_tp"] = pos.tp
            mem["active_ticket"] = pos.ticket
            guardian[broker_symbol] = mem

            if now.minute < 5 and htf_poi and htf_poi["bias"] == direction:
                h1_rates = mt5.copy_rates_from_pos(broker_symbol, mt5.TIMEFRAME_H1, 0, 10)
                if h1_rates is not None and len(h1_rates) >= 5:
                    _, opens, _, _, closes = unpack_candles(h1_rates)
                    aligned_close = (
                        (closes[-2] > opens[-2] and direction == "BUY") or
                        (closes[-2] < opens[-2] and direction == "SELL")
                    )
                    confidence = 88 if (aligned_close and crt_info["bias"] == direction) else (82 if aligned_close else 70)

                    if confidence >= 80 and pos.tp > 0:
                        current_span = abs(pos.tp - pos.price_open)
                        extended_tp = (
                            pos.tp + (current_span * 0.5)
                            if direction == "BUY"
                            else pos.tp - (current_span * 0.5)
                        )
                        should_extend = (
                            (direction == "BUY" and extended_tp > pos.tp) or
                            (direction == "SELL" and extended_tp < pos.tp)
                        )
                        if should_extend and modify_position_sl_tp(mt5, pos, pos.sl, extended_tp):
                            log_event(
                                "INFO",
                                "GUARDIAN_TP_EXTEND",
                                f"H1 candle closed on HTF POI ({confidence}% conf) -> Extended TP on {broker_symbol}",
                                {"ticket": pos.ticket, "old_tp": pos.tp, "new_tp": extended_tp}
                            )
                            mem["last_tp"] = extended_tp
                            guardian[broker_symbol] = mem

        elif mem.get("active_ticket") and is_market_open():
            closed_ticket = mem.pop("active_ticket")
            reentries = mem.get("reentries_count", 0)
            last_dir = mem.get("last_direction")
            last_sl = mem.get("last_sl")
            last_tp = mem.get("last_tp")

            deals = mt5.history_deals_get(int((now - timedelta(minutes=20)).timestamp()), int((now + timedelta(days=1)).timestamp()))
            sl_swept = False
            if deals:
                for d in deals:
                    if d.magic == MAGIC_NUMBER and d.symbol == broker_symbol and getattr(d, "reason", None) == 4:
                        sl_swept = True
                        break

            bias_still_valid = (crt_info["bias"] == last_dir) or (htf_poi and htf_poi["bias"] == last_dir)
            if sl_swept and reentries < 1 and bias_still_valid and last_sl and last_tp:
                tick = mt5.symbol_info_tick(broker_symbol)
                sym_info = mt5.symbol_info(broker_symbol)
                if tick and sym_info:
                    buffer = 15 * sym_info.point
                    new_sl = (
                        float(tick.bid) - buffer
                        if last_dir == "BUY"
                        else float(tick.ask) + buffer
                    )
                    res = send_headway_mt5_trade(
                        mt5,
                        broker_symbol,
                        last_dir,
                        new_sl,
                        last_tp,
                        comment="CRT SMC SL-Sweep ReEntry",
                        risk_pct=current_risk_pct()
                    )
                    mem["reentries_count"] = reentries + 1
                    guardian[broker_symbol] = mem
                    log_event(
                        "INFO",
                        "GUARDIAN_REENTRY",
                        f"SL sweep detected on ticket {closed_ticket}; re-entered {last_dir} on {broker_symbol}",
                        {"new_sl": new_sl, "tp": last_tp, "result": res}
                    )
            else:
                mem["reentries_count"] = 0
                guardian[broker_symbol] = mem


# --- TIMEFRAME ROLES & SELF-CHECK ---
# What each chart timeframe is used for, and how many bars that job needs at minimum.
TIMEFRAME_ROLES = [
    ("M5",  "TIMEFRAME_M5",  100, "5-min heartbeat cadence (scan runs every 5 min; no candles read at M5 now)"),
    ("M15", "TIMEFRAME_M15", 30,  "15-min execution: tight LTF SMC entry / stop loss"),
    ("M30", "TIMEFRAME_M30", 100, "Discovery lab history (6000 bars wanted) + live check of promoted strategies"),
    ("H1",  "TIMEFRAME_H1",  48,  "15-min execution: HTF POI target; trade guardian; fallback bias"),
    ("D1",  "TIMEFRAME_D1",  6,   "Daily CRT bias (C1/C2/C3 candle range model)"),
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


# --- BACKGROUND SCANNERS (5-MIN WATCHDOG + 15-MIN EXECUTION) ---
def five_minute_market_watch():
    """Runs every 5 minutes: discovery lab, learning from live results, trade guardian, then places promoted-strategy trades."""
    if not scan_lock.acquire(blocking=False):
        return
    mt5 = None
    try:
        mt5 = connect_and_login()
        if datetime.now(timezone.utc).minute % 15 < 5:
            try:
                log_timeframe_check(mt5)
            except Exception as e:
                log_event("WARN", "TF_CHECK", f"Timeframe self-check failed: {e}")
        state = load_state()
        run_5min_discovery_and_shadow_test(mt5, state)
        learn_from_live_results(mt5, state)
        monitor_active_trades_and_reentries(mt5, state)
        execute_promoted_strategies(mt5, state)
        save_state(state)
    except Exception as e:
        log_event("ERROR", "WATCH_5M", f"5-minute market watch error: {e}")
    finally:
        close_mt5(mt5)
        scan_lock.release()


def background_scan_and_trade():
    """
    Runs at the normal 15-minute execution cadence during market hours:
    1. Checks CRT daily bias from H1 structure.
    2. Executes Strategy 1: HTF POI (H1) -> Larger HTF TP + Tight M15 LTF Entry/SL.
    3. Executes Strategy 2+: Any discovered 1:10 / 1:50 strategy that passed 14 days at >= 90% accuracy.
    """
    if not scan_lock.acquire(blocking=False):
        log_event("WARN", "SCAN_15M", "Scan already in progress, skipping overlapping run.")
        return

    mt5 = None
    try:
        log_event("INFO", "SCAN_15M", "--- CRT + HTF/LTF SMC + Promoted Lab Scan Started ---")
        mt5 = connect_and_login()
        state = load_state()

        for base_symbol in BASE_SYMBOLS:
            broker_symbol = f"{base_symbol}{SYMBOL_SUFFIX}"
            try:
                if not mt5.symbol_select(broker_symbol, True):
                    log_event("WARN", "SYMBOL", f"{broker_symbol} not found on broker.")
                    continue

                if has_open_position(mt5, broker_symbol):
                    log_event("INFO", "SCAN_15M", f"{broker_symbol} already has an active EA position.")
                    continue

                crt_info = detect_crt_daily_bias(mt5, broker_symbol)
                log_event("INFO", "CRT_BIAS", f"{broker_symbol} CRT bias: {crt_info['bias']}", {"reason": crt_info["reason"]})

                htf_poi, smc_setup, _ct_rep = scan_chartactix(mt5, broker_symbol, crt_info["bias"])
                if htf_poi:
                    smc_setup = smc_setup or evaluate_ltf_smc_entry(mt5, broker_symbol, htf_poi, crt_info["bias"])
                    if smc_setup:
                        log_trade_to_console(
                            broker_symbol,
                            smc_setup["action"],
                            smc_setup["entry"],
                            smc_setup["sl"],
                            smc_setup["tp"],
                            smc_setup["rationale"]
                        )
                        q = smc_quality(state, broker_symbol, smc_setup["action"], crt_info["bias"],
                                        smc_setup["entry"], smc_setup["sl"], smc_setup["tp"],
                                        model=smc_setup.get("model", ""), wm=bool(smc_setup.get("wm")))
                        log_event("INFO", "QUALITY", f"{broker_symbol} SMC setup quality {q}")
                        res = send_headway_mt5_trade(
                            mt5,
                            broker_symbol,
                            smc_setup["action"],
                            smc_setup["sl"],
                            smc_setup["tp"],
                            comment="CRT CT-SMC" if smc_setup.get("model") == "CT" else "CRT HTF-LTF SMC",
                            risk_pct=current_risk_pct(q),
                            quality=q
                        )
                        log_event("INFO", "EXECUTION", f"{broker_symbol} SMC execution result", res)
                        continue

                try_promoted_strategy_trade(mt5, state, broker_symbol)

            except Exception as sym_err:
                log_event("ERROR", "SYMBOL_SCAN", f"Error scanning {broker_symbol}: {sym_err}")

        save_state(state)
        log_event("INFO", "SCAN_15M", "--- Multi-Strategy Scan Concluded ---")
    except Exception as e:
        log_event("ERROR", "BRIDGE", f"Bridge/Scan connection failed: {e}", {"trace": traceback.format_exc()})
    finally:
        close_mt5(mt5)
        scan_lock.release()


def auto_scheduler_loop():
    """
    Master 5-minute heartbeat:
    - Every 5 minutes: runs Discovery Lab + Active Trade Guardian (no new primary entries).
    - Every 15 minutes during market hours: runs the normal execution scan.
    """
    time_module.sleep(35)
    while True:
        now = datetime.now(timezone.utc)
        seconds_past_5m = (now.minute % 5) * 60 + now.second
        sleep_seconds = (300 - seconds_past_5m) + 4
        time_module.sleep(sleep_seconds)

        tick_now = datetime.now(timezone.utc)
        five_minute_market_watch()

        if tick_now.minute % 15 == 0:
            if is_market_open():
                background_scan_and_trade()
            else:
                log_event("INFO", "SCHEDULER", "Outside trading window ({:%H:%M}-{:%H:%M} UTC Mon-Fri).".format(TRADE_START, TRADE_END))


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
    state = load_state()
    promoted_count = sum(1 for s in state["discovered_strategies"].values() if s.get("active_live"))
    return jsonify({
        "status": "Headway MT5 Container Active",
        "market_open": is_market_open(),
        "risk_pct_now": current_risk_pct(),
        "test_all_hours": TEST_ALL_HOURS,
        "total_open_risk_cap_pct": total_risk_cap_pct(),
        "missing_env": MISSING_ENV,
        "utc_time": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
        "last_5m_scan": state.get("last_5m_scan"),
        "promoted_strategies_live": promoted_count,
        "open_shadow_predictions": sum(1 for p in state["shadow_predictions"] if p["status"] == "OPEN")
    }), 200


@app.route("/risk-config", methods=["GET"])
def risk_config_route():
    if not is_authorized():
        return jsonify({"error": "Unauthorized"}), 401
    return jsonify({
        "MAX_TOTAL_RISK_PCT": PEAK_RISK_MIN_PCT, "MAX_TOTAL_RISK_HIGH_PCT": PEAK_RISK_MAX_PCT,
        "SAME_SYMBOL_COOLDOWN_MIN": SAME_SYMBOL_COOLDOWN_MIN,
        "MIN_RISK_PER_TRADE_PCT": NORMAL_MIN_RISK_PCT, "MAX_RISK_PER_TRADE_PCT": NORMAL_MAX_RISK_PCT,
        "HIGH_MIN_RISK_PER_TRADE_PCT": HIGH_MIN_RISK_PCT, "HIGH_MAX_RISK_PER_TRADE_PCT": HIGH_MAX_RISK_PCT,
        "WEEKLY_WIN_RATE_TARGET": WEEKLY_WIN_RATE_TARGET, "WEEKLY_MIN_TRADES": WEEKLY_MIN_TRADES,
        "MAX_OPEN_TRADES": MAX_OPEN_TRADES if MAX_OPEN_TRADES is not None else "unlimited",
        "MAX_TRADES_PER_SYMBOL": MAX_TRADES_PER_SYMBOL if MAX_TRADES_PER_SYMBOL is not None else "unlimited",
        "QUALITY_HIGH": QUALITY_HIGH, "QUALITY_MIN": QUALITY_MIN,
    }), 200


@app.route("/risk-mode", methods=["GET"])
def risk_mode_route():
    if not is_authorized():
        return jsonify({"error": "Unauthorized"}), 401
    mt5 = None
    try:
        mt5 = connect_and_login()
        _weekly_cache["v"] = None
        return jsonify(weekly_performance(mt5)), 200
    except Exception as e:
        return jsonify({"error": str(e)}), 500
    finally:
        close_mt5(mt5)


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
        state = load_state()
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
            "positions": formatted,
            "guardian_memory": state.get("guardian_memory", {})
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


@app.route("/strategy-lab", methods=["GET"])
def strategy_lab_status():
    if not is_authorized():
        return jsonify({"error": "Unauthorized"}), 401
    state = load_state()
    return jsonify({
        "success": True,
        "last_5m_scan": state.get("last_5m_scan"),
        "strategies": state.get("discovered_strategies", {}),
        "recent_shadow_predictions": state.get("shadow_predictions", [])[-25:]
    }), 200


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
        trade_result = send_headway_mt5_trade(mt5, broker_symbol, "BUY", stop_loss, take_profit, comment="Force Test")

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
                    crt = detect_crt_daily_bias(mt5, sym)
                    entry["crt_bias"] = crt["bias"]
                    entry["crt_reason"] = crt.get("reason")
                    poi, ltf, pairs = scan_chartactix(mt5, sym, crt["bias"])
                    entry["htf_poi"] = poi
                    entry["ltf_entry"] = ltf
                    entry["pairs"] = pairs
                    entry["status"] = ("SETUP READY" if entry["ltf_entry"] else
                                       "price in HTF POI, waiting for LTF sweep->MSS->FVG inside POI" if poi else
                                       "no D1/H4/H1 POI at current price")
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
