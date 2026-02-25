#!/usr/bin/env python3
"""
MEXC Crypto Futures Pump Monitor Bot — v4 (RSI fix)
Правки:
  3.1. CHECK_INTERVAL = 10 секунд
  3.2. Убрана зависимость от CoinGecko — мониторим все пары MEXC
  3.3. PRICE_HISTORY_LENGTH = 30 (30 * 10s = 5 минут истории)
       Детектим памп за разные окна: 1, 2, 3, 5 минут
  3.4. Детальное логирование по каждому фильтру
  RSI FIX: RSI теперь берётся из Massive API вместо вычисления по MEXC klines
"""

import os
import sys
import time
import json
import logging
from datetime import datetime
from pathlib import Path
from typing import Dict, List, Optional, Tuple
from collections import deque

import requests
import pandas as pd


# ============================================================================
# CONFIGURATION
# ============================================================================

TG_TOKEN    = os.getenv("TG_TOKEN")
TG_CHAT_ID  = os.getenv("TG_CHAT_ID")

MEXC_FUTURES_API = "https://contract.mexc.com/api/v1/contract"

# --- Massive API (RSI) ---
MASSIVE_API_KEY  = "Dj6PCONVVJNFsVEKdQ2EUaQgXpT3WGfW"
MASSIVE_RSI_URL  = "https://api.massive.com/v1/indicators/rsi"

# 3.1: интервал 10 секунд
CHECK_INTERVAL         = 10

PRICE_CHANGE_THRESHOLD = 7.0
RSI_PERIOD             = 14

RSI_1H_THRESHOLD        = 65
RSI_15M_THRESHOLD       = 60
VOLUME_SPIKE_MULTIPLIER = 1.5

WICK_RATIO_MIN         = 0.3

MACD_FAST              = 12
MACD_SLOW              = 26
MACD_SIGNAL_PERIOD     = 9

COOLDOWN_MINUTES       = 45
RSI_REFRESH_SECONDS    = 300

# 3.2: только MEXC, кэш 12 часов
SYMBOL_CACHE_TTL       = 43200

# 3.3: 30 точек * 10с = 5 минут истории
PRICE_HISTORY_LENGTH   = 30

# Окна детекции пампа (в количестве циклов при CHECK_INTERVAL=10s)
# 6 = 1 мин, 12 = 2 мин, 18 = 3 мин, 30 = 5 мин
PUMP_WINDOWS           = [6, 12, 18, 30]

KLINE_REQUEST_DELAY    = 0.15
STATE_FILE             = Path("bot_state.json")
REQUEST_TIMEOUT        = 10
MAX_RETRIES            = 3


# ============================================================================
# LOGGING
# ============================================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)


# ============================================================================
# GLOBAL STATE
# ============================================================================

price_history:  Dict[str, List[float]] = {}
volume_history: Dict[str, List[float]] = {}
rsi_cache:      Dict[str, Dict]        = {}
macd_cache:     Dict[str, Dict]        = {}
cooldown_dict:  Dict[str, float]       = {}

_cached_symbols:      List[str] = []
_symbols_last_update: float     = 0.0
_kline_request_times: deque     = deque(maxlen=20)


# ============================================================================
# STATE PERSISTENCE
# ============================================================================

def save_state():
    try:
        state = {
            "price_history":  price_history,
            "volume_history": volume_history,
            "cooldown_dict":  cooldown_dict,
            "saved_at":       time.time(),
        }
        STATE_FILE.write_text(json.dumps(state))
    except Exception as e:
        logger.warning(f"Failed to save state: {e}")


def load_state():
    global price_history, volume_history, cooldown_dict
    if not STATE_FILE.exists():
        logger.info("No state file found, starting fresh")
        return
    try:
        state   = json.loads(STATE_FILE.read_text())
        age_min = (time.time() - state.get("saved_at", 0)) / 60
        if age_min > 10:
            logger.info(f"State file {age_min:.0f}m old — ignoring")
            return
        price_history  = dict(state.get("price_history", {}))
        volume_history = dict(state.get("volume_history", {}))
        now = time.time()
        cooldown_dict = {
            k: v for k, v in state.get("cooldown_dict", {}).items()
            if now - v < COOLDOWN_MINUTES * 60
        }
        logger.info(
            f"State loaded: {len(price_history)} symbols, "
            f"{len(cooldown_dict)} cooldowns (saved {age_min:.1f}m ago)"
        )
    except Exception as e:
        logger.warning(f"Failed to load state: {e}")


# ============================================================================
# UTILITIES
# ============================================================================

def validate_env():
    if not TG_TOKEN or not TG_CHAT_ID:
        logger.error("Missing TG_TOKEN or TG_CHAT_ID")
        sys.exit(1)
    logger.info("Environment variables validated")


def make_request(url: str, params: Optional[Dict] = None) -> Optional[Dict]:
    for attempt in range(MAX_RETRIES):
        try:
            response = requests.get(url, params=params, timeout=REQUEST_TIMEOUT)
            if response.status_code == 429:
                wait = int(response.headers.get("Retry-After", 5))
                logger.warning(f"Rate limited (429), waiting {wait}s...")
                time.sleep(wait)
                continue
            response.raise_for_status()
            return response.json()
        except requests.exceptions.RequestException as e:
            logger.warning(f"Request failed (attempt {attempt + 1}/{MAX_RETRIES}): {e}")
            if attempt < MAX_RETRIES - 1:
                time.sleep(2 ** attempt)
    logger.error(f"All retries exhausted for: {url}")
    return None


def make_kline_request(url: str, params: Optional[Dict] = None) -> Optional[Dict]:
    """Rate-limited запрос к /kline."""
    now = time.time()
    _kline_request_times.append(now)
    recent = [t for t in _kline_request_times if now - t < 2.0]
    time.sleep(KLINE_REQUEST_DELAY * 3 if len(recent) >= 18 else KLINE_REQUEST_DELAY)
    return make_request(url, params)


def send_telegram(message: str) -> bool:
    try:
        url = f"https://api.telegram.org/bot{TG_TOKEN}/sendMessage"
        resp = requests.post(
            url,
            json={
                "chat_id": TG_CHAT_ID,
                "text": message,
                "parse_mode": "HTML",
                "disable_web_page_preview": True,
            },
            timeout=REQUEST_TIMEOUT,
        )
        resp.raise_for_status()
        logger.info("Telegram alert sent")
        return True
    except requests.exceptions.RequestException as e:
        logger.error(f"Telegram send failed: {e}")
        return False


def is_cooldown_active(symbol: str) -> bool:
    if symbol not in cooldown_dict:
        return False
    if time.time() - cooldown_dict[symbol] < COOLDOWN_MINUTES * 60:
        return True
    del cooldown_dict[symbol]
    return False


def set_cooldown(symbol: str):
    cooldown_dict[symbol] = time.time()
    logger.info(f"Cooldown set for {symbol} ({COOLDOWN_MINUTES}m)")


def format_price(price: float) -> str:
    if price >= 1:
        return f"{price:.4f}"
    return f"{price:.8f}".rstrip("0").rstrip(".")


def format_volume(vol: float) -> str:
    if vol >= 1_000_000:
        return f"{vol / 1_000_000:.1f}M$"
    if vol >= 1_000:
        return f"{vol / 1_000:.1f}K$"
    return f"{vol:.0f}$"


# ============================================================================
# 3.2: SYMBOL INITIALIZATION — только MEXC, без CoinGecko
# ============================================================================

def initialize_symbols() -> List[str]:
    """
    Получаем все активные USDT-пары с MEXC.
    Кэш 12 часов — не блокирует основной цикл надолго.
    """
    global _cached_symbols, _symbols_last_update

    now = time.time()
    if _cached_symbols and (now - _symbols_last_update) < SYMBOL_CACHE_TTL:
        return _cached_symbols

    logger.info("Обновление списка символов с MEXC...")
    data = make_request(f"{MEXC_FUTURES_API}/detail")
    if not data or not data.get("data"):
        logger.error("Не удалось получить контракты MEXC")
        return _cached_symbols  # возвращаем старый список если есть

    symbols = []
    for contract in data["data"]:
        sym = contract.get("symbol", "")
        if sym.endswith("_USDT"):
            symbols.append(sym.replace("_USDT", "USDT"))

    # Чистим историю делистингованных
    delisted = set(price_history.keys()) - set(symbols)
    for sym in delisted:
        price_history.pop(sym, None)
        volume_history.pop(sym, None)
        rsi_cache.pop(sym, None)
        macd_cache.pop(sym, None)

    _cached_symbols      = symbols
    _symbols_last_update = now
    logger.info(f"Мониторинг {len(symbols)} символов MEXC")
    return symbols


# ============================================================================
# PRICE + VOLUME UPDATE
# ============================================================================

def update_prices(symbols: List[str]) -> Dict[str, Dict]:
    data = make_request(f"{MEXC_FUTURES_API}/ticker")
    if not data or not data.get("data"):
        return {}

    ticker_map: Dict[str, Dict] = {}
    for entry in data["data"]:
        sym = entry.get("symbol", "")
        if not sym:
            continue
        clean = sym.replace("_USDT", "USDT")
        try:
            price       = float(entry.get("lastPrice") or 0)
            amount_usdt = float(entry.get("amount24", 0) or 0)
            if price > 0:
                ticker_map[clean] = {"price": price, "amount_usdt": amount_usdt}
        except (ValueError, TypeError):
            pass

    result: Dict[str, Dict] = {}
    for symbol in symbols:
        entry = ticker_map.get(symbol)
        if not entry:
            continue
        price       = entry["price"]
        amount_usdt = entry["amount_usdt"]
        result[symbol] = {"price": price, "amount_usdt": amount_usdt}

        ph = price_history.setdefault(symbol, [])
        ph.append(price)
        if len(ph) > PRICE_HISTORY_LENGTH:
            del ph[:-PRICE_HISTORY_LENGTH]

        vh = volume_history.setdefault(symbol, [])
        vh.append(amount_usdt)
        if len(vh) > 30:
            del vh[:-30]

    return result


# ============================================================================
# INDICATORS
# ============================================================================

def calculate_pump(symbol: str) -> Tuple[Optional[float], int]:
    """
    3.3: Проверяем памп за разные окна (PUMP_WINDOWS).
    Возвращает (max_change, best_window) — лучший памп среди всех окон.
    """
    history = price_history.get(symbol, [])
    if not history:
        return None, 0

    best_change = None
    best_window = 0

    for window in PUMP_WINDOWS:
        if len(history) < window:
            continue
        price_ago = history[-window]
        price_now = history[-1]
        if price_ago == 0:
            continue
        change = ((price_now - price_ago) / price_ago) * 100
        if best_change is None or change > best_change:
            best_change = change
            best_window = window

    return best_change, best_window


def check_volume_and_wick(symbol: str) -> Tuple[bool, Optional[float], Optional[float]]:
    """
    Получает 5-минутные свечи.
    Возвращает (volume_spike_ok, candle_vol_usdt, wick_ratio).
    """
    mexc_symbol = symbol.replace("USDT", "_USDT")
    data = make_kline_request(
        f"{MEXC_FUTURES_API}/kline/{mexc_symbol}",
        {"interval": "Min5", "limit": 11},
    )
    if not data or not data.get("data"):
        return True, None, None

    candles = sorted(data["data"], key=lambda x: x[0])
    if len(candles) < 3:
        return True, None, None

    try:
        vols = [float(c[6]) for c in candles]
    except (IndexError, ValueError):
        try:
            vols = [float(c[5]) for c in candles]
        except Exception:
            return True, None, None

    last_vol = vols[-1]
    avg_vol  = sum(vols[:-1]) / len(vols[:-1]) if vols[:-1] else 0
    vol_spike_ok = (avg_vol == 0) or (last_vol / avg_vol >= VOLUME_SPIKE_MULTIPLIER)

    wick_ratio = None
    try:
        last = candles[-1]
        high  = float(last[3])
        low   = float(last[4])
        close = float(last[2])
        rng   = high - low
        if rng > 0:
            wick_ratio = (high - close) / rng
    except (IndexError, ValueError, ZeroDivisionError):
        pass

    return vol_spike_ok, last_vol, wick_ratio


# ============================================================================
# RSI — Massive API
# ============================================================================

def mexc_to_massive_ticker(symbol: str) -> str:
    """
    Конвертирует тикер MEXC в формат Massive API.
    BTCUSDT  → X:BTCUSD
    ETHUSDT  → X:ETHUSD
    SOLUSDT  → X:SOLUSD
    """
    base = symbol.replace("USDT", "")
    return f"X:{base}USD"


def _fetch_massive_rsi(symbol: str, timespan: str) -> Optional[float]:
    """
    Запрашивает последнее значение RSI у Massive API.

    Args:
        symbol:   тикер MEXC (напр. BTCUSDT)
        timespan: 'hour' для RSI-1H, 'minute' для RSI-15M
    Returns:
        float RSI или None при ошибке
    """
    ticker = mexc_to_massive_ticker(symbol)
    url    = f"{MASSIVE_RSI_URL}/{ticker}"
    params = {
        "timespan":    timespan,
        "window":      str(RSI_PERIOD),
        "series_type": "close",
        "order":       "desc",
        "limit":       "1",
        "apiKey":      MASSIVE_API_KEY,
    }

    data = make_request(url, params)
    if not data:
        logger.debug(f"[Massive RSI] нет ответа для {symbol} ({timespan})")
        return None

    status = data.get("status", "")
    if status != "OK":
        logger.warning(f"[Massive RSI] status={status} для {symbol} ({timespan})")
        return None

    try:
        values = data["results"]["values"]
        if not values:
            logger.debug(f"[Massive RSI] пустой values для {symbol} ({timespan})")
            return None
        rsi_val = float(values[0]["value"])
        logger.debug(f"[Massive RSI] {symbol} {timespan}: {rsi_val:.2f}")
        return rsi_val
    except (KeyError, IndexError, TypeError, ValueError) as e:
        logger.warning(f"[Massive RSI] не удалось разобрать ответ для {symbol}: {e}")
        return None


def get_rsi(symbol: str) -> Tuple[Optional[float], Optional[float]]:
    """
    Возвращает (rsi_1h, rsi_15m) из Massive API с кэшированием.
    Кэш обновляется раз в RSI_REFRESH_SECONDS (300 с).
    При ошибке запроса отдаёт старые кэшированные значения.
    """
    now    = time.time()
    cached = rsi_cache.get(symbol)

    if cached and (now - cached["last_update"]) < RSI_REFRESH_SECONDS:
        return cached.get("1h"), cached.get("15m")

    # RSI(1H) — часовые свечи
    rsi_1h = _fetch_massive_rsi(symbol, "hour")

    # RSI(15M) — минутные свечи (ближайший доступный таймфрейм к 15-мин)
    rsi_15m = _fetch_massive_rsi(symbol, "minute")

    # Фолбэк: если API не ответил — берём из кэша
    if rsi_1h is None and cached:
        rsi_1h = cached.get("1h")
        if rsi_1h is not None:
            logger.debug(f"[RSI] {symbol} RSI(1H) из кэша: {rsi_1h:.2f}")

    if rsi_15m is None and cached:
        rsi_15m = cached.get("15m")
        if rsi_15m is not None:
            logger.debug(f"[RSI] {symbol} RSI(15M) из кэша: {rsi_15m:.2f}")

    rsi_cache[symbol] = {
        "1h":         rsi_1h,
        "15m":        rsi_15m,
        "last_update": now,
    }
    return rsi_1h, rsi_15m


# ============================================================================
# MACD
# ============================================================================

def compute_macd_values(closes: List[float]) -> Tuple[Optional[float], Optional[float], Optional[float]]:
    if len(closes) < MACD_SLOW + MACD_SIGNAL_PERIOD:
        return None, None, None
    df        = pd.DataFrame({"close": closes})
    ema_fast  = df["close"].ewm(span=MACD_FAST,        adjust=False).mean()
    ema_slow  = df["close"].ewm(span=MACD_SLOW,        adjust=False).mean()
    macd_line = ema_fast - ema_slow
    sig_line  = macd_line.ewm(span=MACD_SIGNAL_PERIOD, adjust=False).mean()
    histogram = macd_line - sig_line
    return float(macd_line.iloc[-1]), float(sig_line.iloc[-1]), float(histogram.iloc[-1])


def get_macd_5m(symbol: str) -> Dict:
    now    = time.time()
    cached = macd_cache.get(symbol)
    if cached and (now - cached["last_update"]) < RSI_REFRESH_SECONDS:
        return cached

    mexc_symbol = symbol.replace("USDT", "_USDT")
    data = make_kline_request(
        f"{MEXC_FUTURES_API}/kline/{mexc_symbol}",
        {"interval": "Min5", "limit": MACD_SLOW + MACD_SIGNAL_PERIOD + 10},
    )
    if not data or not data.get("data"):
        return cached or {}

    candles = sorted(data["data"], key=lambda x: x[0])
    try:
        # [timestamp, open, close, high, low, ...] — индекс 2 это CLOSE
        closes = [float(c[2]) for c in candles]
    except Exception:
        return cached or {}

    macd, signal, hist = compute_macd_values(closes)
    _, _, prev_hist    = compute_macd_values(closes[:-1]) if len(closes) > 1 else (None, None, None)

    result = {"macd": macd, "signal": signal, "hist": hist, "prev_hist": prev_hist, "last_update": now}
    macd_cache[symbol] = result
    return result


def is_macd_bearish(symbol: str) -> Tuple[bool, str]:
    m = get_macd_5m(symbol)
    if not m or m.get("macd") is None:
        return True, "N/A"

    macd, signal, hist, prev_hist = m["macd"], m["signal"], m["hist"], m.get("prev_hist")
    hist_declining    = (prev_hist is not None) and (hist < prev_hist)
    macd_below_signal = macd < signal
    is_bearish        = hist_declining or macd_below_signal

    parts = []
    if hist_declining:
        parts.append(f"hist↓({prev_hist:.4f}→{hist:.4f})")
    if macd_below_signal:
        parts.append("MACD<Sig")
    return is_bearish, " ".join(parts) if parts else f"hist={hist:.4f}"


# ============================================================================
# SIGNAL CHECK
# 3.4: детальное логирование по каждому фильтру
# ============================================================================

def check_signal(symbol: str, price: float, amount_usdt: float) -> bool:
    if is_cooldown_active(symbol):
        return False

    try:
        # 1. Памп >= 7% хотя бы в одном из окон?
        change, best_window = calculate_pump(symbol)

        if change is None:
            logger.debug(f"{symbol}: недостаточно истории цен")
            return False

        if change < PRICE_CHANGE_THRESHOLD:
            logger.debug(f"{symbol}: памп {change:.2f}% < {PRICE_CHANGE_THRESHOLD}% (окно {best_window})")
            return False

        window_sec = best_window * CHECK_INTERVAL
        logger.info(f"{symbol}: 🔥 памп {change:.2f}% за {window_sec}с — проверяем фильтры...")

        # 2. Спайк объёма + данные фитиля (один запрос)
        vol_spike_ok, candle_vol, wick_ratio = check_volume_and_wick(symbol)

        if not vol_spike_ok:
            logger.info(f"{symbol}: ❌ нет спайка объёма (< {VOLUME_SPIKE_MULTIPLIER}x)")
            return False
        logger.info(f"{symbol}: ✅ спайк объёма OK | wick={wick_ratio}")

        # 3. Фитиль >= 30%
        if wick_ratio is not None and wick_ratio < WICK_RATIO_MIN:
            logger.info(f"{symbol}: ❌ фитиль {wick_ratio:.2f} < {WICK_RATIO_MIN}")
            return False
        logger.info(f"{symbol}: ✅ фитиль OK ({wick_ratio})")

        # 4. RSI фильтры — Massive API
        rsi_1h, rsi_15m = get_rsi(symbol)

        if rsi_1h is None:
            logger.info(f"{symbol}: ❌ RSI(1H) недоступен (Massive API не ответил)")
            return False
        if rsi_1h < RSI_1H_THRESHOLD:
            logger.info(f"{symbol}: ❌ RSI(1H) {rsi_1h:.1f} < {RSI_1H_THRESHOLD}")
            return False
        logger.info(f"{symbol}: ✅ RSI(1H) {rsi_1h:.1f} OK")

        if rsi_15m is not None and rsi_15m < RSI_15M_THRESHOLD:
            logger.info(f"{symbol}: ❌ RSI(15M) {rsi_15m:.1f} < {RSI_15M_THRESHOLD}")
            return False
        logger.info(f"{symbol}: ✅ RSI(15M) {rsi_15m} OK")

        # 5. MACD(5M) медвежий?
        macd_ok, macd_reason = is_macd_bearish(symbol)
        if not macd_ok:
            logger.info(f"{symbol}: ❌ MACD не медвежий ({macd_reason})")
            return False
        logger.info(f"{symbol}: ✅ MACD OK ({macd_reason})")

        # --- СИГНАЛ ---
        clean       = symbol.replace("USDT", "")
        price_start = price_history[symbol][-best_window]
        mexc_link   = f"https://futures.mexc.com/exchange/{clean}_USDT"
        display_vol = format_volume(candle_vol if candle_vol else amount_usdt)
        rsi_15m_str = f"{rsi_15m:.1f}" if rsi_15m is not None else "N/A"
        wick_str    = f"{wick_ratio:.2f}" if wick_ratio is not None else "N/A"

        message = (
            f"#<b>{clean}</b> 🟢 Pump: <b>{change:.2f}%</b>\n"
            f"({format_price(price_start)} → {format_price(price)})\n"
            f"$ Trade: 🔵 Mexc\n"
            f"x20 {display_vol}\n"
            f"📊 RSI(1H): <b>{rsi_1h:.1f}</b> | RSI(15M): <b>{rsi_15m_str}</b>\n"
            f"🕯 Wick: <b>{wick_str}</b> | MACD: <b>{macd_reason}</b>\n"
            f"🔗 <a href='{mexc_link}'>{clean}_USDT Futures</a>"
        )

        if send_telegram(message):
            logger.info(
                f"🚀 СИГНАЛ: {symbol} | Pump: {change:.2f}% за {window_sec}с | "
                f"RSI(1H): {rsi_1h:.1f} | RSI(15M): {rsi_15m_str} | Vol: {display_vol}"
            )
            set_cooldown(symbol)
            return True

    except Exception as e:
        logger.error(f"Ошибка сигнала для {symbol}: {e}")

    return False


# ============================================================================
# MAIN LOOP
# ============================================================================

def main_loop():
    logger.info("=" * 60)
    logger.info("MEXC Crypto Pump Monitor Bot — v4 (RSI fix)")
    logger.info("=" * 60)

    validate_env()
    load_state()

    logger.info("Конфигурация:")
    logger.info(f"  Интервал цикла     : {CHECK_INTERVAL}s")
    logger.info(f"  История цен        : {PRICE_HISTORY_LENGTH} точек = {PRICE_HISTORY_LENGTH * CHECK_INTERVAL}s")
    logger.info(f"  Окна пампа         : {[w * CHECK_INTERVAL for w in PUMP_WINDOWS]}s")
    logger.info(f"  Порог пампа        : {PRICE_CHANGE_THRESHOLD}%")
    logger.info(f"  RSI(1H) порог      : {RSI_1H_THRESHOLD}")
    logger.info(f"  RSI(15M) порог     : {RSI_15M_THRESHOLD}")
    logger.info(f"  RSI источник       : Massive API ({MASSIVE_RSI_URL})")
    logger.info(f"  Volume spike       : {VOLUME_SPIKE_MULTIPLIER}x")
    logger.info(f"  Wick ratio мин     : {WICK_RATIO_MIN}")
    logger.info(f"  MACD(5M) фильтр    : {MACD_FAST}/{MACD_SLOW}/{MACD_SIGNAL_PERIOD}")
    logger.info(f"  Кулдаун            : {COOLDOWN_MINUTES}m")
    logger.info(f"  Источник символов  : только MEXC (без CoinGecko)")
    logger.info("=" * 60)

    send_telegram(
        "🤖 <b>Pump Monitor v4 (RSI fix) запущен</b>\n\n"
        f"Все пары MEXC Futures | интервал {CHECK_INTERVAL}s\n"
        f"Памп: {PRICE_CHANGE_THRESHOLD}% | окна: {[w * CHECK_INTERVAL for w in PUMP_WINDOWS]}s\n"
        f"RSI(1H) >= {RSI_1H_THRESHOLD} | RSI(15M) >= {RSI_15M_THRESHOLD}\n"
        f"RSI источник: Massive API\n"
        f"Wick >= {WICK_RATIO_MIN} | MACD(5M) медвежий"
    )

    cycle        = 0
    save_every_n = 30   # каждые 30 циклов * 10s = каждые 5 минут

    while True:
        try:
            cycle += 1
            t_start = time.time()

            # Обновляем символы (кэш 12ч — почти никогда не блокирует)
            symbols = initialize_symbols()
            if not symbols:
                logger.warning("Нет символов, ждём следующий цикл")
                time.sleep(CHECK_INTERVAL)
                continue

            ticker_data = update_prices(symbols)

            signals = 0
            for symbol in symbols:
                try:
                    entry = ticker_data.get(symbol)
                    if not entry:
                        continue
                    if check_signal(symbol, entry["price"], entry["amount_usdt"]):
                        signals += 1
                except Exception as e:
                    logger.error(f"Ошибка для {symbol}: {e}")
                    continue

            if cycle % save_every_n == 0:
                save_state()

            elapsed = time.time() - t_start
            sleep_time = max(0, CHECK_INTERVAL - elapsed)

            if cycle % 6 == 0:  # логируем каждую минуту
                logger.info(
                    f"Цикл #{cycle} | {datetime.now().strftime('%H:%M:%S')} | "
                    f"{len(ticker_data)} монет | {signals} сигнал(ов) | {elapsed:.1f}s"
                )

            time.sleep(sleep_time)

        except KeyboardInterrupt:
            logger.info("Бот остановлен пользователем")
            save_state()
            send_telegram("🛑 <b>Бот остановлен</b>\n\nMEXC Pump Monitor завершил работу.")
            break

        except Exception as e:
            logger.error(f"Критическая ошибка: {e}")
            save_state()
            time.sleep(CHECK_INTERVAL)


# ============================================================================
# ENTRY POINT
# ============================================================================

if __name__ == "__main__":
    main_loop()
