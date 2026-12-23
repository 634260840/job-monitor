# -*- coding: utf-8 -*-
"""
小韩均线回踩买点监控
====================
运行模式：
1. 全市场正式监控：
   FORCE_TEST 留空
2. 只扫描指定股票：
   FORCE_TEST=匹配
   TEST_CODES=601018,600626,600801,600519
3. 强制发送一条测试消息：
   FORCE_TEST=买

说明：
- 只输出最终通过过滤、且未去重的信号。
- 所有信号合并为一条钉钉消息发送，避免触发每分钟消息数量限制。
- 单只股票异常不会中断全市场扫描。
- 本文件沿用此前策略条件；如果通达信公式条件与当前实现不同，
  仍需以通达信公式为准替换 calculate_raw_condition()。
"""

import os
import sys
import json
import time
import glob
import struct
import requests
import pandas as pd

from datetime import datetime, time as dtime, timezone, timedelta


# ============================================================
# 基础配置
# ============================================================
CN_TZ = timezone(timedelta(hours=8))
BASE_DIR = os.path.dirname(os.path.abspath(__file__))

TDX_DIR = os.environ.get("TDX_DIR", r"D:\new_tdx").strip()
CACHE_DIR = os.environ.get(
    "CACHE_DIR",
    os.path.join(BASE_DIR, "cache_all")
).strip()
SEEN_FILE = os.environ.get(
    "SEEN_FILE",
    os.path.join(BASE_DIR, "seen_xiaohan_ma.json")
).strip()
SIGNAL_FILE = os.environ.get(
    "SIGNAL_FILE",
    os.path.join(BASE_DIR, "小韩MA信号记录.txt")
).strip()
CANDIDATE_FILE = os.environ.get(
    "CANDIDATE_FILE",
    os.path.join(BASE_DIR, "小韩MA盘中候选.txt")
).strip()

PUSH_TYPE = os.environ.get("PUSH_TYPE", "").strip().lower()
PUSH_URL = os.environ.get("PUSH_URL", "").strip()

FORCE_TEST = os.environ.get("FORCE_TEST", "").strip()
TEST_CODES = [
    x.strip()
    for x in os.environ.get(
        "TEST_CODES",
        "601018,600626,600801,600519"
    ).split(",")
    if x.strip()
]

MATCH_ONCE = os.environ.get("MATCH_ONCE", "").strip().lower() in {
    "1", "true", "yes", "y", "on"
}
if not MATCH_ONCE and FORCE_TEST in {"匹配", "match"}:
    MATCH_ONCE = True

SCAN_ONCE = os.environ.get("SCAN_ONCE", "true").strip().lower() in {
    "1", "true", "yes", "y", "on"
}
FORCE_TRADING_TIME = os.environ.get(
    "FORCE_TRADING_TIME", "false"
).strip().lower() in {"1", "true", "yes", "y", "on"}
ALLOW_ONLINE_DAILY = os.environ.get(
    "ALLOW_ONLINE_DAILY", "true"
).strip().lower() in {"1", "true", "yes", "y", "on"}
ENABLE_FINANCIAL_FILTER = os.environ.get(
    "ENABLE_FINANCIAL_FILTER", "false"
).strip().lower() in {"1", "true", "yes", "y", "on"}
ENABLE_TURNOVER_FILTER = os.environ.get(
    "ENABLE_TURNOVER_FILTER", "false"
).strip().lower() in {"1", "true", "yes", "y", "on"}

# 钉钉合并发送配置
DINGTALK_MAX_ITEMS = int(os.environ.get("DINGTALK_MAX_ITEMS", "20").strip() or 20)
DINGTALK_RETRY_WAIT = float(os.environ.get("DINGTALK_RETRY_WAIT", "20").strip() or 20)
DINGTALK_MAX_RETRY = int(os.environ.get("DINGTALK_MAX_RETRY", "3").strip() or 3)

# 策略参数
MIN_PRICE = 2.0
FLASH_CRASH_DAYS = 15
FLASH_CRASH_LIMIT = 0.92
PULLBACK_DAYS = 8
PULLBACK_LOW = 0.96
PULLBACK_HIGH = 1.03
VOL_MA_SHORT = 5
VOL_MA_LONG = 20
VOL_LOW_RATIO = 0.8
VOL_HIGH_RATIO = 2.5
VOL_RISE_RATIO = 1.05
KDJ_N = 9
KDJ_M1 = 3
KDJ_M2 = 3
KDJ_K_MIN = 45
KDJ_K_MAX = 88
SIGNAL_COOLDOWN_BARS = 10

os.makedirs(CACHE_DIR, exist_ok=True)


# ============================================================
# 时间工具
# ============================================================
def now_cn():
    return datetime.now(CN_TZ)


def market_phase(dt=None):
    dt = dt or now_cn()
    if dt.weekday() >= 5:
        return "closed"

    t = dt.time()
    if dtime(9, 15) <= t < dtime(9, 25):
        return "call_auction"
    if dtime(9, 25) <= t < dtime(9, 30):
        return "pre_open"
    if dtime(9, 30) <= t < dtime(11, 30):
        return "morning"
    if dtime(11, 30) <= t < dtime(13, 0):
        return "lunch_break"
    if dtime(13, 0) <= t < dtime(14, 57):
        return "afternoon"
    if dtime(14, 57) <= t <= dtime(15, 0):
        return "close_auction"
    if dtime(15, 0) < t <= dtime(16, 30):
        return "after_close"
    return "closed"


def is_trading_time(dt=None):
    return market_phase(dt) in {
        "call_auction",
        "morning",
        "afternoon",
        "close_auction",
    }


# ============================================================
# 代码格式
# ============================================================
def normalize_code(code):
    if code is None:
        return ""

    code = str(code).strip().lower()
    if "." in code:
        left, right = code.split(".", 1)
        if right in {"sh", "sz", "bj"}:
            return f"{right}{left.zfill(6)}"
        if left in {"sh", "sz", "bj"}:
            return f"{left}{right.zfill(6)}"

    if code.startswith(("sh", "sz", "bj")) and len(code) == 8:
        return code

    digits = "".join(ch for ch in code if ch.isdigit()).zfill(6)
    if digits.startswith(("60", "68", "90", "11", "13", "50", "51", "56", "58")):
        return f"sh{digits}"
    if digits.startswith(("00", "30", "20", "12", "15", "16", "18")):
        return f"sz{digits}"
    if digits.startswith(("43", "83", "87", "88", "92")):
        return f"bj{digits}"
    return f"sh{digits}"


def bare_code(code):
    return normalize_code(code)[2:]


def market_prefix(code):
    return normalize_code(code)[:2]


# ============================================================
# 数据清洗
# ============================================================
def clean_price_volume_data(df):
    """统一清洗日期、价格、成交量和成交额。"""
    if df is None or df.empty:
        return pd.DataFrame()

    df = df.copy()

    if "date" in df.columns:
        df["date"] = pd.to_datetime(df["date"], errors="coerce")
        df = df[df["date"].notna()]
        df = df.drop_duplicates(subset=["date"], keep="last")
        df = df.sort_values("date").reset_index(drop=True)

    numeric_cols = [
        "open", "high", "low", "close",
        "volume", "amount",
        "MA5", "MA10", "MA20", "MA30", "MA60",
        "VOL_MA5", "VOL_MA20",
        "K", "D", "J", "MA20_BIAS",
    ]

    for col in numeric_cols:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")

    for col in ("open", "high", "low", "close"):
        if col in df.columns:
            df.loc[df[col] <= 0, col] = pd.NA

    if "volume" in df.columns:
        df.loc[df["volume"] < 0, "volume"] = pd.NA
        df["volume"] = df["volume"].fillna(0)

    if "amount" in df.columns:
        df.loc[df["amount"] < 0, "amount"] = pd.NA

    return df


def safe_float(value, default=None):
    try:
        if value is None or pd.isna(value):
            return default
        return float(value)
    except (TypeError, ValueError):
        return default


# ============================================================
# 通达信日线读取
# ============================================================
def parse_tdx_day(file_path):
    rows = []
    try:
        with open(file_path, "rb") as f:
            data = f.read()

        for i in range(0, len(data) - 31, 32):
            block = data[i:i + 32]
            date_int = struct.unpack("<I", block[0:4])[0]
            open_p = struct.unpack("<I", block[4:8])[0] / 100.0
            high_p = struct.unpack("<I", block[8:12])[0] / 100.0
            low_p = struct.unpack("<I", block[12:16])[0] / 100.0
            close_p = struct.unpack("<I", block[16:20])[0] / 100.0
            amount = struct.unpack("<f", block[20:24])[0]
            volume = struct.unpack("<I", block[24:28])[0]

            date_str = str(date_int)
            if len(date_str) != 8:
                continue

            rows.append({
                "date": date_str,
                "open": open_p,
                "high": high_p,
                "low": low_p,
                "close": close_p,
                "amount": amount,
                "volume": volume,
            })

        if not rows:
            return pd.DataFrame()

        df = pd.DataFrame(rows)
        return clean_price_volume_data(df)

    except Exception as exc:
        print(f"[日线读取失败] {file_path}：{exc}", flush=True)
        return pd.DataFrame()


def find_day_file(code):
    code = normalize_code(code)
    prefix = code[:2]
    digits = code[2:]
    candidates = [
        os.path.join(TDX_DIR, prefix, "lday", f"{prefix}{digits}.day"),
        os.path.join(TDX_DIR, "vipdoc", prefix, "lday", f"{prefix}{digits}.day"),
        os.path.join(TDX_DIR, "sh", "lday", f"sh{digits}.day"),
        os.path.join(TDX_DIR, "sz", "lday", f"sz{digits}.day"),
    ]
    for path in candidates:
        if os.path.exists(path):
            return path
    return None


def scan_day_files():
    result = {}
    patterns = [
        os.path.join(TDX_DIR, "sh", "lday", "*.day"),
        os.path.join(TDX_DIR, "sz", "lday", "*.day"),
        os.path.join(TDX_DIR, "bj", "lday", "*.day"),
        os.path.join(TDX_DIR, "vipdoc", "sh", "lday", "*.day"),
        os.path.join(TDX_DIR, "vipdoc", "sz", "lday", "*.day"),
        os.path.join(TDX_DIR, "vipdoc", "bj", "lday", "*.day"),
    ]

    files = []
    for pattern in patterns:
        files.extend(glob.glob(pattern))

    for file_path in files:
        name = os.path.basename(file_path).lower()
        if len(name) < 9 or not name.endswith(".day"):
            continue
        code = name[:-4]
        if code[:2] not in {"sh", "sz", "bj"}:
            continue
        result[code] = file_path

    return result


# ============================================================
# 在线日线兜底
# ============================================================
def fetch_online_daily(code, count=120):
    code = normalize_code(code)
    digits = code[2:]
    secid_prefix = "1" if code.startswith("sh") else "0"
    if code.startswith("bj"):
        secid_prefix = "0"

    secid = f"{secid_prefix}.{digits}"
    url = "https://push2his.eastmoney.com/api/qt/stock/kline/get"
    params = {
        "secid": secid,
        "fields1": "f1,f2,f3,f4,f5,f6",
        "fields2": "f51,f52,f53,f54,f55,f56,f57,f58",
        "klt": "101",
        "fqt": "1",
        "beg": "0",
        "end": "20500101",
        "lmt": str(count),
    }

    try:
        resp = requests.get(url, params=params, timeout=15)
        resp.raise_for_status()
        data = resp.json()
        klines = (data.get("data") or {}).get("klines") or []
        if not klines:
            return pd.DataFrame()

        rows = []
        for line in klines:
            parts = line.split(",")
            if len(parts) < 6:
                continue
            rows.append({
                "date": parts[0],
                "open": parts[1],
                "close": parts[2],
                "high": parts[3],
                "low": parts[4],
                "volume": parts[5],
                "amount": parts[6] if len(parts) > 6 else 0.0,
            })

        df = pd.DataFrame(rows)
        return clean_price_volume_data(df)

    except Exception as exc:
        print(f"[在线日线失败] {code}：{exc}", flush=True)
        return pd.DataFrame()


# ============================================================
# 实时行情
# ============================================================
def fetch_tencent_quotes(codes):
    if not codes:
        return {}

    normalized = [normalize_code(x) for x in codes]
    result = {}

    for i in range(0, len(normalized), 80):
        batch = normalized[i:i + 80]
        url = "https://qt.gtimg.cn/q=" + ",".join(batch)

        try:
            resp = requests.get(
                url,
                headers={"User-Agent": "Mozilla/5.0"},
                timeout=15
            )
            resp.encoding = "gbk"
            text = resp.text
        except Exception as exc:
            print(f"[腾讯行情失败] 第 {i} 批：{exc}", flush=True)
            continue

        for line in text.split(";"):
            line = line.strip()
            if not line or "=" not in line:
                continue

            try:
                left, right = line.split("=", 1)
                code = left.replace("v_", "").strip().lower()
                raw = right.strip().strip('"')
                parts = raw.split("~")
                if len(parts) < 37:
                    continue

                name = parts[1]
                price = safe_float(parts[3], 0.0)
                prev_close = safe_float(parts[4], 0.0)
                open_p = safe_float(parts[5], 0.0)
                volume = safe_float(parts[6], 0.0)
                high = safe_float(parts[33], price)
                low = safe_float(parts[34], price)

                quote_date = ""
                quote_time = ""
                if len(parts) > 31:
                    quote_date = parts[30].replace("-", "")
                    quote_time = parts[31].replace(":", "")

                result[code] = {
                    "name": name,
                    "price": price,
                    "open": open_p,
                    "high": high,
                    "low": low,
                    "volume": volume,
                    "prev_close": prev_close,
                    "date": quote_date,
                    "time": quote_time,
                }
            except Exception:
                continue

        time.sleep(0.15)

    return result


def merge_realtime_bar(df, quote, code):
    if df is None or df.empty or quote is None:
        return df

    df = df.copy()
    today = now_cn().strftime("%Y%m%d")
    quote_date = quote.get("date") or today

    try:
        qdate = pd.to_datetime(quote_date, format="%Y%m%d")
    except Exception:
        qdate = pd.Timestamp(now_cn().date())

    if "date" not in df.columns:
        return df

    last_date = df["date"].iloc[-1]
    if qdate < last_date:
        return df

    price = safe_float(quote.get("price"), 0.0)
    if price <= 0:
        return df

    open_p = safe_float(quote.get("open"), price) or price
    high = safe_float(quote.get("high"), price) or price
    low = safe_float(quote.get("low"), price) or price
    volume = safe_float(quote.get("volume"), 0.0) or 0.0

    high = max(high, open_p, price)
    low = min(low, open_p, price)

    if qdate == last_date:
        idx = df.index[-1]
        df.loc[idx, "high"] = high
        df.loc[idx, "low"] = low
        df.loc[idx, "close"] = price

        old_volume = safe_float(df.loc[idx, "volume"], 0.0) or 0.0
        if old_volume <= 0 and volume > 0:
            df.loc[idx, "volume"] = volume
        else:
            df.loc[idx, "volume"] = max(old_volume, volume)

    elif qdate > last_date:
        new_row = {
            "date": qdate,
            "open": open_p,
            "high": high,
            "low": low,
            "close": price,
            "volume": volume,
            "amount": 0.0,
        }
        df = pd.concat([df, pd.DataFrame([new_row])], ignore_index=True)

    return clean_price_volume_data(df)


# ============================================================
# 指标计算
# ============================================================
def calc_ma(df, window):
    return df["close"].rolling(window=window, min_periods=window).mean()


def calc_kdj(df, n=9, m1=3, m2=3):
    empty = pd.Series(index=df.index, dtype="float64")
    required = {"high", "low", "close"}
    if not required.issubset(df.columns):
        return empty.copy(), empty.copy(), empty.copy()

    high = pd.to_numeric(df["high"], errors="coerce")
    low = pd.to_numeric(df["low"], errors="coerce")
    close = pd.to_numeric(df["close"], errors="coerce")

    low_n = low.rolling(n, min_periods=n).min()
    high_n = high.rolling(n, min_periods=n).max()
    denom = (high_n - low_n).replace(0, pd.NA)

    rsv = (close - low_n) / denom * 100
    rsv = rsv.where(high_n.notna() & low_n.notna() & close.notna())

    k = rsv.ewm(alpha=1 / m1, adjust=False, min_periods=1).mean()
    d = k.ewm(alpha=1 / m2, adjust=False, min_periods=1).mean()
    j = 3 * k - 2 * d

    return k, d, j


def calc_indicators(df):
    df = clean_price_volume_data(df)

    for n in (5, 10, 20, 30, 60):
        df[f"MA{n}"] = calc_ma(df, n)

    df["VOL_MA5"] = df["volume"].rolling(
        VOL_MA_SHORT, min_periods=VOL_MA_SHORT
    ).mean()
    df["VOL_MA20"] = df["volume"].rolling(
        VOL_MA_LONG, min_periods=VOL_MA_LONG
    ).mean()

    k, d, j = calc_kdj(df, KDJ_N, KDJ_M1, KDJ_M2)
    df["K"] = k
    df["D"] = d
    df["J"] = j

    df["MA20_BIAS"] = (df["close"] / df["MA20"] - 1) * 100
    return df


# ============================================================
# 策略条件
# ============================================================
def calculate_raw_condition(df):
    """
    计算原始买入条件。

    注意：当前条件是根据此前文字描述实现的近似版本。
    如果通达信公式另有精确写法，应直接替换本函数。
    """
    if df is None or len(df) < 60:
        empty = pd.Series(False, index=getattr(df, "index", None))
        return empty, {}

    try:
        df = calc_indicators(df)
        i = df.index[-1]

        close = df["close"]
        open_p = df["open"]
        volume = df["volume"]

        price_ok = close > MIN_PRICE

        crash_ok = pd.Series(True, index=df.index)
        for n in range(1, FLASH_CRASH_DAYS + 1):
            if len(df) > n:
                crash_ok &= close / close.shift(n) > FLASH_CRASH_LIMIT

        pullback_ok = pd.Series(False, index=df.index)
        pullback_date = pd.Series(pd.NaT, index=df.index)

        for ma_col in ["MA20", "MA30"]:
            ma = df[ma_col]
            for n in range(1, PULLBACK_DAYS + 1):
                if len(df) <= n:
                    continue

                low = df["low"].shift(n)
                ma_value = ma.shift(n)
                touched = (
                    (low >= ma_value * PULLBACK_LOW)
                    & (low <= ma_value * PULLBACK_HIGH)
                )

                pullback_ok |= touched
                pullback_date.loc[touched & pullback_date.isna()] = df["date"].shift(n)

        bullish = close > open_p
        stand_ma = (
            (close > df["MA5"])
            & (close > df["MA10"])
            & (close > df["MA20"])
        )

        vol_ma5 = df["VOL_MA5"]
        vol_ma20 = df["VOL_MA20"]
        volume_ratio = volume / vol_ma20.replace(0, pd.NA)

        volume_ok = (
            (volume >= vol_ma20 * VOL_LOW_RATIO)
            & (volume <= vol_ma20 * VOL_HIGH_RATIO)
        )

        volume_rise = volume > volume.shift(1) * VOL_RISE_RATIO
        volume_rise &= volume <= vol_ma20 * VOL_HIGH_RATIO

        kdj_ok = (
            (df["K"] >= KDJ_K_MIN)
            & (df["K"] <= KDJ_K_MAX)
            & (df["J"] >= df["K"])
        )

        bias_ok = (
            (df["MA20_BIAS"] >= 0)
            & (df["MA20_BIAS"] <= 10)
        )

        raw = (
            price_ok
            & crash_ok
            & pullback_ok
            & bullish
            & stand_ma
            & volume_ok
            & volume_rise
            & kdj_ok
            & bias_ok
        )
        raw = raw.fillna(False)

        def last_value(col):
            return safe_float(df[col].iloc[-1])

        pullback_date_last = pullback_date.iloc[-1]
        if pd.isna(pullback_date_last):
            pullback_date_text = ""
        else:
            pullback_date_text = pd.to_datetime(pullback_date_last).strftime("%Y-%m-%d")

        detail = {
            "price_ok": bool(price_ok.iloc[-1]),
            "crash_ok": bool(crash_ok.iloc[-1]),
            "pullback_ok": bool(pullback_ok.iloc[-1]),
            "bullish": bool(bullish.iloc[-1]),
            "stand_ma": bool(stand_ma.iloc[-1]),
            "volume_ok": bool(volume_ok.iloc[-1]),
            "volume_rise": bool(volume_rise.iloc[-1]),
            "kdj_ok": bool(kdj_ok.iloc[-1]),
            "bias_ok": bool(bias_ok.iloc[-1]),
            "k": last_value("K"),
            "d": last_value("D"),
            "j": last_value("J"),
            "bias": last_value("MA20_BIAS"),
            "volume_ratio": safe_float(volume_ratio.iloc[-1]),
            "ma5": last_value("MA5"),
            "ma10": last_value("MA10"),
            "ma20": last_value("MA20"),
            "ma30": last_value("MA30"),
            "ma60": last_value("MA60"),
            "close": last_value("close"),
            "open": last_value("open"),
            "date": df["date"].iloc[-1].strftime("%Y-%m-%d"),
            "pullback_date": pullback_date_text,
        }

        missing = []
        if not detail["price_ok"]:
            missing.append("价格")
        if not detail["crash_ok"]:
            missing.append("无急跌")
        if not detail["pullback_ok"]:
            missing.append("回踩")
        if not detail["bullish"]:
            missing.append("阳线")
        if not detail["stand_ma"]:
            missing.append("站上均线")
        if not detail["volume_ok"]:
            missing.append("量能区间")
        if not detail["volume_rise"]:
            missing.append("放量")
        if not detail["kdj_ok"]:
            missing.append("KDJ")
        if not detail["bias_ok"]:
            missing.append("乖离")

        detail["missing"] = missing
        return raw, detail

    except Exception as exc:
        print(f"[指标或条件计算失败] {type(exc).__name__}: {exc}", flush=True)
        empty = pd.Series(False, index=df.index if df is not None else None)
        return empty, {
            "error": f"{type(exc).__name__}: {exc}",
            "missing": ["指标异常"],
        }


def apply_filter(raw_signal, cooldown=SIGNAL_COOLDOWN_BARS):
    if raw_signal is None or len(raw_signal) == 0:
        return raw_signal

    result = pd.Series(False, index=raw_signal.index)
    last_signal_pos = -cooldown - 1

    for pos, value in enumerate(raw_signal.fillna(False)):
        if bool(value) and pos - last_signal_pos > cooldown:
            result.iloc[pos] = True
            last_signal_pos = pos

    return result


# ============================================================
# 股票池
# ============================================================
def load_universe(day_files, quotes):
    universe = []

    for code, path in day_files.items():
        digits = bare_code(code)
        if not digits.startswith((
            "60", "00", "30", "68", "83", "87", "43", "92"
        )):
            continue

        quote = quotes.get(code, {})
        name = quote.get("name", "") or ""
        if any(x in name.upper() for x in ["ST", "*ST", "退"]):
            continue

        universe.append({
            "code": code,
            "name": name or digits,
            "path": path,
        })

    return universe


# ============================================================
# 去重状态
# ============================================================
def load_seen():
    if not os.path.exists(SEEN_FILE):
        return {}

    try:
        with open(SEEN_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)

        if isinstance(data, dict):
            return data
        if isinstance(data, list):
            return {str(x): True for x in data}
    except Exception as exc:
        print(f"[去重文件读取失败] {exc}", flush=True)

    return {}


def save_seen(seen):
    try:
        tmp = SEEN_FILE + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(seen, f, ensure_ascii=False, indent=2)
        os.replace(tmp, SEEN_FILE)
    except Exception as exc:
        print(f"[去重文件保存失败] {exc}", flush=True)


# ============================================================
# 钉钉、日志
# ============================================================
def send_dingtalk_payload(payload):
    if not PUSH_URL:
        print("[钉钉未发送] PUSH_URL 为空", flush=True)
        return False, {"errcode": -1, "errmsg": "PUSH_URL empty"}

    if PUSH_TYPE and PUSH_TYPE != "dingtalk":
        print(f"[钉钉未发送] PUSH_TYPE={PUSH_TYPE}", flush=True)
        return False, {"errcode": -1, "errmsg": "PUSH_TYPE not dingtalk"}

    try:
        resp = requests.post(PUSH_URL, json=payload, timeout=15)
        try:
            result = resp.json()
        except Exception:
            result = {"raw": resp.text}

        ok = resp.status_code == 200 and result.get("errcode", 0) == 0
        if ok:
            print("[钉钉发送成功]", flush=True)
        else:
            print(
                f"[钉钉发送失败] HTTP={resp.status_code} 结果={result}",
                flush=True
            )
        return ok, result

    except Exception as exc:
        print(f"[钉钉请求异常] {exc}", flush=True)
        return False, {"errcode": -1, "errmsg": str(exc)}


def send_dingtalk_with_retry(msg):
    """发送单条消息；遇到 660026 限流时退避重试。"""
    payload = {
        "msgtype": "text",
        "text": {"content": msg},
    }

    for attempt in range(1, DINGTALK_MAX_RETRY + 1):
        ok, result = send_dingtalk_payload(payload)
        if ok:
            return True

        if result.get("errcode") == 660026 and attempt < DINGTALK_MAX_RETRY:
            print(
                f"[钉钉限流] 第 {attempt} 次等待 "
                f"{DINGTALK_RETRY_WAIT:.0f} 秒后重试",
                flush=True
            )
            time.sleep(DINGTALK_RETRY_WAIT)
            continue

        return False

    return False


def popup_and_sound(title, msg):
    if sys.platform != "win32":
        return

    try:
        import winsound
        winsound.Beep(880, 300)
        winsound.Beep(1175, 300)
    except Exception:
        pass

    try:
        import ctypes
        ctypes.windll.user32.MessageBoxW(
            0, msg, title, 0x40 | 0x1000
        )
    except Exception:
        pass


def append_text_file(path, text):
    try:
        os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
        with open(path, "a", encoding="utf-8") as f:
            f.write(text + "\n")
    except Exception as exc:
        print(f"[日志写入失败] {path}: {exc}", flush=True)


def format_signal_block(item, index=None):
    code = item["code"]
    name = item.get("name", "")
    date = item.get("date", "")
    price = safe_float(item.get("price"), 0.0) or 0.0
    detail = item.get("detail", {})

    prefix = f"{index}. " if index is not None else ""
    lines = [
        f"{prefix}🔴 {name}（{bare_code(code)}）",
        f"信号日期：{date}｜现价：{price:.2f}",
    ]

    ma_values = []
    for col in ("ma5", "ma10", "ma20", "ma30", "ma60"):
        value = safe_float(detail.get(col))
        ma_values.append(f"{value:.2f}" if value is not None else "--")

    lines.append(
        "MA5/10/20/30/60：" + "/".join(ma_values)
    )

    if any(detail.get(x) is not None for x in ("k", "d", "j")):
        k = detail.get("k")
        d = detail.get("d")
        j = detail.get("j")
        lines.append(
            f"KDJ：K={k:.1f} D={d:.1f} J={j:.1f}"
            if all(x is not None for x in (k, d, j))
            else "KDJ：数据不完整"
        )

    bias = safe_float(detail.get("bias"))
    if bias is not None:
        lines.append(f"MA20乖离：{bias:.2f}%")

    volume_ratio = safe_float(detail.get("volume_ratio"))
    if volume_ratio is not None:
        lines.append(f"量比参考：{volume_ratio:.2f}")

    pullback_date = detail.get("pullback_date", "")
    if pullback_date:
        lines.append(f"回踩日期：{pullback_date}")

    return "\n".join(lines)


def format_combined_message(signals, title="小韩均线回踩买入信号"):
    now_text = now_cn().strftime("%Y-%m-%d %H:%M:%S")
    lines = [
        f"🔴 {title}",
        f"共 {len(signals)} 只｜扫描时间：{now_text}",
        "",
    ]

    for idx, signal in enumerate(signals, 1):
        lines.append(format_signal_block(signal, idx))
        lines.append("")

    return "\n".join(lines).rstrip()


def send_signals_combined(signals):
    """
    所有新信号合并发送。

    若数量超过 DINGTALK_MAX_ITEMS，则自动拆分多条；
    每条之间等待 2 秒，避免频率限制。
    """
    if not signals:
        print("[钉钉合并发送] 无新信号，不发送", flush=True)
        return True

    success_all = True
    batches = [
        signals[i:i + DINGTALK_MAX_ITEMS]
        for i in range(0, len(signals), DINGTALK_MAX_ITEMS)
    ]

    for batch_index, batch in enumerate(batches, 1):
        if len(batches) > 1:
            title = (
                f"小韩均线回踩买入信号 "
                f"({batch_index}/{len(batches)})"
            )
        else:
            title = "小韩均线回踩买入信号"

        msg = format_combined_message(batch, title=title)
        print("\n" + "=" * 60, flush=True)
        print(msg, flush=True)
        print("=" * 60, flush=True)

        popup_and_sound(title, msg)

        ok = send_dingtalk_with_retry(msg)
        success_all = success_all and ok

        if batch_index < len(batches):
            time.sleep(2)

    return success_all


# ============================================================
# 单只股票处理
# ============================================================
def get_daily_df(code, quote=None):
    path = find_day_file(code)
    df = pd.DataFrame()

    if path:
        df = parse_tdx_day(path)

    if (df is None or len(df) < 60) and ALLOW_ONLINE_DAILY:
        online = fetch_online_daily(code, count=120)
        if online is not None and len(online) >= 60:
            df = online

    if quote is not None:
        df = merge_realtime_bar(df, quote, code)

    if df is None or len(df) < 60:
        return None
    return df


def process_one(code, name, quote, seen, diagnostics=False):
    """
    返回 (signal, status)。
    status 取值：signal / duplicate / no_signal / insufficient_data / error。
    单股异常不抛出，避免全市场中断。
    """
    try:
        df = get_daily_df(code, quote)
        if df is None or len(df) < 60:
            if diagnostics:
                print(
                    f"[跳过] {code} {name}：有效K线不足",
                    flush=True
                )
            return None, "insufficient_data"

        raw, detail = calculate_raw_condition(df)
        if detail.get("error"):
            if diagnostics:
                print(
                    f"[指标异常] {code} {name}：{detail['error']}",
                    flush=True
                )
            return None, "error"

        filtered = apply_filter(raw)
        trigger_date = detail.get("date", "")
        price = safe_float(detail.get("close"), 0.0) or 0.0

        if not bool(filtered.iloc[-1]):
            if diagnostics:
                missing = detail.get("missing", [])
                print(
                    f"[未触发] {code} {name} "
                    f"日期={trigger_date} "
                    f"价格={price:.2f} "
                    f"原始={bool(raw.iloc[-1])} "
                    f"过滤后={bool(filtered.iloc[-1])} "
                    f"缺失={','.join(missing) if missing else '无'} "
                    f"K={detail.get('k')} "
                    f"D={detail.get('d')} "
                    f"J={detail.get('j')} "
                    f"乖离={detail.get('bias')}",
                    flush=True
                )
            return None, "no_signal"

        dedup_key = f"{bare_code(code)}|{trigger_date}"
        if dedup_key in seen:
            print(
                f"[已去重] {code} {name} {trigger_date}",
                flush=True
            )
            return None, "duplicate"

        return {
            "code": code,
            "name": name,
            "date": trigger_date,
            "price": price,
            "detail": detail,
            "dedup_key": dedup_key,
        }, "signal"

    except Exception as exc:
        print(
            f"[单只股票处理失败] {code} {name}："
            f"{type(exc).__name__}: {exc}",
            flush=True
        )
        return None, "error"


# ============================================================
# 强制测试
# ============================================================
def send_force_test():
    msg = (
        "🔴 买入信号测试\n"
        "这是一条强制测试消息，不代表真实市场信号。\n"
        f"测试时间：{now_cn().strftime('%Y-%m-%d %H:%M:%S')}"
    )
    print("\n" + "=" * 60, flush=True)
    print(msg, flush=True)
    print("=" * 60, flush=True)
    popup_and_sound("小韩均线监控测试", msg)
    send_dingtalk_with_retry(msg)


# ============================================================
# 信号落盘、去重
# ============================================================
def commit_signals(signals, seen):
    for signal in signals:
        seen[signal["dedup_key"]] = {
            "date": signal["date"],
            "name": signal["name"],
            "price": signal["price"],
            "notified_at": now_cn().isoformat(),
        }

        append_text_file(
            SIGNAL_FILE,
            f"{now_cn().strftime('%Y-%m-%d %H:%M:%S')} "
            f"{signal['code']} {signal['name']} "
            f"{signal['date']} {signal['price']:.2f}"
        )

    save_seen(seen)


def publish_signals(signals, seen):
    """
    只有钉钉批次发送成功后，才写入去重状态和信号记录。
    失败时不标记已通知，下次运行仍可重试。
    """
    if not signals:
        return True

    ok = send_signals_combined(signals)
    if ok:
        commit_signals(signals, seen)
        return True

    print(
        "[推送未完成] 本轮信号未写入去重状态，"
        "下次运行将重新尝试发送。",
        flush=True
    )
    return False


# ============================================================
# 主流程
# ============================================================
def run_once():
    start_time = time.time()

    print(
        f"[启动] 北京时间：{now_cn().strftime('%Y-%m-%d %H:%M:%S')}",
        flush=True
    )
    print(f"[模式] FORCE_TEST={FORCE_TEST or '全市场'}", flush=True)
    print(f"[时区] TZ={os.environ.get('TZ', '未设置')}", flush=True)
    print(f"[行情] PUSH_TYPE={PUSH_TYPE or '未设置'}", flush=True)

    phase = market_phase()
    print(f"[交易阶段] {phase}", flush=True)

    if FORCE_TRADING_TIME and not is_trading_time():
        print("[跳过] 当前不是 A 股交易时间", flush=True)
        return

    if FORCE_TEST == "买":
        send_force_test()
        return

    seen = load_seen()

    # 匹配模式：只处理 TEST_CODES。
    if FORCE_TEST == "匹配":
        codes = [normalize_code(x) for x in TEST_CODES if x.strip()]
        print(f"[匹配模式] 测试股票：{', '.join(codes)}", flush=True)

        quotes = fetch_tencent_quotes(codes)
        signals = []

        for code in codes:
            quote = quotes.get(code)
            name = (quote or {}).get("name", "") or bare_code(code)
            signal, status = process_one(
                code=code,
                name=name,
                quote=quote,
                seen=seen,
                diagnostics=True
            )
            if signal:
                signals.append(signal)

        if signals:
            publish_signals(signals, seen)
        else:
            print("[匹配模式] 本轮没有新的正式信号", flush=True)

        if MATCH_ONCE:
            print("[匹配模式] MATCH_ONCE=true，本轮退出", flush=True)

        print(f"[匹配完成] 正式信号 {len(signals)}", flush=True)
        return

    # 全市场正式模式。
    day_files = scan_day_files()
    print(f"[日线] 当前可用 .day 文件数：{len(day_files)}", flush=True)

    if not day_files:
        print("[错误] 没有扫描到日线文件", flush=True)
        return

    codes = list(day_files.keys())
    print(f"[股票池] day 文件股票数：{len(codes)}", flush=True)

    quotes = fetch_tencent_quotes(codes)
    print(f"[行情] 腾讯获取：{len(quotes)} 只", flush=True)

    universe = load_universe(day_files, quotes)
    print(f"[股票池] 过滤后：{len(universe)} 只", flush=True)

    signals = []
    error_count = 0

    for idx, item in enumerate(universe, 1):
        code = item["code"]
        name = item["name"]
        quote = quotes.get(code)

        signal, status = process_one(
            code=code,
            name=name,
            quote=quote,
            seen=seen,
            diagnostics=False
        )

        if status == "error":
            error_count += 1

        if signal:
            signals.append(signal)

        if idx % 500 == 0:
            print(
                f"[进度] {idx}/{len(universe)}，"
                f"当前新信号 {len(signals)}",
                flush=True
            )

    # 只推送最终通过过滤且未去重的信号，并合并发送。
    if signals:
        publish_signals(signals, seen)
    else:
        print("[扫描完成] 没有需要推送的新信号", flush=True)

    elapsed = time.time() - start_time
    print(
        f"[扫描完成] 正式信号 {len(signals)}，"
        f"异常股票 {error_count}，耗时 {elapsed:.1f} 秒",
        flush=True
    )


def main():
    try:
        run_once()
    except Exception as exc:
        print(
            f"[程序异常] {type(exc).__name__}: {exc}",
            flush=True
        )
        raise


if __name__ == "__main__":
    main()
