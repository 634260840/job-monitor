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

环境变量：
   PUSH_TYPE=dingtalk
   PUSH_URL=钉钉机器人完整地址
   SCAN_ONCE=true
   FORCE_TRADING_TIME=false
   ALLOW_ONLINE_DAILY=true
   ENABLE_FINANCIAL_FILTER=false
   ENABLE_TURNOVER_FILTER=false
   TDX_DIR=通达信日线目录
   TZ=Asia/Shanghai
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

TDX_DIR = os.environ.get(
    "TDX_DIR",
    r"D:\new_tdx"
).strip()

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
    """统一返回北京时间。"""
    return datetime.now(CN_TZ)


def market_phase(dt=None):
    """
    返回 A 股交易阶段。

    pre_open       盘前
    call_auction   开盘集合竞价
    morning        上午连续竞价
    lunch_break    午间休市
    afternoon      下午连续竞价
    close_auction  收盘集合竞价
    after_close    收盘后
    closed         非交易日或非交易时段
    """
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
    phase = market_phase(dt)
    return phase in {
        "call_auction",
        "morning",
        "afternoon",
        "close_auction",
    }


# ============================================================
# 代码格式
# ============================================================

def normalize_code(code):
    """
    支持：
    601018
    sh601018
    601018.SH
    """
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

    digits = "".join(ch for ch in code if ch.isdigit())
    digits = digits.zfill(6)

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
    code = normalize_code(code)
    return code[:2]


# ============================================================
# 数据清洗
# ============================================================

def clean_price_volume_data(df):
    """
    将价格、成交量、成交额和指标列强制转换为数值类型。

    这是解决以下错误的关键：
    pandas.errors.DataError: No numeric types to aggregate
    """
    if df is None or df.empty:
        return pd.DataFrame()

    df = df.copy()

    numeric_columns = [
        "open", "high", "low", "close",
        "volume", "amount",
        "MA5", "MA10", "MA20", "MA30", "MA60",
        "VOL_MA5", "VOL_MA20",
        "K", "D", "J",
        "MA20_BIAS",
    ]

    for col in numeric_columns:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")

    if "date" in df.columns:
        df["date"] = pd.to_datetime(df["date"], errors="coerce")
        df = df.dropna(subset=["date"])
        df = df.drop_duplicates(subset=["date"], keep="last")
        df = df.sort_values("date").reset_index(drop=True)

    required_price_cols = ["open", "high", "low", "close"]

    for col in required_price_cols:
        if col in df.columns:
            df = df[df[col].notna() & (df[col] > 0)]

    if "volume" in df.columns:
        df["volume"] = df["volume"].fillna(0)
        df.loc[df["volume"] < 0, "volume"] = 0

    if "amount" in df.columns:
        df["amount"] = df["amount"].fillna(0)
        df.loc[df["amount"] < 0, "amount"] = 0

    return df.reset_index(drop=True)


# ============================================================
# 通达信日线读取
# ============================================================

def parse_tdx_day(file_path):
    """
    解析通达信 .day 文件。

    每条记录 32 字节：
    date, open, high, low, close, amount, volume, reserved
    """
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
    """扫描通达信目录中的全部 .day 文件。"""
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
    """
    从东方财富获取前复权日线。

    注意：
    - 本地通达信通常是不复权数据；
    - 在线接口这里使用 qfq；
    - 若策略必须严格使用不复权数据，应关闭在线兜底。
    """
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
                "date": pd.to_datetime(parts[0], errors="coerce"),
                "open": float(parts[1]),
                "close": float(parts[2]),
                "high": float(parts[3]),
                "low": float(parts[4]),
                "volume": float(parts[5]),
                "amount": float(parts[6]) if len(parts) > 6 else 0.0,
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
    """
    腾讯批量实时行情。
    """
    if not codes:
        return {}

    normalized = [normalize_code(x) for x in codes]
    result = {}

    # 腾讯接口一次不要传太多代码。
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
                price = float(parts[3]) if parts[3] else 0.0
                prev_close = float(parts[4]) if parts[4] else 0.0
                open_p = float(parts[5]) if parts[5] else 0.0
                volume = float(parts[6]) if parts[6] else 0.0
                high = float(parts[33]) if len(parts) > 33 and parts[33] else price
                low = float(parts[34]) if len(parts) > 34 and parts[34] else price

                quote_date = ""
                quote_time = ""
                if len(parts) > 30:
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
    """
    将实时行情合并为当日未完成 K 线。

    如果历史数据已经包含当日，则更新最后一根；
    如果没有，则追加当日 K 线。
    """
    if df is None or df.empty or quote is None:
        return df

    df = clean_price_volume_data(df)
    today = now_cn().strftime("%Y%m%d")

    # 优先使用行情时间中的日期；没有则用北京时间日期。
    quote_date = quote.get("date") or today

    try:
        qdate = pd.to_datetime(quote_date, format="%Y%m%d")
    except Exception:
        qdate = pd.Timestamp(now_cn().date())

    if "date" not in df.columns:
        return df

    last_date = df["date"].iloc[-1]

    # 行情日期早于最后一根日期，不追加旧数据。
    if qdate < last_date:
        return df

    price = quote.get("price", 0.0)
    if price <= 0:
        return df

    open_p = quote.get("open", price) or price
    high = quote.get("high", price) or price
    low = quote.get("low", price) or price
    volume = quote.get("volume", 0.0) or 0.0

    high = max(high, open_p, price)
    low = min(low, open_p, price)

    if qdate == last_date:
        idx = df.index[-1]
        df.loc[idx, "high"] = high
        df.loc[idx, "low"] = low
        df.loc[idx, "close"] = price

        # 若历史成交量为 0，而实时成交量有效，则覆盖。
        old_volume = float(df.loc[idx, "volume"] or 0)

        if old_volume <= 0 and volume > 0:
            df.loc[idx, "volume"] = volume
        else:
            # 盘中累计成交量通常应取较大值，避免数据回退。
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

        df = pd.concat(
            [df, pd.DataFrame([new_row])],
            ignore_index=True
        )

    return clean_price_volume_data(df)


# ============================================================
# 指标计算
# ============================================================

def calc_ma(df, window):
    return (
        df["close"]
        .rolling(window=window, min_periods=window)
        .mean()
    )


def calc_kdj(df, n=9, m1=3, m2=3):
    """
    计算 KDJ。

    即使输入列被读成 object/string，也会先转换为 float64。
    遇到全部无效价格时，返回与原索引一致的空 Series。
    """
    if df is None or df.empty:
        empty = pd.Series(dtype="float64")
        return empty, empty, empty

    high = pd.to_numeric(df["high"], errors="coerce")
    low = pd.to_numeric(df["low"], errors="coerce")
    close = pd.to_numeric(df["close"], errors="coerce")

    valid = high.notna() & low.notna() & close.notna()

    k_all = pd.Series(index=df.index, dtype="float64")
    d_all = pd.Series(index=df.index, dtype="float64")
    j_all = pd.Series(index=df.index, dtype="float64")

    if not valid.any():
        return k_all, d_all, j_all

    high_v = high[valid]
    low_v = low[valid]
    close_v = close[valid]

    lowest_low = low_v.rolling(window=n, min_periods=1).min()
    highest_high = high_v.rolling(window=n, min_periods=1).max()

    denominator = highest_high - lowest_low
    denominator = denominator.replace(0, pd.NA)

    rsv = (close_v - lowest_low) / denominator * 100
    rsv = rsv.fillna(50).astype("float64")

    k = rsv.ewm(alpha=1 / m1, adjust=False).mean()
    d = k.ewm(alpha=1 / m2, adjust=False).mean()
    j = 3 * k - 2 * d

    k_all.loc[valid] = k
    d_all.loc[valid] = d
    j_all.loc[valid] = j

    return k_all, d_all, j_all


def calc_indicators(df):
    df = clean_price_volume_data(df)

    if df.empty:
        return df

    for n in (5, 10, 20, 30, 60):
        df[f"MA{n}"] = calc_ma(df, n)

    df["VOL_MA5"] = (
        df["volume"]
        .rolling(VOL_MA_SHORT, min_periods=VOL_MA_SHORT)
        .mean()
    )

    df["VOL_MA20"] = (
        df["volume"]
        .rolling(VOL_MA_LONG, min_periods=VOL_MA_LONG)
        .mean()
    )

    k, d, j = calc_kdj(df, KDJ_N, KDJ_M1, KDJ_M2)

    df["K"] = k
    df["D"] = d
    df["J"] = j

    df["MA20_BIAS"] = (
        df["close"] / df["MA20"] - 1
    ) * 100

    return df


# ============================================================
# 策略条件
# ============================================================

def safe_float(value):
    try:
        if pd.isna(value):
            return None
        return float(value)
    except Exception:
        return None


def calculate_raw_condition(df):
    """
    计算原始买入条件。

    1. 股价大于最低价格；
    2. 近 15 日没有快速暴跌；
    3. 近 8 日回踩 MA20 或 MA30；
    4. 当日企稳；
    5. 量能处于合理区间；
    6. KDJ 在指定区间；
    7. MA20 乖离不超过 10%。
    """
    if df is None or len(df) < 60:
        empty = pd.Series(False, index=getattr(df, "index", None))
        return empty, {}

    try:
        df = calc_indicators(df)
    except Exception as exc:
        print(f"[指标计算失败] {type(exc).__name__}: {exc}", flush=True)
        empty = pd.Series(False, index=df.index)
        return empty, {"error": str(exc)}

    if len(df) < 60:
        empty = pd.Series(False, index=df.index)
        return empty, {}

    close = pd.to_numeric(df["close"], errors="coerce")
    open_p = pd.to_numeric(df["open"], errors="coerce")
    volume = pd.to_numeric(df["volume"], errors="coerce").fillna(0)

    # 1. 价格过滤
    price_ok = close > MIN_PRICE

    # 2. 近 15 日没有暴跌
    crash_ok = pd.Series(True, index=df.index)

    for n in range(1, FLASH_CRASH_DAYS + 1):
        if len(df) > n:
            crash_ok &= close / close.shift(n) > FLASH_CRASH_LIMIT

    # 3. 近 8 日回踩 MA20 或 MA30
    pullback_ok = pd.Series(False, index=df.index)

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

    # 4. 当日企稳：收阳、收盘价高于开盘、收盘站上 MA5/MA10/MA20
    bullish = close > open_p

    stand_ma = (
        (close > df["MA5"])
        & (close > df["MA10"])
        & (close > df["MA20"])
    )

    # 5. 量能条件
    vol_ma5 = df["VOL_MA5"]
    vol_ma20 = df["VOL_MA20"]

    volume_ratio = volume / vol_ma20.replace(0, pd.NA)

    volume_ok = (
        (volume >= vol_ma20 * VOL_LOW_RATIO)
        & (volume <= vol_ma20 * VOL_HIGH_RATIO)
    )

    # 今日成交量相对昨日放量，但不要异常暴量
    volume_rise = volume > volume.shift(1) * VOL_RISE_RATIO
    volume_rise &= volume <= vol_ma20 * VOL_HIGH_RATIO

    # 6. KDJ 区间
    kdj_ok = (
        (df["K"] >= KDJ_K_MIN)
        & (df["K"] <= KDJ_K_MAX)
        & (df["J"] >= df["K"])
    )

    # 7. MA20 乖离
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

    raw = raw.fillna(False).astype(bool)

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
        "k": safe_float(df["K"].iloc[-1]),
        "d": safe_float(df["D"].iloc[-1]),
        "j": safe_float(df["J"].iloc[-1]),
        "bias": safe_float(df["MA20_BIAS"].iloc[-1]),
        "volume_ratio": safe_float(volume_ratio.iloc[-1]),
        "ma5": safe_float(df["MA5"].iloc[-1]),
        "ma10": safe_float(df["MA10"].iloc[-1]),
        "ma20": safe_float(df["MA20"].iloc[-1]),
        "ma30": safe_float(df["MA30"].iloc[-1]),
        "ma60": safe_float(df["MA60"].iloc[-1]),
        "close": safe_float(close.iloc[-1]),
        "date": (
            df["date"].iloc[-1].strftime("%Y-%m-%d")
            if pd.notna(df["date"].iloc[-1])
            else ""
        ),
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


def apply_filter(raw_signal, cooldown=SIGNAL_COOLDOWN_BARS):
    """
    模拟通达信 FILTER(X,N)：
    信号出现后，未来 N 根 K 线内不再出现信号。

    本实现采用：
    命中后跳过后续 cooldown 根 K 线。
    """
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
    """
    从 .day 文件生成股票池。

    排除：
    - 指数、基金、债券等非普通股票；
    - 名称中含 ST、退等风险标记的股票。

    如果名称接口没有返回，默认保留，避免误删。
    """
    universe = []

    for code, path in day_files.items():
        digits = bare_code(code)

        if not digits.startswith((
            "60", "00", "30", "68",
            "83", "87", "43", "92"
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
# 钉钉、日志、弹窗
# ============================================================

def send_dingtalk(msg):
    """发送钉钉文本消息。"""
    if not PUSH_URL:
        print("[钉钉未发送] PUSH_URL 为空", flush=True)
        return False

    if PUSH_TYPE and PUSH_TYPE != "dingtalk":
        print(f"[钉钉未发送] PUSH_TYPE={PUSH_TYPE}", flush=True)
        return False

    payload = {
        "msgtype": "text",
        "text": {
            "content": msg
        }
    }

    try:
        resp = requests.post(
            PUSH_URL,
            json=payload,
            timeout=15
        )

        try:
            result = resp.json()
        except Exception:
            result = {"raw": resp.text}

        if resp.status_code == 200 and result.get("errcode", 0) == 0:
            print("[钉钉发送成功]", flush=True)
            return True

        print(
            f"[钉钉发送失败] HTTP={resp.status_code} "
            f"结果={result}",
            flush=True
        )
        return False

    except Exception as exc:
        print(f"[钉钉请求异常] {exc}", flush=True)
        return False


def popup_and_sound(title, msg):
    """
    Windows 本地弹窗和声音。

    GitHub Actions 是 Linux，弹窗不会生效，也不会报错。
    这里不调用 send_dingtalk，避免重复推送。
    """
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
            0,
            msg,
            title,
            0x40 | 0x1000
        )
    except Exception:
        pass


def notify(title, msg, send_ding=True, popup=True):
    """统一通知入口，避免重复钉钉。"""
    print("\n" + "=" * 60, flush=True)
    print(msg, flush=True)
    print("=" * 60, flush=True)

    if popup:
        popup_and_sound(title, msg)

    if send_ding:
        send_dingtalk(msg)


def append_text_file(path, text):
    try:
        os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
        with open(path, "a", encoding="utf-8") as f:
            f.write(text + "\n")
    except Exception as exc:
        print(f"[日志写入失败] {path}: {exc}", flush=True)


def format_signal_message(item):
    code = item["code"]
    name = item.get("name", "")
    date = item.get("date", "")
    price = item.get("price", 0.0)

    detail = item.get("detail", {})

    lines = [
        f"🔴 买入信号：{name}（{bare_code(code)}）",
        f"信号日期：{date}",
        f"现价：{price:.2f}",
    ]

    if detail.get("ma5") is not None:
        lines.append(
            f"MA5/10/20/30/60："
            f"{detail['ma5']:.2f}/"
            f"{detail['ma10']:.2f}/"
            f"{detail['ma20']:.2f}/"
            f"{detail['ma30']:.2f}/"
            f"{detail['ma60']:.2f}"
        )

    if detail.get("k") is not None:
        lines.append(
            f"KDJ：K={detail['k']:.1f} "
            f"D={detail['d']:.1f} "
            f"J={detail['j']:.1f}"
        )

    if detail.get("bias") is not None:
        lines.append(f"MA20 乖离：{detail['bias']:.2f}%")

    if detail.get("volume_ratio") is not None:
        lines.append(f"量比参考：{detail['volume_ratio']:.2f}")

    lines.append(f"触发时间：{now_cn().strftime('%Y-%m-%d %H:%M:%S')}")

    return "\n".join(lines)


# ============================================================
# 单只股票处理
# ============================================================

def get_daily_df(code, quote=None):
    """
    优先本地通达信日线；
    本地不存在或数据不足时，允许在线兜底。
    """
    path = find_day_file(code)

    df = pd.DataFrame()

    if path:
        df = parse_tdx_day(path)

    # 本地数据不足，尝试在线日线。
    if (df is None or len(df) < 60) and ALLOW_ONLINE_DAILY:
        online = fetch_online_daily(code, count=120)
        if online is not None and len(online) >= 60:
            df = online

    # 合并实时行情。
    if quote is not None:
        df = merge_realtime_bar(df, quote, code)

    if df is None or len(df) < 60:
        return None

    return clean_price_volume_data(df)


def process_one(code, name, quote, seen, diagnostics=False):
    """
    处理一只股票。

    返回：
    - 有最终信号：返回 signal dict
    - 无信号：返回 None
    """
    try:
        df = get_daily_df(code, quote)

        if df is None or len(df) < 60:
            if diagnostics:
                print(
                    f"[跳过] {code} {name}：有效K线不足",
                    flush=True
                )
            return None

        raw, detail = calculate_raw_condition(df)

        if detail.get("error"):
            print(
                f"[数据异常] {code} {name}：{detail['error']}",
                flush=True
            )
            return None

        filtered = apply_filter(raw)

        trigger_date = detail.get("date", "")
        price = detail.get("close", 0.0)

        # 只有最终过滤条件成立，才算买入信号。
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
            return None

        dedup_key = f"{bare_code(code)}|{trigger_date}"

        if dedup_key in seen:
            print(
                f"[已去重] {code} {name} {trigger_date}",
                flush=True
            )
            return None

        signal = {
            "code": code,
            "name": name,
            "date": trigger_date,
            "price": price,
            "detail": detail,
            "dedup_key": dedup_key,
        }

        return signal

    except Exception as exc:
        print(
            f"[单只股票处理失败] {code} {name}："
            f"{type(exc).__name__}: {exc}",
            flush=True
        )
        return None


# ============================================================
# 强制测试
# ============================================================

def send_force_test():
    msg = (
        "🔴 买入信号测试\n"
        "这是一条强制测试消息，不代表真实市场信号。\n"
        f"测试时间：{now_cn().strftime('%Y-%m-%d %H:%M:%S')}"
    )
    notify("小韩均线监控测试", msg)


# ============================================================
# 主流程
# ============================================================

def run_once():
    print(
        f"[启动] 北京时间："
        f"{now_cn().strftime('%Y-%m-%d %H:%M:%S')}",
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

    # 强制发送测试。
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

            signal = process_one(
                code=code,
                name=name,
                quote=quote,
                seen=seen,
                diagnostics=True
            )

            if signal:
                signals.append(signal)

        for signal in signals:
            msg = format_signal_message(signal)
            notify("🔴 小韩均线买入信号", msg)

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

        if MATCH_ONCE:
            print("[匹配模式] MATCH_ONCE=true，本轮退出", flush=True)

        print(f"[匹配完成] 正式信号 {len(signals)}", flush=True)
        return

    # 全市场正式模式。
    day_files = scan_day_files()
    print(
        f"[日线] 当前可用 .day 文件数：{len(day_files)}",
        flush=True
    )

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

    # 全市场扫描时，每 500 只输出一次进度。
    for idx, item in enumerate(universe, 1):
        code = item["code"]
        name = item["name"]
        quote = quotes.get(code)

        signal = process_one(
            code=code,
            name=name,
            quote=quote,
            seen=seen,
            diagnostics=False
        )

        if signal:
            signals.append(signal)

        if idx % 500 == 0:
            print(
                f"[进度] {idx}/{len(universe)}，"
                f"当前信号 {len(signals)}",
                flush=True
            )

    for signal in signals:
        msg = format_signal_message(signal)
        notify("🔴 小韩均线买入信号", msg)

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

    print(
        f"[扫描完成] 正式信号 {len(signals)}，"
        f"异常股票 {error_count}",
        flush=True
    )


def main():
    try:
        run_once()
    except Exception as exc:
        print(f"[程序异常] {type(exc).__name__}: {exc}", flush=True)
        raise


if __name__ == "__main__":
    main()
