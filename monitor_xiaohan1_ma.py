# -*- coding: utf-8 -*-
"""
小韩 MA 选股：全市场提速版
"""

from __future__ import annotations

import csv
import json
import os
import re
import struct
import time
import traceback
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import numpy as np
import pandas as pd
import requests


BASE_DIR = Path(__file__).resolve().parent


def env_bool(name: str, default: bool) -> bool:
    value = os.getenv(name)
    if value is None:
        return default
    return value.strip().lower() in {"1", "true", "yes", "on", "y"}


def env_int(name: str, default: int) -> int:
    try:
        return int(os.getenv(name, str(default)))
    except Exception:
        return default


# =========================
# 配置
# =========================
TDX_DIR = Path(os.getenv("TDX_DIR", str(BASE_DIR / "tdx_data")))
CACHE_DIR = Path(os.getenv("CACHE_DIR", str(BASE_DIR / "cache")))
DATA_DIR = Path(os.getenv("DATA_DIR", str(CACHE_DIR / "daily")))
UNIVERSE_FILE = Path(os.getenv("UNIVERSE_FILE", str(CACHE_DIR / "universe.csv")))
FINANCIAL_FILE = Path(os.getenv("FINANCIAL_FILE", str(CACHE_DIR / "financial.csv")))
FLOAT_FILE = Path(os.getenv("FLOAT_FILE", str(CACHE_DIR / "float_share.csv")))

SIGNAL_CSV = Path(os.getenv("SIGNAL_CSV", str(BASE_DIR / "小韩MA信号记录.csv")))
DIAG_CSV = Path(os.getenv("DIAG_CSV", str(BASE_DIR / "小韩MA诊断明细.csv")))
SEEN_FILE = Path(os.getenv("SEEN_FILE", str(BASE_DIR / "seen_xiaohan_ma.json")))

PUSH_URL = os.getenv("XIAOHAN_PUSH_URL") or os.getenv("PUSH_URL", "").strip()
PUSH_TYPE = os.getenv("XIAOHAN_PUSH_TYPE") or os.getenv("PUSH_TYPE", "dingtalk")
STRATEGY_TAG = os.getenv("STRATEGY_TAG", "小韩MA公式")

SCAN_DATE = os.getenv("SCAN_DATE", "").strip()
LOOKBACK_BARS = env_int("LOOKBACK_BARS", 320)
MIN_BARS = env_int("MIN_BARS", 90)
MAX_STOCKS = env_int("MAX_STOCKS", 0)
ONLINE_WORKERS = env_int("ONLINE_WORKERS", 8)

TEST_CODES = [
    x.strip().zfill(6)
    for x in os.getenv("TEST_CODES", "").split(",")
    if x.strip()
]
FORCE_TEST = os.getenv("FORCE_TEST", "").strip()

USE_LOCAL_DAY = env_bool("USE_LOCAL_DAY", True)
USE_ONLINE_DAILY = env_bool("USE_ONLINE_DAILY", True)
ADJUST = os.getenv("ADJUST", "none").strip().lower()

ENABLE_FINANCIAL = env_bool("ENABLE_FINANCIAL", True)
REQUIRE_FINANCIAL = env_bool("REQUIRE_FINANCIAL", True)
ENABLE_TURNOVER = env_bool("ENABLE_TURNOVER", True)
REQUIRE_TURNOVER = env_bool("REQUIRE_TURNOVER", True)
INCLUDE_BJ = env_bool("INCLUDE_BJ", False)

DINGTALK_BATCH = env_int("DINGTALK_BATCH", 20)
DINGTALK_TIMEOUT = env_int("DINGTALK_TIMEOUT", 15)
DINGTALK_RETRY = env_int("DINGTALK_RETRY", 3)

MIN_PRICE = 2.0
FLASH_DAYS = 15
FLASH_LIMIT = 0.92
PULLBACK_DAYS = 8
PULLBACK_LOW = 0.96
PULLBACK_HIGH = 1.03
VOL_MA_SHORT = 5
VOL_MA_LONG = 20
VOL_LOW = 0.8
VOL_HIGH = 2.5
VOL_RISE = 1.05
TURNOVER_MAX = 8.0
KDJ_N = 9
KDJ_M1 = 3
KDJ_M2 = 3
KDJ_K_MIN = 45.0
KDJ_K_MAX = 88.0
FILTER_N = 10

CACHE_DIR.mkdir(parents=True, exist_ok=True)
DATA_DIR.mkdir(parents=True, exist_ok=True)


# =========================
# 工具
# =========================
def normalize_code(value: Any) -> str:
    match = re.search(r"(\d{6})", str(value))
    return match.group(1) if match else str(value).zfill(6)[-6:]


def market_prefix(code: str) -> str:
    if code.startswith(("60", "68", "90", "11", "13", "50", "51", "56", "58")):
        return "sh"
    if code.startswith(("00", "30", "20", "12", "15", "16", "18")):
        return "sz"
    if code.startswith(("43", "83", "87", "92")):
        return "bj"
    return "sh" if code.startswith("6") else "sz"


def secid(code: str) -> str:
    return f"1.{code}" if market_prefix(code) == "sh" else f"0.{code}"


def is_st_name(name: str) -> bool:
    text = str(name or "").upper().replace(" ", "")
    return text.startswith(("ST", "*ST", "退")) or "ST" in text or "退" in text


def is_included_code(code: str) -> bool:
    if code.startswith(("600", "601", "603", "605")):
        return True
    if code.startswith(("000", "001", "002", "003")):
        return True
    if INCLUDE_BJ and code.startswith(("43", "83", "87", "92")):
        return True
    return False


def safe_float(value: Any) -> Optional[float]:
    try:
        if value is None or pd.isna(value):
            return None
        result = float(value)
        return result if np.isfinite(result) else None
    except Exception:
        return None


def clean_daily(df: pd.DataFrame) -> pd.DataFrame:
    if df is None or df.empty:
        return pd.DataFrame()

    cols = ["date", "open", "high", "low", "close", "volume"]
    missing = [c for c in cols if c not in df.columns]
    if missing:
        raise ValueError(f"日线缺少字段：{missing}")

    out = df[cols].copy()
    out["date"] = pd.to_datetime(out["date"], errors="coerce")
    for col in ["open", "high", "low", "close", "volume"]:
        out[col] = pd.to_numeric(out[col], errors="coerce")

    out = out.dropna(subset=["date", "open", "high", "low", "close", "volume"])
    return out.sort_values("date").drop_duplicates("date", keep="last").reset_index(drop=True)


def latest_trade_date(now: Optional[datetime] = None) -> pd.Timestamp:
    now = now or datetime.now()
    d = now.date()
    if now.weekday() == 5:
        d -= timedelta(days=1)
    elif now.weekday() == 6:
        d -= timedelta(days=2)
    elif now.time() < datetime.strptime("15:30", "%H:%M").time():
        d -= timedelta(days=1)
        while d.weekday() >= 5:
            d -= timedelta(days=1)
    else:
        while d.weekday() >= 5:
            d -= timedelta(days=1)
    return pd.Timestamp(d)


def target_date() -> pd.Timestamp:
    return pd.Timestamp(SCAN_DATE) if SCAN_DATE else latest_trade_date()


# =========================
# 股票池和本地日线索引
# =========================
def fetch_name_map() -> Dict[str, str]:
    headers = {
        "User-Agent": "Mozilla/5.0",
        "Referer": "https://quote.eastmoney.com/center/gridlist.html",
    }
    markets = [(0, 6), (0, 80), (1, 2), (1, 23)]
    if INCLUDE_BJ:
        markets.append((0, 81))

    result: Dict[str, str] = {}

    for market, board in markets:
        for page in range(1, 40):
            url = (
                "https://push2.eastmoney.com/api/qt/clist/get"
                f"?pn={page}&pz=1000&po=1&np=1&fltt=2&invt=2&fid=f12"
                f"&fs=m:{market}+t:{board}&fields=f12,f14"
            )
            try:
                js = requests.get(url, headers=headers, timeout=15).json()
                diff = ((js or {}).get("data") or {}).get("diff") or []
                if isinstance(diff, dict):
                    diff = list(diff.values())
                if not diff:
                    break

                for row in diff:
                    code = normalize_code(row.get("f12"))
                    name = str(row.get("f14") or "").strip()
                    if code and name and name != code:
                        result[code] = name

                if len(diff) < 1000:
                    break
            except Exception:
                break
            time.sleep(0.01)

    return result


def local_day_index() -> Dict[str, Path]:
    roots = [
        TDX_DIR / "vipdoc" / "sh" / "lday",
        TDX_DIR / "vipdoc" / "sz" / "lday",
        TDX_DIR / "sh" / "lday",
        TDX_DIR / "sz" / "lday",
    ]

    index: Dict[str, Path] = {}

    for root in roots:
        if not root.exists():
            continue
        for path in root.glob("*.day"):
            code = normalize_code(path.name)
            if is_included_code(code) and code not in index:
                index[code] = path

    return index


def build_universe(day_index: Dict[str, Path]) -> List[Tuple[str, str]]:
    if FORCE_TEST == "匹配" and TEST_CODES:
        codes = TEST_CODES
        print(f"匹配测试模式：只扫描 {len(codes)} 只指定股票", flush=True)
    else:
        codes = list(day_index.keys())

        if not codes:
            try:
                name_map = fetch_name_map()
                codes = [c for c in name_map if is_included_code(c)]
            except Exception:
                codes = []

        if not codes and UNIVERSE_FILE.exists():
            df = pd.read_csv(UNIVERSE_FILE, dtype={"code": str})
            codes = [normalize_code(x) for x in df["code"].tolist()]

        print(
            f"全市场模式：本地日线索引 {len(day_index)} 只，"
            f"候选代码 {len(codes)} 个",
            flush=True,
        )

    name_map = fetch_name_map()
    universe: List[Tuple[str, str]] = []
    seen: set[str] = set()

    for code in sorted(set(codes)):
        if code in seen or not is_included_code(code):
            continue
        name = name_map.get(code, "")
        if is_st_name(name):
            continue
        universe.append((code, name))
        seen.add(code)

    if MAX_STOCKS > 0:
        universe = universe[:MAX_STOCKS]

    try:
        pd.DataFrame(universe, columns=["code", "name"]).to_csv(
            UNIVERSE_FILE, index=False, encoding="utf-8-sig"
        )
    except Exception:
        pass

    print(f"股票池：{len(universe)} 只", flush=True)
    return universe


def unpack_tdx_day(raw: bytes):
    try:
        d, o, h, l, c, amount, volume, _ = struct.unpack("<IIIIIfII", raw)
        if d < 19900101:
            return None
        return (
            pd.Timestamp(str(d)),
            o / 100.0,
            h / 100.0,
            l / 100.0,
            c / 100.0,
            amount,
            volume,
        )
    except Exception:
        return None


def read_tdx_day_path(path: Path) -> Optional[pd.DataFrame]:
    try:
        raw = path.read_bytes()
        count = len(raw) // 32
        if count < MIN_BARS:
            return None

        rows = []
        for i in range(count):
            record = unpack_tdx_day(raw[i * 32:(i + 1) * 32])
            if record is None:
                continue
            date, o, h, l, c, _, volume = record
            rows.append((date, o, h, l, c, volume))

        return clean_daily(pd.DataFrame(
            rows, columns=["date", "open", "high", "low", "close", "volume"]
        ))
    except Exception:
        return None


def fetch_online_daily(code: str, end_date: pd.Timestamp) -> Optional[pd.DataFrame]:
    if not USE_ONLINE_DAILY:
        return None

    fqt = {"none": "0", "raw": "0", "qfq": "1", "hfq": "2"}.get(ADJUST, "0")
    params = {
        "secid": secid(code),
        "fields1": "f1,f2,f3,f4,f5,f6",
        "fields2": "f51,f52,f53,f54,f55,f56,f57,f58",
        "klt": "101",
        "fqt": fqt,
        "beg": "19900101",
        "end": end_date.strftime("%Y%m%d"),
        "lmt": str(LOOKBACK_BARS),
    }
    url = "https://push2his.eastmoney.com/api/qt/stock/kline/get"
    headers = {
        "User-Agent": "Mozilla/5.0",
        "Referer": "https://quote.eastmoney.com/",
    }

    for attempt in range(2):
        try:
            response = requests.get(url, params=params, headers=headers, timeout=12)
            js = response.json()
            klines = ((js or {}).get("data") or {}).get("klines") or []
            rows = []

            for line in klines:
                p = str(line).split(",")
                if len(p) < 6:
                    continue
                rows.append((
                    pd.Timestamp(p[0]),
                    float(p[1]),
                    float(p[3]),
                    float(p[4]),
                    float(p[2]),
                    float(p[5]),
                ))

            if len(rows) < MIN_BARS:
                return None

            return clean_daily(pd.DataFrame(
                rows, columns=["date", "open", "high", "low", "close", "volume"]
            ))
        except Exception:
            if attempt == 0:
                time.sleep(0.3)

    return None


def load_daily(
    code: str,
    target: pd.Timestamp,
    day_index: Dict[str, Path],
) -> Optional[pd.DataFrame]:
    df: Optional[pd.DataFrame] = None
    path = day_index.get(code)

    if USE_LOCAL_DAY and path is not None:
        df = read_tdx_day_path(path)

    if df is None or df["date"].max() < target:
        online = fetch_online_daily(code, target)
        if online is not None:
            df = online

    if df is None or df.empty:
        return None

    df = df[df["date"] <= target].copy()
    if len(df) < MIN_BARS:
        return None

    return df.tail(LOOKBACK_BARS).reset_index(drop=True)


# =========================
# 财务与流通股本：字典索引
# =========================
def latest_quarter_dates() -> List[str]:
    now = datetime.now()
    dates: List[str] = []
    for year in (now.year, now.year - 1, now.year - 2):
        for month, day in ((3, 31), (6, 30), (9, 30), (12, 31)):
            try:
                if datetime(year, month, day) <= now:
                    dates.append(f"{year}{month:02d}{day:02d}")
            except ValueError:
                pass
    return list(dict.fromkeys(dates))


def fetch_financial_map() -> Dict[str, List[Dict[str, Any]]]:
    if not ENABLE_FINANCIAL:
        return {}

    if FINANCIAL_FILE.exists() and time.time() - FINANCIAL_FILE.stat().st_mtime < 86400 * 7:
        try:
            df = pd.read_csv(
                FINANCIAL_FILE,
                dtype={"code": str, "report_date": str},
            )
        except Exception:
            df = pd.DataFrame()
    else:
        rows: List[Dict[str, Any]] = []
        headers = {
            "User-Agent": "Mozilla/5.0",
            "Referer": "https://data.eastmoney.com/bbsj/yjbb.html",
        }

        for report in latest_quarter_dates():
            fmt = f"{report[:4]}-{report[4:6]}-{report[6:]}"
            for page in range(1, 30):
                url = (
                    "https://datacenter-web.eastmoney.com/api/data/v1/get"
                    "?sortColumns=UPDATE_DATE,SECURITY_CODE&sortTypes=-1,-1"
                    "&reportName=RPT_LICO_FN_CPD&columns=ALL"
                    f"&filter=(REPORTDATE%3D%27{fmt}%27)"
                    f"&pageNumber={page}&pageSize=500&source=WEB&client=WEB"
                )
                try:
                    js = requests.get(url, headers=headers, timeout=15).json()
                    result = js.get("result") or {}
                    data = result.get("data") or []
                    if not data:
                        break

                    for row in data:
                        code = normalize_code(row.get("SECURITY_CODE"))
                        if not code:
                            continue
                        rows.append({
                            "code": code,
                            "report_date": report,
                            "announce_date": str(
                                row.get("UPDATE_DATE") or row.get("NOTICE_DATE") or ""
                            )[:10],
                            "net_profit": safe_float(row.get("PARENT_NETPROFIT")),
                            "bps": safe_float(row.get("BPS")),
                            "debt_ratio": safe_float(row.get("DEBT_ASSET_RATIO")),
                        })

                    if page >= int(result.get("pages") or page):
                        break
                except Exception:
                    break
                time.sleep(0.01)

        df = pd.DataFrame(rows)
        if not df.empty:
            df["code"] = df["code"].map(normalize_code)
            df["announce_dt"] = pd.to_datetime(df["announce_date"], errors="coerce")
            df = df.sort_values(["code", "announce_dt", "report_date"])
            df = df.drop_duplicates(["code", "report_date"], keep="last")
            df.to_csv(FINANCIAL_FILE, index=False, encoding="utf-8-sig")

    if df is None or df.empty:
        return {}

    df["code"] = df["code"].map(normalize_code)
    df["announce_dt"] = pd.to_datetime(df.get("announce_date"), errors="coerce")

    result: Dict[str, List[Dict[str, Any]]] = {}
    for _, row in df.sort_values(["code", "announce_dt"]).iterrows():
        result.setdefault(row["code"], []).append({
            "report_date": str(row.get("report_date") or ""),
            "announce_date": str(row.get("announce_date") or ""),
            "announce_dt": row.get("announce_dt"),
            "net_profit": safe_float(row.get("net_profit")),
            "bps": safe_float(row.get("bps")),
            "debt_ratio": safe_float(row.get("debt_ratio")),
        })

    return result


def financial_for_date(
    code: str,
    signal_date: pd.Timestamp,
    fin_map: Dict[str, List[Dict[str, Any]]],
) -> Optional[Dict[str, Any]]:
    if not ENABLE_FINANCIAL:
        return {
            "net_profit": 1.0,
            "bps": 1.0,
            "debt_ratio": 0.0,
            "available": True,
            "disabled": True,
        }

    records = fin_map.get(code)
    if not records:
        return None

    visible = [
        item for item in records
        if pd.isna(item["announce_dt"]) or item["announce_dt"] <= signal_date
    ]

    if not visible:
        return None

    return visible[-1]


def fetch_float_map() -> Dict[str, Dict[str, Any]]:
    if not ENABLE_TURNOVER:
        return {}

    if FLOAT_FILE.exists() and time.time() - FLOAT_FILE.stat().st_mtime < 86400:
        try:
            df = pd.read_csv(
                FLOAT_FILE,
                dtype={"code": str, "snapshot_date": str},
            )
        except Exception:
            df = pd.DataFrame()
    else:
        rows: List[Dict[str, Any]] = []
        snapshot_date = latest_trade_date().strftime("%Y-%m-%d")
        headers = {
            "User-Agent": "Mozilla/5.0",
            "Referer": "https://quote.eastmoney.com/",
        }

        for page in range(1, 30):
            url = (
                "https://push2.eastmoney.com/api/qt/clist/get"
                f"?pn={page}&pz=500&po=1&np=1&fltt=2&invt=2&fid=f3"
                "&fs=m:0+t:6,m:0+t:80,m:1+t:2,m:1+t:23"
                "&fields=f12,f8,f21,f117"
            )
            try:
                js = requests.get(url, headers=headers, timeout=15).json()
                diff = ((js or {}).get("data") or {}).get("diff") or []
                if isinstance(diff, dict):
                    diff = list(diff.values())
                if not diff:
                    break

                for item in diff:
                    rows.append({
                        "code": normalize_code(item.get("f12")),
                        "snapshot_date": snapshot_date,
                        "turnover": safe_float(item.get("f8")),
                        "float_mv": safe_float(item.get("f21")),
                        "total_mv": safe_float(item.get("f117")),
                    })

                if len(diff) < 500:
                    break
            except Exception:
                break
            time.sleep(0.01)

        df = pd.DataFrame(rows)
        if not df.empty:
            df.to_csv(FLOAT_FILE, index=False, encoding="utf-8-sig")

    if df is None or df.empty:
        return {}

    df["code"] = df["code"].map(normalize_code)
    return {
        code: {
            "turnover": safe_float(row.get("turnover")),
            "float_mv": safe_float(row.get("float_mv")),
            "total_mv": safe_float(row.get("total_mv")),
            "snapshot_date": str(row.get("snapshot_date") or ""),
        }
        for code, row in df.drop_duplicates("code", keep="last").iterrows()
    }


def float_for_date(
    code: str,
    signal_date: pd.Timestamp,
    float_map: Dict[str, Dict[str, Any]],
) -> Optional[Dict[str, Any]]:
    if not ENABLE_TURNOVER:
        return {"turnover": 0.0, "available": True, "disabled": True}

    item = float_map.get(code)
    if not item:
        return None

    if item.get("snapshot_date") != signal_date.strftime("%Y-%m-%d"):
        return None

    return item


def read_gbbq_history(code: str) -> List[Tuple[pd.Timestamp, float]]:
    paths = [
        TDX_DIR / "T0002" / "hq_cache" / "gbbq",
        TDX_DIR / "hq_cache" / "gbbq",
        TDX_DIR / "vipdoc" / "gbbq",
    ]
    path = next((p for p in paths if p.exists()), None)
    if path is None:
        return []

    result: List[Tuple[pd.Timestamp, float]] = []
    try:
        text = path.read_text(encoding="gbk", errors="ignore")
        for line in text.splitlines():
            parts = line.split(",")
            if len(parts) < 10 or normalize_code(parts[0]) != code:
                continue
            try:
                date = pd.Timestamp(str(parts[1]))
                candidates = []
                for value in parts[6:12]:
                    num = safe_float(value)
                    if num is not None and num > 1_000_000:
                        candidates.append(num)
                if candidates:
                    result.append((date, max(candidates)))
            except Exception:
                continue
    except Exception:
        return []

    return sorted(result, key=lambda x: x[0])


# =========================
# 指标
# =========================
def tdx_sma(series: pd.Series, n: int, m: int) -> pd.Series:
    x = pd.to_numeric(series, errors="coerce")
    out = pd.Series(np.nan, index=x.index, dtype=float)
    y: Optional[float] = None

    for i, value in enumerate(x):
        if pd.isna(value):
            continue
        if y is None:
            y = float(value)
        else:
            y = (m * float(value) + (n - m) * y) / n
        out.iloc[i] = y

    return out


def calc_indicators(df: pd.DataFrame) -> Dict[str, pd.Series]:
    c = df["close"].astype(float)
    o = df["open"].astype(float)
    h = df["high"].astype(float)
    l = df["low"].astype(float)
    v = df["volume"].astype(float)

    ma5 = c.rolling(5, min_periods=5).mean()
    ma10 = c.rolling(10, min_periods=10).mean()
    ma20 = c.rolling(20, min_periods=20).mean()
    ma30 = c.rolling(30, min_periods=30).mean()
    ma60 = c.rolling(60, min_periods=60).mean()

    low_n = l.rolling(KDJ_N, min_periods=KDJ_N).min()
    high_n = h.rolling(KDJ_N, min_periods=KDJ_N).max()
    rsv = pd.Series(np.nan, index=df.index, dtype=float)
    valid = high_n.notna() & low_n.notna() & ((high_n - low_n) > 0)
    rsv.loc[valid] = (
        (c.loc[valid] - low_n.loc[valid])
        / (high_n.loc[valid] - low_n.loc[valid])
        * 100
    )
    rsv.loc[high_n.notna() & (high_n == low_n)] = 0.0
    rsv = rsv.clip(0, 100)

    k = tdx_sma(rsv, KDJ_M1, 1)
    d = tdx_sma(k, KDJ_M2, 1)
    j = 3 * k - 2 * d

    v5 = v.rolling(VOL_MA_SHORT, min_periods=VOL_MA_SHORT).mean()
    v20 = v.rolling(VOL_MA_LONG, min_periods=VOL_MA_LONG).mean()

    return {
        "c": c, "o": o, "h": h, "l": l, "v": v,
        "ma5": ma5, "ma10": ma10, "ma20": ma20, "ma30": ma30, "ma60": ma60,
        "k": k, "d": d, "j": j, "v5": v5, "v20": v20,
    }


def f_filter(condition: pd.Series, n: int = FILTER_N) -> pd.Series:
    out = pd.Series(False, index=condition.index, dtype=bool)
    block_until = -10**18

    for i, value in enumerate(condition):
        if bool(value) and i > block_until:
            out.iloc[i] = True
            block_until = i + n

    return out


def technical_check(
    ind: Dict[str, pd.Series],
    idx: int,
) -> Tuple[bool, Dict[str, bool], Dict[str, Any]]:
    c, o, h, l, v = (ind[k] for k in ("c", "o", "h", "l", "v"))
    ma5, ma10, ma20, ma30, ma60 = (
        ind[k] for k in ("ma5", "ma10", "ma20", "ma30", "ma60")
    )
    k, d, j, v5, v20 = (ind[k] for k in ("k", "d", "j", "v5", "v20"))

    change = c / c.shift(1)
    min_change = change.rolling(FLASH_DAYS, min_periods=FLASH_DAYS).min()
    no_flash = (c > MIN_PRICE) & (v > 0) & (min_change >= FLASH_LIMIT)

    trend = (
        (ma20 > ma30)
        & (ma30 > ma60)
        & (ma20 > ma20.shift(1))
        & (ma30 > ma30.shift(1))
    )

    bull = (
        (ma5 >= ma10 * 0.995)
        & (ma10 >= ma20 * 0.995)
        & (ma20 > ma30)
    )

    ma_max = pd.concat([ma5, ma10, ma20], axis=1).max(axis=1)
    ma_min = pd.concat([ma5, ma10, ma20], axis=1).min(axis=1)
    compact = ma_max / ma_min < 1.05

    divergence = (
        (c > ma5)
        & (ma5 > ma5.shift(1))
        & (ma10 > ma10.shift(1))
        & (compact | (ma5 > ma10))
    )

    pullback20 = (l <= ma20 * PULLBACK_HIGH) & (l >= ma20 * PULLBACK_LOW)
    pullback30 = (l <= ma30 * PULLBACK_HIGH) & (l >= ma30 * PULLBACK_LOW)
    pullback = (
        (pullback20 | pullback30)
        .rolling(PULLBACK_DAYS, min_periods=1)
        .max()
        .fillna(0)
        .astype(bool)
    )

    stabilize = (
        (c > o)
        & (c / c.shift(1) > 1.015)
        & (c > ma5)
        & (c > ma10)
        & (c > ma20)
    )

    bias = (c - ma20) / ma20
    bias_ok = (bias > 0) & (bias < 0.10)

    volume_ok = (
        (v > v5 * VOL_LOW)
        & (v < v20 * VOL_HIGH)
        & (v / v.shift(1) > VOL_RISE)
    )

    kdj_ok = (
        (k > d)
        & (j > j.shift(1))
        & (k > KDJ_K_MIN)
        & (k < KDJ_K_MAX)
    )

    checks = {
        "无闪崩": bool(no_flash.iloc[idx]),
        "趋势": bool(trend.iloc[idx]),
        "多头": bool(bull.iloc[idx]),
        "发散": bool(divergence.iloc[idx]),
        "回踩": bool(pullback.iloc[idx]),
        "企稳": bool(stabilize.iloc[idx]),
        "乖离": bool(bias_ok.iloc[idx]),
        "量能": bool(volume_ok.iloc[idx]),
        "KDJ": bool(kdj_ok.iloc[idx]),
    }

    values = {
        "close": safe_float(c.iloc[idx]),
        "open": safe_float(o.iloc[idx]),
        "high": safe_float(h.iloc[idx]),
        "low": safe_float(l.iloc[idx]),
        "volume": safe_float(v.iloc[idx]),
        "ma5": safe_float(ma5.iloc[idx]),
        "ma10": safe_float(ma10.iloc[idx]),
        "ma20": safe_float(ma20.iloc[idx]),
        "ma30": safe_float(ma30.iloc[idx]),
        "ma60": safe_float(ma60.iloc[idx]),
        "k": safe_float(k.iloc[idx]),
        "d": safe_float(d.iloc[idx]),
        "j": safe_float(j.iloc[idx]),
        "bias_pct": safe_float(bias.iloc[idx] * 100),
    }

    return all(checks.values()), checks, values


def evaluate(
    df: pd.DataFrame,
    code: str,
    name: str,
    signal_date: pd.Timestamp,
    financial: Optional[Dict[str, Any]],
    float_info: Optional[Dict[str, Any]],
) -> Tuple[bool, Dict[str, Any]]:
    ind = calc_indicators(df)
    target_mask = df["date"] == signal_date

    if not target_mask.any():
        return False, {"code": code, "name": name, "reason": "无指定交易日数据"}

    idx = int(df.index[target_mask][0])
    technical_ok, tech_checks, values = technical_check(ind, idx)

    name_ok = not is_st_name(name)

    fin_reason = "财务过滤关闭"
    financial_ok = True
    if ENABLE_FINANCIAL:
        if financial is None:
            financial_ok = not REQUIRE_FINANCIAL
            fin_reason = "财务数据缺失" if REQUIRE_FINANCIAL else "财务缺失放行"
        else:
            profit = financial.get("net_profit")
            bps = financial.get("bps")
            debt = financial.get("debt_ratio")
            profit_ok = profit is not None and profit > 0
            bps_ok = bps is not None and bps > 0
            debt_ok = debt is None or debt < 80
            financial_ok = profit_ok and bps_ok and debt_ok
            fin_reason = "" if financial_ok else (
                f"净利润={profit}, 每股净资产={bps}, 资产负债率={debt}"
            )

    turnover_pct: Optional[float] = None
    turnover_source = "换手率过滤关闭"
    turnover_ok = True

    if ENABLE_TURNOVER:
        gbbq_history = read_gbbq_history(code)
        valid_gbbq = [(d, s) for d, s in gbbq_history if d <= signal_date]

        if valid_gbbq:
            gbbq_shares = valid_gbbq[-1][1]
            target_v = values.get("volume") or 0.0
            volume_is_lots = target_v * 100 <= gbbq_shares

            if volume_is_lots:
                turnover_pct = target_v * 100 / gbbq_shares * 100
            else:
                turnover_pct = target_v / gbbq_shares * 100

            turnover_source = "通达信gbbq流通股本"
        elif float_info and float_info.get("float_mv"):
            close = values.get("close")
            float_mv = float_info["float_mv"]
            if close and close > 0:
                float_shares = float_mv / close
                turnover_pct = (values.get("volume") or 0.0) / float_shares * 100
                turnover_source = "流通市值反推"
        elif float_info and float_info.get("turnover") is not None:
            turnover_pct = float_info["turnover"]
            turnover_source = "当日换手率"

        turnover_ok = turnover_pct is not None and turnover_pct < TURNOVER_MAX

        if REQUIRE_TURNOVER and turnover_pct is None:
            turnover_ok = False
            turnover_source = "流通股本/换手率缺失"

    checks = {
        "非ST": name_ok,
        **tech_checks,
        "财务": financial_ok,
        "换手": turnover_ok,
    }

    c, o, h, l, v = (ind[k] for k in ("c", "o", "h", "l", "v"))
    ma5, ma10, ma20, ma30, ma60 = (
        ind[k] for k in ("ma5", "ma10", "ma20", "ma30", "ma60")
    )
    k, d, j, v5, v20 = (ind[k] for k in ("k", "d", "j", "v5", "v20"))

    change = c / c.shift(1)
    min_change = change.rolling(FLASH_DAYS, min_periods=FLASH_DAYS).min()
    no_flash = (c > MIN_PRICE) & (v > 0) & (min_change >= FLASH_LIMIT)

    trend = (
        (ma20 > ma30)
        & (ma30 > ma60)
        & (ma20 > ma20.shift(1))
        & (ma30 > ma30.shift(1))
    )
    bull = (
        (ma5 >= ma10 * 0.995)
        & (ma10 >= ma20 * 0.995)
        & (ma20 > ma30)
    )
    ma_max = pd.concat([ma5, ma10, ma20], axis=1).max(axis=1)
    ma_min = pd.concat([ma5, ma10, ma20], axis=1).min(axis=1)
    compact = ma_max / ma_min < 1.05
    divergence = (
        (c > ma5)
        & (ma5 > ma5.shift(1))
        & (ma10 > ma10.shift(1))
        & (compact | (ma5 > ma10))
    )
    pullback20 = (l <= ma20 * PULLBACK_HIGH) & (l >= ma20 * PULLBACK_LOW)
    pullback30 = (l <= ma30 * PULLBACK_HIGH) & (l >= ma30 * PULLBACK_LOW)
    pullback = (
        (pullback20 | pullback30)
        .rolling(PULLBACK_DAYS, min_periods=1)
        .max()
        .fillna(0)
        .astype(bool)
    )
    stabilize = (
        (c > o)
        & (c / c.shift(1) > 1.015)
        & (c > ma5)
        & (c > ma10)
        & (c > ma20)
    )
    bias = (c - ma20) / ma20
    bias_ok = (bias > 0) & (bias < 0.10)
    volume_ok = (
        (v > v5 * VOL_LOW)
        & (v < v20 * VOL_HIGH)
        & (v / v.shift(1) > VOL_RISE)
    )
    kdj_ok = (
        (k > d)
        & (j > j.shift(1))
        & (k > KDJ_K_MIN)
        & (k < KDJ_K_MAX)
    )

    financial_series = pd.Series(True, index=df.index)
    turnover_series = pd.Series(True, index=df.index)

    if ENABLE_FINANCIAL and financial is None and REQUIRE_FINANCIAL:
        financial_series = pd.Series(False, index=df.index)

    if ENABLE_TURNOVER:
        if turnover_pct is None:
            if REQUIRE_TURNOVER:
                turnover_series = pd.Series(False, index=df.index)
        else:
            turnover_series = pd.Series(turnover_pct < TURNOVER_MAX, index=df.index)

    raw_condition = (
        pd.Series(name_ok, index=df.index)
        & no_flash
        & financial_series
        & trend
        & bull
        & divergence
        & pullback
        & stabilize
        & bias_ok
        & volume_ok
        & turnover_series
        & kdj_ok
    )
    filtered = f_filter(raw_condition, FILTER_N)

    detail = {
        "code": code,
        "name": name,
        "signal_date": signal_date.strftime("%Y-%m-%d"),
        **values,
        "turnover_pct": turnover_pct,
        "turnover_source": turnover_source,
        "financial_reason": fin_reason,
        "raw_signal": bool(raw_condition.iloc[idx]),
        "filtered_signal": bool(filtered.iloc[idx]),
        "checks": checks,
        "missing": [key for key, ok in checks.items() if not ok],
    }

    return bool(filtered.iloc[idx]), detail


# =========================
# 输出、去重、推送
# =========================
def load_seen() -> set:
    if not SEEN_FILE.exists():
        return set()
    try:
        data = json.loads(SEEN_FILE.read_text(encoding="utf-8"))
        if isinstance(data, list):
            return {str(x) for x in data}
        if isinstance(data, dict):
            return {str(x) for x in (data.get("sent") or data.get("keys") or [])}
    except Exception:
        pass
    return set()


def save_seen(seen: set) -> None:
    try:
        SEEN_FILE.write_text(
            json.dumps(sorted(seen), ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
    except Exception as exc:
        print(f"保存去重文件失败：{exc}", flush=True)


def append_signal_csv(signals: List[Dict[str, Any]]) -> None:
    fields = [
        "scan_time", "signal_date", "code", "name", "close",
        "ma5", "ma10", "ma20", "ma30", "ma60", "k", "d", "j",
        "bias_pct", "turnover_pct", "turnover_source",
        "raw_signal", "missing", "financial_reason",
    ]
    exists = SIGNAL_CSV.exists()
    with SIGNAL_CSV.open("a", encoding="utf-8-sig", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fields)
        if not exists:
            writer.writeheader()
        now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        for signal in signals:
            row = {key: signal.get(key, "") for key in fields}
            row["scan_time"] = now
            row["missing"] = ",".join(signal.get("missing") or [])
            writer.writerow(row)


def append_diagnostic(details: List[Dict[str, Any]]) -> None:
    if not details:
        return
    fields = [
        "scan_time", "signal_date", "code", "name", "close",
        "ma5", "ma10", "ma20", "ma30", "ma60", "k", "d", "j",
        "bias_pct", "turnover_pct", "turnover_source",
        "raw_signal", "filtered_signal", "missing", "financial_reason",
    ]
    exists = DIAG_CSV.exists()
    with DIAG_CSV.open("a", encoding="utf-8-sig", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fields)
        if not exists:
            writer.writeheader()
        now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        for detail in details:
            row = {key: detail.get(key, "") for key in fields}
            row["scan_time"] = now
            row["missing"] = ",".join(detail.get("missing") or [])
            writer.writerow(row)


def format_message(signals: List[Dict[str, Any]]) -> str:
    now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    lines = [
        f"【{STRATEGY_TAG}】买入信号",
        f"共 {len(signals)} 只｜扫描时间：{now}",
        "",
    ]

    for i, signal in enumerate(signals, 1):
        lines.extend([
            f"{i}. 🔴 {signal['code']} {signal.get('name') or ''}",
            f"信号日期：{signal['signal_date']}｜现价：{signal['close']:.2f}",
            (
                "MA5/10/20/30/60："
                f"{signal['ma5']:.2f}/{signal['ma10']:.2f}/"
                f"{signal['ma20']:.2f}/{signal['ma30']:.2f}/{signal['ma60']:.2f}"
            ),
            f"KDJ：K={signal['k']:.1f} D={signal['d']:.1f} J={signal['j']:.1f}",
            f"MA20乖离：{signal['bias_pct']:.2f}%",
        ])
        if signal.get("turnover_pct") is not None:
            lines.append(f"换手率：{signal['turnover_pct']:.2f}%")
        lines.append("")

    return "\n".join(lines).rstrip()


def send_dingtalk(message: str) -> bool:
    if not PUSH_URL:
        print("未配置推送地址，仅输出和写文件。", flush=True)
        return True

    payload = {"msgtype": "text", "text": {"content": message}}
    for attempt in range(1, DINGTALK_RETRY + 1):
        try:
            response = requests.post(
                PUSH_URL,
                json=payload,
                timeout=DINGTALK_TIMEOUT,
                headers={"Content-Type": "application/json; charset=utf-8"},
            )
            try:
                js = response.json()
            except Exception:
                js = {"text": response.text[:300]}

            if response.status_code == 200 and js.get("errcode", 0) == 0:
                print("钉钉消息已发送", flush=True)
                return True

            print(f"钉钉发送失败 attempt={attempt}: {js}", flush=True)
        except Exception as exc:
            print(f"钉钉请求异常 attempt={attempt}: {exc}", flush=True)
        if attempt < DINGTALK_RETRY:
            time.sleep(2 * attempt)

    return False


def push_signals(signals: List[Dict[str, Any]]) -> bool:
    if not signals:
        return True

    success = True
    for start in range(0, len(signals), DINGTALK_BATCH):
        batch = signals[start:start + DINGTALK_BATCH]
        message = format_message(batch)
        print("\n" + "=" * 70 + "\n" + message + "\n" + "=" * 70, flush=True)

        if PUSH_TYPE.lower() == "dingtalk":
            success = send_dingtalk(message) and success
        else:
            print("PUSH_TYPE 非 dingtalk，跳过远程推送。", flush=True)

    return success


# =========================
# 主流程
# =========================
def prepare_daily(
    universe: List[Tuple[str, str]],
    target: pd.Timestamp,
    day_index: Dict[str, Path],
) -> Dict[str, pd.DataFrame]:
    result: Dict[str, pd.DataFrame] = {}
    need_online: List[str] = []

    for code, _ in universe:
        df = load_daily(code, target, day_index)
        if df is None:
            need_online.append(code)
            continue

        if df["date"].max() != target:
            if USE_ONLINE_DAILY and df["date"].max() < target:
                need_online.append(code)
            continue

        result[code] = df

    print(
        f"本地可用 {len(result)} 只；需要在线补数据 {len(need_online)} 只",
        flush=True,
    )

    if need_online and USE_ONLINE_DAILY:
        workers = max(1, min(ONLINE_WORKERS, len(need_online)))
        print(f"在线补数据并发数：{workers}", flush=True)

        done = 0
        with ThreadPoolExecutor(max_workers=workers) as pool:
            futures = {
                pool.submit(fetch_online_daily, code, target): code
                for code in need_online
            }

            for future in as_completed(futures):
                code = futures[future]
                done += 1

                try:
                    df = future.result()
                    if df is not None and not df.empty:
                        df = df[df["date"] <= target].copy()
                        if len(df) >= MIN_BARS and df["date"].max() == target:
                            result[code] = df
                except Exception as exc:
                    if done <= 20:
                        print(f"在线补数据失败 {code}: {exc}", flush=True)

                if done % 100 == 0:
                    print(f"在线补数据进度：{done}/{len(need_online)}", flush=True)

    return result


def main() -> int:
    target = target_date()
    start_time = time.time()

    print(f"目标信号日：{target.strftime('%Y-%m-%d')}；复权：{ADJUST}", flush=True)
    print(f"运行模式：FORCE_TEST={FORCE_TEST or '<空=全市场>'}", flush=True)

    day_index = local_day_index()
    universe = build_universe(day_index)
    if not universe:
        print("股票池为空，结束。", flush=True)
        return 1

    print("加载财务数据...", flush=True)
    fin_map = fetch_financial_map()
    print(f"财务数据：{len(fin_map)} 只", flush=True)

    print("加载流通股本/换手率数据...", flush=True)
    float_map = fetch_float_map()
    print(f"流通数据：{len(float_map)} 只", flush=True)

    print("准备日线数据...", flush=True)
    daily_map = prepare_daily(universe, target, day_index)
    print(f"可扫描日线：{len(daily_map)} 只", flush=True)

    seen = load_seen()
    new_signals: List[Dict[str, Any]] = []
    diagnostics: List[Dict[str, Any]] = []

    scanned = 0
    technical_passed = 0
    errors = 0

    for code, name in universe:
        df = daily_map.get(code)
        if df is None:
            continue

        try:
            ind = calc_indicators(df)
            idx = int(df.index[df["date"] == target][0])
            ok_tech, _, _ = technical_check(ind, idx)

            if not ok_tech:
                continue

            technical_passed += 1

            financial = financial_for_date(code, target, fin_map)
            float_info = float_for_date(code, target, float_map)

            ok, detail = evaluate(
                df,
                code,
                name,
                target,
                financial,
                float_info,
            )

            diagnostics.append(detail)

            if not ok:
                continue

            dedup_key = f"{code}|{target.strftime('%Y-%m-%d')}"
            if dedup_key in seen:
                continue

            new_signals.append(detail)
            scanned += 1

            if scanned % 50 == 0:
                print(
                    f"已发现新信号 {scanned} 只；技术通过 {technical_passed} 只",
                    flush=True,
                )
        except Exception as exc:
            errors += 1
            if errors <= 20:
                print(f"处理失败 {code} {name}: {type(exc).__name__}: {exc}", flush=True)
            continue

        if (technical_passed + errors) % 200 == 0:
            elapsed = time.time() - start_time
            print(
                f"进度：已处理技术通过 {technical_passed} 只，"
                f"新信号 {len(new_signals)} 只，用时 {elapsed:.1f}s",
                flush=True,
            )

    elapsed = time.time() - start_time
    print(
        f"扫描完成：技术通过 {technical_passed} 只，"
        f"新信号 {len(new_signals)} 只，异常 {errors} 只，"
        f"总用时 {elapsed:.1f}s",
        flush=True,
    )

    append_diagnostic(diagnostics)

    if new_signals:
        success = push_signals(new_signals)
        if success:
            append_signal_csv(new_signals)
            for signal in new_signals:
                seen.add(f"{signal['code']}|{signal['signal_date']}")
            save_seen(seen)
        else:
            print("推送失败，未写入去重状态；下次会重试。", flush=True)
            return 2
    else:
        print("本轮无新的最终买入信号。", flush=True)

    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception:
        traceback.print_exc()
        raise SystemExit(1)
