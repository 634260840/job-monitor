# -*- coding: utf-8 -*-
"""
小韩 MA 公式选股监控（GitHub Actions / Linux 收盘后运行版）
"""

from __future__ import annotations

import csv
import json
import os
import re
import time
import traceback
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import numpy as np
import pandas as pd
import requests

try:
    import akshare as ak
except Exception:
    ak = None


# =========================
# 配置
# =========================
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


TDX_DIR = Path(os.getenv("TDX_DIR", str(BASE_DIR / "tdx_data")))
CACHE_DIR = Path(os.getenv("CACHE_DIR", str(BASE_DIR / "cache")))
DATA_DIR = Path(os.getenv("DATA_DIR", str(CACHE_DIR / "daily")))
FINANCIAL_FILE = Path(os.getenv("FINANCIAL_FILE", str(CACHE_DIR / "financial.csv")))
FLOAT_FILE = Path(os.getenv("FLOAT_FILE", str(CACHE_DIR / "float_share.csv")))
UNIVERSE_FILE = Path(os.getenv("UNIVERSE_FILE", str(CACHE_DIR / "universe.csv")))
SIGNAL_CSV = Path(os.getenv("SIGNAL_CSV", str(BASE_DIR / "xiaohan_signals.csv")))
DIAG_CSV = Path(os.getenv("DIAG_CSV", str(BASE_DIR / "xiaohan_diagnostics.csv")))
SEEN_FILE = Path(os.getenv("SEEN_FILE", str(BASE_DIR / "seen_signals.json")))

PUSH_URL = os.getenv("PUSH_URL", "").strip()
PUSH_TYPE = os.getenv("PUSH_TYPE", "dingtalk").strip().lower()
STRATEGY_TAG = os.getenv("STRATEGY_TAG", "小韩MA公式")

SCAN_DATE = os.getenv("SCAN_DATE", "").strip()
LOOKBACK_BARS = env_int("LOOKBACK_BARS", 320)
MIN_BARS = env_int("MIN_BARS", 90)
MAX_STOCKS = env_int("MAX_STOCKS", 0)

TEST_CODES = [
    x.strip().zfill(6)
    for x in os.getenv("TEST_CODES", "").split(",")
    if x.strip()
]

# 兼容原工作流：FORCE_TEST 可能是“匹配”“买”等字符串。
# 只有明确为“匹配”时，才使用 TEST_CODES 限制股票池。
FORCE_TEST = os.getenv("FORCE_TEST", "").strip()

USE_LOCAL_DAY = env_bool("USE_LOCAL_DAY", True)
USE_ONLINE_DAILY = env_bool("USE_ONLINE_DAILY", True)
ADJUST = os.getenv("ADJUST", "none").strip().lower()

ENABLE_FINANCIAL = env_bool("ENABLE_FINANCIAL", True)
ENABLE_TURNOVER = env_bool("ENABLE_TURNOVER", True)
REQUIRE_FINANCIAL = env_bool("REQUIRE_FINANCIAL", True)
REQUIRE_TURNOVER = env_bool("REQUIRE_TURNOVER", True)
INCLUDE_BJ = env_bool("INCLUDE_BJ", False)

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

DINGTALK_BATCH = env_int("DINGTALK_BATCH", 20)
DINGTALK_TIMEOUT = env_int("DINGTALK_TIMEOUT", 15)
DINGTALK_RETRY = env_int("DINGTALK_RETRY", 3)

for p in (CACHE_DIR, DATA_DIR):
    p.mkdir(parents=True, exist_ok=True)


# =========================
# 基础工具
# =========================
def normalize_code(code: Any) -> str:
    m = re.search(r"(\d{6})", str(code))
    return m.group(1) if m else str(code).zfill(6)[-6:]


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
    return ("ST" in text) or ("退" in text) or ("*" in text)


def is_main_board(code: str) -> bool:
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
        x = float(value)
        return x if np.isfinite(x) else None
    except Exception:
        return None


def clean_dataframe(df: pd.DataFrame) -> pd.DataFrame:
    if df is None or df.empty:
        return pd.DataFrame()

    cols = ["date", "open", "high", "low", "close", "volume"]
    missing = [c for c in cols if c not in df.columns]
    if missing:
        raise ValueError(f"日线缺少字段: {missing}")

    out = df[cols].copy()
    out["date"] = pd.to_datetime(out["date"], errors="coerce")
    for c in ["open", "high", "low", "close", "volume"]:
        out[c] = pd.to_numeric(out[c], errors="coerce")

    out = out.dropna(subset=["date", "open", "high", "low", "close", "volume"])
    out = out.sort_values("date").drop_duplicates("date", keep="last")
    return out.reset_index(drop=True)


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
    if SCAN_DATE:
        return pd.Timestamp(SCAN_DATE)
    return latest_trade_date()


# =========================
# 股票池与名称
# =========================
def _eastmoney_name_map() -> Dict[str, str]:
    result: Dict[str, str] = {}
    headers = {
        "User-Agent": "Mozilla/5.0",
        "Referer": "https://quote.eastmoney.com/center/gridlist.html",
    }
    markets = [(0, 6), (0, 80), (1, 2), (1, 23)]
    if INCLUDE_BJ:
        markets.append((0, 81))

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
            time.sleep(0.02)

    return result


def _tdx_day_codes() -> Dict[str, str]:
    result: Dict[str, str] = {}
    roots = [
        TDX_DIR / "vipdoc" / "sh" / "lday",
        TDX_DIR / "vipdoc" / "sz" / "lday",
        TDX_DIR / "sh" / "lday",
        TDX_DIR / "sz" / "lday",
    ]

    for root in roots:
        if not root.exists():
            continue
        for path in root.glob("*.day"):
            code = normalize_code(path.name)
            if is_main_board(code):
                result[code] = ""

    return result


def build_universe() -> List[Tuple[str, str]]:
    # 只有明确进入“匹配”测试模式时，才限制为 TEST_CODES。
    # FORCE_TEST 为空、买或其他值时，都按全市场扫描。
    if FORCE_TEST == "匹配" and TEST_CODES:
        codes = TEST_CODES
        print(
            f"匹配测试模式：只扫描 {len(codes)} 只指定股票",
            flush=True,
        )
    else:
        codes = list(_tdx_day_codes().keys())

        if not codes:
            try:
                name_map = _eastmoney_name_map()
                codes = [c for c in name_map if is_main_board(c)]
            except Exception:
                codes = []

        if not codes and UNIVERSE_FILE.exists():
            df = pd.read_csv(UNIVERSE_FILE, dtype={"code": str})
            codes = [normalize_code(x) for x in df["code"].tolist()]

        print(
            f"全市场模式：从本地日线/在线股票池取得 {len(codes)} 个代码",
            flush=True,
        )

    name_map = _eastmoney_name_map()
    universe: List[Tuple[str, str]] = []
    seen = set()

    for code in sorted(set(codes)):
        if code in seen or not is_main_board(code):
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
            UNIVERSE_FILE,
            index=False,
            encoding="utf-8-sig",
        )
    except Exception:
        pass

    print(f"股票池：{len(universe)} 只", flush=True)
    return universe


# =========================
# 日线数据
# =========================
def struct_unpack_day(buf: bytes):
    import struct
    try:
        d, o, h, l, c, amount, vol, _ = struct.unpack(
            "<IIIIIfII", buf
        )
        if d < 19900101:
            return None
        return (
            pd.Timestamp(str(d)),
            o / 100.0,
            h / 100.0,
            l / 100.0,
            c / 100.0,
            amount,
            vol,
        )
    except Exception:
        return None


def read_tdx_day(code: str) -> Optional[pd.DataFrame]:
    prefix = market_prefix(code)
    candidates = [
        TDX_DIR / "vipdoc" / prefix / "lday" / f"{prefix}{code}.day",
        TDX_DIR / prefix / "lday" / f"{prefix}{code}.day",
        TDX_DIR / "vipdoc" / prefix / "lday" / f"*{code}.day",
        TDX_DIR / prefix / "lday" / f"*{code}.day",
    ]

    path = next((p for p in candidates if p.exists()), None)
    if path is None:
        return None

    try:
        raw = path.read_bytes()
        n = len(raw) // 32
        if n < MIN_BARS:
            return None

        rows = []
        for i in range(n):
            rec = struct_unpack_day(raw[i * 32:(i + 1) * 32])
            if rec is None:
                continue
            date, o, h, l, c, amount, vol = rec
            rows.append((date, o, h, l, c, vol))

        df = pd.DataFrame(
            rows,
            columns=["date", "open", "high", "low", "close", "volume"],
        )
        return clean_dataframe(df)
    except Exception:
        return None


def fetch_online_daily(
    code: str,
    end_date: Optional[pd.Timestamp] = None,
) -> Optional[pd.DataFrame]:
    if not USE_ONLINE_DAILY:
        return None

    fqt = {
        "none": "0",
        "raw": "0",
        "qfq": "1",
        "hfq": "2",
    }.get(ADJUST, "0")

    end = end_date or latest_trade_date()
    params = {
        "secid": secid(code),
        "fields1": "f1,f2,f3,f4,f5,f6",
        "fields2": "f51,f52,f53,f54,f55,f56,f57,f58",
        "klt": "101",
        "fqt": fqt,
        "beg": "19900101",
        "end": end.strftime("%Y%m%d"),
        "lmt": str(LOOKBACK_BARS),
    }

    url = "https://push2his.eastmoney.com/api/qt/stock/kline/get"
    headers = {
        "User-Agent": "Mozilla/5.0",
        "Referer": "https://quote.eastmoney.com/",
    }

    for attempt in range(2):
        try:
            r = requests.get(
                url,
                params=params,
                headers=headers,
                timeout=15,
            )
            js = r.json()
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

            return clean_dataframe(pd.DataFrame(
                rows,
                columns=["date", "open", "high", "low", "close", "volume"],
            ))
        except Exception:
            if attempt == 0:
                time.sleep(0.5)

    return None


def read_gbbq_share_history(code: str) -> List[Tuple[pd.Timestamp, float]]:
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


def float_share_on_date(
    code: str,
    signal_date: pd.Timestamp,
) -> Optional[float]:
    history = read_gbbq_share_history(code)
    valid = [(d, s) for d, s in history if d <= signal_date]
    if valid:
        return valid[-1][1]
    return None


def load_daily(code: str, target: pd.Timestamp) -> Optional[pd.DataFrame]:
    cache_path = DATA_DIR / f"{code}_{ADJUST}.csv"
    df: Optional[pd.DataFrame] = None

    if USE_LOCAL_DAY:
        df = read_tdx_day(code)

    if df is None or df["date"].max() < target:
        online = fetch_online_daily(code, target)
        if online is not None:
            df = online

    if df is None or df.empty:
        return None

    # 不允许使用目标日期之后的数据。
    df = df[df["date"] <= target].copy()
    if len(df) < MIN_BARS:
        return None

    df = df.tail(LOOKBACK_BARS).reset_index(drop=True)

    try:
        df.to_csv(cache_path, index=False, encoding="utf-8-sig")
    except Exception:
        pass

    return df


# =========================
# 财务与流通股本
# =========================
def latest_quarter_dates(now: Optional[datetime] = None) -> List[str]:
    now = now or datetime.now()
    dates: List[str] = []

    for year in (now.year, now.year - 1, now.year - 2):
        for month, day in ((3, 31), (6, 30), (9, 30), (12, 31)):
            try:
                if datetime(year, month, day) <= now:
                    dates.append(f"{year}{month:02d}{day:02d}")
            except ValueError:
                pass

    return list(dict.fromkeys(dates))


def fetch_financial() -> pd.DataFrame:
    if FINANCIAL_FILE.exists() and time.time() - FINANCIAL_FILE.stat().st_mtime < 86400 * 7:
        try:
            return pd.read_csv(
                FINANCIAL_FILE,
                dtype={"code": str, "report_date": str},
            )
        except Exception:
            pass

    all_rows: List[Dict[str, Any]] = []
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
                    all_rows.append({
                        "code": code,
                        "report_date": report,
                        "announce_date": str(
                            row.get("UPDATE_DATE")
                            or row.get("NOTICE_DATE")
                            or ""
                        )[:10],
                        "net_profit": safe_float(row.get("PARENT_NETPROFIT")),
                        "bps": safe_float(row.get("BPS")),
                        "debt_ratio": safe_float(row.get("DEBT_ASSET_RATIO")),
                    })

                if page >= int(result.get("pages") or page):
                    break
            except Exception:
                break
            time.sleep(0.03)

    df = pd.DataFrame(all_rows)

    if df.empty and ak is not None:
        try:
            for report in latest_quarter_dates():
                tmp = ak.stock_yjbb_em(date=report)
                if tmp is None or tmp.empty:
                    continue

                code_col = next(
                    (c for c in tmp.columns if "代码" in str(c)),
                    None,
                )
                profit_col = next(
                    (
                        c for c in tmp.columns
                        if "净利润" in str(c) and "同比" not in str(c)
                    ),
                    None,
                )
                bps_col = next(
                    (c for c in tmp.columns if "每股净资产" in str(c)),
                    None,
                )

                if code_col and profit_col:
                    for _, r in tmp.iterrows():
                        all_rows.append({
                            "code": normalize_code(r[code_col]),
                            "report_date": report,
                            "announce_date": "",
                            "net_profit": safe_float(r[profit_col]),
                            "bps": (
                                safe_float(r[bps_col])
                                if bps_col else None
                            ),
                            "debt_ratio": None,
                        })
        except Exception:
            pass
        df = pd.DataFrame(all_rows)

    if df.empty:
        return pd.DataFrame(columns=[
            "code", "report_date", "announce_date",
            "net_profit", "bps", "debt_ratio",
        ])

    df["code"] = df["code"].map(normalize_code)
    df["announce_dt"] = pd.to_datetime(
        df["announce_date"], errors="coerce"
    )
    df = df.sort_values(["code", "announce_dt", "report_date"])
    df = df.drop_duplicates(["code", "report_date"], keep="last")
    df.to_csv(FINANCIAL_FILE, index=False, encoding="utf-8-sig")
    return df


def financial_at(
    code: str,
    signal_date: pd.Timestamp,
    fin_df: pd.DataFrame,
) -> Optional[Dict[str, Any]]:
    if not ENABLE_FINANCIAL:
        return {
            "net_profit": 1.0,
            "bps": 1.0,
            "debt_ratio": 0.0,
            "available": True,
            "disabled": True,
        }

    if fin_df is None or fin_df.empty:
        return None

    sub = fin_df[fin_df["code"] == code].copy()
    if sub.empty:
        return None

    if sub["announce_dt"].notna().any():
        known = sub[sub["announce_dt"].notna()]
        visible = known[known["announce_dt"] <= signal_date]
        if not visible.empty:
            sub = visible
        else:
            return None

    sub = sub.sort_values(["report_date", "announce_dt"])
    row = sub.iloc[-1]

    return {
        "net_profit": safe_float(row.get("net_profit")),
        "bps": safe_float(row.get("bps")),
        "debt_ratio": safe_float(row.get("debt_ratio")),
        "report_date": str(row.get("report_date")),
        "announce_date": str(row.get("announce_date")),
        "available": True,
    }


def fetch_float_share() -> pd.DataFrame:
    if FLOAT_FILE.exists() and time.time() - FLOAT_FILE.stat().st_mtime < 86400:
        try:
            return pd.read_csv(
                FLOAT_FILE,
                dtype={"code": str, "snapshot_date": str},
            )
        except Exception:
            pass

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
        time.sleep(0.03)

    df = pd.DataFrame(rows)
    if not df.empty:
        df.to_csv(FLOAT_FILE, index=False, encoding="utf-8-sig")
    return df


def float_at(
    code: str,
    signal_date: pd.Timestamp,
    float_df: pd.DataFrame,
) -> Optional[Dict[str, Any]]:
    if not ENABLE_TURNOVER:
        return {
            "turnover": 0.0,
            "available": True,
            "disabled": True,
        }

    if float_df is None or float_df.empty:
        return None

    row = float_df[float_df["code"] == code].copy()
    if row.empty:
        return None

    signal_text = signal_date.strftime("%Y-%m-%d")
    if "snapshot_date" in row.columns:
        same_day = row[row["snapshot_date"].astype(str) == signal_text]
        if same_day.empty:
            return None
        r = same_day.iloc[-1]
    else:
        r = row.iloc[-1]

    return {
        "turnover": safe_float(r.get("turnover")),
        "float_mv": safe_float(r.get("float_mv")),
        "total_mv": safe_float(r.get("total_mv")),
        "snapshot_date": str(r.get("snapshot_date") or signal_text),
        "available": True,
    }


# =========================
# 通达信指标
# =========================
def tdx_sma(series: pd.Series, n: int, m: int) -> pd.Series:
    """通达信 SMA(X,N,M)：Y=(M*X+(N-M)*Y')/N。首个有效值作为初值。"""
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
        "c": c,
        "o": o,
        "h": h,
        "l": l,
        "v": v,
        "ma5": ma5,
        "ma10": ma10,
        "ma20": ma20,
        "ma30": ma30,
        "ma60": ma60,
        "k": k,
        "d": d,
        "j": j,
        "v5": v5,
        "v20": v20,
        "rsv": rsv,
    }


def f_filter(condition: pd.Series, n: int = FILTER_N) -> pd.Series:
    """
    通达信 FILTER(X,N)：
    首次成立后屏蔽其后 N 根 K 线；屏蔽期间即使再次成立也不延长窗口。
    """
    out = pd.Series(False, index=condition.index, dtype=bool)
    block_until = -10**18

    for i, value in enumerate(condition):
        if bool(value) and i > block_until:
            out.iloc[i] = True
            block_until = i + n

    return out


def evaluate(
    df: pd.DataFrame,
    code: str,
    name: str,
    signal_date: pd.Timestamp,
    financial: Optional[Dict[str, Any]],
    float_info: Optional[Dict[str, Any]],
) -> Tuple[bool, Dict[str, Any], Optional[pd.Series]]:
    ind = calc_indicators(df)
    c, o, h, l, v = (ind[k] for k in ("c", "o", "h", "l", "v"))
    ma5, ma10, ma20, ma30, ma60 = (
        ind[k] for k in ("ma5", "ma10", "ma20", "ma30", "ma60")
    )
    k, d, j, v5, v20 = (ind[k] for k in ("k", "d", "j", "v5", "v20"))

    target_mask = df["date"] == signal_date
    if not target_mask.any():
        return False, {"reason": "无指定交易日数据"}, None

    idx = int(df.index[target_mask][0])

    non_st = pd.Series(not is_st_name(name), index=df.index)

    change = c / c.shift(1)
    min_change = change.rolling(
        FLASH_DAYS, min_periods=FLASH_DAYS
    ).min()
    no_flash = (
        (c > MIN_PRICE)
        & (v > 0)
        & (min_change >= FLASH_LIMIT)
    )

    if ENABLE_FINANCIAL:
        if financial is None:
            financial_ok = not REQUIRE_FINANCIAL
            fin_reason = (
                "财务数据缺失"
                if REQUIRE_FINANCIAL
                else "财务缺失放行"
            )
        else:
            profit = financial.get("net_profit")
            bps = financial.get("bps")
            debt = financial.get("debt_ratio")

            profit_ok = profit is not None and profit > 0
            equity_ok = bps is not None and bps > 0
            debt_ok = debt is None or debt < 80
            financial_ok = profit_ok and equity_ok and debt_ok
            fin_reason = (
                ""
                if financial_ok
                else f"净利润={profit}, 每股净资产={bps}, 资产负债率={debt}"
            )
    else:
        financial_ok = True
        fin_reason = "财务过滤关闭"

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

    pullback20 = (
        (l <= ma20 * (1 + (PULLBACK_HIGH - 1)))
        & (l >= ma20 * PULLBACK_LOW)
    )
    pullback30 = (
        (l <= ma30 * (1 + (PULLBACK_HIGH - 1)))
        & (l >= ma30 * PULLBACK_LOW)
    )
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
    bias_ok = (bias < 0.10) & (bias > 0)

    volume_ok = (
        (v > v5 * VOL_LOW)
        & (v < v20 * VOL_HIGH)
        & (v / v.shift(1) > VOL_RISE)
    )

    turnover_series = pd.Series(np.nan, index=df.index, dtype=float)
    turnover_source = ""

    if ENABLE_TURNOVER:
        gbbq_shares = float_share_on_date(code, signal_date)

        if gbbq_shares and gbbq_shares > 0:
            target_v = safe_float(v.iloc[idx]) or 0.0
            volume_is_lots = target_v * 100 <= gbbq_shares
            v_unit = v * 100 if volume_is_lots else v
            turnover_series = v_unit / gbbq_shares * 100
            turnover_source = "通达信gbbq流通股本"
        else:
            float_mv = float_info.get("float_mv") if float_info else None

            if float_mv and float_mv > 0:
                float_shares = float_mv / c
                turnover_series = v / float_shares * 100
                turnover_source = "流通市值反推"
            else:
                live_turnover = (
                    float_info.get("turnover") if float_info else None
                )
                if live_turnover is not None:
                    if signal_date == df["date"].max():
                        turnover_series.iloc[-1] = live_turnover
                        turnover_source = "实时换手率"
                    else:
                        turnover_source = "历史换手率不可用"
                else:
                    turnover_source = "流通股本缺失"

        turnover_ok = turnover_series < TURNOVER_MAX
        target_turnover = turnover_series.iloc[idx]
        if REQUIRE_TURNOVER and pd.isna(target_turnover):
            turnover_ok = pd.Series(False, index=df.index)
    else:
        turnover_ok = pd.Series(True, index=df.index)
        turnover_source = "换手率过滤关闭"

    kdj_ok = (
        (k > d)
        & (j > j.shift(1))
        & (k > KDJ_K_MIN)
        & (k < KDJ_K_MAX)
    )

    raw_condition = (
        non_st
        & no_flash
        & financial_ok
        & trend
        & bull
        & divergence
        & pullback
        & stabilize
        & bias_ok
        & volume_ok
        & turnover_ok
        & kdj_ok
    )

    filtered = f_filter(raw_condition, FILTER_N)

    checks = {
        "非ST": bool(non_st.iloc[idx]),
        "无闪崩/价格": bool(no_flash.iloc[idx]),
        "财务": bool(financial_ok),
        "趋势": bool(trend.iloc[idx]),
        "多头": bool(bull.iloc[idx]),
        "发散紧凑": bool(divergence.iloc[idx]),
        "回踩": bool(pullback.iloc[idx]),
        "企稳": bool(stabilize.iloc[idx]),
        "乖离": bool(bias_ok.iloc[idx]),
        "量能": bool(volume_ok.iloc[idx]),
        "换手": bool(turnover_ok.iloc[idx]),
        "KDJ": bool(kdj_ok.iloc[idx]),
    }

    detail = {
        "code": code,
        "name": name,
        "signal_date": signal_date.strftime("%Y-%m-%d"),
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
        "turnover_pct": safe_float(turnover_series.iloc[idx]),
        "turnover_source": turnover_source,
        "financial_reason": fin_reason,
        "raw_signal": bool(raw_condition.iloc[idx]),
        "filtered_signal": bool(filtered.iloc[idx]),
        "checks": checks,
        "missing": [k for k, ok in checks.items() if not ok],
    }

    return bool(filtered.iloc[idx]), detail, raw_condition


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
            return {
                str(x)
                for x in (data.get("sent") or data.get("keys") or [])
            }
    except Exception:
        pass

    return set()


def save_seen(seen: set) -> None:
    try:
        SEEN_FILE.write_text(
            json.dumps(sorted(seen), ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
    except Exception as e:
        print(f"保存去重文件失败: {e}", flush=True)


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
        for s in signals:
            row = {k: s.get(k, "") for k in fields}
            row["scan_time"] = now
            row["missing"] = ",".join(s.get("missing") or [])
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
        for d in details:
            row = {k: d.get(k, "") for k in fields}
            row["scan_time"] = now
            row["missing"] = ",".join(d.get("missing") or [])
            writer.writerow(row)


def format_message(signals: List[Dict[str, Any]]) -> str:
    now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    lines = [
        f"【{STRATEGY_TAG}】买入信号",
        f"共 {len(signals)} 只｜扫描时间：{now}",
        "",
    ]

    for i, s in enumerate(signals, 1):
        lines.extend([
            f"{i}. 🔴 {s['code']} {s.get('name') or ''}",
            f"信号日期：{s['signal_date']}｜现价：{s['close']:.2f}",
            (
                "MA5/10/20/30/60："
                f"{s['ma5']:.2f}/{s['ma10']:.2f}/{s['ma20']:.2f}/"
                f"{s['ma30']:.2f}/{s['ma60']:.2f}"
            ),
            f"KDJ：K={s['k']:.1f} D={s['d']:.1f} J={s['j']:.1f}",
            f"MA20乖离：{s['bias_pct']:.2f}%",
        ])

        if s.get("turnover_pct") is not None:
            lines.append(f"换手率：{s['turnover_pct']:.2f}%")

        lines.append("")

    return "\n".join(lines).rstrip()


def send_dingtalk(message: str) -> bool:
    if not PUSH_URL:
        print("未配置 PUSH_URL，仅输出和写文件。", flush=True)
        return True

    payload = {"msgtype": "text", "text": {"content": message}}

    for attempt in range(1, DINGTALK_RETRY + 1):
        try:
            resp = requests.post(
                PUSH_URL,
                json=payload,
                timeout=DINGTALK_TIMEOUT,
                headers={
                    "Content-Type": "application/json; charset=utf-8"
                },
            )
            try:
                js = resp.json()
            except Exception:
                js = {"text": resp.text[:300]}

            if resp.status_code == 200 and js.get("errcode", 0) == 0:
                print("钉钉消息已发送", flush=True)
                return True

            print(f"钉钉发送失败 attempt={attempt}: {js}", flush=True)
        except Exception as e:
            print(f"钉钉请求异常 attempt={attempt}: {e}", flush=True)

        if attempt < DINGTALK_RETRY:
            time.sleep(2 * attempt)

    return False


def push_signals(signals: List[Dict[str, Any]]) -> bool:
    if not signals:
        return True

    ok = True
    for i in range(0, len(signals), DINGTALK_BATCH):
        batch = signals[i:i + DINGTALK_BATCH]
        msg = format_message(batch)

        print(
            "\n" + "=" * 70 + "\n" + msg + "\n" + "=" * 70,
            flush=True,
        )

        if PUSH_TYPE == "dingtalk":
            ok = send_dingtalk(msg) and ok
        else:
            print("PUSH_TYPE 非 dingtalk，跳过远程推送。", flush=True)

    return ok


# =========================
# 主流程
# =========================
def main() -> int:
    target = target_date()
    print(
        f"目标信号日：{target.strftime('%Y-%m-%d')}；复权：{ADJUST}",
        flush=True,
    )
    print(
        f"运行模式：FORCE_TEST={FORCE_TEST or '<空=全市场>'}",
        flush=True,
    )

    universe = build_universe()
    if not universe:
        print("股票池为空，结束。", flush=True)
        return 1

    fin_df = fetch_financial() if ENABLE_FINANCIAL else pd.DataFrame()
    float_df = fetch_float_share() if ENABLE_TURNOVER else pd.DataFrame()

    seen = load_seen()
    new_signals: List[Dict[str, Any]] = []
    diagnostics: List[Dict[str, Any]] = []
    scanned = 0
    errors = 0

    for code, name in universe:
        try:
            df = load_daily(code, target)
            if df is None or len(df) < MIN_BARS:
                continue

            # 目标日没有数据时，不使用后一日或其他日期冒充。
            if df["date"].max() != target:
                continue

            financial = financial_at(code, target, fin_df)
            float_info = float_at(code, target, float_df)

            ok, detail, _ = evaluate(
                df,
                code,
                name,
                target,
                financial,
                float_info,
            )

            if detail and "missing" in detail:
                diagnostics.append(detail)

            if not ok:
                continue

            dedup_key = f"{code}|{target.strftime('%Y-%m-%d')}"
            if dedup_key in seen:
                continue

            new_signals.append(detail)
            scanned += 1

            if scanned % 100 == 0:
                print(f"已发现新信号 {scanned} 只", flush=True)

        except Exception as e:
            errors += 1
            if errors <= 20:
                print(
                    f"处理失败 {code} {name}: "
                    f"{type(e).__name__}: {e}",
                    flush=True,
                )
            continue

    print(
        f"扫描完成：新信号 {len(new_signals)} 只，异常 {errors} 只",
        flush=True,
    )
    append_diagnostic(diagnostics)

    if new_signals:
        success = push_signals(new_signals)
        if success:
            append_signal_csv(new_signals)
            for s in new_signals:
                seen.add(f"{s['code']}|{s['signal_date']}")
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
