# -*- coding: utf-8 -*-
"""
秦川均线回踩买点监测程序（极速本地版）
====================
严格按通达信选股公式实现买入条件，并修复全市场扫描卡顿问题。

加速点：
1. 默认直接读取本地通达信 .day 文件（复权=none），只有本地缺失/过期才在线兜底；
2. 腾讯行情并发分批获取，同时获得名称、现价、换手率、流通市值；
3. 财务数据批量分页拉取，不逐只请求；
4. 换手率优先用行情自带换手率/流通市值计算，不再全市场拉流通股本接口；
5. 去掉重复的行情请求。

通达信选股条件：
- 非ST
- 财务：FINANCE(30)>0 且 FINANCE(34)>0 且 FINANCE(9)<80
- 无闪崩：C>2 且 V>0 且 COUNT(C/REF(C,1)<0.92,15)=0
- 趋势：MA20>MA30 且 MA30>MA60 且 MA20>REF(MA20,1) 且 MA30>REF(MA30,1)
- 多头：MA5>=MA10*0.995 且 MA10>=MA20*0.995 且 MA20>MA30
- 紧凑：MAX(MA5,MA10,MA20)/MIN(MA5,MA10,MA20)<1.05
- 发散：C>MA5 且 MA5>REF(MA5,1) 且 MA10>REF(MA10,1) 且 (紧凑 OR MA5>MA10)
- 回踩：COUNT(L<=MA20*1.03 AND L>=MA20*0.96,8)>=1 或 COUNT(L<=MA30*1.03 AND L>=MA30*0.96,8)>=1
- 企稳：C>O 且 C/REF(C,1)>1.015 且 C>MA5 且 C>MA10 且 C>MA20
- 乖离：(C-MA20)/MA20 在 0~0.10 之间
- 量：V>MA(V,5)*0.8 且 V<MA(V,20)*2.5 且 V/REF(V,1)>1.05
- 换手：V/CAPITAL*100<8
- KDJ：K>D 且 J>REF(J,1) 且 K>45 且 K<88
- 信号源：FILTER(条件,10)
"""

import os
import sys
import re
import time
import traceback
import glob
import json
import struct
import ctypes
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed

try:
    import winsound
except ImportError:
    winsound = None

import requests
import numpy as np
import pandas as pd
from datetime import datetime, time as dtime, timedelta

try:
    import akshare as ak
except Exception:
    ak = None

# ===================== 配置区 =====================
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
IS_WINDOWS = sys.platform.startswith("win")

DEFAULT_LOCAL_DIR = r"D:\new_tdx" if IS_WINDOWS else os.path.join(BASE_DIR, "tdx_data")
TDX_DIR = os.getenv("TDX_DIR", DEFAULT_LOCAL_DIR)

CACHE_DIR = os.getenv(
    "CACHE_DIR",
    r"D:\tdx_monitor\cache_all" if IS_WINDOWS else os.path.join(BASE_DIR, "cache_all")
)
UPDATE_TMP = os.getenv(
    "UPDATE_TMP",
    r"D:\tdx_monitor\update_tmp" if IS_WINDOWS else os.path.join(BASE_DIR, "update_tmp")
)
SIGNAL_LOG = os.getenv(
    "SIGNAL_LOG",
    r"D:\tdx_monitor\小韩MA信号记录.txt" if IS_WINDOWS else os.path.join(BASE_DIR, "小韩MA信号记录.txt")
)
CANDIDATE_LOG = os.getenv(
    "CANDIDATE_LOG",
    r"D:\tdx_monitor\小韩MA盘中候选.txt" if IS_WINDOWS else os.path.join(BASE_DIR, "小韩MA盘中候选.txt")
)
UNIVERSE_FILE = os.getenv("UNIVERSE_FILE", os.path.join(CACHE_DIR, "universe.csv"))
FINANCIAL_FILE = os.getenv("FINANCIAL_FILE", os.path.join(CACHE_DIR, "financial.csv"))
FLOAT_SHARE_FILE = os.getenv("FLOAT_SHARE_FILE", os.path.join(CACHE_DIR, "float_share.csv"))
SEEN_FILE = os.getenv("SEEN_FILE", os.path.join(BASE_DIR, "seen_xiaohan_ma.json"))

WEBHOOK = os.getenv(
    "PUSH_URL",
    "https://oapi.dingtalk.com/robot/send?access_token=替换为你的access_token"
)
PUSH_TYPE = os.getenv("PUSH_TYPE", "dingtalk").lower()
STRATEGY_TAG = "小韩MA公式"

FORCE_TEST = os.getenv("FORCE_TEST") or None
TEST_CODES = [
    x.strip()
    for x in os.getenv(
        "TEST_CODES", "600018,600704,601000,601018,601083,601816,603713,600926,000533,601228"
    ).split(",")
    if x.strip()
]

MATCH_ONCE = os.getenv(
    "MATCH_ONCE",
    "true" if FORCE_TEST == "匹配" else "false"
).lower() in ("1", "true", "yes")

SCAN_ONCE = os.getenv(
    "SCAN_ONCE",
    "true" if not IS_WINDOWS else "false"
).lower() in ("1", "true", "yes")

FORCE_TRADING_TIME = os.getenv(
    "FORCE_TRADING_TIME",
    "false"
).lower() in ("1", "true", "yes")

if SCAN_ONCE or FORCE_TEST in ("买", "候选", "匹配"):
    FORCE_TRADING_TIME = True

USE_LOCAL_DATA_IN_TEST = os.getenv(
    "USE_LOCAL_DATA_IN_TEST", "false"
).lower() in ("1", "true", "yes")

ALLOW_ONLINE_DAILY = os.getenv(
    "ALLOW_ONLINE_DAILY", "true"
).lower() in ("1", "true", "yes")

# 财务、换手过滤与通达信公式一致，默认开启
ENABLE_FINANCIAL_FILTER = os.getenv(
    "ENABLE_FINANCIAL_FILTER", "true"
).lower() in ("1", "true", "yes")

ENABLE_TURNOVER_FILTER = os.getenv(
    "ENABLE_TURNOVER_FILTER", "true"
).lower() in ("1", "true", "yes")

# 是否批量补全资产负债率（默认开启，几秒完成，不逐只请求）
ENABLE_DEBT_BATCH_FETCH = os.getenv(
    "ENABLE_DEBT_BATCH_FETCH", "true"
).lower() in ("1", "true", "yes")

ALLOW_MISSING_FINANCIAL = os.getenv(
    "ALLOW_MISSING_FINANCIAL", "false"
).lower() in ("1", "true", "yes")

# 资产负债率缺失时默认放行，避免接口偶发异常导致全市场无信号；
# 有负债率数据时必须 <80。
ALLOW_MISSING_DEBT = os.getenv(
    "ALLOW_MISSING_DEBT", "true"
).lower() in ("1", "true", "yes")

ALLOW_MISSING_TURNOVER = os.getenv(
    "ALLOW_MISSING_TURNOVER", "false"
).lower() in ("1", "true", "yes")

# 核心加速开关：默认使用本地 .day（复权=none）。
# 只有本地文件不存在或太旧时才请求在线日线。
PREFER_ONLINE_QFQ = os.getenv(
    "PREFER_ONLINE_QFQ", "false"
).lower() in ("1", "true", "yes")

SCAN_INTERVAL_SEC = 60
UNIVERSE_REFRESH_SEC = 86400
FINANCIAL_REFRESH_SEC = 86400 * 7
FLOAT_REFRESH_SEC = 86400

ENABLE_INTRADAY_CANDIDATE_ALERT = True
ENABLE_CLOSE_CONFIRM_ALERT = True

# ======== 策略参数 ========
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

# 图2结果均为主板，可保持 true 提速；公式含 30/688，如需完全覆盖可设 false
MAIN_BOARD_ONLY = os.getenv(
    "MAIN_BOARD_ONLY", "true"
).lower() in ("1", "true", "yes")

os.makedirs(CACHE_DIR, exist_ok=True)
os.makedirs(UPDATE_TMP, exist_ok=True)

SENT_FORMAL = set()
SENT_CANDIDATE = set()
LAST_UNIVERSE_UPDATE = 0
LAST_FINANCIAL_UPDATE = 0
LAST_FLOAT_UPDATE = 0
LAST_DATA_UPDATE_DATE = None
LAST_UPDATE_CHECK_DATE = None

# 复用连接，提高批量请求速度
HTTP = requests.Session()
HTTP.headers.update({"User-Agent": "Mozilla/5.0"})


# ===================== 基础工具 =====================
def extract_stock_code(path: str) -> str:
    name = os.path.basename(path).lower()
    m = re.search(r"(\d{6})", name)
    if m:
        return m.group(1)
    digits = re.sub(r"\D", "", name)
    return digits[-6:] if len(digits) >= 6 else ""


def is_main_board(code: str) -> bool:
    code = str(code or "").zfill(6)
    if not MAIN_BOARD_ONLY:
        return code.startswith((
            "000", "001", "002", "003",
            "300", "301",
            "600", "601", "603", "605", "688"
        ))
    return code.startswith((
        "600", "601", "603", "605",
        "000", "001", "002", "003"
    ))


def is_st(name: str) -> bool:
    u = str(name).upper()
    return ("ST" in u) or ("退" in str(name)) or ("*" in str(name))


def safe_float(x, default=np.nan):
    try:
        if pd.isna(x):
            return default
        return float(x)
    except Exception:
        return default


def log_line(path: str, text: str):
    try:
        with open(path, "a", encoding="utf-8") as f:
            f.write(text + "\n")
    except Exception as e:
        print("写日志失败:", e, flush=True)


def now_text():
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def is_trading_time():
    if FORCE_TRADING_TIME:
        return True
    now = datetime.now()
    if now.weekday() >= 5:
        return False
    t = now.time()
    return (
        dtime(9, 25) <= t <= dtime(11, 30)
        or dtime(13, 0) <= t <= dtime(15, 0)
    )


def is_after_close_confirm_time():
    if FORCE_TRADING_TIME:
        return True
    now = datetime.now()
    return now.weekday() < 5 and now.time() >= dtime(15, 5)


def latest_trade_date_int():
    now = datetime.now()
    d = now.date()
    if now.weekday() == 5:
        d -= timedelta(days=1)
    elif now.weekday() == 6:
        d -= timedelta(days=2)
    elif now.time() < dtime(15, 10):
        d -= timedelta(days=1)
        while d.weekday() >= 5:
            d -= timedelta(days=1)
    return int(d.strftime("%Y%m%d"))


# ===================== 通达信本地数据 =====================
def tdx_lday_dir(market: str) -> str:
    candidates = [
        os.path.join(TDX_DIR, "vipdoc", market, "lday"),
        os.path.join(TDX_DIR, market, "lday"),
        os.path.join(TDX_DIR, market),
    ]
    for folder in candidates:
        if os.path.isdir(folder) and glob.glob(os.path.join(folder, "*.day")):
            return folder
    return candidates[0]


def get_local_latest_date():
    latest = 0
    for market in ("sh", "sz"):
        folder = tdx_lday_dir(market)
        if not os.path.isdir(folder):
            continue
        files = glob.glob(os.path.join(folder, "*.day"))
        for path in files[:200]:
            try:
                with open(path, "rb") as f:
                    f.seek(0, os.SEEK_END)
                    size = f.tell()
                    if size < 32:
                        continue
                    f.seek(size - 32)
                    buf = f.read(32)
                rec = struct.unpack("<IIIIIfII", buf)
                if rec[0] > latest:
                    latest = int(rec[0])
            except Exception:
                continue
    return latest


def local_data_is_fresh():
    latest = get_local_latest_date()
    return latest > 0 and latest >= latest_trade_date_int()


def read_tdx_day(path: str, tail=260):
    if not os.path.exists(path):
        return None
    try:
        with open(path, "rb") as f:
            buf = f.read()

        n = len(buf) // 32
        if n < 60:
            return None

        start = max(0, n - tail)
        rows = []
        for i in range(start, n):
            rec = struct.unpack("<IIIIIfII", buf[i * 32:(i + 1) * 32])
            date = rec[0]
            if date < 19900101:
                continue
            rows.append((
                date,
                rec[1] / 100.0,
                rec[2] / 100.0,
                rec[3] / 100.0,
                rec[4] / 100.0,
                rec[6],  # 手
            ))

        if len(rows) < 60:
            return None

        df = pd.DataFrame(
            rows,
            columns=["date", "open", "high", "low", "close", "volume"]
        )
        df["date"] = pd.to_datetime(df["date"].astype(str))
        return df.reset_index(drop=True)
    except Exception:
        return None


def is_recent(df: pd.DataFrame, max_age_days=45):
    if df is None or df.empty:
        return False
    last = pd.Timestamp(df["date"].iloc[-1]).normalize()
    today = pd.Timestamp(datetime.now().date())
    return (today - last).days <= max_age_days


# ===================== 股票列表 =====================
def _normalize_code(value):
    return re.sub(r"\D", "", str(value))[-6:].zfill(6)


def fetch_tencent_quotes(universe, workers=8):
    """
    并发批量拉取腾讯行情。
    返回 code -> {name, price, open, high, low, vol, turnover, float_mv}
    """
    if not universe:
        return {}

    symbols = []
    for code, _ in universe:
        code = str(code).zfill(6)
        prefix = "sh" if code.startswith(("6", "9")) else "sz"
        symbols.append(prefix + code)

    chunks = [symbols[i:i + 80] for i in range(0, len(symbols), 80)]

    def fetch_chunk(chunk):
        out = {}
        try:
            url = "https://qt.gtimg.cn/q=" + ",".join(chunk)
            r = HTTP.get(
                url,
                timeout=8,
                headers={"Referer": "https://gu.qq.com/"}
            )
            r.encoding = "gbk"
            for line in r.text.strip().split(";"):
                line = line.strip()
                if '="' not in line:
                    continue
                left, right = line.split('="', 1)
                symbol = left.split("_")[-1]
                code = symbol[-6:]
                parts = right.split('"', 1)[0].split("~")
                if len(parts) < 39:
                    continue
                try:
                    price = float(parts[3])
                    if price <= 0:
                        continue
                    float_mv_yi = safe_float(parts[44]) if len(parts) > 44 else np.nan
                    out[code] = {
                        "name": parts[1].strip(),
                        "price": price,
                        "open": float(parts[5]) or price,
                        "high": float(parts[33]) or price,
                        "low": float(parts[34]) or price,
                        "vol": float(parts[6]),           # 手
                        "turnover": safe_float(parts[38]),  # %
                        "float_mv": (
                            float_mv_yi * 1e8
                            if not pd.isna(float_mv_yi) else np.nan
                        ),
                    }
                except Exception:
                    continue
        except Exception:
            pass
        return out

    result = {}
    with ThreadPoolExecutor(max_workers=workers) as ex:
        futs = [ex.submit(fetch_chunk, c) for c in chunks]
        for fut in as_completed(futs):
            try:
                result.update(fut.result())
            except Exception:
                continue
    return result


def build_universe(force=False):
    global LAST_UNIVERSE_UPDATE

    use_day = os.getenv(
        "USE_DAY_FILE_AS_UNIVERSE", "true"
    ).lower() in ("1", "true", "yes")

    if use_day and TDX_DIR and os.path.isdir(TDX_DIR):
        print("扫描通达信 day 文件作为股票池...", flush=True)
        t0 = time.time()
        code_set = set()

        for market in ("sh", "sz"):
            folder = tdx_lday_dir(market)
            files = glob.glob(os.path.join(folder, "*.day"))
            print(f"{market} 目录文件数: {len(files)}，目录={folder}", flush=True)
            for path in files:
                code = extract_stock_code(path)
                if is_main_board(code):
                    code_set.add(code)

        rows = [(code, code) for code in sorted(code_set)]
        print(f"day 文件股票数: {len(rows)}，耗时 {time.time()-t0:.2f}s", flush=True)
        LAST_UNIVERSE_UPDATE = time.time()
        return rows

    if not force and os.path.exists(UNIVERSE_FILE):
        if time.time() - os.path.getmtime(UNIVERSE_FILE) < UNIVERSE_REFRESH_SEC:
            df = pd.read_csv(UNIVERSE_FILE, dtype={"code": str})
            LAST_UNIVERSE_UPDATE = time.time()
            return [(str(r.code).zfill(6), str(r.name)) for r in df.itertuples()]

    code_set = set()
    if TDX_DIR and os.path.isdir(TDX_DIR):
        for market in ("sh", "sz"):
            for path in glob.glob(os.path.join(tdx_lday_dir(market), "*.day")):
                code = extract_stock_code(path)
                if is_main_board(code):
                    code_set.add(code)

    if not code_set and ALLOW_ONLINE_DAILY:
        try:
            spot = ak.stock_zh_a_spot_em()
            if spot is not None and not spot.empty:
                for code in spot["代码"].astype(str).str.zfill(6):
                    if is_main_board(code):
                        code_set.add(code)
        except Exception as e:
            print("在线股票列表获取失败:", e, flush=True)
        if not code_set:
            code_set = set(TEST_CODES)

    rows = [(code, code) for code in sorted(code_set)]
    LAST_UNIVERSE_UPDATE = time.time()
    print("股票列表数量:", len(rows), flush=True)
    return rows


# ===================== 财务数据（批量，极速） =====================
def latest_financial_report_dates():
    today = datetime.now()
    year = today.year
    quarter_end = [
        (3, 31, "0331"),
        (6, 30, "0630"),
        (9, 30, "0930"),
        (12, 31, "1231"),
    ]
    candidates = []
    for y in (year, year - 1, year - 2):
        for m, d, suffix in quarter_end:
            try:
                if datetime(y, m, d) <= today:
                    candidates.append(f"{y}{suffix}")
            except ValueError:
                pass
    return list(dict.fromkeys(candidates))


def fetch_financial_eastmoney_direct():
    headers = {
        "Referer": "https://data.eastmoney.com/bbsj/yjbb.html",
    }
    for report_date in latest_financial_report_dates()[:6]:
        report_date_fmt = (
            f"{report_date[:4]}-{report_date[4:6]}-{report_date[6:]}"
        )
        rows = []
        page = 1
        total_pages = 1
        while page <= total_pages and page <= 30:
            url = (
                "https://datacenter-web.eastmoney.com/api/data/v1/get"
                "?sortColumns=UPDATE_DATE,SECURITY_CODE&sortTypes=-1,-1"
                "&reportName=RPT_LICO_FN_CPD&columns=ALL"
                f"&filter=(REPORTDATE%3D%27{report_date_fmt}%27)"
                f"&pageNumber={page}&pageSize=500&source=WEB&client=WEB"
            )
            try:
                resp = HTTP.get(url, timeout=10, headers=headers)
                js = resp.json()
                result = js.get("result")
                data = result.get("data") if isinstance(result, dict) else None
                if not data:
                    break
                total_pages = int(result.get("pages") or page)
                rows.extend(data)
                page += 1
            except Exception as e:
                print(f"财务接口失败({report_date} p{page}): {e}", flush=True)
                break

        if not rows:
            continue

        df = pd.DataFrame(rows)
        code_col = next((x for x in df.columns if x in ("SECURITY_CODE", "股票代码")), None)
        profit_col = next(
            (x for x in df.columns if x in ("PARENT_NETPROFIT", "净利润-净利润", "归母净利润")),
            None
        )
        bvps_col = next((x for x in df.columns if x in ("BPS", "每股净资产")), None)
        equity_col = next((x for x in df.columns if x in ("TOTAL_PARENT_EQUITY", "归母净资产")), None)
        debt_col = next((x for x in df.columns if x in ("DEBT_ASSET_RATIO", "资产负债率")), None)

        if not code_col or not profit_col:
            continue

        out = pd.DataFrame({
            "code": df[code_col].astype(str).str.extract(r"(\d{6})")[0].str.zfill(6),
            "report_date": report_date,
            "net_profit": pd.to_numeric(df[profit_col], errors="coerce"),
            "equity": pd.to_numeric(df[equity_col], errors="coerce") if equity_col else np.nan,
            "bps": pd.to_numeric(df[bvps_col], errors="coerce") if bvps_col else np.nan,
            "debt_ratio": pd.to_numeric(df[debt_col], errors="coerce") if debt_col else np.nan,
        })
        out = out.dropna(subset=["code"]).drop_duplicates("code", keep="last")
        if not out.empty:
            return out, report_date

    return pd.DataFrame(columns=["code", "report_date", "net_profit", "equity", "bps", "debt_ratio"]), None


def fetch_balance_debt_batch_eastmoney(report_date: str):
    if not report_date or len(str(report_date)) != 8:
        return pd.DataFrame(columns=["code", "debt_ratio"])

    report_date_fmt = f"{report_date[:4]}-{report_date[4:6]}-{report_date[6:]}"
    headers = {"Referer": "https://data.eastmoney.com/bbsj/zcfzb.html"}

    rows = []
    page = 1
    total_pages = 1
    while page <= total_pages and page <= 30:
        url = (
            "https://datacenter-web.eastmoney.com/api/data/v1/get"
            "?sortColumns=SECURITY_CODE&sortTypes=1"
            "&reportName=RPT_DMSK_FN_BALANCE"
            "&columns=SECURITY_CODE,REPORT_DATE,TOTAL_ASSETS,TOTAL_LIABILITIES,DEBT_ASSET_RATIO"
            f"&filter=(REPORT_DATE%3D%27{report_date_fmt}%27)"
            f"&pageNumber={page}&pageSize=500&source=WEB&client=WEB"
        )
        try:
            js = HTTP.get(url, timeout=10, headers=headers).json()
            result = js.get("result")
            data = result.get("data") if isinstance(result, dict) else None
            if not data:
                break
            total_pages = int(result.get("pages") or page)
            rows.extend(data)
            page += 1
        except Exception as e:
            print(f"负债率批量接口失败({report_date} p{page}): {e}", flush=True)
            break

    if not rows:
        return pd.DataFrame(columns=["code", "debt_ratio"])

    df = pd.DataFrame(rows)
    code_col = next((x for x in df.columns if x in ("SECURITY_CODE", "股票代码")), None)
    if not code_col:
        return pd.DataFrame(columns=["code", "debt_ratio"])

    debt_ratio = (
        pd.to_numeric(df["DEBT_ASSET_RATIO"], errors="coerce")
        if "DEBT_ASSET_RATIO" in df.columns else pd.Series(np.nan, index=df.index)
    )
    if "TOTAL_LIABILITIES" in df.columns and "TOTAL_ASSETS" in df.columns:
        liab = pd.to_numeric(df["TOTAL_LIABILITIES"], errors="coerce")
        assets = pd.to_numeric(df["TOTAL_ASSETS"], errors="coerce")
        calc = np.where((assets > 0) & debt_ratio.isna(), liab / assets * 100.0, debt_ratio)
        debt_ratio = pd.Series(calc, index=df.index)

    out = pd.DataFrame({
        "code": df[code_col].astype(str).str.extract(r"(\d{6})")[0].str.zfill(6),
        "debt_ratio": pd.to_numeric(debt_ratio, errors="coerce"),
    })
    out = out.dropna(subset=["code"]).drop_duplicates("code", keep="last")
    print(f"批量资产负债率完成: {len(out)} 只", flush=True)
    return out


def refresh_financial(force=False):
    global LAST_FINANCIAL_UPDATE
    t0 = time.time()

    if not force and os.path.exists(FINANCIAL_FILE):
        if time.time() - os.path.getmtime(FINANCIAL_FILE) < FINANCIAL_REFRESH_SEC:
            cached = pd.read_csv(FINANCIAL_FILE, dtype={"code": str})
            if "debt_ratio" in cached.columns and cached["debt_ratio"].notna().sum() > 100:
                print(f"使用财务缓存: {len(cached)} 只", flush=True)
                return cached

    print("批量刷新财务数据...", flush=True)
    try:
        out, report_date = fetch_financial_eastmoney_direct()
        if not out.empty:
            if ENABLE_DEBT_BATCH_FETCH and out["debt_ratio"].isna().sum() > 0:
                debt_df = fetch_balance_debt_batch_eastmoney(report_date)
                if debt_df.empty:
                    for rd in latest_financial_report_dates()[:4]:
                        if rd == report_date:
                            continue
                        debt_df = fetch_balance_debt_batch_eastmoney(rd)
                        if not debt_df.empty:
                            break
                if not debt_df.empty:
                    out = out.drop(columns=["debt_ratio"]).merge(debt_df, on="code", how="left")

            out.to_csv(FINANCIAL_FILE, index=False, encoding="utf-8-sig")
            LAST_FINANCIAL_UPDATE = time.time()
            print(
                f"财务数据完成: {len(out)} 只，报告期 {report_date}，"
                f"负债率有效 {out['debt_ratio'].notna().sum()} 只，"
                f"耗时 {time.time()-t0:.2f}s",
                flush=True
            )
            return out
    except Exception as e:
        print("财务刷新异常:", e, flush=True)

    if os.path.exists(FINANCIAL_FILE):
        print("财务接口失败，使用旧缓存", flush=True)
        return pd.read_csv(FINANCIAL_FILE, dtype={"code": str})

    print("无财务缓存，跳过财务过滤", flush=True)
    return pd.DataFrame(columns=["code", "report_date", "net_profit", "equity", "bps", "debt_ratio"])


# ===================== 指标与策略 =====================
def tdx_sma(s: pd.Series, n: int, m: int):
    x = pd.to_numeric(s, errors="coerce")
    out = pd.Series(np.nan, index=s.index, dtype=float)
    started = False
    y = 0.0
    for i, value in enumerate(x):
        if pd.isna(value) or not np.isfinite(value):
            continue
        if not started:
            y = float(value)
            started = True
        else:
            y = (m * float(value) + (n - m) * y) / n
        out.iloc[i] = y
    return out


def calc_indicators(df: pd.DataFrame):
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

    low9 = l.rolling(KDJ_N, min_periods=KDJ_N).min()
    high9 = h.rolling(KDJ_N, min_periods=KDJ_N).max()
    denom = (high9 - low9).replace(0, np.nan)
    rsv = (c - low9) / denom * 100
    rsv = rsv.where(high9.notna() & low9.notna() & c.notna())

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


def evaluate_conditions(
    df: pd.DataFrame,
    name: str,
    code: str,
    financial_row=None,
    float_row=None,
    turnover_override=None
):
    if df is None or len(df) < 60:
        return None, {}

    df = df.copy()
    for col in ("open", "high", "low", "close", "volume"):
        df[col] = pd.to_numeric(df[col], errors="coerce")

    if "date" in df.columns:
        df["date"] = pd.to_datetime(df["date"], errors="coerce")
        df = df[df["date"].notna()].drop_duplicates("date", keep="last")
        df = df.sort_values("date").reset_index(drop=True)

    if len(df) < 60:
        return None, {}

    ind = calc_indicators(df)
    c, o, h, l, v = (ind[x] for x in ("c", "o", "h", "l", "v"))
    ma5, ma10, ma20, ma30, ma60 = (ind[x] for x in ("ma5", "ma10", "ma20", "ma30", "ma60"))
    k, d, j, v5, v20 = (ind[x] for x in ("k", "d", "j", "v5", "v20"))

    # 先做最后一根 K 线的快速技术判定，能提前剔除绝大多数股票，极大加速
    last_i = len(df) - 1
    if pd.isna(ma60.iloc[last_i]) or pd.isna(k.iloc[last_i]) or pd.isna(v20.iloc[last_i]):
        return None, {}

    # 非ST
    non_st = pd.Series(not is_st(name), index=df.index)

    # 财务
    if ENABLE_FINANCIAL_FILTER:
        financial_dict = financial_row if isinstance(financial_row, dict) else None
        if financial_dict is None and financial_row is not None:
            try:
                financial_dict = financial_row.to_dict()
            except Exception:
                financial_dict = {}

        if financial_dict:
            profit = safe_float(financial_dict.get("net_profit"))
            bps = safe_float(financial_dict.get("bps"))
            equity = safe_float(financial_dict.get("equity"))
            debt = safe_float(financial_dict.get("debt_ratio"))

            if not pd.isna(bps):
                nav_ok = bps > 0
            elif not pd.isna(equity):
                nav_ok = equity > 0
            else:
                nav_ok = False

            profit_ok = (not pd.isna(profit) and profit > 0)
            debt_ok = (
                (pd.isna(debt) or debt < 80)
                if ALLOW_MISSING_DEBT
                else (not pd.isna(debt) and debt < 80)
            )
            financial_ok = bool(profit_ok and nav_ok and debt_ok)
        else:
            financial_ok = bool(ALLOW_MISSING_FINANCIAL)
    else:
        financial_ok = True

    if not financial_ok:
        # 财务不通过直接返回，不需要算历史过滤
        detail = {
            "close": float(c.iloc[-1]),
            "ma5": safe_float(ma5.iloc[-1]),
            "ma10": safe_float(ma10.iloc[-1]),
            "ma20": safe_float(ma20.iloc[-1]),
            "ma30": safe_float(ma30.iloc[-1]),
            "ma60": safe_float(ma60.iloc[-1]),
            "k": safe_float(k.iloc[-1]),
            "d": safe_float(d.iloc[-1]),
            "j": safe_float(j.iloc[-1]),
            "bias": safe_float((c.iloc[-1] - ma20.iloc[-1]) / ma20.iloc[-1] * 100),
            "turnover": np.nan,
            "checks": {"财务": False},
            "missing": ["财务"],
        }
        return pd.Series(False, index=df.index), detail

    # 无闪崩
    daily_change = c / c.shift(1)
    crash_flag = (daily_change < FLASH_CRASH_LIMIT).fillna(False)
    crash_count = crash_flag.rolling(FLASH_CRASH_DAYS, min_periods=FLASH_CRASH_DAYS).sum()
    no_flash = ((c > MIN_PRICE) & (v > 0) & (crash_count == 0)).fillna(False).astype(bool)

    # 趋势
    trend = (
        (ma20 > ma30) & (ma30 > ma60)
        & (ma20 > ma20.shift(1)) & (ma30 > ma30.shift(1))
    ).fillna(False).astype(bool)

    # 多头
    bull = (
        (ma5 >= ma10 * 0.995)
        & (ma10 >= ma20 * 0.995)
        & (ma20 > ma30)
    ).fillna(False).astype(bool)

    # 紧凑
    ma_max = pd.concat([ma5, ma10, ma20], axis=1).max(axis=1)
    ma_min = pd.concat([ma5, ma10, ma20], axis=1).min(axis=1)
    compact = ((ma_max / ma_min) < 1.05).fillna(False).astype(bool)

    # 发散
    divergence = (
        (c > ma5)
        & (ma5 > ma5.shift(1))
        & (ma10 > ma10.shift(1))
        & (compact | (ma5 > ma10))
    ).fillna(False).astype(bool)

    # 回踩
    pb20_hit = ((l <= ma20 * PULLBACK_HIGH) & (l >= ma20 * PULLBACK_LOW)).fillna(False)
    pb30_hit = ((l <= ma30 * PULLBACK_HIGH) & (l >= ma30 * PULLBACK_LOW)).fillna(False)
    pb20_count = pb20_hit.rolling(PULLBACK_DAYS, min_periods=1).sum()
    pb30_count = pb30_hit.rolling(PULLBACK_DAYS, min_periods=1).sum()
    pullback = ((pb20_count >= 1) | (pb30_count >= 1)).fillna(False).astype(bool)

    # 企稳
    stabilize = (
        (c > o)
        & (c / c.shift(1) > 1.015)
        & (c > ma5) & (c > ma10) & (c > ma20)
    ).fillna(False).astype(bool)

    # 乖离
    bias = (c - ma20) / ma20
    bias_ok = ((bias < 0.10) & (bias > 0)).fillna(False).astype(bool)

    # 量
    volume_ok = (
        (v > v5 * VOL_LOW_RATIO)
        & (v < v20 * VOL_HIGH_RATIO)
        & (v / v.shift(1) > VOL_RISE_RATIO)
    ).fillna(False).astype(bool)

    # 换手
    turnover_series = pd.Series(np.nan, index=df.index)
    if ENABLE_TURNOVER_FILTER:
        if turnover_override is not None and not pd.isna(turnover_override):
            turnover_series.iloc[-1] = safe_float(turnover_override)

        if float_row is not None:
            float_dict = float_row if isinstance(float_row, dict) else None
            if float_dict is None:
                try:
                    float_dict = float_row.to_dict()
                except Exception:
                    float_dict = {}

            turnover = safe_float(float_dict.get("turnover"))
            float_mv = safe_float(float_dict.get("float_mv"))

            if (pd.isna(turnover_series.iloc[-1])
                    and not pd.isna(turnover) and turnover > 0):
                turnover_series.iloc[-1] = turnover

            if not pd.isna(float_mv) and float_mv > 0:
                # 用流通市值推导历史换手率：V 手 -> *100 股
                float_share = float_mv / c
                hist = (v * 100.0) / float_share * 100.0
                # 最后一根若已有实时换手率，优先使用实时值
                if not pd.isna(turnover_series.iloc[-1]):
                    hist.iloc[-1] = turnover_series.iloc[-1]
                turnover_series = hist

        if pd.isna(turnover_series.iloc[-1]):
            turnover_ok = pd.Series(bool(ALLOW_MISSING_TURNOVER), index=df.index)
        else:
            turnover_ok = (turnover_series < 8).fillna(False)
    else:
        turnover_ok = pd.Series(True, index=df.index)

    # KDJ
    kdj_ok = (
        (k > d)
        & (j > j.shift(1))
        & (k > KDJ_K_MIN)
        & (k < KDJ_K_MAX)
    ).fillna(False).astype(bool)

    condition = (
        non_st
        & pd.Series(bool(financial_ok), index=df.index)
        & no_flash
        & trend
        & bull
        & divergence
        & pullback
        & stabilize
        & bias_ok
        & volume_ok
        & turnover_ok
        & kdj_ok
    ).fillna(False).astype(bool)

    # 如果今天原始条件都不满足，直接快速返回，不需要计算回踩日期详情
    if not bool(condition.iloc[last_i]):
        checks = {
            "非ST": bool(non_st.iloc[last_i]),
            "财务": bool(financial_ok),
            "无闪崩": bool(no_flash.iloc[last_i]),
            "趋势": bool(trend.iloc[last_i]),
            "多头": bool(bull.iloc[last_i]),
            "发散": bool(divergence.iloc[last_i]),
            "回踩": bool(pullback.iloc[last_i]),
            "企稳": bool(stabilize.iloc[last_i]),
            "乖离": bool(bias_ok.iloc[last_i]),
            "量": bool(volume_ok.iloc[last_i]),
            "换手": bool(turnover_ok.iloc[last_i]),
            "KDJ": bool(kdj_ok.iloc[last_i]),
        }
        detail = {
            "close": float(c.iloc[-1]),
            "ma5": safe_float(ma5.iloc[-1]),
            "ma10": safe_float(ma10.iloc[-1]),
            "ma20": safe_float(ma20.iloc[-1]),
            "ma30": safe_float(ma30.iloc[-1]),
            "ma60": safe_float(ma60.iloc[-1]),
            "k": safe_float(k.iloc[-1]),
            "d": safe_float(d.iloc[-1]),
            "j": safe_float(j.iloc[-1]),
            "bias": safe_float(bias.iloc[-1]) * 100 if not pd.isna(bias.iloc[-1]) else np.nan,
            "turnover": safe_float(turnover_series.iloc[-1]) if ENABLE_TURNOVER_FILTER else np.nan,
            "checks": checks,
            "missing": [x for x, ok in checks.items() if not ok],
        }
        return condition, detail

    # 仅对原始条件满足的股票计算回踩日期详情
    pb_hit_any = pb20_hit | pb30_hit
    pullback_date_text = ""
    if bool(pb_hit_any.iloc[-1]):
        pullback_date_text = df["date"].iloc[-1].strftime("%Y-%m-%d")
    else:
        recent = pb_hit_any.tail(PULLBACK_DAYS)
        hit_idx = recent[recent].index
        if len(hit_idx) > 0:
            pullback_date_text = df["date"].loc[hit_idx[-1]].strftime("%Y-%m-%d")

    checks = {
        "非ST": True,
        "财务": True,
        "无闪崩": True,
        "趋势": True,
        "多头": True,
        "发散": True,
        "回踩": True,
        "企稳": True,
        "乖离": True,
        "量": True,
        "换手": True,
        "KDJ": True,
    }

    detail = {
        "close": float(c.iloc[-1]),
        "ma5": safe_float(ma5.iloc[-1]),
        "ma10": safe_float(ma10.iloc[-1]),
        "ma20": safe_float(ma20.iloc[-1]),
        "ma30": safe_float(ma30.iloc[-1]),
        "ma60": safe_float(ma60.iloc[-1]),
        "k": safe_float(k.iloc[-1]),
        "d": safe_float(d.iloc[-1]),
        "j": safe_float(j.iloc[-1]),
        "bias": safe_float(bias.iloc[-1]) * 100 if not pd.isna(bias.iloc[-1]) else np.nan,
        "turnover": safe_float(turnover_series.iloc[-1]) if ENABLE_TURNOVER_FILTER else np.nan,
        "pullback_date": pullback_date_text,
        "checks": checks,
        "missing": [],
    }
    return condition, detail


def apply_filter(condition: pd.Series, cooldown=SIGNAL_COOLDOWN_BARS):
    out = pd.Series(False, index=condition.index)
    last = -10**9
    for i in range(len(condition)):
        if bool(condition.iloc[i]) and (i - last) > cooldown:
            out.iloc[i] = True
            last = i
    return out


def detect_signal(df, code, name, financial_row=None, float_row=None, turnover_override=None, force=None):
    if force in ("买", "候选"):
        last_date = df["date"].iloc[-1].strftime("%Y-%m-%d")
        price = float(df["close"].iloc[-1])
        return force, last_date, price, {
            "checks": {}, "missing": [], "close": price,
            "ma5": np.nan, "ma10": np.nan, "ma20": np.nan,
            "ma30": np.nan, "ma60": np.nan,
            "k": np.nan, "d": np.nan, "j": np.nan,
            "turnover": np.nan, "bias": np.nan,
        }

    condition, detail = evaluate_conditions(
        df, name, code, financial_row, float_row, turnover_override
    )
    if condition is None:
        return None

    if not bool(condition.iloc[-1]):
        return None

    filtered = apply_filter(condition)
    if not bool(filtered.iloc[-1]):
        return None

    last_date = df["date"].iloc[-1].strftime("%Y-%m-%d")
    return "买", last_date, detail["close"], detail


# ===================== 在线日线兜底 =====================
def fetch_online_daily(code, tail=260, retries=2):
    if not ALLOW_ONLINE_DAILY:
        return None
    secid = f"1.{code}" if code.startswith(("6", "9")) else f"0.{code}"
    url = "https://push2his.eastmoney.com/api/qt/stock/kline/get"
    params = {
        "secid": secid,
        "fields1": "f1,f2,f3,f4,f5,f6",
        "fields2": "f51,f52,f53,f54,f55,f56,f57,f58",
        "klt": "101",
        "fqt": "1",
        "beg": "0",
        "end": "20500101",
        "lmt": str(tail),
    }
    for _ in range(retries):
        try:
            r = HTTP.get(
                url, params=params, timeout=8,
                headers={"Referer": "https://quote.eastmoney.com/"}
            )
            data = r.json()
            klines = ((data or {}).get("data") or {}).get("klines") or []
            if not klines:
                continue
            rows = []
            for line in klines:
                p = str(line).split(",")
                if len(p) < 6:
                    continue
                rows.append((
                    pd.Timestamp(p[0]),
                    float(p[1]), float(p[3]), float(p[4]),
                    float(p[2]), float(p[5])
                ))
            if len(rows) < 60:
                continue
            return pd.DataFrame(
                rows, columns=["date", "open", "high", "low", "close", "volume"]
            ).reset_index(drop=True)
        except Exception:
            continue
    return None


def merge_today(df, q):
    if df is None or not q:
        return df
    today = pd.Timestamp(datetime.now().date())
    price = q.get("price", 0) or 0
    if price <= 0:
        return df
    open_ = q.get("open", 0) or price
    high = q.get("high", 0) or price
    low = q.get("low", 0) or price
    vol = q.get("vol", 0) or 0

    if len(df) and df["date"].iloc[-1].normalize() == today:
        idx = df.index[-1]
        df.loc[idx, "open"] = open_
        df.loc[idx, "high"] = max(high, price)
        df.loc[idx, "low"] = min(low, price)
        df.loc[idx, "close"] = price
        df.loc[idx, "volume"] = vol
    else:
        df = pd.concat([df, pd.DataFrame([{
            "date": today, "open": open_, "high": high,
            "low": low, "close": price, "volume": vol,
        }])], ignore_index=True)
    return df


# ===================== 提醒与日志 =====================
def send_dingtalk(msg):
    if not WEBHOOK or "替换为你的access_token" in WEBHOOK:
        print("未配置钉钉 WEBHOOK，跳过推送", flush=True)
        return False
    try:
        headers = {"Content-Type": "application/json; charset=utf-8"}
        payload = {"msgtype": "text", "text": {"content": msg}}
        resp = HTTP.post(WEBHOOK, headers=headers, json=payload, timeout=10)
        result = resp.json()
        errcode = result.get("errcode", 0) if isinstance(result, dict) else 0
        if resp.status_code == 200 and errcode in (0, None):
            print("钉钉消息已发送", flush=True)
            return True
        print(f"钉钉发送失败: {resp.status_code} {result}", flush=True)
        return False
    except Exception as e:
        print("钉钉发送异常:", e, flush=True)
        return False


def popup_and_sound(title, msg):
    print(f"[{title}] {msg}", flush=True)
    try:
        if winsound is not None:
            winsound.MessageBeep(winsound.MB_ICONEXCLAMATION)
    except Exception:
        pass
    def show():
        try:
            ctypes.windll.user32.MessageBoxW(0, msg, title, 0x1000)
        except Exception:
            pass
    threading.Thread(target=show, daemon=True).start()


def notify(title, msg, send_ding=True, popup=True):
    print(msg, flush=True)
    if popup:
        popup_and_sound(title, msg)
    if send_ding:
        send_dingtalk(msg)


def signal_message(code, name, sig, trigger_date, price, detail):
    if sig == "候选":
        title = f"【{STRATEGY_TAG}】盘中候选"
        emoji = "🟡"
    else:
        title = f"【{STRATEGY_TAG}】买入信号"
        emoji = "🔴"
    display_name = str(name or "").strip()
    if not display_name or display_name == code:
        display_name = "未知名称"

    lines = [
        f"{emoji} {title}：{code} {display_name}",
        f"触发策略：{STRATEGY_TAG}",
        f"信号日期：{trigger_date}",
        f"现价：{price:.2f}",
    ]
    if detail:
        if not pd.isna(detail.get("ma20", np.nan)):
            lines.append(
                "MA5/10/20/30/60："
                f"{detail['ma5']:.2f}/{detail['ma10']:.2f}/"
                f"{detail['ma20']:.2f}/{detail['ma30']:.2f}/"
                f"{detail['ma60']:.2f}"
            )
        if not pd.isna(detail.get("k", np.nan)):
            lines.append(
                f"KDJ：K={detail['k']:.1f} D={detail['d']:.1f} J={detail['j']:.1f}"
            )
        if not pd.isna(detail.get("bias", np.nan)):
            lines.append(f"MA20乖离：{detail['bias']:.2f}%")
        if not pd.isna(detail.get("turnover", np.nan)):
            lines.append(f"换手率：{detail['turnover']:.2f}%")
        if detail.get("pullback_date"):
            lines.append(f"回踩日期：{detail['pullback_date']}")
        if detail.get("missing"):
            lines.append("未满足：" + "、".join(detail["missing"]))
    return title, "\n".join(lines)


def write_formal_log(code, name, trigger_date, price, detail):
    header = (
        "触发时间 | 策略 | 代码 | 名称 | 信号 | 信号日期 | 价格 | "
        "MA5 | MA10 | MA20 | MA30 | MA60 | K | D | J | 乖离% | 换手%\n"
    )
    if not os.path.exists(SIGNAL_LOG) or os.path.getsize(SIGNAL_LOG) == 0:
        log_line(SIGNAL_LOG, header.rstrip())
    def f(x):
        return "" if x is None or pd.isna(x) else f"{x:.4f}"
    row = " | ".join([
        now_text(), STRATEGY_TAG, code, name, "买入", trigger_date, f"{price:.2f}",
        f(detail.get("ma5")), f(detail.get("ma10")), f(detail.get("ma20")),
        f(detail.get("ma30")), f(detail.get("ma60")),
        f(detail.get("k")), f(detail.get("d")), f(detail.get("j")),
        f(detail.get("bias")), f(detail.get("turnover")),
    ])
    log_line(SIGNAL_LOG, row)


def write_candidate_log(code, name, trigger_date, price, detail):
    header = "时间 | 策略 | 代码 | 名称 | 日期 | 价格 | 未满足/状态\n"
    if not os.path.exists(CANDIDATE_LOG) or os.path.getsize(CANDIDATE_LOG) == 0:
        log_line(CANDIDATE_LOG, header.rstrip())
    log_line(
        CANDIDATE_LOG,
        f"{now_text()} | {STRATEGY_TAG} | {code} | {name} | "
        f"{trigger_date} | {price:.2f} | " + ",".join(detail.get("missing", []))
    )


# ===================== 去重 =====================
def load_seen():
    try:
        with open(SEEN_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
        if isinstance(data, list):
            return {str(x) for x in data}
        if isinstance(data, dict):
            keys = data.get("sent") or data.get("keys") or []
            return {str(x) for x in keys}
    except Exception:
        pass
    return set()


def save_seen():
    try:
        today = datetime.now().date()
        kept = set()
        for key in SENT_FORMAL | SENT_CANDIDATE:
            parts = str(key).split("|")
            if len(parts) >= 2:
                try:
                    sd = datetime.strptime(parts[-1], "%Y-%m-%d").date()
                    if (today - sd).days <= 30:
                        kept.add(str(key))
                except ValueError:
                    kept.add(str(key))
            else:
                kept.add(str(key))
        with open(SEEN_FILE, "w", encoding="utf-8") as f:
            json.dump(sorted(kept), f, ensure_ascii=False, indent=2)
    except Exception as e:
        print("去重保存失败:", e, flush=True)


# ===================== 主流程 =====================
def main():
    global SENT_FORMAL, SENT_CANDIDATE

    t_start = time.time()
    SENT_FORMAL = load_seen()
    SENT_CANDIDATE = set(SENT_FORMAL)

    print("加载股票列表...", flush=True)
    universe = build_universe(force=False)

    if FORCE_TEST == "匹配":
        test_set = {str(code).zfill(6) for code in TEST_CODES}
        filtered = [(c, n) for c, n in universe if c in test_set]
        existing = {c for c, _ in filtered}
        for c in TEST_CODES:
            c = str(c).zfill(6)
            if c not in existing:
                filtered.append((c, c))
        universe = filtered
        print(f"匹配测试股票：{[c for c, _ in universe]}", flush=True)

    if not universe:
        raise SystemExit("股票列表为空")

    print(f"股票池: {len(universe)} 只", flush=True)

    # 一次性并发拉取腾讯行情，同时补全名称、现价、换手率、流通市值
    t0 = time.time()
    print("并发获取腾讯实时行情...", flush=True)
    quotes = fetch_tencent_quotes(universe, workers=8)
    print(f"腾讯行情获取 {len(quotes)} 只，耗时 {time.time()-t0:.2f}s", flush=True)

    # 补齐股票名称
    name_updated = 0
    new_universe = []
    for code, name in universe:
        q = quotes.get(code)
        qname = (q or {}).get("name")
        if qname and qname != code and (not name or name == code):
            name = qname
            name_updated += 1
        new_universe.append((code, name))
    universe = new_universe
    if name_updated:
        print(f"行情补全名称: {name_updated} 只", flush=True)

    # 财务数据（批量）
    if ENABLE_FINANCIAL_FILTER:
        financial_df = refresh_financial()
        financial_map = {}
        if financial_df is not None and not financial_df.empty:
            for row in financial_df.to_dict("records"):
                c = str(row.get("code", "")).zfill(6)
                if c:
                    financial_map[c] = row
    else:
        financial_map = {}

    # 换手率/流通市值直接用行情自带数据构造，不再拉全市场流通股本接口
    float_map = {}
    for code, q in quotes.items():
        if isinstance(q, dict):
            float_map[code] = {
                "turnover": q.get("turnover"),
                "float_mv": q.get("float_mv"),
            }

    print(
        f"准备扫描 {len(universe)} 只，财务映射 {len(financial_map)} 只，"
        f"累计耗时 {time.time()-t_start:.2f}s",
        flush=True
    )

    confirm_mode = False if FORCE_TRADING_TIME else is_after_close_confirm_time()

    scanned = 0
    formal_count = 0
    candidate_count = 0
    t_scan = time.time()

    for idx, (code, name) in enumerate(universe, 1):
        try:
            market = "sh" if code.startswith(("6", "9")) else "sz"
            path = os.path.join(tdx_lday_dir(market), f"{market}{code}.day")
            if not os.path.exists(path):
                cands = glob.glob(os.path.join(tdx_lday_dir(market), f"*{code}.day"))
                path = cands[0] if cands else path

            # 优先本地 .day（极速，复权=none）；仅在缺失/过期且允许时在线兜底
            df = None
            if not PREFER_ONLINE_QFQ:
                df = read_tdx_day(path, tail=260)
            if df is None or not is_recent(df, 45):
                df = fetch_online_daily(code, tail=260)

            if df is None or len(df) < 60:
                continue

            q = quotes.get(code)
            if q and q.get("name") and (not name or name == code):
                name = q["name"]

            # 仅当本地最后一根不是今天且行情有效时合并实时 bar
            df = merge_today(df, q)
            if df is None or len(df) < 60:
                continue

            financial_row = financial_map.get(code)
            float_row = float_map.get(code)
            turnover_override = (q or {}).get("turnover")

            if FORCE_TEST in ("买", "候选"):
                sig, trigger_date, price, detail = detect_signal(
                    df, code, name, financial_row, float_row,
                    turnover_override, force=FORCE_TEST
                )
            elif FORCE_TEST == "匹配":
                condition, detail = evaluate_conditions(
                    df, name, code, financial_row, float_row, turnover_override
                )
                if condition is None:
                    continue
                trigger_date = df["date"].iloc[-1].strftime("%Y-%m-%d")
                price = float(df["close"].iloc[-1])
                filtered = apply_filter(condition)
                sig = "买" if bool(filtered.iloc[-1]) else None
                print(
                    f"[匹配诊断] {code} {name} 日期={trigger_date} 价={price:.2f} "
                    f"原始={bool(condition.iloc[-1])} 过滤后={bool(filtered.iloc[-1])} "
                    f"缺失={','.join(detail.get('missing', [])) or '无'} "
                    f"换手={detail.get('turnover')} "
                    f"MA20={detail.get('ma20')} MA30={detail.get('ma30')} MA60={detail.get('ma60')}",
                    flush=True
                )
            else:
                condition, detail = evaluate_conditions(
                    df, name, code, financial_row, float_row, turnover_override
                )
                if condition is None:
                    continue
                if not bool(condition.iloc[-1]):
                    # 快速跳过绝大多数不满足当日原始条件的股票
                    continue
                filtered = apply_filter(condition)
                if bool(filtered.iloc[-1]):
                    sig = "买"
                    trigger_date = df["date"].iloc[-1].strftime("%Y-%m-%d")
                    price = float(df["close"].iloc[-1])
                else:
                    sig = None if confirm_mode else "候选"
                    trigger_date = df["date"].iloc[-1].strftime("%Y-%m-%d")
                    price = float(df["close"].iloc[-1])

            scanned += 1

            if FORCE_TEST == "匹配":
                if sig != "买":
                    continue
                dedup_key = f"{code}|{trigger_date}"
                if dedup_key in SENT_FORMAL:
                    continue
                title, msg = signal_message(code, name, sig, trigger_date, price, detail)
                write_formal_log(code, name, trigger_date, price, detail)
                notify(title, msg, send_ding=False, popup=False)
                SENT_FORMAL.add(dedup_key)
                SENT_CANDIDATE.add(dedup_key)
                save_seen()
                formal_count += 1
                continue

            if not sig:
                continue

            dedup_key = f"{code}|{trigger_date}"
            if dedup_key in SENT_FORMAL:
                continue

            title, msg = signal_message(code, name, sig, trigger_date, price, detail)
            if sig == "买":
                write_formal_log(code, name, trigger_date, price, detail)
                notify(title, msg, send_ding=True, popup=(ENABLE_CLOSE_CONFIRM_ALERT or not confirm_mode))
                formal_count += 1
            else:
                write_candidate_log(code, name, trigger_date, price, detail)
                notify(title, msg, send_ding=True, popup=ENABLE_INTRADAY_CANDIDATE_ALERT)
                candidate_count += 1

            SENT_FORMAL.add(dedup_key)
            SENT_CANDIDATE.add(dedup_key)
            save_seen()

        except Exception as e:
            print(f"[单股异常] {code} {name}: {e}", flush=True)
            continue

        if idx % 500 == 0:
            print(
                f"进度 {idx}/{len(universe)}，"
                f"正式 {formal_count}，候选 {candidate_count}，"
                f"扫描耗时 {time.time()-t_scan:.1f}s",
                flush=True
            )

    print(
        f"扫描完成：处理 {scanned} 只，正式信号 {formal_count}，"
        f"候选 {candidate_count}，总耗时 {time.time()-t_start:.2f}s",
        flush=True
    )

    if FORCE_TEST == "匹配" and MATCH_ONCE:
        print("MATCH_ONCE=True，退出", flush=True)


if __name__ == "__main__":
    main()
