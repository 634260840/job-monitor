# -*- coding: utf-8 -*-
"""
小韩 MA 买入信号监控 GitHub Actions 快速版

目标：
1. 3 分钟内优先输出高概率信号；
2. 本地日线快速粗筛；
3. 只对候选股批量请求实时行情；
4. 钉钉成功后写入 CSV、seen.json；
5. 支持断点续扫。

注意：本程序仅用于数据扫描和提醒，不构成投资建议。
"""

import os
import re
import sys
import csv
import json
import glob
import time
import struct
import zipfile
import tempfile
import traceback
from pathlib import Path
from datetime import datetime, time as dtime, timedelta

import requests
import numpy as np
import pandas as pd

try:
    import akshare as ak
except Exception:
    ak = None


# ===================== 基础路径 =====================
BASE_DIR = Path(__file__).resolve().parent
DATA_DIR = Path(os.getenv("DATA_DIR", BASE_DIR / "data"))
TDX_DIR = Path(os.getenv("TDX_DIR", DATA_DIR / "tdx"))
CACHE_DIR = Path(os.getenv("CACHE_DIR", DATA_DIR / "cache"))

SIGNAL_CSV = Path(os.getenv("SIGNAL_CSV", DATA_DIR / "signals.csv"))
SEEN_FILE = Path(os.getenv("SEEN_FILE", DATA_DIR / "seen.json"))
SCAN_CACHE_FILE = Path(os.getenv("SCAN_CACHE_FILE", DATA_DIR / "scan_cache.json"))
META_CACHE_FILE = Path(os.getenv("META_CACHE_FILE", DATA_DIR / "meta_cache.json"))

DATA_DIR.mkdir(parents=True, exist_ok=True)
CACHE_DIR.mkdir(parents=True, exist_ok=True)


# ===================== 钉钉 =====================
WEBHOOK = os.getenv("PUSH_URL", "").strip()
STRATEGY_TAG = "小韩MA公式"


# ===================== 运行模式 =====================
FORCE_RUN = os.getenv("FORCE_RUN", "false").lower() in ("1", "true", "yes")
SINGLE_RUN = os.getenv("SINGLE_RUN", "true").lower() in ("1", "true", "yes")
SCAN_INTERVAL_SEC = int(os.getenv("SCAN_INTERVAL_SEC", "60") or 60)

# 快速扫描总时间预算。预留钉钉、写文件、提交时间。
QUICK_SCAN_SECONDS = int(os.getenv("QUICK_SCAN_SECONDS", "170") or 170)

# 本地粗筛最多使用的时间。
QUICK_LOCAL_BUDGET_SEC = int(os.getenv("QUICK_LOCAL_BUDGET_SEC", "100") or 100)

# 最多进入完整校验的候选数量。
MAX_FINAL_CANDIDATES = int(os.getenv("MAX_FINAL_CANDIDATES", "120") or 120)

# 每处理多少只保存一次断点。
PROGRESS_SAVE_EVERY = int(os.getenv("PROGRESS_SAVE_EVERY", "200") or 200)

TEST_CODES = [
    x.strip().zfill(6)
    for x in os.getenv(
        "ONLY_CODES",
        os.getenv("TEST_CODES", "")
    ).split(",")
    if x.strip()
]


# ===================== 日线数据 =====================
TDX_DATA_SOURCE = os.getenv("TDX_DATA_SOURCE", "auto").lower()
TDX_RELEASE_URL = os.getenv(
    "TDX_RELEASE_URL",
    "https://github.com/634260840/job-monitor/releases/download/tdx-data/hsjday.zip"
).strip()
TDX_SHA256 = os.getenv(
    "TDX_SHA256",
    "cc5cc66e08ee1617aa1011288199f7b98fef8ea13cd0ab74131b84b5b89fa90c"
).strip().lower()
MAX_DAY_LAG = int(os.getenv("MAX_DAY_LAG", "7") or 7)


# ===================== 行情与元数据 =====================
ALLOW_ONLINE_QUOTES = os.getenv("ALLOW_ONLINE_QUOTES", "true").lower() in ("1", "true", "yes")
META_REFRESH_SEC = int(os.getenv("META_REFRESH_SEC", "21600") or 21600)
META_BATCH_SLEEP = float(os.getenv("META_BATCH_SLEEP", "0.05") or 0.05)


# ===================== 钉钉分批 =====================
DINGTALK_MAX_ITEMS = int(os.getenv("DINGTALK_MAX_ITEMS", "20") or 20)
DINGTALK_RETRY_WAIT = float(os.getenv("DINGTALK_RETRY_WAIT", "20") or 20)
DINGTALK_MAX_RETRY = int(os.getenv("DINGTALK_MAX_RETRY", "3") or 3)
DINGTALK_BATCH_INTERVAL = float(os.getenv("DINGTALK_BATCH_INTERVAL", "2") or 2)


# ===================== 过滤参数 =====================
ENABLE_FINANCIAL_FILTER = os.getenv(
    "ENABLE_FINANCIAL_FILTER", "false"
).lower() in ("1", "true", "yes")
ENABLE_TURNOVER_FILTER = os.getenv(
    "ENABLE_TURNOVER_FILTER", "false"
).lower() in ("1", "true", "yes")

MIN_PRICE = float(os.getenv("MIN_PRICE", "2.0") or 2.0)
FLASH_CRASH_DAYS = int(os.getenv("FLASH_CRASH_DAYS", "15") or 15)
FLASH_CRASH_LIMIT = float(os.getenv("FLASH_CRASH_LIMIT", "0.92") or 0.92)

PULLBACK_DAYS = int(os.getenv("PULLBACK_DAYS", "8") or 8)
PULLBACK_LOW = float(os.getenv("PULLBACK_LOW", "0.96") or 0.96)
PULLBACK_HIGH = float(os.getenv("PULLBACK_HIGH", "1.03") or 1.03)

VOL_MA_SHORT = int(os.getenv("VOL_MA_SHORT", "5") or 5)
VOL_MA_LONG = int(os.getenv("VOL_MA_LONG", "20") or 20)
VOL_LOW_RATIO = float(os.getenv("VOL_LOW_RATIO", "0.8") or 0.8)
VOL_HIGH_RATIO = float(os.getenv("VOL_HIGH_RATIO", "2.5") or 2.5)
VOL_RISE_RATIO = float(os.getenv("VOL_RISE_RATIO", "1.05") or 1.05)

KDJ_N = int(os.getenv("KDJ_N", "9") or 9)
KDJ_M1 = int(os.getenv("KDJ_M1", "3") or 3)
KDJ_M2 = int(os.getenv("KDJ_M2", "3") or 3)
KDJ_K_MIN = float(os.getenv("KDJ_K_MIN", "45") or 45)
KDJ_K_MAX = float(os.getenv("KDJ_K_MAX", "88") or 88)

SIGNAL_COOLDOWN_BARS = int(os.getenv("SIGNAL_COOLDOWN_BARS", "10") or 10)
MAIN_BOARD_ONLY = True

SENT_FORMAL = set()
LAST_META_UPDATE = 0
META_CACHE = {}


# ===================== 基础工具 =====================
def now_text():
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def normalize_code(value):
    digits = re.sub(r"\D", "", str(value or ""))
    return digits[-6:].zfill(6) if len(digits) >= 6 else ""


def is_main_board(code):
    code = normalize_code(code)
    if not MAIN_BOARD_ONLY:
        return code.startswith((
            "000", "001", "002", "003", "300", "301",
            "600", "601", "603", "605", "688"
        ))
    return code.startswith((
        "600", "601", "603", "605",
        "000", "001", "002", "003"
    ))


def is_st(name):
    text = str(name or "")
    upper = text.upper()
    return ("ST" in upper) or ("退" in text) or ("*" in text)


def safe_float(value, default=np.nan):
    try:
        if pd.isna(value):
            return default
        return float(value)
    except Exception:
        return default


def log(message):
    print(f"[{now_text()}] {message}", flush=True)


def is_trading_time():
    if FORCE_RUN:
        return True

    now = datetime.now()
    if now.weekday() >= 5:
        return False

    t = now.time()
    return (
        dtime(9, 25) <= t <= dtime(11, 30)
        or dtime(13, 0) <= t <= dtime(15, 0)
    )


def latest_expected_trade_date():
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

    return d


# ===================== 通达信数据 =====================
def find_tdx_dirs(root: Path):
    root = Path(root)
    candidates = []

    patterns = [
        root / "vipdoc" / "*" / "lday",
        root / "*" / "lday",
        root / "lday",
        root,
    ]

    for pattern in patterns:
        for folder in glob.glob(str(pattern)):
            p = Path(folder)
            if p.is_dir() and list(p.glob("*.day")):
                candidates.append(p)

    try:
        for p in root.rglob("lday"):
            if p.is_dir() and list(p.glob("*.day")):
                candidates.append(p)
    except Exception:
        pass

    uniq = {}
    for p in candidates:
        try:
            count = len(list(p.glob("*.day")))
        except Exception:
            count = 0
        if count > 0:
            uniq[str(p.resolve())] = (p, count)

    return [item[0] for item in sorted(
        uniq.values(),
        key=lambda x: x[1],
        reverse=True
    )]


def download_file(url: str, output: Path):
    log(f"开始下载日线数据：{url}")
    output.parent.mkdir(parents=True, exist_ok=True)

    with requests.get(
        url,
        stream=True,
        timeout=(30, 300),
        headers={"User-Agent": "Mozilla/5.0"}
    ) as response:
        response.raise_for_status()
        total = int(response.headers.get("Content-Length") or 0)
        downloaded = 0
        last_print = 0

        with open(output, "wb") as f:
            for chunk in response.iter_content(1024 * 1024):
                if not chunk:
                    continue
                f.write(chunk)
                downloaded += len(chunk)

                if total and downloaded - last_print > 50 * 1024 * 1024:
                    log(f"已下载 {downloaded / 1024 / 1024:.0f}MB / {total / 1024 / 1024:.0f}MB")
                    last_print = downloaded

    log(f"下载完成：{output}，大小 {output.stat().st_size / 1024 / 1024:.1f}MB")


def verify_sha256(path: Path, expected: str):
    if not expected:
        return True

    import hashlib
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)

    actual = h.hexdigest().lower()
    if actual != expected.lower():
        raise RuntimeError(
            f"SHA256 校验失败：expected={expected}, actual={actual}"
        )

    log("SHA256 校验通过")
    return True


def extract_zip(zip_path: Path, target: Path):
    target.mkdir(parents=True, exist_ok=True)

    with zipfile.ZipFile(zip_path, "r") as zf:
        names = zf.namelist()
        day_names = [n for n in names if n.lower().endswith(".day")]
        log(f"压缩包内文件数：{len(names)}，.day 文件数：{len(day_names)}")

        if not day_names:
            raise RuntimeError("压缩包中没有找到 .day 文件")

        target_resolved = target.resolve()
        for info in zf.infolist():
            dest = (target / info.filename).resolve()
            if target_resolved not in dest.parents and dest != target_resolved:
                raise RuntimeError(f"非法压缩包路径：{info.filename}")

        zf.extractall(target)

    return len(day_names)


def ensure_tdx_data():
    source = TDX_DATA_SOURCE
    existing_dirs = find_tdx_dirs(TDX_DIR)

    if existing_dirs and source in ("auto", "release"):
        latest = get_latest_day_date()
        log(f"已发现本地日线目录：{existing_dirs[0]}，最新日期={latest}")
        if latest > 0 and is_data_fresh(latest):
            return True

    urls = []
    if source in ("release", "auto") and TDX_RELEASE_URL:
        urls.extend([
            x.strip()
            for x in TDX_RELEASE_URL.split(",")
            if x.strip()
        ])

    if source in ("official", "auto"):
        urls.append("https://data.tdx.com.cn/vipdoc/hsjday.zip")

    if not urls:
        log("未配置可用日线下载地址，尝试使用现有数据")
        return bool(existing_dirs)

    with tempfile.TemporaryDirectory(prefix="tdx_download_") as tmp:
        zip_path = Path(tmp) / "hsjday.zip"
        last_error = None

        for url in urls:
            try:
                log(f"尝试下载：{url}")
                download_file(url, zip_path)

                if "github.com" in url.lower() and TDX_SHA256:
                    verify_sha256(zip_path, TDX_SHA256)

                extract_zip(zip_path, TDX_DIR)
                latest = get_latest_day_date()
                log(f"解压完成，最新日线日期={latest}")

                if latest > 0 and not is_data_fresh(latest):
                    log(
                        f"日线日期 {latest} 可能滞后，"
                        f"允许最大自然日差={MAX_DAY_LAG}"
                    )

                return True
            except Exception as e:
                last_error = e
                log(f"数据下载失败：{e}")

        log(f"所有数据源均失败：{last_error}")
        return bool(existing_dirs)


def get_latest_day_date():
    latest = 0
    folders = find_tdx_dirs(TDX_DIR)

    for folder in folders:
        files = list(folder.glob("*.day"))
        preferred = []
        for code in ("sh600000", "sz000001", "sh600519", "sz000002"):
            p = folder / f"{code}.day"
            if p.exists():
                preferred.append(p)

        sample = preferred + files[:200]
        for path in sample:
            try:
                with open(path, "rb") as f:
                    buf = f.read()
                n = len(buf) // 32
                if n <= 0:
                    continue
                rec = struct.unpack("<IIIIIfII", buf[(n - 1) * 32:n * 32])
                latest = max(latest, int(rec[0]))
            except Exception:
                continue

    return latest


def is_data_fresh(latest_int):
    if not latest_int:
        return False

    try:
        latest_date = datetime.strptime(str(latest_int), "%Y%m%d").date()
    except ValueError:
        return False

    expected = latest_expected_trade_date()
    return (expected - latest_date).days <= MAX_DAY_LAG


def read_tdx_day(path: Path, tail=120):
    try:
        with open(path, "rb") as f:
            buf = f.read()

        n = len(buf) // 32
        if n < 90:
            return None

        start = max(0, n - tail)
        rows = []

        for i in range(start, n):
            rec = struct.unpack(
                "<IIIIIfII",
                buf[i * 32:(i + 1) * 32]
            )
            date_int = rec[0]
            if date_int < 19900101:
                continue

            rows.append((
                date_int,
                rec[1] / 100.0,
                rec[2] / 100.0,
                rec[3] / 100.0,
                rec[4] / 100.0,
                rec[6],
            ))

        if len(rows) < 80:
            return None

        df = pd.DataFrame(
            rows,
            columns=["date", "open", "high", "low", "close", "volume"]
        )
        df["date"] = pd.to_datetime(df["date"].astype(str))
        return df.reset_index(drop=True)
    except Exception:
        return None


def find_day_file(code):
    folders = find_tdx_dirs(TDX_DIR)
    market = "sh" if code.startswith(("6", "9")) else "sz"

    for folder in folders:
        exact = folder / f"{market}{code}.day"
        if exact.exists():
            return exact

    for folder in folders:
        matches = list(folder.glob(f"*{code}.day"))
        if matches:
            return matches[0]

    for p in TDX_DIR.rglob(f"*{code}.day"):
        if p.is_file():
            return p

    return None


# ===================== 股票池 =====================
def extract_code_from_filename(path):
    m = re.search(r"(\d{6})", Path(path).name)
    return m.group(1) if m else ""


def build_universe():
    log("扫描通达信 .day 文件生成股票池")
    code_set = set()

    for folder in find_tdx_dirs(TDX_DIR):
        for path in folder.glob("*.day"):
            code = extract_code_from_filename(path)
            if is_main_board(code):
                code_set.add(code)

    if TEST_CODES:
        code_set.update(TEST_CODES)

    rows = [(code, code) for code in sorted(code_set)]
    log(f"符合主板条件的股票数量：{len(rows)}")

    if not rows:
        return []

    return rows


# ===================== 元数据 =====================
def load_meta_cache():
    global META_CACHE, LAST_META_UPDATE

    try:
        if META_CACHE_FILE.exists():
            data = json.loads(META_CACHE_FILE.read_text(encoding="utf-8"))
            if isinstance(data, dict):
                META_CACHE = data.get("meta", {})
                LAST_META_UPDATE = float(data.get("updated_at", 0))
                log(f"加载元数据缓存：{len(META_CACHE)} 只")
    except Exception as e:
        log(f"元数据缓存读取失败：{e}")


def save_meta_cache():
    try:
        META_CACHE_FILE.write_text(
            json.dumps({
                "updated_at": time.time(),
                "meta": META_CACHE,
            }, ensure_ascii=False, indent=2),
            encoding="utf-8"
        )
    except Exception as e:
        log(f"元数据缓存保存失败：{e}")


def fetch_name_map(codes):
    if not ALLOW_ONLINE_QUOTES:
        return {}

    universe = [(code, code) for code in codes]
    quotes = fetch_quotes_tencent(universe)

    out = {}
    for code, q in quotes.items():
        name = str(q.get("name") or "").strip()
        if name and name != code:
            out[code] = name

    return out


def infer_ownership(actual_controller, industry=""):
    text = str(actual_controller or "")
    if not text or text in {"未知", "无", "暂无", "nan", "None"}:
        return "未知"

    if any(key in text for key in ("国务院", "国资委", "中央企业", "央企", "财政部", "中央汇金")):
        return "央企"

    if any(key in text for key in ("省人民政府", "市人民政府", "县人民政府", "国资", "国有资产", "财政局", "国资委")):
        return "地方国企"

    if any(key in text for key in ("全国社保基金", "中国证券金融", "证金公司", "汇金")):
        return "国有背景"

    if any(key in text for key in ("外资", "境外", "外国", "香港中央结算", "HKSCC")):
        return "外资"

    if any(key in text for key in ("自然人", "个人", "民营")):
        return "民营"

    return "其他/待核验"


def enrich_metadata(universe):
    global LAST_META_UPDATE, META_CACHE

    load_meta_cache()

    codes = [code for code, _ in universe]
    missing = [
        code for code in codes
        if code not in META_CACHE
        or not META_CACHE[code].get("name")
    ]

    if META_CACHE and not missing and time.time() - LAST_META_UPDATE < META_REFRESH_SEC:
        return META_CACHE

    # 快速模式只批量补名称，不逐只请求行业、实控人接口。
    name_map = {}
    try:
        # 只补缺失名称，且限制一次最多 500 只，避免长时间等待。
        name_map = fetch_name_map(missing[:500])
        log(f"腾讯名称匹配成功：{len(name_map)} 只")
    except Exception as e:
        log(f"名称补充失败：{e}")

    for code in codes:
        old = META_CACHE.get(code, {}) or {}
        name = str(name_map.get(code) or old.get("name") or code).strip()
        industry = str(old.get("industry") or "未知").strip() or "未知"
        controller = str(old.get("controller") or "未知").strip() or "未知"
        ownership = infer_ownership(controller, industry)

        META_CACHE[code] = {
            "name": name,
            "industry": industry,
            "controller": controller,
            "ownership": ownership,
        }

    LAST_META_UPDATE = time.time()
    save_meta_cache()
    return META_CACHE


# ===================== 行情 =====================
def fetch_quotes_tencent(universe):
    out = {}
    symbols = []

    for code, _ in universe:
        prefix = "sh" if code.startswith(("6", "9")) else "sz"
        symbols.append(prefix + code)

    headers = {
        "User-Agent": "Mozilla/5.0",
        "Referer": "https://gu.qq.com/"
    }

    for i in range(0, len(symbols), 80):
        chunk = symbols[i:i + 80]
        url = "https://qt.gtimg.cn/q=" + ",".join(chunk)

        try:
            resp = requests.get(url, headers=headers, timeout=8)
            resp.encoding = "gbk"

            for block in resp.text.split(";"):
                m = re.search(r'v_([a-z]{2}\d{6})="([^"]*)"', block)
                if not m:
                    continue

                symbol, payload = m.groups()
                parts = payload.split("~")
                if len(parts) < 39:
                    continue

                code = normalize_code(symbol)
                try:
                    price = float(parts[3])
                    if price <= 0:
                        continue

                    out[code] = {
                        "name": parts[1].strip(),
                        "price": price,
                        "open": float(parts[5]) or price,
                        "high": float(parts[33]) or price,
                        "low": float(parts[34]) or price,
                        "volume": float(parts[6]) * 100.0,
                        "turnover": safe_float(parts[38]),
                    }
                except Exception:
                    continue
        except Exception as e:
            log(f"腾讯行情批次失败：{e}")

        time.sleep(0.02)

    return out


def fetch_quotes_sina(universe):
    out = {}
    symbols = []

    for code, _ in universe:
        prefix = "sh" if code.startswith(("6", "9")) else "sz"
        symbols.append(prefix + code)

    headers = {"Referer": "https://finance.sina.com.cn"}

    for i in range(0, len(symbols), 80):
        chunk = symbols[i:i + 80]
        url = "https://hq.sinajs.cn/list=" + ",".join(chunk)

        try:
            resp = requests.get(url, headers=headers, timeout=8)
            resp.encoding = "gbk"

            for line in resp.text.split("\n"):
                if '="' not in line:
                    continue

                left, right = line.split('="', 1)
                symbol = left.split("_")[-1]
                code = normalize_code(symbol)
                parts = right.split('"', 1)[0].split(",")

                if len(parts) < 32:
                    continue

                try:
                    price = float(parts[3]) or float(parts[2])
                    if price <= 0:
                        continue

                    out[code] = {
                        "name": parts[0].strip(),
                        "price": price,
                        "open": float(parts[1]) or price,
                        "high": float(parts[4]) or price,
                        "low": float(parts[5]) or price,
                        "volume": float(parts[8]),
                        "turnover": np.nan,
                    }
                except Exception:
                    continue
        except Exception as e:
            log(f"新浪行情批次失败：{e}")

        time.sleep(0.02)

    return out


def get_quotes(universe):
    if not ALLOW_ONLINE_QUOTES:
        log("已关闭在线行情，使用本地日线")
        return {}, "本地"

    log("使用腾讯实时行情")
    quotes = fetch_quotes_tencent(universe)
    if quotes:
        log(f"腾讯行情获取 {len(quotes)} 只")
        return quotes, "腾讯"

    log("腾讯行情失败，切换新浪")
    quotes = fetch_quotes_sina(universe)
    if quotes:
        log(f"新浪行情获取 {len(quotes)} 只")
        return quotes, "新浪"

    log("在线行情全部失败，使用本地日线")
    return {}, "本地"


def merge_today(df, quote):
    if df is None or not quote:
        return df

    today = pd.Timestamp(datetime.now().date())
    price = safe_float(quote.get("price"))
    if not np.isfinite(price) or price <= 0:
        return df

    open_price = safe_float(quote.get("open"), price)
    high = safe_float(quote.get("high"), price)
    low = safe_float(quote.get("low"), price)
    volume = safe_float(quote.get("volume"), 0.0)

    if len(df) and df["date"].iloc[-1].normalize() == today:
        idx = df.index[-1]
        df.loc[idx, "open"] = open_price
        df.loc[idx, "high"] = max(high, price)
        df.loc[idx, "low"] = min(low, price)
        df.loc[idx, "close"] = price
        df.loc[idx, "volume"] = volume
    else:
        df = pd.concat([df, pd.DataFrame([{
            "date": today,
            "open": open_price,
            "high": high,
            "low": low,
            "close": price,
            "volume": volume,
        }])], ignore_index=True)

    return df


# ===================== 快速粗筛 =====================
def quick_prefilter(code, df):
    """
    低成本粗筛。
    返回：(是否候选, 分数, 最新日期, 最新收盘价)
    """
    if df is None or len(df) < 90:
        return False, -999.0, None, None

    close = df["close"].astype(float)
    low = df["low"].astype(float)
    volume = df["volume"].astype(float)

    ma20 = close.rolling(20, min_periods=20).mean()
    ma30 = close.rolling(30, min_periods=30).mean()
    ma60 = close.rolling(60, min_periods=60).mean()

    last = -1
    if any(pd.isna(x.iloc[last]) for x in (ma20, ma30, ma60)):
        return False, -999.0, None, None

    price = float(close.iloc[-1])
    if price < MIN_PRICE:
        return False, -999.0, None, None

    # 中期趋势必须向上。
    if not (
        ma20.iloc[-1] > ma30.iloc[-1]
        and ma30.iloc[-1] > ma60.iloc[-1]
        and ma20.iloc[-1] > ma20.iloc[-2]
        and ma30.iloc[-1] > ma30.iloc[-2]
    ):
        return False, -999.0, None, None

    # 最近 PULLBACK_DAYS 日曾接近 MA20 或 MA30。
    recent_low = low.tail(PULLBACK_DAYS).min()

    touch_ma20 = (
        PULLBACK_LOW * ma20.iloc[-1]
        <= recent_low
        <= PULLBACK_HIGH * ma20.iloc[-1]
    )
    touch_ma30 = (
        PULLBACK_LOW * ma30.iloc[-1]
        <= recent_low
        <= PULLBACK_HIGH * ma30.iloc[-1]
    )

    if not (touch_ma20 or touch_ma30):
        return False, -999.0, None, None

    # 量能不能极端萎缩或爆量。
    v5 = volume.rolling(VOL_MA_SHORT, min_periods=VOL_MA_SHORT).mean()
    v20 = volume.rolling(VOL_MA_LONG, min_periods=VOL_MA_LONG).mean()

    if pd.isna(v5.iloc[-1]) or pd.isna(v20.iloc[-1]):
        return False, -999.0, None, None

    if v5.iloc[-1] <= v20.iloc[-1] * VOL_LOW_RATIO:
        return False, -999.0, None, None

    if volume.iloc[-1] > v20.iloc[-1] * VOL_HIGH_RATIO:
        return False, -999.0, None, None

    # 粗筛评分：越靠近均线、趋势越明确，分数越高。
    score = 0.0

    distance_ma20 = abs(price / ma20.iloc[-1] - 1.0)
    distance_ma30 = abs(price / ma30.iloc[-1] - 1.0)
    score -= min(distance_ma20, distance_ma30) * 100.0

    if ma20.iloc[-1] > ma20.iloc[-2]:
        score += 3.0
    if ma30.iloc[-1] > ma30.iloc[-2]:
        score += 2.0
    if touch_ma20:
        score += 1.0
    if touch_ma30:
        score += 1.0

    date_text = df["date"].iloc[-1].strftime("%Y-%m-%d")
    return True, float(score), date_text, price


# ===================== 完整指标与买入条件 =====================
def tdx_sma(series, n, m):
    x = pd.to_numeric(series, errors="coerce")
    out = pd.Series(np.nan, index=x.index, dtype=float)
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


def calc_indicators(df):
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

    rsv = pd.Series(np.nan, index=df.index, dtype=float)
    valid = high9.notna() & ((high9 - low9) > 0)
    rsv.loc[valid] = ((c - low9) / (high9 - low9) * 100).loc[valid]
    rsv.loc[high9.notna() & (high9 == low9)] = 0.0
    rsv = rsv.clip(0, 100)

    k = tdx_sma(rsv, KDJ_M1, 1)
    d = tdx_sma(k, KDJ_M2, 1)
    j = 3 * k - 2 * d

    v5 = v.rolling(VOL_MA_SHORT, min_periods=VOL_MA_SHORT).mean()
    v20 = v.rolling(VOL_MA_LONG, min_periods=VOL_MA_LONG).mean()

    return {
        "c": c, "o": o, "h": h, "l": l, "v": v,
        "ma5": ma5, "ma10": ma10, "ma20": ma20,
        "ma30": ma30, "ma60": ma60,
        "k": k, "d": d, "j": j,
        "v5": v5, "v20": v20,
    }


def evaluate_conditions(df, name, turnover_override=None):
    if df is None or len(df) < 80:
        return None, {}

    ind = calc_indicators(df)
    c, o, h, l, v = (ind[x] for x in ("c", "o", "h", "l", "v"))
    ma5, ma10, ma20, ma30, ma60 = (
        ind[x] for x in ("ma5", "ma10", "ma20", "ma30", "ma60")
    )
    k, d, j, v5, v20 = (ind[x] for x in ("k", "d", "j", "v5", "v20"))

    non_st = pd.Series(not is_st(name), index=df.index)

    change = c / c.shift(1)
    min_change = change.rolling(
        FLASH_CRASH_DAYS, min_periods=FLASH_CRASH_DAYS
    ).min()

    no_flash = (
        (c > MIN_PRICE)
        & (v > 0)
        & (min_change >= FLASH_CRASH_LIMIT)
    )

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

    pullback_20 = (
        (l <= ma20 * PULLBACK_HIGH)
        & (l >= ma20 * PULLBACK_LOW)
    )
    pullback_30 = (
        (l <= ma30 * PULLBACK_HIGH)
        & (l >= ma30 * PULLBACK_LOW)
    )
    pullback = (
        (pullback_20 | pullback_30)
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
        (v > v5 * VOL_LOW_RATIO)
        & (v < v20 * VOL_HIGH_RATIO)
        & (v / v.shift(1) > VOL_RISE_RATIO)
    )

    if ENABLE_TURNOVER_FILTER:
        turnover_series = pd.Series(np.nan, index=df.index)
        if turnover_override is not None and not pd.isna(turnover_override):
            turnover_series.iloc[-1] = float(turnover_override)
        turnover_ok = turnover_series.isna() | (turnover_series < 8)
    else:
        turnover_series = pd.Series(np.nan, index=df.index)
        turnover_ok = pd.Series(True, index=df.index)

    kdj_ok = (
        (k > d)
        & (j > j.shift(1))
        & (k > KDJ_K_MIN)
        & (k < KDJ_K_MAX)
    )

    condition = (
        non_st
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
    )

    last_i = len(df) - 1
    checks = {
        "非ST": bool(non_st.iloc[last_i]),
        "无闪崩/价格": bool(no_flash.iloc[last_i]),
        "趋势": bool(trend.iloc[last_i]),
        "多头": bool(bull.iloc[last_i]),
        "发散/紧凑": bool(divergence.iloc[last_i]),
        "回踩": bool(pullback.iloc[last_i]),
        "企稳": bool(stabilize.iloc[last_i]),
        "乖离": bool(bias_ok.iloc[last_i]),
        "量能": bool(volume_ok.iloc[last_i]),
        "换手": bool(turnover_ok.iloc[last_i]),
        "KDJ": bool(kdj_ok.iloc[last_i]),
    }

    detail = {
        "close": safe_float(c.iloc[-1]),
        "ma5": safe_float(ma5.iloc[-1]),
        "ma10": safe_float(ma10.iloc[-1]),
        "ma20": safe_float(ma20.iloc[-1]),
        "ma30": safe_float(ma30.iloc[-1]),
        "ma60": safe_float(ma60.iloc[-1]),
        "k": safe_float(k.iloc[-1]),
        "d": safe_float(d.iloc[-1]),
        "j": safe_float(j.iloc[-1]),
        "v": safe_float(v.iloc[-1]),
        "v5": safe_float(v5.iloc[-1]),
        "v20": safe_float(v20.iloc[-1]),
        "bias": safe_float(bias.iloc[-1]) * 100,
        "turnover": safe_float(turnover_series.iloc[-1]) if ENABLE_TURNOVER_FILTER else np.nan,
        "checks": checks,
        "missing": [name for name, ok in checks.items() if not ok],
    }

    return condition, detail


def apply_cooldown(condition, cooldown=SIGNAL_COOLDOWN_BARS):
    out = pd.Series(False, index=condition.index)
    last = -10**9

    for i in range(len(condition)):
        if bool(condition.iloc[i]) and i - last >= cooldown:
            out.iloc[i] = True
            last = i

    return out


def evaluate_final_buy(df, name, turnover_override=None):
    condition, detail = evaluate_conditions(
        df,
        name,
        turnover_override=turnover_override
    )

    if condition is None:
        return None, None, detail

    filtered = apply_cooldown(condition)
    if not bool(filtered.iloc[-1]):
        return None, None, detail

    trigger_date = df["date"].iloc[-1].strftime("%Y-%m-%d")
    price = float(df["close"].iloc[-1])
    return trigger_date, price, detail


# ===================== 钉钉 =====================
def send_dingtalk_payload(payload):
    if not WEBHOOK:
        log("未配置 PUSH_URL，跳过钉钉发送")
        return False, {"errcode": -1, "errmsg": "PUSH_URL not configured"}

    try:
        resp = requests.post(
            WEBHOOK,
            headers={"Content-Type": "application/json; charset=utf-8"},
            json=payload,
            timeout=12
        )

        try:
            result = resp.json()
        except Exception:
            result = {
                "status_code": resp.status_code,
                "text": resp.text[:300]
            }

        errcode = result.get("errcode", 0) if isinstance(result, dict) else 0
        if resp.status_code != 200 or errcode not in (0, None):
            log(f"钉钉发送失败：HTTP {resp.status_code}，返回 {result}")
            return False, result

        log("钉钉消息发送成功")
        return True, result
    except Exception as e:
        log(f"钉钉发送异常：{e}")
        return False, {"errcode": -1, "errmsg": str(e)}


def send_dingtalk_with_retry(message):
    payload = {
        "msgtype": "text",
        "text": {"content": message},
    }

    for attempt in range(1, DINGTALK_MAX_RETRY + 1):
        ok, result = send_dingtalk_payload(payload)
        if ok:
            return True

        errcode = result.get("errcode") if isinstance(result, dict) else None
        if errcode == 660026 and attempt < DINGTALK_MAX_RETRY:
            log(f"钉钉限流，等待 {DINGTALK_RETRY_WAIT:.0f} 秒后重试")
            time.sleep(DINGTALK_RETRY_WAIT)
            continue

        return False

    return False


def format_signal_block(index, item):
    detail = item.get("detail") or {}
    meta = item.get("meta") or {}

    code = item["code"]
    name = item.get("name") or meta.get("name") or code
    industry = meta.get("industry") or "未知"
    ownership = meta.get("ownership") or "未知"
    controller = meta.get("controller") or "未知"
    trigger_date = item.get("trigger_date", "")
    price = item.get("price", np.nan)

    lines = [
        f"{index}. 🔴 {code} {name}",
        f"信号日期：{trigger_date}｜现价：{price:.2f}" if pd.notna(price) else f"信号日期：{trigger_date}",
        f"细分行业：{industry}",
        f"企业性质：{ownership}",
        f"实际控制人：{controller}",
    ]

    if pd.notna(detail.get("ma20")):
        lines.append(
            "MA5/10/20/30/60："
            f"{detail.get('ma5', np.nan):.2f}/"
            f"{detail.get('ma10', np.nan):.2f}/"
            f"{detail.get('ma20', np.nan):.2f}/"
            f"{detail.get('ma30', np.nan):.2f}/"
            f"{detail.get('ma60', np.nan):.2f}"
        )

    if pd.notna(detail.get("k")):
        lines.append(
            f"KDJ：K={detail['k']:.1f} "
            f"D={detail['d']:.1f} J={detail['j']:.1f}"
        )

    if pd.notna(detail.get("bias")):
        lines.append(f"MA20乖离：{detail['bias']:.2f}%")

    if pd.notna(detail.get("turnover")):
        lines.append(f"换手率：{detail['turnover']:.2f}%")

    return "\n".join(lines)


def format_combined_message(signals, batch_no=None, batch_total=None):
    title = f"【{STRATEGY_TAG}】买入信号"
    if batch_total and batch_total > 1:
        title += f"（{batch_no}/{batch_total}）"

    lines = [
        title,
        f"共 {len(signals)} 只｜扫描时间：{now_text()}",
        "",
    ]

    for idx, item in enumerate(signals, 1):
        lines.append(format_signal_block(idx, item))
        lines.append("")

    return "\n".join(lines).rstrip()


def send_signals_combined(signals):
    if not signals:
        log("本轮没有需要发送的新信号")
        return True

    batches = [
        signals[i:i + DINGTALK_MAX_ITEMS]
        for i in range(0, len(signals), DINGTALK_MAX_ITEMS)
    ]

    for batch_index, batch in enumerate(batches, 1):
        message = format_combined_message(
            batch,
            batch_no=batch_index,
            batch_total=len(batches)
        )

        print("\n" + "=" * 60, flush=True)
        print(message, flush=True)
        print("=" * 60, flush=True)

        if not send_dingtalk_with_retry(message):
            log(f"第 {batch_index}/{len(batches)} 批钉钉发送失败，本轮不提交去重状态")
            return False

        if batch_index < len(batches):
            time.sleep(DINGTALK_BATCH_INTERVAL)

    return True


# ===================== 信号记录与去重 =====================
SIGNAL_FIELDS = [
    "detected_at",
    "trigger_date",
    "code",
    "name",
    "industry",
    "ownership",
    "controller",
    "price",
    "ma5",
    "ma10",
    "ma20",
    "ma30",
    "ma60",
    "k",
    "d",
    "j",
    "bias",
    "turnover",
    "missing",
    "dedup_key",
]


def load_seen():
    try:
        with open(SEEN_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)

        if isinstance(data, dict):
            data = data.get("sent") or data.get("keys") or []

        if isinstance(data, list):
            return {str(x) for x in data}
    except Exception:
        pass

    return set()


def save_seen():
    SEEN_FILE.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        "updated_at": now_text(),
        "sent": sorted(SENT_FORMAL),
    }

    tmp = SEEN_FILE.with_suffix(".tmp")
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False, indent=2)

    os.replace(tmp, SEEN_FILE)


def append_signals_csv(signals):
    SIGNAL_CSV.parent.mkdir(parents=True, exist_ok=True)
    exists = SIGNAL_CSV.exists() and SIGNAL_CSV.stat().st_size > 0

    with open(SIGNAL_CSV, "a", encoding="utf-8-sig", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=SIGNAL_FIELDS)
        if not exists:
            writer.writeheader()

        for item in signals:
            detail = item.get("detail") or {}
            meta = item.get("meta") or {}

            def num(key):
                value = detail.get(key)
                if value is None or (isinstance(value, float) and pd.isna(value)):
                    return ""
                return f"{float(value):.6f}"

            row = {
                "detected_at": now_text(),
                "trigger_date": item.get("trigger_date", ""),
                "code": item.get("code", ""),
                "name": item.get("name") or meta.get("name", ""),
                "industry": meta.get("industry", "未知"),
                "ownership": meta.get("ownership", "未知"),
                "controller": meta.get("controller", "未知"),
                "price": f"{float(item.get('price', np.nan)):.4f}" if pd.notna(item.get("price")) else "",
                "ma5": num("ma5"),
                "ma10": num("ma10"),
                "ma20": num("ma20"),
                "ma30": num("ma30"),
                "ma60": num("ma60"),
                "k": num("k"),
                "d": num("d"),
                "j": num("j"),
                "bias": num("bias"),
                "turnover": num("turnover"),
                "missing": ",".join(detail.get("missing", []) or []),
                "dedup_key": item.get("dedup_key", ""),
            }
            writer.writerow(row)


def commit_signals(signals):
    append_signals_csv(signals)

    for item in signals:
        SENT_FORMAL.add(item["dedup_key"])

    save_seen()
    log(f"已记录 {len(signals)} 条信号并更新去重状态")


def publish_signals(signals):
    if not signals:
        return True

    if not send_signals_combined(signals):
        log("钉钉未全部发送成功，本轮不写入 CSV/seen.json，下次继续重试")
        return False

    commit_signals(signals)
    return True


# ===================== 断点 =====================
def load_scan_cache():
    try:
        if SCAN_CACHE_FILE.exists():
            data = json.loads(SCAN_CACHE_FILE.read_text(encoding="utf-8"))
            if isinstance(data, dict):
                return data
    except Exception as e:
        log(f"扫描进度读取失败：{e}")

    return {
        "updated_at": "",
        "scan_date": "",
        "next_index": 0,
        "codes": [],
    }


def save_scan_cache(scan_date, codes, next_index):
    payload = {
        "updated_at": now_text(),
        "scan_date": scan_date,
        "next_index": int(next_index),
        "codes": codes,
    }

    tmp = SCAN_CACHE_FILE.with_suffix(".tmp")
    tmp.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2),
        encoding="utf-8"
    )
    os.replace(tmp, SCAN_CACHE_FILE)


def get_scan_state(universe):
    today = datetime.now().strftime("%Y-%m-%d")
    codes = [code for code, _ in universe]
    cache = load_scan_cache()

    if (
        cache.get("scan_date") == today
        and cache.get("codes") == codes
        and isinstance(cache.get("next_index"), int)
    ):
        next_index = max(0, min(cache["next_index"], len(codes)))
        log(f"从断点继续：{next_index}/{len(codes)}")
        return next_index

    save_scan_cache(today, codes, 0)
    return 0


# ===================== 快速扫描 =====================
def scan_once(universe, meta):
    """
    快速模式：
    1. 本地日线粗筛；
    2. 按分数排序；
    3. 只取 MAX_FINAL_CANDIDATES 只；
    4. 批量请求行情并完整校验；
    5. 超时立即返回。
    """
    start_time = time.time()
    scan_date = datetime.now().strftime("%Y-%m-%d")

    codes = [code for code, _ in universe]
    name_fallback = dict(universe)

    next_index = get_scan_state(universe)

    candidates = []
    processed = 0
    local_budget_exceeded = False

    # 第一阶段：本地粗筛。
    for idx in range(next_index, len(codes)):
        code = codes[idx]

        if TEST_CODES and code not in TEST_CODES:
            continue

        try:
            path = find_day_file(code)
            df = read_tdx_day(path, tail=120) if path else None

            if df is None:
                continue

            is_candidate, score, local_date, local_price = quick_prefilter(code, df)

            if is_candidate:
                candidates.append({
                    "code": code,
                    "score": score,
                    "local_date": local_date,
                    "local_price": local_price,
                    "df": df,
                })

        except Exception as e:
            log(f"快速粗筛失败 {code}: {type(e).__name__}: {e}")

        processed += 1

        if processed % PROGRESS_SAVE_EVERY == 0:
            save_scan_cache(scan_date, codes, idx + 1)

        # 本地阶段超时：保存位置，先处理已经找到的候选。
        if time.time() - start_time > QUICK_LOCAL_BUDGET_SEC:
            local_budget_exceeded = True
            save_scan_cache(scan_date, codes, idx + 1)
            log(
                f"本地粗筛时间到：处理 {processed} 只，"
                f"候选 {len(candidates)} 只，已保存断点"
            )
            break

    candidates.sort(key=lambda x: x["score"], reverse=True)
    candidates = candidates[:MAX_FINAL_CANDIDATES]

    log(
        f"快速粗筛完成：处理 {processed} 只，"
        f"候选 {len(candidates)} 只，"
        f"本地阶段耗时 {time.time() - start_time:.1f}s"
    )

    if not candidates:
        if not local_budget_exceeded:
            save_scan_cache(scan_date, codes, len(codes))
        return [], not local_budget_exceeded

    # 第二阶段：只对候选股请求行情。
    quote_universe = [
        (item["code"], name_fallback.get(item["code"], item["code"]))
        for item in candidates
    ]

    quotes, source = get_quotes(quote_universe)
    log(f"候选股行情来源：{source}，获取 {len(quotes)} 只")

    pending = []

    for item in candidates:
        # 总预算到了就停止，优先发送已经确认的信号。
        if time.time() - start_time > QUICK_SCAN_SECONDS:
            log("达到快速扫描总时间限制，立即返回当前已发现信号")
            break

        code = item["code"]

        try:
            quote = quotes.get(code)
            df = merge_today(item["df"], quote)

            item_meta = meta.get(code) or {}
            name = str(
                (quote or {}).get("name")
                or item_meta.get("name")
                or name_fallback.get(code)
                or code
            ).strip()

            if is_st(name):
                continue

            trigger_date, price, detail = evaluate_final_buy(
                df,
                name,
                turnover_override=(quote or {}).get("turnover")
            )

            if not trigger_date:
                continue

            dedup_key = f"{code}|{trigger_date}"
            if dedup_key in SENT_FORMAL:
                continue

            if quote and quote.get("name"):
                item_meta["name"] = str(quote["name"]).strip()

            pending.append({
                "code": code,
                "name": name,
                "trigger_date": trigger_date,
                "price": price,
                "detail": detail,
                "meta": item_meta,
                "dedup_key": dedup_key,
            })

        except Exception as e:
            log(f"候选股完整计算失败 {code}: {type(e).__name__}: {e}")

    # 只有全部扫完才清空断点。
    if not local_budget_exceeded and time.time() - start_time <= QUICK_SCAN_SECONDS:
        save_scan_cache(scan_date, codes, len(codes))
    else:
        log("本轮未完成全量扫描，断点已保留，下一轮继续")

    log(f"快速扫描结束，新信号 {len(pending)} 条")
    return pending, not local_budget_exceeded


# ===================== 主流程 =====================
def main():
    global SENT_FORMAL

    SENT_FORMAL = load_seen()
    log(f"已加载去重键 {len(SENT_FORMAL)} 个")

    if not is_trading_time():
        log("当前不在交易时段；如需强制运行，请设置 FORCE_RUN=true")
        if not FORCE_RUN:
            return

    ensure_tdx_data()

    universe = build_universe()

    if TEST_CODES:
        test_set = set(TEST_CODES)
        filtered = [x for x in universe if x[0] in test_set]
        existing = {x[0] for x in filtered}
        for code in TEST_CODES:
            if code not in existing:
                filtered.append((code, code))
        universe = filtered
        log(f"测试模式股票：{[x[0] for x in universe]}")

    if not universe:
        raise SystemExit("股票池为空，请检查 TDX_DIR、Release 压缩包结构或 ONLY_CODES")

    # 快速模式只补名称，不在这里逐只请求行业/实控人。
    meta = enrich_metadata(universe)

    while True:
        try:
            if not FORCE_RUN and not is_trading_time():
                log("非交易时段，等待下一轮")
                time.sleep(min(SCAN_INTERVAL_SEC, 60))
                continue

            signals, finished = scan_once(universe, meta)

            if signals:
                publish_signals(signals)

            if SINGLE_RUN:
                if finished:
                    log("SINGLE_RUN=true，本轮全量扫描完成")
                else:
                    log("SINGLE_RUN=true，本轮时间预算结束，断点已保存")
                break

            log(f"等待 {SCAN_INTERVAL_SEC} 秒后继续")
            time.sleep(SCAN_INTERVAL_SEC)

        except KeyboardInterrupt:
            log("程序手动停止")
            break
        except Exception as e:
            log(f"主循环异常：{e}")
            traceback.print_exc()
            time.sleep(10)


if __name__ == "__main__":
    main()
