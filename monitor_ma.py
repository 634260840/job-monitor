# -*- coding: utf-8 -*-
"""
小韩 MA 买入信号监控（GitHub Actions 单次运行版）
"""

import base64
import csv
import hashlib
import hmac
import json
import os
import re
import shutil
import struct
import sys
import time
import zipfile
from datetime import datetime, time as dtime, timedelta
from pathlib import Path
from urllib.parse import quote_plus

import requests

try:
    import numpy as np
    import pandas as pd
except Exception as exc:
    print(f"[FATAL] 缺少 pandas/numpy：{exc}", flush=True)
    raise


# ===================== 路径与配置 =====================
BASE_DIR = Path(__file__).resolve().parent
DATA_DIR = BASE_DIR / "data"
CACHE_DIR = DATA_DIR / "cache_all"
UPDATE_TMP = DATA_DIR / "update_tmp"
TDX_DIR = Path(os.getenv("TDX_DIR", str(DATA_DIR / "tdx")))

for folder in (DATA_DIR, CACHE_DIR, UPDATE_TMP, TDX_DIR):
    folder.mkdir(parents=True, exist_ok=True)

UNIVERSE_FILE = Path(
    os.getenv("UNIVERSE_FILE", str(CACHE_DIR / "universe.csv"))
)
META_FILE = Path(
    os.getenv("META_FILE", str(CACHE_DIR / "stock_meta.csv"))
)
SEEN_FILE = Path(
    os.getenv("SEEN_FILE", str(DATA_DIR / "seen_xiaohan_ma.json"))
)
SIGNAL_CSV = Path(
    os.getenv("SIGNAL_CSV", str(DATA_DIR / "signals.csv"))
)

WEBHOOK = os.getenv("PUSH_URL") or os.getenv("WEBHOOK", "").strip()
PUSH_SECRET = os.getenv("PUSH_SECRET", "").strip()
STRATEGY_TAG = os.getenv("STRATEGY_TAG", "小韩MA公式")

SCAN_ONCE = os.getenv("SCAN_ONCE", "true").lower() in {
    "1", "true", "yes"
}
FORCE_TEST = os.getenv("FORCE_TEST", "").strip() or None
TEST_CODES = [
    x.strip()
    for x in os.getenv(
        "TEST_CODES", "002078,601018,600626,600801,600519"
    ).replace("，", ",").split(",")
    if x.strip()
]

MATCH_ONCE = os.getenv(
    "MATCH_ONCE",
    "true" if FORCE_TEST == "匹配" else "false",
).lower() in {"1", "true", "yes"}

FORCE_TRADING_TIME = os.getenv(
    "FORCE_TRADING_TIME",
    "true" if FORCE_TEST in {"买", "匹配"} else "false",
).lower() in {"1", "true", "yes"}

USE_LOCAL_DATA_IN_TEST = os.getenv(
    "USE_LOCAL_DATA_IN_TEST", "false"
).lower() in {"1", "true", "yes"}

ALLOW_ONLINE_DAILY = os.getenv(
    "ALLOW_ONLINE_DAILY", "true"
).lower() in {"1", "true", "yes"}

ENABLE_FINANCIAL_FILTER = os.getenv(
    "ENABLE_FINANCIAL_FILTER", "false"
).lower() in {"1", "true", "yes"}

ENABLE_TURNOVER_FILTER = os.getenv(
    "ENABLE_TURNOVER_FILTER", "false"
).lower() in {"1", "true", "yes"}

UNIVERSE_REFRESH_SEC = int(
    os.getenv("UNIVERSE_REFRESH_SEC", "86400")
)
META_REFRESH_SEC = int(os.getenv("META_REFRESH_SEC", "86400"))
META_BATCH_SLEEP = float(os.getenv("META_BATCH_SLEEP", "0.15"))
DINGTALK_MAX_ITEMS = int(os.getenv("DINGTALK_MAX_ITEMS", "20"))
DINGTALK_RETRY_WAIT = float(
    os.getenv("DINGTALK_RETRY_WAIT", "5")
)
DINGTALK_MAX_RETRY = int(os.getenv("DINGTALK_MAX_RETRY", "3"))
DINGTALK_BATCH_INTERVAL = float(
    os.getenv("DINGTALK_BATCH_INTERVAL", "1")
)

MIN_PRICE = float(os.getenv("MIN_PRICE", "2.0"))
FLASH_CRASH_DAYS = int(os.getenv("FLASH_CRASH_DAYS", "15"))
FLASH_CRASH_LIMIT = float(os.getenv("FLASH_CRASH_LIMIT", "0.92"))

PULLBACK_DAYS = int(os.getenv("PULLBACK_DAYS", "8"))
PULLBACK_LOW = float(os.getenv("PULLBACK_LOW", "0.96"))
PULLBACK_HIGH = float(os.getenv("PULLBACK_HIGH", "1.03"))

VOL_MA_SHORT = int(os.getenv("VOL_MA_SHORT", "5"))
VOL_MA_LONG = int(os.getenv("VOL_MA_LONG", "20"))
VOL_LOW_RATIO = float(os.getenv("VOL_LOW_RATIO", "0.8"))
VOL_HIGH_RATIO = float(os.getenv("VOL_HIGH_RATIO", "2.5"))
VOL_RISE_RATIO = float(os.getenv("VOL_RISE_RATIO", "1.05"))

KDJ_N = int(os.getenv("KDJ_N", "9"))
KDJ_M1 = int(os.getenv("KDJ_M1", "3"))
KDJ_M2 = int(os.getenv("KDJ_M2", "3"))
KDJ_K_MIN = float(os.getenv("KDJ_K_MIN", "45"))
KDJ_K_MAX = float(os.getenv("KDJ_K_MAX", "88"))

SIGNAL_COOLDOWN_BARS = int(
    os.getenv("SIGNAL_COOLDOWN_BARS", "10")
)
MAIN_BOARD_ONLY = True
AUTO_UPDATE_LOCAL_DATA = os.getenv(
    "AUTO_UPDATE_LOCAL_DATA", "true"
).lower() in {"1", "true", "yes"}

TDX_URL = os.getenv(
    "TDX_RELEASE_URL",
    "https://github.com/634260840/job-monitor/releases/download/tdx-data/hsjday.zip",
)
TDX_SHA256 = os.getenv(
    "TDX_SHA256",
    "cc5cc66e08ee1617aa1011288199f7b98fef8ea13cd0ab74131b84b5b89fa90c",
).lower()

SINA_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 Chrome/120.0 Safari/537.36"
    ),
    "Referer": "https://finance.sina.com.cn/",
}

TENCENT_HEADERS = {
    "User-Agent": "Mozilla/5.0",
    "Referer": "https://gu.qq.com/",
}

SINA_LIST_API = (
    "https://vip.stock.finance.sina.com.cn/quotes_service/api/json_v2.php/"
    "Market_Center.getHQNodeData"
)
SINA_COUNT_API = (
    "https://vip.stock.finance.sina.com.cn/quotes_service/api/json_v2.php/"
    "Market_Center.getHQNodeStockCount"
)

SENT_FORMAL = set()
LAST_UNIVERSE_UPDATE = 0.0
LAST_META_FETCH_DATE = None
LAST_DATA_UPDATE_DATE = None
LAST_UPDATE_CHECK_DATE = None


# ===================== 基础工具 =====================
def normalize_code(value):
    digits = re.sub(r"\D", "", str(value or ""))
    return digits[-6:].zfill(6) if digits else ""


def code_market(code):
    code = normalize_code(code)
    if code.startswith(("60", "68", "90")):
        return "sh"
    if code.startswith(("00", "30", "20")):
        return "sz"
    if code.startswith(("4", "8", "92")):
        return "bj"
    return "sh" if code.startswith("6") else "sz"


def is_main_board(code):
    code = normalize_code(code)
    if not MAIN_BOARD_ONLY:
        return code.startswith((
            "000", "001", "002", "003", "300", "301",
            "600", "601", "603", "605", "688",
        ))

    return code.startswith((
        "600", "601", "603", "605",
        "000", "001", "002", "003",
    ))


def is_st(name):
    text = str(name or "").upper()
    return (
        "ST" in text
        or "退" in str(name or "")
        or "*" in str(name or "")
    )


def safe_float(value, default=np.nan):
    try:
        if value is None or pd.isna(value):
            return default
        return float(value)
    except Exception:
        return default


def normalize_text(value):
    if value is None or pd.isna(value):
        return ""
    text = str(value).strip()
    if text.lower() in {"nan", "none", "null", "-", "--", "n/a"}:
        return ""
    return text


def log_line(path, text):
    try:
        with open(path, "a", encoding="utf-8") as f:
            f.write(text + "\n")
    except Exception as exc:
        print(f"写日志失败：{exc}", flush=True)


def now_text():
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def is_trading_time():
    if FORCE_TRADING_TIME:
        return True

    now = datetime.now()
    if now.weekday() >= 5:
        return False

    current = now.time()
    return (
        dtime(9, 25) <= current <= dtime(11, 30)
        or dtime(13, 0) <= current <= dtime(15, 0)
    )


def latest_trade_date_int():
    now = datetime.now()
    day = now.date()

    if now.weekday() == 5:
        day -= timedelta(days=1)
    elif now.weekday() == 6:
        day -= timedelta(days=2)
    elif now.time() < dtime(15, 10):
        day -= timedelta(days=1)
        while day.weekday() >= 5:
            day -= timedelta(days=1)

    return int(day.strftime("%Y%m%d"))


def extract_stock_code(path):
    name = os.path.basename(str(path)).lower()
    match = re.search(r"(\d{6})", name)
    if match:
        return match.group(1)

    digits = re.sub(r"\D", "", name)
    return digits[-6:] if len(digits) >= 6 else ""


# ===================== 通达信数据 =====================
def tdx_lday_dir(market):
    candidates = [
        TDX_DIR / "vipdoc" / market / "lday",
        TDX_DIR / market / "lday",
        TDX_DIR / market,
    ]

    for folder in candidates:
        if folder.is_dir() and list(folder.glob("*.day")):
            return folder

    return candidates[0]


def find_tdx_file(code):
    market = code_market(code)
    standard = tdx_lday_dir(market) / f"{market}{code}.day"

    if standard.exists():
        return standard

    matches = list(TDX_DIR.rglob(f"{market}{code}.day"))
    if matches:
        return matches[0]

    matches = list(TDX_DIR.rglob(f"{code}.day"))
    return matches[0] if matches else standard


def get_local_latest_date():
    latest = 0

    for market in ("sh", "sz"):
        folder = tdx_lday_dir(market)
        if not folder.is_dir():
            continue

        files = list(folder.glob("*.day"))
        for path in files[-300:]:
            try:
                raw = path.read_bytes()
                count = len(raw) // 32
                if count <= 0:
                    continue

                rec = struct.unpack(
                    "<IIIIIfII",
                    raw[(count - 1) * 32:count * 32],
                )
                latest = max(latest, int(rec[0]))
            except Exception:
                continue

    return latest


def local_data_is_fresh():
    latest = get_local_latest_date()
    return latest > 0 and latest >= latest_trade_date_int()


def download_and_update():
    if not TDX_URL or not TDX_URL.startswith(("http://", "https://")):
        print(
            f"[ERROR] TDX_RELEASE_URL 无效：{TDX_URL!r}",
            flush=True,
        )
        return False

    print(f"开始下载通达信日线数据：{TDX_URL}", flush=True)
    zip_path = UPDATE_TMP / "hsjday.zip"

    try:
        with requests.get(
            TDX_URL,
            stream=True,
            timeout=(15, 180),
            headers={"User-Agent": "Mozilla/5.0"},
            allow_redirects=True,
        ) as resp:
            print(
                f"下载状态：HTTP {resp.status_code}，"
                f"最终地址：{resp.url}",
                flush=True,
            )
            resp.raise_for_status()

            with zip_path.open("wb") as f:
                for chunk in resp.iter_content(1024 * 64):
                    if chunk:
                        f.write(chunk)

        digest = hashlib.sha256(zip_path.read_bytes()).hexdigest()
        if TDX_SHA256 and digest != TDX_SHA256:
            print(
                f"[ERROR] 通达信压缩包 SHA256 不匹配：{digest}",
                flush=True,
            )
            return False

        count = 0

        with zipfile.ZipFile(zip_path, "r") as zf:
            for name in zf.namelist():
                lower = name.lower()
                if not lower.endswith(".day"):
                    continue

                base = os.path.basename(name)
                base_lower = base.lower()

                if base_lower.startswith("sh"):
                    dest_dir = TDX_DIR / "vipdoc" / "sh" / "lday"
                elif base_lower.startswith("sz"):
                    dest_dir = TDX_DIR / "vipdoc" / "sz" / "lday"
                elif base_lower.startswith("bj"):
                    dest_dir = TDX_DIR / "vipdoc" / "bj" / "lday"
                else:
                    continue

                dest_dir.mkdir(parents=True, exist_ok=True)
                dest = dest_dir / base

                with zf.open(name) as src, dest.open("wb") as dst:
                    shutil.copyfileobj(src, dst)

                count += 1

        print(f"解压覆盖完成，共更新 {count} 个 .day 文件", flush=True)

        try:
            zip_path.unlink()
        except Exception:
            pass

        return count > 0

    except Exception as exc:
        print(
            f"下载或解压失败：{type(exc).__name__}: {exc}",
            flush=True,
        )
        return False


def ensure_local_data(force_check=False, reason="启动"):
    global LAST_UPDATE_CHECK_DATE, LAST_DATA_UPDATE_DATE

    today = datetime.now().strftime("%Y-%m-%d")

    if not force_check and LAST_UPDATE_CHECK_DATE == today:
        return True

    print(f"检查本地通达信日线数据（{reason}）...", flush=True)

    existing_count = 0
    for market in ("sh", "sz"):
        existing_count += len(list(tdx_lday_dir(market).glob("*.day")))

    print(f"当前可用日线文件数：{existing_count}", flush=True)

    if existing_count >= 1000:
        latest = get_local_latest_date()
        print(
            f"本地已有日线，跳过重复下载；最新日期={latest}",
            flush=True,
        )
        LAST_UPDATE_CHECK_DATE = today
        if latest > 0:
            LAST_DATA_UPDATE_DATE = today
        return True

    if local_data_is_fresh():
        print(
            f"本地日线已是最新（{get_local_latest_date()}）",
            flush=True,
        )
        LAST_UPDATE_CHECK_DATE = today
        LAST_DATA_UPDATE_DATE = today
        return True

    if not AUTO_UPDATE_LOCAL_DATA:
        print("本地日线非最新，且未开启自动下载", flush=True)
        LAST_UPDATE_CHECK_DATE = today
        return False

    ok = download_and_update()
    LAST_UPDATE_CHECK_DATE = today

    if ok:
        LAST_DATA_UPDATE_DATE = today
    else:
        print("自动更新失败，继续使用现有本地日线", flush=True)

    return ok


def read_tdx_day(path, tail=260):
    if not path or not Path(path).exists():
        return None

    try:
        raw = Path(path).read_bytes()
        count = len(raw) // 32

        if count < 80:
            return None

        start = max(0, count - tail)
        rows = []

        for i in range(start, count):
            rec = struct.unpack(
                "<IIIIIfII",
                raw[i * 32:(i + 1) * 32],
            )

            date_int = rec[0]
            if date_int < 19900101 or date_int > 21000101:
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
            columns=["date", "open", "high", "low", "close", "volume"],
        )
        df["date"] = pd.to_datetime(df["date"].astype(str))
        return df.reset_index(drop=True)

    except Exception:
        return None


def is_recent(df, max_age_days=45):
    if df is None or df.empty:
        return False

    last = pd.Timestamp(df["date"].iloc[-1]).normalize()
    today = pd.Timestamp(datetime.now().date())
    return (today - last).days <= max_age_days


# ===================== 新浪股票池 =====================
def fetch_sina_count(node):
    try:
        resp = requests.get(
            SINA_COUNT_API,
            params={"node": node},
            headers=SINA_HEADERS,
            timeout=15,
        )
        return int(resp.text.strip().strip('"'))
    except Exception as exc:
        print(f"[WARN] 新浪总数查询失败 {node}: {exc}", flush=True)
        return None


def fetch_sina_page(node, page, page_size=100):
    params = {
        "page": page,
        "num": page_size,
        "sort": "symbol",
        "asc": 1,
        "node": node,
        "symbol": "",
        "_s_r_a": "page",
    }

    last_error = ""

    for attempt in range(3):
        try:
            resp = requests.get(
                SINA_LIST_API,
                params=params,
                headers=SINA_HEADERS,
                timeout=15,
            )
            text = resp.text.strip()

            if not text.startswith("["):
                last_error = text[:160]
                time.sleep(0.5 * (attempt + 1))
                continue

            return json.loads(text)
        except Exception as exc:
            last_error = str(exc)
            time.sleep(0.5 * (attempt + 1))

    raise ValueError(last_error or "empty response")


def fetch_sina_universe():
    result = {}
    page_size = 100

    for node in ("hs_a", "sh_a", "sz_a"):
        total = fetch_sina_count(node)
        max_pages = 200

        if total:
            max_pages = min(200, total // page_size + 3)

        print(f"[INFO] 新浪节点 {node}，总数约 {total}", flush=True)

        for page in range(1, max_pages + 1):
            try:
                items = fetch_sina_page(node, page, page_size)
                if not items:
                    break

                for item in items:
                    code = normalize_code(
                        item.get("code") or item.get("symbol")
                    )
                    name = normalize_text(item.get("name"))

                    if not code or not name or is_st(name):
                        continue
                    if not is_main_board(code):
                        continue

                    result[code] = {
                        "code": code,
                        "name": name,
                        "price": safe_float(item.get("trade"), None),
                        "turnover": safe_float(
                            item.get("turnoverratio"), None
                        ),
                        "industry": "",
                        "ownership": "未知",
                        "controller": "",
                        "source": "sina",
                    }

                if len(items) < page_size:
                    break

                time.sleep(0.06)

            except Exception as exc:
                print(
                    f"[WARN] 新浪 {node} 第 {page} 页失败：{exc}",
                    flush=True,
                )
                time.sleep(0.4)

    print(f"[INFO] 新浪股票池：{len(result)} 只", flush=True)
    return result


def fetch_tdx_universe():
    result = {}

    for pattern in ("sh*.day", "sz*.day"):
        for path in TDX_DIR.rglob(pattern):
            code = extract_stock_code(path)
            if not is_main_board(code):
                continue

            result.setdefault(code, {
                "code": code,
                "name": "",
                "price": None,
                "turnover": None,
                "industry": "",
                "ownership": "未知",
                "controller": "",
                "source": "tdx_file",
            })

    for path in TDX_DIR.rglob("*.day"):
        code = extract_stock_code(path)
        if is_main_board(code):
            result.setdefault(code, {
                "code": code,
                "name": "",
                "price": None,
                "turnover": None,
                "industry": "",
                "ownership": "未知",
                "controller": "",
                "source": "tdx_file",
            })

    print(f"[INFO] 通达信本地股票池：{len(result)} 只", flush=True)
    return result


def build_universe(force=False):
    if FORCE_TEST == "匹配" and TEST_CODES:
        rows = [
            (normalize_code(code), code)
            for code in TEST_CODES
        ]
        print(f"[INFO] 测试股票池：{rows}", flush=True)
        return rows

    today = datetime.now().date().isoformat()

    if not force and UNIVERSE_FILE.exists():
        try:
            cached = pd.read_csv(
                UNIVERSE_FILE, dtype={"code": str}
            )
            age = time.time() - UNIVERSE_FILE.stat().st_mtime

            if age < UNIVERSE_REFRESH_SEC and len(cached) >= 1000:
                print(
                    f"[INFO] 使用股票池缓存：{len(cached)} 只",
                    flush=True,
                )
                return [
                    (
                        normalize_code(r.code),
                        normalize_text(r.name),
                    )
                    for r in cached.itertuples()
                ]
        except Exception:
            pass

    universe = fetch_sina_universe()

    if len(universe) < 2500:
        print(
            "[INFO] 新浪股票池不足，合并通达信本地文件",
            flush=True,
        )
        tdx_universe = fetch_tdx_universe()
        tdx_universe.update(universe)
        universe = tdx_universe
    else:
        tdx_universe = fetch_tdx_universe()
        tdx_universe.update(universe)
        universe = tdx_universe

    rows = []

    for code in sorted(universe):
        name = universe[code].get("name") or code
        if not is_st(name):
            rows.append((code, name))

    UNIVERSE_FILE.parent.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(rows, columns=["code", "name"]).to_csv(
        UNIVERSE_FILE,
        index=False,
        encoding="utf-8-sig",
    )

    print(f"[INFO] 最终股票池数量：{len(rows)}", flush=True)
    return rows


# ===================== 元数据 =====================
def normalize_ownership(value):
    text = normalize_text(value)
    if not text:
        return "未知"

    central_keywords = [
        "国务院国资委", "中央企业", "中国电子", "中国航天",
        "中国航空", "中国船舶", "中国兵器", "中国核工业",
        "中国石油", "中国石化", "中国海油", "国家电网",
        "南方电网", "中国华能", "中国大唐", "中国华电",
        "国家能源", "中粮集团", "中国中化", "中国五矿",
        "中国宝武", "中国铝业", "中国远洋", "中国国新",
        "中国诚通", "中国建材", "中国通用技术", "中国建筑",
        "中国交建", "中国中铁", "中国铁建", "中国中车",
        "中国通号", "国家开发投资", "中国投资有限责任公司",
        "中央汇金", "财政部", "全国社会保障基金",
    ]

    local_keywords = [
        "省国资委", "市国资委", "县国资委", "国有资产监督管理",
        "国有资产经营", "国有资本运营", "国有资本投资",
        "城市建设投资", "城投", "交通投资", "产业投资",
        "投资控股集团", "国有控股", "地方财政", "人民政府",
        "管委会", "供销合作社", "农垦集团", "矿业集团",
        "能源集团", "电力集团", "路桥集团", "港口集团",
    ]

    foreign_keywords = [
        "境外", "外国", "外商", "外资", "香港", "澳门", "台湾",
        "美国", "日本", "德国", "法国", "英国", "韩国",
        "新加坡", "荷兰", "瑞士", "加拿大", "澳大利亚",
    ]

    if any(k in text for k in central_keywords):
        return "央企"
    if any(k in text for k in local_keywords):
        return "地方国企"
    if any(k in text for k in foreign_keywords):
        return "外资"
    if any(k in text for k in ("自然人", "个人", "家族")):
        return "民营"
    if "国有" in text or "国资" in text or "全民所有制" in text:
        return "国企"

    clean = re.sub(r"(先生|女士|等|及|家族).*$", "", text)
    if len(clean) <= 4 and all("\u4e00" <= ch <= "\u9fff" for ch in clean):
        return "民营"

    return "未知"


def meta_to_dict(df):
    result = {}
    if df is None or df.empty:
        return result

    for row in df.itertuples():
        code = normalize_code(getattr(row, "code", ""))
        if not code:
            continue

        result[code] = {
            "name": normalize_text(getattr(row, "name", "")),
            "industry": normalize_text(getattr(row, "industry", "")),
            "industry_detail": normalize_text(
                getattr(row, "industry_detail", "")
            ),
            "ownership": normalize_text(
                getattr(row, "ownership", "未知")
            ) or "未知",
            "controller": normalize_text(
                getattr(row, "controller", "")
            ),
            "source": normalize_text(getattr(row, "source", "")),
        }

    return result


def fetch_stock_meta(force=False):
    global LAST_META_FETCH_DATE

    today = datetime.now().strftime("%Y-%m-%d")

    if not force and META_FILE.exists():
        age = time.time() - META_FILE.stat().st_mtime
        if age < META_REFRESH_SEC:
            try:
                df = pd.read_csv(META_FILE, dtype={"code": str})
                return meta_to_dict(df)
            except Exception:
                pass

    if not force and LAST_META_FETCH_DATE == today:
        try:
            df = pd.read_csv(META_FILE, dtype={"code": str})
            return meta_to_dict(df)
        except Exception:
            return {}

    print(
        "[INFO] 行业/实控人缓存：当前版本不依赖外部元数据接口",
        flush=True,
    )
    LAST_META_FETCH_DATE = today

    if META_FILE.exists():
        try:
            return meta_to_dict(
                pd.read_csv(META_FILE, dtype={"code": str})
            )
        except Exception:
            return {}

    return {}


def get_meta(meta_map, code, fallback_name=""):
    item = meta_map.get(code) if isinstance(meta_map, dict) else None

    if item:
        industry = item.get("industry") or "未知"
        detail = item.get("industry_detail") or ""

        if detail and detail != industry:
            industry = f"{industry} / {detail}"

        return {
            "name": item.get("name") or fallback_name or code,
            "industry": industry,
            "ownership": item.get("ownership") or "未知",
            "controller": item.get("controller") or "",
        }

    return {
        "name": fallback_name or code,
        "industry": "未知",
        "ownership": "未知",
        "controller": "",
    }


# ===================== 实时行情 =====================
def fetch_quotes_tencent(universe):
    out = {}
    symbols = []

    for code, _ in universe:
        symbols.append(code_market(code) + normalize_code(code))

    for i in range(0, len(symbols), 60):
        chunk = symbols[i:i + 60]
        url = "https://qt.gtimg.cn/q=" + ",".join(chunk)

        try:
            resp = requests.get(
                url,
                headers=TENCENT_HEADERS,
                timeout=12,
            )
            resp.encoding = "gbk"

            for line in resp.text.split(";"):
                match = re.search(
                    r'v_([a-z]{2}\d{6})="([^"]*)"', line
                )
                if not match:
                    continue

                code = normalize_code(match.group(1))
                parts = match.group(2).split("~")

                if len(parts) < 39:
                    continue

                try:
                    price = float(parts[3])
                    if price <= 0:
                        continue

                    out[code] = {
                        "name": parts[1].strip(),
                        "price": price,
                        "prev_close": safe_float(parts[4]),
                        "open": safe_float(parts[5], price),
                        "high": safe_float(parts[33], price),
                        "low": safe_float(parts[34], price),
                        "vol": float(parts[6]) * 100.0,
                        "turnover": safe_float(parts[38]),
                        "quote_time": (
                            parts[30] if len(parts) > 30 else ""
                        ),
                        "source": "tencent",
                    }
                except Exception:
                    continue

        except Exception as exc:
            print(f"[WARN] 腾讯行情批次失败：{exc}", flush=True)

        time.sleep(0.03)

    return out


def fetch_sina_quote(code):
    symbol = code_market(code) + normalize_code(code)

    try:
        resp = requests.get(
            f"https://hq.sinajs.cn/list={symbol}",
            headers=SINA_HEADERS,
            timeout=10,
        )
        resp.encoding = "gbk"

        match = re.search(r'"([^"]*)"', resp.text)
        if not match:
            return None

        parts = match.group(1).split(",")
        if len(parts) < 32:
            return None

        price = safe_float(parts[3]) or safe_float(parts[2])
        if not price or price <= 0:
            return None

        return {
            "name": parts[0].strip(),
            "price": price,
            "prev_close": safe_float(parts[2]),
            "open": safe_float(parts[1], price),
            "high": safe_float(parts[4], price),
            "low": safe_float(parts[5], price),
            "vol": safe_float(parts[8]),
            "turnover": np.nan,
            "quote_time": f"{parts[30]} {parts[31]}",
            "source": "sina",
        }

    except Exception as exc:
        print(f"[WARN] 新浪行情失败 {code}：{exc}", flush=True)
        return None


def fetch_quotes_sina(universe):
    out = {}

    for code, _ in universe:
        quote = fetch_sina_quote(normalize_code(code))
        if quote:
            out[normalize_code(code)] = quote

    return out


def get_quotes(universe):
    print("[INFO] 使用腾讯实时行情...", flush=True)
    quotes = fetch_quotes_tencent(universe)

    if quotes:
        print(f"[INFO] 腾讯获取 {len(quotes)} 只", flush=True)
        return quotes, "腾讯"

    print("[WARN] 腾讯行情为空，切换新浪...", flush=True)
    quotes = fetch_quotes_sina(universe)

    if quotes:
        print(f"[INFO] 新浪获取 {len(quotes)} 只", flush=True)
        return quotes, "新浪"

    print("[WARN] 腾讯、新浪均无行情，使用本地/在线日K", flush=True)
    return {}, "本地"


def merge_today(df, quote):
    if df is None or df.empty or not quote:
        return df

    price = safe_float(quote.get("price"))
    if not price or price <= 0:
        return df

    today = pd.Timestamp(datetime.now().date())
    open_price = safe_float(quote.get("open"), price)
    high = safe_float(quote.get("high"), price)
    low = safe_float(quote.get("low"), price)
    volume = safe_float(quote.get("vol"), 0.0)

    if len(df) and pd.Timestamp(df["date"].iloc[-1]).normalize() == today:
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


# ===================== 在线日 K =====================
def _normalize_kline_rows(klines):
    rows = []

    for item in klines:
        if item is None or len(item) < 6:
            continue

        try:
            date_text = str(item[0]).replace("/", "-")
            if len(date_text) == 8 and date_text.isdigit():
                date_text = (
                    f"{date_text[:4]}-{date_text[4:6]}-"
                    f"{date_text[6:8]}"
                )

            dt = pd.to_datetime(date_text, errors="coerce")
            if pd.isna(dt):
                continue

            rows.append((
                dt,
                float(item[1]),
                float(item[3]),
                float(item[4]),
                float(item[2]),
                float(item[5]),
            ))
        except Exception:
            continue

    if len(rows) < 80:
        return None

    return pd.DataFrame(
        rows,
        columns=["date", "open", "high", "low", "close", "volume"],
    ).reset_index(drop=True)


def _fetch_kline_tencent(code, tail=260):
    symbol = code_market(code) + normalize_code(code)

    urls = [
        (
            "https://web.ifzq.gtimg.cn/appstock/app/fqkline/get?"
            f"param={symbol},day,,,{tail},qfq"
        ),
        (
            "https://web.ifzq.gtimg.cn/appstock/app/kline/kline?"
            f"param={symbol},day,,,{tail}"
        ),
        (
            "https://proxy.finance.qq.com/ifzqgtimg/appstock/app/"
            f"newfqkline/get?param={symbol},day,,,{tail},qfq"
        ),
    ]

    for url in urls:
        try:
            resp = requests.get(
                url,
                headers=TENCENT_HEADERS,
                timeout=15,
                allow_redirects=True,
            )

            if resp.status_code != 200:
                continue

            text = resp.text.strip()
            if not text or not text.startswith(("{", "[")):
                print(
                    f"[WARN] 腾讯日K非JSON {code}："
                    f"HTTP {resp.status_code}，"
                    f"前80字符={text[:80]!r}",
                    flush=True,
                )
                continue

            data = resp.json()
            node = (data.get("data") or {}).get(symbol) or {}
            klines = (
                node.get("qfqday")
                or node.get("day")
                or node.get("kline")
                or []
            )

            df = _normalize_kline_rows(klines)
            if df is not None:
                return df

        except Exception as exc:
            print(
                f"[WARN] 腾讯日K请求失败 {code}: "
                f"{type(exc).__name__}: {exc}",
                flush=True,
            )

    return None


def _fetch_kline_sina(code, tail=260):
    symbol = code_market(code) + normalize_code(code)

    url = (
        "https://money.finance.sina.com.cn/quotes_service/api/json_v2.php/"
        f"CN_MarketData.getKLineData?symbol={symbol}"
        f"&scale=240&ma=no&datalen={tail}"
    )

    try:
        resp = requests.get(
            url,
            headers=SINA_HEADERS,
            timeout=15,
        )

        text = resp.text.strip()
        if not text.startswith("["):
            print(
                f"[WARN] 新浪日K非JSON {code}："
                f"HTTP {resp.status_code}，"
                f"前80字符={text[:80]!r}",
                flush=True,
            )
            return None

        items = json.loads(text)
        rows = []

        for item in items:
            try:
                dt = pd.to_datetime(
                    item.get("day"), errors="coerce"
                )
                if pd.isna(dt):
                    continue

                rows.append((
                    dt,
                    float(item["open"]),
                    float(item["high"]),
                    float(item["low"]),
                    float(item["close"]),
                    float(item["volume"]),
                ))
            except Exception:
                continue

        if len(rows) < 80:
            return None

        return pd.DataFrame(
            rows,
            columns=["date", "open", "high", "low", "close", "volume"],
        ).reset_index(drop=True)

    except Exception as exc:
        print(
            f"[WARN] 新浪日K失败 {code}: "
            f"{type(exc).__name__}: {exc}",
            flush=True,
        )
        return None


def fetch_online_daily_tencent(code, tail=260):
    if not ALLOW_ONLINE_DAILY:
        return None

    code = normalize_code(code)

    df = _fetch_kline_tencent(code, tail)
    if df is not None:
        return df

    return _fetch_kline_sina(code, tail)


def get_stock_daily(code, quotes):
    code = normalize_code(code)
    path = find_tdx_file(code)

    df = read_tdx_day(path, tail=260)
    if df is None or not is_recent(df, 45):
        df = fetch_online_daily_tencent(code, tail=260)

    if df is None or not is_recent(df, 45):
        return None, None

    quote = quotes.get(code) if isinstance(quotes, dict) else None
    if not isinstance(quote, dict):
        quote = None

    df = merge_today(df, quote)

    if df is None or len(df) < 80:
        return None, quote

    return df, quote


# ===================== 指标与策略 =====================
def tdx_sma(series, n, m, init_value=None):
    x = pd.to_numeric(series, errors="coerce")
    out = pd.Series(np.nan, index=series.index, dtype=float)
    started = False
    y = 0.0

    for i, value in enumerate(x):
        if pd.isna(value) or not np.isfinite(value):
            continue

        if not started:
            y = (
                float(value)
                if init_value is None
                else float(init_value)
            )
            started = True
        else:
            y = (m * float(value) + (n - m) * y) / n

        out.iloc[i] = y

    return out


def calc_indicators(df):
    close = df["close"].astype(float)
    open_price = df["open"].astype(float)
    high = df["high"].astype(float)
    low = df["low"].astype(float)
    volume = df["volume"].astype(float)

    ma5 = close.rolling(5, min_periods=5).mean()
    ma10 = close.rolling(10, min_periods=10).mean()
    ma20 = close.rolling(20, min_periods=20).mean()
    ma30 = close.rolling(30, min_periods=30).mean()
    ma60 = close.rolling(60, min_periods=60).mean()

    low_n = low.rolling(KDJ_N, min_periods=KDJ_N).min()
    high_n = high.rolling(KDJ_N, min_periods=KDJ_N).max()

    rsv = pd.Series(np.nan, index=df.index, dtype=float)
    valid = high_n.notna() & ((high_n - low_n) > 0)
    rsv.loc[valid] = (
        (close - low_n) / (high_n - low_n) * 100
    ).loc[valid]
    rsv.loc[
        high_n.notna() & (high_n == low_n)
    ] = 0.0
    rsv = rsv.clip(lower=0, upper=100)

    k = tdx_sma(rsv, KDJ_M1, 1)
    d = tdx_sma(k, KDJ_M2, 1)
    j = 3 * k - 2 * d

    v5 = volume.rolling(
        VOL_MA_SHORT, min_periods=VOL_MA_SHORT
    ).mean()
    v20 = volume.rolling(
        VOL_MA_LONG, min_periods=VOL_MA_LONG
    ).mean()

    return {
        "c": close,
        "o": open_price,
        "h": high,
        "l": low,
        "v": volume,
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
    }


def evaluate_conditions(
    df,
    name,
    code,
    financial_row=None,
    float_row=None,
    turnover_override=None,
):
    if df is None or len(df) < 80:
        return None, {}

    ind = calc_indicators(df)
    c, o, h, l, v = (ind[x] for x in ("c", "o", "h", "l", "v"))
    ma5, ma10, ma20, ma30, ma60 = (
        ind[x] for x in ("ma5", "ma10", "ma20", "ma30", "ma60")
    )
    k, d, j, v5, v20 = (
        ind[x] for x in ("k", "d", "j", "v5", "v20")
    )

    non_st = pd.Series(not is_st(name), index=df.index)
    change = c / c.shift(1)
    min_change = change.rolling(
        FLASH_CRASH_DAYS,
        min_periods=FLASH_CRASH_DAYS,
    ).min()

    no_flash = (
        (c > MIN_PRICE)
        & (v > 0)
        & (min_change >= FLASH_CRASH_LIMIT)
    )

    if ENABLE_FINANCIAL_FILTER:
        if isinstance(financial_row, dict):
            financial_dict = financial_row
        elif financial_row is not None:
            try:
                financial_dict = financial_row.to_dict()
            except Exception:
                financial_dict = {}
        else:
            financial_dict = None

        if financial_dict:
            profit = safe_float(financial_dict.get("net_profit"))
            equity = safe_float(financial_dict.get("equity"))
            bps = safe_float(financial_dict.get("bps"))
            debt = safe_float(financial_dict.get("debt_ratio"))

            equity_positive = (
                equity > 0
                or (pd.isna(equity) and bps > 0)
            )
            financial_ok = (
                profit > 0
                and equity_positive
                and (pd.isna(debt) or debt < 80)
            )
        else:
            financial_ok = True
    else:
        financial_ok = True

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

    ma_max = pd.concat(
        [ma5, ma10, ma20], axis=1
    ).max(axis=1)
    ma_min = pd.concat(
        [ma5, ma10, ma20], axis=1
    ).min(axis=1)
    compact = ma_max / ma_min < 1.05

    divergence = (
        (c > ma5)
        & (ma5 > ma5.shift(1))
        & (ma10 > ma10.shift(1))
        & (compact | (ma5 > ma10))
    )

    pullback_20 = (
        (l <= ma20 * (1 + (PULLBACK_HIGH - 1)))
        & (l >= ma20 * PULLBACK_LOW)
    )
    pullback_30 = (
        (l <= ma30 * (1 + (PULLBACK_HIGH - 1)))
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
        if (
            turnover_override is not None
            and not pd.isna(turnover_override)
        ):
            turnover_series = pd.Series(
                turnover_override, index=df.index
            )
        elif isinstance(float_row, dict):
            turnover = safe_float(float_row.get("turnover"))
            float_mv = safe_float(float_row.get("float_mv"))

            if not pd.isna(turnover) and turnover > 0:
                turnover_series = pd.Series(
                    np.nan, index=df.index
                )
                turnover_series.iloc[-1] = turnover
            elif not pd.isna(float_mv) and float_mv > 0:
                float_share = float_mv / c.iloc[-1]
                turnover_series = v / float_share * 100
            else:
                turnover_series = pd.Series(
                    np.nan, index=df.index
                )
        else:
            turnover_series = pd.Series(
                np.nan, index=df.index
            )

        turnover_ok = (
            turnover_series.isna()
            | (turnover_series < 8)
        )
    else:
        turnover_series = pd.Series(
            np.nan, index=df.index
        )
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

    last = len(df) - 1
    checks = {
        "非ST": bool(non_st.iloc[last]),
        "无闪崩": bool(no_flash.iloc[last]),
        "财务": bool(financial_ok),
        "趋势": bool(trend.iloc[last]),
        "多头": bool(bull.iloc[last]),
        "发散": bool(divergence.iloc[last]),
        "回踩": bool(pullback.iloc[last]),
        "企稳": bool(stabilize.iloc[last]),
        "乖离": bool(bias_ok.iloc[last]),
        "量能": bool(volume_ok.iloc[last]),
        "换手": bool(turnover_ok.iloc[last]),
        "KDJ": bool(kdj_ok.iloc[last]),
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
        "v": safe_float(v.iloc[-1]),
        "v5": safe_float(v5.iloc[-1]),
        "v20": safe_float(v20.iloc[-1]),
        "bias": safe_float(bias.iloc[-1]) * 100,
        "turnover": (
            safe_float(turnover_series.iloc[-1])
            if ENABLE_TURNOVER_FILTER else np.nan
        ),
        "checks": checks,
        "missing": [
            name for name, ok in checks.items() if not ok
        ],
    }

    return condition, detail


def apply_filter(condition, cooldown=SIGNAL_COOLDOWN_BARS):
    out = pd.Series(False, index=condition.index)
    last = -10**9

    for i in range(len(condition)):
        if bool(condition.iloc[i]) and i - last >= cooldown:
            out.iloc[i] = True
            last = i

    return out


def detect_force_buy(df):
    trigger_date = df["date"].iloc[-1].strftime("%Y-%m-%d")
    price = float(df["close"].iloc[-1])

    detail = {
        "checks": {},
        "missing": [],
        "close": price,
        "ma5": np.nan,
        "ma10": np.nan,
        "ma20": np.nan,
        "ma30": np.nan,
        "ma60": np.nan,
        "k": np.nan,
        "d": np.nan,
        "j": np.nan,
        "turnover": np.nan,
        "bias": np.nan,
    }

    return trigger_date, price, detail


def evaluate_final_buy(
    df,
    name,
    code,
    financial_row=None,
    float_row=None,
    turnover_override=None,
):
    condition, detail = evaluate_conditions(
        df,
        name,
        code,
        financial_row,
        float_row,
        turnover_override,
    )

    if condition is None:
        return None, None, None

    filtered = apply_filter(condition)

    if not bool(filtered.iloc[-1]):
        return None, None, detail

    trigger_date = df["date"].iloc[-1].strftime("%Y-%m-%d")
    price = float(df["close"].iloc[-1])

    passed = [
        key for key, ok in detail.get("checks", {}).items()
        if ok and key not in {"财务", "换手"}
    ]

    return trigger_date, price, {
        **detail,
        "conditions": passed,
    }


# ===================== 钉钉与 CSV =====================
def dingtalk_sign(secret, timestamp):
    string_to_sign = f"{timestamp}\n{secret}"
    digest = hmac.new(
        secret.encode("utf-8"),
        string_to_sign.encode("utf-8"),
        hashlib.sha256,
    ).digest()
    return quote_plus(
        base64.b64encode(digest).decode("utf-8")
    )


def send_dingtalk_payload(payload):
    if not WEBHOOK or "替换为你的access_token" in WEBHOOK:
        print(
            "[WARN] 未配置 PUSH_URL/PUSH_SECRET，跳过钉钉推送",
            flush=True,
        )
        return False, {
            "errcode": -1,
            "errmsg": "webhook not configured",
        }

    url = WEBHOOK

    if PUSH_SECRET:
        timestamp = int(time.time() * 1000)
        separator = "&" if "?" in url else "?"
        url = (
            f"{url}{separator}"
            f"timestamp={timestamp}"
            f"&sign={dingtalk_sign(PUSH_SECRET, timestamp)}"
        )

    try:
        resp = requests.post(
            url,
            json=payload,
            headers={
                "Content-Type":
                "application/json; charset=utf-8"
            },
            timeout=15,
        )

        print(
            f"钉钉 HTTP {resp.status_code}：{resp.text[:300]}",
            flush=True,
        )

        try:
            result = resp.json()
        except Exception:
            result = {
                "status_code": resp.status_code,
                "text": resp.text[:300],
            }

        errcode = (
            result.get("errcode", 0)
            if isinstance(result, dict) else 0
        )

        if resp.status_code == 200 and errcode in (0, None):
            print("钉钉消息发送成功", flush=True)
            return True, result

        if errcode == 310000:
            print(
                "[ERROR] 钉钉安全设置未通过，请检查加签密钥、"
                "关键词或 IP 白名单",
                flush=True,
            )
        elif errcode == 130101:
            print(
                "[ERROR] 钉钉消息未命中机器人关键词",
                flush=True,
            )
        elif errcode == 660026:
            print("[WARN] 钉钉消息频率受限", flush=True)
        else:
            print(f"[ERROR] 钉钉发送失败：{result}", flush=True)

        return False, result

    except Exception as exc:
        print(
            f"[ERROR] 钉钉请求异常："
            f"{type(exc).__name__}: {exc}",
            flush=True,
        )
        return False, {
            "errcode": -1,
            "errmsg": str(exc),
        }


def send_dingtalk_with_retry(message):
    payload = {
        "msgtype": "text",
        "text": {"content": message},
    }

    for attempt in range(1, DINGTALK_MAX_RETRY + 1):
        ok, result = send_dingtalk_payload(payload)
        if ok:
            return True

        errcode = (
            result.get("errcode")
            if isinstance(result, dict) else None
        )

        if errcode == 660026 and attempt < DINGTALK_MAX_RETRY:
            print(
                f"[钉钉限流] {DINGTALK_RETRY_WAIT:.0f} 秒后重试",
                flush=True,
            )
            time.sleep(DINGTALK_RETRY_WAIT)
            continue

        return False

    return False


def format_signal_block(index, item):
    code = item["code"]
    name = item.get("name") or code
    industry = item.get("industry") or "未知"
    ownership = item.get("ownership") or "未知"
    controller = item.get("controller") or "未知"
    trigger_date = item.get("trigger_date", "")
    price = item.get("price", np.nan)
    detail = item.get("detail") or {}
    conditions = item.get("conditions") or []

    lines = [
        f"{index}. 【买入信号】{code} {name}",
        f"触发日期：{trigger_date}",
        (
            f"现价：{float(price):.2f}"
            if not pd.isna(price) else "现价：未知"
        ),
        f"行业：{industry}",
        f"企业性质：{ownership}",
        f"实际控制人：{controller}",
        f"扫描时间：{now_text()}",
        (
            f"条件：{'、'.join(conditions)}"
            if conditions else "买入条件全部满足"
        ),
    ]

    if not pd.isna(detail.get("ma20")):
        lines.append(
            "MA5/10/20/30/60："
            f"{detail['ma5']:.2f}/{detail['ma10']:.2f}/"
            f"{detail['ma20']:.2f}/{detail['ma30']:.2f}/"
            f"{detail['ma60']:.2f}"
        )

    if not pd.isna(detail.get("k")):
        lines.append(
            f"KDJ：K={detail['k']:.1f} "
            f"D={detail['d']:.1f} J={detail['j']:.1f}"
        )

    if not pd.isna(detail.get("bias")):
        lines.append(
            f"MA20 乖离：{detail['bias']:.2f}%"
        )

    if not pd.isna(detail.get("turnover")):
        lines.append(
            f"换手率：{detail['turnover']:.2f}%"
        )

    return "\n".join(lines)


def format_combined_message(
    signals, batch_no=None, batch_total=None
):
    title = f"【{STRATEGY_TAG}】买入信号"

    if batch_total and batch_total > 1:
        title += f"（{batch_no}/{batch_total}）"

    lines = [
        title,
        f"共 {len(signals)} 只｜扫描时间：{now_text()}",
        "",
    ]

    for index, item in enumerate(signals, 1):
        lines.append(format_signal_block(index, item))
        lines.append("")

    return "\n".join(lines).rstrip()


def send_signals_combined(signals):
    if not signals:
        print("[INFO] 无新增买入信号", flush=True)
        return True

    batches = [
        signals[i:i + DINGTALK_MAX_ITEMS]
        for i in range(0, len(signals), DINGTALK_MAX_ITEMS)
    ]

    for batch_index, batch in enumerate(batches, 1):
        message = format_combined_message(
            batch,
            batch_no=batch_index,
            batch_total=len(batches),
        )

        print("\n" + "=" * 60, flush=True)
        print(message, flush=True)
        print("=" * 60, flush=True)

        if not send_dingtalk_with_retry(message):
            print(
                "[推送未完成] 本轮不写入去重状态，"
                "下次运行会重试",
                flush=True,
            )
            return False

        if batch_index < len(batches):
            time.sleep(DINGTALK_BATCH_INTERVAL)

    return True


def write_signal_log(item):
    fields = [
        "scan_time",
        "trigger_date",
        "code",
        "name",
        "industry",
        "ownership",
        "controller",
        "price",
        "conditions",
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
        "message",
    ]

    detail = item.get("detail") or {}

    def formatted(value):
        if value is None or pd.isna(value):
            return ""
        return f"{float(value):.4f}"

    row = {
        "scan_time": now_text(),
        "trigger_date": item.get("trigger_date", ""),
        "code": item.get("code", ""),
        "name": item.get("name", ""),
        "industry": item.get("industry", "未知"),
        "ownership": item.get("ownership", "未知"),
        "controller": item.get("controller", "未知"),
        "price": formatted(item.get("price")),
        "conditions": "、".join(
            item.get("conditions") or []
        ),
        "ma5": formatted(detail.get("ma5")),
        "ma10": formatted(detail.get("ma10")),
        "ma20": formatted(detail.get("ma20")),
        "ma30": formatted(detail.get("ma30")),
        "ma60": formatted(detail.get("ma60")),
        "k": formatted(detail.get("k")),
        "d": formatted(detail.get("d")),
        "j": formatted(detail.get("j")),
        "bias": formatted(detail.get("bias")),
        "turnover": formatted(detail.get("turnover")),
        "message": format_signal_block(
            1, item
        ).replace("\n", "；"),
    }

    exists = SIGNAL_CSV.exists()

    with SIGNAL_CSV.open(
        "a", encoding="utf-8-sig", newline=""
    ) as f:
        writer = csv.DictWriter(f, fieldnames=fields)
        if not exists:
            writer.writeheader()
        writer.writerow(row)

    print(
        f"[INFO] 已写入信号 CSV：{SIGNAL_CSV}",
        flush=True,
    )


def _seen_key(item):
    if isinstance(item, (list, tuple)):
        values = [str(x) for x in item]
        if len(values) == 3 and values[1] in {"买"}:
            return f"{values[0]}|{values[2]}"
        return "|".join(values)

    text = str(item)
    parts = text.split("|")

    if len(parts) == 3 and parts[1] in {"买"}:
        return f"{parts[0]}|{parts[2]}"

    return text


def load_seen():
    try:
        data = json.loads(
            SEEN_FILE.read_text(encoding="utf-8")
        )

        if isinstance(data, list):
            return {_seen_key(x) for x in data}

        if isinstance(data, dict):
            keys = data.get("sent") or data.get("keys") or []
            return {_seen_key(x) for x in keys}

        return set()
    except Exception:
        return set()


def save_seen():
    today = datetime.now().date()
    kept = set()

    for raw_key in SENT_FORMAL:
        key = _seen_key(raw_key)
        parts = key.split("|")

        if len(parts) >= 2:
            try:
                signal_date = datetime.strptime(
                    parts[-1], "%Y-%m-%d"
                ).date()
                if (today - signal_date).days <= 30:
                    kept.add(key)
            except ValueError:
                kept.add(key)
        else:
            kept.add(key)

    tmp = SEEN_FILE.with_suffix(".json.tmp")
    tmp.write_text(
        json.dumps(
            sorted(kept),
            ensure_ascii=False,
            indent=2,
        ),
        encoding="utf-8",
    )
    tmp.replace(SEEN_FILE)


def commit_signals(signals):
    for item in signals:
        SENT_FORMAL.add(item["dedup_key"])
        write_signal_log(item)

    save_seen()


def publish_signals(signals):
    if not signals:
        return True

    if not send_signals_combined(signals):
        return False

    commit_signals(signals)
    return True


# ===================== 主流程 =====================
def main():
    global SENT_FORMAL, LAST_META_FETCH_DATE

    started = time.time()
    SENT_FORMAL = load_seen()

    print(f"[INFO] 开始运行：{now_text()}", flush=True)
    print(f"[INFO] 股票池目录：{TDX_DIR}", flush=True)
    print(
        f"[INFO] 在线日K兜底：{ALLOW_ONLINE_DAILY}",
        flush=True,
    )
    print(f"[INFO] TDX_URL：{TDX_URL}", flush=True)

    ensure_local_data(force_check=True, reason="启动")

    universe = build_universe(force=False)

    if FORCE_TEST == "匹配" and TEST_CODES:
        test_set = {
            normalize_code(code) for code in TEST_CODES
        }
        universe = [
            (code, name)
            for code, name in universe
            if code in test_set
        ]

        existing = {code for code, _ in universe}
        for code in TEST_CODES:
            code = normalize_code(code)
            if code not in existing:
                universe.append((code, code))

        print(
            f"[INFO] 匹配测试股票："
            f"{[code for code, _ in universe]}",
            flush=True,
        )

    if not universe:
        raise SystemExit(
            "股票列表为空，请检查新浪接口、通达信目录或网络"
        )

    meta_map = fetch_stock_meta(force=False)
    quotes, quote_source = get_quotes(universe)

    for index, (code, name) in enumerate(universe):
        quote_name = (quotes.get(code) or {}).get("name")
        meta_name = get_meta(
            meta_map, code, name
        )["name"]
        final_name = meta_name or quote_name or name

        if (
            final_name
            and final_name != code
            and (not name or name == code)
        ):
            universe[index] = (code, final_name)

    if not FORCE_TRADING_TIME and not is_trading_time():
        print(
            "[INFO] 当前非交易时间，且未开启强制运行；"
            "仍执行一次扫描",
            flush=True,
        )

    pending_signals = []
    scanned = 0

    for code, name in universe:
        try:
            if (
                FORCE_TEST == "匹配"
                and TEST_CODES
                and code not in TEST_CODES
            ):
                continue

            df, quote = get_stock_daily(code, quotes)
            if df is None:
                continue

            if quote and quote.get("name") and (
                not name or name == code
            ):
                name = str(quote["name"]).strip()

            meta = get_meta(meta_map, code, name)
            display_name = meta["name"] or name or code
            industry = meta["industry"]
            ownership = meta["ownership"]
            controller = meta["controller"]

            turnover_override = (
                quote or {}
            ).get("turnover")

            if FORCE_TEST == "买":
                trigger_date, price, detail = detect_force_buy(df)
                pending_signals.append({
                    "code": code,
                    "name": display_name,
                    "industry": industry,
                    "ownership": ownership,
                    "controller": controller,
                    "trigger_date": trigger_date,
                    "price": price,
                    "detail": detail,
                    "conditions": ["测试信号"],
                    "dedup_key": f"{code}|{trigger_date}|TEST",
                    "test": True,
                })
                continue

            trigger_date, price, detail = evaluate_final_buy(
                df,
                display_name,
                code,
                None,
                None,
                turnover_override,
            )

            if not trigger_date:
                continue

            dedup_key = f"{code}|{trigger_date}"
            if dedup_key in SENT_FORMAL:
                print(
                    f"[INFO] 已推送，跳过：{dedup_key}",
                    flush=True,
                )
                continue

            pending_signals.append({
                "code": code,
                "name": display_name,
                "industry": industry,
                "ownership": ownership,
                "controller": controller,
                "trigger_date": trigger_date,
                "price": price,
                "detail": detail,
                "conditions": detail.get("conditions", []),
                "dedup_key": dedup_key,
                "test": False,
            })

            scanned += 1

            if scanned % 300 == 0:
                print(
                    f"[INFO] 已扫描 {scanned} 只，"
                    f"新增信号 {len(pending_signals)} 条",
                    flush=True,
                )

        except Exception as exc:
            print(
                f"[WARN] 单只股票处理失败 {code} {name}: "
                f"{type(exc).__name__}: {exc}",
                flush=True,
            )
            continue

    print(
        f"[INFO] 扫描完成：行情来源={quote_source}，"
        f"有效扫描={scanned}，"
        f"待推送={len(pending_signals)}",
        flush=True,
    )

    if pending_signals:
        if any(item.get("test") for item in pending_signals):
            send_signals_combined(pending_signals)
        else:
            publish_signals(pending_signals)
    else:
        print(
            "[INFO] 本轮没有新的最终买入信号",
            flush=True,
        )

    print(
        f"[INFO] 总耗时 {time.time() - started:.1f} 秒",
        flush=True,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
