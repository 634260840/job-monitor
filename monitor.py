# -*- coding: utf-8 -*-
"""
小韩 MA 买入信号监控：GitHub Actions 版

数据来源：
1. GitHub Release 中的通达信 .day 数据，或通达信官网 hsjday.zip
2. 腾讯、新浪公开实时行情
3. BaoStock：股票名称
4. AKShare：行业分类、巨潮实际控制人
5. 仓库 data/ 目录：信号记录、去重状态

注意：
- 本程序不使用东方财富行情、财务、流通股本或在线日线接口。
- 钉钉 Webhook 必须配置在 GitHub Secrets 的 PUSH_URL。
- GitHub Actions 是定时任务，不是实时盯盘；Cron 可能延迟。
- 本代码仅用于数据监控和研究，不构成投资建议。
"""

import os
import re
import io
import sys
import csv
import json
import time
import glob
import struct
import zipfile
import tempfile
import traceback
from datetime import datetime, time as dtime, timedelta

import requests
import numpy as np
import pandas as pd

try:
    import baostock as bs
except Exception:
    bs = None

try:
    import akshare as ak
except Exception:
    ak = None


# ===================== 配置 =====================

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.getenv("DATA_DIR", os.path.join(BASE_DIR, "data"))
CACHE_DIR = os.getenv("CACHE_DIR", os.path.join(DATA_DIR, "cache"))
TDX_DIR = os.getenv("TDX_DIR", os.path.join(DATA_DIR, "vipdoc"))

SIGNAL_LOG = os.getenv(
    "SIGNAL_LOG",
    os.path.join(DATA_DIR, "signals.csv")
)
SEEN_FILE = os.getenv(
    "SEEN_FILE",
    os.path.join(DATA_DIR, "seen.json")
)
META_FILE = os.getenv(
    "META_FILE",
    os.path.join(CACHE_DIR, "stock_meta.csv")
)
UNIVERSE_FILE = os.getenv(
    "UNIVERSE_FILE",
    os.path.join(CACHE_DIR, "universe.csv")
)

# 可选：
# https://github.com/用户名/仓库名/releases/download/tdx-data/hsjday.zip
# 如果 Release 中是多个单独压缩包，可填写多个 URL，用英文逗号分隔。
TDX_RELEASE_URL = os.getenv(
    "TDX_RELEASE_URL",
    "https://data.tdx.com.cn/vipdoc/hsjday.zip"
)

# official：通达信官网；release：使用 TDX_RELEASE_URL；auto：先 release 后官网
TDX_DATA_SOURCE = os.getenv("TDX_DATA_SOURCE", "auto").lower()

# 允许日线落后的交易日数量。
# 盘后运行通常应 <=1；如果启用了实时行情合并，允许 1-3 天更稳妥。
MAX_DAY_LAG = int(os.getenv("MAX_DAY_LAG", "3"))

PUSH_URL = os.getenv("PUSH_URL", "").strip()
STRATEGY_TAG = os.getenv("STRATEGY_TAG", "小韩MA公式")

ONLY_CODES = {
    re.sub(r"\D", "", x).zfill(6)
    for x in os.getenv("ONLY_CODES", "").split(",")
    if re.sub(r"\D", "", x)
}

FORCE_RUN = os.getenv("FORCE_RUN", "false").lower() in (
    "1", "true", "yes", "on"
)

SCAN_INTERVAL_SEC = int(os.getenv("SCAN_INTERVAL_SEC", "60"))
# GitHub Actions 建议保持单次运行；如需循环可设为 false。
SINGLE_RUN = os.getenv("SINGLE_RUN", "true").lower() in (
    "1", "true", "yes"
)

META_REFRESH_SEC = int(os.getenv("META_REFRESH_SEC", "86400"))
META_BATCH_SLEEP = float(os.getenv("META_BATCH_SLEEP", "0.15"))

DINGTALK_MAX_ITEMS = int(os.getenv("DINGTALK_MAX_ITEMS", "20"))
DINGTALK_RETRY_WAIT = float(os.getenv("DINGTALK_RETRY_WAIT", "10"))
DINGTALK_MAX_RETRY = int(os.getenv("DINGTALK_MAX_RETRY", "3"))
DINGTALK_BATCH_INTERVAL = float(os.getenv("DINGTALK_BATCH_INTERVAL", "1"))

ENABLE_FINANCIAL_FILTER = os.getenv(
    "ENABLE_FINANCIAL_FILTER", "false"
).lower() in ("1", "true", "yes")

ENABLE_TURNOVER_FILTER = os.getenv(
    "ENABLE_TURNOVER_FILTER", "false"
).lower() in ("1", "true", "yes")

# 基础条件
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

os.makedirs(DATA_DIR, exist_ok=True)
os.makedirs(CACHE_DIR, exist_ok=True)
os.makedirs(TDX_DIR, exist_ok=True)

LAST_META_FETCH_DATE = None
LAST_UNIVERSE_UPDATE = 0


# ===================== 通用工具 =====================

def now_text():
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def log(msg):
    print(f"[{now_text()}] {msg}", flush=True)


def safe_float(value, default=np.nan):
    try:
        if pd.isna(value):
            return default
        return float(value)
    except Exception:
        return default


def normalize_text(value):
    if value is None or pd.isna(value):
        return ""
    text = str(value).strip()
    if text.lower() in ("nan", "none", "null", "-", "--"):
        return ""
    return text


def normalize_code(value):
    digits = re.sub(r"\D", "", str(value or ""))
    return digits[-6:].zfill(6) if len(digits) >= 6 else ""


def is_main_board(code):
    return code.startswith((
        "600", "601", "603", "605",
        "000", "001", "002", "003"
    ))


def is_st(name):
    text = str(name or "").upper()
    return ("ST" in text) or ("*" in text) or ("退" in str(name or ""))


def find_column(columns, keywords, exclude=()):
    cols = list(columns)
    for keyword in keywords:
        for col in cols:
            text = str(col).replace(" ", "")
            if keyword in text and not any(x in text for x in exclude):
                return col
    return None


def latest_trade_date_int():
    now = datetime.now()
    d = now.date()

    # 周末回退
    while d.weekday() >= 5:
        d -= timedelta(days=1)

    # 交易日收盘前，只认为上一交易日数据完整
    if now.time() < dtime(15, 10):
        d -= timedelta(days=1)
        while d.weekday() >= 5:
            d -= timedelta(days=1)

    return int(d.strftime("%Y%m%d"))


def trading_days_between(start_int, end_int):
    """只按自然日粗略判断，不识别节假日。"""
    try:
        start = datetime.strptime(str(start_int), "%Y%m%d").date()
        end = datetime.strptime(str(end_int), "%Y%m%d").date()
        return max(0, (end - start).days)
    except Exception:
        return 9999


# ===================== 通达信数据下载与读取 =====================

def extract_code_from_name(name):
    m = re.search(r"(\d{6})", str(name))
    if m:
        return m.group(1)
    digits = re.sub(r"\D", "", str(name))
    return digits[-6:] if len(digits) >= 6 else ""


def market_of(code):
    return "sh" if code.startswith(("6", "9")) else "sz"


def find_lday_dirs(root):
    """识别压缩包中的 vipdoc/sh/lday、sh/lday、lday 等结构。"""
    result = []
    if not os.path.isdir(root):
        return result

    for dirpath, dirnames, filenames in os.walk(root):
        day_files = [f for f in filenames if f.lower().endswith(".day")]
        if day_files and os.path.basename(dirpath).lower() == "lday":
            result.append(dirpath)

    # 兜底：部分发布包可能直接把 .day 放在根目录
    root_day = [
        f for f in os.listdir(root)
        if os.path.isfile(os.path.join(root, f)) and f.lower().endswith(".day")
    ]
    if root_day:
        result.append(root)

    return sorted(set(result))


def download_zip(url, timeout=180):
    log(f"下载日线数据包：{url}")
    resp = requests.get(
        url,
        timeout=timeout,
        stream=True,
        headers={"User-Agent": "Mozilla/5.0"}
    )
    resp.raise_for_status()

    buffer = io.BytesIO()
    total = 0
    for chunk in resp.iter_content(1024 * 256):
        if chunk:
            buffer.write(chunk)
            total += len(chunk)

    log(f"下载完成：{total / 1024 / 1024:.2f} MB")
    buffer.seek(0)
    return buffer


def extract_zip(zip_buffer, target_dir):
    os.makedirs(target_dir, exist_ok=True)
    count = 0

    with zipfile.ZipFile(zip_buffer) as zf:
        for info in zf.infolist():
            if info.is_dir():
                continue

            low = info.filename.lower()
            if not low.endswith(".day"):
                continue

            base = os.path.basename(info.filename)
            code = extract_code_from_name(base)
            if not code:
                continue

            # 兼容 sh600000.day、600000.day、sh/lday/sh600000.day
            if base.lower().startswith(("sh", "sz", "bj")):
                market = base[:2].lower()
            else:
                market = market_of(code)

            dest_dir = os.path.join(target_dir, market, "lday")
            os.makedirs(dest_dir, exist_ok=True)
            dest = os.path.join(dest_dir, f"{market}{code}.day")

            with zf.open(info) as src, open(dest, "wb") as dst:
                while True:
                    chunk = src.read(1024 * 256)
                    if not chunk:
                        break
                    dst.write(chunk)

            count += 1

    return count


def update_from_official():
    url = "https://data.tdx.com.cn/vipdoc/hsjday.zip"
    buffer = download_zip(url)
    return extract_zip(buffer, TDX_DIR)


def update_from_release():
    urls = [
        x.strip()
        for x in TDX_RELEASE_URL.split(",")
        if x.strip()
    ]

    if not urls:
        return 0

    total = 0
    last_error = None

    for url in urls:
        try:
            if "github.com" in url and "/releases/" in url:
                # 直接下载 release asset；如果是网页地址，需用户提供具体资产直链。
                if "/download/" not in url:
                    log(
                        "检测到 GitHub Release 页面地址，不是资产直链。"
                        "请使用类似 "
                        "https://github.com/owner/repo/releases/download/tag/file.zip"
                    )
                    continue

            buffer = download_zip(url)
            count = extract_zip(buffer, TDX_DIR)
            total += count
            log(f"从 Release 解压 {count} 个日线文件")

            if count > 0:
                return total
        except Exception as e:
            last_error = e
            log(f"Release 数据下载失败：{type(e).__name__}: {e}")

    if last_error:
        log(f"Release 数据源最终失败：{last_error}")
    return total


def scan_local_day_files():
    files = []
    for dirpath in find_lday_dirs(TDX_DIR):
        files.extend(glob.glob(os.path.join(dirpath, "*.day")))
    return sorted(set(files))


def read_day_last_date(path):
    try:
        with open(path, "rb") as f:
            data = f.read()

        n = len(data) // 32
        if n < 1:
            return None, 0

        rec = struct.unpack(
            "<IIIIIfII",
            data[(n - 1) * 32:n * 32]
        )
        return int(rec[0]), n
    except Exception:
        return None, 0


def check_data_freshness():
    files = scan_local_day_files()
    if not files:
        return {
            "ok": False,
            "files": 0,
            "latest": 0,
            "expected": latest_trade_date_int(),
            "lag_days": 9999,
            "sample": [],
        }

    latest = 0
    sample = []

    # 抽查部分文件，避免全量读取太慢
    check_files = files[-1000:] if len(files) > 1000 else files
    for path in check_files:
        date, count = read_day_last_date(path)
        if date:
            latest = max(latest, date)
            if len(sample) < 5:
                sample.append((os.path.basename(path), date, count))

    expected = latest_trade_date_int()
    lag = trading_days_between(latest, expected)

    return {
        "ok": latest > 0 and lag <= MAX_DAY_LAG,
        "files": len(files),
        "latest": latest,
        "expected": expected,
        "lag_days": lag,
        "sample": sample,
    }


def ensure_data():
    status = check_data_freshness()
    log(
        f"现有日线文件：{status['files']} 个，"
        f"最新日期：{status['latest']}，"
        f"期望日期：{status['expected']}，"
        f"自然日差：{status['lag_days']}"
    )

    if status["ok"] and not FORCE_RUN:
        log("本地日线在允许的新鲜度范围内，跳过下载")
        return True

    source = TDX_DATA_SOURCE.lower()
    count = 0

    if source in ("release", "auto"):
        count = update_from_release()

    if source == "official" or (source == "auto" and count == 0):
        try:
            count = update_from_official()
        except Exception as e:
            log(f"通达信官网日线下载失败：{type(e).__name__}: {e}")

    status = check_data_freshness()
    log(
        f"更新后日线文件：{status['files']} 个，"
        f"最新日期：{status['latest']}，"
        f"自然日差：{status['lag_days']}"
    )

    if status["files"] == 0:
        log("没有可用 .day 文件")
        return False

    if not status["ok"]:
        log(
            "日线日期未达到期望日期；"
            "如果今天是交易日且尚未收盘，可由实时行情补当天数据。"
        )

    return True


def read_tdx_day(path, tail=260):
    if not os.path.exists(path):
        return None

    try:
        with open(path, "rb") as f:
            data = f.read()

        n = len(data) // 32
        if n < 80:
            return None

        start = max(0, n - tail)
        rows = []

        for i in range(start, n):
            rec = struct.unpack(
                "<IIIIIfII",
                data[i * 32:(i + 1) * 32]
            )
            date = rec[0]
            if date < 19900101:
                continue

            rows.append((
                date,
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


# ===================== 股票池、名称、行业 =====================

def load_universe_from_day_files():
    code_set = set()

    for path in scan_local_day_files():
        code = extract_code_from_name(os.path.basename(path))
        if is_main_board(code):
            code_set.add(code)

    if ONLY_CODES:
        code_set = code_set & ONLY_CODES
        # 指定代码但本地文件不存在时，也允许进入在线兜底
        code_set.update(ONLY_CODES)

    return sorted(code_set)


def fetch_names_baostock(codes):
    result = {}
    if bs is None:
        return result

    try:
        login = bs.login()
        if login.error_code != "0":
            log(f"BaoStock 登录失败：{login.error_msg}")
            return result

        rs = bs.query_stock_basic()
        while rs.error_code == "0" and rs.next():
            row = rs.get_row_data()
            if len(row) < 2:
                continue
            code = normalize_code(row[0])
            name = normalize_text(row[1])
            if code in codes and name and name != code:
                result[code] = name

        try:
            bs.logout()
        except Exception:
            pass

        log(f"BaoStock 名称获取成功：{len(result)} 只")
    except Exception as e:
        log(f"BaoStock 名称异常：{type(e).__name__}: {e}")

    return result


def fetch_names_tencent(codes):
    result = {}
    symbols = [
        ("sh" if code.startswith(("6", "9")) else "sz") + code
        for code in codes
    ]

    headers = {
        "User-Agent": "Mozilla/5.0",
        "Referer": "https://gu.qq.com/"
    }

    for i in range(0, len(symbols), 80):
        chunk = symbols[i:i + 80]
        url = "https://qt.gtimg.cn/q=" + ",".join(chunk)

        try:
            resp = requests.get(url, headers=headers, timeout=15)
            resp.encoding = "gbk"

            for block in resp.text.split(";"):
                m = re.search(r'v_([a-z]{2}\d{6})="([^"]*)"', block)
                if not m:
                    continue

                symbol, payload = m.groups()
                parts = payload.split("~")
                if len(parts) > 1:
                    code = normalize_code(symbol)
                    name = normalize_text(parts[1])
                    if name and name != code:
                        result[code] = name
        except Exception:
            continue

        time.sleep(0.03)

    return result


def fetch_industry_akshare():
    result = {}
    if ak is None:
        log("AKShare 未安装，行业信息将留空")
        return result

    # 同花顺行业
    try:
        board = ak.stock_board_industry_name_ths()
        code_col = find_column(board.columns, ["代码", "板块代码"])
        name_col = find_column(board.columns, ["名称", "板块名称"])

        if code_col and name_col:
            for _, row in board.iterrows():
                industry = normalize_text(row[name_col])
                if not industry:
                    continue

                try:
                    cons = ak.stock_board_industry_cons_ths(symbol=industry)
                    c_col = find_column(
                        cons.columns,
                        ["代码", "股票代码", "证券代码"]
                    )
                    n_col = find_column(
                        cons.columns,
                        ["名称", "股票简称", "证券简称"]
                    )
                    if not c_col:
                        continue

                    for _, item in cons.iterrows():
                        code = normalize_code(item[c_col])
                        name = normalize_text(item[n_col]) if n_col else ""
                        if code and code not in result:
                            result[code] = {
                                "name": name,
                                "industry": industry,
                                "detail": "同花顺行业",
                            }

                    time.sleep(META_BATCH_SLEEP)
                except Exception:
                    continue

            if result:
                log(f"同花顺行业获取成功：{len(result)} 只")
                return result
    except Exception as e:
        log(f"同花顺行业获取失败：{type(e).__name__}: {e}")

    # 东财行业只作为行业标签兜底，不用于行情/财务/流通股
    try:
        board = ak.stock_board_industry_name_em()
        code_col = find_column(board.columns, ["板块代码", "代码"])
        name_col = find_column(board.columns, ["板块名称", "名称"])

        if code_col and name_col:
            for _, row in board.iterrows():
                industry = normalize_text(row[name_col])
                if not industry:
                    continue

                try:
                    cons = ak.stock_board_industry_cons_em(symbol=industry)
                    c_col = find_column(cons.columns, ["代码", "股票代码"])
                    n_col = find_column(cons.columns, ["名称", "股票简称"])
                    if not c_col:
                        continue

                    for _, item in cons.iterrows():
                        code = normalize_code(item[c_col])
                        name = normalize_text(item[n_col]) if n_col else ""
                        if code and code not in result:
                            result[code] = {
                                "name": name,
                                "industry": industry,
                                "detail": "公开行业分类",
                            }
                    time.sleep(META_BATCH_SLEEP)
                except Exception:
                    continue

        if result:
            log(f"行业兜底获取成功：{len(result)} 只")
    except Exception as e:
        log(f"公开行业兜底失败：{type(e).__name__}: {e}")

    return result


def normalize_ownership(text):
    text = normalize_text(text)
    if not text:
        return "未知"

    central = [
        "国务院国资委", "中央企业", "中国电子", "中国航天",
        "中国航空", "中国船舶", "中国兵器", "中国核工业",
        "中国石油", "中国石化", "中国海油", "国家电网",
        "南方电网", "中国华能", "中国大唐", "中国华电",
        "国家能源", "中粮集团", "中国中化", "中国五矿",
        "中国宝武", "中国铝业", "中国远洋", "中国国新",
        "中国诚通", "中国建材", "中国通用技术", "中国建筑",
        "中国交建", "中国中铁", "中国铁建", "中国中车",
        "中国通号", "国家开发投资", "中央汇金", "财政部",
        "全国社会保障基金"
    ]

    local = [
        "省国资委", "市国资委", "县国资委", "国有资产监督管理",
        "国有资产经营", "国有资本运营", "国有资本投资",
        "城市建设投资", "城投", "交通投资", "产业投资",
        "投资控股集团", "国有控股", "地方财政", "人民政府",
        "管委会", "供销合作社", "农垦集团", "矿业集团",
        "能源集团", "电力集团", "路桥集团", "港口集团"
    ]

    foreign = [
        "境外", "外国", "外商", "外资", "香港", "澳门", "台湾",
        "美国", "日本", "德国", "法国", "英国", "韩国",
        "新加坡", "荷兰", "瑞士", "加拿大", "澳大利亚"
    ]

    if any(k in text for k in central):
        return "央企"
    if any(k in text for k in local):
        return "地方国企"
    if any(k in text for k in foreign):
        return "外资"
    if any(k in text for k in ["自然人", "个人", "家族"]):
        return "民营"
    if any(k in text for k in ["国有", "国资", "全民所有制"]):
        return "国企"

    return "未知"


def fetch_controllers_cninfo():
    result = {}
    if ak is None:
        return result

    try:
        df = ak.stock_hold_control_cninfo(symbol="全部")
        if df is None or df.empty:
            log("巨潮实际控制人接口返回空数据")
            return result

        log("巨潮字段：" + "、".join(map(str, df.columns)))

        code_col = find_column(
            df.columns,
            ["证券代码", "证劵代码", "股票代码", "代码"]
        )
        name_col = find_column(
            df.columns,
            ["证券简称", "股票简称", "名称"]
        )
        controller_col = find_column(
            df.columns,
            ["实际控制人名称", "实际控制人"],
            exclude=["数量", "比例", "日期"]
        )
        direct_col = find_column(
            df.columns,
            ["直接控制人名称", "控股股东名称", "直接控制人", "控股股东"],
            exclude=["数量", "比例", "日期"]
        )

        if not code_col or not controller_col:
            log("巨潮资讯未匹配到代码或实际控制人字段")
            return result

        for _, row in df.iterrows():
            code = normalize_code(row[code_col])
            if not code:
                continue

            controller = normalize_text(row[controller_col])
            direct = normalize_text(row[direct_col]) if direct_col else ""
            name = normalize_text(row[name_col]) if name_col else ""

            current = result.get(code, {
                "name": "",
                "controller": "",
                "direct_controller": ""
            })

            if name and not current["name"]:
                current["name"] = name

            if controller and len(controller) >= len(current["controller"]):
                current["controller"] = controller

            if direct and len(direct) >= len(current["direct_controller"]):
                current["direct_controller"] = direct

            result[code] = current

        log(f"巨潮实际控制人获取成功：{len(result)} 只")
    except Exception as e:
        log(f"巨潮实际控制人失败：{type(e).__name__}: {e}")

    return result


def load_meta_cache():
    if not os.path.exists(META_FILE):
        return {}

    try:
        df = pd.read_csv(META_FILE, dtype={"code": str})
        result = {}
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
                "ownership": normalize_text(getattr(row, "ownership", "未知")) or "未知",
                "controller": normalize_text(getattr(row, "controller", "")),
            }
        return result
    except Exception:
        return {}


def save_meta_cache(meta):
    if not meta:
        return

    rows = []
    for code, item in meta.items():
        rows.append({
            "code": code,
            "name": item.get("name", ""),
            "industry": item.get("industry", ""),
            "industry_detail": item.get("industry_detail", ""),
            "ownership": item.get("ownership", "未知"),
            "controller": item.get("controller", ""),
        })

    df = pd.DataFrame(rows).drop_duplicates("code", keep="last")
    df.to_csv(META_FILE, index=False, encoding="utf-8-sig")


def fetch_meta(codes, force=False):
    global LAST_META_FETCH_DATE

    today = datetime.now().strftime("%Y-%m-%d")
    cached = load_meta_cache()

    if not force and cached and LAST_META_FETCH_DATE != today:
        age = time.time() - os.path.getmtime(META_FILE) if os.path.exists(META_FILE) else 9999
        if age < META_REFRESH_SEC:
            LAST_META_FETCH_DATE = today
            return cached

    log("开始获取名称、行业、实际控制人信息")
    meta = dict(cached)

    name_map = fetch_names_baostock(codes)
    for code, name in name_map.items():
        item = meta.setdefault(code, {
            "name": "",
            "industry": "",
            "industry_detail": "",
            "ownership": "未知",
            "controller": ""
        })
        if not item.get("name"):
            item["name"] = name

    industry_map = fetch_industry_akshare()
    for code, item in industry_map.items():
        current = meta.setdefault(code, {
            "name": "",
            "industry": "",
            "industry_detail": "",
            "ownership": "未知",
            "controller": ""
        })
        if not current.get("name") and item.get("name"):
            current["name"] = item["name"]
        current["industry"] = item.get("industry", "")
        current["industry_detail"] = item.get("detail", "")

    controller_map = fetch_controllers_cninfo()
    for code, item in controller_map.items():
        current = meta.setdefault(code, {
            "name": "",
            "industry": "",
            "industry_detail": "",
            "ownership": "未知",
            "controller": ""
        })

        controller = item.get("controller") or item.get("direct_controller") or ""
        if controller:
            current["controller"] = controller
            current["ownership"] = normalize_ownership(controller)

        if item.get("name") and not current.get("name"):
            current["name"] = item["name"]

    save_meta_cache(meta)
    LAST_META_FETCH_DATE = today

    industry_count = sum(1 for x in meta.values() if x.get("industry"))
    controller_count = sum(1 for x in meta.values() if x.get("controller"))
    log(
        f"基础信息完成：{len(meta)} 只，行业 {industry_count}，"
        f"实际控制人 {controller_count}"
    )
    return meta


def get_meta(meta, code, fallback_name=""):
    item = meta.get(code, {})
    name = item.get("name") or fallback_name or code
    industry = item.get("industry") or "未知"
    detail = item.get("industry_detail") or ""

    if detail and detail != industry:
        industry_text = f"{industry} / {detail}"
    else:
        industry_text = industry

    return {
        "name": name,
        "industry": industry_text,
        "ownership": item.get("ownership", "未知") or "未知",
        "controller": item.get("controller", "") or "未知",
    }


def build_universe():
    codes = load_universe_from_day_files()

    if not codes:
        log("本地没有找到可用代码，使用 ONLY_CODES 兜底")
        codes = sorted(ONLY_CODES)

    # 名称先从缓存/腾讯补，避免 ST 过滤误删
    meta = fetch_meta(codes, force=False)
    quotes = fetch_quotes_tencent(codes)

    universe = []
    for code in codes:
        meta_name = meta.get(code, {}).get("name", "")
        quote_name = (quotes.get(code) or {}).get("name", "")
        name = meta_name or quote_name or code

        if is_st(name):
            continue

        universe.append((code, name))

    log(f"最终股票池：{len(universe)} 只")

    try:
        pd.DataFrame(universe, columns=["code", "name"]).to_csv(
            UNIVERSE_FILE,
            index=False,
            encoding="utf-8-sig"
        )
    except Exception:
        pass

    return universe, quotes, meta


# ===================== 实时行情 =====================

def fetch_quotes_tencent(codes):
    result = {}
    if not codes:
        return result

    symbols = [
        ("sh" if code.startswith(("6", "9")) else "sz") + code
        for code in codes
    ]
    headers = {
        "User-Agent": "Mozilla/5.0",
        "Referer": "https://gu.qq.com/"
    }

    for i in range(0, len(symbols), 80):
        chunk = symbols[i:i + 80]
        url = "https://qt.gtimg.cn/q=" + ",".join(chunk)

        try:
            resp = requests.get(url, headers=headers, timeout=15)
            resp.encoding = "gbk"

            for block in resp.text.split(";"):
                m = re.search(r'v_([a-z]{2}\d{6})="([^"]*)"', block)
                if not m:
                    continue

                symbol, payload = m.groups()
                parts = payload.split("~")
                if len(parts) < 39:
                    continue

                try:
                    price = float(parts[3])
                    if price <= 0:
                        continue

                    result[normalize_code(symbol)] = {
                        "name": parts[1].strip(),
                        "price": price,
                        "open": float(parts[5]) or price,
                        "high": float(parts[33]) or price,
                        "low": float(parts[34]) or price,
                        "volume": float(parts[6]) * 100,
                        "turnover": safe_float(parts[38]),
                    }
                except Exception:
                    continue
        except Exception:
            continue

        time.sleep(0.03)

    log(f"腾讯实时行情：{len(result)} 只")
    return result


def fetch_quotes_sina(codes):
    result = {}
    symbols = [
        ("sh" if code.startswith(("6", "9")) else "sz") + code
        for code in codes
    ]
    headers = {"Referer": "https://finance.sina.com.cn"}

    for i in range(0, len(symbols), 80):
        url = "https://hq.sinajs.cn/list=" + ",".join(symbols[i:i + 80])
        try:
            resp = requests.get(url, headers=headers, timeout=15)
            resp.encoding = "gbk"

            for line in resp.text.splitlines():
                if '="' not in line:
                    continue
                left, right = line.split('="', 1)
                code = normalize_code(left.split("_")[-1])
                parts = right.split('"', 1)[0].split(",")
                if len(parts) < 32:
                    continue

                price = float(parts[3]) or float(parts[2])
                if price <= 0:
                    continue

                result[code] = {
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
        time.sleep(0.03)

    return result


def merge_today(df, quote):
    if df is None or not quote:
        return df

    today = pd.Timestamp(datetime.now().date())
    price = quote.get("price", 0) or 0
    if price <= 0:
        return df

    open_ = quote.get("open", price) or price
    high = quote.get("high", price) or price
    low = quote.get("low", price) or price
    volume = quote.get("volume", 0) or 0

    if len(df) and df["date"].iloc[-1].normalize() == today:
        idx = df.index[-1]
        df.loc[idx, "open"] = open_
        df.loc[idx, "high"] = max(high, price)
        df.loc[idx, "low"] = min(low, price)
        df.loc[idx, "close"] = price
        df.loc[idx, "volume"] = volume
    else:
        df = pd.concat([
            df,
            pd.DataFrame([{
                "date": today,
                "open": open_,
                "high": high,
                "low": low,
                "close": price,
                "volume": volume,
            }])
        ], ignore_index=True)

    return df


def get_daily(code, quotes):
    market = market_of(code)
    path = os.path.join(TDX_DIR, market, "lday", f"{market}{code}.day")

    if not os.path.exists(path):
        candidates = glob.glob(
            os.path.join(TDX_DIR, "**", f"*{code}.day"),
            recursive=True
        )
        path = candidates[0] if candidates else path

    df = read_tdx_day(path, tail=260)

    # 本地没有或过旧时，使用腾讯公开日 K 兜底
    if df is None or len(df) < 80:
        df = fetch_online_daily_tencent(code)

    if df is None or len(df) < 80:
        return None

    quote = quotes.get(code)
    if quote is None:
        return df

    return merge_today(df, quote)


def fetch_online_daily_tencent(code, tail=260):
    symbol = market_of(code) + code
    url = (
        "https://web.ifzq.gtimg.cn/appstock/app/fqkline/get"
        f"?param={symbol},day,,,{tail},qfq"
    )

    try:
        resp = requests.get(
            url,
            timeout=12,
            headers={"User-Agent": "Mozilla/5.0"}
        )
        js = resp.json()
        item = (js.get("data") or {}).get(symbol) or {}
        klines = item.get("qfqday") or item.get("day") or []

        rows = []
        for line in klines:
            if len(line) < 6:
                continue
            rows.append((
                pd.Timestamp(line[0]),
                float(line[1]),
                float(line[3]),
                float(line[4]),
                float(line[2]),
                float(line[5]),
            ))

        if len(rows) < 80:
            return None

        return pd.DataFrame(
            rows,
            columns=["date", "open", "high", "low", "close", "volume"]
        )
    except Exception:
        return None


# ===================== 技术指标和买入条件 =====================

def tdx_sma(series, n, m):
    x = pd.to_numeric(series, errors="coerce")
    out = pd.Series(np.nan, index=series.index, dtype=float)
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
    rsv.loc[high9.notna() & (high9 == low9)] = 0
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
        FLASH_CRASH_DAYS,
        min_periods=FLASH_CRASH_DAYS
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
        (l <= ma20 * (1 + PULLBACK_HIGH - 1))
        & (l >= ma20 * PULLBACK_LOW)
    )
    pullback_30 = (
        (l <= ma30 * (1 + PULLBACK_HIGH - 1))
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
            turnover_series.iloc[-1] = turnover_override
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

    last = len(df) - 1
    checks = {
        "非ST": bool(non_st.iloc[last]),
        "无闪崩": bool(no_flash.iloc[last]),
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
        "volume": safe_float(v.iloc[-1]),
        "v5": safe_float(v5.iloc[-1]),
        "v20": safe_float(v20.iloc[-1]),
        "bias": safe_float(bias.iloc[-1]) * 100,
        "turnover": safe_float(turnover_series.iloc[-1]),
        "checks": checks,
        "missing": [name for name, ok in checks.items() if not ok],
    }

    return condition, detail


def apply_cooldown(condition):
    out = pd.Series(False, index=condition.index)
    last_signal = -10**9

    for i in range(len(condition)):
        if bool(condition.iloc[i]) and i - last_signal >= SIGNAL_COOLDOWN_BARS:
            out.iloc[i] = True
            last_signal = i

    return out


def evaluate_final(df, name, turnover=None):
    condition, detail = evaluate_conditions(df, name, turnover)
    if condition is None:
        return None, None, None

    filtered = apply_cooldown(condition)
    if not bool(filtered.iloc[-1]):
        return None, None, detail

    trigger_date = df["date"].iloc[-1].strftime("%Y-%m-%d")
    price = float(df["close"].iloc[-1])
    passed = [
        key for key, ok in detail.get("checks", {}).items()
        if ok and key != "换手"
    ]
    detail["conditions"] = passed
    return trigger_date, price, detail


# ===================== 钉钉 =====================

def send_dingtalk(payload):
    if not PUSH_URL:
        log("未配置 PUSH_URL，跳过钉钉发送")
        return False, {"errcode": -1, "errmsg": "PUSH_URL not configured"}

    headers = {"Content-Type": "application/json; charset=utf-8"}

    try:
        resp = requests.post(
            PUSH_URL,
            headers=headers,
            json=payload,
            timeout=15
        )
        log(f"钉钉 HTTP {resp.status_code}：{resp.text[:500]}")

        try:
            result = resp.json()
        except Exception:
            result = {"status_code": resp.status_code, "text": resp.text[:500]}

        errcode = result.get("errcode", 0) if isinstance(result, dict) else 0
        errmsg = result.get("errmsg", "") if isinstance(result, dict) else ""

        if resp.status_code == 200 and errcode in (0, None):
            return True, result

        if errcode == 300005 or "token is not exist" in str(errmsg).lower():
            log("钉钉失败：Webhook token 不存在、已重置或复制不完整")
        elif errcode == 310000:
            log("钉钉失败：关键词、加签或 IP 白名单安全设置未通过")
        elif errcode == 130101:
            log("钉钉失败：消息内容未命中关键词或安全规则")
        elif errcode == 660026:
            log("钉钉失败：频率限制")
        else:
            log(f"钉钉失败：errcode={errcode}, errmsg={errmsg}")

        return False, result
    except Exception as e:
        log(f"钉钉请求异常：{type(e).__name__}: {e}")
        return False, {"errcode": -1, "errmsg": str(e)}


def send_dingtalk_with_retry(message):
    payload = {
        "msgtype": "text",
        "text": {"content": message}
    }

    for attempt in range(1, DINGTALK_MAX_RETRY + 1):
        ok, result = send_dingtalk(payload)
        if ok:
            return True

        errcode = result.get("errcode") if isinstance(result, dict) else None
        if errcode == 660026 and attempt < DINGTALK_MAX_RETRY:
            time.sleep(DINGTALK_RETRY_WAIT)
            continue

        return False

    return False


def format_signal_block(index, item):
    detail = item.get("detail") or {}
    conditions = item.get("conditions") or []

    lines = [
        f"{index}. 【买入信号】{item['code']} {item.get('name', '')}",
        f"触发日期：{item.get('trigger_date', '')}",
        f"现价：{item.get('price', 0):.2f}",
        f"行业：{item.get('industry', '未知')}",
        f"企业性质：{item.get('ownership', '未知')}",
        f"实际控制人：{item.get('controller', '未知')}",
        f"扫描时间：{now_text()}",
        f"条件：{'、'.join(conditions) if conditions else '全部满足'}",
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
            f"KDJ：K={detail['k']:.1f}，D={detail['d']:.1f}，J={detail['j']:.1f}"
        )

    if not pd.isna(detail.get("bias")):
        lines.append(f"MA20乖离：{detail['bias']:.2f}%")

    if not pd.isna(detail.get("turnover")):
        lines.append(f"换手率：{detail['turnover']:.2f}%")

    return "\n".join(lines)


def format_message(signals, batch_no=None, batch_total=None):
    title = f"【{STRATEGY_TAG}】买入信号"
    if batch_total and batch_total > 1:
        title += f"（{batch_no}/{batch_total}）"

    lines = [
        title,
        f"共 {len(signals)} 只｜扫描时间：{now_text()}",
        "",
    ]

    for i, item in enumerate(signals, 1):
        lines.append(format_signal_block(i, item))
        lines.append("")

    return "\n".join(lines).rstrip()


def send_signals(signals):
    if not signals:
        return True

    batches = [
        signals[i:i + DINGTALK_MAX_ITEMS]
        for i in range(0, len(signals), DINGTALK_MAX_ITEMS)
    ]

    for idx, batch in enumerate(batches, 1):
        message = format_message(
            batch,
            batch_no=idx,
            batch_total=len(batches)
        )
        log("钉钉消息内容：\n" + message)

        ok = send_dingtalk_with_retry(message)
        if not ok:
            log("钉钉批次发送失败，本批不提交去重状态")
            return False

        if idx < len(batches):
            time.sleep(DINGTALK_BATCH_INTERVAL)

    return True


# ===================== 本地记录和去重 =====================

def load_seen():
    if not os.path.exists(SEEN_FILE):
        return set()

    try:
        with open(SEEN_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)

        if isinstance(data, list):
            return set(str(x) for x in data)

        if isinstance(data, dict):
            values = data.get("seen") or data.get("keys") or []
            return set(str(x) for x in values)

        return set()
    except Exception:
        return set()


def save_seen(seen):
    # 只保留 30 天，避免仓库中的去重文件无限增长
    cutoff = (datetime.now().date() - timedelta(days=30)).strftime("%Y-%m-%d")
    kept = set()

    for key in seen:
        parts = str(key).split("|")
        if len(parts) >= 2 and parts[-1] >= cutoff:
            kept.add(key)
        elif len(parts) < 2:
            kept.add(key)

    tmp = SEEN_FILE + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(
            {"updated_at": now_text(), "seen": sorted(kept)},
            f,
            ensure_ascii=False,
            indent=2
        )
    os.replace(tmp, SEEN_FILE)


def append_signal_csv(item):
    columns = [
        "触发时间", "策略", "代码", "名称", "行业", "企业性质",
        "实际控制人", "信号日期", "价格", "条件",
        "MA5", "MA10", "MA20", "MA30", "MA60",
        "K", "D", "J", "乖离%", "换手%", "完整消息"
    ]

    file_exists = os.path.exists(SIGNAL_LOG)
    write_header = not file_exists or os.path.getsize(SIGNAL_LOG) == 0

    detail = item.get("detail") or {}

    def num(value):
        if value is None or pd.isna(value):
            return ""
        return f"{float(value):.6f}"

    row = {
        "触发时间": now_text(),
        "策略": STRATEGY_TAG,
        "代码": item.get("code", ""),
        "名称": item.get("name", ""),
        "行业": item.get("industry", ""),
        "企业性质": item.get("ownership", ""),
        "实际控制人": item.get("controller", ""),
        "信号日期": item.get("trigger_date", ""),
        "价格": f"{safe_float(item.get('price')):.4f}",
        "条件": "、".join(item.get("conditions") or []),
        "MA5": num(detail.get("ma5")),
        "MA10": num(detail.get("ma10")),
        "MA20": num(detail.get("ma20")),
        "MA30": num(detail.get("ma30")),
        "MA60": num(detail.get("ma60")),
        "K": num(detail.get("k")),
        "D": num(detail.get("d")),
        "J": num(detail.get("j")),
        "乖离%": num(detail.get("bias")),
        "换手%": num(detail.get("turnover")),
        "完整消息": format_signal_block(1, item).replace("\n", "；"),
    }

    with open(SIGNAL_LOG, "a", encoding="utf-8-sig", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=columns)
        if write_header:
            writer.writeheader()
        writer.writerow(row)


def publish_signals(signals, seen):
    if not signals:
        return True

    # 钉钉全部成功后，才写记录和去重。
    if not send_signals(signals):
        return False

    for item in signals:
        append_signal_csv(item)
        seen.add(item["dedup_key"])

    save_seen(seen)
    log(f"已写入 {len(signals)} 条信号记录并更新去重状态")
    return True


# ===================== 主流程 =====================

def is_trading_time():
    if FORCE_RUN:
        return True

    now = datetime.now()
    if now.weekday() >= 5:
        return False

    return (
        dtime(9, 25) <= now.time() <= dtime(11, 30)
        or dtime(13, 0) <= now.time() <= dtime(15, 0)
    )


def scan_once():
    seen = load_seen()

    if not ensure_data():
        # 即使日线过期，也尝试在线日 K 兜底
        log("本地数据不可用，继续尝试在线日 K")

    universe, quotes, meta = build_universe()

    if not universe:
        log("股票池为空，退出")
        return

    pending = []
    scanned = 0

    for code, name in universe:
        try:
            df = get_daily(code, quotes)
            if df is None or len(df) < 80:
                continue

            quote_name = (quotes.get(code) or {}).get("name", "")
            if quote_name and (not name or name == code):
                name = quote_name

            info = get_meta(meta, code, name)
            display_name = info["name"]
            industry = info["industry"]
            ownership = info["ownership"]
            controller = info["controller"]

            turnover = (quotes.get(code) or {}).get("turnover")
            trigger_date, price, detail = evaluate_final(
                df,
                display_name,
                turnover
            )

            if not trigger_date:
                continue

            dedup_key = f"{code}|{trigger_date}"
            if dedup_key in seen:
                continue

            pending.append({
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
            })

            scanned += 1
            if scanned % 300 == 0:
                log(f"已扫描 {scanned} 只，待发送信号 {len(pending)} 只")

        except Exception as e:
            log(f"{code} 处理失败：{type(e).__name__}: {e}")
            continue

    log(f"扫描完成，发现新信号 {len(pending)} 只")

    if pending:
        publish_signals(pending, seen)
    else:
        log("本轮没有新信号")


def main():
    log(f"程序启动；ONLY_CODES={sorted(ONLY_CODES) or '全部'}")
    log(f"数据来源={TDX_DATA_SOURCE}，最大允许自然日差={MAX_DAY_LAG}")

    if not PUSH_URL:
        log("警告：未配置 PUSH_URL，本轮只写本地记录，不会发送钉钉")

    if SINGLE_RUN:
        if not FORCE_RUN and not is_trading_time():
            log("当前非交易时间；如需强制运行，请设置 FORCE_RUN=true")
            return

        scan_once()
        return

    while True:
        try:
            if FORCE_RUN or is_trading_time():
                scan_once()
            else:
                log("非交易时间，等待 60 秒")

            time.sleep(SCAN_INTERVAL_SEC)
        except KeyboardInterrupt:
            log("手动停止")
            break
        except Exception:
            log("本轮运行异常：")
            traceback.print_exc()
            time.sleep(10)


if __name__ == "__main__":
    main()
